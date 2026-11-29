"""
任务引擎测试
"""
import pytest
import asyncio
import json
import os
import shutil
import threading
from contextlib import contextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch
from datetime import datetime, timedelta
from sqlalchemy.orm import sessionmaker

from tests.conftest import savepoint_session_factory_for_test_transaction

from app.config import settings as settings_module
from app.core import task_engine as task_engine_module
from app.core.task_engine import TaskEngine, Task, TaskType, TaskStatus
from app.models import database as database_module
from app.models.database import (
    ConflictWork,
    DeferredArchiveJob,
    ProcessedArchive,
    Task as TaskRecord,
    TaskCenterItem,
    WaitingRetryTask,
)


@contextmanager
def _restore_global_event_hook():
    """快照 Task 类级全局事件钩子，退出时（含失败/异常）可靠还原。

    TaskEngine 构造函数会把自身的 _emit_task_center_event 安装到 Task 类级全局
    hook 上；若不还原，后续用例里的任务状态变化会回调到已销毁的引擎，进而访问
    已关闭/回滚的测试库会话，制造随机的 ConnectionTimeout。
    """
    previous = getattr(Task, "_global_event_hook", None)
    try:
        yield
    finally:
        Task.set_global_event_hook(previous)


@pytest.fixture(autouse=True)
def _isolate_task_global_event_hook():
    """每个用例都隔离类级事件钩子，防止任何 TaskEngine 构造泄漏到后续用例。"""
    with _restore_global_event_hook():
        yield


def _session_factory_on_test_transaction(db_session):
    """让被测代码拿到独立 Session：主线程走 SAVEPOINT，后台线程走独立连接。

    主线程保留 t9 的 SAVEPOINT 语义（生产 Session 的 commit 只释放 SAVEPOINT，
    db.close() 后对象仍可回读，外层 rollback 保证隔离）。TaskEngine 后台物化线程
    改用独立连接，避免跨线程共享 db_session 连接造成偶发 setup ERROR。
    """
    return savepoint_session_factory_for_test_transaction(db_session)


def test_savepoint_factory_routes_background_thread_to_independent_connection(db_session):
    """后台线程不能复用测试连接：否则用例结束后会偶发污染下一次 setup。"""
    factory = savepoint_session_factory_for_test_transaction(db_session)
    main_session = factory()
    main_connection = main_session.connection()
    try:
        assert main_connection is db_session.connection(), "主线程必须走 SAVEPOINT 共享测试连接"

        box = {}

        def background_session():
            session = factory()
            box["connection"] = session.connection()
            box["bind"] = session.get_bind()
            session.close()

        thread = threading.Thread(target=background_session)
        thread.start()
        thread.join(timeout=10)
        assert not thread.is_alive(), "后台线程会话创建超时"
        assert box["connection"] is not main_connection, "后台线程不得复用测试连接"
    finally:
        main_session.close()


def test_get_task_engine_configures_four_lanes_and_hot_updates(monkeypatch):
    """四条任务通道独立热更新，ASMR 文件并发不再充当共享任务上限。"""
    engine = Mock()
    monkeypatch.setattr(task_engine_module, "_task_engine", engine)
    monkeypatch.setattr(
        settings_module,
        "get_config",
        lambda: SimpleNamespace(
            processing=SimpleNamespace(max_workers=2),
            asmr_sync=SimpleNamespace(max_concurrent_tasks=2, max_concurrent_downloads=5),
            http_downloader=SimpleNamespace(max_concurrent_tasks=3),
            baidu_netdisk=SimpleNamespace(max_concurrent_tasks=1),
        ),
    )

    assert task_engine_module.get_task_engine() is engine
    engine.set_task_lane_limits.assert_called_once_with({
        "processing": 2,
        "asmr_sync": 2,
        "http_download": 3,
        "baidu_netdisk": 1,
    })
    engine.set_max_concurrent.assert_not_called()
    engine.set_max_concurrent_downloads.assert_not_called()


def test_global_event_hook_is_restored_after_engine_fixture_and_on_exception():
    """钩子恢复回归：TaskEngine 安装的类级 hook 必须在退出时还原到安装前的值。"""
    sentinel = Mock(name="previous_global_hook")
    Task.set_global_event_hook(sentinel)

    # 正常退出路径：构造引擎会覆盖 hook，_restore_global_event_hook 退出后必须还原。
    with _restore_global_event_hook():
        engine = TaskEngine(max_concurrent=1)
        installed = getattr(Task, "_global_event_hook", None)
        assert getattr(installed, "__self__", None) is engine
    assert getattr(Task, "_global_event_hook", None) is sentinel

    # 异常退出路径：with 块内抛错也不能把引擎回调留在 Task 类上。
    with pytest.raises(RuntimeError):
        with _restore_global_event_hook():
            engine = TaskEngine(max_concurrent=1)
            installed = getattr(Task, "_global_event_hook", None)
            assert getattr(installed, "__self__", None) is engine
            raise RuntimeError("模拟用例异常")
    assert getattr(Task, "_global_event_hook", None) is sentinel


def test_legacy_download_setter_only_updates_asmr_lane():
    engine = TaskEngine(task_lane_limits={
        "processing": 2,
        "asmr_sync": 2,
        "http_download": 3,
        "baidu_netdisk": 1,
    })

    engine.set_max_concurrent_downloads(7)

    assert engine.task_lane_limits == {
        "processing": 2,
        "asmr_sync": 7,
        "http_download": 3,
        "baidu_netdisk": 1,
    }


def test_download_services_have_independent_task_concurrency_defaults():
    assert settings_module.ASMRSyncConfig().max_concurrent_tasks == 1
    assert settings_module.HttpDownloaderConfig().max_concurrent_tasks == 1
    assert settings_module.BaiduNetdiskConfig().max_concurrent_tasks == 1


def test_get_task_engine_hot_reloads_lane_limits_from_config(monkeypatch):
    """配置热更新后，各下载通道上限独立生效，文件并发不再充当任务上限。"""
    monkeypatch.setattr(task_engine_module, "_task_engine", None)
    engine = TaskEngine(task_lane_limits={
        "processing": 2,
        "asmr_sync": 1,
        "http_download": 1,
        "baidu_netdisk": 1,
    })
    monkeypatch.setattr(task_engine_module, "_task_engine", engine)

    def config_snapshot(http_tasks: int, asmr_files: int):
        return lambda: SimpleNamespace(
            processing=SimpleNamespace(max_workers=2),
            asmr_sync=SimpleNamespace(max_concurrent_tasks=1, max_concurrent_downloads=asmr_files),
            http_downloader=SimpleNamespace(max_concurrent_tasks=http_tasks, max_concurrent_downloads=9),
            baidu_netdisk=SimpleNamespace(max_concurrent_tasks=4),
        )

    monkeypatch.setattr(settings_module, "get_config", config_snapshot(http_tasks=3, asmr_files=7))
    assert task_engine_module.get_task_engine() is engine
    assert engine.task_lane_limits == {
        "processing": 2,
        "asmr_sync": 1,
        "http_download": 3,
        "baidu_netdisk": 4,
    }

    # http 任务数下调不影响百度；ASMR 文件并发从 7 变 9 也不改变 ASMR 任务通道。
    monkeypatch.setattr(settings_module, "get_config", config_snapshot(http_tasks=1, asmr_files=9))
    assert task_engine_module.get_task_engine() is engine
    assert engine.task_lane_limits == {
        "processing": 2,
        "asmr_sync": 1,
        "http_download": 1,
        "baidu_netdisk": 4,
    }


def test_task_context_persists_lane_for_every_task_type():
    Task.set_global_event_hook(None)
    engine = TaskEngine(task_lane_limits={
        "processing": 2,
        "asmr_sync": 1,
        "http_download": 1,
        "baidu_netdisk": 1,
    })
    cases = {
        TaskType.ASMR_SYNC_DOWNLOAD: "asmr_sync",
        TaskType.HTTP_DOWNLOAD: "http_download",
        TaskType.BAIDU_NETDISK_DOWNLOAD: "baidu_netdisk",
        TaskType.AUTO_PROCESS: "processing",
    }

    for task_type, expected_lane in cases.items():
        task = Task(task_type=task_type, source_path=f"/test/{expected_lane}")
        engine.tasks[task.id] = task
        engine._ensure_task_context(task)
        assert task.task_metadata["lane"] == expected_lane
        json.dumps(task.task_metadata)


class TestTaskEngine:
    """测试任务引擎"""
    
    @pytest.fixture
    def engine(self, monkeypatch):
        """创建任务引擎实例，普通单元测试不访问外部数据库。

        TaskEngine 构造函数会把自身的事件回调装到 Task 类级全局 hook；必须用
        yield + finally 在用例结束（成功/失败/异常）后还原安装前的值，否则后续
        用例的任务状态变化会回调到本 fixture 的引擎，污染数据库会话。
        """
        previous_hook = getattr(Task, "_global_event_hook", None)
        try:
            engine = TaskEngine(max_concurrent=2)
            monkeypatch.setattr(engine, "persist_task_snapshot", Mock())
            monkeypatch.setattr(engine, "persist_task_center_item_snapshot", Mock())
            monkeypatch.setattr(engine, "enqueue_task_center_item_snapshot", Mock())
            yield engine
        finally:
            Task.set_global_event_hook(previous_hook)
    
    @pytest.fixture
    def sample_task(self):
        """创建示例任务"""
        return Task(
            task_type=TaskType.AUTO_PROCESS,
            source_path="/test/file.zip",
            auto_classify=True
        )

    @pytest.mark.asyncio
    async def test_multi_rj_archive_precheck_marks_aggregate_before_business_prechecks(
        self,
        engine,
        tmp_path,
    ):
        source = tmp_path / "222(700241795).rar"
        source.write_bytes(b"rar")
        task = Task(
            task_type=TaskType.AUTO_PROCESS,
            source_path=str(source),
            auto_classify=True,
            metadata={"rjcode": "RJ01606254"},
        )
        extract_service = SimpleNamespace(
            collect_top_level_rjcodes=AsyncMock(
                return_value=["RJ01583281", "RJ01606253", "RJ01606254"]
            )
        )

        result = await engine._collect_multi_rj_archive_precheck(task, extract_service)

        assert result == ["RJ01583281", "RJ01606253", "RJ01606254"]
        assert task.task_metadata["aggregate_archive"] is True
        assert task.task_metadata["aggregate_rj_count"] == 3
        assert task.task_metadata["aggregate_rjcodes"] == result
        extract_service.collect_top_level_rjcodes.assert_awaited_once_with(
            str(source),
            task=task,
        )

    @pytest.mark.asyncio
    async def test_multi_rj_archive_precheck_respects_authoritative_rj_lock(
        self,
        engine,
        tmp_path,
    ):
        source = tmp_path / "bound.rar"
        source.write_bytes(b"rar")
        task = Task(
            task_type=TaskType.AUTO_PROCESS,
            source_path=str(source),
            auto_classify=True,
            metadata={"rjcode_lock": True},
        )
        extract_service = SimpleNamespace(collect_top_level_rjcodes=AsyncMock())

        result = await engine._collect_multi_rj_archive_precheck(task, extract_service)

        assert result == []
        extract_service.collect_top_level_rjcodes.assert_not_awaited()
        assert "aggregate_archive" not in task.task_metadata

    @pytest.mark.asyncio
    async def test_uncertain_dlsite_retry_exhaustion_moves_to_waiting_manual(
        self,
        engine,
        tmp_path,
        monkeypatch,
    ):
        source = tmp_path / "RJ01606254.7z"
        source.write_bytes(b"archive")
        task = Task(
            task_type=TaskType.AUTO_PROCESS,
            source_path=str(source),
            auto_classify=True,
            rjcode="RJ01606254",
            status=TaskStatus.WAITING_RETRY,
            metadata={
                "retry_kind": "dlsite_linkage_uncertain",
                "retry_count": 4,
                "retry_reason": "DLsite 关联链结果不完整",
            },
        )
        engine.tasks[task.id] = task
        record_problem = Mock()
        remove_waiting = Mock()
        monkeypatch.setattr(
            settings_module,
            "get_config",
            lambda: SimpleNamespace(asmr_sync=SimpleNamespace(max_retry_count=3)),
        )
        monkeypatch.setattr(engine, "_record_problem_work_for_task_failure", record_problem)
        monkeypatch.setattr(engine, "_remove_waiting_retry_task", remove_waiting)

        await engine._check_retry_tasks()

        assert task.status == TaskStatus.WAITING_MANUAL
        assert task.task_metadata["retry_exhausted"] is True
        assert task.task_metadata["available_actions"] == ["RETRY", "SKIP"]
        assert task.current_step == "等待人工: DLsite 关联链仍不完整，已停止自动重试"
        record_problem.assert_called_once_with(task, "RJ01606254", "DLsite 关联链结果不完整")
        remove_waiting.assert_called_once_with("RJ01606254")

    def test_uncertain_dlsite_retry_uses_fixed_schedule_and_business_key(
        self,
        engine,
    ):
        expected_delays = [
            timedelta(minutes=15),
            timedelta(hours=1),
            timedelta(hours=6),
        ]
        for completed_count, expected_delay in enumerate(expected_delays):
            task = Task(
                task_type=TaskType.AUTO_PROCESS,
                source_path=f"/test/RJ0160625{completed_count}.7z",
                rjcode=f"RJ0160625{completed_count}",
                metadata={"retry_count": completed_count},
            )
            before = datetime.now()

            retry_after = engine._schedule_dlsite_linkage_retry(
                task,
                "DLsite 关联链结果不完整",
            )

            assert retry_after is not None
            assert expected_delay - timedelta(seconds=1) <= retry_after - before
            assert retry_after - before <= expected_delay + timedelta(seconds=1)
            assert task.task_metadata["retry_count"] == completed_count + 1
            assert task.task_metadata["business_key"] == (
                f"{task.rjcode}:dlsite_linkage"
            )
            history = task.task_metadata["dlsite_linkage_attempt_history"]
            assert history[-1]["attempt"] == completed_count + 1
            assert task.status == TaskStatus.WAITING_RETRY

    @pytest.mark.asyncio
    async def test_retry_scheduler_respects_retry_after(
        self,
        engine,
    ):
        future_task = Task(
            task_type=TaskType.AUTO_PROCESS,
            source_path="/test/RJ01606254.7z",
            rjcode="RJ01606254",
            status=TaskStatus.WAITING_RETRY,
            metadata={
                "retry_kind": "dlsite_linkage_uncertain",
                "retry_count": 1,
                "retry_after": (datetime.now() + timedelta(minutes=15)).isoformat(),
            },
        )
        due_task = Task(
            task_type=TaskType.AUTO_PROCESS,
            source_path="/test/RJ01606255.7z",
            rjcode="RJ01606255",
            status=TaskStatus.WAITING_RETRY,
            metadata={
                "retry_kind": "dlsite_linkage_uncertain",
                "retry_count": 1,
                "retry_after": (datetime.now() - timedelta(seconds=1)).isoformat(),
            },
        )
        engine.tasks[future_task.id] = future_task
        engine.tasks[due_task.id] = due_task

        await engine._check_retry_tasks(allow_without_retry_after=False)

        assert future_task.status == TaskStatus.WAITING_RETRY
        assert due_task.status == TaskStatus.PENDING
        queued = await asyncio.wait_for(engine.queue.get(), timeout=1)
        assert queued.id == due_task.id

    @pytest.mark.asyncio
    async def test_retry_task_loaded_from_database_keeps_waiting_record_until_success(
        self,
        engine,
        db_session,
        monkeypatch,
    ):
        waiting_id = "waiting-retry-task-id"
        db_session.add(
            WaitingRetryTask(
                id=waiting_id,
                rjcode="RJ01455100",
                subtitle_folder="",
                work_title="限定特典",
                retry_reason="源站暂时不可用",
                retry_count=1,
                max_retry_count=10,
                retry_after=datetime.now() - timedelta(minutes=1),
                task_metadata={
                    "selected_resources": [{"relative_path": "bonus.png"}],
                    "source_action": "auto_retry_failed_resources",
                },
            )
        )

        db_session.commit()
        monkeypatch.setattr(database_module, "SessionLocal", lambda: db_session)

        retry_result = engine.retry_task(waiting_id)

        queued = await asyncio.wait_for(engine.queue.get(), timeout=1)
        assert retry_result == {"task_id": waiting_id, "superseded_task_id": ""}
        assert queued.id == waiting_id
        assert queued.task_metadata["waiting_retry_record_id"] == waiting_id
        assert db_session.query(WaitingRetryTask).filter_by(id=waiting_id).one()

    @pytest.mark.asyncio
    async def test_download_starts_when_processing_lane_is_full(self):
        engine = TaskEngine(max_concurrent=1, max_concurrent_downloads=1)
        Task.set_global_event_hook(None)
        active_processing_task = Task(
            task_type=TaskType.AUTO_PROCESS,
            source_path="/test/RJ00000001.zip",
            status=TaskStatus.PROCESSING,
        )
        blocked_processing_task = Task(
            task_type=TaskType.AUTO_PROCESS,
            source_path="/test/RJ00000002.zip",
        )
        download_task = Task(
            task_type=TaskType.BAIDU_NETDISK_DOWNLOAD,
            source_path="pan.baidu.com",
        )
        engine.tasks[active_processing_task.id] = active_processing_task
        engine.processing.add(active_processing_task.id)
        started = asyncio.Event()

        async def process_task(task):
            started.set()
            with task._set_state_silent():
                task.status = TaskStatus.COMPLETED
            engine.processing.discard(task.id)

        engine._process_task = process_task
        engine.tasks[blocked_processing_task.id] = blocked_processing_task
        engine.tasks[download_task.id] = download_task
        await engine.queue.put(blocked_processing_task)
        await engine.queue.put(download_task)
        worker = asyncio.create_task(engine._worker())
        try:
            await asyncio.wait_for(started.wait(), timeout=1)
        finally:
            engine._shutdown = True
            worker.cancel()
            with pytest.raises(asyncio.CancelledError):
                await worker

        assert download_task.status == TaskStatus.COMPLETED
        assert blocked_processing_task.status == TaskStatus.PENDING

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("active_type", "other_type"),
        [
            (TaskType.HTTP_DOWNLOAD, TaskType.BAIDU_NETDISK_DOWNLOAD),
            (TaskType.BAIDU_NETDISK_DOWNLOAD, TaskType.HTTP_DOWNLOAD),
        ],
    )
    async def test_http_and_baidu_lanes_do_not_block_each_other(
        self,
        active_type,
        other_type,
    ):
        engine = TaskEngine(max_concurrent=1, max_concurrent_downloads=1)
        Task.set_global_event_hook(None)
        active_download = Task(
            task_type=active_type,
            source_path="active-download",
            status=TaskStatus.PROCESSING,
        )
        blocked_download = Task(
            task_type=active_type,
            source_path="blocked-same-lane",
        )
        other_lane_task = Task(
            task_type=other_type,
            source_path="independent-lane",
        )
        for task in (active_download, blocked_download, other_lane_task):
            engine.tasks[task.id] = task
        engine.processing.add(active_download.id)
        started = asyncio.Event()

        async def process_task(task):
            with task._set_state_silent():
                task.status = TaskStatus.PROCESSING
            if task is other_lane_task:
                started.set()

        engine._process_task = process_task
        engine._enqueue_task_nowait(blocked_download)
        engine._enqueue_task_nowait(other_lane_task)
        worker = asyncio.create_task(engine._worker())
        try:
            await asyncio.wait_for(started.wait(), timeout=1)
            await asyncio.sleep(0.12)
        finally:
            engine._shutdown = True
            worker.cancel()
            with pytest.raises(asyncio.CancelledError):
                await worker

        assert other_lane_task.status == TaskStatus.PROCESSING
        assert other_lane_task.id in engine.processing
        assert blocked_download.status == TaskStatus.PENDING
        assert blocked_download.id not in engine.processing
        queued = list(engine.queue._queue)
        assert [task.id for task in queued].count(blocked_download.id) == 1
        assert blocked_download.task_metadata["lane"] == engine._task_lane(active_download)
        assert blocked_download.task_metadata["queue_reason"] == {
            "code": "lane_capacity",
            "lane": engine._task_lane(active_download),
            "running": 1,
            "limit": 1,
            "message": f"{engine._TASK_LANE_LABELS[engine._task_lane(active_download)]}任务通道已满，等待空闲槽位（1/1）",
        }
        json.dumps(blocked_download.task_metadata)

    def test_waiting_reason_hot_update_and_queue_rebuild_are_serializable_and_deduplicated(self):
        engine = TaskEngine(max_concurrent=1, max_concurrent_downloads=1)
        Task.set_global_event_hook(None)
        active = Task(
            task_type=TaskType.HTTP_DOWNLOAD,
            source_path="active",
            status=TaskStatus.PROCESSING,
        )
        waiting = Task(task_type=TaskType.HTTP_DOWNLOAD, source_path="waiting")
        engine.tasks[active.id] = active
        engine.tasks[waiting.id] = waiting
        engine.processing.add(active.id)

        # worker 因通道已满轮转回队列：保留 queue_reason，供任务中心展示在等哪条通道。
        engine._set_task_lane_wait(waiting, engine._task_lane_status(waiting))
        assert engine._enqueue_task_nowait(waiting, hold_wait_reason=True) is True
        assert engine.queue.qsize() == 1
        assert waiting.task_metadata["queue_reason"]["code"] == "lane_capacity"
        assert waiting.task_metadata["queue_reason"]["lane"] == "http_download"
        json.dumps(waiting.task_metadata)
        assert engine.get_task_lane_stats()["http_download"]["waiting_by_reason"] == {
            "lane_capacity": 1,
        }

        # 同一任务再次入队只替换旧队列项，不会产生第二条队列项。
        assert engine._enqueue_task_nowait(waiting, hold_wait_reason=True) is True
        assert engine.queue.qsize() == 1
        assert list(engine.queue._queue).count(waiting) == 1

        engine.update_task_priority(waiting.id, 1)
        assert engine.queue.qsize() == 1
        assert list(engine.queue._queue).count(waiting) == 1

        engine.set_task_lane_limits({"http_download": 2})
        assert engine._task_lane_has_capacity(waiting) is True
        engine._clear_task_lane_wait(waiting)
        assert waiting.task_metadata["lane"] == "http_download"
        assert "queue_reason" not in waiting.task_metadata
        http_stats = engine.get_task_lane_stats()["http_download"]
        assert http_stats["running"] == 1
        assert http_stats["limit"] == 2
        assert http_stats["pending"] == 1
        assert http_stats["label"] == "HTTP 外链"
        json.dumps(http_stats)

    def test_normal_enqueue_clears_stale_lane_wait_reason(self):
        """任务重新提交 / 重试入队后不能再显示成「在等上一个满通道」。"""
        engine = TaskEngine(max_concurrent=1, max_concurrent_downloads=1)
        Task.set_global_event_hook(None)
        active = Task(
            task_type=TaskType.BAIDU_NETDISK_DOWNLOAD,
            source_path="active",
            status=TaskStatus.PROCESSING,
        )
        waiting = Task(task_type=TaskType.BAIDU_NETDISK_DOWNLOAD, source_path="waiting")
        engine.tasks[active.id] = active
        engine.tasks[waiting.id] = waiting
        engine.processing.add(active.id)
        engine._set_task_lane_wait(waiting, engine._task_lane_status(waiting))
        assert "queue_reason" in waiting.task_metadata

        assert engine._enqueue_task_nowait(waiting) is True

        assert "queue_reason" not in waiting.task_metadata
        assert waiting.task_metadata["lane"] == "baidu_netdisk"
        json.dumps(waiting.task_metadata)

    def test_lane_stats_ignore_stale_queue_entries_of_cancelled_tasks(self):
        """已取消但还没被 worker 取走的队列项，不能算进等待数。"""
        engine = TaskEngine(max_concurrent=1, max_concurrent_downloads=1)
        Task.set_global_event_hook(None)
        cancelled = Task(task_type=TaskType.ASMR_SYNC_DOWNLOAD, source_path="cancelled")
        pending = Task(task_type=TaskType.ASMR_SYNC_DOWNLOAD, source_path="pending")
        for task in (cancelled, pending):
            engine.tasks[task.id] = task
            engine._enqueue_task_nowait(task)
        cancelled.status = TaskStatus.CANCELLED

        stats = engine.get_task_lane_stats()["asmr_sync"]

        assert stats["pending"] == 1
        assert stats["running"] == 0
        # 已取消项残留的 queue_reason 不能被算成「正在等待通道」。
        assert stats["waiting_by_reason"] == {}

    def test_lane_stats_waiting_reason_is_scoped_per_lane(self):
        """每个通道只报自己的等待原因；全局字典复制会让 HTTP 通道显示百度的等待计数。"""
        engine = TaskEngine(max_concurrent=1, max_concurrent_downloads=1)
        Task.set_global_event_hook(None)
        http_active = Task(task_type=TaskType.HTTP_DOWNLOAD, source_path="http-active", status=TaskStatus.PROCESSING)
        http_waiting = Task(task_type=TaskType.HTTP_DOWNLOAD, source_path="http-waiting")
        baidu_active = Task(task_type=TaskType.BAIDU_NETDISK_DOWNLOAD, source_path="baidu-active", status=TaskStatus.PROCESSING)
        baidu_waiting = Task(task_type=TaskType.BAIDU_NETDISK_DOWNLOAD, source_path="baidu-waiting")
        for task in (http_active, http_waiting, baidu_active, baidu_waiting):
            engine.tasks[task.id] = task
        engine.processing.update({http_active.id, baidu_active.id})
        engine._set_task_lane_wait(http_waiting, engine._task_lane_status(http_waiting))
        engine._set_task_lane_wait(baidu_waiting, engine._task_lane_status(baidu_waiting))
        engine._enqueue_task_nowait(http_waiting, hold_wait_reason=True)
        engine._enqueue_task_nowait(baidu_waiting, hold_wait_reason=True)

        stats = engine.get_task_lane_stats()

        assert stats["http_download"]["waiting_by_reason"] == {"lane_capacity": 1}
        assert stats["baidu_netdisk"]["waiting_by_reason"] == {"lane_capacity": 1}
        # ASMR / 处理通道没有等待项，必须是空字典而不是复制来的 {"lane_capacity": 2}。
        assert stats["asmr_sync"]["waiting_by_reason"] == {}
        assert stats["processing"]["waiting_by_reason"] == {}
        json.dumps(stats)

    def test_resume_after_pause_restores_priority_order(self):
        """暂停后恢复的任务要按 queue_priority 插回队列，不能排到低优先级任务后面。"""
        engine = TaskEngine(max_concurrent=1, max_concurrent_downloads=1)
        Task.set_global_event_hook(None)
        blocked = Task(task_type=TaskType.AUTO_PROCESS, source_path="blocked", status=TaskStatus.PROCESSING)
        engine.tasks[blocked.id] = blocked
        engine.processing.add(blocked.id)
        low = Task(task_type=TaskType.AUTO_PROCESS, source_path="low", metadata={"queue_priority": 500})
        mid = Task(task_type=TaskType.AUTO_PROCESS, source_path="mid", metadata={"queue_priority": 300})
        high = Task(task_type=TaskType.AUTO_PROCESS, source_path="high", metadata={"queue_priority": 1})
        for task in (low, mid, high):
            engine.tasks[task.id] = task
            engine._enqueue_task_nowait(task)
        # 高优先级任务此时被暂停（不在队列里），恢复后必须排到最前面。
        engine._purge_queued_task(high.id)
        engine.pause_task(high.id)
        assert high.status == TaskStatus.PAUSED

        engine.resume_task(high.id)

        order = [task.id for task in list(engine.queue._queue)]
        assert order == [high.id, mid.id, low.id]
        assert high.status == TaskStatus.PENDING

    @pytest.mark.parametrize(
        "terminal_status",
        [TaskStatus.COMPLETED, TaskStatus.FAILED, TaskStatus.CANCELLED],
    )
    def test_terminal_tasks_release_only_their_own_lane(self, terminal_status):
        engine = TaskEngine(max_concurrent=1, max_concurrent_downloads=1)
        Task.set_global_event_hook(None)
        http_task = Task(
            task_type=TaskType.HTTP_DOWNLOAD,
            source_path="http",
            status=terminal_status,
        )
        baidu_task = Task(
            task_type=TaskType.BAIDU_NETDISK_DOWNLOAD,
            source_path="baidu",
            status=TaskStatus.PROCESSING,
        )
        for task in (http_task, baidu_task):
            engine.tasks[task.id] = task
            engine.processing.add(task.id)

        engine._release_non_running_slots()

        assert http_task.id not in engine.processing
        assert baidu_task.id in engine.processing
        assert engine._task_lane_status(http_task)["has_capacity"] is True
        assert engine._task_lane_status(baidu_task)["has_capacity"] is False

    def test_global_event_hook_ignores_unregistered_temporary_task(self, engine, monkeypatch):
        calls = []
        monkeypatch.setattr(
            engine,
            "_write_task_runtime_to_redis",
            lambda task, reason="progress": calls.append(("redis", task.id, reason)),
        )
        monkeypatch.setattr(
            engine,
            "enqueue_task_center_item_snapshot",
            lambda task: calls.append(("snapshot", task.id)),
        )
        monkeypatch.setattr(
            "app.core.task_center_event_service.broadcast_task_center_changed",
            lambda task, reason="progress": calls.append(("broadcast", task.id, reason)),
        )
        temporary_task = Task(
            task_type=TaskType.METADATA,
            source_path="/tmp/RJ00000001",
        )

        temporary_task.update_progress(50, "临时元数据读取")
        assert calls == []

        engine.tasks[temporary_task.id] = temporary_task
        temporary_task.update_progress(60, "正式任务进度")
        assert [call[0] for call in calls] == ["redis", "snapshot", "broadcast"]

    @pytest.mark.asyncio
    async def test_retry_task_recovers_database_record_after_memory_task_failed(
        self,
        engine,
        db_session,
        monkeypatch,
    ):
        waiting_id = "failed-memory-waiting-id"
        failed_task = Task(
            task_type=TaskType.ASMR_SYNC_DOWNLOAD,
            source_path="",
            task_id=waiting_id,
            status=TaskStatus.FAILED,
            rjcode="RJ01455100",
        )
        engine.tasks[waiting_id] = failed_task
        db_session.add(
            WaitingRetryTask(
                id=waiting_id,
                rjcode="RJ01455100",
                subtitle_folder="",
                work_title="限定特典",
                retry_reason="源站暂时不可用",
                retry_count=1,
                max_retry_count=10,
                retry_after=datetime.now() - timedelta(minutes=1),
                task_metadata={"selected_resources": [{"relative_path": "bonus.png"}]},
            )
        )
        db_session.commit()
        monkeypatch.setattr(database_module, "SessionLocal", lambda: db_session)

        retry_result = engine.retry_task(waiting_id)

        queued = await asyncio.wait_for(engine.queue.get(), timeout=1)
        assert retry_result == {"task_id": waiting_id, "superseded_task_id": ""}
        assert queued.id == waiting_id
        assert queued is not failed_task
        assert queued.status == TaskStatus.PENDING
        assert engine.tasks[waiting_id] is queued

    def test_save_waiting_retry_task_reuses_engine_task_id(
        self,
        engine,
        db_session,
        monkeypatch,
    ):
        task = Task(
            task_type=TaskType.ASMR_SYNC_DOWNLOAD,
            source_path="",
            task_id="asmr-retry-task-id",
            status=TaskStatus.WAITING_RETRY,
            rjcode="RJ01455100",
            metadata={"selected_resources": [{"relative_path": "bonus.png"}]},
        )
        monkeypatch.setattr(database_module, "SessionLocal", lambda: db_session)
        monkeypatch.setattr(
            settings_module,
            "get_config",
            lambda: SimpleNamespace(asmr_sync=SimpleNamespace(max_retry_count=10)),
        )

        engine._save_waiting_retry_task(
            task,
            "",
            "限定特典",
            "源站暂时不可用",
            datetime.now() + timedelta(minutes=5),
        )

        row = db_session.query(WaitingRetryTask).filter_by(rjcode="RJ01455100").one()
        assert row.id == task.id
        assert row.task_metadata["origin_task_id"] == task.id
        assert row.task_metadata["waiting_retry_record_id"] == task.id

    @pytest.mark.asyncio
    async def test_retry_legacy_waiting_record_links_and_hides_original_task(
        self,
        engine,
        db_session,
        monkeypatch,
    ):
        original_id = "original-failed-task-id"
        waiting_id = "legacy-waiting-record-id"
        session_id = "legacy-download-session-id"
        original_task = Task(
            task_type=TaskType.ASMR_SYNC_DOWNLOAD,
            source_path="",
            task_id=original_id,
            status=TaskStatus.FAILED,
            rjcode="RJ01455100",
        )
        engine.tasks[original_id] = original_task
        db_session.add(
            database_module.ASMRDownloadSession(
                id=session_id,
                rjcode="RJ01455100",
                task_id=original_id,
            )
        )
        db_session.add(
            WaitingRetryTask(
                id=waiting_id,
                rjcode="RJ01455100",
                subtitle_folder="",
                work_title="限定特典",
                retry_reason="下载失败",
                retry_count=1,
                max_retry_count=10,
                retry_after=datetime.now() - timedelta(minutes=1),
                task_metadata={
                    "session_id": session_id,
                    "selected_resources": [{"relative_path": "_096.png"}],
                },
            )
        )
        db_session.commit()
        # 生产代码会 db.close()；必须给它独立 Session（SAVEPOINT 加入外层事务），
        # 不能把测试会话本体交出去，否则 re-query 时对象已脱离 Session。
        monkeypatch.setattr(
            database_module,
            "SessionLocal",
            _session_factory_on_test_transaction(db_session),
        )

        retry_result = engine.retry_task(waiting_id)

        queued = await asyncio.wait_for(engine.queue.get(), timeout=1)
        assert retry_result == {
            "task_id": waiting_id,
            "superseded_task_id": original_id,
        }
        assert queued.task_metadata["retry_failed_task_id"] == original_id
        assert queued.task_metadata["retry_from_task_id"] == original_id
        assert original_task.task_metadata["superseded_by_task_id"] == waiting_id
        assert original_task.task_metadata["hidden_in_task_lists"] is True
        persisted = db_session.query(WaitingRetryTask).filter_by(id=waiting_id).one()
        assert persisted.task_metadata["origin_task_id"] == original_id
        assert persisted.task_metadata["retry_failed_task_id"] == original_id
    
    @pytest.mark.asyncio
    async def test_submit_task(self, engine, sample_task):
        """测试提交任务"""
        task_id = await engine.submit(sample_task)
        
        assert task_id is not None
        assert sample_task.id == task_id
        assert len(engine.tasks) == 1
        assert engine.tasks[task_id] == sample_task
        engine.persist_task_snapshot.assert_called_once_with(sample_task)

    @pytest.mark.asyncio
    async def test_submit_auto_process_file_does_not_start_background_precheck(self, engine, sample_task, tmp_path, monkeypatch):
        """提交阶段不再启动低优先级清单预热，避免抢占 inspect 单槽。"""
        source = tmp_path / "RJ00000001.zip"
        source.write_bytes(b"dummy")
        sample_task.source_path = str(source)
        calls = []

        def fake_start_background_precheck(extract_service, task, *, label=None):
            calls.append((task.id, label))
            return None

        monkeypatch.setattr(engine, "_start_background_archive_precheck", fake_start_background_precheck)

        await engine.submit(sample_task)

        assert calls == []

    @pytest.mark.asyncio
    async def test_background_precheck_reuses_existing_task(self, engine, sample_task, tmp_path):
        """同一任务已经有后台预热时，不重复启动第二个 7zz l。"""
        source = tmp_path / "RJ00000002.zip"
        source.write_bytes(b"dummy")
        sample_task.source_path = str(source)
        started = 0

        class FakeExtractService:
            async def precheck_archive(self, task):
                nonlocal started
                started += 1
                await asyncio.sleep(0)
                return None

        first = engine._start_background_archive_precheck(FakeExtractService(), sample_task, label="RJ00000002")
        second = engine._start_background_archive_precheck(FakeExtractService(), sample_task, label="RJ00000002")

        assert first is second
        await first
        assert started == 1
    
    @pytest.mark.asyncio
    async def test_get_task(self, engine, sample_task):
        """测试获取任务"""
        await engine.submit(sample_task)
        
        retrieved = engine.get_task(sample_task.id)
        assert retrieved == sample_task
    
    @pytest.mark.asyncio
    async def test_get_pending_tasks(self, engine):
        """测试获取待处理任务"""
        # 创建多个任务
        for i in range(3):
            task = Task(
                task_type=TaskType.AUTO_PROCESS,
                source_path=f"/test/file{i}.zip"
            )
            await engine.submit(task)
        
        pending = engine.get_pending_tasks()
        assert len(pending) == 3
    
    def test_task_start(self, sample_task):
        """测试任务开始"""
        sample_task.start()
        
        assert sample_task.status == TaskStatus.PROCESSING
        assert sample_task.started_at is not None
        assert sample_task.current_step == "处理中"
    
    def test_task_complete(self, sample_task):
        """测试任务完成"""
        sample_task.start()
        sample_task.complete()
        
        assert sample_task.status == TaskStatus.COMPLETED
        assert sample_task.completed_at is not None
        assert sample_task.progress == 100
    
    def test_task_fail(self, sample_task):
        """测试任务失败"""
        sample_task.start()
        sample_task.fail("测试错误")
        
        assert sample_task.status == TaskStatus.FAILED
        assert sample_task.error_message == "测试错误"
        assert sample_task.completed_at is not None
    
    def test_task_pause_resume(self, sample_task):
        """测试任务暂停和恢复"""
        sample_task.start()
        sample_task.pause()
        
        assert sample_task.status == TaskStatus.PAUSED
        
        sample_task.resume()
        assert sample_task.status == TaskStatus.PROCESSING
    
    @pytest.mark.asyncio
    async def test_pause_task_by_id(self, engine, sample_task):
        """测试通过ID暂停任务"""
        await engine.submit(sample_task)
        sample_task.start()
        
        engine.pause_task(sample_task.id)
        assert sample_task.status == TaskStatus.PAUSED
    
    @pytest.mark.asyncio
    async def test_cancel_task(self, engine, sample_task):
        """测试取消任务"""
        await engine.submit(sample_task)
        
        engine.cancel_task(sample_task.id)
        assert sample_task.is_cancelled() is True
    
    def test_task_update_progress(self, sample_task):
        """测试更新进度"""
        sample_task.update_progress(50, "测试中")
        
        assert sample_task.progress == 50
        assert sample_task.current_step == "测试中"

    def test_task_update_progress_throttles_duplicate_events(self, sample_task):
        """高频重复进度只更新当前状态，不重复刷 progress_log / 任务中心事件。"""
        events = []
        sample_task.set_event_hook(lambda task, reason: events.append((task.progress, reason)))

        sample_task.update_progress(50, "下载中")
        sample_task.update_progress(50, "下载中 1.2MB/s")

        assert sample_task.progress == 50
        assert sample_task.current_step == "下载中 1.2MB/s"
        assert len(sample_task.task_metadata["progress_log"]) == 1
        assert events == [(50, "progress")]

    def test_task_update_progress_keeps_same_percent_stage_change(self, sample_task):
        """同百分比的真实阶段切换不能被进度节流吞掉。"""
        events = []
        sample_task.set_event_hook(lambda task, reason: events.append((task.current_step, reason)))

        sample_task.update_progress(50, "下载中")
        sample_task.update_progress(50, "校验文件")

        messages = [item["message"] for item in sample_task.task_metadata["progress_log"]]
        assert messages == ["下载中", "校验文件"]
        assert events == [("下载中", "progress"), ("校验文件", "progress")]

    def test_task_update_progress_throttles_numeric_refresh_with_same_base_step(self, sample_task):
        """同阶段的速度/数量刷新仍然节流，降低 metadata 写入和 SSE 风暴。"""
        events = []
        sample_task.set_event_hook(lambda task, reason: events.append((task.current_step, reason)))

        sample_task.update_progress(50, "上传中 1.2MB/s")
        sample_task.update_progress(50, "上传中 1.8MB/s")

        messages = [item["message"] for item in sample_task.task_metadata["progress_log"]]
        assert messages == ["上传中 1.2MB/s"]
        assert sample_task.current_step == "上传中 1.8MB/s"
        assert events == [("上传中 1.2MB/s", "progress")]

    def test_task_update_progress_always_records_terminal_step(self, sample_task):
        """终态进度不能被节流吞掉。"""
        sample_task.update_progress(99, "下载中")
        sample_task.update_progress(100, "完成")

        messages = [item["message"] for item in sample_task.task_metadata["progress_log"]]
        assert messages[-1] == "完成"
        assert sample_task.progress == 100

    def test_compact_progress_log_for_persistence_keeps_key_steps(self):
        """落库压缩只压缩副本，并保留首尾与关键节点。"""
        logs = [
            {
                "message": f"下载中 {index}",
                "progress": index % 100,
                "level": "info",
            }
            for index in range(40)
        ]
        logs[20] = {"message": "等待人工确认", "progress": 50, "level": "warning"}
        logs[-1] = {"message": "完成", "progress": 100, "level": "success"}
        metadata = {"progress_log": logs, "download_files": [{"name": "a.zip"}]}

        compacted = Task.compact_progress_log_for_persistence(metadata, TaskStatus.COMPLETED)

        assert len(metadata["progress_log"]) == 40
        assert len(compacted["progress_log"]) <= 24
        messages = [item["message"] for item in compacted["progress_log"]]
        assert "下载中 0" in messages
        assert "等待人工确认" in messages
        assert messages[-1] == "完成"
        assert compacted["progress_log_compacted"]["original_count"] == 40
        assert compacted["download_files"] == [{"name": "a.zip"}]
    
    @pytest.mark.asyncio
    async def test_wait_if_paused(self, sample_task):
        """测试暂停等待"""
        sample_task.start()
        sample_task.pause()
        
        # 在后台恢复任务
        async def resume_later():
            await asyncio.sleep(0.1)
            sample_task.resume()
        
        asyncio.create_task(resume_later())
        
        # 应该在一段时间后恢复
        await asyncio.wait_for(sample_task.wait_if_paused(), timeout=1.0)
        
        assert sample_task.status == TaskStatus.PROCESSING
    
    def test_add_progress_callback(self, engine):
        """测试添加进度回调"""
        callback = Mock()
        engine.add_progress_callback(callback)
        
        assert callback in engine._progress_callbacks

    @pytest.mark.asyncio
    async def test_archive_source_file_enqueues_exe_e_volumes_group(
        self,
        engine,
        tmp_path,
        db_session,
        monkeypatch,
    ):
        """归档 .exe + .eNN 分卷时，延后归档作业冻结整组清单，且不立即移动源文件。"""
        source_dir = tmp_path / "input"
        processed_dir = tmp_path / "processed"
        source_dir.mkdir()
        processed_dir.mkdir()
        exe = source_dir / "RJ01629292.exe"
        e01 = source_dir / "RJ01629292.e01"
        e02 = source_dir / "RJ01629292.e02"
        exe.write_bytes(b"x" * 700)
        e01.write_bytes(b"y" * 701)
        e02.write_bytes(b"z" * 123)

        monkeypatch.setattr(
            settings_module,
            "get_config",
            lambda: SimpleNamespace(
                storage=SimpleNamespace(
                    input_path=str(source_dir),
                    processed_archives_path=str(processed_dir),
                    temp_path=str(tmp_path / "temp"),
                    library_path=str(tmp_path / "library"),
                    existing_folders_path=str(tmp_path / "existing"),
                )
            ),
        )

        def fake_get_db():
            yield db_session

        monkeypatch.setattr(database_module, "get_db", fake_get_db)
        monkeypatch.setattr(
            "app.core.task_center_event_service.broadcast_processed_archive_changed",
            lambda *_args, **_kwargs: None,
        )

        task = Task(task_type=TaskType.AUTO_PROCESS, source_path=str(exe), task_id="archive-size-task")

        result = await engine._archive_source_file(task)

        assert result is not None
        assert result.get("volume_count") == 3, "入队时应冻结整组分卷清单"
        job = (
            db_session.query(DeferredArchiveJob)
            .filter_by(task_id="archive-size-task")
            .order_by(DeferredArchiveJob.created_at.desc())
            .first()
        )
        assert job is not None, "延后归档应写入持久化作业"
        assert len(job.source_manifest or []) == 3
        assert exe.exists(), "延后归档只入队，不立即移动源文件"
        assert list(processed_dir.iterdir()) == []

    def test_extract_subtask_conflict_source_moves_to_stable_conflicts_dir(self, engine, tmp_path, monkeypatch):
        temp_root = tmp_path / "temp"
        library_root = tmp_path / "library"
        holder = temp_root / "RJ00000011_subtask_parent"
        source = holder / "RJ00000011"
        source.mkdir(parents=True)
        (source / "track.wav").write_bytes(b"data")
        library_root.mkdir()

        monkeypatch.setattr(
            settings_module,
            "get_config",
            lambda: SimpleNamespace(storage=SimpleNamespace(library_path=str(library_root))),
        )

        task = Task(
            task_type=TaskType.PROCESS_EXISTING_FOLDER,
            source_path=str(source),
            metadata={
                "is_extract_subtask": True,
                "extract_subtask_temp_holder": str(holder),
            },
        )

        classifier = SimpleNamespace(_move_with_rename=lambda src, dst: shutil.move(src, os.path.join(dst, os.path.basename(src))))

        stable_path = asyncio.run(engine._stabilize_extract_subtask_conflict_source(task, str(source), classifier))

        assert stable_path.startswith(str(library_root / "_conflicts"))
        assert os.path.exists(stable_path)
        assert not os.path.exists(source)
        assert task.source_path == stable_path
        assert task.output_path == stable_path

        task.status = TaskStatus.WAITING_MANUAL
        asyncio.run(engine._cleanup_failed_task(task))

        assert os.path.exists(stable_path)
        assert not os.path.exists(holder)

    def test_rewrite_active_conflict_new_path_for_extract_subtask(self, engine, db_session, monkeypatch):
        old_path = "/tmp/RJ00000011_subtask_parent/RJ00000011"
        new_path = "/library/_conflicts/RJ00000011"

        db_session.add(
            ConflictWork(
                id="conflict-1",
                task_id="task-1",
                rjcode="RJ00000011",
                conflict_type="DUPLICATE",
                existing_path="/library/RJ00000011",
                new_path=old_path,
                new_metadata={},
                status="PENDING",
            )
        )
        db_session.commit()

        def fake_get_db():
            yield db_session

        monkeypatch.setattr(database_module, "get_db", fake_get_db)

        updated = engine._rewrite_active_conflict_new_path("task-1", old_path, new_path)

        row = db_session.query(ConflictWork).filter(ConflictWork.id == "conflict-1").one()
        assert updated == 1
        assert row.new_path == new_path
        assert row.new_metadata["new_path_recovered_from"] == old_path

    def test_recover_stale_processing_tasks_marks_waiting_retry(self, engine, db_session, monkeypatch):
        """启动时把没有内存运行态的旧 processing 快照恢复为可重试。"""
        stale_time = datetime.now() - timedelta(hours=2)
        fresh_time = datetime.now()
        engine.stale_processing_seconds = 60
        stale_task_id = "stale-task"
        fresh_task_id = "fresh-task"

        db_session.add(TaskRecord(
            id=stale_task_id,
            type=TaskType.AUTO_PROCESS.value,
            status=TaskStatus.PROCESSING.value,
            source_path="/tmp/stale.zip",
            progress=38,
            current_step="预检中",
            started_at=stale_time,
            task_metadata={"existing": True},
        ))
        db_session.add(TaskRecord(
            id=fresh_task_id,
            type=TaskType.AUTO_PROCESS.value,
            status=TaskStatus.PROCESSING.value,
            source_path="/tmp/fresh.zip",
            progress=38,
            current_step="预检中",
            started_at=fresh_time,
            task_metadata={},
        ))
        db_session.add(TaskCenterItem(
            item_id="engine:stale-task",
            engine_task_id=stale_task_id,
            domain="extract",
            status=TaskStatus.PROCESSING.value,
            kind="auto_process",
            title="旧任务",
            payload_json={
                "engine_task_id": stale_task_id,
                "status": TaskStatus.PROCESSING.value,
                "details": {"metadata": {"foo": "bar"}},
            },
            updated_at=stale_time,
        ))
        db_session.commit()

        monkeypatch.setattr(database_module, "SessionLocal", lambda: db_session)

        recovered = engine.recover_stale_processing_tasks()
        db_session.flush()

        stale_row = db_session.query(TaskRecord).filter(TaskRecord.id == stale_task_id).one()
        fresh_row = db_session.query(TaskRecord).filter(TaskRecord.id == fresh_task_id).one()
        stale_item = db_session.query(TaskCenterItem).filter(TaskCenterItem.item_id == "engine:stale-task").one()

        assert recovered == 1
        assert stale_row.status == TaskStatus.WAITING_RETRY.value
        assert stale_row.current_step.startswith("等待重试")
        assert stale_row.task_metadata["stale_processing_recovered"] is True
        assert fresh_row.status == TaskStatus.PROCESSING.value
        assert stale_item.status == TaskStatus.WAITING_RETRY.value
        assert stale_item.payload_json["status"] == TaskStatus.WAITING_RETRY.value
        assert stale_item.payload_json["details"]["metadata"]["stale_processing_recovered"] is True

    def test_task_snapshot_version_skips_unchanged_running_task(self, engine, sample_task):
        """运行中任务同一快照版本重复持久化时可以跳过 SQLite 写入。"""
        sample_task.start()
        sample_task.update_progress(30, "下载中")
        version_key = engine._task_snapshot_version_key(sample_task)

        assert engine._should_persist_task_snapshot(sample_task, version_key) is True

        engine._persisted_task_snapshot_versions[sample_task.id] = version_key

        assert engine._should_persist_task_snapshot(sample_task, version_key) is False

    def test_task_snapshot_version_persists_after_in_place_metadata_change(self, engine, sample_task):
        """metadata 原地变化必须继续落库，业务链路不一定会调用 touch_metadata。"""
        sample_task.start()
        version_key = engine._task_snapshot_version_key(sample_task)
        engine._persisted_task_snapshot_versions[sample_task.id] = version_key

        sample_task.task_metadata["download_runtime"] = {"completed_files": 1}
        next_version_key = engine._task_snapshot_version_key(sample_task)

        assert next_version_key != version_key
        assert engine._should_persist_task_snapshot(sample_task, next_version_key) is True

    def test_task_snapshot_version_always_persists_terminal_task(self, engine, sample_task):
        """终态任务重复调用仍允许落库，保证完成/失败/取消快照不会被节流吞掉。"""
        sample_task.start()
        sample_task.complete()
        version_key = engine._task_snapshot_version_key(sample_task)
        engine._persisted_task_snapshot_versions[sample_task.id] = version_key

        assert engine._should_persist_task_snapshot(sample_task, version_key) is True

    def _stub_dlsite_resume_finalizers(self, engine, monkeypatch):
        monkeypatch.setattr(engine, "_notify_progress", AsyncMock())
        monkeypatch.setattr(engine, "_write_task_runtime_to_redis", Mock())
        monkeypatch.setattr(engine, "_archive_source_file", AsyncMock())
        monkeypatch.setattr(engine, "_record_problem_work_for_task_failure", Mock())
        monkeypatch.setattr(engine, "_remove_waiting_retry_task", Mock())
        for name in (
            "_resolve_retry_extract_conflict",
            "_resolve_completed_failure_followups",
            "_finalize_conflict_resolution_task",
            "_finalize_reprocessed_archive",
            "unmark_rjcode_processing",
        ):
            monkeypatch.setattr(engine, name, Mock())
        monkeypatch.setattr(engine, "_cleanup_task_temp_extract_path", AsyncMock())
        monkeypatch.setattr(engine, "_cleanup_failed_task", AsyncMock())
        monkeypatch.setattr(
            "app.core.circle_completion_service.get_circle_completion_service",
            lambda: SimpleNamespace(sync_owned_for_rj=AsyncMock()),
        )
        monkeypatch.setattr("app.core.activity_log_service.log_task_lifecycle_event", Mock())
        monkeypatch.setattr("app.core.task_notification_service.enqueue_notification_check", AsyncMock())
        monkeypatch.setattr("app.core.task_center_event_service.broadcast_task_center_changed", Mock())

    @pytest.mark.asyncio
    async def test_dlsite_network_resume_reuses_output_and_skips_extract(
        self,
        engine,
        tmp_path,
        monkeypatch,
    ):
        source = tmp_path / "RJ01689866(1029).7z"
        source.write_bytes(b"archive")
        output = tmp_path / "library" / "RJ01689866"
        output.mkdir(parents=True)
        (output / "track.wav").write_bytes(b"audio")
        task = Task(
            TaskType.AUTO_PROCESS,
            str(source),
            output_path=str(output),
            task_id="task-dlsite-resume-success",
            status=TaskStatus.WAITING_MANUAL,
            metadata={
                "rjcode": "RJ01689866",
                "dlsite_network_paused": True,
                "resume_from_stage": "dlsite_network",
            },
            rjcode="RJ01689866",
        )
        engine.tasks[task.id] = task
        self._stub_dlsite_resume_finalizers(engine, monkeypatch)
        monkeypatch.setattr(
            settings_module,
            "get_config",
            lambda: SimpleNamespace(auto_process=SimpleNamespace(archive=True)),
        )
        fetch = AsyncMock(return_value={
            "rjcode": "RJ01689866",
            "work_name": "网络恢复后的完整标题",
            "metadata_verification_status": "verified",
        })
        clear_failure = Mock()
        monkeypatch.setattr("app.core.metadata_service.MetadataService.fetch", fetch)
        monkeypatch.setattr("app.core.dlsite_service.clear_dlsite_transport_failure", clear_failure)
        monkeypatch.setattr(engine, "_dlsite_transport_failure_reason", Mock(return_value=""))
        extract = AsyncMock(side_effect=AssertionError("DLsite 续跑不能重新解压"))
        classify = AsyncMock(side_effect=AssertionError("DLsite 续跑不能重新分类移动"))
        monkeypatch.setattr("app.core.extract_service.ExtractService.extract", extract)
        monkeypatch.setattr("app.core.classifier.SmartClassifier.classify_and_move", classify)

        resumed = await engine.retry_dlsite_network_paused_task(task.id)
        assert resumed is task
        assert task.status == TaskStatus.PENDING
        assert engine.queue.qsize() == 1
        assert engine.queue.get_nowait() is task

        await engine._process_task(task)

        assert task.status == TaskStatus.COMPLETED
        assert task.output_path == str(output)
        assert (output / "track.wav").read_bytes() == b"audio"
        assert "dlsite_network_paused" not in task.task_metadata
        assert "resume_from_stage" not in task.task_metadata
        assert task.task_metadata["work_name"] == "网络恢复后的完整标题"
        fetch.assert_awaited_once_with(str(output), task, force_refresh=True)
        clear_failure.assert_called_once_with()
        engine._archive_source_file.assert_awaited_once_with(task)
        extract.assert_not_awaited()
        classify.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_repeated_dlsite_network_retry_preserves_output_without_extract(
        self,
        engine,
        tmp_path,
        monkeypatch,
    ):
        source = tmp_path / "RJ01689866(1029).7z"
        source.write_bytes(b"archive")
        output = tmp_path / "library" / "RJ01689866"
        output.mkdir(parents=True)
        (output / "track.wav").write_bytes(b"audio")
        task = Task(
            TaskType.AUTO_PROCESS,
            str(source),
            output_path=str(output),
            task_id="task-dlsite-resume-still-offline",
            status=TaskStatus.WAITING_MANUAL,
            metadata={
                "rjcode": "RJ01689866",
                "dlsite_network_paused": True,
                "resume_from_stage": "dlsite_network",
            },
            rjcode="RJ01689866",
        )
        engine.tasks[task.id] = task
        self._stub_dlsite_resume_finalizers(engine, monkeypatch)
        monkeypatch.setattr(
            settings_module,
            "get_config",
            lambda: SimpleNamespace(auto_process=SimpleNamespace(archive=True)),
        )
        fetch = AsyncMock(return_value={
            "rjcode": "RJ01689866",
            "metadata_source": "minimal",
        })
        monkeypatch.setattr("app.core.metadata_service.MetadataService.fetch", fetch)
        monkeypatch.setattr("app.core.dlsite_service.clear_dlsite_transport_failure", Mock())
        monkeypatch.setattr(
            engine,
            "_dlsite_transport_failure_reason",
            Mock(return_value="DNS 解析失败"),
        )
        extract = AsyncMock(side_effect=AssertionError("第二次重试也不能重新解压"))
        monkeypatch.setattr("app.core.extract_service.ExtractService.extract", extract)

        for expected_retry_count in (1, 2):
            resumed = await engine.retry_dlsite_network_paused_task(task.id)
            assert resumed is task
            assert engine.queue.get_nowait() is task
            await engine._process_task(task)
            assert task.id == "task-dlsite-resume-still-offline"
            assert task.status == TaskStatus.WAITING_MANUAL
            assert task.task_metadata["dlsite_network_paused"] is True
            assert task.task_metadata["dlsite_network_retry_count"] == expected_retry_count
            assert task.output_path == str(output)
            assert (output / "track.wav").read_bytes() == b"audio"

        assert fetch.await_count == 2
        extract.assert_not_awaited()
        engine._archive_source_file.assert_not_awaited()


@pytest.mark.asyncio
async def test_cleanup_failed_task_keeps_partial_download_batch_dir(tmp_path):
    """下载类任务部分失败时不能整目录清理，否则已成功落盘的条目会被一起删掉。"""
    engine = TaskEngine(max_concurrent=1)
    batch_dir = tmp_path / "百度网盘_20261023_123447"
    batch_dir.mkdir()
    (batch_dir / "RJ01675700.zip").write_bytes(b"ok")

    for task_type in (
        TaskType.BAIDU_NETDISK_DOWNLOAD,
        TaskType.HTTP_DOWNLOAD,
        TaskType.ASMR_SYNC_DOWNLOAD,
    ):
        task = Task(
            task_type=task_type,
            source_path="pan.baidu.com",
            output_path=str(batch_dir),
            metadata={"partial_success": True},
            status=TaskStatus.FAILED,
        )
        await engine._cleanup_failed_task(task)
        assert (batch_dir / "RJ01675700.zip").exists(), task_type

    # 非下载类任务仍然按原逻辑清理自己的失败产物
    regular_dir = tmp_path / "temp_extract"
    regular_dir.mkdir()
    (regular_dir / "leftover.bin").write_bytes(b"x")
    regular_task = Task(
        task_type=TaskType.FILTER,
        source_path="/test/file.zip",
        output_path=str(regular_dir),
        status=TaskStatus.FAILED,
    )
    await engine._cleanup_failed_task(regular_task)
    assert not regular_dir.exists()
