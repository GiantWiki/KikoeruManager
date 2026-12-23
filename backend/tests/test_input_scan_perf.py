"""输入目录扫描不应为每个文件重复遍历全量任务。"""

from __future__ import annotations

import asyncio
import threading
from types import SimpleNamespace

import pytest

from app.api import routes as routes_module
from app.core.file_processor import FileProcessor


def test_scan_builds_active_task_paths_once(monkeypatch, tmp_path):
    input_dir = tmp_path / "input"
    input_dir.mkdir()
    active_path = str(input_dir / "active.zip")
    engine_calls: list[int] = []
    task = SimpleNamespace(
        id="active-task",
        source_path=active_path,
        status=SimpleNamespace(value="pending"),
    )

    class _Engine:
        def get_all_tasks(self):
            engine_calls.append(1)
            return [task]

    class _Watcher:
        pending_files = set()

        def _is_file_processed(self, _path):
            return False

        def _mark_file_processed(self, _path, failure=False):
            return None

    class _Processor:
        async def process_directory(self, directory, **kwargs):
            is_processed = kwargs["is_processed"]
            assert is_processed(active_path) is True
            assert is_processed(str(input_dir / "new.zip")) is False
            assert is_processed(str(input_dir / "other.zip")) is False
            kwargs["report"]["requested_count"] = 2
            return []

    config = SimpleNamespace(
        storage=SimpleNamespace(input_path=str(input_dir)),
        watcher=SimpleNamespace(auto_classify=False),
    )
    monkeypatch.setattr(routes_module, "get_config", lambda: config)
    monkeypatch.setattr(routes_module, "get_watcher", lambda: _Watcher())
    monkeypatch.setattr(routes_module, "get_file_processor", lambda: _Processor())
    monkeypatch.setattr(routes_module, "get_task_engine", lambda: _Engine())
    monkeypatch.setattr(
        "app.core.activity_log_service.log_import_batch_start_result",
        lambda *_args, **_kwargs: None,
    )

    result = asyncio.run(routes_module._scan_and_create_tasks())

    assert len(engine_calls) == 1
    assert result["found_count"] == 0


@pytest.mark.asyncio
async def test_process_directory_checks_claims_only_for_archives_and_offloads_detection(
    monkeypatch, tmp_path,
):
    (tmp_path / "plain.txt").write_text("not an archive", encoding="utf-8")
    (tmp_path / "pack.zip").write_bytes(b"x" * 2048)
    processor = FileProcessor()
    loop_thread = threading.get_ident()
    archive_threads: dict[str, int] = {}

    def fake_is_archive(path):
        name = str(path).rsplit("\\", 1)[-1].rsplit("/", 1)[-1]
        archive_threads[name] = threading.get_ident()
        return name.endswith(".zip")

    class _Deferred:
        def __init__(self):
            self.claimed_checks: list[str] = []

        async def is_source_claimed(self, path):
            self.claimed_checks.append(str(path).rsplit("\\", 1)[-1].rsplit("/", 1)[-1])
            return False

    deferred = _Deferred()
    created_tasks: list[object] = []

    async def fake_process_file(path, **_kwargs):
        task = SimpleNamespace(id="task-1", source_path=str(path))
        created_tasks.append(task)
        return task

    monkeypatch.setattr(processor, "is_archive", fake_is_archive)
    monkeypatch.setattr(processor, "detect_volume_set", lambda _path: None)
    monkeypatch.setattr(processor, "process_file", fake_process_file)
    monkeypatch.setattr(
        "app.core.file_processor.get_deferred_archive_service",
        lambda: deferred,
    )

    tasks = await processor.process_directory(str(tmp_path), auto_classify=False)

    assert [task.id for task in tasks] == ["task-1"]
    assert deferred.claimed_checks == ["pack.zip"]
    assert set(archive_threads) == {"plain.txt", "pack.zip"}
    assert all(thread_id != loop_thread for thread_id in archive_threads.values())
