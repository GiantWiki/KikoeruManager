"""下载临时文件不得反复进入本地库存索引的回归测试。"""

from __future__ import annotations

import os
import time
from types import SimpleNamespace

import pytest
from watchdog.events import (
    DirMovedEvent,
    FileCreatedEvent,
    FileDeletedEvent,
    FileModifiedEvent,
    FileMovedEvent,
)

import app.core.library_index.watcher_driver as watcher_module
from app.core.library_index.local_scanner import LocalScanner
from app.core.library_index.watcher_driver import LibraryIndexWatcherDriver


class _RecordingRedis:
    def __init__(self) -> None:
        self.upserts = []
        self.removals = []

    def upsert_library_index_dirty_paths_sync(self, library_id, paths, **_kwargs):
        self.upserts.append((library_id, list(paths)))

    def remove_library_index_dirty_paths_sync(self, library_id, paths, **kwargs):
        self.removals.append((library_id, list(paths), kwargs))


class _RecordingMutationService:
    def __init__(self) -> None:
        self.prepared = []
        self.finalized = []

    def should_suppress_watcher(self, _library_id, _relative_path):
        return False

    def prepare(self, **kwargs):
        self.prepared.append(kwargs)
        return SimpleNamespace(operation_id=f"watcher-test-{len(self.prepared)}")

    def mark_filesystem_started(self, _operation_id):
        return None

    def finalize(self, operation_id, **kwargs):
        self.finalized.append((operation_id, kwargs))
        return {"operation_id": operation_id}

    def mark_reconcile_required(self, _operation_id, error):
        raise AssertionError(f"测试中的 reconcile 不应失败: {error}")


@pytest.fixture
def watcher_env(tmp_path, monkeypatch):
    root = tmp_path / "library"
    root.mkdir()
    redis = _RecordingRedis()
    mutation = _RecordingMutationService()
    monkeypatch.setattr(watcher_module, "get_redis_service", lambda: redis)
    monkeypatch.setattr(
        watcher_module,
        "get_library_index_mutation_service",
        lambda: mutation,
    )
    driver = LibraryIndexWatcherDriver()
    library_id = "library-download-temp"
    driver._roots[library_id] = str(root)
    handler = watcher_module._InventoryEventHandler(driver, library_id, str(root))
    return SimpleNamespace(
        root=root,
        redis=redis,
        mutation=mutation,
        driver=driver,
        handler=handler,
        library_id=library_id,
    )


def _dispatch_pending(env):
    paths = list(env.driver._dirty.get(env.library_id, {}))
    env.driver._dirty.pop(env.library_id, None)
    if paths:
        env.driver._dispatch(env.library_id, paths)
    return [
        effect
        for _operation_id, kwargs in env.mutation.finalized
        for effect in kwargs["actual_effects_by_library"][env.library_id]
    ]


def _scan_effect(env, effect):
    target = env.root.joinpath(*effect["relative_path"].split("/"))
    return list(LocalScanner().scan_subtree(env.library_id, str(env.root), str(target)))


def test_active_part_and_control_paths_never_create_reconcile_effects(watcher_env):
    root = watcher_env.root
    work = root / "circle" / "RJ01711920"
    work.mkdir(parents=True)
    part = work / "RJ01711920.zip.part"
    sidecar = work / "RJ01711920.zip.aria2"
    rpc = root / ".aria2-rpc"
    staging_file = root / ".baidu-netdisk-staging" / "task-1" / "payload.bin"
    staging_file.parent.mkdir(parents=True)
    for path in (part, sidecar, rpc, staging_file):
        path.write_bytes(b"partial")
        watcher_env.handler.on_any_event(FileCreatedEvent(str(path)))
        watcher_env.handler.on_any_event(FileModifiedEvent(str(path)))

    assert _dispatch_pending(watcher_env) == []
    assert watcher_env.redis.upserts == []

    # Redis 恢复或业务直调可能绕过事件入口，dispatch 自身也必须拒绝这些路径。
    watcher_env.driver._dispatch(
        watcher_env.library_id,
        [str(part), str(sidecar), str(rpc), str(staging_file)],
    )
    assert watcher_env.mutation.prepared == []


def test_aria2_delete_reconciles_target_with_final_size(watcher_env):
    target = watcher_env.root / "RJ01743695" / "RJ01743695.zip"
    target.parent.mkdir()
    sidecar = target.with_name(target.name + ".aria2")
    final_payload = b"final-complete-archive"
    target.write_bytes(b"partial")
    sidecar.write_bytes(b"active")

    watcher_env.handler.on_any_event(FileModifiedEvent(str(target)))
    # 事件确实被接收并登记为 dirty，只是 dispatch 阶段因活跃 sidecar 抑制。
    assert watcher_env.redis.upserts[-1] == (
        watcher_env.library_id,
        ["RJ01743695/RJ01743695.zip"],
    )
    assert _dispatch_pending(watcher_env) == []
    assert watcher_env.mutation.prepared == []

    target.write_bytes(final_payload)
    sidecar.unlink()
    watcher_env.handler.on_any_event(FileDeletedEvent(str(sidecar)))
    effects = _dispatch_pending(watcher_env)

    assert effects == [{
        "kind": "reconcile",
        "relative_path": "RJ01743695/RJ01743695.zip",
        "scope": "exact",
    }]
    entries = _scan_effect(watcher_env, effects[0])
    assert len(entries) == 1
    assert entries[0].relative_path == "RJ01743695/RJ01743695.zip"
    assert entries[0].size == len(final_payload)
    assert not any(entry.relative_path.endswith(".aria2") for entry in entries)


def test_orphan_aria2_sidecar_does_not_block_target_reconcile(watcher_env):
    target = watcher_env.root / "RJ00000001" / "archive.zip"
    target.parent.mkdir()
    sidecar = target.with_name(target.name + ".aria2")
    target.write_bytes(b"recover-orphan")
    sidecar.write_bytes(b"orphan")
    stale_at = time.time() - watcher_module._ARIA2_SIDECAR_ACTIVE_SECONDS - 60
    os.utime(sidecar, (stale_at, stale_at))

    watcher_env.handler.on_any_event(FileModifiedEvent(str(target)))
    effects = _dispatch_pending(watcher_env)

    assert [effect["relative_path"] for effect in effects] == [
        "RJ00000001/archive.zip"
    ]
    assert _scan_effect(watcher_env, effects[0])[0].size == len(b"recover-orphan")
    assert sidecar.exists(), "索引 reconcile 不应擅自删除孤儿控制文件"


def test_transferit_part_rename_reconciles_only_final_destination(watcher_env):
    work = watcher_env.root / "RJ01711920"
    work.mkdir()
    part = work / "pack.zip.part"
    final = work / "pack.zip"
    final_payload = b"transferit-final"
    part.write_bytes(final_payload)
    watcher_env.handler.on_any_event(FileModifiedEvent(str(part)))
    assert _dispatch_pending(watcher_env) == []

    part.rename(final)
    watcher_env.handler.on_any_event(FileMovedEvent(str(part), str(final)))
    effects = _dispatch_pending(watcher_env)

    assert effects == [{
        "kind": "reconcile",
        "relative_path": "RJ01711920/pack.zip",
        "scope": "exact",
    }]
    entries = _scan_effect(watcher_env, effects[0])
    assert [entry.relative_path for entry in entries] == ["RJ01711920/pack.zip"]
    assert entries[0].size == len(final_payload)


def test_baidu_staging_stays_hidden_until_final_directory_move(watcher_env):
    root = watcher_env.root
    staging_task = root / ".baidu-netdisk-staging" / "baidu-task-1"
    staging_task.mkdir(parents=True)
    payload = staging_task / "track.wav"
    payload.write_bytes(b"baidu-final-payload")

    watcher_env.handler.on_any_event(FileModifiedEvent(str(payload)))
    assert _dispatch_pending(watcher_env) == []
    staged_entries = list(LocalScanner().scan(watcher_env.library_id, str(root)))
    assert [entry.relative_path for entry in staged_entries] == [""]

    final_dir = root / "circle" / "RJ00000002"
    final_dir.parent.mkdir()
    staging_task.rename(final_dir)
    watcher_env.handler.on_any_event(DirMovedEvent(str(staging_task), str(final_dir)))
    effects = _dispatch_pending(watcher_env)

    assert effects == [{
        "kind": "reconcile",
        "relative_path": "circle/RJ00000002",
        "scope": "subtree",
    }]
    entries = _scan_effect(watcher_env, effects[0])
    by_path = {entry.relative_path: entry for entry in entries}
    assert set(by_path) == {"circle/RJ00000002", "circle/RJ00000002/track.wav"}
    assert by_path["circle/RJ00000002/track.wav"].size == len(b"baidu-final-payload")
    assert by_path["circle/RJ00000002"].file_count == 1
