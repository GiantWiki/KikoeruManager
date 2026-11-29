"""任务中心索引视图 token 的只读状态回归。"""

from __future__ import annotations

from types import SimpleNamespace
from unittest.mock import Mock

from sqlalchemy.orm import sessionmaker

import app.core.library_index.snapshot_store as snapshot_store_module
from app.core.library_index.service import LibraryIndexService
from app.core.library_index.snapshot_store import SnapshotStore
from app.core.library_manager import LibraryManager
from app.core.linked_subtitle_import_service import LinkedSubtitleImportService
from app.models.database import LibraryIndexStatus


def _seed_interrupted_status(db_engine, library_id: str):
    session_factory = sessionmaker(autocommit=False, autoflush=False, bind=db_engine)
    store = SnapshotStore(session_factory=session_factory)
    store.upsert_status(
        library_id,
        status="syncing",
        watcher_mode="disabled",
        total_entries=5000,
        total_size_bytes=999,
        folder_count=9,
    )
    with session_factory() as db:
        row = db.query(LibraryIndexStatus).filter(
            LibraryIndexStatus.library_id == library_id,
        ).one()
        # updated_at=1 保证旧 get_status 会把它识别为进程重启后的中断 syncing。
        row.updated_at = 1
        row.last_full_scan_at = None
        row.active_generation = 7
        row.accepted_seq = 310
        row.materialized_seq = 310
        row.view_revision = 12
        db.commit()
    return store, session_factory


def _manager_with_local_library(library_id: str) -> LibraryManager:
    manager = object.__new__(LibraryManager)
    libraries = [SimpleNamespace(id=library_id)]
    manager._active_libraries = lambda: libraries
    manager._library_uses_inventory_index = lambda _library: True
    return manager


class _OccupiedIndexWriteBudget:
    """模拟 library_index_write 已被其它工作持有；任何获取尝试都立即失败。"""

    def __init__(self) -> None:
        self.calls = []

    def acquire_sync(self, resource, *, weight=1, reason=""):
        self.calls.append((resource, weight, reason))
        raise AssertionError(f"只读 token 不应获取写预算: {resource}")


def test_inventory_token_preserves_view_fields_without_upsert_or_write_budget(
    db_engine,
    monkeypatch,
):
    library_id = "readonly-token-occupied-budget"
    store, _session_factory = _seed_interrupted_status(db_engine, library_id)
    service = LibraryIndexService(store=store)
    manager = _manager_with_local_library(library_id)
    monkeypatch.setattr("app.core.library_index.get_library_index_service", lambda: service)

    budget = _OccupiedIndexWriteBudget()
    monkeypatch.setattr(snapshot_store_module, "get_resource_budget_service", lambda: budget)
    upsert_spy = Mock(wraps=store.upsert_status)
    monkeypatch.setattr(store, "upsert_status", upsert_spy)

    token = manager.inventory_index_view_token()

    # status / active_generation / materialized_seq / view_revision 全部来自原快照。
    assert token == f"{library_id}:syncing:7:310:12"
    upsert_spy.assert_not_called()
    assert budget.calls == []
    # 只读 token 不得顺手把中断 syncing 改成 error/ready。
    assert store.get_status(library_id).status == "syncing"


def test_inventory_token_survives_upsert_failure_and_explicit_startup_recovery_still_writes(
    db_engine,
    monkeypatch,
):
    library_id = "readonly-token-startup-recovery"
    store, _session_factory = _seed_interrupted_status(db_engine, library_id)
    service = LibraryIndexService(store=store)
    manager = _manager_with_local_library(library_id)
    monkeypatch.setattr("app.core.library_index.get_library_index_service", lambda: service)

    real_upsert = store.upsert_status
    monkeypatch.setattr(
        store,
        "upsert_status",
        Mock(side_effect=AssertionError("只读 token 不应调用 upsert_status")),
    )

    assert manager.inventory_index_view_token() == f"{library_id}:syncing:7:310:12"
    assert service.get_status_readonly(library_id).status == "syncing"

    # 启动/显式恢复仍走原有写路径，不受只读查询影响。
    monkeypatch.setattr(store, "upsert_status", real_upsert)
    normalized = [
        item
        for item in service.normalize_all_interrupted_syncing_statuses()
        if item.library_id == library_id
    ]

    assert len(normalized) == 1
    assert normalized[0].status == "error"
    assert "同步中断" in (normalized[0].error or "")
    assert store.get_status(library_id).status == "error"


def test_candidate_token_wrapper_keeps_index_unavailable_fallback():
    service = object.__new__(LinkedSubtitleImportService)

    def broken_token():
        raise RuntimeError("index read failed")

    service.library_manager = SimpleNamespace(inventory_index_view_token=broken_token)

    assert service._current_candidate_index_view_token() == "index-unavailable"
