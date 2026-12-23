"""库存浏览读路径的查询与文件系统校验回归测试。"""

from __future__ import annotations

import logging
import os
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest
from sqlalchemy.orm import sessionmaker

BACKEND_ROOT = Path(__file__).resolve().parents[1]
if str(BACKEND_ROOT) not in sys.path:
    sys.path.insert(0, str(BACKEND_ROOT))

from app.core import library_index as index_package  # noqa: E402
from app.core.library_manager import LibraryDefinition, LibraryManager  # noqa: E402
from app.core.library_index.snapshot_store import SnapshotStore  # noqa: E402
from app.core.library_index.types import IndexEntry  # noqa: E402
from app.models.database import Base, LibraryIndexStatus  # noqa: E402
from postgres_test_utils import (  # noqa: E402
    create_postgres_test_engine,
    reset_postgres_schema,
)


def _entry_for_path(path: Path, entry_type: str = "file", library_id: str = "lib") -> IndexEntry:
    stat_result = path.stat()
    mtime_ms = int(stat_result.st_mtime * 1000)
    return IndexEntry(
        library_id=library_id,
        entry_type=entry_type,
        relative_path=path.name,
        absolute_path=str(path),
        name=path.name,
        parent_path="",
        size=stat_result.st_size if entry_type == "file" else 0,
        file_count=0,
        mtime=mtime_ms,
        depth=1,
        indexed_at=mtime_ms,
        generation=1,
        materialized_seq=0,
    )


def test_validate_local_index_entries_uses_one_stat(tmp_path, monkeypatch):
    file_path = tmp_path / "track.wav"
    file_path.write_bytes(b"audio")
    dir_path = tmp_path / "subdir"
    dir_path.mkdir()
    entries = [
        _entry_for_path(file_path, "file"),
        _entry_for_path(dir_path, "dir"),
    ]

    manager = object.__new__(LibraryManager)

    def _unexpected_isdir(_path):
        raise AssertionError("校验应复用 os.stat 的类型位，不能再调用 os.path.isdir")

    monkeypatch.setattr(os.path, "isdir", _unexpected_isdir)
    diagnostics: dict = {}
    library = SimpleNamespace(id="lib", type="local")

    valid_entries, stale_paths = manager._validate_local_index_entries_for_read(
        library,
        entries,
        return_stale_paths=True,
        diagnostics=diagnostics,
    )

    assert valid_entries == entries
    assert stale_paths == set()
    assert diagnostics == {
        "missing_paths": [],
        "stale_paths": [],
        "valid_count": 2,
    }


def test_validate_local_index_entries_detects_type_mismatch_from_stat_mode(tmp_path, monkeypatch):
    dir_path = tmp_path / "item"
    dir_path.mkdir()
    stat_result = dir_path.stat()
    entry = IndexEntry(
        library_id="lib",
        entry_type="file",
        relative_path="item",
        absolute_path=str(dir_path),
        name="item",
        parent_path="",
        size=0,
        file_count=0,
        mtime=int(stat_result.st_mtime * 1000),
        depth=1,
        indexed_at=int(stat_result.st_mtime * 1000),
    )
    manager = object.__new__(LibraryManager)
    deleted_paths: list[str] = []
    monkeypatch.setattr(
        manager,
        "_notify_index_self_mutation_delete_batch",
        lambda _library, paths: deleted_paths.extend(paths),
    )
    diagnostics: dict = {}

    valid_entries, stale_paths = manager._validate_local_index_entries_for_read(
        SimpleNamespace(id="lib", type="local"),
        [entry],
        return_stale_paths=True,
        diagnostics=diagnostics,
    )

    assert valid_entries == []
    assert stale_paths == set()
    assert diagnostics["missing_paths"] == [str(dir_path)]
    assert deleted_paths == [str(dir_path)]


def test_browse_reuses_usable_snapshot_and_payload_watermark(tmp_path, monkeypatch, caplog):
    file_path = tmp_path / "a.wav"
    file_path.write_bytes(b"audio")
    entry = _entry_for_path(file_path)
    class _Service:
        def __init__(self):
            self.calls: list[str] = []

        def has_usable_snapshot(self, _library_id):
            self.calls.append("has_usable_snapshot")
            return True

        def has_library_entries(self, _library_id):
            self.calls.append("has_library_entries")
            return False

        def get_status(self, _library_id):
            self.calls.append("get_status")
            raise AssertionError("payload 已有 watermark 时不应额外读取状态")

        def list_children_page(self, *_args, **_kwargs):
            self.calls.append("list_children_page")
            return {
                "entries": [entry],
                "total": 1,
                "has_next_page": False,
                "next_page_cursor": None,
                "used_page_cursor": False,
                "watermark": {
                    "accepted_seq": 7,
                    "materialized_seq": 5,
                    "active_generation": 2,
                },
            }

    service = _Service()
    monkeypatch.setattr(index_package, "get_library_index_service", lambda: service)
    manager = object.__new__(LibraryManager)
    library = LibraryDefinition(id="lib", name="测试库", type="local", path=str(tmp_path))

    with caplog.at_level(logging.INFO, logger="app.core.library_manager"):
        result = manager._list_files_via_index(
            library,
            page=1,
            page_size=200,
            current_path=str(tmp_path),
            browse_root=str(tmp_path),
            parent_path="",
            sort_by="name",
            sort_order="asc",
        )

    assert result is not None
    assert result["browse_via_index"] is True
    assert [item["name"] for item in result["files"]] == ["a.wav"]
    assert service.calls == ["has_usable_snapshot", "list_children_page"]
    log_text = "\n".join(record.getMessage() for record in caplog.records)
    assert "accepted=7 materialized=5 generation=2" in log_text


def test_browse_keeps_legacy_empty_snapshot_fallback(tmp_path, monkeypatch):
    class _LegacyService:
        def __init__(self):
            self.calls: list[str] = []

        def is_ready(self, _library_id):
            self.calls.append("is_ready")
            return True

        def has_library_entries(self, _library_id):
            self.calls.append("has_library_entries")
            return False

        def list_children_page(self, *_args, **_kwargs):
            self.calls.append("list_children_page")
            raise AssertionError("空快照不应进入列表查询")

    service = _LegacyService()
    monkeypatch.setattr(index_package, "get_library_index_service", lambda: service)
    manager = object.__new__(LibraryManager)
    library = LibraryDefinition(id="lib", name="测试库", type="local", path=str(tmp_path))

    result = manager._list_files_via_index(
        library,
        page=1,
        page_size=200,
        current_path=str(tmp_path),
        browse_root=str(tmp_path),
        parent_path="",
        sort_by="name",
        sort_order="asc",
    )

    assert result is None
    assert service.calls == ["is_ready", "has_library_entries"]


def test_list_children_page_returns_watermark_from_its_status_read():
    engine = create_postgres_test_engine()
    reset_postgres_schema(engine)
    session_factory = sessionmaker(autocommit=False, autoflush=False, bind=engine)
    store = SnapshotStore(session_factory=session_factory)
    library_id = "lib-watermark"
    try:
        store.upsert_status(library_id, status="ready", watcher_mode="disabled")
        with session_factory() as db:
            status = db.get(LibraryIndexStatus, library_id)
            status.active_generation = 2
            status.accepted_seq = 9
            status.materialized_seq = 7
            db.commit()
        store.bulk_upsert(
            [
                IndexEntry(
                    library_id=library_id,
                    entry_type="file",
                    relative_path="a.wav",
                    absolute_path="/library/a.wav",
                    name="a.wav",
                    parent_path="",
                    size=10,
                    file_count=0,
                    mtime=1,
                    depth=1,
                    indexed_at=1,
                    generation=2,
                    materialized_seq=7,
                )
            ],
            maintain_status_stats=False,
        )

        payload = store.list_children_page(library_id, "", include_total=True)

        assert [entry.name for entry in payload["entries"]] == ["a.wav"]
        assert payload["watermark"] == {
            "accepted_seq": 9,
            "materialized_seq": 7,
            "active_generation": 2,
        }
    finally:
        Base.metadata.drop_all(bind=engine)
        engine.dispose()
