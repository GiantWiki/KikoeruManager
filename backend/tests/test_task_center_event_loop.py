"""任务中心概览不得被同步索引/DB 读取卡住事件循环。"""

from __future__ import annotations

import asyncio
import threading
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

import app.core.linked_subtitle_import_service as linked_subtitle_module
from app.core.library_index.types import IndexStatus
from app.core.library_manager import LibraryManager
from app.core.linked_subtitle_import_service import LinkedSubtitleImportService
from app.core.task_center_service import TaskCenterService


def _linked_service(library_manager) -> LinkedSubtitleImportService:
    service = object.__new__(LinkedSubtitleImportService)
    service.PENDING_CONFLICT_TYPE = LinkedSubtitleImportService.PENDING_CONFLICT_TYPE
    service.PENDING_EXECUTING_STATUS = LinkedSubtitleImportService.PENDING_EXECUTING_STATUS
    service.library_manager = library_manager
    return service


def _task_center(monkeypatch, linked_service) -> TaskCenterService:
    center = TaskCenterService()
    monkeypatch.setattr(center, "_engine_tasks_snapshot", lambda: [])
    monkeypatch.setattr(center, "_engine_change_version", lambda: 1)
    monkeypatch.setattr(center, "_get_waiting_retry_items_cached", AsyncMock(return_value=[]))
    monkeypatch.setattr(center, "_get_active_conflicts_cached", AsyncMock(return_value=[]))
    monkeypatch.setattr(
        "app.core.task_center_service.get_linked_subtitle_import_service",
        lambda: linked_service,
    )
    return center


async def _wait_until_started(started: threading.Event) -> None:
    for _attempt in range(200):
        if started.is_set():
            return
        await asyncio.sleep(0.005)
    raise AssertionError("故障注入点未执行，测试没有覆盖目标路径")


async def _three_heartbeats() -> int:
    ticks = 0
    for _ in range(3):
        await asyncio.sleep(0.03)
        ticks += 1
    return ticks


@pytest.mark.asyncio
async def test_overview_readonly_token_read_is_offloaded_and_never_calls_legacy_get_status(
    db_session,
    monkeypatch,
):
    library_id = "overview-readonly-token"
    started = threading.Event()
    release = threading.Event()
    readonly_calls = []
    status = IndexStatus(
        library_id=library_id,
        status="syncing",
        active_generation=7,
        materialized_seq=310,
        view_revision=12,
    )

    def get_status_readonly(requested_library_id):
        readonly_calls.append(requested_library_id)
        started.set()
        if not release.wait(timeout=2):
            raise AssertionError("等待测试释放只读 token 读取超时")
        return status

    def forbidden_legacy_get_status(_library_id):
        raise AssertionError("inventory token 不应走会修复 syncing 的 get_status")

    index_service = SimpleNamespace(
        get_status_readonly=get_status_readonly,
        get_status=forbidden_legacy_get_status,
    )
    monkeypatch.setattr("app.core.library_index.get_library_index_service", lambda: index_service)

    manager = object.__new__(LibraryManager)
    libraries = [SimpleNamespace(id=library_id)]
    manager._active_libraries = lambda: libraries
    manager._library_uses_inventory_index = lambda _library: True
    linked_service = _linked_service(manager)
    center = _task_center(monkeypatch, linked_service)

    def fake_get_db():
        yield db_session

    monkeypatch.setattr(linked_subtitle_module, "get_db", fake_get_db)

    overview_task = asyncio.create_task(center.get_overview())
    try:
        await _wait_until_started(started)
        # 只读状态读取被人为阻塞时，主事件循环仍必须能完成独立心跳。
        ticks = await asyncio.wait_for(_three_heartbeats(), timeout=0.5)
        assert ticks == 3
        assert not overview_task.done()
    finally:
        release.set()

    overview = await asyncio.wait_for(overview_task, timeout=1)

    assert overview["total"] == 0
    assert readonly_calls == [library_id]
    # 释放后再读一次，确认原 token 字段语义没有经过中断状态修复。
    assert manager.inventory_index_view_token() == f"{library_id}:syncing:7:310:12"


@pytest.mark.asyncio
async def test_overview_pending_db_read_is_offloaded_and_heartbeat_continues(
    db_session,
    monkeypatch,
):
    started = threading.Event()
    release = threading.Event()
    manager = SimpleNamespace(
        inventory_index_view_token=lambda: "local:ready:7:310:12",
    )
    linked_service = _linked_service(manager)
    center = _task_center(monkeypatch, linked_service)

    def blocking_get_db():
        started.set()
        if not release.wait(timeout=2):
            raise AssertionError("等待测试释放 Phase A DB 读取超时")
        yield db_session

    monkeypatch.setattr(linked_subtitle_module, "get_db", blocking_get_db)

    overview_task = asyncio.create_task(center.get_overview())
    try:
        await _wait_until_started(started)
        ticks = await asyncio.wait_for(_three_heartbeats(), timeout=0.5)
        assert ticks == 3
        assert not overview_task.done()
    finally:
        release.set()

    overview = await asyncio.wait_for(overview_task, timeout=1)

    assert overview["total"] == 0
