"""查重、社团同步与解压校验不能阻塞 HTTP 主循环。"""

import asyncio
import threading
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

from app.core.circle_completion_service import CircleCompletionService
from app.core.classifier import SmartClassifier
from app.core.extract_service import ExtractService
from app.core.library_index.service import LibraryIndexService


@pytest.mark.parametrize('completed, entries, usable', [(1, True, True), (1, False, False), (None, True, False)])
def test_stale_snapshot_check_never_repairs_under_write_contention(completed, entries, usable):
    store = Mock()
    store.get_status.return_value = SimpleNamespace(status='syncing', updated_at=1, last_full_scan_at=completed)
    store.has_library_entries.return_value = entries
    store.upsert_status.side_effect = AssertionError('读快照不能申请写预算')
    store.calculate_library_stats.side_effect = AssertionError('读快照不应遍历统计')
    service = LibraryIndexService(store=store)
    assert service.has_usable_snapshot('local') is usable
    store.upsert_status.assert_not_called()


@pytest.mark.asyncio
async def test_precheck_keeps_loop_responsive_and_rechecks_ownership(monkeypatch):
    started = asyncio.Event()
    release = threading.Event()
    loop = asyncio.get_running_loop()
    calls = []

    def lookup(codes, *, library_ids):
        calls.append((codes, library_ids, threading.get_ident()))
        loop.call_soon_threadsafe(started.set)
        release.wait(2)
        return {}

    manager = SimpleNamespace(list_libraries=lambda: [{'id': 'local'}, {'id': 'input', 'exclude_dedup': True}],
                              find_rj_in_ready_index=lookup)
    monkeypatch.setattr('app.core.classifier.get_library_manager', lambda: manager)
    linked = SimpleNamespace(get_linked_works=AsyncMock(return_value={'RJ12346': {}}))
    monkeypatch.setattr('app.core.dlsite_service.get_dlsite_service', lambda: linked)
    classifier = SmartClassifier()
    classifier._add_to_conflict_works = Mock()
    engine = Mock()
    engine.is_rjcode_processing.return_value = False
    task = SimpleNamespace(id='second', source_path='second.zip')
    work = asyncio.create_task(classifier.check_duplicate_before_extract('RJ12345', task, engine))
    try:
        await asyncio.wait_for(started.wait(), 1)
        responsive = not work.done()
        engine.is_rjcode_processing.return_value = True
    finally:
        release.set()
    assert await work is True
    assert responsive
    assert [(codes, ids) for codes, ids, _ in calls] == [(['RJ12345'], ['local']), (['RJ12346'], ['local'])]
    assert all(tid != threading.get_ident() for _, _, tid in calls)
    engine.mark_rjcode_processing.assert_not_called()
    classifier._add_to_conflict_works.assert_called_once()


@pytest.mark.asyncio
async def test_circle_index_lookup_outside_loop(monkeypatch):
    service = object.__new__(CircleCompletionService)
    service.resolve_canonical_rj = AsyncMock(return_value={'canonical_rjcode': 'RJ12346'})
    threads = []

    def lookup(codes, *, library_ids):
        assert codes == ['RJ12345', 'RJ12346'] and library_ids == ['local']
        threads.append(threading.get_ident())
        raise RuntimeError('模拟索引读失败')

    monkeypatch.setattr('app.core.library_manager.get_library_manager', lambda: SimpleNamespace(find_rj_in_ready_index=lookup))
    with pytest.raises(RuntimeError, match='模拟索引读失败'):
        await service.sync_owned_for_rj('RJ12345', library_id='local')
    assert threads[0] != threading.get_ident()


@pytest.mark.asyncio
async def test_verify_manifest_off_loop_still_rejects_zero_byte(tmp_path, monkeypatch):
    service = ExtractService()
    monkeypatch.setattr(service.config.extract, 'verify_after_extract', True)
    (tmp_path / 'audio.wav').write_bytes(b'')
    archive = SimpleNamespace(path='sample.zip', file_list=[{'name': 'audio.wav', 'size': 42}])
    threads = []
    original = service._archive_listed_size_matches_actual_size

    def compare(*args):
        threads.append(threading.get_ident())
        return original(*args)

    monkeypatch.setattr(service, '_archive_listed_size_matches_actual_size', compare)
    assert not await service._verify_extraction(archive, str(tmp_path))
    assert threads[0] != threading.get_ident()
