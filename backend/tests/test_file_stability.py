"""file_stability.wait_file_stable_robust 单元测试。"""

import asyncio
import os
import time
from types import SimpleNamespace
from unittest.mock import patch

import pytest

from app.core.file_stability import wait_file_stable_robust


def _touch(path: str, size: int, mtime: float):
    """写入指定大小的文件并固定 mtime（Windows 上 os.utime 精度足够）。"""
    with open(path, "wb") as fp:
        fp.write(b"\0" * size)
    os.utime(path, (mtime, mtime))


@pytest.mark.asyncio
async def test_stable_file_passes_quickly(tmp_path):
    """size+mtime 稳定的文件应在 3 次检测后放行。"""
    path = str(tmp_path / "stable.rar")
    _touch(path, 4096, time.time() - 10)

    await asyncio.wait_for(
        wait_file_stable_robust(
            path, max_wait=10, required_stable_checks=3,
            check_interval=0.01, log_prefix="[T]",
        ),
        timeout=5,
    )


@pytest.mark.asyncio
async def test_growing_file_times_out(tmp_path):
    """size 持续增长的文件不应放行，直到超时抛 TimeoutError。"""
    path = str(tmp_path / "growing.rar")
    with open(path, "wb") as fp:
        fp.write(b"\0" * 4096)

    def fake_stat(_path, _counter={"n": 0}):
        _counter["n"] += 1
        # 每次检测 size 增长，模拟仍在复制
        return SimpleNamespace(
            st_size=4096 + _counter["n"] * 1024, st_mtime=time.time(),
        )

    with patch("os.stat", side_effect=fake_stat):
        with pytest.raises(TimeoutError) as exc_info:
            await wait_file_stable_robust(
                path, max_wait=0.1, required_stable_checks=3,
                check_interval=0.01, log_prefix="[T]",
            )
    assert "growing.rar" in str(exc_info.value)


@pytest.mark.asyncio
async def test_mtime_stable_with_size_jitter_passes(tmp_path):
    """mtime 稳定但 size 抖动（NAS stat 缓存）时，mtime 维度应放行。"""
    path = str(tmp_path / "jitter.rar")
    fixed_mtime = time.time() - 10
    _touch(path, 8192, fixed_mtime)

    def fake_stat(_path, _counter={"n": 0}):
        _counter["n"] += 1
        # size 在两个值之间抖动，mtime 固定
        size = 8192 if _counter["n"] % 2 else 7168
        return SimpleNamespace(st_size=size, st_mtime=fixed_mtime)

    with patch("os.stat", side_effect=fake_stat):
        await asyncio.wait_for(
            wait_file_stable_robust(
                path, max_wait=10, required_stable_checks=3,
                check_interval=0.01, log_prefix="[T]",
            ),
            timeout=5,
        )


@pytest.mark.asyncio
async def test_permission_error_soft_release_after_threshold(tmp_path):
    """open 持续 PermissionError 但 size 稳定时，达到软放行阈值后放行。"""
    path = str(tmp_path / "locked.rar")
    _touch(path, 4096, time.time() - 10)

    def fake_open(_path, *_args, **_kwargs):
        raise PermissionError(13, "文件被另一进程占用")

    # required_stable_checks=3 → 软放行阈值 = max(20, 18) = 20 次
    with patch("builtins.open", side_effect=fake_open):
        await asyncio.wait_for(
            wait_file_stable_robust(
                path, max_wait=30, required_stable_checks=3,
                check_interval=0.001, log_prefix="[T]",
            ),
            timeout=10,
        )


@pytest.mark.asyncio
async def test_stat_error_does_not_crash_and_logs(tmp_path, caplog):
    """os.stat 抛异常时应记录 WARNING 而不是崩溃，最终超时抛出。"""
    path = str(tmp_path / "error.rar")

    with patch("os.path.exists", return_value=True), \
         patch("os.stat", side_effect=OSError(5, "拒绝访问")):
        with pytest.raises(TimeoutError):
            await wait_file_stable_robust(
                path, max_wait=0.05, required_stable_checks=3,
                check_interval=0.01, log_prefix="[T]",
            )

    assert any(
        record.levelname == "WARNING" and "OSError" in record.getMessage()
        for record in caplog.records
    )


@pytest.mark.asyncio
async def test_vanished_file_fails_fast_without_waiting_timeout(tmp_path):
    """文件被看到后又消失时必须立即失败，不能空等到 max_wait。

    回归场景（线上实测）：百度网盘先把文件写进 .baidu-netdisk-staging，
    下载完成后把文件移走并删除整个 staging 目录。旧实现在文件不存在时
    静默 continue，把这个**永久性**消失当成"还没开始复制"，白等 1800 秒。
    """
    path = str(tmp_path / "vanished.rar")
    exists_calls = {"n": 0}

    def fake_exists(_path):
        exists_calls["n"] += 1
        # 第一次说在，之后一律不在，模拟下载完成后被移走
        return exists_calls["n"] <= 1

    def fake_stat(_path):
        return SimpleNamespace(st_size=4096, st_mtime=time.time() - 10)

    started = time.monotonic()
    with patch("os.path.exists", side_effect=fake_exists), \
         patch("os.stat", side_effect=fake_stat):
        with pytest.raises(TimeoutError) as exc_info:
            await wait_file_stable_robust(
                path, max_wait=600, required_stable_checks=3,
                check_interval=0.01, log_prefix="[T]",
            )
    elapsed = time.monotonic() - started

    assert "消失" in str(exc_info.value)
    # 关键断言：远小于 max_wait。给足余量避免慢机器抖动。
    assert elapsed < 5, f"文件消失后不应空等，实际耗时 {elapsed:.1f}s"


@pytest.mark.asyncio
async def test_never_existing_file_still_waits(tmp_path):
    """从未出现过的文件仍要等（文件可能在之后才被创建），不能立即失败。"""
    path = str(tmp_path / "later.rar")

    def fake_exists(_path):
        return False

    with patch("os.path.exists", side_effect=fake_exists):
        with pytest.raises(TimeoutError) as exc_info:
            await wait_file_stable_robust(
                path, max_wait=0.1, required_stable_checks=3,
                check_interval=0.01, log_prefix="[T]",
            )

    # 必须是"无进展超时"，而不是"消失"
    assert "无任何进展" in str(exc_info.value)
