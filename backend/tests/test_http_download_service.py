import asyncio
import io
import os
import sys
import types

import pytest
from pathlib import Path
from unittest.mock import AsyncMock
from urllib.error import HTTPError
from urllib.parse import parse_qs, urlparse

from app.core.http_download_service import (
    GOOGLE_DRIVE_PROBE_BYTES,
    GOOGLE_DRIVE_STREAM_CHUNK_BYTES,
    HttpDownloadError,
    HttpDownloadService,
    HttpDownloadRpcError,
    Aria2Daemon,
    sanitize_http_download_error,
    sanitize_http_download_item,
    sanitize_http_download_metadata,
    sanitize_http_download_preview,
)
from app.core.file_processor import FileProcessor
from app.core.notification_helper import build_download_notification_extra
from app.config.settings import HttpDownloaderConfig
from app.core.task_engine import Task, TaskType


@pytest.mark.asyncio
async def test_rpc_timeout_identifies_control_interface_without_exposing_secret(monkeypatch):
    service = HttpDownloadService()

    def fail_request(*args, **kwargs):
        raise TimeoutError("timed out")

    monkeypatch.setattr("app.core.http_download_service.urlopen", fail_request)
    daemon = Aria2Daemon(process=None, endpoint="http://127.0.0.1:6800/jsonrpc", secret="private-rpc-secret")
    with pytest.raises(HttpDownloadError) as captured:
        await service._rpc_call_raw(daemon, "aria2.tellStatus", ["gid-1"])
    assert "本机 aria2 控制接口 aria2.tellStatus" in str(captured.value)
    assert "timed out" in str(captured.value)
    assert daemon.secret not in str(captured.value)


@pytest.mark.asyncio
async def test_rpc_http_error_surfaces_aria2_json_message(monkeypatch):
    """aria2 用 HTTP 400 返回 JSON-RPC error；必须把响应体里的真实原因透出来。

    实测 max-connection-per-server=20 时 aria2.addUri 就返回这种 400。
    """
    service = HttpDownloadService()
    daemon = Aria2Daemon(process=None, endpoint="http://127.0.0.1:6800/jsonrpc", secret="private-rpc-secret")

    def reject(*args, **kwargs):
        raise HTTPError(
            "http://127.0.0.1:6800/jsonrpc",
            400,
            "Bad Request",
            {},
            io.BytesIO(
                b'{"id":1,"jsonrpc":"2.0","error":{"code":1,'
                b'"message":"We encountered a problem while processing the option \'--max-connection-per-server\'."}}'
            ),
        )

    monkeypatch.setattr("app.core.http_download_service.urlopen", reject)
    with pytest.raises(HttpDownloadError) as captured:
        await service._rpc_call_raw(
            daemon, "aria2.addUri", [["https://example.com/a"], {"max-connection-per-server": "20"}]
        )
    message = str(captured.value)
    assert "aria2 拒绝 aria2.addUri 请求" in message
    assert "--max-connection-per-server" in message
    assert "HTTP Error 400" not in message
    # 参数拒绝不是控制接口失联，不该被计入失联诊断。
    assert daemon.rpc_failure_count == 0


@pytest.mark.asyncio
async def test_rpc_http_error_without_json_body_keeps_control_interface_error(monkeypatch):
    service = HttpDownloadService()
    daemon = Aria2Daemon(process=None, endpoint="http://127.0.0.1:6800/jsonrpc", secret="private-rpc-secret")

    def reject(*args, **kwargs):
        raise HTTPError(
            "http://127.0.0.1:6800/jsonrpc", 400, "Bad Request", {}, io.BytesIO(b"<html>bad gateway</html>")
        )

    monkeypatch.setattr("app.core.http_download_service.urlopen", reject)
    with pytest.raises(HttpDownloadRpcError) as captured:
        await service._rpc_call_raw(daemon, "aria2.addUri", [["https://example.com/a"], {}])
    assert "本机 aria2 控制接口 aria2.addUri 请求失败" in str(captured.value)
    assert "HTTP Error 400" in str(captured.value)


@pytest.mark.asyncio
async def test_rpc_diagnostics_throttle_failures_and_report_recovery(monkeypatch, caplog):
    service = HttpDownloadService()
    daemon = Aria2Daemon(process=None, endpoint="http://127.0.0.1:6800/jsonrpc", secret="private-rpc-secret")
    snapshots = []

    def snapshot(current):
        snapshots.append(current)
        return {"pid": 123, "State": "D (disk sleep)"}

    def unavailable(*args, **kwargs):
        raise TimeoutError("https://example.com/private?token=private-download-token")

    monkeypatch.setattr(service, "_aria2_process_snapshot", snapshot)
    monkeypatch.setattr("app.core.http_download_service.urlopen", unavailable)
    with caplog.at_level("INFO", logger="app.core.http_download_service"):
        for _ in range(2):
            with pytest.raises(HttpDownloadRpcError):
                await service._rpc_call_raw(daemon, "aria2.tellStatus", ["gid-1"])
        assert len(snapshots) == 1
        assert daemon.rpc_failure_count == 2

        class Response:
            def __enter__(self):
                return self

            def __exit__(self, *args):
                pass

            def read(self):
                return b'{"result": {"status": "active"}}'

        monkeypatch.setattr("app.core.http_download_service.urlopen", lambda *a, **kw: Response())
        assert await service._rpc_call_raw(daemon, "aria2.tellStatus", ["gid-1"]) == {"status": "active"}
    assert caplog.text.count("aria2 控制请求失败") == 1
    assert "aria2 控制请求恢复" in caplog.text
    assert "累计异常=2" in caplog.text
    assert "private-rpc-secret" not in caplog.text
    assert "private-download-token" not in caplog.text
    assert daemon.rpc_failure_since is None
    assert daemon.rpc_failure_count == 0


def test_aria2_process_snapshot_reads_only_kernel_whitelist(monkeypatch):
    service = HttpDownloadService()
    daemon = Aria2Daemon(
        process=types.SimpleNamespace(pid=123, poll=lambda: None), endpoint="", secret="secret",
    )
    files = {
        "/proc/123/status": "State:\tD (disk sleep)\nVmRSS:\t4096 kB\nName:\tprivate-name\n",
        "/proc/123/io": "write_bytes: 4096\nsyscw: 2\n",
        "/proc/meminfo": "Dirty: 128 kB\nWriteback: 0 kB\nMemAvailable: 4096 kB\n",
        "/proc/123/wchan": "wait_on_page_bit\n",
    }
    monkeypatch.setattr("app.core.http_download_service.os", types.SimpleNamespace(name="posix"))
    monkeypatch.setattr(Path, "read_text", lambda path: files[path.as_posix()])
    snapshot = service._aria2_process_snapshot(daemon)
    assert snapshot["State"] == "D (disk sleep)"
    assert snapshot["wchan"] == "wait_on_page_bit"
    assert snapshot["Dirty"] == "128 kB"
    assert snapshot["write_bytes"] == "4096"
    assert "Name" not in snapshot


@pytest.mark.asyncio
async def test_rpc_slow_diagnostics_are_throttled(monkeypatch, caplog):
    service = HttpDownloadService()
    daemon = Aria2Daemon(process=None, endpoint="http://127.0.0.1:6800/jsonrpc", secret="secret")
    ticks = iter([0, 3, 4, 7, 65, 68])
    snapshots = []

    class Response:
        def __enter__(self):
            return self

        def __exit__(self, *args):
            pass

        def read(self):
            return b'{"result": "ok"}'

    monkeypatch.setattr("app.core.http_download_service.time", types.SimpleNamespace(monotonic=lambda: next(ticks)))
    monkeypatch.setattr("app.core.http_download_service.urlopen", lambda *a, **kw: Response())
    monkeypatch.setattr(service, "_aria2_process_snapshot", lambda current: snapshots.append(current) or {})
    with caplog.at_level("WARNING", logger="app.core.http_download_service"):
        for _ in range(3):
            assert await service._rpc_call_raw(daemon, "aria2.tellStatus", ["gid-1"]) == "ok"
    assert len(snapshots) == 2
    assert caplog.text.count("aria2 控制请求缓慢") == 2
    assert daemon.rpc_failure_count == 0


@pytest.mark.asyncio
async def test_control_timeout_preserves_download_and_recovers(monkeypatch):
    service = HttpDownloadService()
    row = {"gid": "a", "status": "downloading", "downloaded": 123, "total": 1000}

    async def unavailable(gid):
        raise HttpDownloadRpcError("控制接口超时")

    monkeypatch.setattr(service, "_tell_status", unavailable)
    rows, runtime, done, failed = await service._poll_task(["a"], [row])
    assert not done
    assert failed == 0
    assert rows[0]["status"] == "downloading"
    assert runtime["transferred_bytes"] == 123
    assert runtime["control_error"] == "控制接口超时"

    async def recovered(gid):
        return {"status": "complete", "completedLength": "1000", "totalLength": "1000"}

    monkeypatch.setattr(service, "_tell_status", recovered)
    rows, runtime, done, failed = await service._poll_task(["a"], rows)
    assert done and failed == 0
    assert rows[0]["status"] == "completed"
    assert "control_error" not in rows[0]
    assert "control_error" not in runtime


@pytest.mark.asyncio
async def test_control_timeout_does_not_query_stopped_again(monkeypatch):
    service = HttpDownloadService()
    calls = []

    async def unavailable(method, params):
        calls.append(method)
        raise HttpDownloadRpcError("控制接口超时")

    monkeypatch.setattr(service, "_rpc_call", unavailable)
    with pytest.raises(HttpDownloadRpcError):
        await service._tell_status("a")
    assert calls == ["aria2.tellStatus"]


class DummyStorage:
    temp_path = ""


class DummyMetadata:
    http_proxy = None


class DummyHttpDownloader:
    enabled = True
    engine = "aria2"
    download_root = ""
    aria2_path = "aria2c"
    proxy_url = ""
    proxy_platforms = ["http", "gofile", "transferit", "onedrive", "google_drive", "pikpak"]
    max_concurrent_downloads = 3
    split = 8
    max_connection_per_server = 8
    min_split_size = "1M"
    retry_count = 5
    retry_wait_seconds = 5
    connect_timeout_seconds = 15
    timeout_seconds = 60
    allow_private_network = False
    conflict_policy = "resume"
    gofile_token = ""
    gofile_max_concurrent_downloads = 2
    gofile_split = 5
    pikpak_enabled = False
    pikpak_username = ""
    pikpak_password = ""
    pikpak_encoded_token = ""
    pikpak_device_id = ""
    pikpak_transfer_dir = "/KikoeruManager"
    pikpak_auto_save_share = True
    pikpak_api_use_proxy = True
    pikpak_download_use_proxy = False
    pikpak_max_concurrent_downloads = 6
    pikpak_accounts = []


class DummyConfig:
    def __init__(self, tmp_path):
        self.storage = DummyStorage()
        self.storage.temp_path = str(tmp_path / "temp")
        self.metadata = DummyMetadata()
        self.http_downloader = DummyHttpDownloader()
        self.http_downloader.download_root = str(tmp_path / "downloads")


def bind_config(monkeypatch, tmp_path, **overrides):
    cfg = DummyConfig(tmp_path)
    for key, value in overrides.items():
        if key.startswith("metadata_"):
            setattr(cfg.metadata, key.removeprefix("metadata_"), value)
        else:
            setattr(cfg.http_downloader, key, value)
    monkeypatch.setattr("app.core.http_download_service.get_config", lambda: cfg)
    return cfg


@pytest.mark.asyncio
async def test_aria2_daemon_uses_shared_write_cache_and_throttled_checkpoints(monkeypatch, tmp_path):
    bind_config(monkeypatch, tmp_path)
    service = HttpDownloadService()
    commands = []
    process = types.SimpleNamespace(poll=lambda: None)

    def start(command, **kwargs):
        commands.append(command)
        return process

    async def ready(daemon, method, params):
        assert method == "aria2.getVersion"
        return {"version": "1.37.0"}

    monkeypatch.setattr("app.core.http_download_service.subprocess.Popen", start)
    monkeypatch.setattr(service, "_rpc_call_raw", ready)
    daemon = await service._ensure_daemon()
    assert await service._ensure_daemon() is daemon
    assert len(commands) == 1
    assert "--disk-cache=64M" in commands[0]
    assert "--auto-save-interval=30" in commands[0]
    assert "--save-session-interval=30" in commands[0]


@pytest.mark.asyncio
async def test_aria2_session_file_lives_under_data_path_not_download_root(monkeypatch, tmp_path):
    """会话文件必须落在 DATA_PATH 下，不能落在业务卷（默认 /input）里。

    回归场景：v2.6.78 支持 PUID/PGID 降权后，entrypoint 只把 /app/data 与 /app/config
    转给宿主用户，业务卷 /input 仍是 root 属主。旧版本以 root 建出的
    /input/.aria2-rpc 于是变成「能进入、不能写」，写 session.txt 直接
    [Errno 13] Permission denied。
    """
    data_root = tmp_path / "data"
    data_root.mkdir()
    monkeypatch.setenv("DATA_PATH", str(data_root))
    bind_config(monkeypatch, tmp_path)
    service = HttpDownloadService()
    commands = []
    process = types.SimpleNamespace(poll=lambda: None)

    def start(command, **kwargs):
        commands.append(command)
        return process

    async def ready(daemon, method, params):
        return {"version": "1.37.0"}

    monkeypatch.setattr("app.core.http_download_service.subprocess.Popen", start)
    monkeypatch.setattr(service, "_rpc_call_raw", ready)

    await service._ensure_daemon()

    expected = str(data_root.resolve() / ".aria2-rpc" / "session.txt")
    assert Path(expected).exists()
    assert commands[0][commands[0].index("--input-file") + 1] == expected
    assert commands[0][commands[0].index("--save-session") + 1] == expected
    # --dir 仍是业务下载根，只有控制态被搬走。
    assert commands[0][commands[0].index("--dir") + 1] == service._download_root()
    assert not (tmp_path / "downloads" / ".aria2-rpc").exists()


@pytest.mark.asyncio
async def test_aria2_session_file_falls_back_to_temp_path_without_data_path(monkeypatch, tmp_path):
    monkeypatch.delenv("DATA_PATH", raising=False)
    cfg = bind_config(monkeypatch, tmp_path)
    service = HttpDownloadService()

    session_file = service._aria2_session_file()

    assert session_file == str(Path(cfg.storage.temp_path).resolve() / ".aria2-rpc" / "session.txt")


@pytest.mark.asyncio
async def test_aria2_session_dir_permission_error_is_actionable(monkeypatch, tmp_path):
    """建控制目录失败时不能只抛一句裸 [Errno 13]，要给处置建议。"""
    monkeypatch.delenv("DATA_PATH", raising=False)
    bind_config(monkeypatch, tmp_path)
    service = HttpDownloadService()

    def deny(*args, **kwargs):
        raise PermissionError(13, "Permission denied")

    monkeypatch.setattr("app.core.http_download_service.os.makedirs", deny)

    with pytest.raises(HttpDownloadError) as captured:
        await service._ensure_daemon()

    message = str(captured.value)
    assert "无法创建 aria2 会话目录" in message
    assert "PUID" in message
    assert "Permission denied" in message


@pytest.mark.asyncio
async def test_aria2_session_file_adopts_legacy_session_from_download_root(monkeypatch, tmp_path):
    """旧部署把会话文件留在 download_root 下，读得到就接管，读不到也不能挡住下载。"""
    data_root = tmp_path / "data"
    data_root.mkdir()
    monkeypatch.setenv("DATA_PATH", str(data_root))
    bind_config(monkeypatch, tmp_path)
    service = HttpDownloadService()

    legacy_dir = tmp_path / "downloads" / ".aria2-rpc"
    legacy_dir.mkdir(parents=True)
    (legacy_dir / "session.txt").write_text("https://example.com/a.zip\n", encoding="utf-8")

    session_file = service._aria2_session_file()

    assert Path(session_file).read_text(encoding="utf-8") == "https://example.com/a.zip\n"


@pytest.mark.asyncio
async def test_aria2_session_file_falls_back_when_data_path_is_not_writable(monkeypatch, tmp_path):
    """DATA_PATH 不可写时要自动降到 temp_path，而不是让整条下载链路失败。"""
    blocked = tmp_path / "blocked-data"
    blocked.mkdir()
    monkeypatch.setenv("DATA_PATH", str(blocked))
    cfg = bind_config(monkeypatch, tmp_path)
    service = HttpDownloadService()

    original = os.makedirs
    blocked_prefix = str(blocked.resolve())

    def selective_deny(path, *args, **kwargs):
        if str(path).startswith(blocked_prefix):
            raise PermissionError(13, "Permission denied")
        return original(path, *args, **kwargs)

    monkeypatch.setattr("app.core.http_download_service.os.makedirs", selective_deny)

    session_file = service._aria2_session_file()

    assert session_file == str(Path(cfg.storage.temp_path).resolve() / ".aria2-rpc" / "session.txt")
    assert Path(session_file).exists()


@pytest.mark.parametrize("source", ["http", "gofile", "pikpak", "google_drive", "onedrive", "transferit"])
def test_aria2_disk_policy_preserves_resume_and_connection_limits(monkeypatch, tmp_path, source):
    bind_config(monkeypatch, tmp_path)
    service = HttpDownloadService()
    options = service._aria2_options({"source": source, "filename": "voice.zip"}, str(tmp_path))
    assert options["file-allocation"] == "none"
    assert options["stream-piece-selector"] == "inorder"
    assert options["continue"] == "true"
    assert options["split"] == ("5" if source == "gofile" else "8")


@pytest.mark.asyncio
async def test_validate_url_rejects_non_http(monkeypatch, tmp_path):
    bind_config(monkeypatch, tmp_path)
    service = HttpDownloadService()

    with pytest.raises(HttpDownloadError, match="仅支持"):
        await service.validate_url("file:///etc/passwd")


@pytest.mark.asyncio
async def test_validate_url_blocks_private_network_by_default(monkeypatch, tmp_path):
    bind_config(monkeypatch, tmp_path)
    service = HttpDownloadService()

    with pytest.raises(HttpDownloadError, match="内网"):
        await service.validate_url("http://127.0.0.1/file.zip")


@pytest.mark.asyncio
async def test_validate_url_allows_private_network_when_enabled(monkeypatch, tmp_path):
    bind_config(monkeypatch, tmp_path, allow_private_network=True)
    service = HttpDownloadService()

    assert await service.validate_url("http://127.0.0.1/file.zip") == "http://127.0.0.1/file.zip"


@pytest.mark.asyncio
async def test_validate_url_blocks_dns_rebinding_to_private_ip(monkeypatch, tmp_path):
    bind_config(monkeypatch, tmp_path)
    service = HttpDownloadService()

    async def fake_resolve_host_ips(_host):
        return ["10.0.0.8"]

    monkeypatch.setattr(service, "_resolve_host_ips", fake_resolve_host_ips)

    with pytest.raises(HttpDownloadError, match="内网"):
        await service.validate_url("https://example.test/file.zip")


@pytest.mark.asyncio
async def test_validate_url_blocks_e2e_encrypted_transfer_hosts(monkeypatch, tmp_path):
    """transfer.it 等 MEGA 系端到端加密传输链接：快速失败并给出清晰指引（用户实测 SSL EOF）。"""
    bind_config(monkeypatch, tmp_path)
    service = HttpDownloadService()

    for url in (
        "https://transfer.it/t/AWUTTlp1VTKD",
        "https://www.transfer.it/t/AWUTTlp1VTKD",
        "https://mega.nz/file/xxxx#yyyy",
    ):
        with pytest.raises(HttpDownloadError, match="端到端加密"):
            await service.validate_url(url)


@pytest.mark.asyncio
async def test_validate_url_allows_normal_https_host(monkeypatch, tmp_path):
    bind_config(monkeypatch, tmp_path)
    service = HttpDownloadService()

    async def fake_resolve_host_ips(_host):
        return ["93.184.216.34"]

    monkeypatch.setattr(service, "_resolve_host_ips", fake_resolve_host_ips)
    assert await service.validate_url("https://example.com/file.zip") == "https://example.com/file.zip"


def test_safe_subdir_rejects_parent_traversal(monkeypatch, tmp_path):
    bind_config(monkeypatch, tmp_path)
    service = HttpDownloadService()

    with pytest.raises(HttpDownloadError, match="上级路径"):
        service._resolve_target("file.zip", "../escape", "resume")


def test_resolve_target_stays_under_download_root(monkeypatch, tmp_path):
    cfg = bind_config(monkeypatch, tmp_path)
    service = HttpDownloadService()

    target = service._resolve_target("a<>b?.zip", "gofile/RJ123456", "resume")

    assert target["filename"] == "a__b_.zip"
    assert target["relative_path"] == "gofile/RJ123456/a__b_.zip"
    assert target["final_path"].startswith(cfg.http_downloader.download_root)


def test_download_root_defaults_to_storage_input_path(monkeypatch, tmp_path):
    cfg = bind_config(monkeypatch, tmp_path, download_root="")
    cfg.storage.input_path = str(tmp_path / "input")
    service = HttpDownloadService()

    assert service._download_root() == str(tmp_path / "input")


def test_resolve_target_rename_avoids_existing_file(monkeypatch, tmp_path):
    bind_config(monkeypatch, tmp_path)
    service = HttpDownloadService()
    existing = tmp_path / "downloads" / "file.zip"
    existing.parent.mkdir(parents=True)
    existing.write_bytes(b"old")

    target = service._resolve_target("file.zip", "", "rename")

    assert target["filename"] == "file (1).zip"


def test_resolve_target_skip_rejects_existing_file(monkeypatch, tmp_path):
    bind_config(monkeypatch, tmp_path)
    service = HttpDownloadService()
    existing = tmp_path / "downloads" / "file.zip"
    existing.parent.mkdir(parents=True)
    existing.write_bytes(b"old")

    with pytest.raises(HttpDownloadError, match="已存在"):
        service._resolve_target("file.zip", "", "skip")


def test_content_range_preview_size(monkeypatch, tmp_path):
    bind_config(monkeypatch, tmp_path)
    service = HttpDownloadService()

    assert service._content_length_from_headers({"content-range": "bytes 0-0/2048", "content-length": "1"}) == 2048


def test_mask_url_hides_credentials(monkeypatch, tmp_path):
    bind_config(monkeypatch, tmp_path)
    service = HttpDownloadService()

    assert service._mask_url("https://user:secret@example.com/file.zip?token=abc") == "https://***:***@example.com/file.zip?query=***"
    assert service._mask_url("https://example.com/file.zip?token=abc") == "https://example.com/file.zip?query=***"


def test_proxy_url_defaults_to_all_http_download_platforms(monkeypatch, tmp_path):
    bind_config(monkeypatch, tmp_path, proxy_url="127.0.0.1:7890")
    service = HttpDownloadService()

    assert service._proxy_url("http") == "http://127.0.0.1:7890"
    assert service._proxy_url("gofile") == "http://127.0.0.1:7890"
    assert service._proxy_url("transferit") == "http://127.0.0.1:7890"
    assert service._proxy_url("onedrive") == "http://127.0.0.1:7890"
    assert service._proxy_url("google_drive") == "http://127.0.0.1:7890"
    assert service._proxy_url("pikpak") == "http://127.0.0.1:7890"
    assert service._pikpak_api_proxy_url() == "http://127.0.0.1:7890"
    assert service._pikpak_download_proxy_url() == ""

    service._config().pikpak_api_use_proxy = False
    service._config().pikpak_download_use_proxy = True
    assert service._pikpak_api_proxy_url() == ""
    assert service._pikpak_download_proxy_url() == "http://127.0.0.1:7890"


def test_aria2_daemon_uses_pikpak_concurrency_as_global_upper_bound(monkeypatch, tmp_path):
    bind_config(
        monkeypatch,
        tmp_path,
        max_concurrent_downloads=3,
        pikpak_max_concurrent_downloads=6,
    )
    service = HttpDownloadService()

    assert service._aria2_max_concurrent_downloads() == 6

    service._config().max_concurrent_downloads = 10
    assert service._aria2_max_concurrent_downloads() == 10


def test_proxy_url_only_applies_to_selected_platforms(monkeypatch, tmp_path):
    bind_config(monkeypatch, tmp_path, proxy_url="http://127.0.0.1:7890", proxy_platforms=["gofile"])
    service = HttpDownloadService()

    assert service._proxy_url("gofile") == "http://127.0.0.1:7890"
    assert service._proxy_url("http") == ""
    assert service._proxy_url("pikpak") == ""
    assert service._proxy_url("google_drive") == ""


def test_sanitize_preview_masks_url_and_removes_original_url():
    preview = {
        "items": [
            {
                "ok": True,
                "url": "https://user:secret@example.com/file.zip?token=abc",
                "original_url": "https://user:secret@example.com/file.zip?token=abc",
            },
        ],
    }

    sanitized = sanitize_http_download_preview(preview)

    assert sanitized["items"][0]["url"] == "https://***:***@example.com/file.zip?query=***"
    assert sanitized["items"][0]["masked_url"] == "https://***:***@example.com/file.zip?query=***"
    assert "original_url" not in sanitized["items"][0]


def test_sanitize_metadata_removes_retry_urls_but_keeps_public_file_rows():
    metadata = {
        "urls": ["https://user:secret@example.com/a.zip"],
        "resolved_urls": ["https://cdn.example.com/a.zip?token=abc"],
        "download_files": [
            {
                "name": "a.zip",
                "url": "https://***:***@example.com/a.zip",
                "original_url": "https://user:secret@example.com/a.zip",
            },
        ],
        "failed_files": [
            {
                "url": "https://user:secret@example.com/b.zip",
                "original_url": "https://user:secret@example.com/b.zip",
            },
        ],
        "preview_items": [
            {"url": "https://user:secret@example.com/c.zip"},
        ],
        "source_items": [
            {"source": "pikpak", "url": "https://cdn.example.com/d.zip?token=abc", "original_url": "https://cdn.example.com/d.zip?token=abc"},
        ],
    }

    sanitized = sanitize_http_download_metadata(metadata)

    assert "urls" not in sanitized
    assert "resolved_urls" not in sanitized
    assert "original_url" not in sanitized["download_files"][0]
    assert sanitized["download_files"][0]["url"] == "https://***:***@example.com/a.zip"
    assert sanitized["failed_files"][0]["url"] == "https://***:***@example.com/b.zip"
    assert sanitized["preview_items"][0]["url"] == "https://***:***@example.com/c.zip"
    assert "original_url" not in sanitized["source_items"][0]
    assert sanitized["source_items"][0]["url"] == "https://cdn.example.com/d.zip?query=***"


def test_sanitize_preview_drops_resolved_urls_and_masks_source_items():
    preview = {
        "resolved_urls": ["https://cdn.example.com/a.zip?token=secret"],
        "source_items": [
            {"source": "pikpak", "url": "https://cdn.example.com/a.zip?token=secret", "original_url": "https://cdn.example.com/a.zip?token=secret"},
        ],
        "items": [],
    }

    sanitized = sanitize_http_download_preview(preview)

    assert "resolved_urls" not in sanitized
    assert "original_url" not in sanitized["source_items"][0]
    assert sanitized["source_items"][0]["url"] == "https://cdn.example.com/a.zip?query=***"


def test_sanitize_error_masks_url_credentials_and_tokens():
    message = "Cannot connect to http://user:secret@127.0.0.1:7890 via https://example.com/file.zip?token=abc"

    sanitized = sanitize_http_download_error(message)

    assert "secret" not in sanitized
    assert "token=abc" not in sanitized
    assert "http://***:***@127.0.0.1:7890" in sanitized
    assert "https://example.com/file.zip?query=***" in sanitized


def test_proxy_url_normalizes_scheme(monkeypatch, tmp_path):
    bind_config(monkeypatch, tmp_path, proxy_url="127.0.0.1:7890")
    service = HttpDownloadService()

    assert service._proxy_url() == "http://127.0.0.1:7890"


def test_proxy_url_falls_back_to_metadata_proxy(monkeypatch, tmp_path):
    bind_config(monkeypatch, tmp_path, proxy_url="", metadata_http_proxy="127.0.0.1:7890")
    service = HttpDownloadService()

    assert service._proxy_url() == "http://127.0.0.1:7890"


def test_proxy_url_prefers_http_downloader_proxy(monkeypatch, tmp_path):
    bind_config(
        monkeypatch,
        tmp_path,
        proxy_url="http://127.0.0.1:7891",
        metadata_http_proxy="127.0.0.1:7890",
    )
    service = HttpDownloadService()

    assert service._proxy_url() == "http://127.0.0.1:7891"


@pytest.mark.asyncio
async def test_preview_url_passes_provider_headers(monkeypatch, tmp_path):
    bind_config(monkeypatch, tmp_path, allow_private_network=True)
    service = HttpDownloadService()
    seen_headers = []

    class FakeResponse:
        status = 200
        url = "https://cdn.example.test/file.zip"
        headers = {
            "Content-Length": "12",
            "Accept-Ranges": "bytes",
            "Content-Disposition": 'attachment; filename="file.zip"',
        }

        async def __aenter__(self):
            return self

        async def __aexit__(self, *_args):
            return False

    class FakeSession:
        def __init__(self, *args, **kwargs):
            pass

        async def __aenter__(self):
            return self

        async def __aexit__(self, *_args):
            return False

        def head(self, _url, allow_redirects=True, headers=None, proxy=None):
            seen_headers.append(dict(headers or {}))
            return FakeResponse()

    async def fake_resolve_host_ips(_host):
        return ["93.184.216.34"]

    monkeypatch.setattr("app.core.http_download_service.aiohttp.ClientSession", FakeSession)
    monkeypatch.setattr(service, "_resolve_host_ips", fake_resolve_host_ips)

    preview = await service.preview_url(
        "https://cdn.example.test/file.zip",
        headers={"Cookie": "accountToken=secret-token"},
    )

    assert preview["ok"] is True
    assert seen_headers == [{"Cookie": "accountToken=secret-token"}]


def test_http_downloader_config_has_pikpak_defaults():
    cfg = HttpDownloaderConfig()

    assert cfg.gofile_token == ""
    assert cfg.gofile_max_concurrent_downloads == 2
    assert cfg.gofile_split == 5
    assert cfg.pikpak_enabled is False
    assert cfg.pikpak_transfer_dir == "/KikoeruManager"
    assert cfg.pikpak_auto_save_share is True


def test_pikpak_url_detection(monkeypatch, tmp_path):
    bind_config(monkeypatch, tmp_path)
    service = HttpDownloadService()

    assert service._is_pikpak_url("https://mypikpak.com/s/abc123")
    assert service._is_pikpak_url("https://drive.mypikpak.com/s/abc123")
    assert not service._is_pikpak_url("https://example.com/s/abc123")


def test_share_provider_url_detection(monkeypatch, tmp_path):
    bind_config(monkeypatch, tmp_path)
    service = HttpDownloadService()

    assert service._provider_source("https://gofile.io/d/abc123") == "gofile"
    assert service._provider_source("https://store1.gofile.io/download/direct/voice.zip") == "http"
    assert service._provider_source("https://transfer.it/t/iVqeTDhlyRbA") == "transferit"
    assert service._provider_source("https://1drv.ms/u/s!abc") == "onedrive"
    assert service._provider_source("https://drive.google.com/file/d/file-id/view?usp=sharing") == "google_drive"
    assert service._provider_source("https://drive.usercontent.google.com/download?id=file-id&export=download") == "google_drive"
    assert service._provider_source("https://example.com/file.zip") == "http"


def test_google_drive_direct_url_from_share_link(monkeypatch, tmp_path):
    bind_config(monkeypatch, tmp_path)
    service = HttpDownloadService()

    assert service._google_drive_direct_url("https://drive.google.com/file/d/file-id/view?usp=sharing") == "https://drive.usercontent.google.com/download?id=file-id&export=download"
    assert service._google_drive_direct_url("https://drive.google.com/open?id=file-id") == "https://drive.usercontent.google.com/download?id=file-id&export=download"


def test_google_drive_folder_id_from_share_link(monkeypatch, tmp_path):
    bind_config(monkeypatch, tmp_path)
    service = HttpDownloadService()

    folder_url = "https://drive.google.com/drive/folders/1Mq4yNPHMFlA7foAXjuCs_3DU-oN5ROim?usp=sharing"

    assert service._google_drive_folder_id_from_url(folder_url) == "1Mq4yNPHMFlA7foAXjuCs_3DU-oN5ROim"
    assert service._google_drive_is_folder_url(folder_url) is True
    assert service._google_drive_is_folder_url("https://drive.google.com/file/d/file-id/view") is False


def test_google_drive_resource_key_from_share_link(monkeypatch, tmp_path):
    bind_config(monkeypatch, tmp_path)
    service = HttpDownloadService()

    assert service._google_drive_resource_key_from_url("https://drive.google.com/file/d/file-id/view?resourcekey=0-key") == "0-key"
    assert service._google_drive_resource_key_from_url("https://drive.google.com/drive/folders/folder-id#resourcekey=0-key") == "0-key"
    assert service._google_drive_api_download_url_from_id("file-id", "0-key") == "https://www.googleapis.com/drive/v3/files/file-id?alt=media&supportsAllDrives=true&acknowledgeAbuse=true&resourceKey=0-key"


def test_google_drive_confirm_url_from_warning_html(monkeypatch, tmp_path):
    bind_config(monkeypatch, tmp_path)
    service = HttpDownloadService()
    html = """
    <form id="download-form" action="https://drive.usercontent.google.com/download" method="get">
      <input type="hidden" name="id" value="file-id">
      <input type="hidden" name="export" value="download">
      <input type="hidden" name="confirm" value="t">
      <input type="hidden" name="uuid" value="uuid-token">
    </form>
    <span class="uc-name-size"><a href="/open?id=file-id">RJ01603546.zip</a> (1.5G)</span>
    """

    url = service._google_drive_confirm_url_from_warning_html(
        html,
        "https://drive.usercontent.google.com/download?id=file-id&export=download",
    )

    assert url == "https://drive.usercontent.google.com/download?id=file-id&export=download&confirm=t&uuid=uuid-token"
    assert service._google_drive_size_from_warning_html(html) == int(1.5 * 1024 * 1024 * 1024)


def test_google_drive_html_error_message_classifies_quota_and_access(monkeypatch, tmp_path):
    bind_config(monkeypatch, tmp_path)
    service = HttpDownloadService()

    assert service._google_drive_html_error_message(
        "<title>Google Drive - Quota exceeded</title>"
        "Too many users have viewed or downloaded this file recently."
    ) == "Google Drive 后端直链被配额/登录态拦截：Google 返回 Quota exceeded HTML 页；浏览器登录态可能仍可下载，但当前后端请求无法复用浏览器 Cookie，请稍后重试或换源"
    assert service._google_drive_html_error_message(
        "You need access. Request access from the owner."
    ) == "Google Drive 文件需要访问权限，当前分享不是公开可下载"
    assert service._google_drive_html_error_message("Google Drive unexpected html") == "Google Drive 返回 HTML 页面，确认参数或访问权限已失效"


@pytest.mark.asyncio
async def test_google_drive_probe_uses_small_range_without_changing_stream_chunk(monkeypatch, tmp_path):
    bind_config(monkeypatch, tmp_path)
    service = HttpDownloadService()
    captured = {}

    class FakeContent:
        async def read(self, size):
            captured["read_size"] = size
            return b"PK\x03\x04" + b"x" * 64

    class FakeResponse:
        status = 206
        url = "https://drive.usercontent.google.com/download?id=file-id"
        headers = {
            "content-type": "application/octet-stream",
            "content-range": f"bytes 0-{GOOGLE_DRIVE_PROBE_BYTES - 1}/10485760",
            "content-length": str(GOOGLE_DRIVE_PROBE_BYTES),
        }

        def __init__(self):
            self.content = FakeContent()

        async def __aenter__(self):
            return self

        async def __aexit__(self, *_args):
            return False

    class FakeSession:
        def __init__(self, *args, **kwargs):
            captured["session_kwargs"] = kwargs

        async def __aenter__(self):
            return self

        async def __aexit__(self, *_args):
            return False

        def get(self, url, **kwargs):
            captured["headers"] = kwargs.get("headers") or {}
            return FakeResponse()

    monkeypatch.setattr("app.core.http_download_service.aiohttp.ClientSession", FakeSession)

    result = await service._google_drive_probe_download("https://drive.usercontent.google.com/download?id=file-id")

    assert captured["headers"]["Range"] == f"bytes=0-{GOOGLE_DRIVE_PROBE_BYTES - 1}"
    assert captured["read_size"] == GOOGLE_DRIVE_PROBE_BYTES
    assert result["prefix"].startswith("504b0304")
    assert GOOGLE_DRIVE_STREAM_CHUNK_BYTES > GOOGLE_DRIVE_PROBE_BYTES


def test_onedrive_direct_url_adds_download_param(monkeypatch, tmp_path):
    bind_config(monkeypatch, tmp_path)
    service = HttpDownloadService()

    assert service._onedrive_direct_url("https://1drv.ms/u/s!abc?e=token") == "https://1drv.ms/u/s!abc?e=token&download=1"


def test_pikpak_pass_code_from_query_and_fragment(monkeypatch, tmp_path):
    bind_config(monkeypatch, tmp_path)
    service = HttpDownloadService()

    assert service._parse_pikpak_pass_code("https://mypikpak.com/s/abc?pwd=9z8y") == "9z8y"
    assert service._parse_pikpak_pass_code("https://mypikpak.com/s/abc#提取码:abcd") == "abcd"
    assert service._parse_pikpak_pass_code("https://mypikpak.com/s/abc 提取码：A1b2") == "A1b2"
    assert service._pikpak_share_url("https://mypikpak.com/s/abc 提取码：A1b2") == "https://mypikpak.com/s/abc"
    assert service._pikpak_share_url("https://mypikpak.com/s/abc?pwd=A1b2") == "https://mypikpak.com/s/abc"


@pytest.mark.asyncio
async def test_collect_pikpak_share_files_passes_password_and_clean_url(monkeypatch, tmp_path):
    bind_config(monkeypatch, tmp_path)
    service = HttpDownloadService()
    calls = []

    class Client:
        async def get_share_info(self, share_link, pass_code=None):
            calls.append((share_link, pass_code))
            return {
                "share_id": "share-id",
                "pass_code_token": "token",
                "files": [{"id": "file-1", "name": "voice.zip", "kind": "drive#file"}],
            }

    await service._collect_pikpak_share_files(
        Client(),
        "https://mypikpak.com/s/share-id?pwd=A1b2",
    )

    assert calls == [("https://mypikpak.com/s/share-id", "A1b2")]


def test_pikpak_accounts_include_legacy_and_extra_accounts(monkeypatch, tmp_path):
    cfg = bind_config(
        monkeypatch,
        tmp_path,
        pikpak_enabled=True,
        pikpak_username="legacy@example.com",
        pikpak_password="legacy-pass",
        pikpak_accounts=[
            {
                "id": "second",
                "label": "二号",
                "enabled": True,
                "username": "second@example.com",
                "password": "pass",
                "encoded_token": "",
                "device_id": "dev-2",
                "transfer_dir": "/KikoeruManager-B",
            },
            {
                "id": "disabled",
                "enabled": False,
                "username": "disabled@example.com",
                "password": "pass",
            },
        ],
    )
    service = HttpDownloadService()

    accounts = service._pikpak_accounts()

    assert [item.id for item in accounts] == ["default", "second"]
    assert accounts[0].legacy is True
    assert accounts[1].transfer_dir == "/KikoeruManager-B"
    assert service._select_pikpak_account("second").username == "second@example.com"
    assert cfg.http_downloader.pikpak_accounts[0]["id"] == "second"


@pytest.mark.asyncio
async def test_collect_pikpak_share_files_walks_folder(monkeypatch, tmp_path):
    bind_config(monkeypatch, tmp_path)
    service = HttpDownloadService()

    class Client:
        async def get_share_info(self, share_link, pass_code=None):
            return {
                "share_id": "share-id",
                "pass_code_token": "token",
                "files": [
                    {"id": "folder-1", "name": "folder", "kind": "drive#folder"},
                    {"id": "file-1", "name": "root.zip", "kind": "drive#file"},
                ],
            }

        async def get_share_folder(self, share_id, pass_code_token, parent_id=None):
            assert share_id == "share-id"
            assert pass_code_token == "token"
            assert parent_id == "folder-1"
            return {"files": [{"id": "file-2", "name": "child.zip", "kind": "drive#file"}]}

    _info, files = await service._collect_pikpak_share_files(Client(), "https://mypikpak.com/s/share-id")

    assert [item["id"] for item in files] == ["file-2", "file-1"]
    assert files[0]["_relative_dir"] == "folder"


@pytest.mark.asyncio
async def test_collect_pikpak_share_files_reports_region_prohibited(monkeypatch, tmp_path):
    bind_config(monkeypatch, tmp_path)
    service = HttpDownloadService()

    class Client:
        async def get_share_info(self, share_link, pass_code=None):
            return {
                "share_status": "PROHIBITED",
                "share_status_text": "Sorry, sharing is not available in the current region",
                "files": [],
            }

    with pytest.raises(HttpDownloadError, match="地区不可用|当前账号/地区不可用"):
        await service._collect_pikpak_share_files(Client(), "https://mypikpak.com/s/share-id")


@pytest.mark.asyncio
async def test_copy_pikpak_share_files_maps_copied_ids(monkeypatch, tmp_path):
    bind_config(monkeypatch, tmp_path)
    service = HttpDownloadService()

    class Client:
        async def path_to_id(self, path, create=False):
            assert path == "/KikoeruManager"
            assert create is True
            return [{"id": "target-folder"}]

        async def restore(self, share_id, pass_code_token, file_ids, parent_id=None):
            assert share_id == "share-id"
            assert pass_code_token == "token"
            assert file_ids == ["src-1"]
            assert parent_id == "target-folder"
            return {"files": [{"original_file_id": "src-1", "id": "copied-1"}]}

    id_map = await service._copy_pikpak_share_files(Client(), ["src-1"], share_id="share-id", pass_code_token="token")

    assert id_map["src-1"] == "copied-1"


@pytest.mark.asyncio
async def test_copy_pikpak_share_files_reports_space_shortage(monkeypatch, tmp_path):
    bind_config(monkeypatch, tmp_path)
    service = HttpDownloadService()

    class Client:
        async def path_to_id(self, path, create=False):
            return [{"id": "target-folder"}]

        async def get_quota_info(self):
            return {"quota": {"limit": "100", "usage": "90", "usage_in_trash": "0"}}

        async def restore(self, share_id, pass_code_token, file_ids, parent_id=None):
            raise AssertionError("空间不足时不应该继续转存")

    with pytest.raises(HttpDownloadError, match="转存空间不足"):
        await service._copy_pikpak_share_files(Client(), ["src-1"], [{"id": "src-1", "size": 20}], share_id="share-id", pass_code_token="token")


@pytest.mark.asyncio
async def test_copy_pikpak_share_files_multi_splits_by_remaining_space(monkeypatch, tmp_path):
    bind_config(
        monkeypatch,
        tmp_path,
        pikpak_enabled=True,
        pikpak_accounts=[
            {"id": "small", "label": "小号", "enabled": True, "username": "small", "password": "p", "transfer_dir": "/Small"},
            {"id": "large", "label": "大号", "enabled": True, "username": "large", "password": "p", "transfer_dir": "/Large"},
        ],
    )
    service = HttpDownloadService()
    copied = {}

    class Client:
        def __init__(self, account_id, quota_remaining):
            self._kikoeru_pikpak_account = service._select_pikpak_account(account_id)
            self.quota_remaining = quota_remaining

        async def get_quota_info(self):
            return {"quota": {"limit": "100", "usage": str(100 - self.quota_remaining), "usage_in_trash": "0"}}

        async def get_share_info(self, share_link, pass_code=None):
            return {"share_id": "share-id", "pass_code_token": "token", "files": []}

        async def path_to_id(self, path, create=False):
            return [{"id": f"folder-{self._kikoeru_pikpak_account.id}"}]

        async def restore(self, share_id, pass_code_token, file_ids, parent_id=None):
            assert share_id == "share-id"
            assert pass_code_token == "token"
            assert parent_id == f"folder-{self._kikoeru_pikpak_account.id}"
            copied[self._kikoeru_pikpak_account.id] = list(file_ids)
            return {"files": [{"original_file_id": item, "id": f"{self._kikoeru_pikpak_account.id}-{item}"} for item in file_ids]}

    clients = {
        "small": Client("small", 60),
        "large": Client("large", 100),
    }

    async def fake_client(account_id="", *, account=None):
        return clients[(account.id if account else account_id) or "small"]

    monkeypatch.setattr(service, "_pikpak_client", fake_client)
    monkeypatch.setattr(service, "_close_pikpak_client", lambda _client: asyncio.sleep(0))

    id_map, account_by_source, reusable_clients = await service._copy_pikpak_share_files_multi(
        clients["small"],
        ["big", "mid"],
        [{"id": "big", "size": 90}, {"id": "mid", "size": 50}],
        share_link="https://mypikpak.com/s/share-id",
        share_id="share-id",
        pass_code_token="token",
    )

    assert copied["large"] == ["big"]
    assert copied["small"] == ["mid"]
    assert id_map["big"] == "large-big"
    assert id_map["mid"] == "small-mid"
    assert account_by_source["big"].id == "large"
    assert account_by_source["mid"].id == "small"
    assert reusable_clients == clients


@pytest.mark.asyncio
async def test_copy_pikpak_share_files_multi_reports_combined_space_shortage(monkeypatch, tmp_path):
    bind_config(
        monkeypatch,
        tmp_path,
        pikpak_enabled=True,
        pikpak_accounts=[
            {"id": "a", "label": "A", "enabled": True, "username": "a", "password": "p"},
            {"id": "b", "label": "B", "enabled": True, "username": "b", "password": "p"},
        ],
    )
    service = HttpDownloadService()

    class Client:
        def __init__(self, account_id, quota_remaining):
            self._kikoeru_pikpak_account = service._select_pikpak_account(account_id)
            self.quota_remaining = quota_remaining

        async def get_quota_info(self):
            return {"quota": {"limit": "100", "usage": str(100 - self.quota_remaining), "usage_in_trash": "0"}}

    clients = {"a": Client("a", 40), "b": Client("b", 45)}

    async def fake_client(account_id="", *, account=None):
        return clients[(account.id if account else account_id) or "a"]

    monkeypatch.setattr(service, "_pikpak_client", fake_client)
    monkeypatch.setattr(service, "_close_pikpak_client", lambda _client: asyncio.sleep(0))

    with pytest.raises(HttpDownloadError, match="多账号空间仍不足"):
        await service._copy_pikpak_share_files_multi(
            clients["a"],
            ["huge"],
            [{"id": "huge", "size": 80}],
            share_link="https://mypikpak.com/s/share-id",
        )


@pytest.mark.asyncio
async def test_pikpak_transfer_files_lists_transfer_dir(monkeypatch, tmp_path):
    bind_config(monkeypatch, tmp_path)
    service = HttpDownloadService()

    class Client:
        async def path_to_id(self, path, create=False):
            assert path == "/KikoeruManager"
            return [{"id": "target-folder"}]

        async def file_list(self, size=100, parent_id=None, next_page_token=None):
            assert parent_id == "target-folder"
            return {"files": [{"id": "file-1", "name": "cache.zip", "kind": "drive#file", "size": "12"}]}

    result = await service.pikpak_transfer_files(client=Client())

    assert result["files"][0]["name"] == "cache.zip"
    assert result["files"][0]["size_bytes"] == 12


@pytest.mark.asyncio
async def test_pikpak_transfer_files_lists_parent_id_without_path_lookup(monkeypatch, tmp_path):
    bind_config(monkeypatch, tmp_path)
    service = HttpDownloadService()

    class Client:
        async def path_to_id(self, path, create=False):
            raise AssertionError("parent_id 模式不应该重新定位转存目录")

        async def file_list(self, size=100, parent_id=None, next_page_token=None):
            assert parent_id == "folder-child"
            return {"files": [{"id": "file-2", "name": "inner.wav", "kind": "drive#file", "size": "34"}]}

    result = await service.pikpak_transfer_files(client=Client(), parent_id="folder-child")

    assert result["folder_id"] == "folder-child"
    assert result["parent_id"] == "folder-child"
    assert result["files"][0]["name"] == "inner.wav"
    assert result["files"][0]["parent_id"] == "folder-child"


@pytest.mark.asyncio
async def test_delete_pikpak_transfer_items_uses_trash(monkeypatch, tmp_path):
    bind_config(monkeypatch, tmp_path, pikpak_enabled=True, pikpak_encoded_token="token")
    service = HttpDownloadService()
    deleted = {}

    class Client:
        async def delete_to_trash(self, ids):
            deleted["ids"] = ids
            return {"ok": True}

        async def get_quota_info(self):
            return {"quota": {"limit": "100", "usage": "50", "usage_in_trash": "10"}}

        async def httpx_client(self):
            return None

    async def fake_client(account_id="", *, account=None):
        client = Client()
        client._kikoeru_pikpak_account = account or service._select_pikpak_account(account_id)
        return client

    async def fake_close(_client):
        return None

    monkeypatch.setattr(service, "_pikpak_client", fake_client)
    monkeypatch.setattr(service, "_close_pikpak_client", fake_close)

    result = await service.delete_pikpak_transfer_items(["file-1"], permanent=False)

    assert deleted["ids"] == ["file-1"]
    assert result["quota"]["remaining_bytes"] == 50
    assert result["account_id"] == "default"


@pytest.mark.asyncio
async def test_clear_pikpak_account_transfer_space_deletes_root_and_trash(monkeypatch, tmp_path):
    bind_config(monkeypatch, tmp_path, pikpak_enabled=True, pikpak_encoded_token="token")
    service = HttpDownloadService()
    deleted = []
    list_calls = []

    class Client:
        async def file_list(self, size=100, parent_id=None, next_page_token=None, additional_filters=None):
            list_calls.append((parent_id, additional_filters))
            if parent_id is None:
                return {"files": [{"id": "file-1", "name": "cache.zip", "kind": "drive#file"}]}
            if parent_id == "file-1":
                return {"files": []}
            if parent_id == "*":
                assert additional_filters == {"trashed": {"eq": True}}
                return {"files": [{"id": "trash-1", "name": "old.zip", "kind": "drive#file"}]}
            return {"files": []}

        async def delete_forever(self, ids):
            deleted.append(list(ids))
            return {"ok": True}

        async def get_quota_info(self):
            return {"quota": {"limit": "100", "usage": "0", "usage_in_trash": "0"}}

    async def fake_client(account_id="", *, account=None):
        client = Client()
        client._kikoeru_pikpak_account = account or service._select_pikpak_account(account_id)
        return client

    monkeypatch.setattr(service, "_pikpak_client", fake_client)
    monkeypatch.setattr(service, "_close_pikpak_client", lambda _client: asyncio.sleep(0))

    result = await service.clear_pikpak_account_transfer_space()

    assert deleted == [["file-1"], ["trash-1"]]
    assert (None, {"trashed": {"eq": False}}) in list_calls
    assert ("*", {"trashed": {"eq": True}}) in list_calls
    assert result["deleted_count"] == 2
    assert result["root_deleted_count"] == 1
    assert result["trash_deleted_count"] == 1
    assert result["quota"]["remaining_bytes"] == 100


@pytest.mark.asyncio
async def test_clear_all_pikpak_transfer_space_uses_bounded_account_concurrency(monkeypatch, tmp_path):
    bind_config(monkeypatch, tmp_path, pikpak_enabled=True)
    service = HttpDownloadService()
    accounts = [
        service._pikpak_account_from_payload({
            "id": f"account-{index}",
            "label": f"账号 {index}",
            "enabled": True,
            "username": f"user-{index}",
            "password": "password",
        })
        for index in range(5)
    ]
    active_count = 0
    max_active_count = 0

    async def fake_clear(*, account_id=""):
        nonlocal active_count, max_active_count
        active_count += 1
        max_active_count = max(max_active_count, active_count)
        await asyncio.sleep(0.01)
        active_count -= 1
        if account_id == "account-4":
            raise HttpDownloadError("清理失败")
        return {
            "account_id": account_id,
            "deleted_count": 2,
            "root_deleted_count": 1,
            "trash_deleted_count": 1,
        }

    monkeypatch.setattr(service, "_pikpak_accounts", lambda: accounts)
    monkeypatch.setattr(service, "clear_pikpak_account_transfer_space", fake_clear)

    result = await service.clear_all_pikpak_transfer_space()

    assert max_active_count == 3
    assert result["cleared_account_count"] == 4
    assert result["failed_account_count"] == 1
    assert result["deleted_count"] == 8


def test_pikpak_error_explains_quota(monkeypatch, tmp_path):
    bind_config(monkeypatch, tmp_path)
    service = HttpDownloadService()

    error = service._pikpak_error(RuntimeError("insufficient storage quota"), "转存分享文件")

    assert "账号空间不足" in str(error)


def test_pikpak_error_hints_country_code_for_captcha_init_params(monkeypatch, tmp_path):
    bind_config(monkeypatch, tmp_path)
    service = HttpDownloadService()

    error = service._pikpak_error(
        RuntimeError("meta.username expect 18950976769, but got map[phone_number:+8618950976769 result:accept], please check captcha init params"),
        "登录账号 18950976769",
    )

    text = str(error)
    assert "国家码" in text
    assert "+86" in text


def test_pikpak_status_uses_persisted_cache_by_default(monkeypatch, tmp_path):
    bind_config(
        monkeypatch,
        tmp_path,
        pikpak_enabled=True,
        pikpak_accounts=[{
            "id": "first",
            "label": "一号",
            "username": "first@example.com",
            "password": "pass",
            "transfer_dir": "/KikoeruManager",
        }],
    )
    service = HttpDownloadService()
    monkeypatch.setattr(service, "_pikpak_status_cache_delete_missing", lambda _ids: None)

    def cached_status(account, *, require_fresh=True):
        assert require_fresh is True
        return {
            "success": True,
            "enabled": True,
            "ready": True,
            "account": service._pikpak_account_public(account),
            "account_id": account.id,
            "account_label": account.label,
            "transfer_dir": account.transfer_dir,
            "quota": {"limit_bytes": 100, "usage_bytes": 40, "remaining_bytes": 60},
            "source": "cache",
            "cached": True,
            "cache_updated_at": "2026-01-01T00:00:00",
        }

    async def live_status(*_args, **_kwargs):
        raise AssertionError("默认读取状态不应该重新请求 PikPak")

    monkeypatch.setattr(service, "_pikpak_status_cache_read", cached_status)
    monkeypatch.setattr(service, "_pikpak_account_status", live_status)

    result = asyncio.run(service.pikpak_status())

    assert result["success"] is True
    assert result["cached"] is True
    assert result["accounts"][0]["source"] == "cache"
    assert result["total_remaining_bytes"] == 60


def test_pikpak_status_returns_stale_cache_and_refreshes_background(monkeypatch, tmp_path):
    bind_config(
        monkeypatch,
        tmp_path,
        pikpak_enabled=True,
        pikpak_accounts=[{
            "id": "first",
            "label": "一号",
            "username": "first@example.com",
            "password": "pass",
        }],
    )
    service = HttpDownloadService()
    monkeypatch.setattr(service, "_pikpak_status_cache_delete_missing", lambda _ids: None)
    refreshes = []

    def cached_status(account, *, require_fresh=True):
        if require_fresh:
            return None
        return {
            "success": True,
            "enabled": True,
            "ready": True,
            "account": service._pikpak_account_public(account),
            "account_id": account.id,
            "account_label": account.label,
            "transfer_dir": account.transfer_dir,
            "quota": {"limit_bytes": 100, "usage_bytes": 50, "remaining_bytes": 50},
            "source": "cache",
            "cached": True,
            "cache_updated_at": "2026-01-01T00:00:00",
        }

    async def live_status(*_args, **_kwargs):
        raise AssertionError("有 stale cache 时普通状态请求不应该同步等待 PikPak")

    monkeypatch.setattr(service, "_pikpak_status_cache_read", cached_status)
    monkeypatch.setattr(service, "_pikpak_account_status", live_status)
    monkeypatch.setattr(service, "_start_pikpak_status_background_refresh", lambda account: refreshes.append(account.id))

    result = asyncio.run(service.pikpak_status())

    assert result["success"] is True
    assert result["stale"] is True
    assert result["refreshing"] is True
    assert result["accounts"][0]["stale"] is True
    assert refreshes == ["first"]


def test_pikpak_status_force_refresh_bypasses_cache(monkeypatch, tmp_path):
    bind_config(
        monkeypatch,
        tmp_path,
        pikpak_enabled=True,
        pikpak_accounts=[{
            "id": "first",
            "label": "一号",
            "username": "first@example.com",
            "password": "pass",
        }],
    )
    service = HttpDownloadService()
    calls = []
    monkeypatch.setattr(service, "_pikpak_status_cache_delete_missing", lambda _ids: None)
    monkeypatch.setattr(service, "_pikpak_status_cache_read", lambda *_args, **_kwargs: (_ for _ in ()).throw(AssertionError("强制刷新不该读缓存")))

    async def live_status(account, *, include_files=False, limit=100):
        calls.append((account.id, include_files, limit))
        return {
            "success": True,
            "enabled": True,
            "ready": True,
            "account": service._pikpak_account_public(account),
            "account_id": account.id,
            "account_label": account.label,
            "transfer_dir": account.transfer_dir,
            "quota": {"limit_bytes": 100, "usage_bytes": 10, "remaining_bytes": 90},
            "source": "live",
            "cached": False,
        }

    monkeypatch.setattr(service, "_pikpak_account_status", live_status)

    result = asyncio.run(service.pikpak_status(force_refresh=True, limit=1))

    assert calls == [("first", False, 1)]
    assert result["cached"] is False
    assert result["accounts"][0]["source"] == "live"


@pytest.mark.asyncio
async def test_pikpak_status_force_refresh_uses_bounded_account_concurrency(monkeypatch, tmp_path):
    bind_config(monkeypatch, tmp_path, pikpak_enabled=True)
    service = HttpDownloadService()
    accounts = [
        service._pikpak_account_from_payload({
            "id": f"account-{index}",
            "label": f"账号 {index}",
            "enabled": True,
            "username": f"user-{index}",
            "password": "password",
        })
        for index in range(5)
    ]
    active_count = 0
    max_active_count = 0

    async def live_status(account, *, include_files=False, limit=100):
        nonlocal active_count, max_active_count
        active_count += 1
        max_active_count = max(max_active_count, active_count)
        await asyncio.sleep(0.01)
        active_count -= 1
        if account.id == "account-4":
            raise HttpDownloadError("检测失败")
        return {
            "success": True,
            "enabled": True,
            "ready": True,
            "account": service._pikpak_account_public(account),
            "account_id": account.id,
            "account_label": account.label,
            "quota": {"limit_bytes": 100, "usage_bytes": 10, "remaining_bytes": 90},
            "source": "live",
            "cached": False,
        }

    monkeypatch.setattr(service, "_pikpak_accounts", lambda include_disabled=True: accounts)
    monkeypatch.setattr(service, "_pikpak_status_cache_delete_missing", lambda _ids: None)
    monkeypatch.setattr(service, "_pikpak_status_cache_write", lambda *_args, **_kwargs: None)
    monkeypatch.setattr(service, "_pikpak_account_status_with_timeout", live_status)

    result = await service.pikpak_status(force_refresh=True, limit=1)

    assert max_active_count == 5
    assert [item["account_id"] for item in result["accounts"]] == [
        "account-0",
        "account-1",
        "account-2",
        "account-3",
        "account-4",
    ]
    assert sum(1 for item in result["accounts"] if item["success"]) == 4
    assert result["accounts"][-1]["success"] is False


@pytest.mark.asyncio
async def test_pikpak_account_status_skips_duplicate_login_check(monkeypatch, tmp_path):
    bind_config(monkeypatch, tmp_path, pikpak_enabled=True)
    service = HttpDownloadService()
    account = service._pikpak_account_from_payload({
        "id": "checked",
        "label": "已校验账号",
        "username": "checked@example.com",
        "password": "password",
    })

    class Client:
        async def user_info(self):
            raise AssertionError("状态读取应直接用容量请求校验 token，不应请求 user_info")

        async def get_quota_info(self):
            return {"quota": {"limit": "100", "usage": "25", "usage_in_trash": "0"}}

        async def get_transfer_quota(self):
            return {}

        async def vip_info(self):
            return {}

    monkeypatch.setattr(service, "_pikpak_client", lambda *, account=None, account_id="", verify_token=True: asyncio.sleep(0, result=Client()))
    monkeypatch.setattr(service, "_close_pikpak_client", lambda _client: asyncio.sleep(0))
    monkeypatch.setattr(service, "_pikpak_status_cache_write", lambda *_args, **_kwargs: None)

    result = await service._pikpak_account_status(account)

    assert result["success"] is True
    assert result["quota"]["remaining_bytes"] == 75


@pytest.mark.asyncio
async def test_pikpak_account_status_falls_back_to_password_when_token_not_found(monkeypatch, tmp_path):
    bind_config(monkeypatch, tmp_path, pikpak_enabled=True)
    service = HttpDownloadService()
    account = service._pikpak_account_from_payload({
        "id": "second",
        "label": "二号",
        "username": "second@example.com",
        "password": "pass",
        "encoded_token": "stale-token",
    })
    calls = []

    class Client:
        encoded_token = "stale-token"

        async def user_info(self):
            raise AssertionError("状态读取不应额外请求 user_info")

        async def login(self):
            calls.append("login")
            self.encoded_token = "fresh-token"

        async def get_quota_info(self):
            calls.append("quota")
            if calls.count("quota") == 1:
                raise RuntimeError("Not Found")
            return {"quota": {"limit": "100", "usage": "25", "usage_in_trash": "0"}}

        async def get_transfer_quota(self):
            return {}

        async def vip_info(self):
            return {}

        class httpx_client:
            @staticmethod
            async def aclose():
                return None

    monkeypatch.setattr(service, "_pikpak_client", lambda *, account=None, account_id="", verify_token=True: asyncio.sleep(0, result=Client()))
    monkeypatch.setattr(service, "_save_pikpak_token_callback", lambda *_args, **_kwargs: asyncio.sleep(0))

    result = await service._pikpak_account_status(account)

    assert result["success"] is True
    assert result["quota"]["remaining_bytes"] == 75
    assert calls == ["quota", "login", "quota"]


@pytest.mark.asyncio
async def test_resolve_source_urls_rejects_pikpak_when_not_configured(monkeypatch, tmp_path):
    bind_config(monkeypatch, tmp_path, pikpak_enabled=True, pikpak_username="", pikpak_password="", pikpak_encoded_token="")
    service = HttpDownloadService()

    with pytest.raises(HttpDownloadError, match="PikPak 未配置"):
        await service.resolve_source_urls(["https://mypikpak.com/s/share-id"])


@pytest.mark.asyncio
async def test_preview_urls_uses_resolved_pikpak_urls(monkeypatch, tmp_path):
    bind_config(monkeypatch, tmp_path)
    service = HttpDownloadService()

    async def fake_resolve_source_urls(urls, materialize=False):
        return {
            "urls": ["https://cdn.example.com/a.zip?token=secret"],
            "source_items": [{"source": "pikpak", "url": "https://cdn.example.com/a.zip?token=secret"}],
            "failed_items": [],
            "source_modes": ["pikpak"],
        }

    async def fake_preview_url(raw_url, target_subdir="", conflict_policy="", headers=None):
        assert headers == {}
        return {
            "ok": True,
            "url": raw_url,
            "masked_url": service._mask_url(raw_url),
            "host": "cdn.example.com",
            "filename": "a.zip",
            "relative_path": "a.zip",
            "final_path": str(tmp_path / "downloads" / "a.zip"),
            "target_dir": str(tmp_path / "downloads"),
            "size_bytes": 10,
            "resumable": True,
        }

    monkeypatch.setattr(service, "resolve_source_urls", fake_resolve_source_urls)
    monkeypatch.setattr(service, "preview_url", fake_preview_url)

    preview = await service.preview_urls(["https://mypikpak.com/s/share-id"])
    public_preview = sanitize_http_download_preview(preview)

    assert preview["resolved_urls"] == ["https://cdn.example.com/a.zip?token=secret"]
    assert preview["source_modes"] == ["pikpak"]
    assert "resolved_urls" not in public_preview
    assert public_preview["items"][0]["url"] == "https://cdn.example.com/a.zip?query=***"


@pytest.mark.asyncio
async def test_preview_selection_keeps_pikpak_probe_failure_with_other_files(monkeypatch, tmp_path):
    bind_config(monkeypatch, tmp_path)
    service = HttpDownloadService()
    source_items = [
        {
            "source": "pikpak",
            "share_url": "https://mypikpak.com/s/share-id",
            "original_url": f"https://cdn.example.com/voice.7z.{suffix}?token=secret",
            "file_id": f"file-{suffix}",
            "download_file_id": f"copy-file-{suffix}",
            "filename": f"voice.7z.{suffix}",
            "size_bytes": 20,
        }
        for suffix in ("001", "003")
    ]

    async def fake_resolve_source_urls(*_args, **_kwargs):
        return {
            "urls": [item["original_url"] for item in source_items],
            "source_items": source_items,
            "failed_items": [],
            "source_modes": ["pikpak"],
        }

    async def fake_preview_url(raw_url, target_subdir="", conflict_policy="", headers=None):
        if raw_url.endswith("003?token=secret"):
            return {
                "ok": False,
                "url": raw_url,
                "masked_url": service._mask_url(raw_url),
                "reason": "Cannot connect to host cdn.example.com:443 ssl:default [None]",
            }
        return {
            "ok": True,
            "url": raw_url,
            "masked_url": service._mask_url(raw_url),
            "host": "cdn.example.com",
            "filename": "voice.7z.001",
            "relative_path": "voice.7z.001",
            "final_path": str(tmp_path / "downloads" / "voice.7z.001"),
            "target_dir": str(tmp_path / "downloads"),
            "size_bytes": 20,
            "resumable": True,
        }

    monkeypatch.setattr(service, "resolve_source_urls", fake_resolve_source_urls)
    monkeypatch.setattr(service, "preview_url", fake_preview_url)

    preview = await service.preview_urls(
        ["https://mypikpak.com/s/share-id"],
        materialize_sources=True,
    )
    filtered = service.filter_preview_selection(
        preview,
        selected_items=[
            {"source": "pikpak", "file_id": "file-001", "filename": "voice.7z.001"},
            {"source": "pikpak", "file_id": "file-003", "filename": "voice.7z.003"},
        ],
    )

    assert filtered["ok_count"] == 1
    assert filtered["failed_count"] == 1
    failure = next(item for item in filtered["items"] if not item.get("ok"))
    assert failure["source"] == "pikpak"
    assert failure["file_id"] == "file-003"
    assert failure["download_file_id"] == "copy-file-003"
    assert failure["filename"] == "voice.7z.003"
    assert "Cannot connect to host" in failure["reason"]


@pytest.mark.asyncio
async def test_preview_urls_shows_pikpak_share_without_materializing(monkeypatch, tmp_path):
    bind_config(monkeypatch, tmp_path)
    service = HttpDownloadService()

    async def fake_resolve_source_urls(urls, materialize=False):
        assert materialize is False
        return {
            "urls": [],
            "source_items": [
                {
                    "source": "pikpak",
                    "share_url": "https://mypikpak.com/s/share-id",
                    "url": "https://mypikpak.com/s/share-id",
                    "filename": "voice.zip",
                    "size_bytes": 12,
                    "preview_only": True,
                }
            ],
            "failed_items": [],
            "source_modes": ["pikpak"],
        }

    monkeypatch.setattr(service, "resolve_source_urls", fake_resolve_source_urls)

    preview = await service.preview_urls(["https://mypikpak.com/s/share-id"], target_subdir="pikpak")

    assert preview["ok_count"] == 1
    assert preview["needs_materialize"] is True
    assert preview["items"][0]["source"] == "pikpak"
    assert preview["items"][0]["relative_path"] == "pikpak/voice.zip"


@pytest.mark.asyncio
async def test_resolve_gofile_uses_guest_token_when_unconfigured(monkeypatch, tmp_path):
    bind_config(monkeypatch, tmp_path)
    service = HttpDownloadService()
    guest_token_calls = 0

    async def fake_guest_token():
        nonlocal guest_token_calls
        guest_token_calls += 1
        return "guest-token"

    async def fake_fetch_json(url, headers=None, method="GET", platform="http"):
        parsed = urlparse(url)
        query = parse_qs(parsed.query, keep_blank_values=True)
        assert parsed.scheme == "https"
        assert parsed.netloc == "api.gofile.io"
        assert parsed.path == "/contents/content-id"
        assert query == {
            "contentFilter": [""],
            "page": ["1"],
            "pageSize": ["1000"],
            "sortField": ["createTime"],
            "sortDirection": ["-1"],
        }
        assert headers["Authorization"] == "Bearer guest-token"
        assert headers["X-Website-Token"] == service._gofile_website_token("guest-token")
        return {
            "status": "ok",
            "data": {
                "id": "content-id",
                "name": "root",
                "type": "folder",
                "children": {
                    "file-1": {
                        "id": "file-1",
                        "name": "voice.zip",
                        "type": "file",
                        "size": 12,
                        "link": "https://store1.gofile.io/download/direct/voice.zip",
                    }
                },
            },
        }

    monkeypatch.setattr(service, "_gofile_guest_token", fake_guest_token)
    monkeypatch.setattr(service, "_fetch_json", fake_fetch_json)

    result = await service._collect_gofile_files("https://gofile.io/d/content-id")

    assert guest_token_calls == 1
    assert result["token_configured"] is False
    assert result["files"][0]["filename"] == "voice.zip"
    assert result["files"][0]["aria2_header"] == ["Cookie: accountToken=guest-token"]


@pytest.mark.asyncio
async def test_fetch_json_retries_transient_errors(monkeypatch, tmp_path):
    bind_config(monkeypatch, tmp_path)
    service = HttpDownloadService()
    calls = 0

    async def fake_sleep(_seconds):
        return None

    async def fake_fetch_json_once(url, headers=None, method="GET", platform="http"):
        nonlocal calls
        calls += 1
        if calls == 1:
            raise TimeoutError("first timeout")
        return {"status": "ok"}

    monkeypatch.setattr("app.core.http_download_service.asyncio.sleep", fake_sleep)
    monkeypatch.setattr(service, "_fetch_json_once", fake_fetch_json_once)

    assert await service._fetch_json("https://api.gofile.io/contents/content-id") == {"status": "ok"}
    assert calls == 2


@pytest.mark.asyncio
async def test_gofile_guest_token_is_new_for_each_session(monkeypatch, tmp_path):
    bind_config(monkeypatch, tmp_path)
    service = HttpDownloadService()
    calls = 0

    async def fake_fetch_json(url, headers=None, method="GET", platform="http"):
        nonlocal calls
        calls += 1
        assert url == "https://api.gofile.io/accounts"
        assert method == "POST"
        return {"status": "ok", "data": {"token": f"guest-token-{calls}"}}

    monkeypatch.setattr(service, "_fetch_json", fake_fetch_json)

    assert await service._gofile_guest_token() == "guest-token-1"
    assert await service._gofile_guest_token() == "guest-token-2"
    assert calls == 2


@pytest.mark.asyncio
async def test_gofile_concurrent_sessions_keep_separate_cookies(monkeypatch, tmp_path):
    bind_config(monkeypatch, tmp_path)
    service = HttpDownloadService()
    accounts = 0
    contents_ready = asyncio.Event()
    tokens = []

    async def fetch(url, *, method="GET", headers=None):
        nonlocal accounts
        if url.endswith("/accounts"):
            accounts += 1
            return {"status": "ok", "data": {"token": f"guest-{accounts}"}}
        token = headers["Authorization"].removeprefix("Bearer ")
        tokens.append(token)
        if len(tokens) == 2:
            contents_ready.set()
        await asyncio.wait_for(contents_ready.wait(), timeout=2)
        assert headers["X-Website-Token"] == service._gofile_website_token(token)
        return {"status": "ok", "data": {
            "type": "folder", "children": {
                str(index): {"id": str(index), "type": "file", "name": f"part-{index}.zip",
                             "link": f"https://store1.gofile.io/download/direct/part-{index}.zip"}
                for index in range(2)
            },
        }}

    monkeypatch.setattr(service, "_fetch_gofile_json", fetch)
    first, second = await asyncio.gather(
        service._collect_gofile_files("https://gofile.io/d/first"),
        service._collect_gofile_files("https://gofile.io/d/second"),
    )
    assert accounts == 2
    for result, token in ((first, "guest-1"), (second, "guest-2")):
        assert len(result["files"]) == 2
        for item in result["files"]:
            assert item["headers"] == {"Cookie": f"accountToken={token}"}
            assert item["aria2_header"] == [f"Cookie: accountToken={token}"]
            assert "headers" not in sanitize_http_download_item(item)
            assert "aria2_header" not in sanitize_http_download_item(item)


@pytest.mark.asyncio
async def test_resolve_gofile_folder_files(monkeypatch, tmp_path):
    bind_config(monkeypatch, tmp_path, gofile_token="secret-token")
    service = HttpDownloadService()

    async def fake_fetch_json(url, headers=None, method="GET", platform="http"):
        parsed = urlparse(url)
        query = parse_qs(parsed.query, keep_blank_values=True)
        assert parsed.scheme == "https"
        assert parsed.netloc == "api.gofile.io"
        assert parsed.path == "/contents/content-id"
        assert query == {
            "contentFilter": [""],
            "page": ["1"],
            "pageSize": ["1000"],
            "sortField": ["createTime"],
            "sortDirection": ["-1"],
        }
        assert headers["Authorization"] == "Bearer secret-token"
        assert headers["X-Website-Token"] == service._gofile_website_token("secret-token")
        return {
            "status": "ok",
            "data": {
                "id": "content-id",
                "name": "root",
                "type": "folder",
                "children": {
                    "file-1": {
                        "id": "file-1",
                        "name": "voice.zip",
                        "type": "file",
                        "size": 12,
                        "link": "https://store1.gofile.io/download/direct/voice.zip",
                    }
                },
            },
        }

    monkeypatch.setattr(service, "_fetch_json", fake_fetch_json)

    result = await service._collect_gofile_files("https://gofile.io/d/content-id")

    assert result["files"][0]["filename"] == "voice.zip"
    assert result["files"][0]["source"] == "gofile"
    assert result["files"][0]["aria2_header"] == ["Cookie: accountToken=secret-token"]


def test_gofile_website_token_matches_gofile_formula(monkeypatch, tmp_path):
    bind_config(monkeypatch, tmp_path)
    service = HttpDownloadService()
    import hashlib as _hashlib

    from app.core import http_download_service as module

    monkeypatch.setattr(module.time, "time", lambda: 1_000_000_000)
    expected_slot = str(int(1_000_000_000 // 14400) + 2)
    expected = _hashlib.sha256(
        (
            f"{module._GOFILE_USER_AGENT}::{module._GOFILE_LANGUAGE}::guest-token::"
            f"{expected_slot}::{module._GOFILE_WEBSITE_TOKEN_SALT}"
        ).encode("utf-8")
    ).hexdigest()
    assert service._gofile_website_token("guest-token", window_offset=2) == expected
    # 盐值回归保护：Gofile 轮换盐值时必须同步更新
    assert module._GOFILE_WEBSITE_TOKEN_SALT == "12af056dacea0b"


@pytest.mark.asyncio
async def test_collect_gofile_files_retries_previous_window_on_not_premium(monkeypatch, tmp_path):
    bind_config(monkeypatch, tmp_path, gofile_token="secret-token")
    service = HttpDownloadService()
    seen_tokens = []
    calls = 0

    async def fake_fetch_json(url, headers=None, method="GET", platform="http"):
        nonlocal calls
        calls += 1
        seen_tokens.append(headers["X-Website-Token"])
        if calls == 1:
            raise HttpDownloadError("源站 API 返回 HTTP 401: {...}", api_status="error-notPremium")
        return {
            "status": "ok",
            "data": {
                "id": "content-id",
                "type": "folder",
                "name": "root",
                "children": {
                    "file-1": {
                        "id": "file-1",
                        "name": "voice.zip",
                        "type": "file",
                        "size": 12,
                        "link": "https://store1.gofile.io/download/direct/voice.zip",
                    }
                },
            },
        }

    monkeypatch.setattr(service, "_fetch_json", fake_fetch_json)

    result = await service._collect_gofile_files("https://gofile.io/d/content-id")

    assert calls == 2
    assert seen_tokens[0] == service._gofile_website_token("secret-token", window_offset=0)
    assert seen_tokens[1] == service._gofile_website_token("secret-token", window_offset=-1)
    assert result["files"][0]["filename"] == "voice.zip"


@pytest.mark.asyncio
async def test_collect_gofile_files_retries_rate_limit_with_backoff(monkeypatch, tmp_path):
    bind_config(monkeypatch, tmp_path, gofile_token="secret-token")
    service = HttpDownloadService()
    calls = 0
    sleep_seconds = []

    async def fake_fetch_json(url, headers=None, method="GET", platform="http"):
        nonlocal calls
        calls += 1
        if calls == 1:
            raise HttpDownloadError("源站 API 返回 HTTP 429: {...}", api_status="error-rateLimit")
        return {
            "status": "ok",
            "data": {
                "id": "content-id",
                "type": "folder",
                "name": "root",
                "children": {
                    "file-1": {
                        "id": "file-1",
                        "name": "voice.zip",
                        "type": "file",
                        "size": 12,
                        "link": "https://store1.gofile.io/download/direct/voice.zip",
                    }
                },
            },
        }

    async def fake_sleep(seconds):
        sleep_seconds.append(seconds)

    monkeypatch.setattr(service, "_fetch_json", fake_fetch_json)
    monkeypatch.setattr("app.core.http_download_service.asyncio.sleep", fake_sleep)

    result = await service._collect_gofile_files("https://gofile.io/d/content-id")

    assert calls == 2
    assert sleep_seconds and sleep_seconds[0] > 0
    assert result["files"][0]["filename"] == "voice.zip"


@pytest.mark.asyncio
async def test_collect_gofile_files_not_premium_exhausted_raises_friendly_message(monkeypatch, tmp_path):
    bind_config(monkeypatch, tmp_path, gofile_token="secret-token")
    service = HttpDownloadService()

    async def fake_fetch_json(url, headers=None, method="GET", platform="http"):
        raise HttpDownloadError("源站 API 返回 HTTP 401: {...}", api_status="error-notPremium")

    monkeypatch.setattr(service, "_fetch_json", fake_fetch_json)

    with pytest.raises(HttpDownloadError, match="error-notPremium"):
        await service._collect_gofile_files("https://gofile.io/d/content-id")


@pytest.mark.asyncio
async def test_collect_gofile_files_rate_limit_exhausted_raises_rate_limit_message(monkeypatch, tmp_path):
    bind_config(monkeypatch, tmp_path, gofile_token="secret-token")
    service = HttpDownloadService()
    sleep_seconds = []

    async def fake_fetch_json(url, headers=None, method="GET", platform="http"):
        raise HttpDownloadError("源站 API 返回 HTTP 429: {...}", api_status="error-rateLimit")

    async def fake_sleep(seconds):
        sleep_seconds.append(seconds)

    monkeypatch.setattr(service, "_fetch_json", fake_fetch_json)
    monkeypatch.setattr("app.core.http_download_service.asyncio.sleep", fake_sleep)

    with pytest.raises(HttpDownloadError, match="error-rateLimit"):
        await service._collect_gofile_files("https://gofile.io/d/content-id")
    assert len(sleep_seconds) == 2


@pytest.mark.asyncio
async def test_collect_google_drive_folder_files_from_embedded_folder_view(monkeypatch, tmp_path):
    bind_config(monkeypatch, tmp_path)
    service = HttpDownloadService()
    folder_url = "https://drive.google.com/drive/folders/folder-id?usp=sharing"
    file_id = "1A2B3C4D5E6F7G8H9I0J"
    page = f"""<html><body>
      <a class="flip-entry-title" href="https://drive.google.com/file/d/{file_id}/view?usp=drive_web">RJ01581253.zip</a>
    </body></html>"""

    async def fake_fetch_text(url, headers=None, platform="http"):
        assert url == "https://drive.google.com/embeddedfolderview?id=folder-id#list"
        assert headers["User-Agent"]
        return page

    monkeypatch.setattr(service, "_fetch_text", fake_fetch_text)

    result = await service._collect_google_drive_folder_files(folder_url)

    assert result["folder_id"] == "folder-id"
    assert len(result["files"]) == 1
    assert result["files"][0]["source"] == "google_drive"
    assert result["files"][0]["file_id"] == file_id
    assert result["files"][0]["filename"] == "RJ01581253.zip"
    assert result["files"][0]["size_bytes"] == 0
    assert result["files"][0]["url"] == f"https://drive.usercontent.google.com/download?id={file_id}&export=download"


@pytest.mark.asyncio
async def test_collect_google_drive_folder_files_falls_back_to_page_json(monkeypatch, tmp_path):
    bind_config(monkeypatch, tmp_path)
    service = HttpDownloadService()
    folder_url = "https://drive.google.com/drive/folders/folder-id?usp=sharing"
    file_id = "1A2B3C4D5E6F7G8H9I0J"
    page = f"""
    <html><script>
    AF_initDataCallback({{key: 'ds:0', data: [[
      ["{file_id}", null, "RJ01581253.zip", "application/zip", 4804731653],
      ["folder-child-id-1234567890", null, "子目录", "application/vnd.google-apps.folder", 0]
    ]] }});
    </script></html>
    """
    fetched = []

    async def fake_fetch_text(url, headers=None, platform="http"):
        fetched.append(url)
        if "embeddedfolderview" in url:
            return "<html><body>empty</body></html>"
        return page

    monkeypatch.setattr(service, "_fetch_text", fake_fetch_text)

    result = await service._collect_google_drive_folder_files(folder_url)

    assert fetched == [
        "https://drive.google.com/embeddedfolderview?id=folder-id#list",
        "https://drive.google.com/drive/folders/folder-id?usp=sharing",
    ]
    assert len(result["files"]) == 1
    assert result["files"][0]["file_id"] == file_id
    assert result["files"][0]["size_bytes"] == 4804731653


@pytest.mark.asyncio
async def test_collect_google_drive_folder_files_uses_drive_api(monkeypatch, tmp_path):
    bind_config(
        monkeypatch,
        tmp_path,
        google_drive_oauth_enabled=True,
        google_drive_client_id="client-id",
        google_drive_client_secret="client-secret",
        google_drive_refresh_token="refresh-token",
    )
    service = HttpDownloadService()
    calls = []

    async def fake_api_json(url, resource_keys=None):
        calls.append((url, resource_keys))
        return {
            "files": [
                {
                    "id": "file-id",
                    "name": "RJ01603546.zip",
                    "mimeType": "application/zip",
                    "size": "1610612736",
                    "resourceKey": "0-file-key",
                },
                {
                    "id": "folder-child-id",
                    "name": "子目录",
                    "mimeType": "application/vnd.google-apps.folder",
                },
            ],
        }

    monkeypatch.setattr(service, "_google_drive_api_json", fake_api_json)

    result = await service._collect_google_drive_folder_files("https://drive.google.com/drive/folders/folder-id?resourcekey=0-folder-key")

    assert result["source"] == "google_drive_api"
    assert len(result["files"]) == 1
    assert result["files"][0]["google_drive_api"] is True
    assert result["files"][0]["file_id"] == "file-id"
    assert result["files"][0]["resource_key"] == "0-file-key"
    assert result["files"][0]["size_bytes"] == 1610612736
    assert calls[0][1] == {"folder-id": "0-folder-key"}
    assert "includeItemsFromAllDrives=true" in calls[0][0]
    assert "supportsAllDrives=true" in calls[0][0]


@pytest.mark.asyncio
async def test_resolve_google_drive_single_file_uses_drive_api(monkeypatch, tmp_path):
    bind_config(
        monkeypatch,
        tmp_path,
        google_drive_oauth_enabled=True,
        google_drive_client_id="client-id",
        google_drive_client_secret="client-secret",
        google_drive_refresh_token="refresh-token",
    )
    service = HttpDownloadService()

    async def fake_api_metadata(file_id, resource_key=""):
        assert file_id == "file-id"
        assert resource_key == "0-key"
        return {
            "id": "file-id",
            "name": "voice.zip",
            "mimeType": "application/zip",
            "size": "6",
            "resourceKey": "0-key",
        }

    monkeypatch.setattr(service, "_google_drive_api_file_metadata", fake_api_metadata)

    result = await service.resolve_source_urls(["https://drive.google.com/file/d/file-id/view?resourcekey=0-key"])

    item = result["source_items"][0]
    assert item["google_drive_api"] is True
    assert item["filename"] == "voice.zip"
    assert item["size_bytes"] == 6
    assert item["url"] == "https://www.googleapis.com/drive/v3/files/file-id?alt=media&supportsAllDrives=true&acknowledgeAbuse=true&resourceKey=0-key"


@pytest.mark.asyncio
async def test_preview_urls_falls_back_to_google_drive_folder_metadata_when_probe_fails(monkeypatch, tmp_path):
    bind_config(monkeypatch, tmp_path)
    service = HttpDownloadService()

    async def fake_resolve_source_urls(urls, materialize=False):
        return {
            "urls": ["https://drive.usercontent.google.com/download?id=file-id&export=download"],
            "source_items": [{
                "source": "google_drive",
                "share_url": "https://drive.google.com/drive/folders/folder-id?usp=sharing",
                "url": "https://drive.usercontent.google.com/download?id=file-id&export=download",
                "masked_url": "https://drive.usercontent.google.com/download?query=***",
                "filename": "RJ01581253.zip",
                "size_bytes": 4804731653,
                "file_id": "file-id",
            }],
            "failed_items": [],
            "source_modes": ["google_drive"],
        }

    async def fake_preview_url(raw_url, target_subdir="", conflict_policy="", headers=None):
        return {"ok": False, "url": raw_url, "reason": "源站返回 HTTP 403"}

    monkeypatch.setattr(service, "resolve_source_urls", fake_resolve_source_urls)
    monkeypatch.setattr(service, "preview_url", fake_preview_url)

    preview = await service.preview_urls(["https://drive.google.com/drive/folders/folder-id?usp=sharing"])

    assert preview["success"] is True
    assert preview["items"][0]["source"] == "google_drive"
    assert preview["items"][0]["filename"] == "RJ01581253.zip"
    assert preview["items"][0]["relative_path"] == "RJ01581253.zip"
    assert preview["items"][0]["file_id"] == "file-id"
    assert "Google Drive" in preview["items"][0]["warning"]


@pytest.mark.asyncio
async def test_preview_urls_keeps_google_drive_folder_filename(monkeypatch, tmp_path):
    bind_config(monkeypatch, tmp_path)
    service = HttpDownloadService()

    async def fake_resolve_source_urls(urls, materialize=False):
        return {
            "urls": ["https://drive.usercontent.google.com/download?id=file-id&export=download"],
            "source_items": [{
                "source": "google_drive",
                "share_url": "https://drive.google.com/drive/folders/folder-id?usp=sharing",
                "url": "https://drive.usercontent.google.com/download?id=file-id&export=download",
                "masked_url": "https://drive.usercontent.google.com/download?query=***",
                "filename": "RJ01603546.zip",
                "size_bytes": 0,
                "file_id": "file-id",
            }],
            "failed_items": [],
            "source_modes": ["google_drive"],
        }

    async def fake_preview_url(raw_url, target_subdir="", conflict_policy="", headers=None):
        return {
            "ok": True,
            "url": raw_url,
            "masked_url": service._mask_url(raw_url),
            "host": "drive.usercontent.google.com",
            "source": "google_drive",
            "filename": "download",
            "relative_path": "download",
            "final_path": str(tmp_path / "downloads" / "download"),
            "target_dir": str(tmp_path / "downloads"),
            "size_bytes": 0,
            "resumable": False,
            "warning": "源站返回 HTML 页面，可能不是可直接下载的文件链接。",
        }

    monkeypatch.setattr(service, "resolve_source_urls", fake_resolve_source_urls)
    monkeypatch.setattr(service, "preview_url", fake_preview_url)
    monkeypatch.setattr(
        service,
        "_google_drive_resolve_confirm_url",
        lambda raw_url: asyncio.sleep(
            0,
            result={
                "url": f"{raw_url}&confirm=t&uuid=uuid-token",
                "size_bytes": 1610612736,
                "content_type": "text/html; charset=utf-8",
                "warning": "Google Drive 大文件已自动附加确认下载参数。",
            },
        ),
    )

    preview = await service.preview_urls(["https://drive.google.com/drive/folders/folder-id?usp=sharing"])

    assert preview["items"][0]["filename"] == "RJ01603546.zip"
    assert preview["items"][0]["relative_path"] == "RJ01603546.zip"
    assert preview["items"][0]["size_bytes"] == 1610612736
    assert "confirm=t" in preview["items"][0]["url"]
    assert "确认下载参数" in preview["items"][0]["warning"]


@pytest.mark.asyncio
async def test_preview_urls_uses_google_drive_range_probe_after_confirm(monkeypatch, tmp_path):
    bind_config(monkeypatch, tmp_path)
    service = HttpDownloadService()

    async def fake_resolve_source_urls(urls, materialize=False):
        return {
            "urls": ["https://drive.usercontent.google.com/download?id=file-id&export=download"],
            "source_items": [{
                "source": "google_drive",
                "share_url": "https://drive.google.com/file/d/file-id/view?usp=sharing",
                "url": "https://drive.usercontent.google.com/download?id=file-id&export=download",
                "masked_url": "https://drive.usercontent.google.com/download?query=***",
                "file_id": "file-id",
            }],
            "failed_items": [],
            "source_modes": ["google_drive"],
        }

    async def fake_resolve_confirm_url(raw_url):
        return {
            "url": f"{raw_url}&confirm=t&uuid=uuid-token",
            "size_bytes": 3614072708,
            "content_type": "text/html; charset=utf-8",
            "warning": "Google Drive 大文件已自动附加确认下载参数。",
            "filename": "RJ01635924.rar",
        }

    async def fake_probe_download(raw_url):
        assert "confirm=t" in raw_url
        return {
            "status": 206,
            "url": raw_url,
            "content_type": "application/octet-stream",
            "content_length": 3614072708,
            "content_range": "bytes 0-31/3614072708",
            "content_disposition": 'attachment; filename="RJ01635924.rar"',
            "prefix": "52617221",
        }

    monkeypatch.setattr(service, "resolve_source_urls", fake_resolve_source_urls)
    monkeypatch.setattr(service, "_google_drive_resolve_confirm_url", fake_resolve_confirm_url)
    monkeypatch.setattr(service, "_google_drive_probe_download", fake_probe_download)

    preview = await service.preview_urls(["https://drive.google.com/file/d/file-id/view?usp=sharing"])

    assert preview["success"] is True
    assert preview["items"][0]["source"] == "google_drive"
    assert preview["items"][0]["filename"] == "RJ01635924.rar"
    assert preview["items"][0]["relative_path"] == "RJ01635924.rar"
    assert preview["items"][0]["size_bytes"] == 3614072708
    assert preview["items"][0]["resumable"] is True
    assert "confirm=t" in preview["items"][0]["url"]


@pytest.mark.asyncio
async def test_preview_urls_uses_source_relative_dir_and_header(monkeypatch, tmp_path):
    bind_config(monkeypatch, tmp_path)
    service = HttpDownloadService()

    async def fake_resolve_source_urls(urls, materialize=False):
        return {
            "urls": ["https://store1.gofile.io/download/direct/voice.zip"],
            "source_items": [{
                "source": "gofile",
                "url": "https://store1.gofile.io/download/direct/voice.zip",
                "filename": "voice.zip",
                "relative_dir": "folder",
                "size_bytes": 12,
                "headers": {"Cookie": "accountToken=secret-token"},
                "aria2_header": ["Cookie: accountToken=secret-token"],
            }],
            "failed_items": [],
            "source_modes": ["gofile"],
        }

    async def fake_preview_url(raw_url, target_subdir="", conflict_policy="", headers=None):
        raise AssertionError("Gofile 分享预览不应该探测 CDN 直链")

    monkeypatch.setattr(service, "resolve_source_urls", fake_resolve_source_urls)
    monkeypatch.setattr(service, "preview_url", fake_preview_url)

    preview = await service.preview_urls(["https://gofile.io/d/content-id"], target_subdir="batch")

    assert preview["items"][0]["source"] == "gofile"
    assert preview["items"][0]["relative_path"] == "batch/folder/voice.zip"
    assert preview["items"][0]["size_bytes"] == 12
    assert preview["items"][0]["aria2_header"] == ["Cookie: accountToken=secret-token"]
    assert "aria2_header" not in sanitize_http_download_item(preview["items"][0])
    assert "headers" not in sanitize_http_download_item(preview["items"][0])


@pytest.mark.asyncio
async def test_preview_urls_uses_gofile_metadata_without_cdn_probe(monkeypatch, tmp_path):
    bind_config(monkeypatch, tmp_path)
    service = HttpDownloadService()

    async def fake_resolve_source_urls(urls, materialize=False):
        return {
            "urls": ["https://store-na-phx-3.gofile.io/download/web/id/RJ01581253%40SP.zip"],
            "source_items": [{
                "source": "gofile",
                "share_url": "https://gofile.io/d/jrygB9",
                "url": "https://store-na-phx-3.gofile.io/download/web/id/RJ01581253%40SP.zip",
                "masked_url": "https://store-na-phx-3.gofile.io/download/web/id/RJ01581253%40SP.zip",
                "filename": "RJ01581253@SP.zip",
                "relative_dir": "jrygB9",
                "size_bytes": 4804731653,
                "headers": {"Cookie": "accountToken=secret-token"},
                "aria2_header": ["Cookie: accountToken=secret-token"],
            }],
            "failed_items": [],
            "source_modes": ["gofile"],
        }

    async def fake_preview_url(raw_url, target_subdir="", conflict_policy="", headers=None):
        raise AssertionError("Gofile 分享预览不应该探测 CDN 直链")

    monkeypatch.setattr(service, "resolve_source_urls", fake_resolve_source_urls)
    monkeypatch.setattr(service, "preview_url", fake_preview_url)

    preview = await service.preview_urls(["https://gofile.io/d/jrygB9"])

    assert preview["success"] is True
    assert preview["items"][0]["ok"] is True
    assert preview["items"][0]["source"] == "gofile"
    assert preview["items"][0]["filename"] == "RJ01581253@SP.zip"
    assert preview["items"][0]["relative_path"] == "jrygB9/RJ01581253@SP.zip"
    assert preview["items"][0]["size_bytes"] == 4804731653
    assert preview["items"][0]["aria2_header"] == ["Cookie: accountToken=secret-token"]


@pytest.mark.asyncio
async def test_preview_urls_keeps_gofile_api_size_for_download_validation(monkeypatch, tmp_path):
    bind_config(monkeypatch, tmp_path)
    service = HttpDownloadService()

    async def fake_resolve_source_urls(urls, materialize=False):
        return {
            "urls": ["https://store-na-phx-3.gofile.io/download/web/id/RJ01621622.zip"],
            "source_items": [{
                "source": "gofile",
                "share_url": "https://gofile.io/d/jrygB9",
                "url": "https://store-na-phx-3.gofile.io/download/web/id/RJ01621622.zip",
                "masked_url": "https://store-na-phx-3.gofile.io/download/web/id/RJ01621622.zip",
                "filename": "RJ01621622.zip",
                "size_bytes": 3983571968,
                "headers": {"Cookie": "accountToken=secret-token"},
                "aria2_header": ["Cookie: accountToken=secret-token"],
            }],
            "failed_items": [],
            "source_modes": ["gofile"],
        }

    async def fake_preview_url(raw_url, target_subdir="", conflict_policy="", headers=None):
        raise AssertionError("Gofile 分享预览不应该探测 CDN 直链")

    monkeypatch.setattr(service, "resolve_source_urls", fake_resolve_source_urls)
    monkeypatch.setattr(service, "preview_url", fake_preview_url)

    preview = await service.preview_urls(["https://gofile.io/d/jrygB9"])

    assert preview["success"] is True
    assert preview["items"][0]["ok"] is True
    assert preview["items"][0]["source"] == "gofile"
    assert preview["items"][0]["size_bytes"] == 3983571968
    assert preview["items"][0]["content_type"] == "application/octet-stream"


@pytest.mark.asyncio
async def test_poll_task_marks_small_gofile_completion_failed(monkeypatch, tmp_path):
    bind_config(monkeypatch, tmp_path)
    service = HttpDownloadService()
    local_path = tmp_path / "downloads" / "RJ01621622.zip"
    local_path.parent.mkdir(parents=True)
    local_path.write_bytes(b"<html>bad</html>")
    row = {
        "gid": "gid-1",
        "name": "RJ01621622.zip",
        "relative_path": "RJ01621622.zip",
        "local_path": str(local_path),
        "source": "gofile",
        "status": "pending",
        "expected_size_bytes": 3983571968,
    }

    async def fake_tell_status(gid):
        return {
            "gid": gid,
            "status": "complete",
            "totalLength": "10240",
            "completedLength": "10240",
            "downloadSpeed": "0",
        }

    monkeypatch.setattr(service, "_tell_status", fake_tell_status)

    rows, runtime, done, failed_count = await service._poll_task(["gid-1"], [row])

    assert done is True
    assert failed_count == 1
    assert runtime["failed_files"] == 1
    assert rows[0]["status"] == "failed"
    assert "Gofile 下载结果大小异常" in rows[0]["failure_reason"]
    assert not local_path.exists()


@pytest.mark.asyncio
async def test_poll_task_reports_actionable_gofile_timeout(monkeypatch, tmp_path):
    bind_config(monkeypatch, tmp_path)
    service = HttpDownloadService()
    row = {
        "gid": "gid-1",
        "source": "gofile",
        "original_url": "https://store-na-phx-5.gofile.io/download/file.zip",
        "status": "pending",
    }

    async def fake_tell_status(gid):
        return {
            "gid": gid,
            "status": "error",
            "totalLength": "0",
            "completedLength": "0",
            "downloadSpeed": "0",
            "errorMessage": "timed out",
        }

    monkeypatch.setattr(service, "_tell_status", fake_tell_status)

    rows, _runtime, done, failed_count = await service._poll_task(["gid-1"], [row])

    assert done is True
    assert failed_count == 1
    assert "store-na-phx-5.gofile.io" in rows[0]["failure_reason"]
    assert "未收到数据" in rows[0]["failure_reason"]


@pytest.mark.asyncio
async def test_poll_task_reports_gofile_rate_limit_without_configured_token(monkeypatch, tmp_path):
    bind_config(monkeypatch, tmp_path, gofile_token="")
    service = HttpDownloadService()
    row = {
        "gid": "gid-429",
        "source": "gofile",
        "original_url": "https://file-na-phx-1.gofile.io/download/file.zip",
        "status": "pending",
    }

    async def fake_tell_status(gid):
        return {
            "gid": gid,
            "status": "error",
            "totalLength": "0",
            "completedLength": "0",
            "downloadSpeed": "0",
            "errorMessage": "The response status is not successful. status=429",
        }

    monkeypatch.setattr(service, "_tell_status", fake_tell_status)

    rows, _runtime, done, failed_count = await service._poll_task(["gid-429"], [row])

    assert done is True
    assert failed_count == 1
    assert "HTTP 429" in rows[0]["failure_reason"]
    assert "未配置 Gofile token" in rows[0]["failure_reason"]


@pytest.mark.asyncio
async def test_preview_urls_shows_transferit_as_materialized_item(monkeypatch, tmp_path):
    bind_config(monkeypatch, tmp_path)
    service = HttpDownloadService()

    async def fake_resolve_source_urls(urls, materialize=False):
        return {
            "urls": [],
            "source_items": [{
                "source": "transferit",
                "share_url": "https://transfer.it/t/iVqeTDhlyRbA",
                "url": "https://transfer.it/t/iVqeTDhlyRbA",
                "filename": "pack.zip",
                "size_bytes": 12,
                "preview_only": True,
            }],
            "failed_items": [],
            "source_modes": ["transferit"],
        }

    monkeypatch.setattr(service, "resolve_source_urls", fake_resolve_source_urls)

    preview = await service.preview_urls(["https://transfer.it/t/iVqeTDhlyRbA"])

    assert preview["needs_materialize"] is True
    assert preview["items"][0]["source"] == "transferit"
    assert "专用下载器" in preview["items"][0]["warning"]


@pytest.mark.asyncio
async def test_collect_transferit_files_retries_busy_response(monkeypatch, tmp_path):
    bind_config(monkeypatch, tmp_path)
    service = HttpDownloadService()
    attempts = {"count": 0}

    class FakeTransferit:
        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return False

        def info(self, _url, **_kwargs):
            attempts["count"] += 1
            if attempts["count"] < 3:
                raise RuntimeError("server is busy — try again shortly")
            return [{"name": "pack.zip", "size": 12}]

    async def fake_sleep(*_args, **_kwargs):
        return None

    monkeypatch.setitem(__import__("sys").modules, "transferit", type("Module", (), {"Transferit": FakeTransferit}))
    monkeypatch.setattr(asyncio, "sleep", fake_sleep)

    result = await service._collect_transferit_files("https://transfer.it/t/iVqeTDhlyRbA")

    assert attempts["count"] == 3
    assert result["files"][0]["filename"] == "pack.zip"


@pytest.mark.asyncio
async def test_collect_transferit_files_falls_back_to_metadata_when_busy(monkeypatch, tmp_path):
    bind_config(monkeypatch, tmp_path)
    service = HttpDownloadService()
    attempts = {"count": 0}

    class FakeMetadata:
        def to_json_dict(self):
            return {
                "title": "RJ01580872_v20260413",
                "total_bytes": 623124403,
                "file_count": 1,
                "folder_count": 1,
                "password_protected": False,
                "zip_pending": True,
            }

    class FakeTransferit:
        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return False

        def info(self, _url, **_kwargs):
            attempts["count"] += 1
            raise RuntimeError("server is busy — try again shortly")

        def metadata(self, _url):
            return FakeMetadata()

    async def fake_sleep(*_args, **_kwargs):
        return None

    monkeypatch.setitem(__import__("sys").modules, "transferit", type("Module", (), {"Transferit": FakeTransferit}))
    monkeypatch.setattr(asyncio, "sleep", fake_sleep)

    result = await service._collect_transferit_files("https://transfer.it/t/iVqeTDhlyRbA")

    assert attempts["count"] == 3
    assert result["files"][0]["filename"] == "RJ01580872_v20260413.zip"
    assert result["files"][0]["size_bytes"] == 623124403
    assert result["files"][0]["metadata_fallback"] is True


@pytest.mark.asyncio
async def test_preview_urls_adds_selection_keys(monkeypatch, tmp_path):
    bind_config(monkeypatch, tmp_path)
    service = HttpDownloadService()

    async def fake_resolve_source_urls(urls, materialize=False):
        return {
            "urls": ["https://example.com/a.zip", "https://example.com/b.zip"],
            "source_items": [
                {"source": "http", "url": "https://example.com/a.zip", "masked_url": "https://example.com/a.zip"},
                {"source": "http", "url": "https://example.com/b.zip", "masked_url": "https://example.com/b.zip"},
            ],
            "failed_items": [],
            "source_modes": ["http"],
        }

    async def fake_preview_url(raw_url, target_subdir="", conflict_policy="", headers=None):
        filename = raw_url.rsplit("/", 1)[-1]
        return {
            "ok": True,
            "url": raw_url,
            "masked_url": raw_url,
            "host": "example.com",
            "source": "http",
            "filename": filename,
            "relative_path": filename,
            "final_path": str(tmp_path / filename),
            "target_dir": str(tmp_path),
            "size_bytes": 1,
            "resumable": True,
        }

    monkeypatch.setattr(service, "resolve_source_urls", fake_resolve_source_urls)
    monkeypatch.setattr(service, "preview_url", fake_preview_url)

    preview = await service.preview_urls(["https://example.com/a.zip", "https://example.com/b.zip"])

    assert [item["selection_key"].startswith("http:") for item in preview["items"]] == [True, True]
    assert preview["items"][0]["selection_key"] != preview["items"][1]["selection_key"]


@pytest.mark.asyncio
async def test_preview_urls_reuses_short_lived_cache_without_sharing_mutable_items(
    monkeypatch, tmp_path
):
    service = HttpDownloadService()
    resolve_calls = []
    preview_calls = []

    async def fake_resolve_source_urls(
        urls,
        materialize=False,
        selected_items=None,
        target_subdir="",
        conflict_policy="",
    ):
        resolve_calls.append(list(urls))
        return {
            "urls": list(urls),
            "source_items": [],
            "failed_items": [],
            "source_modes": ["http"],
        }

    async def fake_preview_url(raw_url, **_kwargs):
        preview_calls.append(raw_url)
        filename = raw_url.rsplit("/", 1)[-1]
        return {
            "ok": True,
            "url": raw_url,
            "masked_url": raw_url,
            "host": "example.com",
            "source": "http",
            "filename": filename,
            "relative_path": filename,
            "final_path": str(tmp_path / filename),
            "target_dir": str(tmp_path),
            "size_bytes": 1,
            "resumable": True,
        }

    monkeypatch.setattr(service, "_download_root", lambda: str(tmp_path))
    monkeypatch.setattr(service, "resolve_source_urls", fake_resolve_source_urls)
    monkeypatch.setattr(service, "preview_url", fake_preview_url)

    url = "https://example.com/a.zip"
    first = await service.preview_urls([url])
    first["items"][0]["filename"] = "mutated.zip"
    second = await service.preview_urls([url])

    assert len(resolve_calls) == 1
    assert len(preview_calls) == 1
    assert second["items"][0]["filename"] == "a.zip"

    await service.preview_urls([url], target_subdir="other")
    assert len(resolve_calls) == 2


def test_filter_preview_selection_keeps_only_selected_items(tmp_path):
    service = HttpDownloadService()
    preview = {
        "success": True,
        "items": [
            {"ok": True, "source": "http", "masked_url": "https://example.com/a.zip", "filename": "a.zip"},
            {"ok": True, "source": "gofile", "share_url": "https://gofile.io/d/x", "filename": "b.zip"},
            {"ok": False, "source": "http", "masked_url": "https://example.com/bad", "reason": "bad"},
        ],
        "ok_count": 2,
        "failed_count": 1,
    }
    selected_key = service._preview_item_selection_key(preview["items"][1])

    filtered = service.filter_preview_selection(preview, selected_keys=[selected_key])

    assert filtered["ok_count"] == 1
    assert filtered["failed_count"] == 0
    assert filtered["selected_count"] == 1
    assert filtered["items"][0]["filename"] == "b.zip"


def test_transferit_selection_key_ignores_changed_relative_dir():
    service = HttpDownloadService()
    first = {
        "ok": True,
        "source": "transferit",
        "share_id": "share-a",
        "transferit_node_handle": "node-a",
        "filename": "a.zip",
        "relative_dir": "old-folder",
    }
    second = {**first, "relative_dir": "new-folder", "relative_path": "new-folder/a.zip"}

    assert service._preview_item_selection_key(first) == service._preview_item_selection_key(second)


def test_filter_preview_selection_recovers_legacy_transferit_key_by_handle():
    service = HttpDownloadService()
    selected = {
        "ok": True,
        "source": "transferit",
        "share_id": "share-a",
        "transferit_node_handle": "node-a",
        "filename": "a.zip",
        "relative_dir": "old-folder",
        "selection_key": "transferit:legacy-key",
    }
    current = {
        **selected,
        "relative_dir": "new-folder",
        "relative_path": "new-folder/a.zip",
    }
    current.pop("selection_key")

    filtered = service.filter_preview_selection(
        {"success": True, "items": [current], "ok_count": 1, "failed_count": 0},
        selected_keys=[selected["selection_key"]],
        selected_items=[selected],
    )

    assert filtered["ok_count"] == 1
    assert filtered["items"][0]["transferit_node_handle"] == "node-a"


def test_filter_preview_selection_reports_unrecoverable_transferit_selection():
    service = HttpDownloadService()
    selected = {
        "ok": True,
        "source": "transferit",
        "share_id": "share-a",
        "transferit_node_handle": "old-node",
        "filename": "old.zip",
        "selection_key": "transferit:legacy-key",
    }
    current = {
        "ok": True,
        "source": "transferit",
        "share_id": "share-a",
        "transferit_node_handle": "new-node",
        "filename": "new.zip",
    }

    filtered = service.filter_preview_selection(
        {"success": True, "items": [current], "ok_count": 1, "failed_count": 0},
        selected_keys=[selected["selection_key"]],
        selected_items=[selected],
    )

    assert filtered["ok_count"] == 0
    assert filtered["failed_count"] == 1
    assert "文件标识已变化" in filtered["items"][0]["reason"]


def test_filter_preview_selection_preserves_source_failure_rows_without_keys():
    service = HttpDownloadService()
    preview = {
        "success": False,
        "items": [{
            "ok": False,
            "source": "pikpak",
            "masked_url": "https://mypikpak.com/s/****",
            "reason": "PikPak 多账号空间仍不足: 未能分配 11 个文件，共 20.5 GB。",
        }],
        "ok_count": 0,
        "failed_count": 1,
    }

    filtered = service.filter_preview_selection(
        preview,
        selected_keys=["pikpak:selected-file"],
        selected_items=[{"ok": True, "source": "pikpak", "file_id": "abc", "filename": "RJ01675713.7z.001"}],
    )

    assert filtered["ok_count"] == 0
    assert filtered["failed_count"] == 1
    assert filtered["items"][0]["reason"] == preview["items"][0]["reason"]


def test_filter_preview_selection_keeps_share_failure_with_successful_file():
    service = HttpDownloadService()
    selected = {
        "ok": True,
        "source": "pikpak",
        "file_id": "file-001",
        "filename": "voice.7z.001",
    }
    preview = {
        "success": True,
        "items": [
            selected,
            {
                "ok": False,
                "source": "pikpak",
                "masked_url": "https://mypikpak.com/s/****",
                "reason": "PikPak 分享中有 1 个文件未能转存",
            },
        ],
        "ok_count": 1,
        "failed_count": 1,
    }

    filtered = service.filter_preview_selection(
        preview,
        selected_items=[selected],
    )

    assert filtered["ok_count"] == 1
    assert filtered["failed_count"] == 1
    assert "未能转存" in filtered["items"][-1]["reason"]


def test_gofile_selection_key_stable_across_download_row_shape():
    """gofile 下载行（download_files）与预览 item 必须算出同一 selection_key。

    回归「没有通过校验的下载项（无明细）」：下载行只有 name/size，且早期版本没有
    content_id；预览 item 有 filename/size_bytes/content_id。若 key 把 filename/size
    也算进去，自动重试重建的 key 就会与下载前二次预览不一致，选择过滤全失配。
    """
    service = HttpDownloadService()
    preview_item = {
        "source": "gofile",
        "content_id": "file-abc",
        "share_url": "https://gofile.io/d/XXXXXX",
        "filename": "RJ01625284.7z.001",
        "relative_path": "RJ01625284.7z.001",
        "size_bytes": 1073741824,
    }
    # 模拟 download_files 行：字段名不同（name/size），且 content_id 由 B3 补写。
    download_row = {
        "source": "gofile",
        "content_id": "file-abc",
        "share_url": "https://gofile.io/d/XXXXXX",
        "name": "RJ01625284.7z.001",
        "relative_path": "RJ01625284.7z.001",
        "size": 1073741824,
    }
    assert service._preview_item_selection_key(preview_item) == service._preview_item_selection_key(download_row)


def test_gofile_selection_key_ignores_filename_and_size_drift():
    """有 content_id 时，gofile 的 key 不应受 filename / size 漂移影响。"""
    service = HttpDownloadService()
    base = {
        "source": "gofile",
        "content_id": "file-abc",
        "share_url": "https://gofile.io/d/XXXXXX",
        "filename": "a.zip",
        "relative_path": "a.zip",
        "size_bytes": 100,
    }
    drifted = {**base, "filename": "a.zip", "relative_path": "a.zip", "size_bytes": 100}
    assert service._preview_item_selection_key(base) == service._preview_item_selection_key(drifted)


def test_normalize_retry_source_item_backfills_gofile_content_id():
    """gofile 重试行缺 content_id 时，应从 file_id / download_file_id 兜底，保证 key 可复现。"""
    service = HttpDownloadService()
    row = {"source": "gofile", "file_id": "file-abc", "name": "a.zip", "size": 100, "status": "failed"}
    normalized = service._normalize_retry_source_item(row)
    assert normalized["content_id"] == "file-abc"
    assert normalized["status"] == "pending"
    assert normalized["progress"] == 0


@pytest.mark.asyncio
async def test_transferit_reparse_keeps_candidates_for_unrecoverable_selection(monkeypatch, tmp_path):
    bind_config(monkeypatch, tmp_path)
    service = HttpDownloadService()
    selected = {
        "ok": True,
        "source": "transferit",
        "share_id": "share-a",
        "transferit_node_handle": "old-node",
        "filename": "old.zip",
        "selection_key": "transferit:legacy-key",
    }

    async def fake_collect(_raw_url):
        return {
            "files": [{
                "source": "transferit",
                "share_url": "https://transfer.it/t/share-a",
                "share_id": "share-a",
                "transferit_node_handle": "new-node",
                "filename": "new.zip",
                "name": "new.zip",
                "size_bytes": 12,
                "preview_only": True,
            }]
        }

    monkeypatch.setattr(service, "_collect_transferit_files", fake_collect)

    preview = await service.preview_urls(
        ["https://transfer.it/t/share-a"],
        materialize_sources=True,
        selected_items=[selected],
    )
    filtered = service.filter_preview_selection(
        preview,
        selected_keys=[selected["selection_key"]],
        selected_items=[selected],
    )

    assert filtered["ok_count"] == 0
    assert filtered["failed_count"] == 1
    assert "文件标识已变化" in filtered["items"][0]["reason"]


def test_filter_preview_selection_merges_custom_name_overrides(tmp_path):
    service = HttpDownloadService()
    preview = {
        "success": True,
        "items": [
            {"ok": True, "source": "http", "masked_url": "https://example.com/a.zip", "filename": "a.zip"},
            {"ok": True, "source": "http", "masked_url": "https://example.com/b.zip", "filename": "b.zip"},
        ],
        "ok_count": 2,
        "failed_count": 0,
    }
    selected_key = service._preview_item_selection_key(preview["items"][0])

    filtered = service.filter_preview_selection(
        preview,
        selected_keys=[selected_key],
        selected_items=[{
            **preview["items"][0],
            "custom_name": "铁大哥人妻",
            "custom_extract_password": "southplus",
            "custom_group_folder": True,
        }],
    )

    assert filtered["selected_count"] == 1
    assert filtered["items"][0]["filename"] == "a.zip"
    assert filtered["items"][0]["custom_name"] == "铁大哥人妻"
    assert filtered["items"][0]["custom_extract_password"] == "southplus"
    assert filtered["items"][0]["custom_group_folder"] is True


def test_apply_custom_download_name_to_http_item_uses_password_suffix(monkeypatch, tmp_path):
    bind_config(monkeypatch, tmp_path)
    service = HttpDownloadService()

    item = service._apply_custom_download_name_to_item({
        "ok": True,
        "source": "http",
        "filename": "voice.zip",
        "relative_path": "voice.zip",
        "custom_name": "RJ01635924",
        "custom_extract_password": "southplus",
    })

    assert item["filename"] == "RJ01635924(southplus).zip"
    assert item["relative_path"] == "RJ01635924(southplus).zip"
    assert Path(item["final_path"]).name == "RJ01635924(southplus).zip"
    assert item["custom_rename_applied"] is True


def test_apply_custom_download_name_to_http_split_volume_without_group_folder(monkeypatch, tmp_path):
    bind_config(monkeypatch, tmp_path)
    service = HttpDownloadService()

    item = service._apply_custom_download_name_to_item({
        "ok": True,
        "source": "http",
        "filename": "铁大哥人妻-z01",
        "relative_path": "铁大哥人妻-z01",
        "custom_name": "铁大哥人妻",
        "custom_extract_password": "southplus",
    })

    assert item["filename"] == "铁大哥人妻(southplus).z01"
    assert item["relative_path"] == "铁大哥人妻(southplus).z01"


def test_apply_custom_download_name_to_http_split_volume_accepts_full_custom_filename(monkeypatch, tmp_path):
    bind_config(monkeypatch, tmp_path)
    service = HttpDownloadService()

    item = service._apply_custom_download_name_to_item({
        "ok": True,
        "source": "http",
        "filename": "铁大哥人妻-z01",
        "relative_path": "铁大哥人妻-z01",
        "custom_name": "铁大哥人妻.z01",
    })

    assert item["filename"] == "铁大哥人妻.z01"
    assert item["relative_path"] == "铁大哥人妻.z01"


def test_apply_custom_download_name_to_http_split_volume_with_group_folder(monkeypatch, tmp_path):
    bind_config(monkeypatch, tmp_path)
    service = HttpDownloadService()

    item = service._apply_custom_download_name_to_item({
        "ok": True,
        "source": "http",
        "filename": "铁大哥人妻-z01",
        "relative_path": "同级/铁大哥人妻-z01",
        "custom_name": "铁大哥人妻",
        "custom_extract_password": "southplus",
        "custom_group_folder": True,
    })

    assert item["filename"] == "铁大哥人妻.z01"
    assert item["relative_path"] == "同级/铁大哥人妻(southplus)/铁大哥人妻.z01"
    assert Path(item["target_dir"]).name == "铁大哥人妻(southplus)"


def test_preview_item_selection_key_survives_materialized_url_change():
    service = HttpDownloadService()
    preview_item = {
        "ok": True,
        "source": "pikpak",
        "share_url": "https://mypikpak.com/s/share-id",
        "url": "https://mypikpak.com/s/share-id",
        "file_id": "file-1",
        "filename": "voice.zip",
        "relative_path": "folder/voice.zip",
        "size_bytes": 12,
    }
    materialized_item = {
        "ok": True,
        "source": "pikpak",
        "share_url": "https://mypikpak.com/s/share-id",
        "url": "https://cdn.example.com/voice.zip?token=secret",
        "file_id": "file-1",
        "download_file_id": "copied-file-1",
        "filename": "voice.zip",
        "relative_path": "folder/voice.zip",
        "size_bytes": 12,
    }

    assert service._preview_item_selection_key(preview_item) == service._preview_item_selection_key(materialized_item)


def test_preview_item_selection_key_matches_retry_row_without_share_url():
    service = HttpDownloadService()
    failed_row = {
        "source": "pikpak",
        "file_id": "file-004",
        "filename": "RJ01632789.7z.004",
        "relative_path": "RJ01632789.7z.004",
    }
    materialized_item = {
        "ok": True,
        "source": "pikpak",
        "share_url": "https://mypikpak.com/s/share-id",
        "file_id": "file-004",
        "download_file_id": "copy-file-004",
        "filename": "RJ01632789.7z.004",
        "relative_path": "RJ01632789.7z.004",
        "size_bytes": 20,
    }

    assert service._preview_item_selection_key(failed_row) == service._preview_item_selection_key(materialized_item)


def test_preview_item_selection_key_survives_transferit_metadata_fallback():
    service = HttpDownloadService()
    fallback_item = {
        "ok": True,
        "source": "transferit",
        "share_url": "https://transfer.it/t/iVqeTDhlyRbA",
        "share_id": "iVqeTDhlyRbA",
        "filename": "RJ01580872_v20260413.zip",
        "relative_path": "RJ01580872_v20260413.zip",
        "size_bytes": 623124403,
    }
    resolved_item = {
        "ok": True,
        "source": "transferit",
        "share_url": "https://transfer.it/t/iVqeTDhlyRbA",
        "share_id": "iVqeTDhlyRbA",
        "filename": "RJ01580872_20260413182806.zip",
        "relative_path": "RJ01580872_20260413182806.zip",
        "size_bytes": 623124403,
    }

    assert service._preview_item_selection_key(fallback_item) == service._preview_item_selection_key(resolved_item)


def test_transferit_selection_key_uses_node_handle_when_available():
    service = HttpDownloadService()
    first = {
        "ok": True,
        "source": "transferit",
        "share_url": "https://transfer.it/t/iVqeTDhlyRbA",
        "share_id": "iVqeTDhlyRbA",
        "filename": "a.zip",
        "relative_path": "a.zip",
        "size_bytes": 1,
        "transferit_node_handle": "node-a",
    }
    second = {
        **first,
        "filename": "b.zip",
        "relative_path": "b.zip",
        "transferit_node_handle": "node-b",
    }

    assert service._preview_item_selection_key(first) != service._preview_item_selection_key(second)
    assert service._download_attempt_row_key(first) != service._download_attempt_row_key(second)


def test_transferit_retry_selection_keeps_failed_node_identity():
    service = HttpDownloadService()
    metadata = {
        "download_files": [
            {
                "source": "transferit",
                "name": "a.zip",
                "relative_path": "a.zip",
                "share_id": "share",
                "transferit_node_handle": "node-a",
                "status": "completed",
                "progress": 100,
                "downloaded": 10,
                "total": 10,
            },
            {
                "source": "transferit",
                "name": "b.zip",
                "relative_path": "b.zip",
                "share_id": "share",
                "transferit_node_handle": "node-b",
                "status": "failed",
                "progress": 0,
                "downloaded": 0,
                "total": 10,
            },
        ],
        "failed_files": [
            {
                "source": "transferit",
                "name": "b.zip",
                "relative_path": "b.zip",
                "share_id": "share",
                "transferit_node_handle": "node-b",
                "status": "failed",
            }
        ],
    }

    items = service._retry_selection_items_from_task_metadata(metadata)

    assert len(items) == 1
    assert items[0]["transferit_node_handle"] == "node-b"


def test_retry_selection_items_keep_only_failed_and_incomplete_rows(tmp_path):
    service = HttpDownloadService()
    metadata = {
        "failed_files": [
            {
                "source": "pikpak",
                "name": "RJ01632789.7z.004",
                "relative_path": "RJ01632789.7z.004",
                "file_id": "file-004",
                "status": "failed",
            }
        ],
        "download_files": [
            {
                "source": "pikpak",
                "name": "RJ01632789.7z.001",
                "relative_path": "RJ01632789.7z.001",
                "file_id": "file-001",
                "status": "completed",
                "progress": 100,
                "downloaded": 10,
                "total": 10,
            },
            {
                "source": "pikpak",
                "name": "RJ01632789.7z.004",
                "relative_path": "RJ01632789.7z.004",
                "file_id": "file-004",
                "status": "failed",
                "progress": 73,
                "downloaded": 7,
                "total": 10,
            },
            {
                "source": "pikpak",
                "name": "RJ01632789.7z.010",
                "relative_path": "RJ01632789.7z.010",
                "file_id": "file-010",
                "status": "downloading",
                "progress": 20,
                "downloaded": 2,
                "total": 10,
            },
        ],
    }

    items = service._retry_selection_items_from_task_metadata(metadata)

    assert [item["file_id"] for item in items] == ["file-004", "file-010"]


def test_retry_selection_items_keep_google_drive_api_metadata(tmp_path):
    service = HttpDownloadService()
    metadata = {
        "download_files": [
            {
                "source": "google_drive",
                "name": "RJ01603546.zip",
                "relative_path": "RJ01603546.zip",
                "file_id": "drive-file-id",
                "resource_key": "0-resource-key",
                "google_drive_api": True,
                "status": "failed",
                "progress": 12,
                "downloaded": 12,
                "total": 100,
            }
        ],
    }

    items = service._retry_selection_items_from_task_metadata(metadata)

    assert len(items) == 1
    assert items[0]["file_id"] == "drive-file-id"
    assert items[0]["resource_key"] == "0-resource-key"
    assert items[0]["google_drive_api"] is True


@pytest.mark.asyncio
async def test_resolve_pikpak_materialize_filters_selected_failed_item(monkeypatch, tmp_path):
    bind_config(
        monkeypatch,
        tmp_path,
        pikpak_enabled=True,
        pikpak_accounts=[{
            "id": "acc-a",
            "label": "A",
            "enabled": True,
            "username": "a",
            "password": "p",
        }],
    )
    service = HttpDownloadService()
    calls = {"copy_ids": [], "download_ids": []}

    class Client:
        pass

    async def fake_collect(_client, raw_url):
        return (
            {"share_id": "share-id", "pass_code_token": ""},
            [
                {"id": "file-001", "name": "RJ01632789.7z.001", "size": 10},
                {"id": "file-004", "name": "RJ01632789.7z.004", "size": 20},
                {"id": "file-010", "name": "RJ01632789.7z.010", "size": 30},
            ],
        )

    async def fake_copy(_client, file_ids, files, **_kwargs):
        calls["copy_ids"].extend(file_ids)
        return (
            {file_id: f"copy-{file_id}" for file_id in file_ids},
            {file_id: service._select_pikpak_account("acc-a") for file_id in file_ids},
            {},
        )

    async def fake_download_link(_client, file_id, allow_missing=False):
        calls["download_ids"].append(file_id)
        return {
            "_download_url": f"https://cdn.example.com/{file_id}?token=secret",
            "name": file_id.replace("copy-file-", "RJ01632789.7z."),
            "size": 20,
        }

    monkeypatch.setattr(service, "_pikpak_client", lambda *args, **kwargs: asyncio.sleep(0, result=Client()))
    monkeypatch.setattr(service, "_close_pikpak_client", lambda _client: asyncio.sleep(0))
    monkeypatch.setattr(service, "_collect_pikpak_share_files", fake_collect)
    monkeypatch.setattr(service, "_copy_pikpak_share_files_multi", fake_copy)
    monkeypatch.setattr(service, "_pikpak_download_link", fake_download_link)

    result = await service.resolve_source_urls(
        ["https://mypikpak.com/s/share-id"],
        materialize=True,
        selected_items=[{
            "source": "pikpak",
            "file_id": "file-004",
            "relative_path": "RJ01632789.7z.004",
            "filename": "RJ01632789.7z.004",
        }],
    )

    assert calls["copy_ids"] == ["file-004"]
    assert calls["download_ids"] == ["copy-file-004"]
    assert len(result["source_items"]) == 1
    assert result["source_items"][0]["file_id"] == "file-004"


@pytest.mark.asyncio
async def test_poll_task_aggregates_rpc_status(monkeypatch, tmp_path):
    bind_config(monkeypatch, tmp_path)
    service = HttpDownloadService()

    async def fake_tell_status(gid):
        return {
            "gid": gid,
            "status": "active" if gid == "a" else "complete",
            "totalLength": "100",
            "completedLength": "40" if gid == "a" else "100",
            "downloadSpeed": "12" if gid == "a" else "0",
        }

    monkeypatch.setattr(service, "_tell_status", fake_tell_status)
    rows = [
        {"gid": "a", "name": "a.bin", "relative_path": "a.bin"},
        {"gid": "b", "name": "b.bin", "relative_path": "b.bin"},
    ]

    next_rows, runtime, done, failed = await service._poll_task(["a", "b"], rows)

    assert done is False
    assert failed == 0
    assert runtime["completed_files"] == 1
    assert runtime["active_file_count"] == 1
    assert runtime["transferred_bytes"] == 140
    assert runtime["speed_bytes_per_sec"] == 12
    assert next_rows[0]["progress"] == 40
    assert next_rows[1]["status"] == "completed"


@pytest.mark.asyncio
async def test_download_google_drive_item_streams_with_cookie(monkeypatch, tmp_path):
    bind_config(monkeypatch, tmp_path)
    service = HttpDownloadService()
    target_dir = tmp_path / "downloads"
    target_dir.mkdir()
    captured = {}
    progress_rows = []

    class FakeContent:
        async def iter_chunked(self, size):
            assert size == GOOGLE_DRIVE_STREAM_CHUNK_BYTES
            yield b"abc"
            yield b"def"

    class FakeResponse:
        status = 200
        headers = {
            "content-type": "application/octet-stream",
            "content-length": "6",
        }

        def __init__(self):
            self.content = FakeContent()

        async def __aenter__(self):
            return self

        async def __aexit__(self, *_args):
            return False

    class FakeSession:
        def __init__(self, *args, **kwargs):
            captured["session_kwargs"] = kwargs

        async def __aenter__(self):
            return self

        async def __aexit__(self, *_args):
            return False

        def get(self, url, **kwargs):
            captured["url"] = url
            captured["headers"] = kwargs.get("headers") or {}
            return FakeResponse()

    monkeypatch.setattr("app.core.http_download_service.aiohttp.ClientSession", FakeSession)

    def progress_callback(row):
        progress_rows.append({
            "downloaded": row.get("downloaded"),
            "file_size": Path(row["local_path"]).stat().st_size,
            "status": row.get("status"),
        })

    row = await service._download_google_drive_item(
        {
            "url": "https://drive.usercontent.google.com/download?id=file-id&export=download&confirm=t",
            "masked_url": "https://drive.usercontent.google.com/download?query=***",
            "filename": "voice.zip",
            "target_dir": str(target_dir),
            "final_path": str(target_dir / "voice.zip"),
            "relative_path": "voice.zip",
            "size_bytes": 6,
            "headers": {"Cookie": "download_warning=token"},
            "file_id": "file-id",
        },
        progress_callback=progress_callback,
    )

    assert captured["url"].startswith("https://drive.usercontent.google.com/download")
    assert captured["headers"]["Cookie"] == "download_warning=token"
    assert (target_dir / "voice.zip").read_bytes() == b"abcdef"
    assert row["status"] == "completed"
    assert row["downloaded"] == 6
    assert progress_rows
    assert all(item["downloaded"] == item["file_size"] for item in progress_rows)
    assert any(item["file_size"] > 0 for item in progress_rows)


@pytest.mark.asyncio
async def test_download_google_drive_item_skips_virus_warning_html(monkeypatch, tmp_path):
    bind_config(monkeypatch, tmp_path, retry_count=2, retry_wait_seconds=0)
    service = HttpDownloadService()
    target_dir = tmp_path / "downloads"
    target_dir.mkdir()
    captured = {"urls": []}

    class BinaryContent:
        async def iter_chunked(self, _size):
            yield b"abcdef"

    class WarningResponse:
        status = 200
        headers = {"content-type": "text/html; charset=utf-8"}

        async def __aenter__(self):
            return self

        async def __aexit__(self, *_args):
            return False

        async def text(self, **_kwargs):
            return """
            <form id="download-form" action="https://drive.usercontent.google.com/download" method="get">
              <input type="hidden" name="id" value="file-id">
              <input type="hidden" name="export" value="download">
              <input type="hidden" name="confirm" value="t">
              <input type="hidden" name="uuid" value="uuid-token">
            </form>
            """

    class FileResponse:
        status = 200
        headers = {
            "content-type": "application/octet-stream",
            "content-length": "6",
        }

        def __init__(self):
            self.content = BinaryContent()

        async def __aenter__(self):
            return self

        async def __aexit__(self, *_args):
            return False

    class FakeSession:
        def __init__(self, *_args, **_kwargs):
            pass

        async def __aenter__(self):
            return self

        async def __aexit__(self, *_args):
            return False

        def get(self, url, **_kwargs):
            captured["urls"].append(url)
            return WarningResponse() if len(captured["urls"]) == 1 else FileResponse()

    monkeypatch.setattr("app.core.http_download_service.aiohttp.ClientSession", FakeSession)

    row = await service._download_google_drive_item({
        "url": "https://drive.usercontent.google.com/download?id=file-id&export=download",
        "filename": "voice.zip",
        "target_dir": str(target_dir),
        "final_path": str(target_dir / "voice.zip"),
        "relative_path": "voice.zip",
        "size_bytes": 6,
        "file_id": "file-id",
    })

    assert captured["urls"] == [
        "https://drive.usercontent.google.com/download?id=file-id&export=download",
        "https://drive.usercontent.google.com/download?id=file-id&export=download&confirm=t&uuid=uuid-token",
    ]
    assert (target_dir / "voice.zip").read_bytes() == b"abcdef"
    assert row["status"] == "completed"


def test_google_drive_access_token_uses_builtin_oauth_client(monkeypatch, tmp_path):
    bind_config(
        monkeypatch,
        tmp_path,
        google_drive_oauth_enabled=True,
        google_drive_oauth_client_mode="builtin",
        google_drive_refresh_token="refresh-token",
        proxy_url="127.0.0.1:7890",
    )
    monkeypatch.setenv("KIKOERUMANAGER_GOOGLE_DRIVE_CLIENT_ID", "builtin-client")
    monkeypatch.delenv("KIKOERUMANAGER_GOOGLE_DRIVE_CLIENT_SECRET", raising=False)
    service = HttpDownloadService()
    captured = {}

    class FakeResponse:
        status = 200

        async def __aenter__(self):
            return self

        async def __aexit__(self, *_args):
            return False

        async def text(self):
            return '{"access_token":"access-token","expires_in":3600}'

    class FakeSession:
        def __init__(self, *_args, **kwargs):
            captured["session_kwargs"] = kwargs

        async def __aenter__(self):
            return self

        async def __aexit__(self, *_args):
            return False

        def post(self, url, **kwargs):
            captured["url"] = url
            captured["data"] = kwargs.get("data") or {}
            captured["proxy"] = kwargs.get("proxy")
            return FakeResponse()

    monkeypatch.setattr("app.core.http_download_service.aiohttp.ClientSession", FakeSession)

    token = asyncio.run(service._google_drive_access_token())

    assert token == "access-token"
    assert captured["url"] == "https://oauth2.googleapis.com/token"
    assert captured["data"] == {
        "client_id": "builtin-client",
        "refresh_token": "refresh-token",
        "grant_type": "refresh_token",
    }
    assert captured["proxy"] == "http://127.0.0.1:7890"


def test_google_drive_access_token_marks_expired_refresh_token(monkeypatch, tmp_path):
    bind_config(
        monkeypatch,
        tmp_path,
        google_drive_oauth_enabled=True,
        google_drive_oauth_client_mode="builtin",
        google_drive_refresh_token="expired-refresh-token",
        google_drive_account_name="Elena",
        google_drive_account_email="elena@example.com",
        google_drive_account_cached_at=1234567890,
    )
    monkeypatch.setenv("KIKOERUMANAGER_GOOGLE_DRIVE_CLIENT_ID", "builtin-client")
    service = HttpDownloadService()
    saved_payloads = []

    class FakeResponse:
        status = 400

        async def __aenter__(self):
            return self

        async def __aexit__(self, *_args):
            return False

        async def text(self):
            return '{"error":"invalid_grant","error_description":"Token has been expired or revoked."}'

    class FakeSession:
        def __init__(self, *_args, **_kwargs):
            pass

        async def __aenter__(self):
            return self

        async def __aexit__(self, *_args):
            return False

        def post(self, _url, **_kwargs):
            return FakeResponse()

    monkeypatch.setattr("app.core.http_download_service.aiohttp.ClientSession", FakeSession)
    monkeypatch.setattr("app.core.http_download_service.save_config", lambda payload: saved_payloads.append(payload))

    with pytest.raises(HttpDownloadError, match="授权已过期或被撤销"):
        asyncio.run(service._google_drive_access_token())

    assert saved_payloads == [{
        "http_downloader": {
            "google_drive_refresh_token": "",
            "google_drive_oauth_expired": True,
        }
    }]


@pytest.mark.asyncio
async def test_download_google_drive_item_uses_drive_api_authorization(monkeypatch, tmp_path):
    bind_config(
        monkeypatch,
        tmp_path,
        google_drive_oauth_enabled=True,
        google_drive_client_id="client-id",
        google_drive_client_secret="client-secret",
        google_drive_refresh_token="refresh-token",
    )
    service = HttpDownloadService()
    target_dir = tmp_path / "downloads"
    target_dir.mkdir()
    captured = {}

    async def fake_access_token(force_refresh=False):
        captured.setdefault("force_refresh", []).append(force_refresh)
        return "access-token"

    class FakeContent:
        async def iter_chunked(self, size):
            assert size == 1024 * 1024
            yield b"abcdef"

    class FakeResponse:
        status = 200
        headers = {
            "content-type": "application/octet-stream",
            "content-length": "6",
        }

        def __init__(self):
            self.content = FakeContent()

        async def __aenter__(self):
            return self

        async def __aexit__(self, *_args):
            return False

    class FakeSession:
        def __init__(self, *_args, **_kwargs):
            pass

        async def __aenter__(self):
            return self

        async def __aexit__(self, *_args):
            return False

        def get(self, url, **kwargs):
            captured["url"] = url
            captured["headers"] = kwargs.get("headers") or {}
            return FakeResponse()

    monkeypatch.setattr(service, "_google_drive_access_token", fake_access_token)
    monkeypatch.setattr("app.core.http_download_service.aiohttp.ClientSession", FakeSession)

    row = await service._download_google_drive_item({
        "url": "https://www.googleapis.com/drive/v3/files/file-id?alt=media&supportsAllDrives=true&acknowledgeAbuse=true&resourceKey=0-key",
        "masked_url": "https://www.googleapis.com/drive/v3/files/file-id?query=***",
        "filename": "voice.zip",
        "target_dir": str(target_dir),
        "final_path": str(target_dir / "voice.zip"),
        "relative_path": "voice.zip",
        "size_bytes": 6,
        "file_id": "file-id",
        "resource_key": "0-key",
        "google_drive_api": True,
    })

    assert captured["url"].startswith("https://www.googleapis.com/drive/v3/files/file-id")
    assert captured["headers"]["Authorization"] == "Bearer access-token"
    assert captured["headers"]["X-Goog-Drive-Resource-Keys"] == "file-id/0-key"
    assert captured["force_refresh"] == [False]
    assert (target_dir / "voice.zip").read_bytes() == b"abcdef"
    assert row["status"] == "completed"


@pytest.mark.asyncio
async def test_download_google_drive_item_reports_quota_html(monkeypatch, tmp_path):
    bind_config(monkeypatch, tmp_path)
    service = HttpDownloadService()
    target_dir = tmp_path / "downloads"
    target_dir.mkdir()

    class FakeResponse:
        status = 200
        headers = {"content-type": "text/html; charset=utf-8"}

        async def __aenter__(self):
            return self

        async def __aexit__(self, *_args):
            return False

        async def text(self, **_kwargs):
            return (
                "<title>Google Drive - Quota exceeded</title>"
                "Too many users have viewed or downloaded this file recently."
            )

    class FakeSession:
        def __init__(self, *_args, **_kwargs):
            pass

        async def __aenter__(self):
            return self

        async def __aexit__(self, *_args):
            return False

        def get(self, *_args, **_kwargs):
            return FakeResponse()

    monkeypatch.setattr("app.core.http_download_service.aiohttp.ClientSession", FakeSession)

    with pytest.raises(HttpDownloadError, match="后端直链被配额/登录态拦截"):
        await service._download_google_drive_item({
            "url": "https://drive.usercontent.google.com/download?id=file-id&export=download&confirm=t",
            "filename": "voice.zip",
            "target_dir": str(target_dir),
            "final_path": str(target_dir / "voice.zip"),
            "relative_path": "voice.zip",
            "size_bytes": 6,
            "file_id": "file-id",
        })
    assert not (target_dir / "voice.zip").exists()


@pytest.mark.asyncio
async def test_download_google_drive_item_retries_with_range_after_timeout(monkeypatch, tmp_path):
    bind_config(monkeypatch, tmp_path, retry_count=2, retry_wait_seconds=0)
    service = HttpDownloadService()
    target_dir = tmp_path / "downloads"
    target_dir.mkdir()
    captured = {"headers": []}

    class PartialContent:
        async def iter_chunked(self, size):
            assert size == GOOGLE_DRIVE_STREAM_CHUNK_BYTES
            yield b"abc"
            raise asyncio.TimeoutError("stalled")

    class ResumeContent:
        async def iter_chunked(self, size):
            assert size == GOOGLE_DRIVE_STREAM_CHUNK_BYTES
            yield b"def"

    class FakeResponse:
        def __init__(self, status, headers, content):
            self.status = status
            self.headers = headers
            self.content = content

        async def __aenter__(self):
            return self

        async def __aexit__(self, *_args):
            return False

    class FakeSession:
        def __init__(self, *args, **kwargs):
            captured.setdefault("timeouts", []).append(kwargs.get("timeout"))

        async def __aenter__(self):
            return self

        async def __aexit__(self, *_args):
            return False

        def get(self, url, **kwargs):
            captured["headers"].append(kwargs.get("headers") or {})
            if len(captured["headers"]) == 1:
                return FakeResponse(
                    200,
                    {"content-type": "application/octet-stream", "content-length": "6"},
                    PartialContent(),
                )
            return FakeResponse(
                206,
                {"content-type": "application/octet-stream", "content-range": "bytes 3-5/6", "content-length": "3"},
                ResumeContent(),
            )

    monkeypatch.setattr("app.core.http_download_service.aiohttp.ClientSession", FakeSession)

    row = await service._download_google_drive_item({
        "url": "https://drive.usercontent.google.com/download?id=file-id&export=download&confirm=t",
        "masked_url": "https://drive.usercontent.google.com/download?query=***",
        "filename": "voice.zip",
        "target_dir": str(target_dir),
        "final_path": str(target_dir / "voice.zip"),
        "relative_path": "voice.zip",
        "size_bytes": 6,
        "file_id": "file-id",
    })

    assert captured["headers"][1]["Range"] == "bytes=3-"
    assert (target_dir / "voice.zip").read_bytes() == b"abcdef"
    assert row["status"] == "completed"
    assert row["downloaded"] == 6
    assert row["progress"] == 100


@pytest.mark.asyncio
async def test_start_download_task_uses_stream_for_google_drive(monkeypatch, tmp_path):
    bind_config(monkeypatch, tmp_path)
    service = HttpDownloadService()
    calls = {"aria2": 0, "google": 0}

    async def fake_preview_urls(*_args, **_kwargs):
        return {
            "items": [{
                "ok": True,
                "source": "google_drive",
                "url": "https://drive.usercontent.google.com/download?id=file-id&export=download&confirm=t",
                "masked_url": "https://drive.usercontent.google.com/download?query=***",
                "host": "drive.usercontent.google.com",
                "filename": "voice.zip",
                "relative_path": "voice.zip",
                "final_path": str(tmp_path / "downloads" / "voice.zip"),
                "target_dir": str(tmp_path / "downloads"),
                "size_bytes": 6,
                "file_id": "file-id",
            }],
            "resolved_urls": ["https://drive.usercontent.google.com/download?id=file-id&export=download&confirm=t"],
            "source_items": [],
            "failed_items": [],
            "source_modes": ["google_drive"],
        }

    async def fake_rpc(*_args, **_kwargs):
        calls["aria2"] += 1
        return "aria2-gid"

    async def fake_google(item, task=None, progress_callback=None):
        calls["google"] += 1
        row = {
            "gid": item["gid"],
            "name": item["filename"],
            "relative_path": item["relative_path"],
            "local_path": item["final_path"],
            "url": item["masked_url"],
            "source": "google_drive",
            "status": "completed",
            "progress": 100,
            "downloaded": 6,
            "total": 6,
            "size": 6,
            "speed_bytes_per_sec": 0,
            "file_id": item.get("file_id", ""),
        }
        if progress_callback:
            progress_callback(row)
        return row

    monkeypatch.setattr(service, "preview_urls", fake_preview_urls)
    monkeypatch.setattr(service, "_rpc_call", fake_rpc)
    monkeypatch.setattr(service, "_download_google_drive_item", fake_google)

    task = Task(
        task_type=TaskType.HTTP_DOWNLOAD,
        source_path="drive.usercontent.google.com",
        metadata={"urls": ["https://drive.google.com/file/d/file-id/view"]},
    )

    result = await service.start_download_task(task)

    assert calls == {"aria2": 0, "google": 1}
    assert result["downloaded_files"][0]["source"] == "google_drive"
    assert task.task_metadata["download_runtime"]["completed_files"] == 1


@pytest.mark.asyncio
async def test_start_download_task_marks_partial_success_when_some_gids_fail(monkeypatch, tmp_path):
    bind_config(monkeypatch, tmp_path)
    service = HttpDownloadService()
    added_urls = []
    status_by_gid = {
        "gid-ok": {
            "gid": "gid-ok",
            "status": "complete",
            "totalLength": "10",
            "completedLength": "10",
            "downloadSpeed": "0",
            "files": [],
        },
        "gid-fail": {
            "gid": "gid-fail",
            "status": "error",
            "totalLength": "12",
            "completedLength": "3",
            "downloadSpeed": "0",
            "errorMessage": "HTTP 403",
            "files": [],
        },
    }

    async def fake_preview_urls(*_args, **_kwargs):
        return {
            "items": [
                {
                    "ok": True,
                    "source": "http",
                    "url": "https://example.test/ok.zip",
                    "masked_url": "https://example.test/ok.zip",
                    "filename": "ok.zip",
                    "relative_path": "ok.zip",
                    "final_path": str(tmp_path / "downloads" / "ok.zip"),
                    "target_dir": str(tmp_path / "downloads"),
                    "size_bytes": 10,
                },
                {
                    "ok": True,
                    "source": "http",
                    "url": "https://example.test/fail.zip",
                    "masked_url": "https://example.test/fail.zip",
                    "filename": "fail.zip",
                    "relative_path": "fail.zip",
                    "final_path": str(tmp_path / "downloads" / "fail.zip"),
                    "target_dir": str(tmp_path / "downloads"),
                    "size_bytes": 12,
                },
            ],
            "resolved_urls": ["https://example.test/ok.zip", "https://example.test/fail.zip"],
            "source_items": [],
            "source_modes": ["http"],
        }

    async def fake_rpc(method, params):
        if method == "aria2.addUri":
            added_urls.append(params[0][0])
            return "gid-ok" if len(added_urls) == 1 else "gid-fail"
        if method == "aria2.tellStatus":
            return status_by_gid[params[0]]
        raise AssertionError(method)

    async def fake_cleanup(rows):
        assert [row["name"] for row in rows] == ["ok.zip"]
        return {"success": True, "requested_count": 0, "deleted_count": 0}

    monkeypatch.setattr(service, "preview_urls", fake_preview_urls)
    monkeypatch.setattr(service, "_rpc_call", fake_rpc)
    monkeypatch.setattr(service, "cleanup_completed_pikpak_transfer_items", fake_cleanup)

    task = Task(
        task_type=TaskType.HTTP_DOWNLOAD,
        source_path="example.test",
        metadata={"urls": ["https://example.test/ok.zip", "https://example.test/fail.zip"]},
    )

    result = await service.start_download_task(task)

    assert result["success"] is False
    assert result["partial_success"] is True
    assert result["status"] == "partial_failed"
    assert [row["name"] for row in result["downloaded_files"]] == ["ok.zip"]
    assert [row["name"] for row in result["failed_files"]] == ["fail.zip"]
    assert result["failed_files"][0]["failure_reason"] == "HTTP 403"
    assert task.task_metadata["performance_metrics"]["success_count"] == 1
    assert task.task_metadata["performance_metrics"]["failed_count"] == 1


@pytest.mark.asyncio
async def test_start_download_task_uses_configured_gofile_active_file_limit(monkeypatch, tmp_path):
    bind_config(
        monkeypatch,
        tmp_path,
        split=8,
        max_connection_per_server=8,
        gofile_max_concurrent_downloads=1,
        gofile_split=4,
    )
    service = HttpDownloadService()
    added_options = []
    unpaused = []
    gids = ["gid-1", "gid-2", "gid-3"]

    async def fake_preview_urls(*_args, **_kwargs):
        items = []
        for index in range(3):
            name = f"voice-{index + 1}.zip"
            items.append({
                "ok": True,
                "source": "gofile",
                "url": f"https://store.gofile.io/{name}",
                "masked_url": f"https://store.gofile.io/{name}",
                "filename": name,
                "relative_path": name,
                "final_path": str(tmp_path / "downloads" / name),
                "target_dir": str(tmp_path / "downloads"),
                "size_bytes": 10,
            })
        return {
            "items": items,
            "resolved_urls": [item["url"] for item in items],
            "source_items": [],
            "source_modes": ["gofile"],
        }

    async def fake_rpc(method, params):
        if method == "aria2.addUri":
            added_options.append(dict(params[1]))
            return gids[len(added_options) - 1]
        if method == "aria2.unpause":
            unpaused.append(params[0])
            return "OK"
        if method == "aria2.tellStatus":
            gid = params[0]
            if gid == "gid-1":
                status = "complete"
            elif gid in unpaused:
                status = "complete"
            else:
                status = "paused"
            completed = "10" if status == "complete" else "0"
            return {
                "gid": gid,
                "status": status,
                "totalLength": "10",
                "completedLength": completed,
                "downloadSpeed": "0",
                "files": [],
            }
        raise AssertionError(method)

    async def fake_cleanup(rows):
        return {"success": True, "requested_count": 0, "deleted_count": 0}

    monkeypatch.setattr(service, "preview_urls", fake_preview_urls)
    monkeypatch.setattr(service, "_rpc_call", fake_rpc)
    monkeypatch.setattr(service, "cleanup_completed_pikpak_transfer_items", fake_cleanup)

    task = Task(
        task_type=TaskType.HTTP_DOWNLOAD,
        source_path="gofile.io",
        metadata={"urls": ["https://gofile.io/d/content-id"]},
    )

    result = await service.start_download_task(task)

    assert result["status"] == "completed"
    assert [options["split"] for options in added_options] == ["4", "4", "4"]
    assert [options["max-connection-per-server"] for options in added_options] == ["4", "4", "4"]
    assert "pause" not in added_options[0]
    assert added_options[1]["pause"] == "true"
    assert added_options[2]["pause"] == "true"
    assert unpaused == ["gid-2", "gid-3"]


@pytest.mark.asyncio
async def test_start_download_task_marks_failed_when_all_gids_fail(monkeypatch, tmp_path):
    bind_config(monkeypatch, tmp_path)
    service = HttpDownloadService()

    async def fake_preview_urls(*_args, **_kwargs):
        return {
            "items": [
                {
                    "ok": True,
                    "source": "http",
                    "url": "https://example.test/fail.zip",
                    "masked_url": "https://example.test/fail.zip",
                    "filename": "fail.zip",
                    "relative_path": "fail.zip",
                    "final_path": str(tmp_path / "downloads" / "fail.zip"),
                    "target_dir": str(tmp_path / "downloads"),
                    "size_bytes": 12,
                },
            ],
            "resolved_urls": ["https://example.test/fail.zip"],
            "source_items": [],
            "source_modes": ["http"],
        }

    async def fake_rpc(method, params):
        if method == "aria2.addUri":
            return "gid-fail"
        if method == "aria2.tellStatus":
            return {
                "gid": params[0],
                "status": "error",
                "totalLength": "12",
                "completedLength": "3",
                "downloadSpeed": "0",
                "errorMessage": "HTTP 403",
                "files": [],
            }
        raise AssertionError(method)

    monkeypatch.setattr(service, "preview_urls", fake_preview_urls)
    monkeypatch.setattr(service, "_rpc_call", fake_rpc)

    task = Task(
        task_type=TaskType.HTTP_DOWNLOAD,
        source_path="example.test",
        metadata={"urls": ["https://example.test/fail.zip"]},
    )

    with pytest.raises(HttpDownloadError, match="没有任何文件下载成功"):
        await service.start_download_task(task)

    assert task.task_metadata["download_runtime"]["status"] == "failed"
    assert task.task_metadata["performance_metrics"]["success_count"] == 0
    assert task.task_metadata["performance_metrics"]["failed_count"] == 1


@pytest.mark.asyncio
async def test_start_download_task_reports_share_failure_detail(monkeypatch, tmp_path):
    bind_config(monkeypatch, tmp_path)
    service = HttpDownloadService()

    async def fake_preview_urls(*_args, **_kwargs):
        return {
            "items": [{
                "ok": False,
                "source": "pikpak",
                "url": "https://mypikpak.com/s/share",
                "masked_url": "https://mypikpak.com/s/***",
                "reason": "PikPak 多账号空间仍不足: 未能分配 11 个文件，共 20.5 GB。",
                "selection_key": "pikpak:deadbeef",
            }],
            "resolved_urls": [],
            "source_items": [],
            "failed_items": [],
            "source_modes": ["pikpak"],
        }

    monkeypatch.setattr(service, "preview_urls", fake_preview_urls)

    task = Task(
        task_type=TaskType.HTTP_DOWNLOAD,
        source_path="mypikpak.com",
        metadata={
            "urls": ["https://mypikpak.com/s/share"],
            "selected_keys": ["pikpak:selected-file"],
            "selected_items": [{"ok": True, "source": "pikpak", "file_id": "abc", "filename": "RJ01675713.7z.001"}],
        },
    )

    with pytest.raises(HttpDownloadError, match="没有通过校验的下载项") as excinfo:
        await service.start_download_task(task)

    assert "多账号空间仍不足" in str(excinfo.value)
    assert task.task_metadata["failed_files"]


@pytest.mark.asyncio
async def test_start_download_task_aborts_when_pikpak_source_item_has_no_result(monkeypatch, tmp_path):
    bind_config(monkeypatch, tmp_path)
    service = HttpDownloadService()
    source_items = [
        {
            "source": "pikpak",
            "share_url": "https://mypikpak.com/s/share",
            "url": f"https://cdn.example.com/voice.7z.{suffix}?token=secret",
            "file_id": f"file-{suffix}",
            "download_file_id": f"copy-file-{suffix}",
            "filename": f"voice.7z.{suffix}",
            "size_bytes": 20,
        }
        for suffix in ("001", "003")
    ]

    async def fake_preview_urls(*_args, **_kwargs):
        return {
            "items": [{
                "ok": True,
                "source": "pikpak",
                "url": source_items[0]["url"],
                "masked_url": service._mask_url(source_items[0]["url"]),
                "file_id": "file-001",
                "download_file_id": "copy-file-001",
                "filename": "voice.7z.001",
                "relative_path": "voice.7z.001",
                "final_path": str(tmp_path / "downloads" / "voice.7z.001"),
                "target_dir": str(tmp_path / "downloads"),
                "size_bytes": 20,
            }],
            "resolved_urls": [item["url"] for item in source_items],
            "source_items": source_items,
            "existing_rows": [],
            "failed_items": [],
            "source_modes": ["pikpak"],
        }

    rpc_call = AsyncMock()
    monkeypatch.setattr(service, "preview_urls", fake_preview_urls)
    monkeypatch.setattr(service, "_rpc_call", rpc_call)
    monkeypatch.setattr(service, "_cleanup_task_pikpak_transfers", AsyncMock())
    monkeypatch.setattr(service, "_remove_task_gids", AsyncMock())
    task = Task(
        task_type=TaskType.HTTP_DOWNLOAD,
        source_path="mypikpak.com",
        metadata={"urls": ["https://mypikpak.com/s/share"]},
    )

    with pytest.raises(HttpDownloadError, match="完整性校验") as excinfo:
        await service.start_download_task(task)

    assert "voice.7z.003" in str(excinfo.value)
    assert task.task_metadata["failed_files"][0]["file_id"] == "file-003"
    rpc_call.assert_not_called()


def test_pick_pikpak_batch_files_packs_greedily_within_safety_margin(monkeypatch, tmp_path):
    bind_config(monkeypatch, tmp_path)
    service = HttpDownloadService()
    gib = 1024 ** 3

    files = [
        {"file_id": "f1", "name": "RJ1.7z.001", "size": 4 * gib},
        {"file_id": "f2", "name": "RJ1.7z.002", "size": 4 * gib},
        {"file_id": "f3", "name": "RJ1.7z.003", "size": 4 * gib},
        {"file_id": "f4", "name": "RJ1.7z.004", "size": 4 * gib},
    ]
    quota_rows = [
        {"limit_bytes": 6 * gib, "remaining_bytes": 5 * gib},
        {"limit_bytes": 6 * gib, "remaining_bytes": 5 * gib},
    ]

    batch = service._pick_pikpak_batch_files(files, quota_rows)
    # 0.9 安全系数 → 每账号可用 4.5GiB：两个 4GiB 文件各放进一个账号，其余留待下一轮
    assert [item["file_id"] for item in batch] == ["f1", "f2"]
    # 任何文件都放不下时返回空列表（调用方转为等待空间释放）
    assert service._pick_pikpak_batch_files(files, [{"remaining_bytes": 1 * gib}]) == []
    # 没有任何账号容量数据时返回空列表
    assert service._pick_pikpak_batch_files(files, []) == []


@pytest.mark.asyncio
async def test_plan_pikpak_multi_round_download_flags_shortage(monkeypatch, tmp_path):
    bind_config(monkeypatch, tmp_path)
    service = HttpDownloadService()
    gib = 1024 ** 3

    class FakeAccount:
        id = "acc-1"
        label = "主账号"

    async def fake_client(account=None, **_kwargs):
        return object()

    async def fake_close(_client):
        return None

    async def fake_collect(_client, _url):
        return {}, [
            {"id": "f1", "name": "RJ1.7z.001", "size": 3 * gib},
            {"id": "f2", "name": "RJ1.7z.002", "size": 3 * gib},
            {"id": "f3", "name": "RJ1.7z.003", "size": 3 * gib},
        ]

    async def fake_snapshot():
        return [{"limit_bytes": 6 * gib, "remaining_bytes": 5 * gib}]

    monkeypatch.setattr(service, "_select_pikpak_account", lambda: FakeAccount())
    monkeypatch.setattr(service, "_pikpak_client", fake_client)
    monkeypatch.setattr(service, "_close_pikpak_client", fake_close)
    monkeypatch.setattr(service, "_collect_pikpak_share_files", fake_collect)
    monkeypatch.setattr(service, "_pikpak_quota_snapshot", fake_snapshot)

    plan = await service._plan_pikpak_multi_round_download("https://mypikpak.com/s/share", None)
    assert plan is not None
    assert [item["file_id"] for item in plan["files"]] == ["f1", "f2", "f3"]
    assert plan["total_bytes"] == 9 * gib
    # 9GiB > 5GiB * 0.9：整份装不下 → 需要多轮
    assert plan["multi_round"] is True

    # 只选中一个文件时按选择子集规划；3GiB 在安全余量内 → 不需要多轮
    plan = await service._plan_pikpak_multi_round_download(
        "https://mypikpak.com/s/share",
        [{"source": "pikpak", "file_id": "f2"}],
    )
    assert plan is not None
    assert [item["file_id"] for item in plan["files"]] == ["f2"]
    assert plan["multi_round"] is False


@pytest.mark.asyncio
async def test_start_download_task_falls_back_to_multi_round_when_space_shortage(monkeypatch, tmp_path):
    bind_config(monkeypatch, tmp_path)
    service = HttpDownloadService()
    gib = 1024 ** 3
    file_size = 4 * gib

    selected_items = [
        {"source": "pikpak", "file_id": f"f{i}", "filename": f"RJ1.7z.{i:03d}", "name": f"RJ1.7z.{i:03d}"}
        for i in range(1, 5)
    ]
    plan_files = [
        {"file_id": f"f{i}", "name": f"RJ1.7z.{i:03d}", "size": file_size}
        for i in range(1, 5)
    ]

    preview_selected_counts = []

    async def fake_preview_urls(urls, target_subdir="", conflict_policy="", *, materialize_sources=False, selected_items=None):
        picked = list(selected_items or [])
        preview_selected_counts.append(len(picked))
        if len(picked) > 2:
            # 单轮整份转存：多账号空间不足（模拟真实链路的分享级失败行）
            return {
                "items": [{
                    "ok": False,
                    "source": "pikpak",
                    "url": "https://mypikpak.com/s/share",
                    "masked_url": "https://mypikpak.com/s/***",
                    "reason": "PikPak 多账号空间仍不足: 未能分配 4 个文件，共 16.0 GB。",
                }],
                "resolved_urls": [],
                "source_items": [],
                "source_modes": ["pikpak"],
            }
        items = []
        source_items = []
        for item in picked:
            name = str(item.get("filename") or item.get("name") or "file.bin")
            items.append({
                "ok": True,
                "source": "pikpak",
                "url": f"https://dl.test/{name}",
                "masked_url": f"https://dl.test/{name}",
                "filename": name,
                "relative_path": name,
                "final_path": str(tmp_path / "downloads" / name),
                "target_dir": str(tmp_path / "downloads"),
                "size_bytes": file_size,
                "file_id": item.get("file_id"),
                "download_file_id": f"cleanup-{item.get('file_id')}",
                "pikpak_cleanup_file_id": f"cleanup-{item.get('file_id')}",
                "pikpak_materialized": True,
                "pikpak_account_id": "acc-1",
                "share_id": "share-1",
            })
            source_items.append({
                "source": "pikpak",
                "file_id": item.get("file_id"),
                "download_file_id": f"cleanup-{item.get('file_id')}",
                "pikpak_cleanup_file_id": f"cleanup-{item.get('file_id')}",
                "pikpak_materialized": True,
                "pikpak_account_id": "acc-1",
                "share_id": "share-1",
                "name": name,
                "filename": name,
                "size_bytes": file_size,
            })
        return {
            "items": items,
            "resolved_urls": [entry["url"] for entry in items],
            "source_items": source_items,
            "source_modes": ["pikpak"],
        }

    async def fake_plan(*_args, **_kwargs):
        return {
            "files": plan_files,
            "total_bytes": 4 * file_size,
            "total_remaining": 10 * gib,
            "multi_round": True,
        }

    async def fake_snapshot():
        return [
            {"limit_bytes": 6 * gib, "remaining_bytes": 5 * gib},
            {"limit_bytes": 6 * gib, "remaining_bytes": 5 * gib},
        ]

    rpc_counter = {"gid": 0}

    async def fake_rpc(method, params):
        if method == "aria2.addUri":
            rpc_counter["gid"] += 1
            return f"gid-{rpc_counter['gid']}"
        if method == "aria2.tellStatus":
            return {
                "gid": params[0],
                "status": "complete",
                "totalLength": str(file_size),
                "completedLength": str(file_size),
                "downloadSpeed": "0",
                "errorMessage": "",
                "files": [],
            }
        if method in ("aria2.tellActive", "aria2.tellWaiting", "aria2.tellStopped"):
            return []
        if method in ("aria2.remove", "aria2.removeDownloadResult"):
            return "ok"
        raise AssertionError(f"unexpected rpc: {method}")

    async def fake_remove_existing(_target_path):
        return None

    cleanup_calls = []

    async def fake_cleanup(rows):
        cleanup_calls.append(len(rows or []))
        return {
            "success": True,
            "status": "completed",
            "requested_count": len(rows or []),
            "deleted_count": len(rows or []),
            "accounts": [],
            "errors": [],
        }

    monkeypatch.setattr(service, "preview_urls", fake_preview_urls)
    monkeypatch.setattr(service, "_plan_pikpak_multi_round_download", fake_plan)
    monkeypatch.setattr(service, "_pikpak_quota_snapshot", fake_snapshot)
    monkeypatch.setattr(service, "_rpc_call", fake_rpc)
    monkeypatch.setattr(service, "_remove_existing_gids_for_target", fake_remove_existing)
    monkeypatch.setattr(service, "cleanup_pikpak_transfer_items_from_rows", fake_cleanup)
    monkeypatch.setattr("app.core.http_download_service._PIKPAK_MULTI_ROUND_SPACE_SETTLE_SECONDS", 0.01)

    task = Task(
        task_type=TaskType.HTTP_DOWNLOAD,
        source_path="mypikpak.com",
        metadata={
            "urls": ["https://mypikpak.com/s/share"],
            "selected_items": selected_items,
        },
    )

    result = await service.start_download_task(task)

    assert result["multi_round"] is True
    assert result["rounds"] == 2
    assert result["success"] is True
    assert len(result["downloaded_files"]) == 4
    assert all(row["status"] == "completed" for row in result["downloaded_files"])
    # 第一次 preview 是单轮整份（4 个选中）；随后两轮各 2 个
    assert preview_selected_counts == [4, 2, 2]
    assert task.task_metadata["pikpak_multi_round"] is True
    assert task.task_metadata["download_runtime"]["status"] == "completed"
    # 每轮结束都清理了本轮转存副本
    assert len(cleanup_calls) >= 2


@pytest.mark.asyncio
async def test_multi_round_counts_prefiltered_complete_rows(monkeypatch, tmp_path):
    """多轮里「转存前预检」命中的本地完整分卷要计入成功，并带上轮次标记。"""
    bind_config(monkeypatch, tmp_path)
    service = HttpDownloadService()
    gib = 1024 ** 3
    file_size = 4 * gib

    selected_items = [
        {"source": "pikpak", "file_id": f"f{i}", "filename": f"RJ1.7z.{i:03d}", "name": f"RJ1.7z.{i:03d}"}
        for i in range(1, 5)
    ]
    plan_files = [
        {"file_id": f"f{i}", "name": f"RJ1.7z.{i:03d}", "size": file_size}
        for i in range(1, 5)
    ]

    async def fake_preview_urls(urls, target_subdir="", conflict_policy="", *, materialize_sources=False, selected_items=None):
        picked = list(selected_items or [])
        if len(picked) > 2:
            return {
                "items": [{
                    "ok": False,
                    "source": "pikpak",
                    "url": "https://mypikpak.com/s/share",
                    "masked_url": "https://mypikpak.com/s/***",
                    "reason": "PikPak 多账号空间仍不足: 未能分配 4 个文件，共 16.0 GB。",
                }],
                "resolved_urls": [],
                "source_items": [],
                "source_modes": ["pikpak"],
            }
        # 每轮：首个文件本地已完整（预检命中），其余照常转存 + 下载
        complete = picked[0]
        complete_name = str(complete.get("filename") or complete.get("name"))
        existing_rows = [{
            "gid": f"existing:pikpak:{complete.get('file_id')}",
            "name": complete_name,
            "relative_path": complete_name,
            "local_path": str(tmp_path / "downloads" / complete_name),
            "url": "https://mypikpak.com/s/***",
            "source": "pikpak",
            "status": "completed",
            "progress": 100,
            "downloaded": file_size,
            "total": file_size,
            "size": file_size,
            "file_id": complete.get("file_id"),
            "existing_file_reused": True,
            "prefiltered_complete": True,
        }]
        items = []
        source_items = []
        for item in picked[1:]:
            name = str(item.get("filename") or item.get("name") or "file.bin")
            items.append({
                "ok": True,
                "source": "pikpak",
                "url": f"https://dl.test/{name}",
                "masked_url": f"https://dl.test/{name}",
                "filename": name,
                "relative_path": name,
                "final_path": str(tmp_path / "downloads" / name),
                "target_dir": str(tmp_path / "downloads"),
                "size_bytes": file_size,
                "file_id": item.get("file_id"),
                "download_file_id": f"cleanup-{item.get('file_id')}",
                "pikpak_cleanup_file_id": f"cleanup-{item.get('file_id')}",
                "pikpak_materialized": True,
                "pikpak_account_id": "acc-1",
                "share_id": "share-1",
            })
            source_items.append({
                "source": "pikpak",
                "file_id": item.get("file_id"),
                "download_file_id": f"cleanup-{item.get('file_id')}",
                "pikpak_cleanup_file_id": f"cleanup-{item.get('file_id')}",
                "pikpak_materialized": True,
                "pikpak_account_id": "acc-1",
                "share_id": "share-1",
                "name": name,
                "filename": name,
                "size_bytes": file_size,
            })
        return {
            "items": items,
            "resolved_urls": [entry["url"] for entry in items],
            "source_items": source_items,
            "source_modes": ["pikpak"],
            "existing_rows": existing_rows,
        }

    async def fake_plan(*_args, **_kwargs):
        return {
            "files": plan_files,
            "total_bytes": 4 * file_size,
            "total_remaining": 10 * gib,
            "multi_round": True,
        }

    async def fake_snapshot():
        return [
            {"limit_bytes": 6 * gib, "remaining_bytes": 5 * gib},
            {"limit_bytes": 6 * gib, "remaining_bytes": 5 * gib},
        ]

    rpc_counter = {"gid": 0}

    async def fake_rpc(method, params):
        if method == "aria2.addUri":
            rpc_counter["gid"] += 1
            return f"gid-{rpc_counter['gid']}"
        if method == "aria2.tellStatus":
            return {
                "gid": params[0],
                "status": "complete",
                "totalLength": str(file_size),
                "completedLength": str(file_size),
                "downloadSpeed": "0",
                "errorMessage": "",
                "files": [],
            }
        if method in ("aria2.tellActive", "aria2.tellWaiting", "aria2.tellStopped"):
            return []
        if method in ("aria2.remove", "aria2.removeDownloadResult"):
            return "ok"
        raise AssertionError(f"unexpected rpc: {method}")

    async def fake_cleanup(rows):
        return {
            "success": True,
            "status": "completed",
            "requested_count": len(rows or []),
            "deleted_count": len(rows or []),
            "accounts": [],
            "errors": [],
        }

    monkeypatch.setattr(service, "preview_urls", fake_preview_urls)
    monkeypatch.setattr(service, "_plan_pikpak_multi_round_download", fake_plan)
    monkeypatch.setattr(service, "_pikpak_quota_snapshot", fake_snapshot)
    monkeypatch.setattr(service, "_rpc_call", fake_rpc)
    monkeypatch.setattr(service, "_remove_existing_gids_for_target", lambda _target: asyncio.sleep(0))
    monkeypatch.setattr(service, "cleanup_pikpak_transfer_items_from_rows", fake_cleanup)
    monkeypatch.setattr("app.core.http_download_service._PIKPAK_MULTI_ROUND_SPACE_SETTLE_SECONDS", 0.01)

    task = Task(
        task_type=TaskType.HTTP_DOWNLOAD,
        source_path="mypikpak.com",
        metadata={
            "urls": ["https://mypikpak.com/s/share"],
            "selected_items": selected_items,
        },
    )

    result = await service.start_download_task(task)

    assert result["multi_round"] is True
    assert result["rounds"] == 2
    assert result["success"] is True
    rows = result["downloaded_files"]
    pre_rows = [row for row in rows if row.get("prefiltered_complete")]
    assert len(pre_rows) == 2
    assert all(row["status"] == "completed" for row in pre_rows)
    assert sorted(int(row.get("multi_round_index") or 0) for row in pre_rows) == [1, 2]
    assert len(rows) == 4


@pytest.mark.asyncio
async def test_start_download_task_keeps_share_failure_when_multi_round_not_applicable(monkeypatch, tmp_path):
    bind_config(monkeypatch, tmp_path)
    service = HttpDownloadService()

    async def fake_preview_urls(*_args, **_kwargs):
        return {
            "items": [{
                "ok": False,
                "source": "pikpak",
                "url": "https://mypikpak.com/s/share",
                "masked_url": "https://mypikpak.com/s/***",
                "reason": "PikPak 多账号空间仍不足: 未能分配 20 个文件，共 37.4 GB。",
            }],
            "resolved_urls": [],
            "source_items": [],
            "source_modes": ["pikpak"],
        }

    async def fake_plan(*_args, **_kwargs):
        return {"files": [], "total_bytes": 0, "total_remaining": 0, "multi_round": False}

    monkeypatch.setattr(service, "preview_urls", fake_preview_urls)
    monkeypatch.setattr(service, "_plan_pikpak_multi_round_download", fake_plan)

    task = Task(
        task_type=TaskType.HTTP_DOWNLOAD,
        source_path="mypikpak.com",
        metadata={
            "urls": ["https://mypikpak.com/s/share"],
            "selected_items": [{"source": "pikpak", "file_id": "abc"}],
        },
    )

    with pytest.raises(HttpDownloadError, match="没有通过校验的下载项") as excinfo:
        await service.start_download_task(task)

    assert "多账号空间仍不足" in str(excinfo.value)


def test_merge_download_attempt_rows_later_success_overrides_failed(tmp_path):
    service = HttpDownloadService()

    rows = service.merge_download_attempt_rows(
        [{
            "source": "pikpak",
            "file_id": "file-a",
            "name": "part01.rar",
            "status": "failed",
            "failure_reason": "timeout",
            "downloaded": 0,
        }],
        [{
            "source": "pikpak",
            "file_id": "file-a",
            "name": "part01.rar",
            "status": "completed",
            "downloaded": 1024,
        }],
    )

    assert len(rows) == 1
    assert rows[0]["status"] == "completed"
    assert rows[0]["downloaded"] == 1024
    assert "failure_reason" not in rows[0]


def test_merge_download_failed_rows_ignores_files_completed_by_retry(tmp_path):
    service = HttpDownloadService()

    download_files = [
        {"source": "pikpak", "file_id": "file-a", "name": "ok-after-retry.rar", "status": "completed"},
        {"source": "pikpak", "file_id": "file-b", "name": "still-bad.rar", "status": "failed", "failure_reason": "403"},
    ]
    failed_files = [
        {"source": "pikpak", "file_id": "file-a", "name": "ok-after-retry.rar", "status": "failed", "failure_reason": "timeout"},
        {"source": "pikpak", "file_id": "file-b", "name": "still-bad.rar", "status": "failed", "failure_reason": "403"},
    ]

    rows = service.merge_download_failed_rows(download_files, failed_files)

    assert [row["file_id"] for row in rows] == ["file-b"]
    assert rows[0]["failure_reason"] == "403"


def test_build_retry_selection_for_task_keeps_only_failed_or_incomplete_rows(tmp_path):
    service = HttpDownloadService()
    task = Task(
        task_type=TaskType.HTTP_DOWNLOAD,
        source_path="pikpak",
        metadata={
            "download_files": [
                {"source": "pikpak", "file_id": "file-ok", "name": "ok.rar", "status": "completed"},
                {"source": "pikpak", "file_id": "file-pending", "name": "pending.rar", "status": "downloading", "downloaded": 3, "total": 10},
            ],
            "failed_files": [
                {"source": "pikpak", "file_id": "file-ok", "name": "ok.rar", "status": "failed", "failure_reason": "old"},
                {"source": "pikpak", "file_id": "file-fail", "name": "fail.rar", "status": "failed", "failure_reason": "403"},
            ],
        },
    )

    retry_items, retry_keys = service.build_retry_selection_for_task(task)

    assert [item["file_id"] for item in retry_items] == ["file-fail", "file-pending"]
    assert len(retry_keys) == 2
    assert all(key.startswith("pikpak:") for key in retry_keys)


def test_build_retry_selection_for_task_rebuilds_pikpak_share_source_items():
    service = HttpDownloadService()
    task = Task(
        task_type=TaskType.HTTP_DOWNLOAD,
        source_path="pikpak",
        metadata={
            "source_items": [
                {
                    "source": "pikpak",
                    "share_id": "share-a",
                    "file_id": "part-1",
                    "name": "pack.7z.001",
                    "download_file_id": "old-copy-1",
                    "pikpak_cleanup_file_id": "old-copy-1",
                    "original_url": "https://expired.test/part-1",
                },
                {
                    "source": "pikpak",
                    "share_id": "share-a",
                    "file_id": "part-2",
                    "name": "pack.7z.002",
                },
            ],
            "download_files": [],
            "failed_files": [
                {
                    "source": "pikpak",
                    "share_id": "share-a",
                    "file_id": "part-1",
                    "name": "pack.7z.001",
                    "status": "failed",
                    "failure_reason": "HTTP 403",
                    "download_file_id": "old-copy-1",
                    "pikpak_cleanup_file_id": "old-copy-1",
                },
            ],
        },
    )

    retry_items, retry_keys = service.build_retry_selection_for_task(task)

    assert [item["file_id"] for item in retry_items] == ["part-1", "part-2"]
    assert len(retry_keys) == 2
    assert all("download_file_id" not in item for item in retry_items)
    assert all("pikpak_cleanup_file_id" not in item for item in retry_items)
    assert all("original_url" not in item for item in retry_items)


def test_build_retry_selection_for_file_retries_all_pikpak_share_parts():
    service = HttpDownloadService()
    task = Task(
        task_type=TaskType.HTTP_DOWNLOAD,
        source_path="pikpak",
        metadata={
            "selected_items": [
                {"source": "pikpak", "share_id": "share-a", "file_id": "part-1", "name": "pack.7z.001"},
                {"source": "pikpak", "share_id": "share-a", "file_id": "part-2", "name": "pack.7z.002"},
                {"source": "pikpak", "share_id": "share-a", "file_id": "part-3", "name": "pack.7z.003"},
            ],
            "download_files": [
                {"source": "pikpak", "share_id": "share-a", "file_id": "part-1", "name": "pack.7z.001", "status": "failed"},
                {"source": "pikpak", "share_id": "share-a", "file_id": "part-2", "name": "pack.7z.002", "status": "completed"},
            ],
            "failed_files": [
                {"source": "pikpak", "share_id": "share-a", "file_id": "part-1", "name": "pack.7z.001", "status": "failed"},
            ],
        },
    )

    items, _keys = service.build_retry_selection_for_file(task, task.task_metadata["download_files"][0])

    assert {item["file_id"] for item in items} == {"part-1", "part-2", "part-3"}


def test_build_retry_selection_for_task_falls_back_to_initial_selected_items():
    service = HttpDownloadService()
    task = Task(
        task_type=TaskType.HTTP_DOWNLOAD,
        source_path="transfer.it",
        metadata={
            "selected_items": [
                {
                    "source": "transferit",
                    "share_id": "share-a",
                    "transferit_node_handle": "node-a",
                    "filename": "a.zip",
                }
            ],
            "download_files": [],
            "failed_files": [],
        },
    )

    retry_items, retry_keys = service.build_retry_selection_for_task(task)

    assert len(retry_items) == 1
    assert retry_items[0]["transferit_node_handle"] == "node-a"
    assert len(retry_keys) == 1


def test_build_download_notification_extra_includes_failed_summary(tmp_path):
    task = Task(
        task_type=TaskType.HTTP_DOWNLOAD,
        source_path="pikpak",
        metadata={
            "download_files": [
                {"source": "pikpak", "file_id": "file-ok", "name": "ok.rar", "relative_path": "ok.rar", "status": "completed", "size": 1024},
                {"source": "pikpak", "file_id": "file-fail", "name": "fail.rar", "relative_path": "fail.rar", "status": "failed", "failure_reason": "HTTP 403", "size": 2048},
            ],
            "failed_files": [
                {"source": "pikpak", "file_id": "file-fail", "name": "fail.rar", "relative_path": "fail.rar", "status": "failed", "failure_reason": "HTTP 403"},
            ],
            "auto_retry_attempts": 2,
            "progress_log": [
                {"level": "info", "message": "下载中 7/10", "ts": "12:00:00"},
            ],
        },
    )
    task.current_step = "下载部分成功，成功 1 个，失败 1 个"

    extra = build_download_notification_extra(task)

    assert extra["stats"]["success_count"] == 1
    assert extra["stats"]["failed_count"] == 1
    assert extra["error_logs"][0]["text"] == "fail.rar: HTTP 403"
    assert any("已自动重试 2 轮" in row["text"] for row in extra["recent_logs"])


@pytest.mark.asyncio
async def test_pause_resume_cancel_call_rpc_for_known_gids(monkeypatch, tmp_path):
    bind_config(monkeypatch, tmp_path)
    service = HttpDownloadService()
    service._task_gids["task-1"] = ["gid-1", "gid-2"]
    calls = []

    async def fake_rpc(method, params):
        calls.append((method, params))

    monkeypatch.setattr(service, "_rpc_call", fake_rpc)

    await service.pause_task("task-1")
    await service.resume_task("task-1")
    await service.cancel_task("task-1")

    assert ("aria2.pause", ["gid-1"]) in calls
    assert ("aria2.unpause", ["gid-1"]) in calls
    assert ("aria2.remove", ["gid-1"]) in calls
    assert "task-1" not in service._task_gids


def test_aria2_options_passes_provider_headers(monkeypatch, tmp_path):
    bind_config(monkeypatch, tmp_path)
    service = HttpDownloadService()

    options = service._aria2_options({"filename": "voice.zip", "aria2_header": ["Cookie: accountToken=secret-token"]}, str(tmp_path))

    assert options["header"] == ["Cookie: accountToken=secret-token"]


def test_gofile_aria2_options_use_configured_splits(monkeypatch, tmp_path):
    bind_config(monkeypatch, tmp_path, split=8, max_connection_per_server=8, gofile_split=4)
    service = HttpDownloadService()

    options = service._aria2_options({"source": "gofile", "filename": "voice.zip"}, str(tmp_path))

    assert options["split"] == "4"
    assert options["max-connection-per-server"] == "4"


def test_aria2_options_clamp_max_connection_to_aria2_limit(monkeypatch, tmp_path):
    # 线上 v2.6.87 的真实配置：split=20 合法，max_connection_per_server=20 会被 aria2 400 拒绝。
    bind_config(monkeypatch, tmp_path, split=20, max_connection_per_server=20)
    service = HttpDownloadService()

    options = service._aria2_options({"source": "pikpak", "filename": "voice.zip"}, str(tmp_path))

    assert options["split"] == "20"
    assert options["max-connection-per-server"] == "16"


def test_gofile_split_limit_is_clamped_to_aria2_limit(monkeypatch, tmp_path):
    bind_config(monkeypatch, tmp_path, gofile_split=32)
    service = HttpDownloadService()

    options = service._aria2_options({"source": "gofile", "filename": "voice.zip"}, str(tmp_path))

    assert options["split"] == "16"
    assert options["max-connection-per-server"] == "16"


def test_http_downloader_config_normalizes_legacy_connection_limit():
    config = HttpDownloaderConfig(max_connection_per_server=20, gofile_split=32)

    assert config.max_connection_per_server == 16
    assert config.gofile_split == 16


def test_gofile_aria2_options_reduce_connections_and_extend_timeout_on_retry(monkeypatch, tmp_path):
    bind_config(
        monkeypatch,
        tmp_path,
        connect_timeout_seconds=15,
        timeout_seconds=60,
        gofile_split=5,
    )
    service = HttpDownloadService()

    first_retry = service._aria2_options({
        "source": "gofile",
        "filename": "voice.zip",
        "gofile_retry_attempt": 1,
    }, str(tmp_path))
    final_retry = service._aria2_options({
        "source": "gofile",
        "filename": "voice.zip",
        "gofile_retry_attempt": 2,
    }, str(tmp_path))

    assert first_retry["split"] == "2"
    assert first_retry["connect-timeout"] == "30"
    assert first_retry["timeout"] == "120"
    assert first_retry["user-agent"]
    assert final_retry["split"] == "1"
    assert final_retry["connect-timeout"] == "45"


def test_prepare_existing_gofile_target_reuses_complete_file(monkeypatch, tmp_path):
    bind_config(monkeypatch, tmp_path)
    service = HttpDownloadService()
    final_path = tmp_path / "downloads" / "RJ01677458.zip"
    final_path.parent.mkdir(parents=True)
    final_path.write_bytes(b"complete")
    item = {
        "source": "gofile",
        "filename": final_path.name,
        "relative_path": final_path.name,
        "final_path": str(final_path),
        "size_bytes": len(b"complete"),
    }

    row = service._prepare_existing_gofile_target(item)

    assert row is not None
    assert row["status"] == "completed"
    assert row["existing_file_reused"] is True
    assert row["downloaded"] == len(b"complete")
    assert final_path.read_bytes() == b"complete"


def test_prepare_existing_gofile_target_removes_orphan_partial(monkeypatch, tmp_path):
    bind_config(monkeypatch, tmp_path)
    service = HttpDownloadService()
    final_path = tmp_path / "downloads" / "RJ01677458.zip"
    final_path.parent.mkdir(parents=True)
    final_path.write_bytes(b"partial")
    item = {
        "source": "gofile",
        "filename": final_path.name,
        "relative_path": final_path.name,
        "final_path": str(final_path),
        "size_bytes": 64,
    }

    assert service._prepare_existing_gofile_target(item) is None
    assert not final_path.exists()
    assert item["gofile_reset_partial_bytes"] == len(b"partial")


def test_prepare_existing_gofile_target_preserves_aria2_resume_pair(monkeypatch, tmp_path):
    bind_config(monkeypatch, tmp_path)
    service = HttpDownloadService()
    final_path = tmp_path / "downloads" / "RJ01677458.zip"
    final_path.parent.mkdir(parents=True)
    final_path.write_bytes(b"partial")
    Path(str(final_path) + ".aria2").write_bytes(b"control")
    item = {
        "source": "gofile",
        "filename": final_path.name,
        "final_path": str(final_path),
        "size_bytes": 64,
    }

    assert service._prepare_existing_gofile_target(item) is None
    assert final_path.read_bytes() == b"partial"
    assert "gofile_reset_partial_bytes" not in item


def test_prepare_existing_pikpak_target_reuses_complete_file(monkeypatch, tmp_path):
    bind_config(monkeypatch, tmp_path)
    service = HttpDownloadService()
    final_path = tmp_path / "downloads" / "RJ01677458.7z.001"
    final_path.parent.mkdir(parents=True)
    final_path.write_bytes(b"complete")
    item = {
        "source": "pikpak",
        "filename": final_path.name,
        "relative_path": final_path.name,
        "final_path": str(final_path),
        "size_bytes": len(b"complete"),
        "file_id": "share-file",
        "download_file_id": "saved-file",
        "pikpak_cleanup_file_id": "saved-file",
        "pikpak_materialized": True,
    }

    row = service._prepare_existing_aria2_target(item)

    assert row is not None
    assert row["status"] == "completed"
    assert row["source"] == "pikpak"
    assert row["download_file_id"] == "saved-file"
    assert row["pikpak_cleanup_file_id"] == "saved-file"
    assert final_path.read_bytes() == b"complete"


def test_prepare_existing_pikpak_target_removes_orphan_partial(monkeypatch, tmp_path):
    bind_config(monkeypatch, tmp_path)
    service = HttpDownloadService()
    final_path = tmp_path / "downloads" / "RJ01677458.7z.001"
    final_path.parent.mkdir(parents=True)
    final_path.write_bytes(b"partial")
    item = {
        "source": "pikpak",
        "filename": final_path.name,
        "relative_path": final_path.name,
        "final_path": str(final_path),
        "size_bytes": 64,
    }

    assert service._prepare_existing_aria2_target(item) is None
    assert not final_path.exists()
    assert item["pikpak_reset_partial_bytes"] == len(b"partial")


def test_prepare_existing_pikpak_target_preserves_aria2_resume_pair(monkeypatch, tmp_path):
    bind_config(monkeypatch, tmp_path)
    service = HttpDownloadService()
    final_path = tmp_path / "downloads" / "RJ01677458.7z.001"
    final_path.parent.mkdir(parents=True)
    final_path.write_bytes(b"partial")
    Path(str(final_path) + ".aria2").write_bytes(b"control")
    item = {
        "source": "pikpak",
        "filename": final_path.name,
        "final_path": str(final_path),
        "size_bytes": 64,
    }

    assert service._prepare_existing_aria2_target(item) is None
    assert final_path.read_bytes() == b"partial"
    assert "pikpak_reset_partial_bytes" not in item


def test_pikpak_prefilter_skips_complete_file_before_transfer(monkeypatch, tmp_path):
    """转存前预检：本地字节精确完整且无 .aria2 控制文件的分卷跳过转存。"""
    bind_config(monkeypatch, tmp_path)
    service = HttpDownloadService()
    complete = Path(service._download_root()) / "RJ01675713.7z.001"
    complete.parent.mkdir(parents=True, exist_ok=True)
    complete.write_bytes(b"x" * 10)

    pending, rows = service._pikpak_prefilter_completed_files(
        [
            {"id": "file-001", "name": "RJ01675713.7z.001", "size": 10},
            {"id": "file-002", "name": "RJ01675713.7z.002", "size": 20},
        ],
        conflict_policy="resume",
        share_id="share-id",
        share_url="https://mypikpak.com/s/share-id",
    )

    assert [item["id"] for item in pending] == ["file-002"]
    assert len(rows) == 1
    assert rows[0]["status"] == "completed"
    assert rows[0]["existing_file_reused"] is True
    assert rows[0]["prefiltered_complete"] is True
    assert rows[0]["file_id"] == "file-001"
    assert rows[0]["local_path"] == str(complete)
    assert rows[0]["size"] == 10


def test_pikpak_prefilter_keeps_resumable_partial(monkeypatch, tmp_path):
    """有 .aria2 控制文件的残片必须留给 aria2 续传，不能被预检吞掉或删除。"""
    bind_config(monkeypatch, tmp_path)
    service = HttpDownloadService()
    partial = Path(service._download_root()) / "RJ01675713.7z.003"
    partial.parent.mkdir(parents=True, exist_ok=True)
    partial.write_bytes(b"part")
    Path(str(partial) + ".aria2").write_bytes(b"control")

    pending, rows = service._pikpak_prefilter_completed_files(
        [{"id": "file-003", "name": "RJ01675713.7z.003", "size": 100}],
        conflict_policy="resume",
    )

    assert [item["id"] for item in pending] == ["file-003"]
    assert rows == []
    assert partial.read_bytes() == b"part"


def test_pikpak_prefilter_disabled_for_rename_policy_and_custom_naming(monkeypatch, tmp_path):
    """rename 策略与自定义重命名都会改变最终路径，预检必须保守退出。"""
    bind_config(monkeypatch, tmp_path)
    service = HttpDownloadService()
    complete = Path(service._download_root()) / "RJ01675713.7z.001"
    complete.parent.mkdir(parents=True, exist_ok=True)
    complete.write_bytes(b"x" * 10)

    files = [{"id": "file-001", "name": "RJ01675713.7z.001", "size": 10}]

    pending, rows = service._pikpak_prefilter_completed_files(files, conflict_policy="rename")
    assert [item["id"] for item in pending] == ["file-001"]
    assert rows == []

    pending, rows = service._pikpak_prefilter_completed_files(
        files,
        conflict_policy="resume",
        selected_items=[{
            "source": "pikpak",
            "file_id": "file-001",
            "custom_name": "RJ01675713",
            "custom_extract_password": "1234",
        }],
    )
    assert [item["id"] for item in pending] == ["file-001"]
    assert rows == []


@pytest.mark.asyncio
async def test_resolve_source_urls_prefilters_complete_before_transfer(monkeypatch, tmp_path):
    """端到端：本地已完整的分卷不参与转存，也不解析直链，只留在 existing_rows。"""
    bind_config(
        monkeypatch,
        tmp_path,
        pikpak_enabled=True,
        pikpak_accounts=[{
            "id": "acc-a",
            "label": "A",
            "enabled": True,
            "username": "a",
            "password": "p",
        }],
    )
    service = HttpDownloadService()
    complete = Path(service._download_root()) / "RJ01632789.7z.001"
    complete.parent.mkdir(parents=True, exist_ok=True)
    complete.write_bytes(b"y" * 10)
    calls = {"copy_ids": [], "download_ids": []}

    class Client:
        pass

    async def fake_collect(_client, raw_url):
        return (
            {"share_id": "share-id", "pass_code_token": ""},
            [
                {"id": "file-001", "name": "RJ01632789.7z.001", "size": 10},
                {"id": "file-004", "name": "RJ01632789.7z.004", "size": 20},
            ],
        )

    async def fake_copy(_client, file_ids, files, **_kwargs):
        calls["copy_ids"].extend(file_ids)
        return (
            {file_id: f"copy-{file_id}" for file_id in file_ids},
            {file_id: service._select_pikpak_account("acc-a") for file_id in file_ids},
            {},
        )

    async def fake_download_link(_client, file_id, allow_missing=False):
        calls["download_ids"].append(file_id)
        return {
            "_download_url": f"https://cdn.example.com/{file_id}",
            "name": "RJ01632789.7z.004",
            "size": 20,
        }

    monkeypatch.setattr(service, "_pikpak_client", lambda *args, **kwargs: asyncio.sleep(0, result=Client()))
    monkeypatch.setattr(service, "_close_pikpak_client", lambda _client: asyncio.sleep(0))
    monkeypatch.setattr(service, "_collect_pikpak_share_files", fake_collect)
    monkeypatch.setattr(service, "_copy_pikpak_share_files_multi", fake_copy)
    monkeypatch.setattr(service, "_pikpak_download_link", fake_download_link)

    result = await service.resolve_source_urls(
        ["https://mypikpak.com/s/share-id"],
        materialize=True,
    )

    assert calls["copy_ids"] == ["file-004"]
    assert calls["download_ids"] == ["copy-file-004"]
    assert [item["file_id"] for item in result["source_items"]] == ["file-004"]
    assert [row["file_id"] for row in result["existing_rows"]] == ["file-001"]
    assert result["existing_rows"][0]["prefiltered_complete"] is True


@pytest.mark.asyncio
async def test_resolve_source_urls_skips_transfer_when_all_complete(monkeypatch, tmp_path):
    """整份分享都已在本地完整时，连转存调用都不该发生。"""
    bind_config(
        monkeypatch,
        tmp_path,
        pikpak_enabled=True,
        pikpak_accounts=[{
            "id": "acc-a",
            "label": "A",
            "enabled": True,
            "username": "a",
            "password": "p",
        }],
    )
    service = HttpDownloadService()
    complete = Path(service._download_root()) / "RJ01632789.7z.001"
    complete.parent.mkdir(parents=True, exist_ok=True)
    complete.write_bytes(b"z" * 10)
    calls = {"copy_ids": []}

    class Client:
        pass

    async def fake_collect(_client, raw_url):
        return (
            {"share_id": "share-id", "pass_code_token": ""},
            [{"id": "file-001", "name": "RJ01632789.7z.001", "size": 10}],
        )

    async def fake_copy(_client, file_ids, files, **_kwargs):
        calls["copy_ids"].extend(file_ids)
        return ({}, {}, {})

    monkeypatch.setattr(service, "_pikpak_client", lambda *args, **kwargs: asyncio.sleep(0, result=Client()))
    monkeypatch.setattr(service, "_close_pikpak_client", lambda _client: asyncio.sleep(0))
    monkeypatch.setattr(service, "_collect_pikpak_share_files", fake_collect)
    monkeypatch.setattr(service, "_copy_pikpak_share_files_multi", fake_copy)

    result = await service.resolve_source_urls(
        ["https://mypikpak.com/s/share-id"],
        materialize=True,
    )

    assert calls["copy_ids"] == []
    assert result["source_items"] == []
    assert result["failed_items"] == []
    assert [row["file_id"] for row in result["existing_rows"]] == ["file-001"]


@pytest.mark.asyncio
async def test_copy_pikpak_share_files_isolates_unrestorable_file(monkeypatch, tmp_path):
    """整批转存被 File is not in share 拒绝时，逐文件重试并只标记真正失效的条目。"""
    bind_config(monkeypatch, tmp_path)
    service = HttpDownloadService()
    calls = []
    share_files = [
        {"id": "file-a", "name": "RJ1.7z.001", "size": 10},
        {"id": "file-b", "name": "RJ1.7z.002", "size": 10},
    ]

    class Client:
        pass

    async def fake_parent_id(_client, create=False, account=None):
        return "dest-1"

    async def fake_restore(_client, *, share_id, pass_code_token, file_ids, parent_id):
        calls.append(list(file_ids))
        if len(file_ids) > 1 or file_ids == ["file-b"]:
            raise RuntimeError("File is not in share")
        return {"file_id_map": {"file-a": "copy-a"}}

    async def fake_match(*_args, **_kwargs):
        return None

    monkeypatch.setattr(service, "_pikpak_transfer_parent_id", fake_parent_id)
    monkeypatch.setattr(service, "_restore_pikpak_share_files", fake_restore)
    monkeypatch.setattr(service, "_match_pikpak_restored_files_from_listing", fake_match)

    failures = []
    id_map = await service._copy_pikpak_share_files(
        Client(),
        ["file-a", "file-b"],
        share_files,
        share_id="share-1",
        transfer_failures=failures,
    )

    assert calls[0] == ["file-a", "file-b"]
    assert ["file-a"] in calls
    assert ["file-b"] in calls
    assert id_map.get("file-a") == "copy-a"
    assert len(failures) == 1
    assert failures[0]["file_id"] == "file-b"
    assert failures[0]["name"] == "RJ1.7z.002"
    assert "无法转存" in failures[0]["reason"]


@pytest.mark.asyncio
async def test_start_download_task_continues_after_unrestorable_share_file(monkeypatch, tmp_path):
    """分享侧已失效的单个条目不再中止整份下载：其余文件照常下载，失败项保留在明细里。"""
    bind_config(monkeypatch, tmp_path)
    service = HttpDownloadService()
    file_size = 1024

    async def fake_preview_urls(urls, target_subdir="", conflict_policy="", *, materialize_sources=False, selected_items=None):
        return {
            "items": [
                {
                    "ok": True,
                    "source": "pikpak",
                    "url": "https://dl.test/RJ1.7z.002",
                    "masked_url": "https://dl.test/RJ1.7z.002",
                    "filename": "RJ1.7z.002",
                    "relative_path": "RJ1.7z.002",
                    "final_path": str(tmp_path / "downloads" / "RJ1.7z.002"),
                    "target_dir": str(tmp_path / "downloads"),
                    "size_bytes": file_size,
                    "file_id": "file-b",
                    "download_file_id": "copy-b",
                },
                {
                    "ok": False,
                    "source": "pikpak",
                    "url": "https://mypikpak.com/s/share",
                    "masked_url": "https://mypikpak.com/s/***",
                    "reason": "RJ1.7z.001: 该文件已无法转存（PikPak 返回 File is not in share）",
                    "name": "RJ1.7z.001",
                    "filename": "RJ1.7z.001",
                    "file_id": "file-a",
                    "pikpak_transfer_failed": True,
                },
            ],
            "resolved_urls": ["https://dl.test/RJ1.7z.002"],
            "source_items": [],
            "source_modes": ["pikpak"],
        }

    async def fake_rpc(method, params):
        if method == "aria2.addUri":
            return "gid-1"
        if method == "aria2.tellStatus":
            return {
                "gid": params[0],
                "status": "complete",
                "totalLength": str(file_size),
                "completedLength": str(file_size),
                "downloadSpeed": "0",
                "errorMessage": "",
                "files": [],
            }
        if method in ("aria2.tellActive", "aria2.tellWaiting", "aria2.tellStopped"):
            return []
        if method in ("aria2.remove", "aria2.removeDownloadResult"):
            return "ok"
        raise AssertionError(f"unexpected rpc: {method}")

    monkeypatch.setattr(service, "preview_urls", fake_preview_urls)
    monkeypatch.setattr(service, "_rpc_call", fake_rpc)
    monkeypatch.setattr(service, "_remove_existing_gids_for_target", lambda _target: asyncio.sleep(0))

    task = Task(
        task_type=TaskType.HTTP_DOWNLOAD,
        source_path="mypikpak.com",
        metadata={"urls": ["https://mypikpak.com/s/share"], "selected_items": []},
    )

    result = await service.start_download_task(task)

    assert result["status"] == "partial_failed"
    assert result["partial_success"] is True
    assert [row["name"] for row in result["downloaded_files"]] == ["RJ1.7z.002"]
    assert any(
        "RJ1.7z.001" in str(row.get("reason") or row.get("failure_reason") or "")
        for row in result["failed_files"]
    )


@pytest.mark.asyncio
async def test_download_transferit_item_uses_library_download(monkeypatch, tmp_path):
    bind_config(monkeypatch, tmp_path)
    service = HttpDownloadService()
    target_dir = tmp_path / "downloads"
    target_dir.mkdir()

    class FakeTransferit:
        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return False

        def download(self, link, output_dir):
            assert link == "https://transfer.it/t/iVqeTDhlyRbA"
            assert Path(output_dir) != target_dir
            Path(output_dir, "pack.zip").write_bytes(b"ok")

    monkeypatch.setitem(__import__("sys").modules, "transferit", type("Module", (), {"Transferit": FakeTransferit}))

    row = await service._download_transferit_item({
        "original_url": "https://transfer.it/t/iVqeTDhlyRbA",
        "filename": "pack.zip",
        "target_dir": str(target_dir),
        "final_path": str(target_dir / "pack.zip"),
        "relative_path": "pack.zip",
        "masked_url": "https://transfer.it/t/iVqeTDhlyRbA",
    })

    assert row["status"] == "completed"
    assert row["size"] == 2
    assert (target_dir / "pack.zip").read_bytes() == b"ok"
    assert not (target_dir / "pack.zip.part").exists()


@pytest.mark.asyncio
async def test_download_transferit_rejects_concurrent_writes_to_same_target(monkeypatch, tmp_path):
    bind_config(monkeypatch, tmp_path)
    service = HttpDownloadService()
    started = asyncio.Event()
    release = asyncio.Event()
    calls = {"count": 0}
    item = {
        "filename": "pack.zip",
        "target_dir": str(tmp_path),
        "final_path": str(tmp_path / "pack.zip"),
    }

    async def fake_unlocked(_item, task=None, progress_callback=None):
        calls["count"] += 1
        started.set()
        await release.wait()
        return {"status": "completed"}

    monkeypatch.setattr(service, "_download_transferit_item_unlocked", fake_unlocked)
    first = asyncio.create_task(service._download_transferit_item_inner(item))
    await started.wait()

    with pytest.raises(HttpDownloadError, match="已有下载任务正在写入"):
        await service._download_transferit_item_inner(item)

    release.set()
    assert await first == {"status": "completed"}
    assert await service._download_transferit_item_inner(item) == {"status": "completed"}
    assert calls["count"] == 2


@pytest.mark.asyncio
async def test_download_transferit_fallback_does_not_publish_interrupted_file(monkeypatch, tmp_path):
    bind_config(monkeypatch, tmp_path, retry_count=1)
    service = HttpDownloadService()
    target_dir = tmp_path / "downloads"
    target_dir.mkdir()

    class FakeTransferit:
        def download(self, _link, output_dir):
            Path(output_dir, "pack.zip").write_bytes(b"partial")
            raise RuntimeError("fatal download failure")

    monkeypatch.setitem(__import__("sys").modules, "transferit", type("Module", (), {"Transferit": FakeTransferit}))

    with pytest.raises(RuntimeError, match="fatal download failure"):
        await service._download_transferit_item({
            "original_url": "https://transfer.it/t/iVqeTDhlyRbA",
            "filename": "pack.zip",
            "target_dir": str(target_dir),
            "final_path": str(target_dir / "pack.zip"),
            "relative_path": "pack.zip",
            "size_bytes": 16,
        })

    assert not (target_dir / "pack.zip").exists()
    assert not (target_dir / "pack.zip.part").exists()


@pytest.mark.asyncio
async def test_download_transferit_fallback_rejects_size_mismatch(monkeypatch, tmp_path):
    bind_config(monkeypatch, tmp_path, retry_count=1)
    service = HttpDownloadService()
    target_dir = tmp_path / "downloads"
    target_dir.mkdir()

    class FakeTransferit:
        def download(self, _link, output_dir):
            Path(output_dir, "pack.zip").write_bytes(b"short")

    monkeypatch.setitem(__import__("sys").modules, "transferit", type("Module", (), {"Transferit": FakeTransferit}))

    with pytest.raises(HttpDownloadError, match="下载不完整: 5/16 bytes"):
        await service._download_transferit_item({
            "original_url": "https://transfer.it/t/iVqeTDhlyRbA",
            "filename": "pack.zip",
            "target_dir": str(target_dir),
            "final_path": str(target_dir / "pack.zip"),
            "relative_path": "pack.zip",
            "size_bytes": 16,
        })

    assert not (target_dir / "pack.zip").exists()
    assert not (target_dir / "pack.zip.part").exists()


def test_transferit_resume_offset_restarts_oversized_part(monkeypatch, tmp_path):
    bind_config(monkeypatch, tmp_path)
    service = HttpDownloadService()
    part_path = tmp_path / "pack.zip.part"
    part_path.write_bytes(b"123456789")

    assert service._transferit_resume_offset(part_path, 8) == 0


def test_transferit_incomplete_final_is_quarantined_for_resume(monkeypatch, tmp_path):
    bind_config(monkeypatch, tmp_path)
    service = HttpDownloadService()
    final_path = tmp_path / "pack.zip"
    part_path = tmp_path / "pack.zip.part"
    final_path.write_bytes(b"partial")
    part_path.write_bytes(b"old")

    service._quarantine_incomplete_transferit_final(final_path, 16)

    assert not final_path.exists()
    assert part_path.read_bytes() == b"partial"


def test_file_processor_skips_archive_with_aria2_sidecar(tmp_path):
    archive_path = tmp_path / "pack.zip"
    sidecar_path = tmp_path / "pack.zip.aria2"
    archive_path.write_bytes(b"archive")
    sidecar_path.write_bytes(b"control")
    processor = FileProcessor()

    assert processor.is_archive(str(archive_path)) is False
    sidecar_path.unlink()
    assert processor.is_archive(str(archive_path)) is True


@pytest.mark.asyncio
async def test_download_transferit_item_retries_busy_response(monkeypatch, tmp_path):
    bind_config(monkeypatch, tmp_path)
    service = HttpDownloadService()
    target_dir = tmp_path / "downloads"
    target_dir.mkdir()
    attempts = {"count": 0}

    class FakeTransferit:
        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return False

        def download(self, link, output_dir):
            attempts["count"] += 1
            assert link == "https://transfer.it/t/iVqeTDhlyRbA"
            if attempts["count"] < 3:
                raise RuntimeError("server is busy — try again shortly")
            Path(output_dir, "real.zip").write_bytes(b"ok")
            return type("Result", (), {"paths": [str(Path(output_dir, "real.zip"))]})()

    async def fake_sleep(*_args, **_kwargs):
        return None

    monkeypatch.setitem(__import__("sys").modules, "transferit", type("Module", (), {"Transferit": FakeTransferit}))
    monkeypatch.setattr(asyncio, "sleep", fake_sleep)

    row = await service._download_transferit_item({
        "original_url": "https://transfer.it/t/iVqeTDhlyRbA",
        "filename": "fallback.zip",
        "target_dir": str(target_dir),
        "final_path": str(target_dir / "fallback.zip"),
        "relative_path": "fallback.zip",
        "masked_url": "https://transfer.it/t/iVqeTDhlyRbA",
        "metadata_fallback": True,
    })

    assert attempts["count"] == 3
    assert row["status"] == "completed"
    assert row["name"] == "real.zip"
    assert row["relative_path"] == "real.zip"


@pytest.mark.asyncio
async def test_download_transferit_item_resumes_part_file_after_disconnect(monkeypatch, tmp_path):
    bind_config(
        monkeypatch,
        tmp_path,
        retry_count=2,
        retry_wait_seconds=0,
        proxy_url="http://proxy.test:7890",
    )
    service = HttpDownloadService()
    target_dir = tmp_path / "downloads"
    target_dir.mkdir()
    captured_headers = []
    captured_proxies = []

    class FakeApi:
        def fetch_transfer(self, _xh, password=None):
            return ([{
                "h": "node-a",
                "p": "",
                "t": 0,
                "a": {"n": "pack.zip"},
                "s": 6,
                "k": [0, 0, 0, 0, 0, 0, 0, 0],
            }], "pw-token")

        def get_download_url(self, _xh, _handle, pw_token=None):
            return {"g": "https://mega.example/download", "s": 24}

    class FakeTransferit:
        def __init__(self, api=None):
            self.api = api or FakeApi()

    class FakeMegaAPI:
        def __init__(self, *args, **kwargs):
            self._http = None

        @staticmethod
        def parse_xh(_url):
            return "xh"

    class FakeTransferNode:
        def __init__(self, handle, parent, name, size, key):
            self.handle = handle
            self.parent = parent
            self.name = name
            self.size = size
            self.key = key
            self.is_file = True
            self.is_folder = False

        @classmethod
        def from_dict(cls, data):
            return cls(
                data["h"],
                data.get("p") or "",
                data.get("a", {}).get("n") or data["h"],
                data.get("s") or 0,
                data.get("k") or [0, 0, 0, 0, 0, 0],
            )

    class IdentityCipher:
        def decrypt(self, chunk):
            return chunk

    class FakeAES:
        MODE_CTR = object()

        @staticmethod
        def new(*args, **kwargs):
            return IdentityCipher()

    class FakeResponse:
        def __init__(self, status_code, headers, chunks, fail_after=False):
            self.status_code = status_code
            self.headers = headers
            self._chunks = list(chunks)
            self._fail_after = fail_after

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return False

        def raise_for_status(self):
            if self.status_code >= 400:
                raise RuntimeError(f"HTTP {self.status_code}")

        def iter_bytes(self, _size):
            for chunk in self._chunks:
                yield chunk
            if self._fail_after:
                raise RuntimeError("peer closed connection without sending complete message body")

        def close(self):
            return None

    def fake_stream(method, url, **kwargs):
        assert method == "GET"
        assert url == "https://mega.example/download"
        headers = kwargs.get("headers") or {}
        captured_headers.append(headers)
        captured_proxies.append(kwargs.get("proxy"))
        if len(captured_headers) == 1:
            return FakeResponse(200, {"content-length": "24"}, [b"abcdefghijklmnop"], fail_after=True)
        return FakeResponse(206, {"content-range": "bytes 16-23/24", "content-length": "8"}, [b"qrstuvwx"])

    async def fake_sleep(*_args, **_kwargs):
        return None

    transferit_module = types.ModuleType("transferit")
    transferit_module.Transferit = FakeTransferit
    transferit_module.MegaAPI = FakeMegaAPI
    monkeypatch.setitem(sys.modules, "transferit", transferit_module)

    transferit_crypto_module = types.ModuleType("transferit._crypto")
    transferit_crypto_module.a32_to_bytes = lambda _value: b"\x00" * 8
    transferit_crypto_module.attr_key = lambda _value: b"\x00" * 16
    monkeypatch.setitem(sys.modules, "transferit._crypto", transferit_crypto_module)

    transferit_download_module = types.ModuleType("transferit._download")
    transferit_download_module.compute_folder_paths = lambda *_args: {}
    monkeypatch.setitem(sys.modules, "transferit._download", transferit_download_module)

    transferit_models_module = types.ModuleType("transferit._models")
    transferit_models_module.TransferNode = FakeTransferNode
    monkeypatch.setitem(sys.modules, "transferit._models", transferit_models_module)

    cryptodome_cipher_module = types.ModuleType("Cryptodome.Cipher")
    cryptodome_cipher_module.AES = FakeAES
    monkeypatch.setitem(sys.modules, "Cryptodome.Cipher", cryptodome_cipher_module)

    cryptodome_util_counter_module = types.ModuleType("Cryptodome.Util.Counter")
    cryptodome_util_counter_module.new = lambda *args, **kwargs: {}
    monkeypatch.setitem(sys.modules, "Cryptodome.Util.Counter", cryptodome_util_counter_module)

    cryptodome_util_module = types.ModuleType("Cryptodome.Util")
    cryptodome_util_module.Counter = cryptodome_util_counter_module
    monkeypatch.setitem(sys.modules, "Cryptodome.Util", cryptodome_util_module)

    monkeypatch.setattr(service, "_transferit_api_client", lambda: FakeTransferit())
    monkeypatch.setattr("app.core.http_download_service.httpx.stream", fake_stream)
    monkeypatch.setattr(asyncio, "sleep", fake_sleep)

    row = await service._download_transferit_item({
        "original_url": "https://transfer.it/t/iVqeTDhlyRbA",
        "filename": "pack.zip",
        "target_dir": str(target_dir),
        "final_path": str(target_dir / "pack.zip"),
        "relative_path": "pack.zip",
        "size_bytes": 24,
    })

    assert captured_headers[0] == {}
    assert captured_headers[1]["Range"] == "bytes=16-"
    assert captured_proxies == ["http://proxy.test:7890", None]
    assert (target_dir / "pack.zip").read_bytes() == b"abcdefghijklmnopqrstuvwx"
    assert not (target_dir / "pack.zip.part").exists()
    assert row["status"] == "completed"
    assert row["downloaded"] == 24


@pytest.mark.asyncio
async def test_download_transferit_item_preserves_last_retry_error(monkeypatch, tmp_path):
    bind_config(monkeypatch, tmp_path, retry_count=2, retry_wait_seconds=0)
    service = HttpDownloadService()

    class FakeTransferit:
        def download(self, _link, _output_dir):
            raise RuntimeError("server is busy: upstream disconnected")

    async def fake_sleep(*_args, **_kwargs):
        return None

    monkeypatch.setitem(
        sys.modules,
        "transferit",
        type("Module", (), {"Transferit": FakeTransferit}),
    )
    monkeypatch.setattr(asyncio, "sleep", fake_sleep)

    with pytest.raises(HttpDownloadError, match="重试 2 次仍失败: server is busy: upstream disconnected"):
        await service._download_transferit_item({
            "original_url": "https://transfer.it/t/iVqeTDhlyRbA",
            "filename": "pack.zip",
            "target_dir": str(tmp_path),
            "final_path": str(tmp_path / "pack.zip"),
            "relative_path": "pack.zip",
        })


class _QuotaFakeApi:
    """Transfer.it API 桩：单个文件、24 字节，供 509 配额限流用例复用。"""

    def fetch_transfer(self, _xh, password=None):
        return ([{
            "h": "node-a",
            "p": "",
            "t": 0,
            "a": {"n": "pack.zip"},
            "s": 24,
            "k": [0, 0, 0, 0, 0, 0, 0, 0],
        }], "pw-token")

    def get_download_url(self, _xh, _handle, pw_token=None):
        return {"g": "https://mega.example/download", "s": 24}


class _QuotaFakeNode:
    def __init__(self, handle, parent, name, size, key):
        self.handle = handle
        self.parent = parent
        self.name = name
        self.size = size
        self.key = key
        self.is_file = True
        self.is_folder = False

    @classmethod
    def from_dict(cls, data):
        return cls(
            data["h"],
            data.get("p") or "",
            data.get("a", {}).get("n") or data["h"],
            data.get("s") or 0,
            data.get("k") or [0, 0, 0, 0, 0, 0],
        )


class _QuotaFakeTransferit:
    def __init__(self, api=None):
        self.api = api or _QuotaFakeApi()


class _QuotaIdentityCipher:
    def decrypt(self, chunk):
        return chunk


class _QuotaFakeAES:
    MODE_CTR = object()

    @staticmethod
    def new(*args, **kwargs):
        return _QuotaIdentityCipher()


class _QuotaFakeResponse:
    def __init__(self, status_code, headers=None, chunks=()):
        self.status_code = status_code
        self.headers = headers or {}
        self._chunks = list(chunks)

    def __enter__(self):
        return self

    def __exit__(self, *_args):
        return False

    def raise_for_status(self):
        if self.status_code >= 400:
            raise RuntimeError(f"HTTP {self.status_code}")

    def iter_bytes(self, _size):
        for chunk in self._chunks:
            yield chunk

    def close(self):
        return None


def _install_transferit_api_fakes(monkeypatch, service, responses, on_sleep=None):
    """装好 Transfer.it API 下载路径所需的假模块。

    ``responses`` 按调用顺序消费；用尽后重复最后一个。
    返回 ``{"proxies": [...], "headers": [...], "sleeps": [...]}``，
    其中 ``sleeps`` 记录所有 ``asyncio.sleep`` 的秒数（长退避会被切成 30s 片）。

    ``on_sleep(sleep_count, record)`` 可选：每次 ``asyncio.sleep`` 被调用时触发，
    用于模拟「用户在长退避期间改了代理配置」这类运行态变化。
    """
    state = {"index": 0}
    record = {"proxies": [], "headers": [], "sleeps": []}

    def fake_stream(method, url, **kwargs):
        assert method == "GET"
        assert url == "https://mega.example/download"
        record["proxies"].append(kwargs.get("proxy"))
        record["headers"].append(kwargs.get("headers") or {})
        index = min(state["index"], len(responses) - 1)
        state["index"] += 1
        return responses[index]

    async def fake_sleep(seconds, *_args, **_kwargs):
        record["sleeps"].append(float(seconds))
        if on_sleep is not None:
            on_sleep(len(record["sleeps"]), record)
        return None

    transferit_module = types.ModuleType("transferit")
    transferit_module.Transferit = _QuotaFakeTransferit
    transferit_module.MegaAPI = type("MegaAPI", (), {"parse_xh": staticmethod(lambda _url: "xh")})
    monkeypatch.setitem(sys.modules, "transferit", transferit_module)

    crypto_module = types.ModuleType("transferit._crypto")
    crypto_module.a32_to_bytes = lambda _value: b"\x00" * 8
    crypto_module.attr_key = lambda _value: b"\x00" * 16
    monkeypatch.setitem(sys.modules, "transferit._crypto", crypto_module)

    download_module = types.ModuleType("transferit._download")
    download_module.compute_folder_paths = lambda *_args: {}
    monkeypatch.setitem(sys.modules, "transferit._download", download_module)

    models_module = types.ModuleType("transferit._models")
    models_module.TransferNode = _QuotaFakeNode
    monkeypatch.setitem(sys.modules, "transferit._models", models_module)

    cipher_module = types.ModuleType("Cryptodome.Cipher")
    cipher_module.AES = _QuotaFakeAES
    monkeypatch.setitem(sys.modules, "Cryptodome.Cipher", cipher_module)

    counter_module = types.ModuleType("Cryptodome.Util.Counter")
    counter_module.new = lambda *args, **kwargs: {}
    monkeypatch.setitem(sys.modules, "Cryptodome.Util.Counter", counter_module)

    util_module = types.ModuleType("Cryptodome.Util")
    util_module.Counter = counter_module
    monkeypatch.setitem(sys.modules, "Cryptodome.Util", util_module)

    monkeypatch.setattr(service, "_transferit_api_client", lambda: _QuotaFakeTransferit())
    monkeypatch.setattr("app.core.http_download_service.httpx.stream", fake_stream)
    monkeypatch.setattr(asyncio, "sleep", fake_sleep)
    return record


def test_is_transferit_bandwidth_quota_error_requires_real_509():
    """``\\b509\\b`` 词边界：只有真正的 509 才算配额限流，避免误判白等几分钟。"""
    service = HttpDownloadService()

    assert service._is_transferit_bandwidth_quota_error(RuntimeError("HTTP 509")) is True
    assert service._is_transferit_bandwidth_quota_error(
        RuntimeError("509 Bandwidth Limit Exceeded")
    ) is True
    assert service._is_transferit_bandwidth_quota_error(
        RuntimeError("MEGA 带宽配额已用尽")
    ) is True

    # 数字粘连 / 文件名里的 509 不是词边界，不能当限流。
    assert service._is_transferit_bandwidth_quota_error(RuntimeError("HTTP 1509")) is False
    assert service._is_transferit_bandwidth_quota_error(RuntimeError("pack509.zip 404")) is False
    assert service._is_transferit_bandwidth_quota_error(RuntimeError("HTTP 503")) is False


@pytest.mark.asyncio
async def test_transferit_509_uses_minute_level_backoff_and_actionable_error(monkeypatch, tmp_path):
    """509 必须走分钟级退避 + 可操作的配额提示，每次尝试都重读当前代理配置。

    反向对照见 ``test_transferit_non_quota_transient_error_keeps_short_backoff``：
    普通瞬时错误仍是 1.5s 递增短退避 + 通用文案，两条路径必须可区分。
    """
    bind_config(
        monkeypatch,
        tmp_path,
        retry_count=3,
        retry_wait_seconds=0,
        proxy_url="http://proxy.test:7890",
    )
    service = HttpDownloadService()
    target_dir = tmp_path / "downloads"
    target_dir.mkdir()

    record = _install_transferit_api_fakes(
        monkeypatch,
        service,
        [_QuotaFakeResponse(509)],
    )

    with pytest.raises(HttpDownloadError) as excinfo:
        await service._download_transferit_item({
            "original_url": "https://transfer.it/t/iVqeTDhlyRbA",
            "filename": "pack.zip",
            "target_dir": str(target_dir),
            "final_path": str(target_dir / "pack.zip"),
            "relative_path": "pack.zip",
            "size_bytes": 24,
        })

    message = str(excinfo.value)
    # 关键：给的是能据此操作的解释，而不是丢一句 "HTTP 509"。
    assert "带宽配额已用尽" in message
    assert "509" in message
    assert "代理" in message
    assert "重试 3 次仍失败" not in message

    # 退避总量 = 60 + 180，且被切成 30s 片（便于期间响应取消 / 暂停）。
    # 第三次是最后一次尝试，必须直接抛错而不是再白睡 60s。
    assert record["sleeps"] == [30.0] * 8
    assert sum(record["sleeps"]) == 240.0

    # 每次尝试都用当前配置的代理；不再在代理↔直连间无意义地交替（直连会回到被限流出口）。
    assert record["proxies"] == ["http://proxy.test:7890"] * 3


@pytest.mark.asyncio
async def test_transferit_509_on_last_attempt_does_not_waste_a_quota_sleep(monkeypatch, tmp_path):
    """509 落在最后一次尝试时不许再睡一轮长退避（那是白等）。"""
    bind_config(monkeypatch, tmp_path, retry_count=1, retry_wait_seconds=0)
    service = HttpDownloadService()
    target_dir = tmp_path / "downloads"
    target_dir.mkdir()

    record = _install_transferit_api_fakes(monkeypatch, service, [_QuotaFakeResponse(509)])

    with pytest.raises(HttpDownloadError) as excinfo:
        await service._download_transferit_item({
            "original_url": "https://transfer.it/t/iVqeTDhlyRbA",
            "filename": "pack.zip",
            "target_dir": str(target_dir),
            "final_path": str(target_dir / "pack.zip"),
            "relative_path": "pack.zip",
            "size_bytes": 24,
        })

    assert "带宽配额已用尽" in str(excinfo.value)
    assert record["sleeps"] == []


@pytest.mark.asyncio
async def test_transferit_509_retry_recovers_into_completed_download(monkeypatch, tmp_path):
    """配额窗口内长退避后恢复时要正常完成，不能被限流分支误判成失败。"""
    bind_config(monkeypatch, tmp_path, retry_count=3, retry_wait_seconds=0)
    service = HttpDownloadService()
    target_dir = tmp_path / "downloads"
    target_dir.mkdir()

    record = _install_transferit_api_fakes(
        monkeypatch,
        service,
        [
            _QuotaFakeResponse(509),
            _QuotaFakeResponse(509),
            _QuotaFakeResponse(200, {"content-length": "24"}, [b"abcdefghijklmnopqrstuvwx"]),
        ],
    )

    row = await service._download_transferit_item({
        "original_url": "https://transfer.it/t/iVqeTDhlyRbA",
        "filename": "pack.zip",
        "target_dir": str(target_dir),
        "final_path": str(target_dir / "pack.zip"),
        "relative_path": "pack.zip",
        "size_bytes": 24,
    })

    assert row["status"] == "completed"
    assert row["downloaded"] == 24
    assert (target_dir / "pack.zip").read_bytes() == b"abcdefghijklmnopqrstuvwx"
    assert sum(record["sleeps"]) == 240.0


@pytest.mark.asyncio
async def test_transferit_509_retry_picks_up_proxy_changed_during_backoff(monkeypatch, tmp_path):
    """用户在 509 长退避期间换代理节点，下一次重试必须立即用新节点。

    回归场景：任务启动时读到的代理快照会在整个退避重试周期里被复用，用户在设置页
    换节点后当前任务无感知，于是「换多个节点也不行」。修复后每次尝试都重读配置。
    """
    cfg = bind_config(
        monkeypatch,
        tmp_path,
        retry_count=3,
        retry_wait_seconds=0,
        proxy_url="http://old-node.test:7890",
    )
    service = HttpDownloadService()
    target_dir = tmp_path / "downloads"
    target_dir.mkdir()

    switched = {"done": False}

    def on_sleep(sleep_count, _record):
        # 第一次 509 后的第一段退避里，用户换到新出口节点。
        if sleep_count == 1 and not switched["done"]:
            cfg.http_downloader.proxy_url = "http://new-node.test:7891"
            switched["done"] = True

    record = _install_transferit_api_fakes(
        monkeypatch,
        service,
        [
            _QuotaFakeResponse(509),
            _QuotaFakeResponse(509),
            _QuotaFakeResponse(200, {"content-length": "24"}, [b"abcdefghijklmnopqrstuvwx"]),
        ],
        on_sleep=on_sleep,
    )

    row = await service._download_transferit_item({
        "original_url": "https://transfer.it/t/iVqeTDhlyRbA",
        "filename": "pack.zip",
        "target_dir": str(target_dir),
        "final_path": str(target_dir / "pack.zip"),
        "relative_path": "pack.zip",
        "size_bytes": 24,
    })

    assert switched["done"] is True
    assert row["status"] == "completed"
    # 第一次用旧节点；退避期间换节点后，第二、三次都用新节点。
    assert record["proxies"] == [
        "http://old-node.test:7890",
        "http://new-node.test:7891",
        "http://new-node.test:7891",
    ]


@pytest.mark.asyncio
async def test_transferit_non_quota_transient_error_keeps_short_backoff(monkeypatch, tmp_path):
    """非 509 的瞬时错误必须保持短退避和通用文案（反证 509 分支是专用的）。"""
    bind_config(monkeypatch, tmp_path, retry_count=3, retry_wait_seconds=1)
    service = HttpDownloadService()
    target_dir = tmp_path / "downloads"
    target_dir.mkdir()

    record = _install_transferit_api_fakes(
        monkeypatch,
        service,
        [_QuotaFakeResponse(503)],
    )

    with pytest.raises(HttpDownloadError) as excinfo:
        await service._download_transferit_item({
            "original_url": "https://transfer.it/t/iVqeTDhlyRbA",
            "filename": "pack.zip",
            "target_dir": str(target_dir),
            "final_path": str(target_dir / "pack.zip"),
            "relative_path": "pack.zip",
            "size_bytes": 24,
        })

    message = str(excinfo.value)
    assert "重试 3 次仍失败" in message
    assert "带宽配额" not in message
    # 短退避：沿用配置的 retry_wait_seconds（此处 1s），不是 30s 长退避片。
    assert record["sleeps"] == [1.0, 1.0]
    assert 30.0 not in record["sleeps"]


@pytest.mark.asyncio
async def test_cleanup_completed_pikpak_transfer_items_deletes_failed_materialized_rows(monkeypatch, tmp_path):
    bind_config(
        monkeypatch,
        tmp_path,
        pikpak_enabled=True,
        pikpak_accounts=[
            {"id": "acc-a", "label": "A", "enabled": True, "username": "a", "password": "p"},
            {"id": "acc-b", "label": "B", "enabled": True, "username": "b", "password": "p"},
        ],
    )
    service = HttpDownloadService()
    calls = []

    async def fake_delete(ids, *, permanent=False, account_id=""):
        calls.append((account_id, list(ids), permanent))
        return {
            "success": True,
            "deleted_count": len(ids),
            "requested_count": len(ids),
            "permanent": permanent,
            "account_id": account_id,
        }

    monkeypatch.setattr(service, "delete_pikpak_transfer_items", fake_delete)

    result = await service.cleanup_completed_pikpak_transfer_items([
        {
            "source": "pikpak",
            "status": "completed",
            "download_file_id": "copied-a",
            "pikpak_materialized": True,
            "pikpak_account_id": "acc-a",
        },
        {
            "source": "pikpak",
            "status": "failed",
            "pikpak_cleanup_file_id": "failed-copy",
            "pikpak_account_id": "acc-a",
        },
        {
            "source": "pikpak",
            "status": "completed",
            "pikpak_cleanup_file_id": "copied-b",
            "pikpak_account_id": "acc-b",
        },
        {
            "source": "http",
            "status": "completed",
            "pikpak_cleanup_file_id": "not-pikpak",
            "pikpak_account_id": "acc-a",
        },
    ])

    assert result["success"] is True
    assert result["requested_count"] == 3
    assert result["deleted_count"] == 3
    assert calls == [
        ("acc-a", ["copied-a", "failed-copy"], True),
        ("acc-b", ["copied-b"], True),
    ]


@pytest.mark.asyncio
async def test_remove_existing_gids_for_target_removes_active_and_stopped(monkeypatch, tmp_path):
    service = HttpDownloadService()
    target = str(tmp_path / "pack.7z.001")
    calls = []

    async def fake_rpc(method, params):
        calls.append((method, params))
        if method == "aria2.tellActive":
            return [{"gid": "active-gid", "status": "active", "files": [{"path": target}]}]
        if method == "aria2.tellWaiting":
            return []
        if method == "aria2.tellStopped":
            return [{"gid": "stopped-gid", "status": "error", "files": [{"path": target}]}]
        return "OK"

    monkeypatch.setattr(service, "_rpc_call", fake_rpc)

    await service._remove_existing_gids_for_target(target)

    assert ("aria2.remove", ["active-gid"]) in calls
    assert ("aria2.removeDownloadResult", ["stopped-gid"]) in calls


@pytest.mark.asyncio
async def test_poll_task_fails_stalled_pikpak_download(monkeypatch):
    service = HttpDownloadService()
    service._PIKPAK_STALL_TIMEOUT_SECONDS = 10
    service._aria2_progress_state["gid-1"] = (0, 1.0)
    calls = []

    async def fake_rpc(method, params):
        calls.append((method, params))
        if method == "aria2.tellStatus":
            return {
                "gid": "gid-1",
                "status": "active",
                "totalLength": "1024",
                "completedLength": "0",
                "downloadSpeed": "0",
                "files": [],
            }
        return "OK"

    monkeypatch.setattr(service, "_rpc_call", fake_rpc)
    monkeypatch.setattr("app.core.http_download_service.time.monotonic", lambda: 20.0)

    rows, _runtime, done, failed_count = await service._poll_task(
        ["gid-1"],
        [{"gid": "gid-1", "source": "pikpak", "name": "pack.7z.001", "status": "pending"}],
    )

    assert done is True
    assert failed_count == 1
    assert rows[0]["status"] == "failed"
    assert "重新转存" in rows[0]["failure_reason"]
    assert ("aria2.remove", ["gid-1"]) in calls


@pytest.mark.asyncio
async def test_pikpak_link_refresh_resubmits_failed_url_row(monkeypatch, tmp_path):
    bind_config(monkeypatch, tmp_path)
    service = HttpDownloadService()
    local_path = str(tmp_path / "pack.7z.001")
    calls = []

    async def fake_rpc(method, params):
        calls.append((method, params))
        if method == "aria2.addUri":
            return "gid-new"
        return "OK"

    async def fake_resolve(file_id, account_id):
        assert file_id == "fid-1"
        assert account_id == "acc-1"
        return "https://dl.example/refreshed-url"

    monkeypatch.setattr(service, "_rpc_call", fake_rpc)
    monkeypatch.setattr(service, "_resolve_pikpak_download_url_for_refresh", fake_resolve)

    row = {
        "gid": "gid-old",
        "source": "pikpak",
        "name": "pack.7z.001",
        "status": "failed",
        "failure_reason": "No URI available.",
        "local_path": local_path,
        "download_file_id": "fid-1",
        "pikpak_account_id": "acc-1",
        "size": 2048,
        "total": 2048,
        "downloaded": 1024,
    }
    gids = ["gid-old"]

    refreshed = await service._refresh_pikpak_failed_download_rows([row], gids)

    assert refreshed == 1
    assert row["status"] == "downloading"
    assert row["gid"] == "gid-new"
    assert gids == ["gid-new"]
    assert row["pikpak_link_refresh_count"] == 1
    assert "直链已自动刷新" in row["pikpak_link_refresh_note"]
    assert ("aria2.remove", ["gid-old"]) in calls
    add_uri_calls = [call for call in calls if call[0] == "aria2.addUri"]
    assert len(add_uri_calls) == 1
    assert add_uri_calls[0][1][0] == ["https://dl.example/refreshed-url"]
    assert add_uri_calls[0][1][1]["continue"] == "true"
    assert add_uri_calls[0][1][1]["out"] == "pack.7z.001"


@pytest.mark.asyncio
async def test_pikpak_link_refresh_stops_at_limit(monkeypatch, tmp_path):
    bind_config(monkeypatch, tmp_path)
    service = HttpDownloadService()
    local_path = str(tmp_path / "pack.7z.002")
    service._pikpak_link_refresh_state[local_path] = (3, 0.0)
    resolved = []

    async def fake_resolve(file_id, account_id):
        resolved.append(file_id)
        return "https://dl.example/should-not-resolve"

    monkeypatch.setattr(service, "_resolve_pikpak_download_url_for_refresh", fake_resolve)

    row = {
        "gid": "gid-old",
        "source": "pikpak",
        "name": "pack.7z.002",
        "status": "failed",
        "failure_reason": "No URI available.",
        "local_path": local_path,
        "download_file_id": "fid-2",
    }

    refreshed = await service._refresh_pikpak_failed_download_rows([row], ["gid-old"])

    assert refreshed == 0
    assert resolved == []
    assert row["status"] == "failed"
    assert row["gid"] == "gid-old"
    assert "已达上限" in row["failure_reason"]


@pytest.mark.asyncio
async def test_pikpak_link_refresh_respects_min_interval(monkeypatch, tmp_path):
    bind_config(monkeypatch, tmp_path)
    service = HttpDownloadService()
    local_path = str(tmp_path / "pack.7z.003")
    service._pikpak_link_refresh_state[local_path] = (1, 100.0)
    monkeypatch.setattr("app.core.http_download_service.time.monotonic", lambda: 120.0)
    resolved = []

    async def fake_resolve(file_id, account_id):
        resolved.append(file_id)
        return "https://dl.example/should-not-resolve"

    monkeypatch.setattr(service, "_resolve_pikpak_download_url_for_refresh", fake_resolve)

    row = {
        "gid": "gid-old",
        "source": "pikpak",
        "name": "pack.7z.003",
        "status": "failed",
        "failure_reason": "SSL handshake failure",
        "local_path": local_path,
        "download_file_id": "fid-3",
    }

    refreshed = await service._refresh_pikpak_failed_download_rows([row], ["gid-old"])

    assert refreshed == 0
    assert resolved == []
    assert row["status"] == "failed"


@pytest.mark.asyncio
async def test_poll_task_refreshes_pikpak_url_failure_in_place(monkeypatch, tmp_path):
    bind_config(monkeypatch, tmp_path)
    service = HttpDownloadService()
    local_path = str(tmp_path / "pack.7z.001")
    calls = []

    async def fake_rpc(method, params):
        calls.append((method, params))
        if method == "aria2.tellStatus":
            return {
                "gid": "gid-old",
                "status": "error",
                "totalLength": "2048",
                "completedLength": "1024",
                "downloadSpeed": "0",
                "files": [],
                "errorMessage": "No URI available.",
            }
        if method == "aria2.addUri":
            return "gid-new"
        return "OK"

    async def fake_resolve(file_id, account_id):
        return "https://dl.example/refreshed-url"

    monkeypatch.setattr(service, "_rpc_call", fake_rpc)
    monkeypatch.setattr(service, "_resolve_pikpak_download_url_for_refresh", fake_resolve)

    row = {
        "gid": "gid-old",
        "source": "pikpak",
        "name": "pack.7z.001",
        "status": "downloading",
        "downloaded": 1024,
        "total": 2048,
        "size": 2048,
        "local_path": local_path,
        "download_file_id": "fid-1",
        "pikpak_account_id": "acc-1",
    }
    gids = ["gid-old"]

    rows, runtime, done, failed = await service._poll_task(gids, [row])

    assert done is False
    assert failed == 0
    assert rows[0]["status"] == "downloading"
    assert rows[0]["gid"] == "gid-new"
    assert gids == ["gid-new"]
    assert ("aria2.remove", ["gid-old"]) in calls
    assert any(call[0] == "aria2.addUri" for call in calls)
    assert runtime["active_file_count"] == 1


# ---------------------------------------------------------------------------
# 问题 1：Transfer.it 提取码支持
# ---------------------------------------------------------------------------

def _transferit_error(code, message=None):
    """构造一个模拟 transferit-py ``MegaAPIError`` 的轻量异常。"""
    exc = HttpDownloadError(message or "mega api error")
    exc.code = code
    exc.name = "EKEY" if code == -14 else ""
    return exc


def test_transferit_password_state_missing_when_no_password_supplied():
    service = HttpDownloadService()
    exc = _transferit_error(-14, "this transfer is password-protected — pass a password")
    assert service._transferit_password_state(exc, password_supplied=False) == "missing"


def test_transferit_password_state_wrong_when_password_supplied():
    service = HttpDownloadService()
    exc = _transferit_error(-14, "wrong transfer password")
    assert service._transferit_password_state(exc, password_supplied=True) == "wrong"


def test_transferit_password_state_ignores_unrelated_errors():
    service = HttpDownloadService()
    exc = _transferit_error(-3, "server is busy — try again shortly")
    assert service._transferit_password_state(exc, password_supplied=False) == ""


def test_transferit_password_reads_pwd_query_param():
    """前端把 3 位提取码 AOA 归一化进 ``?pwd=AOA``，后端必须能取到。"""
    service = HttpDownloadService()
    assert service._transferit_password("https://transfer.it/t/k7C4An4zWRST?pwd=AOA") == "AOA"
    assert service._transferit_password("https://transfer.it/t/k7C4An4zWRST?password=AOA") == "AOA"
    assert service._transferit_password("https://transfer.it/t/k7C4An4zWRST") == ""


@pytest.mark.asyncio
async def test_transferit_preview_marks_missing_password_row(monkeypatch, tmp_path):
    """缺提取码时，resolve_source_urls 必须产出带 requires_pass_code 的失败行，
    而不是把裸的 MegaAPIError 文本抛给前端。"""
    bind_config(monkeypatch, tmp_path)
    service = HttpDownloadService()

    async def fake_collect(raw_url):
        raise HttpDownloadError("Transfer.it 分享需要提取码")

    monkeypatch.setattr(service, "_collect_transferit_files", fake_collect)
    # 让异常被识别为密码类
    orig_state = service._transferit_password_state
    monkeypatch.setattr(
        service,
        "_transferit_password_state",
        lambda exc, password_supplied=False: orig_state(exc, password_supplied=password_supplied) or "missing",
    )

    result = await service.resolve_source_urls(["https://transfer.it/t/k7C4An4zWRST"], materialize=False)

    failed = result.get("failed_items") or []
    assert len(failed) == 1
    assert failed[0]["source"] == "transferit"
    assert failed[0]["requires_pass_code"] is True
    assert failed[0]["pass_code_invalid"] is False


@pytest.mark.asyncio
@pytest.mark.parametrize("http_error", [False, True])
async def test_gofile_wrong_token_refreshes_guest_and_download_cookie(monkeypatch, tmp_path, http_error):
    bind_config(monkeypatch, tmp_path)
    service = HttpDownloadService()
    calls = []
    accounts = 0

    async def fetch(url, *, method="GET", headers=None):
        nonlocal accounts
        calls.append((url, headers))
        if url.endswith("/accounts"):
            accounts += 1
            return {"status": "ok", "data": {"token": "expired" if accounts == 1 else "fresh"}}
        if headers["Authorization"] == "Bearer expired":
            if http_error:
                raise HttpDownloadError("HTTP 401", api_status="error-wrongToken")
            return {"status": "error-wrongToken"}
        assert headers["Authorization"] == "Bearer fresh"
        assert headers["X-Website-Token"] == service._gofile_website_token("fresh")
        return {"status": "ok", "data": {
            "id": "file", "type": "file", "name": "voice.zip", "size": 12,
            "link": "https://store1.gofile.io/download/direct/voice.zip",
        }}

    monkeypatch.setattr(service, "_fetch_gofile_json", fetch)
    result = await service._collect_gofile_files("https://gofile.io/d/content-id")
    assert len(calls) == 4
    assert result["files"][0]["aria2_header"] == ["Cookie: accountToken=fresh"]


@pytest.mark.asyncio
@pytest.mark.parametrize("configured", [False, True])
async def test_gofile_wrong_token_stops_without_unbounded_retry(monkeypatch, tmp_path, configured):
    bind_config(monkeypatch, tmp_path, gofile_token="fixed" if configured else "")
    service = HttpDownloadService()
    calls = []

    async def fetch(url, *, method="GET", headers=None):
        calls.append(url)
        if url.endswith("/accounts"):
            return {"status": "ok", "data": {"token": "rejected"}}
        raise HttpDownloadError("HTTP 401", api_status="error-wrongToken")

    monkeypatch.setattr(service, "_fetch_gofile_json", fetch)
    with pytest.raises(HttpDownloadError, match="error-wrongToken" if configured else "新建的访客 token"):
        await service._collect_gofile_files("https://gofile.io/d/content-id")
    assert len(calls) == (1 if configured else 4)


def test_filename_with_extract_password_is_idempotent():
    """重试行主体已带密码标记时不能再套一次模板（RJ…(10221)(10221)）。"""
    service = HttpDownloadService()
    assert service._filename_with_extract_password("RJ01607138", "10221", ".z1p") == "RJ01607138(10221).z1p"
    assert service._filename_with_extract_password("RJ01607138(10221)", "10221", ".z1p") == "RJ01607138(10221).z1p"
    assert service._filename_with_extract_password("RJ01607138（10221）", "10221", ".z1p") == "RJ01607138（10221）.z1p"


def test_apply_custom_download_name_does_not_double_append_password():
    service = HttpDownloadService()
    item = {
        "name": "RJ01607138(10221).z1p",
        "relative_path": "RJ01607138(10221).z1p",
        "custom_name": "RJ01607138(10221)",
        "custom_extract_password": "10221",
    }
    target = service._apply_custom_download_name_to_item(item)
    assert target["filename"] == "RJ01607138(10221).z1p"
