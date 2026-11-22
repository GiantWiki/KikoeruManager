from types import SimpleNamespace

import pytest
import yaml

from app.core import library_manager as library_manager_module
from app.core.linked_subtitle_import_service import LinkedSubtitleImportService
from app.core.rj_subtitle_service import RJSubtitleService
from app.config import settings as settings_module


@pytest.mark.asyncio
async def test_process_folder_with_local_library_id_keeps_local_processing(monkeypatch, tmp_path):
    folder = tmp_path / "RJ01529215"
    folder.mkdir()
    manager = SimpleNamespace(
        get_library_definition=lambda _library_id: SimpleNamespace(type="local"),
    )
    monkeypatch.setattr(library_manager_module, "get_library_manager", lambda: manager)

    service = RJSubtitleService()

    async def fail_remote_processing(**_kwargs):
        raise AssertionError("本地库存不应进入远程字幕处理")

    monkeypatch.setattr(service, "process_remote_folder", fail_remote_processing)
    monkeypatch.setattr(service, "_collect_audio_files", lambda _folder: [])

    with pytest.raises(ValueError, match="RJ 文件夹中没有找到音频文件"):
        await service.process_folder(str(folder), library_id="local-library")


@pytest.mark.asyncio
async def test_process_folder_with_synology_library_id_keeps_remote_processing(monkeypatch):
    manager = SimpleNamespace(
        get_library_definition=lambda _library_id: SimpleNamespace(type="synology_filestation"),
    )
    monkeypatch.setattr(library_manager_module, "get_library_manager", lambda: manager)

    service = RJSubtitleService()
    calls = []

    async def fake_remote_processing(**kwargs):
        calls.append(kwargs)
        return {"success": True, "rjcode": "RJ01529215"}

    monkeypatch.setattr(service, "process_remote_folder", fake_remote_processing)

    result = await service.process_folder(
        "/remote/RJ01529215",
        library_id="synology-library",
        overwrite=True,
    )

    assert result == {"success": True, "rjcode": "RJ01529215"}
    assert calls[0]["library_id"] == "synology-library"
    assert calls[0]["folder_path"] == "/remote/RJ01529215"
    assert calls[0]["overwrite"] is True


def test_runtime_subtitle_filter_keeps_normal_audio_tracks_and_excludes_explicit_variants():
    with open("../data/config/config.yaml", "r", encoding="utf-8") as config_file:
        config = yaml.safe_load(config_file)

    rules = config["rj_subtitle"]["subtitle_filter_rules"]
    service = RJSubtitleService()
    subtitles = [
        {"name": "第10章 【母乳喷射 站立后入 音轨】.wav.vtt"},
        {"name": "Track01_无效果音 【WAV】.wav.vtt"},
        {"name": "第10章 【母乳喷射 站立后入 音轨】.mp3.vtt"},
    ]

    filtered = service._apply_subtitle_filter_rules(subtitles, rules)

    assert [item["name"] for item in filtered] == [
        "第10章 【母乳喷射 站立后入 音轨】.wav.vtt",
    ]


@pytest.mark.asyncio
async def test_process_local_folder_reports_all_candidates_filtered_without_downloading(monkeypatch, tmp_path):
    folder = tmp_path / "RJ01529215"
    folder.mkdir()
    (folder / "track01.wav").write_bytes(b"audio")
    config = SimpleNamespace(
        storage=SimpleNamespace(temp_path=str(tmp_path / "temp")),
        rj_subtitle=SimpleNamespace(
            overwrite_existing=False,
            enable_metadata_match=True,
            naming_strategy="audio",
            use_filter_rules=True,
        ),
    )
    monkeypatch.setattr(settings_module, "get_config", lambda: config)

    service = RJSubtitleService()

    async def fake_source(*_args, **_kwargs):
        return ({
            "rjcode": "RJ01554928",
            "lang": "CHI_HANS",
            "title": "测试字幕来源",
            "subtitle_files": [{
                "name": "track01.wav.vtt",
                "relative_path": "track01.wav.vtt",
                "media_download_url": "https://example.invalid/track01.vtt",
            }],
        }, [])

    async def fail_download(*_args, **_kwargs):
        raise AssertionError("全部候选被过滤后不应调用下载接口")

    monkeypatch.setattr(service, "find_best_subtitle_source", fake_source)
    monkeypatch.setattr(service.asmr_service, "download_file", fail_download)

    result = await service.process_folder(
        str(folder),
        use_filter_rules=True,
        subtitle_filter_rules=[{"name": "全部排除", "pattern": ".*", "target": "name", "enabled": True}],
    )

    assert result["success"] is False
    assert result["error"] == "字幕过滤规则排除了全部 1 个候选，请调整或关闭过滤规则"
    assert result["failed_files"] == []


@pytest.mark.asyncio
async def test_process_local_folder_reports_actual_download_failure_count(monkeypatch, tmp_path):
    folder = tmp_path / "RJ01529215"
    folder.mkdir()
    (folder / "track01.wav").write_bytes(b"audio")
    config = SimpleNamespace(
        storage=SimpleNamespace(temp_path=str(tmp_path / "temp")),
        rj_subtitle=SimpleNamespace(
            overwrite_existing=False,
            enable_metadata_match=True,
            naming_strategy="audio",
            use_filter_rules=False,
        ),
    )
    monkeypatch.setattr(settings_module, "get_config", lambda: config)

    service = RJSubtitleService()

    async def fake_source(*_args, **_kwargs):
        return ({
            "rjcode": "RJ01554928",
            "lang": "CHI_HANS",
            "title": "测试字幕来源",
            "subtitle_files": [{
                "name": "track01.wav.vtt",
                "relative_path": "track01.wav.vtt",
                "media_download_url": "https://example.invalid/track01.vtt",
            }],
        }, [])

    async def fail_download(*_args, **_kwargs):
        return False

    monkeypatch.setattr(service, "find_best_subtitle_source", fake_source)
    monkeypatch.setattr(service.asmr_service, "download_file", fail_download)

    result = await service.process_folder(str(folder), use_filter_rules=False)

    assert result["success"] is False
    assert result["error"] == "1 个字幕文件全部下载失败"
    assert len(result["failed_files"]) == 1


# ---------------------------------------------------------------------------
# 平铺发布（publish_mode='flat'）后的既存字幕检测
# 平铺模式把字幕写到作品根目录，检测逻辑必须能看到，否则平铺后
# existing_subtitle_count 恒为 0 -> has_existing_subtitles=False、ready_for_import=True。
# ---------------------------------------------------------------------------


def test_count_existing_subtitles_counts_flat_root_subtitles(tmp_path):
    folder = tmp_path / "RJ01590001"
    folder.mkdir()
    (folder / "track01.wav").write_bytes(b"audio")
    (folder / "track01.srt").write_bytes(b"1")

    service = RJSubtitleService()

    assert service._count_root_level_subtitles(folder) == 1
    assert service._count_existing_subtitles(folder) == 1

    scan_result = service._build_local_scan_result(folder)
    assert scan_result["existing_subtitle_count"] == 1
    assert scan_result["has_existing_subtitles"] is True
    assert scan_result["status"] == "existing"


def test_count_existing_subtitles_subdir_only_matches_previous_semantics(tmp_path):
    folder = tmp_path / "RJ01590002"
    (folder / "subtitles" / "nested").mkdir(parents=True)
    (folder / "track01.wav").write_bytes(b"audio")
    (folder / "subtitles" / "track01.srt").write_bytes(b"1")
    (folder / "subtitles" / "track02.ass").write_bytes(b"1")
    (folder / "subtitles" / "nested" / "track03.lrc").write_bytes(b"1")

    service = RJSubtitleService()

    # 根目录只有音频 -> 根目录字幕数为 0，不影响历史统计口径
    assert service._count_root_level_subtitles(folder) == 0
    # subtitles/ 子目录仍按历史语义递归统计（含嵌套一层）
    assert service._count_existing_subtitles(folder) == 3

    scan_result = service._build_local_scan_result(folder)
    assert scan_result["existing_subtitle_count"] == 3


def test_count_existing_subtitles_mixed_root_and_subdir_no_double_count(tmp_path):
    folder = tmp_path / "RJ01590003"
    (folder / "subtitles").mkdir(parents=True)
    (folder / "track01.wav").write_bytes(b"audio")
    (folder / "track01.srt").write_bytes(b"1")
    (folder / "subtitles" / "track01.srt").write_bytes(b"1")
    (folder / "subtitles" / "track02.vtt").write_bytes(b"1")

    service = RJSubtitleService()

    assert service._count_root_level_subtitles(folder) == 1
    # 1（根目录）+ 2（subtitles/）= 3，跨层同名文件也不重复计数
    assert service._count_existing_subtitles(folder) == 3


def test_count_root_level_subtitles_is_not_recursive_and_ignores_audio(tmp_path):
    folder = tmp_path / "RJ01590004"
    (folder / "extras").mkdir(parents=True)
    (folder / "track01.wav").write_bytes(b"audio")
    (folder / "track01.mp3").write_bytes(b"audio")
    (folder / "readme.txt").write_bytes(b"x")
    (folder / "extras" / "deep.srt").write_bytes(b"1")

    service = RJSubtitleService()

    # 根目录扫描不递归：extras/deep.srt 不算字幕；音频/文本也不算
    assert service._count_root_level_subtitles(folder) == 0
    # 既存字幕检测只覆盖根目录一层与 subtitles/ 子目录
    assert service._count_existing_subtitles(folder) == 0


def test_count_existing_subtitles_delete_path_excludes_root_subtitles(tmp_path):
    folder = tmp_path / "RJ01590005"
    (folder / "subtitles").mkdir(parents=True)
    (folder / "root_flat.srt").write_bytes(b"1")
    (folder / "subtitles" / "sub.srt").write_bytes(b"1")

    service = RJSubtitleService()

    assert service._count_existing_subtitles(folder) == 2
    # 删除流程只 rmtree subtitles/，根目录字幕不会被删，计数必须排除以免虚报
    assert service._count_existing_subtitles(folder, include_root_subtitles=False) == 1


def test_quick_count_local_candidate_files_detects_flat_root_subtitles(tmp_path):
    folder = tmp_path / "RJ01590006"
    folder.mkdir()
    (folder / "track01.wav").write_bytes(b"audio")
    (folder / "track01.srt").write_bytes(b"1")

    service = object.__new__(LinkedSubtitleImportService)
    service.subtitle_service = RJSubtitleService()

    audio_count, subtitle_count = service._quick_count_local_candidate_files(folder)

    assert audio_count == 1
    assert subtitle_count > 0


def test_quick_count_local_candidate_files_keeps_subdir_semantics_and_no_double_count(tmp_path):
    sub_dir_only = tmp_path / "RJ01590007"
    (sub_dir_only / "subtitles").mkdir(parents=True)
    (sub_dir_only / "track01.wav").write_bytes(b"audio")
    (sub_dir_only / "subtitles" / "track01.srt").write_bytes(b"1")
    (sub_dir_only / "subtitles" / "track02.vtt").write_bytes(b"1")

    mixed = tmp_path / "RJ01590008"
    (mixed / "subtitles").mkdir(parents=True)
    (mixed / "track01.wav").write_bytes(b"audio")
    (mixed / "track01.srt").write_bytes(b"1")
    (mixed / "subtitles" / "track01.srt").write_bytes(b"1")

    service = object.__new__(LinkedSubtitleImportService)
    service.subtitle_service = RJSubtitleService()

    # 仅 subtitles/：与改动前一致（快速统计封顶 2）
    assert service._quick_count_local_candidate_files(sub_dir_only) == (1, 2)
    # 根目录 + subtitles/ 混合：同样封顶 2，不重复计数
    assert service._quick_count_local_candidate_files(mixed) == (1, 2)


@pytest.mark.asyncio
async def test_summarize_candidate_marks_flat_root_subtitles_as_existing(tmp_path):
    folder = tmp_path / "RJ01590009"
    folder.mkdir()
    (folder / "track01.mp3").write_bytes(b"audio")
    (folder / "track01.srt").write_bytes(b"1")

    items = [
        {"name": "track01.mp3", "relative_path": "track01.mp3", "type": "file", "size": 5},
        {"name": "track01.srt", "relative_path": "track01.srt", "type": "file", "size": 2},
    ]

    async def folder_contents(_library_id, _folder_path, prefer_index=False):
        return {"items": items, "total": len(items)}

    service = object.__new__(LinkedSubtitleImportService)
    service.subtitle_service = RJSubtitleService()
    service.library_manager = SimpleNamespace(
        get_library_definition=lambda _library_id: SimpleNamespace(
            id="local-library",
            name="本地",
            type="local",
        ),
        folder_contents=folder_contents,
    )

    summary = await service._summarize_candidate("local-library", str(folder))

    assert summary is not None
    assert summary["audio_count"] == 1
    assert summary["existing_subtitle_count"] == 1
    assert summary["has_existing_subtitles"] is True
    assert summary["ready_for_import"] is False


# ---------------------------------------------------------------------------
# 群晖远端平铺发布（publish_mode='flat'）后的既存字幕检测
# 远端平铺把字幕写到作品根目录，_count_remote_existing_subtitles 必须能看到，
# 否则 existing_subtitle_count 恒为 0 -> has_existing_subtitles=False、
# ready_for_import=True，「已有字幕跳过」失效。
# ---------------------------------------------------------------------------


def _remote_item(name, relative_path=None, *, is_directory=False):
    item = {
        "name": name,
        "relative_path": name if relative_path is None else relative_path,
        "path": "/volume1/works/RJ01590001/" + (name if relative_path is None else relative_path),
        "size": 0,
    }
    if is_directory:
        item["is_directory"] = True
        item["type"] = "dir"
    return item


def test_count_remote_existing_subtitles_counts_flat_root_subtitles():
    items = [
        _remote_item("track01.wav"),
        _remote_item("track01.srt"),
    ]

    service = RJSubtitleService()

    assert service._is_remote_root_level_subtitle(items[1]) is True
    assert service._count_remote_existing_subtitles(items) == 1
    # 远端删除路径只删 subtitles/ 子树，根目录平铺字幕不计入删除数
    assert service._count_remote_existing_subtitles(items, include_root_subtitles=False) == 0


def test_count_remote_existing_subtitles_subdir_only_matches_previous_semantics():
    items = [
        _remote_item("track01.wav"),
        _remote_item("subtitles/track01.srt"),
        _remote_item("subtitles/track02.ass"),
        _remote_item("subtitles/nested/track03.lrc"),
    ]

    service = RJSubtitleService()

    # subtitles/ 子树仍按历史口径递归统计（含嵌套一层），根目录只有音频
    assert service._count_remote_existing_subtitles(items) == 3
    assert service._count_remote_existing_subtitles(items, include_root_subtitles=False) == 3


def test_count_remote_existing_subtitles_mixed_root_and_subdir_no_double_count():
    items = [
        _remote_item("track01.wav"),
        _remote_item("track01.srt"),
        _remote_item("subtitles/track01.srt"),
        _remote_item("subtitles/track02.vtt"),
        # 远端列表偶发重复条目：同一 relative_path 只计一次
        _remote_item("track01.srt"),
    ]

    service = RJSubtitleService()

    # 1（根目录）+ 2（subtitles/）= 3，跨层同名文件也不重复计数
    assert service._count_remote_existing_subtitles(items) == 3
    assert service._count_remote_existing_subtitles(items, include_root_subtitles=False) == 2


def test_count_remote_existing_subtitles_ignores_audio_and_nested_subtitles():
    items = [
        _remote_item("track01.wav"),
        _remote_item("track01.mp3"),
        _remote_item("readme.txt"),
        _remote_item("extras/deep.srt"),
        _remote_item("extras", is_directory=True),
        _remote_item("subtitles", is_directory=True),
    ]

    service = RJSubtitleService()

    # 根目录只认一层：extras/deep.srt 不算；音频/文本/目录都不算
    assert service._count_remote_existing_subtitles(items) == 0


@pytest.mark.asyncio
async def test_clear_remote_existing_subtitles_excludes_root_subtitles(monkeypatch):
    items = [
        _remote_item("track01.wav"),
        _remote_item("root_flat.srt"),
        _remote_item("subtitles/sub.srt"),
    ]

    async def folder_contents(_library_id, _folder_path, prefer_index=False):
        return {"items": items, "total": len(items)}

    deleted_paths = []

    async def delete(remote_path):
        deleted_paths.append(remote_path)

    client = SimpleNamespace(delete=delete)
    manager = SimpleNamespace(
        get_library_definition=lambda _library_id: SimpleNamespace(
            id="synology-library",
            type="synology_filestation",
            synology=SimpleNamespace(host="nas"),
        ),
        folder_contents=folder_contents,
        get_cached_synology_client=lambda _config: client,
        _normalize_remote_path=lambda remote_path: str(remote_path).replace("\\", "/"),
    )
    monkeypatch.setattr(library_manager_module, "get_library_manager", lambda: manager)

    service = RJSubtitleService()

    result = await service.clear_existing_subtitles_for_folder(
        "/volume1/works/RJ01590001",
        library_id="synology-library",
    )

    # 删除计数只覆盖 subtitles/ 子树，根目录平铺字幕不会虚报 deleted_subtitles
    assert result["deleted_subtitles"] == 1
    assert result["deleted"] is True
    assert result["subtitle_dir"] == "/volume1/works/RJ01590001/subtitles"
    # 只删除 subtitles/ 目录本身，绝不对作品根目录做任何删除
    assert deleted_paths == ["/volume1/works/RJ01590001/subtitles"]


@pytest.mark.asyncio
async def test_summarize_remote_candidate_marks_flat_root_subtitles_as_existing():
    items = [
        _remote_item("track01.mp3"),
        _remote_item("track01.srt"),
    ]

    async def folder_contents(_library_id, _folder_path, prefer_index=False):
        return {"items": items, "total": len(items)}

    library = SimpleNamespace(
        id="synology-library",
        name="群晖",
        type="synology_filestation",
        synology=SimpleNamespace(host="nas"),
    )
    service = object.__new__(LinkedSubtitleImportService)
    service.subtitle_service = RJSubtitleService()
    service.library_manager = SimpleNamespace(
        get_library_definition=lambda _library_id: library,
        folder_contents=folder_contents,
        _normalize_remote_path=lambda remote_path: str(remote_path).replace("\\", "/"),
    )

    summary = await service._summarize_remote_candidate(library, "/volume1/works/RJ01590001")

    assert summary["audio_count"] == 1
    assert summary["existing_subtitle_count"] == 1
    assert summary["has_existing_subtitles"] is True
    assert summary["ready_for_import"] is False
