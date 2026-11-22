"""独立验证：字幕平铺发布（publish_mode="flat"）绝不破坏作品根目录音频。

本文件刻意不复用 test_linked_subtitle_import_service.py 的辅助函数与夹具，
用真实临时目录 + 真实文件内容（sha256 / inode）做黑盒验证：

1. flat：作品根目录及子目录中的音频必须原地保留（路径集合、sha256、size、inode 均不变），
   字幕逐文件落到作品根目录，且不得出现作品根目录被 os.replace / shutil.copytree
   整目录替换的痕迹（动态把这两者替换为抛错函数 + 根目录 inode 断言双重证明）。
2. 默认（subdir）：仍产出 作品目录/subtitles，音频不受影响，行为与改动前一致。
3. 反向探针（control）：在同一份夹具上复现旧的整目录替换逻辑，证明音频会全部消失，
   说明本文件的断言不是空断言——一旦 flat 误用旧逻辑，用例必然失败。
"""

import hashlib
import os
import shutil
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

import app.core.linked_subtitle_import_service as linked_subtitle_module
from app.core.linked_subtitle_import_service import LinkedSubtitleImportService


AUDIO_EXTENSIONS = {".wav"}
LIBRARY_ID = "flat-verify-local"


def _sha256(path: str) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as file_obj:
        for chunk in iter(lambda: file_obj.read(65536), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _snapshot_files(root: str, predicate) -> dict:
    """记录 root 下所有满足 predicate 的文件：相对路径 -> sha256/size/inode。"""
    snapshot = {}
    for current_root, _dirs, names in os.walk(root):
        for name in names:
            path = os.path.join(current_root, name)
            if not predicate(path):
                continue
            rel = os.path.relpath(path, root).replace("\\", "/")
            stat = os.stat(path)
            snapshot[rel] = {
                "sha256": _sha256(path),
                "size": stat.st_size,
                "ino": stat.st_ino,
            }
    return snapshot


def _is_audio(path: str) -> bool:
    return os.path.splitext(path)[1].lower() in AUDIO_EXTENSIONS


def _build_service():
    """构造只走本地库分支的服务实例（不触达真实 DB/远程库存）。"""
    service = object.__new__(LinkedSubtitleImportService)
    library = SimpleNamespace(id=LIBRARY_ID, name="Local", type="local")
    service.library_manager = SimpleNamespace(
        get_library_definition=lambda _library_id: library,
    )
    service.subtitle_service = SimpleNamespace(SUBTITLE_EXTENSIONS={".srt", ".vtt", ".ass"})
    service._cleanup_empty_workbench_shell = Mock()
    service._notify_index_after_subtitle_publish = Mock()
    service.invalidate_target_folder_summary_cache = Mock()
    return service, library


AUDIO_PAYLOAD = {
    "track01.wav": b"RIFF-0-original-audio-track01" + b"\x01" * 128,
    "track02.wav": b"RIFF-0-original-audio-track02" + b"\x02" * 257,
    "Disc1/track03.wav": b"RIFF-0-original-audio-track03" + b"\x03" * 64,
    "Disc1/Sub/track04.wav": b"RIFF-0-original-audio-track04" + b"\x04" * 33,
}


def _write(path: str, payload: bytes) -> None:
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "wb") as file_obj:
        file_obj.write(payload)


def _build_work_tree(tmp_path):
    """构造作品目录（含根目录与子目录音频）与 workbench 字幕目录。"""
    target = tmp_path / "RJ9001"
    for rel, payload in AUDIO_PAYLOAD.items():
        _write(str(target / rel), payload)
    _write(str(target / "existing.srt"), b"existing root subtitle - must survive")
    _write(str(target / "collide.srt"), b"old collide subtitle - must survive")

    workbench_root = tmp_path / "workbench"
    workbench_subtitles = workbench_root / "subtitles"
    _write(str(workbench_subtitles / "track01.srt"), b"new srt for track01 audio")
    _write(str(workbench_subtitles / "track02.vtt"), b"new vtt for track02 audio")
    _write(str(workbench_subtitles / "Disc1" / "track03.ass"), b"new ass for track03 audio")
    _write(str(workbench_subtitles / "collide.srt"), b"new collide subtitle - must NOT overwrite")
    return target, workbench_root, workbench_subtitles


def _forbid_directory_replace(monkeypatch):
    def _forbidden(*_args, **_kwargs):
        raise AssertionError(
            "flat 发布不得执行 os.replace / shutil.copytree / shutil.move 整目录替换"
        )

    monkeypatch.setattr(linked_subtitle_module.os, "replace", _forbidden)
    monkeypatch.setattr(linked_subtitle_module.shutil, "copytree", _forbidden)
    monkeypatch.setattr(linked_subtitle_module.shutil, "move", _forbidden)


@pytest.mark.asyncio
async def test_flat_publish_keeps_every_audio_file_intact(tmp_path, monkeypatch):
    """flat：根目录音频（含同名 track01.wav / 子目录音频）全部原地保留、内容不变。"""
    service, library = _build_service()
    target, workbench_root, workbench_subtitles = _build_work_tree(tmp_path)

    audio_before = _snapshot_files(str(target), _is_audio)
    assert set(audio_before) == set(AUDIO_PAYLOAD)
    root_stat_before = os.stat(str(target))
    disc1_stat_before = os.stat(str(target / "Disc1"))

    # 动态证明：flat 分支一旦走到整目录替换就会立刻抛错，发布无法完成。
    _forbid_directory_replace(monkeypatch)

    report = {}
    result = await service._publish_workbench_to_target(
        library_id=LIBRARY_ID,
        workbench_root_dir=str(workbench_root),
        subtitle_dir=str(workbench_subtitles),
        target_folder_path=str(target),
        publish_mode="flat",
        publish_report=report,
    )

    # 1) 音频：路径集合、sha256、size、inode 全部不变。
    audio_after = _snapshot_files(str(target), _is_audio)
    assert audio_after == audio_before
    for rel, expected in AUDIO_PAYLOAD.items():
        assert (target / rel).read_bytes() == expected

    # 2) 无整目录替换痕迹：作品根目录与既有子目录 inode 未变，subtitles 子目录未被创建。
    assert os.stat(str(target)).st_ino == root_stat_before.st_ino
    assert os.stat(str(target)).st_dev == root_stat_before.st_dev
    assert os.stat(str(target / "Disc1")).st_ino == disc1_stat_before.st_ino
    assert not (target / "subtitles").exists()

    # 3) 字幕按文件名平铺到作品根目录，内容与 workbench 一致。
    assert result == str(target)
    for name, expected in {
        "track01.srt": b"new srt for track01 audio",
        "track02.vtt": b"new vtt for track02 audio",
        "track03.ass": b"new ass for track03 audio",
    }.items():
        assert (target / name).read_bytes() == expected

    # 4) 同名冲突只跳过，绝不覆盖既有字幕（音频保护同理）。
    assert (target / "collide.srt").read_bytes() == b"old collide subtitle - must survive"
    assert (target / "existing.srt").read_bytes() == b"existing root subtitle - must survive"
    assert [item["output_name"] for item in report["skipped_files"]] == ["collide.srt"]
    assert report["skipped_files"][0]["reason"] == "target_exists"
    assert sorted(item["relative_path"] for item in report["published_files"]) == [
        "track01.srt",
        "track02.vtt",
        "track03.ass",
    ]
    assert report["write_errors"] == []

    # 5) 索引通知指向作品根目录（平铺修复点），工作台被清理（现状行为）。
    service._notify_index_after_subtitle_publish.assert_called_once_with(library, str(target))
    assert not workbench_root.exists()


@pytest.mark.asyncio
async def test_flat_apply_path_keeps_audio_and_counts_only_published_files(tmp_path):
    """flat 真实应用入口 finalize_manual_match_task：音频不变，校验只统计本次发布。"""
    service, _library = _build_service()
    target = tmp_path / "RJ9002"
    for rel in ("track01.wav", "Disc1/track02.wav"):
        _write(str(target / rel), AUDIO_PAYLOAD[rel if rel == "track01.wav" else "Disc1/track03.wav"])
    for name in ("old1.srt", "old2.srt", "old3.vtt"):
        _write(str(target / name), ("unrelated root subtitle " + name).encode("utf-8"))

    workbench_root = tmp_path / "workbench"
    workbench_subtitles = workbench_root / "subtitles"
    _write(str(workbench_subtitles / "new01.srt"), b"published new01")
    _write(str(workbench_subtitles / "new02.vtt"), b"published new02")
    _write(str(workbench_subtitles / "old1.srt"), b"must not overwrite old1")

    audio_before = _snapshot_files(str(target), _is_audio)
    task = SimpleNamespace(
        task_metadata={
            "source_mode": "subtitle_folder_import",
            "library_id": LIBRARY_ID,
            "folder_path": str(target),
            "subtitle_dir": str(workbench_subtitles),
            "linked_workbench_root_dir": str(workbench_root),
            "publish_mode": "flat",
        },
        current_step="",
        progress=0,
        completed_at=None,
    )

    result = await service.finalize_manual_match_task(task)

    assert result["applied"] is True
    assert result["publish_mode"] == "flat"
    assert result["source_file_count"] == 3
    assert result["expected_file_count"] == 2
    assert result["final_file_count"] == 2  # 只统计本次发布，不含根目录 3 个无关字幕
    assert result["partial"] is True
    assert sorted(item["relative_path"] for item in result["published_files"]) == [
        "new01.srt",
        "new02.vtt",
    ]
    assert [item["output_name"] for item in result["skipped_files"]] == ["old1.srt"]
    assert (target / "old1.srt").read_bytes() == b"unrelated root subtitle old1.srt"
    assert (target / "new01.srt").read_bytes() == b"published new01"
    assert (target / "new02.vtt").read_bytes() == b"published new02"
    assert _snapshot_files(str(target), _is_audio) == audio_before
    assert task.task_metadata["publish_mode"] == "flat"
    assert task.task_metadata["downloaded_count"] == 2


@pytest.mark.asyncio
async def test_flat_apply_all_conflicts_reports_zero_published_not_false_success(tmp_path):
    """反向探针：全部字幕冲突时，不得把根目录既有无关字幕误判成本次发布成功。"""
    service, _library = _build_service()
    target = tmp_path / "RJ9003"
    _write(str(target / "track01.wav"), AUDIO_PAYLOAD["track01.wav"])
    for name in ("unrelated1.srt", "unrelated2.srt", "unrelated3.vtt", "unrelated4.ass"):
        _write(str(target / name), ("unrelated " + name).encode("utf-8"))
    _write(str(target / "block1.srt"), b"old block1")
    _write(str(target / "block2.vtt"), b"old block2")

    workbench_root = tmp_path / "workbench"
    workbench_subtitles = workbench_root / "subtitles"
    _write(str(workbench_subtitles / "block1.srt"), b"new block1 - must not overwrite")
    _write(str(workbench_subtitles / "block2.vtt"), b"new block2 - must not overwrite")

    audio_before = _snapshot_files(str(target), _is_audio)
    task = SimpleNamespace(
        task_metadata={
            "source_mode": "subtitle_folder_import",
            "library_id": LIBRARY_ID,
            "folder_path": str(target),
            "subtitle_dir": str(workbench_subtitles),
            "linked_workbench_root_dir": str(workbench_root),
            "publish_mode": "flat",
        },
        current_step="",
        progress=0,
        completed_at=None,
    )

    result = await service.finalize_manual_match_task(task)

    assert result["applied"] is True
    assert result["source_file_count"] == 2
    assert result["published_files"] == []
    assert result["expected_file_count"] == 0
    assert result["final_file_count"] == 0  # 关键：不得为 4 个无关字幕造成的假成功
    assert result["partial"] is True
    assert sorted(item["output_name"] for item in result["skipped_files"]) == [
        "block1.srt",
        "block2.vtt",
    ]
    assert (target / "block1.srt").read_bytes() == b"old block1"
    assert (target / "block2.vtt").read_bytes() == b"old block2"
    assert _snapshot_files(str(target), _is_audio) == audio_before


@pytest.mark.asyncio
async def test_default_publish_still_replaces_only_subtitles_subdir(tmp_path):
    """默认模式：仍产出 作品目录/subtitles，音频（含子目录）完全不受影响。"""
    service, library = _build_service()
    target, workbench_root, workbench_subtitles = _build_work_tree(tmp_path)
    subtitle_dir = target / "subtitles"
    _write(str(subtitle_dir / "old.srt"), b"old subtitle in subtitles dir")

    audio_before = _snapshot_files(str(target), _is_audio)
    root_stat_before = os.stat(str(target))

    result = await service._publish_workbench_to_target(
        library_id=LIBRARY_ID,
        workbench_root_dir=str(workbench_root),
        subtitle_dir=str(workbench_subtitles),
        target_folder_path=str(target),
    )

    assert result == str(subtitle_dir)
    assert os.path.isdir(str(subtitle_dir))
    assert not (subtitle_dir / "old.srt").exists()
    assert (subtitle_dir / "track01.srt").read_bytes() == b"new srt for track01 audio"
    assert (subtitle_dir / "track02.vtt").read_bytes() == b"new vtt for track02 audio"
    assert (subtitle_dir / "Disc1" / "track03.ass").read_bytes() == b"new ass for track03 audio"
    assert (subtitle_dir / "collide.srt").read_bytes() == b"new collide subtitle - must NOT overwrite"

    assert _snapshot_files(str(target), _is_audio) == audio_before
    assert os.stat(str(target)).st_ino == root_stat_before.st_ino
    assert (target / "collide.srt").read_bytes() == b"old collide subtitle - must survive"
    assert (target / "existing.srt").read_bytes() == b"existing root subtitle - must survive"
    assert not workbench_root.exists()
    service._notify_index_after_subtitle_publish.assert_called_once_with(library, str(subtitle_dir))


def test_control_legacy_directory_replace_would_delete_all_audio(tmp_path):
    """敏感度探针：旧的整目录替换逻辑作用在作品根目录时，音频确实全部消失。

    这证明上述 flat 断言不是空断言：若实现误把作品根目录交给 copytree/os.replace
    整目录替换（再删除备份），音频将全部丢失，对应用例必然失败。
    """
    target = tmp_path / "RJ9004"
    for rel, payload in AUDIO_PAYLOAD.items():
        _write(str(target / rel), payload)
    workbench_subtitles = tmp_path / "workbench" / "subtitles"
    _write(str(workbench_subtitles / "new.srt"), b"new subtitle")

    stage_dir = tmp_path / "root.__stage__"
    backup_dir = tmp_path / "root.__backup__"
    shutil.copytree(str(workbench_subtitles), str(stage_dir))
    os.replace(str(target), str(backup_dir))
    os.replace(str(stage_dir), str(target))

    remaining_audio = _snapshot_files(str(target), _is_audio)
    assert remaining_audio == {}  # 根目录被整体替换后，音频一个都不在作品目录里
    assert len(_snapshot_files(str(backup_dir), _is_audio)) == len(AUDIO_PAYLOAD)
    shutil.rmtree(str(backup_dir), True)
