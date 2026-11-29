"""library_index 内部共享小工具。

LocalScanner / RemoteScanner / WatcherDriver 都用同一份 RJ 正则与跳过规则。
集中在此避免多处维护 / 走偏。

注意：与 library_manager._extract_rjcode、_should_skip_entry 同源；
改动时请保持一致。
"""
from __future__ import annotations

import re
from typing import Optional

# RJ 正则：与 library_manager._extract_rjcode 一致
_RJ_PATTERN = re.compile(r"[RVB]J(?:\d{6,8})(?!\d)", re.IGNORECASE)
# 跳过的目录 / 文件名（小写）：群晖回收站、索引目录、删除恢复缓存等
_FILTER_RECOVERY_DIRNAME = "filter-recovery"
_SKIP_LOWER = {"#recycle", "@eadir", "__macosx", _FILTER_RECOVERY_DIRNAME}
ARIA2_SIDECAR_SUFFIX = ".aria2"
_DOWNLOAD_CONTROL_NAMES = {".aria2-rpc", ".baidu-netdisk-staging"}
_DOWNLOAD_TEMP_SUFFIXES = (".part", ARIA2_SIDECAR_SUFFIX)


def aria2_sidecar_target_path(path: str) -> Optional[str]:
    """把 ``数据文件.aria2`` 映射回数据文件；非 sidecar 返回 ``None``。"""
    value = str(path or "")
    basename = value.replace("\\", "/").rsplit("/", 1)[-1]
    if len(basename) <= len(ARIA2_SIDECAR_SUFFIX):
        return None
    if not basename.casefold().endswith(ARIA2_SIDECAR_SUFFIX):
        return None
    return value[:-len(ARIA2_SIDECAR_SUFFIX)]


def is_download_internal_path(path: str) -> bool:
    """路径是否属于下载实现细节，不应成为本地库存条目。

    只把完整的 ``.part`` / ``.aria2`` 后缀视为临时文件，避免误伤
    ``archive.part1.rar`` 等正常分卷。控制目录按任意路径组件匹配，
    因而直接扫描 staging 内部文件时也不能绕过防御。
    """
    components = [
        component.casefold()
        for component in str(path or "").replace("\\", "/").split("/")
        if component
    ]
    if any(component in _DOWNLOAD_CONTROL_NAMES for component in components):
        return True
    return any(
        component.endswith(_DOWNLOAD_TEMP_SUFFIXES)
        for component in components
    )


def should_skip_name(name: str) -> bool:
    """是否应该跳过该条目。

    - 空名 / None：跳
    - 以 . 开头：跳（隐藏文件、.DS_Store 等）
    - 群晖回收站 / 索引、macOS 元数据、删除恢复缓存目录：跳

    下划线是合法资源文件名的一部分。ASMR 特典中常见 ``_096.png``
    这类文件，不能再把所有 ``_`` 前缀统一视为内部临时项。
    """
    if not name:
        return True
    if name.startswith("."):
        return True
    return name.lower() in _SKIP_LOWER


def is_filter_recovery_path(path: str) -> bool:
    """路径是否位于删除恢复缓存内；只匹配完整目录组件，兼容两种分隔符。"""
    normalized = str(path or "").replace("\\", "/").strip("/")
    return any(
        component.casefold() == _FILTER_RECOVERY_DIRNAME
        for component in normalized.split("/")
    )


def extract_rjcode(value: str) -> Optional[str]:
    """从字符串里提取 RJ 号（首次匹配，统一大写）。"""
    if not value:
        return None
    match = _RJ_PATTERN.search(value)
    return match.group(0).upper() if match else None
