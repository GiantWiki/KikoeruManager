"""压缩包分卷组识别与大小统计工具。

这里同时收纳「伪装分卷命名」的文本清洗规则：`extract_service` 的改名链路和
`file_processor` 的任务创建链路都要用同一套判定，放在中立叶子模块里可以避免
`file_processor` ↔ `extract_service` 的循环依赖，也保证规则只有一份。
"""

import os
import re
from dataclasses import dataclass
from typing import Iterable, List, Optional, Sequence, Tuple

# 统一的伪装词集合：必须用 ``re.IGNORECASE``。这里只放高置信度的中文 + 英文
# 伪装词，绝不能加 ``del`` / ``rm`` 之类短前缀，避免误剥合法的英文文件名片段
# （如 ``delta`` / ``rmvb``）。需要兜底新关键词时，先在用户实际样本上验证。
DISGUISE_WORDS_PATTERN = re.compile(r'(?:删除|deleted|fake|junk)', re.IGNORECASE)


def is_disguised_volume_suffix(suffix: str) -> bool:
    """判定 ``base_name.`` 后面的 suffix 是否带"伪装"特征。

    判定规则（任一命中即视为伪装）：

    1. 含**任何**非 ASCII 字符（中文 / 全角 / 假名 / 特殊符号），用户最常用的就是
       塞中文 ``删`` / ``删除`` 把后缀拖出标准正则。
    2. 含已知 ASCII 伪装词（``deleted`` / ``fake`` / ``junk``），覆盖用英文片段
       做伪装的场景，如 ``foo.fakez01`` / ``foo.zjunk02``。

    ASCII 短前缀（``del`` / ``rm`` 等）有误伤合法名风险，故不纳入。
    """
    if not suffix:
        return False
    if any(ord(c) > 127 for c in suffix):
        return True
    if DISGUISE_WORDS_PATTERN.search(suffix):
        return True
    return False


def clean_disguised_suffix(suffix: str) -> str:
    """剥掉后缀里的已知伪装词 + 非 ASCII 垃圾字符，返回裸后缀。

    只做纯文本清理，不做"必须保留数字"之类的业务校验。
    """
    # 1. 剥掉已知伪装词（删除 / deleted / fake / junk）
    cleaned = DISGUISE_WORDS_PATTERN.sub('', suffix)
    # 2. 剥掉非 ASCII 字符（中文 / 全角 / 假名 / 特殊符号等）
    cleaned = ''.join(c for c in cleaned if ord(c) < 128)
    # 3. 收掉重复的点号 + 边界点号
    return re.sub(r'\.+', '.', cleaned).strip('.')


def clean_disguised_zip_volume_target(suffix: str) -> Optional[str]:
    """把伪装后缀收敛成 ZIP 分卷组里的真实卷名（``zip`` / ``zNN``）。

    与 ``extract_service._clean_disguised_volume_name`` 的区别：这里**允许**
    收敛结果没有数字，因为 ZIP 分卷组的末卷就是 ``X.zip``（纯字母，无编号）。

    典型场景（都是"末卷被伪装、整组分卷判不完整"的根因）：

    - ``RJ00000001.z删除ip`` → ``zip``  ← ``删除`` 塞在 ``z`` 与 ``ip`` 之间
    - ``RJ00000001.zip删除`` → ``zip``  ← 伪装词后缀
    - ``RJ00000001.z删02``   → ``z02``  ← 数字卷被伪装

    Returns:
        目标后缀字符串；无法裁决（本来就是干净名 / 收敛结果不认识）返回 None。
    """
    cleaned = clean_disguised_suffix(suffix)
    if not cleaned or cleaned == suffix:
        return None
    if cleaned.lower() == 'zip':
        return 'zip'
    match = re.fullmatch(r'[zZ](\d{2})', cleaned)
    if match:
        return f"z{match.group(1)}"
    return None


def disguised_zip_volume_role(filename: str) -> Optional[Tuple[str, str]]:
    """识别「伪装命名的 ZIP 分卷成员」，返回 ``(base_name, 干净卷名)``。

    只处理 ZIP 分卷组的两类成员：数字卷（``z01``/``z02``）和末卷（``zip``）。
    其它形态（7z / RAR 伪装、普通文件名）一律返回 None，交给既有链路。

    注意：``base_name`` 取第一个点号之前的部分，与
    ``extract_service._repair_disguised_volume_names`` 的 base 口径保持一致，
    两处必须看到同一个 base 才能对上同一组。
    """
    if '.' not in filename:
        return None
    base_name, suffix = filename.split('.', 1)
    if len(base_name) < 3:
        # 与 extract_service 的守卫一致：base 太短时 ``X.zip`` 这类通用名
        # 容易误伤同目录无关文件。
        return None
    if not is_disguised_volume_suffix(suffix):
        return None
    target = clean_disguised_zip_volume_target(suffix)
    if not target:
        return None
    return base_name, target


@dataclass(frozen=True)
class ArchiveVolumeGroup:
    """同一压缩包的分卷集合，volumes[0] 约定为首卷/主卷。"""

    base_name: str
    volumes: List[str]
    volume_type: str

    @property
    def main_path(self) -> str:
        return self.volumes[0] if self.volumes else ""

    @property
    def main_filename(self) -> str:
        return os.path.basename(self.main_path)


def sort_archive_volumes(paths: Iterable[str]) -> List[str]:
    """把同组分卷按主卷优先、编号升序排序。"""

    def key(path: str):
        name = os.path.basename(path).lower()

        match = re.search(r"\.part(\d+)\.(rar|zip|7z|exe)$", name, re.IGNORECASE)
        if match:
            return (0, int(match.group(1)), name)

        match = re.search(r"\.part(\d+)$", name, re.IGNORECASE)
        if match:
            return (1, int(match.group(1)), name)

        match = re.search(r"\.7z\.(\d{3})$", name, re.IGNORECASE)
        if match:
            return (2, int(match.group(1)), name)

        if name.endswith(".exe"):
            return (3, 0, name)

        match = re.search(r"\.e(\d{2})$", name, re.IGNORECASE)
        if match:
            return (4, int(match.group(1)), name)

        if name.endswith(".zip"):
            return (5, 0, name)

        match = re.search(r"\.z(\d{2})$", name, re.IGNORECASE)
        if match:
            return (6, int(match.group(1)), name)

        if name.endswith(".rar"):
            return (7, 0, name)

        match = re.search(r"\.r(\d{2})$", name, re.IGNORECASE)
        if match:
            return (8, int(match.group(1)), name)

        match = re.search(r"\.zip\.(\d{3})$", name, re.IGNORECASE)
        if match:
            return (9, int(match.group(1)), name)

        match = re.search(r"\.(\d{3})$", name, re.IGNORECASE)
        if match:
            return (10, int(match.group(1)), name)

        return (99, 0, name)

    return sorted(dict.fromkeys(paths), key=key)


def detect_archive_volume_group(
    file_path: str,
    sibling_names: Optional[Sequence[str]] = None,
) -> Optional[ArchiveVolumeGroup]:
    """从任意分卷成员定位整组分卷；单文件压缩包返回 None。"""

    directory = os.path.dirname(file_path)
    filename = os.path.basename(file_path)
    if sibling_names is None:
        try:
            siblings = os.listdir(directory)
        except OSError:
            return None
    else:
        siblings = list(sibling_names)

    # 保留目录中真实的大小写。Docker/Linux 的文件系统大小写敏感，不能靠
    # f"{base}.zip" 重新拼接路径，否则 Foo.ZIP + Foo.Z01 会漏掉主卷。
    sibling_by_casefold = {str(name).casefold(): str(name) for name in siblings}

    def existing(name: str) -> str:
        actual = sibling_by_casefold.get(str(name).casefold(), str(name))
        return os.path.join(directory, actual)

    def collect(pattern: str) -> List[str]:
        regex = re.compile(pattern, re.IGNORECASE)
        return [existing(name) for name in siblings if regex.fullmatch(name)]

    match = re.fullmatch(r"(?P<base>.+)\.part\d+\.(?:rar|zip|7z|exe)", filename, re.IGNORECASE)
    if match:
        base = match.group("base")
        volumes = collect(rf"{re.escape(base)}\.part\d+\.(?:rar|zip|7z|exe)")
        if len(volumes) > 1:
            return ArchiveVolumeGroup(base, sort_archive_volumes(volumes), "part")

    match = re.fullmatch(r"(?P<base>.+)\.part\d+", filename, re.IGNORECASE)
    if match:
        base = match.group("base")
        volumes = collect(rf"{re.escape(base)}\.part\d+")
        if len(volumes) > 1:
            return ArchiveVolumeGroup(base, sort_archive_volumes(volumes), "part_no_ext")

    match = re.fullmatch(r"(?P<base>.+)\.7z\.\d{3}", filename, re.IGNORECASE)
    if match:
        base = match.group("base")
        volumes = collect(rf"{re.escape(base)}\.7z\.\d{{3}}")
        if len(volumes) > 1:
            return ArchiveVolumeGroup(base, sort_archive_volumes(volumes), "7z")

    match = re.fullmatch(r"(?P<base>.+)\.zip\.\d{3}", filename, re.IGNORECASE)
    if match:
        base = match.group("base")
        volumes = collect(rf"{re.escape(base)}\.zip\.\d{{3}}")
        if len(volumes) > 1:
            return ArchiveVolumeGroup(base, sort_archive_volumes(volumes), "zip_numeric_remapped")

    match = re.fullmatch(r"(?P<base>.+)\.(?:zip|z\d{2}|zi)", filename, re.IGNORECASE)
    if match:
        base = match.group("base")
        z_volumes = collect(rf"{re.escape(base)}\.z\d{{2}}")
        volumes = []
        zip_path = existing(f"{base}.zip")
        if os.path.isfile(zip_path):
            volumes.append(zip_path)
        volumes.extend(z_volumes)
        # 下载源可能把最后一卷命名为 .zi（截断的 .zip）。只在没有标准主卷、
        # 且已有 .zNN 分卷时并入，避免把无关的同名 .zi 当成 ZIP 末端卷。
        zi_path = existing(f"{base}.zi")
        if not os.path.isfile(zip_path) and z_volumes and os.path.isfile(zi_path):
            volumes.append(zi_path)
        if len(volumes) <= 1:
            volumes.extend(collect(rf"{re.escape(base)}\.\d{{3}}"))
        if len(volumes) > 1:
            return ArchiveVolumeGroup(base, sort_archive_volumes(volumes), "zip_z")

    match = re.fullmatch(r"(?P<base>.+)\.(?:exe|e\d{2})", filename, re.IGNORECASE)
    if match:
        base = match.group("base")
        volumes = []
        exe_path = existing(f"{base}.exe")
        if os.path.isfile(exe_path):
            volumes.append(exe_path)
        volumes.extend(collect(rf"{re.escape(base)}\.e\d{{2}}"))
        if len(volumes) > 1:
            return ArchiveVolumeGroup(base, sort_archive_volumes(volumes), "exe_e")

    match = re.fullmatch(r"(?P<base>.+)\.(?:rar|r\d{2})", filename, re.IGNORECASE)
    if match:
        base = match.group("base")
        volumes = []
        rar_path = existing(f"{base}.rar")
        if os.path.isfile(rar_path):
            volumes.append(rar_path)
        volumes.extend(collect(rf"{re.escape(base)}\.r\d{{2}}"))
        if len(volumes) > 1:
            return ArchiveVolumeGroup(base, sort_archive_volumes(volumes), "rar_old")

    match = re.fullmatch(r"(?P<base>.+)\.\d{3}", filename, re.IGNORECASE)
    if match:
        base = match.group("base")
        volumes = []
        zip_path = existing(f"{base}.zip")
        if os.path.isfile(zip_path):
            volumes.append(zip_path)
        volumes.extend(collect(rf"{re.escape(base)}\.\d{{3}}"))
        if len(volumes) > 1:
            return ArchiveVolumeGroup(base, sort_archive_volumes(volumes), "numeric")

    return None


def get_archive_volume_paths(file_path: str) -> List[str]:
    """返回同组分卷路径；单文件返回自身。"""

    group = detect_archive_volume_group(file_path)
    return group.volumes if group else [file_path]


def get_archive_total_size(file_path: str) -> int:
    """统计压缩包总大小，分卷包返回整组大小。"""

    total = 0
    for path in get_archive_volume_paths(file_path):
        try:
            total += os.path.getsize(path)
        except OSError:
            pass
    return total


def is_small_archive(file_path: str, threshold_bytes: int) -> bool:
    """判断压缩包是否属于"小型压缩包"（0 < 整组大小 < threshold）。

    ★ 必须用整组大小而不是首卷单文件大小：分卷格式（.7z.001/.002 ...）的
    头分卷经常只有几 KB，若按单文件 stat 判定，一个 3GB 的分卷包会被误判成
    "小型字幕包"，进而被"包内无字幕 → 转人工核查"链路拦截（v2.5.26 用户实测）。
    """

    return 0 < get_archive_total_size(file_path) < threshold_bytes
