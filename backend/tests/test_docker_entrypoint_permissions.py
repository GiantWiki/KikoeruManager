"""容器 entrypoint 的 PUID / PGID / UMASK 契约测试。

背景
====
线上暴露过一个真实缺陷：容器以 root 运行，下载与解压产出的文件属主是
``root:root``、权限 ``644/755``，而宿主（Unraid / 群晖）的 SMB 共享用普通用户，
结果只能读、不能改名或删除。``docs/DOCKER.md`` 早就写了 ``PUID`` / ``PGID``，
但代码里从未实现——文档承诺了不存在的功能。

这里只做「脚本契约」级别的检查，不起容器：
- 三个变量都必须被读取，且默认值不能改变既有部署行为（0/0）。
- ``setpriv`` 必须用 ``--clear-groups``。用 ``--init-groups`` 在镜像里会直接失败，
  实测报错 ``setpriv: uid N not found, --init-groups requires an user that can be
  found on the system``，因为镜像里通常没有宿主的数值用户。
- 不能让 chown 波及 ``/app/postgres``：内置 PostgreSQL 数据目录属主被改后会拒绝启动。
- 脚本必须是 LF 行尾。CRLF 会让容器启动直接报
  ``env: 'bash\\r': No such file or directory``（本仓库 Windows 工作区
  ``core.autocrlf=true``，这个坑实际踩到过）。
"""
from __future__ import annotations

import re
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]
ENTRYPOINT = REPO_ROOT / "docker" / "entrypoint.sh"


@pytest.fixture(scope="module")
def entrypoint_text() -> str:
    if not ENTRYPOINT.is_file():
        pytest.skip(f"未找到 entrypoint: {ENTRYPOINT}")
    return ENTRYPOINT.read_text(encoding="utf-8")


def test_entrypoint_is_lf_only() -> None:
    """脚本不能含 CRLF：Windows 工作区的 CRLF 副本一旦进镜像，容器起不来。"""
    raw = ENTRYPOINT.read_bytes()
    assert b"\r\n" not in raw, (
        "docker/entrypoint.sh 含 CRLF 行尾。容器启动会报 "
        "env: 'bash\\r': No such file or directory"
    )


def test_entrypoint_has_shebang() -> None:
    raw = ENTRYPOINT.read_bytes()
    assert raw.startswith(b"#!/usr/bin/env bash"), "entrypoint 必须以 bash shebang 开头"


def test_puid_pgid_defaults_to_root(entrypoint_text: str) -> None:
    """默认必须仍是 0/0：不能让未设置变量的既有部署改变运行身份。"""
    assert re.search(r'APP_UID="\$\{PUID:-0\}"', entrypoint_text), "PUID 默认值必须是 0"
    assert re.search(r'APP_GID="\$\{PGID:-0\}"', entrypoint_text), "PGID 默认值必须是 0"


def test_umask_default_allows_group_write(entrypoint_text: str) -> None:
    """默认 0002：组成员可写，这是共享库能被同组用户操作的前提。"""
    assert re.search(r'APP_UMASK="\$\{UMASK:-0002\}"', entrypoint_text), (
        "UMASK 默认值必须是 0002"
    )


def test_umask_is_actually_applied(entrypoint_text: str) -> None:
    """umask 必须真的执行，否则新建文件权限不受控制。"""
    assert re.search(r'^\s*umask\s+"\$APP_UMASK"', entrypoint_text, re.MULTILINE), (
        "脚本里没有执行 umask \"$APP_UMASK\""
    )


def _code_lines(text: str) -> list[str]:
    """去掉空行与注释行，只留真正的可执行语句。

    注释里必然会出现 ``--init-groups``（解释为什么不用它），
    直接在全文里搜会误判成「用了 --init-groups」。
    """
    result = []
    for line in text.splitlines():
        stripped = line.strip()
        if not stripped or stripped.startswith("#"):
            continue
        result.append(line)
    return result


def test_uses_clear_groups_not_init_groups(entrypoint_text: str) -> None:
    """必须用 --clear-groups。

    --init-groups 要求 uid 已存在于 /etc/passwd，而这里的常见取值是宿主数值
    （Unraid nobody=99:100），镜像内没有同名用户时 setpriv 会直接失败。
    """
    code = "\n".join(_code_lines(entrypoint_text))
    assert "--clear-groups" in code, "降权必须使用 setpriv --clear-groups"
    assert "--init-groups" not in code, (
        "不能用 --init-groups：镜像内通常没有宿主数值用户，会直接失败"
    )


def test_postgres_data_dir_excluded_from_chown(entrypoint_text: str) -> None:
    """chown 不能覆盖 /app/postgres，否则内置 PostgreSQL 拒绝启动。"""
    chown_lines = [
        line
        for line in entrypoint_text.splitlines()
        if "chown -R" in line and "APP_UID" in line
    ]
    assert chown_lines, "没有找到对应用目录的 chown -R"
    for line in chown_lines:
        assert "/app/postgres" not in line, (
            f"chown 波及了 /app/postgres，内置 PostgreSQL 会拒绝启动: {line.strip()}"
        )


def test_runs_app_through_identity_wrapper(entrypoint_text: str) -> None:
    """最终启动必须走降权包装函数，而不是裸 exec。"""
    assert re.search(r'run_as_app_identity\s+"\$@"', entrypoint_text), (
        "最终启动没有走 run_as_app_identity"
    )
    # 裸 exec "$@" 会绕过降权；只允许出现在包装函数内部的 0:0 分支。
    tail = entrypoint_text.rstrip().splitlines()
    last_exec_lines = [ln.strip() for ln in tail if ln.strip().startswith("exec ")]
    assert not any(ln == 'exec "$@"' for ln in last_exec_lines[-1:]), (
        "脚本末尾出现了裸 exec \"$@\"，会绕过降权"
    )


def test_requires_paired_puid_pgid(entrypoint_text: str) -> None:
    """只设置一半时必须回落，而不是拿 0 当 uid 却换成别的 gid。"""
    assert "必须成对设置" in entrypoint_text, "缺少「PUID/PGID 必须成对设置」的保护"


def test_dockerfile_installs_setpriv(entrypoint_text: str) -> None:
    """setpriv 来自 util-linux；镜像里必须显式可用，否则降权路径整体失效。

    Debian 基础镜像通常已带 util-linux（Priority: required），但依赖"基础镜像恰好
    带了"不够稳：一旦上游裁剪，PUID/PGID 会静默失效（setpriv not found），
    用户只会看到「设了 PUID 但文件还是 root」。这里要求 Dockerfile 显式声明。
    """
    dockerfile = REPO_ROOT / "Dockerfile"
    if not dockerfile.is_file():
        pytest.skip("未找到 Dockerfile")
    text = dockerfile.read_text(encoding="utf-8", errors="replace")
    assert "util-linux" in text, (
        "Dockerfile 未显式安装 util-linux，setpriv 不可用会导致 PUID/PGID 彻底失效"
    )

def test_download_control_dirs_are_repaired_without_whole_volume_chown(
    entrypoint_text: str,
) -> None:
    """下载根下的控制目录要补属主，但不能对这一整卷做递归 chown。

    背景：v2.6.78 引入 PUID/PGID 降权后，旧版本以 root 建出的
    ``/input/.aria2-rpc``（aria2 会话文件）与 ``/input/.baidu-netdisk-staging``
    （百度网盘暂存）变成「能进去、不能写」，写会话文件直接
    ``[Errno 13] Permission denied: '/input/.aria2-rpc/session.txt'``。
    代码侧已把会话文件迁到 DATA_PATH，但降权后的存量目录仍要修一次属主。

    约束：/input 是宿主机挂载的业务卷，可能有几十万条目；只有 chown 控制目录，
    绝不对整卷 ``chown -R``，否则容器启动会长时间卡在改属主上。
    下载根也不能写死 /input：用户可以在配置里改 ``download_root``。
    """
    code = "\n".join(_code_lines(entrypoint_text))
    assert "repair_download_control_dirs" in code, (
        "没有下载器控制目录的属主修正函数"
    )
    assert ".aria2-rpc" in code, "修正逻辑没有覆盖 aria2 会话目录"
    assert ".baidu-netdisk-staging" in code, "修正逻辑没有覆盖百度网盘暂存目录"

    # chown -R 的目标只能是两类：固定的应用数据目录，或循环变量 $control_dir。
    # $control_dir 的唯一来源必须同时列出两个控制目录字面量——否则它可能是下载根本身。
    literal_targets = ("/app/data", "/app/config", '"$control_dir"')
    for line in code.splitlines():
        if "chown -R" not in line or "APP_UID" not in line:
            continue
        assert any(target in line for target in literal_targets), (
            f"chown -R 目标不在白名单内，可能波及整个业务卷: {line.strip()}"
        )
        assert not re.search(r'chown -R "\$APP_UID:\$APP_GID" "\$download_root"\s', line), (
            f"不要对下载根做递归 chown: {line.strip()}"
        )

    # $control_dir 必须在同一个字面量集合上迭代，不能让别处赋值污染它。
    loop_lines = [ln for ln in code.splitlines() if "for control_dir in" in ln]
    assert loop_lines, "没有找到 control_dir 的迭代来源"
    for line in loop_lines:
        assert ".aria2-rpc" in line and ".baidu-netdisk-staging" in line, (
            f"control_dir 只能来自两个控制目录，不能来自下载根本身: {line.strip()}"
        )
    assignments = [ln for ln in code.splitlines() if re.search(r'^\s*control_dir=', ln)]
    assert not assignments, (
        f"control_dir 不应被单独赋值，只能由 for 循环提供: {assignments[0].strip()}"
    )


def test_download_root_is_resolved_from_config(entrypoint_text: str) -> None:
    """下载根必须能读用户配置，而不是只认 /input。"""
    code = "\n".join(_code_lines(entrypoint_text))
    assert "resolve_download_roots" in code, "没有解析下载根的函数"
    assert re.search(r'CONFIG_PATH:-/app/config/config\.yaml', code), (
        "解析下载根时应使用 CONFIG_PATH，默认 /app/config/config.yaml"
    )
    assert "http_downloader" in code and "download_root" in code, (
        "解析下载根时必须读 http_downloader.download_root"
    )
    assert "input_path" in code, (
        "download_root 为空时必须以 storage.input_path 兜底（与后端 _download_root 一致）"
    )


def test_no_login_shell_for_single_string_command(entrypoint_text: str) -> None:
    """单字符串命令不能用 ``bash -lc``。

    降权后 uid=99 读不了 /root/.bash_profile，``-l``（login shell）会先报
    ``bash: /root/.bash_profile: Permission denied`` 再执行命令。实际踩到过。
    """
    code = "\n".join(_code_lines(entrypoint_text))
    assert "bash -lc" not in code, (
        "单字符串命令路径不能使用 bash -lc（login shell 会读 /root/.bash_profile）"
    )
