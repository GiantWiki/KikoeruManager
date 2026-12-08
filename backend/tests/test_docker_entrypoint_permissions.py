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

def test_no_login_shell_for_single_string_command(entrypoint_text: str) -> None:
    """单字符串命令不能用 ``bash -lc``。

    降权后 uid=99 读不了 /root/.bash_profile，``-l``（login shell）会先报
    ``bash: /root/.bash_profile: Permission denied`` 再执行命令。实际踩到过。
    """
    code = "\n".join(_code_lines(entrypoint_text))
    assert "bash -lc" not in code, (
        "单字符串命令路径不能使用 bash -lc（login shell 会读 /root/.bash_profile）"
    )
