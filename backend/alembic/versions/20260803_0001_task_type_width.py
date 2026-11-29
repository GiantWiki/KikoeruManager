"""加宽 tasks.type，容纳长任务类型。

``tasks.type`` 原为 ``VARCHAR(20)``，装不下 ``baidu_netdisk_download``(22)、
``circle_completion_refresh_selected``(34) 等长任务类型，TaskEngine 写快照时会被
PostgreSQL 以 ``StringDataRightTruncation`` 拒绝。这里统一加宽到 64，且只加宽不截断。

Revision ID: 20260803_0001_task_type_width
Revises: 20260802_0001_library_index_children_index_cleanup
Create Date: 2026-08-03
"""
from __future__ import annotations

from alembic import op
from sqlalchemy import text

revision = "20260803_0001_task_type_width"
down_revision = "20260802_0001_library_index_children_index_cleanup"
branch_labels = None
depends_on = None

# 与 app.models.database.TASK_TYPE_MAX_LENGTH 保持一致；迁移文件不 import 模型，
# 避免 Alembic 在旧代码快照上启动时被业务模型改动牵连。
_TASK_TYPE_MAX_LENGTH = 64
_LEGACY_TASK_TYPE_LENGTH = 20


def _table_exists(bind, table_name: str) -> bool:
    return bool(bind.execute(
        text("SELECT to_regclass(:name) IS NOT NULL"),
        {"name": table_name},
    ).scalar())


def _column_character_maximum_length(bind, table_name: str, column_name: str):
    return bind.execute(
        text(
            """
            SELECT character_maximum_length
              FROM information_schema.columns
             WHERE table_schema = current_schema()
               AND table_name = :table_name
               AND column_name = :column_name
            """
        ),
        {"table_name": table_name, "column_name": column_name},
    ).scalar()


def upgrade() -> None:
    bind = op.get_bind()
    if not _table_exists(bind, "tasks"):
        return
    current_length = _column_character_maximum_length(bind, "tasks", "type")
    if current_length is None:
        # 列不存在或已是 TEXT：不改写。
        return
    if int(current_length) >= _TASK_TYPE_MAX_LENGTH:
        return
    bind.execute(text(
        f"ALTER TABLE tasks ALTER COLUMN type TYPE VARCHAR({_TASK_TYPE_MAX_LENGTH})"
    ))


def downgrade() -> None:
    """降级只做受保护的收窄，绝不截断数据。

    回滚业务代码到仅使用短任务类型时，``tasks`` 里可能仍留有长类型快照。
    用 ``left(type, 20)`` 强制截断会把这些历史任务改写成不存在的通道，
    因此这里先检查是否存在超过旧上限的行：有则直接拒绝降级并提示清理方式，
    没有才安全收窄回 ``VARCHAR(20)``。
    """
    bind = op.get_bind()
    if not _table_exists(bind, "tasks"):
        return

    current_length = _column_character_maximum_length(bind, "tasks", "type")
    if current_length is None:
        return
    if int(current_length) <= _LEGACY_TASK_TYPE_LENGTH:
        return

    too_long_count = bind.execute(text(
        f"SELECT COUNT(*) FROM tasks "
        f"WHERE type IS NOT NULL AND length(type) > {_LEGACY_TASK_TYPE_LENGTH}"
    )).scalar()
    if int(too_long_count or 0) > 0:
        raise RuntimeError(
            "拒绝收窄 tasks.type 到 "
            f"VARCHAR({_LEGACY_TASK_TYPE_LENGTH})：仍有 {int(too_long_count)} 条任务类型超过该长度。"
            "截断会让重启恢复与任务中心血缘匹配到不存在的通道；"
            "请先清理这些历史任务记录，或保持当前 VARCHAR(64) 不回滚。"
        )

    bind.execute(text(
        f"ALTER TABLE tasks ALTER COLUMN type TYPE VARCHAR({_LEGACY_TASK_TYPE_LENGTH})"
    ))
