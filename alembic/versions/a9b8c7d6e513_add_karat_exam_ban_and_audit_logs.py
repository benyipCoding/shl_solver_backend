"""Add Karat candidate exam ban fields and immutable operator audit log table.

Revision ID: a9b8c7d6e513
Revises: f4a5b6c7d812
Create Date: 2026-12-30 23:05:00.000000
"""
from alembic import op
import sqlalchemy as sa


revision = "a9b8c7d6e513"
down_revision = "f4a5b6c7d812"
branch_labels = None
depends_on = None


def upgrade() -> None:
    with op.batch_alter_table("karat_user_profiles") as batch_op:
        batch_op.add_column(
            sa.Column("is_exam_banned", sa.Boolean(), nullable=False, server_default=sa.false())
        )
        batch_op.add_column(sa.Column("exam_ban_reason", sa.String(length=255), nullable=True))
        batch_op.add_column(sa.Column("exam_banned_at", sa.DateTime(timezone=True), nullable=True))
        batch_op.add_column(sa.Column("exam_banned_by_id", sa.Integer(), nullable=True))
        batch_op.create_foreign_key(
            "fk_karat_user_profiles_exam_banned_by_id",
            "user",
            ["exam_banned_by_id"],
            ["id"],
            ondelete="SET NULL",
        )
        batch_op.create_index("ix_karat_user_profiles_is_exam_banned", ["is_exam_banned"])

    op.create_table(
        "karat_exam_ban_logs",
        sa.Column("id", sa.Integer(), primary_key=True),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.func.now()),
        sa.Column("updated_at", sa.DateTime(timezone=True)),
        sa.Column("deleted_at", sa.DateTime(timezone=True)),
        sa.Column(
            "target_user_id",
            sa.Integer(),
            sa.ForeignKey("user.id", ondelete="CASCADE"),
            nullable=False,
        ),
        sa.Column(
            "operator_user_id",
            sa.Integer(),
            sa.ForeignKey("user.id", ondelete="SET NULL"),
            nullable=True,
        ),
        sa.Column("operator_name_snapshot", sa.String(length=160), nullable=False),
        sa.Column("operator_role_snapshot", sa.String(length=32), nullable=False),
        sa.Column("action", sa.String(length=16), nullable=False),
        sa.Column("reason", sa.String(length=255), nullable=True),
        sa.CheckConstraint("action IN ('ban', 'unban')", name="ck_karat_exam_ban_action"),
    )
    op.create_index("ix_karat_exam_ban_logs_id", "karat_exam_ban_logs", ["id"])
    op.create_index(
        "ix_karat_exam_ban_logs_target", "karat_exam_ban_logs", ["target_user_id", "id"]
    )
    op.create_index(
        "ix_karat_exam_ban_logs_operator", "karat_exam_ban_logs", ["operator_user_id", "id"]
    )


def downgrade() -> None:
    op.drop_table("karat_exam_ban_logs")
    with op.batch_alter_table("karat_user_profiles") as batch_op:
        batch_op.drop_index("ix_karat_user_profiles_is_exam_banned")
        batch_op.drop_constraint("fk_karat_user_profiles_exam_banned_by_id", type_="foreignkey")
        batch_op.drop_column("exam_banned_by_id")
        batch_op.drop_column("exam_banned_at")
        batch_op.drop_column("exam_ban_reason")
        batch_op.drop_column("is_exam_banned")
