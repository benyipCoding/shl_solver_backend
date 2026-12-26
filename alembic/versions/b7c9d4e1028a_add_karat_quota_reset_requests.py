"""Track requests for additional Karat exams and their review and notification status."""

from alembic import op
import sqlalchemy as sa

revision = "b7c9d4e1028a"
down_revision = "a62bd70e913f"
branch_labels = None
depends_on = None

TABLE = "karat_quota_reset_requests"


def upgrade() -> None:
    op.create_table(
        TABLE,
        sa.Column("id", sa.Integer(), primary_key=True),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.func.now()),
        sa.Column("updated_at", sa.DateTime(timezone=True)),
        sa.Column("deleted_at", sa.DateTime(timezone=True)),
        sa.Column("user_id", sa.Integer(), sa.ForeignKey("user.id", ondelete="CASCADE"), nullable=False),
        sa.Column("quota_date", sa.Date(), nullable=False),
        sa.Column("sessions_today", sa.Integer(), nullable=False),
        sa.Column("status", sa.String(12), nullable=False, server_default="pending"),
        sa.Column("reviewed_by", sa.Integer(), sa.ForeignKey("user.id", ondelete="SET NULL")),
        sa.Column("reviewed_at", sa.DateTime(timezone=True)),
        sa.Column("approved_after_id", sa.Integer()),
        sa.Column("read_at", sa.DateTime(timezone=True)),
        sa.CheckConstraint("status IN ('pending', 'approved', 'rejected')", name="ck_karat_reset_status"),
        sa.CheckConstraint(
            "(status = 'approved') = (approved_after_id IS NOT NULL)", name="ck_karat_reset_boundary",
        ),
    )
    op.create_index("ix_karat_quota_reset_requests_id", TABLE, ["id"])
    op.create_index("ix_karat_reset_user_day", TABLE, ["user_id", "quota_date", "id"])
    op.create_index("ix_karat_reset_queue", TABLE, ["status", "quota_date", "id"])
    op.create_index(
        "uq_karat_reset_pending", TABLE, ["user_id", "quota_date"], unique=True,
        postgresql_where=sa.text("status = 'pending'"), sqlite_where=sa.text("status = 'pending'"),
    )


def downgrade() -> None:
    op.drop_table(TABLE)
