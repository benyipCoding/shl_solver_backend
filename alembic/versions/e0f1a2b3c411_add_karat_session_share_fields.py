"""add share_token and shared_at columns to karat_sessions table

Revision ID: e0f1a2b3c411
Revises: d9e0f1a2b310
Create Date: 2026-12-22 17:15:00.000000

"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa


# revision identifiers, used by Alembic.
revision: str = "e0f1a2b3c411"
down_revision: Union[str, None] = "d9e0f1a2b310"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.add_column(
        "karat_sessions",
        sa.Column("share_token", sa.String(length=64), nullable=True),
    )
    op.add_column(
        "karat_sessions",
        sa.Column("shared_at", sa.DateTime(timezone=True), nullable=True),
    )
    op.create_index(
        "ix_karat_sessions_share_token",
        "karat_sessions",
        ["share_token"],
        unique=True,
    )


def downgrade() -> None:
    op.drop_index("ix_karat_sessions_share_token", table_name="karat_sessions")
    op.drop_column("karat_sessions", "shared_at")
    op.drop_column("karat_sessions", "share_token")
