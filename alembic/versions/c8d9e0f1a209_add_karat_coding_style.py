"""add coding_style column to karat_sessions table

Revision ID: c8d9e0f1a209
Revises: b3c4d5e6f708
Create Date: 2026-12-22 15:20:00.000000

"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa


# revision identifiers, used by Alembic.
revision: str = "c8d9e0f1a209"
down_revision: Union[str, None] = "b3c4d5e6f708"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.add_column(
        "karat_sessions",
        sa.Column(
            "coding_style",
            sa.String(length=30),
            nullable=False,
            server_default="greenfield",
        ),
    )


def downgrade() -> None:
    op.drop_column("karat_sessions", "coding_style")
