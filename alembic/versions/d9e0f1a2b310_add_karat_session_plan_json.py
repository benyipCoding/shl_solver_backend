"""add session_plan_json column to karat_sessions table

Revision ID: d9e0f1a2b310
Revises: c8d9e0f1a209
Create Date: 2026-12-22 17:00:00.000000

"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa


# revision identifiers, used by Alembic.
revision: str = "d9e0f1a2b310"
down_revision: Union[str, None] = "c8d9e0f1a209"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.add_column(
        "karat_sessions",
        sa.Column("session_plan_json", sa.JSON(), nullable=True),
    )


def downgrade() -> None:
    op.drop_column("karat_sessions", "session_plan_json")
