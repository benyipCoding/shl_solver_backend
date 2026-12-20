"""add can_use_karat_autopilot permission column to user table

Revision ID: b3c4d5e6f708
Revises: a2b3c4d5e607
Create Date: 2026-12-20 15:15:00.000000

"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa


# revision identifiers, used by Alembic.
revision: str = "b3c4d5e6f708"
down_revision: Union[str, None] = "a2b3c4d5e607"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.add_column(
        "user",
        sa.Column(
            "can_use_karat_autopilot",
            sa.Boolean(),
            nullable=False,
            server_default=sa.false(),
        ),
    )


def downgrade() -> None:
    op.drop_column("user", "can_use_karat_autopilot")
