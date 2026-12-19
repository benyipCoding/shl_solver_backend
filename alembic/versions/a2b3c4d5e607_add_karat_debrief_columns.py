"""add karat debrief coaching and chat columns to karat_evaluations

Revision ID: a2b3c4d5e607
Revises: f1a2b3c4d506
Create Date: 2026-12-19 21:55:00.000000

"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa


# revision identifiers, used by Alembic.
revision: str = "a2b3c4d5e607"
down_revision: Union[str, None] = "f1a2b3c4d506"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.add_column(
        "karat_evaluations",
        sa.Column("debrief_json", sa.JSON(), nullable=True),
    )
    op.add_column(
        "karat_evaluations",
        sa.Column("debrief_chat_json", sa.JSON(), nullable=True),
    )


def downgrade() -> None:
    op.drop_column("karat_evaluations", "debrief_chat_json")
    op.drop_column("karat_evaluations", "debrief_json")
