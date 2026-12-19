"""Add interview_language column to karat_sessions for Chinese/English mock modes.

Revision ID: f1a2b3c4d506
Revises: e8f1a2c3d405
"""
from alembic import op
import sqlalchemy as sa


revision = "f1a2b3c4d506"
down_revision = "e8f1a2c3d405"
branch_labels = None
depends_on = None


def upgrade():
    op.add_column(
        "karat_sessions",
        sa.Column(
            "interview_language",
            sa.String(length=10),
            nullable=False,
            server_default="en",
        ),
    )


def downgrade():
    op.drop_column("karat_sessions", "interview_language")
