"""Grant Karat insights access independently of superuser and staff privileges."""

from alembic import op
import sqlalchemy as sa


revision = "c8a57e1249bd"
down_revision = "b7c9d4e1028a"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column(
        "user",
        sa.Column("is_karat_admin", sa.Boolean(), nullable=False, server_default=sa.false()),
    )


def downgrade() -> None:
    op.drop_column("user", "is_karat_admin")
