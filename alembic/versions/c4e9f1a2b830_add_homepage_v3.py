"""Allow homepage V3 in homepage_config.active_version check constraint.

Revision ID: c4e9f1a2b830
Revises: a31f6c8d902e
"""
from alembic import op
import sqlalchemy as sa

revision = "c4e9f1a2b830"
down_revision = "a31f6c8d902e"
branch_labels = None
depends_on = None


def _replace_version_constraint(allowed_sql: str):
    bind = op.get_bind()
    if bind.dialect.name == "sqlite":
        with op.batch_alter_table("homepage_config", recreate="always") as batch_op:
            batch_op.drop_constraint("ck_homepage_version", type_="check")
            batch_op.create_check_constraint("ck_homepage_version", allowed_sql)
    elif bind.dialect.name == "postgresql":
        op.execute(sa.text("ALTER TABLE homepage_config DROP CONSTRAINT IF EXISTS ck_homepage_version"))
        op.create_check_constraint("ck_homepage_version", "homepage_config", allowed_sql)
    else:
        op.drop_constraint("ck_homepage_version", "homepage_config", type_="check")
        op.create_check_constraint("ck_homepage_version", "homepage_config", allowed_sql)


def upgrade():
    _replace_version_constraint("active_version IN (1, 2, 3)")


def downgrade():
    op.execute(sa.text("UPDATE homepage_config SET active_version = 1 WHERE active_version = 3"))
    _replace_version_constraint("active_version IN (1, 2)")
