"""Add gemini-4-hydrogen and gemini-4-neon to llms table.

Revision ID: e8f1a2c3d405
Revises: d7b4e9c1a302
"""
from alembic import op
import sqlalchemy as sa


revision = "e8f1a2c3d405"
down_revision = "d7b4e9c1a302"
branch_labels = None
depends_on = None

NEW_MODELS = (
    (
        "gemini-4-hydrogen",
        "Gemini 4 Hydrogen",
        "高效 · 20点",
        "Gemini 4 高效主力模型，适合低延迟实时对话与日常编码，每次分析 20 算力点数。",
    ),
    (
        "gemini-4-neon",
        "Gemini 4 Neon",
        "代码强推理 · 40点",
        "Gemini 4 代码与深度评估主力模型，适合 Karat 深度评级、出题与复杂解题，每次分析 40 算力点数。",
    ),
)

llms = sa.table(
    "llms",
    sa.column("id", sa.Integer),
    sa.column("key", sa.String),
    sa.column("name", sa.String),
    sa.column("tag", sa.String),
    sa.column("desc", sa.Text),
    sa.column("enabled", sa.Boolean),
)


def upgrade():
    db = op.get_bind()
    for key, name, tag, desc in NEW_MODELS:
        values = dict(name=name, tag=tag, desc=desc, enabled=True)
        existing_id = db.scalar(sa.select(llms.c.id).where(llms.c.key == key))
        if existing_id is None:
            db.execute(llms.insert().values(key=key, **values))
        else:
            db.execute(llms.update().where(llms.c.id == existing_id).values(**values))


def downgrade():
    db = op.get_bind()
    keys = [row[0] for row in NEW_MODELS]
    db.execute(llms.update().where(llms.c.key.in_(keys)).values(enabled=False))
