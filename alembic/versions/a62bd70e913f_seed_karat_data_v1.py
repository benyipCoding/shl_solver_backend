"""Seed ten bilingual Karat Data question sets.

Revision ID: a62bd70e913f
Revises: e0f1a2b3c411
"""

import json

import sqlalchemy as sa
from sqlalchemy.dialects.postgresql import insert

from alembic import op
from app.services.karat.seed_data_v1 import DATA_SEED_SETS

revision = "a62bd70e913f"
down_revision = "e0f1a2b3c411"
branch_labels = None
depends_on = None


def upgrade() -> None:
    # Use the frozen release, not the live registry or today's ORM model.
    sets = sa.table(
        "karat_question_sets",
        sa.column("slug", sa.String),
        sa.column("title", sa.String),
        sa.column("domain", sa.String),
        sa.column("level", sa.String),
        sa.column("template_type", sa.String),
        sa.column("blueprint_json", sa.JSON),
        sa.column("verification_status", sa.String),
        sa.column("is_seeded", sa.Boolean),
    )
    rows = []
    for item in DATA_SEED_SETS:
        # Render JSON as ASCII escapes for offline SQL on non-UTF-8 consoles.
        blueprint = json.dumps(item["blueprint"])
        rows.append(
            {
                **{key: item[key] for key in ("slug", "title", "domain", "level", "template_type")},
                "blueprint_json": sa.cast(sa.literal(blueprint, sa.Text()), sa.JSON),
                "verification_status": "verified",
                "is_seeded": True,
            }
        )
    # The first lobby request may have initialized some sets before deployment
    # reaches this step. Preserve IDs, existing custom rows and session links.
    op.execute(insert(sets).values(rows).on_conflict_do_nothing(index_elements=["slug"]))


def downgrade() -> None:
    # Additive catalog data may already be referenced by interviews, or may have
    # predated this revision. Rolling back application code must not erase it.
    pass
