"""Add Karat departments and candidate/SPM user profile tables.

Revision ID: f4a5b6c7d812
Revises: c8a57e1249bd
Create Date: 2026-12-29 21:35:00.000000
"""
from alembic import op
import sqlalchemy as sa


revision = "f4a5b6c7d812"
down_revision = "c8a57e1249bd"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "karat_departments",
        sa.Column("id", sa.Integer(), primary_key=True),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.func.now()),
        sa.Column("updated_at", sa.DateTime(timezone=True)),
        sa.Column("deleted_at", sa.DateTime(timezone=True)),
        sa.Column("name", sa.String(length=120), nullable=False),
        sa.Column("description", sa.String(length=255), nullable=True),
        sa.Column("sort_order", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("is_active", sa.Boolean(), nullable=False, server_default=sa.true()),
    )
    op.create_index("ix_karat_departments_id", "karat_departments", ["id"])
    op.create_index(
        "ix_karat_departments_name", "karat_departments", [sa.text("lower(name)")], unique=True
    )

    op.create_table(
        "karat_user_profiles",
        sa.Column("id", sa.Integer(), primary_key=True),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.func.now()),
        sa.Column("updated_at", sa.DateTime(timezone=True)),
        sa.Column("deleted_at", sa.DateTime(timezone=True)),
        sa.Column(
            "user_id",
            sa.Integer(),
            sa.ForeignKey("user.id", ondelete="CASCADE"),
            nullable=False,
        ),
        sa.Column("real_name", sa.String(length=100), nullable=True),
        sa.Column("phone", sa.String(length=30), nullable=True),
        sa.Column("employee_id", sa.String(length=64), nullable=True),
        sa.Column(
            "department_id",
            sa.Integer(),
            sa.ForeignKey("karat_departments.id", ondelete="SET NULL"),
            nullable=True,
        ),
        sa.Column(
            "spm_user_id",
            sa.Integer(),
            sa.ForeignKey("user.id", ondelete="SET NULL"),
            nullable=True,
        ),
        sa.CheckConstraint("spm_user_id <> user_id", name="ck_karat_profile_not_own_spm"),
    )
    op.create_index("ix_karat_user_profiles_id", "karat_user_profiles", ["id"])
    op.create_index("ix_karat_user_profiles_user_id", "karat_user_profiles", ["user_id"], unique=True)
    op.create_index("ix_karat_user_profiles_real_name", "karat_user_profiles", ["real_name"])
    op.create_index("ix_karat_user_profiles_phone", "karat_user_profiles", ["phone"])
    op.create_index("ix_karat_user_profiles_employee_id", "karat_user_profiles", ["employee_id"])
    op.create_index("ix_karat_user_profiles_department_id", "karat_user_profiles", ["department_id"])
    op.create_index("ix_karat_user_profiles_spm_user_id", "karat_user_profiles", ["spm_user_id"])


def downgrade() -> None:
    op.drop_table("karat_user_profiles")
    op.drop_table("karat_departments")
