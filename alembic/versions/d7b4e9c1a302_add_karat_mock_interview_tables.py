"""Add Karat mock interview tables.

Revision ID: d7b4e9c1a302
Revises: c4e9f1a2b830
"""
from alembic import op
import sqlalchemy as sa


revision = "d7b4e9c1a302"
down_revision = "c4e9f1a2b830"
branch_labels = None
depends_on = None


def upgrade():
    op.create_table(
        "karat_question_sets",
        sa.Column("id", sa.Integer(), primary_key=True, autoincrement=True),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.func.now()),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("deleted_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("slug", sa.String(length=120), nullable=False),
        sa.Column("title", sa.String(length=255), nullable=False),
        sa.Column("domain", sa.String(length=50), nullable=False),
        sa.Column("level", sa.String(length=30), nullable=False),
        sa.Column("template_type", sa.String(length=50), nullable=False, server_default="standard_60"),
        sa.Column("blueprint_json", sa.JSON(), nullable=False),
        sa.Column("verification_status", sa.String(length=30), nullable=False, server_default="verified"),
        sa.Column("is_seeded", sa.Boolean(), nullable=False, server_default=sa.false()),
        sa.Column("created_by_user_id", sa.Integer(), nullable=True),
    )
    op.create_index("ix_karat_question_sets_slug", "karat_question_sets", ["slug"], unique=True)
    op.create_index("ix_karat_question_sets_domain", "karat_question_sets", ["domain"])
    op.create_index("ix_karat_question_sets_level", "karat_question_sets", ["level"])
    op.create_index("ix_karat_question_sets_verification_status", "karat_question_sets", ["verification_status"])

    op.create_table(
        "karat_sessions",
        sa.Column("id", sa.Integer(), primary_key=True, autoincrement=True),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.func.now()),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("deleted_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("session_uid", sa.String(length=36), nullable=False),
        sa.Column("user_id", sa.Integer(), nullable=False),
        sa.Column("question_set_id", sa.Integer(), sa.ForeignKey("karat_question_sets.id"), nullable=False),
        sa.Column("parent_session_id", sa.Integer(), sa.ForeignKey("karat_sessions.id"), nullable=True),
        sa.Column("domain", sa.String(length=50), nullable=False),
        sa.Column("level", sa.String(length=30), nullable=False),
        sa.Column("template_type", sa.String(length=50), nullable=False, server_default="standard_60"),
        sa.Column("mode", sa.String(length=30), nullable=False, server_default="practice"),
        sa.Column("accent", sa.String(length=20), nullable=False, server_default="us"),
        sa.Column("speech_rate", sa.String(length=20), nullable=False, server_default="normal"),
        sa.Column("language", sa.String(length=30), nullable=False, server_default="python"),
        sa.Column("interviewer_model_key", sa.String(length=100), nullable=False),
        sa.Column("evaluator_model_key", sa.String(length=100), nullable=False),
        sa.Column("phase", sa.String(length=30), nullable=False, server_default="LOBBY"),
        sa.Column("unlocked_part", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("discussion_index", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("duration_seconds", sa.Integer(), nullable=False, server_default="3600"),
        sa.Column("started_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("ended_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("hint_count", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("total_tokens", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("eval_task_id", sa.String(length=36), nullable=True),
        sa.Column("latest_code_by_part", sa.JSON(), nullable=False),
    )
    op.create_index("ix_karat_sessions_session_uid", "karat_sessions", ["session_uid"], unique=True)
    op.create_index("ix_karat_sessions_user_id", "karat_sessions", ["user_id"])
    op.create_index("ix_karat_sessions_question_set_id", "karat_sessions", ["question_set_id"])
    op.create_index("ix_karat_sessions_parent_session_id", "karat_sessions", ["parent_session_id"])
    op.create_index("ix_karat_sessions_phase", "karat_sessions", ["phase"])
    op.create_index("ix_karat_sessions_eval_task_id", "karat_sessions", ["eval_task_id"])

    op.create_table(
        "karat_transcript_turns",
        sa.Column("id", sa.Integer(), primary_key=True, autoincrement=True),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.func.now()),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("deleted_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("session_id", sa.Integer(), sa.ForeignKey("karat_sessions.id"), nullable=False),
        sa.Column("seq", sa.Integer(), nullable=False),
        sa.Column("role", sa.String(length=30), nullable=False),
        sa.Column("phase", sa.String(length=30), nullable=False),
        sa.Column("text", sa.Text(), nullable=False),
        sa.Column("hint_level", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("elapsed_seconds", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("latency_ms", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("token_count", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("meta_json", sa.JSON(), nullable=True),
    )
    op.create_index("ix_karat_transcript_turns_session_id", "karat_transcript_turns", ["session_id"])

    op.create_table(
        "karat_code_snapshots",
        sa.Column("id", sa.Integer(), primary_key=True, autoincrement=True),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.func.now()),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("deleted_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("session_id", sa.Integer(), sa.ForeignKey("karat_sessions.id"), nullable=False),
        sa.Column("part_number", sa.Integer(), nullable=False),
        sa.Column("language", sa.String(length=30), nullable=False),
        sa.Column("trigger_type", sa.String(length=30), nullable=False),
        sa.Column("code", sa.Text(), nullable=False),
        sa.Column("stdout", sa.Text(), nullable=False, server_default=""),
        sa.Column("stderr", sa.Text(), nullable=False, server_default=""),
        sa.Column("passed_tests", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("total_tests", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("test_details_json", sa.JSON(), nullable=True),
        sa.Column("runtime_ms", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("elapsed_seconds", sa.Integer(), nullable=False, server_default="0"),
    )
    op.create_index("ix_karat_code_snapshots_session_id", "karat_code_snapshots", ["session_id"])

    op.create_table(
        "karat_evaluations",
        sa.Column("id", sa.Integer(), primary_key=True, autoincrement=True),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.func.now()),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("deleted_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("session_id", sa.Integer(), sa.ForeignKey("karat_sessions.id"), nullable=False),
        sa.Column("karat_recommendation", sa.String(length=50), nullable=False),
        sa.Column("overall_score", sa.Float(), nullable=False),
        sa.Column("dimension_scores_json", sa.JSON(), nullable=False),
        sa.Column("part_breakdown_json", sa.JSON(), nullable=False),
        sa.Column("hidden_test_summary_json", sa.JSON(), nullable=False),
        sa.Column("english_diagnostics_json", sa.JSON(), nullable=False),
        sa.Column("executive_summary", sa.Text(), nullable=False),
        sa.Column("evaluator_model", sa.String(length=100), nullable=False),
    )
    op.create_index("ix_karat_evaluations_session_id", "karat_evaluations", ["session_id"], unique=True)


def downgrade():
    op.drop_index("ix_karat_evaluations_session_id", table_name="karat_evaluations")
    op.drop_table("karat_evaluations")
    op.drop_index("ix_karat_code_snapshots_session_id", table_name="karat_code_snapshots")
    op.drop_table("karat_code_snapshots")
    op.drop_index("ix_karat_transcript_turns_session_id", table_name="karat_transcript_turns")
    op.drop_table("karat_transcript_turns")
    op.drop_index("ix_karat_sessions_eval_task_id", table_name="karat_sessions")
    op.drop_index("ix_karat_sessions_phase", table_name="karat_sessions")
    op.drop_index("ix_karat_sessions_parent_session_id", table_name="karat_sessions")
    op.drop_index("ix_karat_sessions_question_set_id", table_name="karat_sessions")
    op.drop_index("ix_karat_sessions_user_id", table_name="karat_sessions")
    op.drop_index("ix_karat_sessions_session_uid", table_name="karat_sessions")
    op.drop_table("karat_sessions")
    op.drop_index("ix_karat_question_sets_verification_status", table_name="karat_question_sets")
    op.drop_index("ix_karat_question_sets_level", table_name="karat_question_sets")
    op.drop_index("ix_karat_question_sets_domain", table_name="karat_question_sets")
    op.drop_index("ix_karat_question_sets_slug", table_name="karat_question_sets")
    op.drop_table("karat_question_sets")
