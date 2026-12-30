"""SQLAlchemy ORM models for the Karat Mock Interview module."""
import enum
import uuid
from sqlalchemy import (
    Boolean,
    CheckConstraint,
    Column,
    Date,
    DateTime,
    Float,
    ForeignKey,
    Index,
    Integer,
    JSON,
    String,
    Text,
    false,
    func,
    text,
    true,
)
from app.models.base import Base
from app.models.mixins import TimestampMixin


class KaratPhase(str, enum.Enum):
    LOBBY = "LOBBY"
    INTRO = "INTRO"
    DISCUSSION = "DISCUSSION"
    CODING_P1 = "CODING_P1"
    CODING_P2 = "CODING_P2"
    CODING_P3 = "CODING_P3"
    WRAP_UP = "WRAP_UP"
    EVALUATING = "EVALUATING"
    COMPLETED = "COMPLETED"
    ABANDONED = "ABANDONED"


class KaratQuestionSet(Base, TimestampMixin):
    __tablename__ = "karat_question_sets"

    slug = Column(String(120), unique=True, index=True, nullable=False)
    title = Column(String(255), nullable=False)
    domain = Column(String(50), index=True, nullable=False)  # backend | frontend
    level = Column(String(30), index=True, nullable=False)  # junior | mid | senior
    template_type = Column(String(50), default="standard_60", nullable=False)
    blueprint_json = Column(JSON, nullable=False)
    verification_status = Column(
        String(30), default="verified", index=True, nullable=False
    )  # pending | verified | failed
    is_seeded = Column(Boolean, default=False, nullable=False)
    created_by_user_id = Column(Integer, nullable=True)


class KaratSession(Base, TimestampMixin):
    __tablename__ = "karat_sessions"

    session_uid = Column(
        String(36),
        default=lambda: str(uuid.uuid4()),
        unique=True,
        index=True,
        nullable=False,
    )
    user_id = Column(Integer, index=True, nullable=False)
    question_set_id = Column(
        Integer, ForeignKey("karat_question_sets.id"), index=True, nullable=False
    )
    parent_session_id = Column(
        Integer, ForeignKey("karat_sessions.id"), index=True, nullable=True
    )

    domain = Column(String(50), nullable=False)
    level = Column(String(30), nullable=False)
    template_type = Column(String(50), default="standard_60", nullable=False)
    interview_language = Column(String(10), default="en", nullable=False)  # en | zh
    mode = Column(String(30), default="practice", nullable=False)  # practice | exam
    coding_style = Column(
        String(30), default="greenfield", server_default="greenfield", nullable=False
    )  # greenfield | debug_modify
    accent = Column(String(20), default="us", nullable=False)
    speech_rate = Column(String(20), default="normal", nullable=False)
    language = Column(String(30), default="python", nullable=False)

    interviewer_model_key = Column(String(100), nullable=False)
    evaluator_model_key = Column(String(100), nullable=False)

    phase = Column(String(30), default=KaratPhase.LOBBY.value, index=True, nullable=False)
    unlocked_part = Column(Integer, default=0, nullable=False)  # 0..3
    discussion_index = Column(Integer, default=0, nullable=False)
    duration_seconds = Column(Integer, default=3600, nullable=False)

    started_at = Column(DateTime(timezone=True), nullable=True)
    ended_at = Column(DateTime(timezone=True), nullable=True)

    hint_count = Column(Integer, default=0, nullable=False)
    total_tokens = Column(Integer, default=0, nullable=False)
    eval_task_id = Column(String(36), index=True, nullable=True)
    latest_code_by_part = Column(JSON, default=dict, nullable=False)
    session_plan_json = Column(JSON, nullable=True)
    share_token = Column(String(64), unique=True, index=True, nullable=True)
    shared_at = Column(DateTime(timezone=True), nullable=True)


class KaratQuotaResetRequest(Base, TimestampMixin):
    __tablename__ = "karat_quota_reset_requests"
    __table_args__ = (
        CheckConstraint("status IN ('pending', 'approved', 'rejected')", name="ck_karat_reset_status"),
        CheckConstraint(
            "(status = 'approved') = (approved_after_id IS NOT NULL)", name="ck_karat_reset_boundary",
        ),
        Index("ix_karat_reset_user_day", "user_id", "quota_date", "id"),
        Index("ix_karat_reset_queue", "status", "quota_date", "id"),
        Index(
            "uq_karat_reset_pending", "user_id", "quota_date", unique=True,
            postgresql_where=text("status = 'pending'"), sqlite_where=text("status = 'pending'"),
        ),
    )

    user_id = Column(Integer, ForeignKey("user.id", ondelete="CASCADE"), nullable=False)
    quota_date = Column(Date, nullable=False)
    sessions_today = Column(Integer, nullable=False)
    status = Column(String(12), nullable=False, default="pending", server_default="pending")
    reviewed_by = Column(Integer, ForeignKey("user.id", ondelete="SET NULL"))
    reviewed_at = Column(DateTime(timezone=True))
    # Last existing session at approval. Never edit or remove the user's exam history.
    approved_after_id = Column(Integer)
    read_at = Column(DateTime(timezone=True))


class KaratTranscriptTurn(Base, TimestampMixin):
    __tablename__ = "karat_transcript_turns"

    session_id = Column(
        Integer, ForeignKey("karat_sessions.id"), index=True, nullable=False
    )
    seq = Column(Integer, nullable=False)
    role = Column(String(30), nullable=False)  # interviewer | candidate | system_event
    phase = Column(String(30), nullable=False)
    text = Column(Text, nullable=False)
    hint_level = Column(Integer, default=0, nullable=False)
    elapsed_seconds = Column(Integer, default=0, nullable=False)
    latency_ms = Column(Integer, default=0, nullable=False)
    token_count = Column(Integer, default=0, nullable=False)
    meta_json = Column(JSON, nullable=True)


class KaratCodeSnapshot(Base, TimestampMixin):
    __tablename__ = "karat_code_snapshots"

    session_id = Column(
        Integer, ForeignKey("karat_sessions.id"), index=True, nullable=False
    )
    part_number = Column(Integer, nullable=False)
    language = Column(String(30), nullable=False)
    trigger_type = Column(String(30), nullable=False)  # auto | run | submit | final
    code = Column(Text, nullable=False)
    stdout = Column(Text, default="", nullable=False)
    stderr = Column(Text, default="", nullable=False)
    passed_tests = Column(Integer, default=0, nullable=False)
    total_tests = Column(Integer, default=0, nullable=False)
    test_details_json = Column(JSON, nullable=True)
    runtime_ms = Column(Integer, default=0, nullable=False)
    elapsed_seconds = Column(Integer, default=0, nullable=False)


class KaratEvaluation(Base, TimestampMixin):
    __tablename__ = "karat_evaluations"

    session_id = Column(
        Integer, ForeignKey("karat_sessions.id"), unique=True, index=True, nullable=False
    )
    karat_recommendation = Column(String(50), nullable=False)
    overall_score = Column(Float, nullable=False)
    dimension_scores_json = Column(JSON, nullable=False)
    part_breakdown_json = Column(JSON, nullable=False)
    hidden_test_summary_json = Column(JSON, nullable=False)
    english_diagnostics_json = Column(JSON, nullable=False)
    debrief_json = Column(JSON, nullable=True)
    debrief_chat_json = Column(JSON, nullable=True)
    executive_summary = Column(Text, nullable=False)
    evaluator_model = Column(String(100), nullable=False)


class KaratDepartment(Base, TimestampMixin):
    __tablename__ = "karat_departments"

    name = Column(String(120), nullable=False)
    description = Column(String(255), nullable=True)
    sort_order = Column(Integer, default=0, server_default="0", nullable=False)
    is_active = Column(Boolean, default=True, server_default=true(), nullable=False)

    __table_args__ = (Index("ix_karat_departments_name", func.lower(name), unique=True),)


class KaratUserProfile(Base, TimestampMixin):
    __tablename__ = "karat_user_profiles"
    __table_args__ = (
        CheckConstraint("spm_user_id <> user_id", name="ck_karat_profile_not_own_spm"),
    )

    user_id = Column(
        Integer,
        ForeignKey("user.id", ondelete="CASCADE"),
        unique=True,
        index=True,
        nullable=False,
    )
    real_name = Column(String(100), index=True, nullable=True)
    phone = Column(String(30), index=True, nullable=True)
    employee_id = Column(String(64), index=True, nullable=True)
    department_id = Column(
        Integer,
        ForeignKey("karat_departments.id", ondelete="SET NULL"),
        index=True,
        nullable=True,
    )
    spm_user_id = Column(
        Integer,
        ForeignKey("user.id", ondelete="SET NULL"),
        index=True,
        nullable=True,
    )
    is_exam_banned = Column(
        Boolean,
        default=False,
        server_default=false(),
        index=True,
        nullable=False,
    )
    exam_ban_reason = Column(String(255), nullable=True)
    exam_banned_at = Column(DateTime(timezone=True), nullable=True)
    exam_banned_by_id = Column(
        Integer,
        ForeignKey("user.id", ondelete="SET NULL"),
        nullable=True,
    )


class KaratExamBanLog(Base, TimestampMixin):
    __tablename__ = "karat_exam_ban_logs"
    __table_args__ = (
        CheckConstraint("action IN ('ban', 'unban')", name="ck_karat_exam_ban_action"),
        Index("ix_karat_exam_ban_logs_target", "target_user_id", "id"),
        Index("ix_karat_exam_ban_logs_operator", "operator_user_id", "id"),
    )

    target_user_id = Column(
        Integer,
        ForeignKey("user.id", ondelete="CASCADE"),
        nullable=False,
    )
    operator_user_id = Column(
        Integer,
        ForeignKey("user.id", ondelete="SET NULL"),
        nullable=True,
    )
    operator_name_snapshot = Column(String(160), nullable=False)
    operator_role_snapshot = Column(String(32), nullable=False)
    action = Column(String(16), nullable=False)
    reason = Column(String(255), nullable=True)
