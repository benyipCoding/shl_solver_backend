"""Pydantic schemas for CMS Karat analytics and session inspection."""
from __future__ import annotations

from datetime import date, datetime
from typing import Any, Literal, Optional
from pydantic import BaseModel, Field

from app.schemas.admin import PaginationMeta
from app.schemas.karat import KaratSpmOption, KaratUserProfileData


class KaratFunnelStep(BaseModel):
    key: str
    label: str
    count: int
    rate: float  # percentage 0..100 relative to total_sessions


class KaratDomainStat(BaseModel):
    domain: str
    sessions: int
    completed: int
    completion_rate: float
    avg_score: Optional[float] = None
    avg_hints: float = 0.0


class KaratBreakdownBucket(BaseModel):
    key: str
    label: str
    count: int
    percentage: float


class KaratDailyPoint(BaseModel):
    date: str  # YYYY-MM-DD
    started: int
    completed: int
    avg_score: Optional[float] = None


class KaratAdminLearnerIdentity(BaseModel):
    user_id: int
    username: str
    email: str
    real_name: Optional[str] = None
    phone: Optional[str] = None
    employee_id: Optional[str] = None
    department_id: Optional[int] = None
    department_name: Optional[str] = None
    spm_user_id: Optional[int] = None
    spm_display_name: Optional[str] = None
    is_exam_banned: bool = False
    exam_ban_reason: Optional[str] = None
    exam_banned_at: Optional[datetime] = None
    exam_banned_by_user_id: Optional[int] = None
    exam_banned_by_name: Optional[str] = None


class KaratTopLearnerItem(KaratAdminLearnerIdentity):
    total_sessions: int
    completed_sessions: int
    best_score: Optional[float] = None
    latest_score: Optional[float] = None
    score_lift: Optional[float] = None
    zh_sessions: int = 0
    en_sessions: int = 0
    debrief_questions: int = 0
    last_active_at: Optional[datetime] = None


class KaratRecentCoachQuestionItem(KaratAdminLearnerIdentity):
    session_uid: str
    domain: str
    question_title: str
    question: str
    created_at: Optional[str] = None


class KaratAdminOverviewResponse(BaseModel):
    days: Optional[int] = None
    # Core North-Star KPIs
    total_sessions: int = 0
    unique_users: int = 0
    completed_sessions: int = 0
    active_sessions: int = 0
    abandoned_sessions: int = 0
    stalled_sessions: int = 0
    completion_rate: float = 0.0
    avg_score: Optional[float] = None
    pass_rate: float = 0.0  # Fast Track + Invite to Next Round among evaluated
    redo_sessions: int = 0
    redo_rate: float = 0.0
    redo_avg_delta: Optional[float] = None
    avg_latency_ms: Optional[int] = None
    p95_latency_ms: Optional[int] = None
    latency_is_legacy: bool = False
    debrief_adopted_sessions: int = 0
    debrief_adoption_rate: float = 0.0
    debrief_chat_messages_total: int = 0
    total_tokens: int = 0
    avg_tokens_per_session: int = 0
    # Friction & Reliability Signals
    failed_eval_tasks: int = 0
    failed_gen_tasks: int = 0
    high_hint_sessions: int = 0
    high_latency_sessions: int = 0
    zero_code_run_coding_sessions: int = 0
    ai_assisted_sessions: int = 0
    external_integrity_alert_sessions: int = 0
    # Analytics Breakdowns
    funnel: list[KaratFunnelStep] = Field(default_factory=list)
    dimension_averages: dict[str, float] = Field(default_factory=dict)
    domain_stats: list[KaratDomainStat] = Field(default_factory=list)
    recommendation_breakdown: list[KaratBreakdownBucket] = Field(default_factory=list)
    interview_language_breakdown: list[KaratBreakdownBucket] = Field(default_factory=list)
    mode_breakdown: list[KaratBreakdownBucket] = Field(default_factory=list)
    coding_style_breakdown: list[KaratBreakdownBucket] = Field(default_factory=list)
    programming_language_breakdown: list[KaratBreakdownBucket] = Field(default_factory=list)
    daily_trend: list[KaratDailyPoint] = Field(default_factory=list)
    top_learners: list[KaratTopLearnerItem] = Field(default_factory=list)
    recent_coach_questions: list[KaratRecentCoachQuestionItem] = Field(default_factory=list)


class KaratAdminSessionItem(KaratAdminLearnerIdentity):
    session_uid: str
    question_set_id: int
    question_title: str
    domain: str
    level: str
    template_type: str
    interview_language: str
    mode: str
    coding_style: str = "greenfield"
    language: str
    phase: str
    unlocked_part: int
    hint_count: int
    ai_assist_count: int = 0
    ai_assist_answer_count: int = 0
    ai_assist_code_count: int = 0
    ai_assisted_parts: list[int] = Field(default_factory=list)
    integrity_level: str = "high"  # high | medium | low
    integrity_label: str = "独立专注完成（高参考含金量）"
    away_count: int = 0
    away_total_seconds: int = 0
    away_max_seconds: int = 0
    external_paste_count: int = 0
    external_paste_max_chars: int = 0
    prompt_copy_count: int = 0
    suspicious_chain_count: int = 0
    total_tokens: int
    turn_count: int
    code_run_count: int
    avg_latency_ms: Optional[int] = None
    max_latency_ms: Optional[int] = None
    latency_is_legacy: bool = False
    duration_used_seconds: int = 0
    karat_recommendation: Optional[str] = None
    overall_score: Optional[float] = None
    debrief_question_count: int = 0
    is_redo: bool = False
    parent_session_uid: Optional[str] = None
    eval_task_status: Optional[str] = None
    eval_task_error: Optional[str] = None
    is_stalled: bool = False
    friction_flags: list[str] = Field(default_factory=list)
    interviewer_model_key: str
    evaluator_model_key: str
    is_shared: bool = False
    share_token: Optional[str] = None
    shared_at: Optional[datetime] = None
    created_at: Optional[datetime] = None
    started_at: Optional[datetime] = None
    ended_at: Optional[datetime] = None


class KaratAdminSessionListResponse(BaseModel):
    items: list[KaratAdminSessionItem]
    pagination: PaginationMeta


class KaratAdminTranscriptTurn(BaseModel):
    seq: int
    role: str
    phase: str
    text: str
    hint_level: int = 0
    elapsed_seconds: int = 0
    latency_ms: int = 0
    latency_is_legacy: bool = False
    first_text_ms: Optional[int] = None
    first_audio_ms: Optional[int] = None
    stt_ms: Optional[int] = None
    total_stream_ms: Optional[int] = None
    token_count: int = 0
    ctrl_action: Optional[str] = None
    ai_assisted: bool = False
    ai_assist_quality: Optional[str] = None
    ai_assist_source: Optional[str] = None
    created_at: Optional[datetime] = None


class KaratAdminCodeSnapshot(BaseModel):
    id: int
    part_number: int
    language: str
    trigger_type: str
    code: str
    stdout: str = ""
    stderr: str = ""
    passed_tests: int = 0
    total_tests: int = 0
    runtime_ms: int = 0
    elapsed_seconds: int = 0
    ai_assisted: bool = False
    ai_assist_quality: Optional[str] = None
    ai_assist_source: Optional[str] = None
    created_at: Optional[datetime] = None


class KaratAdminIntegrityEvent(BaseModel):
    seq: int
    event_type: str  # window_away | external_paste | code_burst | prompt_copy | ai_assist_answer | ai_assist_code
    phase: str
    part_number: Optional[int] = None
    elapsed_seconds: int = 0
    duration_ms: int = 0
    char_count: int = 0
    line_count: int = 0
    reason: Optional[str] = None
    target: Optional[str] = None
    summary: str = ""
    preview: Optional[str] = None
    created_at: Optional[datetime] = None


class KaratAdminSessionDetailResponse(BaseModel):
    session: KaratAdminSessionItem
    accent: str
    speech_rate: str
    duration_seconds: int
    latest_code_by_part: dict[str, str] = Field(default_factory=dict)
    evaluation: Optional[dict[str, Any]] = None
    parent_comparison: Optional[dict[str, Any]] = None
    transcript: list[KaratAdminTranscriptTurn] = Field(default_factory=list)
    code_snapshots: list[KaratAdminCodeSnapshot] = Field(default_factory=list)
    integrity_events: list[KaratAdminIntegrityEvent] = Field(default_factory=list)
    suspicious_chains: list[str] = Field(default_factory=list)


class KaratAdminResetItem(BaseModel):
    id: int
    user_id: int
    username: str
    email: str
    real_name: Optional[str] = None
    employee_id: Optional[str] = None
    department_name: Optional[str] = None
    spm_display_name: Optional[str] = None
    is_exam_banned: bool = False
    quota_date: date
    sessions_today: int
    status: Literal["pending", "approved", "rejected", "expired"]
    created_at: datetime
    reviewed_at: datetime | None
    reviewer_username: str | None


class KaratAdminResetList(BaseModel):
    items: list[KaratAdminResetItem]
    pending_count: int
    total: int
    page: int
    page_size: int


class KaratAdminResetDecision(BaseModel):
    decision: Literal["approved", "rejected"]


class KaratAdminQuestionSetItem(BaseModel):
    id: int
    slug: str
    title: str
    title_zh: str = ""
    domain: str
    level: str
    template_type: str
    is_seeded: bool
    verification_status: str
    supported_languages: list[str] = Field(default_factory=list)
    creator_username: Optional[str] = None
    sessions_count: int = 0
    completed_count: int = 0
    completion_rate: float = 0.0
    avg_score: Optional[float] = None
    avg_hints: Optional[float] = None
    avg_unlocked_part: Optional[float] = None
    created_at: Optional[datetime] = None


class KaratAdminQuestionSetUpdateRequest(BaseModel):
    verification_status: Literal["verified", "disabled"]


class KaratMaintenanceRequest(BaseModel):
    action: Literal["scan", "repair"]
    source_task_id: str | None = Field(None, max_length=36)
    question_set_ids: list[int] = Field(default_factory=list)
    model_key: str | None = Field(None, max_length=100)


class KaratMaintenanceItem(BaseModel):
    id: int
    title: str
    domain: str
    level: str
    disabled: bool
    state: Literal["pending", "checking", "healthy", "needs_repair", "blocked",
                   "repairing", "repaired", "failed", "skipped"]
    languages: list[str] = Field(default_factory=list)
    questions: int = 0
    parts: int = 0
    issues: list[str] = Field(default_factory=list)
    new_id: int | None = None


class KaratMaintenanceTask(BaseModel):
    task_id: str
    action: Literal["scan", "repair"]
    status: str
    created_at: datetime
    model_key: str | None = None
    items: list[KaratMaintenanceItem]
    selected_ids: list[int]
    error: str | None = None


class KaratMaintenanceResponse(BaseModel):
    models: list[dict[str, str]]
    default_model: str
    task: KaratMaintenanceTask | None = None


class KaratAdminDepartmentItem(BaseModel):
    id: int
    name: str
    description: Optional[str] = None
    sort_order: int = 0
    is_active: bool = True
    member_count: int = 0
    created_at: Optional[datetime] = None
    updated_at: Optional[datetime] = None


class KaratAdminDepartmentCreateRequest(BaseModel):
    name: str = Field(..., min_length=1, max_length=120)
    description: Optional[str] = Field(None, max_length=255)
    sort_order: int = Field(0, ge=-2_147_483_648, le=2_147_483_647)
    is_active: bool = True


class KaratAdminDepartmentUpdateRequest(BaseModel):
    name: Optional[str] = Field(None, min_length=1, max_length=120)
    description: Optional[str] = Field(None, max_length=255)
    sort_order: Optional[int] = Field(None, ge=-2_147_483_648, le=2_147_483_647)
    is_active: Optional[bool] = None


class KaratAdminSpmFilterOption(BaseModel):
    user_id: int
    display_name: str
    username: str
    real_name: Optional[str] = None
    employee_id: Optional[str] = None
    department_name: Optional[str] = None
    subordinate_count: int = 0
    is_karat_admin: bool = True


class KaratAdminFilterOptionsResponse(BaseModel):
    current_admin: KaratUserProfileData
    spms: list[KaratAdminSpmFilterOption] = Field(default_factory=list)
    departments: list[KaratAdminDepartmentItem] = Field(default_factory=list)
    banned_users_count: int = 0


class KaratAdminProfileModalResponse(BaseModel):
    profile: KaratUserProfileData
    departments: list[KaratAdminDepartmentItem] = Field(default_factory=list)
    spms: list[KaratSpmOption] = Field(default_factory=list)


class KaratAdminExamBanUpdateRequest(BaseModel):
    banned: bool
    reason: Optional[str] = Field(None, max_length=255)


class KaratAdminExamBanLogItem(BaseModel):
    id: int
    target_user_id: int
    target_username: str
    target_email: str
    target_real_name: Optional[str] = None
    target_phone: Optional[str] = None
    target_employee_id: Optional[str] = None
    target_department_name: Optional[str] = None
    target_spm_display_name: Optional[str] = None
    operator_user_id: Optional[int] = None
    operator_display_name: str
    operator_role: Literal["superuser", "karat_admin"]
    action: Literal["ban", "unban"]
    reason: Optional[str] = None
    created_at: datetime


class KaratAdminBannedUserItem(KaratAdminLearnerIdentity):
    total_sessions: int = 0
    active_sessions: int = 0


class KaratAdminUserExamBanDetailResponse(BaseModel):
    candidate: KaratAdminBannedUserItem
    logs: list[KaratAdminExamBanLogItem] = Field(default_factory=list)


class KaratAdminExamBanAuditListResponse(BaseModel):
    banned_count: int = 0
    banned_users: list[KaratAdminBannedUserItem] = Field(default_factory=list)
    logs: list[KaratAdminExamBanLogItem] = Field(default_factory=list)
    total: int = 0
    page: int = 1
    page_size: int = 20
