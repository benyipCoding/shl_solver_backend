"""Pydantic v2 schemas for Karat Mock Interview APIs, blueprints, and evaluation reports."""
from datetime import datetime
from typing import Any, Literal, Optional
from pydantic import BaseModel, Field, model_validator

from app.core.karat_models import (
    KARAT_LANGUAGES_BY_DOMAIN,
    KaratAccent,
    KaratCodingStylePreference,
    KaratDomain,
    KaratInterviewLanguage,
    KaratLanguage,
    KaratLevel,
    KaratMode,
    KaratSpeechRate,
    KaratTemplateType,
)


# ============================================================
# Question Blueprint Schemas
# ============================================================


class DiscussionQuestionBlueprint(BaseModel):
    id: str
    topic: str
    topic_zh: str = ""
    prompt_en: str
    prompt_zh: str = ""
    key_points: list[str] = Field(default_factory=list)
    follow_ups: list[str] = Field(default_factory=list)


class CodingTestCaseBlueprint(BaseModel):
    name: str
    mode: Literal["function", "script", "sql"] = "function"
    # mode == "function": invoke entry_function(*args) and compare with expected
    args: list[Any] = Field(default_factory=list)
    expected: Any = None
    unordered: bool = False
    # mode == "script": language-specific snippet returning JSON-serializable result matching expected
    script_by_language: dict[str, str] = Field(default_factory=dict)
    # mode == "sql": optional SQL DDL+seed setup override for this test case
    sql_setup_sql: str = ""


class CodingPartBlueprint(BaseModel):
    part_number: int = Field(..., ge=1, le=3)
    title: str
    title_zh: str = ""
    prompt_markdown_en: str
    prompt_markdown_zh: str = ""
    glossary_en: dict[str, str] = Field(default_factory=dict)
    glossary_zh: dict[str, str] = Field(default_factory=dict)
    reading_traps: list[str] = Field(default_factory=list)
    entry_function: dict[str, str] = Field(default_factory=dict)
    starter_code: dict[str, str] = Field(default_factory=dict)
    debug_starter_code: dict[str, str] = Field(default_factory=dict)
    debug_task_note_en: str = ""
    debug_task_note_zh: str = ""
    debug_bugs_rubric: list[str] = Field(default_factory=list)
    reference_solution: dict[str, str] = Field(default_factory=dict)
    sql_setup_sql: str = ""
    visible_tests: list[CodingTestCaseBlueprint] = Field(default_factory=list)
    hidden_tests: list[CodingTestCaseBlueprint] = Field(default_factory=list)
    expected_complexity: dict[str, str] = Field(default_factory=dict)
    hint_ladder: list[str] = Field(default_factory=list)
    hint_ladder_zh: list[str] = Field(default_factory=list)


class KaratBlueprint(BaseModel):
    title: str
    title_zh: str = ""
    domain: KaratDomain
    level: KaratLevel
    template_type: KaratTemplateType = "standard_60"
    summary_en: str = ""
    summary_zh: str = ""
    supported_languages: list[str] = Field(default_factory=lambda: ["python", "javascript"])
    discussion_questions: list[DiscussionQuestionBlueprint] = Field(default_factory=list)
    coding_parts: list[CodingPartBlueprint] = Field(default_factory=list)


# ============================================================
# Session API Request / Response Schemas
# ============================================================


class KaratResetRequestSummary(BaseModel):
    id: int
    status: Literal["pending", "approved", "rejected"]
    created_at: datetime
    reviewed_at: datetime | None = None


class KaratResetNotification(BaseModel):
    id: int
    status: Literal["approved", "rejected"]
    message: str


class KaratDailySessionQuota(BaseModel):
    limit: int
    used: int
    remaining: int
    resets_at: datetime
    timezone: str
    is_exam_banned: bool = False
    latest_request: KaratResetRequestSummary | None = None
    notification: KaratResetNotification | None = None


class CreateKaratSessionPayload(BaseModel):
    domain: KaratDomain = "backend"
    level: KaratLevel = "mid"
    template_type: KaratTemplateType = "coding_1"
    interview_language: KaratInterviewLanguage = "en"
    mode: KaratMode = "practice"
    coding_style: KaratCodingStylePreference = "random"
    accent: KaratAccent = "us"
    speech_rate: KaratSpeechRate = "normal"
    language: KaratLanguage = "python"
    interviewer_model_key: Optional[str] = None
    evaluator_model_key: Optional[str] = None
    question_set_id: Optional[int] = None
    redo_from_session_uid: Optional[str] = None


class RunCodePayload(BaseModel):
    part_number: int = Field(1, ge=1, le=3)
    language: KaratLanguage
    code: str
    elapsed_seconds: int = Field(0, ge=0)
    ai_assisted: bool = False
    ai_assist_quality: Optional[str] = None


class SubmitPartPayload(BaseModel):
    part_number: int = Field(1, ge=1, le=3)
    language: KaratLanguage
    code: str
    elapsed_seconds: int = Field(0, ge=0)
    ai_assisted: bool = False
    ai_assist_quality: Optional[str] = None


class SaveCodeSnapshotPayload(BaseModel):
    part_number: int = Field(1, ge=1, le=3)
    language: KaratLanguage
    code: str
    elapsed_seconds: int = Field(0, ge=0)


class SessionEventPayload(BaseModel):
    event_type: Literal[
        "SESSION_START",
        "CODE_RUN_RESULT",
        "PART_SUBMITTED",
        "SILENCE_NUDGE",
        "TIME_CHECKPOINT",
        "REQUEST_HINT",
        "ADVANCE_PHASE",
    ]
    code: Optional[str] = None
    language: Optional[str] = None
    part_number: Optional[int] = None
    stdout: Optional[str] = None
    stderr: Optional[str] = None
    passed_tests: Optional[int] = None
    total_tests: Optional[int] = None
    elapsed_seconds: int = Field(0, ge=0)
    note: Optional[str] = None


class FinishSessionPayload(BaseModel):
    latest_code_by_part: dict[str, str] = Field(default_factory=dict)
    language: Optional[KaratLanguage] = None
    elapsed_seconds: int = Field(0, ge=0)
    abandoned: bool = False


class TelemetryEventItem(BaseModel):
    event_type: Literal["window_away", "external_paste", "code_burst", "prompt_copy"]
    phase: str = "DISCUSSION"
    part_number: Optional[int] = Field(default=None, ge=1, le=3)
    elapsed_seconds: int = Field(default=0, ge=0)
    duration_ms: int = Field(default=0, ge=0, le=3_600_000)
    char_count: int = Field(default=0, ge=0, le=200_000)
    line_count: int = Field(default=0, ge=0, le=10_000)
    reason: Optional[str] = Field(default=None, max_length=40)
    target: Optional[str] = Field(default=None, max_length=40)
    preview: Optional[str] = Field(default=None, max_length=260)


class TelemetryBatchPayload(BaseModel):
    events: list[TelemetryEventItem] = Field(default_factory=list, max_length=50)


class KaratIntegritySummary(BaseModel):
    integrity_level: Literal["high", "medium", "low"] = "high"
    integrity_label: str = "独立专注完成（高参考含金量）"
    away_count: int = 0
    away_total_seconds: int = 0
    away_max_seconds: int = 0
    external_paste_count: int = 0
    external_paste_total_chars: int = 0
    external_paste_max_chars: int = 0
    prompt_copy_count: int = 0
    suspicious_chain_count: int = 0
    suspicious_chain_descriptions: list[str] = Field(default_factory=list)
    audit_flags: list[str] = Field(default_factory=list)


class GenerateQuestionSetPayload(BaseModel):
    domain: KaratDomain = "backend"
    level: KaratLevel = "mid"
    language: Optional[KaratLanguage] = None
    focus_topic: Optional[str] = None
    model_key: Optional[str] = None

    @model_validator(mode="after")
    def validate_domain_language(self) -> "GenerateQuestionSetPayload":
        if self.language and self.language not in KARAT_LANGUAGES_BY_DOMAIN[self.domain]:
            raise ValueError(f"所选岗位方向不支持 {self.language.upper()}，请更换编程语言。")
        return self

    @property
    def generation_languages(self) -> list[str]:
        if self.language:
            return [self.language]
        # Older clients requested Python and/or JavaScript according to the track.
        allowed = KARAT_LANGUAGES_BY_DOMAIN[self.domain]
        return [lang for lang in allowed if lang in ("python", "javascript")]


class TestCaseResultItem(BaseModel):
    name: str
    passed: bool
    expected: Optional[str] = None
    actual: Optional[str] = None
    error: Optional[str] = None
    runtime_ms: int = 0


class CodeExecutionResponse(BaseModel):
    stdout: str = ""
    stderr: str = ""
    exit_code: int = 0
    runtime_ms: int = 0
    timed_out: bool = False
    passed_tests: int = 0
    total_tests: int = 0
    cases: list[TestCaseResultItem] = Field(default_factory=list)


class PublicVisibleTestCase(BaseModel):
    name: str
    mode: Literal["function", "script", "sql"] = "function"
    args: list[Any] = Field(default_factory=list)
    script_snippet: str = ""
    sql_setup_preview: str = ""
    expected: Any = None
    unordered: bool = False


class PublicCodingPartView(BaseModel):
    part_number: int
    source_part_number: int = 1
    title: str
    prompt_markdown_en: str
    shared_context_markdown: str = ""
    shared_context_auto_open: bool = False
    glossary_en: dict[str, str] = Field(default_factory=dict)
    entry_function: dict[str, str] = Field(default_factory=dict)
    starter_code: dict[str, str] = Field(default_factory=dict)
    debug_task_note: str = ""
    visible_test_count: int = 0
    visible_tests: list[PublicVisibleTestCase] = Field(default_factory=list)


class TranscriptTurnItem(BaseModel):
    seq: int
    role: str
    phase: str
    text: str
    hint_level: int = 0
    elapsed_seconds: int = 0
    ai_assisted: bool = False
    ai_assist_quality: Optional[str] = None
    created_at: Optional[datetime] = None


class KaratSessionDetail(BaseModel):
    session_uid: str
    question_set_id: int
    question_title: str
    parent_session_uid: Optional[str] = None
    domain: str
    level: str
    template_type: str
    interview_language: str = "en"
    mode: str
    coding_style: str = "greenfield"
    accent: str
    speech_rate: str
    language: str
    supported_languages: list[str]
    interviewer_model_key: str
    evaluator_model_key: str
    phase: str
    unlocked_part: int
    total_parts: int
    discussion_index: int
    total_discussions: int
    duration_seconds: int
    elapsed_seconds: int
    remaining_seconds: int
    started_at: Optional[datetime] = None
    ended_at: Optional[datetime] = None
    hint_count: int
    eval_task_id: Optional[str] = None
    current_discussion_prompt: Optional[str] = None
    unlocked_parts: list[PublicCodingPartView] = Field(default_factory=list)
    latest_code_by_part: dict[str, str] = Field(default_factory=dict)
    transcript: list[TranscriptTurnItem] = Field(default_factory=list)


class SpeakingUpgradeItem(BaseModel):
    original_quote: str
    improved_expression: str
    reason: str


class ReadingMissItem(BaseModel):
    part_number: int
    missed_constraint: str
    impact: str


class EnglishDiagnosticsReport(BaseModel):
    fluency_summary: str
    vocabulary_feedback: str
    speaking_upgrades: list[SpeakingUpgradeItem] = Field(default_factory=list)
    reading_misses: list[ReadingMissItem] = Field(default_factory=list)


class FailedTestCaseItem(BaseModel):
    name: str
    expected: Optional[str] = None
    actual: Optional[str] = None
    error: Optional[str] = None


class PartBreakdownItem(BaseModel):
    part_number: int
    title: str
    status: Literal["completed", "partial", "not_attempted"]
    visible_passed: int = 0
    visible_total: int = 0
    hidden_passed: int = 0
    hidden_total: int = 0
    prompt_markdown: str = ""
    debug_starter_code: str = ""
    candidate_code: str = ""
    reference_solution: str = ""
    expected_complexity: dict[str, str] = Field(default_factory=dict)
    feedback: str = ""
    approach_walkthrough: str = ""
    improvement_tips: list[str] = Field(default_factory=list)
    failed_cases: list[FailedTestCaseItem] = Field(default_factory=list)


class DiscussionReviewItem(BaseModel):
    question_id: str
    topic: str
    prompt_en: str = ""
    prompt_zh: str = ""
    verdict: Literal["strong", "adequate", "weak", "skipped"] = "skipped"
    candidate_answer_summary: str = ""
    covered_points: list[str] = Field(default_factory=list)
    missed_points: list[str] = Field(default_factory=list)
    better_answer_zh: str = ""
    better_answer_en: str = ""
    coaching_tip: str = ""


class ActionPlanItem(BaseModel):
    priority: Literal["P0", "P1", "P2"] = "P0"
    category: str = ""
    title: str
    action: str
    karat_rule: str = ""


class DebriefCoachingReport(BaseModel):
    pacing_diagnosis: str = ""
    discussion_reviews: list[DiscussionReviewItem] = Field(default_factory=list)
    next_attempt_plan: list[ActionPlanItem] = Field(default_factory=list)


class DebriefCoachMessage(BaseModel):
    role: Literal["user", "assistant"]
    content: str
    created_at: Optional[str] = None


class DebriefChatPayload(BaseModel):
    message: str = Field(..., min_length=1, max_length=2000)
    focus_context: Optional[str] = None


class DebriefSpeakPayload(BaseModel):
    text: str = Field(..., min_length=1, max_length=1200)
    language: Literal["en", "zh"] = "en"


class KaratEvaluationReport(BaseModel):
    session_uid: str
    question_title: str
    domain: str
    level: str
    template_type: str = "coding_1"
    interview_language: str = "en"
    mode: str
    coding_style: str = "greenfield"
    language: str
    karat_recommendation: str
    overall_score: float
    dimension_scores: dict[str, float]
    executive_summary: str
    part_breakdown: list[PartBreakdownItem] = Field(default_factory=list)
    hidden_test_summary: dict[str, Any] = Field(default_factory=dict)
    english_diagnostics: EnglishDiagnosticsReport
    debrief: DebriefCoachingReport = Field(default_factory=DebriefCoachingReport)
    debrief_chat: list[DebriefCoachMessage] = Field(default_factory=list)
    has_ai_debrief: bool = False
    transcript: list[TranscriptTurnItem] = Field(default_factory=list)
    hint_count: int = 0
    ai_assist_count: int = 0
    ai_assisted_parts: list[int] = Field(default_factory=list)
    integrity_summary: KaratIntegritySummary = Field(default_factory=KaratIntegritySummary)
    duration_used_seconds: int = 0
    evaluator_model: str = ""
    parent_comparison: Optional[dict[str, Any]] = None
    is_shared: bool = False
    share_token: Optional[str] = None
    shared_at: Optional[datetime] = None
    created_at: Optional[datetime] = None


class KaratShareStatusResponse(BaseModel):
    is_shared: bool
    share_token: Optional[str] = None
    shared_at: Optional[datetime] = None
    share_path: Optional[str] = None


class KaratSharedReport(BaseModel):
    """Privacy-safe read-only Karat evaluation report exposed via a revocable share token."""

    share_token: str
    shared_at: Optional[datetime] = None
    candidate_name: str
    question_title: str
    domain: str
    level: str
    template_type: str = "coding_1"
    interview_language: str = "en"
    mode: str
    coding_style: str = "greenfield"
    language: str
    karat_recommendation: str
    overall_score: float
    dimension_scores: dict[str, float]
    executive_summary: str
    part_breakdown: list[PartBreakdownItem] = Field(default_factory=list)
    english_diagnostics: EnglishDiagnosticsReport
    debrief: DebriefCoachingReport = Field(default_factory=DebriefCoachingReport)
    transcript: list[TranscriptTurnItem] = Field(default_factory=list)
    hint_count: int = 0
    ai_assist_count: int = 0
    ai_assisted_parts: list[int] = Field(default_factory=list)
    integrity_summary: KaratIntegritySummary = Field(default_factory=KaratIntegritySummary)
    duration_used_seconds: int = 0
    created_at: Optional[datetime] = None


class KaratHistoryItem(BaseModel):
    session_uid: str
    question_title: str
    domain: str
    level: str
    template_type: str
    interview_language: str = "en"
    mode: str
    coding_style: str = "greenfield"
    language: str
    phase: str
    hint_count: int
    ai_assist_count: int = 0
    karat_recommendation: Optional[str] = None
    overall_score: Optional[float] = None
    parent_session_uid: Optional[str] = None
    created_at: Optional[datetime] = None
    ended_at: Optional[datetime] = None


# ============================================================
# Superuser-Only Autopilot ("直通车") Testing Schemas
# ============================================================

KaratAutopilotQuality = Literal["correct", "partial", "wrong"]
KaratAutopilotAction = Literal["answer", "code"]


class KaratAdminAutopilotPayload(BaseModel):
    action: KaratAutopilotAction = "answer"
    quality: KaratAutopilotQuality = "correct"
    part_number: int = Field(1, ge=1, le=3)
    language: Optional[KaratLanguage] = None
    current_code: Optional[str] = None


class KaratAdminAutopilotResponse(BaseModel):
    action: KaratAutopilotAction
    quality: KaratAutopilotQuality
    answer_text: Optional[str] = None
    code: Optional[str] = None
    explanation: str = ""
    tokens_used: int = 0


# ============================================================
# Karat Candidate & SPM Optional Profile Schemas
# ============================================================


class KaratDepartmentOption(BaseModel):
    id: int
    name: str


class KaratSpmOption(BaseModel):
    user_id: int
    display_name: str
    username: str
    real_name: Optional[str] = None
    employee_id: Optional[str] = None
    department_name: Optional[str] = None


class KaratUserProfileData(BaseModel):
    user_id: int
    username: str
    email: str
    is_karat_admin: bool = False
    is_superuser: bool = False
    real_name: Optional[str] = None
    phone: Optional[str] = None
    employee_id: Optional[str] = None
    department_id: Optional[int] = None
    department_name: Optional[str] = None
    spm_user_id: Optional[int] = None
    spm_display_name: Optional[str] = None


class KaratUserProfileUpdatePayload(BaseModel):
    real_name: Optional[str] = Field(None, max_length=100)
    phone: Optional[str] = Field(None, max_length=30)
    employee_id: Optional[str] = Field(None, max_length=64)
    department_id: Optional[int] = Field(None, gt=0, le=2_147_483_647)
    spm_user_id: Optional[int] = Field(None, gt=0, le=2_147_483_647)


class KaratProfileOverviewResponse(BaseModel):
    profile: KaratUserProfileData
    departments: list[KaratDepartmentOption] = Field(default_factory=list)
    spms: list[KaratSpmOption] = Field(default_factory=list)
