"""FastAPI router for Karat Mock Interview module (/api_v1/karat)."""
from __future__ import annotations

from datetime import datetime, timezone
from typing import Optional

from fastapi import (
    APIRouter,
    BackgroundTasks,
    Depends,
    File,
    Form,
    Request,
    UploadFile,
)
from fastapi.responses import JSONResponse, Response, StreamingResponse
from fastapi_limiter.depends import RateLimiter
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.clients.db import get_db
from app.core.karat_models import (
    DEFAULT_KARAT_EVALUATOR_MODEL,
    DEFAULT_KARAT_INTERVIEWER_MODEL,
    DEFAULT_KARAT_TEMPLATE,
    KARAT_ACCENTS,
    KARAT_BETA_GPT_ONLY,
    KARAT_CODING_STYLES,
    KARAT_DOMAINS,
    KARAT_GPT_MODELS,
    KARAT_INTERVIEW_LANGUAGES,
    KARAT_LEVELS,
    KARAT_SPEECH_RATES,
    KARAT_TEMPLATES,
)
from app.core.shl_models import SHL_MODELS
from app.depends.jwt_guard import verify_user
from app.models.ai_task import AITask, TaskStatus
from app.models.karat import KaratCodeSnapshot, KaratPhase, KaratSession
from app.schemas.karat import (
    CodeExecutionResponse,
    CreateKaratSessionPayload,
    DebriefChatPayload,
    DebriefSpeakPayload,
    FinishSessionPayload,
    GenerateQuestionSetPayload,
    KaratAdminAutopilotPayload,
    KaratAdminAutopilotResponse,
    KaratDailySessionQuota,
    KaratEvaluationReport,
    KaratHistoryItem,
    KaratProfileOverviewResponse,
    KaratSessionDetail,
    KaratSharedReport,
    KaratShareStatusResponse,
    KaratUserProfileData,
    KaratUserProfileUpdatePayload,
    RunCodePayload,
    SaveCodeSnapshotPayload,
    SessionEventPayload,
    SubmitPartPayload,
    TelemetryBatchPayload,
)
from app.schemas.response import APIResponse
from app.services.karat.autopilot import generate_admin_autopilot_response
from app.services.karat.debrief_coach import (
    regenerate_debrief_for_session,
    stream_debrief_chat,
)
from app.services.karat.evaluator import (
    background_karat_evaluate_task,
    enable_session_share,
    get_evaluation_report,
    get_shared_evaluation_report,
    revoke_session_share,
)
from app.services.karat.orchestrator import karat_orchestrator_service
from app.services.karat.profile_service import (
    get_candidate_profile_overview,
    upsert_karat_user_profile,
)
from app.services.karat.question_generator import background_karat_generate_question_task
from app.services.karat.sandbox import SandboxUnavailableError, karat_sandbox_service
from app.services.karat.session_quota import (
    DailySessionLimitReached,
    KaratExamCreationBanned,
    acknowledge_quota_review,
    get_daily_session_quota,
    is_user_exam_banned,
    notify_quota_reset_requested,
    request_quota_reset,
)
from app.services.karat.tts import karat_tts_service
from app.services.llms import llms_service
from app.utils.helpers import ai_rate_limit_key

router = APIRouter(
    prefix="/karat",
    tags=["Karat Mock Interview"],
    dependencies=[Depends(verify_user)],
)

# Public unauthenticated router for read-only revocable shared reports
public_router = APIRouter(
    prefix="/karat",
    tags=["Karat Mock Interview"],
)


@router.get("/options", response_model=APIResponse)
async def get_karat_options(request: Request, db: AsyncSession = Depends(get_db)):
    """Return available domains, levels, templates, accents, speech rates, models & question sets."""
    all_llms = await llms_service.list_all(db)
    llm_by_key = {m.key: m for m in all_llms}

    # Dedicated Karat GPT models routed via XPC provider (enabled during beta)
    gpt_models = []
    for idx, spec in enumerate(KARAT_GPT_MODELS, start=1001):
        db_row = llm_by_key.get(spec["key"])
        gpt_models.append(
            {
                "id": db_row.id if db_row else idx,
                "key": spec["key"],
                "name": spec["name"],
                "tag": spec["tag"],
                "disabled": False,
            }
        )

    # Non-GPT Gemini models from shared `llms` table (temporarily disabled in Karat beta)
    gemini_models = [
        {
            "id": m.id,
            "key": m.key,
            "name": m.name,
            "tag": m.tag,
            "disabled": KARAT_BETA_GPT_ONLY,
        }
        for m in all_llms
        if m.enabled
        and m.key in SHL_MODELS
        and SHL_MODELS[m.key].provider == "gemini"
    ]
    if not gemini_models:
        gemini_models = [
            {
                "id": idx,
                "key": key,
                "name": key,
                "tag": "gemini",
                "disabled": KARAT_BETA_GPT_ONLY,
            }
            for idx, (key, cfg) in enumerate(SHL_MODELS.items(), 1)
            if cfg.provider == "gemini"
        ]

    # Put enabled GPT models first, followed by temporarily disabled Gemini models
    supported_models = (
        gpt_models + gemini_models
        if KARAT_BETA_GPT_ONLY
        else gemini_models + gpt_models
    )

    question_sets = await karat_orchestrator_service.list_question_sets(db)
    sandbox_health = await karat_sandbox_service.check_health()

    return APIResponse(
        data={
            "domains": KARAT_DOMAINS,
            "interview_languages": KARAT_INTERVIEW_LANGUAGES,
            "coding_styles": KARAT_CODING_STYLES,
            "levels": KARAT_LEVELS,
            "templates": [
                {
                    "key": t.key,
                    "label": t.label,
                    "max_coding_parts": t.max_coding_parts,
                    "duration_seconds": t.duration_seconds,
                    "discussion_minutes": t.discussion_minutes,
                    "coding_minutes": t.coding_minutes,
                    "has_discussion": t.has_discussion,
                    "description": t.description,
                }
                for t in KARAT_TEMPLATES.values()
            ],
            "accents": [
                {"key": k, "label": v["label"]} for k, v in KARAT_ACCENTS.items()
            ],
            "speech_rates": [
                {"key": k, "label": v["label"]} for k, v in KARAT_SPEECH_RATES.items()
            ],
            "models": supported_models,
            "defaults": {
                "interviewer_model_key": DEFAULT_KARAT_INTERVIEWER_MODEL,
                "evaluator_model_key": DEFAULT_KARAT_EVALUATOR_MODEL,
                "template_type": DEFAULT_KARAT_TEMPLATE,
            },
            "question_sets": question_sets,
            "sandbox_health": sandbox_health,
            "daily_session_quota": await get_daily_session_quota(db, request.state.user.id),
        }
    )


@router.get("/session-quota", response_model=APIResponse[KaratDailySessionQuota])
async def get_karat_session_quota(request: Request, db: AsyncSession = Depends(get_db)):
    """Read the signed-in user's remaining creations without loading the exam catalog."""
    return APIResponse(data=await get_daily_session_quota(db, request.state.user.id))


@router.post("/session-quota/reset-requests", response_model=APIResponse[KaratDailySessionQuota])
async def apply_for_karat_quota_reset(
    request: Request, background_tasks: BackgroundTasks, db: AsyncSession = Depends(get_db),
):
    user = request.state.user
    try:
        quota, created = await request_quota_reset(db, user.id)
    except KaratExamCreationBanned as exc:
        await db.rollback()
        return APIResponse(code=403, message=str(exc))
    except ValueError as exc:
        await db.rollback()
        return APIResponse(code=409, message=str(exc))
    if created is not None:
        background_tasks.add_task(notify_quota_reset_requested, created, user.username)
    return APIResponse(data=quota)


@router.post("/session-quota/reset-requests/{request_id}/read", response_model=APIResponse)
async def read_karat_quota_review(request_id: int, request: Request, db: AsyncSession = Depends(get_db)):
    try:
        await acknowledge_quota_review(db, request.state.user.id, request_id)
        return APIResponse(data={"id": request_id})
    except LookupError as exc:
        return APIResponse(code=404, message=str(exc))


@router.get("/sandbox/health", response_model=APIResponse)
async def get_sandbox_health():
    health = await karat_sandbox_service.check_health()
    return APIResponse(data=health)


@router.get("/history", response_model=APIResponse[list[KaratHistoryItem]])
async def list_karat_history(
    request: Request,
    db: AsyncSession = Depends(get_db),
):
    user_id = request.state.user.id
    items = await karat_orchestrator_service.list_user_history(db, user_id)
    return APIResponse(data=items)


@router.post("/sessions", response_model=APIResponse[KaratSessionDetail])
async def create_karat_session(
    request: Request,
    payload: CreateKaratSessionPayload,
    db: AsyncSession = Depends(get_db),
):
    user_id = request.state.user.id
    try:
        detail = await karat_orchestrator_service.create_session(db, user_id, payload)
        return APIResponse(data=detail)
    except KaratExamCreationBanned as exc:
        await db.rollback()
        return APIResponse(code=403, message=str(exc))
    except DailySessionLimitReached as exc:
        await db.rollback()
        return APIResponse(code=429, message=str(exc))
    except ValueError as exc:
        await db.rollback()
        return APIResponse(code=400, message=str(exc))


@router.get("/sessions/{session_uid}", response_model=APIResponse[KaratSessionDetail])
async def get_karat_session(
    session_uid: str,
    request: Request,
    db: AsyncSession = Depends(get_db),
):
    user_id = request.state.user.id
    try:
        detail = await karat_orchestrator_service.get_session_detail(
            db, session_uid, user_id
        )
        return APIResponse(data=detail)
    except LookupError as exc:
        return APIResponse(code=404, message=str(exc))
    except PermissionError as exc:
        return APIResponse(code=403, message=str(exc))


@router.delete("/sessions/{session_uid}", response_model=APIResponse)
async def delete_karat_session(
    session_uid: str,
    request: Request,
    db: AsyncSession = Depends(get_db),
):
    """Soft-delete a user's Karat session (hidden from user history & unseen dedup, retained for CMS)."""
    user_id = request.state.user.id
    try:
        data = await karat_orchestrator_service.soft_delete_session(
            db, session_uid, user_id
        )
        return APIResponse(message="模拟考记录已删除", data=data)
    except LookupError as exc:
        return APIResponse(code=404, message=str(exc))
    except PermissionError as exc:
        return APIResponse(code=403, message=str(exc))


@router.post("/sessions/{session_uid}/start", response_model=APIResponse[KaratSessionDetail])
async def start_karat_session(
    session_uid: str,
    request: Request,
    db: AsyncSession = Depends(get_db),
):
    user_id = request.state.user.id
    try:
        detail = await karat_orchestrator_service.start_session(db, session_uid, user_id)
        return APIResponse(data=detail)
    except LookupError as exc:
        return APIResponse(code=404, message=str(exc))
    except PermissionError as exc:
        return APIResponse(code=403, message=str(exc))


@router.post("/sessions/{session_uid}/turn")
async def karat_voice_turn(
    session_uid: str,
    request: Request,
    audio: Optional[UploadFile] = File(default=None),
    text: Optional[str] = Form(default=None),
    code: Optional[str] = Form(default=None),
    language: Optional[str] = Form(default=None),
    part_number: Optional[int] = Form(default=None),
    last_run_summary: Optional[str] = Form(default=None),
    ai_assisted: Optional[str] = Form(default=None),
    ai_assist_quality: Optional[str] = Form(default=None),
):
    """Receive candidate voice (or fallback text) + live code state and stream SSE interviewer reply + MP3 chunks."""
    user_id = request.state.user.id
    client_ip = getattr(request.state, "real_ip", request.client.host if request.client else "127.0.0.1")
    audio_bytes = await audio.read() if audio is not None else None
    audio_mime = audio.content_type if audio is not None else None
    audio_filename = audio.filename if audio is not None else None
    ai_assisted_flag = str(ai_assisted or "").strip().lower() in ("1", "true", "yes")

    generator = karat_orchestrator_service.stream_candidate_turn(
        session_uid=session_uid,
        user_id=user_id,
        audio_bytes=audio_bytes,
        audio_mime=audio_mime,
        audio_filename=audio_filename,
        fallback_text=text,
        current_code=code,
        language=language,
        part_number=part_number,
        last_run_summary=last_run_summary,
        ai_assisted=ai_assisted_flag,
        ai_assist_quality=(ai_assist_quality or "").strip() or None,
        client_ip=client_ip,
        request_path=request.url.path,
    )
    return StreamingResponse(
        generator,
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache, no-transform",
            "X-Accel-Buffering": "no",
        },
    )


@router.post("/sessions/{session_uid}/event")
async def karat_proactive_event(
    session_uid: str,
    payload: SessionEventPayload,
    request: Request,
):
    """Trigger proactive interviewer voice turns (session start, test pass check, silence nudge, time checkpoints)."""
    user_id = request.state.user.id
    client_ip = getattr(request.state, "real_ip", request.client.host if request.client else "127.0.0.1")

    generator = karat_orchestrator_service.stream_proactive_event(
        session_uid=session_uid,
        user_id=user_id,
        payload=payload,
        client_ip=client_ip,
        request_path=request.url.path,
    )
    return StreamingResponse(
        generator,
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache, no-transform",
            "X-Accel-Buffering": "no",
        },
    )


@router.post("/sessions/{session_uid}/run", response_model=APIResponse[CodeExecutionResponse])
async def run_karat_code(
    session_uid: str,
    payload: RunCodePayload,
    request: Request,
    db: AsyncSession = Depends(get_db),
):
    user_id = request.state.user.id
    try:
        res = await karat_orchestrator_service.run_free_code(db, session_uid, user_id, payload)
        return APIResponse(data=res)
    except SandboxUnavailableError as exc:
        return APIResponse(code=503, message=str(exc))
    except LookupError as exc:
        return APIResponse(code=404, message=str(exc))
    except PermissionError as exc:
        return APIResponse(code=403, message=str(exc))
    except ValueError as exc:
        return APIResponse(code=400, message=str(exc))


@router.post("/sessions/{session_uid}/submit-part", response_model=APIResponse[CodeExecutionResponse])
async def submit_karat_part(
    session_uid: str,
    payload: SubmitPartPayload,
    request: Request,
    db: AsyncSession = Depends(get_db),
):
    user_id = request.state.user.id
    try:
        res = await karat_orchestrator_service.submit_part_visible_tests(
            db, session_uid, user_id, payload
        )
        return APIResponse(data=res)
    except SandboxUnavailableError as exc:
        return APIResponse(code=503, message=str(exc))
    except LookupError as exc:
        return APIResponse(code=404, message=str(exc))
    except PermissionError as exc:
        return APIResponse(code=403, message=str(exc))
    except ValueError as exc:
        return APIResponse(code=400, message=str(exc))


@router.post("/sessions/{session_uid}/snapshot", response_model=APIResponse)
async def save_karat_snapshot(
    session_uid: str,
    payload: SaveCodeSnapshotPayload,
    request: Request,
    db: AsyncSession = Depends(get_db),
):
    user_id = request.state.user.id
    try:
        data = await karat_orchestrator_service.save_code_snapshot(
            db, session_uid, user_id, payload
        )
        return APIResponse(data=data)
    except LookupError as exc:
        return APIResponse(code=404, message=str(exc))
    except PermissionError as exc:
        return APIResponse(code=403, message=str(exc))


@router.post("/sessions/{session_uid}/telemetry", response_model=APIResponse)
async def record_karat_telemetry(
    session_uid: str,
    payload: TelemetryBatchPayload,
    request: Request,
    db: AsyncSession = Depends(get_db),
):
    user_id = request.state.user.id
    try:
        data = await karat_orchestrator_service.record_telemetry_batch(
            db, session_uid, user_id, payload
        )
        return APIResponse(data=data)
    except LookupError as exc:
        return APIResponse(code=404, message=str(exc))
    except PermissionError as exc:
        return APIResponse(code=403, message=str(exc))


@router.post("/sessions/{session_uid}/finish", response_model=APIResponse)
async def finish_karat_session(
    session_uid: str,
    payload: FinishSessionPayload,
    request: Request,
    background_tasks: BackgroundTasks,
    db: AsyncSession = Depends(get_db),
):
    user_id = request.state.user.id
    client_ip = getattr(request.state, "real_ip", request.client.host if request.client else "127.0.0.1")

    session = (
        await db.execute(select(KaratSession).where(KaratSession.session_uid == session_uid))
    ).scalars().first()
    if not session:
        return APIResponse(code=404, message="Karat session not found")
    if session.user_id != user_id:
        return APIResponse(code=403, message="Permission denied")

    if payload.latest_code_by_part:
        merged = dict(session.latest_code_by_part or {})
        merged.update(payload.latest_code_by_part)
        session.latest_code_by_part = merged
    if payload.language:
        session.language = payload.language

    if payload.abandoned:
        session.phase = KaratPhase.ABANDONED.value
        session.ended_at = datetime.now(timezone.utc)
        await db.commit()
        return APIResponse(data={"session_uid": session.session_uid, "phase": session.phase})

    # If already evaluating or completed, return existing task_id idempotently
    if session.eval_task_id and session.phase in (
        KaratPhase.EVALUATING.value,
        KaratPhase.COMPLETED.value,
    ):
        return APIResponse(
            data={
                "session_uid": session.session_uid,
                "task_id": session.eval_task_id,
                "phase": session.phase,
            }
        )

    for p_num_str, code_val in (session.latest_code_by_part or {}).items():
        if p_num_str.isdigit():
            db.add(
                KaratCodeSnapshot(
                    session_id=session.id,
                    part_number=int(p_num_str),
                    language=session.language,
                    trigger_type="final",
                    code=code_val,
                    elapsed_seconds=payload.elapsed_seconds,
                )
            )

    new_task = AITask(
        user_id=user_id,
        task_type="KARAT_EVALUATE",
        status=TaskStatus.PENDING,
    )
    db.add(new_task)
    session.phase = KaratPhase.EVALUATING.value
    session.ended_at = datetime.now(timezone.utc)
    await db.commit()
    await db.refresh(new_task)

    session.eval_task_id = new_task.task_id
    await db.commit()

    background_tasks.add_task(
        background_karat_evaluate_task,
        task_id=new_task.task_id,
        session_uid=session.session_uid,
        user_id=user_id,
        ip=client_ip,
        request_path=request.url.path,
    )

    return APIResponse(
        data={
            "session_uid": session.session_uid,
            "task_id": new_task.task_id,
            "status": TaskStatus.PENDING.value,
        }
    )


@router.get("/sessions/{session_uid}/report", response_model=APIResponse[KaratEvaluationReport])
async def get_karat_report(
    session_uid: str,
    request: Request,
    db: AsyncSession = Depends(get_db),
):
    user_id = request.state.user.id
    try:
        report = await get_evaluation_report(db, session_uid, user_id)
        if not report:
            return APIResponse(code=202, message="Evaluation is still in progress")
        return APIResponse(data=report)
    except LookupError as exc:
        return APIResponse(code=404, message=str(exc))
    except PermissionError as exc:
        return APIResponse(code=403, message=str(exc))


@router.post("/sessions/{session_uid}/debrief/chat")
async def karat_debrief_coach_chat(
    session_uid: str,
    payload: DebriefChatPayload,
    request: Request,
):
    """Stream 1-on-1 AI Post-Interview Debrief Coach answers grounded in this exam's evidence."""
    user_id = request.state.user.id
    client_ip = getattr(request.state, "real_ip", request.client.host if request.client else "127.0.0.1")

    generator = stream_debrief_chat(
        session_uid=session_uid,
        user_id=user_id,
        payload=payload,
        client_ip=client_ip,
        request_path=request.url.path,
    )
    return StreamingResponse(
        generator,
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache, no-transform",
            "X-Accel-Buffering": "no",
        },
    )


@router.post(
    "/sessions/{session_uid}/debrief/regenerate",
    response_model=APIResponse[KaratEvaluationReport],
)
async def regenerate_karat_debrief(
    session_uid: str,
    request: Request,
    db: AsyncSession = Depends(get_db),
):
    """Generate or refresh structured deep debrief coaching for an already-evaluated session."""
    user_id = request.state.user.id
    client_ip = getattr(request.state, "real_ip", request.client.host if request.client else "127.0.0.1")
    try:
        report = await regenerate_debrief_for_session(
            db=db,
            session_uid=session_uid,
            user_id=user_id,
            client_ip=client_ip,
            request_path=request.url.path,
        )
        return APIResponse(data=report)
    except LookupError as exc:
        return APIResponse(code=404, message=str(exc))
    except PermissionError as exc:
        return APIResponse(code=403, message=str(exc))
    except Exception as exc:
        return APIResponse(code=500, message=f"深度复盘生成失败：{exc}")


@router.post("/sessions/{session_uid}/debrief/speak")
async def speak_karat_debrief_sample(
    session_uid: str,
    payload: DebriefSpeakPayload,
    request: Request,
    db: AsyncSession = Depends(get_db),
):
    """Synthesize a short high-scoring English/Chinese model answer to MP3 for shadowing practice."""
    user_id = request.state.user.id
    session = (
        await db.execute(select(KaratSession).where(KaratSession.session_uid == session_uid))
    ).scalars().first()
    if not session:
        return JSONResponse(status_code=404, content={"error": "Karat session not found"})
    if session.user_id != user_id:
        return JSONResponse(status_code=403, content={"error": "Permission denied"})

    audio_bytes = await karat_tts_service.synthesize(
        payload.text,
        accent=session.accent or "us",
        speech_rate="normal",
        interview_language=payload.language,
    )
    if not audio_bytes:
        return JSONResponse(status_code=503, content={"error": "语音合成暂不可用"})
    return Response(content=audio_bytes, media_type="audio/mpeg")


@router.post(
    "/sessions/{session_uid}/admin/autopilot",
    response_model=APIResponse[KaratAdminAutopilotResponse],
)
async def admin_karat_autopilot(
    session_uid: str,
    payload: KaratAdminAutopilotPayload,
    request: Request,
    db: AsyncSession = Depends(get_db),
):
    """AI-Assisted Practice Answer/Code Generator (open to all logged-in users with audit tagging)."""
    user_id = request.state.user.id
    client_ip = getattr(
        request.state, "real_ip", request.client.host if request.client else "127.0.0.1"
    )
    try:
        data = await generate_admin_autopilot_response(
            db=db,
            session_uid=session_uid,
            user_id=user_id,
            payload=payload,
            client_ip=client_ip,
            request_path=request.url.path,
        )
        return APIResponse(data=data)
    except LookupError as exc:
        return APIResponse(code=404, message=str(exc))
    except PermissionError as exc:
        return APIResponse(code=403, message=str(exc))
    except ValueError as exc:
        return APIResponse(code=400, message=str(exc))


@router.post(
    "/question-sets/generate",
    response_model=APIResponse,
    dependencies=[
        Depends(RateLimiter(times=3, seconds=300, identifier=ai_rate_limit_key)),
    ],
)
async def generate_question_set(
    payload: GenerateQuestionSetPayload,
    request: Request,
    background_tasks: BackgroundTasks,
    db: AsyncSession = Depends(get_db),
):
    user_id = request.state.user.id
    if await is_user_exam_banned(db, user_id):
        return APIResponse(
            code=403,
            message="您的账号已被暂停创建新的 Karat 模拟考，暂不可使用 AI 定制出题。",
        )
    # Check the exact runtime(s) before starting generation. SQL runs via Python/SQLite.
    for language in payload.generation_languages:
        try:
            await karat_sandbox_service.resolve_runtime(language)
        except SandboxUnavailableError:
            return APIResponse(
                code=503,
                message=f"{language.upper()} 代码沙箱暂不可用，请稍后重试或更换编程语言。",
            )

    client_ip = getattr(request.state, "real_ip", request.client.host if request.client else "127.0.0.1")

    new_task = AITask(
        user_id=user_id,
        task_type="KARAT_GENERATE_QUESTION",
        status=TaskStatus.PENDING,
    )
    db.add(new_task)
    await db.commit()
    await db.refresh(new_task)

    background_tasks.add_task(
        background_karat_generate_question_task,
        task_id=new_task.task_id,
        user_id=user_id,
        payload=payload,
        ip=client_ip,
        request_path=request.url.path,
    )
    return APIResponse(
        data={"task_id": new_task.task_id, "status": TaskStatus.PENDING.value}
    )


@router.get("/task/{task_id}", response_model=APIResponse)
async def get_karat_task_status(
    task_id: str,
    request: Request,
    db: AsyncSession = Depends(get_db),
):
    user_id = request.state.user.id
    task = (
        await db.execute(select(AITask).where(AITask.task_id == task_id))
    ).scalars().first()
    if not task:
        return APIResponse(code=404, message="任务不存在")
    if task.user_id != user_id:
        return APIResponse(code=403, message="无权访问该任务")

    data = {
        "task_id": task.task_id,
        "status": task.status.value,
        "task_type": task.task_type,
    }
    if task.status == TaskStatus.COMPLETED:
        data["result"] = task.result
    elif task.status == TaskStatus.FAILED:
        data["error"] = task.error_message
    return APIResponse(data=data)


@router.post(
    "/sessions/{session_uid}/share",
    response_model=APIResponse[KaratShareStatusResponse],
)
async def share_karat_session(
    session_uid: str,
    request: Request,
    db: AsyncSession = Depends(get_db),
):
    user_id = request.state.user.id
    try:
        data = await enable_session_share(db, session_uid, user_id=user_id, is_admin=False)
        return APIResponse(data=data)
    except LookupError as exc:
        return APIResponse(code=404, message=str(exc))
    except PermissionError as exc:
        return APIResponse(code=403, message=str(exc))
    except ValueError as exc:
        return APIResponse(code=400, message=str(exc))


@router.delete(
    "/sessions/{session_uid}/share",
    response_model=APIResponse[KaratShareStatusResponse],
)
async def unshare_karat_session(
    session_uid: str,
    request: Request,
    db: AsyncSession = Depends(get_db),
):
    user_id = request.state.user.id
    try:
        data = await revoke_session_share(db, session_uid, user_id=user_id, is_admin=False)
        return APIResponse(data=data)
    except LookupError as exc:
        return APIResponse(code=404, message=str(exc))
    except PermissionError as exc:
        return APIResponse(code=403, message=str(exc))


@public_router.get(
    "/shared/{share_token}",
    response_model=APIResponse[KaratSharedReport],
)
async def get_public_shared_karat_report(
    share_token: str,
    db: AsyncSession = Depends(get_db),
):
    try:
        report = await get_shared_evaluation_report(db, share_token)
        return APIResponse(data=report)
    except LookupError as exc:
        return APIResponse(code=404, message=str(exc))


@router.get(
    "/profile",
    response_model=APIResponse[KaratProfileOverviewResponse],
    summary="获取本人的 Karat 考生资料，可同时获取部门和直属上级选项",
)
async def get_my_karat_profile(
    request: Request,
    include_options: bool = True,
    db: AsyncSession = Depends(get_db),
):
    data = await get_candidate_profile_overview(db, request.state.user, include_options=include_options)
    return APIResponse(data=data)


@router.put(
    "/profile",
    response_model=APIResponse[KaratUserProfileData],
    summary="更新本人的 Karat 选填资料，省略字段保留原值，传 null 清空字段",
)
async def update_my_karat_profile(
    payload: KaratUserProfileUpdatePayload,
    request: Request,
    db: AsyncSession = Depends(get_db),
):
    try:
        data = await upsert_karat_user_profile(
            db,
            request.state.user.id,
            payload,
        )
        return APIResponse(message="考生资料已保存", data=data)
    except ValueError as exc:
        await db.rollback()
        return APIResponse(code=400, message=str(exc))
    except LookupError as exc:
        await db.rollback()
        return APIResponse(code=404, message=str(exc))
