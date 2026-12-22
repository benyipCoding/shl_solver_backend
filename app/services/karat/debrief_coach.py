"""Interactive AI Post-Interview Debrief Coach & legacy-report debrief generator."""
from __future__ import annotations

from datetime import datetime, timezone
import json
import logging
from typing import Any, AsyncGenerator

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.clients import db as db_client
from app.models.karat import (
    KaratEvaluation,
    KaratQuestionSet,
    KaratSession,
    KaratTranscriptTurn,
)
from app.prompts.karat_debrief_coach import (
    DEBRIEF_COACH_SYSTEM_PROMPT,
    DEBRIEF_REGENERATE_SYSTEM_PROMPT,
)
from app.schemas.karat import (
    DebriefChatPayload,
    KaratBlueprint,
    KaratEvaluationReport,
)
from app.services.karat.evaluator import (
    build_structured_debrief,
    get_evaluation_report,
)
from app.services.karat.session_planner import resolve_session_blueprint
from app.services.karat.llm_adapter import karat_llm_adapter
from app.services.token_record import token_record_service

logger = logging.getLogger(__name__)


def _sse_event(event_name: str, payload: dict[str, Any]) -> str:
    return f"event: {event_name}\ndata: {json.dumps(payload, ensure_ascii=False)}\n\n"


def _build_exam_context_bundle(
    session: KaratSession,
    ev: KaratEvaluation,
    bp: KaratBlueprint,
    turns: list[KaratTranscriptTurn],
) -> dict[str, Any]:
    """Assemble grounded exam context for the AI Debrief Coach."""
    code_map = dict(session.latest_code_by_part or {})
    active_parts = list(bp.coding_parts)
    transcript_lines = [
        f"[{t.elapsed_seconds // 60:02d}:{t.elapsed_seconds % 60:02d} | {t.phase}] "
        f"{t.role.upper()}: {t.text}"
        for t in turns
        if t.role in ("interviewer", "candidate")
    ]
    return {
        "session_meta": {
            "domain": session.domain,
            "level": session.level,
            "template_type": session.template_type,
            "interview_language": getattr(session, "interview_language", "en"),
            "programming_language": session.language,
            "hint_count": session.hint_count,
            "unlocked_part": session.unlocked_part,
            "recommendation": ev.karat_recommendation,
            "overall_score": ev.overall_score,
            "dimension_scores": ev.dimension_scores_json,
            "executive_summary": ev.executive_summary,
        },
        "discussion_rubric": [dq.model_dump() for dq in bp.discussion_questions],
        "coding_parts": [
            {
                "part_number": p.part_number,
                "title": p.title,
                "prompt_en": (p.prompt_markdown_en or "")[:1200],
                "prompt_zh": (p.prompt_markdown_zh or "")[:1200],
                "reading_traps": p.reading_traps,
                "candidate_code": (code_map.get(str(p.part_number)) or "")[:2500],
                "reference_solution": (
                    p.reference_solution.get(session.language)
                    or next(iter(p.reference_solution.values()), "")
                )[:2500],
                "sandbox_result": (ev.hidden_test_summary_json or {}).get(str(p.part_number)),
            }
            for p in active_parts
        ],
        "transcript": "\n".join(transcript_lines)[:10000],
    }


async def stream_debrief_chat(
    *,
    session_uid: str,
    user_id: int,
    payload: DebriefChatPayload,
    client_ip: str,
    request_path: str,
) -> AsyncGenerator[str, None]:
    """Stream 1-on-1 AI Debrief Coach reply as SSE and persist chat history."""
    async with db_client.async_session() as db:
        try:
            session = (
                await db.execute(
                    select(KaratSession).where(KaratSession.session_uid == session_uid)
                )
            ).scalars().first()
            if not session:
                yield _sse_event("error", {"message": "未找到该模拟面试记录"})
                return
            if session.user_id != user_id:
                yield _sse_event("error", {"message": "无权访问该复盘记录"})
                return

            ev = (
                await db.execute(
                    select(KaratEvaluation).where(KaratEvaluation.session_id == session.id)
                )
            ).scalars().first()
            if not ev:
                yield _sse_event("error", {"message": "评估报告尚未生成，请稍后再试"})
                return

            qset = await db.get(KaratQuestionSet, session.question_set_id)
            if not qset:
                yield _sse_event("error", {"message": "题目数据不存在"})
                return
            bp, _ = resolve_session_blueprint(session, qset)

            turns = list(
                (
                    await db.execute(
                        select(KaratTranscriptTurn)
                        .where(KaratTranscriptTurn.session_id == session.id)
                        .order_by(KaratTranscriptTurn.seq.asc())
                    )
                )
                .scalars()
                .all()
            )

            bundle = _build_exam_context_bundle(session, ev, bp, turns)
            system_prompt = (
                DEBRIEF_COACH_SYSTEM_PROMPT
                + "\n\n=== COMPLETED EXAM CONTEXT (GROUND TRUTH) ===\n"
                + json.dumps(bundle, ensure_ascii=False, indent=2)
            )

            history: list[dict[str, Any]] = list(getattr(ev, "debrief_chat_json", None) or [])
            llm_messages: list[dict[str, str]] = [
                {"role": m["role"], "content": str(m.get("content") or "")}
                for m in history[-12:]
                if isinstance(m, dict) and m.get("role") in ("user", "assistant")
            ]

            user_content = payload.message.strip()
            if payload.focus_context:
                llm_prompt_msg = f"[聚焦上下文: {payload.focus_context}]\n{user_content}"
            else:
                llm_prompt_msg = user_content
            llm_messages.append({"role": "user", "content": llm_prompt_msg})

            # Prefer the high-reasoning evaluator model for deep coaching
            coach_model = session.evaluator_model_key or session.interviewer_model_key

            reply_chunks: list[str] = []
            total_tokens = 0
            async for delta, tokens in karat_llm_adapter.stream_chat(
                model_key=coach_model,
                system_prompt=system_prompt,
                messages=llm_messages,
                temperature=0.35,
            ):
                if delta:
                    reply_chunks.append(delta)
                    yield _sse_event("coach_delta", {"text": delta})
                if tokens:
                    total_tokens = tokens

            full_reply = "".join(reply_chunks).strip()
            if not full_reply:
                yield _sse_event("error", {"message": "AI 复盘私教未返回内容，请重试"})
                return

            now_iso = datetime.now(timezone.utc).isoformat()
            history.append({"role": "user", "content": user_content, "created_at": now_iso})
            history.append({"role": "assistant", "content": full_reply, "created_at": now_iso})
            ev.debrief_chat_json = history[-30:]
            session.total_tokens = (session.total_tokens or 0) + total_tokens
            await db.commit()

            if total_tokens > 0:
                await token_record_service.record_token_usage(
                    ip=client_ip,
                    request_path=request_path,
                    user_id=user_id,
                    db=db,
                    token_count=total_tokens,
                    model=coach_model,
                )

            yield _sse_event(
                "coach_done",
                {
                    "reply": full_reply,
                    "messages": ev.debrief_chat_json,
                    "token_count": total_tokens,
                },
            )
        except Exception as exc:
            logger.exception("Karat debrief coach chat failed for %s: %s", session_uid, exc)
            yield _sse_event("error", {"message": f"复盘私教请求失败：{exc}"})


async def regenerate_debrief_for_session(
    *,
    db: AsyncSession,
    session_uid: str,
    user_id: int,
    client_ip: str,
    request_path: str,
) -> KaratEvaluationReport:
    """Generate or refresh structured AI debrief coaching for an existing evaluated session."""
    session = (
        await db.execute(select(KaratSession).where(KaratSession.session_uid == session_uid))
    ).scalars().first()
    if not session:
        raise LookupError("Karat session not found")
    if session.user_id != user_id:
        raise PermissionError("Permission denied")

    ev = (
        await db.execute(select(KaratEvaluation).where(KaratEvaluation.session_id == session.id))
    ).scalars().first()
    if not ev:
        raise LookupError("Evaluation report not ready yet")

    qset = await db.get(KaratQuestionSet, session.question_set_id)
    if not qset:
        raise LookupError("Question set not found")
    bp, _ = resolve_session_blueprint(session, qset)

    turns = list(
        (
            await db.execute(
                select(KaratTranscriptTurn)
                .where(KaratTranscriptTurn.session_id == session.id)
                .order_by(KaratTranscriptTurn.seq.asc())
            )
        )
        .scalars()
        .all()
    )

    bundle = _build_exam_context_bundle(session, ev, bp, turns)
    user_prompt = (
        "Generate the structured post-interview debrief JSON for this completed Karat mock exam.\n\n"
        + json.dumps(bundle, ensure_ascii=False, indent=2)
    )
    coach_model = session.evaluator_model_key or session.interviewer_model_key
    raw_json, tokens = await karat_llm_adapter.generate_json(
        model_key=coach_model,
        system_prompt=DEBRIEF_REGENERATE_SYSTEM_PROMPT,
        user_prompt=user_prompt,
        temperature=0.2,
    )

    interview_lang = getattr(session, "interview_language", "en")
    ev.debrief_json = build_structured_debrief(raw_json, bp, interview_lang)

    # Also merge per-part walkthrough & improvement_tips into part_breakdown_json
    part_coaching_map = {
        int(item.get("part_number", 0)): item
        for item in (raw_json.get("part_coaching") or [])
        if isinstance(item, dict)
    }
    updated_parts: list[dict[str, Any]] = []
    for raw_p in (ev.part_breakdown_json or []):
        p_copy = dict(raw_p)
        p_num = int(p_copy.get("part_number", 0))
        pc = part_coaching_map.get(p_num)
        if pc:
            if pc.get("approach_walkthrough"):
                p_copy["approach_walkthrough"] = str(pc["approach_walkthrough"])
            tips = [str(t).strip() for t in (pc.get("improvement_tips") or []) if str(t).strip()]
            if tips:
                p_copy["improvement_tips"] = tips
        updated_parts.append(p_copy)
    ev.part_breakdown_json = updated_parts

    session.total_tokens = (session.total_tokens or 0) + tokens
    await db.commit()

    if tokens > 0:
        await token_record_service.record_token_usage(
            ip=client_ip,
            request_path=request_path,
            user_id=user_id,
            db=db,
            token_count=tokens,
            model=coach_model,
        )

    report = await get_evaluation_report(db, session_uid, user_id)
    assert report is not None
    return report
