"""Superuser-only AI Autopilot ("直通车") simulator for rapid end-to-end Karat QA testing.

NEVER expose to non-superusers: this service reads blueprint rubrics and reference solutions
to synthesize realistic candidate replies or code at 3 selectable quality tiers:
  - correct: strong Fast-Track level answer / optimal passing code
  - partial: mid-tier answer missing edge cases / partially passing code
  - wrong:   confused, unsure, or flawed answer / failing or broken code
"""
from __future__ import annotations

from datetime import datetime, timezone
import json
import re
from typing import Any

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.karat_models import DEFAULT_KARAT_INTERVIEWER_MODEL
from app.models.karat import (
    KaratCodeSnapshot,
    KaratQuestionSet,
    KaratSession,
    KaratTranscriptTurn,
)
from app.schemas.karat import (
    KaratAdminAutopilotPayload,
    KaratAdminAutopilotResponse,
    KaratBlueprint,
)
from app.services.karat.llm_adapter import karat_llm_adapter
from app.services.token_record import token_record_service


_ANSWER_SYSTEM_PROMPT = """You are an internal QA simulator playing the role of a software engineering CANDIDATE taking a live Karat technical interview.
Your job is to generate ONE realistic spoken reply from the candidate matching the requested quality tier so an admin can rapidly test the entire interview flow.

STRICT OUTPUT FORMAT:
Return ONLY a valid JSON object with exact keys:
{
  "answer_text": "The candidate's natural spoken reply (plain prose, NO markdown bullets, NO stage directions, NO quotation marks wrapping the whole text)",
  "explanation": "1 short Chinese sentence explaining what candidate behavior/tier was simulated"
}

QUALITY TIER RULES:
- "correct": Act like a strong Senior / Fast-Track candidate. Directly answer the interviewer's latest prompt with accurate engineering reasoning, concrete trade-offs, edge cases, or exact optimal algorithm + Big-O time/space complexity. Keep it natural and concise (2-5 spoken sentences).
- "partial": Act like an average candidate. Get the high-level direction roughly right (~40-50% of key points), but intentionally omit 1-2 important edge cases, failure fallbacks, or complexity details so the interviewer has clear room to follow up. Keep it 2-4 spoken sentences.
- "wrong": Act like a candidate who is stuck, confused, or has a clear misconception. Either candidly admit you are unsure/stuck on this detail and ask for guidance, OR propose a clearly flawed naive approach that violates a key constraint. Keep it 1-3 realistic spoken sentences.

LANGUAGE RULE:
- If `interview_language` is "zh", write `answer_text` in natural spoken Mandarin Chinese (with normal English technical terms like Redis, TTL, O(N), HashMap where engineers naturally mix them).
- If `interview_language` is "en", write `answer_text` in natural spoken English.
"""


_CODE_SYSTEM_PROMPT = """You are an internal QA simulator playing the role of a software engineering CANDIDATE writing code in a live Karat coding interview.
Your job is to generate runnable code in the target language matching the requested quality tier so an admin can rapidly test sandbox execution, interviewer feedback, unlocking, and final grading.

STRICT OUTPUT FORMAT:
Return ONLY a valid JSON object with exact keys:
{
  "code": "Raw source code ONLY (NO markdown ``` fences). Must define the exact required entry function name/signature (or SQL SELECT query for sql).",
  "answer_text": "Optional 1-2 short spoken sentences explaining the candidate's submitted code in the session's interview_language",
  "explanation": "1 short Chinese sentence summarizing what bug/completeness level was simulated"
}

QUALITY TIER RULES FOR CODE:
- "correct": Produce clean, complete, idiomatic, runnable code in the requested language that matches the exact entry function signature and passes ALL visible and hidden test cases with optimal time/space complexity (use the provided reference solution and visible tests as ground truth to guarantee 100% correctness). For Python use stdlib only; for JS/TS use top-level `function <entry_function>(...)` declarations.
- "partial": Produce plausible, syntactically valid runnable code with the exact entry function signature that handles simple happy paths, BUT intentionally introduces 1-2 subtle realistic bugs (e.g., forgetting to sort output, missing deduplication, off-by-one boundary, or ignoring an empty/tie-break edge case) so that some tests pass and some tests fail.
- "wrong": Produce syntactically valid or mildly broken candidate code with the exact entry function signature that uses a clearly flawed/naive logic (returning wrong structure/empty results or hitting a runtime bug on sample tests) so that visible tests fail clearly.
"""


def _strip_code_fences(raw_code: str) -> str:
    text = (raw_code or "").strip()
    m = re.match(r"^```[a-zA-Z0-9_-]*\s*\n([\s\S]*?)\n```$", text)
    if m:
        return m.group(1).strip() + "\n"
    if text.startswith("```"):
        text = re.sub(r"^```[a-zA-Z0-9_-]*\s*\n?", "", text)
        text = re.sub(r"\n?```$", "", text)
    return text.strip() + "\n" if text.strip() else ""


async def generate_admin_autopilot_response(
    *,
    db: AsyncSession,
    session_uid: str,
    user_id: int,
    payload: KaratAdminAutopilotPayload,
    client_ip: str,
    request_path: str,
) -> KaratAdminAutopilotResponse:
    """Generate a 3-tier AI candidate reply or code solution for superuser QA testing."""
    session = (
        await db.execute(
            select(KaratSession).where(KaratSession.session_uid == session_uid)
        )
    ).scalars().first()
    if not session:
        raise LookupError("Karat session not found")
    if session.user_id != user_id:
        raise PermissionError("只能对自己的模拟考场次使用 AI 辅助答题")

    qset = (
        await db.execute(
            select(KaratQuestionSet).where(KaratQuestionSet.id == session.question_set_id)
        )
    ).scalars().first()
    if not qset:
        raise LookupError("Question set not found")

    bp = KaratBlueprint.model_validate(qset.blueprint_json)
    interview_lang = getattr(session, "interview_language", "en") or "en"
    model_key = session.interviewer_model_key or DEFAULT_KARAT_INTERVIEWER_MODEL

    turns = (
        await db.execute(
            select(KaratTranscriptTurn)
            .where(
                KaratTranscriptTurn.session_id == session.id,
                KaratTranscriptTurn.role.in_(["interviewer", "candidate"]),
            )
            .order_by(KaratTranscriptTurn.seq.asc())
        )
    ).scalars().all()
    recent_dialogue = [
        {"role": t.role, "phase": t.phase, "text": t.text}
        for t in turns[-8:]
    ]

    # Compute elapsed seconds for immutable audit trail records
    elapsed_seconds = 0
    if session.started_at:
        started_at = (
            session.started_at.replace(tzinfo=timezone.utc)
            if session.started_at.tzinfo is None
            else session.started_at
        )
        elapsed_seconds = max(
            0, int((datetime.now(timezone.utc) - started_at).total_seconds())
        )
    max_seq = (
        await db.scalar(
            select(func.max(KaratTranscriptTurn.seq)).where(
                KaratTranscriptTurn.session_id == session.id
            )
        )
    ) or 0

    if payload.action == "code":
        if session.unlocked_part < 1:
            raise ValueError("当前尚未进入编程阶段，请先完成技术问答解锁 Part 1")
        part_num = min(payload.part_number, session.unlocked_part)
        part = next((p for p in bp.coding_parts if p.part_number == part_num), None)
        if not part:
            raise LookupError(f"Coding part {part_num} not found")

        lang = payload.language or session.language
        coding_style = getattr(session, "coding_style", "greenfield") or "greenfield"
        context_obj: dict[str, Any] = {
            "quality_tier": payload.quality,
            "interview_language": interview_lang,
            "coding_style": coding_style,
            "domain": session.domain,
            "level": session.level,
            "language": lang,
            "part_number": part.part_number,
            "part_title": part.title_zh if interview_lang == "zh" and part.title_zh else part.title,
            "prompt": part.prompt_markdown_zh
            if interview_lang == "zh" and part.prompt_markdown_zh
            else part.prompt_markdown_en,
            "entry_function": part.entry_function.get(lang, ""),
            "starter_code": (
                part.debug_starter_code.get(lang) or part.starter_code.get(lang, "")
                if coding_style == "debug_modify"
                else part.starter_code.get(lang, "")
            ),
            "debug_bugs_rubric": part.debug_bugs_rubric if coding_style == "debug_modify" else [],
            "reference_solution": part.reference_solution.get(lang, ""),
            "visible_tests": [t.model_dump() for t in part.visible_tests],
            "expected_complexity": part.expected_complexity,
            "reading_traps": part.reading_traps,
            "sql_setup_sql": part.sql_setup_sql if lang == "sql" else "",
        }
        raw_json, tokens = await karat_llm_adapter.generate_json(
            model_key=model_key,
            system_prompt=_CODE_SYSTEM_PROMPT,
            user_prompt=(
                f"Generate candidate code for quality tier = '{payload.quality}'.\n\n"
                + json.dumps(context_obj, ensure_ascii=False, indent=2)
            ),
            temperature=0.15 if payload.quality == "correct" else 0.5,
        )
        code = _strip_code_fences(str(raw_json.get("code") or ""))
        if not code:
            raise RuntimeError("AI 未返回有效代码，请重试")
        answer_text = str(raw_json.get("answer_text") or "").strip() or None
        explanation = str(raw_json.get("explanation") or "").strip()

        # Persist tamper-proof server-side AI-assisted code snapshot & audit event
        db.add(
            KaratCodeSnapshot(
                session_id=session.id,
                part_number=part_num,
                language=lang,
                trigger_type="ai_assist",
                code=code,
                stdout=f"[AI辅助生成代码 · 档位: {payload.quality}] {explanation}".strip(),
                stderr="",
                test_details_json=[
                    {"ai_assisted": True, "ai_assist_quality": payload.quality}
                ],
                elapsed_seconds=elapsed_seconds,
            )
        )
        db.add(
            KaratTranscriptTurn(
                session_id=session.id,
                seq=max_seq + 1,
                role="system_event",
                phase=session.phase,
                text=f"[AI_ASSIST_CODE] Part {part_num} ({lang}, quality={payload.quality})",
                elapsed_seconds=elapsed_seconds,
                token_count=tokens,
                meta_json={
                    "ai_assist": True,
                    "action": "code",
                    "part_number": part_num,
                    "language": lang,
                    "quality": payload.quality,
                },
            )
        )
    else:
        phase = session.phase
        phase_context: dict[str, Any] = {
            "quality_tier": payload.quality,
            "interview_language": interview_lang,
            "phase": phase,
            "domain": session.domain,
            "level": session.level,
            "question_title": bp.title_zh if interview_lang == "zh" and bp.title_zh else bp.title,
            "recent_dialogue": recent_dialogue,
        }

        if phase == "DISCUSSION" and bp.discussion_questions:
            dq_idx = min(session.discussion_index, len(bp.discussion_questions) - 1)
            dq = bp.discussion_questions[dq_idx]
            phase_context["current_discussion"] = {
                "topic": dq.topic_zh if interview_lang == "zh" and dq.topic_zh else dq.topic,
                "prompt": dq.prompt_zh if interview_lang == "zh" and dq.prompt_zh else dq.prompt_en,
                "key_points": dq.key_points,
                "follow_ups": dq.follow_ups,
            }
        elif session.unlocked_part >= 1:
            part_num = min(payload.part_number, session.unlocked_part)
            part = next((p for p in bp.coding_parts if p.part_number == part_num), None)
            if part:
                lang = payload.language or session.language
                coding_style = getattr(session, "coding_style", "greenfield") or "greenfield"
                phase_context["current_coding_part"] = {
                    "part_number": part.part_number,
                    "coding_style": coding_style,
                    "title": part.title_zh if interview_lang == "zh" and part.title_zh else part.title,
                    "prompt": part.prompt_markdown_zh
                    if interview_lang == "zh" and part.prompt_markdown_zh
                    else part.prompt_markdown_en,
                    "expected_complexity": part.expected_complexity,
                    "reading_traps": part.reading_traps,
                    "debug_bugs_rubric": part.debug_bugs_rubric if coding_style == "debug_modify" else [],
                    "reference_solution": part.reference_solution.get(lang, ""),
                    "candidate_current_code": (payload.current_code or "")[:3000],
                }

        raw_json, tokens = await karat_llm_adapter.generate_json(
            model_key=model_key,
            system_prompt=_ANSWER_SYSTEM_PROMPT,
            user_prompt=(
                f"Generate the candidate's next spoken reply for quality tier = '{payload.quality}'.\n\n"
                + json.dumps(phase_context, ensure_ascii=False, indent=2)
            ),
            temperature=0.35 if payload.quality == "correct" else 0.55,
        )
        answer_text = str(raw_json.get("answer_text") or "").strip()
        if not answer_text:
            raise RuntimeError("AI 未返回有效回答，请重试")
        code = None
        explanation = str(raw_json.get("explanation") or "").strip()

        # Persist server-side AI-assisted answer audit record (cannot be stripped client-side)
        db.add(
            KaratTranscriptTurn(
                session_id=session.id,
                seq=max_seq + 1,
                role="system_event",
                phase=session.phase,
                text=f"[AI_ASSIST_ANSWER] quality={payload.quality}",
                elapsed_seconds=elapsed_seconds,
                token_count=tokens,
                meta_json={
                    "ai_assist": True,
                    "action": "answer",
                    "quality": payload.quality,
                    "generated_text": answer_text,
                },
            )
        )

    session.total_tokens = (session.total_tokens or 0) + tokens
    await db.commit()
    if tokens > 0:
        await token_record_service.record_token_usage(
            ip=client_ip,
            request_path=request_path,
            user_id=user_id,
            db=db,
            token_count=tokens,
            model=model_key,
        )

    return KaratAdminAutopilotResponse(
        action=payload.action,
        quality=payload.quality,
        answer_text=answer_text,
        code=code,
        explanation=explanation,
        tokens_used=tokens,
    )
