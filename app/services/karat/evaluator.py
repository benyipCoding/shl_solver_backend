"""Async post-interview Evaluator Agent reusing AITask + BackgroundTasks polling pattern."""
from __future__ import annotations

from datetime import datetime, timezone
import json
import logging
import secrets
import traceback
from typing import Any

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.clients import db as db_client
from app.clients.posthog_client import capture_event
from app.core.karat_models import KARAT_RECOMMENDATION_TIERS
from app.models.ai_task import AITask, TaskStatus
from app.models.karat import (
    KaratCodeSnapshot,
    KaratEvaluation,
    KaratPhase,
    KaratQuestionSet,
    KaratSession,
    KaratTranscriptTurn,
)
from app.models.user import User
from app.prompts.karat_evaluator import get_evaluator_system_prompt
from app.schemas.karat import (
    ActionPlanItem,
    DebriefCoachMessage,
    DebriefCoachingReport,
    DiscussionReviewItem,
    EnglishDiagnosticsReport,
    FailedTestCaseItem,
    KaratBlueprint,
    KaratEvaluationReport,
    KaratIntegritySummary,
    KaratSharedReport,
    KaratShareStatusResponse,
    PartBreakdownItem,
    ReadingMissItem,
    SpeakingUpgradeItem,
    TranscriptTurnItem,
)
from app.services.karat.integrity import compute_integrity_summary
from app.services.karat.llm_adapter import karat_llm_adapter
from app.services.karat.orchestrator import compute_ai_assist_counts
from app.services.karat.sandbox import SandboxUnavailableError, karat_sandbox_service
from app.services.karat.session_planner import resolve_session_blueprint
from app.services.token_record import token_record_service

logger = logging.getLogger(__name__)


def _calibrate_recommendation(
    raw_rec: str,
    hidden_summary: dict[str, Any],
    candidate_turn_count: int,
    hint_count: int,
    total_parts: int = 3,
) -> str:
    """Apply objective anti-inflation guardrails on top of LLM recommendation."""
    rec = raw_rec if raw_rec in KARAT_RECOMMENDATION_TIERS else "Requires Further Review"
    p1 = hidden_summary.get("1") or {}
    p2 = hidden_summary.get("2") or {}

    p1_attempted = bool(p1.get("attempted"))
    p1_ratio = (p1.get("hidden_passed", 0) / p1["hidden_total"]) if p1.get("hidden_total") else 0.0
    p2_ratio = (p2.get("hidden_passed", 0) / p2["hidden_total"]) if p2.get("hidden_total") else 0.0

    # If Part 1 wasn't even meaningfully attempted or passed < 50% hidden tests, cap at Requires Further Review / Do Not Pursue
    if not p1_attempted or (p1.get("sandbox_verified") and p1_ratio < 0.5):
        if rec in ("Fast Track", "Invite to Next Round"):
            rec = "Do Not Pursue" if not p1_attempted else "Requires Further Review"

    # Calibrate Fast Track guardrail against the configured coding part count
    if total_parts <= 1:
        if rec == "Fast Track" and ((p1.get("sandbox_verified") and p1_ratio < 0.9) or hint_count >= 3):
            rec = "Invite to Next Round"
    else:
        if rec == "Fast Track" and ((p2.get("sandbox_verified") and p2_ratio < 0.8) or hint_count >= 3):
            rec = "Invite to Next Round"

    if candidate_turn_count == 0 and rec == "Fast Track":
        rec = "Invite to Next Round"

    return rec


def _extract_failed_cases(hs: dict[str, Any]) -> list[FailedTestCaseItem]:
    raw_failed = hs.get("failed_hidden_cases") or []
    result: list[FailedTestCaseItem] = []
    for c in raw_failed:
        if not isinstance(c, dict):
            continue
        result.append(
            FailedTestCaseItem(
                name=str(c.get("name") or "hidden_case"),
                expected=str(c.get("expected")) if c.get("expected") is not None else None,
                actual=str(c.get("actual")) if c.get("actual") is not None else None,
                error=str(c.get("error")) if c.get("error") is not None else None,
            )
        )
    return result


def build_structured_debrief(
    raw_debrief: dict[str, Any] | None,
    bp: KaratBlueprint | None,
    interview_lang: str,
) -> dict[str, Any]:
    """Validate & enrich structured debrief JSON against the question blueprint."""
    raw = raw_debrief if isinstance(raw_debrief, dict) else {}
    dq_by_id = {dq.id: dq for dq in (bp.discussion_questions if bp else [])}

    raw_reviews = raw.get("discussion_reviews") or []
    reviews_by_id: dict[str, dict[str, Any]] = {}
    for item in raw_reviews:
        if isinstance(item, dict) and item.get("question_id"):
            reviews_by_id[str(item["question_id"])] = item

    discussion_reviews: list[dict[str, Any]] = []
    ordered_ids = list(dq_by_id.keys()) or list(reviews_by_id.keys())
    for qid in ordered_ids:
        dq = dq_by_id.get(qid)
        ai_r = reviews_by_id.get(qid) or {}
        verdict = str(ai_r.get("verdict") or "skipped")
        if verdict not in ("strong", "adequate", "weak", "skipped"):
            verdict = "adequate"
        topic = (
            (dq.topic_zh or dq.topic)
            if (dq and interview_lang == "zh")
            else (dq.topic if dq else str(ai_r.get("topic") or qid))
        )
        covered = [str(x) for x in (ai_r.get("covered_points") or []) if str(x).strip()]
        missed = [str(x) for x in (ai_r.get("missed_points") or []) if str(x).strip()]
        if not covered and not missed and dq and dq.key_points and not ai_r:
            missed = list(dq.key_points)
        discussion_reviews.append(
            DiscussionReviewItem(
                question_id=qid,
                topic=topic,
                prompt_en=dq.prompt_en if dq else "",
                prompt_zh=dq.prompt_zh if dq else "",
                verdict=verdict,  # type: ignore[arg-type]
                candidate_answer_summary=str(ai_r.get("candidate_answer_summary") or ""),
                covered_points=covered,
                missed_points=missed,
                better_answer_zh=str(ai_r.get("better_answer_zh") or ""),
                better_answer_en=str(ai_r.get("better_answer_en") or ""),
                coaching_tip=str(ai_r.get("coaching_tip") or ""),
            ).model_dump()
        )

    plan_items: list[dict[str, Any]] = []
    for idx, p in enumerate(raw.get("next_attempt_plan") or []):
        if not isinstance(p, dict) or not p.get("title"):
            continue
        prio = str(p.get("priority") or f"P{min(idx, 2)}")
        if prio not in ("P0", "P1", "P2"):
            prio = f"P{min(idx, 2)}"
        plan_items.append(
            ActionPlanItem(
                priority=prio,  # type: ignore[arg-type]
                category=str(p.get("category") or "综合提升"),
                title=str(p.get("title") or ""),
                action=str(p.get("action") or ""),
                karat_rule=str(p.get("karat_rule") or ""),
            ).model_dump()
        )

    return DebriefCoachingReport(
        pacing_diagnosis=str(raw.get("pacing_diagnosis") or ""),
        discussion_reviews=[DiscussionReviewItem(**r) for r in discussion_reviews],
        next_attempt_plan=[ActionPlanItem(**p) for p in plan_items[:5]],
    ).model_dump()


async def _run_hidden_test_audit(
    bp: KaratBlueprint,
    language: str,
    code_by_part: dict[str, str],
    coding_style: str = "greenfield",
    active_parts: list | None = None,
) -> dict[str, Any]:
    summary: dict[str, Any] = {}
    parts_to_audit = active_parts if active_parts is not None else bp.coding_parts
    for part in parts_to_audit:
        p_key = str(part.part_number)
        code = (code_by_part.get(p_key) or "").strip()
        active_starter = (
            (part.debug_starter_code.get(language) or part.starter_code.get(language) or "")
            if coding_style == "debug_modify"
            else (part.starter_code.get(language) or "")
        ).strip()
        attempted = bool(code) and code != active_starter

        entry_fn = part.entry_function.get(language) or next(iter(part.entry_function.values()), "")
        item: dict[str, Any] = {
            "part_number": part.part_number,
            "title": part.title,
            "attempted": attempted,
            "sandbox_verified": False,
            "visible_passed": 0,
            "visible_total": len(part.visible_tests),
            "hidden_passed": 0,
            "hidden_total": len(part.hidden_tests),
            "failed_hidden_cases": [],
        }
        if not attempted:
            summary[p_key] = item
            continue

        try:
            vis_res = await karat_sandbox_service.run_structured_tests(
                language=language,
                code=code,
                entry_function=entry_fn,
                test_cases=part.visible_tests,
                sql_setup_sql=part.sql_setup_sql,
            )
            hid_res = await karat_sandbox_service.run_structured_tests(
                language=language,
                code=code,
                entry_function=entry_fn,
                test_cases=part.hidden_tests,
                sql_setup_sql=part.sql_setup_sql,
            )
            item["sandbox_verified"] = True
            item["visible_passed"] = vis_res.passed_tests
            item["visible_total"] = vis_res.total_tests
            item["hidden_passed"] = hid_res.passed_tests
            item["hidden_total"] = hid_res.total_tests
            item["failed_hidden_cases"] = [
                {"name": c.name, "expected": c.expected, "actual": c.actual, "error": c.error}
                for c in hid_res.cases
                if not c.passed
            ]
        except SandboxUnavailableError as exc:
            item["sandbox_error"] = str(exc)
        except Exception as exc:
            item["sandbox_error"] = str(exc)
        summary[p_key] = item
    return summary


async def background_karat_evaluate_task(
    *,
    task_id: str,
    session_uid: str,
    user_id: int,
    ip: str,
    request_path: str,
) -> None:
    """Background worker following the exact AITask pattern in app/services/task_worker.py."""
    async with db_client.async_session() as db:
        task: AITask | None = None
        try:
            task = (
                await db.execute(select(AITask).where(AITask.task_id == task_id))
            ).scalars().first()
            if not task:
                logger.error("Karat eval task %s not found", task_id)
                return

            task.status = TaskStatus.PROCESSING
            await db.commit()

            session = (
                await db.execute(
                    select(KaratSession).where(KaratSession.session_uid == session_uid)
                )
            ).scalars().first()
            if not session:
                raise LookupError(f"Session {session_uid} not found")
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
            snapshots = list(
                (
                    await db.execute(
                        select(KaratCodeSnapshot)
                        .where(KaratCodeSnapshot.session_id == session.id)
                        .order_by(KaratCodeSnapshot.id.asc())
                    )
                )
                .scalars()
                .all()
            )

            # 1. Run objective hidden tests via Piston sandbox (only configured coding parts)
            coding_style = getattr(session, "coding_style", "greenfield") or "greenfield"
            active_parts = list(bp.coding_parts)
            code_map = dict(session.latest_code_by_part or {})
            hidden_summary = await _run_hidden_test_audit(
                bp,
                session.language,
                code_map,
                coding_style=coding_style,
                active_parts=active_parts,
            )

            # 2. Prepare rich evidence bundle for Evaluator Agent
            transcript_lines = [
                f"[{t.elapsed_seconds // 60:02d}:{t.elapsed_seconds % 60:02d} | {t.phase}] "
                f"{t.role.upper()}: {t.text}"
                + (f" (HINT L{t.hint_level})" if t.hint_level else "")
                for t in turns
                if t.role in ("interviewer", "candidate")
            ]
            candidate_turns = [t for t in turns if t.role == "candidate"]

            interview_lang = getattr(session, "interview_language", "en")
            evidence_payload = {
                "meta": {
                    "domain": session.domain,
                    "level": session.level,
                    "template_type": session.template_type,
                    "interview_language": interview_lang,
                    "mode": session.mode,
                    "coding_style": coding_style,
                    "language": session.language,
                    "hint_count": session.hint_count,
                    "unlocked_part": session.unlocked_part,
                    "total_parts": len(active_parts),
                    "code_run_count": len([s for s in snapshots if s.trigger_type in ("run", "submit")]),
                },
                "question_title": bp.title,
                "discussion_rubric": [dq.model_dump() for dq in bp.discussion_questions],
                "coding_parts_rubric": [
                    {
                        "part_number": p.part_number,
                        "title": p.title,
                        "prompt_summary": (p.prompt_markdown_en or "")[:900],
                        "reading_traps": p.reading_traps,
                        "debug_bugs_rubric": p.debug_bugs_rubric if coding_style == "debug_modify" else [],
                        "debug_starter_code": (
                            (p.debug_starter_code.get(session.language) or "")[:1800]
                            if coding_style == "debug_modify"
                            else ""
                        ),
                        "reference_solution": (
                            p.reference_solution.get(session.language)
                            or next(iter(p.reference_solution.values()), "")
                        )[:1800],
                    }
                    for p in active_parts
                ],
                "objective_sandbox_test_results": hidden_summary,
                "final_candidate_code_by_part": {
                    k: (v[:3500] if isinstance(v, str) else "") for k, v in code_map.items()
                },
                "full_english_transcript": "\n".join(transcript_lines)[:14000],
            }

            user_prompt = (
                "Evaluate this completed Karat mock interview strictly using the JSON rubric and generate complete post-interview debrief coaching.\n\n"
                + json.dumps(evidence_payload, ensure_ascii=False, indent=2)
            )

            eval_json, eval_tokens = await karat_llm_adapter.generate_json(
                model_key=session.evaluator_model_key,
                system_prompt=get_evaluator_system_prompt(interview_lang, coding_style),
                user_prompt=user_prompt,
                temperature=0.15,
            )

            # 3. Validate, calibrate, and enrich part breakdown with reference solutions & coaching
            recommendation = _calibrate_recommendation(
                str(eval_json.get("karat_recommendation") or ""),
                hidden_summary,
                len(candidate_turns),
                session.hint_count,
                total_parts=len(active_parts),
            )

            raw_dims = eval_json.get("dimension_scores") or {}
            dimension_scores = {
                key: round(max(1.0, min(4.0, float(raw_dims.get(key, 2.0)))), 1)
                for key in (
                    "problem_solving",
                    "working_code",
                    "complexity_analysis",
                    "autonomy_pacing",
                    "english_communication",
                )
            }
            overall_score = round(
                max(0.0, min(100.0, float(eval_json.get("overall_score", 60.0)))), 1
            )

            feedback_by_part = {
                int(item.get("part_number", 0)): item
                for item in (eval_json.get("part_feedback") or [])
                if isinstance(item, dict)
            }
            part_breakdown: list[dict[str, Any]] = []
            for part in active_parts:
                p_key = str(part.part_number)
                hs = hidden_summary.get(p_key) or {}
                fb = feedback_by_part.get(part.part_number) or {}
                status = fb.get("status")
                if status not in ("completed", "partial", "not_attempted"):
                    if not hs.get("attempted"):
                        status = "not_attempted"
                    elif hs.get("hidden_total") and hs.get("hidden_passed") == hs.get("hidden_total"):
                        status = "completed"
                    else:
                        status = "partial"
                ref_code = part.reference_solution.get(session.language) or next(
                    iter(part.reference_solution.values()), ""
                )
                prompt_md = (
                    (part.prompt_markdown_zh or part.prompt_markdown_en)
                    if interview_lang == "zh"
                    else part.prompt_markdown_en
                )
                part_title = (
                    (part.title_zh or part.title) if interview_lang == "zh" else part.title
                )
                tips = [
                    str(t).strip()
                    for t in (fb.get("improvement_tips") or [])
                    if str(t).strip()
                ]
                part_breakdown.append(
                    PartBreakdownItem(
                        part_number=part.part_number,
                        title=part_title,
                        status=status,
                        visible_passed=int(hs.get("visible_passed", 0)),
                        visible_total=int(hs.get("visible_total", len(part.visible_tests))),
                        hidden_passed=int(hs.get("hidden_passed", 0)),
                        hidden_total=int(hs.get("hidden_total", len(part.hidden_tests))),
                        prompt_markdown=prompt_md,
                        debug_starter_code=(
                            (part.debug_starter_code.get(session.language) or "")
                            if coding_style == "debug_modify"
                            else ""
                        ),
                        candidate_code=code_map.get(p_key, ""),
                        reference_solution=ref_code,
                        expected_complexity=part.expected_complexity,
                        feedback=str(fb.get("feedback") or ""),
                        approach_walkthrough=str(fb.get("approach_walkthrough") or ""),
                        improvement_tips=tips,
                        failed_cases=_extract_failed_cases(hs),
                    ).model_dump()
                )

            debrief_data = build_structured_debrief(
                eval_json.get("debrief"), bp, interview_lang
            )

            raw_en = eval_json.get("english_diagnostics") or {}
            english_diag = EnglishDiagnosticsReport(
                fluency_summary=str(raw_en.get("fluency_summary") or "暂无口语表现数据。"),
                vocabulary_feedback=str(raw_en.get("vocabulary_feedback") or "暂无专业词汇分析。"),
                speaking_upgrades=[
                    SpeakingUpgradeItem(
                        original_quote=str(u.get("original_quote") or ""),
                        improved_expression=str(u.get("improved_expression") or ""),
                        reason=str(u.get("reason") or ""),
                    )
                    for u in (raw_en.get("speaking_upgrades") or [])
                    if isinstance(u, dict) and u.get("improved_expression")
                ],
                reading_misses=[
                    ReadingMissItem(
                        part_number=int(m.get("part_number") or 1),
                        missed_constraint=str(m.get("missed_constraint") or ""),
                        impact=str(m.get("impact") or ""),
                    )
                    for m in (raw_en.get("reading_misses") or [])
                    if isinstance(m, dict) and m.get("missed_constraint")
                ],
            ).model_dump()

            existing_eval = (
                await db.execute(
                    select(KaratEvaluation).where(KaratEvaluation.session_id == session.id)
                )
            ).scalars().first()
            if existing_eval:
                existing_eval.karat_recommendation = recommendation
                existing_eval.overall_score = overall_score
                existing_eval.dimension_scores_json = dimension_scores
                existing_eval.part_breakdown_json = part_breakdown
                existing_eval.hidden_test_summary_json = hidden_summary
                existing_eval.english_diagnostics_json = english_diag
                existing_eval.debrief_json = debrief_data
                existing_eval.executive_summary = str(eval_json.get("executive_summary") or "")
                existing_eval.evaluator_model = session.evaluator_model_key
            else:
                db.add(
                    KaratEvaluation(
                        session_id=session.id,
                        karat_recommendation=recommendation,
                        overall_score=overall_score,
                        dimension_scores_json=dimension_scores,
                        part_breakdown_json=part_breakdown,
                        hidden_test_summary_json=hidden_summary,
                        english_diagnostics_json=english_diag,
                        debrief_json=debrief_data,
                        debrief_chat_json=[],
                        executive_summary=str(eval_json.get("executive_summary") or ""),
                        evaluator_model=session.evaluator_model_key,
                    )
                )

            session.phase = KaratPhase.COMPLETED.value
            if not session.ended_at:
                session.ended_at = datetime.now(timezone.utc)
            session.total_tokens = (session.total_tokens or 0) + eval_tokens

            task.status = TaskStatus.COMPLETED
            task.result = {
                "session_uid": session.session_uid,
                "karat_recommendation": recommendation,
                "overall_score": overall_score,
            }
            await db.commit()

            if eval_tokens > 0:
                await token_record_service.record_token_usage(
                    ip=ip,
                    request_path=request_path,
                    user_id=user_id,
                    db=db,
                    token_count=eval_tokens,
                    model=session.evaluator_model_key,
                )

            capture_event(
                str(user_id),
                "karat_evaluation_completed",
                properties={
                    "session_uid": session.session_uid,
                    "domain": session.domain,
                    "level": session.level,
                    "recommendation": recommendation,
                    "overall_score": overall_score,
                    "token_count": eval_tokens,
                },
            )
        except Exception as exc:
            logger.error("Karat eval task %s failed: %s\n%s", task_id, exc, traceback.format_exc())
            if task:
                task.status = TaskStatus.FAILED
                task.error_message = str(exc)
                await db.commit()


async def get_evaluation_report(
    db: AsyncSession,
    session_uid: str,
    user_id: int | None = None,
    *,
    allow_admin: bool = False,
) -> KaratEvaluationReport | None:
    session = (
        await db.execute(select(KaratSession).where(KaratSession.session_uid == session_uid))
    ).scalars().first()
    if not session:
        raise LookupError("Karat session not found")
    if not allow_admin and session.user_id != user_id:
        raise PermissionError("Permission denied")

    ev = (
        await db.execute(select(KaratEvaluation).where(KaratEvaluation.session_id == session.id))
    ).scalars().first()
    if not ev:
        return None

    qset = await db.get(KaratQuestionSet, session.question_set_id)
    bp = resolve_session_blueprint(session, qset)[0] if qset else None
    interview_lang = getattr(session, "interview_language", "en")
    coding_style = getattr(session, "coding_style", "greenfield") or "greenfield"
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

    parent_comparison = None
    if session.parent_session_id:
        parent_s = await db.get(KaratSession, session.parent_session_id)
        parent_ev = (
            await db.execute(
                select(KaratEvaluation).where(
                    KaratEvaluation.session_id == session.parent_session_id
                )
            )
        ).scalars().first()
        if parent_s and parent_ev:
            parent_comparison = {
                "parent_session_uid": parent_s.session_uid,
                "parent_recommendation": parent_ev.karat_recommendation,
                "parent_overall_score": parent_ev.overall_score,
                "score_delta": round(ev.overall_score - parent_ev.overall_score, 1),
                "parent_dimension_scores": parent_ev.dimension_scores_json,
            }

    duration_used = 0
    if session.started_at and session.ended_at:
        s_at = session.started_at.replace(tzinfo=timezone.utc) if session.started_at.tzinfo is None else session.started_at
        e_at = session.ended_at.replace(tzinfo=timezone.utc) if session.ended_at.tzinfo is None else session.ended_at
        duration_used = max(0, int((e_at - s_at).total_seconds()))

    # Hydrate prompt_markdown & failed_cases on legacy reports transparently
    bp_parts_map = {p.part_number: p for p in (bp.coding_parts if bp else [])}
    hidden_summary = ev.hidden_test_summary_json or {}
    enriched_parts: list[PartBreakdownItem] = []
    for raw_p in (ev.part_breakdown_json or []):
        p_dict = dict(raw_p)
        p_num = int(p_dict.get("part_number", 1))
        bp_part = bp_parts_map.get(p_num)
        if not p_dict.get("prompt_markdown") and bp_part:
            p_dict["prompt_markdown"] = (
                (bp_part.prompt_markdown_zh or bp_part.prompt_markdown_en)
                if interview_lang == "zh"
                else bp_part.prompt_markdown_en
            )
        if not p_dict.get("failed_cases"):
            hs = hidden_summary.get(str(p_num)) or {}
            p_dict["failed_cases"] = [fc.model_dump() for fc in _extract_failed_cases(hs)]
        if not p_dict.get("debug_starter_code") and coding_style == "debug_modify" and bp_part:
            p_dict["debug_starter_code"] = bp_part.debug_starter_code.get(session.language) or ""
        enriched_parts.append(PartBreakdownItem(**p_dict))

    raw_debrief = getattr(ev, "debrief_json", None)
    has_ai_debrief = bool(
        isinstance(raw_debrief, dict)
        and (
            raw_debrief.get("pacing_diagnosis")
            or raw_debrief.get("next_attempt_plan")
            or any(
                isinstance(r, dict) and (r.get("better_answer_en") or r.get("better_answer_zh"))
                for r in (raw_debrief.get("discussion_reviews") or [])
            )
        )
    )
    debrief_obj = DebriefCoachingReport(
        **build_structured_debrief(raw_debrief, bp, interview_lang)
    )

    raw_chat = getattr(ev, "debrief_chat_json", None) or []
    debrief_chat = [
        DebriefCoachMessage(
            role=m["role"],
            content=str(m.get("content") or ""),
            created_at=m.get("created_at"),
        )
        for m in raw_chat
        if isinstance(m, dict) and m.get("role") in ("user", "assistant")
    ]

    ai_code_snap_parts = (
        await db.execute(
            select(KaratCodeSnapshot.part_number).where(
                KaratCodeSnapshot.session_id == session.id,
                KaratCodeSnapshot.trigger_type == "ai_assist",
            )
        )
    ).scalars().all()
    ai_code_snap_count = len(ai_code_snap_parts)
    ai_assisted_parts = sorted(
        {int(p) for p in ai_code_snap_parts}
        | {
            int(t.meta_json["part_number"])
            for t in turns
            if t.role == "system_event"
            and isinstance(t.meta_json, dict)
            and t.meta_json.get("ai_assist")
            and t.meta_json.get("action") == "code"
            and t.meta_json.get("part_number") is not None
        }
    )
    ai_assist_total, _, ai_assist_code = compute_ai_assist_counts(
        [(t.role, t.meta_json) for t in turns],
        ai_code_snapshot_count=ai_code_snap_count,
    )
    integrity_summary = compute_integrity_summary(
        [
            (t.elapsed_seconds, t.phase, t.meta_json)
            for t in turns
            if t.role == "telemetry_event"
        ],
        ai_assist_count=ai_assist_total,
        ai_assist_code_count=ai_assist_code,
    )

    return KaratEvaluationReport(
        session_uid=session.session_uid,
        question_title=(
            ((qset.blueprint_json or {}).get("title_zh") or qset.title)
            if (qset and interview_lang == "zh")
            else (qset.title if qset else "")
        ),
        domain=session.domain,
        level=session.level,
        template_type=session.template_type,
        interview_language=interview_lang,
        mode=session.mode,
        coding_style=coding_style,
        language=session.language,
        karat_recommendation=ev.karat_recommendation,
        overall_score=ev.overall_score,
        dimension_scores=ev.dimension_scores_json,
        executive_summary=ev.executive_summary,
        part_breakdown=enriched_parts,
        hidden_test_summary=hidden_summary,
        english_diagnostics=EnglishDiagnosticsReport(**(ev.english_diagnostics_json or {})),
        debrief=debrief_obj,
        debrief_chat=debrief_chat,
        has_ai_debrief=has_ai_debrief,
        transcript=[
            TranscriptTurnItem(
                seq=t.seq,
                role=t.role,
                phase=t.phase,
                text=t.text,
                hint_level=t.hint_level,
                elapsed_seconds=t.elapsed_seconds,
                ai_assisted=bool((t.meta_json or {}).get("ai_assisted"))
                if isinstance(t.meta_json, dict)
                else False,
                ai_assist_quality=(t.meta_json or {}).get("ai_assist_quality")
                if isinstance(t.meta_json, dict)
                else None,
                created_at=t.created_at,
            )
            for t in turns
            if t.role in ("interviewer", "candidate")
        ],
        hint_count=session.hint_count,
        ai_assist_count=ai_assist_total,
        ai_assisted_parts=ai_assisted_parts,
        integrity_summary=KaratIntegritySummary(**integrity_summary.to_dict()),
        duration_used_seconds=duration_used,
        evaluator_model=ev.evaluator_model,
        parent_comparison=parent_comparison,
        is_shared=bool(getattr(session, "share_token", None)),
        share_token=getattr(session, "share_token", None),
        shared_at=getattr(session, "shared_at", None),
        created_at=ev.created_at,
    )


async def enable_session_share(
    db: AsyncSession,
    session_uid: str,
    user_id: int | None = None,
    *,
    is_admin: bool = False,
) -> KaratShareStatusResponse:
    """Enable (or idempotently return) a revocable read-only share link for an evaluated session."""
    stmt = select(KaratSession).where(KaratSession.session_uid == session_uid)
    if not is_admin:
        stmt = stmt.where(KaratSession.deleted_at.is_(None))
    session = (await db.execute(stmt)).scalars().first()
    if not session:
        raise LookupError("未找到该 Karat 模拟面试记录")
    if not is_admin and session.user_id != user_id:
        raise PermissionError("无权分享他人的模拟面试报告")

    ev = (
        await db.execute(select(KaratEvaluation).where(KaratEvaluation.session_id == session.id))
    ).scalars().first()
    if not ev:
        raise ValueError("该场考试尚未生成评估报告，完成后才可开启分享")

    if not session.share_token:
        session.share_token = secrets.token_urlsafe(24)
        session.shared_at = datetime.now(timezone.utc)
        await db.commit()
        await db.refresh(session)

    return KaratShareStatusResponse(
        is_shared=True,
        share_token=session.share_token,
        shared_at=session.shared_at,
        share_path=f"/karat/shared/{session.share_token}",
    )


async def revoke_session_share(
    db: AsyncSession,
    session_uid: str,
    user_id: int | None = None,
    *,
    is_admin: bool = False,
) -> KaratShareStatusResponse:
    """Revoke an active read-only share link immediately."""
    stmt = select(KaratSession).where(KaratSession.session_uid == session_uid)
    if not is_admin:
        stmt = stmt.where(KaratSession.deleted_at.is_(None))
    session = (await db.execute(stmt)).scalars().first()
    if not session:
        raise LookupError("未找到该 Karat 模拟面试记录")
    if not is_admin and session.user_id != user_id:
        raise PermissionError("无权操作他人的分享状态")

    if session.share_token is not None or session.shared_at is not None:
        session.share_token = None
        session.shared_at = None
        await db.commit()

    return KaratShareStatusResponse(
        is_shared=False,
        share_token=None,
        shared_at=None,
        share_path=None,
    )


async def get_shared_evaluation_report(
    db: AsyncSession, share_token: str
) -> KaratSharedReport:
    """Load a privacy-safe read-only Karat report by its revocable share token (public access)."""
    clean_token = (share_token or "").strip()
    if not clean_token or len(clean_token) < 12:
        raise LookupError("分享链接无效或已关闭")

    session = (
        await db.execute(
            select(KaratSession).where(KaratSession.share_token == clean_token)
        )
    ).scalars().first()
    if not session:
        raise LookupError("分享链接不存在或已被创建者关闭")

    report = await get_evaluation_report(db, session.session_uid, allow_admin=True)
    if not report:
        raise LookupError("该场评估报告尚未生成")

    owner = await db.get(User, session.user_id)
    candidate_name = owner.username if owner and owner.username else f"Candidate #{session.user_id}"

    return KaratSharedReport(
        share_token=clean_token,
        shared_at=session.shared_at,
        candidate_name=candidate_name,
        question_title=report.question_title,
        domain=report.domain,
        level=report.level,
        template_type=report.template_type,
        interview_language=report.interview_language,
        mode=report.mode,
        coding_style=report.coding_style,
        language=report.language,
        karat_recommendation=report.karat_recommendation,
        overall_score=report.overall_score,
        dimension_scores=report.dimension_scores,
        executive_summary=report.executive_summary,
        part_breakdown=report.part_breakdown,
        english_diagnostics=report.english_diagnostics,
        debrief=report.debrief,
        transcript=report.transcript,
        hint_count=report.hint_count,
        ai_assist_count=report.ai_assist_count,
        ai_assisted_parts=report.ai_assisted_parts,
        integrity_summary=report.integrity_summary,
        duration_used_seconds=report.duration_used_seconds,
        created_at=report.created_at,
    )
