"""CMS analytics, friction diagnostics, session replay & question bank management for Karat."""
from __future__ import annotations

from collections import defaultdict
from dataclasses import asdict
from datetime import datetime, timedelta, timezone
from difflib import SequenceMatcher
import math
from typing import Any, Optional

from sqlalchemy import ColumnElement, desc, false, func, or_, select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import aliased

from app.core.karat_models import KARAT_DOMAINS
from app.models.ai_task import AITask, TaskStatus
from app.models.karat import (
    KaratCodeSnapshot,
    KaratDepartment,
    KaratEvaluation,
    KaratPhase,
    KaratQuestionSet,
    KaratSession,
    KaratTranscriptTurn,
    KaratUserProfile,
)
from app.models.user import User
from app.schemas.admin import PaginationMeta
from app.schemas.karat_admin import (
    KaratAdminCodeSnapshot,
    KaratAdminIntegrityEvent,
    KaratAdminOverviewResponse,
    KaratAdminQuestionSetItem,
    KaratAdminSessionDetailResponse,
    KaratAdminSessionItem,
    KaratAdminSessionListResponse,
    KaratAdminTranscriptTurn,
    KaratBreakdownBucket,
    KaratDailyPoint,
    KaratDomainStat,
    KaratFunnelStep,
    KaratRecentCoachQuestionItem,
    KaratTopLearnerItem,
)
from app.services.karat.integrity import (
    IntegritySummary,
    compute_integrity_summary,
    format_telemetry_event_summary,
)
from app.services.karat.orchestrator import (
    compute_ai_assist_counts,
    normalize_audit_text,
)
from app.services.karat.profile_service import (
    EnrichedProfileSummary,
    build_enriched_profile_map,
)

STALLED_MINUTES = 90
HIGH_LATENCY_MS = 5000
LEGACY_HIGH_LATENCY_MS = 15000
ACTIVE_PHASES = {
    KaratPhase.LOBBY.value,
    KaratPhase.INTRO.value,
    KaratPhase.DISCUSSION.value,
    KaratPhase.CODING_P1.value,
    KaratPhase.CODING_P2.value,
    KaratPhase.CODING_P3.value,
    KaratPhase.WRAP_UP.value,
    KaratPhase.EVALUATING.value,
}


def _to_utc(dt: datetime | None) -> datetime | None:
    if dt is None:
        return None
    return dt.replace(tzinfo=timezone.utc) if dt.tzinfo is None else dt.astimezone(timezone.utc)


def _compute_duration_used(s: KaratSession) -> int:
    s_at = _to_utc(s.started_at)
    e_at = _to_utc(s.ended_at)
    if s_at and e_at:
        return max(0, int((e_at - s_at).total_seconds()))
    return 0


def _is_session_stalled(s: KaratSession, now_utc: datetime) -> bool:
    if s.phase not in ACTIVE_PHASES:
        return False
    ref = _to_utc(s.updated_at) or _to_utc(s.started_at) or _to_utc(s.created_at)
    if not ref:
        return False
    return (now_utc - ref) >= timedelta(minutes=STALLED_MINUTES)


def _percentile(sorted_vals: list[int], pct: float) -> Optional[int]:
    if not sorted_vals:
        return None
    idx = min(len(sorted_vals) - 1, max(0, math.ceil(len(sorted_vals) * pct) - 1))
    return int(sorted_vals[idx])


def _extract_interviewer_latency(
    latency_ms: int | None,
    meta_json: Any,
) -> tuple[int, bool, dict[str, Optional[int]]]:
    """Extract AI response latency and whether it uses the new first-response (TTFA) caliber.

    New turns record `meta_json["timing"]["metric"] == "ttfa"`, where `latency_ms` is the
    perceived first-response latency (TTFA / TTFT after STT finishes).
    Historical pre-fix turns lacked `meta_json["timing"]` and recorded end-to-end full-turn
    duration (STT + multi-sentence LLM completion + all sentences' TTS drain).
    """
    timing = meta_json.get("timing") if isinstance(meta_json, dict) else None
    if isinstance(timing, dict) and timing.get("metric"):
        first_audio = int(timing["first_audio_ms"]) if timing.get("first_audio_ms") else None
        first_text = int(timing["first_text_ms"]) if timing.get("first_text_ms") else None
        stt_val = int(timing["stt_ms"]) if timing.get("stt_ms") is not None else None
        ai_total = int(timing["ai_total_ms"]) if timing.get("ai_total_ms") else None
        effective = first_audio or first_text or int(latency_ms or 0) or ai_total or 0
        return (
            effective,
            False,
            {
                "first_text_ms": first_text,
                "first_audio_ms": first_audio,
                "stt_ms": stt_val,
                "total_stream_ms": ai_total,
            },
        )
    return (
        int(latency_ms or 0),
        True,
        {
            "first_text_ms": None,
            "first_audio_ms": None,
            "stt_ms": None,
            "total_stream_ms": None,
        },
    )


def _summarize_session_latencies(
    ttfa_lats: list[int],
    legacy_lats: list[int],
) -> tuple[Optional[int], Optional[int], bool, bool]:
    """Return (avg_latency_ms, max_latency_ms, latency_is_legacy, is_high_latency)."""
    if ttfa_lats:
        avg_lat = int(sum(ttfa_lats) / len(ttfa_lats))
        max_lat = max(ttfa_lats)
        return avg_lat, max_lat, False, avg_lat >= HIGH_LATENCY_MS
    if legacy_lats:
        avg_lat = int(sum(legacy_lats) / len(legacy_lats))
        max_lat = max(legacy_lats)
        return avg_lat, max_lat, True, avg_lat >= LEGACY_HIGH_LATENCY_MS
    return None, None, False, False


def _make_buckets(counts: dict[str, int], label_map: dict[str, str], total: int) -> list[KaratBreakdownBucket]:
    items = []
    for k, cnt in sorted(counts.items(), key=lambda kv: (-kv[1], kv[0])):
        items.append(
            KaratBreakdownBucket(
                key=k,
                label=label_map.get(k, k),
                count=cnt,
                percentage=round((cnt / total) * 100, 1) if total else 0.0,
            )
        )
    return items


def _extract_snapshot_ai_meta(details: Any) -> tuple[bool, Optional[str], Optional[str]]:
    if isinstance(details, list):
        for entry in details:
            if isinstance(entry, dict) and entry.get("ai_assisted"):
                q = str(entry.get("ai_assist_quality") or "") or None
                src = str(entry.get("ai_assist_source") or "") or None
                return True, q, src
    return False, None, None


def _detect_snapshot_ai_assist(
    sn: KaratCodeSnapshot,
    ai_code_refs_by_part: dict[int, list[tuple[int, str, Optional[str]]]],
) -> tuple[bool, Optional[str], Optional[str]]:
    meta_flag, meta_quality, meta_source = _extract_snapshot_ai_meta(sn.test_details_json)
    if sn.trigger_type == "ai_assist":
        return True, meta_quality, "ai_generated"

    refs = ai_code_refs_by_part.get(sn.part_number) or []
    # Irreversible Part-level taint: once AI code was generated for this Part,
    # EVERY subsequent snapshot on that Part (run, submit, auto, final) is flagged,
    # even if the user clicked Reset, renamed variables, or switched language.
    preceding_refs = [r for r in refs if r[0] <= sn.id]
    if preceding_refs:
        latest_quality = preceding_refs[-1][2] or meta_quality
        return True, latest_quality, meta_source or "part_tainted"

    if meta_flag:
        return True, meta_quality, meta_source or "direct"

    if not refs or not sn.code:
        return False, None, None
    norm_code = normalize_audit_text(sn.code)
    if not norm_code:
        return False, None, None
    for _, ref_norm, ref_quality in refs:
        if not ref_norm:
            continue
        if norm_code == ref_norm:
            return True, ref_quality, "matched_code"
        if min(len(norm_code), len(ref_norm)) >= 20 and SequenceMatcher(
            None, norm_code, ref_norm
        ).ratio() >= 0.70:
            return True, ref_quality, "matched_code"
    return False, None, None


def _learner_identity(
    user_id: int, user: User | None, profile: EnrichedProfileSummary | None
) -> dict[str, Any]:
    return {
        "user_id": user_id,
        "username": user.username if user else f"User#{user_id}",
        "email": user.email if user else "-",
        **(asdict(profile) if profile else {}),
    }


def _positive_id(value: str) -> int | None:
    if len(value) <= 10 and value.isascii() and value.isdigit():
        parsed = int(value)
        if 0 < parsed <= 2_147_483_647:
            return parsed
    return None


def _profile_scope_filters(
    *,
    spm_filter: Optional[str],
    department_filter: Optional[str],
    current_user_id: Optional[int],
) -> list[ColumnElement[bool]]:
    """Apply the same scope to sessions and failed tasks, including users without a profile."""
    conditions = []
    spm_key = (spm_filter or "").strip()
    if spm_key and spm_key != "all":
        if spm_key == "unassigned":
            conditions.append(KaratUserProfile.spm_user_id.is_(None))
        else:
            spm_id = current_user_id if spm_key == "mine" else _positive_id(spm_key)
            conditions.append(KaratUserProfile.spm_user_id == spm_id if spm_id else false())

    dept_key = (department_filter or "").strip()
    if dept_key and dept_key != "all":
        if dept_key in ("none", "unassigned"):
            conditions.append(KaratUserProfile.department_id.is_(None))
        else:
            department_id = _positive_id(dept_key)
            conditions.append(
                KaratUserProfile.department_id == department_id if department_id else false()
            )

    return conditions


class KaratAdminAnalyticsService:
    async def get_overview(
        self,
        db: AsyncSession,
        days: Optional[int] = None,
        *,
        spm_filter: Optional[str] = None,
        department_filter: Optional[str] = None,
        current_user_id: Optional[int] = None,
    ) -> KaratAdminOverviewResponse:
        now_utc = datetime.now(timezone.utc)
        cutoff = (now_utc - timedelta(days=days)) if days else None

        scope = _profile_scope_filters(
            spm_filter=spm_filter,
            department_filter=department_filter,
            current_user_id=current_user_id,
        )
        sess_stmt = select(KaratSession).order_by(desc(KaratSession.created_at))
        if scope:
            sess_stmt = sess_stmt.outerjoin(
                KaratUserProfile, KaratUserProfile.user_id == KaratSession.user_id
            ).where(*scope)
        if cutoff is not None:
            sess_stmt = sess_stmt.where(KaratSession.created_at >= cutoff)
        sessions = list((await db.execute(sess_stmt)).scalars().all())

        session_ids = [s.id for s in sessions]
        user_ids = {s.user_id for s in sessions}
        qset_ids = {s.question_set_id for s in sessions}
        parent_ids = {s.parent_session_id for s in sessions if s.parent_session_id}

        users_map: dict[int, User] = {}
        if user_ids:
            u_rows = (await db.execute(select(User).where(User.id.in_(user_ids)))).scalars().all()
            users_map = {u.id: u for u in u_rows}
        profiles_map = await build_enriched_profile_map(db, user_ids, for_admin=True)

        qsets_map: dict[int, KaratQuestionSet] = {}
        if qset_ids:
            q_rows = (
                await db.execute(select(KaratQuestionSet).where(KaratQuestionSet.id.in_(qset_ids)))
            ).scalars().all()
            qsets_map = {q.id: q for q in q_rows}

        eval_ids = set(session_ids) | parent_ids
        evals_map: dict[int, KaratEvaluation] = {}
        if eval_ids:
            e_rows = (
                await db.execute(
                    select(KaratEvaluation).where(KaratEvaluation.session_id.in_(eval_ids))
                )
            ).scalars().all()
            evals_map = {e.session_id: e for e in e_rows}

        # Turn latencies & phase reach
        turns_by_session: dict[int, list[KaratTranscriptTurn]] = defaultdict(list)
        all_ttfa_latencies: list[int] = []
        all_legacy_latencies: list[int] = []
        if session_ids:
            t_rows = (
                await db.execute(
                    select(KaratTranscriptTurn).where(
                        KaratTranscriptTurn.session_id.in_(session_ids)
                    )
                )
            ).scalars().all()
            for t in t_rows:
                turns_by_session[t.session_id].append(t)
                if t.role == "interviewer":
                    eff_lat, is_leg, _ = _extract_interviewer_latency(t.latency_ms, t.meta_json)
                    if eff_lat > 0:
                        if is_leg:
                            all_legacy_latencies.append(eff_lat)
                        else:
                            all_ttfa_latencies.append(eff_lat)

        # Code runs & AI-assist code snapshots per session
        code_runs_by_session: dict[int, int] = defaultdict(int)
        ai_code_snaps_by_session: dict[int, int] = defaultdict(int)
        if session_ids:
            snap_rows = (
                await db.execute(
                    select(KaratCodeSnapshot.session_id, KaratCodeSnapshot.trigger_type).where(
                        KaratCodeSnapshot.session_id.in_(session_ids)
                    )
                )
            ).all()
            for sid, trig in snap_rows:
                if trig in ("run", "submit"):
                    code_runs_by_session[sid] += 1
                elif trig == "ai_assist":
                    ai_code_snaps_by_session[sid] += 1

        # A failed generation can precede the user's first session, so scope tasks by owner.
        task_stmt = select(AITask.task_type, func.count()).where(
            AITask.task_type.in_(["KARAT_EVALUATE", "KARAT_GENERATE_QUESTION"]),
            AITask.status == TaskStatus.FAILED,
        )
        if scope:
            task_stmt = task_stmt.outerjoin(
                KaratUserProfile, KaratUserProfile.user_id == AITask.user_id
            ).where(*scope)
        if cutoff is not None:
            task_stmt = task_stmt.where(AITask.created_at >= cutoff)
        failed_counts = dict((await db.execute(task_stmt.group_by(AITask.task_type))).all())
        failed_eval_tasks = failed_counts.get("KARAT_EVALUATE", 0)
        failed_gen_tasks = failed_counts.get("KARAT_GENERATE_QUESTION", 0)

        total_sessions = len(sessions)
        unique_users = len(user_ids)
        completed_sessions = sum(1 for s in sessions if s.phase == KaratPhase.COMPLETED.value)
        abandoned_sessions = sum(1 for s in sessions if s.phase == KaratPhase.ABANDONED.value)
        stalled_sessions = sum(1 for s in sessions if _is_session_stalled(s, now_utc))
        active_sessions = max(0, total_sessions - completed_sessions - abandoned_sessions - stalled_sessions)

        completion_rate = round((completed_sessions / total_sessions) * 100, 1) if total_sessions else 0.0

        scores: list[float] = []
        passed_evals = 0
        redo_sessions = 0
        redo_deltas: list[float] = []
        debrief_adopted = 0
        debrief_msgs_total = 0
        total_tokens = 0
        high_hint_sessions = 0
        high_latency_sessions = 0
        zero_code_run_coding = 0
        ai_assisted_sessions = 0
        external_integrity_alert_sessions = 0

        dim_sums: dict[str, float] = defaultdict(float)
        dim_counts: dict[str, int] = defaultdict(int)
        rec_counts: dict[str, int] = defaultdict(int)
        lang_counts: dict[str, int] = defaultdict(int)
        mode_counts: dict[str, int] = defaultdict(int)
        coding_style_counts: dict[str, int] = defaultdict(int)
        prog_lang_counts: dict[str, int] = defaultdict(int)

        domain_bucket: dict[str, dict[str, Any]] = defaultdict(
            lambda: {"sessions": 0, "completed": 0, "scores": [], "hints": 0}
        )
        daily_bucket: dict[str, dict[str, Any]] = defaultdict(
            lambda: {"started": 0, "completed": 0, "scores": []}
        )
        learner_bucket: dict[int, dict[str, Any]] = defaultdict(
            lambda: {
                "sessions": [],
                "completed": 0,
                "scores": [],
                "zh": 0,
                "en": 0,
                "debrief_q": 0,
                "last_at": None,
            }
        )
        recent_coach_questions: list[KaratRecentCoachQuestionItem] = []

        # Funnel counters
        f_discussion = 0
        f_p1 = 0
        f_p2 = 0
        f_p3 = 0

        for s in sessions:
            ev = evals_map.get(s.id)
            turns = turns_by_session.get(s.id, [])
            sess_ttfa_lats: list[int] = []
            sess_legacy_lats: list[int] = []
            for t in turns:
                if t.role == "interviewer":
                    eff_lat, is_leg, _ = _extract_interviewer_latency(t.latency_ms, t.meta_json)
                    if eff_lat > 0:
                        if is_leg:
                            sess_legacy_lats.append(eff_lat)
                        else:
                            sess_ttfa_lats.append(eff_lat)
            _, _, _, sess_is_high_lat = _summarize_session_latencies(
                sess_ttfa_lats, sess_legacy_lats
            )

            total_tokens += int(s.total_tokens or 0)
            if (s.hint_count or 0) >= 3:
                high_hint_sessions += 1
            if sess_is_high_lat:
                high_latency_sessions += 1
            if (s.unlocked_part or 0) >= 1 and code_runs_by_session.get(s.id, 0) == 0:
                zero_code_run_coding += 1
            ai_tot, _, ai_code = compute_ai_assist_counts(
                [(t.role, t.meta_json) for t in turns],
                ai_code_snapshot_count=ai_code_snaps_by_session.get(s.id, 0),
            )
            if ai_tot > 0:
                ai_assisted_sessions += 1
            integ = compute_integrity_summary(
                [
                    (t.elapsed_seconds, t.phase, t.meta_json)
                    for t in turns
                    if t.role == "telemetry_event"
                ],
                ai_assist_count=ai_tot,
                ai_assist_code_count=ai_code,
            )
            if integ.audit_flags:
                external_integrity_alert_sessions += 1

            # Funnel reach
            had_disc = any(t.phase == KaratPhase.DISCUSSION.value for t in turns) or s.phase != KaratPhase.LOBBY.value
            if had_disc:
                f_discussion += 1
            if (s.unlocked_part or 0) >= 1:
                f_p1 += 1
            if (s.unlocked_part or 0) >= 2:
                f_p2 += 1
            if (s.unlocked_part or 0) >= 3:
                f_p3 += 1

            # Breakdowns
            iv_lang = getattr(s, "interview_language", "en") or "en"
            lang_counts[iv_lang] += 1
            mode_counts[s.mode or "practice"] += 1
            coding_style_counts[getattr(s, "coding_style", "greenfield") or "greenfield"] += 1
            prog_lang_counts[s.language or "python"] += 1

            dbkt = domain_bucket[s.domain]
            dbkt["sessions"] += 1
            dbkt["hints"] += int(s.hint_count or 0)
            if s.phase == KaratPhase.COMPLETED.value:
                dbkt["completed"] += 1

            c_utc = _to_utc(s.created_at)
            if c_utc:
                day_key = c_utc.strftime("%Y-%m-%d")
                daily_bucket[day_key]["started"] += 1
                if s.phase == KaratPhase.COMPLETED.value:
                    daily_bucket[day_key]["completed"] += 1

            lb = learner_bucket[s.user_id]
            lb["sessions"].append(s)
            if iv_lang == "zh":
                lb["zh"] += 1
            else:
                lb["en"] += 1
            if s.phase == KaratPhase.COMPLETED.value:
                lb["completed"] += 1
            if c_utc and (lb["last_at"] is None or c_utc > lb["last_at"]):
                lb["last_at"] = c_utc

            if s.parent_session_id:
                redo_sessions += 1

            if ev:
                score_val = float(ev.overall_score)
                scores.append(score_val)
                dbkt["scores"].append(score_val)
                lb["scores"].append((c_utc or now_utc, score_val))
                if c_utc:
                    daily_bucket[c_utc.strftime("%Y-%m-%d")]["scores"].append(score_val)

                rec = ev.karat_recommendation or "Requires Further Review"
                rec_counts[rec] += 1
                if rec in ("Fast Track", "Invite to Next Round"):
                    passed_evals += 1

                for d_key, d_val in (ev.dimension_scores_json or {}).items():
                    try:
                        dim_sums[d_key] += float(d_val)
                        dim_counts[d_key] += 1
                    except (TypeError, ValueError):
                        pass

                if s.parent_session_id and s.parent_session_id in evals_map:
                    p_ev = evals_map[s.parent_session_id]
                    redo_deltas.append(round(score_val - float(p_ev.overall_score), 1))

                chat_msgs = [
                    m
                    for m in (getattr(ev, "debrief_chat_json", None) or [])
                    if isinstance(m, dict) and m.get("role") == "user" and str(m.get("content") or "").strip()
                ]
                if chat_msgs:
                    debrief_adopted += 1
                    debrief_msgs_total += len(chat_msgs)
                    lb["debrief_q"] += len(chat_msgs)
                    identity = _learner_identity(
                        s.user_id, users_map.get(s.user_id), profiles_map.get(s.user_id)
                    )
                    qs = qsets_map.get(s.question_set_id)
                    q_title = (
                        ((qs.blueprint_json or {}).get("title_zh") or qs.title)
                        if (qs and iv_lang == "zh")
                        else (qs.title if qs else "")
                    )
                    for m in reversed(chat_msgs):
                        recent_coach_questions.append(
                            KaratRecentCoachQuestionItem(
                                session_uid=s.session_uid,
                                **identity,
                                domain=s.domain,
                                question_title=q_title,
                                question=str(m.get("content") or "").strip()[:240],
                                created_at=m.get("created_at"),
                            )
                        )

        primary_latencies = all_ttfa_latencies if all_ttfa_latencies else all_legacy_latencies
        overview_latency_is_legacy = (not all_ttfa_latencies) and bool(all_legacy_latencies)
        primary_latencies.sort()
        avg_latency_ms = (
            int(sum(primary_latencies) / len(primary_latencies)) if primary_latencies else None
        )
        p95_latency_ms = _percentile(primary_latencies, 0.95)
        avg_score = round(sum(scores) / len(scores), 1) if scores else None
        pass_rate = round((passed_evals / len(scores)) * 100, 1) if scores else 0.0
        redo_rate = round((redo_sessions / total_sessions) * 100, 1) if total_sessions else 0.0
        redo_avg_delta = round(sum(redo_deltas) / len(redo_deltas), 1) if redo_deltas else None
        debrief_adoption_rate = (
            round((debrief_adopted / completed_sessions) * 100, 1) if completed_sessions else 0.0
        )
        avg_tokens_per_session = int(total_tokens / total_sessions) if total_sessions else 0

        funnel = [
            KaratFunnelStep(key="started", label="创建并开考", count=total_sessions, rate=100.0 if total_sessions else 0.0),
            KaratFunnelStep(key="discussion", label="完成开场进入问答/编码", count=f_discussion, rate=round(f_discussion / total_sessions * 100, 1) if total_sessions else 0.0),
            KaratFunnelStep(key="part1", label="解锁 Part 1", count=f_p1, rate=round(f_p1 / total_sessions * 100, 1) if total_sessions else 0.0),
            KaratFunnelStep(key="part2", label="推进至 Part 2", count=f_p2, rate=round(f_p2 / total_sessions * 100, 1) if total_sessions else 0.0),
            KaratFunnelStep(key="part3", label="冲刺 Part 3", count=f_p3, rate=round(f_p3 / total_sessions * 100, 1) if total_sessions else 0.0),
            KaratFunnelStep(key="completed", label="交卷并完成 AI 评级", count=completed_sessions, rate=completion_rate),
            KaratFunnelStep(key="debrief_coach", label="使用 AI 复盘私教追问", count=debrief_adopted, rate=round(debrief_adopted / total_sessions * 100, 1) if total_sessions else 0.0),
        ]

        dimension_averages = {
            k: round(dim_sums[k] / dim_counts[k], 2)
            for k in (
                "problem_solving",
                "working_code",
                "complexity_analysis",
                "autonomy_pacing",
                "english_communication",
            )
            if dim_counts[k] > 0
        }

        # Domain stats ordered by official KARAT_DOMAINS list (include zero-count domains too? Show active + registered)
        domain_stats: list[KaratDomainStat] = []
        known_domain_keys = [d["key"] for d in KARAT_DOMAINS]
        all_domain_keys = known_domain_keys + [k for k in domain_bucket.keys() if k not in known_domain_keys]
        for dk in all_domain_keys:
            b = domain_bucket.get(dk)
            cnt = b["sessions"] if b else 0
            comp = b["completed"] if b else 0
            sc = b["scores"] if b else []
            hints = b["hints"] if b else 0
            domain_stats.append(
                KaratDomainStat(
                    domain=dk,
                    sessions=cnt,
                    completed=comp,
                    completion_rate=round((comp / cnt) * 100, 1) if cnt else 0.0,
                    avg_score=round(sum(sc) / len(sc), 1) if sc else None,
                    avg_hints=round(hints / cnt, 1) if cnt else 0.0,
                )
            )

        # Daily trend for last 14 days
        trend_days = min(days, 30) if days else 14
        daily_trend: list[KaratDailyPoint] = []
        for offset in range(trend_days - 1, -1, -1):
            d_str = (now_utc - timedelta(days=offset)).strftime("%Y-%m-%d")
            db_item = daily_bucket.get(d_str)
            sc = db_item["scores"] if db_item else []
            daily_trend.append(
                KaratDailyPoint(
                    date=d_str,
                    started=db_item["started"] if db_item else 0,
                    completed=db_item["completed"] if db_item else 0,
                    avg_score=round(sum(sc) / len(sc), 1) if sc else None,
                )
            )

        # Top active learners
        top_learners: list[KaratTopLearnerItem] = []
        for uid, lb in learner_bucket.items():
            ordered_scores = sorted(lb["scores"], key=lambda pair: pair[0])
            best_sc = max((p[1] for p in ordered_scores), default=None)
            latest_sc = ordered_scores[-1][1] if ordered_scores else None
            lift = (
                round(ordered_scores[-1][1] - ordered_scores[0][1], 1)
                if len(ordered_scores) >= 2
                else None
            )
            top_learners.append(
                KaratTopLearnerItem(
                    **_learner_identity(uid, users_map.get(uid), profiles_map.get(uid)),
                    total_sessions=len(lb["sessions"]),
                    completed_sessions=lb["completed"],
                    best_score=best_sc,
                    latest_score=latest_sc,
                    score_lift=lift,
                    zh_sessions=lb["zh"],
                    en_sessions=lb["en"],
                    debrief_questions=lb["debrief_q"],
                    last_active_at=lb["last_at"],
                )
            )
        top_learners.sort(
            key=lambda x: (-x.total_sessions, -(x.best_score or -1), x.user_id)
        )

        # Sort recent coach questions newest first
        recent_coach_questions.sort(key=lambda q: q.created_at or "", reverse=True)

        return KaratAdminOverviewResponse(
            days=days,
            total_sessions=total_sessions,
            unique_users=unique_users,
            completed_sessions=completed_sessions,
            active_sessions=active_sessions,
            abandoned_sessions=abandoned_sessions,
            stalled_sessions=stalled_sessions,
            completion_rate=completion_rate,
            avg_score=avg_score,
            pass_rate=pass_rate,
            redo_sessions=redo_sessions,
            redo_rate=redo_rate,
            redo_avg_delta=redo_avg_delta,
            avg_latency_ms=avg_latency_ms,
            p95_latency_ms=p95_latency_ms,
            latency_is_legacy=overview_latency_is_legacy,
            debrief_adopted_sessions=debrief_adopted,
            debrief_adoption_rate=debrief_adoption_rate,
            debrief_chat_messages_total=debrief_msgs_total,
            total_tokens=total_tokens,
            avg_tokens_per_session=avg_tokens_per_session,
            failed_eval_tasks=failed_eval_tasks,
            failed_gen_tasks=failed_gen_tasks,
            high_hint_sessions=high_hint_sessions,
            high_latency_sessions=high_latency_sessions,
            zero_code_run_coding_sessions=zero_code_run_coding,
            ai_assisted_sessions=ai_assisted_sessions,
            external_integrity_alert_sessions=external_integrity_alert_sessions,
            funnel=funnel,
            dimension_averages=dimension_averages,
            domain_stats=domain_stats,
            recommendation_breakdown=_make_buckets(
                rec_counts,
                {
                    "Fast Track": "Fast Track",
                    "Invite to Next Round": "Invite to Next Round",
                    "Requires Further Review": "Requires Further Review",
                    "Do Not Pursue": "Do Not Pursue",
                },
                len(scores),
            ),
            interview_language_breakdown=_make_buckets(
                lang_counts,
                {"zh": "全中文模拟", "en": "全英文模拟"},
                total_sessions,
            ),
            mode_breakdown=_make_buckets(
                mode_counts,
                {"practice": "备考训练 (Practice)", "exam": "全真无字幕 (Exam)"},
                total_sessions,
            ),
            coding_style_breakdown=_make_buckets(
                coding_style_counts,
                {
                    "greenfield": "从零递进实现 (Greenfield)",
                    "debug_modify": "已有代码排错改造 (Debug & Modify)",
                },
                total_sessions,
            ),
            programming_language_breakdown=_make_buckets(
                prog_lang_counts,
                {k: k.upper() for k in prog_lang_counts},
                total_sessions,
            ),
            daily_trend=daily_trend,
            top_learners=top_learners[:10],
            recent_coach_questions=recent_coach_questions[:12],
        )

    async def list_sessions(
        self,
        db: AsyncSession,
        *,
        page: int = 1,
        page_size: int = 20,
        keyword: Optional[str] = None,
        domain: Optional[str] = None,
        interview_language: Optional[str] = None,
        mode: Optional[str] = None,
        phase: Optional[str] = None,
        recommendation: Optional[str] = None,
        anomaly_only: bool = False,
        banned_only: bool = False,
        is_redo: Optional[bool] = None,
        days: Optional[int] = None,
        spm_filter: Optional[str] = None,
        department_filter: Optional[str] = None,
        current_user_id: Optional[int] = None,
        sort_by: Optional[str] = None,
        sort_order: str = "desc",
    ) -> KaratAdminSessionListResponse:
        now_utc = datetime.now(timezone.utc)
        search = (keyword or "").strip()
        scope = _profile_scope_filters(
            spm_filter=spm_filter,
            department_filter=department_filter,
            current_user_id=current_user_id,
        )
        stmt = (
            select(KaratSession, User, KaratQuestionSet, KaratEvaluation)
            .outerjoin(User, User.id == KaratSession.user_id)
            .outerjoin(KaratQuestionSet, KaratQuestionSet.id == KaratSession.question_set_id)
            .outerjoin(KaratEvaluation, KaratEvaluation.session_id == KaratSession.id)
            .order_by(desc(KaratSession.created_at))
        )
        if scope or search or banned_only:
            stmt = stmt.outerjoin(
                KaratUserProfile, KaratUserProfile.user_id == KaratSession.user_id
            ).where(*scope)
        if banned_only:
            stmt = stmt.where(KaratUserProfile.is_exam_banned.is_(True))
        if days:
            stmt = stmt.where(KaratSession.created_at >= now_utc - timedelta(days=days))
        if domain:
            stmt = stmt.where(KaratSession.domain == domain)
        if interview_language:
            stmt = stmt.where(KaratSession.interview_language == interview_language)
        if mode:
            stmt = stmt.where(KaratSession.mode == mode)
        if phase and phase != "STALLED":
            stmt = stmt.where(KaratSession.phase == phase)
        if recommendation:
            stmt = stmt.where(KaratEvaluation.karat_recommendation == recommendation)
        if is_redo is True:
            stmt = stmt.where(KaratSession.parent_session_id.is_not(None))
        elif is_redo is False:
            stmt = stmt.where(KaratSession.parent_session_id.is_(None))
        if search:
            spm_user = aliased(User)
            spm_profile = aliased(KaratUserProfile)
            stmt = (
                stmt.outerjoin(KaratDepartment, KaratDepartment.id == KaratUserProfile.department_id)
                .outerjoin(spm_user, spm_user.id == KaratUserProfile.spm_user_id)
                .outerjoin(spm_profile, spm_profile.user_id == KaratUserProfile.spm_user_id)
            )
            fields = (
                KaratSession.session_uid,
                User.username,
                User.email,
                KaratUserProfile.real_name,
                KaratUserProfile.employee_id,
                KaratUserProfile.phone,
                KaratDepartment.name,
                spm_user.username,
                spm_profile.real_name,
                spm_profile.employee_id,
                KaratQuestionSet.title,
                KaratQuestionSet.blueprint_json["title_zh"].as_string(),
            )
            matches = [field.icontains(search, autoescape=True) for field in fields]
            user_id = _positive_id(search)
            if user_id is not None:
                matches.append(KaratSession.user_id == user_id)
            stmt = stmt.where(or_(*matches))

        rows = list((await db.execute(stmt)).all())
        session_ids = [s.id for s, _, _, _ in rows]
        row_user_ids = {s.user_id for s, _, _, _ in rows}
        profiles_map = await build_enriched_profile_map(db, row_user_ids, for_admin=True)
        eval_task_ids = [s.eval_task_id for s, _, _, _ in rows if s.eval_task_id]
        parent_ids = {s.parent_session_id for s, _, _, _ in rows if s.parent_session_id}

        # Batch fetch turn stats, AI-assist audit markers, telemetry, snapshot counts, eval tasks & parent UIDs
        turn_stats: dict[int, dict[str, Any]] = defaultdict(
            lambda: {
                "count": 0,
                "ttfa_latencies": [],
                "legacy_latencies": [],
                "audit_rows": [],
                "telemetry_rows": [],
            }
        )
        if session_ids:
            t_rows = (
                await db.execute(
                    select(
                        KaratTranscriptTurn.session_id,
                        KaratTranscriptTurn.role,
                        KaratTranscriptTurn.phase,
                        KaratTranscriptTurn.elapsed_seconds,
                        KaratTranscriptTurn.latency_ms,
                        KaratTranscriptTurn.meta_json,
                    ).where(KaratTranscriptTurn.session_id.in_(session_ids))
                )
            ).all()
            for sid, role, t_phase, t_elapsed, lat, meta in t_rows:
                if role in ("interviewer", "candidate"):
                    turn_stats[sid]["count"] += 1
                if role == "interviewer":
                    eff_lat, is_leg, _ = _extract_interviewer_latency(lat, meta)
                    if eff_lat > 0:
                        if is_leg:
                            turn_stats[sid]["legacy_latencies"].append(eff_lat)
                        else:
                            turn_stats[sid]["ttfa_latencies"].append(eff_lat)
                if role in ("candidate", "system_event") and meta:
                    turn_stats[sid]["audit_rows"].append((role, meta))
                if role == "telemetry_event" and meta:
                    turn_stats[sid]["telemetry_rows"].append((int(t_elapsed or 0), t_phase, meta))

        code_runs: dict[int, int] = defaultdict(int)
        ai_code_snaps: dict[int, int] = defaultdict(int)
        ai_parts_by_session: dict[int, set[int]] = defaultdict(set)
        if session_ids:
            s_rows = (
                await db.execute(
                    select(
                        KaratCodeSnapshot.session_id,
                        KaratCodeSnapshot.trigger_type,
                        KaratCodeSnapshot.part_number,
                    ).where(KaratCodeSnapshot.session_id.in_(session_ids))
                )
            ).all()
            for sid, trig, p_num in s_rows:
                if trig in ("run", "submit"):
                    code_runs[sid] += 1
                elif trig == "ai_assist":
                    ai_code_snaps[sid] += 1
                    ai_parts_by_session[sid].add(int(p_num))

        tasks_map: dict[str, AITask] = {}
        if eval_task_ids:
            et_rows = (
                await db.execute(select(AITask).where(AITask.task_id.in_(eval_task_ids)))
            ).scalars().all()
            tasks_map = {t.task_id: t for t in et_rows}

        parent_uid_map: dict[int, str] = {}
        if parent_ids:
            p_rows = (
                await db.execute(
                    select(KaratSession.id, KaratSession.session_uid).where(
                        KaratSession.id.in_(parent_ids)
                    )
                )
            ).all()
            parent_uid_map = {pid: puid for pid, puid in p_rows}

        all_items: list[KaratAdminSessionItem] = []
        for s, u, qs, ev in rows:
            t_stat = turn_stats.get(s.id)
            audit_rows = (t_stat or {}).get("audit_rows") or []
            ai_total, ai_ans, ai_code = compute_ai_assist_counts(
                audit_rows,
                ai_code_snapshot_count=ai_code_snaps.get(s.id, 0),
            )
            sess_ai_parts = set(ai_parts_by_session.get(s.id, set()))
            for r_role, r_meta in audit_rows:
                if (
                    r_role == "system_event"
                    and isinstance(r_meta, dict)
                    and r_meta.get("ai_assist")
                    and r_meta.get("action") == "code"
                    and r_meta.get("part_number") is not None
                ):
                    sess_ai_parts.add(int(r_meta["part_number"]))
            integ = compute_integrity_summary(
                (t_stat or {}).get("telemetry_rows") or [],
                ai_assist_count=ai_total,
                ai_assist_code_count=ai_code,
            )
            item = self._build_session_item(
                s=s,
                u=u,
                profile=profiles_map.get(s.user_id),
                qs=qs,
                ev=ev,
                turn_stat=t_stat,
                code_run_count=code_runs.get(s.id, 0),
                ai_assist_counts=(ai_total, ai_ans, ai_code),
                ai_assisted_parts=sorted(sess_ai_parts),
                integrity=integ,
                eval_task=tasks_map.get(s.eval_task_id) if s.eval_task_id else None,
                parent_uid=parent_uid_map.get(s.parent_session_id) if s.parent_session_id else None,
                now_utc=now_utc,
            )
            if phase == "STALLED" and not item.is_stalled:
                continue
            if anomaly_only and not item.friction_flags:
                continue
            all_items.append(item)

        all_items = self._sort_session_items(
            all_items, sort_by=sort_by, sort_order=sort_order
        )

        total = len(all_items)
        total_pages = max(1, math.ceil(total / page_size)) if total else 1
        start = (page - 1) * page_size
        page_items = all_items[start : start + page_size]

        return KaratAdminSessionListResponse(
            items=page_items,
            pagination=PaginationMeta(
                total=total,
                page=page,
                page_size=page_size,
                total_pages=total_pages,
            ),
        )

    async def get_session_detail(
        self, db: AsyncSession, session_uid: str
    ) -> KaratAdminSessionDetailResponse:
        now_utc = datetime.now(timezone.utc)
        row = (
            await db.execute(
                select(KaratSession, User, KaratQuestionSet, KaratEvaluation)
                .outerjoin(User, User.id == KaratSession.user_id)
                .outerjoin(KaratQuestionSet, KaratQuestionSet.id == KaratSession.question_set_id)
                .outerjoin(KaratEvaluation, KaratEvaluation.session_id == KaratSession.id)
                .where(KaratSession.session_uid == session_uid)
            )
        ).first()
        if not row:
            raise LookupError("Karat session not found")
        s, u, qs, ev = row

        turns = list(
            (
                await db.execute(
                    select(KaratTranscriptTurn)
                    .where(KaratTranscriptTurn.session_id == s.id)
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
                    .where(KaratCodeSnapshot.session_id == s.id)
                    .order_by(KaratCodeSnapshot.id.asc())
                )
            )
            .scalars()
            .all()
        )
        eval_task = None
        if s.eval_task_id:
            eval_task = (
                await db.execute(select(AITask).where(AITask.task_id == s.eval_task_id))
            ).scalars().first()

        parent_uid = None
        parent_comparison = None
        if s.parent_session_id:
            parent_s = await db.get(KaratSession, s.parent_session_id)
            if parent_s:
                parent_uid = parent_s.session_uid
            if ev and parent_s:
                p_ev = (
                    await db.execute(
                        select(KaratEvaluation).where(
                            KaratEvaluation.session_id == s.parent_session_id
                        )
                    )
                ).scalars().first()
                if p_ev:
                    parent_comparison = {
                        "parent_session_uid": parent_s.session_uid,
                        "parent_recommendation": p_ev.karat_recommendation,
                        "parent_overall_score": p_ev.overall_score,
                        "score_delta": round(float(ev.overall_score) - float(p_ev.overall_score), 1),
                    }

        detail_ttfa_lats: list[int] = []
        detail_legacy_lats: list[int] = []
        for t in turns:
            if t.role == "interviewer":
                eff_lat, is_leg, _ = _extract_interviewer_latency(t.latency_ms, t.meta_json)
                if eff_lat > 0:
                    if is_leg:
                        detail_legacy_lats.append(eff_lat)
                    else:
                        detail_ttfa_lats.append(eff_lat)
        turn_stat = {
            "count": sum(1 for t in turns if t.role in ("interviewer", "candidate")),
            "ttfa_latencies": detail_ttfa_lats,
            "legacy_latencies": detail_legacy_lats,
        }
        code_run_count = sum(1 for sn in snapshots if sn.trigger_type in ("run", "submit"))
        ai_code_snap_count = sum(1 for sn in snapshots if sn.trigger_type == "ai_assist")
        ai_counts = compute_ai_assist_counts(
            [(t.role, t.meta_json) for t in turns],
            ai_code_snapshot_count=ai_code_snap_count,
        )
        ai_assisted_parts = sorted(
            {int(sn.part_number) for sn in snapshots if sn.trigger_type == "ai_assist"}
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
        integ = compute_integrity_summary(
            [
                (t.elapsed_seconds, t.phase, t.meta_json)
                for t in turns
                if t.role == "telemetry_event"
            ],
            ai_assist_count=ai_counts[0],
            ai_assist_code_count=ai_counts[2],
        )
        detail_prof_map = await build_enriched_profile_map(db, [s.user_id], for_admin=True)
        summary_item = self._build_session_item(
            s=s,
            u=u,
            profile=detail_prof_map.get(s.user_id),
            qs=qs,
            ev=ev,
            turn_stat=turn_stat,
            code_run_count=code_run_count,
            ai_assist_counts=ai_counts,
            ai_assisted_parts=ai_assisted_parts,
            integrity=integ,
            eval_task=eval_task,
            parent_uid=parent_uid,
            now_utc=now_utc,
        )

        # Build AI-assisted code reference index per part (id, normalized_code, quality)
        ai_code_refs_by_part: dict[int, list[tuple[int, str, Optional[str]]]] = defaultdict(list)
        for sn in snapshots:
            if sn.trigger_type == "ai_assist":
                _, q, _ = _extract_snapshot_ai_meta(sn.test_details_json)
                ai_code_refs_by_part[sn.part_number].append(
                    (int(sn.id), normalize_audit_text(sn.code), q)
                )

        # Determine which AI_ASSIST_ANSWER system events were already consumed by a flagged candidate turn
        linked_ai_event_seqs: set[int] = set()
        for t in turns:
            if t.role == "candidate" and isinstance(t.meta_json, dict):
                ev_seq = t.meta_json.get("ai_assist_event_seq")
                if ev_seq is not None:
                    try:
                        linked_ai_event_seqs.add(int(ev_seq))
                    except (TypeError, ValueError):
                        pass

        # Build full audit transcript: all interviewer/candidate turns + any unconsumed AI-assist answer peeks
        audit_transcript: list[KaratAdminTranscriptTurn] = []
        integrity_events: list[KaratAdminIntegrityEvent] = []
        for idx, t in enumerate(turns):
            meta = t.meta_json if isinstance(t.meta_json, dict) else {}
            if t.role in ("interviewer", "candidate"):
                eff_lat = t.latency_ms or 0
                is_leg_lat = False
                timing_detail: dict[str, Optional[int]] = {
                    "first_text_ms": None,
                    "first_audio_ms": None,
                    "stt_ms": None,
                    "total_stream_ms": None,
                }
                if t.role == "interviewer":
                    eff_lat, is_leg_lat, timing_detail = _extract_interviewer_latency(
                        t.latency_ms, meta
                    )
                audit_transcript.append(
                    KaratAdminTranscriptTurn(
                        seq=t.seq,
                        role=t.role,
                        phase=t.phase,
                        text=t.text,
                        hint_level=t.hint_level,
                        elapsed_seconds=t.elapsed_seconds,
                        latency_ms=eff_lat,
                        latency_is_legacy=is_leg_lat,
                        first_text_ms=timing_detail["first_text_ms"],
                        first_audio_ms=timing_detail["first_audio_ms"],
                        stt_ms=timing_detail["stt_ms"],
                        total_stream_ms=timing_detail["total_stream_ms"],
                        token_count=t.token_count,
                        ctrl_action=(meta.get("ctrl") or {}).get("action")
                        if isinstance(meta.get("ctrl"), dict)
                        else None,
                        ai_assisted=bool(meta.get("ai_assisted")),
                        ai_assist_quality=meta.get("ai_assist_quality"),
                        ai_assist_source=meta.get("ai_assist_source"),
                        created_at=t.created_at,
                    )
                )
            elif t.role == "telemetry_event":
                etype = str(meta.get("event_type") or "")
                integrity_events.append(
                    KaratAdminIntegrityEvent(
                        seq=t.seq,
                        event_type=etype,
                        phase=t.phase,
                        part_number=meta.get("part_number"),
                        elapsed_seconds=t.elapsed_seconds,
                        duration_ms=int(meta.get("duration_ms") or 0),
                        char_count=int(meta.get("char_count") or 0),
                        line_count=int(meta.get("line_count") or 0),
                        reason=meta.get("reason"),
                        target=meta.get("target"),
                        summary=t.text or format_telemetry_event_summary(meta),
                        preview=meta.get("preview"),
                        created_at=t.created_at,
                    )
                )
            elif t.role == "system_event" and meta.get("ai_assist"):
                action = str(meta.get("action") or "")
                q_str = str(meta.get("quality") or "")
                if action == "code":
                    p_num = meta.get("part_number")
                    integrity_events.append(
                        KaratAdminIntegrityEvent(
                            seq=t.seq,
                            event_type="ai_assist_code",
                            phase=t.phase,
                            part_number=int(p_num) if p_num is not None else None,
                            elapsed_seconds=t.elapsed_seconds,
                            summary=f"调用内置 AI 辅助生成 Part {p_num} 代码（{meta.get('language') or ''} · 档位 {q_str or '-'}）",
                            created_at=t.created_at,
                        )
                    )
                elif action == "answer":
                    gen_text = str(meta.get("generated_text") or t.text)
                    integrity_events.append(
                        KaratAdminIntegrityEvent(
                            seq=t.seq,
                            event_type="ai_assist_answer",
                            phase=t.phase,
                            elapsed_seconds=t.elapsed_seconds,
                            char_count=len(gen_text),
                            summary=f"调用内置 AI 辅助生成回答（档位 {q_str or '-'}）",
                            preview=gen_text[:220],
                            created_at=t.created_at,
                        )
                    )
                    # Check if linked directly OR legacy-matched by an immediately following flagged candidate turn
                    is_linked = int(t.seq) in linked_ai_event_seqs
                    if not is_linked:
                        for nxt in turns[idx + 1 :]:
                            if nxt.role == "candidate":
                                nxt_meta = nxt.meta_json if isinstance(nxt.meta_json, dict) else {}
                                if nxt_meta.get("ai_assisted") and nxt_meta.get("ai_assist_event_seq") is None:
                                    is_linked = True
                                break
                    if not is_linked:
                        audit_transcript.append(
                            KaratAdminTranscriptTurn(
                                seq=t.seq,
                                role="ai_assist_audit",
                                phase=t.phase,
                                text=gen_text,
                                hint_level=0,
                                elapsed_seconds=t.elapsed_seconds,
                                latency_ms=0,
                                token_count=t.token_count,
                                ctrl_action=None,
                                ai_assisted=True,
                                ai_assist_quality=q_str or None,
                                ai_assist_source="unconsumed_peek",
                                created_at=t.created_at,
                            )
                        )

        integrity_events.sort(key=lambda ev_item: (ev_item.elapsed_seconds, ev_item.seq))

        eval_payload = None
        if ev:
            eval_payload = {
                "karat_recommendation": ev.karat_recommendation,
                "overall_score": ev.overall_score,
                "dimension_scores": ev.dimension_scores_json,
                "executive_summary": ev.executive_summary,
                "part_breakdown": ev.part_breakdown_json or [],
                "hidden_test_summary": ev.hidden_test_summary_json or {},
                "english_diagnostics": ev.english_diagnostics_json or {},
                "debrief": getattr(ev, "debrief_json", None) or {},
                "debrief_chat": getattr(ev, "debrief_chat_json", None) or [],
                "evaluator_model": ev.evaluator_model,
                "created_at": ev.created_at.isoformat() if ev.created_at else None,
            }

        return KaratAdminSessionDetailResponse(
            session=summary_item,
            accent=s.accent,
            speech_rate=s.speech_rate,
            duration_seconds=s.duration_seconds,
            latest_code_by_part=dict(s.latest_code_by_part or {}),
            evaluation=eval_payload,
            parent_comparison=parent_comparison,
            transcript=audit_transcript,
            code_snapshots=[
                KaratAdminCodeSnapshot(
                    id=sn.id,
                    part_number=sn.part_number,
                    language=sn.language,
                    trigger_type=sn.trigger_type,
                    code=sn.code,
                    stdout=sn.stdout,
                    stderr=sn.stderr,
                    passed_tests=sn.passed_tests,
                    total_tests=sn.total_tests,
                    runtime_ms=sn.runtime_ms,
                    elapsed_seconds=sn.elapsed_seconds,
                    ai_assisted=ai_snap_flag,
                    ai_assist_quality=ai_snap_quality,
                    ai_assist_source=ai_snap_source,
                    created_at=sn.created_at,
                )
                for sn in snapshots
                for ai_snap_flag, ai_snap_quality, ai_snap_source in [
                    _detect_snapshot_ai_assist(sn, ai_code_refs_by_part)
                ]
            ],
            integrity_events=integrity_events,
            suspicious_chains=list(integ.suspicious_chain_descriptions),
        )

    async def list_question_sets(self, db: AsyncSession) -> list[KaratAdminQuestionSetItem]:
        qsets = list(
            (
                await db.execute(
                    select(KaratQuestionSet).order_by(
                        KaratQuestionSet.is_seeded.desc(),
                        KaratQuestionSet.domain.asc(),
                        KaratQuestionSet.id.asc(),
                    )
                )
            )
            .scalars()
            .all()
        )
        creator_ids = {q.created_by_user_id for q in qsets if q.created_by_user_id}
        creators: dict[int, str] = {}
        if creator_ids:
            u_rows = (
                await db.execute(select(User.id, User.username).where(User.id.in_(creator_ids)))
            ).all()
            creators = {uid: uname for uid, uname in u_rows}

        sess_rows = (
            await db.execute(
                select(
                    KaratSession.question_set_id,
                    KaratSession.phase,
                    KaratSession.hint_count,
                    KaratSession.unlocked_part,
                    KaratEvaluation.overall_score,
                ).outerjoin(KaratEvaluation, KaratEvaluation.session_id == KaratSession.id)
            )
        ).all()

        stats: dict[int, dict[str, Any]] = defaultdict(
            lambda: {"total": 0, "completed": 0, "scores": [], "hints": [], "parts": []}
        )
        for qid, phase, hints, unlocked_part, score in sess_rows:
            st = stats[qid]
            st["total"] += 1
            if phase == KaratPhase.COMPLETED.value:
                st["completed"] += 1
            st["hints"].append(int(hints or 0))
            st["parts"].append(int(unlocked_part or 0))
            if score is not None:
                st["scores"].append(float(score))

        items: list[KaratAdminQuestionSetItem] = []
        for q in qsets:
            bp = q.blueprint_json or {}
            st = stats.get(q.id)
            total = st["total"] if st else 0
            comp = st["completed"] if st else 0
            sc = st["scores"] if st else []
            hints = st["hints"] if st else []
            parts = st["parts"] if st else []
            items.append(
                KaratAdminQuestionSetItem(
                    id=q.id,
                    slug=q.slug,
                    title=q.title,
                    title_zh=str(bp.get("title_zh") or ""),
                    domain=q.domain,
                    level=q.level,
                    template_type=q.template_type,
                    is_seeded=bool(q.is_seeded),
                    verification_status=q.verification_status,
                    supported_languages=list(bp.get("supported_languages") or []),
                    creator_username=creators.get(q.created_by_user_id) if q.created_by_user_id else None,
                    sessions_count=total,
                    completed_count=comp,
                    completion_rate=round((comp / total) * 100, 1) if total else 0.0,
                    avg_score=round(sum(sc) / len(sc), 1) if sc else None,
                    avg_hints=round(sum(hints) / len(hints), 1) if hints else None,
                    avg_unlocked_part=round(sum(parts) / len(parts), 1) if parts else None,
                    created_at=q.created_at,
                )
            )
        return items

    async def update_question_set_status(
        self, db: AsyncSession, question_set_id: int, verification_status: str
    ) -> KaratAdminQuestionSetItem:
        qset = (await db.execute(
            select(KaratQuestionSet).where(KaratQuestionSet.id == question_set_id)
            .with_for_update().execution_options(populate_existing=True)
        )).scalar_one_or_none()
        if not qset:
            raise LookupError("Question set not found")
        if qset.verification_status == "superseded":
            raise ValueError("已归档版本仅供历史场次使用，请管理修复后的新版本。")
        qset.verification_status = verification_status
        await db.commit()
        all_items = await self.list_question_sets(db)
        for item in all_items:
            if item.id == question_set_id:
                return item
        raise LookupError("Question set not found")

    @staticmethod
    def _sort_session_items(
        items: list[KaratAdminSessionItem],
        *,
        sort_by: Optional[str],
        sort_order: str,
    ) -> list[KaratAdminSessionItem]:
        key_name = sort_by or "created_at"
        reverse = sort_order != "asc"

        extractors = {
            "created_at": lambda item: _to_utc(item.created_at),
            "username": lambda item: (
                (item.real_name or item.username or "").lower(),
                (item.username or "").lower(),
            ),
            "overall_score": lambda item: item.overall_score,
            "avg_latency_ms": lambda item: item.avg_latency_ms,
            "duration_used_seconds": lambda item: item.duration_used_seconds,
            "unlocked_part": lambda item: (
                item.unlocked_part,
                item.duration_used_seconds,
            ),
            "hint_count": lambda item: item.hint_count,
            "turn_count": lambda item: item.turn_count,
            "friction_count": lambda item: len(item.friction_flags),
        }
        extractor = extractors.get(key_name, extractors["created_at"])

        non_null: list[KaratAdminSessionItem] = []
        nulls: list[KaratAdminSessionItem] = []
        for item in items:
            if extractor(item) is None:
                nulls.append(item)
            else:
                non_null.append(item)

        non_null.sort(key=extractor, reverse=reverse)
        return non_null + nulls

    @staticmethod
    def _build_session_item(
        *,
        s: KaratSession,
        u: User | None,
        profile: EnrichedProfileSummary | None = None,
        qs: KaratQuestionSet | None,
        ev: KaratEvaluation | None,
        turn_stat: dict[str, Any] | None,
        code_run_count: int,
        ai_assist_counts: tuple[int, int, int] = (0, 0, 0),
        ai_assisted_parts: list[int] | None = None,
        integrity: IntegritySummary | None = None,
        eval_task: AITask | None,
        parent_uid: Optional[str],
        now_utc: datetime,
    ) -> KaratAdminSessionItem:
        ttfa_lats = (turn_stat or {}).get("ttfa_latencies") or []
        legacy_lats = (turn_stat or {}).get("legacy_latencies") or []
        if not ttfa_lats and not legacy_lats and (turn_stat or {}).get("latencies"):
            legacy_lats = list((turn_stat or {}).get("latencies") or [])
        avg_lat, max_lat, lat_is_legacy, is_high_lat = _summarize_session_latencies(
            ttfa_lats, legacy_lats
        )
        stalled = _is_session_stalled(s, now_utc)
        eval_failed = bool(eval_task and eval_task.status == TaskStatus.FAILED)
        ai_total, ai_ans, ai_code = ai_assist_counts
        integ = integrity or IntegritySummary()

        flags: list[str] = []
        if ai_total > 0:
            flags.append("含AI辅助作答")
        for af in integ.audit_flags:
            if af not in flags:
                flags.append(af)
        if stalled:
            flags.append("疑似停滞")
        if eval_failed:
            flags.append("评估失败")
        if is_high_lat:
            flags.append("高响应延迟")
        if (s.hint_count or 0) >= 3:
            flags.append("高Hint依赖")
        if (s.unlocked_part or 0) >= 1 and code_run_count == 0:
            flags.append("未运行代码")

        iv_lang = getattr(s, "interview_language", "en") or "en"
        q_title = (
            ((qs.blueprint_json or {}).get("title_zh") or qs.title)
            if (qs and iv_lang == "zh")
            else (qs.title if qs else f"Set #{s.question_set_id}")
        )
        debrief_q_cnt = 0
        if ev:
            debrief_q_cnt = sum(
                1
                for m in (getattr(ev, "debrief_chat_json", None) or [])
                if isinstance(m, dict) and m.get("role") == "user"
            )

        return KaratAdminSessionItem(
            session_uid=s.session_uid,
            **_learner_identity(s.user_id, u, profile),
            question_set_id=s.question_set_id,
            question_title=q_title,
            domain=s.domain,
            level=s.level,
            template_type=s.template_type,
            interview_language=iv_lang,
            mode=s.mode,
            coding_style=getattr(s, "coding_style", "greenfield") or "greenfield",
            language=s.language,
            phase=s.phase,
            unlocked_part=int(s.unlocked_part or 0),
            hint_count=int(s.hint_count or 0),
            ai_assist_count=ai_total,
            ai_assist_answer_count=ai_ans,
            ai_assist_code_count=ai_code,
            ai_assisted_parts=list(ai_assisted_parts or []),
            integrity_level=integ.integrity_level,
            integrity_label=integ.integrity_label,
            away_count=integ.away_count,
            away_total_seconds=integ.away_total_seconds,
            away_max_seconds=integ.away_max_seconds,
            external_paste_count=integ.external_paste_count,
            external_paste_max_chars=integ.external_paste_max_chars,
            prompt_copy_count=integ.prompt_copy_count,
            suspicious_chain_count=integ.suspicious_chain_count,
            total_tokens=int(s.total_tokens or 0),
            turn_count=int((turn_stat or {}).get("count", 0)),
            code_run_count=code_run_count,
            avg_latency_ms=avg_lat,
            max_latency_ms=max_lat,
            latency_is_legacy=lat_is_legacy,
            duration_used_seconds=_compute_duration_used(s),
            karat_recommendation=ev.karat_recommendation if ev else None,
            overall_score=float(ev.overall_score) if ev else None,
            debrief_question_count=debrief_q_cnt,
            is_redo=bool(s.parent_session_id),
            parent_session_uid=parent_uid,
            eval_task_status=eval_task.status.value if eval_task else None,
            eval_task_error=eval_task.error_message if eval_task else None,
            is_stalled=stalled,
            friction_flags=flags,
            interviewer_model_key=s.interviewer_model_key,
            evaluator_model_key=s.evaluator_model_key,
            is_shared=bool(getattr(s, "share_token", None)),
            share_token=getattr(s, "share_token", None),
            shared_at=getattr(s, "shared_at", None),
            created_at=s.created_at,
            started_at=s.started_at,
            ended_at=s.ended_at,
        )


karat_admin_analytics_service = KaratAdminAnalyticsService()
