"""Karat Mock Interview session state machine, SSE voice turn pipeline, and sentence-pipelined TTS."""
from __future__ import annotations

import asyncio
import base64
from datetime import datetime, timezone
from difflib import SequenceMatcher
import json
import logging
import random
import re
import time
from typing import Any, AsyncGenerator

from sqlalchemy import desc, func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.clients import db as db_client
from app.core.karat_models import (
    DEFAULT_KARAT_EVALUATOR_MODEL,
    DEFAULT_KARAT_INTERVIEWER_MODEL,
    DEFAULT_KARAT_TEMPLATE,
    KARAT_TEMPLATES,
    get_karat_template,
    resolve_karat_model_key,
)
from app.models.karat import (
    KaratCodeSnapshot,
    KaratEvaluation,
    KaratPhase,
    KaratQuestionSet,
    KaratSession,
    KaratTranscriptTurn,
)
from app.prompts.karat_interviewer import (
    build_interviewer_context_block,
    get_interviewer_system_prompt,
)
from app.schemas.karat import (
    CodeExecutionResponse,
    CodingPartBlueprint,
    CreateKaratSessionPayload,
    KaratBlueprint,
    KaratHistoryItem,
    KaratSessionDetail,
    PublicCodingPartView,
    PublicVisibleTestCase,
    RunCodePayload,
    SaveCodeSnapshotPayload,
    SessionEventPayload,
    SubmitPartPayload,
    TelemetryBatchPayload,
    TranscriptTurnItem,
)
from app.services.karat.integrity import (
    AWAY_MIN_MS,
    MAX_TELEMETRY_EVENTS_PER_SESSION,
    format_telemetry_event_summary,
)
from app.services.karat.llm_adapter import karat_llm_adapter
from app.services.karat.sandbox import karat_sandbox_service
from app.services.karat.seed_questions import ensure_seed_question_sets
from app.services.karat.session_planner import (
    build_session_plan,
    resolve_session_blueprint,
)
from app.services.karat.session_quota import check_session_creation_quota
from app.services.karat.stt import karat_stt_service
from app.services.karat.tts import karat_tts_service, sanitize_for_speech
from app.services.token_record import token_record_service

logger = logging.getLogger(__name__)

CTRL_MARKER = "[[CTRL:"
CTRL_REGEX = re.compile(r"\[\[CTRL:(\{[\s\S]*?\})\]\]")
# Split on English sentence punctuation followed by whitespace OR Chinese sentence punctuation (。！？)
SENTENCE_BOUNDARY_RE = re.compile(r"(?:(?<=[.!?])\s+(?=[A-Z\"'\(\d])|(?<=[。！？])\s*)")


def _sse_frame(event: str, data: dict[str, Any]) -> str:
    return f"event: {event}\ndata: {json.dumps(data, ensure_ascii=False)}\n\n"


def normalize_audit_text(text: str) -> str:
    """Normalize prose or code for tamper-resistant AI-assist matching."""
    return re.sub(r"[\s\W_]+", "", (text or "").lower())


def match_recent_ai_assist_answer(
    transcript: str, recent_metas: list[dict[str, Any]]
) -> tuple[bool, str | None]:
    """Detect whether a candidate turn matches or heavily reuses a recent AI-assisted answer."""
    norm_t = normalize_audit_text(transcript)
    if not norm_t:
        return False, None
    for meta in recent_metas:
        if not isinstance(meta, dict):
            continue
        gen_text = str(meta.get("generated_text") or "")
        norm_g = normalize_audit_text(gen_text)
        if not norm_g:
            continue
        quality = str(meta.get("quality") or "") or None
        if norm_t == norm_g:
            return True, quality
        if min(len(norm_t), len(norm_g)) >= 12:
            if norm_t in norm_g or norm_g in norm_t:
                return True, quality
            if SequenceMatcher(None, norm_t, norm_g).ratio() >= 0.65:
                return True, quality
    return False, None


def compute_ai_assist_counts(
    turn_rows: list[tuple[str, dict[str, Any] | None]],
    ai_code_snapshot_count: int = 0,
) -> tuple[int, int, int]:
    """Return (total, answer_count, code_count) without double-counting generate+send."""
    answer_events = 0
    flagged_cand_turns = 0
    code_events = 0
    for role, meta in turn_rows:
        if not isinstance(meta, dict):
            continue
        if role == "system_event" and meta.get("ai_assist"):
            action = meta.get("action")
            if action == "answer":
                answer_events += 1
            elif action == "code":
                code_events += 1
        elif role == "candidate" and meta.get("ai_assisted"):
            flagged_cand_turns += 1
    answer_count = max(answer_events, flagged_cand_turns)
    code_count = max(code_events, ai_code_snapshot_count)
    return answer_count + code_count, answer_count, code_count


def parse_control_footer(raw_text: str) -> tuple[str, dict[str, Any]]:
    """Split spoken interviewer text from trailing [[CTRL:{...}]] machine instructions."""
    ctrl: dict[str, Any] = {"action": "NONE", "hint_level": 0}
    match = CTRL_REGEX.search(raw_text)
    if match:
        spoken = (raw_text[: match.start()] + raw_text[match.end() :]).strip()
        try:
            parsed = json.loads(match.group(1))
            if isinstance(parsed, dict):
                ctrl["action"] = str(parsed.get("action") or "NONE").upper()
                ctrl["hint_level"] = max(0, min(3, int(parsed.get("hint_level") or 0)))
        except Exception:
            pass
    else:
        # Defensive strip if a partial marker leaked
        idx = raw_text.find(CTRL_MARKER)
        spoken = raw_text[:idx].strip() if idx != -1 else raw_text.strip()
    return sanitize_for_speech(spoken), ctrl


def pop_ready_sentences(buffer: str, *, flush: bool = False) -> tuple[list[str], str]:
    """Extract complete sentences safe to dispatch to TTS while holding back potential [[CTRL: prefixes."""
    if not buffer:
        return [], ""

    # If the control footer has begun, hold everything from [[CTRL: onward
    ctrl_idx = buffer.find(CTRL_MARKER)
    if ctrl_idx != -1:
        spoken_part = buffer[:ctrl_idx].strip()
        tail = buffer[ctrl_idx:]
        return ([spoken_part] if spoken_part else []), tail

    # Hold back up to len(CTRL_MARKER) trailing chars if '[' appears near end (unless flushing)
    safe_end = len(buffer)
    if not flush:
        bracket_idx = buffer.rfind("[")
        if bracket_idx != -1 and len(buffer) - bracket_idx <= len(CTRL_MARKER) + 2:
            safe_end = bracket_idx

    candidate = buffer[:safe_end]
    held = buffer[safe_end:]

    if flush:
        clean = candidate.strip()
        return ([clean] if clean else []), held

    parts = SENTENCE_BOUNDARY_RE.split(candidate)
    if len(parts) <= 1:
        return [], buffer

    ready: list[str] = []
    acc = ""
    for seg in parts[:-1]:
        sep = "" if (acc and any("\u4e00" <= ch <= "\u9fff" for ch in acc[-2:])) else " "
        piece = (acc + sep + seg).strip() if acc else seg.strip()
        is_cjk = any("\u4e00" <= ch <= "\u9fff" for ch in piece)
        min_len = 8 if is_cjk else 22
        # Avoid tiny fragments like "e.g." or "Ok." being synthesized alone
        if len(piece) >= min_len:
            ready.append(piece)
            acc = ""
        else:
            acc = piece

    sep_last = "" if (acc and any("\u4e00" <= ch <= "\u9fff" for ch in acc[-2:])) else " "
    remainder = ((acc + sep_last + parts[-1]).strip() if acc else parts[-1]) + held
    return ready, remainder


def _compute_elapsed_and_remaining(session: KaratSession) -> tuple[int, int]:
    if not session.started_at:
        return 0, session.duration_seconds
    now = session.ended_at or datetime.now(timezone.utc)
    started = session.started_at
    if started.tzinfo is None:
        started = started.replace(tzinfo=timezone.utc)
    if now.tzinfo is None:
        now = now.replace(tzinfo=timezone.utc)
    elapsed = max(0, int((now - started).total_seconds()))
    remaining = max(0, session.duration_seconds - elapsed)
    return elapsed, remaining


def _available_languages(qset: KaratQuestionSet, *, require_debug: bool = False) -> list[str]:
    """Every randomly drawn part needs a matching starter and callable entry point."""
    blueprint = qset.blueprint_json or {}
    parts = blueprint.get("coding_parts") or []
    return [
        lang
        for lang in blueprint.get("supported_languages") or []
        if parts and all(
            ((part.get("starter_code") or {}).get(lang) or "").strip()
            and (not require_debug or ((part.get("debug_starter_code") or {}).get(lang) or "").strip())
            and (lang == "sql" or ((part.get("entry_function") or {}).get(lang) or "").strip())
            for part in parts
        )
    ]


def _get_part_starter_map(part: CodingPartBlueprint, coding_style: str) -> dict[str, str]:
    if coding_style == "debug_modify" and part.debug_starter_code:
        merged = dict(part.starter_code)
        merged.update({k: v for k, v in part.debug_starter_code.items() if (v or "").strip()})
        return merged
    return dict(part.starter_code)


def _effective_coding_parts(
    bp: KaratBlueprint, template_type: str | None
) -> list[CodingPartBlueprint]:
    tpl = get_karat_template(template_type) or KARAT_TEMPLATES[DEFAULT_KARAT_TEMPLATE]
    return list(bp.coding_parts[: max(1, tpl.max_coding_parts)])


def _build_public_part_view(
    part: CodingPartBlueprint,
    *,
    is_zh: bool,
    coding_style: str,
    language: str = "",
    part_meta: dict[str, Any] | None = None,
) -> PublicCodingPartView:
    is_debug = coding_style == "debug_modify"
    debug_note = ""
    if is_debug:
        debug_note = (
            (part.debug_task_note_zh or part.debug_task_note_en)
            if is_zh
            else (part.debug_task_note_en or part.debug_task_note_zh)
        )
    meta = part_meta or {}
    source_part_num = int(meta.get("source_part_number") or part.part_number)
    shared_ctx_md = (
        str(meta.get("shared_context_markdown_zh") or meta.get("shared_context_markdown_en") or "")
        if is_zh
        else str(meta.get("shared_context_markdown_en") or "")
    )
    shared_ctx_auto = bool(meta.get("shared_context_auto_open"))
    public_tests: list[PublicVisibleTestCase] = []
    for tc in part.visible_tests:
        script_snippet = ""
        sql_setup_preview = ""
        if tc.mode == "script":
            script_snippet = (
                tc.script_by_language.get(language)
                or next(iter(tc.script_by_language.values()), "")
            ).strip()
        elif tc.mode == "sql":
            sql_setup_preview = (tc.sql_setup_sql or part.sql_setup_sql or "").strip()
        public_tests.append(
            PublicVisibleTestCase(
                name=tc.name,
                mode=tc.mode,
                args=list(tc.args) if tc.mode == "function" else [],
                script_snippet=script_snippet,
                sql_setup_preview=sql_setup_preview,
                expected=tc.expected,
                unordered=bool(tc.unordered),
            )
        )
    return PublicCodingPartView(
        part_number=part.part_number,
        source_part_number=source_part_num,
        title=(part.title_zh or part.title) if is_zh else part.title,
        prompt_markdown_en=(
            (part.prompt_markdown_zh or part.prompt_markdown_en)
            if is_zh
            else part.prompt_markdown_en
        ),
        shared_context_markdown=shared_ctx_md,
        shared_context_auto_open=shared_ctx_auto,
        glossary_en=(
            (part.glossary_zh or part.glossary_en)
            if is_zh
            else part.glossary_en
        ),
        entry_function=dict(part.entry_function),
        starter_code=_get_part_starter_map(part, coding_style),
        debug_task_note=debug_note,
        visible_test_count=len(part.visible_tests),
        visible_tests=public_tests,
    )


class KaratOrchestratorService:
    async def list_question_sets(
        self, db: AsyncSession, domain: str | None = None
    ) -> list[dict[str, Any]]:
        await ensure_seed_question_sets(db)
        stmt = (
            select(KaratQuestionSet)
            .where(KaratQuestionSet.verification_status == "verified")
            .order_by(KaratQuestionSet.is_seeded.desc(), KaratQuestionSet.id.asc())
        )
        if domain:
            stmt = stmt.where(KaratQuestionSet.domain == domain)
        rows = (await db.execute(stmt)).scalars().all()
        return [
            {
                "id": r.id,
                "slug": r.slug,
                "title": r.title,
                "title_zh": (r.blueprint_json or {}).get("title_zh", ""),
                "domain": r.domain,
                "level": r.level,
                "is_seeded": r.is_seeded,
                "summary_en": (r.blueprint_json or {}).get("summary_en", ""),
                "summary_zh": (r.blueprint_json or {}).get("summary_zh", ""),
                "supported_languages": _available_languages(r),
            }
            for r in rows
        ]

    async def create_session(
        self,
        db: AsyncSession,
        user_id: int,
        payload: CreateKaratSessionPayload,
    ) -> KaratSessionDetail:
        await ensure_seed_question_sets(db)

        template = get_karat_template(payload.template_type)
        if not template:
            raise ValueError(f"Unsupported template_type: {payload.template_type}")

        interviewer_model = resolve_karat_model_key(
            payload.interviewer_model_key, DEFAULT_KARAT_INTERVIEWER_MODEL
        )
        evaluator_model = resolve_karat_model_key(
            payload.evaluator_model_key, DEFAULT_KARAT_EVALUATOR_MODEL
        )

        # Seed sync may commit. Acquire the quota lock only after it finishes.
        created_at = await check_session_creation_quota(db, user_id)
        parent_session: KaratSession | None = None
        excluded_qset_ids: set[int] = set()
        if payload.redo_from_session_uid:
            stmt = select(KaratSession).where(
                KaratSession.session_uid == payload.redo_from_session_uid,
                KaratSession.user_id == user_id,
            )
            parent_session = (await db.execute(stmt)).scalars().first()
            if parent_session:
                excluded_qset_ids.add(parent_session.question_set_id)

        requested_style = payload.coding_style
        question_set = await self._pick_question_set(
            db=db,
            user_id=user_id,
            domain=payload.domain,
            level=payload.level,
            language=payload.language,
            requested_id=payload.question_set_id,
            excluded_ids=excluded_qset_ids,
            require_debug=requested_style == "debug_modify",
        )
        if not question_set:
            raise ValueError(f"当前方向暂无支持 {payload.language.upper()} 的已验证套题，请更换方向或编程语言。")

        language = payload.language

        # Load verified same-domain question sets & user's prior non-deleted sessions
        # for cross-randomized coding part × coding style × discussion pool selection.
        domain_qsets = list(
            (
                await db.execute(
                    select(KaratQuestionSet).where(
                        KaratQuestionSet.domain == payload.domain,
                        KaratQuestionSet.verification_status == "verified",
                    )
                )
            )
            .scalars()
            .all()
        )
        prior_sessions = list(
            (
                await db.execute(
                    select(KaratSession)
                    .where(
                        KaratSession.user_id == user_id,
                        KaratSession.domain == payload.domain,
                        KaratSession.deleted_at.is_(None),
                    )
                    .order_by(desc(KaratSession.created_at))
                    .limit(60)
                )
            )
            .scalars()
            .all()
        )

        resolved_style, session_plan = build_session_plan(
            question_set=question_set,
            domain_question_sets=domain_qsets,
            prior_sessions=prior_sessions,
            level=payload.level,
            template_type=payload.template_type,
            requested_coding_style=requested_style,
            language=language,
        )

        session = KaratSession(
            user_id=user_id,
            created_at=created_at,
            question_set_id=question_set.id,
            parent_session_id=parent_session.id if parent_session else None,
            domain=payload.domain,
            level=payload.level,
            template_type=payload.template_type,
            interview_language=payload.interview_language,
            mode=payload.mode,
            coding_style=resolved_style,
            accent=payload.accent,
            speech_rate=payload.speech_rate,
            language=language,
            interviewer_model_key=interviewer_model,
            evaluator_model_key=evaluator_model,
            phase=KaratPhase.LOBBY.value,
            unlocked_part=0,
            discussion_index=0,
            duration_seconds=template.duration_seconds,
            latest_code_by_part={},
            session_plan_json=session_plan,
        )
        resolved_bp, _ = resolve_session_blueprint(session, question_set)
        initial_code_by_part: dict[str, str] = {}
        for part in resolved_bp.coding_parts:
            starter_map = _get_part_starter_map(part, resolved_style)
            initial_code_by_part[str(part.part_number)] = starter_map[language]
        session.latest_code_by_part = initial_code_by_part

        db.add(session)
        await db.flush()
        # A failure assembling the initial response must not consume a slot.
        detail = await self.get_session_detail(db, session.session_uid, user_id)
        await db.commit()
        return detail

    async def _pick_question_set(
        self,
        *,
        db: AsyncSession,
        user_id: int,
        domain: str,
        level: str,
        language: str,
        requested_id: int | None,
        excluded_ids: set[int],
        require_debug: bool = False,
    ) -> KaratQuestionSet | None:
        if requested_id is not None:
            qset = await db.get(KaratQuestionSet, requested_id)
            if not qset or qset.verification_status != "verified" or qset.domain != domain:
                raise ValueError("所选套题不可用，请重新选择。")
            if language not in _available_languages(qset):
                raise ValueError(f"所选套题不支持 {language.upper()}，请更换套题或使用自动匹配。")
            if require_debug and language not in _available_languages(qset, require_debug=True):
                raise ValueError(f"所选套题缺少完整的 {language.upper()} 排错版本，请更换套题或使用自动匹配。")
            return qset

        # Find user's recently used (non-deleted) question sets in this domain so fresh problems are prioritized
        recent_stmt = select(KaratSession.question_set_id).where(
            KaratSession.user_id == user_id,
            KaratSession.domain == domain,
            KaratSession.deleted_at.is_(None),
        )
        recent_id_list = list((await db.execute(recent_stmt)).scalars().all())
        seen_counts: dict[int, int] = {}
        for qid in recent_id_list:
            seen_counts[qid] = seen_counts.get(qid, 0) + 1

        q_stmt = select(KaratQuestionSet).where(
            KaratQuestionSet.domain == domain,
            KaratQuestionSet.verification_status == "verified",
        )
        candidates = [
            q for q in (await db.execute(q_stmt)).scalars().all()
            if language in _available_languages(q, require_debug=require_debug)
        ]
        if not candidates:
            return None

        # Prefer fresh problems among compatible sets, even on a redo.
        def score(q: KaratQuestionSet) -> tuple[int, int, int, int]:
            is_excluded = 1 if q.id in excluded_ids else 0
            play_count = seen_counts.get(q.id, 0)
            level_mismatch = 0 if q.level == level else 1
            return (is_excluded, play_count, level_mismatch, q.id)

        candidates.sort(key=score)
        return candidates[0]

    async def _load_session_and_qset(
        self, db: AsyncSession, session_uid: str, user_id: int
    ) -> tuple[KaratSession, KaratQuestionSet]:
        stmt = select(KaratSession).where(
            KaratSession.session_uid == session_uid,
            KaratSession.deleted_at.is_(None),
        )
        session = (await db.execute(stmt)).scalars().first()
        if not session:
            raise LookupError("Karat session not found")
        if session.user_id != user_id:
            raise PermissionError("You do not have access to this Karat session")
        qset = await db.get(KaratQuestionSet, session.question_set_id)
        if not qset:
            raise LookupError("Question set missing")
        return session, qset

    async def get_session_detail(
        self, db: AsyncSession, session_uid: str, user_id: int
    ) -> KaratSessionDetail:
        session, qset = await self._load_session_and_qset(db, session_uid, user_id)
        bp, part_meta = resolve_session_blueprint(session, qset)
        elapsed, remaining = _compute_elapsed_and_remaining(session)

        parent_uid: str | None = None
        if session.parent_session_id:
            parent = await db.get(KaratSession, session.parent_session_id)
            parent_uid = parent.session_uid if parent else None

        turns_stmt = (
            select(KaratTranscriptTurn)
            .where(KaratTranscriptTurn.session_id == session.id)
            .order_by(KaratTranscriptTurn.seq.asc())
        )
        turns = (await db.execute(turns_stmt)).scalars().all()

        is_zh = getattr(session, "interview_language", "en") == "zh"
        coding_style = getattr(session, "coding_style", "greenfield") or "greenfield"
        active_parts = list(bp.coding_parts)
        unlocked_views: list[PublicCodingPartView] = [
            _build_public_part_view(
                part,
                is_zh=is_zh,
                coding_style=coding_style,
                language=session.language,
                part_meta=part_meta.get(part.part_number),
            )
            for part in active_parts
            if part.part_number <= session.unlocked_part
        ]

        current_dq_prompt: str | None = None
        if (
            session.phase in (KaratPhase.INTRO.value, KaratPhase.DISCUSSION.value)
            and bp.discussion_questions
        ):
            idx = min(session.discussion_index, len(bp.discussion_questions) - 1)
            dq = bp.discussion_questions[idx]
            current_dq_prompt = (dq.prompt_zh or dq.prompt_en) if is_zh else dq.prompt_en

        return KaratSessionDetail(
            session_uid=session.session_uid,
            question_set_id=qset.id,
            question_title=(bp.title_zh or bp.title) if is_zh else bp.title,
            parent_session_uid=parent_uid,
            domain=session.domain,
            level=session.level,
            template_type=session.template_type,
            interview_language=getattr(session, "interview_language", "en"),
            mode=session.mode,
            coding_style=coding_style,
            accent=session.accent,
            speech_rate=session.speech_rate,
            language=session.language,
            supported_languages=_available_languages(qset),
            interviewer_model_key=session.interviewer_model_key,
            evaluator_model_key=session.evaluator_model_key,
            phase=session.phase,
            unlocked_part=session.unlocked_part,
            total_parts=len(active_parts),
            discussion_index=session.discussion_index,
            total_discussions=len(bp.discussion_questions),
            duration_seconds=session.duration_seconds,
            elapsed_seconds=elapsed,
            remaining_seconds=remaining,
            started_at=session.started_at,
            ended_at=session.ended_at,
            hint_count=session.hint_count,
            eval_task_id=session.eval_task_id,
            current_discussion_prompt=current_dq_prompt,
            unlocked_parts=unlocked_views,
            latest_code_by_part=dict(session.latest_code_by_part or {}),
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
        )

    async def start_session(
        self, db: AsyncSession, session_uid: str, user_id: int
    ) -> KaratSessionDetail:
        session, qset = await self._load_session_and_qset(db, session_uid, user_id)
        if session.phase == KaratPhase.LOBBY.value:
            template = (
                get_karat_template(session.template_type)
                or KARAT_TEMPLATES[DEFAULT_KARAT_TEMPLATE]
            )
            bp, _ = resolve_session_blueprint(session, qset)
            session.started_at = datetime.now(timezone.utc)
            if template.has_discussion and bp.discussion_questions:
                session.phase = KaratPhase.DISCUSSION.value
                session.discussion_index = 0
                session.unlocked_part = 0
            else:
                session.phase = KaratPhase.CODING_P1.value
                session.unlocked_part = 1
            await db.commit()
            await db.refresh(session)
        return await self.get_session_detail(db, session_uid, user_id)

    async def save_code_snapshot(
        self,
        db: AsyncSession,
        session_uid: str,
        user_id: int,
        payload: SaveCodeSnapshotPayload,
    ) -> dict[str, Any]:
        session, _ = await self._load_session_and_qset(db, session_uid, user_id)
        code_map = dict(session.latest_code_by_part or {})
        code_map[str(payload.part_number)] = payload.code
        session.latest_code_by_part = code_map
        session.language = payload.language

        snap = KaratCodeSnapshot(
            session_id=session.id,
            part_number=payload.part_number,
            language=payload.language,
            trigger_type="auto",
            code=payload.code,
            elapsed_seconds=payload.elapsed_seconds,
        )
        db.add(snap)
        await db.commit()
        return {"saved": True, "part_number": payload.part_number}

    async def record_telemetry_batch(
        self,
        db: AsyncSession,
        session_uid: str,
        user_id: int,
        payload: TelemetryBatchPayload,
    ) -> dict[str, Any]:
        """Persist passive focus & integrity telemetry events (zero schema migration)."""
        session, _ = await self._load_session_and_qset(db, session_uid, user_id)
        if not payload.events or session.phase == KaratPhase.LOBBY.value:
            return {"recorded": 0}

        existing_count = (
            await db.scalar(
                select(func.count(KaratTranscriptTurn.id)).where(
                    KaratTranscriptTurn.session_id == session.id,
                    KaratTranscriptTurn.role == "telemetry_event",
                )
            )
        ) or 0
        remaining_quota = max(0, MAX_TELEMETRY_EVENTS_PER_SESSION - int(existing_count))
        if remaining_quota == 0:
            return {"recorded": 0, "capped": True}

        seq = await self._next_seq(db, session.id)
        recorded = 0
        for ev in payload.events[:remaining_quota]:
            if ev.event_type == "window_away" and ev.duration_ms < AWAY_MIN_MS:
                continue
            meta: dict[str, Any] = {
                "telemetry": True,
                "event_type": ev.event_type,
                "part_number": ev.part_number,
                "duration_ms": ev.duration_ms,
                "char_count": ev.char_count,
                "line_count": ev.line_count,
                "reason": ev.reason,
                "target": ev.target,
                "preview": (ev.preview or "").strip()[:240] or None,
            }
            summary = format_telemetry_event_summary(meta)
            db.add(
                KaratTranscriptTurn(
                    session_id=session.id,
                    seq=seq,
                    role="telemetry_event",
                    phase=ev.phase or session.phase,
                    text=summary,
                    elapsed_seconds=ev.elapsed_seconds,
                    meta_json=meta,
                )
            )
            seq += 1
            recorded += 1

        if recorded > 0:
            await db.commit()
        return {"recorded": recorded}

    async def run_free_code(
        self,
        db: AsyncSession,
        session_uid: str,
        user_id: int,
        payload: RunCodePayload,
    ) -> CodeExecutionResponse:
        session, qset = await self._load_session_and_qset(db, session_uid, user_id)
        bp, _ = resolve_session_blueprint(session, qset)
        part = self._find_part(bp, payload.part_number)
        sql_setup = part.sql_setup_sql if part else ""
        result = await karat_sandbox_service.run_free_code(
            payload.language, payload.code, sql_setup_sql=sql_setup
        )

        code_map = dict(session.latest_code_by_part or {})
        code_map[str(payload.part_number)] = payload.code
        session.latest_code_by_part = code_map
        session.language = payload.language

        # Irreversible server-side part taint: if AI code was ever generated for this Part, tag all subsequent runs
        part_ai_assisted = bool(payload.ai_assisted)
        part_ai_quality = payload.ai_assist_quality
        part_ai_source = "direct" if part_ai_assisted else None
        if not part_ai_assisted or not part_ai_quality:
            prev_ai_snap = (
                await db.execute(
                    select(KaratCodeSnapshot)
                    .where(
                        KaratCodeSnapshot.session_id == session.id,
                        KaratCodeSnapshot.part_number == payload.part_number,
                        KaratCodeSnapshot.trigger_type == "ai_assist",
                    )
                    .order_by(desc(KaratCodeSnapshot.id))
                    .limit(1)
                )
            ).scalars().first()
            if prev_ai_snap:
                part_ai_assisted = True
                if not part_ai_source:
                    part_ai_source = "part_tainted"
                if not part_ai_quality and isinstance(prev_ai_snap.test_details_json, list):
                    for entry in prev_ai_snap.test_details_json:
                        if isinstance(entry, dict) and entry.get("ai_assist_quality"):
                            part_ai_quality = str(entry["ai_assist_quality"])
                            break

        snap = KaratCodeSnapshot(
            session_id=session.id,
            part_number=payload.part_number,
            language=payload.language,
            trigger_type="run",
            code=payload.code,
            stdout=result.stdout,
            stderr=result.stderr,
            test_details_json=(
                [
                    {
                        "_ai_meta": True,
                        "ai_assisted": True,
                        "ai_assist_quality": part_ai_quality,
                        "ai_assist_source": part_ai_source,
                    }
                ]
                if part_ai_assisted
                else None
            ),
            runtime_ms=result.runtime_ms,
            elapsed_seconds=payload.elapsed_seconds,
        )
        db.add(snap)
        await db.commit()
        return result

    async def submit_part_visible_tests(
        self,
        db: AsyncSession,
        session_uid: str,
        user_id: int,
        payload: SubmitPartPayload,
    ) -> CodeExecutionResponse:
        session, qset = await self._load_session_and_qset(db, session_uid, user_id)
        bp, _ = resolve_session_blueprint(session, qset)
        part = self._find_part(bp, payload.part_number)
        if not part:
            raise ValueError(f"Invalid part_number: {payload.part_number}")

        entry_fn = part.entry_function.get(payload.language) or next(
            iter(part.entry_function.values()), ""
        )
        result = await karat_sandbox_service.run_structured_tests(
            language=payload.language,
            code=payload.code,
            entry_function=entry_fn,
            test_cases=part.visible_tests,
            sql_setup_sql=part.sql_setup_sql,
        )

        code_map = dict(session.latest_code_by_part or {})
        code_map[str(payload.part_number)] = payload.code
        session.latest_code_by_part = code_map
        session.language = payload.language

        part_ai_assisted = bool(payload.ai_assisted)
        part_ai_quality = payload.ai_assist_quality
        part_ai_source = "direct" if part_ai_assisted else None
        if not part_ai_assisted or not part_ai_quality:
            prev_ai_snap = (
                await db.execute(
                    select(KaratCodeSnapshot)
                    .where(
                        KaratCodeSnapshot.session_id == session.id,
                        KaratCodeSnapshot.part_number == payload.part_number,
                        KaratCodeSnapshot.trigger_type == "ai_assist",
                    )
                    .order_by(desc(KaratCodeSnapshot.id))
                    .limit(1)
                )
            ).scalars().first()
            if prev_ai_snap:
                part_ai_assisted = True
                if not part_ai_source:
                    part_ai_source = "part_tainted"
                if not part_ai_quality and isinstance(prev_ai_snap.test_details_json, list):
                    for entry in prev_ai_snap.test_details_json:
                        if isinstance(entry, dict) and entry.get("ai_assist_quality"):
                            part_ai_quality = str(entry["ai_assist_quality"])
                            break

        details_payload = [c.model_dump() for c in result.cases]
        if part_ai_assisted:
            details_payload.append(
                {
                    "_ai_meta": True,
                    "ai_assisted": True,
                    "ai_assist_quality": part_ai_quality,
                    "ai_assist_source": part_ai_source,
                }
            )
        snap = KaratCodeSnapshot(
            session_id=session.id,
            part_number=payload.part_number,
            language=payload.language,
            trigger_type="submit",
            code=payload.code,
            stdout=result.stdout,
            stderr=result.stderr,
            passed_tests=result.passed_tests,
            total_tests=result.total_tests,
            test_details_json=details_payload,
            runtime_ms=result.runtime_ms,
            elapsed_seconds=payload.elapsed_seconds,
        )
        db.add(snap)
        await db.commit()
        return result

    async def list_user_history(
        self, db: AsyncSession, user_id: int, limit: int = 30
    ) -> list[KaratHistoryItem]:
        stmt = (
            select(KaratSession, KaratQuestionSet.title, KaratEvaluation)
            .join(KaratQuestionSet, KaratSession.question_set_id == KaratQuestionSet.id)
            .outerjoin(KaratEvaluation, KaratEvaluation.session_id == KaratSession.id)
            .where(
                KaratSession.user_id == user_id,
                KaratSession.deleted_at.is_(None),
            )
            .order_by(desc(KaratSession.created_at))
            .limit(limit)
        )
        rows = (await db.execute(stmt)).all()

        parent_ids = {s.parent_session_id for s, _, _ in rows if s.parent_session_id}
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

        session_ids = [s.id for s, _, _ in rows]
        ai_assist_count_map: dict[int, int] = {}
        if session_ids:
            turn_rows_by_sid: dict[int, list[tuple[str, dict[str, Any] | None]]] = {}
            t_rows = (
                await db.execute(
                    select(
                        KaratTranscriptTurn.session_id,
                        KaratTranscriptTurn.role,
                        KaratTranscriptTurn.meta_json,
                    ).where(
                        KaratTranscriptTurn.session_id.in_(session_ids),
                        KaratTranscriptTurn.role.in_(["candidate", "system_event"]),
                    )
                )
            ).all()
            for sid, role, meta in t_rows:
                turn_rows_by_sid.setdefault(sid, []).append((role, meta))

            ai_code_snaps: dict[int, int] = {}
            sn_rows = (
                await db.execute(
                    select(KaratCodeSnapshot.session_id).where(
                        KaratCodeSnapshot.session_id.in_(session_ids),
                        KaratCodeSnapshot.trigger_type == "ai_assist",
                    )
                )
            ).scalars().all()
            for sid in sn_rows:
                ai_code_snaps[sid] = ai_code_snaps.get(sid, 0) + 1

            for sid in session_ids:
                total_ai, _, _ = compute_ai_assist_counts(
                    turn_rows_by_sid.get(sid, []),
                    ai_code_snapshot_count=ai_code_snaps.get(sid, 0),
                )
                ai_assist_count_map[sid] = total_ai

        items: list[KaratHistoryItem] = []
        for s, title, ev in rows:
            items.append(
                KaratHistoryItem(
                    session_uid=s.session_uid,
                    question_title=title,
                    domain=s.domain,
                    level=s.level,
                    template_type=s.template_type,
                    interview_language=getattr(s, "interview_language", "en"),
                    mode=s.mode,
                    coding_style=getattr(s, "coding_style", "greenfield") or "greenfield",
                    language=s.language,
                    phase=s.phase,
                    hint_count=s.hint_count,
                    ai_assist_count=ai_assist_count_map.get(s.id, 0),
                    karat_recommendation=ev.karat_recommendation if ev else None,
                    overall_score=ev.overall_score if ev else None,
                    parent_session_uid=parent_uid_map.get(s.parent_session_id)
                    if s.parent_session_id
                    else None,
                    created_at=s.created_at,
                    ended_at=s.ended_at,
                )
            )
        return items

    async def soft_delete_session(
        self, db: AsyncSession, session_uid: str, user_id: int
    ) -> dict[str, Any]:
        """Soft-delete a user's mock interview session so it leaves history & unseen dedup pool,
        while preserving full records for CMS analytics and cost auditing."""
        stmt = select(KaratSession).where(KaratSession.session_uid == session_uid)
        session = (await db.execute(stmt)).scalars().first()
        if not session:
            raise LookupError("Karat session not found")
        if session.user_id != user_id:
            raise PermissionError("You do not have access to this Karat session")
        if session.deleted_at is None:
            session.deleted_at = datetime.now(timezone.utc)
            await db.commit()
        return {"deleted": True, "session_uid": session.session_uid}

    # =========================================================================
    # Real-Time SSE Voice Pipeline: STT -> Streaming LLM -> Parallel Sentence TTS
    # =========================================================================

    async def stream_candidate_turn(
        self,
        *,
        session_uid: str,
        user_id: int,
        audio_bytes: bytes | None,
        audio_mime: str | None,
        audio_filename: str | None,
        fallback_text: str | None,
        current_code: str | None,
        language: str | None,
        part_number: int | None,
        last_run_summary: str | None,
        client_ip: str,
        request_path: str,
        ai_assisted: bool = False,
        ai_assist_quality: str | None = None,
    ) -> AsyncGenerator[str, None]:
        t_start = time.perf_counter()
        async with db_client.async_session() as db:
            try:
                session, qset = await self._load_session_and_qset(db, session_uid, user_id)
            except Exception as exc:
                yield _sse_frame("error", {"message": str(exc)})
                return

            if session.phase in (KaratPhase.COMPLETED.value, KaratPhase.EVALUATING.value):
                yield _sse_frame("error", {"message": "Interview has already ended."})
                return

            elapsed, _ = _compute_elapsed_and_remaining(session)
            bp_dict = qset.blueprint_json or {}

            # Update latest code snapshot in session if supplied
            if current_code is not None and part_number:
                code_map = dict(session.latest_code_by_part or {})
                code_map[str(part_number)] = current_code
                session.latest_code_by_part = code_map
            if language:
                session.language = language

            # 1. STT Stage (or direct fallback text)
            stt_tokens = 0
            stt_ms = 0
            if audio_bytes:
                t_stt_start = time.perf_counter()
                try:
                    transcript, stt_tokens = await karat_stt_service.transcribe(
                        audio_bytes,
                        mime_type=audio_mime,
                        filename=audio_filename,
                        context_hint=f"{bp_dict.get('title', '')} ({session.domain}, {session.language})",
                        interview_language=getattr(session, "interview_language", "en"),
                    )
                except Exception as exc:
                    logger.exception("Karat STT failed")
                    yield _sse_frame(
                        "error",
                        {"message": f"Speech recognition failed: {exc}. You can retry or use text input."},
                    )
                    return
                stt_ms = max(1, int((time.perf_counter() - t_stt_start) * 1000))
            else:
                transcript = (fallback_text or "").strip()

            if not transcript:
                yield _sse_frame(
                    "empty_speech",
                    {"message": "No clear speech detected. Please speak closer to the microphone and try again."},
                )
                yield _sse_frame("done", {"status": "empty"})
                return

            # Server-side tamper-resistant AI-assist detection:
            # 1) Direct flag from "AI 代答并发送"
            # 2) Text similarity match against recent AI-generated answers
            # 3) Unconsumed AI_ASSIST_ANSWER in the same phase since the last candidate turn
            #    (catches even API peek + verbal paraphrasing via mic!)
            resolved_ai_assisted = bool(ai_assisted)
            resolved_ai_quality = (ai_assist_quality or "").strip() or None
            resolved_ai_source: str | None = "direct" if resolved_ai_assisted else None
            linked_event_seq: int | None = None

            recent_rows = (
                await db.execute(
                    select(
                        KaratTranscriptTurn.seq,
                        KaratTranscriptTurn.role,
                        KaratTranscriptTurn.phase,
                        KaratTranscriptTurn.meta_json,
                    )
                    .where(
                        KaratTranscriptTurn.session_id == session.id,
                        KaratTranscriptTurn.role.in_(["candidate", "system_event"]),
                    )
                    .order_by(desc(KaratTranscriptTurn.seq))
                    .limit(12)
                )
            ).all()

            unconsumed_same_phase: list[tuple[int, dict[str, Any]]] = []
            hit_prev_candidate = False
            recent_answer_events: list[tuple[int, dict[str, Any]]] = []
            for ev_seq, ev_role, ev_phase, ev_meta in recent_rows:
                if ev_role == "candidate":
                    hit_prev_candidate = True
                    continue
                if (
                    isinstance(ev_meta, dict)
                    and ev_meta.get("ai_assist")
                    and ev_meta.get("action") == "answer"
                ):
                    recent_answer_events.append((int(ev_seq), ev_meta))
                    if not hit_prev_candidate and ev_phase == session.phase:
                        unconsumed_same_phase.append((int(ev_seq), ev_meta))

            if resolved_ai_assisted:
                if unconsumed_same_phase:
                    linked_event_seq = unconsumed_same_phase[0][0]
                    if not resolved_ai_quality:
                        resolved_ai_quality = (
                            str(unconsumed_same_phase[0][1].get("quality") or "") or None
                        )
            else:
                # Check text similarity first
                for ev_seq, ev_meta in recent_answer_events:
                    matched, matched_quality = match_recent_ai_assist_answer(
                        transcript, [ev_meta]
                    )
                    if matched:
                        resolved_ai_assisted = True
                        resolved_ai_source = "matched_text"
                        linked_event_seq = ev_seq
                        if not resolved_ai_quality and matched_quality:
                            resolved_ai_quality = matched_quality
                        break
                # Even with 0% text overlap (e.g. verbal paraphrase after API peek),
                # an unconsumed AI_ASSIST_ANSWER immediately before this turn in the same phase taints it!
                if not resolved_ai_assisted and unconsumed_same_phase:
                    ev_seq, ev_meta = unconsumed_same_phase[0]
                    resolved_ai_assisted = True
                    resolved_ai_source = "post_assist_turn"
                    linked_event_seq = ev_seq
                    if not resolved_ai_quality:
                        resolved_ai_quality = (
                            str(ev_meta.get("quality") or "") or None
                        )

            cand_meta: dict[str, Any] | None = None
            if resolved_ai_assisted:
                cand_meta = {"ai_assisted": True}
                if resolved_ai_quality:
                    cand_meta["ai_assist_quality"] = resolved_ai_quality
                if resolved_ai_source:
                    cand_meta["ai_assist_source"] = resolved_ai_source
                if linked_event_seq is not None:
                    cand_meta["ai_assist_event_seq"] = linked_event_seq

            candidate_seq = await self._next_seq(db, session.id)
            cand_turn = KaratTranscriptTurn(
                session_id=session.id,
                seq=candidate_seq,
                role="candidate",
                phase=session.phase,
                text=transcript,
                elapsed_seconds=elapsed,
                token_count=stt_tokens,
                meta_json=cand_meta,
            )
            db.add(cand_turn)
            await db.commit()

            yield _sse_frame(
                "user_transcript",
                {
                    "seq": candidate_seq,
                    "text": transcript,
                    "phase": session.phase,
                    "elapsed_seconds": elapsed,
                    "ai_assisted": resolved_ai_assisted,
                    "ai_assist_quality": resolved_ai_quality,
                },
            )

            # 2. Stream Interviewer LLM + Concurrent Sentence-Level TTS
            async for frame in self._run_interviewer_stream(
                db=db,
                session=session,
                qset=qset,
                user_prompt_override=None,
                current_code=current_code,
                last_run_summary=last_run_summary,
                t_start=t_start,
                stt_ms=stt_ms,
                extra_tokens=stt_tokens,
                client_ip=client_ip,
                request_path=request_path,
            ):
                yield frame

    async def stream_proactive_event(
        self,
        *,
        session_uid: str,
        user_id: int,
        payload: SessionEventPayload,
        client_ip: str,
        request_path: str,
    ) -> AsyncGenerator[str, None]:
        t_start = time.perf_counter()
        async with db_client.async_session() as db:
            try:
                session, qset = await self._load_session_and_qset(db, session_uid, user_id)
            except Exception as exc:
                yield _sse_frame("error", {"message": str(exc)})
                return

            bp, _ = resolve_session_blueprint(session, qset)
            if payload.code is not None and payload.part_number:
                code_map = dict(session.latest_code_by_part or {})
                code_map[str(payload.part_number)] = payload.code
                session.latest_code_by_part = code_map
            if payload.language:
                session.language = payload.language

            # Handle explicit manual phase advance cleanly before asking AI to speak
            forced_note = ""
            if payload.event_type == "ADVANCE_PHASE":
                forced_note = self._apply_control_action(session, bp, "ADVANCE_OR_UNLOCK")
                await db.commit()

            directive = self._build_event_directive(session, bp, payload, forced_note)
            run_summary = None
            if payload.passed_tests is not None and payload.total_tests is not None:
                run_summary = (
                    f"Sample Tests Passed: {payload.passed_tests}/{payload.total_tests}\n"
                    f"Stdout: {(payload.stdout or '')[:400]}\n"
                    f"Stderr: {(payload.stderr or '')[:400]}"
                )
            elif payload.stdout or payload.stderr:
                run_summary = (
                    f"Stdout: {(payload.stdout or '')[:400]}\n"
                    f"Stderr: {(payload.stderr or '')[:400]}"
                )

            async for frame in self._run_interviewer_stream(
                db=db,
                session=session,
                qset=qset,
                user_prompt_override=directive,
                current_code=payload.code,
                last_run_summary=run_summary,
                t_start=t_start,
                stt_ms=0,
                extra_tokens=0,
                client_ip=client_ip,
                request_path=request_path,
            ):
                yield frame

    async def _run_interviewer_stream(
        self,
        *,
        db: AsyncSession,
        session: KaratSession,
        qset: KaratQuestionSet,
        user_prompt_override: str | None,
        current_code: str | None,
        last_run_summary: str | None,
        t_start: float,
        stt_ms: int = 0,
        extra_tokens: int,
        client_ip: str,
        request_path: str,
    ) -> AsyncGenerator[str, None]:
        t_ai_start = time.perf_counter()
        bp, part_meta = resolve_session_blueprint(session, qset)
        elapsed, remaining = _compute_elapsed_and_remaining(session)

        active_code = current_code
        if active_code is None and session.unlocked_part >= 1:
            active_code = (session.latest_code_by_part or {}).get(str(session.unlocked_part))

        interview_lang = getattr(session, "interview_language", "en")
        coding_style = getattr(session, "coding_style", "greenfield") or "greenfield"
        is_zh = interview_lang == "zh"
        active_parts = list(bp.coding_parts)

        context_block = build_interviewer_context_block(
            domain=session.domain,
            level=session.level,
            mode=session.mode,
            phase=session.phase,
            elapsed_seconds=elapsed,
            duration_seconds=session.duration_seconds,
            unlocked_part=session.unlocked_part,
            discussion_index=session.discussion_index,
            blueprint=bp.model_dump(),
            current_code=active_code,
            language=session.language,
            last_run_summary=last_run_summary,
            interview_language=interview_lang,
            coding_style=coding_style,
            max_coding_parts=len(active_parts),
            shared_context_by_part=part_meta,
        )

        # Build recent conversation history (last 20 dialogue turns keeps latency & cost tiny)
        hist_stmt = (
            select(KaratTranscriptTurn)
            .where(
                KaratTranscriptTurn.session_id == session.id,
                KaratTranscriptTurn.role.in_(["interviewer", "candidate"]),
            )
            .order_by(KaratTranscriptTurn.seq.desc())
            .limit(20)
        )
        recent_turns = list(reversed((await db.execute(hist_stmt)).scalars().all()))
        ack_msg = (
            "明白。我将全程使用自然简洁的中文口语主持这场 Karat 模拟面试，并在每次回复末尾附上标准控制块。"
            if is_zh
            else "Understood. I will conduct the Karat interview naturally in spoken English and append the control footer."
        )
        messages: list[dict[str, str]] = [
            {"role": "user", "content": context_block},
            {"role": "assistant", "content": ack_msg},
        ]
        for t in recent_turns:
            if t.role == "candidate":
                messages.append({"role": "user", "content": t.text})
            elif t.role == "interviewer":
                messages.append({"role": "assistant", "content": t.text})

        if user_prompt_override:
            messages.append({"role": "user", "content": user_prompt_override})

        raw_full_text = ""
        pending_buffer = ""
        sentence_seq = 0
        tts_tasks: list[tuple[int, str, asyncio.Task[bytes | None]]] = []
        llm_tokens = 0
        first_text_ms: int | None = None
        first_audio_ms: int | None = None
        llm_iter = karat_llm_adapter.stream_chat(
            model_key=session.interviewer_model_key,
            system_prompt=get_interviewer_system_prompt(interview_lang, coding_style),
            messages=messages,
            temperature=0.35,
        ).__aiter__()
        llm_next_task: asyncio.Task[tuple[str, int]] | None = asyncio.create_task(
            llm_iter.__anext__()
        )

        try:
            while llm_next_task is not None:
                wait_set: set[asyncio.Task[Any]] = {llm_next_task}
                if tts_tasks:
                    wait_set.add(tts_tasks[0][2])
                done_set, _ = await asyncio.wait(
                    wait_set, return_when=asyncio.FIRST_COMPLETED
                )

                # Immediately flush completed head TTS tasks without waiting for next LLM chunk
                while tts_tasks and tts_tasks[0][2].done():
                    done_idx, done_text, done_task = tts_tasks.pop(0)
                    audio_bytes = await done_task
                    if first_audio_ms is None:
                        first_audio_ms = max(1, int((time.perf_counter() - t_ai_start) * 1000))
                    yield self._build_audio_frame(done_idx, done_text, audio_bytes)

                if llm_next_task in done_set:
                    try:
                        delta, tokens = llm_next_task.result()
                    except StopAsyncIteration:
                        llm_next_task = None
                    else:
                        llm_next_task = asyncio.create_task(llm_iter.__anext__())
                        if tokens:
                            llm_tokens = tokens
                        if delta:
                            raw_full_text += delta
                            pending_buffer += delta
                            ready_sentences, pending_buffer = pop_ready_sentences(
                                pending_buffer, flush=False
                            )
                            for sentence in ready_sentences:
                                clean_sentence = sanitize_for_speech(sentence)
                                if not clean_sentence:
                                    continue
                                idx = sentence_seq
                                sentence_seq += 1
                                if first_text_ms is None:
                                    first_text_ms = max(
                                        1, int((time.perf_counter() - t_ai_start) * 1000)
                                    )
                                yield _sse_frame(
                                    "ai_text_delta", {"seq": idx, "text": clean_sentence}
                                )
                                task = asyncio.create_task(
                                    karat_tts_service.synthesize(
                                        clean_sentence,
                                        accent=session.accent,
                                        speech_rate=session.speech_rate,
                                        interview_language=interview_lang,
                                    )
                                )
                                tts_tasks.append((idx, clean_sentence, task))

            # Flush remaining spoken sentence before [[CTRL:...]]
            spoken_final, ctrl = parse_control_footer(raw_full_text)
            tail_sentences, _ = pop_ready_sentences(pending_buffer, flush=True)
            for tail_sent in tail_sentences:
                clean_tail = sanitize_for_speech(tail_sent)
                if not clean_tail:
                    continue
                idx = sentence_seq
                sentence_seq += 1
                if first_text_ms is None:
                    first_text_ms = max(1, int((time.perf_counter() - t_ai_start) * 1000))
                yield _sse_frame("ai_text_delta", {"seq": idx, "text": clean_tail})
                task = asyncio.create_task(
                    karat_tts_service.synthesize(
                        clean_tail,
                        accent=session.accent,
                        speech_rate=session.speech_rate,
                        interview_language=interview_lang,
                    )
                )
                tts_tasks.append((idx, clean_tail, task))

            # Drain remaining in-flight TTS sentences in strict order
            for done_idx, done_text, done_task in tts_tasks:
                audio_bytes = await done_task
                if first_audio_ms is None:
                    first_audio_ms = max(1, int((time.perf_counter() - t_ai_start) * 1000))
                yield self._build_audio_frame(done_idx, done_text, audio_bytes)
            tts_tasks.clear()

        except Exception as exc:
            logger.exception("Interviewer stream failed")
            yield _sse_frame("error", {"message": f"AI interviewer error: {exc}"})
            return
        finally:
            if llm_next_task is not None and not llm_next_task.done():
                llm_next_task.cancel()
            for _, _, t in tts_tasks:
                if not t.done():
                    t.cancel()

        # Apply state transitions & persist interviewer turn
        action = ctrl.get("action", "NONE")
        hint_level = int(ctrl.get("hint_level") or 0)
        self._apply_control_action(session, bp, action)
        if hint_level > 0:
            session.hint_count += 1

        turn_tokens = llm_tokens + extra_tokens
        session.total_tokens = (session.total_tokens or 0) + turn_tokens
        ai_total_ms = max(1, int((time.perf_counter() - t_ai_start) * 1000))
        e2e_total_ms = max(1, int((time.perf_counter() - t_start) * 1000))
        # Perceived AI first-response latency (TTFA -> TTFT -> AI stream total)
        latency_ms = (
            first_audio_ms
            if first_audio_ms is not None
            else (first_text_ms if first_text_ms is not None else ai_total_ms)
        )
        timing_meta = {
            "metric": "ttfa",
            "stt_ms": stt_ms,
            "first_text_ms": first_text_ms,
            "first_audio_ms": first_audio_ms,
            "ai_total_ms": ai_total_ms,
            "e2e_total_ms": e2e_total_ms,
            "sentence_count": sentence_seq,
        }

        ai_seq = await self._next_seq(db, session.id)
        ai_turn = KaratTranscriptTurn(
            session_id=session.id,
            seq=ai_seq,
            role="interviewer",
            phase=session.phase,
            text=spoken_final or "Let's keep going.",
            hint_level=hint_level,
            elapsed_seconds=elapsed,
            latency_ms=latency_ms,
            token_count=llm_tokens,
            meta_json={"ctrl": ctrl, "timing": timing_meta},
        )
        db.add(ai_turn)
        await db.commit()
        await db.refresh(session)

        if turn_tokens > 0:
            try:
                await token_record_service.record_token_usage(
                    ip=client_ip,
                    request_path=request_path,
                    user_id=session.user_id,
                    db=db,
                    token_count=turn_tokens,
                    model=session.interviewer_model_key,
                )
            except Exception:
                logger.warning("Failed to record Karat token usage", exc_info=True)

        # Build updated unlocked coding parts & discussion prompt for instant UI sync
        unlocked_views = [
            _build_public_part_view(
                p,
                is_zh=is_zh,
                coding_style=coding_style,
                language=session.language,
                part_meta=part_meta.get(p.part_number),
            ).model_dump()
            for p in active_parts
            if p.part_number <= session.unlocked_part
        ]
        current_dq_prompt = None
        if (
            session.phase in (KaratPhase.INTRO.value, KaratPhase.DISCUSSION.value)
            and bp.discussion_questions
        ):
            idx = min(session.discussion_index, len(bp.discussion_questions) - 1)
            dq = bp.discussion_questions[idx]
            current_dq_prompt = (dq.prompt_zh or dq.prompt_en) if is_zh else dq.prompt_en

        elapsed_now, remaining_now = _compute_elapsed_and_remaining(session)
        yield _sse_frame(
            "state_update",
            {
                "ai_seq": ai_seq,
                "ai_full_text": spoken_final,
                "phase": session.phase,
                "unlocked_part": session.unlocked_part,
                "discussion_index": session.discussion_index,
                "hint_count": session.hint_count,
                "hint_level": hint_level,
                "action": action,
                "elapsed_seconds": elapsed_now,
                "remaining_seconds": remaining_now,
                "current_discussion_prompt": current_dq_prompt,
                "unlocked_parts": unlocked_views,
            },
        )
        yield _sse_frame(
            "done",
            {
                "status": "ok",
                "latency_ms": latency_ms,
                "first_text_ms": first_text_ms,
                "first_audio_ms": first_audio_ms,
                "ai_total_ms": ai_total_ms,
            },
        )

    @staticmethod
    def _build_audio_frame(seq: int, text: str, audio_bytes: bytes | None) -> str:
        if audio_bytes:
            return _sse_frame(
                "ai_audio_chunk",
                {
                    "seq": seq,
                    "mime": "audio/mpeg",
                    "data": base64.b64encode(audio_bytes).decode("ascii"),
                    "audio_fallback": False,
                },
            )
        return _sse_frame(
            "ai_audio_chunk",
            {
                "seq": seq,
                "mime": None,
                "data": None,
                "text": text,
                "audio_fallback": True,
            },
        )

    @staticmethod
    def _apply_control_action(
        session: KaratSession, bp: KaratBlueprint, action: str
    ) -> str:
        total_parts = len(_effective_coding_parts(bp, session.template_type))
        total_dq = len(bp.discussion_questions)

        if action == "ADVANCE_DISCUSSION":
            if session.phase == KaratPhase.DISCUSSION.value:
                if session.discussion_index + 1 < total_dq:
                    session.discussion_index += 1
                    return "Advanced to next discussion question."
                session.phase = KaratPhase.CODING_P1.value
                session.unlocked_part = max(1, session.unlocked_part)
                return "Finished discussion; entered Coding Part 1."
        elif action == "ENTER_CODING":
            if session.phase in (KaratPhase.LOBBY.value, KaratPhase.INTRO.value, KaratPhase.DISCUSSION.value):
                session.phase = KaratPhase.CODING_P1.value
                session.unlocked_part = max(1, session.unlocked_part)
                return "Entered Coding Part 1."
        elif action == "UNLOCK_NEXT_PART":
            if session.unlocked_part < total_parts:
                session.unlocked_part += 1
                phase_map = {
                    1: KaratPhase.CODING_P1.value,
                    2: KaratPhase.CODING_P2.value,
                    3: KaratPhase.CODING_P3.value,
                }
                session.phase = phase_map.get(session.unlocked_part, KaratPhase.CODING_P3.value)
                return f"Unlocked Coding Part {session.unlocked_part}."
            else:
                session.phase = KaratPhase.WRAP_UP.value
                return "All parts completed; moved to wrap-up."
        elif action == "ADVANCE_OR_UNLOCK":
            if session.phase == KaratPhase.DISCUSSION.value:
                if session.discussion_index + 1 < total_dq:
                    session.discussion_index += 1
                    return "Candidate requested to move to the next discussion question."
                session.phase = KaratPhase.CODING_P1.value
                session.unlocked_part = 1
                return "Transitioned to Coding Part 1."
            if session.unlocked_part < total_parts:
                session.unlocked_part += 1
                session.phase = f"CODING_P{session.unlocked_part}"
                return f"Unlocked Coding Part {session.unlocked_part}."
            session.phase = KaratPhase.WRAP_UP.value
            return "Transitioned to Wrap-Up."
        elif action == "WRAP_UP":
            session.phase = KaratPhase.WRAP_UP.value
            return "Entered Wrap-Up."
        return ""

    @staticmethod
    def _build_event_directive(
        session: KaratSession,
        bp: KaratBlueprint,
        payload: SessionEventPayload,
        forced_note: str,
    ) -> str:
        et = payload.event_type
        is_zh = getattr(session, "interview_language", "en") == "zh"
        coding_style = getattr(session, "coding_style", "greenfield") or "greenfield"
        total_parts = len(_effective_coding_parts(bp, session.template_type))
        active_part_num = payload.part_number or session.unlocked_part or 1

        if is_zh:
            if et == "SESSION_START":
                coding_desc = (
                    "1 道工程编程题"
                    if total_parts == 1
                    else f"{total_parts} 阶段递进编程题"
                )
                total_dq = len(bp.discussion_questions)
                if session.phase == KaratPhase.DISCUSSION.value and bp.discussion_questions:
                    return (
                        "[系统事件: SESSION_START] 请用自然亲切的中文以 Karat 面试官身份欢迎候选人，"
                        f"简短说明本场面试节奏（先进行 {total_dq} 道专业技术问答，再进入 {coding_desc}），"
                        "然后直接用清晰的中文提出第 1 道技术问答题，保持简洁。"
                    )
                return (
                    "[系统事件: SESSION_START] 请用中文热情欢迎候选人，告知左侧已解锁 Part 1 题干，"
                    "请对方先阅读题目并用中文简述对需求的理解与思路，再开始写代码。"
                )
            if et == "CODE_RUN_RESULT":
                return (
                    "[系统事件: CODE_RUN_RESULT] 候选人刚点击了运行代码。请结合最新输出/报错简短回应，"
                    "若有明显报错或逻辑偏差，引导对方自己定位，不要直接给答案。"
                )
            if et == "PART_SUBMITTED":
                if payload.passed_tests is not None and payload.total_tests and payload.passed_tests == payload.total_tests:
                    if active_part_num < total_parts:
                        return (
                            f"[系统事件: PART_SUBMITTED] 候选人的代码通过了 Part {active_part_num} 的全部 {payload.total_tests} 个样例测试！"
                            f"请简短肯定，不需要追问时间/空间复杂度，直接输出 UNLOCK_NEXT_PART 解锁 Part {active_part_num + 1} 并引导对方看新题。"
                        )
                    return (
                        f"[系统事件: PART_SUBMITTED] 候选人的代码通过了最后一道题（Part {active_part_num}/{total_parts}）的全部 {payload.total_tests} 个样例测试！"
                        "请简短表扬，不需要追问时间/空间复杂度，直接输出 WRAP_UP 礼貌收尾，提示对方点击右上角红色「交卷评估」按钮查看评估报告。"
                    )
                return (
                    f"[系统事件: PART_SUBMITTED] 候选人运行了 Part {active_part_num} 样例测试，通过了 {payload.passed_tests}/{payload.total_tests}。"
                    "请简短引导对方观察失败用例，说说可能是哪个边界条件或逻辑没处理好。"
                )
            if et == "SILENCE_NUDGE":
                cur_part = KaratOrchestratorService._find_part(bp, session.unlocked_part)
                starter_map = (
                    _get_part_starter_map(cur_part, coding_style) if cur_part else {}
                )
                starter = (starter_map.get(session.language) or "").strip()
                cur_code = (payload.code or "").strip()
                if not cur_code or cur_code == starter:
                    return (
                        "[系统事件: SILENCE_NUDGE] 候选人已经安静了约 2 分钟且右侧代码尚未修改。"
                        "请温和简短地询问对方看题是否有需要澄清的地方；如果思路已经聊过了，请明确提醒对方“现在可以直接在右侧编辑器开始写/改代码，完成后点运行样例测试就行”。"
                    )
                return (
                    "[系统事件: SILENCE_NUDGE] 候选人已经安静写代码约 2 分钟了。"
                    "请结合你看到的当前已写代码，礼貌简短地问一句目前进展顺利吗，不打乱对方思路。"
                )
            if et == "TIME_CHECKPOINT":
                return (
                    f"[系统事件: TIME_CHECKPOINT] 提醒：{payload.note or '已到时间节点'}。"
                    "请像有时间观念的真实 Karat 面试官一样自然提醒剩余时间，并在合适时通过控制块切换阶段。"
                )
            if et == "REQUEST_HINT":
                return (
                    "[系统事件: REQUEST_HINT] 候选人主动请求了一点提示。"
                    "请只给出 Hint Ladder 中的下一级轻量启发，不要写代码，并把 hint_level 设为 1、2 或 3。"
                )
            if et == "ADVANCE_PHASE":
                return (
                    f"[系统事件: ADVANCE_PHASE] {forced_note} "
                    "请用中文自然过渡并引出新的问答题或新解锁的编码 Part；如果刚解锁新 Part，请对方先读题并口述思路。"
                )
            return "[系统事件] 请用中文自然推进面试。"

        if et == "SESSION_START":
            coding_desc_en = (
                "1 live coding problem"
                if total_parts == 1
                else f"{total_parts} progressive coding parts"
            )
            total_dq = len(bp.discussion_questions)
            if session.phase == KaratPhase.DISCUSSION.value and bp.discussion_questions:
                return (
                    "[SYSTEM EVENT: SESSION_START] Greet the candidate warmly as a Karat Interview Engineer, "
                    f"briefly state the structure of today's session ({total_dq} technical discussion questions followed by {coding_desc_en}), "
                    "and immediately ask Discussion Question 1 clearly in English. Keep it concise."
                )
            return (
                "[SYSTEM EVENT: SESSION_START] Greet the candidate warmly as a Karat Interview Engineer, "
                "tell them Part 1 is now unlocked on the left panel, and ask them to read it and summarize their understanding and approach in English before coding."
            )
        if et == "CODE_RUN_RESULT":
            return (
                "[SYSTEM EVENT: CODE_RUN_RESULT] The candidate just clicked Run Code in the editor. "
                "Briefly acknowledge what you see in their output/stderr. If there is a clear bug or syntax error, encourage them to debug it without giving away the answer."
            )
        if et == "PART_SUBMITTED":
            if payload.passed_tests is not None and payload.total_tests and payload.passed_tests == payload.total_tests:
                if active_part_num < total_parts:
                    return (
                        f"[SYSTEM EVENT: PART_SUBMITTED] Great news—the candidate's code passed all {payload.total_tests} visible sample tests for Part {active_part_num}! "
                        f"Congratulate them briefly—do NOT ask for time or space complexity—and immediately emit UNLOCK_NEXT_PART to unlock Part {active_part_num + 1}."
                    )
                return (
                    f"[SYSTEM EVENT: PART_SUBMITTED] Great news—the candidate's code passed all {payload.total_tests} visible sample tests for the final coding part (Part {active_part_num}/{total_parts})! "
                    "Congratulate them warmly—do NOT ask for time or space complexity—and immediately emit WRAP_UP, letting them know they can click the red Finish button in the top right for their evaluation report."
                )
            return (
                f"[SYSTEM EVENT: PART_SUBMITTED] The candidate ran sample tests for Part {active_part_num} "
                f"and passed {payload.passed_tests}/{payload.total_tests}. Briefly ask them to inspect the failing test case and explain what edge case might be off."
            )
        if et == "SILENCE_NUDGE":
            cur_part = KaratOrchestratorService._find_part(bp, session.unlocked_part)
            starter_map = (
                _get_part_starter_map(cur_part, coding_style) if cur_part else {}
            )
            starter = (starter_map.get(session.language) or "").strip()
            cur_code = (payload.code or "").strip()
            if not cur_code or cur_code == starter:
                return (
                    "[SYSTEM EVENT: SILENCE_NUDGE] The candidate has been quiet for about 2 minutes and hasn't modified code yet. "
                    "Briefly and warmly ask if they have any questions about the prompt, or remind them they can go ahead and start editing code in the right-hand editor whenever ready."
                )
            return (
                "[SYSTEM EVENT: SILENCE_NUDGE] The candidate has been quietly coding for about 2 minutes. "
                "Politely ask a brief, encouraging check-in question referencing what you see in their current code."
            )
        if et == "TIME_CHECKPOINT":
            return (
                f"[SYSTEM EVENT: TIME_CHECKPOINT] Note: {payload.note or 'Time checkpoint reached'}. "
                "Act like a time-conscious Karat IE: give a polite time check and transition phases if appropriate using the control block."
            )
        if et == "REQUEST_HINT":
            return (
                "[SYSTEM EVENT: REQUEST_HINT] The candidate explicitly asked for a small hint. "
                "Provide ONLY the next gentle incremental hint from the Hint Ladder without writing code, and set hint_level to 1, 2, or 3."
            )
        if et == "ADVANCE_PHASE":
            return (
                f"[SYSTEM EVENT: ADVANCE_PHASE] {forced_note} "
                "Acknowledge the transition naturally and introduce the newly active question or coding part. "
                "If a new coding part just unlocked, ask the candidate to read the prompt and summarize their understanding before coding."
            )
        return "[SYSTEM EVENT] Continue the interview naturally."

    @staticmethod
    def _find_part(bp: KaratBlueprint, part_number: int) -> CodingPartBlueprint | None:
        for p in bp.coding_parts:
            if p.part_number == part_number:
                return p
        return None

    @staticmethod
    async def _next_seq(db: AsyncSession, session_id: int) -> int:
        stmt = select(func.max(KaratTranscriptTurn.seq)).where(
            KaratTranscriptTurn.session_id == session_id
        )
        cur = await db.scalar(stmt)
        return (cur or 0) + 1


karat_orchestrator_service = KaratOrchestratorService()
