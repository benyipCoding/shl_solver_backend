"""Cross-randomized session blueprint planner for Karat Mock Interviews.

Enables true combinatorial variety even when replaying the same question set or using
the default 1-coding-part mode:
1. Coding Part × Coding Style cross-randomization:
   - 1-part mode draws from Part 1 / Part 2 / Part 3 × (greenfield | debug_modify) = 6 combos
     with level-aware difficulty weighting and unseen-combo priority.
   - 2-part mode draws from (1,2) / (1,3) / (2,3) × style with unseen-combo priority.
   - 3-part mode keeps progressive (1,2,3) while rotating unseen coding styles.
2. Cross-set Technical Discussion Pool mixing:
   - Anchors up to 1 unseen discussion question from the chosen scenario set, then fills
     to 3 distinct questions from the unseen same-domain / same-level discussion pool
     (falling back cleanly to other levels in the same domain if exhausted).
3. Self-contained standalone Part 2/3 context support:
   - Re-indexes selected coding parts to 1..K for clean Studio/Evaluator compatibility.
   - When Part 2 or Part 3 is drawn without Part 1, attaches Part 1's localized prompt as
     a collapsible shared-context reference (auto-expanded when the prompt references Part 1).
"""
from __future__ import annotations

import copy
import random
import re
from typing import Any

from app.core.karat_models import (
    DEFAULT_KARAT_TEMPLATE,
    KARAT_TEMPLATES,
    get_karat_template,
)
from app.models.karat import KaratQuestionSet, KaratSession
from app.schemas.karat import (
    CodingPartBlueprint,
    DiscussionQuestionBlueprint,
    KaratBlueprint,
)

_PART_TITLE_PREFIX_RE = re.compile(r"^\s*Part\s*\d+\s*[:：\-—]\s*", re.IGNORECASE)
_PART1_REF_RE = re.compile(
    r"(part\s*1|previous\s+part|第一部分|上一部分|上一问|第\s*1\s*部分)",
    re.IGNORECASE,
)

# Level-aware weights when selecting 1 part from [1, 2, 3]
_SINGLE_PART_WEIGHTS: dict[str, dict[int, float]] = {
    "junior": {1: 45.0, 2: 35.0, 3: 20.0},
    "mid": {1: 35.0, 2: 40.0, 3: 25.0},
    "senior": {1: 25.0, 2: 40.0, 3: 35.0},
}

# Level-aware weights when selecting 2 parts from [(1,2), (1,3), (2,3)]
_PAIR_PART_WEIGHTS: dict[str, dict[tuple[int, int], float]] = {
    "junior": {(1, 2): 55.0, (1, 3): 25.0, (2, 3): 20.0},
    "mid": {(1, 2): 45.0, (1, 3): 30.0, (2, 3): 25.0},
    "senior": {(1, 2): 35.0, (1, 3): 35.0, (2, 3): 30.0},
}


def normalize_topic(text: str) -> str:
    return re.sub(r"[\s\W_]+", "", (text or "").lower())


def _clean_part_title(title: str, *, new_num: int, total_parts: int, is_zh: bool) -> str:
    stripped = _PART_TITLE_PREFIX_RE.sub("", (title or "").strip()).strip()
    if not stripped:
        return title
    if total_parts == 1:
        return f"编程题：{stripped}" if is_zh else f"Coding Task: {stripped}"
    return f"Part {new_num}：{stripped}" if is_zh else f"Part {new_num}: {stripped}"


def _blueprint_has_debug_for_parts(
    bp: KaratBlueprint, part_numbers: tuple[int, ...], language: str | None
) -> bool:
    by_num = {p.part_number: p for p in bp.coding_parts}
    return bool(part_numbers) and all(
        by_num[n].debug_starter_code.get(lang, "").strip()
        for n in part_numbers
        for lang in ([language] if language else bp.supported_languages)
    )


def _infer_legacy_part_combo(
    session: KaratSession, available_nums: list[int]
) -> tuple[int, ...]:
    plan = getattr(session, "session_plan_json", None)
    if isinstance(plan, dict) and isinstance(plan.get("selected_part_numbers"), list):
        nums = [int(x) for x in plan["selected_part_numbers"] if isinstance(x, int)]
        if nums:
            return tuple(nums)
    tpl = get_karat_template(session.template_type) or KARAT_TEMPLATES[DEFAULT_KARAT_TEMPLATE]
    return tuple(available_nums[: max(1, tpl.max_coding_parts)])


def _choose_coding_combo(
    *,
    bp: KaratBlueprint,
    question_set_id: int,
    prior_sessions: list[KaratSession],
    level: str,
    template_type: str,
    requested_coding_style: str,
    language: str | None,
    rng: random.Random,
) -> tuple[tuple[int, ...], str]:
    """Select (selected_part_numbers, resolved_coding_style) prioritizing unseen combos."""
    tpl = get_karat_template(template_type) or KARAT_TEMPLATES[DEFAULT_KARAT_TEMPLATE]
    available_nums = [p.part_number for p in bp.coding_parts]
    if not available_nums:
        return ((), "greenfield")

    target_count = min(max(1, tpl.max_coding_parts), len(available_nums))
    lvl = level if level in _SINGLE_PART_WEIGHTS else "mid"

    if target_count == 1:
        part_combos: list[tuple[tuple[int, ...], float]] = [
            ((n,), _SINGLE_PART_WEIGHTS[lvl].get(n, 25.0)) for n in available_nums
        ]
    elif target_count == 2 and len(available_nums) >= 3:
        pairs = [
            (available_nums[0], available_nums[1]),
            (available_nums[0], available_nums[2]),
            (available_nums[1], available_nums[2]),
        ]
        part_combos = [
            (pair, _PAIR_PART_WEIGHTS[lvl].get(pair, 25.0)) for pair in pairs
        ]
    else:
        part_combos = [(tuple(available_nums[:target_count]), 100.0)]

    # Build allowed (part_combo, coding_style) candidate list
    weighted_candidates: list[tuple[tuple[tuple[int, ...], str], float]] = []
    for combo, weight in part_combos:
        supports_debug = _blueprint_has_debug_for_parts(bp, combo, language)
        if requested_coding_style == "random":
            styles = ["greenfield", "debug_modify"] if supports_debug else ["greenfield"]
        elif requested_coding_style == "debug_modify":
            styles = ["debug_modify"] if supports_debug else []
        else:
            styles = ["greenfield"]
        for style in styles:
            weighted_candidates.append(((combo, style), weight))

    if not weighted_candidates:
        raise ValueError("所选套题缺少可用的排错版本，请更换套题。")

    # Count how many times this user has already played each (combo, style) on this question set
    seen_counts: dict[tuple[tuple[int, ...], str], int] = {}
    for ps in prior_sessions:
        if ps.question_set_id != question_set_id:
            continue
        p_combo = _infer_legacy_part_combo(ps, available_nums)
        p_style = getattr(ps, "coding_style", "greenfield") or "greenfield"
        key = (p_combo, p_style)
        seen_counts[key] = seen_counts.get(key, 0) + 1

    min_seen = min(seen_counts.get(k, 0) for k, _ in weighted_candidates)
    pool = [(k, w) for k, w in weighted_candidates if seen_counts.get(k, 0) == min_seen]

    keys = [k for k, _ in pool]
    weights = [w for _, w in pool]
    chosen_combo, chosen_style = rng.choices(keys, weights=weights, k=1)[0]
    return chosen_combo, chosen_style


def _choose_discussion_questions(
    *,
    question_set: KaratQuestionSet,
    bp: KaratBlueprint,
    domain_question_sets: list[KaratQuestionSet],
    prior_sessions: list[KaratSession],
    level: str,
    has_discussion: bool,
    rng: random.Random,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Build a 3-question bilingual discussion list mixing the chosen set + same-domain pool."""
    if not has_discussion:
        return [], []

    target_count = max(3, min(3, len(bp.discussion_questions) or 3))
    qset_by_id = {q.id: q for q in domain_question_sets}
    qset_by_id[question_set.id] = question_set

    # Track how many times the user has seen each discussion question across this domain
    seen_source_counts: dict[tuple[str, str], int] = {}
    seen_topic_counts: dict[str, int] = {}
    for ps in prior_sessions:
        plan = getattr(ps, "session_plan_json", None)
        if isinstance(plan, dict) and isinstance(plan.get("discussion_sources"), list):
            for src in plan["discussion_sources"]:
                if not isinstance(src, dict):
                    continue
                sk = (str(src.get("slug") or ""), str(src.get("dq_id") or ""))
                if sk[0] and sk[1]:
                    seen_source_counts[sk] = seen_source_counts.get(sk, 0) + 1
                nt = normalize_topic(str(src.get("topic") or ""))
                if nt:
                    seen_topic_counts[nt] = seen_topic_counts.get(nt, 0) + 1
        else:
            # Legacy session: count its question set's own discussion questions as seen
            old_q = qset_by_id.get(ps.question_set_id)
            if old_q and isinstance(old_q.blueprint_json, dict):
                for dq in old_q.blueprint_json.get("discussion_questions") or []:
                    if not isinstance(dq, dict):
                        continue
                    sk = (old_q.slug, str(dq.get("id") or ""))
                    if sk[1]:
                        seen_source_counts[sk] = seen_source_counts.get(sk, 0) + 1
                    nt = normalize_topic(str(dq.get("topic") or ""))
                    if nt:
                        seen_topic_counts[nt] = seen_topic_counts.get(nt, 0) + 1

    # Gather all valid DQs in the domain into structured entries
    def _extract_entries(qs: KaratQuestionSet) -> list[dict[str, Any]]:
        out: list[dict[str, Any]] = []
        raw_dqs = (qs.blueprint_json or {}).get("discussion_questions") or []
        for raw_dq in raw_dqs:
            if not isinstance(raw_dq, dict) or not raw_dq.get("prompt_en"):
                continue
            dq_obj = DiscussionQuestionBlueprint.model_validate(raw_dq)
            sk = (qs.slug, dq_obj.id)
            nt = normalize_topic(dq_obj.topic)
            out.append(
                {
                    "slug": qs.slug,
                    "level": qs.level,
                    "dq_id": dq_obj.id,
                    "source_key": sk,
                    "norm_topic": nt,
                    "seen": max(
                        seen_source_counts.get(sk, 0),
                        seen_topic_counts.get(nt, 0),
                    ),
                    "data": dq_obj.model_dump(),
                }
            )
        return out

    own_entries = _extract_entries(question_set)
    same_level_other: list[dict[str, Any]] = []
    other_level_domain: list[dict[str, Any]] = []
    for qs in domain_question_sets:
        if qs.id == question_set.id:
            continue
        entries = _extract_entries(qs)
        if qs.level == level:
            same_level_other.extend(entries)
        else:
            other_level_domain.extend(entries)

    picked: list[dict[str, Any]] = []
    used_sources: set[tuple[str, str]] = set()
    used_topics: set[str] = set()

    def _pick_from(candidates: list[dict[str, Any]], limit: int, *, unseen_only: bool) -> None:
        if len(picked) >= target_count or limit <= 0:
            return
        eligible = [
            e
            for e in candidates
            if e["source_key"] not in used_sources
            and (not e["norm_topic"] or e["norm_topic"] not in used_topics)
            and (not unseen_only or e["seen"] == 0)
        ]
        if not eligible:
            return
        if not unseen_only:
            # Prefer least-seen first while randomizing ties
            min_s = min(e["seen"] for e in eligible)
            eligible = [e for e in eligible if e["seen"] == min_s]
        rng.shuffle(eligible)
        taken = 0
        for e in eligible:
            if len(picked) >= target_count or taken >= limit:
                break
            if e["norm_topic"] and e["norm_topic"] in used_topics:
                continue
            picked.append(e)
            used_sources.add(e["source_key"])
            if e["norm_topic"]:
                used_topics.add(e["norm_topic"])
            taken += 1

    # 1. Anchor 1 unseen question from the chosen scenario set (keeps thematic relevance)
    _pick_from(own_entries, 1, unseen_only=True)
    # 2. Fill remaining from unseen same-domain & same-level pool (true cross-set variety!)
    _pick_from(same_level_other, target_count - len(picked), unseen_only=True)
    # 3. Fill from unseen remaining questions of the chosen set (if same-level pool was small)
    _pick_from(own_entries, target_count - len(picked), unseen_only=True)
    # 4. Fill from unseen same-domain other-level pool (e.g. Data / QA / ML_AI)
    _pick_from(other_level_domain, target_count - len(picked), unseen_only=True)

    # 5. If user exhausted ALL unseen questions in this domain, recycle least-seen cleanly
    all_fallback_tiers = [own_entries, same_level_other, other_level_domain]
    for _ in range(4):
        if len(picked) >= target_count:
            break
        for tier in all_fallback_tiers:
            if len(picked) >= target_count:
                break
            _pick_from(tier, 1, unseen_only=False)

    # Re-index cleanly as dq_1, dq_2, dq_3 while keeping exact provenance metadata
    resolved_dqs: list[dict[str, Any]] = []
    sources_meta: list[dict[str, Any]] = []
    for idx, entry in enumerate(picked[:target_count], start=1):
        d = copy.deepcopy(entry["data"])
        d["id"] = f"dq_{idx}"
        resolved_dqs.append(d)
        sources_meta.append(
            {
                "id": f"dq_{idx}",
                "slug": entry["slug"],
                "dq_id": entry["dq_id"],
                "topic": d.get("topic", ""),
            }
        )
    return resolved_dqs, sources_meta


def build_session_plan(
    *,
    question_set: KaratQuestionSet,
    domain_question_sets: list[KaratQuestionSet],
    prior_sessions: list[KaratSession],
    level: str,
    template_type: str,
    requested_coding_style: str,
    language: str | None = None,
    rng: random.Random | None = None,
) -> tuple[str, dict[str, Any]]:
    """Build an immutable per-session cross-randomized blueprint plan."""
    r = rng or random.Random()
    bp = KaratBlueprint.model_validate(question_set.blueprint_json)
    tpl = get_karat_template(template_type) or KARAT_TEMPLATES[DEFAULT_KARAT_TEMPLATE]

    chosen_parts, resolved_style = _choose_coding_combo(
        bp=bp,
        question_set_id=question_set.id,
        prior_sessions=prior_sessions,
        level=level,
        template_type=template_type,
        requested_coding_style=requested_coding_style,
        language=language,
        rng=r,
    )
    chosen_dqs, dq_sources = _choose_discussion_questions(
        question_set=question_set,
        bp=bp,
        domain_question_sets=domain_question_sets,
        prior_sessions=prior_sessions,
        level=level,
        has_discussion=tpl.has_discussion,
        rng=r,
    )
    plan: dict[str, Any] = {
        "version": 1,
        "selected_part_numbers": list(chosen_parts),
        "coding_style": resolved_style,
        "discussion_sources": dq_sources,
        "discussions": chosen_dqs,
    }
    return resolved_style, plan


def resolve_session_blueprint(
    session: KaratSession, qset: KaratQuestionSet
) -> tuple[KaratBlueprint, dict[int, dict[str, Any]]]:
    """Return the session-specific KaratBlueprint (re-indexed 1..K) + per-part metadata.

    Fully backwards-compatible: sessions created before `session_plan_json` fall back
    transparently to the question set's canonical discussions and first `max_coding_parts`.
    """
    raw_bp = KaratBlueprint.model_validate(qset.blueprint_json)
    tpl = get_karat_template(session.template_type) or KARAT_TEMPLATES[DEFAULT_KARAT_TEMPLATE]
    plan = getattr(session, "session_plan_json", None)

    parts_by_num: dict[int, CodingPartBlueprint] = {
        p.part_number: p for p in raw_bp.coding_parts
    }
    part1 = parts_by_num.get(1) or (raw_bp.coding_parts[0] if raw_bp.coding_parts else None)

    if isinstance(plan, dict) and plan.get("selected_part_numbers"):
        selected_nums = [
            int(n)
            for n in plan["selected_part_numbers"]
            if isinstance(n, int) and int(n) in parts_by_num
        ]
    else:
        selected_nums = [
            p.part_number for p in raw_bp.coding_parts[: max(1, tpl.max_coding_parts)]
        ]

    if not selected_nums and raw_bp.coding_parts:
        selected_nums = [raw_bp.coding_parts[0].part_number]

    # Resolve discussions from session plan if present
    resolved_discussions = list(raw_bp.discussion_questions)
    if isinstance(plan, dict) and "discussions" in plan and isinstance(plan["discussions"], list):
        if plan["discussions"] or not tpl.has_discussion:
            resolved_discussions = [
                DiscussionQuestionBlueprint.model_validate(d)
                for d in plan["discussions"]
                if isinstance(d, dict)
            ]

    # Build sequentially re-indexed coding parts (1..K) + shared-context metadata
    resolved_parts: list[CodingPartBlueprint] = []
    part_meta: dict[int, dict[str, Any]] = {}
    total_selected = len(selected_nums)
    includes_part1 = 1 in selected_nums

    for idx, orig_num in enumerate(selected_nums, start=1):
        orig = parts_by_num[orig_num]
        cloned_dict = orig.model_dump()
        cloned_dict["part_number"] = idx
        if total_selected == 1 or idx != orig_num:
            cloned_dict["title"] = _clean_part_title(
                orig.title, new_num=idx, total_parts=total_selected, is_zh=False
            )
            if orig.title_zh:
                cloned_dict["title_zh"] = _clean_part_title(
                    orig.title_zh, new_num=idx, total_parts=total_selected, is_zh=True
                )
        resolved_parts.append(CodingPartBlueprint.model_validate(cloned_dict))

        needs_shared_ctx = orig_num > 1 and not includes_part1 and part1 is not None
        prompt_combined = f"{orig.prompt_markdown_en}\n{orig.prompt_markdown_zh}"
        auto_open = bool(needs_shared_ctx and _PART1_REF_RE.search(prompt_combined))
        part_meta[idx] = {
            "source_part_number": orig_num,
            "shared_context_markdown_en": part1.prompt_markdown_en if needs_shared_ctx and part1 else "",
            "shared_context_markdown_zh": (
                (part1.prompt_markdown_zh or part1.prompt_markdown_en)
                if needs_shared_ctx and part1
                else ""
            ),
            "shared_context_auto_open": auto_open,
        }

    resolved_bp = raw_bp.model_copy(
        update={
            "discussion_questions": resolved_discussions,
            "coding_parts": resolved_parts,
        }
    )
    return resolved_bp, part_meta
