"""Passive Integrity & Focus Telemetry analytics for Karat Mock Interviews.

Evaluates objective browser behavior signals (window/tab away intervals, external
pastes, bulk code bursts, long prompt copies) together with built-in AI-assist usage
to produce a transparent, non-punitive "Score Confidence / Independence" audit summary
for CMS reviewers and candidate self-reflection.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Iterable, Optional

AWAY_MIN_MS = 1500
MAX_TELEMETRY_EVENTS_PER_SESSION = 300


@dataclass
class IntegritySummary:
    integrity_level: str = "high"  # high | medium | low
    integrity_label: str = "独立专注（高含金量）"
    away_count: int = 0
    away_total_seconds: int = 0
    away_max_seconds: int = 0
    external_paste_count: int = 0
    external_paste_total_chars: int = 0
    external_paste_max_chars: int = 0
    prompt_copy_count: int = 0
    suspicious_chain_count: int = 0
    suspicious_chain_descriptions: list[str] = field(default_factory=list)
    audit_flags: list[str] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return {
            "integrity_level": self.integrity_level,
            "integrity_label": self.integrity_label,
            "away_count": self.away_count,
            "away_total_seconds": self.away_total_seconds,
            "away_max_seconds": self.away_max_seconds,
            "external_paste_count": self.external_paste_count,
            "external_paste_total_chars": self.external_paste_total_chars,
            "external_paste_max_chars": self.external_paste_max_chars,
            "prompt_copy_count": self.prompt_copy_count,
            "suspicious_chain_count": self.suspicious_chain_count,
            "suspicious_chain_descriptions": list(self.suspicious_chain_descriptions),
            "audit_flags": list(self.audit_flags),
        }


def _fmt_mmss(sec: int) -> str:
    s = max(0, int(sec))
    return f"{s // 60:02d}:{s % 60:02d}"


def format_telemetry_event_summary(meta: dict[str, Any]) -> str:
    etype = str(meta.get("event_type") or "")
    if etype == "window_away":
        sec = round(int(meta.get("duration_ms") or 0) / 1000.0, 1)
        reason = "切换标签页/最小化" if meta.get("reason") == "tab_hidden" else "切换至其他窗口/屏幕"
        return f"{reason}，离开 {sec}s"
    if etype == "external_paste":
        target = "代码编辑器" if meta.get("target") == "editor" else "文本输入框"
        chars = int(meta.get("char_count") or 0)
        lines = int(meta.get("line_count") or 1)
        return f"向{target}外部粘贴 {chars} 字符（{lines} 行）"
    if etype == "code_burst":
        chars = int(meta.get("char_count") or 0)
        lines = int(meta.get("line_count") or 1)
        return f"代码编辑器单次异常突增 {chars} 字符（{lines} 行）"
    if etype == "prompt_copy":
        chars = int(meta.get("char_count") or 0)
        return f"复制题干内容 {chars} 字符"
    return etype or "telemetry_event"


def compute_integrity_summary(
    telemetry_rows: Iterable[tuple[int, str, dict[str, Any] | None]],
    *,
    ai_assist_count: int = 0,
    ai_assist_code_count: int = 0,
) -> IntegritySummary:
    """Compute objective focus/integrity summary & composite chains.

    Each item in `telemetry_rows` is `(elapsed_seconds, phase, meta_json)`.
    """
    events: list[tuple[int, str, dict[str, Any]]] = []
    for elapsed, phase, meta in telemetry_rows:
        if not isinstance(meta, dict):
            continue
        etype = str(meta.get("event_type") or "")
        if etype not in ("window_away", "external_paste", "code_burst", "prompt_copy"):
            continue
        events.append((int(elapsed or 0), str(phase or ""), meta))

    events.sort(key=lambda item: item[0])

    away_count = 0
    away_total_ms = 0
    away_max_ms = 0
    ext_paste_count = 0
    ext_paste_total_chars = 0
    ext_paste_max_chars = 0
    prompt_copy_count = 0

    for _, _, meta in events:
        etype = str(meta.get("event_type") or "")
        if etype == "window_away":
            dur_ms = max(0, int(meta.get("duration_ms") or 0))
            if dur_ms < AWAY_MIN_MS:
                continue
            away_count += 1
            away_total_ms += dur_ms
            if dur_ms > away_max_ms:
                away_max_ms = dur_ms
        elif etype in ("external_paste", "code_burst"):
            chars = max(0, int(meta.get("char_count") or 0))
            ext_paste_count += 1
            ext_paste_total_chars += chars
            if chars > ext_paste_max_chars:
                ext_paste_max_chars = chars
        elif etype == "prompt_copy":
            prompt_copy_count += 1

    # Detect high-correlation composite chains in chronological order
    # Chain A: prompt_copy -> window_away (>=5s) -> external_paste/code_burst (>=80 chars) within 150s
    # Chain B: window_away (>=8s) -> external_paste/code_burst (>=100 chars) within 60s
    # Chain C: prompt_copy (>=120 chars) -> window_away (>=10s) within 45s
    chain_descs: list[str] = []
    has_paste_chain = False
    used_paste_indices: set[int] = set()
    used_copy_away_indices: set[int] = set()

    for idx, (el_sec, _, meta) in enumerate(events):
        etype = str(meta.get("event_type") or "")
        if etype in ("external_paste", "code_burst"):
            chars = int(meta.get("char_count") or 0)
            if chars < 80:
                continue
            # Look back for a recent window_away ending near or before this paste
            matched_away: Optional[tuple[int, int, int]] = None  # (idx, el, dur_sec)
            for j in range(idx - 1, -1, -1):
                j_el, _, j_meta = events[j]
                if el_sec - j_el > 90:
                    break
                if j_meta.get("event_type") == "window_away":
                    dur_s = int(round(int(j_meta.get("duration_ms") or 0) / 1000.0))
                    if dur_s >= 5:
                        matched_away = (j, j_el, dur_s)
                        break
            if matched_away:
                away_idx, away_el, away_dur_s = matched_away
                # Check if there was ALSO a prompt_copy before the away
                matched_copy: Optional[tuple[int, int]] = None
                for k in range(away_idx - 1, -1, -1):
                    k_el, _, k_meta = events[k]
                    if away_el - k_el > 90:
                        break
                    if k_meta.get("event_type") == "prompt_copy":
                        matched_copy = (k_el, int(k_meta.get("char_count") or 0))
                        break
                if matched_copy:
                    has_paste_chain = True
                    used_paste_indices.add(idx)
                    used_copy_away_indices.add(away_idx)
                    chain_descs.append(
                        f"[{_fmt_mmss(matched_copy[0])}] 复制题干({matched_copy[1]}字) → "
                        f"[{_fmt_mmss(away_el)}] 切屏离开({away_dur_s}s) → "
                        f"[{_fmt_mmss(el_sec)}] 外部粘贴({chars}字)"
                    )
                elif away_dur_s >= 8 and chars >= 100 and (el_sec - away_el) <= 60:
                    has_paste_chain = True
                    used_paste_indices.add(idx)
                    chain_descs.append(
                        f"[{_fmt_mmss(away_el)}] 切屏离开({away_dur_s}s) → "
                        f"[{_fmt_mmss(el_sec)}] 外部粘贴({chars}字)"
                    )

    for idx, (el_sec, _, meta) in enumerate(events):
        if idx in used_copy_away_indices:
            continue
        if meta.get("event_type") == "window_away":
            dur_s = int(round(int(meta.get("duration_ms") or 0) / 1000.0))
            if dur_s < 10:
                continue
            for k in range(idx - 1, -1, -1):
                k_el, _, k_meta = events[k]
                if el_sec - k_el > 45:
                    break
                if (
                    k_meta.get("event_type") == "prompt_copy"
                    and int(k_meta.get("char_count") or 0) >= 120
                ):
                    chain_descs.append(
                        f"[{_fmt_mmss(k_el)}] 复制题干({int(k_meta.get('char_count') or 0)}字) → "
                        f"[{_fmt_mmss(el_sec)}] 切屏离开({dur_s}s)"
                    )
                    break

    away_total_sec = int(round(away_total_ms / 1000.0))
    away_max_sec = int(round(away_max_ms / 1000.0))
    chain_count = len(chain_descs)

    # Objective composite reference tier ("Score Confidence / Independence")
    is_low = (
        has_paste_chain
        or ext_paste_max_chars >= 200
        or ext_paste_total_chars >= 300
        or ai_assist_count >= 3
        or ai_assist_code_count >= 2
        or (ai_assist_count >= 1 and (away_total_sec >= 60 or ext_paste_count >= 1))
        or (away_total_sec >= 120 and (prompt_copy_count >= 1 or ext_paste_count >= 1))
    )
    is_medium = not is_low and (
        ai_assist_count >= 1
        or ext_paste_count >= 1
        or prompt_copy_count >= 1
        or chain_count >= 1
        or away_count >= 3
        or away_total_sec >= 30
        or away_max_sec >= 20
    )

    if is_low:
        level = "low"
        label = "重度外部/AI辅助（低参考含金量）"
    elif is_medium:
        level = "medium"
        label = "存在参考/切屏干扰（中等参考）"
    else:
        level = "high"
        label = "独立专注完成（高参考含金量）"

    flags: list[str] = []
    if has_paste_chain:
        flags.append("切屏+粘贴链路")
    if ext_paste_count > 0:
        flags.append("外部粘贴")
    if away_count >= 3 or away_total_sec >= 30 or away_max_sec >= 20:
        flags.append("频繁切屏")
    elif prompt_copy_count > 0:
        flags.append("复制题干")

    return IntegritySummary(
        integrity_level=level,
        integrity_label=label,
        away_count=away_count,
        away_total_seconds=away_total_sec,
        away_max_seconds=away_max_sec,
        external_paste_count=ext_paste_count,
        external_paste_total_chars=ext_paste_total_chars,
        external_paste_max_chars=ext_paste_max_chars,
        prompt_copy_count=prompt_copy_count,
        suspicious_chain_count=chain_count,
        suspicious_chain_descriptions=chain_descs[:10],
        audit_flags=flags,
    )
