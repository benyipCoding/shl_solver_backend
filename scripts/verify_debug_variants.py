"""Verify all Karat Debug & Modify starter-code variants inside the local Piston Docker sandbox.

Hard verification gates for every (slug, part_number, language):
1. All parts (1..3) and all supported languages have non-trivial debug_starter_code,
   bilingual debug_task_note_en/zh, and non-empty debug_bugs_rubric.
2. debug_starter_code executes cleanly in Piston without syntax/compile/runtime crash
   (i.e. valid runnable legacy code, not broken syntax).
3. debug_starter_code FAILS at least 1 visible sample test (vis_passed < vis_total)
   so candidates always observe concrete failing assertions immediately.
4. Optional --check-ref also verifies reference_solution passes 100% of visible + hidden tests.

Usage:
    python scripts/verify_debug_variants.py --pack backend
    python scripts/verify_debug_variants.py --pack frontend
    python scripts/verify_debug_variants.py --pack devops
    python scripts/verify_debug_variants.py --pack extended
    python scripts/verify_debug_variants.py --all
"""
from __future__ import annotations

import argparse
import asyncio
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from app.schemas.karat import KaratBlueprint
from app.services.karat.sandbox import karat_sandbox_service
from app.services.karat.seed_questions import (
    _merge_zh_overlay,
    get_all_seed_question_sets,
)

PACK_SPECS = {
    "backend": {"backend"},
    "frontend": {"frontend"},
    "devops": {"devops"},
    "extended": {"data", "qa", "ml_ai"},
}

CRASH_MARKERS = (
    "SyntaxError",
    "IndentationError",
    "ReferenceError",
    "Compile error",
    "Unexpected token",
    "near ",
    "no such table",
    "no such column",
)


def _has_syntax_or_crash_error(stderr: str, cases: list) -> str | None:
    if stderr:
        for m in CRASH_MARKERS:
            if m in stderr:
                return f"stderr contains {m}: {stderr[:160]}"
    for c in cases:
        err = getattr(c, "error", None) or ""
        for m in CRASH_MARKERS:
            if m in err:
                return f"case {c.name} error contains {m}: {err[:160]}"
    return None


async def verify_pack(pack_name: str, check_ref: bool = False, slugs_filter: set[str] | None = None) -> tuple[int, list[str]]:
    domains = PACK_SPECS[pack_name]
    all_sets = [s for s in get_all_seed_question_sets() if s["domain"] in domains]
    if slugs_filter:
        all_sets = [s for s in all_sets if s["slug"] in slugs_filter]

    failures: list[str] = []
    checked = 0

    for item in all_sets:
        slug = item["slug"]
        # Match the runtime, including inline debug code and language overlays.
        bp = KaratBlueprint.model_validate(_merge_zh_overlay(slug, item["blueprint"]))

        for part in bp.coding_parts:
            pnum = part.part_number
            if not part.debug_task_note_en.strip():
                failures.append(f"[{slug} P{pnum}] Missing debug_task_note_en")
            if not part.debug_task_note_zh.strip():
                failures.append(f"[{slug} P{pnum}] Missing debug_task_note_zh")
            if not part.debug_bugs_rubric:
                failures.append(f"[{slug} P{pnum}] Missing debug_bugs_rubric")

            for lang in bp.supported_languages:
                if lang not in part.starter_code:
                    failures.append(f"[{slug} P{pnum} {lang}] Missing starter_code")
                    continue
                code = (part.debug_starter_code.get(lang) or "").strip()
                ref = (part.reference_solution.get(lang) or "").strip()
                entry_fn = part.entry_function.get(lang, "")

                if len(code) < 35:
                    failures.append(f"[{slug} P{pnum} {lang}] debug_starter_code missing or too short")
                    continue
                if code == ref:
                    failures.append(f"[{slug} P{pnum} {lang}] debug_starter_code identical to reference_solution")
                    continue

                vis_res = await karat_sandbox_service.run_structured_tests(
                    language=lang,
                    code=code,
                    entry_function=entry_fn,
                    test_cases=part.visible_tests,
                    sql_setup_sql=part.sql_setup_sql,
                )
                checked += 1

                if vis_res.timed_out:
                    failures.append(f"[{slug} P{pnum} {lang}] debug_starter_code TIMED OUT")
                    continue
                crash = _has_syntax_or_crash_error(vis_res.stderr, vis_res.cases)
                if crash:
                    failures.append(f"[{slug} P{pnum} {lang}] crash/syntax error -> {crash}")
                    continue
                if any(c.error for c in vis_res.cases):
                    failures.append(f"[{slug} P{pnum} {lang}] debug code raised a runtime error")
                    continue
                if not vis_res.total_tests or vis_res.total_tests != len(part.visible_tests):
                    failures.append(f"[{slug} P{pnum} {lang}] incomplete visible test run (stderr={vis_res.stderr[:120]})")
                    continue
                if vis_res.passed_tests >= vis_res.total_tests:
                    failures.append(
                        f"[{slug} P{pnum} {lang}] debug_starter_code PASSED ALL visible tests "
                        f"({vis_res.passed_tests}/{vis_res.total_tests}) — bug did not trigger!"
                    )
                    continue

                if check_ref:
                    all_tests = list(part.visible_tests) + list(part.hidden_tests)
                    ref_res = await karat_sandbox_service.run_structured_tests(
                        language=lang,
                        code=ref,
                        entry_function=entry_fn,
                        test_cases=all_tests,
                        sql_setup_sql=part.sql_setup_sql,
                    )
                    if ref_res.timed_out or ref_res.passed_tests != len(all_tests):
                        failures.append(
                            f"[{slug} P{pnum} {lang}] reference_solution FAILED {ref_res.passed_tests}/{ref_res.total_tests}"
                        )

                print(
                    f"  OK {slug} P{pnum} ({lang}): debug fails {vis_res.total_tests - vis_res.passed_tests}/{vis_res.total_tests} visible tests "
                    f"(passed {vis_res.passed_tests}/{vis_res.total_tests})"
                )

    return checked, failures


async def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--pack", choices=list(PACK_SPECS.keys()))
    parser.add_argument("--all", action="store_true")
    parser.add_argument("--check-ref", action="store_true")
    parser.add_argument("--slug", action="append", default=[])
    args = parser.parse_args()

    packs = list(PACK_SPECS.keys()) if args.all else ([args.pack] if args.pack else [])
    if not packs:
        print("Specify --pack <backend|frontend|devops|extended> or --all")
        return 2

    slugs_filter = set(args.slug) if args.slug else None
    total_checked = 0
    all_failures: list[str] = []
    for p in packs:
        print(f"=== Verifying debug pack: {p} ===")
        checked, fails = await verify_pack(p, check_ref=args.check_ref, slugs_filter=slugs_filter)
        total_checked += checked
        all_failures.extend(fails)

    print(f"\nChecked {total_checked} (part, language) debug variants. Failures: {len(all_failures)}")
    for f in all_failures:
        print("  FAIL:", f)
    return 0 if not all_failures else 1


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))
