"""Stricter publication rules for new AI sets, separate from historical blueprint parsing."""
from __future__ import annotations

import json
import re

from app.core.karat_models import KARAT_LANGUAGES_BY_DOMAIN
from app.schemas.karat import CodingPartBlueprint, GenerateQuestionSetPayload, KaratBlueprint
from app.services.karat.session_planner import normalize_topic


def _filled(items: list[str]) -> bool:
    return bool(items) and all(item.strip() for item in items)


def _bilingual(english: str, chinese: str) -> bool:
    """Detect empty or untranslated prose without imposing a language on code or identifiers."""
    return bool(
        english.strip() != chinese.strip()
        and re.search(r"[a-zA-Z]", english)
        and re.search(r"[\u4e00-\u9fff]", chinese)
    )


def _test_errors(part: CodingPartBlueprint, language: str) -> list[str]:
    """Compare effective inputs, so a renamed public example cannot double as a hidden test."""
    errors: list[str] = []
    names: set[str] = set()
    inputs: set[tuple[str, str]] = set()
    for test in [*part.visible_tests, *part.hidden_tests]:
        name = test.name.strip()
        if not name or name in names:
            errors.append("give every visible and hidden test a distinct nonblank name")
        names.add(name)
        if "expected" not in test.model_fields_set:
            errors.append(f"{name}: missing explicit expected result")
        if language == "sql":
            if test.mode != "sql" or not isinstance(test.expected, list) or not all(
                isinstance(row, list) for row in test.expected
            ):
                errors.append(f"{name}: SQL tests need mode=sql and a list of result rows")
            data = (test.sql_setup_sql or part.sql_setup_sql).strip()
            if not data:
                errors.append(f"{name}: missing SQL fixture")
        elif test.mode == "function":
            data = json.dumps(test.args, sort_keys=True)
        elif test.mode == "script" and language in ("python", "javascript", "typescript"):
            data = test.script_by_language.get(language, "").strip()
            if not data:
                errors.append(f"{name}: missing test script for {language}")
        else:
            errors.append(f"{name}: unsupported {test.mode} test for {language}")
            continue
        key = (test.mode, data)
        if key in inputs:
            errors.append(f"{name}: duplicate test input, provide independent cases")
        inputs.add(key)
    return errors


def _language_errors(part: CodingPartBlueprint, language: str) -> list[str]:
    errors: list[str] = []
    starter = part.starter_code.get(language, "").strip()
    debug = part.debug_starter_code.get(language, "").strip()
    reference = part.reference_solution.get(language, "").strip()
    if not starter or not debug or not reference or len({starter, debug, reference}) != 3:
        errors.append("provide distinct nonblank starter_code, debug_starter_code and reference_solution")
    if language == "sql":
        if not part.sql_setup_sql.strip():
            errors.append("provide a default sql_setup_sql for Run Code")
    else:
        entry = part.entry_function.get(language, "")
        if not re.fullmatch(r"[a-zA-Z_]\w*", entry, flags=re.ASCII):
            errors.append("provide a valid entry_function identifier")
        elif not re.search(rf"\b{re.escape(entry)}\b", starter):
            errors.append(f"starter_code must include entry_function {entry}")
    return errors + _test_errors(part, language)


def validate_generated_blueprint(
    bp: KaratBlueprint, payload: GenerateQuestionSetPayload | None = None,
) -> list[str]:
    """Return actionable errors for the repair prompt before running any generated code."""
    errors: list[str] = []
    languages = set(bp.supported_languages)
    allowed = KARAT_LANGUAGES_BY_DOMAIN[bp.domain]
    if (
        "supported_languages" not in bp.model_fields_set or not languages
        or len(languages) != len(bp.supported_languages) or not languages.issubset(allowed)
    ):
        errors.append(f"supported_languages must explicitly list unique languages allowed for {bp.domain}")
    if payload:
        if (bp.domain, bp.level) != (payload.domain, payload.level):
            errors.append(f"use the requested domain={payload.domain} and level={payload.level}")
        if languages != set(payload.generation_languages):
            errors.append(f"supported_languages must match {payload.generation_languages}")

    if not _filled([bp.title, bp.title_zh]) or not _bilingual(bp.summary_en, bp.summary_zh) or len(bp.title) > 255:
        errors.append("provide bilingual title (English <= 255 characters) and summary")
    questions = bp.discussion_questions
    if len(questions) < 3:
        errors.append("provide at least 3 technical discussion_questions")
    for field in ("id", "topic", "topic_zh", "prompt_en", "prompt_zh"):
        values = [normalize_topic(getattr(q, field)) for q in questions]
        if not all(values) or len(set(values)) != len(values):
            errors.append(f"discussion_questions must have distinct, nonblank {field} values")
    for index, q in enumerate(questions, 1):
        if not _bilingual(q.prompt_en, q.prompt_zh):
            errors.append(f"discussion {index}: include the prompt in English and Chinese")
        if not _filled(q.key_points) or not _filled(q.follow_ups):
            errors.append(f"discussion {index}: include key_points and follow_ups")

    if [p.part_number for p in bp.coding_parts] != [1, 2, 3]:
        errors.append("provide exactly 3 coding_parts numbered 1, 2, 3 in order")
        return errors
    for field in ("prompt_markdown_en", "prompt_markdown_zh"):
        if len({getattr(p, field).strip() for p in bp.coding_parts}) != 3:
            errors.append(f"each Part must have a distinct {field}")
    for part in bp.coding_parts:
        prefix = f"Part {part.part_number}"
        if (
            not _filled([part.title, part.title_zh])
            or not _bilingual(part.prompt_markdown_en, part.prompt_markdown_zh)
            or not _bilingual(part.debug_task_note_en, part.debug_task_note_zh)
        ):
            errors.append(f"{prefix}: include bilingual title, prompt_markdown and debug_task_note")
        if not _filled(part.debug_bugs_rubric):
            errors.append(f"{prefix}: missing debug_bugs_rubric")
        if (
            len(part.hint_ladder) != 3 or len(part.hint_ladder_zh) != 3
            or not _filled(part.hint_ladder) or not _filled(part.hint_ladder_zh)
        ):
            errors.append(f"{prefix}: provide 3 hints each in English and Chinese")
        if len(part.visible_tests) < 2 or len(part.hidden_tests) < 2:
            errors.append(f"{prefix}: provide at least 2 visible_tests and 2 hidden_tests")
        for field in ("starter_code", "debug_starter_code", "reference_solution", "entry_function"):
            if set(getattr(part, field)) - languages:
                errors.append(f"{prefix}: remove undeclared languages from {field}")
        for language in bp.supported_languages:
            errors.extend(f"{prefix} ({language}): {error}" for error in _language_errors(part, language))
    return errors
