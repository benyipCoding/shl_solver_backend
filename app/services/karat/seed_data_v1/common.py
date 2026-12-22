"""Build JSON-compatible Karat blueprints without database or application dependencies."""

from __future__ import annotations

from textwrap import dedent


def discussion(topic, topic_zh, prompt, prompt_zh, points, follow_up):
    return {
        "topic": topic,
        "topic_zh": topic_zh,
        "prompt_en": prompt,
        "prompt_zh": prompt_zh,
        "key_points": points,
        "follow_ups": [follow_up],
    }


def question_set(slug, level, title, title_zh, summary, summary_zh, discussions, parts):
    metadata = {"title": title, "domain": "data", "level": level, "template_type": "standard_60"}
    (language,) = parts[0]["starter_code"]
    for n, part in enumerate(parts, 1):
        part["part_number"] = n
        part["title"] = f"Part {n}: {part['title']}"
        part["title_zh"] = f"Part {n}：{part['title_zh']}"
    return {
        "slug": f"data-{slug}-{language}-{level}",
        **metadata,
        "blueprint": {
            **metadata,
            "title_zh": title_zh,
            "summary_en": summary,
            "summary_zh": summary_zh,
            "supported_languages": [language],
            "discussion_questions": [dict(q, id=f"dq_{n}") for n, q in enumerate(discussions, 1)],
            "coding_parts": parts,
        },
    }


def _part(
    language,
    entry,
    starter,
    tests,
    *,
    title,
    zh,
    prompt,
    prompt_zh,
    reference,
    defects,
    term,
    hints,
    complexity,
    sql_setup="",
):
    solution = dedent(reference).strip() + "\n"
    # Each small change creates a runnable debugging exercise. Fail fast if the
    # reference has drifted so the same defect can no longer be applied exactly once.
    debug = solution
    for correct, faulty, _ in defects:
        if debug.count(correct) != 1:
            raise ValueError(f"Ambiguous edit in {title}: {correct!r}")
        debug = debug.replace(correct, faulty)
    return {
        "title": title,
        "title_zh": zh,
        "prompt_markdown_en": prompt,
        "prompt_markdown_zh": prompt_zh,
        "glossary_en": {term[0]: term[1]},
        "glossary_zh": {term[2]: term[3]},
        "reading_traps": [rule for _, _, rule in defects],
        "entry_function": {language: entry},
        "starter_code": {language: starter},
        "debug_starter_code": {language: debug},
        "debug_task_note_en": (
            f"The existing implementation of “{title}” fails a data check. "
            "Run the samples, trace the first mismatch to its source rows, explain the cause and fix it."
        ),
        "debug_task_note_zh": (
            f"现有的“{zh}”实现未通过数据校验。请运行样例，找出导致第一处偏差的原始记录，说明原因并修复代码。"
        ),
        "debug_bugs_rubric": [f"{rule} Expected logic: {correct!r}." for correct, _, rule in defects],
        "reference_solution": {language: solution},
        "sql_setup_sql": sql_setup,
        "visible_tests": tests[:2],
        "hidden_tests": tests[2:],
        "expected_complexity": {"time": complexity[0], "space": complexity[1]},
        "hint_ladder": [en for en, _ in hints],
        "hint_ladder_zh": [cn for _, cn in hints],
    }


def sql_part(schema, fixtures, *, preview, expected, prompt, prompt_zh, **kwargs):
    """Use the first public fixture for Run Code. Each test gets its own database."""
    schema = dedent(schema).strip()
    tests = [
        {"name": name, "mode": "sql", "sql_setup_sql": schema + "\n" + dedent(data).strip(), "expected": rows}
        for (name, data), rows in zip(fixtures, expected, strict=True)
    ]
    ddl = f"```sql\n{schema}\n```"
    return _part(
        "sql",
        "query",
        f"-- Preview the input. Replace this with your query.\nSELECT * FROM {preview} LIMIT 10;\n",
        tests,
        sql_setup=tests[0]["sql_setup_sql"],
        prompt=f"### SQLite\n{ddl}\n\n{prompt}",
        prompt_zh=f"### SQLite\n{ddl}\n\n{prompt_zh}",
        **kwargs,
    )


def python_part(*, tests, reference, prompt, prompt_zh, **kwargs):
    signature = next(line for line in dedent(reference).splitlines() if line.startswith("def "))
    entry = signature.split("(")[0].split()[1]
    cases = [{"name": name, "args": args, "expected": expected} for name, args, expected in tests]
    sample = ", ".join(repr(arg) for arg in cases[0]["args"])
    starter = f'{signature}\n    pass\n\n\nif __name__ == "__main__":\n    print({entry}({sample}))\n'
    header = f"```python\n{signature}\n```\n\n"
    return _part(
        "python",
        entry,
        starter,
        cases,
        reference=reference,
        prompt=header + prompt,
        prompt_zh=header + prompt_zh,
        **kwargs,
    )
