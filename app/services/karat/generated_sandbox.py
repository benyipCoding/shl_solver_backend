"""Runtime checks for structurally validated AI-generated Karat question sets."""
from __future__ import annotations

from app.schemas.karat import CodeExecutionResponse, CodingTestCaseBlueprint, KaratBlueprint
from app.services.karat.sandbox import karat_sandbox_service


def _failure_reason(
    result: CodeExecutionResponse,
    tests: list[CodingTestCaseBlueprint],
    visible_count: int,
    *,
    variant: str,
) -> str | None:
    if result.timed_out:
        return "execution timed out"
    if not tests or result.total_tests != len(tests) or len(result.cases) != len(tests):
        return f"incomplete results: expected {len(tests)} cases, received {len(result.cases)}"
    for test, case in zip(tests, result.cases, strict=True):
        if case.name != test.name:
            return f"missing or out-of-order result for {test.name}"
        if case.error:
            return f"{test.name} raised an error: {case.error.strip()[-240:]}"
        # The harness serializes a legitimate null as "null", a missing JS return as "undefined".
        if case.actual is None or case.actual.strip() in ("", "undefined"):
            return f"{test.name} returned no value"

    passed = sum(case.passed for case in result.cases)
    if passed != result.passed_tests:
        return "inconsistent passed test count"
    # The shared harness reports exit code 1 even for an ordinary wrong answer.
    if result.exit_code not in (0, 1) or (result.exit_code and passed == len(tests)):
        return f"execution exited with code {result.exit_code}"
    if result.stderr.strip():
        return f"execution wrote to stderr: {result.stderr.strip()[-240:]}"
    if variant == "debug_starter_code":
        if all(case.passed for case in result.cases[:visible_count]):
            return "must produce a wrong answer on at least one visible test without raising errors"
    elif variant == "starter_code":
        if passed == len(tests):
            return "starter already passes all tests; provide a runnable unfinished template"
    elif passed != len(tests):
        failed = next(case for case in result.cases if not case.passed)
        return f"{failed.name} expected {failed.expected!s:.120}, got {failed.actual!s:.120}"
    return None


async def verify_generated_solutions(bp: KaratBlueprint) -> list[str]:
    """Check the solution and both starters, keeping Piston requests sequential."""
    errors: list[str] = []
    for part in bp.coding_parts:
        tests = part.visible_tests + part.hidden_tests
        for language in bp.supported_languages:
            for variant, source in (
                ("reference_solution", part.reference_solution),
                ("debug_starter_code", part.debug_starter_code),
                ("starter_code", part.starter_code),
            ):
                result = await karat_sandbox_service.run_structured_tests(
                    language=language,
                    code=source[language],
                    entry_function=part.entry_function.get(language, ""),
                    test_cases=tests,
                    sql_setup_sql=part.sql_setup_sql,
                )
                reason = _failure_reason(result, tests, len(part.visible_tests), variant=variant)
                if reason:
                    errors.append(f"Part {part.part_number} ({language}) {variant}: {reason}")
    return errors
