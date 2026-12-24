"""Exercise the generated-set gate with the real result parser and no Piston calls."""
from __future__ import annotations

import json
import unittest
from unittest.mock import patch

from app.schemas.karat import KaratBlueprint
from app.services.karat.generated_sandbox import verify_generated_solutions
from app.services.karat.sandbox import HARNESS_SENTINEL, SandboxUnavailableError, karat_sandbox_service


def _blueprint(languages=("python",), parts=1):
    return KaratBlueprint.model_validate({
        "title": "Totals",
        "domain": "backend",
        "level": "mid",
        "supported_languages": languages,
        "coding_parts": [
            {
                "part_number": n,
                "title": f"Totals {n}",
                "prompt_markdown_en": "Sum the values",
                "entry_function": {lang: "total" for lang in languages if lang != "sql"},
                "reference_solution": {lang: f"solution-{n}-{lang}" for lang in languages},
                "debug_starter_code": {lang: f"buggy-{n}-{lang}" for lang in languages},
                "starter_code": {lang: f"starter-{n}-{lang}" for lang in languages},
                "visible_tests": [{"name": "sample", "expected": 1}, {"name": "empty", "expected": 0}],
                "hidden_tests": [{"name": "negative", "expected": -1}],
                "sql_setup_sql": "CREATE TABLE totals(v INTEGER);" if "sql" in languages else "",
            }
            for n in range(1, parts + 1)
        ],
    })


def _response(tests, *, wrong=(), compiled=False):
    rows = []
    for test in tests:
        actual = 99 if test.name in wrong else test.expected
        rows.append({"actual": actual} if compiled else {
            "name": test.name, "passed": actual == test.expected,
            "expected": json.dumps(test.expected), "actual": json.dumps(actual),
        })
    raw = {"run": {"code": 0, "stdout": HARNESS_SENTINEL + json.dumps(rows)}}
    return karat_sandbox_service._parse_harness_execution(raw, tests, 1, grade_actuals=compiled)


class GeneratedSandboxTests(unittest.IsolatedAsyncioTestCase):
    def test_process_failure_after_emitting_results_is_not_an_ordinary_wrong_answer(self):
        tests = _blueprint().coding_parts[0].visible_tests
        cases = [{"name": tc.name, "passed": False, "actual": "0"} for tc in tests]
        stdout = HARNESS_SENTINEL + json.dumps(cases)
        for failure in ({"code": 1}, {"code": None, "signal": "SIGABRT"}):
            result = karat_sandbox_service._parse_harness_execution(
                {"run": {"stdout": stdout, **failure}}, tests, 1,
            )
            self.assertTrue(all(case.error for case in result.cases))

    async def test_all_parts_and_languages_share_complete_test_suite(self):
        for languages in (("python", "javascript"), ("typescript",), ("java",), ("go",), ("sql",)):
            with self.subTest(languages=languages):
                bp = _blueprint(languages, parts=3)

                async def run(*, language, code, entry_function, test_cases, sql_setup_sql):
                    self.assertEqual(entry_function, "" if language == "sql" else "total")
                    self.assertEqual(sql_setup_sql, bp.coding_parts[0].sql_setup_sql)
                    self.assertEqual([t.name for t in test_cases], ["sample", "empty", "negative"])
                    wrong = {"solution": (), "buggy": ("sample",), "starter": ("negative",)}
                    return _response(
                        test_cases, wrong=wrong[code.split("-")[0]], compiled=language in ("java", "go")
                    )

                with patch.object(karat_sandbox_service, "run_structured_tests", side_effect=run) as execute:
                    self.assertEqual(await verify_generated_solutions(bp), [])
                    self.assertCountEqual(
                        [call.kwargs["code"] for call in execute.await_args_list],
                        [
                            f"{kind}-{n}-{lang}"
                            for n in (1, 2, 3) for lang in languages
                            for kind in ("solution", "buggy", "starter")
                        ],
                    )

    async def test_reference_must_pass_hidden_and_debug_must_fail_visible(self):
        bp = _blueprint()
        part = bp.coding_parts[0]
        tests = part.visible_tests + part.hidden_tests
        hidden_failure = _response(tests, wrong=("negative",))
        for debug in (_response(tests), hidden_failure):
            with patch.object(
                karat_sandbox_service, "run_structured_tests", side_effect=[hidden_failure, debug, hidden_failure]
            ):
                errors = await verify_generated_solutions(bp)
                self.assertEqual(len(errors), 2)
                self.assertIn("reference_solution: negative", errors[0])
                self.assertIn("debug_starter_code", errors[1])
                self.assertIn("visible test", errors[1])

    async def test_starter_can_return_null_but_must_not_solve_the_problem(self):
        bp = _blueprint()
        part = bp.coding_parts[0]
        tests = part.visible_tests + part.hidden_tests
        solution = _response(tests)
        debug = _response(tests, wrong=("empty",))
        stub = _response(tests, wrong=[tc.name for tc in tests])
        for case in stub.cases:
            case.actual = "null"  # Python pass
        with patch.object(karat_sandbox_service, "run_structured_tests", side_effect=[
            solution, debug, stub, solution, debug, solution,
        ]):
            self.assertEqual(await verify_generated_solutions(bp), [])
            errors = await verify_generated_solutions(bp)
            self.assertEqual(len(errors), 1)
            self.assertIn("starter_code: starter already passes all tests", errors[0])

    async def test_bad_execution_is_rejected_for_both_starters(self):
        bp = _blueprint()
        part = bp.coding_parts[0]
        tests = part.visible_tests + part.hidden_tests
        debug = _response(tests, wrong=("empty",))
        self.assertEqual(debug.exit_code, 1)
        crashed = karat_sandbox_service._parse_harness_execution(
            {"run": {"code": 1, "stderr": "RuntimeError"}}, tests, 1
        )
        variants = {
            "crash": crashed,
            "timeout": debug.model_copy(update={"timed_out": True}),
            "zero cases": _response([]),
            "partial": _response(tests[:-1], wrong=("empty",)),
            "out of order": _response(tests[::-1], wrong=("empty",)),
            "inconsistent": debug.model_copy(update={"passed_tests": 3}),
            "exit": debug.model_copy(update={"exit_code": 137}),
            "stderr": debug.model_copy(update={"stderr": "Execution failed"}),
        }
        for label, case, field, value in (
            ("syntax", 0, "error", "SyntaxError"),
            ("hidden exception", 2, "error", "TypeError"),
            ("no output", 1, "actual", None),
            ("undefined", 1, "actual", "undefined"),
        ):
            variants[label] = debug.model_copy(deep=True)
            setattr(variants[label].cases[case], field, value)
        for label, invalid in variants.items():
            with self.subTest(label=label), patch.object(
                karat_sandbox_service, "run_structured_tests", side_effect=[_response(tests), invalid, invalid]
            ):
                errors = await verify_generated_solutions(bp)
                self.assertEqual(len(errors), 2)
                self.assertIn("Part 1 (python) debug_starter_code", errors[0])
                self.assertIn("Part 1 (python) starter_code", errors[1])

    async def test_sandbox_unavailable_propagates(self):
        with patch.object(
            karat_sandbox_service, "run_structured_tests", side_effect=SandboxUnavailableError("offline")
        ), self.assertRaises(SandboxUnavailableError):
            await verify_generated_solutions(_blueprint())
