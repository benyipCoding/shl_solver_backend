"""Code execution and structured test harness via Dockerized Piston sandbox."""
from __future__ import annotations

import json
import re
import time
from typing import Any

import httpx

from app.clients.piston import piston_execute, piston_list_runtimes
from app.schemas.karat import (
    CodeExecutionResponse,
    CodingTestCaseBlueprint,
    TestCaseResultItem,
)
from app.services.karat.compiled_harness import go_test_files, grade_results, java_test_files

HARNESS_SENTINEL = "__KARAT_HARNESS_RESULT__:"

LANGUAGE_MAP: dict[str, dict[str, Any]] = {
    "python": {"piston_names": ("python", "python3"), "filename": "solution.py"},
    "javascript": {"piston_names": ("javascript", "node", "js"), "filename": "solution.js"},
    "typescript": {"piston_names": ("typescript", "ts"), "filename": "solution.ts"},
    "java": {"piston_names": ("java",), "filename": "Main.java"},
    "go": {"piston_names": ("go", "golang"), "filename": "main.go"},
    # SQL runs inside the Python 3 stdlib sqlite3 engine inside the isolated sandbox container
    "sql": {"piston_names": ("python", "python3"), "filename": "query.py"},
}


class SandboxUnavailableError(RuntimeError):
    """Raised when the Docker Piston sandbox cannot be reached or lacks the requested runtime."""


class KaratSandboxService:
    def __init__(self) -> None:
        self._runtime_cache: dict[str, tuple[str, str]] = {}
        self._cache_expires_at: float = 0.0

    def invalidate_cache(self) -> None:
        self._runtime_cache = {}
        self._cache_expires_at = 0.0

    async def resolve_runtime(self, language: str, *, refresh: bool = False) -> tuple[str, str]:
        lang_key = language.lower().strip()
        if lang_key not in LANGUAGE_MAP:
            raise ValueError(f"Unsupported language: {language}")

        now = time.monotonic()
        if not refresh and now < self._cache_expires_at and lang_key in self._runtime_cache:
            return self._runtime_cache[lang_key]

        try:
            runtimes = await piston_list_runtimes()
        except (httpx.HTTPError, OSError) as exc:
            raise SandboxUnavailableError(
                f"Piston code sandbox is unavailable: {exc}"
            ) from exc

        resolved: dict[str, tuple[str, str]] = {}
        for key, spec in LANGUAGE_MAP.items():
            accepted = set(spec["piston_names"])
            matches = [
                rt
                for rt in runtimes
                if rt.get("language") in accepted
                or any(alias in accepted for alias in (rt.get("aliases") or []))
            ]
            if matches:
                # Pick highest numeric semver version
                matches.sort(
                    key=lambda r: tuple(int(n) for n in re.findall(r"\d+", str(r.get("version", "")))) or (0,),
                    reverse=True,
                )
                resolved[key] = (str(matches[0]["language"]), str(matches[0]["version"]))

        self._runtime_cache = resolved
        self._cache_expires_at = now + 300.0

        if lang_key not in resolved:
            raise SandboxUnavailableError(
                f"Runtime '{lang_key}' is not installed in Piston sandbox. "
                f"Run scripts/init_piston_runtimes.py to install it."
            )
        return resolved[lang_key]

    async def check_health(self) -> dict[str, Any]:
        try:
            runtimes = await piston_list_runtimes()
            installed = [
                f"{rt.get('language')}@{rt.get('version')}" for rt in runtimes
            ]
            return {"ok": True, "installed_runtimes": installed}
        except Exception as exc:
            return {"ok": False, "error": str(exc), "installed_runtimes": []}

    async def run_free_code(
        self, language: str, code: str, *, sql_setup_sql: str = ""
    ) -> CodeExecutionResponse:
        lang_key = language.lower().strip()
        piston_lang, version = await self.resolve_runtime(lang_key)
        if lang_key == "sql":
            script = self._build_sql_free_runner(code, sql_setup_sql)
            files = [{"name": "query.py", "content": script}]
        else:
            filename = LANGUAGE_MAP[lang_key]["filename"]
            files = [{"name": filename, "content": code}]

        t0 = time.perf_counter()
        try:
            raw = await piston_execute(
                language=piston_lang,
                version=version,
                files=files,
            )
        except (httpx.HTTPError, OSError) as exc:
            raise SandboxUnavailableError(
                f"Piston execution request failed: {exc}"
            ) from exc
        elapsed_ms = int((time.perf_counter() - t0) * 1000)
        return self._parse_free_execution(raw, elapsed_ms)

    async def run_structured_tests(
        self,
        *,
        language: str,
        code: str,
        entry_function: str,
        test_cases: list[CodingTestCaseBlueprint],
        sql_setup_sql: str = "",
    ) -> CodeExecutionResponse:
        if not test_cases:
            return await self.run_free_code(language, code, sql_setup_sql=sql_setup_sql)

        lang_key = language.lower().strip()
        piston_lang, version = await self.resolve_runtime(lang_key)

        if lang_key == "sql":
            harness_code = self._build_sql_harness(code, sql_setup_sql, test_cases)
            files = [{"name": "sql_runner.py", "content": harness_code}]
        elif lang_key == "python":
            harness_code = self._build_python_harness(code, entry_function, test_cases)
            files = [{"name": "runner.py", "content": harness_code}]
        elif lang_key in ("javascript", "typescript"):
            harness_code = self._build_js_ts_harness(
                code, entry_function, test_cases, is_ts=(lang_key == "typescript")
            )
            ext = "ts" if lang_key == "typescript" else "js"
            files = [{"name": f"runner.{ext}", "content": harness_code}]
        elif lang_key in ("java", "go"):
            if not re.fullmatch(r"[a-zA-Z_]\w*", entry_function) or any(
                tc.mode != "function" for tc in test_cases
            ):
                raise ValueError(f"Invalid {lang_key} function test configuration")
            build_files = java_test_files if lang_key == "java" else go_test_files
            files = build_files(code, entry_function, test_cases, HARNESS_SENTINEL)
        else:
            raise ValueError(f"Unsupported test language: {lang_key}")

        t0 = time.perf_counter()
        try:
            raw = await piston_execute(
                language=piston_lang,
                version=version,
                files=files,
                run_timeout=5000,
            )
        except (httpx.HTTPError, OSError) as exc:
            raise SandboxUnavailableError(
                f"Piston test harness execution failed: {exc}"
            ) from exc
        elapsed_ms = int((time.perf_counter() - t0) * 1000)
        return self._parse_harness_execution(
            raw, test_cases, elapsed_ms, grade_actuals=lang_key in ("java", "go")
        )

    @staticmethod
    def _parse_free_execution(
        raw: dict[str, Any], elapsed_ms: int
    ) -> CodeExecutionResponse:
        compile_info = raw.get("compile") or {}
        run_info = raw.get("run") or {}
        compile_stderr = compile_info.get("stderr") or ""
        compile_code = compile_info.get("code") or 0

        if compile_code != 0 and compile_stderr:
            return CodeExecutionResponse(
                stdout=compile_info.get("stdout") or "",
                stderr=compile_stderr,
                exit_code=int(compile_code),
                runtime_ms=elapsed_ms,
                timed_out=False,
            )

        signal = run_info.get("signal")
        timed_out = signal in ("SIGKILL", "SIGTERM") or "timeout" in str(
            run_info.get("message") or ""
        ).lower()
        return CodeExecutionResponse(
            stdout=run_info.get("stdout") or "",
            stderr=run_info.get("stderr") or "",
            exit_code=int(run_info.get("code") or 0),
            runtime_ms=elapsed_ms,
            timed_out=timed_out,
        )

    @staticmethod
    def _parse_harness_execution(
        raw: dict[str, Any],
        test_cases: list[CodingTestCaseBlueprint],
        elapsed_ms: int,
        *,
        grade_actuals: bool = False,
    ) -> CodeExecutionResponse:
        base = KaratSandboxService._parse_free_execution(raw, elapsed_ms)
        stdout = base.stdout
        sentinel_idx = stdout.rfind(HARNESS_SENTINEL)
        if sentinel_idx == -1 or base.exit_code != 0 or (raw.get("run") or {}).get("signal") or base.timed_out:
            # Late process failures invalidate even apparently complete test output.
            error_detail = (base.stderr or base.stdout or "Execution crashed before tests finished").strip()
            failed_cases = [
                TestCaseResultItem(
                    name=tc.name,
                    passed=False,
                    error=error_detail[:500],
                )
                for tc in test_cases
            ]
            return CodeExecutionResponse(
                stdout=stdout,
                stderr=base.stderr or error_detail,
                exit_code=base.exit_code or 1,
                runtime_ms=elapsed_ms,
                timed_out=base.timed_out,
                passed_tests=0,
                total_tests=len(test_cases),
                cases=failed_cases,
            )

        user_stdout = stdout[:sentinel_idx].rstrip("\n")
        payload_str = stdout[sentinel_idx + len(HARNESS_SENTINEL) :].strip()
        try:
            parsed = json.loads(payload_str)
            cases = grade_results(test_cases, parsed) if grade_actuals else [
                TestCaseResultItem(**item) for item in parsed
            ]
        except Exception as exc:
            return CodeExecutionResponse(
                stdout=user_stdout,
                stderr=f"{base.stderr}\nHarness parse error: {exc}".strip(),
                exit_code=1,
                runtime_ms=elapsed_ms,
                passed_tests=0,
                total_tests=len(test_cases),
                cases=[
                    TestCaseResultItem(name=tc.name, passed=False, error=str(exc))
                    for tc in test_cases
                ],
            )

        passed_count = sum(1 for c in cases if c.passed)
        return CodeExecutionResponse(
            stdout=user_stdout,
            stderr=base.stderr,
            exit_code=0 if passed_count == len(cases) else 1,
            runtime_ms=elapsed_ms,
            timed_out=base.timed_out,
            passed_tests=passed_count,
            total_tests=len(cases),
            cases=cases,
        )

    @staticmethod
    def _build_sql_free_runner(candidate_sql: str, setup_sql: str) -> str:
        return f"""import sqlite3
import sys

SETUP_SQL = {json.dumps(setup_sql)}
CANDIDATE_SQL = {json.dumps(candidate_sql)}

conn = sqlite3.connect(":memory:")
try:
    if SETUP_SQL.strip():
        conn.executescript(SETUP_SQL)
    cur = conn.cursor()
    # Support trailing semicolons cleanly; execute final SELECT statement
    stmts = [s.strip() for s in CANDIDATE_SQL.split(";") if s.strip()]
    if not stmts:
        print("(Empty SQL query)")
        sys.exit(0)
    for stmt in stmts[:-1]:
        cur.execute(stmt)
    cur.execute(stmts[-1])
    rows = cur.fetchall()
    cols = [d[0] for d in (cur.description or [])]
    if not cols:
        print(f"Query executed successfully. Rows affected: {{cur.rowcount}}")
    else:
        widths = [max(len(str(c)), max((len(str(r[i])) for r in rows), default=0)) for i, c in enumerate(cols)]
        header = " | ".join(str(c).ljust(widths[i]) for i, c in enumerate(cols))
        sep = "-+-".join("-" * w for w in widths)
        print(header)
        print(sep)
        for r in rows[:100]:
            print(" | ".join(str(r[i]).ljust(widths[i]) for i in range(len(cols))))
        print(f"\\n({{len(rows)}} row(s) returned)")
except Exception as exc:
    print(f"SQL Error: {{exc}}", file=sys.stderr)
    sys.exit(1)
finally:
    conn.close()
"""

    @staticmethod
    def _build_sql_harness(
        candidate_sql: str,
        default_setup_sql: str,
        test_cases: list[CodingTestCaseBlueprint],
    ) -> str:
        serialized_cases = json.dumps(
            [
                {
                    "name": tc.name,
                    "setup_sql": tc.sql_setup_sql or default_setup_sql,
                    "expected": tc.expected,
                    "unordered": tc.unordered,
                }
                for tc in test_cases
            ]
        )
        return f"""import json
import sqlite3
import time

CANDIDATE_SQL = {json.dumps(candidate_sql)}
CASES = json.loads({json.dumps(serialized_cases)})
SENTINEL = {json.dumps(HARNESS_SENTINEL)}

def _norm(val):
    if isinstance(val, float):
        return round(val, 4)
    if isinstance(val, (tuple, list)):
        return [_norm(v) for v in val]
    return val

def _compare(actual, expected, unordered):
    a = _norm(actual)
    e = _norm(expected)
    if unordered and isinstance(a, list) and isinstance(e, list):
        return sorted(a, key=lambda x: json.dumps(x)) == sorted(e, key=lambda x: json.dumps(x))
    return a == e

results = []
for tc in CASES:
    t0 = time.perf_counter()
    conn = sqlite3.connect(":memory:")
    try:
        if tc["setup_sql"].strip():
            conn.executescript(tc["setup_sql"])
        cur = conn.cursor()
        stmts = [s.strip() for s in CANDIDATE_SQL.split(";") if s.strip()]
        if not stmts:
            raise ValueError("Empty SQL query")
        for s in stmts[:-1]:
            cur.execute(s)
        cur.execute(stmts[-1])
        actual = [list(r) for r in cur.fetchall()]
        passed = _compare(actual, tc["expected"], tc["unordered"])
        ms = int((time.perf_counter() - t0) * 1000)
        results.append({{
            "name": tc["name"],
            "passed": bool(passed),
            "expected": json.dumps(tc["expected"], ensure_ascii=False)[:300],
            "actual": json.dumps(_norm(actual), ensure_ascii=False)[:300],
            "error": None,
            "runtime_ms": ms,
        }})
    except Exception as exc:
        ms = int((time.perf_counter() - t0) * 1000)
        results.append({{
            "name": tc["name"],
            "passed": False,
            "expected": json.dumps(tc["expected"], ensure_ascii=False)[:300],
            "actual": None,
            "error": f"SQL Error: {{exc}}"[:600],
            "runtime_ms": ms,
        }})
    finally:
        conn.close()

print(SENTINEL + json.dumps(results))
"""

    @staticmethod
    def _build_python_harness(
        candidate_code: str,
        entry_function: str,
        test_cases: list[CodingTestCaseBlueprint],
    ) -> str:
        serialized_cases = json.dumps(
            [
                {
                    "name": tc.name,
                    "mode": tc.mode,
                    "args": tc.args,
                    "expected": tc.expected,
                    "unordered": tc.unordered,
                    "script": tc.script_by_language.get("python", ""),
                }
                for tc in test_cases
            ]
        )
        # Execute candidate code in an isolated namespace with __name__ = "solution"
        # so any `if __name__ == "__main__":` debug block does not interfere with tests.
        return f"""import copy
import json
import time
import traceback

__CANDIDATE_SOURCE__ = {json.dumps(candidate_code)}
__ENTRY_FN__ = {json.dumps(entry_function)}
__CASES__ = json.loads({json.dumps(serialized_cases)})
__SENTINEL__ = {json.dumps(HARNESS_SENTINEL)}

def __normalize(val):
    if isinstance(val, tuple):
        return [__normalize(v) for v in val]
    if isinstance(val, list):
        return [__normalize(v) for v in val]
    if isinstance(val, dict):
        return {{str(k): __normalize(v) for k, v in val.items()}}
    return val

def __compare(actual, expected, unordered):
    a = __normalize(actual)
    e = __normalize(expected)
    if unordered and isinstance(a, list) and isinstance(e, list):
        try:
            return sorted(a, key=lambda x: json.dumps(x, sort_keys=True)) == sorted(e, key=lambda x: json.dumps(x, sort_keys=True))
        except Exception:
            return a == e
    return a == e

__ns = {{"__name__": "solution"}}
__results = []
try:
    exec(compile(__CANDIDATE_SOURCE__, "solution.py", "exec"), __ns)
except Exception:
    __err = traceback.format_exc(limit=4)
    for __tc in __CASES__:
        __results.append({{"name": __tc["name"], "passed": False, "error": __err[:600], "runtime_ms": 0}})
    print(__SENTINEL__ + json.dumps(__results))
    raise SystemExit(0)

for __tc in __CASES__:
    __t0 = time.perf_counter()
    try:
        if __tc["mode"] == "script" and __tc["script"]:
            __local = dict(__ns)
            exec(compile(__tc["script"], "test_case.py", "exec"), __local)
            __actual = __local.get("__result__")
        else:
            if __ENTRY_FN__ not in __ns or not callable(__ns[__ENTRY_FN__]):
                raise NameError(f"Function '{{__ENTRY_FN__}}' is not defined.")
            __args = copy.deepcopy(__tc["args"])
            __actual = __ns[__ENTRY_FN__](*__args)
        __passed = __compare(__actual, __tc["expected"], __tc["unordered"])
        __ms = int((time.perf_counter() - __t0) * 1000)
        __results.append({{
            "name": __tc["name"],
            "passed": bool(__passed),
            "expected": json.dumps(__tc["expected"], ensure_ascii=False)[:300],
            "actual": json.dumps(__normalize(__actual), ensure_ascii=False)[:300],
            "error": None,
            "runtime_ms": __ms,
        }})
    except Exception:
        __ms = int((time.perf_counter() - __t0) * 1000)
        __results.append({{
            "name": __tc["name"],
            "passed": False,
            "expected": json.dumps(__tc["expected"], ensure_ascii=False)[:300],
            "actual": None,
            "error": traceback.format_exc(limit=4)[:600],
            "runtime_ms": __ms,
        }})

print(__SENTINEL__ + json.dumps(__results))
"""

    @staticmethod
    def _build_js_ts_harness(
        candidate_code: str,
        entry_function: str,
        test_cases: list[CodingTestCaseBlueprint],
        *,
        is_ts: bool,
    ) -> str:
        lang_key = "typescript" if is_ts else "javascript"
        serialized_cases = json.dumps(
            [
                {
                    "name": tc.name,
                    "mode": tc.mode,
                    "args": tc.args,
                    "expected": tc.expected,
                    "unordered": tc.unordered,
                    "script": tc.script_by_language.get(lang_key)
                    or tc.script_by_language.get("javascript", ""),
                }
                for tc in test_cases
            ]
        )
        # Strip `export ` prefixes from candidate code so top-level definitions remain accessible inside the harness scope
        cleaned_code = (
            candidate_code.replace("export default function ", "function ")
            .replace("export async function ", "async function ")
            .replace("export function ", "function ")
            .replace("export const ", "const ")
            .replace("export class ", "class ")
        )
        any_ann = ": any" if is_ts else ""
        return f"""// --- Candidate Code ---
{cleaned_code}

// --- Karat Structured Test Harness ---
(async () => {{
  const __CASES__{any_ann} = {serialized_cases};
  const __SENTINEL__ = {json.dumps(HARNESS_SENTINEL)};

  const __canonical = (v{any_ann}){any_ann} => {{
    if (Array.isArray(v)) return v.map(__canonical);
    if (v && typeof v === "object") {{
      const out{any_ann} = {{}};
      for (const k of Object.keys(v).sort()) out[k] = __canonical(v[k]);
      return out;
    }}
    return v;
  }};

  const __compare = (actual{any_ann}, expected{any_ann}, unordered{any_ann}) => {{
    const a = __canonical(actual);
    const e = __canonical(expected);
    if (unordered && Array.isArray(a) && Array.isArray(e)) {{
      const sa = a.map((x{any_ann}) => JSON.stringify(x)).sort();
      const se = e.map((x{any_ann}) => JSON.stringify(x)).sort();
      return JSON.stringify(sa) === JSON.stringify(se);
    }}
    return JSON.stringify(a) === JSON.stringify(e);
  }};

  const __results{any_ann} = [];
  for (const __tc of __CASES__) {{
    const __t0 = Date.now();
    try {{
      let __actual{any_ann};
      if (__tc.mode === "script" && __tc.script) {{
        const __runner = eval("(async () => {{\\n" + __tc.script + "\\n}})");
        __actual = await __runner();
      }} else {{
        const __fn = typeof {entry_function} === "function" ? {entry_function} : null;
        if (!__fn) throw new Error("Function '{entry_function}' is not defined.");
        const __args = JSON.parse(JSON.stringify(__tc.args));
        __actual = await Promise.resolve(__fn(...__args));
      }}
      const __passed = __compare(__actual, __tc.expected, __tc.unordered);
      __results.push({{
        name: __tc.name,
        passed: Boolean(__passed),
        expected: JSON.stringify(__tc.expected)?.slice(0, 300) ?? "undefined",
        actual: JSON.stringify(__actual)?.slice(0, 300) ?? "undefined",
        error: null,
        runtime_ms: Date.now() - __t0,
      }});
    }} catch (err{any_ann}) {{
      __results.push({{
        name: __tc.name,
        passed: false,
        expected: JSON.stringify(__tc.expected)?.slice(0, 300) ?? "undefined",
        actual: null,
        error: String(err && err.stack ? err.stack : err).slice(0, 600),
        runtime_ms: Date.now() - __t0,
      }});
    }}
  }}
  process.stdout.write("\\n" + __SENTINEL__ + JSON.stringify(__results) + "\\n");
}})();
"""


karat_sandbox_service = KaratSandboxService()
