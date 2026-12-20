"""Lightweight Piston-v2-compatible multi-language code execution sandbox.

Supports Python, JavaScript (Node.js), TypeScript (tsx), Java, and Go inside an
isolated, non-root Docker container without external runtime downloads.
"""
from __future__ import annotations

import asyncio
import os
from pathlib import Path
import re
import resource
import shutil
import signal
import subprocess
import tempfile
from typing import Any

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field

MAX_OUTPUT_BYTES = int(os.getenv("SANDBOX_OUTPUT_MAX_SIZE", "65536"))
MAX_CONCURRENT_JOBS = int(os.getenv("SANDBOX_MAX_CONCURRENT_JOBS", "8"))
DEFAULT_RUN_TIMEOUT_MS = int(os.getenv("SANDBOX_RUN_TIMEOUT", "5000"))
DEFAULT_COMPILE_TIMEOUT_MS = int(os.getenv("SANDBOX_COMPILE_TIMEOUT", "10000"))

app = FastAPI(title="Karat Multi-Language Code Sandbox", version="1.0.0")
_job_semaphore = asyncio.Semaphore(MAX_CONCURRENT_JOBS)


class ExecuteFile(BaseModel):
    name: str = "main"
    content: str = ""


class ExecuteRequest(BaseModel):
    language: str
    version: str = "*"
    files: list[ExecuteFile] = Field(..., min_length=1)
    stdin: str = ""
    run_timeout: int = DEFAULT_RUN_TIMEOUT_MS
    compile_timeout: int = DEFAULT_COMPILE_TIMEOUT_MS
    run_memory_limit: int = 268435456


def _probe_version(cmd: list[str]) -> str | None:
    try:
        proc = subprocess.run(cmd, capture_output=True, text=True, timeout=5)
        out = (proc.stdout + "\n" + proc.stderr).strip()
        match = re.search(r"(\d+\.\d+(?:\.\d+)?)", out)
        return match.group(1) if match else ("1.0.0" if proc.returncode == 0 else None)
    except Exception:
        return None


def _detect_runtimes() -> list[dict[str, Any]]:
    specs = [
        ("python", ["python3", "--version"], ["py", "python3"]),
        ("javascript", ["node", "--version"], ["js", "node"]),
        ("typescript", ["tsx", "--version"], ["ts"]),
        ("java", ["javac", "-version"], []),
        ("go", ["go", "version"], ["golang"]),
    ]
    found: list[dict[str, Any]] = []
    for lang, cmd, aliases in specs:
        ver = _probe_version(cmd)
        if ver:
            found.append({"language": lang, "version": ver, "aliases": aliases})
    return found


INSTALLED_RUNTIMES = _detect_runtimes()
ALIAS_TO_CANONICAL: dict[str, str] = {}
VERSION_BY_LANG: dict[str, str] = {}
for rt in INSTALLED_RUNTIMES:
    canon = rt["language"]
    VERSION_BY_LANG[canon] = rt["version"]
    ALIAS_TO_CANONICAL[canon] = canon
    for alias in rt["aliases"]:
        ALIAS_TO_CANONICAL[alias] = canon


def _truncate(data: bytes) -> str:
    if len(data) <= MAX_OUTPUT_BYTES:
        return data.decode("utf-8", errors="replace")
    head = data[:MAX_OUTPUT_BYTES].decode("utf-8", errors="replace")
    return head + "\n... [output truncated]"


def _safe_filename(name: str, fallback: str) -> str:
    base = Path(name).name.strip()
    if not base or base in (".", ".."):
        return fallback
    return re.sub(r"[^A-Za-z0-9._-]", "_", base)


def _make_preexec(cpu_sec: int, apply_as_limit: bool, mem_bytes: int):
    def _limits() -> None:
        os.setsid()
        try:
            resource.setrlimit(resource.RLIMIT_CPU, (cpu_sec, cpu_sec + 1))
        except Exception:
            pass
        try:
            resource.setrlimit(resource.RLIMIT_FSIZE, (16 * 1024 * 1024, 16 * 1024 * 1024))
        except Exception:
            pass
        try:
            resource.setrlimit(resource.RLIMIT_NOFILE, (128, 128))
        except Exception:
            pass
        if apply_as_limit and mem_bytes > 0:
            try:
                limit = max(mem_bytes, 256 * 1024 * 1024)
                resource.setrlimit(resource.RLIMIT_AS, (limit, limit))
            except Exception:
                pass

    return _limits


def _run_subprocess_sync(
    cmd: list[str],
    *,
    cwd: str,
    stdin_text: str,
    timeout_ms: int,
    apply_as_limit: bool,
    mem_bytes: int,
    extra_env: dict[str, str] | None = None,
) -> dict[str, Any]:
    timeout_sec = max(0.5, min(timeout_ms / 1000.0, 20.0))
    cpu_sec = max(2, int(timeout_sec) + 2)
    env = {
        "PATH": os.environ.get("PATH", "/usr/local/bin:/usr/bin:/bin"),
        "HOME": cwd,
        "TMPDIR": cwd,
        "GOCACHE": os.path.join(cwd, ".gocache"),
        "GOPATH": os.path.join(cwd, ".gopath"),
        "LANG": "C.UTF-8",
        "PYTHONDONTWRITEBYTECODE": "1",
    }
    if extra_env:
        env.update(extra_env)

    proc = subprocess.Popen(
        cmd,
        cwd=cwd,
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        env=env,
        preexec_fn=_make_preexec(cpu_sec, apply_as_limit, mem_bytes),
    )
    try:
        stdout_b, stderr_b = proc.communicate(
            input=stdin_text.encode("utf-8"), timeout=timeout_sec
        )
        stdout = _truncate(stdout_b)
        stderr = _truncate(stderr_b)
        return {
            "stdout": stdout,
            "stderr": stderr,
            "code": proc.returncode if proc.returncode is not None else 0,
            "signal": None,
            "output": (stdout + stderr),
            "message": None,
        }
    except subprocess.TimeoutExpired:
        try:
            os.killpg(os.getpgid(proc.pid), signal.SIGKILL)
        except Exception:
            proc.kill()
        stdout_b, stderr_b = proc.communicate()
        stdout = _truncate(stdout_b)
        stderr = _truncate(stderr_b)
        return {
            "stdout": stdout,
            "stderr": stderr or f"Execution timed out after {timeout_ms}ms",
            "code": 124,
            "signal": "SIGKILL",
            "output": (stdout + stderr),
            "message": "Time limit exceeded",
        }
    finally:
        # Ensure any detached grandchild processes (e.g. tsx/esbuild helpers) are terminated
        try:
            os.killpg(proc.pid, signal.SIGKILL)
        except Exception:
            pass


def _execute_in_tempdir(req: ExecuteRequest, canon_lang: str) -> dict[str, Any]:
    defaults = {
        "python": "solution.py",
        "javascript": "solution.js",
        "typescript": "solution.ts",
        "java": "Main.java",
        "go": "main.go",
    }
    workdir = tempfile.mkdtemp(prefix="karat_job_")
    try:
        written_paths: list[str] = []
        for idx, f in enumerate(req.files):
            fname = _safe_filename(f.name, defaults[canon_lang] if idx == 0 else f"file_{idx}.txt")
            fpath = os.path.join(workdir, fname)
            with open(fpath, "w", encoding="utf-8") as fh:
                fh.write(f.content)
            written_paths.append(fpath)

        entry_file = written_paths[0]
        compile_res: dict[str, Any] | None = None

        if canon_lang == "python":
            run_res = _run_subprocess_sync(
                ["python3", "-I", entry_file],
                cwd=workdir,
                stdin_text=req.stdin,
                timeout_ms=req.run_timeout,
                apply_as_limit=True,
                mem_bytes=req.run_memory_limit,
            )
        elif canon_lang == "javascript":
            run_res = _run_subprocess_sync(
                ["node", "--max-old-space-size=192", entry_file],
                cwd=workdir,
                stdin_text=req.stdin,
                timeout_ms=req.run_timeout,
                apply_as_limit=False,
                mem_bytes=req.run_memory_limit,
            )
        elif canon_lang == "typescript":
            run_res = _run_subprocess_sync(
                ["tsx", entry_file],
                cwd=workdir,
                stdin_text=req.stdin,
                timeout_ms=req.run_timeout,
                apply_as_limit=False,
                mem_bytes=req.run_memory_limit,
                extra_env={
                    "NODE_OPTIONS": "--max-old-space-size=192",
                    "GOMAXPROCS": "2",
                },
            )
        elif canon_lang == "java":
            # Detect public class name if different from Main
            code_txt = req.files[0].content
            cls_match = re.search(r"public\s+class\s+([A-Za-z_][A-Za-z0-9_]*)", code_txt)
            main_class = cls_match.group(1) if cls_match else Path(entry_file).stem
            target_java = os.path.join(workdir, f"{main_class}.java")
            if target_java != entry_file:
                shutil.copyfile(entry_file, target_java)
                entry_file = target_java

            compile_res = _run_subprocess_sync(
                ["javac", entry_file],
                cwd=workdir,
                stdin_text="",
                timeout_ms=req.compile_timeout,
                apply_as_limit=False,
                mem_bytes=req.run_memory_limit,
            )
            if compile_res["code"] != 0:
                return {
                    "language": canon_lang,
                    "version": VERSION_BY_LANG[canon_lang],
                    "compile": compile_res,
                    "run": {"stdout": "", "stderr": "", "code": 0, "signal": None, "output": ""},
                }
            run_res = _run_subprocess_sync(
                ["java", "-Xmx192m", "-cp", workdir, main_class],
                cwd=workdir,
                stdin_text=req.stdin,
                timeout_ms=req.run_timeout,
                apply_as_limit=False,
                mem_bytes=req.run_memory_limit,
            )
        elif canon_lang == "go":
            bin_path = os.path.join(workdir, "karat_app")
            compile_res = _run_subprocess_sync(
                ["go", "build", "-o", bin_path, entry_file],
                cwd=workdir,
                stdin_text="",
                timeout_ms=req.compile_timeout,
                apply_as_limit=False,
                mem_bytes=req.run_memory_limit,
                extra_env={"GOMAXPROCS": "2"},
            )
            if compile_res["code"] != 0:
                return {
                    "language": canon_lang,
                    "version": VERSION_BY_LANG[canon_lang],
                    "compile": compile_res,
                    "run": {"stdout": "", "stderr": "", "code": 0, "signal": None, "output": ""},
                }
            run_res = _run_subprocess_sync(
                [bin_path],
                cwd=workdir,
                stdin_text=req.stdin,
                timeout_ms=req.run_timeout,
                apply_as_limit=False,
                mem_bytes=req.run_memory_limit,
                extra_env={"GOMAXPROCS": "2"},
            )
        else:
            raise HTTPException(status_code=400, detail=f"Unsupported language: {req.language}")

        resp: dict[str, Any] = {
            "language": canon_lang,
            "version": VERSION_BY_LANG[canon_lang],
            "run": run_res,
        }
        if compile_res is not None:
            resp["compile"] = compile_res
        return resp
    finally:
        shutil.rmtree(workdir, ignore_errors=True)


@app.get("/health")
async def health():
    return {"ok": True, "runtimes": INSTALLED_RUNTIMES}


@app.get("/api/v2/runtimes")
async def list_runtimes():
    return INSTALLED_RUNTIMES


@app.post("/api/v2/execute")
async def execute_code(req: ExecuteRequest):
    lang_key = req.language.strip().lower()
    canon = ALIAS_TO_CANONICAL.get(lang_key)
    if not canon:
        raise HTTPException(
            status_code=400,
            detail=f"Runtime '{req.language}' is not installed. Available: {sorted(VERSION_BY_LANG)}",
        )
    async with _job_semaphore:
        return await asyncio.to_thread(_execute_in_tempdir, req, canon)
