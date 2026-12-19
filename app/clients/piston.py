"""Async HTTP client for the Dockerized Piston code execution sandbox."""
from typing import Any
import httpx
from app.core.config import settings

_client: httpx.AsyncClient | None = None


def init_piston_client() -> None:
    global _client
    base_url = settings.karat_piston_base_url.rstrip("/")
    _client = httpx.AsyncClient(
        base_url=base_url,
        timeout=httpx.Timeout(settings.karat_piston_timeout_seconds, connect=5.0),
        trust_env=False,
    )


def get_piston_client() -> httpx.AsyncClient:
    if _client is None:
        init_piston_client()
    assert _client is not None
    return _client


async def close_piston_client() -> None:
    global _client
    if _client is not None:
        await _client.aclose()
        _client = None


async def piston_list_runtimes() -> list[dict[str, Any]]:
    client = get_piston_client()
    response = await client.get("/api/v2/runtimes")
    response.raise_for_status()
    data = response.json()
    return data if isinstance(data, list) else []


async def piston_execute(
    *,
    language: str,
    version: str,
    files: list[dict[str, str]],
    stdin: str = "",
    run_timeout: int = 4000,
    compile_timeout: int = 10000,
    run_memory_limit: int = 268435456,
) -> dict[str, Any]:
    client = get_piston_client()
    payload = {
        "language": language,
        "version": version,
        "files": files,
        "stdin": stdin,
        "run_timeout": run_timeout,
        "compile_timeout": compile_timeout,
        "run_memory_limit": run_memory_limit,
    }
    response = await client.post("/api/v2/execute", json=payload)
    response.raise_for_status()
    return response.json()
