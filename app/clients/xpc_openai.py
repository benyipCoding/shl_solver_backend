"""Dedicated OpenAI-compatible async client for Karat GPT models (XPC provider).

Isolated from `app.clients.openai` so TTS, STT, Gemini, and SHL solver channels
remain completely unaffected.
"""
from __future__ import annotations

from openai import AsyncOpenAI

from app.core.config import settings

_xpc_client: AsyncOpenAI | None = None


def _normalize_base_url(raw_url: str) -> str:
    base_url = raw_url.strip().rstrip("/")
    if not base_url.endswith("/v1"):
        base_url += "/v1"
    return base_url


def init_xpc_openai_client() -> bool:
    """Initialize dedicated XPC GPT client if xpc_base_url and xpc_api_key are set."""
    global _xpc_client
    base_url = (settings.xpc_base_url or "").strip()
    api_key = (settings.xpc_api_key or "").strip()
    if not base_url or not api_key:
        _xpc_client = None
        return False
    _xpc_client = AsyncOpenAI(
        base_url=_normalize_base_url(base_url),
        api_key=api_key,
    )
    return True


def get_xpc_openai_client() -> AsyncOpenAI:
    """Return initialized XPC GPT client (lazily initializing from settings if available)."""
    global _xpc_client
    if _xpc_client is None:
        if not init_xpc_openai_client():
            raise RuntimeError(
                "Karat GPT provider is not configured: please set xpc_base_url and xpc_api_key in .env"
            )
    assert _xpc_client is not None
    return _xpc_client


async def close_xpc_openai_client() -> None:
    global _xpc_client
    if _xpc_client is not None:
        await _xpc_client.close()
        _xpc_client = None
