"""Unified streaming and JSON LLM adapter mirroring shl_analyze.py conventions."""
from __future__ import annotations

import json
import re
from typing import Any, AsyncGenerator

from google.genai import types

from app.clients.gemini import get_gemini_client
from app.clients.xpc_openai import get_xpc_openai_client
from app.core.karat_models import get_karat_model_provider


def _clean_json_text(raw_text: str) -> str:
    cleaned = raw_text.strip()
    if cleaned.startswith("```json"):
        cleaned = cleaned[7:]
    elif cleaned.startswith("```"):
        cleaned = cleaned[3:]
    if cleaned.endswith("```"):
        cleaned = cleaned[:-3]
    cleaned = re.sub(r'(?<!\\)\\([^"\\/bfnrtu])', r"\\\\\1", cleaned.strip())
    return cleaned


class KaratLLMAdapter:
    """Routes Karat LLM calls through the existing Gemini / OpenAI clients."""

    async def stream_chat(
        self,
        *,
        model_key: str,
        system_prompt: str,
        messages: list[dict[str, str]],
        temperature: float = 0.4,
    ) -> AsyncGenerator[tuple[str, int], None]:
        """Yield (text_delta, total_tokens_if_known) tuples."""
        provider = get_karat_model_provider(model_key)
        if provider == "openai":
            async for delta, tokens in self._stream_openai(
                model_key=model_key,
                system_prompt=system_prompt,
                messages=messages,
                temperature=temperature,
            ):
                yield delta, tokens
        else:
            async for delta, tokens in self._stream_gemini(
                model_key=model_key,
                system_prompt=system_prompt,
                messages=messages,
                temperature=temperature,
            ):
                yield delta, tokens

    async def _stream_gemini(
        self,
        *,
        model_key: str,
        system_prompt: str,
        messages: list[dict[str, str]],
        temperature: float,
    ) -> AsyncGenerator[tuple[str, int], None]:
        client = get_gemini_client()
        contents: list[types.Content] = []
        for msg in messages:
            role = "model" if msg["role"] == "assistant" else "user"
            contents.append(
                types.Content(
                    role=role,
                    parts=[types.Part.from_text(text=msg["content"])],
                )
            )
        if not contents:
            contents.append(
                types.Content(role="user", parts=[types.Part.from_text(text="Begin.")])
            )

        stream = await client.aio.models.generate_content_stream(
            model=model_key,
            contents=contents,
            config=types.GenerateContentConfig(
                system_instruction=system_prompt,
                temperature=temperature,
            ),
        )
        total_tokens = 0
        async for chunk in stream:
            if getattr(chunk, "usage_metadata", None):
                total_tokens = getattr(chunk.usage_metadata, "total_token_count", 0) or total_tokens
            text = getattr(chunk, "text", None) or ""
            if text:
                yield text, 0
        yield "", total_tokens

    async def _stream_openai(
        self,
        *,
        model_key: str,
        system_prompt: str,
        messages: list[dict[str, str]],
        temperature: float,
    ) -> AsyncGenerator[tuple[str, int], None]:
        client = get_xpc_openai_client()
        payload_messages = [{"role": "system", "content": system_prompt}] + [
            {"role": m["role"], "content": m["content"]} for m in messages
        ]
        stream = await client.chat.completions.create(
            model=model_key,
            messages=payload_messages,
            temperature=temperature,
            stream=True,
            stream_options={"include_usage": True},
        )
        total_tokens = 0
        async for chunk in stream:
            if getattr(chunk, "usage", None):
                total_tokens = getattr(chunk.usage, "total_tokens", 0) or total_tokens
            if chunk.choices:
                delta = chunk.choices[0].delta.content or ""
                if delta:
                    yield delta, 0
        yield "", total_tokens

    async def generate_json(
        self,
        *,
        model_key: str,
        system_prompt: str,
        user_prompt: str,
        temperature: float = 0.2,
    ) -> tuple[dict[str, Any], int]:
        provider = get_karat_model_provider(model_key)
        if provider == "openai":
            client = get_xpc_openai_client()
            response = await client.chat.completions.create(
                model=model_key,
                messages=[
                    {"role": "system", "content": system_prompt},
                    {"role": "user", "content": user_prompt},
                ],
                temperature=temperature,
                response_format={"type": "json_object"},
            )
            total_tokens = response.usage.total_tokens if response.usage else 0
            if not response.choices or not response.choices[0].message.content:
                raise ValueError("Empty JSON response from OpenAI LLM")
            raw = _clean_json_text(response.choices[0].message.content)
            parsed = json.loads(raw)
        else:
            client = get_gemini_client()
            response = await client.aio.models.generate_content(
                model=model_key,
                contents=user_prompt,
                config=types.GenerateContentConfig(
                    system_instruction=system_prompt,
                    temperature=temperature,
                    response_mime_type="application/json",
                ),
            )
            total_tokens = (
                response.usage_metadata.total_token_count
                if getattr(response, "usage_metadata", None)
                else 0
            ) or 0
            if not response.text:
                raise ValueError("Empty JSON response from Gemini LLM")
            raw = _clean_json_text(response.text)
            parsed = json.loads(raw)

        if isinstance(parsed, list):
            parsed = parsed[0] if parsed else {}
        if not isinstance(parsed, dict):
            raise ValueError("Expected JSON object from LLM")
        return parsed, int(total_tokens)


karat_llm_adapter = KaratLLMAdapter()
