"""Pluggable Speech-to-Text (STT) providers for Karat English voice interviews."""
from __future__ import annotations

import logging
import httpx
from google.genai import types

from app.clients.gemini import get_gemini_client
from app.clients.openai import get_openai_client
from app.core.config import settings
from app.core.shl_models import DEFAULT_SHL_MODEL

logger = logging.getLogger(__name__)


STT_PROMPT_EN = (
    "Transcribe this English technical software engineering interview recording verbatim. "
    "Preserve technical terms accurately (e.g., Big-O, O(N log N), hash map, deque, Promise, "
    "React, Redis, idempotency, recursion, sliding window). "
    "Do NOT translate, do NOT summarize, do NOT add speaker labels. "
    "If the audio contains only silence or background noise with no speech, return an empty string."
)

STT_PROMPT_ZH = (
    "请逐字转写这段中文软件工程技术面试语音，保持原意不总结、不添加说话人标签。"
    "准确保留其中夹杂的英文技术术语（如 Big-O、O(N log N)、HashMap、Redis、TTL、Promise、React、sliding window、deque）。"
    "如果音频中只有静音或环境噪音，请返回空字符串。"
)


def _normalize_mime_and_ext(mime_type: str | None, filename: str | None) -> tuple[str, str]:
    raw = (mime_type or "").split(";")[0].strip().lower()
    if raw in ("audio/webm", "video/webm"):
        return "audio/webm", "speech.webm"
    if raw in ("audio/ogg", "application/ogg"):
        return "audio/ogg", "speech.ogg"
    if raw in ("audio/mpeg", "audio/mp3"):
        return "audio/mpeg", "speech.mp3"
    if raw in ("audio/mp4", "audio/m4a", "audio/x-m4a"):
        return "audio/mp4", "speech.m4a"
    if raw in ("audio/wav", "audio/x-wav", "audio/wave"):
        return "audio/wav", "speech.wav"
    if filename:
        ext = filename.rsplit(".", 1)[-1].lower()
        if ext in ("webm", "ogg", "mp3", "m4a", "wav"):
            mapping = {
                "webm": "audio/webm",
                "ogg": "audio/ogg",
                "mp3": "audio/mpeg",
                "m4a": "audio/mp4",
                "wav": "audio/wav",
            }
            return mapping[ext], f"speech.{ext}"
    return "audio/webm", "speech.webm"


class KaratSTTService:
    async def transcribe(
        self,
        audio_bytes: bytes,
        *,
        mime_type: str | None = "audio/webm",
        filename: str | None = None,
        context_hint: str = "",
        interview_language: str = "en",
    ) -> tuple[str, int]:
        """Return (transcript, token_count) in English or Chinese."""
        if not audio_bytes:
            return "", 0

        clean_mime, safe_name = _normalize_mime_and_ext(mime_type, filename)
        lang_code = "zh" if interview_language == "zh" else "en"
        provider = (settings.karat_stt_provider or "openai_whisper").strip().lower()

        if provider == "faster_whisper":
            return await self._transcribe_faster_whisper(audio_bytes, clean_mime, safe_name, lang_code), 0
        if provider == "gemini_audio":
            try:
                return await self._transcribe_gemini_audio(audio_bytes, clean_mime, context_hint, lang_code)
            except Exception as exc:
                logger.warning("Gemini audio STT failed (%s); falling back to OpenAI STT", exc)
                return await self._transcribe_openai_whisper(audio_bytes, clean_mime, safe_name, context_hint, lang_code), 0

        # Primary: OpenAI audio transcription (default: gpt-4o-mini-transcribe)
        try:
            return await self._transcribe_openai_whisper(audio_bytes, clean_mime, safe_name, context_hint, lang_code), 0
        except Exception as exc:
            logger.warning("OpenAI STT failed (%s); falling back to Gemini audio STT", exc)
            return await self._transcribe_gemini_audio(audio_bytes, clean_mime, context_hint, lang_code)

    async def _transcribe_gemini_audio(
        self, audio_bytes: bytes, mime_type: str, context_hint: str, lang_code: str = "en"
    ) -> tuple[str, int]:
        client = get_gemini_client()
        prompt = STT_PROMPT_ZH if lang_code == "zh" else STT_PROMPT_EN
        if context_hint:
            prompt += f"\nRelevant topic context: {context_hint[:200]}"
        response = await client.aio.models.generate_content(
            model=DEFAULT_SHL_MODEL,
            contents=[
                prompt,
                types.Part.from_bytes(data=audio_bytes, mime_type=mime_type),
            ],
            config=types.GenerateContentConfig(temperature=0.0),
        )
        tokens = (
            response.usage_metadata.total_token_count
            if getattr(response, "usage_metadata", None)
            else 0
        ) or 0
        text = (response.text or "").strip().strip('"').strip()
        return text, int(tokens)

    async def _transcribe_openai_whisper(
        self, audio_bytes: bytes, mime_type: str, filename: str, context_hint: str, lang_code: str = "en"
    ) -> str:
        client = get_openai_client()
        kwargs: dict = {
            "model": settings.karat_stt_model or "gpt-4o-transcribe",
            "file": (filename, audio_bytes, mime_type),
            "language": lang_code,
        }
        if context_hint:
            kwargs["prompt"] = context_hint[:200]
        resp = await client.audio.transcriptions.create(**kwargs)
        text = getattr(resp, "text", None) or (resp if isinstance(resp, str) else "")
        return str(text).strip()

    async def _transcribe_faster_whisper(
        self, audio_bytes: bytes, mime_type: str, filename: str, lang_code: str = "en"
    ) -> str:
        base = settings.karat_faster_whisper_url.rstrip("/")
        async with httpx.AsyncClient(timeout=30.0, trust_env=False) as client:
            resp = await client.post(
                f"{base}/v1/audio/transcriptions",
                data={"model": "Systran/faster-whisper-small", "language": lang_code},
                files={"file": (filename, audio_bytes, mime_type)},
            )
            resp.raise_for_status()
            data = resp.json()
            return str(data.get("text") or "").strip()


karat_stt_service = KaratSTTService()
