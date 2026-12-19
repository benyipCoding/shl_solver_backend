"""Pluggable Text-to-Speech (TTS) service with multi-accent Edge-TTS & OpenAI TTS fallback."""
from __future__ import annotations

import logging
import re

from app.clients.openai import get_openai_client
from app.core.config import settings
from app.core.karat_models import KARAT_ACCENTS, KARAT_SPEECH_RATES

logger = logging.getLogger(__name__)


def sanitize_for_speech(text: str) -> str:
    """Strip stray Markdown symbols so TTS never reads asterisks or backticks aloud."""
    cleaned = re.sub(r"```[\s\S]*?```", " ", text)
    cleaned = cleaned.replace("`", "").replace("**", "").replace("__", "")
    cleaned = re.sub(r"^\s*[-*#]+\s+", "", cleaned, flags=re.MULTILINE)
    cleaned = re.sub(r"\s+", " ", cleaned).strip()
    return cleaned


class KaratTTSService:
    async def synthesize(
        self,
        text: str,
        *,
        accent: str = "us",
        speech_rate: str = "normal",
        interview_language: str = "en",
    ) -> bytes | None:
        """Synthesize a single spoken English or Chinese sentence to MP3 bytes.

        Returns None on failure so the frontend gracefully falls back to browser SpeechSynthesis.
        """
        spoken = sanitize_for_speech(text)
        if not spoken:
            return None

        provider = (settings.karat_tts_provider or "openai_tts").strip().lower()
        if provider == "none":
            return None

        accent_cfg = KARAT_ACCENTS.get(accent, KARAT_ACCENTS["us"])
        rate_cfg = KARAT_SPEECH_RATES.get(speech_rate, KARAT_SPEECH_RATES["normal"])
        edge_voice = (
            accent_cfg.get("zh_edge_voice", "zh-CN-YunxiNeural")
            if interview_language == "zh"
            else accent_cfg["edge_voice"]
        )

        if provider == "openai_tts":
            try:
                return await self._synthesize_openai(
                    spoken,
                    voice=accent_cfg["openai_voice"],
                    speed=float(rate_cfg["openai_speed"]),
                )
            except Exception as exc:
                logger.warning("OpenAI TTS failed (%s); falling back to Edge-TTS", exc)

        # Free multi-accent Neural voice path (or fallback when OpenAI TTS errors)
        try:
            return await self._synthesize_edge_tts(
                spoken,
                voice=edge_voice,
                rate=str(rate_cfg["edge_rate"]),
            )
        except Exception as exc:
            logger.warning("Edge-TTS failed (%s); trying OpenAI TTS fallback", exc)
            try:
                return await self._synthesize_openai(
                    spoken,
                    voice=accent_cfg["openai_voice"],
                    speed=float(rate_cfg["openai_speed"]),
                )
            except Exception as exc2:
                logger.error("All TTS providers failed (%s); client will use SpeechSynthesis fallback", exc2)
                return None

    @staticmethod
    async def _synthesize_edge_tts(text: str, *, voice: str, rate: str) -> bytes:
        import edge_tts

        communicate = edge_tts.Communicate(text, voice=voice, rate=rate)
        buf = bytearray()
        async for chunk in communicate.stream():
            if chunk.get("type") == "audio":
                buf.extend(chunk["data"])
        if not buf:
            raise RuntimeError("Edge-TTS returned empty audio stream")
        return bytes(buf)

    @staticmethod
    async def _synthesize_openai(text: str, *, voice: str, speed: float) -> bytes:
        client = get_openai_client()
        resp = await client.audio.speech.create(
            model=settings.karat_tts_model or "gpt-4o-mini-tts",
            voice=voice,
            input=text,
            speed=speed,
        )
        return resp.read()


karat_tts_service = KaratTTSService()
