"""Generate, validate and atomically publish a new Karat question set."""
from __future__ import annotations

import json
import logging
import re
import uuid
from collections.abc import Callable

from pydantic import ValidationError
from sqlalchemy import select

from app.clients import db as db_client
from app.core.karat_models import DEFAULT_KARAT_GENERATOR_MODEL, resolve_karat_model_key
from app.models.ai_task import AITask, TaskStatus
from app.models.karat import KaratQuestionSet
from app.prompts.karat_generator import build_generator_system_prompt
from app.schemas.karat import GenerateQuestionSetPayload, KaratBlueprint
from app.services.karat.generated_blueprint import validate_generated_blueprint
from app.services.karat.generated_sandbox import verify_generated_solutions
from app.services.karat.llm_adapter import karat_llm_adapter
from app.services.karat.sandbox import SandboxUnavailableError
from app.services.token_record import token_record_service

logger = logging.getLogger(__name__)


def _slugify(title: str) -> str:
    base = re.sub(r"[^a-z0-9]+", "-", title.lower()).strip("-")[:60]
    return f"ai-{base or 'karat-set'}-{uuid.uuid4().hex[:6]}"


async def verify_blueprint_in_sandbox(
    bp: KaratBlueprint, *, payload: GenerateQuestionSetPayload | None = None,
) -> tuple[bool, list[str]]:
    errors = validate_generated_blueprint(bp, payload)
    if not errors:
        errors = await verify_generated_solutions(bp)
    return not errors, errors


async def _generate_verified_blueprint(
    payload: GenerateQuestionSetPayload, model_key: str,
) -> tuple[KaratBlueprint | None, int]:
    languages = payload.generation_languages
    request = json.dumps({
        "domain": payload.domain,
        "level": payload.level,
        "supported_languages": languages,
        "focus_topic": payload.focus_topic or "Choose an authentic real-world engineering scenario",
    }, ensure_ascii=False)
    prompt = f"Generate a fresh Karat mock interview question set for this request:\n{request}"
    return await author_verified_blueprint(
        model_key=model_key, system_prompt=build_generator_system_prompt(languages),
        prompt=prompt, payload=payload,
    )


async def author_verified_blueprint(
    *, model_key: str, system_prompt: str, prompt: str,
    payload: GenerateQuestionSetPayload | None = None,
    repair_checks: Callable[[KaratBlueprint], list[str]] | None = None,
    on_usage: Callable[[int], None] | None = None,
) -> tuple[KaratBlueprint | None, int]:
    """Use the same validation, sandbox and single correction attempt for both authoring paths."""
    total_tokens = 0
    for attempt in range(2):
        draft = None
        try:
            draft, tokens = await karat_llm_adapter.generate_json(
                model_key=model_key,
                system_prompt=system_prompt,
                user_prompt=prompt,
                temperature=0.45 if attempt == 0 and not repair_checks else 0.2,
            )
            total_tokens += tokens
            if on_usage:
                on_usage(tokens)
            bp = KaratBlueprint.model_validate(draft)
        except ValidationError as exc:
            errors = [
                f"{'.'.join(map(str, err['loc']))}: {err['msg']}"
                for err in exc.errors(include_input=False, include_url=False)
            ]
        except ValueError:
            errors = ["Return one complete, valid JSON object matching the required schema."]
        else:
            errors = repair_checks(bp) if repair_checks else []
            if not errors:
                _, errors = await verify_blueprint_in_sandbox(bp, payload=payload)
            if not errors:
                return bp, total_tokens

        # Repair malformed output as well as bad test results. Infrastructure
        # failures propagate without spending another generation attempt.
        if attempt == 0:
            feedback = "\n".join(errors)[:4000]
            prompt += f"\nRepair these validation errors and return the full corrected JSON:\n{feedback}"
            if draft:
                serialized = json.dumps(draft, ensure_ascii=False, separators=(",", ":"))
                if len(serialized) <= 60000:
                    prompt += f"\nPrevious draft:\n{serialized}"
    return None, total_tokens


async def background_karat_generate_question_task(
    *,
    task_id: str,
    user_id: int,
    payload: GenerateQuestionSetPayload,
    ip: str,
    request_path: str,
) -> None:
    async with db_client.async_session() as db:
        task = (
            await db.execute(select(AITask).where(AITask.task_id == task_id))
        ).scalars().first()
        if not task or task.status != TaskStatus.PENDING:
            return

        try:
            task.status = TaskStatus.PROCESSING
            await db.commit()
            model_key = resolve_karat_model_key(payload.model_key, DEFAULT_KARAT_GENERATOR_MODEL)
            bp, total_tokens = await _generate_verified_blueprint(payload, model_key)
            if bp is None:
                task.status = TaskStatus.FAILED
                task.error_message = "自动修复后题组仍未通过完整性或代码测试，未入库。请调整主题后重试。"
            else:
                row = KaratQuestionSet(
                    slug=_slugify(bp.title),
                    title=bp.title,
                    domain=bp.domain,
                    level=bp.level,
                    template_type=bp.template_type,
                    blueprint_json=bp.model_dump(),
                    verification_status="verified",
                    is_seeded=False,
                    created_by_user_id=user_id,
                )
                db.add(row)
                # Obtain the ID without publishing a row before the task is complete.
                await db.flush()
                task.status = TaskStatus.COMPLETED
                task.result = {
                    "question_set_id": row.id,
                    "title": row.title,
                    "domain": row.domain,
                    "level": row.level,
                }
            await db.commit()
        except Exception as exc:
            logger.exception("Karat question generation task %s failed", task_id)
            await db.rollback()
            task.status = TaskStatus.FAILED
            task.error_message = (
                "代码沙箱暂不可用，题组未入库，请稍后重试。"
                if isinstance(exc, SandboxUnavailableError)
                else "生成题组失败，请稍后重试。"
            )
            await db.commit()
            return

        if total_tokens > 0:
            await token_record_service.record_token_usage(
                ip=ip,
                request_path=request_path,
                user_id=user_id,
                db=db,
                token_count=total_tokens,
                model=model_key,
            )
