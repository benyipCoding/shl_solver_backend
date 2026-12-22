"""AI Question Blueprint generator with mandatory Piston sandbox self-verification gate."""
from __future__ import annotations

import logging
import re
import uuid

from sqlalchemy import select

from app.clients import db as db_client
from app.core.karat_models import DEFAULT_KARAT_GENERATOR_MODEL, resolve_karat_model_key
from app.models.ai_task import AITask, TaskStatus
from app.models.karat import KaratQuestionSet
from app.prompts.karat_generator import GENERATOR_SYSTEM_PROMPT
from app.schemas.karat import GenerateQuestionSetPayload, KaratBlueprint
from app.services.karat.llm_adapter import karat_llm_adapter
from app.services.karat.sandbox import karat_sandbox_service
from app.services.token_record import token_record_service

logger = logging.getLogger(__name__)


def _slugify(title: str) -> str:
    base = re.sub(r"[^a-z0-9]+", "-", title.lower()).strip("-")[:60]
    return f"ai-{base or 'karat-set'}-{uuid.uuid4().hex[:6]}"


async def verify_blueprint_in_sandbox(bp: KaratBlueprint) -> tuple[bool, list[str]]:
    """Run every part's reference solution against visible + hidden tests inside Piston."""
    errors: list[str] = []
    if len(bp.coding_parts) < 2:
        return False, ["Blueprint must have at least 2 progressive coding parts"]

    for part in bp.coding_parts:
        all_tests = list(part.visible_tests) + list(part.hidden_tests)
        if not all_tests:
            errors.append(f"Part {part.part_number} has no test cases")
            continue
        for lang in bp.supported_languages:
            if lang not in part.reference_solution or lang not in part.entry_function:
                continue
            res = await karat_sandbox_service.run_structured_tests(
                language=lang,
                code=part.reference_solution[lang],
                entry_function=part.entry_function[lang],
                test_cases=all_tests,
                sql_setup_sql=part.sql_setup_sql,
            )
            if res.passed_tests != res.total_tests:
                failed = [c for c in res.cases if not c.passed]
                errors.append(
                    f"Part {part.part_number} ({lang}) passed {res.passed_tests}/{res.total_tests}: "
                    + "; ".join(f"{c.name}({c.error or c.actual})" for c in failed[:3])
                )
            # Also verify optional debug_starter_code runs cleanly & fails at least 1 visible test
            dbg_code = (part.debug_starter_code.get(lang) or "").strip()
            if dbg_code and part.visible_tests:
                dbg_res = await karat_sandbox_service.run_structured_tests(
                    language=lang,
                    code=dbg_code,
                    entry_function=part.entry_function[lang],
                    test_cases=part.visible_tests,
                    sql_setup_sql=part.sql_setup_sql,
                )
                if dbg_res.timed_out or dbg_res.total_tests == 0 or dbg_res.passed_tests >= dbg_res.total_tests:
                    errors.append(
                        f"Part {part.part_number} ({lang}) debug_starter_code must run cleanly and fail >= 1 visible test "
                        f"(got {dbg_res.passed_tests}/{dbg_res.total_tests})"
                    )
    return len(errors) == 0, errors


async def background_karat_generate_question_task(
    *,
    task_id: str,
    user_id: int,
    payload: GenerateQuestionSetPayload,
    ip: str,
    request_path: str,
) -> None:
    async with db_client.async_session() as db:
        task: AITask | None = None
        try:
            task = (
                await db.execute(select(AITask).where(AITask.task_id == task_id))
            ).scalars().first()
            if not task:
                return
            task.status = TaskStatus.PROCESSING
            await db.commit()

            model_key = resolve_karat_model_key(payload.model_key, DEFAULT_KARAT_GENERATOR_MODEL)
            langs_by_domain = {
                "backend": ["python", "javascript"],
                "frontend": ["javascript"],
                "data": ["python"],
                "devops": ["python", "javascript"],
                "qa": ["python", "javascript"],
                "ml_ai": ["python"],
            }
            langs = langs_by_domain.get(payload.domain, ["python"])
            base_prompt = (
                f"Generate a fresh Karat mock interview question set.\n"
                f"Domain: {payload.domain}\n"
                f"Target Level: {payload.level}\n"
                f"Supported Languages: {langs}\n"
                f"Focus Topic (optional): {payload.focus_topic or 'Choose an authentic real-world engineering scenario'}\n"
            )

            total_tokens = 0
            verified_bp: KaratBlueprint | None = None
            last_errors: list[str] = []

            for attempt in range(2):
                prompt = base_prompt
                if last_errors:
                    prompt += (
                        "\nPREVIOUS GENERATION FAILED SANDBOX VERIFICATION. Fix these exact issues:\n"
                        + "\n".join(last_errors)
                    )
                raw_json, tokens = await karat_llm_adapter.generate_json(
                    model_key=model_key,
                    system_prompt=GENERATOR_SYSTEM_PROMPT,
                    user_prompt=prompt,
                    temperature=0.45 if attempt == 0 else 0.2,
                )
                total_tokens += tokens
                bp = KaratBlueprint.model_validate(raw_json)
                ok, errors = await verify_blueprint_in_sandbox(bp)
                if ok:
                    verified_bp = bp
                    break
                last_errors = errors

            if not verified_bp:
                raise RuntimeError(
                    "Generated question set failed Piston sandbox self-verification: "
                    + " | ".join(last_errors[:3])
                )

            row = KaratQuestionSet(
                slug=_slugify(verified_bp.title),
                title=verified_bp.title,
                domain=verified_bp.domain,
                level=verified_bp.level,
                template_type=verified_bp.template_type,
                blueprint_json=verified_bp.model_dump(),
                verification_status="verified",
                is_seeded=False,
                created_by_user_id=user_id,
            )
            db.add(row)
            await db.commit()
            await db.refresh(row)

            task.status = TaskStatus.COMPLETED
            task.result = {
                "question_set_id": row.id,
                "title": row.title,
                "domain": row.domain,
                "level": row.level,
            }
            await db.commit()

            if total_tokens > 0:
                await token_record_service.record_token_usage(
                    ip=ip,
                    request_path=request_path,
                    user_id=user_id,
                    db=db,
                    token_count=total_tokens,
                    model=model_key,
                )
        except Exception as exc:
            logger.exception("Karat question generation task %s failed", task_id)
            if task:
                task.status = TaskStatus.FAILED
                task.error_message = str(exc)
                await db.commit()
