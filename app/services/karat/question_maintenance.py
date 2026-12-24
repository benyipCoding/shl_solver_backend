"""On-demand, versioned maintenance for legacy AI question sets. No seed or session writes."""
from __future__ import annotations

import asyncio
from copy import deepcopy
from datetime import datetime, timedelta, timezone
import hashlib
import json
import logging
import re

from pydantic import ValidationError
from sqlalchemy import select, text
from sqlalchemy.ext.asyncio import AsyncSession

from app.clients import db as db_client
from app.core.karat_models import (
    DEFAULT_KARAT_GENERATOR_MODEL, KARAT_GPT_MODELS, KARAT_LANGUAGES_BY_DOMAIN,
    KARAT_LEVELS, get_karat_template,
)
from app.models.ai_task import AITask, TaskStatus
from app.models.karat import KaratQuestionSet
from app.prompts.karat_generator import build_generator_system_prompt
from app.schemas.karat import KaratBlueprint
from app.schemas.karat_admin import KaratMaintenanceRequest, KaratMaintenanceResponse, KaratMaintenanceTask
from app.services.karat.question_generator import author_verified_blueprint, verify_blueprint_in_sandbox
from app.services.karat.sandbox import SandboxUnavailableError, karat_sandbox_service
from app.services.token_record import token_record_service

logger = logging.getLogger(__name__)
TASK_TYPE = "KARAT_BANK_MAINTENANCE"
_RUNNING = (TaskStatus.PENDING, TaskStatus.PROCESSING)
_ELIGIBLE = (
    KaratQuestionSet.is_seeded.is_(False),
    KaratQuestionSet.deleted_at.is_(None),
    KaratQuestionSet.verification_status.in_(("verified", "disabled")),
)
_INTERRUPTED = "任务长时间没有进度，已停止。已发布的版本不受影响，请重新检查。"


def _expired(task: AITask) -> bool:
    stamp = task.updated_at or task.created_at
    if stamp.tzinfo is None:
        stamp = stamp.replace(tzinfo=timezone.utc)
    return task.status in _RUNNING and datetime.now(timezone.utc) - stamp > timedelta(minutes=15)


def _response(task: AITask | None) -> KaratMaintenanceResponse:
    current = None
    if task:
        expired = _expired(task)
        # The public schema intentionally omits internal revision checks.
        current = KaratMaintenanceTask(
            task_id=task.task_id, created_at=task.created_at,
            status=TaskStatus.FAILED.value if expired else task.status.value,
            error=_INTERRUPTED if expired else task.error_message,
            **task.result,
        )
    return KaratMaintenanceResponse(
        models=KARAT_GPT_MODELS, default_model=DEFAULT_KARAT_GENERATOR_MODEL, task=current,
    )


async def _latest(db: AsyncSession, *, lock: bool = False) -> AITask | None:
    query = select(AITask).where(AITask.task_type == TASK_TYPE).order_by(AITask.id.desc()).limit(1)
    if lock:
        # Serialize starts across API workers, even when the first scan has no prior row to lock.
        if db.get_bind().dialect.name == "postgresql":
            await db.execute(text("SELECT pg_advisory_xact_lock(7852136001)"))
        query = query.with_for_update().execution_options(populate_existing=True)
    return (await db.execute(query)).scalar_one_or_none()


async def maintenance_status(db: AsyncSession) -> KaratMaintenanceResponse:
    return _response(await _latest(db))


async def start_maintenance(
    db: AsyncSession, user_id: int, request: KaratMaintenanceRequest,
) -> KaratMaintenanceResponse:
    previous = await _latest(db, lock=True)
    if previous and previous.status in _RUNNING:
        if not _expired(previous):
            raise ValueError("已有检查或修复任务正在运行，请等待完成。")
        previous.status = TaskStatus.FAILED
        previous.error_message = _INTERRUPTED

    if request.action == "scan":
        rows = (await db.execute(
            select(KaratQuestionSet.id, KaratQuestionSet.title, KaratQuestionSet.domain,
                   KaratQuestionSet.level, KaratQuestionSet.verification_status)
            .where(*_ELIGIBLE).order_by(KaratQuestionSet.id)
        )).all()
        items = [
            dict(id=r.id, title=r.title, domain=r.domain, level=r.level,
                 disabled=r.verification_status == "disabled", state="pending")
            for r in rows
        ]
        ids = [i["id"] for i in items]
        model = None
    else:
        if (not previous or previous.status != TaskStatus.COMPLETED
                or request.source_task_id != previous.task_id):
            raise ValueError("检查结果已失效，请刷新后使用最新结果。")
        model = request.model_key
        if model not in {m["key"] for m in KARAT_GPT_MODELS}:
            raise ValueError("请选择可用的 Karat 修复模型。")
        ids = list(dict.fromkeys(request.question_set_ids))
        items = deepcopy(previous.result["items"])
        candidates = {i["id"] for i in items if i["state"] in ("needs_repair", "failed")}
        if not ids or not set(ids).issubset(candidates):
            raise ValueError("只能修复最近一次检查发现问题的题组。")
        for item in items:
            if item["id"] in ids:
                item["state"] = "pending"

    task = AITask(
        user_id=user_id, task_type=TASK_TYPE, status=TaskStatus.PENDING,
        result=dict(action=request.action, model_key=model, selected_ids=ids, items=items),
    )
    db.add(task)
    await db.flush()
    await db.refresh(task)
    await db.commit()
    return _response(task)


def _revision(row: KaratQuestionSet) -> str:
    data = [row.title, row.domain, row.level, row.template_type, row.verification_status,
            row.created_by_user_id, row.blueprint_json]
    return hashlib.sha256(json.dumps(data, sort_keys=True).encode()).hexdigest()


def _issues(errors: list[str]) -> list[str]:
    """Summarize by area without disclosing test inputs, model output or private solutions."""
    messages = []
    for err in errors:
        part = re.match(r"Part ([123])\b", err)
        prefix = f"第 {part[1]} 部分 · " if part else ""
        if "discussion" in err:
            reason = "技术问答不足、重复或缺少双语内容、评分点和追问"
        elif "coding_parts" in err:
            reason = "编程题应包含依次编号的 3 个部分"
        elif "hint_ladder" in err or "hints" in err:
            reason = "缺少中英文三级提示"
        elif "debug_bugs_rubric" in err:
            reason = "缺少排错评分点"
        elif "debug_starter_code:" in err:
            reason = "排错代码运行异常或公开测试未能暴露错误"
        elif "reference_solution:" in err:
            reason = "参考答案未通过全部测试"
        elif "starter_code:" in err:
            reason = "从零模板运行异常或已通过全部测试"
        elif "starter_code" in err or "entry_function" in err:
            reason = "从零模板、排错代码、参考答案或入口缺失、重复或无效"
        elif "language" in err:
            reason = "编程语言与岗位或代码配置不一致"
        elif any(k in err for k in ("test", "expected", "SQL", "sql_setup_sql")):
            reason = "公开或隐藏测试不足、重复或配置不完整"
        elif any(k in err for k in ("bilingual", "prompt_markdown", "title")):
            reason = "双语标题、说明、题干或排错要求不完整或重复"
        else:
            reason = "题组字段格式或岗位信息不符合要求"
        messages.append(prefix + reason)
    return list(dict.fromkeys(messages))


def _repair_languages(raw: dict, domain: str) -> list[str]:
    """Only remove a legacy default language when it is unsupported AND has no code."""
    allowed = KARAT_LANGUAGES_BY_DOMAIN.get(domain, [])
    declared = raw.get("supported_languages")
    if not isinstance(declared, list) or not all(isinstance(lang, str) for lang in declared):
        return []
    languages = list(dict.fromkeys(declared))
    if languages == ["python", "javascript"] and domain in ("data", "frontend", "ml_ai"):
        parts = raw.get("coding_parts")
        if not isinstance(parts, list):
            return []
        unused = next(lang for lang in languages if lang not in allowed)
        for part in parts:
            if not isinstance(part, dict):
                return []
            for field in ("starter_code", "debug_starter_code", "reference_solution"):
                code = part.get(field)
                if isinstance(code, dict) and code.get(unused):
                    return []
        languages.remove(unused)
    if not set(languages).issubset(allowed) or ("sql" in languages and len(languages) > 1):
        return []
    return languages


async def _inspect(row: KaratQuestionSet, item: dict) -> list[str]:
    raw = row.blueprint_json
    if not isinstance(raw, dict):
        item.update(state="blocked", issues=["题组数据无法读取，请人工检查。"])
        return []
    languages = _repair_languages(raw, row.domain)
    if not languages:
        item.update(state="blocked", issues=["原题编程语言缺失或与岗位不兼容，请人工检查。"])
        return []
    if row.level not in {level["key"] for level in KARAT_LEVELS} or not get_karat_template(row.template_type):
        item.update(state="blocked", issues=["原题职级或考试模板无法识别，请人工检查。"])
        return []
    item.update(
        revision=_revision(row), languages=languages,
        questions=len(raw["discussion_questions"]) if isinstance(raw.get("discussion_questions"), list) else 0,
        parts=len(raw["coding_parts"]) if isinstance(raw.get("coding_parts"), list) else 0,
    )
    try:
        bp = KaratBlueprint.model_validate(raw)
    except ValidationError as exc:
        errors = [f"{'.'.join(map(str, e['loc']))}: {e['msg']}" for e in exc.errors(include_input=False)]
    else:
        _, errors = await verify_blueprint_in_sandbox(bp)
        if (bp.title, bp.domain, bp.level, bp.template_type) != (row.title, row.domain, row.level, row.template_type):
            errors.append("metadata must match the original question set")
    item.update(state="needs_repair" if errors else "healthy", issues=_issues(errors))
    return errors


async def _repair(
    row: KaratQuestionSet, item: dict, errors: list[str], model: str, usage: list[int],
) -> KaratBlueprint | None:
    languages = item["languages"]
    for index, language in enumerate(languages):
        # A previous scan may have populated the 5-minute runtime cache. Recheck before billing.
        await karat_sandbox_service.resolve_runtime(language, refresh=index == 0)
    original = row.blueprint_json
    identity = dict(title=row.title, domain=row.domain, level=row.level, template_type=row.template_type,
                    supported_languages=languages)

    def check_original(bp: KaratBlueprint) -> list[str]:
        problems = [f"Keep the original {key}" for key, value in identity.items() if getattr(bp, key) != value]
        # Preserve distinct, usable English problems. Add missing ones without rewriting the set.
        for group, field in (("coding_parts", "prompt_markdown_en"), ("discussion_questions", "prompt_en")):
            source = original.get(group)
            if not isinstance(source, list):
                continue
            texts = {q[field].strip() for q in source if isinstance(q, dict)
                     and isinstance(q.get(field), str) and re.search("[a-zA-Z]", q[field])}
            if not texts.issubset({getattr(q, field).strip() for q in getattr(bp, group)}):
                problems.append(f"Preserve existing {group}.{field} strings verbatim")
        return problems

    prompt = json.dumps({
        "operation": "Repair only defects. Preserve existing English question prompts verbatim.",
        "required_metadata": identity, "validation_errors": errors, "original_blueprint": original,
    }, ensure_ascii=False, separators=(",", ":"))
    bp, _ = await author_verified_blueprint(
        model_key=model, system_prompt=build_generator_system_prompt(languages, repair=True),
        prompt=prompt, repair_checks=check_original, on_usage=usage.append,
    )
    return bp


async def _process(db: AsyncSession, item: dict, model: str | None, usage: list[int]) -> KaratBlueprint | None:
    row = (await db.execute(
        select(KaratQuestionSet).where(KaratQuestionSet.id == item["id"], *_ELIGIBLE)
        .execution_options(populate_existing=True)
    )).scalar_one_or_none()
    await db.commit()  # Release the DB connection before sandbox or model calls.
    if not row or (model and _revision(row) != item["revision"]):
        item.update(state="skipped", issues=["题组已变更，请重新检查。"])
        return None
    item.update(title=row.title, domain=row.domain, level=row.level, disabled=row.verification_status == "disabled")
    errors = await _inspect(row, item)
    if not model or not errors:
        return None
    bp = await _repair(row, item, errors, model, usage)
    if not bp:
        item.update(state="failed", issues=["两次尝试后仍未通过原题一致性、结构或沙箱校验，原题未变。"])
    return bp


async def _publish(db: AsyncSession, item: dict, bp: KaratBlueprint) -> None:
    source = (await db.execute(
        select(KaratQuestionSet).where(KaratQuestionSet.id == item["id"], *_ELIGIBLE)
        .with_for_update().execution_options(populate_existing=True)
    )).scalar_one_or_none()
    if not source or _revision(source) != item["revision"]:
        item.update(state="skipped", issues=["修复期间题组已变更，未发布。请重新检查。"])
        return
    new = KaratQuestionSet(
        slug=f"ai-repair-{source.id}", title=source.title, domain=source.domain, level=source.level,
        template_type=source.template_type, created_by_user_id=source.created_by_user_id,
        verification_status=source.verification_status, is_seeded=False, blueprint_json=bp.model_dump(),
    )
    db.add(new)
    source.verification_status = "superseded"
    await db.flush()
    item.update(state="repaired", new_id=new.id, questions=len(bp.discussion_questions),
                parts=len(bp.coding_parts), issues=[])


async def _lock_task(db: AsyncSession, task_id: str) -> AITask | None:
    return (await db.execute(
        select(AITask).where(AITask.task_id == task_id, AITask.task_type == TASK_TYPE)
        .with_for_update().execution_options(populate_existing=True)
    )).scalar_one_or_none()


async def _save(
    db: AsyncSession, task_id: str, result: dict, *, item: dict | None = None,
    blueprint: KaratBlueprint | None = None, finished: bool = False,
) -> bool:
    task = await _lock_task(db, task_id)
    if not task or task.status != TaskStatus.PROCESSING:
        await db.rollback()
        return False
    if blueprint is not None and item is not None:
        await _publish(db, item, blueprint)
    task.result = deepcopy(result)
    if finished:
        task.status = TaskStatus.COMPLETED
    # Version switch and the corresponding success record must be committed together.
    await db.commit()
    return True


async def background_maintenance(task_id: str, ip: str, request_path: str) -> None:
    async with db_client.async_session() as db:
        try:
            task = await _lock_task(db, task_id)
            if not task or task.status != TaskStatus.PENDING:
                return
            task.status = TaskStatus.PROCESSING
            user_id, result = task.user_id, deepcopy(task.result)
            await db.commit()
            model = result["model_key"]
            selected = set(result["selected_ids"])
            for item in result["items"]:
                if item["id"] not in selected:
                    continue
                item["state"] = "repairing" if model else "checking"
                if not await _save(db, task_id, result):
                    return
                usage: list[int] = []
                try:
                    bp = await asyncio.wait_for(_process(db, item, model, usage), timeout=720)
                    if not await _save(db, task_id, result, item=item, blueprint=bp):
                        return
                except Exception as exc:
                    await db.rollback()
                    if isinstance(exc, SandboxUnavailableError):
                        item.update(state="blocked", issues=["代码沙箱不可用，请恢复后重新检查。"])
                    else:
                        logger.exception("Karat maintenance %s failed on set %s", task_id, item["id"])
                        item.update(state="failed" if model else "blocked",
                                    issues=["处理超时或发生异常，原题未变，请稍后重试。"])
                    item.pop("new_id", None)
                    if not await _save(db, task_id, result):
                        return
                finally:
                    if sum(usage) > 0:
                        await token_record_service.record_token_usage(
                            ip=ip, request_path=request_path, user_id=user_id, db=db,
                            token_count=sum(usage), model=model,
                        )
            await _save(db, task_id, result, finished=True)
        except Exception:
            logger.exception("Karat maintenance %s interrupted", task_id)
            await db.rollback()
            task = await _lock_task(db, task_id)
            if task and task.status in _RUNNING:
                task.status = TaskStatus.FAILED
                task.error_message = "任务中断，请重新检查。已完成的修复已保存。"
                await db.commit()
