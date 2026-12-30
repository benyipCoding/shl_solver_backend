"""Optional Karat profiles and company/department management."""
from __future__ import annotations

import re
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from typing import Iterable, Literal

from sqlalchemy import delete, desc, func, or_, select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import aliased

from app.models.karat import (
    KaratDepartment,
    KaratExamBanLog,
    KaratPhase,
    KaratSession,
    KaratUserProfile,
)
from app.models.user import User
from app.schemas.karat import (
    KaratDepartmentOption,
    KaratProfileOverviewResponse,
    KaratSpmOption,
    KaratUserProfileData,
    KaratUserProfileUpdatePayload,
)
from app.schemas.karat_admin import (
    KaratAdminBannedUserItem,
    KaratAdminDepartmentCreateRequest,
    KaratAdminDepartmentItem,
    KaratAdminDepartmentUpdateRequest,
    KaratAdminExamBanAuditListResponse,
    KaratAdminExamBanLogItem,
    KaratAdminExamBanUpdateRequest,
    KaratAdminFilterOptionsResponse,
    KaratAdminProfileModalResponse,
    KaratAdminSpmFilterOption,
    KaratAdminUserExamBanDetailResponse,
)

_EXAM_LOCK_NAMESPACE = 0x4B415254  # KART, shared with session_quota to serialize ban & create_session.
_TERMINAL_PHASES = (KaratPhase.COMPLETED.value, KaratPhase.ABANDONED.value)


@dataclass
class EnrichedProfileSummary:
    real_name: str | None = None
    phone: str | None = None
    employee_id: str | None = None
    department_id: int | None = None
    department_name: str | None = None
    spm_user_id: int | None = None
    spm_display_name: str | None = None


@dataclass
class AdminEnrichedProfileSummary(EnrichedProfileSummary):
    is_exam_banned: bool = False
    exam_ban_reason: str | None = None
    exam_banned_at: datetime | None = None
    exam_banned_by_user_id: int | None = None
    exam_banned_by_name: str | None = None


def _clean_optional_str(value: str | None) -> str | None:
    return (value or "").strip() or None


def format_person_display_name(
    username: str, real_name: str | None = None, employee_id: str | None = None,
) -> str:
    base = _clean_optional_str(real_name) or username
    return f"{base} ({employee_id})" if employee_id else base


def _public_spm_username(user_id: int, username: str) -> str:
    # An account name can itself be an email address or a phone number.
    if "@" in username or re.fullmatch(r"\+?[\d\s().-]{7,}", username):
        return f"SPM #{user_id}"
    return username


async def build_enriched_profile_map(
    db: AsyncSession,
    user_ids: Iterable[int],
    *,
    for_admin: bool = False,
) -> dict[int, EnrichedProfileSummary]:
    """Resolve candidates, their departments and direct supervisors in one query."""
    ids = set(user_ids)
    if not ids:
        return {}

    spm = aliased(KaratUserProfile)
    if not for_admin:
        rows = await db.execute(
            select(
                KaratUserProfile, KaratDepartment.name,
                User.username, spm.real_name, spm.employee_id,
            )
            .select_from(KaratUserProfile)
            .outerjoin(KaratDepartment, KaratDepartment.id == KaratUserProfile.department_id)
            .outerjoin(User, User.id == KaratUserProfile.spm_user_id)
            .outerjoin(spm, spm.user_id == User.id)
            .where(KaratUserProfile.user_id.in_(ids))
        )
        result: dict[int, EnrichedProfileSummary] = {}
        for profile, department_name, username, spm_name, spm_employee_id in rows:
            display_name = None
            if username is not None:
                display_name = format_person_display_name(
                    _public_spm_username(profile.spm_user_id, username), spm_name, spm_employee_id,
                )
            result[profile.user_id] = EnrichedProfileSummary(
                real_name=profile.real_name,
                phone=profile.phone,
                employee_id=profile.employee_id,
                department_id=profile.department_id,
                department_name=department_name,
                spm_user_id=profile.spm_user_id,
                spm_display_name=display_name,
            )
        return result

    banner_user = aliased(User)
    banner_profile = aliased(KaratUserProfile)
    rows = await db.execute(
        select(
            KaratUserProfile,
            KaratDepartment.name,
            User.username,
            spm.real_name,
            spm.employee_id,
            banner_user.username,
            banner_profile.real_name,
            banner_profile.employee_id,
        )
        .select_from(KaratUserProfile)
        .outerjoin(KaratDepartment, KaratDepartment.id == KaratUserProfile.department_id)
        .outerjoin(User, User.id == KaratUserProfile.spm_user_id)
        .outerjoin(spm, spm.user_id == User.id)
        .outerjoin(banner_user, banner_user.id == KaratUserProfile.exam_banned_by_id)
        .outerjoin(banner_profile, banner_profile.user_id == banner_user.id)
        .where(KaratUserProfile.user_id.in_(ids))
    )
    admin_result: dict[int, EnrichedProfileSummary] = {}
    for (
        profile,
        department_name,
        username,
        spm_name,
        spm_employee_id,
        banner_username,
        banner_real_name,
        banner_employee_id,
    ) in rows:
        display_name = None
        if username is not None:
            display_name = format_person_display_name(
                _public_spm_username(profile.spm_user_id, username), spm_name, spm_employee_id,
            )
        banned_by_name = None
        if profile.is_exam_banned:
            banned_by_name = (
                format_person_display_name(banner_username, banner_real_name, banner_employee_id)
                if banner_username is not None
                else "管理员"
            )
        admin_result[profile.user_id] = AdminEnrichedProfileSummary(
            real_name=profile.real_name,
            phone=profile.phone,
            employee_id=profile.employee_id,
            department_id=profile.department_id,
            department_name=department_name,
            spm_user_id=profile.spm_user_id,
            spm_display_name=display_name,
            is_exam_banned=bool(profile.is_exam_banned),
            exam_ban_reason=profile.exam_ban_reason if profile.is_exam_banned else None,
            exam_banned_at=profile.exam_banned_at if profile.is_exam_banned else None,
            exam_banned_by_user_id=profile.exam_banned_by_id if profile.is_exam_banned else None,
            exam_banned_by_name=banned_by_name,
        )
    return admin_result


async def _build_user_profile_data(db: AsyncSession, user: User) -> KaratUserProfileData:
    profiles = await build_enriched_profile_map(db, [user.id])
    return KaratUserProfileData(
        user_id=user.id,
        username=user.username,
        email=user.email,
        is_karat_admin=bool(getattr(user, "is_karat_admin", False)),
        is_superuser=bool(getattr(user, "is_superuser", False)),
        **asdict(profiles.get(user.id) or EnrichedProfileSummary()),
    )


async def _profile_user(
    db: AsyncSession, target_user_id: int, actor_id: int | None, *, for_update: bool = False,
) -> User:
    # Karat CMS access does not grant access to arbitrary accounts on the site.
    stmt = select(User).where(User.id == target_user_id)
    if target_user_id != actor_id:
        stmt = stmt.where(or_(
            User.is_karat_admin.is_(True),
            select(KaratSession.id).where(KaratSession.user_id == User.id).exists(),
            select(KaratUserProfile.id).where(KaratUserProfile.user_id == User.id).exists(),
            select(KaratUserProfile.id).where(KaratUserProfile.spm_user_id == User.id).exists(),
        ))
    if for_update:
        # Serialize the first insert even when the user has no profile yet.
        stmt = stmt.with_for_update(key_share=True)
    user = (await db.execute(stmt)).scalar_one_or_none()
    if user is None:
        raise LookupError("未找到该 Karat 用户")
    return user


async def list_selectable_spms(
    db: AsyncSession,
    *,
    exclude_user_id: int,
    include_user_id: int | None = None,
    for_admin: bool = False,
) -> list[KaratSpmOption]:
    """An existing assignment may be retained even if the role was later revoked."""
    eligible = User.is_active.is_(True) & User.is_karat_admin.is_(True)
    if include_user_id is not None:
        eligible = or_(eligible, User.id == include_user_id)
    rows = await db.execute(
        select(
            User.id, User.username, KaratUserProfile.real_name,
            KaratUserProfile.employee_id, KaratDepartment.name,
        )
        .outerjoin(KaratUserProfile, KaratUserProfile.user_id == User.id)
        .outerjoin(KaratDepartment, KaratDepartment.id == KaratUserProfile.department_id)
        .where(eligible, User.id != exclude_user_id)
    )
    items = []
    for uid, username, name, employee_id, department_name in rows:
        if not for_admin:
            username = _public_spm_username(uid, username)
        items.append(KaratSpmOption(
            user_id=uid,
            display_name=format_person_display_name(username, name, employee_id),
            username=username,
            real_name=name,
            employee_id=employee_id,
            department_name=department_name if for_admin else None,
        ))
    return sorted(items, key=lambda x: (not x.real_name, x.display_name.lower(), x.user_id))


async def get_candidate_profile_overview(
    db: AsyncSession,
    current_user: User,
    *,
    include_options: bool = True,
) -> KaratProfileOverviewResponse:
    profile = await _build_user_profile_data(db, current_user)
    if not include_options:
        return KaratProfileOverviewResponse(profile=profile)
    departments = await db.execute(
        select(KaratDepartment.id, KaratDepartment.name)
        .where(or_(KaratDepartment.is_active.is_(True), KaratDepartment.id == profile.department_id))
        .order_by(KaratDepartment.sort_order, KaratDepartment.id)
    )
    return KaratProfileOverviewResponse(
        profile=profile,
        departments=[KaratDepartmentOption(id=uid, name=name) for uid, name in departments],
        spms=await list_selectable_spms(
            db, exclude_user_id=profile.user_id, include_user_id=profile.spm_user_id,
        ),
    )


async def upsert_karat_user_profile(
    db: AsyncSession,
    target_user_id: int,
    payload: KaratUserProfileUpdatePayload,
    *,
    admin_user_id: int | None = None,
) -> KaratUserProfileData:
    actor_id = target_user_id if admin_user_id is None else admin_user_id
    user = await _profile_user(db, target_user_id, actor_id, for_update=True)
    existing = (await db.execute(
        select(KaratUserProfile).where(KaratUserProfile.user_id == target_user_id)
    )).scalar_one_or_none()

    # Omitted values survive partial edits. Explicit nulls clear the corresponding fields.
    changes = payload.model_dump(exclude_unset=True)
    for key in ("real_name", "phone", "employee_id"):
        if key in changes:
            changes[key] = _clean_optional_str(changes[key])

    spm_id = payload.spm_user_id
    if spm_id is not None and spm_id != getattr(existing, "spm_user_id", None):
        if spm_id == target_user_id:
            raise ValueError("不能将自己设置为直属上级 (SPM)")
        spm = await db.get(User, spm_id)
        if not spm or not spm.is_active or not spm.is_karat_admin:
            raise ValueError("请选择有效的 Karat 管理员作为直属上级")

    dept_id = payload.department_id
    if dept_id is not None and dept_id != getattr(existing, "department_id", None):
        department = await db.get(KaratDepartment, dept_id)
        if not department or not department.is_active:
            raise ValueError("所选部门不存在或已停用，请重新选择")

    if existing is not None:
        for field, value in changes.items():
            setattr(existing, field, value)
    elif any(changes.values()):
        db.add(KaratUserProfile(user_id=target_user_id, **changes))

    await db.flush()
    response = await _build_user_profile_data(db, user)
    await db.commit()
    return response


def _department_item(row: KaratDepartment, count: int) -> KaratAdminDepartmentItem:
    return KaratAdminDepartmentItem(
        id=row.id,
        name=row.name,
        description=row.description,
        sort_order=row.sort_order,
        is_active=row.is_active,
        member_count=count,
        created_at=row.created_at,
        updated_at=row.updated_at,
    )


async def list_departments(
    db: AsyncSession,
    *,
    include_inactive: bool = True,
    include_department_id: int | None = None,
) -> list[KaratAdminDepartmentItem]:
    stmt = (
        select(KaratDepartment, func.count(KaratUserProfile.id))
        .outerjoin(KaratUserProfile, KaratUserProfile.department_id == KaratDepartment.id)
        .group_by(KaratDepartment.id)
        .order_by(KaratDepartment.sort_order, KaratDepartment.id)
    )
    if not include_inactive:
        stmt = stmt.where(or_(
            KaratDepartment.is_active.is_(True), KaratDepartment.id == include_department_id,
        ))
    return [_department_item(row, count) for row, count in await db.execute(stmt)]


async def _save_department(
    db: AsyncSession, row: KaratDepartment,
) -> KaratAdminDepartmentItem:
    name = row.name.strip()
    if not name:
        raise ValueError("部门名称不能为空")
    row.name = name
    row.description = _clean_optional_str(row.description)
    db.add(row)
    try:
        # The unique index on lower(name) also protects simultaneous admin edits.
        await db.commit()
    except IntegrityError as exc:
        await db.rollback()
        if getattr(exc.orig, "sqlstate", None) == "23505" or "UNIQUE" in str(exc.orig):
            raise ValueError(f"部门「{name}」已存在") from exc
        raise
    await db.refresh(row)
    count = await db.scalar(
        select(func.count(KaratUserProfile.id)).where(KaratUserProfile.department_id == row.id)
    )
    return _department_item(row, count)


async def create_department(
    db: AsyncSession,
    payload: KaratAdminDepartmentCreateRequest,
) -> KaratAdminDepartmentItem:
    return await _save_department(db, KaratDepartment(**payload.model_dump()))


async def update_department(
    db: AsyncSession,
    dept_id: int,
    payload: KaratAdminDepartmentUpdateRequest,
) -> KaratAdminDepartmentItem:
    row = await db.get(KaratDepartment, dept_id)
    if row is None:
        raise LookupError("部门不存在")
    for field, value in payload.model_dump(exclude_unset=True).items():
        if value is not None or field == "description":
            setattr(row, field, value)
    return await _save_department(db, row)


async def delete_department(db: AsyncSession, dept_id: int) -> dict[str, int | bool]:
    if await db.get(KaratDepartment, dept_id) is None:
        raise LookupError("部门不存在")

    # Keep candidates and their SPM assignments, including in SQLite without FK enforcement.
    await db.execute(
        update(KaratUserProfile)
        .where(KaratUserProfile.department_id == dept_id)
        .values(department_id=None)
    )
    await db.execute(delete(KaratDepartment).where(KaratDepartment.id == dept_id))
    await db.commit()
    return {"deleted": True, "id": dept_id}


async def get_admin_filter_options(
    db: AsyncSession,
    current_user: User,
) -> KaratAdminFilterOptionsResponse:
    counts = (
        select(KaratUserProfile.spm_user_id, func.count().label("members"))
        .where(KaratUserProfile.spm_user_id.is_not(None))
        .group_by(KaratUserProfile.spm_user_id)
        .subquery()
    )
    rows = await db.execute(
        select(
            User.id, User.username, User.is_karat_admin, KaratUserProfile.real_name,
            KaratUserProfile.employee_id, KaratDepartment.name, counts.c.members,
        )
        .select_from(User)
        .outerjoin(KaratUserProfile, KaratUserProfile.user_id == User.id)
        .outerjoin(KaratDepartment, KaratDepartment.id == KaratUserProfile.department_id)
        .outerjoin(counts, counts.c.spm_user_id == User.id)
        .where(or_(
            User.is_active.is_(True) & User.is_karat_admin.is_(True),
            counts.c.members.is_not(None),
        ))
    )
    spms = [
        KaratAdminSpmFilterOption(
            user_id=uid,
            display_name=format_person_display_name(username, name, employee_id),
            username=username,
            real_name=name,
            employee_id=employee_id,
            department_name=department_name,
            subordinate_count=count or 0,
            is_karat_admin=is_admin,
        )
        for uid, username, is_admin, name, employee_id, department_name, count in rows
    ]
    spms.sort(key=lambda x: (
        -x.subordinate_count, not x.real_name, x.display_name.lower(), x.user_id,
    ))
    banned_count = await db.scalar(
        select(func.count(KaratUserProfile.id)).where(KaratUserProfile.is_exam_banned.is_(True))
    )
    return KaratAdminFilterOptionsResponse(
        current_admin=await _build_user_profile_data(db, current_user),
        spms=spms,
        departments=await list_departments(db),
        banned_users_count=int(banned_count or 0),
    )


async def _lock_exam_account(db: AsyncSession, user_id: int) -> datetime:
    if db.get_bind().dialect.name == "postgresql":
        await db.execute(select(func.pg_advisory_xact_lock(_EXAM_LOCK_NAMESPACE, user_id)))
        return (await db.execute(select(func.clock_timestamp()))).scalar_one().astimezone(timezone.utc)
    return datetime.now(timezone.utc)


async def _session_counts_map(
    db: AsyncSession, user_ids: Iterable[int],
) -> dict[int, tuple[int, int]]:
    ids = set(user_ids)
    if not ids:
        return {}
    rows = await db.execute(
        select(
            KaratSession.user_id,
            func.count(KaratSession.id),
            func.count(KaratSession.id).filter(KaratSession.phase.not_in(_TERMINAL_PHASES)),
        )
        .where(KaratSession.user_id.in_(ids))
        .group_by(KaratSession.user_id)
    )
    return {uid: (int(total or 0), int(active or 0)) for uid, total, active in rows}


def _build_banned_user_item(
    user_id: int,
    user: User | None,
    profile: AdminEnrichedProfileSummary | None,
    counts: tuple[int, int],
) -> KaratAdminBannedUserItem:
    summary = profile or AdminEnrichedProfileSummary()
    return KaratAdminBannedUserItem(
        user_id=user_id,
        username=user.username if user else f"User#{user_id}",
        email=user.email if user else "-",
        **asdict(summary),
        total_sessions=counts[0],
        active_sessions=counts[1],
    )


async def _enrich_ban_log_items(
    db: AsyncSession, log_rows: list[KaratExamBanLog],
) -> list[KaratAdminExamBanLogItem]:
    if not log_rows:
        return []
    target_ids = {row.target_user_id for row in log_rows}
    operator_ids = {row.operator_user_id for row in log_rows if row.operator_user_id is not None}
    all_user_ids = target_ids | operator_ids
    users = {
        u.id: u
        for u in (await db.execute(select(User).where(User.id.in_(all_user_ids)))).scalars().all()
    }
    profiles = await build_enriched_profile_map(db, all_user_ids, for_admin=True)

    items: list[KaratAdminExamBanLogItem] = []
    for row in log_rows:
        t_user = users.get(row.target_user_id)
        t_prof = profiles.get(row.target_user_id) or AdminEnrichedProfileSummary()
        op_display = row.operator_name_snapshot
        if row.operator_user_id is not None and row.operator_user_id in users:
            op_user = users[row.operator_user_id]
            op_prof = profiles.get(row.operator_user_id)
            op_display = format_person_display_name(
                op_user.username,
                op_prof.real_name if op_prof else None,
                op_prof.employee_id if op_prof else None,
            )
        op_role: Literal["superuser", "karat_admin"] = (
            "superuser" if row.operator_role_snapshot == "superuser" else "karat_admin"
        )
        items.append(
            KaratAdminExamBanLogItem(
                id=row.id,
                target_user_id=row.target_user_id,
                target_username=t_user.username if t_user else f"User#{row.target_user_id}",
                target_email=t_user.email if t_user else "-",
                target_real_name=t_prof.real_name,
                target_phone=t_prof.phone,
                target_employee_id=t_prof.employee_id,
                target_department_name=t_prof.department_name,
                target_spm_display_name=t_prof.spm_display_name,
                operator_user_id=row.operator_user_id,
                operator_display_name=op_display,
                operator_role=op_role,
                action="ban" if row.action == "ban" else "unban",
                reason=row.reason,
                created_at=row.created_at,
            )
        )
    return items


async def get_user_exam_ban_detail(
    db: AsyncSession,
    target_user_id: int,
    *,
    actor: User,
) -> KaratAdminUserExamBanDetailResponse:
    target = await _profile_user(db, target_user_id, actor.id)
    profiles = await build_enriched_profile_map(db, [target_user_id], for_admin=True)
    counts = await _session_counts_map(db, [target_user_id])
    prof = profiles.get(target_user_id)
    admin_prof = prof if isinstance(prof, AdminEnrichedProfileSummary) else None
    log_rows = list(
        (
            await db.execute(
                select(KaratExamBanLog)
                .where(KaratExamBanLog.target_user_id == target_user_id)
                .order_by(desc(KaratExamBanLog.id))
                .limit(50)
            )
        )
        .scalars()
        .all()
    )
    return KaratAdminUserExamBanDetailResponse(
        candidate=_build_banned_user_item(
            target_user_id, target, admin_prof, counts.get(target_user_id, (0, 0)),
        ),
        logs=await _enrich_ban_log_items(db, log_rows),
    )


async def set_user_exam_ban(
    db: AsyncSession,
    target_user_id: int,
    payload: KaratAdminExamBanUpdateRequest,
    *,
    actor: User,
) -> KaratAdminUserExamBanDetailResponse:
    if target_user_id == actor.id:
        raise ValueError("不能禁止或修改自己的开考权限")
    now = await _lock_exam_account(db, target_user_id)
    target = await _profile_user(db, target_user_id, actor.id, for_update=True)
    if target.is_superuser:
        raise PermissionError("不能禁止超级管理员创建考试")
    if getattr(target, "is_karat_admin", False) and not actor.is_superuser:
        raise PermissionError("仅超级管理员可修改其他 Karat 管理员的开考限制")

    existing = (
        await db.execute(select(KaratUserProfile).where(KaratUserProfile.user_id == target_user_id))
    ).scalar_one_or_none()
    actor_profile = (
        await db.execute(select(KaratUserProfile).where(KaratUserProfile.user_id == actor.id))
    ).scalar_one_or_none()
    op_name = format_person_display_name(
        actor.username,
        getattr(actor_profile, "real_name", None),
        getattr(actor_profile, "employee_id", None),
    )
    op_role = "superuser" if actor.is_superuser else "karat_admin"
    reason = _clean_optional_str(payload.reason)
    was_banned = bool(existing and existing.is_exam_banned)
    prev_reason = getattr(existing, "exam_ban_reason", None) if was_banned else None

    if payload.banned:
        if existing is None:
            existing = KaratUserProfile(user_id=target_user_id)
            db.add(existing)
        if not was_banned or reason != prev_reason:
            existing.is_exam_banned = True
            existing.exam_ban_reason = reason
            existing.exam_banned_at = now
            existing.exam_banned_by_id = actor.id
            db.add(
                KaratExamBanLog(
                    target_user_id=target_user_id,
                    operator_user_id=actor.id,
                    operator_name_snapshot=op_name,
                    operator_role_snapshot=op_role,
                    action="ban",
                    reason=reason,
                    created_at=now,
                )
            )
    elif was_banned and existing is not None:
        existing.is_exam_banned = False
        existing.exam_ban_reason = None
        existing.exam_banned_at = None
        existing.exam_banned_by_id = None
        db.add(
            KaratExamBanLog(
                target_user_id=target_user_id,
                operator_user_id=actor.id,
                operator_name_snapshot=op_name,
                operator_role_snapshot=op_role,
                action="unban",
                reason=reason,
                created_at=now,
            )
        )

    await db.flush()
    detail = await get_user_exam_ban_detail(db, target_user_id, actor=actor)
    await db.commit()
    return detail


async def list_exam_ban_audit(
    db: AsyncSession,
    *,
    view: Literal["banned", "logs"] = "banned",
    page: int = 1,
    page_size: int = 20,
) -> KaratAdminExamBanAuditListResponse:
    banned_count = int(
        await db.scalar(
            select(func.count(KaratUserProfile.id)).where(KaratUserProfile.is_exam_banned.is_(True))
        )
        or 0
    )
    if view == "banned":
        rows = list(
            (
                await db.execute(
                    select(KaratUserProfile.user_id, User)
                    .join(User, User.id == KaratUserProfile.user_id)
                    .where(KaratUserProfile.is_exam_banned.is_(True))
                    .order_by(desc(KaratUserProfile.exam_banned_at), desc(KaratUserProfile.id))
                    .offset((page - 1) * page_size)
                    .limit(page_size)
                )
            ).all()
        )
        uids = [uid for uid, _ in rows]
        profiles = await build_enriched_profile_map(db, uids, for_admin=True)
        counts = await _session_counts_map(db, uids)
        banned_users = [
            _build_banned_user_item(
                uid,
                user,
                profiles.get(uid) if isinstance(profiles.get(uid), AdminEnrichedProfileSummary) else None,
                counts.get(uid, (0, 0)),
            )
            for uid, user in rows
        ]
        return KaratAdminExamBanAuditListResponse(
            banned_count=banned_count,
            banned_users=banned_users,
            total=banned_count,
            page=page,
            page_size=page_size,
        )

    total_logs = int(await db.scalar(select(func.count(KaratExamBanLog.id))) or 0)
    log_rows = list(
        (
            await db.execute(
                select(KaratExamBanLog)
                .order_by(desc(KaratExamBanLog.id))
                .offset((page - 1) * page_size)
                .limit(page_size)
            )
        )
        .scalars()
        .all()
    )
    return KaratAdminExamBanAuditListResponse(
        banned_count=banned_count,
        logs=await _enrich_ban_log_items(db, log_rows),
        total=total_logs,
        page=page,
        page_size=page_size,
    )


async def get_admin_profile_modal_data(
    db: AsyncSession,
    target_user_id: int,
    *,
    admin_user_id: int | None = None,
) -> KaratAdminProfileModalResponse:
    user = await _profile_user(db, target_user_id, admin_user_id)
    profile = await _build_user_profile_data(db, user)
    return KaratAdminProfileModalResponse(
        profile=profile,
        departments=await list_departments(
            db, include_inactive=False, include_department_id=profile.department_id,
        ),
        spms=await list_selectable_spms(
            db, exclude_user_id=user.id, include_user_id=profile.spm_user_id, for_admin=True,
        ),
    )
