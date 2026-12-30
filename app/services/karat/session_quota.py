"""Account-wide Karat creation limit and same-day, administrator-approved resets."""
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Literal
from zoneinfo import ZoneInfo

from sqlalchemy import and_, case, func, select, true
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import aliased

from app.core.config import settings
from app.models.karat import KaratQuotaResetRequest, KaratSession, KaratUserProfile
from app.models.user import User
from app.schemas.karat import KaratDailySessionQuota, KaratResetNotification, KaratResetRequestSummary
from app.schemas.karat_admin import KaratAdminResetItem, KaratAdminResetList
from app.services.karat.profile_service import AdminEnrichedProfileSummary, build_enriched_profile_map
from app.utils.alert_utils import send_email_alert


DAILY_SESSION_LIMIT = 5
DAY_ZONE = ZoneInfo("Asia/Shanghai")
_LOCK_NAMESPACE = 0x4B415254  # KART, separate from other PostgreSQL advisory locks.


class DailySessionLimitReached(ValueError):
    """No new sessions until approval or the next local calendar day."""


class KaratExamCreationBanned(PermissionError):
    """Account is prohibited from creating new Karat sessions; ongoing exams remain unaffected."""


async def is_user_exam_banned(db: AsyncSession, user_id: int) -> bool:
    return bool(
        await db.scalar(
            select(KaratUserProfile.is_exam_banned).where(KaratUserProfile.user_id == user_id)
        )
    )


async def _now_utc(db: AsyncSession) -> datetime:
    if db.get_bind().dialect.name == "postgresql":
        # now() is the transaction start, potentially before midnight or a lock wait.
        return (await db.execute(select(func.clock_timestamp()))).scalar_one().astimezone(timezone.utc)
    return datetime.now(timezone.utc)


async def _lock_account(db: AsyncSession, user_id: int) -> datetime:
    # Creation, application and review share this transaction lock. Read the clock
    # and the latest committed usage only after the previous transaction finishes.
    if db.get_bind().dialect.name == "postgresql":
        await db.execute(select(func.pg_advisory_xact_lock(_LOCK_NAMESPACE, user_id)))
    return await _now_utc(db)


def _day_start(now: datetime) -> datetime:
    return now.astimezone(DAY_ZONE).replace(hour=0, minute=0, second=0, microsecond=0)


def _usage_query(user_id: int, start: datetime):
    reset = start + timedelta(days=1)
    # Use an ID boundary instead of a timestamp so even creations in the same
    # microsecond as a review are counted correctly. Soft-deleted sessions count.
    boundary = select(func.coalesce(func.max(KaratQuotaResetRequest.approved_after_id), 0)).where(
        KaratQuotaResetRequest.user_id == user_id,
        KaratQuotaResetRequest.quota_date == start.date(),
        KaratQuotaResetRequest.status == "approved",
    ).scalar_subquery()
    return select(
        func.count().label("total"),
        func.count().filter(KaratSession.id > boundary).label("used"),
        func.coalesce(func.max(KaratSession.id), 0).label("last_id"),
    ).where(
        KaratSession.user_id == user_id,
        KaratSession.created_at >= start.astimezone(timezone.utc),
        KaratSession.created_at < reset.astimezone(timezone.utc),
    )


async def get_daily_session_quota(
    db: AsyncSession, user_id: int, *, now: datetime | None = None,
) -> KaratDailySessionQuota:
    start = _day_start(now or await _now_utc(db))
    today = start.date()
    # A review can commit during a refresh. Read the remaining count, request
    # and notification in one snapshot so their states cannot disagree.
    usage = _usage_query(user_id, start).subquery()
    requests = (
        select(KaratQuotaResetRequest).where(KaratQuotaResetRequest.user_id == user_id)
        .order_by(KaratQuotaResetRequest.id.desc()).limit(1)
    )
    latest_row = aliased(KaratQuotaResetRequest, requests.where(
        KaratQuotaResetRequest.quota_date == today,
    ).subquery())
    # Do not consume a notification on GET. Only the client displaying it acknowledges it.
    unread_row = aliased(KaratQuotaResetRequest, requests.where(
        KaratQuotaResetRequest.reviewed_at.is_not(None), KaratQuotaResetRequest.read_at.is_(None),
    ).subquery())
    banned_sub = (
        select(KaratUserProfile.is_exam_banned)
        .where(KaratUserProfile.user_id == user_id)
        .scalar_subquery()
    )
    used, is_banned, latest, unread = (await db.execute(
        select(usage.c.used, func.coalesce(banned_sub, False), latest_row, unread_row)
        .select_from(usage)
        .outerjoin(latest_row, true()).outerjoin(unread_row, true())
        .execution_options(populate_existing=True)
    )).one()
    notification = None
    if unread:
        if unread.status == "rejected":
            message = f"你在 {unread.quota_date} 提交的 Karat 开考额度重置申请未通过。"
        elif unread.quota_date == today:
            message = "申请已通过，今日 Karat 开考额度已重置。"
        else:
            message = f"你在 {unread.quota_date} 提交的 Karat 额度重置申请已通过，仅当日有效。"
        notification = KaratResetNotification(id=unread.id, status=unread.status, message=message)
    return KaratDailySessionQuota(
        limit=DAILY_SESSION_LIMIT,
        used=used,
        remaining=max(0, DAILY_SESSION_LIMIT - used),
        resets_at=start + timedelta(days=1),
        timezone=DAY_ZONE.key,
        is_exam_banned=bool(is_banned),
        latest_request=KaratResetRequestSummary.model_validate(latest, from_attributes=True) if latest else None,
        notification=notification,
    )


async def check_session_creation_quota(db: AsyncSession, user_id: int) -> datetime:
    """Serialize this account's check and insert until the caller commits or rolls back."""
    now = await _lock_account(db, user_id)
    if await is_user_exam_banned(db, user_id):
        raise KaratExamCreationBanned(
            "您的账号已被暂停创建新的 Karat 模拟考，正在进行的考试与历史报告不受影响。如有疑问请联系对接您的 SPM 或管理员。"
        )
    usage = (await db.execute(_usage_query(user_id, _day_start(now)))).one()
    if usage.used >= DAILY_SESSION_LIMIT:
        raise DailySessionLimitReached(
            f"今天的 {DAILY_SESSION_LIMIT} 次开考机会已用完，可申请重置或等到明天 00:00（北京时间）。"
        )
    return now


@dataclass(frozen=True)
class QuotaResetCreated:
    request_id: int
    user_id: int
    sessions_today: int
    created_at: datetime


def notify_quota_reset_requested(created: QuotaResetCreated, username: str) -> None:
    submitted = created.created_at.astimezone(DAY_ZONE)
    deadline = _day_start(submitted) + timedelta(days=1)
    cms_url = f"{settings.frontend_base_url.rstrip('/')}/cms/karat"
    name = " ".join(username.split())
    send_email_alert(
        f"{name}（用户 #{created.user_id}）申请重置今天的 Karat 开考额度。\n\n"
        f"申请编号 #{created.request_id}\n"
        f"申请时间 {submitted:%Y-%m-%d %H:%M:%S}（北京时间）\n"
        f"申请时当天已开考 {created.sessions_today} 场\n\n"
        f"请在 {deadline:%Y-%m-%d %H:%M}（北京时间）前，"
        f"到 CMS 的「Karat 洞察」中打开「额度重置申请」进行审批。\n{cms_url}",
        subject=f"【Karat】开考额度重置申请 #{created.request_id} 待审批",
    )


async def request_quota_reset(
    db: AsyncSession, user_id: int,
) -> tuple[KaratDailySessionQuota, QuotaResetCreated | None]:
    """Only the transaction that inserts a new request returns a notification event."""
    now = await _lock_account(db, user_id)
    if await is_user_exam_banned(db, user_id):
        raise KaratExamCreationBanned("当前账号已暂停创建新考试，无法申请重置开考额度。")
    start = _day_start(now)
    usage = (await db.execute(_usage_query(user_id, start))).one()
    if usage.used < DAILY_SESSION_LIMIT:
        raise ValueError("今天还有开考机会，用完后再申请重置。")
    pending = await db.execute(select(KaratQuotaResetRequest.id).where(
        KaratQuotaResetRequest.user_id == user_id,
        KaratQuotaResetRequest.quota_date == start.date(),
        KaratQuotaResetRequest.status == "pending",
    ))
    created = None
    if pending.scalar_one_or_none() is None:
        row = KaratQuotaResetRequest(
            user_id=user_id, quota_date=start.date(), sessions_today=usage.total, created_at=now,
        )
        db.add(row)
        await db.flush()
        created = QuotaResetCreated(row.id, user_id, usage.total, now)
    quota = await get_daily_session_quota(db, user_id, now=now)
    await db.commit()
    return quota, created


async def review_quota_reset(
    db: AsyncSession, request_id: int, reviewer_id: int, decision: Literal["approved", "rejected"],
) -> None:
    stmt = select(KaratQuotaResetRequest).where(KaratQuotaResetRequest.id == request_id)
    user_id = (await db.execute(stmt.with_only_columns(KaratQuotaResetRequest.user_id))).scalar_one_or_none()
    if user_id is None:
        raise LookupError("额度重置申请不存在。")
    now = await _lock_account(db, user_id)
    row = (await db.execute(stmt.with_for_update().execution_options(populate_existing=True))).scalar_one_or_none()
    if not row or row.status != "pending":
        raise ValueError("这条申请已处理，请刷新列表。")
    if row.quota_date != now.astimezone(DAY_ZONE).date():
        raise ValueError("该申请已跨日失效，今天的开考额度不受影响。")
    if decision == "approved":
        if await is_user_exam_banned(db, user_id):
            raise ValueError("该考生已被禁止创建新考试，请先解除禁考后再重置额度。")
        usage = (await db.execute(_usage_query(user_id, _day_start(now)))).one()
        if usage.used < DAILY_SESSION_LIMIT:
            raise ValueError("该账号仍有开考额度，请刷新后再试。")
        row.approved_after_id = usage.last_id
    row.status = decision
    row.reviewed_by = reviewer_id
    row.reviewed_at = now
    await db.commit()


async def acknowledge_quota_review(db: AsyncSession, user_id: int, request_id: int) -> None:
    row = (await db.execute(select(KaratQuotaResetRequest).where(
        KaratQuotaResetRequest.id == request_id,
        KaratQuotaResetRequest.user_id == user_id,
        KaratQuotaResetRequest.reviewed_at.is_not(None),
    ).with_for_update())).scalar_one_or_none()
    if not row:
        raise LookupError("审批消息不存在。")
    if row.read_at is None:
        row.read_at = await _now_utc(db)
    await db.commit()


async def list_quota_resets(
    db: AsyncSession, status: str, page: int, page_size: int,
) -> KaratAdminResetList:
    today = (await _now_utc(db)).astimezone(DAY_ZONE).date()
    req = KaratQuotaResetRequest
    pending = and_(req.status == "pending", req.quota_date == today)
    # Pending requests expire at local midnight, without a background job or a write on GET.
    expired = and_(req.status == "pending", req.quota_date != today)
    filters = {"pending": pending, "expired": expired, "all": True}
    match = filters.get(status, req.status == status)
    pending_count, total = (await db.execute(
        select(func.count().filter(pending), func.count().filter(match)).select_from(req)
    )).one()
    reviewer = aliased(User)
    rows = (await db.execute(
        select(
            req.id, req.user_id, User.username, User.email, req.quota_date, req.sessions_today,
            case((expired, "expired"), else_=req.status).label("status"),
            req.created_at, req.reviewed_at, reviewer.username.label("reviewer_username"),
        ).select_from(req)
        .join(User, User.id == req.user_id).outerjoin(reviewer, reviewer.id == req.reviewed_by)
        .where(match)
        .order_by(req.id.asc() if status == "pending" else req.id.desc())
        .offset((page - 1) * page_size).limit(page_size)
    )).mappings().all()
    profiles = await build_enriched_profile_map(db, (row["user_id"] for row in rows), for_admin=True)
    items: list[KaratAdminResetItem] = []
    for row in rows:
        profile = profiles.get(row["user_id"]) or AdminEnrichedProfileSummary()
        items.append(
            KaratAdminResetItem(
                **row,
                real_name=profile.real_name,
                employee_id=profile.employee_id,
                department_name=profile.department_name,
                spm_display_name=profile.spm_display_name,
                is_exam_banned=bool(getattr(profile, "is_exam_banned", False)),
            )
        )
    return KaratAdminResetList(
        items=items,
        pending_count=pending_count, total=total, page=page, page_size=page_size,
    )
