"""Account-wide Karat creation limit, counted from committed session records."""
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.karat import KaratSession
from app.schemas.karat import KaratDailySessionQuota


DAILY_SESSION_LIMIT = 5
_DAY_ZONE = ZoneInfo("Asia/Shanghai")
_LOCK_NAMESPACE = 0x4B415254  # KART, separate from other PostgreSQL advisory locks.


class DailySessionLimitReached(ValueError):
    """No new sessions until the next local calendar day."""


async def _now_utc(db: AsyncSession) -> datetime:
    if db.get_bind().dialect.name == "postgresql":
        # now() is the transaction start, potentially before midnight or a lock wait.
        return (await db.execute(select(func.clock_timestamp()))).scalar_one().astimezone(timezone.utc)
    return datetime.now(timezone.utc)


async def get_daily_session_quota(
    db: AsyncSession, user_id: int, *, now: datetime | None = None,
) -> KaratDailySessionQuota:
    now = now or await _now_utc(db)
    start = now.astimezone(_DAY_ZONE).replace(hour=0, minute=0, second=0, microsecond=0)
    reset = start + timedelta(days=1)
    # Count every creation, even unstarted, abandoned or soft-deleted sessions.
    statement = select(func.count()).select_from(KaratSession).where(
        KaratSession.user_id == user_id,
        KaratSession.created_at >= start.astimezone(timezone.utc),
        KaratSession.created_at < reset.astimezone(timezone.utc),
    )
    used = (await db.execute(statement)).scalar_one()
    return KaratDailySessionQuota(
        limit=DAILY_SESSION_LIMIT,
        used=used,
        remaining=max(0, DAILY_SESSION_LIMIT - used),
        resets_at=reset,
        timezone=_DAY_ZONE.key,
    )


async def check_session_creation_quota(db: AsyncSession, user_id: int) -> datetime:
    """Serialize this account's check and insert until the caller commits or rolls back."""
    if db.get_bind().dialect.name == "postgresql":
        # Count in a separate statement so READ COMMITTED sees the previous holder's insert.
        await db.execute(select(func.pg_advisory_xact_lock(_LOCK_NAMESPACE, user_id)))
    now = await _now_utc(db)
    quota = await get_daily_session_quota(db, user_id, now=now)
    if not quota.remaining:
        raise DailySessionLimitReached(
            f"今天的 {quota.limit} 次开考机会已用完，明天 00:00（北京时间）恢复。"
        )
    return now
