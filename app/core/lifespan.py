from contextlib import asynccontextmanager
from fastapi import FastAPI

from app.clients.gemini import init_gemini_client
from app.clients.openai import init_openai_client, close_openai_client
from app.clients.xpc_openai import init_xpc_openai_client, close_xpc_openai_client
from app.clients.ff14 import close_ff14_client, init_ff14_client
from app.clients.ff14_v2 import close_ff14_v2_client, init_ff14_v2_client
from app.clients.piston import close_piston_client, init_piston_client
from app.core.config import settings
from app.clients.db import init_db, close_db
from app.clients.redis_client import init_redis, close_redis
from app.clients.openrouter import init_openrouter_client
from app.services.fxcm_market_sync import fxcm_market_sync_scheduler


@asynccontextmanager
async def lifespan(app: FastAPI):
    # ===== startup =====
    init_gemini_client()
    print("✅ Gemini client initialized")
    init_openai_client()
    print("✅ OpenAI client initialized")
    if init_xpc_openai_client():
        print("✅ Karat XPC GPT client initialized")
    else:
        print("⚠️ Karat XPC GPT client skipped (xpc_base_url / xpc_api_key not set)")
    init_openrouter_client()
    print("✅ OpenRouter client initialized")
    init_ff14_client()
    print("✅ FF Logs client initialized")
    init_ff14_v2_client()
    print("✅ FF Logs V2 client initialized")
    init_piston_client()
    print("✅ Karat Piston sandbox client initialized")
    # 初始化数据库（如果配置了 DATABASE_URL ）
    if settings.database_url_async:
        init_db(settings.database_url_async)
        print("✅ Database engine initialized")
    # 初始化 Redis（如果配置了）
    if settings.redis_host:
        try:
            await init_redis()
        except Exception:
            print("⚠️ Redis init failed, continuing startup")

    # FXCM 历史数据定时采集不随服务启动，由 sync-status 页面手动开启。

    yield

    if fxcm_market_sync_scheduler.is_running():
        try:
            await fxcm_market_sync_scheduler.stop()
            print("🛑 FXCM market sync scheduler stopped")
        except Exception:
            pass

    # ===== shutdown =====
    await close_openai_client()
    await close_xpc_openai_client()
    # 关闭数据库连接
    try:
        await close_db()
        print("🛑 Database engine disposed")
    except Exception:
        pass

    # 关闭 Redis
    try:
        await close_redis()
        print("🛑 Redis connection closed")
    except Exception:
        pass

    try:
        await close_ff14_client()
        print("🛑 FF Logs client closed")
    except Exception:
        pass

    try:
        await close_ff14_v2_client()
        print("🛑 FF Logs V2 client closed")
    except Exception:
        pass

    try:
        await close_piston_client()
        print("🛑 Karat Piston sandbox client closed")
    except Exception:
        pass

    print("👋 Application shutdown")
