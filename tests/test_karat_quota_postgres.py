"""Set KARAT_TEST_DATABASE_URL to an isolated PostgreSQL database to test concurrent starts."""
import asyncio
import os
from types import SimpleNamespace
import unittest
from unittest.mock import patch
import uuid

from fastapi import FastAPI, Request
from httpx import ASGITransport, AsyncClient
from sqlalchemy import func, select
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from sqlalchemy.schema import CreateSchema, DropSchema

from app.clients.db import get_db
from app.depends.jwt_guard import verify_user
from app.models.base import Base
from app.models.karat import KaratQuestionSet, KaratSession, KaratTranscriptTurn
from app.router.karat import router
from app.services.karat.seed_data_v1 import PYTHON_SETS


@unittest.skipUnless(os.getenv("KARAT_TEST_DATABASE_URL"), "isolated PostgreSQL URL required")
class KaratPostgresQuotaTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        schema = f"karat_quota_test_{uuid.uuid4().hex}"
        url = make_url(os.environ["KARAT_TEST_DATABASE_URL"]).set(drivername="postgresql+asyncpg")
        engine = create_async_engine(url, connect_args={"server_settings": {"search_path": schema}})
        self.addAsyncCleanup(engine.dispose)

        async def cleanup_schema():
            async with engine.begin() as conn:
                await conn.execute(DropSchema(schema, cascade=True))

        async with engine.begin() as conn:
            await conn.execute(CreateSchema(schema))
            await conn.run_sync(Base.metadata.create_all, tables=[
                KaratQuestionSet.__table__, KaratSession.__table__, KaratTranscriptTurn.__table__,
            ])
        self.addAsyncCleanup(cleanup_schema)
        self.db = async_sessionmaker(engine, expire_on_commit=False)
        async with self.db() as db:
            bp = PYTHON_SETS[0]["blueprint"]
            db.add(KaratQuestionSet(slug="test", title=bp["title"], domain="data", level=bp["level"],
                                    blueprint_json=bp, is_seeded=True))
            await db.commit()
        self.enterContext(patch("app.services.karat.orchestrator.ensure_seed_question_sets"))

        async def session():
            async with self.db() as db:
                yield db

        async def user(request: Request):
            request.state.user = SimpleNamespace(id=10)
            return request.state.user

        app = FastAPI()
        app.include_router(router)
        app.dependency_overrides[get_db] = session
        app.dependency_overrides[verify_user] = user
        self.client = AsyncClient(transport=ASGITransport(app=app), base_url="http://test")
        self.addAsyncCleanup(self.client.aclose)

    async def test_one_slot_left_across_concurrent_requests(self):
        async def create():
            response = await self.client.post("/karat/sessions", json={"domain": "data", "language": "python"})
            return response.json()["code"]

        for _ in range(4):
            self.assertEqual(await create(), 200)
        before = (await self.client.get("/karat/session-quota")).json()["data"]
        self.assertEqual(before["remaining"], 1)
        codes = await asyncio.wait_for(asyncio.gather(*(create() for _ in range(8))), timeout=20)
        self.assertCountEqual(codes, [200] + [429] * 7)
        after = (await self.client.get("/karat/session-quota")).json()["data"]
        self.assertEqual((after["used"], after["remaining"]), (5, 0))
        async with self.db() as db:
            self.assertEqual(await db.scalar(select(func.count()).select_from(KaratSession)), 5)
