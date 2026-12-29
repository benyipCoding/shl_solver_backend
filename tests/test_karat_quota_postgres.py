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
from app.models.karat import (
    KaratDepartment, KaratQuestionSet, KaratQuotaResetRequest, KaratSession,
    KaratTranscriptTurn, KaratUserProfile,
)
from app.models.user import User
from app.router.admin import router as admin_router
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
                User.__table__, KaratQuotaResetRequest.__table__,
                KaratDepartment.__table__, KaratUserProfile.__table__,
                KaratQuestionSet.__table__, KaratSession.__table__, KaratTranscriptTurn.__table__,
            ])
        self.addAsyncCleanup(cleanup_schema)
        self.db = async_sessionmaker(engine, expire_on_commit=False)
        async with self.db() as db:
            for user_id in (10, 20, 30):
                db.add(User(id=user_id, username=f"user{user_id}", email=f"{user_id}@example.com",
                            password="test", is_superuser=user_id != 10))
            bp = PYTHON_SETS[0]["blueprint"]
            db.add(KaratQuestionSet(slug="test", title=bp["title"], domain="data", level=bp["level"],
                                    blueprint_json=bp, is_seeded=True))
            await db.commit()
        self.enterContext(patch("app.services.karat.orchestrator.ensure_seed_question_sets"))
        self.notify = self.enterContext(patch("app.router.karat.notify_quota_reset_requested"))

        async def session():
            async with self.db() as db:
                yield db

        async def user(request: Request):
            user_id = int(request.headers.get("x-test-user", "10"))
            request.state.user = SimpleNamespace(id=user_id, username=f"user{user_id}", is_superuser=user_id in (20, 30))
            return request.state.user

        app = FastAPI()
        app.include_router(router)
        app.include_router(admin_router)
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

    async def test_concurrent_candidate_and_manager_profile_creation(self):
        result = await self.client.post("/karat/sessions", json={"domain": "data", "language": "python"})
        self.assertEqual(result.json()["code"], 200)
        admin = {"x-test-user": "20"}
        path = "/admin/karat/users/10/profile"
        updates = await asyncio.gather(
            self.client.put("/karat/profile", json={"real_name": "张三"}),
            self.client.put(path, headers=admin, json={"employee_id": "S-10"}),
        )
        self.assertEqual([response.json()["code"] for response in updates], [200, 200])
        profile = (await self.client.get(path, headers=admin)).json()["data"]["profile"]
        self.assertEqual((profile["real_name"], profile["employee_id"]), ("张三", "S-10"))
        async with self.db() as db:
            self.assertEqual(await db.scalar(select(func.count()).select_from(KaratUserProfile)), 1)

    async def test_concurrent_applications_and_reviews_grant_exactly_one_reset(self):
        apply_path = "/karat/session-quota/reset-requests"
        admin_path = "/admin/karat/quota-reset-requests"
        body = {"domain": "data", "language": "python"}
        for _ in range(5):
            self.assertEqual((await self.client.post("/karat/sessions", json=body)).json()["code"], 200)
        attempts = await asyncio.gather(*(self.client.post(apply_path) for _ in range(5)))
        ids = {r.json()["data"]["latest_request"]["id"] for r in attempts}
        request_id, = ids
        self.notify.assert_called_once()
        created, username = self.notify.call_args.args
        self.assertEqual((created.request_id, created.user_id, username), (request_id, 10, "user10"))
        self.assertEqual((await self.client.get(admin_path)).status_code, 403)
        review_path = f"{admin_path}/{request_id}"
        decision = {"decision": "approved"}
        self.assertEqual((await self.client.patch(review_path, json=decision)).status_code, 403)
        queue = (await self.client.get(admin_path, headers={"x-test-user": "20"})).json()["data"]
        self.assertEqual((queue["pending_count"], queue["total"]), (1, 1))
        reviews = await asyncio.gather(*(
            self.client.patch(review_path, json=decision, headers={"x-test-user": admin})
            for admin in ("20", "30")
        ))
        self.assertCountEqual([r.json()["code"] for r in reviews], [200, 409])
        starts = await asyncio.gather(*(self.client.post("/karat/sessions", json=body) for _ in range(7)))
        self.assertCountEqual([r.json()["code"] for r in starts], [200] * 5 + [429] * 2)
        self.notify.assert_called_once()
        async with self.db() as db:
            self.assertEqual(await db.scalar(select(func.count()).select_from(KaratSession)), 10)
            self.assertEqual(await db.scalar(select(func.count()).select_from(KaratQuotaResetRequest)), 1)
