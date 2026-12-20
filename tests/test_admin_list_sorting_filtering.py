"""Unit tests for CMS admin list sorting and filtering endpoints."""
from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
from types import SimpleNamespace
import unittest

from fastapi import FastAPI, Request
from fastapi.testclient import TestClient
from sqlalchemy import create_engine
from sqlalchemy.orm import Session
from sqlalchemy.pool import StaticPool

from app.clients.db import get_db
from app.models.shl_solver import ActionType
from app.models.token_record import TokenRecord
from app.models.user import CreditType, User, UserCredit, UserCreditLog
from app.router.admin import router


class AsyncSessionAdapter:
    def __init__(self, session: Session):
        self.session = session

    async def execute(self, statement):
        return self.session.execute(statement)

    async def get(self, model, pk):
        return self.session.get(model, pk)

    def add(self, item):
        self.session.add(item)

    async def commit(self):
        self.session.commit()

    async def rollback(self):
        self.session.rollback()


class AdminListSortingFilteringTest(unittest.TestCase):
    def setUp(self):
        self.engine = create_engine(
            "sqlite://",
            connect_args={"check_same_thread": False},
            poolclass=StaticPool,
        )
        for table in (
            User.__table__,
            UserCredit.__table__,
            UserCreditLog.__table__,
            TokenRecord.__table__,
        ):
            table.create(self.engine)

        base_time = datetime(2026, 6, 1, 10, 0, tzinfo=timezone.utc)
        self.base_time = base_time

        with Session(self.engine) as db:
            db.add_all(
                [
                    User(
                        id=1,
                        username="charlie",
                        email="charlie@example.com",
                        password="x",
                        is_active=True,
                        is_superuser=True,
                        total_token_count=500,
                        created_at=base_time,
                    ),
                    User(
                        id=2,
                        username="Alice",
                        email="alice@example.com",
                        password="x",
                        is_active=True,
                        total_token_count=3000,
                        created_at=base_time + timedelta(days=5),
                    ),
                    User(
                        id=3,
                        username="bob",
                        email="bob@example.com",
                        password="x",
                        is_active=False,
                        total_token_count=1200,
                        created_at=base_time + timedelta(days=10),
                    ),
                ]
            )
            db.add_all(
                [
                    UserCredit(
                        user_id=1,
                        free_credits=10,
                        paid_credits=200,
                        last_reset_date=date(2026, 6, 10),
                    ),
                    UserCredit(
                        user_id=2,
                        free_credits=50,
                        paid_credits=0,
                        last_reset_date=date(2026, 6, 2),
                    ),
                    # user 3 intentionally has no wallet row (credits=0, last_reset_date=None)
                ]
            )
            db.add_all(
                [
                    UserCreditLog(
                        id=10,
                        user_id=1,
                        amount=100,
                        credit_type=CreditType.PAID,
                        action_type=ActionType.TOP_UP,
                        balance_after=210,
                        created_at=base_time + timedelta(hours=1),
                    ),
                    UserCreditLog(
                        id=11,
                        user_id=2,
                        amount=-15,
                        credit_type=CreditType.FREE,
                        action_type=ActionType.USE_FLASH_MODEL,
                        balance_after=50,
                        created_at=base_time + timedelta(hours=3),
                    ),
                    UserCreditLog(
                        id=12,
                        user_id=1,
                        amount=-40,
                        credit_type=CreditType.PAID,
                        action_type=ActionType.ADMIN_DEDUCT,
                        balance_after=170,
                        created_at=base_time + timedelta(hours=2),
                    ),
                ]
            )
            db.add_all(
                [
                    TokenRecord(
                        id=20,
                        user_id=1,
                        ip="10.0.0.1",
                        request_path="/api_v1/shl_analyze",
                        model="gemini-2.5-flash",
                        token_count=1200,
                        created_at=base_time + timedelta(hours=1),
                    ),
                    TokenRecord(
                        id=21,
                        user_id=2,
                        ip="192.168.1.9",
                        request_path="/api_v1/karat/sessions/turn",
                        model="gpt-4o",
                        token_count=9800,
                        created_at=base_time + timedelta(hours=3),
                    ),
                    TokenRecord(
                        id=22,
                        user_id=3,
                        ip="10.0.0.2",
                        request_path="/api_v1/ai_doctor",
                        model=None,
                        token_count=450,
                        created_at=base_time + timedelta(hours=2),
                    ),
                ]
            )
            db.commit()

        self.app = FastAPI()
        self.app.include_router(router)

        @self.app.middleware("http")
        async def identity(request: Request, call_next):
            request.state.user = SimpleNamespace(
                id=1, is_active=True, is_superuser=True
            )
            return await call_next(request)

        async def isolated_db():
            with Session(self.engine) as db:
                yield AsyncSessionAdapter(db)

        self.app.dependency_overrides[get_db] = isolated_db
        self.client = TestClient(self.app)

    def tearDown(self):
        self.client.close()
        self.engine.dispose()

    def test_users_sorting_and_filtering(self):
        # Default / created_at desc -> newest user (bob id=3) first
        res_desc = self.client.get("/admin/users?sort_by=created_at&sort_order=desc")
        self.assertEqual(res_desc.status_code, 200)
        self.assertEqual([u["id"] for u in res_desc.json()["data"]["items"]], [3, 2, 1])

        # created_at asc -> oldest user (charlie id=1) first
        res_asc = self.client.get("/admin/users?sort_by=created_at&sort_order=asc")
        self.assertEqual([u["id"] for u in res_asc.json()["data"]["items"]], [1, 2, 3])

        # wallet_total_credits desc/asc (missing wallet row treated as 0)
        res_cred_desc = self.client.get(
            "/admin/users?sort_by=wallet_total_credits&sort_order=desc"
        )
        self.assertEqual(
            [u["id"] for u in res_cred_desc.json()["data"]["items"]], [1, 2, 3]
        )
        res_cred_asc = self.client.get(
            "/admin/users?sort_by=wallet_total_credits&sort_order=asc"
        )
        self.assertEqual(
            [u["id"] for u in res_cred_asc.json()["data"]["items"]], [3, 2, 1]
        )

        # total_token_count desc
        res_tok = self.client.get(
            "/admin/users?sort_by=total_token_count&sort_order=desc"
        )
        self.assertEqual([u["id"] for u in res_tok.json()["data"]["items"]], [2, 3, 1])

        # username asc (case-insensitive)
        res_name = self.client.get("/admin/users?sort_by=username&sort_order=asc")
        self.assertEqual(
            [u["username"] for u in res_name.json()["data"]["items"]],
            ["Alice", "bob", "charlie"],
        )

        # Registration date range filter
        start = (self.base_time + timedelta(days=4)).isoformat()
        end = (self.base_time + timedelta(days=6)).isoformat()
        res_date = self.client.get(
            "/admin/users", params={"start_at": start, "end_at": end}
        )
        self.assertEqual([u["id"] for u in res_date.json()["data"]["items"]], [2])
        self.assertEqual(res_date.json()["data"]["pagination"]["total"], 1)

        # Credits range filter (including users with no wallet row when max_credits=0)
        res_zero = self.client.get("/admin/users?max_credits=0")
        self.assertEqual([u["id"] for u in res_zero.json()["data"]["items"]], [3])
        self.assertEqual(res_zero.json()["data"]["pagination"]["total"], 1)

        res_min = self.client.get("/admin/users?min_credits=50")
        self.assertEqual(
            sorted(u["id"] for u in res_min.json()["data"]["items"]), [1, 2]
        )

        # Invalid sort_by rejected with 422
        self.assertEqual(
            self.client.get("/admin/users?sort_by=password").status_code, 422
        )

    def test_wallets_sorting_and_filtering(self):
        # free_credits desc
        res_free = self.client.get(
            "/admin/wallets?sort_by=free_credits&sort_order=desc"
        )
        self.assertEqual(
            [w["user_id"] for w in res_free.json()["data"]["items"]], [2, 1, 3]
        )

        # paid_credits desc
        res_paid = self.client.get(
            "/admin/wallets?sort_by=paid_credits&sort_order=desc"
        )
        self.assertEqual(res_paid.json()["data"]["items"][0]["user_id"], 1)

        # last_reset_date asc & desc keep NULL last
        res_reset_desc = self.client.get(
            "/admin/wallets?sort_by=last_reset_date&sort_order=desc"
        )
        self.assertEqual(
            [w["user_id"] for w in res_reset_desc.json()["data"]["items"]], [1, 2, 3]
        )
        res_reset_asc = self.client.get(
            "/admin/wallets?sort_by=last_reset_date&sort_order=asc"
        )
        self.assertEqual(
            [w["user_id"] for w in res_reset_asc.json()["data"]["items"]], [2, 1, 3]
        )

        # has_paid_credits filter
        res_has_paid = self.client.get("/admin/wallets?has_paid_credits=true")
        self.assertEqual(
            [w["user_id"] for w in res_has_paid.json()["data"]["items"]], [1]
        )
        res_no_paid = self.client.get("/admin/wallets?has_paid_credits=false")
        self.assertEqual(
            sorted(w["user_id"] for w in res_no_paid.json()["data"]["items"]), [2, 3]
        )

        # total credits range
        res_range = self.client.get(
            "/admin/wallets?min_total_credits=10&max_total_credits=100"
        )
        self.assertEqual(
            [w["user_id"] for w in res_range.json()["data"]["items"]], [2]
        )

    def test_credit_logs_sorting_and_filtering(self):
        # amount desc & asc
        res_amt_desc = self.client.get(
            "/admin/credit-logs?sort_by=amount&sort_order=desc"
        )
        self.assertEqual(
            [row["id"] for row in res_amt_desc.json()["data"]["items"]], [10, 11, 12]
        )
        res_amt_asc = self.client.get(
            "/admin/credit-logs?sort_by=amount&sort_order=asc"
        )
        self.assertEqual(
            [row["id"] for row in res_amt_asc.json()["data"]["items"]], [12, 11, 10]
        )

        # balance_after desc
        res_bal = self.client.get(
            "/admin/credit-logs?sort_by=balance_after&sort_order=desc"
        )
        self.assertEqual(
            [row["id"] for row in res_bal.json()["data"]["items"]], [10, 12, 11]
        )

        # created_at asc
        res_time_asc = self.client.get(
            "/admin/credit-logs?sort_by=created_at&sort_order=asc"
        )
        self.assertEqual(
            [row["id"] for row in res_time_asc.json()["data"]["items"]], [10, 12, 11]
        )

        # amount_direction filter
        res_pos = self.client.get("/admin/credit-logs?amount_direction=positive")
        self.assertEqual(
            [row["id"] for row in res_pos.json()["data"]["items"]], [10]
        )
        res_neg = self.client.get("/admin/credit-logs?amount_direction=negative")
        self.assertEqual(
            [row["id"] for row in res_neg.json()["data"]["items"]], [11, 12]
        )

    def test_token_records_sorting_and_filtering(self):
        # token_count desc & asc
        res_tok_desc = self.client.get(
            "/admin/token-records?sort_by=token_count&sort_order=desc"
        )
        self.assertEqual(
            [row["id"] for row in res_tok_desc.json()["data"]["items"]], [21, 20, 22]
        )
        res_tok_asc = self.client.get(
            "/admin/token-records?sort_by=token_count&sort_order=asc"
        )
        self.assertEqual(
            [row["id"] for row in res_tok_asc.json()["data"]["items"]], [22, 20, 21]
        )

        # model asc & desc keep NULL last
        res_model_asc = self.client.get(
            "/admin/token-records?sort_by=model&sort_order=asc"
        )
        self.assertEqual(
            [row["id"] for row in res_model_asc.json()["data"]["items"]], [20, 21, 22]
        )
        res_model_desc = self.client.get(
            "/admin/token-records?sort_by=model&sort_order=desc"
        )
        self.assertEqual(
            [row["id"] for row in res_model_desc.json()["data"]["items"]], [21, 20, 22]
        )

        # Partial case-insensitive model, request_path, ip, token range
        res_model = self.client.get("/admin/token-records?model=FLASH")
        self.assertEqual(
            [row["id"] for row in res_model.json()["data"]["items"]], [20]
        )

        res_path = self.client.get("/admin/token-records?request_path=karat")
        self.assertEqual(
            [row["id"] for row in res_path.json()["data"]["items"]], [21]
        )

        res_ip = self.client.get("/admin/token-records?ip=192.168")
        self.assertEqual([row["id"] for row in res_ip.json()["data"]["items"]], [21])

        res_range = self.client.get(
            "/admin/token-records?min_tokens=1000&max_tokens=5000"
        )
        self.assertEqual(
            [row["id"] for row in res_range.json()["data"]["items"]], [20]
        )


if __name__ == "__main__":
    unittest.main()
