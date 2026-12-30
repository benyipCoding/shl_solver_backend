"""CMS Karat access control, analytics, friction signals, replay and question bank."""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
import unittest
from unittest.mock import patch

from fastapi import FastAPI, Request
from httpx import ASGITransport, AsyncClient
from sqlalchemy import create_engine
from sqlalchemy.orm import Session

from app.clients.db import get_db
from app.depends.jwt_guard import verify_karat_admin, verify_superuser
from app.models.ai_task import AITask, TaskStatus
from app.models.karat import (
    KaratCodeSnapshot,
    KaratDepartment,
    KaratEvaluation,
    KaratExamBanLog,
    KaratPhase,
    KaratQuestionSet,
    KaratQuotaResetRequest,
    KaratSession,
    KaratTranscriptTurn,
    KaratUserProfile,
)
from app.models.token_record import TokenRecord
from app.models.user import User, UserCredit, UserCreditLog
from app.router import admin, karat, user
from app.services.karat.admin_analytics import karat_admin_analytics_service
from app.services.karat.session_quota import DAY_ZONE
from app.services.karat.seed_questions import ensure_seed_question_sets


class AsyncSessionAdapter:
    def __init__(self, sync_session: Session):
        self._s = sync_session

    def add(self, obj):
        self._s.add(obj)

    def get_bind(self):
        return self._s.get_bind()

    async def rollback(self):
        self._s.rollback()

    async def execute(self, stmt):
        return self._s.execute(stmt)

    async def scalar(self, stmt):
        return self._s.scalar(stmt)

    async def get(self, model, pk):
        return self._s.get(model, pk)

    async def commit(self):
        self._s.commit()

    async def flush(self):
        self._s.flush()

    async def refresh(self, obj):
        self._s.refresh(obj)


class KaratAdminRouteTest(unittest.TestCase):
    def test_all_other_admin_routes_require_superuser(self):
        insights = {
            ("GET", "/admin/karat/overview"),
            ("GET", "/admin/karat/sessions"),
            ("GET", "/admin/karat/sessions/{session_uid}"),
            ("GET", "/admin/karat/sessions/{session_uid}/report"),
            ("GET", "/admin/karat/question-sets"),
            ("GET", "/admin/karat/question-sets/maintenance"),
            ("POST", "/admin/karat/question-sets/maintenance"),
            ("PATCH", "/admin/karat/question-sets/{question_set_id}"),
            ("GET", "/admin/karat/quota-reset-requests"),
            ("PATCH", "/admin/karat/quota-reset-requests/{request_id}"),
            ("POST", "/admin/karat/sessions/{session_uid}/share"),
            ("DELETE", "/admin/karat/sessions/{session_uid}/share"),
            ("GET", "/admin/karat/filter-options"),
            ("GET", "/admin/karat/users/{target_user_id}/profile"),
            ("PUT", "/admin/karat/users/{target_user_id}/profile"),
            ("GET", "/admin/karat/exam-bans"),
            ("GET", "/admin/karat/users/{target_user_id}/exam-ban"),
            ("PUT", "/admin/karat/users/{target_user_id}/exam-ban"),
        }
        for route in admin.router.routes:
            for method in route.methods:
                key = (method, route.path)
                required = verify_karat_admin if key in insights else verify_superuser
                self.assertIn(required, [dep.call for dep in route.dependant.dependencies], key)


class KaratAdminCmsAnalyticsTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.engine = create_engine("sqlite://", future=True)
        for tbl in (
            User.__table__,
            KaratDepartment.__table__,
            KaratUserProfile.__table__,
            KaratExamBanLog.__table__,
            KaratQuotaResetRequest.__table__,
            AITask.__table__,
            KaratQuestionSet.__table__,
            KaratSession.__table__,
            KaratTranscriptTurn.__table__,
            KaratCodeSnapshot.__table__,
            KaratEvaluation.__table__,
        ):
            tbl.create(self.engine)
        self.sync_db = Session(self.engine)
        self.db = AsyncSessionAdapter(self.sync_db)

        await ensure_seed_question_sets(self.db)
        self.qsets = self.sync_db.query(KaratQuestionSet).order_by(KaratQuestionSet.id.asc()).all()

        self.user1 = User(
            id=101,
            username="alice_dev",
            email="alice@company.com",
            password="x",
            is_active=True,
        )
        self.user2 = User(
            id=102,
            username="bob_data",
            email="bob@company.com",
            password="x",
            is_active=True,
        )
        self.sync_db.add_all([self.user1, self.user2])
        self.sync_db.commit()

        now = datetime.now(timezone.utc)
        q_be = next(q for q in self.qsets if q.domain == "backend")
        q_data = next(q for q in self.qsets if q.domain == "data")

        # Session 1: Completed baseline (65.0, high hints=3, used AI coach)
        s1 = KaratSession(
            session_uid="sess-001",
            user_id=101,
            question_set_id=q_be.id,
            domain="backend",
            level="mid",
            template_type="standard_60",
            interview_language="zh",
            mode="practice",
            accent="us",
            speech_rate="normal",
            language="python",
            interviewer_model_key="gemini-4-hydrogen",
            evaluator_model_key="gemini-4-neon",
            phase=KaratPhase.COMPLETED.value,
            unlocked_part=2,
            duration_seconds=3600,
            started_at=now - timedelta(hours=4),
            ended_at=now - timedelta(hours=3, minutes=20),
            hint_count=3,
            total_tokens=4200,
            latest_code_by_part={"1": "def solve(): return 1"},
        )
        self.sync_db.add(s1)
        self.sync_db.flush()

        # Session 2: Redo from s1 -> jumped to 82.0 (+17.0 lift!), EN exam mode
        s2 = KaratSession(
            session_uid="sess-002",
            user_id=101,
            question_set_id=q_be.id,
            parent_session_id=s1.id,
            domain="backend",
            level="mid",
            template_type="standard_60",
            interview_language="en",
            mode="exam",
            accent="uk",
            speech_rate="normal",
            language="python",
            interviewer_model_key="gemini-4-hydrogen",
            evaluator_model_key="gemini-4-neon",
            phase=KaratPhase.COMPLETED.value,
            unlocked_part=3,
            duration_seconds=3600,
            started_at=now - timedelta(hours=2),
            ended_at=now - timedelta(hours=1, minutes=10),
            hint_count=1,
            total_tokens=5800,
            latest_code_by_part={"1": "def solve(): return 1"},
        )
        # Session 3: Stalled active data/SQL session (> 2 hours old, high latency, zero code runs)
        s3 = KaratSession(
            session_uid="sess-003",
            user_id=102,
            question_set_id=q_data.id,
            domain="data",
            level="mid",
            template_type="standard_60",
            interview_language="zh",
            mode="practice",
            accent="us",
            speech_rate="normal",
            language="sql",
            interviewer_model_key="gemini-4-hydrogen",
            evaluator_model_key="gemini-4-neon",
            phase=KaratPhase.CODING_P1.value,
            unlocked_part=1,
            duration_seconds=3600,
            started_at=now - timedelta(hours=3),
            hint_count=0,
            total_tokens=1100,
            latest_code_by_part={},
            created_at=now - timedelta(hours=3),
            updated_at=now - timedelta(hours=3),
        )
        self.sync_db.add_all([s2, s3])
        self.sync_db.flush()

        # Turns & latencies (new TTFA first-response caliber)
        self.sync_db.add_all([
            KaratTranscriptTurn(
                session_id=s1.id, seq=1, role="interviewer", phase="DISCUSSION",
                text="Q1?", latency_ms=1800, token_count=200,
                meta_json={
                    "ctrl": {"action": "ENTER_CODING", "hint_level": 0},
                    "timing": {
                        "metric": "ttfa",
                        "stt_ms": 950,
                        "first_text_ms": 1100,
                        "first_audio_ms": 1800,
                        "ai_total_ms": 5400,
                        "e2e_total_ms": 6350,
                        "sentence_count": 3,
                    },
                },
            ),
            KaratTranscriptTurn(
                session_id=s2.id, seq=1, role="interviewer", phase="CODING_P1",
                text="Good trade-off analysis!", latency_ms=2200, token_count=250,
                meta_json={
                    "ctrl": {"action": "UNLOCK_NEXT_PART", "hint_level": 0},
                    "timing": {
                        "metric": "ttfa",
                        "stt_ms": 1100,
                        "first_text_ms": 1350,
                        "first_audio_ms": 2200,
                        "ai_total_ms": 6100,
                        "e2e_total_ms": 7200,
                        "sentence_count": 3,
                    },
                },
            ),
            KaratTranscriptTurn(
                session_id=s3.id, seq=1, role="interviewer", phase="CODING_P1",
                text="Slow reply", latency_ms=6200, token_count=180,
                meta_json={
                    "ctrl": {"action": "NONE", "hint_level": 0},
                    "timing": {
                        "metric": "ttfa",
                        "stt_ms": 800,
                        "first_text_ms": 4800,
                        "first_audio_ms": 6200,
                        "ai_total_ms": 8900,
                        "e2e_total_ms": 9700,
                        "sentence_count": 2,
                    },
                },
            ),
        ])

        # Code runs
        self.sync_db.add_all([
            KaratCodeSnapshot(
                session_id=s1.id, part_number=1, language="python", trigger_type="submit",
                code="def solve(): return 1", passed_tests=2, total_tests=2, runtime_ms=85,
            ),
            KaratCodeSnapshot(
                session_id=s2.id, part_number=1, language="python", trigger_type="submit",
                code="def solve(): return 1", passed_tests=2, total_tests=2, runtime_ms=72,
            ),
        ])

        # Evaluations
        self.sync_db.add_all([
            KaratEvaluation(
                session_id=s1.id,
                karat_recommendation="Requires Further Review",
                overall_score=65.0,
                dimension_scores_json={
                    "problem_solving": 2.6,
                    "working_code": 2.8,
                    "complexity_analysis": 2.4,
                    "autonomy_pacing": 2.2,
                    "english_communication": 2.5,
                },
                part_breakdown_json=[],
                hidden_test_summary_json={},
                english_diagnostics_json={"fluency_summary": "Clear", "vocabulary_feedback": "Good"},
                debrief_json={"pacing_diagnosis": "Part 1 slightly slow."},
                debrief_chat_json=[
                    {"role": "user", "content": "Part 1 为什么时间复杂度不是 O(N^2)？", "created_at": now.isoformat()},
                    {"role": "assistant", "content": "因为用了哈希集合单次扫描。", "created_at": now.isoformat()},
                ],
                executive_summary="Borderline attempt.",
                evaluator_model="gemini-4-neon",
            ),
            KaratEvaluation(
                session_id=s2.id,
                karat_recommendation="Invite to Next Round",
                overall_score=82.0,
                dimension_scores_json={
                    "problem_solving": 3.4,
                    "working_code": 3.6,
                    "complexity_analysis": 3.2,
                    "autonomy_pacing": 3.5,
                    "english_communication": 3.3,
                },
                part_breakdown_json=[],
                hidden_test_summary_json={},
                english_diagnostics_json={},
                debrief_json={},
                debrief_chat_json=[],
                executive_summary="Strong redo improvement!",
                evaluator_model="gemini-4-neon",
            ),
        ])
        self.sync_db.commit()

    def tearDown(self):
        self.sync_db.close()
        self.engine.dispose()

    def _api_client(self):
        for table in (UserCredit.__table__, UserCreditLog.__table__, TokenRecord.__table__):
            table.create(self.engine)
        self.sync_db.add_all([
            User(id=103, username="super", email="super@example.com", password="x", is_superuser=True),
            User(id=104, username="manager", email="manager@example.com", password="x"),
            User(id=105, username="staff", email="staff@example.com", password="x",
                 is_staff=True, can_use_karat_autopilot=True),
        ])
        self.sync_db.commit()
        app = FastAPI()
        for router in (admin.router, user.router, karat.router, karat.public_router):
            app.include_router(router)

        @app.middleware("http")
        async def identity(request: Request, call_next):
            user_id = request.headers.get("x-test-user")
            request.state.user = self.sync_db.get(User, int(user_id)) if user_id else None
            return await call_next(request)

        async def database():
            yield self.db

        app.dependency_overrides[get_db] = database
        client = AsyncClient(transport=ASGITransport(app=app), base_url="http://test")
        self.addAsyncCleanup(client.aclose)
        return client

    async def test_karat_role_grant_manage_share_and_revocation(self):
        client = self._api_client()
        superuser = {"x-test-user": "103"}
        manager = {"x-test-user": "104"}
        overview = "/admin/karat/overview"
        target = "/admin/users/104"
        session = "/admin/karat/sessions/sess-001"
        share = f"{session}/share"
        grant = {"is_karat_admin": True}

        self.assertEqual((await client.get(overview)).status_code, 401)
        for headers in (manager, {"x-test-user": "105"}):
            self.assertEqual((await client.get(overview, headers=headers)).status_code, 403)
            self.assertEqual((await client.post(share, headers=headers)).status_code, 403)
            self.assertEqual((await client.patch(target, json=grant, headers=headers)).status_code, 403)
        self.assertFalse((await client.get("/user/me", headers=manager)).json()["data"]["is_karat_admin"])

        updated = (await client.patch(target, json=grant, headers=superuser)).json()["data"]
        self.assertTrue(updated["is_karat_admin"])
        for flag in ("is_superuser", "is_staff", "can_use_karat_autopilot"):
            self.assertFalse(updated[flag])
        self.assertTrue((await client.get("/user/me", headers=manager)).json()["data"]["is_karat_admin"])
        filtered = (await client.get("/admin/users?is_karat_admin=true", headers=superuser)).json()
        self.assertEqual([item["id"] for item in filtered["data"]["items"]], [104])
        for path in (overview, "/admin/karat/sessions", session, f"{session}/report", "/admin/karat/question-sets"):
            with self.subTest(path=path):
                response = await client.get(path, headers=manager)
                self.assertEqual(response.status_code, 200)
                self.assertEqual(response.json()["code"], 200)

        link = (await client.post(share, headers=manager)).json()["data"]
        self.assertTrue(link["is_shared"])
        again = (await client.post(share, headers=manager)).json()["data"]
        self.assertEqual(again["share_token"], link["share_token"])
        self.assertEqual((await client.get(link["share_path"])).json()["code"], 200)
        self.assertFalse((await client.delete(share, headers=manager)).json()["data"]["is_shared"])
        self.assertEqual((await client.get(link["share_path"])).json()["code"], 404)
        self.assertTrue((await client.post(share, headers=manager)).json()["data"]["is_shared"])

        maintenance = "/admin/karat/question-sets/maintenance"
        self.assertEqual((await client.get(maintenance, headers=manager)).json()["code"], 200)
        with patch.object(admin, "background_maintenance") as job:
            scan = await client.post(maintenance, json={"action": "scan"}, headers=manager)
            self.assertEqual(scan.json()["code"], 200)
            job.assert_awaited_once()
        changed = await client.patch(
            f"/admin/karat/question-sets/{self.qsets[0].id}",
            json={"verification_status": "disabled"}, headers=manager,
        )
        self.assertEqual(changed.json()["data"]["verification_status"], "disabled")
        self.sync_db.add(KaratQuotaResetRequest(
            user_id=101, quota_date=datetime.now(DAY_ZONE).date(), sessions_today=5,
        ))
        self.sync_db.commit()
        resets = "/admin/karat/quota-reset-requests"
        pending = (await client.get(resets, headers=manager)).json()["data"]["items"]
        review = await client.patch(
            f"{resets}/{pending[0]['id']}", json={"decision": "rejected"}, headers=manager,
        )
        self.assertEqual(review.json()["data"]["status"], "rejected")
        self.assertEqual(self.sync_db.get(KaratQuotaResetRequest, pending[0]["id"]).reviewed_by, 104)
        for method, path, body in (
            ("GET", "/admin/users", None),
            ("PATCH", target, {"is_superuser": True}),
            ("PATCH", "/admin/users/101", grant),
            ("GET", "/admin/wallets", None),
            ("GET", "/admin/karat/departments", None),
            ("POST", "/admin/karat/departments", {"name": "公司 A"}),
            ("PATCH", "/admin/karat/departments/1", {"is_active": False}),
            ("DELETE", "/admin/karat/departments/1", None),
        ):
            with self.subTest(method=method, path=path):
                response = await client.request(method, path, json=body, headers=manager)
                self.assertEqual(response.status_code, 403)
        # The new role doesn't change ownership on the candidate's private endpoints.
        private = await client.get("/karat/sessions/sess-001/report", headers=manager)
        self.assertEqual(private.json()["code"], 403)
        self.assertEqual((await client.get(overview, headers=superuser)).status_code, 200)
        self.assertFalse((await client.delete(share, headers=superuser)).json()["data"]["is_shared"])
        for changes in ({"is_active": False}, {"is_karat_admin": False, "is_active": True}):
            result = await client.patch(target, json=changes, headers=superuser)
            self.assertEqual(result.json()["code"], 200)
            self.assertEqual((await client.get(overview, headers=manager)).status_code, 403)
            self.assertEqual((await client.post(share, headers=manager)).status_code, 403)
        self.assertFalse((await client.get("/user/me", headers=manager)).json()["data"]["is_karat_admin"])

    async def test_profile_department_and_team_scope_across_routes(self):
        client = self._api_client()
        self.sync_db.get(User, 104).is_karat_admin = True
        self.sync_db.commit()
        root = {"x-test-user": "103"}
        manager = {"x-test-user": "104"}
        candidate = {"x-test-user": "101"}
        departments = "/admin/karat/departments"
        profile = "/admin/karat/users/101/profile"
        overview = "/admin/karat/overview"
        sessions = "/admin/karat/sessions"
        self.assertEqual((await client.get("/karat/profile")).status_code, 401)
        self.assertEqual((await client.put(profile, headers=candidate, json={})).status_code, 403)
        self.assertEqual((await client.get(profile, headers=candidate)).status_code, 403)
        self.assertEqual((await client.get(overview, headers=manager)).json()["data"]["total_sessions"], 0)
        self.assertEqual((await client.get(overview, headers=root)).json()["data"]["total_sessions"], 3)
        for url in (overview, sessions):
            for invalid in ("spm_filter=0", "spm_filter=other", "department_filter=99999999999"):
                self.assertEqual((await client.get(f"{url}?{invalid}", headers=manager)).status_code, 422)

        dept = (await client.post(departments, json={"name": "公司A"}, headers=root)).json()["data"]
        dept_id = dept["id"]
        await client.put("/karat/profile", headers=manager, json={"real_name": "王经理", "phone": "1234567"})
        compact = (await client.get("/karat/profile?include_options=false", headers=candidate)).json()["data"]
        self.assertEqual((compact["spms"], compact["departments"]), ([], []))
        options = (await client.get("/karat/profile", headers=candidate)).json()["data"]
        self.assertEqual(options["departments"], [{"name": "公司A", "id": dept_id}])
        self.assertEqual([s["display_name"] for s in options["spms"]], ["王经理"])
        self.assertNotIn("email", options["spms"][0])
        self.assertNotIn("phone", options["spms"][0])
        saved = await client.put("/karat/profile", headers=candidate, json={
            "real_name": "小张", "employee_id": "A-01", "department_id": dept_id,
        })
        self.assertEqual(saved.json()["data"]["department_name"], "公司A")
        self.assertEqual((await client.get(profile, headers=manager)).json()["data"]["profile"]["real_name"], "小张")
        assigned = await client.put(profile, headers=manager, json={"spm_user_id": 104, "phone": "13900000001"})
        self.assertEqual(assigned.json()["data"]["employee_id"], "A-01")
        self.assertEqual(assigned.json()["data"]["spm_display_name"], "王经理")
        self.assertIsNone(self.sync_db.get(User, 101).mobile_phone)
        self.assertEqual((await client.get(overview, headers=manager)).json()["data"]["total_sessions"], 2)
        for scope, expected in (("mine", 2), ("all", 3), ("unassigned", 1), (f"104&department_filter={dept_id}", 2)):
            result = await client.get(f"{sessions}?spm_filter={scope}", headers=manager)
            self.assertEqual(result.json()["data"]["pagination"]["total"], expected)
        filters = (await client.get("/admin/karat/filter-options", headers=manager)).json()["data"]
        self.assertEqual(filters["spms"][0]["subordinate_count"], 1)
        self.assertEqual(filters["departments"][0]["member_count"], 1)
        # Self-service and CMS data must never be added to the public share.
        link = await client.post(f"{sessions}/sess-001/share", headers=manager)
        shared = await client.get(link.json()["data"]["share_path"])
        self.assertEqual(shared.json()["code"], 200)
        for value in ("13900000001", "小张", "王经理", "A-01", "公司A", "alice@company.com"):
            self.assertNotIn(value, shared.text)
        for method in ("get", "put"):
            unrelated = await client.request(method, "/admin/karat/users/105/profile", headers=manager, json={})
            self.assertEqual(unrelated.json()["code"], 404)
        dept_url = f"{departments}/{dept_id}"
        renamed = await client.patch(dept_url, headers=root, json={"name": "公司B"})
        self.assertEqual(renamed.json()["data"]["name"], "公司B")
        self.assertEqual((await client.delete(dept_url, headers=root)).json()["code"], 200)
        after = (await client.get("/karat/profile", headers=candidate)).json()["data"]["profile"]
        self.assertIsNone(after["department_id"])
        self.assertEqual(after["spm_user_id"], 104)

    async def test_exam_ban_blocks_new_sessions_preserves_ongoing_and_records_audit_trail(self):
        client = self._api_client()
        self.sync_db.get(User, 104).is_karat_admin = True
        self.sync_db.add(
            User(
                id=106,
                username="peer_spm",
                email="peer@company.com",
                password="x",
                is_active=True,
                is_karat_admin=True,
            )
        )
        self.sync_db.commit()

        root = {"x-test-user": "103"}
        manager = {"x-test-user": "104"}
        candidate1 = {"x-test-user": "101"}
        candidate2 = {"x-test-user": "102"}  # Has ongoing session sess-003 (CODING_P1)
        staff_only = {"x-test-user": "105"}  # Non-Karat user

        await client.put(
            "/karat/profile",
            headers=manager,
            json={"real_name": "王经理", "employee_id": "M-104", "phone": "13800000104"},
        )
        await client.put(
            "/karat/profile",
            headers=candidate2,
            json={"real_name": "乱填外部号", "phone": "123456"},
        )

        ban_url = "/admin/karat/users/102/exam-ban"
        audit_url = "/admin/karat/exam-bans"

        # Non-admins (candidates & non-Karat staff) cannot view or modify exam bans.
        for hdr in (candidate1, candidate2, staff_only):
            self.assertEqual((await client.get(audit_url, headers=hdr)).status_code, 403)
            self.assertEqual((await client.get(ban_url, headers=hdr)).status_code, 403)
            self.assertEqual(
                (await client.put(ban_url, headers=hdr, json={"banned": True})).status_code,
                403,
            )

        # Guardrails: cannot ban self, superuser, peer Karat admin, or non-Karat site user.
        self.assertEqual(
            (await client.put("/admin/karat/users/104/exam-ban", headers=manager, json={"banned": True})).json()["code"],
            400,
        )
        self.assertEqual(
            (await client.put("/admin/karat/users/103/exam-ban", headers=manager, json={"banned": True})).json()["code"],
            404,  # User 103 has no Karat footprint yet
        )
        self.assertEqual(
            (await client.put("/admin/karat/users/106/exam-ban", headers=manager, json={"banned": True})).json()["code"],
            403,
        )
        self.assertEqual(
            (await client.put("/admin/karat/users/105/exam-ban", headers=manager, json={"banned": True})).json()["code"],
            404,
        )

        # Karat admin bans candidate 102 with an audit reason.
        banned_res = (
            await client.put(
                ban_url,
                headers=manager,
                json={"banned": True, "reason": "  姓名与手机号无法核实  "},
            )
        ).json()
        self.assertEqual(banned_res["code"], 200)
        cand_info = banned_res["data"]["candidate"]
        self.assertTrue(cand_info["is_exam_banned"])
        self.assertEqual(cand_info["exam_ban_reason"], "姓名与手机号无法核实")
        self.assertEqual(cand_info["exam_banned_by_user_id"], 104)
        self.assertEqual(cand_info["exam_banned_by_name"], "王经理 (M-104)")
        self.assertEqual(cand_info["active_sessions"], 1)
        self.assertEqual(len(banned_res["data"]["logs"]), 1)
        self.assertEqual(banned_res["data"]["logs"][0]["action"], "ban")
        self.assertEqual(banned_res["data"]["logs"][0]["operator_role"], "karat_admin")

        # Filter options & sessions list reflect the ban to admins.
        f_opts = (await client.get("/admin/karat/filter-options", headers=manager)).json()["data"]
        self.assertEqual(f_opts["banned_users_count"], 1)
        banned_sessions = (
            await client.get("/admin/karat/sessions?spm_filter=all&banned_only=true", headers=manager)
        ).json()["data"]
        self.assertEqual([it["user_id"] for it in banned_sessions["items"]], [102])
        self.assertTrue(banned_sessions["items"][0]["is_exam_banned"])
        self.assertEqual(banned_sessions["items"][0]["exam_banned_by_name"], "王经理 (M-104)")

        # Candidate quota endpoint reports is_exam_banned=True, while candidate profile never leaks operator/reason.
        cand_quota = (await client.get("/karat/session-quota", headers=candidate2)).json()["data"]
        self.assertTrue(cand_quota["is_exam_banned"])
        cand_profile_obj = (
            await client.get("/karat/profile", headers=candidate2)
        ).json()["data"]["profile"]
        for leaked in ("王经理", "M-104", "姓名与手机号无法核实", "exam_banned_by"):
            self.assertNotIn(leaked, str(cand_profile_obj))

        # New session creation, Redo, quota reset application, and custom question generation are blocked (403).
        create_denied = (
            await client.post(
                "/karat/sessions",
                headers=candidate2,
                json={"domain": "backend", "language": "python"},
            )
        ).json()
        self.assertEqual(create_denied["code"], 403)
        self.assertIn("正在进行的考试", create_denied["message"])

        reset_denied = (
            await client.post("/karat/session-quota/reset-requests", headers=candidate2)
        ).json()
        self.assertEqual(reset_denied["code"], 403)

        # ONGOING session sess-003 is completely unaffected!
        ongoing = (await client.get("/karat/sessions/sess-003", headers=candidate2)).json()
        self.assertEqual(ongoing["code"], 200)
        self.assertEqual(ongoing["data"]["phase"], KaratPhase.CODING_P1.value)
        snap_ok = (
            await client.post(
                "/karat/sessions/sess-003/snapshot",
                headers=candidate2,
                json={"part_number": 1, "language": "sql", "code": "SELECT 1;", "elapsed_seconds": 45},
            )
        ).json()
        self.assertEqual(snap_ok["code"], 200)
        hist_ok = (await client.get("/karat/history", headers=candidate2)).json()
        self.assertEqual(hist_ok["code"], 200)
        self.assertEqual(len(hist_ok["data"]), 1)

        # Superuser unbans candidate 102 with an audit note -> candidate can create a new session again!
        unbanned_res = (
            await client.put(
                ban_url,
                headers=root,
                json={"banned": False, "reason": "已确认为招聘受邀新人"},
            )
        ).json()
        self.assertEqual(unbanned_res["code"], 200)
        self.assertFalse(unbanned_res["data"]["candidate"]["is_exam_banned"])

        create_allowed = (
            await client.post(
                "/karat/sessions",
                headers=candidate2,
                json={"domain": "backend", "language": "python"},
            )
        ).json()
        self.assertEqual(create_allowed["code"], 200)

        # Global audit log preserves full chronological history across both admins.
        global_logs = (
            await client.get(f"{audit_url}?view=logs", headers=manager)
        ).json()["data"]
        self.assertEqual(global_logs["banned_count"], 0)
        self.assertEqual(global_logs["total"], 2)
        self.assertEqual(
            [(it["action"], it["operator_role"], it["reason"]) for it in global_logs["logs"]],
            [
                ("unban", "superuser", "已确认为招聘受邀新人"),
                ("ban", "karat_admin", "姓名与手机号无法核实"),
            ],
        )

    async def test_overview_kpis_funnel_redo_lift_and_voc(self):
        ov = await karat_admin_analytics_service.get_overview(self.db, days=30)
        self.assertEqual(ov.total_sessions, 3)
        self.assertEqual(ov.unique_users, 2)
        self.assertEqual(ov.completed_sessions, 2)
        self.assertEqual(ov.stalled_sessions, 1)
        self.assertEqual(ov.redo_sessions, 1)
        self.assertEqual(ov.redo_avg_delta, 17.0)
        self.assertEqual(ov.avg_score, 73.5)
        self.assertEqual(ov.pass_rate, 50.0)
        self.assertEqual(ov.high_hint_sessions, 1)
        self.assertEqual(ov.high_latency_sessions, 1)
        self.assertEqual(ov.zero_code_run_coding_sessions, 1)
        self.assertEqual(ov.debrief_adopted_sessions, 1)
        self.assertEqual(len(ov.recent_coach_questions), 1)
        self.assertIn("O(N^2)", ov.recent_coach_questions[0].question)
        self.assertEqual(ov.top_learners[0].username, "alice_dev")
        self.assertEqual(ov.top_learners[0].score_lift, 17.0)

    async def test_list_sessions_filters_and_full_replay_detail(self):
        stalled = await karat_admin_analytics_service.list_sessions(
            self.db, phase="STALLED"
        )
        self.assertEqual(stalled.pagination.total, 1)
        self.assertEqual(stalled.items[0].session_uid, "sess-003")
        self.assertIn("疑似停滞", stalled.items[0].friction_flags)
        self.assertIn("高响应延迟", stalled.items[0].friction_flags)
        self.assertIn("未运行代码", stalled.items[0].friction_flags)

        detail = await karat_admin_analytics_service.get_session_detail(self.db, "sess-002")
        self.assertEqual(detail.session.username, "alice_dev")
        self.assertIsNotNone(detail.parent_comparison)
        self.assertEqual(detail.parent_comparison["score_delta"], 17.0)
        self.assertEqual(detail.transcript[0].ctrl_action, "UNLOCK_NEXT_PART")
        self.assertEqual(len(detail.code_snapshots), 1)

    async def test_question_bank_metrics_and_status_toggle(self):
        qlist = await karat_admin_analytics_service.list_question_sets(self.db)
        self.assertGreaterEqual(len(qlist), 14)
        used = [q for q in qlist if q.sessions_count > 0]
        self.assertEqual(len(used), 2)

        target_id = used[0].id
        disabled = await karat_admin_analytics_service.update_question_set_status(
            self.db, target_id, "disabled"
        )
        self.assertEqual(disabled.verification_status, "disabled")
        reenabled = await karat_admin_analytics_service.update_question_set_status(
            self.db, target_id, "verified"
        )
        self.assertEqual(reenabled.verification_status, "verified")

    async def test_list_sessions_sorting_and_redo_filter(self):
        # Overall score desc & asc keep unevaluated session (sess-003, score=None) last
        score_desc = await karat_admin_analytics_service.list_sessions(
            self.db, sort_by="overall_score", sort_order="desc"
        )
        self.assertEqual(
            [s.session_uid for s in score_desc.items],
            ["sess-002", "sess-001", "sess-003"],
        )

        score_asc = await karat_admin_analytics_service.list_sessions(
            self.db, sort_by="overall_score", sort_order="asc"
        )
        self.assertEqual(
            [s.session_uid for s in score_asc.items],
            ["sess-001", "sess-002", "sess-003"],
        )

        # Latency desc puts slow session (6200ms) first
        lat_desc = await karat_admin_analytics_service.list_sessions(
            self.db, sort_by="avg_latency_ms", sort_order="desc"
        )
        self.assertEqual(
            [s.session_uid for s in lat_desc.items],
            ["sess-003", "sess-002", "sess-001"],
        )

        # Friction count desc puts sess-003 (3 flags) first
        friction_desc = await karat_admin_analytics_service.list_sessions(
            self.db, sort_by="friction_count", sort_order="desc"
        )
        self.assertEqual(friction_desc.items[0].session_uid, "sess-003")

        # is_redo filter
        redo_only = await karat_admin_analytics_service.list_sessions(
            self.db, is_redo=True
        )
        self.assertEqual([s.session_uid for s in redo_only.items], ["sess-002"])

        first_only = await karat_admin_analytics_service.list_sessions(
            self.db, is_redo=False
        )
        self.assertEqual(
            sorted(s.session_uid for s in first_only.items), ["sess-001", "sess-003"]
        )

    async def test_legacy_full_turn_latency_does_not_false_alert_or_pollute_ttfa(self):
        now = datetime.now(timezone.utc)
        q_be = next(q for q in self.qsets if q.domain == "backend")
        legacy_s = KaratSession(
            session_uid="sess-legacy-6800",
            user_id=101,
            question_set_id=q_be.id,
            domain="backend",
            level="mid",
            template_type="coding_1",
            interview_language="zh",
            mode="practice",
            accent="us",
            speech_rate="normal",
            language="python",
            interviewer_model_key="gpt-6.1-terra",
            evaluator_model_key="gpt-6.2-sol",
            phase=KaratPhase.COMPLETED.value,
            unlocked_part=1,
            duration_seconds=2700,
            started_at=now - timedelta(hours=5),
            ended_at=now - timedelta(hours=4, minutes=30),
            hint_count=0,
            total_tokens=2000,
            latest_code_by_part={"1": "def solve(): return 1"},
        )
        self.sync_db.add(legacy_s)
        self.sync_db.flush()
        # Legacy pre-fix turn: meta_json lacks "timing", latency_ms=6800 was full multi-sentence + STT duration
        self.sync_db.add_all([
            KaratTranscriptTurn(
                session_id=legacy_s.id,
                seq=1,
                role="interviewer",
                phase="DISCUSSION",
                text="你好，欢迎参加面试。我们先聊三道技术问答。第一道题是关于缓存一致性。",
                latency_ms=6800,
                token_count=210,
                meta_json={"ctrl": {"action": "NONE", "hint_level": 0}},
            ),
            KaratCodeSnapshot(
                session_id=legacy_s.id,
                part_number=1,
                language="python",
                trigger_type="submit",
                code="def solve(): return 1",
                passed_tests=2,
                total_tests=2,
                runtime_ms=50,
            ),
        ])
        self.sync_db.commit()

        # 1. Legacy 6800ms session is labeled legacy and MUST NOT get false "高响应延迟" flag
        detail = await karat_admin_analytics_service.get_session_detail(
            self.db, "sess-legacy-6800"
        )
        self.assertTrue(detail.session.latency_is_legacy)
        self.assertEqual(detail.session.avg_latency_ms, 6800)
        self.assertNotIn("高响应延迟", detail.session.friction_flags)
        self.assertTrue(detail.transcript[0].latency_is_legacy)

        # 2. Overview avg_latency_ms uses pure TTFA turns ((1800+2200+6200)/3 = 3400), not polluted by 6800
        ov = await karat_admin_analytics_service.get_overview(self.db, days=30)
        self.assertFalse(ov.latency_is_legacy)
        self.assertEqual(ov.avg_latency_ms, 3400)
        self.assertEqual(ov.high_latency_sessions, 1)

        # 3. New TTFA turn detail exposes granular timing breakdown
        s1_detail = await karat_admin_analytics_service.get_session_detail(self.db, "sess-001")
        self.assertFalse(s1_detail.session.latency_is_legacy)
        t0 = s1_detail.transcript[0]
        self.assertFalse(t0.latency_is_legacy)
        self.assertEqual(t0.latency_ms, 1800)
        self.assertEqual(t0.first_text_ms, 1100)
        self.assertEqual(t0.first_audio_ms, 1800)
        self.assertEqual(t0.stt_ms, 950)
        self.assertEqual(t0.total_stream_ms, 5400)


if __name__ == "__main__":
    unittest.main()
