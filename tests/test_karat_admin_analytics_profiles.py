"""In-memory checks for Karat team/department scopes and CMS learner identity."""
import unittest
from unittest.mock import AsyncMock

from sqlalchemy import create_engine
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import Session

from app.models.ai_task import AITask, TaskStatus
from app.models.karat import (
    KaratCodeSnapshot,
    KaratDepartment,
    KaratEvaluation,
    KaratQuestionSet,
    KaratSession,
    KaratTranscriptTurn,
    KaratUserProfile,
)
from app.models.user import User
from app.services.karat.admin_analytics import karat_admin_analytics_service as analytics


class KaratAnalyticsProfilesTest(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        engine = create_engine("sqlite://")
        self.addCleanup(engine.dispose)
        for model in (
            User, AITask, KaratDepartment, KaratUserProfile, KaratQuestionSet,
            KaratSession, KaratEvaluation, KaratTranscriptTurn, KaratCodeSnapshot,
        ):
            model.__table__.create(engine)
        session = Session(engine)
        self.addCleanup(session.close)
        self.db = AsyncMock(spec=AsyncSession)
        self.db.execute.side_effect = session.execute
        for uid in (11, 12, 13, 14, 15, 21, 22):
            session.add(User(
                id=uid, username=f"login{uid}", email=f"person{uid}@example.org",
                password="x", is_karat_admin=uid in (21, 22),
            ))
        session.add_all([
            KaratDepartment(id=1, name="公司甲"),
            KaratDepartment(id=2, name="公司乙"),
            KaratUserProfile(user_id=21, real_name="王主管", employee_id="SPM-99"),
            KaratUserProfile(
                user_id=11, real_name="张三", employee_id="ab_51", phone="13800000000",
                department_id=1, spm_user_id=21,
            ),
            KaratUserProfile(user_id=12, employee_id="abX51", department_id=2, spm_user_id=22),
            # 13 has never saved a profile. 14 has a department but no SPM.
            KaratUserProfile(user_id=14, department_id=1),
            # 15 failed to generate a question before ever starting a session.
            KaratUserProfile(user_id=15, department_id=1, spm_user_id=21),
            AITask(user_id=15, task_type="KARAT_GENERATE_QUESTION", status=TaskStatus.FAILED),
            AITask(user_id=12, task_type="KARAT_EVALUATE", status=TaskStatus.FAILED),
            AITask(user_id=13, task_type="KARAT_EVALUATE", status=TaskStatus.FAILED),
            KaratQuestionSet(
                id=1, domain="backend", level="mid", slug="alpha", title="First problem",
                blueprint_json={"title_zh": "第一题"},
            ),
            KaratQuestionSet(
                id=2, domain="backend", level="mid", slug="beta", title="Other problem",
                blueprint_json={},
            ),
        ])
        for uid in (11, 12, 13, 14):
            session.add(KaratSession(
                id=uid, user_id=uid, session_uid=f"mock-{uid}",
                question_set_id=1 if uid == 11 else 2, interview_language="zh",
                domain="backend", level="mid", interviewer_model_key="test",
                evaluator_model_key="test", phase="COMPLETED" if uid < 13 else "LOBBY",
            ))
        for uid, score in ((11, 80), (12, 50)):
            session.add(KaratEvaluation(
                session_id=uid, karat_recommendation="Fast Track" if uid == 11 else "Do Not Pursue",
                overall_score=score, dimension_scores_json={"problem_solving": score / 25},
                part_breakdown_json=[], hidden_test_summary_json={}, english_diagnostics_json={},
                debrief_chat_json=[{"role": "user", "content": "为什么？"}],
                executive_summary="test", evaluator_model="test",
            ))
        session.commit()

    async def test_scope_matches_across_overview_sessions_and_failed_tasks(self):
        for spm, department, users, failed_eval, failed_gen in (
            ("all", "all", {11, 12, 13, 14}, 2, 1),
            ("mine", None, {11}, 0, 1),
            ("22", "2", {12}, 1, 0),
            ("mine", "2", set(), 0, 0),
            ("unassigned", None, {13, 14}, 1, 0),
            ("unassigned", "1", {14}, 0, 0),
            (None, "none", {13}, 1, 0),
            (None, "1", {11, 14}, 0, 1),
        ):
            with self.subTest(spm=spm, department=department):
                filters = dict(spm_filter=spm, department_filter=department, current_user_id=21)
                overview = await analytics.get_overview(self.db, **filters)
                result = await analytics.list_sessions(self.db, **filters)
                self.assertEqual({item.user_id for item in result.items}, users)
                self.assertEqual(overview.total_sessions, result.pagination.total)
                self.assertEqual(overview.unique_users, len(users))
                self.assertEqual(overview.failed_eval_tasks, failed_eval)
                self.assertEqual(overview.failed_gen_tasks, failed_gen)
                self.assertEqual(sum(day.started for day in overview.daily_trend), len(users))
                self.assertEqual({item.user_id for item in overview.top_learners}, users)
                self.assertEqual({item.user_id for item in overview.recent_coach_questions}, users & {11, 12})

    async def test_identity_and_performance_follow_team_across_views(self):
        overview = await analytics.get_overview(self.db, spm_filter="mine", current_user_id=21)
        self.assertEqual(overview.avg_score, 80)
        self.assertEqual(overview.pass_rate, 100)
        self.assertEqual(overview.completion_rate, 100)
        self.assertEqual(overview.dimension_averages, {"problem_solving": 3.2})
        result = await analytics.list_sessions(self.db, spm_filter="21")
        detail = await analytics.get_session_detail(self.db, "mock-11")
        for item in (overview.top_learners[0], overview.recent_coach_questions[0],
                     result.items[0], detail.session):
            self.assertEqual(item.real_name, "张三")
            self.assertEqual(item.employee_id, "ab_51")
            self.assertEqual(item.phone, "13800000000")
            self.assertEqual(item.email, "person11@example.org")
            self.assertEqual(item.department_name, "公司甲")
            self.assertIn("王主管", item.spm_display_name)
            self.assertIn("SPM-99", item.spm_display_name)
        legacy = (await analytics.list_sessions(self.db, department_filter="none")).items[0]
        self.assertEqual(legacy.username, "login13")
        self.assertIsNone(legacy.real_name)

    async def test_search_combines_literal_keywords_with_profile_scope(self):
        for keyword in (
            "张三", "AB_51", "13800000000", "王主管", "SPM-99", "LOGIN21", "login11",
            "person11@", "first problem", "第一题", "mock-11", "11",
        ):
            with self.subTest(keyword=keyword):
                result = await analytics.list_sessions(self.db, keyword=keyword)
                self.assertEqual([item.user_id for item in result.items], [11])
        result = await analytics.list_sessions(self.db, keyword="公司甲", spm_filter="unassigned")
        self.assertEqual([item.user_id for item in result.items], [14])
        for value in ("%", "999999999999999999999999999"):
            result = await analytics.list_sessions(self.db, keyword=value)
            self.assertEqual(result.pagination.total, 0)
