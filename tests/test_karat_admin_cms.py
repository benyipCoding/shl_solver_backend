"""Unit tests for Superadmin CMS Karat Analytics, Friction Signals, Replay & Question Bank."""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
import unittest

from sqlalchemy import create_engine
from sqlalchemy.orm import Session

from app.models.ai_task import AITask, TaskStatus
from app.models.karat import (
    KaratCodeSnapshot,
    KaratEvaluation,
    KaratPhase,
    KaratQuestionSet,
    KaratSession,
    KaratTranscriptTurn,
)
from app.models.user import User
from app.services.karat.admin_analytics import karat_admin_analytics_service
from app.services.karat.seed_questions import ensure_seed_question_sets


class AsyncSessionAdapter:
    def __init__(self, sync_session: Session):
        self._s = sync_session

    def add(self, obj):
        self._s.add(obj)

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


class KaratAdminCmsAnalyticsTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.engine = create_engine("sqlite://", future=True)
        for tbl in (
            User.__table__,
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

        # Turns & latencies
        self.sync_db.add_all([
            KaratTranscriptTurn(
                session_id=s1.id, seq=1, role="interviewer", phase="DISCUSSION",
                text="Q1?", latency_ms=1800, token_count=200,
                meta_json={"ctrl": {"action": "ENTER_CODING", "hint_level": 0}},
            ),
            KaratTranscriptTurn(
                session_id=s2.id, seq=1, role="interviewer", phase="CODING_P1",
                text="Good complexity!", latency_ms=2200, token_count=250,
                meta_json={"ctrl": {"action": "UNLOCK_NEXT_PART", "hint_level": 0}},
            ),
            KaratTranscriptTurn(
                session_id=s3.id, seq=1, role="interviewer", phase="CODING_P1",
                text="Slow reply", latency_ms=6200, token_count=180,
                meta_json={"ctrl": {"action": "NONE", "hint_level": 0}},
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
                english_diagnostics_json={},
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


if __name__ == "__main__":
    unittest.main()
