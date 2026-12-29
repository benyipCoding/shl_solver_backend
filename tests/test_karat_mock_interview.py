"""Comprehensive unit & integration tests for the Karat Mock Interview backend module."""
from __future__ import annotations

from collections import Counter
from datetime import datetime, timedelta, timezone
from email import message_from_string, policy
import json
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, patch

from fastapi import BackgroundTasks
from sqlalchemy import create_engine, select
from sqlalchemy.orm import Session

from app.core.config import settings
from app.core.karat_models import KARAT_DOMAINS
from app.models.ai_task import AITask, TaskStatus
from app.models.karat import (
    KaratCodeSnapshot,
    KaratDepartment,
    KaratEvaluation,
    KaratPhase,
    KaratQuestionSet,
    KaratQuotaResetRequest,
    KaratSession,
    KaratTranscriptTurn,
    KaratUserProfile,
)
from app.models.user import User
from app.router.karat import (
    apply_for_karat_quota_reset,
    create_karat_session,
    get_karat_options,
    get_karat_session_quota,
)
from app.schemas.karat import (
    CodingTestCaseBlueprint,
    CreateKaratSessionPayload,
    DebriefChatPayload,
    KaratBlueprint,
    RunCodePayload,
    SessionEventPayload,
    SubmitPartPayload,
)
from app.services.karat import debrief_coach as karat_debrief_coach
from app.services.karat import evaluator as karat_evaluator
from app.services.karat.evaluator import (
    _calibrate_recommendation,
    background_karat_evaluate_task,
    get_evaluation_report,
)
from app.services.karat.orchestrator import (
    KaratOrchestratorService,
    parse_control_footer,
    pop_ready_sentences,
)
from app.services.karat.sandbox import HARNESS_SENTINEL, KaratSandboxService
from app.services.karat.seed_data_v1 import DATA_SEED_SETS
from app.services.karat.seed_questions import (
    SEED_QUESTION_SETS,
    ensure_seed_question_sets,
    get_all_seed_question_sets,
)
from app.services.karat.session_quota import (
    acknowledge_quota_review,
    get_daily_session_quota,
    list_quota_resets,
    request_quota_reset,
    review_quota_reset,
)
from app.services.karat.stt import sanitize_stt_transcript
from app.utils.alert_utils import send_email_alert


class AsyncSessionAdapter:
    """SQLite synchronous session adapter matching existing tests/test_shl_models.py style."""

    def __init__(self, session: Session):
        self.session = session

    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc, tb):
        return False

    async def execute(self, statement):
        return self.session.execute(statement)

    async def scalar(self, statement):
        return self.session.scalar(statement)

    async def get(self, entity, ident):
        return self.session.get(entity, ident)

    def get_bind(self):
        return self.session.get_bind()

    async def flush(self):
        self.session.flush()

    def add(self, item):
        self.session.add(item)

    async def commit(self):
        self.session.commit()

    async def rollback(self):
        self.session.rollback()

    async def refresh(self, item):
        self.session.refresh(item)


class KaratParserAndCalibrationTest(unittest.TestCase):
    def test_parse_control_footer_strips_ctrl_and_markdown(self):
        raw = (
            "Great job passing Part 1! What is the **time complexity** in terms of `N`?\n"
            '[[CTRL:{"action":"UNLOCK_NEXT_PART","hint_level":1}]]'
        )
        spoken, ctrl = parse_control_footer(raw)
        self.assertNotIn("[[CTRL", spoken)
        self.assertNotIn("**", spoken)
        self.assertNotIn("`", spoken)
        self.assertEqual(ctrl["action"], "UNLOCK_NEXT_PART")
        self.assertEqual(ctrl["hint_level"], 1)

    def test_pop_ready_sentences_holds_partial_ctrl_marker(self):
        buf = "Welcome to your Karat interview. Let us start with a quick caching question. [[CT"
        ready, rem = pop_ready_sentences(buf, flush=False)
        self.assertEqual(len(ready), 1)
        self.assertEqual(ready[0], "Welcome to your Karat interview.")
        self.assertTrue(rem.endswith("[[CT"))

        ready2, rem2 = pop_ready_sentences(rem + 'RL:{"action":"NONE"}]]', flush=True)
        self.assertEqual(ready2, ["Let us start with a quick caching question."])
        self.assertTrue(rem2.startswith("[[CTRL:"))

    def test_pop_ready_sentences_splits_chinese_punctuation(self):
        buf = "你好，欢迎参加今天的 Karat 模拟面试！我们先聊一道 Redis 缓存失效的问题。你准备好[[CTRL:"
        ready, rem = pop_ready_sentences(buf, flush=False)
        self.assertEqual(
            ready,
            ["你好，欢迎参加今天的 Karat 模拟面试！我们先聊一道 Redis 缓存失效的问题。你准备好"],
        )
        self.assertEqual(rem, "[[CTRL:")

        buf2 = "你好，欢迎参加今天的 Karat 模拟面试！我们先聊一道 Redis 缓存失效的问题。请问如果员工离职"
        ready3, rem3 = pop_ready_sentences(buf2, flush=False)
        self.assertEqual(
            ready3,
            ["你好，欢迎参加今天的 Karat 模拟面试！", "我们先聊一道 Redis 缓存失效的问题。"],
        )
        self.assertEqual(rem3, "请问如果员工离职")

    def test_recommendation_calibration_prevents_inflation(self):
        # Unattempted Part 1 cannot get Fast Track or Invite
        rec = _calibrate_recommendation(
            "Fast Track",
            {"1": {"attempted": False, "sandbox_verified": False, "hidden_passed": 0, "hidden_total": 3}},
            candidate_turn_count=5,
            hint_count=0,
        )
        self.assertEqual(rec, "Do Not Pursue")

        # High hint count downgrades Fast Track to Invite to Next Round
        rec2 = _calibrate_recommendation(
            "Fast Track",
            {
                "1": {"attempted": True, "sandbox_verified": True, "hidden_passed": 3, "hidden_total": 3},
                "2": {"attempted": True, "sandbox_verified": True, "hidden_passed": 3, "hidden_total": 3},
            },
            candidate_turn_count=8,
            hint_count=4,
        )
        self.assertEqual(rec2, "Invite to Next Round")

    def test_sanitize_stt_transcript_filters_title_echo_and_silence_hallucinations(self):
        self.assertEqual(
            sanitize_stt_transcript(
                "Badge Access & Security Audit Log Analyzer",
                context_hint="Badge Access & Security Audit Log Analyzer (backend, python)",
            ),
            "",
        )
        self.assertEqual(sanitize_stt_transcript("Thank you for watching."), "")
        self.assertEqual(sanitize_stt_transcript("谢谢观看。"), "")
        self.assertEqual(
            sanitize_stt_transcript(
                "我会用两个字典统计 enter 和 exit。",
                context_hint="Badge Access & Security Audit Log Analyzer (backend, python)",
            ),
            "我会用两个字典统计 enter 和 exit。",
        )

    def test_all_seed_blueprints_validate_cleanly(self):
        from app.services.karat.seed_questions import _merge_zh_overlay

        all_seeds = get_all_seed_question_sets()
        self.assertEqual(len(all_seeds), 58)
        self.assertEqual(len({item["slug"] for item in all_seeds}), len(all_seeds))
        domains = {item["domain"] for item in all_seeds}
        self.assertEqual(domains, {"backend", "frontend", "data", "devops", "qa", "ml_ai"})
        for item in all_seeds:
            merged_bp = _merge_zh_overlay(item["slug"], item["blueprint"])
            bp = KaratBlueprint.model_validate(merged_bp)
            self.assertGreaterEqual(
                len(bp.discussion_questions),
                3,
                f"Seed {item['slug']} has fewer than 3 discussion questions",
            )
            for dq in bp.discussion_questions:
                self.assertTrue(dq.topic.strip() and dq.topic_zh.strip(), f"Missing bilingual topic in {item['slug']} {dq.id}")
                self.assertTrue(dq.prompt_en.strip() and dq.prompt_zh.strip(), f"Missing bilingual prompt in {item['slug']} {dq.id}")
                self.assertGreaterEqual(len(dq.key_points), 2, f"Too few key_points in {item['slug']} {dq.id}")
            self.assertEqual(len(bp.coding_parts), 3)

    def test_data_release_has_balanced_levels_and_standalone_parts(self):
        distribution = Counter()
        topics = set()
        for item in DATA_SEED_SETS:
            bp = KaratBlueprint.model_validate(item["blueprint"])
            self.assertEqual(bp.domain, "data")
            lang, = bp.supported_languages
            distribution[lang, bp.level] += 1
            self.assertTrue(bp.title_zh and bp.summary_en and bp.summary_zh)
            self.assertEqual(len(bp.discussion_questions), 3)
            topics.update(dq.topic for dq in bp.discussion_questions)
            self.assertEqual([p.part_number for p in bp.coding_parts], [1, 2, 3])
            for p in bp.coding_parts:
                with self.subTest(slug=item["slug"], part=p.part_number):
                    self.assertTrue(p.title_zh and p.prompt_markdown_zh and p.prompt_markdown_en)
                    self.assertTrue(p.debug_task_note_en and p.debug_task_note_zh and p.debug_bugs_rubric)
                    self.assertEqual((len(p.hint_ladder), len(p.hint_ladder_zh)), (3, 3))
                    self.assertEqual(len({p.starter_code[lang], p.debug_starter_code[lang], p.reference_solution[lang]}), 3)
                    self.assertGreaterEqual(len(p.visible_tests), 2)
                    self.assertGreaterEqual(len(p.hidden_tests), 2)
                    tests = p.visible_tests + p.hidden_tests
                    self.assertEqual(len({tc.name for tc in tests}), len(tests))
                    if lang == "sql":
                        self.assertTrue(all(tc.mode == "sql" and tc.sql_setup_sql for tc in tests))
                        self.assertEqual(p.sql_setup_sql, p.visible_tests[0].sql_setup_sql)
                    else:
                        self.assertTrue(all(tc.mode == "function" for tc in tests))
                        self.assertIn(p.entry_function[lang], p.starter_code[lang])
        self.assertEqual(len(topics), 30)
        self.assertEqual(distribution, {
            (lang, level): count for lang in ("sql", "python")
            for level, count in (("junior", 2), ("mid", 2), ("senior", 1))
        })


class KaratSandboxParsingTest(unittest.IsolatedAsyncioTestCase):
    async def test_compiled_languages_run_function_tests_instead_of_only_main(self):
        cases = [
            CodingTestCaseBlueprint(name="names", args=[["b", "a"]], expected=["a", "b"], unordered=True),
            CodingTestCaseBlueprint(name="empty", args=[[]], expected=[]),
            CodingTestCaseBlueprint(name="exception", args=[["bad"]], expected=[]),
        ]
        results = [{"actual": ["b", "a"]}, {"actual": ["wrong"]}, {"error": "invalid input"}]
        raw = {"run": {"stdout": "log\n" + HARNESS_SENTINEL + json.dumps(results), "code": 0}}
        for language in ("java", "go"):
            sandbox = KaratSandboxService()
            with (
                self.subTest(language=language),
                patch.object(sandbox, "resolve_runtime", return_value=(language, "1")),
                patch("app.services.karat.sandbox.piston_execute", return_value=raw) as execute,
            ):
                response = await sandbox.run_structured_tests(
                    language=language, code="// candidate", entry_function="sortNames", test_cases=cases,
                )
                files = execute.call_args.kwargs["files"]
                self.assertIn("sortNames", files[0]["content"])
                self.assertIn("// candidate", files[-1]["content"])
                self.assertEqual(response.stdout, "log")
                self.assertEqual((response.passed_tests, response.total_tests), (1, 3))
                self.assertEqual(response.cases[2].error, "invalid input")

    async def test_run_structured_tests_parses_sentinel_and_preserves_stdout(self):
        sandbox = KaratSandboxService()
        cases = [
            CodingTestCaseBlueprint(name="c1", args=[[1, 2]], expected=3),
            CodingTestCaseBlueprint(name="c2", args=[[0, 0]], expected=0),
        ]
        harness_out = (
            "debug line from user\n"
            + HARNESS_SENTINEL
            + json.dumps(
                [
                    {"name": "c1", "passed": True, "expected": "3", "actual": "3", "error": None, "runtime_ms": 2},
                    {"name": "c2", "passed": False, "expected": "0", "actual": "1", "error": None, "runtime_ms": 1},
                ]
            )
        )
        fake_runtimes = [{"language": "python", "version": "3.11.0", "aliases": ["py"]}]
        fake_exec = {"run": {"stdout": harness_out, "stderr": "", "code": 0}}

        with (
            patch("app.services.karat.sandbox.piston_list_runtimes", new=AsyncMock(return_value=fake_runtimes)),
            patch("app.services.karat.sandbox.piston_execute", new=AsyncMock(return_value=fake_exec)),
        ):
            res = await sandbox.run_structured_tests(
                language="python",
                code="def add(a): return sum(a)",
                entry_function="add",
                test_cases=cases,
            )

        self.assertEqual(res.stdout, "debug line from user")
        self.assertEqual(res.passed_tests, 1)
        self.assertEqual(res.total_tests, 2)
        self.assertTrue(res.cases[0].passed)
        self.assertFalse(res.cases[1].passed)


class KaratEndToEndFlowTest(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.engine = create_engine("sqlite://")
        for tbl in (
            User.__table__,
            KaratDepartment.__table__,
            KaratUserProfile.__table__,
            AITask.__table__,
            KaratQuestionSet.__table__,
            KaratQuotaResetRequest.__table__,
            KaratSession.__table__,
            KaratTranscriptTurn.__table__,
            KaratCodeSnapshot.__table__,
            KaratEvaluation.__table__,
        ):
            tbl.create(self.engine)
        self.session = Session(self.engine)
        self.session.add(User(id=1, username="engineer", email="eng@example.com", password="x"))
        self.session.commit()
        self.db = AsyncSessionAdapter(self.session)
        self.orchestrator = KaratOrchestratorService()

    def tearDown(self):
        self.session.close()
        self.engine.dispose()

    async def test_daily_quota_is_per_account_and_resets_at_beijing_midnight(self):
        request = SimpleNamespace(state=SimpleNamespace(user=SimpleNamespace(id=1)))
        now = datetime(2026, 12, 31, 15, 59, 59, 999999, tzinfo=timezone.utc)
        clock = self.enterContext(patch("app.services.karat.session_quota._now_utc", return_value=now))
        practice = CreateKaratSessionPayload(domain="backend", mode="practice", language="python")
        first = await create_karat_session(request, practice, self.db)
        self.assertEqual(first.code, 200)
        redo = CreateKaratSessionPayload(
            domain="data", language="sql", mode="exam", redo_from_session_uid=first.data.session_uid,
        )
        for used in range(2, 6):
            result = await create_karat_session(request, redo, self.db)
            self.assertEqual(result.code, 200)
            self.assertEqual(result.data.parent_session_uid, first.data.session_uid)
            quota = (await get_karat_session_quota(request, self.db)).data
            self.assertEqual((quota.limit, quota.used, quota.remaining), (5, used, 5 - used))

        # Re-entering an existing session remains allowed, and hiding one never refunds a slot.
        await self.orchestrator.soft_delete_session(self.db, result.data.session_uid, 1)
        for _ in range(2):
            await self.orchestrator.start_session(self.db, first.data.session_uid, 1)
        for payload in (practice, redo):
            denied = await create_karat_session(request, payload, self.db)
            self.assertEqual(denied.code, 429)
            self.assertIn("00:00", denied.message)
        self.assertEqual(self.session.query(KaratSession).count(), 5)
        with (
            patch("app.router.karat.llms_service.list_all", return_value=[]),
            patch("app.router.karat.karat_sandbox_service.check_health", return_value={"ok": True}),
        ):
            options = await get_karat_options(request, self.db)
        quota = options.data["daily_session_quota"]
        self.assertEqual(quota.remaining, 0)
        self.assertEqual(quota.timezone, "Asia/Shanghai")
        self.assertEqual(quota.resets_at.isoformat(), "2027-01-01T00:00:00+08:00")
        self.assertEqual((await get_daily_session_quota(self.db, 2)).remaining, 5)
        other = SimpleNamespace(state=SimpleNamespace(user=SimpleNamespace(id=2)))
        self.assertEqual((await create_karat_session(other, practice, self.db)).code, 200)

        clock.return_value = now + timedelta(microseconds=1)
        self.assertEqual((await get_karat_session_quota(request, self.db)).data.remaining, 5)
        self.assertEqual((await create_karat_session(request, practice, self.db)).code, 200)
        self.assertEqual((await get_karat_session_quota(request, self.db)).data.remaining, 4)
        self.assertEqual((await get_daily_session_quota(self.db, 1, now=now)).used, 5)

    async def test_reset_requires_exhaustion_and_preserves_history_across_multiple_approvals(self):
        now = datetime(2026, 12, 31, 15, 59, 59, tzinfo=timezone.utc)
        self.enterContext(patch("app.services.karat.session_quota._now_utc", return_value=now))
        self.session.add(User(id=2, username="reviewer", email="admin@example.com", password="x", is_superuser=True))
        await ensure_seed_question_sets(self.db)
        self.enterContext(patch("app.services.karat.orchestrator.ensure_seed_question_sets"))
        with self.assertRaisesRegex(ValueError, "还有开考机会"):
            await request_quota_reset(self.db, 1)
        await self.db.rollback()

        for total in (5, 10):
            for _ in range(5):
                detail = await self.orchestrator.create_session(self.db, 1, CreateKaratSessionPayload())
            applied, created = await request_quota_reset(self.db, 1)
            self.assertEqual(applied.remaining, 0)
            self.assertEqual(applied.latest_request.status, "pending")
            request_id = applied.latest_request.id
            self.assertEqual((created.request_id, created.sessions_today), (request_id, total))
            again, duplicate = await request_quota_reset(self.db, 1)
            self.assertIsNone(duplicate)
            self.assertEqual(again.latest_request.id, request_id)
            queue = await list_quota_resets(self.db, "pending", 1, 20)
            self.assertEqual((queue.pending_count, queue.total), (1, 1))
            self.assertEqual(queue.items[0].sessions_today, total)
            await review_quota_reset(self.db, request_id, 2, "approved")
            reset = await get_daily_session_quota(self.db, 1)
            self.assertEqual((reset.used, reset.remaining), (0, 5))
            self.assertEqual(reset.latest_request.status, "approved")
            self.assertEqual(reset.notification.id, request_id)
            await acknowledge_quota_review(self.db, 1, request_id)
            self.assertEqual(self.session.query(KaratSession).count(), total)
            await self.orchestrator.get_session_detail(self.db, detail.session_uid, 1)
            with self.assertRaisesRegex(ValueError, "已处理"):
                await review_quota_reset(self.db, request_id, 2, "rejected")
            await self.db.rollback()
        history = await list_quota_resets(self.db, "approved", 2, 1)
        self.assertEqual((history.pending_count, history.total, len(history.items)), (0, 2, 1))
        self.assertEqual(history.items[0].reviewer_username, "reviewer")
        self.assertEqual((await get_daily_session_quota(self.db, 2)).used, 0)

    async def test_reset_emails_admin_after_commit_and_survives_smtp_failure(self):
        now = datetime(2026, 12, 31, 15, 59, 59, tzinfo=timezone.utc)
        self.enterContext(patch("app.services.karat.session_quota._now_utc", return_value=now))
        self.enterContext(patch.multiple(
            settings, frontend_base_url="https://exam.example.org/", sender_email="admin@example.org",
            sender_password="test", smtp_server="smtp.example.org", smtp_port=465,
        ))
        smtp = self.enterContext(patch("app.utils.alert_utils.smtplib.SMTP_SSL"))
        server = smtp.return_value.__enter__.return_value
        request = SimpleNamespace(state=SimpleNamespace(user=SimpleNamespace(id=1, username="engineer")))
        tasks = BackgroundTasks()
        refused = await apply_for_karat_quota_reset(request, tasks, self.db)
        self.assertEqual(refused.code, 409)
        self.assertFalse(tasks.tasks)

        await ensure_seed_question_sets(self.db)
        self.enterContext(patch("app.services.karat.orchestrator.ensure_seed_question_sets"))
        for _ in range(5):
            await self.orchestrator.create_session(self.db, 1, CreateKaratSessionPayload())
        with patch.object(self.db, "commit", side_effect=RuntimeError("commit failed")):
            with self.assertRaisesRegex(RuntimeError, "commit failed"):
                await apply_for_karat_quota_reset(request, tasks, self.db)
        await self.db.rollback()
        self.assertFalse(tasks.tasks)

        result = await apply_for_karat_quota_reset(request, tasks, self.db)
        request_id = result.data.latest_request.id
        self.assertEqual(result.code, 200)
        smtp.assert_not_called()
        await tasks()
        smtp.assert_called_once_with("smtp.example.org", 465, timeout=10)
        server.sendmail.assert_called_once()
        sender, recipients, text = server.sendmail.call_args.args
        self.assertEqual((sender, recipients), ("admin@example.org", ["admin@example.org"]))
        msg = message_from_string(text, policy=policy.default)
        self.assertEqual(msg["Subject"], f"【Karat】开考额度重置申请 #{request_id} 待审批")
        for value in ("engineer", "用户 #1", "已开考 5 场", "2026-12-31 23:59:59",
                      "2027-01-01 00:00", "https://exam.example.org/cms/karat"):
            self.assertIn(value, msg.get_content())

        await review_quota_reset(self.db, request_id, 1, "rejected")
        retry_tasks = BackgroundTasks()
        retry = await apply_for_karat_quota_reset(request, retry_tasks, self.db)
        self.assertNotEqual(retry.data.latest_request.id, request_id)
        smtp.side_effect = TimeoutError("SMTP unavailable")
        with self.assertLogs("app.utils.alert_utils", level="ERROR"):
            await retry_tasks()
        self.assertEqual(smtp.call_count, 2)
        self.assertEqual((await get_daily_session_quota(self.db, 1)).latest_request.status, "pending")
        duplicate_tasks = BackgroundTasks()
        await apply_for_karat_quota_reset(request, duplicate_tasks, self.db)
        self.assertFalse(duplicate_tasks.tasks)

    def test_existing_error_alert_keeps_subject_and_skips_missing_credentials(self):
        with (
            patch("app.utils.alert_utils.smtplib.SMTP_SSL") as smtp,
            patch.multiple(settings, sender_email="admin@example.org", sender_password="test"),
        ):
            self.assertTrue(send_email_alert("test error"))
            text = smtp.return_value.__enter__.return_value.sendmail.call_args.args[2]
            msg = message_from_string(text, policy=policy.default)
            self.assertEqual(msg["Subject"], "🚨 SHL App 后端服务异常报警")
            with patch.object(settings, "sender_password", None), self.assertLogs("app.utils.alert_utils", level="ERROR"):
                self.assertFalse(send_email_alert("test error"))
            smtp.assert_called_once()

    async def test_rejection_unread_until_owner_acknowledges_and_pending_expires(self):
        clock = self.enterContext(patch(
            "app.services.karat.session_quota._now_utc",
            return_value=datetime(2026, 12, 31, 15, 59, 59, tzinfo=timezone.utc),
        ))
        self.session.add(User(id=2, username="reviewer", email="admin@example.com", password="x", is_superuser=True))
        await ensure_seed_question_sets(self.db)
        self.enterContext(patch("app.services.karat.orchestrator.ensure_seed_question_sets"))
        for _ in range(5):
            await self.orchestrator.create_session(self.db, 1, CreateKaratSessionPayload())
        first_quota, _ = await request_quota_reset(self.db, 1)
        first = first_quota.latest_request
        with self.assertRaises(LookupError):
            await acknowledge_quota_review(self.db, 1, first.id)
        await review_quota_reset(self.db, first.id, 2, "rejected")
        rejected = await get_daily_session_quota(self.db, 1)
        self.assertEqual(rejected.remaining, 0)
        self.assertEqual(rejected.notification.status, "rejected")
        self.assertIsNone((await get_daily_session_quota(self.db, 2)).notification)
        with self.assertRaises(LookupError):
            await acknowledge_quota_review(self.db, 2, first.id)
        second_quota, _ = await request_quota_reset(self.db, 1)
        second = second_quota.latest_request
        self.assertNotEqual(first.id, second.id)

        clock.return_value += timedelta(seconds=1)
        with self.assertRaisesRegex(ValueError, "跨日失效"):
            await review_quota_reset(self.db, second.id, 2, "approved")
        await self.db.rollback()
        queue = await list_quota_resets(self.db, "all", 1, 20)
        self.assertEqual(queue.pending_count, 0)
        self.assertEqual([r.status for r in queue.items], ["expired", "rejected"])
        expired = await list_quota_resets(self.db, "expired", 1, 20)
        self.assertEqual([r.id for r in expired.items], [second.id])
        fresh = await get_daily_session_quota(self.db, 1)
        self.assertEqual(fresh.remaining, 5)
        self.assertIsNone(fresh.latest_request)
        self.assertEqual(fresh.notification.id, first.id)
        await acknowledge_quota_review(self.db, 1, first.id)
        await acknowledge_quota_review(self.db, 1, first.id)
        self.assertIsNone((await get_daily_session_quota(self.db, 1)).notification)

    async def test_invalid_or_rolled_back_session_does_not_charge(self):
        request = SimpleNamespace(state=SimpleNamespace(user=SimpleNamespace(id=1)))
        invalid = CreateKaratSessionPayload(domain="data", language="java")
        self.assertEqual((await create_karat_session(request, invalid, self.db)).code, 400)
        with patch(
            "app.router.karat.karat_orchestrator_service.get_session_detail",
            side_effect=ValueError("cannot assemble exam"),
        ):
            result = await create_karat_session(request, CreateKaratSessionPayload(), self.db)
        self.assertEqual(result.code, 400)
        self.assertEqual((await get_daily_session_quota(self.db, 1)).remaining, 5)
        self.assertEqual(self.session.query(KaratSession).count(), 0)

    async def test_every_lobby_language_has_a_playable_seed_set(self):
        sets = await self.orchestrator.list_question_sets(self.db)
        for domain in KARAT_DOMAINS:
            for lang in domain["languages"]:
                with self.subTest(domain=domain["key"], language=lang):
                    compatible = [
                        q for q in sets
                        if q["domain"] == domain["key"] and lang in q["supported_languages"]
                    ]
                    self.assertTrue(compatible)
                    for q in compatible:
                        row = await self.db.get(KaratQuestionSet, q["id"])
                        for part in row.blueprint_json["coding_parts"]:
                            for key in ("entry_function", "starter_code", "debug_starter_code", "reference_solution"):
                                self.assertTrue(part[key][lang].strip(), (q["slug"], part["part_number"], key))

    async def test_java_selection_survives_creation_start_and_reload(self):
        for level, style in (("mid", "greenfield"), ("junior", "debug_modify"), ("senior", "random")):
            with self.subTest(level=level, style=style):
                detail = await self.orchestrator.create_session(
                    self.db, 1, CreateKaratSessionPayload(
                        domain="backend", level=level, language="java", coding_style=style,
                        template_type="coding_50", mode="exam",
                    ),
                )
                self.assertEqual(detail.language, "java")
                self.assertIn("java", detail.supported_languages)
                qset = await self.db.get(KaratQuestionSet, detail.question_set_id)
                self.assertEqual(qset.level, level)
                key = "debug_starter_code" if detail.coding_style == "debug_modify" else "starter_code"
                for part in qset.blueprint_json["coding_parts"]:
                    code = detail.latest_code_by_part[str(part["part_number"])]
                    self.assertEqual(code, part[key]["java"])
                    self.assertIn("public class Main", code)
                    self.assertIn(part["entry_function"]["java"], code)

                await self.orchestrator.start_session(self.db, detail.session_uid, 1)
                self.session.expire_all()
                loaded = await self.orchestrator.get_session_detail(self.db, detail.session_uid, 1)
                self.assertEqual(loaded.language, "java")
                self.assertIn("java", loaded.supported_languages)
                self.assertEqual(loaded.unlocked_parts[0].starter_code["java"], detail.latest_code_by_part["1"])

    async def test_data_sets_available_after_seed_sync_in_both_coding_styles(self):
        options = await self.orchestrator.list_question_sets(self.db, "data")
        by_slug = {q["slug"]: q for q in options}
        self.assertEqual(len(by_slug), 12)
        # Test each set's two styles on a separate day.
        clock = self.enterContext(patch("app.services.karat.session_quota._now_utc"))
        for day, item in enumerate(DATA_SEED_SETS):
            clock.return_value = datetime(2026, 1, 1, tzinfo=timezone.utc) + timedelta(days=day)
            q = by_slug[item["slug"]]
            language, = q["supported_languages"]
            for style in ("greenfield", "debug_modify"):
                with self.subTest(slug=q["slug"], style=style):
                    detail = await self.orchestrator.create_session(
                        self.db, 1, CreateKaratSessionPayload(
                            question_set_id=q["id"], domain="data", level=q["level"],
                            template_type="coding_3", language=language, coding_style=style,
                        ),
                    )
                    self.assertEqual(detail.question_set_id, q["id"])
                    self.assertEqual(detail.coding_style, style)
                    self.assertEqual(detail.total_discussions, 3)
                    key = "debug_starter_code" if style == "debug_modify" else "starter_code"
                    expected = {
                        str(p["part_number"]): p[key][language]
                        for p in item["blueprint"]["coding_parts"]
                    }
                    self.assertEqual(detail.latest_code_by_part, expected)

    async def test_explicit_set_and_redo_never_replace_selected_language(self):
        sets = await self.orchestrator.list_question_sets(self.db, "data")
        sql_set = next(q for q in sets if q["supported_languages"] == ["sql"])
        with self.assertRaisesRegex(ValueError, "JAVA"):
            await self.orchestrator.create_session(
                self.db, 1, CreateKaratSessionPayload(domain="data", language="java"),
            )
        with self.assertRaisesRegex(ValueError, "PYTHON"):
            await self.orchestrator.create_session(
                self.db, 1,
                CreateKaratSessionPayload(domain="data", language="python", question_set_id=sql_set["id"]),
            )
        first = await self.orchestrator.create_session(
            self.db, 1, CreateKaratSessionPayload(domain="data", language="sql", question_set_id=sql_set["id"]),
        )
        redo = await self.orchestrator.create_session(
            self.db, 1,
            CreateKaratSessionPayload(domain="data", language="sql", redo_from_session_uid=first.session_uid),
        )
        self.assertEqual(redo.language, "sql")
        self.assertIn("sql", redo.supported_languages)

    async def test_session_lifecycle_sse_turn_evaluation_and_redo(self):
        inserted = await ensure_seed_question_sets(self.db)
        self.assertGreaterEqual(inserted, 6)
        # Idempotent second call inserts 0
        self.assertEqual(await ensure_seed_question_sets(self.db), 0)

        # 1. Create standard_60 backend session
        detail = await self.orchestrator.create_session(
            self.db,
            user_id=1,
            payload=CreateKaratSessionPayload(
                domain="backend",
                level="mid",
                template_type="standard_60",
                mode="exam",
                accent="in",
                speech_rate="normal",
                language="python",
            ),
        )
        self.assertEqual(detail.phase, KaratPhase.LOBBY.value)
        self.assertEqual(detail.unlocked_part, 0)

        # 2. Start session -> enters DISCUSSION
        started = await self.orchestrator.start_session(self.db, detail.session_uid, user_id=1)
        self.assertEqual(started.phase, KaratPhase.DISCUSSION.value)
        self.assertIsNotNone(started.current_discussion_prompt)

        # 3. Stream a voice turn: STT -> Streaming LLM -> Concurrent TTS -> state_update -> done
        async def fake_stream_chat(**kwargs):
            yield "That is a solid caching strategy. ", 0
            yield "Let's move straight into Coding Part 1 now.\n", 0
            yield '[[CTRL:{"action":"ENTER_CODING","hint_level":0}]]', 420

        with (
            patch("app.services.karat.orchestrator.db_client.async_session", return_value=self.db),
            patch(
                "app.services.karat.orchestrator.karat_stt_service.transcribe",
                new=AsyncMock(return_value=("I would invalidate Redis keys immediately on revocation.", 35)),
            ),
            patch(
                "app.services.karat.orchestrator.karat_llm_adapter.stream_chat",
                side_effect=fake_stream_chat,
            ),
            patch(
                "app.services.karat.orchestrator.karat_tts_service.synthesize",
                new=AsyncMock(return_value=b"FAKE_MP3_BYTES"),
            ),
            patch(
                "app.services.karat.orchestrator.token_record_service.record_token_usage",
                new=AsyncMock(),
            ),
        ):
            frames = []
            async for frame in self.orchestrator.stream_candidate_turn(
                session_uid=detail.session_uid,
                user_id=1,
                audio_bytes=b"FAKE_WEBM",
                audio_mime="audio/webm",
                audio_filename="speech.webm",
                fallback_text=None,
                current_code="",
                language="python",
                part_number=1,
                last_run_summary=None,
                client_ip="127.0.0.1",
                request_path="/api_v1/karat/sessions/turn",
            ):
                frames.append(frame)

        event_names = [f.split("\n")[0].replace("event: ", "") for f in frames]
        self.assertIn("user_transcript", event_names)
        self.assertIn("ai_text_delta", event_names)
        self.assertIn("ai_audio_chunk", event_names)
        self.assertIn("state_update", event_names)
        self.assertEqual(event_names[-1], "done")

        # Verify DB transitioned into CODING_P1 and unlocked Part 1
        refreshed = await self.orchestrator.get_session_detail(self.db, detail.session_uid, user_id=1)
        self.assertEqual(refreshed.phase, KaratPhase.CODING_P1.value)
        self.assertEqual(refreshed.unlocked_part, 1)
        self.assertEqual(len(refreshed.unlocked_parts), 1)
        self.assertEqual(len(refreshed.transcript), 2)

        # 4. Run evaluation background worker -> produces KaratEvaluation & completes AITask
        eval_task = AITask(user_id=1, task_type="KARAT_EVALUATE", status=TaskStatus.PENDING)
        self.session.add(eval_task)
        db_sess = self.session.scalars(
            select(KaratSession).where(KaratSession.session_uid == detail.session_uid)
        ).first()
        db_sess.latest_code_by_part = {"1": "def find_mismatched_entries(r): return [[], []]"}
        db_sess.eval_task_id = eval_task.task_id
        self.session.commit()

        fake_eval_response = (
            {
                "karat_recommendation": "Invite to Next Round",
                "overall_score": 78.5,
                "dimension_scores": {
                    "problem_solving": 3.2,
                    "working_code": 3.1,
                    "complexity_analysis": 3.0,
                    "autonomy_pacing": 3.4,
                    "english_communication": 3.1,
                },
                "executive_summary": "Solid backend discussion and working Part 1 implementation.",
                "part_feedback": [
                    {
                        "part_number": 1,
                        "status": "completed",
                        "feedback": "Clean O(N) solution.",
                        "approach_walkthrough": "Use a set to track employees currently inside the building and flag mismatched enter/exit transitions in one pass.",
                        "improvement_tips": ["Explicitly state O(N) time and O(U) space complexity before coding."],
                    }
                ],
                "debrief": {
                    "pacing_diagnosis": "技术问答用时适中，Part 1 推进流畅，下次可把 Part 1 控制在 12 分钟以内为 Part 3 留出充足余量。",
                    "discussion_reviews": [
                        {
                            "question_id": "dq_1",
                            "topic": "Cache Invalidation",
                            "verdict": "adequate",
                            "candidate_answer_summary": "提到撤销权限时立即失效 Redis key。",
                            "covered_points": ["即时删除缓存 Key"],
                            "missed_points": ["短 TTL 兜底与事件队列防丢消息"],
                            "better_answer_zh": "优先采用撤销权限时同步删除 Redis key，同时配合 30 秒短 TTL 与异步事件队列重试作为双保险。",
                            "better_answer_en": "I would trigger synchronous cache eviction upon revocation, paired with a short TTL and an event-driven fallback to prevent stale reads.",
                            "coaching_tip": "回答系统设计权衡时，先给主方案再补故障兜底机制。",
                        }
                    ],
                    "next_attempt_plan": [
                        {
                            "priority": "P0",
                            "category": "编码节奏",
                            "title": "前 2 分钟先对齐边界与复杂度",
                            "action": "动笔前先口头复述输入格式、去重规则和目标 O(N) 复杂度。",
                            "karat_rule": "Karat 评分项明确独立考察 Problem Solving 与 Complexity Analysis。",
                        }
                    ],
                },
                "english_diagnostics": {
                    "fluency_summary": "Clear explanation of Redis invalidation.",
                    "vocabulary_feedback": "Good use of invalidation terminology.",
                    "speaking_upgrades": [
                        {
                            "original_quote": "I would invalidate Redis keys immediately on revocation.",
                            "improved_expression": "I would trigger synchronous cache eviction upon badge revocation with an event-driven fallback.",
                            "reason": "使用 cache eviction 与 event-driven fallback 更加贴近北美高级工程师口语习惯。",
                        }
                    ],
                    "reading_misses": [],
                },
            },
            900,
        )

        fake_pass_exec = SimpleNamespace(
            passed_tests=3, total_tests=3, cases=[], stdout="", stderr=""
        )

        with (
            patch.object(karat_evaluator.db_client, "async_session", return_value=self.db),
            patch.object(
                karat_evaluator.karat_sandbox_service,
                "run_structured_tests",
                new=AsyncMock(return_value=fake_pass_exec),
            ),
            patch.object(
                karat_evaluator.karat_llm_adapter,
                "generate_json",
                new=AsyncMock(return_value=fake_eval_response),
            ),
            patch.object(
                karat_evaluator.token_record_service,
                "record_token_usage",
                new=AsyncMock(),
            ),
            patch.object(karat_evaluator, "capture_event"),
        ):
            await background_karat_evaluate_task(
                task_id=eval_task.task_id,
                session_uid=detail.session_uid,
                user_id=1,
                ip="127.0.0.1",
                request_path="/api_v1/karat/finish",
            )

        self.session.refresh(eval_task)
        self.assertEqual(eval_task.status, TaskStatus.COMPLETED)
        report = await get_evaluation_report(self.db, detail.session_uid, user_id=1)
        self.assertIsNotNone(report)
        self.assertEqual(report.karat_recommendation, "Invite to Next Round")
        self.assertEqual(len(report.english_diagnostics.speaking_upgrades), 1)
        self.assertTrue(report.has_ai_debrief)
        self.assertTrue(bool(report.debrief.pacing_diagnosis))
        self.assertGreaterEqual(len(report.debrief.discussion_reviews), 1)
        self.assertTrue(bool(report.debrief.discussion_reviews[0].better_answer_en))
        self.assertEqual(len(report.debrief.next_attempt_plan), 1)
        self.assertTrue(bool(report.part_breakdown[0].prompt_markdown))
        self.assertTrue(bool(report.part_breakdown[0].approach_walkthrough))

        # 4b. Interactive AI Debrief Coach streams SSE & persists chat messages
        async def fake_coach_stream(**kwargs):
            yield "### Part 1 复盘\n你的实现思路清晰，", 0
            yield "建议补上空数组边界单测。", 280

        with (
            patch.object(karat_debrief_coach.db_client, "async_session", return_value=self.db),
            patch.object(
                karat_debrief_coach.karat_llm_adapter,
                "stream_chat",
                side_effect=fake_coach_stream,
            ),
            patch.object(
                karat_debrief_coach.token_record_service,
                "record_token_usage",
                new=AsyncMock(),
            ),
        ):
            coach_frames = []
            async for frame in karat_debrief_coach.stream_debrief_chat(
                session_uid=detail.session_uid,
                user_id=1,
                payload=DebriefChatPayload(
                    message="请帮我逐行对比 Part 1 和参考答案",
                    focus_context="Coding Part 1",
                ),
                client_ip="127.0.0.1",
                request_path="/api_v1/karat/debrief/chat",
            ):
                coach_frames.append(frame)

        coach_events = [f.split("\n")[0].replace("event: ", "") for f in coach_frames]
        self.assertIn("coach_delta", coach_events)
        self.assertEqual(coach_events[-1], "coach_done")

        report_after_chat = await get_evaluation_report(self.db, detail.session_uid, user_id=1)
        self.assertEqual(len(report_after_chat.debrief_chat), 2)
        self.assertEqual(report_after_chat.debrief_chat[0].role, "user")
        self.assertIn("Part 1 复盘", report_after_chat.debrief_chat[1].content)

        # 4c. Legacy report (debrief_json=None) hydrates prompts and supports one-click regenerate
        ev_row = self.session.scalars(
            select(KaratEvaluation).where(KaratEvaluation.session_id == db_sess.id)
        ).first()
        ev_row.debrief_json = None
        self.session.commit()

        legacy_report = await get_evaluation_report(self.db, detail.session_uid, user_id=1)
        self.assertFalse(legacy_report.has_ai_debrief)
        self.assertGreaterEqual(len(legacy_report.debrief.discussion_reviews), 1)

        with (
            patch.object(
                karat_debrief_coach.karat_llm_adapter,
                "generate_json",
                new=AsyncMock(
                    return_value=(
                        {
                            "pacing_diagnosis": "升级后的节奏复盘。",
                            "discussion_reviews": fake_eval_response[0]["debrief"]["discussion_reviews"],
                            "next_attempt_plan": fake_eval_response[0]["debrief"]["next_attempt_plan"],
                            "part_coaching": [
                                {
                                    "part_number": 1,
                                    "approach_walkthrough": "升级后的最优解拆解。",
                                    "improvement_tips": ["先处理去重边界。"],
                                }
                            ],
                        },
                        520,
                    )
                ),
            ),
            patch.object(
                karat_debrief_coach.token_record_service,
                "record_token_usage",
                new=AsyncMock(),
            ),
        ):
            upgraded = await karat_debrief_coach.regenerate_debrief_for_session(
                db=self.db,
                session_uid=detail.session_uid,
                user_id=1,
                client_ip="127.0.0.1",
                request_path="/api_v1/karat/debrief/regenerate",
            )
        self.assertTrue(upgraded.has_ai_debrief)
        self.assertEqual(upgraded.debrief.pacing_diagnosis, "升级后的节奏复盘。")
        self.assertEqual(upgraded.part_breakdown[0].approach_walkthrough, "升级后的最优解拆解。")

        # 5. Redo creates a new session with a DIFFERENT question set linked to parent
        redo_detail = await self.orchestrator.create_session(
            self.db,
            user_id=1,
            payload=CreateKaratSessionPayload(
                domain="backend",
                level="mid",
                template_type="coding_50",
                mode="exam",
                redo_from_session_uid=detail.session_uid,
            ),
        )
        self.assertEqual(redo_detail.parent_session_uid, detail.session_uid)
        self.assertNotEqual(redo_detail.question_set_id, detail.question_set_id)

        # coding_50 skips discussion and opens Part 1 directly
        redo_started = await self.orchestrator.start_session(self.db, redo_detail.session_uid, user_id=1)
        self.assertEqual(redo_started.phase, KaratPhase.CODING_P1.value)
        self.assertEqual(redo_started.unlocked_part, 1)

        # 6. Chinese onboarding session returns localized Chinese title & prompts
        zh_detail = await self.orchestrator.create_session(
            self.db,
            user_id=1,
            payload=CreateKaratSessionPayload(
                domain="backend",
                level="mid",
                template_type="standard_60",
                interview_language="zh",
                mode="practice",
                language="python",
            ),
        )
        self.assertEqual(zh_detail.interview_language, "zh")
        self.assertTrue(any("\u4e00" <= ch <= "\u9fff" for ch in zh_detail.question_title))
        zh_started = await self.orchestrator.start_session(self.db, zh_detail.session_uid, user_id=1)
        self.assertIsNotNone(zh_started.current_discussion_prompt)
        self.assertTrue(any("\u4e00" <= ch <= "\u9fff" for ch in zh_started.current_discussion_prompt))


class KaratGptProviderRoutingTest(unittest.IsolatedAsyncioTestCase):
    def test_five_karat_gpt_models_resolve_to_openai_provider(self):
        from app.core.karat_models import (
            KARAT_GPT_MODELS,
            get_karat_model_provider,
            resolve_karat_model_key,
        )

        expected_keys = [
            "gpt-6.1-terra",
            "gpt-5.6-sol",
            "gpt-6.1-sol",
            "gpt-6.2-sol",
            "gpt-6.3-astra",
        ]
        self.assertEqual([m["key"] for m in KARAT_GPT_MODELS], expected_keys)
        for key in expected_keys:
            self.assertEqual(resolve_karat_model_key(key, "gpt-6.1-terra"), key)
            self.assertEqual(get_karat_model_provider(key), "openai")
        with self.assertRaises(ValueError):
            resolve_karat_model_key("gemini-4-neon", "gpt-6.2-sol")
        self.assertEqual(get_karat_model_provider("gemini-4-hydrogen"), "gemini")
        self.assertEqual(get_karat_model_provider("gemini-4-neon"), "gemini")

    async def test_karat_gpt_routes_to_xpc_client_without_touching_tts_stt_openai(self):
        from app.services.karat import llm_adapter as llm_adapter_mod
        from app.services.karat import stt as stt_mod
        from app.services.karat import tts as tts_mod
        from app.clients import openai as default_openai_mod

        # Confirm TTS & STT remain bound to the original OpenAI client
        self.assertIs(stt_mod.get_openai_client, default_openai_mod.get_openai_client)
        self.assertIs(tts_mod.get_openai_client, default_openai_mod.get_openai_client)

        async def fake_stream():
            yield SimpleNamespace(
                choices=[SimpleNamespace(delta=SimpleNamespace(content="Hello XPC"))],
                usage=None,
            )
            yield SimpleNamespace(
                choices=[],
                usage=SimpleNamespace(total_tokens=42),
            )

        fake_json_resp = SimpleNamespace(
            choices=[SimpleNamespace(message=SimpleNamespace(content='{"score": 95}'))],
            usage=SimpleNamespace(total_tokens=66),
        )

        fake_xpc = SimpleNamespace(
            chat=SimpleNamespace(
                completions=SimpleNamespace(
                    create=AsyncMock(side_effect=[fake_stream(), fake_json_resp])
                )
            )
        )

        with (
            patch.object(llm_adapter_mod, "get_xpc_openai_client", return_value=fake_xpc) as mock_xpc,
            patch.object(default_openai_mod, "get_openai_client", side_effect=AssertionError("Must not use default OpenAI client for Karat GPT")),
        ):
            deltas = []
            tokens_seen = 0
            async for delta, tok in llm_adapter_mod.karat_llm_adapter.stream_chat(
                model_key="gpt-6.1-sol",
                system_prompt="You are a Karat interviewer.",
                messages=[{"role": "user", "content": "Hi"}],
            ):
                if delta:
                    deltas.append(delta)
                if tok:
                    tokens_seen = tok

            parsed, json_tokens = await llm_adapter_mod.karat_llm_adapter.generate_json(
                model_key="gpt-6.3-astra",
                system_prompt="Return JSON.",
                user_prompt="Score this.",
            )

        self.assertEqual(mock_xpc.call_count, 2)
        self.assertEqual("".join(deltas), "Hello XPC")
        self.assertEqual(tokens_seen, 42)
        self.assertEqual(parsed, {"score": 95})
        self.assertEqual(json_tokens, 66)


class KaratAdminAutopilotTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.engine = create_engine("sqlite://")
        for tbl in (
            User.__table__,
            KaratDepartment.__table__,
            KaratUserProfile.__table__,
            AITask.__table__,
            KaratQuestionSet.__table__,
            KaratQuotaResetRequest.__table__,
            KaratSession.__table__,
            KaratTranscriptTurn.__table__,
            KaratCodeSnapshot.__table__,
            KaratEvaluation.__table__,
        ):
            tbl.create(self.engine)
        self.session = Session(self.engine)
        self.session.add(User(id=1, username="admin", email="admin@example.com", password="x", is_superuser=True))
        self.session.commit()
        self.db = AsyncSessionAdapter(self.session)
        await ensure_seed_question_sets(self.db)
        self.orchestrator = KaratOrchestratorService()

    async def asyncTearDown(self):
        self.session.close()
        self.engine.dispose()

    async def test_ai_assist_route_open_to_all_authenticated_users(self):
        from app.depends.jwt_guard import (
            verify_karat_autopilot_user,
            verify_superuser,
            verify_user,
        )
        from app.router.karat import router as karat_router

        matched = [
            r for r in karat_router.routes
            if getattr(r, "path", "").endswith("/sessions/{session_uid}/admin/autopilot")
        ]
        self.assertEqual(len(matched), 1)
        dep_callables = [d.call for d in matched[0].dependant.dependencies]
        # Open to all authenticated users (verify_user), no superuser/autopilot privilege gate
        self.assertIn(verify_user, dep_callables)
        self.assertNotIn(verify_karat_autopilot_user, dep_callables)
        self.assertNotIn(verify_superuser, dep_callables)

    async def test_autopilot_answer_and_code_generation_and_ownership(self):
        from app.schemas.karat import KaratAdminAutopilotPayload
        from app.services.karat import autopilot as autopilot_mod

        detail = await self.orchestrator.create_session(
            self.db,
            user_id=1,
            payload=CreateKaratSessionPayload(
                domain="backend",
                level="mid",
                template_type="standard_60",
                interview_language="zh",
                mode="practice",
                language="python",
            ),
        )
        await self.orchestrator.start_session(self.db, detail.session_uid, user_id=1)

        # Ownership check: another user_id cannot autopilot user 1's session
        with self.assertRaises(PermissionError):
            await autopilot_mod.generate_admin_autopilot_response(
                db=self.db,
                session_uid=detail.session_uid,
                user_id=999,
                payload=KaratAdminAutopilotPayload(action="answer", quality="correct"),
                client_ip="127.0.0.1",
                request_path="/api_v1/karat/sessions/test/admin/autopilot",
            )

        # Code action blocked before coding phase unlocks
        with self.assertRaises(ValueError):
            await autopilot_mod.generate_admin_autopilot_response(
                db=self.db,
                session_uid=detail.session_uid,
                user_id=1,
                payload=KaratAdminAutopilotPayload(action="code", quality="correct"),
                client_ip="127.0.0.1",
                request_path="/api_v1/karat/sessions/test/admin/autopilot",
            )

        # Spoken answer generation works across tiers
        with (
            patch.object(
                autopilot_mod.karat_llm_adapter,
                "generate_json",
                new=AsyncMock(
                    return_value=(
                        {
                            "answer_text": "我会采用撤销权限时同步删除 Redis 缓存并辅以短 TTL 兜底。",
                            "explanation": "模拟高分完整回答",
                        },
                        120,
                    )
                ),
            ),
            patch.object(
                autopilot_mod.token_record_service,
                "record_token_usage",
                new=AsyncMock(),
            ),
        ):
            res = await autopilot_mod.generate_admin_autopilot_response(
                db=self.db,
                session_uid=detail.session_uid,
                user_id=1,
                payload=KaratAdminAutopilotPayload(action="answer", quality="correct"),
                client_ip="127.0.0.1",
                request_path="/api_v1/karat/sessions/test/admin/autopilot",
            )
            self.assertEqual(res.action, "answer")
            self.assertEqual(res.quality, "correct")
            self.assertIn("Redis", res.answer_text or "")
            self.assertEqual(res.tokens_used, 120)

        # Unlock Part 1 and test code generation + markdown fence stripping
        db_sess = self.session.scalars(
            select(KaratSession).where(KaratSession.session_uid == detail.session_uid)
        ).first()
        db_sess.unlocked_part = 1
        db_sess.phase = KaratPhase.CODING_P1.value
        self.session.commit()

        with (
            patch.object(
                autopilot_mod.karat_llm_adapter,
                "generate_json",
                new=AsyncMock(
                    return_value=(
                        {
                            "code": "```python\ndef solve(x):\n    return x\n```",
                            "answer_text": "已完成部分实现。",
                            "explanation": "模拟部分正确代码（缺少排序）",
                        },
                        180,
                    )
                ),
            ),
            patch.object(
                autopilot_mod.token_record_service,
                "record_token_usage",
                new=AsyncMock(),
            ),
        ):
            code_res = await autopilot_mod.generate_admin_autopilot_response(
                db=self.db,
                session_uid=detail.session_uid,
                user_id=1,
                payload=KaratAdminAutopilotPayload(
                    action="code", quality="partial", part_number=1, language="python"
                ),
                client_ip="127.0.0.1",
                request_path="/api_v1/karat/sessions/test/admin/autopilot",
            )
            self.assertEqual(code_res.action, "code")
            self.assertEqual(code_res.quality, "partial")
            self.assertTrue((code_res.code or "").startswith("def solve(x):"))
            self.assertNotIn("```", code_res.code or "")

        # Verify server-side tamper-resistant detection when user sends AI-generated answer
        # even WITHOUT passing ai_assisted=True (e.g., filled into input box & slightly edited)
        async def fake_stream_chat(**kwargs):
            yield "不错的方案。[[CTRL:{\"action\":\"NONE\",\"hint_level\":0}]]", 50

        with (
            patch("app.services.karat.orchestrator.db_client.async_session", return_value=self.db),
            patch(
                "app.services.karat.orchestrator.karat_llm_adapter.stream_chat",
                side_effect=fake_stream_chat,
            ),
            patch(
                "app.services.karat.orchestrator.karat_tts_service.synthesize",
                new=AsyncMock(return_value=b"FAKE_MP3"),
            ),
            patch(
                "app.services.karat.orchestrator.token_record_service.record_token_usage",
                new=AsyncMock(),
            ),
        ):
            frames = []
            async for frame in self.orchestrator.stream_candidate_turn(
                session_uid=detail.session_uid,
                user_id=1,
                audio_bytes=None,
                audio_mime=None,
                audio_filename=None,
                fallback_text="我会采用撤销权限时同步删除 Redis 缓存并辅以短 TTL 兜底。",
                current_code="def solve(x):\n    return x\n",
                language="python",
                part_number=1,
                last_run_summary=None,
                client_ip="127.0.0.1",
                request_path="/api_v1/karat/sessions/turn",
                ai_assisted=False,
            ):
                frames.append(frame)

        user_frame = next(f for f in frames if f.startswith("event: user_transcript"))
        user_payload = json.loads(user_frame.split("data: ", 1)[1])
        self.assertTrue(user_payload["ai_assisted"])
        self.assertEqual(user_payload["ai_assist_quality"], "correct")

        # Run the AI-generated code and confirm snapshot & CMS analytics flag everything accurately
        with patch(
            "app.services.karat.orchestrator.karat_sandbox_service.run_free_code",
            new=AsyncMock(
                return_value=SimpleNamespace(stdout="ok", stderr="", runtime_ms=12, exit_code=0, timed_out=False, passed_tests=0, total_tests=0, cases=[])
            ),
        ):
            await self.orchestrator.run_free_code(
                self.db,
                detail.session_uid,
                user_id=1,
                payload=RunCodePayload(
                    part_number=1,
                    language="python",
                    code="def solve(x):\n    return x\n",
                    elapsed_seconds=60,
                    ai_assisted=False,  # Even without client flag, server matches AI snapshot!
                ),
            )

        # User session detail & history include AI markers
        sess_detail = await self.orchestrator.get_session_detail(self.db, detail.session_uid, user_id=1)
        cand_turns = [t for t in sess_detail.transcript if t.role == "candidate"]
        self.assertEqual(len(cand_turns), 1)
        self.assertTrue(cand_turns[0].ai_assisted)
        self.assertEqual(cand_turns[0].ai_assist_quality, "correct")

        hist = await self.orchestrator.list_user_history(self.db, user_id=1)
        self.assertEqual(hist[0].ai_assist_count, 2)  # 1 answer + 1 code, no double-counting

        # CMS Analytics & Session Inspector show full AI audit trail
        from app.services.karat.admin_analytics import karat_admin_analytics_service

        ov = await karat_admin_analytics_service.get_overview(self.db, days=30)
        self.assertEqual(ov.ai_assisted_sessions, 1)

        listed = await karat_admin_analytics_service.list_sessions(self.db)
        self.assertEqual(listed.items[0].ai_assist_count, 2)
        self.assertEqual(listed.items[0].ai_assist_answer_count, 1)
        self.assertEqual(listed.items[0].ai_assist_code_count, 1)
        self.assertIn("含AI辅助作答", listed.items[0].friction_flags)

        admin_detail = await karat_admin_analytics_service.get_session_detail(self.db, detail.session_uid)
        admin_cand = [t for t in admin_detail.transcript if t.role == "candidate"]
        self.assertEqual(len(admin_cand), 1)
        self.assertTrue(admin_cand[0].ai_assisted)
        self.assertEqual(admin_cand[0].ai_assist_quality, "correct")
        self.assertEqual(admin_detail.session.ai_assisted_parts, [1])
        self.assertEqual(len(admin_detail.code_snapshots), 2)
        self.assertTrue(all(sn.ai_assisted for sn in admin_detail.code_snapshots))
        self.assertEqual(admin_detail.code_snapshots[0].trigger_type, "ai_assist")
        self.assertEqual(admin_detail.code_snapshots[0].ai_assist_source, "ai_generated")
        self.assertEqual(admin_detail.code_snapshots[1].ai_assist_quality, "partial")
        self.assertEqual(admin_detail.code_snapshots[1].ai_assist_source, "part_tainted")

    async def test_anti_bypass_verbal_paraphrase_peek_skip_and_code_rewrite(self):
        from app.schemas.karat import KaratAdminAutopilotPayload
        from app.services.karat import autopilot as autopilot_mod
        from app.services.karat.admin_analytics import karat_admin_analytics_service

        detail = await self.orchestrator.create_session(
            self.db,
            user_id=1,
            payload=CreateKaratSessionPayload(
                domain="backend",
                level="mid",
                template_type="standard_60",
                interview_language="zh",
                mode="practice",
                language="python",
            ),
        )
        await self.orchestrator.start_session(self.db, detail.session_uid, user_id=1)

        # Bypass Attempt 1: Call AI answer, then verbally paraphrase with 0% lexical overlap
        with (
            patch.object(
                autopilot_mod.karat_llm_adapter,
                "generate_json",
                new=AsyncMock(
                    return_value=(
                        {
                            "answer_text": "Use synchronous cache invalidation plus pub-sub fanout.",
                            "explanation": "correct",
                        },
                        80,
                    )
                ),
            ),
            patch.object(autopilot_mod.token_record_service, "record_token_usage", new=AsyncMock()),
        ):
            await autopilot_mod.generate_admin_autopilot_response(
                db=self.db,
                session_uid=detail.session_uid,
                user_id=1,
                payload=KaratAdminAutopilotPayload(action="answer", quality="correct"),
                client_ip="127.0.0.1",
                request_path="/api_v1/karat/sessions/test/admin/autopilot",
            )

        async def fake_stream_chat(**kwargs):
            yield "收到。[[CTRL:{\"action\":\"NONE\",\"hint_level\":0}]]", 30

        with (
            patch("app.services.karat.orchestrator.db_client.async_session", return_value=self.db),
            patch(
                "app.services.karat.orchestrator.karat_llm_adapter.stream_chat",
                side_effect=fake_stream_chat,
            ),
            patch(
                "app.services.karat.orchestrator.karat_tts_service.synthesize",
                new=AsyncMock(return_value=b"MP3"),
            ),
            patch(
                "app.services.karat.orchestrator.token_record_service.record_token_usage",
                new=AsyncMock(),
            ),
        ):
            frames = []
            async for frame in self.orchestrator.stream_candidate_turn(
                session_uid=detail.session_uid,
                user_id=1,
                audio_bytes=None,
                audio_mime=None,
                audio_filename=None,
                fallback_text="我直接用自己的话口述一遍完全不同的中文表达。",
                current_code="",
                language="python",
                part_number=1,
                last_run_summary=None,
                client_ip="127.0.0.1",
                request_path="/api_v1/karat/sessions/turn",
                ai_assisted=False,
            ):
                frames.append(frame)

        user_frame = next(f for f in frames if f.startswith("event: user_transcript"))
        self.assertTrue(json.loads(user_frame.split("data: ", 1)[1])["ai_assisted"])

        # Bypass Attempt 2: Call AI answer and NEVER send a reply (peek-and-skip)
        with (
            patch.object(
                autopilot_mod.karat_llm_adapter,
                "generate_json",
                new=AsyncMock(
                    return_value=(
                        {"answer_text": "Hidden peeked answer text.", "explanation": "peek"},
                        70,
                    )
                ),
            ),
            patch.object(autopilot_mod.token_record_service, "record_token_usage", new=AsyncMock()),
        ):
            await autopilot_mod.generate_admin_autopilot_response(
                db=self.db,
                session_uid=detail.session_uid,
                user_id=1,
                payload=KaratAdminAutopilotPayload(action="answer", quality="partial"),
                client_ip="127.0.0.1",
                request_path="/api_v1/karat/sessions/test/admin/autopilot",
            )

        # Unlock Part 1 & Part 2; Bypass Attempt 3: AI code on Part 1 -> Reset -> rewrite in JS (0% overlap)
        db_sess = self.session.scalars(
            select(KaratSession).where(KaratSession.session_uid == detail.session_uid)
        ).first()
        db_sess.unlocked_part = 2
        db_sess.phase = KaratPhase.CODING_P1.value
        self.session.commit()

        with (
            patch.object(
                autopilot_mod.karat_llm_adapter,
                "generate_json",
                new=AsyncMock(
                    return_value=(
                        {"code": "def f(a):\n    return sorted(set(a))\n", "explanation": "ok"},
                        90,
                    )
                ),
            ),
            patch.object(autopilot_mod.token_record_service, "record_token_usage", new=AsyncMock()),
        ):
            await autopilot_mod.generate_admin_autopilot_response(
                db=self.db,
                session_uid=detail.session_uid,
                user_id=1,
                payload=KaratAdminAutopilotPayload(
                    action="code", quality="correct", part_number=1, language="python"
                ),
                client_ip="127.0.0.1",
                request_path="/api_v1/karat/sessions/test/admin/autopilot",
            )

        # User resets & switches to JavaScript with completely renamed identifiers on Part 1,
        # AND writes honest code on Part 2 (no AI called on Part 2)
        with patch(
            "app.services.karat.orchestrator.karat_sandbox_service.run_free_code",
            new=AsyncMock(
                return_value=SimpleNamespace(stdout="ok", stderr="", runtime_ms=8, exit_code=0, timed_out=False, passed_tests=0, total_tests=0, cases=[])
            ),
        ):
            await self.orchestrator.run_free_code(
                self.db,
                detail.session_uid,
                user_id=1,
                payload=RunCodePayload(
                    part_number=1,
                    language="javascript",
                    code="function completelyRenamed(z) { return []; }",
                    elapsed_seconds=120,
                    ai_assisted=False,
                ),
            )
            await self.orchestrator.run_free_code(
                self.db,
                detail.session_uid,
                user_id=1,
                payload=RunCodePayload(
                    part_number=2,
                    language="python",
                    code="def honest_part2(x): return x",
                    elapsed_seconds=180,
                    ai_assisted=False,
                ),
            )

        admin_detail = await karat_admin_analytics_service.get_session_detail(self.db, detail.session_uid)
        # 2 answer assists (1 paraphrased + 1 unconsumed peek) + 1 code assist = 3
        self.assertEqual(admin_detail.session.ai_assist_answer_count, 2)
        self.assertEqual(admin_detail.session.ai_assist_code_count, 1)
        self.assertEqual(admin_detail.session.ai_assist_count, 3)
        self.assertEqual(admin_detail.session.ai_assisted_parts, [1])

        # Paraphrased turn flagged as post_assist_turn
        cand_turns = [t for t in admin_detail.transcript if t.role == "candidate"]
        self.assertEqual(len(cand_turns), 1)
        self.assertTrue(cand_turns[0].ai_assisted)
        self.assertEqual(cand_turns[0].ai_assist_source, "post_assist_turn")

        # Unconsumed peek surfaced inline in CMS audit transcript!
        peek_turns = [t for t in admin_detail.transcript if t.role == "ai_assist_audit"]
        self.assertEqual(len(peek_turns), 1)
        self.assertEqual(peek_turns[0].ai_assist_source, "unconsumed_peek")
        self.assertIn("Hidden peeked answer text", peek_turns[0].text)

        # Part 1 JS rewrite is STILL flagged as part_tainted; honest Part 2 stays clean!
        p1_snaps = [sn for sn in admin_detail.code_snapshots if sn.part_number == 1]
        p2_snaps = [sn for sn in admin_detail.code_snapshots if sn.part_number == 2]
        self.assertEqual(len(p1_snaps), 2)
        self.assertTrue(all(sn.ai_assisted for sn in p1_snaps))
        self.assertEqual(p1_snaps[1].ai_assist_source, "part_tainted")
        self.assertEqual(len(p2_snaps), 1)
        self.assertFalse(p2_snaps[0].ai_assisted)

    async def test_passive_integrity_telemetry_and_composite_chain_detection(self):
        from app.schemas.karat import TelemetryBatchPayload, TelemetryEventItem
        from app.services.karat.admin_analytics import karat_admin_analytics_service

        detail = await self.orchestrator.create_session(
            self.db,
            user_id=1,
            payload=CreateKaratSessionPayload(
                domain="backend",
                level="mid",
                template_type="standard_60",
                interview_language="zh",
                mode="practice",
                language="python",
            ),
        )
        await self.orchestrator.start_session(self.db, detail.session_uid, user_id=1)

        # Record a classic external AI tool chain: prompt_copy -> window_away (28s) -> external_paste (260 chars)
        # Plus a tiny 800ms flicker that MUST be ignored as noise!
        res = await self.orchestrator.record_telemetry_batch(
            self.db,
            detail.session_uid,
            user_id=1,
            payload=TelemetryBatchPayload(
                events=[
                    TelemetryEventItem(
                        event_type="window_away",
                        phase="CODING_P1",
                        part_number=1,
                        elapsed_seconds=100,
                        duration_ms=800,  # Noise < 1.5s -> ignored
                        reason="window_blur",
                    ),
                    TelemetryEventItem(
                        event_type="prompt_copy",
                        phase="CODING_P1",
                        part_number=1,
                        elapsed_seconds=300,
                        char_count=420,
                        preview="Given a list of badge access records...",
                    ),
                    TelemetryEventItem(
                        event_type="window_away",
                        phase="CODING_P1",
                        part_number=1,
                        elapsed_seconds=305,
                        duration_ms=28000,
                        reason="tab_hidden",
                    ),
                    TelemetryEventItem(
                        event_type="external_paste",
                        phase="CODING_P1",
                        part_number=1,
                        elapsed_seconds=338,
                        char_count=260,
                        line_count=12,
                        target="editor",
                        preview="def find_mismatched_entries(records):\n    inside = set()",
                    ),
                ]
            ),
        )
        self.assertEqual(res["recorded"], 3)

        # Ensure telemetry events do NOT leak into user dialogue transcript
        sess_detail = await self.orchestrator.get_session_detail(self.db, detail.session_uid, user_id=1)
        self.assertEqual(sess_detail.transcript, [])

        # CMS Overview & Sessions list surface low integrity + composite chain
        ov = await karat_admin_analytics_service.get_overview(self.db, days=30)
        self.assertEqual(ov.external_integrity_alert_sessions, 1)

        listed = await karat_admin_analytics_service.list_sessions(self.db)
        item = listed.items[0]
        self.assertEqual(item.integrity_level, "low")
        self.assertEqual(item.away_count, 1)
        self.assertEqual(item.away_total_seconds, 28)
        self.assertEqual(item.external_paste_count, 1)
        self.assertEqual(item.external_paste_max_chars, 260)
        self.assertEqual(item.prompt_copy_count, 1)
        self.assertEqual(item.suspicious_chain_count, 1)
        self.assertIn("切屏+粘贴链路", item.friction_flags)
        self.assertIn("外部粘贴", item.friction_flags)

        # CMS Session Inspector exposes full chronological integrity_events & chain descriptions
        admin_detail = await karat_admin_analytics_service.get_session_detail(self.db, detail.session_uid)
        self.assertEqual(len(admin_detail.transcript), 0)
        self.assertEqual(len(admin_detail.integrity_events), 3)
        self.assertEqual(
            [e.event_type for e in admin_detail.integrity_events],
            ["prompt_copy", "window_away", "external_paste"],
        )
        self.assertEqual(len(admin_detail.suspicious_chains), 1)
        self.assertIn("复制题干", admin_detail.suspicious_chains[0])
        self.assertIn("外部粘贴", admin_detail.suspicious_chains[0])

    async def test_dual_coding_style_random_greenfield_debug_modify_and_anti_inflation(self):
        from app.prompts.karat_interviewer import (
            build_interviewer_context_block,
            get_interviewer_system_prompt,
        )
        from app.services.karat.admin_analytics import karat_admin_analytics_service
        from app.services.karat.evaluator import _run_hidden_test_audit

        # 1. Explicit debug_modify loads debug_starter_code & debug_task_note (not blank starter)
        dbg_detail = await self.orchestrator.create_session(
            self.db,
            user_id=1,
            payload=CreateKaratSessionPayload(
                domain="backend",
                level="mid",
                template_type="coding_50",
                interview_language="zh",
                mode="practice",
                coding_style="debug_modify",
                language="python",
            ),
        )
        self.assertEqual(dbg_detail.coding_style, "debug_modify")
        started_dbg = await self.orchestrator.start_session(self.db, dbg_detail.session_uid, user_id=1)
        self.assertEqual(started_dbg.unlocked_part, 1)
        p1_view = started_dbg.unlocked_parts[0]
        self.assertTrue(bool(p1_view.debug_task_note))

        # Check starter code in debug_modify is the buggy code, distinct from empty greenfield starter
        gf_detail = await self.orchestrator.create_session(
            self.db,
            user_id=1,
            payload=CreateKaratSessionPayload(
                domain="backend",
                level="mid",
                template_type="coding_50",
                interview_language="zh",
                mode="practice",
                coding_style="greenfield",
                language="python",
                question_set_id=dbg_detail.question_set_id,
            ),
        )
        self.assertEqual(gf_detail.coding_style, "greenfield")
        self.assertNotEqual(
            dbg_detail.latest_code_by_part["1"].strip(),
            gf_detail.latest_code_by_part["1"].strip(),
        )

        # 2. Random coding_style resolves to either greenfield or debug_modify cleanly
        rand_detail = await self.orchestrator.create_session(
            self.db,
            user_id=1,
            payload=CreateKaratSessionPayload(
                domain="backend",
                level="mid",
                template_type="coding_50",
                coding_style="random",
                language="python",
            ),
        )
        self.assertIn(rand_detail.coding_style, ("greenfield", "debug_modify"))

        # 3. Interviewer prompt & context include debug rubric in debug_modify mode
        sys_prompt = get_interviewer_system_prompt("zh", "debug_modify")
        self.assertIn("已有代码理解、排错与改造", sys_prompt)
        qset_row = await self.db.get(KaratQuestionSet, dbg_detail.question_set_id)
        ctx_block = build_interviewer_context_block(
            domain="backend",
            level="mid",
            mode="practice",
            phase="CODING_P1",
            elapsed_seconds=60,
            duration_seconds=3000,
            unlocked_part=1,
            discussion_index=0,
            blueprint=qset_row.blueprint_json,
            current_code=dbg_detail.latest_code_by_part["1"],
            language="python",
            interview_language="zh",
            coding_style="debug_modify",
        )
        self.assertIn("DEBUG & MODIFY MODE CONTEXT", ctx_block)
        self.assertIn("Candidate Has Started Modifying Code Beyond Starter Template: False", ctx_block)

        # 4. Anti-inflation: leaving debug_starter_code untouched counts as attempted=False!
        bp = KaratBlueprint.model_validate(qset_row.blueprint_json)
        audit = await _run_hidden_test_audit(
            bp, "python", dbg_detail.latest_code_by_part, coding_style="debug_modify"
        )
        self.assertFalse(audit["1"]["attempted"])

        # 5. CMS Overview tracks coding_style_breakdown
        ov = await karat_admin_analytics_service.get_overview(self.db, days=30)
        style_keys = {b.key for b in ov.coding_style_breakdown}
        self.assertIn("debug_modify", style_keys)
        self.assertIn("greenfield", style_keys)

    async def test_soft_delete_hides_from_history_and_reopens_question_for_auto_pick(self):
        detail = await self.orchestrator.create_session(
            self.db,
            user_id=1,
            payload=CreateKaratSessionPayload(
                domain="backend",
                level="mid",
                template_type="standard_60",
                interview_language="zh",
                mode="practice",
                language="python",
            ),
        )
        first_qset_id = detail.question_set_id

        # Another user cannot soft-delete user 1's session
        with self.assertRaises(PermissionError):
            await self.orchestrator.soft_delete_session(
                self.db, detail.session_uid, user_id=999
            )

        # Before delete: appears in user history
        hist_before = await self.orchestrator.list_user_history(self.db, user_id=1)
        self.assertEqual([h.session_uid for h in hist_before], [detail.session_uid])

        # Soft delete
        res = await self.orchestrator.soft_delete_session(
            self.db, detail.session_uid, user_id=1
        )
        self.assertTrue(res["deleted"])

        # After delete: hidden from user history & cannot be resumed directly
        hist_after = await self.orchestrator.list_user_history(self.db, user_id=1)
        self.assertEqual(hist_after, [])
        with self.assertRaises(LookupError):
            await self.orchestrator.get_session_detail(self.db, detail.session_uid, user_id=1)

        # Row STILL exists in DB with deleted_at populated (preserved for CMS analytics)
        raw_row = self.session.scalars(
            select(KaratSession).where(KaratSession.session_uid == detail.session_uid)
        ).first()
        self.assertIsNotNone(raw_row)
        self.assertIsNotNone(raw_row.deleted_at)

        # Auto-pick ("自动匹配未刷套题") can pick the same question set again now!
        next_detail = await self.orchestrator.create_session(
            self.db,
            user_id=1,
            payload=CreateKaratSessionPayload(
                domain="backend",
                level="mid",
                template_type="standard_60",
                interview_language="zh",
                mode="practice",
                language="python",
            ),
        )
        self.assertEqual(next_detail.question_set_id, first_qset_id)

    async def test_coding_part_count_templates_visible_tests_and_no_complexity_prompts(self):
        from app.prompts.karat_interviewer import (
            build_interviewer_context_block,
            get_interviewer_system_prompt,
        )
        from app.schemas.karat import SessionEventPayload
        from app.services.karat.evaluator import _calibrate_recommendation

        # 1. Default payload creates 1-coding-part session (coding_1) with >= 3 discussion questions
        default_payload = CreateKaratSessionPayload(
            domain="backend",
            level="mid",
            interview_language="zh",
            mode="practice",
            coding_style="greenfield",
            language="python",
        )
        self.assertEqual(default_payload.template_type, "coding_1")
        s1 = await self.orchestrator.create_session(self.db, user_id=1, payload=default_payload)
        self.assertEqual(s1.template_type, "coding_1")
        self.assertEqual(s1.total_parts, 1)
        self.assertGreaterEqual(s1.total_discussions, 3)
        self.assertEqual(list(s1.latest_code_by_part.keys()), ["1"])

        # Unlock Part 1 via Q1 -> Q2 -> Q3 discussion progression
        started_s1 = await self.orchestrator.start_session(self.db, s1.session_uid, user_id=1)
        self.assertEqual(started_s1.phase, KaratPhase.DISCUSSION.value)
        self.assertEqual(started_s1.discussion_index, 0)
        row_s1 = self.session.scalars(
            select(KaratSession).where(KaratSession.session_uid == s1.session_uid)
        ).first()
        qset_s1 = await self.db.get(KaratQuestionSet, row_s1.question_set_id)
        bp_s1 = KaratBlueprint.model_validate(qset_s1.blueprint_json)

        ctx_dq1 = build_interviewer_context_block(
            domain="backend",
            level="mid",
            mode="practice",
            phase="DISCUSSION",
            elapsed_seconds=60,
            duration_seconds=2700,
            unlocked_part=0,
            discussion_index=0,
            blueprint=qset_s1.blueprint_json,
            language="python",
            interview_language="zh",
            max_coding_parts=1,
        )
        self.assertIn("DO NOT emit ENTER_CODING yet", ctx_dq1)

        self.orchestrator._apply_control_action(row_s1, bp_s1, "ADVANCE_DISCUSSION")
        self.assertEqual(row_s1.discussion_index, 1)
        self.assertEqual(row_s1.phase, KaratPhase.DISCUSSION.value)
        self.orchestrator._apply_control_action(row_s1, bp_s1, "ADVANCE_DISCUSSION")
        self.assertEqual(row_s1.discussion_index, 2)
        self.assertEqual(row_s1.phase, KaratPhase.DISCUSSION.value)
        self.orchestrator._apply_control_action(row_s1, bp_s1, "ADVANCE_DISCUSSION")
        self.assertEqual(row_s1.phase, KaratPhase.CODING_P1.value)
        self.assertEqual(row_s1.unlocked_part, 1)
        await self.db.commit()
        p1_detail = await self.orchestrator.get_session_detail(self.db, s1.session_uid, user_id=1)
        self.assertEqual(p1_detail.unlocked_part, 1)
        self.assertEqual(len(p1_detail.unlocked_parts), 1)
        p1_view = p1_detail.unlocked_parts[0]
        self.assertGreater(len(p1_view.visible_tests), 0)
        self.assertTrue(bool(p1_view.entry_function.get("python")))
        self.assertIsNotNone(p1_view.visible_tests[0].expected)

        # In 1-part template, UNLOCK_NEXT_PART from Part 1 transitions directly to WRAP_UP!
        note = self.orchestrator._apply_control_action(row_s1, bp_s1, "UNLOCK_NEXT_PART")
        self.assertEqual(row_s1.phase, KaratPhase.WRAP_UP.value)
        self.assertEqual(row_s1.unlocked_part, 1)
        self.assertIn("wrap-up", note.lower())

        # 2. 2-part template (coding_2) progresses Part 1 -> Part 2 -> WRAP_UP
        s2 = await self.orchestrator.create_session(
            self.db,
            user_id=1,
            payload=CreateKaratSessionPayload(
                domain="backend",
                level="mid",
                template_type="coding_2",
                interview_language="en",
                mode="practice",
                coding_style="greenfield",
                language="python",
            ),
        )
        self.assertEqual(s2.total_parts, 2)
        self.assertEqual(sorted(s2.latest_code_by_part.keys()), ["1", "2"])
        row_s2 = self.session.scalars(
            select(KaratSession).where(KaratSession.session_uid == s2.session_uid)
        ).first()
        qset_s2 = await self.db.get(KaratQuestionSet, row_s2.question_set_id)
        bp_s2 = KaratBlueprint.model_validate(qset_s2.blueprint_json)
        self.orchestrator._apply_control_action(row_s2, bp_s2, "ENTER_CODING")
        self.orchestrator._apply_control_action(row_s2, bp_s2, "UNLOCK_NEXT_PART")
        self.assertEqual(row_s2.unlocked_part, 2)
        self.assertEqual(row_s2.phase, KaratPhase.CODING_P2.value)
        self.orchestrator._apply_control_action(row_s2, bp_s2, "UNLOCK_NEXT_PART")
        self.assertEqual(row_s2.phase, KaratPhase.WRAP_UP.value)

        # 3. Single-part calibration allows Fast Track without requiring Part 2
        rec_ok = _calibrate_recommendation(
            "Fast Track",
            {"1": {"attempted": True, "sandbox_verified": True, "hidden_passed": 3, "hidden_total": 3}},
            candidate_turn_count=4,
            hint_count=0,
            total_parts=1,
        )
        self.assertEqual(rec_ok, "Fast Track")
        rec_partial = _calibrate_recommendation(
            "Fast Track",
            {"1": {"attempted": True, "sandbox_verified": True, "hidden_passed": 2, "hidden_total": 3}},
            candidate_turn_count=4,
            hint_count=0,
            total_parts=1,
        )
        self.assertEqual(rec_partial, "Invite to Next Round")

        # 4. Interviewer prompts & PART_SUBMITTED directives do NOT ask time/space complexity
        self.assertIn("绝对不要向候选人追问时间复杂度", get_interviewer_system_prompt("zh"))
        self.assertIn("NEVER ask the candidate to calculate or state Big-O", get_interviewer_system_prompt("en"))
        ctx_1 = build_interviewer_context_block(
            domain="backend",
            level="mid",
            mode="practice",
            phase="CODING_P1",
            elapsed_seconds=120,
            duration_seconds=2700,
            unlocked_part=1,
            discussion_index=0,
            blueprint=qset_s1.blueprint_json,
            language="python",
            interview_language="zh",
            max_coding_parts=1,
        )
        self.assertNotIn("Expected Complexity", ctx_1)
        self.assertIn("FINAL Coding Part (1/1)", ctx_1)

        row_s1.phase = KaratPhase.CODING_P1.value
        row_s1.unlocked_part = 1
        dir_final = self.orchestrator._build_event_directive(
            row_s1,
            bp_s1,
            SessionEventPayload(
                event_type="PART_SUBMITTED", part_number=1, passed_tests=2, total_tests=2
            ),
            "",
        )
        self.assertIn("WRAP_UP", dir_final)
        self.assertIn("不需要追问时间/空间复杂度", dir_final)

        row_s2.phase = KaratPhase.CODING_P1.value
        row_s2.unlocked_part = 1
        dir_next = self.orchestrator._build_event_directive(
            row_s2,
            bp_s2,
            SessionEventPayload(
                event_type="PART_SUBMITTED", part_number=1, passed_tests=2, total_tests=2
            ),
            "",
        )
        self.assertIn("UNLOCK_NEXT_PART", dir_next)
        self.assertIn("do NOT ask for time or space complexity", dir_next)

    async def test_cross_randomized_combos_and_discussion_pool_anti_repeat(self):
        from app.services.karat.session_planner import resolve_session_blueprint

        # Pick ONE specific backend mid question set that has Part 1, 2, 3 + debug variants
        target_qset = self.session.scalars(
            select(KaratQuestionSet).where(KaratQuestionSet.slug == "backend-cache-ttl-mid")
        ).first()
        self.assertIsNotNone(target_qset)

        # 1. Replay the EXACT SAME question set 6 times with coding_1 + coding_style="random":
        #    MUST produce all 6 unique (source_part_number, coding_style) combinations!
        seen_combos: set[tuple[int, str]] = set()
        dq_topics_by_run: list[set[str]] = []
        drawn_p2_or_p3_detail = None

        # The last creation is just after midnight in Beijing. History must still de-duplicate.
        now = datetime(2026, 1, 1, 15, 55, tzinfo=timezone.utc)
        self.enterContext(patch(
            "app.services.karat.session_quota._now_utc",
            side_effect=[now + timedelta(minutes=i) for i in range(6)],
        ))
        for _ in range(6):
            detail = await self.orchestrator.create_session(
                self.db,
                user_id=1,
                payload=CreateKaratSessionPayload(
                    domain="backend",
                    level="mid",
                    template_type="coding_1",
                    interview_language="zh",
                    mode="practice",
                    coding_style="random",
                    language="python",
                    question_set_id=target_qset.id,
                ),
            )
            self.assertEqual(detail.total_parts, 1)
            self.assertEqual(detail.total_discussions, 3)

            s_row = self.session.scalars(
                select(KaratSession).where(KaratSession.session_uid == detail.session_uid)
            ).first()
            self.assertIsNotNone(s_row.session_plan_json)
            selected_parts = s_row.session_plan_json["selected_part_numbers"]
            self.assertEqual(len(selected_parts), 1)
            src_part = selected_parts[0]
            seen_combos.add((src_part, detail.coding_style))

            resolved_bp, _ = resolve_session_blueprint(s_row, target_qset)
            self.assertEqual(len(resolved_bp.coding_parts), 1)
            self.assertEqual(resolved_bp.coding_parts[0].part_number, 1)
            self.assertEqual(len(resolved_bp.discussion_questions), 3)
            dq_topics_by_run.append({dq.topic for dq in resolved_bp.discussion_questions})

            # Unlock Part 1 to inspect PublicCodingPartView
            self.orchestrator._apply_control_action(s_row, resolved_bp, "ENTER_CODING")
            await self.db.commit()
            unlocked = await self.orchestrator.get_session_detail(self.db, detail.session_uid, user_id=1)
            p_view = unlocked.unlocked_parts[0]
            self.assertEqual(p_view.part_number, 1)
            self.assertEqual(p_view.source_part_number, src_part)
            if src_part > 1 and drawn_p2_or_p3_detail is None:
                drawn_p2_or_p3_detail = (src_part, p_view, unlocked)

        self.assertEqual(
            seen_combos,
            {
                (1, "greenfield"),
                (1, "debug_modify"),
                (2, "greenfield"),
                (2, "debug_modify"),
                (3, "greenfield"),
                (3, "debug_modify"),
            },
        )

        # 2. Standalone Part 2/3 attaches Part 1 shared_context_markdown & correct starter code!
        self.assertIsNotNone(drawn_p2_or_p3_detail)
        src_part, p_view, unlocked = drawn_p2_or_p3_detail
        self.assertTrue(bool(p_view.shared_context_markdown))
        if src_part == 2:
            # backend-cache-ttl-mid P2 explicitly references Part 1 -> auto_open must be True
            self.assertTrue(p_view.shared_context_auto_open)
            self.assertEqual(p_view.entry_function.get("python"), "simulate_lru_ttl_cache")

        # 3. Cross-set discussion mixing: first 2 runs on the exact same set must have ZERO topic overlap!
        self.assertEqual(len(dq_topics_by_run[0] & dq_topics_by_run[1]), 0)
        # Across 6 runs, at least 12 distinct discussion topics drawn from the backend mid pool!
        all_topics = set().union(*dq_topics_by_run)
        self.assertGreaterEqual(len(all_topics), 12)

        # 4. Legacy session (session_plan_json=None) resolves seamlessly
        legacy_row = self.session.scalars(
            select(KaratSession).where(KaratSession.question_set_id == target_qset.id)
        ).first()
        legacy_row.session_plan_json = None
        legacy_bp, legacy_meta = resolve_session_blueprint(legacy_row, target_qset)
        self.assertEqual(len(legacy_bp.coding_parts), 1)
        self.assertEqual(legacy_meta[1]["source_part_number"], 1)

    async def test_share_link_lifecycle_privacy_and_superadmin_report_export(self):
        from app.models.karat import KaratEvaluation
        from app.models.user import User
        from app.services.karat.evaluator import (
            enable_session_share,
            get_evaluation_report,
            get_shared_evaluation_report,
            revoke_session_share,
        )

        # Ensure owner user exists in test sqlite DB
        owner = self.session.get(User, 1)
        if not owner:
            owner = User(
                id=1,
                username="alice_dev",
                email="alice_private@example.com",
                hashed_password="x",
            )
            self.session.add(owner)
            self.session.commit()
        owner_username = owner.username
        owner_email = owner.email

        detail = await self.orchestrator.create_session(
            self.db,
            user_id=1,
            payload=CreateKaratSessionPayload(
                domain="backend",
                level="mid",
                template_type="coding_1",
                interview_language="zh",
                mode="practice",
                language="python",
            ),
        )
        s_row = self.session.scalars(
            select(KaratSession).where(KaratSession.session_uid == detail.session_uid)
        ).first()

        # 1. Cannot share before evaluation exists
        with self.assertRaises(ValueError):
            await enable_session_share(self.db, detail.session_uid, user_id=1)

        # Seed a completed evaluation record
        s_row.phase = KaratPhase.COMPLETED.value
        self.session.add(
            KaratEvaluation(
                session_id=s_row.id,
                karat_recommendation="Invite to Next Round",
                overall_score=84.5,
                dimension_scores_json={
                    "problem_solving": 3.4,
                    "working_code": 3.6,
                    "complexity_analysis": 3.2,
                    "autonomy_pacing": 3.5,
                    "english_communication": 3.3,
                },
                part_breakdown_json=[],
                hidden_test_summary_json={},
                english_diagnostics_json={
                    "fluency_summary": "Clear spoken structure.",
                    "vocabulary_feedback": "Good engineering terminology.",
                    "speaking_upgrades": [],
                    "reading_misses": [],
                },
                debrief_json={"pacing_diagnosis": "Good pacing.", "discussion_reviews": [], "next_attempt_plan": []},
                debrief_chat_json=[{"role": "user", "content": "private coach chat"}],
                executive_summary="Solid mid-level backend performance.",
                evaluator_model="gpt-6.2-sol",
            )
        )
        self.session.commit()

        # 2. Another non-admin user cannot share or read owner's report
        with self.assertRaises(PermissionError):
            await enable_session_share(self.db, detail.session_uid, user_id=999)
        with self.assertRaises(PermissionError):
            await get_evaluation_report(self.db, detail.session_uid, user_id=999)

        # 3. Owner enables share (idempotent token) & public viewer loads privacy-safe shared report
        st1 = await enable_session_share(self.db, detail.session_uid, user_id=1)
        self.assertTrue(st1.is_shared)
        self.assertTrue(bool(st1.share_token))
        st2 = await enable_session_share(self.db, detail.session_uid, user_id=1)
        self.assertEqual(st1.share_token, st2.share_token)

        shared = await get_shared_evaluation_report(self.db, st1.share_token)
        self.assertEqual(shared.candidate_name, owner_username)
        self.assertEqual(shared.karat_recommendation, "Invite to Next Round")
        self.assertEqual(shared.overall_score, 84.5)
        # Ensure private fields (email, debrief_chat, evaluator_model) are NOT exposed on KaratSharedReport
        dumped = shared.model_dump(mode="json")
        self.assertNotIn("email", dumped)
        self.assertNotIn("debrief_chat", dumped)
        self.assertNotIn("evaluator_model", dumped)
        if owner_email:
            self.assertNotIn(owner_email, json.dumps(dumped))

        # 4. Revoking immediately invalidates the old share link
        revoked = await revoke_session_share(self.db, detail.session_uid, user_id=1)
        self.assertFalse(revoked.is_shared)
        with self.assertRaises(LookupError):
            await get_shared_evaluation_report(self.db, st1.share_token)

        # 5. Superadmin (is_admin=True / allow_admin=True) can export report & manage share for ANY user
        admin_report = await get_evaluation_report(self.db, detail.session_uid, allow_admin=True)
        self.assertIsNotNone(admin_report)
        self.assertFalse(admin_report.is_shared)
        admin_share = await enable_session_share(self.db, detail.session_uid, is_admin=True)
        self.assertTrue(admin_share.is_shared)
        self.assertNotEqual(admin_share.share_token, st1.share_token)
        admin_revoked = await revoke_session_share(self.db, detail.session_uid, is_admin=True)
        self.assertFalse(admin_revoked.is_shared)

    async def test_stream_candidate_turn_records_ttfa_first_response_not_full_turn_drain(self):
        import asyncio
        from contextlib import asynccontextmanager

        detail = await self.orchestrator.create_session(
            self.db,
            user_id=1,
            payload=CreateKaratSessionPayload(
                domain="backend",
                level="mid",
                template_type="coding_1",
                interview_language="zh",
                mode="practice",
                language="python",
            ),
        )
        await self.orchestrator.start_session(self.db, detail.session_uid, user_id=1)

        @asynccontextmanager
        async def fake_async_session():
            yield self.db

        async def fake_stt(*args, **kwargs):
            await asyncio.sleep(0.08)
            return ("我会使用消息队列异步解耦并加上重试与死信队列。", 18)

        async def fake_stream_chat(*args, **kwargs):
            # Sentence 1 (>= 8 CJK chars) arrives quickly (~30ms)
            await asyncio.sleep(0.03)
            yield ("回答得很清晰，你的异步解耦思路非常到位。", 0)
            # Sentence 2 & 3 take longer (~160ms total), while Sentence 1 TTS finishes at ~60ms
            await asyncio.sleep(0.08)
            yield ("如果消费者处理幂等性没做好会出现什么风险？", 0)
            await asyncio.sleep(0.08)
            yield ('请结合业务主键说说你的方案。[[CTRL:{"action":"NONE","hint_level":0}]]', 95)

        tts_call_idx = 0

        async def fake_tts(text: str, **kwargs):
            nonlocal tts_call_idx
            tts_call_idx += 1
            if tts_call_idx == 1:
                await asyncio.sleep(0.03)
            else:
                await asyncio.sleep(0.12)
            return b"FAKE_MP3_BYTES"

        events: list[str] = []
        with (
            patch("app.services.karat.orchestrator.db_client.async_session", fake_async_session),
            patch("app.services.karat.orchestrator.karat_stt_service.transcribe", side_effect=fake_stt),
            patch("app.services.karat.orchestrator.karat_llm_adapter.stream_chat", side_effect=fake_stream_chat),
            patch("app.services.karat.orchestrator.karat_tts_service.synthesize", side_effect=fake_tts),
            patch("app.services.karat.orchestrator.token_record_service.record_token_usage", new=AsyncMock()),
        ):
            async for frame in self.orchestrator.stream_candidate_turn(
                session_uid=detail.session_uid,
                user_id=1,
                audio_bytes=b"FAKE_WEBM_AUDIO",
                audio_mime="audio/webm",
                audio_filename="speech.webm",
                fallback_text=None,
                current_code=None,
                language="python",
                part_number=1,
                last_run_summary=None,
                client_ip="127.0.0.1",
                request_path="/api_v1/karat/sessions/turn",
            ):
                for line in frame.splitlines():
                    if line.startswith("event: "):
                        events.append(line.split("event: ", 1)[1])

        # Verify first audio chunk flushed early during streaming (before subsequent sentences finished!)
        first_audio_pos = events.index("ai_audio_chunk")
        last_text_pos = len(events) - 1 - events[::-1].index("ai_text_delta")
        self.assertLess(first_audio_pos, last_text_pos)

        s_row = self.session.scalars(
            select(KaratSession).where(KaratSession.session_uid == detail.session_uid)
        ).first()
        ai_turn = self.session.scalars(
            select(KaratTranscriptTurn)
            .where(
                KaratTranscriptTurn.session_id == s_row.id,
                KaratTranscriptTurn.role == "interviewer",
            )
            .order_by(KaratTranscriptTurn.seq.desc())
        ).first()
        self.assertIsNotNone(ai_turn)
        timing = (ai_turn.meta_json or {}).get("timing") or {}
        self.assertEqual(timing.get("metric"), "ttfa")
        self.assertGreaterEqual(timing["stt_ms"], 60)
        self.assertEqual(ai_turn.latency_ms, timing["first_audio_ms"])
        # Perceived TTFA latency must exclude STT and be strictly smaller than full multi-sentence drain!
        self.assertLess(ai_turn.latency_ms, timing["ai_total_ms"])
        self.assertLess(ai_turn.latency_ms + timing["stt_ms"], timing["e2e_total_ms"] + 25)


if __name__ == "__main__":
    unittest.main()
