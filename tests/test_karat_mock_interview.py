"""Comprehensive unit & integration tests for the Karat Mock Interview backend module."""
from __future__ import annotations

import json
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, patch

from sqlalchemy import create_engine, select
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
from app.services.karat.seed_questions import (
    SEED_QUESTION_SETS,
    ensure_seed_question_sets,
    get_all_seed_question_sets,
)
from app.services.karat.stt import sanitize_stt_transcript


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
        all_seeds = get_all_seed_question_sets()
        self.assertGreaterEqual(len(all_seeds), 14)
        domains = {item["domain"] for item in all_seeds}
        self.assertEqual(domains, {"backend", "frontend", "data", "devops", "qa", "ml_ai"})
        for item in all_seeds:
            bp = KaratBlueprint.model_validate(item["blueprint"])
            self.assertGreaterEqual(len(bp.discussion_questions), 2)
            self.assertEqual(len(bp.coding_parts), 3)


class KaratSandboxParsingTest(unittest.IsolatedAsyncioTestCase):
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
            AITask.__table__,
            KaratQuestionSet.__table__,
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
            AITask.__table__,
            KaratQuestionSet.__table__,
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


if __name__ == "__main__":
    unittest.main()
