"""AI authoring contract and publication tests. No LLM, Piston or application DB required."""
from __future__ import annotations

from copy import deepcopy
from datetime import datetime, timedelta, timezone
import unittest
from unittest.mock import MagicMock, patch

from pydantic import ValidationError
from sqlalchemy import create_engine, select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import Session

from app.core.karat_models import KARAT_DOMAINS
from app.models.ai_task import AITask, TaskStatus
from app.models.karat import KaratQuestionSet, KaratQuotaResetRequest, KaratSession, KaratTranscriptTurn
from app.prompts.karat_generator import build_generator_system_prompt
from app.router.karat import generate_question_set
from app.schemas.karat import CreateKaratSessionPayload, GenerateQuestionSetPayload, KaratBlueprint
from app.services.karat import question_generator as generator
from app.services.karat.generated_blueprint import validate_generated_blueprint
from app.services.karat.orchestrator import KaratOrchestratorService
from app.services.karat.sandbox import SandboxUnavailableError, karat_sandbox_service
from app.services.karat.seed_data_v1 import PYTHON_SETS, SQL_SETS


def _draft():
    return deepcopy(PYTHON_SETS[0]["blueprint"])


class GenerationContractTests(unittest.IsolatedAsyncioTestCase):
    def test_all_lobby_languages_and_legacy_clients(self):
        for track in KARAT_DOMAINS:
            for language in track["languages"]:
                payload = GenerateQuestionSetPayload(domain=track["key"], language=language)
                self.assertEqual(payload.generation_languages, [language])
                prompt = build_generator_system_prompt(payload.generation_languages)
                self.assertIn(f'Set supported_languages to ["{language}"]', prompt)
        self.assertEqual(GenerateQuestionSetPayload().generation_languages, ["python", "javascript"])
        self.assertEqual(GenerateQuestionSetPayload(domain="data").generation_languages, ["python"])
        with self.assertRaises(ValidationError):
            GenerateQuestionSetPayload(domain="frontend", language="sql")

    async def test_unavailable_runtime_does_not_schedule_task(self):
        payload = GenerateQuestionSetPayload(domain="backend", language="java")
        tasks = MagicMock()
        db = MagicMock()
        with patch.object(
            karat_sandbox_service, "resolve_runtime", side_effect=SandboxUnavailableError("offline")
        ) as resolve:
            result = await generate_question_set(payload, MagicMock(), tasks, db)
        resolve.assert_awaited_once_with("java")
        self.assertEqual(result.code, 503)
        db.add.assert_not_called()
        tasks.add_task.assert_not_called()

    async def test_incomplete_drafts_rejected_before_sandbox(self):
        def duplicate_topic(bp):
            q1, q2 = bp["discussion_questions"][:2]
            q2["topic"] = q1["topic"].upper() + " !"

        invalid = {
            "no questions": lambda b: b.update(discussion_questions=[]),
            "two questions": lambda b: b["discussion_questions"].pop(),
            "same topic": duplicate_topic,
            "no Chinese": lambda b: b["discussion_questions"][0].pop("prompt_zh"),
            "untranslated": lambda b: b["coding_parts"][0].update(
                prompt_markdown_zh=b["coding_parts"][0]["prompt_markdown_en"]
            ),
            "no follow ups": lambda b: b["discussion_questions"][0].pop("follow_ups"),
            "duplicate part": lambda b: b["coding_parts"][2].update(part_number=2),
            "missing part": lambda b: b["coding_parts"].pop(),
            "missing language": lambda b: b.update(supported_languages=[]),
            "undeclared language": lambda b: b["coding_parts"][0]["starter_code"].update(java="x"),
            "wrong domain": lambda b: b.update(domain="backend"),
            "wrong level": lambda b: b.update(level="senior"),
            "no hidden tests": lambda b: b["coding_parts"][0].pop("hidden_tests"),
            "one visible": lambda b: b["coding_parts"][0].update(
                visible_tests=b["coding_parts"][0]["visible_tests"][:1]
            ),
            "missing expected": lambda b: b["coding_parts"][0]["hidden_tests"][0].pop("expected"),
            "duplicate input": lambda b: b["coding_parts"][0]["hidden_tests"][0].update(
                args=b["coding_parts"][0]["visible_tests"][0]["args"]
            ),
        }
        payload = GenerateQuestionSetPayload(domain="data", level="junior", language="python")
        with patch.object(generator, "verify_generated_solutions", return_value=[]) as run:
            for label, mutate in invalid.items():
                with self.subTest(label=label):
                    draft = _draft()
                    mutate(draft)
                    ok, errors = await generator.verify_blueprint_in_sandbox(
                        KaratBlueprint.model_validate(draft), payload=payload
                    )
                    self.assertFalse(ok)
                    self.assertTrue(errors)
            for field in (
                "entry_function", "starter_code", "debug_starter_code", "reference_solution",
                "title_zh", "prompt_markdown_zh", "debug_task_note_zh", "debug_bugs_rubric", "hint_ladder_zh",
            ):
                with self.subTest(missing=field):
                    draft = _draft()
                    draft["coding_parts"][1].pop(field)
                    bp = KaratBlueprint.model_validate(draft)
                    self.assertFalse((await generator.verify_blueprint_in_sandbox(bp))[0])
            run.assert_not_awaited()

    def test_four_questions_and_sql_fixtures(self):
        bp = KaratBlueprint.model_validate(SQL_SETS[0]["blueprint"])
        bp.discussion_questions.append(KaratBlueprint.model_validate(_draft()).discussion_questions[0].model_copy(
            update={"id": "dq_4"}
        ))
        self.assertEqual(validate_generated_blueprint(bp), [])
        self.assertTrue(validate_generated_blueprint(bp, GenerateQuestionSetPayload(
            domain="data", level=bp.level, language="python"
        )))
        p = bp.coding_parts[0]
        p.hidden_tests[0].sql_setup_sql = p.visible_tests[0].sql_setup_sql
        self.assertIn("duplicate test input", " ".join(validate_generated_blueprint(bp)))

    async def test_malformed_response_then_repaired(self):
        payload = GenerateQuestionSetPayload(domain="data", level="junior", language="python")
        for invalid in (ValueError("invalid JSON"), ({"domain": "data"}, 10)):
            with (
                self.subTest(first=invalid),
                patch.object(generator.karat_llm_adapter, "generate_json", side_effect=[invalid, (_draft(), 20)]) as llm,
                patch.object(generator, "verify_generated_solutions", return_value=[]) as run,
            ):
                bp, _ = await generator._generate_verified_blueprint(payload, "mock")
                self.assertIsNotNone(bp)
                self.assertIn("Repair", llm.await_args.kwargs["user_prompt"])
                run.assert_awaited_once()


class GenerationPublicationTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        engine = create_engine("sqlite://")
        self.addCleanup(engine.dispose)
        for table in (AITask, KaratQuestionSet, KaratQuotaResetRequest, KaratSession, KaratTranscriptTurn):
            table.__table__.create(engine)
        self.session = Session(engine, expire_on_commit=False)
        self.addCleanup(self.session.close)
        self.task = AITask(user_id=1, task_type="KARAT_GENERATE_QUESTION")
        self.session.add(self.task)
        self.session.commit()
        self.db = MagicMock(spec=AsyncSession)
        self.db.__aenter__.return_value = self.db
        for method in ("add", "execute", "get", "get_bind", "flush", "commit", "rollback", "refresh"):
            getattr(self.db, method).side_effect = getattr(self.session, method)
        self.enterContext(patch.object(generator.db_client, "async_session", return_value=self.db))
        self.usage = self.enterContext(patch.object(generator.token_record_service, "record_token_usage"))
        self.generate = self.enterContext(patch.object(generator.karat_llm_adapter, "generate_json"))
        self.verify = self.enterContext(patch.object(generator, "verify_generated_solutions", return_value=[]))
        self.generate.return_value = (_draft(), 20)
        self.enterContext(patch("app.services.karat.orchestrator.ensure_seed_question_sets"))

    async def publish(self):
        await generator.background_karat_generate_question_task(
            task_id=self.task.task_id, user_id=1,
            payload=GenerateQuestionSetPayload(domain="data", level="junior", language="python"),
            ip="127.0.0.1", request_path="/karat/question-sets/generate",
        )
        self.session.refresh(self.task)
        return self.session.scalars(select(KaratQuestionSet)).all()

    async def test_repair_publish_and_draw_all_six_variants(self):
        bad = _draft()
        bad["coding_parts"][1].pop("debug_starter_code")
        self.generate.side_effect = [(bad, 11), (_draft(), 23)]
        row, = await self.publish()
        self.assertIn("debug_starter_code", self.generate.await_args.kwargs["user_prompt"])
        self.assertEqual(self.usage.await_args.kwargs["token_count"], 34)
        self.verify.assert_awaited_once()
        self.assertEqual(self.task.status, TaskStatus.COMPLETED)
        self.assertEqual(row.id, self.task.result["question_set_id"])
        self.assertEqual(row.verification_status, "verified")
        self.assertFalse(row.is_seeded)
        service = KaratOrchestratorService()
        combos = set()
        # Draw all six variants across two days for the same learner.
        now = datetime(2026, 1, 1, 15, 55, tzinfo=timezone.utc)
        self.enterContext(patch(
            "app.services.karat.session_quota._now_utc",
            side_effect=[now + timedelta(minutes=i) for i in range(6)],
        ))
        for _ in range(6):
            detail = await service.create_session(self.db, 1, CreateKaratSessionPayload(
                domain="data", level="junior", question_set_id=row.id, language="python",
                template_type="coding_1", coding_style="random",
            ))
            self.assertEqual((detail.total_discussions, detail.total_parts), (3, 1))
            attempt = self.session.scalar(select(KaratSession).where(KaratSession.session_uid == detail.session_uid))
            number, = attempt.session_plan_json["selected_part_numbers"]
            combos.add((number, detail.coding_style))
            key = "debug_starter_code" if detail.coding_style == "debug_modify" else "starter_code"
            expected = row.blueprint_json["coding_parts"][number - 1][key]["python"]
            self.assertEqual(detail.latest_code_by_part["1"], expected)
        self.assertEqual(len(combos), 6)

    async def test_no_publication_after_failed_repair(self):
        self.verify.return_value = ["Part 3 reference_solution failed private case"]
        self.assertEqual(await self.publish(), [])
        self.assertEqual(self.verify.await_count, 2)
        self.assertIn("failed private case", self.generate.await_args.kwargs["user_prompt"])
        self.assertEqual(self.task.status, TaskStatus.FAILED)
        self.assertNotIn("private case", self.task.error_message)

    async def test_outage_does_not_regenerate(self):
        self.verify.side_effect = SandboxUnavailableError("offline")
        with self.assertLogs(generator.logger, level="ERROR"):
            self.assertEqual(await self.publish(), [])
        self.generate.assert_awaited_once()
        self.assertEqual(self.task.status, TaskStatus.FAILED)
        self.assertIn("沙箱", self.task.error_message)

    async def test_failed_commit_rolls_back_row_and_task_result(self):
        def commit():
            if self.task.status == TaskStatus.COMPLETED:
                raise RuntimeError("transaction interrupted")
            self.session.commit()

        self.db.commit.side_effect = commit
        with self.assertLogs(generator.logger, level="ERROR"):
            self.assertEqual(await self.publish(), [])
        self.assertEqual(self.task.status, TaskStatus.FAILED)
        self.assertIsNone(self.task.result)

    async def test_legacy_debug_selection_cannot_silently_become_greenfield(self):
        row, = await self.publish()
        original = deepcopy(row.blueprint_json)
        for part in original["coding_parts"]:
            part["debug_starter_code"] = {"javascript": "unrelated language"}
        row.blueprint_json = original
        self.session.commit()
        with self.assertRaisesRegex(ValueError, "排错"):
            await KaratOrchestratorService().create_session(self.db, 1, CreateKaratSessionPayload(
                domain="data", question_set_id=row.id, language="python", coding_style="debug_modify",
            ))
        self.assertIsNone(self.session.scalar(select(KaratSession)))
