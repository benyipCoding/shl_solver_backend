"""Isolated CMS jobs with real SQLite commits and fake AI and Piston calls."""
from copy import deepcopy
from datetime import datetime, timedelta, timezone
import unittest
from unittest.mock import MagicMock, patch

from sqlalchemy import create_engine, select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import Session

from app.models.ai_task import AITask, TaskStatus
from app.models.karat import KaratQuestionSet, KaratQuotaResetRequest, KaratSession, KaratTranscriptTurn
from app.schemas.karat import CreateKaratSessionPayload
from app.schemas.karat_admin import KaratMaintenanceRequest
from app.services.karat import question_maintenance as maintenance, question_generator as generator
from app.services.karat.admin_analytics import karat_admin_analytics_service
from app.services.karat.orchestrator import KaratOrchestratorService
from app.services.karat.sandbox import SandboxUnavailableError
from app.services.karat.seed_data_v1 import PYTHON_SETS, SQL_SETS


def draft():
    return deepcopy(PYTHON_SETS[0]["blueprint"])


def legacy():
    raw = draft()
    raw["discussion_questions"].pop()
    raw["coding_parts"].pop()
    raw["coding_parts"][0].pop("debug_starter_code")
    return raw


class MaintenanceTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        engine = create_engine("sqlite://")
        self.addCleanup(engine.dispose)
        for model in (AITask, KaratQuestionSet, KaratQuotaResetRequest, KaratSession, KaratTranscriptTurn):
            model.__table__.create(engine)
        self.session = Session(engine, expire_on_commit=False)
        self.addCleanup(self.session.close)
        self.db = MagicMock(spec=AsyncSession)
        self.db.__aenter__.return_value = self.db
        for name in ("add", "execute", "get", "get_bind", "flush", "commit", "rollback", "refresh"):
            getattr(self.db, name).side_effect = getattr(self.session, name)
        self.enterContext(patch.object(maintenance.db_client, "async_session", return_value=self.db))
        self.enterContext(patch("app.services.karat.orchestrator.ensure_seed_question_sets"))
        self.runtime = self.enterContext(patch.object(maintenance.karat_sandbox_service, "resolve_runtime"))
        self.verify = self.enterContext(patch.object(generator, "verify_generated_solutions", return_value=[]))
        self.llm = self.enterContext(patch.object(generator.karat_llm_adapter, "generate_json", return_value=(draft(), 12)))
        self.usage = self.enterContext(patch.object(maintenance.token_record_service, "record_token_usage"))
        self.model = "gpt-6.1-terra"

    def add(self, slug, raw, *, seeded=False, status="verified"):
        row = KaratQuestionSet(
            slug=slug, title=raw["title"], domain=raw["domain"], level=raw["level"],
            template_type=raw["template_type"], blueprint_json=raw, verification_status=status,
            is_seeded=seeded, created_by_user_id=42,
        )
        self.session.add(row)
        self.session.commit()
        return row

    async def start(self, source=None, ids=None, model=None):
        request = KaratMaintenanceRequest(
            action="repair" if source else "scan", source_task_id=source,
            question_set_ids=ids or [], model_key=model or self.model,
        )
        return (await maintenance.start_maintenance(self.db, 7, request)).task

    async def run_job(self, task):
        await maintenance.background_maintenance(task.task_id, "127.0.0.1", "/admin/karat/question-sets/maintenance")
        return (await maintenance.maintenance_status(self.db)).task

    async def scan(self):
        return await self.run_job(await self.start())

    async def test_scan_is_read_only_no_model_private_tests_or_seeds(self):
        self.add("seed", legacy(), seeded=True)
        self.add("archived", legacy(), status="superseded")
        deleted = self.add("removed", legacy())
        deleted.deleted_at = datetime.now(timezone.utc)
        good = self.add("good", draft())
        old = self.add("old", legacy(), status="disabled")
        broken = self.add("bad", deepcopy(SQL_SETS[0]["blueprint"]))
        self.verify.side_effect = [[], ["Part 2 (sql) reference_solution: private input expected secret"]]
        task = await self.scan()
        self.assertEqual(task.status, "COMPLETED")
        self.assertEqual([i.id for i in task.items], [good.id, old.id, broken.id])
        self.assertEqual([i.state for i in task.items], ["healthy", "needs_repair", "needs_repair"])
        self.assertTrue(task.items[1].disabled)
        self.assertEqual((task.items[1].questions, task.items[1].parts), (2, 2))
        self.assertIn("参考答案", str(task.items[2].issues))
        self.assertNotIn("secret", task.model_dump_json())
        self.assertNotIn("revision", task.model_dump_json())
        self.assertEqual(old.blueprint_json, legacy())
        self.assertEqual(old.verification_status, "disabled")
        self.llm.assert_not_awaited()
        self.usage.assert_not_awaited()

    async def test_repair_keeps_history_and_publishes_once(self):
        old = self.add("old", legacy())
        service = KaratOrchestratorService()
        session = await service.create_session(self.db, 42, CreateKaratSessionPayload(
            domain="data", level="junior", language="python", coding_style="greenfield", question_set_id=old.id,
        ))
        scan = await self.scan()
        pending = await self.start(scan.task_id, [old.id, old.id])
        result = await self.run_job(pending)
        self.assertEqual(result.items[0].state, "repaired")
        new = self.session.get(KaratQuestionSet, result.items[0].new_id)
        self.assertEqual((new.created_by_user_id, new.verification_status), (42, "verified"))
        self.assertEqual(len(new.blueprint_json["coding_parts"]), 3)
        self.assertEqual(old.verification_status, "superseded")
        self.assertEqual(old.blueprint_json, legacy())
        replay = await service.get_session_detail(self.db, session.session_uid, 42)
        self.assertEqual(replay.latest_code_by_part, session.latest_code_by_part)
        self.assertEqual(self.session.scalar(select(KaratSession)).question_set_id, old.id)
        with self.assertRaisesRegex(ValueError, "归档"):
            await karat_admin_analytics_service.update_question_set_status(self.db, old.id, "verified")
        await self.run_job(pending)
        self.llm.assert_awaited_once()
        self.assertEqual(self.llm.await_args.kwargs["model_key"], self.model)
        self.assertIn("original_blueprint", self.llm.await_args.kwargs["user_prompt"])
        self.assertIn("discussion_questions", self.llm.await_args.kwargs["user_prompt"])
        self.assertEqual(self.usage.await_args.kwargs["token_count"], 12)
        self.assertEqual(self.usage.await_args.kwargs["user_id"], 7)
        again = await self.scan()
        self.assertEqual([(i.id, i.state) for i in again.items], [(new.id, "healthy")])

    async def test_legacy_default_language_does_not_delete_actual_code(self):
        raw = dict(legacy(), supported_languages=["python", "javascript"])
        old = self.add("unused-default", raw)
        mixed = deepcopy(raw)
        mixed["coding_parts"][0]["reference_solution"]["javascript"] = "function existing() {}"
        self.add("real-code", mixed)
        result = await self.scan()
        self.assertEqual([i.state for i in result.items], ["needs_repair", "blocked"])
        self.assertEqual(result.items[0].languages, ["python"])
        repaired = await self.run_job(await self.start(result.task_id, [old.id]))
        self.assertEqual(repaired.items[0].state, "repaired")
        self.runtime.assert_awaited_once_with("python", refresh=True)
        self.assertEqual(old.blueprint_json, raw)

    async def test_sandbox_recheck_can_avoid_model_charge(self):
        old = self.add("transient", draft())
        self.verify.side_effect = [["Part 2 (python) reference_solution: execution timed out"], []]
        scan = await self.scan()
        result = await self.run_job(await self.start(scan.task_id, [old.id]))
        self.assertEqual(result.items[0].state, "healthy")
        self.llm.assert_not_awaited()
        self.assertEqual(self.session.query(KaratQuestionSet).count(), 1)

    async def test_conflicting_requests_invalid_models_and_unauthorized_ids(self):
        old = self.add("old", legacy())
        good = self.add("good", draft())
        seed = self.add("seed", legacy(), seeded=True)
        pending = await self.start()
        with self.assertRaises(ValueError):
            await self.start()
        await self.run_job(pending)
        for source, ids, model in (
            ("expired", [old.id], self.model), (pending.task_id, [good.id], self.model),
            (pending.task_id, [old.id, seed.id], self.model), (pending.task_id, [], self.model),
            (pending.task_id, [old.id], "unsupported"),
        ):
            with self.assertRaises(ValueError):
                await self.start(source, ids, model)
        self.llm.assert_not_awaited()

    async def test_failed_repair_isolated_and_disabled_stays_disabled(self):
        a = self.add("a", legacy())
        b = self.add("b", legacy(), status="disabled")
        c = self.add("c", legacy())
        other = draft()
        other["coding_parts"][0]["prompt_markdown_en"] = "A different task"
        self.llm.side_effect = [(other, 17), (dict(draft(), level="mid"), 13), (draft(), 20)]
        scan = await self.scan()
        result = await self.run_job(await self.start(scan.task_id, [a.id, b.id]))
        self.assertEqual([i.state for i in result.items], ["failed", "repaired", "needs_repair"])
        self.assertEqual(self.session.get(KaratQuestionSet, result.items[1].new_id).verification_status, "disabled")
        self.assertEqual((a.verification_status, c.verification_status), ("verified", "verified"))
        self.assertEqual([x.kwargs["token_count"] for x in self.usage.await_args_list], [30, 20])
        with self.assertRaises(ValueError):
            await self.start(scan.task_id, [a.id])
        with self.assertRaises(ValueError):
            await self.start(result.task_id, [b.id])

    async def test_changed_during_scan_or_generation_skips_publication(self):
        old = self.add("old", legacy())
        scan = await self.scan()
        old.verification_status = "disabled"
        self.session.commit()
        result = await self.run_job(await self.start(scan.task_id, [old.id]))
        self.assertEqual(result.items[0].state, "skipped")
        self.llm.assert_not_awaited()
        scan = await self.scan()

        def change_source(**_):
            old.blueprint_json = dict(legacy(), title_zh="已编辑")
            self.session.commit()
            return draft(), 20

        self.llm.side_effect = change_source
        result = await self.run_job(await self.start(scan.task_id, [old.id]))
        self.assertEqual(result.items[0].state, "skipped")
        self.assertEqual(old.verification_status, "disabled")
        self.assertEqual(self.session.query(KaratQuestionSet).count(), 1)

    async def test_unavailable_sandbox_and_ambiguous_language_never_call_model(self):
        old = self.add("old", legacy())
        self.add("mixed", dict(legacy(), supported_languages=["sql", "python"]))
        self.add("valid", draft())
        self.verify.side_effect = SandboxUnavailableError("offline")
        self.runtime.side_effect = SandboxUnavailableError("offline")
        scan = await self.scan()
        self.assertEqual([i.state for i in scan.items], ["needs_repair", "blocked", "blocked"])
        result = await self.run_job(await self.start(scan.task_id, [old.id]))
        self.assertEqual(result.items[0].state, "blocked")
        self.assertIn("沙箱", str(result.items[0].issues))
        self.llm.assert_not_awaited()

    async def test_atomic_rollback_and_sandbox_rejection(self):
        old = self.add("old", legacy())
        scan = await self.scan()
        self.verify.return_value = ["Part 1 (python) starter_code: execution timed out"]
        result = await self.run_job(await self.start(scan.task_id, [old.id]))
        self.assertEqual(result.items[0].state, "failed")
        self.assertEqual(old.verification_status, "verified")
        self.assertEqual(self.llm.await_count, 2)
        self.verify.return_value = []
        pending = await self.start(result.task_id, [old.id])

        def commit():
            if any(isinstance(row, AITask) and row.result["items"][0]["state"] == "repaired"
                   for row in self.session.dirty):
                raise RuntimeError("failed publication commit")
            self.session.commit()

        self.db.commit.side_effect = commit
        with self.assertLogs(maintenance.logger, level="ERROR"):
            result = await self.run_job(pending)
        self.assertEqual(result.items[0].state, "failed")
        self.assertIsNone(result.items[0].new_id)
        self.assertEqual(old.verification_status, "verified")
        self.assertEqual(self.session.query(KaratQuestionSet).count(), 1)

    async def test_stale_worker_cannot_resume_after_new_scan(self):
        self.add("old", legacy())
        first = await self.start()
        row = self.session.scalar(select(AITask))
        row.updated_at = datetime.now(timezone.utc) - timedelta(minutes=20)
        self.session.commit()
        self.assertEqual((await maintenance.maintenance_status(self.db)).task.status, "FAILED")
        second = await self.start()
        self.assertEqual(row.status, TaskStatus.FAILED)
        self.assertEqual((await self.run_job(first)).task_id, second.task_id)
        self.assertEqual((await self.run_job(second)).status, "COMPLETED")
