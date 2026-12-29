"""Karat-only profile, SPM and department behavior on an isolated, in-memory database."""
from datetime import datetime
import unittest
from unittest.mock import Mock

from sqlalchemy import create_engine, select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import Session

from app.models.base import Base
from app.models.karat import (
    KaratDepartment, KaratQuestionSet, KaratQuotaResetRequest, KaratSession, KaratUserProfile,
)
from app.models.user import User
from app.schemas.karat import KaratUserProfileUpdatePayload as Profile
from app.schemas.karat_admin import (
    KaratAdminDepartmentCreateRequest as NewDepartment,
    KaratAdminDepartmentUpdateRequest as EditDepartment,
)
from app.services.karat.profile_service import (
    create_department, delete_department, get_admin_filter_options, get_admin_profile_modal_data,
    get_candidate_profile_overview, list_departments, update_department, upsert_karat_user_profile,
)
from app.services.karat.session_quota import DAY_ZONE, list_quota_resets


class KaratProfilesTest(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        engine = create_engine("sqlite://")
        self.addCleanup(engine.dispose)
        with engine.begin() as conn:
            conn.exec_driver_sql("PRAGMA foreign_keys=ON")
            Base.metadata.create_all(conn, tables=[
                model.__table__ for model in (
                    User, KaratQuestionSet, KaratSession, KaratDepartment, KaratUserProfile,
                    KaratQuotaResetRequest,
                )
            ])
        self.session = Session(engine)
        self.addCleanup(self.session.close)
        self.db = Mock(spec=AsyncSession)
        for method in ("execute", "get_bind", "get", "scalar", "add", "commit", "flush",
                       "refresh", "rollback"):
            getattr(self.db, method).side_effect = getattr(self.session, method)

        self.candidate = User(id=1, username="dev", email="dev@example.com", password="x")
        self.manager = User(id=2, username="13800000000", email="spm@example.com",
                            password="x", is_karat_admin=True)
        self.session.add_all([
            self.candidate, self.manager,
            User(id=3, username="outside", email="outside@example.com", password="x"),
            User(id=4, username="inactive", email="inactive@example.com", password="x",
                 is_karat_admin=True, is_active=False),
            User(id=5, username="root", email="root@example.com", password="x", is_superuser=True),
        ])
        self.session.commit()

    async def test_optional_options_and_private_contact_fields(self):
        department = await create_department(
            self.db, NewDepartment(name=" 公司 A ", description="仅供管理人员查看"),
        )
        await upsert_karat_user_profile(self.db, 2, Profile(
            real_name="王经理", phone="13999999999", employee_id="A-1", department_id=department.id,
        ))
        summary = await get_candidate_profile_overview(self.db, self.candidate, include_options=False)
        self.assertEqual((summary.profile.real_name, summary.departments, summary.spms), (None, [], []))
        overview = await get_candidate_profile_overview(self.db, self.candidate)
        self.assertEqual([s.user_id for s in overview.spms], [2])
        self.assertEqual(overview.spms[0].display_name, "王经理 (A-1)")
        self.assertEqual(overview.departments[0].name, "公司 A")
        for private in ("仅供管理人员查看", "spm@example.com", "13800000000", "13999999999"):
            self.assertNotIn(private, overview.model_dump_json())

        await upsert_karat_user_profile(self.db, 1, Profile(real_name="  "))
        self.assertIsNone(self.session.scalar(select(KaratUserProfile).filter_by(user_id=1)))
        profile = await upsert_karat_user_profile(self.db, 1, Profile(
            real_name=" 张三 ", phone=" 10086 ", employee_id=" A-2 ", spm_user_id=2,
        ))
        self.assertEqual((profile.real_name, profile.phone, profile.employee_id), ("张三", "10086", "A-2"))
        self.assertEqual(profile.spm_display_name, "王经理 (A-1)")
        self.assertIsNone(self.candidate.mobile_phone)
        options = await get_admin_filter_options(self.db, self.manager)
        self.assertEqual([(s.user_id, s.subordinate_count) for s in options.spms], [(2, 1)])
        updated = await upsert_karat_user_profile(self.db, 1, Profile(phone=None), admin_user_id=2)
        self.assertEqual((updated.phone, updated.real_name, updated.spm_user_id), (None, "张三", 2))

    async def test_only_karat_accounts_can_be_managed(self):
        for user_id in (1, 3, 999):
            with self.assertRaises(LookupError):
                await get_admin_profile_modal_data(self.db, user_id, admin_user_id=2)
            with self.assertRaises(LookupError):
                await upsert_karat_user_profile(self.db, user_id, Profile(real_name="无关"), admin_user_id=2)
        self.session.add(KaratQuestionSet(id=1, slug="trial", title="Trial", domain="backend",
                                         level="mid", blueprint_json={}))
        self.session.flush()
        self.session.add(KaratSession(user_id=1, question_set_id=1, domain="backend", level="mid",
                                      interviewer_model_key="a", evaluator_model_key="b"))
        self.session.commit()
        data = await get_admin_profile_modal_data(self.db, 1, admin_user_id=2)
        self.assertEqual(data.profile.username, "dev")
        own = await get_admin_profile_modal_data(self.db, 5, admin_user_id=5)
        self.assertEqual(own.profile.username, "root")
        updated = await upsert_karat_user_profile(
            self.db, 1, Profile(real_name="李四", spm_user_id=2), admin_user_id=2,
        )
        self.assertEqual(updated.real_name, "李四")

    async def test_only_active_karat_admins_can_be_new_supervisors(self):
        for uid in (1, 3, 4, 5, 999):
            with self.assertRaises(ValueError):
                await upsert_karat_user_profile(self.db, 1, Profile(spm_user_id=uid))
        saved = await upsert_karat_user_profile(self.db, 1, Profile(spm_user_id=2))
        self.assertEqual(saved.spm_display_name, "SPM #2")
        self.manager.is_karat_admin = False
        self.session.commit()
        saved = await upsert_karat_user_profile(self.db, 1, Profile(spm_user_id=2, phone="000"))
        self.assertEqual(saved.spm_user_id, 2)
        await upsert_karat_user_profile(self.db, 1, Profile(spm_user_id=None))
        with self.assertRaises(ValueError):
            await upsert_karat_user_profile(self.db, 1, Profile(spm_user_id=2))

    async def test_department_changes_do_not_erase_profiles_or_supervisors(self):
        first = await create_department(self.db, NewDepartment(name="Acme", sort_order=2))
        with self.assertRaises(ValueError):
            await create_department(self.db, NewDepartment(name=" ACME "))
        other = await create_department(self.db, NewDepartment(name="公司 B", sort_order=1))
        await upsert_karat_user_profile(self.db, 1, Profile(
            real_name="陈六", department_id=first.id, spm_user_id=2,
        ))
        self.assertEqual([d.id for d in await list_departments(self.db)], [other.id, first.id])
        edited = await update_department(self.db, first.id, EditDepartment(name="公司 A", is_active=False))
        self.assertEqual(edited.member_count, 1)
        with self.assertRaises(ValueError):
            await upsert_karat_user_profile(self.db, 2, Profile(department_id=first.id))
        kept = await upsert_karat_user_profile(self.db, 1, Profile(department_id=first.id))
        self.assertEqual(kept.department_name, "公司 A")
        choices = await get_candidate_profile_overview(self.db, self.manager)
        self.assertEqual([d.id for d in choices.departments], [other.id])

        await delete_department(self.db, first.id)
        saved = self.session.scalar(select(KaratUserProfile).filter_by(user_id=1))
        self.assertEqual((saved.department_id, saved.real_name, saved.spm_user_id), (None, "陈六", 2))
        self.session.delete(self.manager)
        self.session.commit()
        self.assertIsNone(saved.spm_user_id)
        self.session.delete(self.candidate)
        self.session.commit()
        self.assertIsNone(self.session.scalar(select(KaratUserProfile)))

    async def test_quota_queue_shows_candidate_and_supervisor(self):
        await upsert_karat_user_profile(self.db, 1, Profile(
            real_name="王五", employee_id="E5", spm_user_id=2,
        ))
        self.session.add(KaratQuotaResetRequest(user_id=1, quota_date=datetime.now(DAY_ZONE).date(),
                                               sessions_today=5))
        self.session.commit()
        queue = await list_quota_resets(self.db, "all", 1, 10)
        item, = queue.items
        self.assertEqual((item.real_name, item.employee_id, item.spm_display_name), ("王五", "E5", "SPM #2"))
