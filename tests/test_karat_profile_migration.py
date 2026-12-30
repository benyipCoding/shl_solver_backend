"""Run the real Karat migration against isolated tables, including existing accounts."""
import importlib.util
import os
from pathlib import Path
import unittest
from uuid import uuid4

from alembic.migration import MigrationContext
from alembic.operations import Operations
from sqlalchemy import create_engine, inspect, text
from sqlalchemy.engine import make_url
from sqlalchemy.exc import IntegrityError
from sqlalchemy.schema import CreateSchema


class KaratProfileMigrationTest(unittest.TestCase):
    def test_sqlite(self):
        engine = create_engine("sqlite://")
        self.addCleanup(engine.dispose)
        with engine.begin() as db:
            db.exec_driver_sql("PRAGMA foreign_keys=ON")
            self._check_migration(db)

    @unittest.skipUnless(os.getenv("KARAT_TEST_DATABASE_URL"), "isolated PostgreSQL URL required")
    def test_postgresql(self):
        url = make_url(os.environ["KARAT_TEST_DATABASE_URL"]).set(drivername="postgresql+psycopg")
        engine = create_engine(url)
        self.addCleanup(engine.dispose)
        # All schema and data changes are rolled back when the connection closes.
        with engine.connect() as db:
            schema = f"karat_profiles_test_{uuid4().hex}"
            db.execute(CreateSchema(schema))
            db.exec_driver_sql(f"SET LOCAL search_path TO {schema}")
            self._check_migration(db)

    def _check_migration(self, db):
        path = Path(__file__).parents[1] / "alembic/versions/f4a5b6c7d812_add_karat_departments_and_profiles.py"
        spec = importlib.util.spec_from_file_location("karat_profile_migration", path)
        migration = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(migration)
        db.execute(text('CREATE TABLE "user" (id INTEGER PRIMARY KEY)'))
        db.execute(text('INSERT INTO "user" VALUES (1), (2)'))
        with Operations.context(MigrationContext.configure(db)):
            migration.upgrade()
            db.execute(text("INSERT INTO karat_departments (id, name) VALUES (1, 'Acme')"))
            db.execute(text(
                "INSERT INTO karat_user_profiles (user_id, real_name, department_id, spm_user_id) "
                "VALUES (1, '张三', 1, 2)"
            ))
            for invalid in (
                "INSERT INTO karat_departments (id, name) VALUES (2, 'ACME')",
                "INSERT INTO karat_user_profiles (user_id) VALUES (1)",
                "INSERT INTO karat_user_profiles (user_id, spm_user_id) VALUES (2, 2)",
            ):
                with self.assertRaises(IntegrityError), db.begin_nested():
                    db.execute(text(invalid))
            db.execute(text("DELETE FROM karat_departments WHERE id = 1"))
            db.execute(text('DELETE FROM "user" WHERE id = 2'))
            profile = db.execute(text(
                "SELECT real_name, department_id, spm_user_id FROM karat_user_profiles"
            )).one()
            self.assertEqual(tuple(profile), ("张三", None, None))
            migration.downgrade()
            self.assertFalse(inspect(db).has_table("karat_user_profiles"))
            self.assertFalse(inspect(db).has_table("karat_departments"))
            self.assertEqual(db.scalar(text('SELECT id FROM "user"')), 1)

    def test_exam_ban_and_audit_log_migration_sqlite(self):
        base_dir = Path(__file__).parents[1] / "alembic/versions"
        p1 = base_dir / "f4a5b6c7d812_add_karat_departments_and_profiles.py"
        p2 = base_dir / "a9b8c7d6e513_add_karat_exam_ban_and_audit_logs.py"
        s1 = importlib.util.spec_from_file_location("m1", p1)
        m1 = importlib.util.module_from_spec(s1)
        s1.loader.exec_module(m1)
        s2 = importlib.util.spec_from_file_location("m2", p2)
        m2 = importlib.util.module_from_spec(s2)
        s2.loader.exec_module(m2)

        engine = create_engine("sqlite://")
        self.addCleanup(engine.dispose)
        with engine.begin() as db:
            db.exec_driver_sql("PRAGMA foreign_keys=ON")
            db.execute(text('CREATE TABLE "user" (id INTEGER PRIMARY KEY)'))
            db.execute(text('INSERT INTO "user" VALUES (1), (2)'))
            with Operations.context(MigrationContext.configure(db)):
                m1.upgrade()
                db.execute(text("INSERT INTO karat_user_profiles (user_id, real_name) VALUES (1, '张三')"))
                m2.upgrade()

                # Existing profiles default to is_exam_banned = 0 (False).
                row = db.execute(
                    text("SELECT is_exam_banned, exam_banned_by_id FROM karat_user_profiles WHERE user_id = 1")
                ).one()
                self.assertEqual((bool(row[0]), row[1]), (False, None))

                db.execute(text(
                    "UPDATE karat_user_profiles SET is_exam_banned = 1, exam_ban_reason = '乱填资料', "
                    "exam_banned_by_id = 2 WHERE user_id = 1"
                ))
                db.execute(text(
                    "INSERT INTO karat_exam_ban_logs "
                    "(target_user_id, operator_user_id, operator_name_snapshot, operator_role_snapshot, action, reason) "
                    "VALUES (1, 2, '王经理 (M-2)', 'karat_admin', 'ban', '乱填资料')"
                ))
                with self.assertRaises(IntegrityError), db.begin_nested():
                    db.execute(text(
                        "INSERT INTO karat_exam_ban_logs "
                        "(target_user_id, operator_user_id, operator_name_snapshot, operator_role_snapshot, action) "
                        "VALUES (1, 2, '王经理', 'karat_admin', 'invalid_action')"
                    ))

                # Deleting the operator sets operator_user_id / exam_banned_by_id to NULL while keeping snapshot.
                db.execute(text('DELETE FROM "user" WHERE id = 2'))
                log_row = db.execute(
                    text("SELECT operator_user_id, operator_name_snapshot, action FROM karat_exam_ban_logs")
                ).one()
                self.assertEqual(tuple(log_row), (None, "王经理 (M-2)", "ban"))
                prof_row = db.execute(
                    text("SELECT is_exam_banned, exam_banned_by_id FROM karat_user_profiles WHERE user_id = 1")
                ).one()
                self.assertEqual((bool(prof_row[0]), prof_row[1]), (True, None))

                m2.downgrade()
                self.assertFalse(inspect(db).has_table("karat_exam_ban_logs"))
                cols = {c["name"] for c in inspect(db).get_columns("karat_user_profiles")}
                self.assertNotIn("is_exam_banned", cols)
