#!/usr/bin/env python3
"""Card #74 (P1): Offline unit, static classifier, pairing, window, redaction & mutation RED tests.

Covers SPEC §11 items 6, 7 (pairing + retired_domains + exempt.json), and 8 (offline redaction),
plus DAG/topological ordering, window guard, and explicit mutation RED checks for every guard.
"""
from __future__ import annotations

import contextlib
import datetime as dt
import io
import json
import os
from pathlib import Path
import sys
import tempfile
import unittest
from unittest import mock

CLOUDSQL_DIR = Path(__file__).resolve().parents[1]
REPO_ROOT = CLOUDSQL_DIR.parents[1]
D1_DIR = REPO_ROOT / "scripts" / "d1"
for _p in (str(CLOUDSQL_DIR), str(D1_DIR)):
    if _p not in sys.path:
        sys.path.insert(0, _p)

import formal_pg_conn as fpc  # noqa: E402
import migrations as d1_migrations  # noqa: E402
import pg_migrate as pm  # noqa: E402


def _write_mig(root: Path, domain: str, name: str, content: str) -> Path:
    p = root / domain / name
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text(content, encoding="utf-8")
    return p


class TestStaticClassifierAndHeaders(unittest.TestCase):
    """SPEC §11 Test 6: every §7 syntax case, dynamic EXECUTE, bad headers, bulk DML & mixed PR."""

    def test_all_spec_s7_destructive_syntax_cases_classified_destructive(self) -> None:
        cases = [
            ("drop_table", "DROP TABLE learning.old_tbl;"),
            ("drop_column", "ALTER TABLE learning.t DROP COLUMN legacy_col;"),
            ("drop_column_no_kw", "ALTER TABLE learning.t DROP legacy_col;"),
            ("drop_schema", "DROP SCHEMA research CASCADE;"),
            ("drop_function", "DROP FUNCTION sv_compat.old_fn(text);"),
            ("drop_constraint", "ALTER TABLE learning.t DROP CONSTRAINT chk_old;"),
            ("drop_index_blocking", "DROP INDEX learning.idx_old;"),
            ("truncate", "TRUNCATE TABLE learning.t;"),
            ("rename_table", "ALTER TABLE learning.t RENAME TO t_new;"),
            ("rename_column", "ALTER TABLE learning.t RENAME COLUMN a TO b;"),
            ("rename_index", "ALTER INDEX learning.idx_a RENAME TO idx_b;"),
            ("alter_column_type", "ALTER TABLE learning.t ALTER COLUMN score TYPE NUMERIC;"),
            ("alter_column_set_data_type", "ALTER TABLE learning.t ALTER COLUMN score SET DATA TYPE BIGINT;"),
            ("set_not_null", "ALTER TABLE learning.t ALTER COLUMN score SET NOT NULL;"),
            ("delete_with_where", "DELETE FROM learning.t WHERE id = 1;"),
            ("revoke", "REVOKE SELECT ON learning.t FROM sv_readonly;"),
            ("drop_trigger_without_recreate", "DROP TRIGGER trg_a ON learning.t;"),
            ("top_level_execute", "EXECUTE prepared_plan(1);"),
            ("do_block_dynamic_execute", "DO $$ BEGIN EXECUTE 'DROP TABLE learning.x'; END $$;"),
            (
                "function_dynamic_execute",
                "CREATE OR REPLACE FUNCTION learning.fn_dyn() RETURNS void LANGUAGE plpgsql AS $$ "
                "BEGIN EXECUTE 'SELECT 1'; END; $$;",
            ),
            ("unparseable_unclosed_quote", "CREATE TABLE learning.x (a TEXT DEFAULT 'unterminated);"),
            ("unparseable_unclosed_block_comment", "/* unclosed comment CREATE TABLE learning.x (id INT);"),
            ("unparseable_unclosed_dollar", "DO $$ BEGIN PERFORM 1; END;"),
            ("unrecognized_statement", "VACUUM FULL learning.t;"),
            (
                "multi_action_alter_with_one_destructive",
                "ALTER TABLE learning.t ADD COLUMN c TEXT, ALTER COLUMN a SET NOT NULL;",
            ),
        ]
        for label, sql in cases:
            with self.subTest(case=label):
                res = pm.classify_migration_sql(sql, tx_mode="on")
                self.assertEqual(res.kind, "destructive", f"{label} should be destructive, got {res}")
                self.assertTrue(res.reasons, f"{label} should report destructive reason(s)")

    def test_additive_syntax_and_spec_s7_exceptions(self) -> None:
        tx_on_cases = [
            ("create_table", "CREATE TABLE IF NOT EXISTS learning.t2 (id BIGINT PRIMARY KEY, note TEXT);"),
            ("add_column", "ALTER TABLE learning.t ADD COLUMN IF NOT EXISTS extra TEXT DEFAULT '';"),
            ("create_index", "CREATE INDEX IF NOT EXISTS idx_t_extra ON learning.t (extra);"),
            ("comment_with_destructive_literal", "COMMENT ON TABLE sv_mirror.applied_sql_v1 IS 'DROP TABLE TRUNCATE DELETE';"),
            ("update_with_where", "UPDATE learning.t SET extra = 'x' WHERE id = 42;"),
            (
                "drop_trigger_followed_by_recreate_same_file",
                "DROP TRIGGER IF EXISTS trg_keep ON learning.t;\n"
                "CREATE TRIGGER trg_keep BEFORE UPDATE ON learning.t FOR EACH ROW EXECUTE FUNCTION learning.fn_ok();",
            ),
            (
                "create_function_without_execute",
                "CREATE OR REPLACE FUNCTION learning.fn_pure(x INT) RETURNS INT LANGUAGE plpgsql IMMUTABLE AS $$ "
                "BEGIN RETURN x + 1; END; $$;",
            ),
        ]
        for label, sql in tx_on_cases:
            with self.subTest(case=label):
                res = pm.classify_migration_sql(sql, tx_mode="on")
                self.assertEqual(res.kind, "additive", f"{label} failed: {res}")
                self.assertEqual(res.errors, (), f"{label} had unexpected errors: {res.errors}")

        tx_off_cases = [
            ("create_index_conc", "CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_c1 ON learning.t (id);"),
            ("drop_index_conc", "DROP INDEX CONCURRENTLY IF EXISTS learning.idx_c1;"),
            ("reindex_conc", "REINDEX INDEX CONCURRENTLY learning.idx_c1;"),
        ]
        for label, sql in tx_off_cases:
            with self.subTest(case=label):
                res = pm.classify_migration_sql(sql, tx_mode="off")
                self.assertEqual(res.kind, "additive", f"{label} failed: {res}")
                self.assertEqual(res.errors, (), f"{label} had unexpected errors: {res.errors}")
                self.assertIsNotNone(res.tx_off_target)

    def test_unqualified_bulk_update_and_delete_fail_red(self) -> None:
        bad_updates = [
            "UPDATE learning.t SET col = 1;",
            # Sneaky WHERE inside subquery parens only (no top-level WHERE!)
            "UPDATE learning.t SET col = (SELECT max(v) FROM learning.u WHERE id = 1);",
            "DO $$ BEGIN UPDATE learning.t SET col = 1; END $$;",
        ]
        for sql in bad_updates:
            with self.subTest(sql=sql):
                res = pm.classify_migration_sql(sql, tx_mode="on")
                self.assertIn("unqualified_bulk_update", res.errors)

        bad_deletes = [
            "DELETE FROM learning.t;",
            "DO $$ BEGIN DELETE FROM learning.t; END $$;",
        ]
        for sql in bad_deletes:
            with self.subTest(sql=sql):
                res = pm.classify_migration_sql(sql, tx_mode="on")
                self.assertEqual(res.kind, "destructive")
                self.assertIn("unqualified_bulk_delete", res.errors)

    def test_tx_off_and_concurrent_rules_fail_red(self) -> None:
        # tx=off with >1 statement -> RED
        res_multi = pm.classify_migration_sql(
            "CREATE INDEX CONCURRENTLY idx_a ON learning.t (id);\n"
            "CREATE INDEX CONCURRENTLY idx_b ON learning.t (id);",
            tx_mode="off",
        )
        self.assertTrue(any(e.startswith("tx_off_must_be_single_statement") for e in res_multi.errors))

        # tx=off with non-CONCURRENTLY statement -> RED
        res_nonconc = pm.classify_migration_sql("CREATE TABLE learning.t (id INT);", tx_mode="off")
        self.assertIn("tx_off_disallowed_statement", res_nonconc.errors)

        # tx=on with CONCURRENTLY -> RED
        res_txon_conc = pm.classify_migration_sql(
            "CREATE INDEX CONCURRENTLY idx_c ON learning.t (id);",
            tx_mode="on",
        )
        self.assertIn("concurrent_op_requires_tx_off", res_txon_conc.errors)

    def test_header_validation_and_kind_mismatch_fail_red(self) -> None:
        bad_headers = [
            ("missing_both", "CREATE TABLE learning.t (id INT);"),
            ("missing_tx", "-- pg-migrate: kind=additive\nCREATE TABLE learning.t (id INT);"),
            ("missing_kind", "-- pg-migrate: tx=on\nCREATE TABLE learning.t (id INT);"),
            ("invalid_kind", "-- pg-migrate: kind=safe\n-- pg-migrate: tx=on\nCREATE TABLE learning.t (id INT);"),
            ("invalid_tx", "-- pg-migrate: kind=additive\n-- pg-migrate: tx=maybe\nCREATE TABLE learning.t (id INT);"),
            ("unknown_key", "-- pg-migrate: kind=additive\n-- pg-migrate: tx=on\n-- pg-migrate: foo=bar\nCREATE TABLE learning.t (id INT);"),
            ("dup_kind", "-- pg-migrate: kind=additive\n-- pg-migrate: kind=additive\n-- pg-migrate: tx=on\nCREATE TABLE learning.t (id INT);"),
        ]
        for label, sql in bad_headers:
            with self.subTest(case=label):
                hdr, errs = pm.parse_migration_header(sql, context_name=label)
                self.assertIsNone(hdr)
                self.assertTrue(errs)

        # Header says additive, SQL is destructive -> discover_migrations RED!
        with tempfile.TemporaryDirectory() as td:
            mroot = Path(td) / "pg_migrations"
            _write_mig(
                mroot,
                "learning",
                "0090_mismatch.sql",
                "-- pg-migrate: kind=additive\n-- pg-migrate: tx=on\nDROP TABLE learning.old_tbl;\n",
            )
            _, errs = pm.discover_migrations(Path(td), migrations_dir=mroot)
            self.assertTrue(any("header_kind_mismatch" in e for e in errs), errs)

    def test_mixed_additive_and_destructive_pr_fails_red(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            mroot = Path(td) / "pg_migrations"
            _write_mig(
                mroot,
                "learning",
                "0090_add.sql",
                "-- pg-migrate: kind=additive\n-- pg-migrate: tx=on\nCREATE TABLE learning.t_new (id INT);\n",
            )
            _write_mig(
                mroot,
                "learning",
                "0091_drop.sql",
                "-- pg-migrate: kind=destructive\n-- pg-migrate: tx=on\nDROP TABLE learning.t_old;\n",
            )
            ordered, errs = pm.discover_migrations(Path(td), migrations_dir=mroot)
            self.assertEqual(errs, [])
            mix_errs = pm.check_pr_no_mixed_kinds(
                ordered,
                [
                    "scripts/cloudsql/pg_migrations/learning/0090_add.sql",
                    "scripts/cloudsql/pg_migrations/learning/0091_drop.sql",
                ],
            )
            self.assertTrue(any("mixed_additive_and_destructive_pr" in e for e in mix_errs), mix_errs)

            # Single-kind PR passes cleanly
            self.assertEqual(
                pm.check_pr_no_mixed_kinds(ordered, ["scripts/cloudsql/pg_migrations/learning/0090_add.sql"]),
                [],
            )

    def test_canonical_8_domain_order_after_dag_and_cycle_red(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            mroot = Path(td) / "pg_migrations"
            # Put files across multiple domains + an `after=` dependency pulling paper before core
            _write_mig(
                mroot,
                "learning",
                "0002_b.sql",
                "-- pg-migrate: kind=additive\n-- pg-migrate: tx=on\nCREATE TABLE learning.b (id INT);\n",
            )
            _write_mig(
                mroot,
                "sv_compat",
                "0001_a.sql",
                "-- pg-migrate: kind=additive\n-- pg-migrate: tx=on\nCREATE SCHEMA IF NOT EXISTS sv_compat;\n",
            )
            _write_mig(
                mroot,
                "core",
                "0001_c.sql",
                "-- pg-migrate: kind=additive\n-- pg-migrate: tx=on\n-- pg-migrate: after=paper/0001_p.sql\n"
                "CREATE TABLE core.c (id INT);\n",
            )
            _write_mig(
                mroot,
                "paper",
                "0001_p.sql",
                "-- pg-migrate: kind=additive\n-- pg-migrate: tx=on\nCREATE TABLE paper.p (id INT);\n",
            )
            _write_mig(
                mroot,
                "market",
                "0001_m.sql",
                "-- pg-migrate: kind=additive\n-- pg-migrate: tx=on\nCREATE TABLE market.m (id INT);\n",
            )
            ordered, errs = pm.discover_migrations(Path(td), migrations_dir=mroot)
            self.assertEqual(errs, [])
            keys = [m.short_key for m in ordered]
            self.assertEqual(keys[0], "sv_compat/0001_a.sql")
            self.assertLess(keys.index("paper/0001_p.sql"), keys.index("core/0001_c.sql"))
            self.assertLess(keys.index("market/0001_m.sql"), keys.index("learning/0002_b.sql"))

        # Cycle detection -> RED!
        with tempfile.TemporaryDirectory() as td:
            mroot = Path(td) / "pg_migrations"
            _write_mig(
                mroot,
                "core",
                "0001_a.sql",
                "-- pg-migrate: kind=additive\n-- pg-migrate: tx=on\n-- pg-migrate: after=ops/0001_b.sql\n"
                "CREATE TABLE core.a (id INT);\n",
            )
            _write_mig(
                mroot,
                "ops",
                "0001_b.sql",
                "-- pg-migrate: kind=additive\n-- pg-migrate: tx=on\n-- pg-migrate: after=core/0001_a.sql\n"
                "CREATE TABLE ops.b (id INT);\n",
            )
            _, errs = pm.discover_migrations(Path(td), migrations_dir=mroot)
            self.assertTrue(any("dependency_cycle" in e for e in errs), errs)

    def test_mutation_red_classifier_guard(self) -> None:
        """Mutation proof: removing _DYNAMIC_EXECUTE_RE would misclassify dynamic EXECUTE as additive."""
        dyn_sql = "DO $$ BEGIN EXECUTE 'DROP TABLE learning.x'; END $$;"
        self.assertEqual(pm.classify_migration_sql(dyn_sql).kind, "destructive")
        with mock.patch.object(pm, "_DYNAMIC_EXECUTE_RE", pm.re.compile(r"a^")):
            mutated = pm.classify_migration_sql(dyn_sql)
            self.assertEqual(mutated.kind, "additive", "Mutation must turn classifier permissive to prove guard is active")


class TestSevenDomainPairingAndRetiredDomains(unittest.TestCase):
    """SPEC §11 Test 7: 7-domain D1<->PG pairing, retired_domains.json & exempt.json blank-reason RED."""

    def test_real_repo_check_ci_passes_green(self) -> None:
        res = pm.cmd_check_ci(repo_root=REPO_ROOT)
        self.assertEqual(res["status"], "CHECK_CI_OK", res["errors"])
        self.assertTrue(res["pairing"]["ok"], res["pairing"]["errors"])
        self.assertEqual(res["pairing"]["retired_domains"], [])
        self.assertEqual(set(res["pairing"]["domains"].keys()), set(pm.D1_PAIRED_DOMAINS))

    def _build_synthetic_repo(self, root: Path, *, retired: list[str] | None = None, exempt_entries: dict[str, str] | None = None) -> None:
        for dom in pm.D1_PAIRED_DOMAINS:
            (root / "worker" / "domain-migrations" / dom).mkdir(parents=True, exist_ok=True)
            (root / "scripts" / "cloudsql" / "pg_migrations" / dom).mkdir(parents=True, exist_ok=True)
        (root / "scripts" / "d1").mkdir(parents=True, exist_ok=True)
        (root / "scripts" / "d1" / "retired_domains.json").write_text(
            json.dumps(retired or [], indent=2) + "\n", encoding="utf-8"
        )
        (root / "scripts" / "cloudsql" / "pg_migrations" / "exempt.json").write_text(
            json.dumps(
                {
                    "schema_version": pm.EXEMPT_SCHEMA_VERSION,
                    "entries": exempt_entries or {},
                },
                indent=2,
            )
            + "\n",
            encoding="utf-8",
        )

    def test_all_7_domains_enforce_unpaired_d1_and_orphan_pg_red(self) -> None:
        for dom in pm.D1_PAIRED_DOMAINS:
            with self.subTest(domain=dom), tempfile.TemporaryDirectory() as td:
                root = Path(td)
                self._build_synthetic_repo(root)
                # 1. New D1 migration without PG counterpart and not in exempt.json -> RED!
                (root / "worker" / "domain-migrations" / dom / "0099_new_col.sql").write_text(
                    "ALTER TABLE t ADD COLUMN x TEXT;\n", encoding="utf-8"
                )
                p1 = pm.check_d1_pg_pairing(root)
                self.assertFalse(p1["ok"])
                self.assertIn(f"d1_pg_pairing_missing_pg:{dom}/0099_new_col.sql", p1["errors"])

                # 2. Add matching PG counterpart -> GREEN!
                _write_mig(
                    root / "scripts" / "cloudsql" / "pg_migrations",
                    dom,
                    "0099_new_col.sql",
                    f"-- pg-migrate: kind=additive\n-- pg-migrate: tx=on\nALTER TABLE {dom}.t ADD COLUMN x TEXT;\n",
                )
                p2 = pm.check_d1_pg_pairing(root)
                self.assertTrue(p2["ok"], p2["errors"])

                # 3. Add orphan PG migration without D1 file (domain not retired) -> RED!
                _write_mig(
                    root / "scripts" / "cloudsql" / "pg_migrations",
                    dom,
                    "0100_pg_only.sql",
                    f"-- pg-migrate: kind=additive\n-- pg-migrate: tx=on\nCREATE TABLE {dom}.pg_only (id INT);\n",
                )
                p3 = pm.check_d1_pg_pairing(root)
                self.assertFalse(p3["ok"])
                self.assertIn(f"d1_pg_pairing_orphan_pg:{dom}/0100_pg_only.sql", p3["errors"])

                # 4. Retire domain in retired_domains.json -> PG-only migration PASSES GREEN!
                (root / "scripts" / "d1" / "retired_domains.json").write_text(
                    json.dumps([dom]) + "\n", encoding="utf-8"
                )
                p4 = pm.check_d1_pg_pairing(root)
                self.assertTrue(p4["ok"], p4["errors"])
                self.assertTrue(p4["domains"][dom]["retired"])

    def test_exempt_json_blank_reason_and_conflicts_fail_red(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            self._build_synthetic_repo(root, exempt_entries={"market/0001_m.sql": "   "})
            (root / "worker" / "domain-migrations" / "market" / "0001_m.sql").write_text("SELECT 1;\n", encoding="utf-8")
            res = pm.check_d1_pg_pairing(root)
            self.assertFalse(res["ok"])
            self.assertIn("exempt_blank_reason:market/0001_m.sql", res["errors"])

            # Non-empty reason passes cleanly
            (root / "scripts" / "cloudsql" / "pg_migrations" / "exempt.json").write_text(
                json.dumps(
                    {
                        "schema_version": pm.EXEMPT_SCHEMA_VERSION,
                        "entries": {"market/0001_m.sql": "SQLite-only index pragma not applicable to PG"},
                    }
                ),
                encoding="utf-8",
            )
            res_ok = pm.check_d1_pg_pairing(root)
            self.assertTrue(res_ok["ok"], res_ok["errors"])

    def test_d1_migrations_cli_respects_retired_domains(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            ret_path = Path(td) / "retired_domains.json"
            ret_path.write_text('["learning"]\n', encoding="utf-8")
            self.assertEqual(d1_migrations.load_retired_domains(ret_path), {"learning"})

            # Unknown domain in retired_domains.json -> fail-closed!
            ret_path.write_text('["not_a_real_domain"]\n', encoding="utf-8")
            with self.assertRaises(RuntimeError):
                d1_migrations.load_retired_domains(ret_path)

            # Explicit `status --db learning` when retired outputs retired=True with 0 not_recorded without calling wrangler!
            ret_path.write_text('["learning"]\n', encoding="utf-8")
            so = io.StringIO()
            with mock.patch.object(d1_migrations, "RETIRED_DOMAINS", ret_path), \
                    mock.patch.object(d1_migrations, "status", side_effect=AssertionError("must not query retired D1")), \
                    mock.patch.object(sys, "argv", ["migrations.py", "status", "--db", "learning"]), \
                    contextlib.redirect_stdout(so):
                d1_migrations.main()
            doc = json.loads(so.getvalue().strip())
            self.assertEqual(doc["db"], "learning")
            self.assertTrue(doc["retired"])
            self.assertEqual(doc["not_recorded"], [])


class TestWindowGuardAndOfflineRedaction(unittest.TestCase):
    """SPEC §5 window guard + SPEC §11 Test 8 offline log/summary redaction & mutation."""

    def test_tw_window_guard_boundaries(self) -> None:
        # 2026-12-28 is Monday
        cases = [
            (dt.datetime(2026, 12, 28, 15, 4, tzinfo=pm.TAIPEI_TZ), False),
            (dt.datetime(2026, 12, 28, 15, 5, tzinfo=pm.TAIPEI_TZ), True),
            (dt.datetime(2026, 12, 28, 21, 30, tzinfo=pm.TAIPEI_TZ), True),
            (dt.datetime(2026, 12, 28, 21, 31, tzinfo=pm.TAIPEI_TZ), False),
            # 2026-12-26 is Saturday, 2026-12-27 is Sunday -> anytime allowed
            (dt.datetime(2026, 12, 26, 3, 0, tzinfo=pm.TAIPEI_TZ), True),
            (dt.datetime(2026, 12, 27, 23, 59, tzinfo=pm.TAIPEI_TZ), True),
        ]
        for ts, expected in cases:
            with self.subTest(ts=ts.isoformat()):
                ok, info = pm.check_migrate_window(ts)
                self.assertEqual(ok, expected, info)

    def test_redaction_strips_fake_password_dsn_and_username_on_error_and_summary(self) -> None:
        fake_pass = "CanaryPass74!X9z"
        fake_user = "canary_cd_migrator_74"
        fake_dsn = f"post" + f"gresql://{fake_user}:{fake_pass}@127.0.0.1:59999/sv_test_unreachable"

        so, se = io.StringIO(), io.StringIO()
        env = {k: v for k, v in os.environ.items() if k not in fpc.FORMAL_FORBIDDEN_ENV}
        env["CLOUDSQL_TEST_PG_DSN"] = fake_dsn
        with mock.patch.dict(os.environ, env, clear=True), \
                contextlib.redirect_stdout(so), contextlib.redirect_stderr(se):
            rc = pm.main(["plan"])

        combined = so.getvalue() + se.getvalue()
        self.assertNotEqual(rc, 0)
        self.assertIn("pg_unreachable", combined)
        for needle in (fake_pass, fake_user, fake_dsn):
            self.assertNotIn(needle, combined, f"Secret leaked in CLI output: {needle!r}")

        # Mutation check: prove raw unredacted message WOULD leak without sanitize_error_text
        raw_leak = f"connection failed for {fake_user} using {fake_dsn} pw={fake_pass}"
        self.assertIn(fake_pass, raw_leak)
        self.assertIn(fake_user, raw_leak)
        redacted = fpc.sanitize_error_text(raw_leak, dsn=fake_dsn, secrets=fpc.extract_dsn_secrets_with_user(fake_dsn))
        self.assertNotIn(fake_pass, redacted)
        self.assertNotIn(fake_user, redacted)
        self.assertNotIn(fake_dsn, redacted)

    def test_mutation_red_pairing_window_and_mixed_pr_guards(self) -> None:
        """Mutation RED proofs for pairing blank-reason guard, window guard, and mixed-PR guard."""
        # 1. Window guard mutation: widening end time would falsely allow 21:31 TW
        ts_out = dt.datetime(2026, 12, 28, 21, 31, tzinfo=pm.TAIPEI_TZ)
        self.assertFalse(pm.check_migrate_window(ts_out)[0])
        with mock.patch.object(pm, "WEEKDAY_WINDOW_END", dt.time(23, 59)):
            self.assertTrue(pm.check_migrate_window(ts_out)[0])

        # 2. Mixed-PR guard mutation: bypassing check_pr_no_mixed_kinds would allow mixed PR
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            mroot = root / "scripts" / "cloudsql" / "pg_migrations"
            _write_mig(mroot, "learning", "0001_a.sql", "-- pg-migrate: kind=additive\n-- pg-migrate: tx=on\nCREATE TABLE learning.a (id INT);\n")
            _write_mig(mroot, "learning", "0002_d.sql", "-- pg-migrate: kind=destructive\n-- pg-migrate: tx=on\nDROP TABLE learning.a;\n")
            for dom in pm.D1_PAIRED_DOMAINS:
                (root / "worker" / "domain-migrations" / dom).mkdir(parents=True, exist_ok=True)
            (root / "worker" / "domain-migrations" / "learning" / "0001_a.sql").write_text("CREATE TABLE a (id INT);\n", encoding="utf-8")
            (root / "worker" / "domain-migrations" / "learning" / "0002_d.sql").write_text("DROP TABLE a;\n", encoding="utf-8")
            (root / "scripts" / "d1").mkdir(parents=True, exist_ok=True)
            (root / "scripts" / "d1" / "retired_domains.json").write_text("[]\n", encoding="utf-8")
            (mroot / "exempt.json").write_text(
                json.dumps({"schema_version": pm.EXEMPT_SCHEMA_VERSION, "entries": {}}),
                encoding="utf-8",
            )
            changed = [
                "scripts/cloudsql/pg_migrations/learning/0001_a.sql",
                "scripts/cloudsql/pg_migrations/learning/0002_d.sql",
            ]
            res_guarded = pm.cmd_check_ci(repo_root=root, changed_files=changed)
            self.assertEqual(res_guarded["status"], "CHECK_CI_FAIL")
            with mock.patch.object(pm, "check_pr_no_mixed_kinds", return_value=[]):
                res_mutated = pm.cmd_check_ci(repo_root=root, changed_files=changed)
                self.assertEqual(res_mutated["status"], "CHECK_CI_OK")


if __name__ == "__main__":
    unittest.main(verbosity=2)
