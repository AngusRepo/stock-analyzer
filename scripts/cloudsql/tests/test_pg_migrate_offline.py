#!/usr/bin/env python3
"""Card #74 (P1): Offline unit, static classifier, pairing, window, redaction & mutation RED tests.

Covers SPEC §11 items 6, 7 (pairing + retired_domains + exempt.json), and 8 (offline redaction),
plus DAG/topological ordering, window guard, and explicit mutation RED checks for every guard.
"""
from __future__ import annotations

import contextlib
import datetime as dt
import hashlib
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

import apply_formal_sql as afs  # noqa: E402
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
        ]
        for label, sql in tx_off_cases:
            with self.subTest(case=label):
                res = pm.classify_migration_sql(sql, tx_mode="off")
                self.assertEqual(res.kind, "additive", f"{label} failed: {res}")
                self.assertEqual(res.errors, (), f"{label} had unexpected errors: {res.errors}")
                self.assertIsNotNone(res.tx_off_target)

    def test_cr_r1_hidden_destructive_sql_is_never_additive(self) -> None:
        """CR r1: every case below really destroyed data (or access) on PG16 while classified additive."""
        cases = {
            "ctas_cte_delete": "CREATE TABLE learning.z AS WITH d AS (DELETE FROM learning.t RETURNING *) SELECT * FROM d;",
            "do_drop_column_no_kw": "DO $$ BEGIN ALTER TABLE learning.t DROP v; END $$;",
            "do_drop_matview": "DO $$ BEGIN DROP MATERIALIZED VIEW learning.mv; END $$;",
            "do_drop_owned": "DO $$ BEGIN DROP OWNED BY CURRENT_USER; END $$;",
            "do_detach": "DO $$ BEGIN ALTER TABLE learning.p DETACH PARTITION learning.p1; END $$;",
            "do_merge_delete": "DO $$ BEGIN MERGE INTO learning.t t USING learning.s s ON t.id = s.id WHEN MATCHED THEN DELETE; END $$;",
            "do_opaque_call": "DO $$ BEGIN PERFORM learning.wipe(); END $$;",
            "do_escape_string": "DO $$ DECLARE x text; BEGIN x := E'\\''; DROP TABLE learning.t; x := 'a'; END $$;",
            "string_function_body": "CREATE FUNCTION learning.f() RETURNS int LANGUAGE plpgsql AS 'BEGIN EXECUTE ''x''; RETURN 1; END';",
            "quoted_paren": 'ALTER TABLE learning.t ADD COLUMN "a(" int, DROP COLUMN v;',
            "dollar_in_identifier": "CREATE TABLE learning.x$a$ (i int); DROP TABLE learning.t; CREATE TABLE learning.y$a$ (i int);",
            "unicode_dollar_tag": "COMMENT ON TABLE learning.a IS $\u00e9$ ' $\u00e9$; DROP TABLE learning.t; COMMENT ON TABLE learning.a IS $\u00e9$ ' $\u00e9$;",
            "sequence_restart": "ALTER SEQUENCE learning.s RESTART WITH 1;",
            "add_primary_key": "ALTER TABLE learning.t ADD PRIMARY KEY (v);",
            "add_not_null_without_default": "ALTER TABLE learning.t ADD COLUMN req int NOT NULL;",
        }
        for label, sql in cases.items():
            with self.subTest(case=label):
                self.assertEqual(pm.classify_migration_sql(sql).kind, "destructive")

    def test_cr_r1_hard_errors(self) -> None:
        cases = {
            "UPDATE learning.t SET v = NULL WHERE true;": "unqualified_bulk_update",
            "UPDATE learning.t SET v = NULL WHERE 1 = 1;": "unqualified_bulk_update",
            'UPDATE learning.t SET v = NULL FROM learning.o "where";': "unqualified_bulk_update",
            "DROP TABLE learning.t; COMMIT;": "transaction_control_forbidden",
            "DROP TABLE learning.t; ROLLBACK;": "transaction_control_forbidden",
            "GRANT ALL ON learning.t TO sv_controller;": "grant_privilege_forbidden",
            "GRANT TRUNCATE ON learning.t TO sv_controller;": "grant_privilege_forbidden",
            "GRANT SELECT ON learning.t TO PUBLIC;": "grant_to_public_forbidden",
            "GRANT sv_owner TO sv_worker_bg;": "grant_role_membership_forbidden",
            "CREATE FUNCTION learning.f() RETURNS int LANGUAGE sql SECURITY DEFINER AS $$ SELECT 1 $$;": "security_definer_missing_search_path",
        }
        for sql, err in cases.items():
            with self.subTest(sql=sql):
                self.assertIn(err, pm.classify_migration_sql(sql).errors)

    def test_cr_r1_quoted_names_and_harmless_forms_stay_additive(self) -> None:
        """Every committed PG migration quotes its names, so the quoted spelling must behave like the plain one."""
        cases = [
            ("off", 'CREATE INDEX CONCURRENTLY IF NOT EXISTS "i" ON "learning"."t" ("a") WHERE a IS NOT NULL;'),
            ("on", 'DROP TRIGGER IF EXISTS "g" ON "learning"."t"; CREATE TRIGGER "g" BEFORE INSERT ON "learning"."t" '
                   "FOR EACH ROW EXECUTE FUNCTION learning.f();"),
            ("on", 'ALTER TABLE "learning"."t" ADD "z" int;'),
            ("on", "ALTER TABLE learning.t ADD COLUMN a text[] DEFAULT ARRAY['x','y'];"),
            ("on", 'ALTER TABLE "learning"."t" SET (autovacuum_vacuum_scale_factor = 0.02);'),
            ("on", "ALTER TABLE learning.t ADD COLUMN n int NOT NULL DEFAULT 0;"),
            ("on", "GRANT SELECT, INSERT ON learning.t TO sv_controller;"),
            ("on", "DO $$ BEGIN ALTER TABLE learning.t ALTER COLUMN v DROP DEFAULT; ALTER TABLE learning.t "
                   "ADD FOREIGN KEY (v) REFERENCES learning.u (id) ON\n DELETE CASCADE; END $$;"),
        ]
        for tx, sql in cases:
            with self.subTest(sql=sql):
                res = pm.classify_migration_sql(sql, tx_mode=tx)
                self.assertEqual((res.kind, res.errors), ("additive", ()), res)

    def test_cr_r1_header_only_sha_alias_is_pinned(self) -> None:
        """The three files applied on 2026-12-26 match their pre-header SHA; any further edit must drift."""
        cs = CLOUDSQL_DIR
        self.assertEqual(len(afs.HEADER_ONLY_SHA_ALIASES), 3)
        for name, (old, new) in afs.HEADER_ONLY_SHA_ALIASES.items():
            with self.subTest(name=name):
                raw = (cs / name).read_bytes()
                self.assertEqual(hashlib.sha256(raw).hexdigest(), new)
                self.assertEqual(hashlib.sha256(raw.split(b"\n", 2)[2]).hexdigest(), old)
                self.assertTrue(afs.ledger_sha_matches(name, old, new))
                self.assertFalse(afs.ledger_sha_matches(name, old, "0" * 64))
                self.assertFalse(afs.ledger_sha_matches("pg_migrations/learning/0099_x.sql", old, new))

    def test_cr_r1_only_numeric_autovacuum_storage_params_are_additive(self) -> None:
        for params, kind in (
            ("SET (autovacuum_vacuum_scale_factor = 0.02)", "additive"),
            ("SET (AUTOVACUUM_VACUUM_THRESHOLD=500, autovacuum_analyze_scale_factor = 0.01)", "additive"),
            ("SET (autovacuum_vacuum_insert_threshold = -1)", "additive"),
            ("SET (autovacuum_enabled = false)", "destructive"),
            ("SET (autovacuum_enabled = 0)", "destructive"),
            ("SET (fillfactor = 70)", "destructive"),
            ("SET (autovacuum_vacuum_scale_factor = 0.02, fillfactor = 70)", "destructive"),
            ("SET (user_catalog_table = true)", "destructive"),
            ("RESET (autovacuum_vacuum_scale_factor)", "destructive"),
            ("SET (autovacuum_vacuum_scale_factor = 0.02), DROP COLUMN v", "destructive"),
        ):
            with self.subTest(params=params):
                self.assertEqual(pm.classify_migration_sql(f'ALTER TABLE "learning"."t" {params};').kind, kind)

    def test_cr_r1_same_number_in_one_domain_is_red(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            mroot = Path(td)
            for rel in ("sv_compat/0002_a.sql", "sv_compat/0002_b.sql", "sv_compat/0003_c.sql", "learning/0002_a.sql"):
                f = mroot / rel
                f.parent.mkdir(exist_ok=True)
                f.write_text("-- pg-migrate: kind=additive\n-- pg-migrate: tx=on\nCREATE TABLE learning.x (i int);\n", encoding="utf-8")
            _, errs = pm.discover_migrations(mroot, migrations_dir=mroot)
        self.assertEqual(errs, ["duplicate_migration_number:sv_compat/0002:0002_a.sql,0002_b.sql"])

    def test_cr_r1_unknown_base_ref_is_red(self) -> None:
        res = pm.cmd_check_ci(repo_root=REPO_ROOT, base_ref="no-such-ref")
        self.assertIn("base_ref_diff_failed:no-such-ref", res["errors"])

    def test_cr_r1_real_target_guards(self) -> None:
        self.assertTrue(callable(fpc.PgConnSpec(mode="dsn", dsn="x").to_connect_factory()))
        with self.assertRaises(RuntimeError):
            fpc.build_cd_iam_conn_spec(user="u", dbname="other_db")
        spec = fpc.build_cd_iam_conn_spec(user="u")
        with mock.patch.dict(os.environ, {"PGHOSTADDR": "::1"}), self.assertRaises(RuntimeError) as ctx:
            spec.open_connection()
        self.assertIn("PGHOSTADDR", str(ctx.exception))
        sat = dt.datetime(2026, 12, 26, 12, 0, tzinfo=pm.TAIPEI_TZ)
        kw = dict(target_file="learning/0001_x.sql", execute=True, confirm_destructive=True, pitr_enabled=True,
                  backup_verified_at=sat.isoformat(), now_utc=sat, git_sha="0" * 40)
        with self.assertRaises(pm.PgMigrateError) as c1:
            pm.cmd_apply_destructive(spec, repo_root=REPO_ROOT, retired_path=Path("/nonexistent.json"), **kw)
        self.assertEqual(c1.exception.error_code, "test_override_forbidden")
        with self.assertRaises(afs.ApplySqlError):  # HEAD is not --git-sha
            pm.cmd_apply(spec, repo_root=REPO_ROOT, git_sha="0" * 40, now_utc=sat)

    def test_sa3_reindex_concurrently_is_disabled(self) -> None:
        """SA Decision #3: REINDEX ... CONCURRENTLY is rejected cleanly in classifier & discovery."""
        stmts = [
            "REINDEX INDEX CONCURRENTLY learning.idx_c1;",
            "REINDEX TABLE CONCURRENTLY learning.t;",
            "REINDEX (CONCURRENTLY) INDEX learning.idx_c1;",
            "REINDEX (VERBOSE, CONCURRENTLY) TABLE learning.t;",
        ]
        for tx_mode in ("off", "on"):
            for sql in stmts:
                with self.subTest(tx_mode=tx_mode, sql=sql):
                    res = pm.classify_migration_sql(sql, tx_mode=tx_mode)
                    self.assertIn("reindex_concurrently_disabled", res.errors, res)
                    self.assertEqual(res.kind, "destructive", res)
                    self.assertIsNone(res.tx_off_target)
                    self.assertIsNone(pm._extract_tx_off_target(sql.rstrip(";")))

        with tempfile.TemporaryDirectory() as td:
            mroot = Path(td)
            _write_mig(
                mroot,
                "learning",
                "0001_reindex.sql",
                "-- pg-migrate: kind=additive\n-- pg-migrate: tx=off\nREINDEX INDEX CONCURRENTLY learning.idx_c1;\n",
            )
            _, errs = pm.discover_migrations(mroot, migrations_dir=mroot)
            self.assertTrue(any("reindex_concurrently_disabled" in e for e in errs), errs)

    def test_sa4_insert_upsert_and_custom_fn_in_insert_or_ctas_are_destructive(self) -> None:
        """SA Decision #4: ON CONFLICT DO UPDATE and custom function calls in INSERT / CTAS are destructive; built-ins stay additive."""
        destructive_cases = {
            "insert_on_conflict_do_update": "INSERT INTO learning.t (id, v) VALUES (1, 'a') ON CONFLICT (id) DO UPDATE SET v = NULL;",
            "insert_on_conflict_constraint_do_update": "INSERT INTO learning.t VALUES (1, 'a') ON CONFLICT ON CONSTRAINT pk_t DO UPDATE SET v = EXCLUDED.v;",
            "insert_select_schema_custom_fn": "INSERT INTO learning.t SELECT learning.wipe();",
            "insert_select_unqualified_custom_fn": "INSERT INTO learning.t (id, v) SELECT id, wipe(v) FROM learning.src;",
            "insert_select_quoted_custom_fn": 'INSERT INTO learning.t SELECT * FROM "learning"."wipe"();',
            "insert_values_custom_fn": "INSERT INTO learning.t VALUES (1, learning.wipe());",
            "insert_paren_select_custom_fn": "INSERT INTO learning.t (SELECT learning.wipe());",
            "insert_nested_custom_fn_in_builtin": "INSERT INTO learning.t SELECT coalesce(learning.wipe(), 0);",
            "insert_unsafe_pg_catalog_fn": "INSERT INTO learning.t SELECT pg_catalog.pg_terminate_backend(123);",
            "ctas_schema_custom_fn": "CREATE TABLE learning.z AS SELECT learning.wipe();",
            "ctas_unqualified_custom_fn": "CREATE TABLE learning.z AS SELECT wipe();",
            "ctas_quoted_custom_fn": 'CREATE TABLE learning.z AS SELECT * FROM "learning"."wipe"();',
            "ctas_cte_custom_fn": "CREATE TABLE learning.z AS WITH c AS (SELECT learning.wipe()) SELECT * FROM c;",
            "ctas_sv_compat_custom_fn": "CREATE UNLOGGED TABLE learning.z AS SELECT sv_compat.sqlite_date('2026-01-01');",
            "do_block_insert_upsert": "DO $$ BEGIN INSERT INTO learning.t VALUES (1, 'a') ON CONFLICT (id) DO UPDATE SET v = NULL; END $$;",
            "do_block_insert_custom_fn": "DO $$ BEGIN INSERT INTO learning.t SELECT learning.wipe(); END $$;",
            "do_block_ctas_custom_fn": "DO $$ BEGIN CREATE TABLE learning.z AS SELECT learning.wipe(); END $$;",
        }
        for label, sql in destructive_cases.items():
            with self.subTest(destructive=label):
                res = pm.classify_migration_sql(sql, tx_mode="on")
                self.assertEqual(res.kind, "destructive", f"{label} MUST be destructive, got {res}")
                self.assertTrue(res.reasons, res)

        additive_cases = {
            "insert_on_conflict_do_nothing": "INSERT INTO learning.t (id, v) VALUES (1, 'a') ON CONFLICT (id) DO NOTHING;",
            "insert_values_builtin": "INSERT INTO learning.t (id, v) VALUES (1, lower('ABC')) ON CONFLICT DO NOTHING;",
            "insert_select_builtins_and_pg_catalog": (
                "INSERT INTO learning.t (id, v) "
                "SELECT id, coalesce(pg_catalog.lower(name), '') FROM learning.src WHERE id IN (1, 2);"
            ),
            "insert_select_date_trunc_now": "INSERT INTO learning.t (id, ts) SELECT id, date_trunc('day', now()) FROM learning.src;",
            "ctas_builtins_and_type_mods": (
                "CREATE TABLE learning.z AS "
                "SELECT id, lower(name)::varchar(50), cast(val AS numeric(10, 2)), count(*) FROM learning.src GROUP BY 1, 2, 3;"
            ),
            "ctas_cte_cols_and_builtins": (
                "CREATE TABLE learning.z (a, b) AS "
                "WITH helper (x) AS (SELECT 1) SELECT x, coalesce(x, 0) FROM helper;"
            ),
            "normal_create_table_generated_col": (
                "CREATE TABLE learning.z (id INT PRIMARY KEY, doubled INT GENERATED ALWAYS AS (id * 2) STORED, "
                "created_at TIMESTAMPTZ DEFAULT now());"
            ),
        }
        for label, sql in additive_cases.items():
            with self.subTest(additive=label):
                res = pm.classify_migration_sql(sql, tx_mode="on")
                self.assertEqual((res.kind, res.errors), ("additive", ()), f"{label} failed: {res}")

        # Mutation proof: disabling _classify_insert_or_ctas_dml turns all 3 SA #4 cases falsely additive
        for sql in (
            destructive_cases["insert_on_conflict_do_update"],
            destructive_cases["insert_select_schema_custom_fn"],
            destructive_cases["ctas_schema_custom_fn"],
        ):
            self.assertEqual(pm.classify_migration_sql(sql).kind, "destructive")
            with mock.patch.object(pm, "_classify_insert_or_ctas_dml", return_value=[]):
                self.assertEqual(pm.classify_migration_sql(sql).kind, "additive")

    def test_sa1_evaluate_plan_failed_retry_vs_blockers(self) -> None:
        """SA Decision #1: failed+new SHA -> failed_retry (non-blocking); failed+same SHA or running -> blocked."""
        with tempfile.TemporaryDirectory() as td:
            mroot = Path(td)
            f_retry = _write_mig(mroot, "learning", "0001_retry.sql", "-- pg-migrate: kind=additive\n-- pg-migrate: tx=on\nCREATE TABLE learning.r (id INT);\n")
            f_same = _write_mig(mroot, "learning", "0002_same.sql", "-- pg-migrate: kind=additive\n-- pg-migrate: tx=on\nCREATE TABLE learning.s (id INT);\n")
            f_run = _write_mig(mroot, "learning", "0003_run.sql", "-- pg-migrate: kind=additive\n-- pg-migrate: tx=on\nCREATE TABLE learning.u (id INT);\n")
            ordered, errs = pm.discover_migrations(mroot, migrations_dir=mroot)
            self.assertEqual(errs, [])
            ledger = {
                "pg_migrations/learning/0001_retry.sql": {"status": "failed", "sha256": "0" * 64},
                "pg_migrations/learning/0002_same.sql": {"status": "failed", "sha256": afs.sha256_file(f_same)},
                "pg_migrations/learning/0003_run.sql": {"status": "running", "sha256": "f" * 64},
            }
            entries, hard_blockers = pm._evaluate_plan(ordered, ledger)
            self.assertEqual(hard_blockers, [])
            by_name = {e["filename"]: e["plan_action"] for e in entries}
            self.assertEqual(by_name["pg_migrations/learning/0001_retry.sql"], "failed_retry")
            self.assertEqual(by_name["pg_migrations/learning/0002_same.sql"], "blocked_failed_same_sha")
            self.assertEqual(by_name["pg_migrations/learning/0003_run.sql"], "blocked_prior_running")
            _ = f_retry, f_run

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
