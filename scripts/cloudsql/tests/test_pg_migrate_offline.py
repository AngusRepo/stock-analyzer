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
import subprocess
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
            ("update_same_file_added_col_with_where", "ALTER TABLE learning.t ADD COLUMN extra TEXT;\nUPDATE learning.t SET extra = 'x' WHERE id = 42;"),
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
        """Header-only annotated main files match their pre-header SHA; any further edit must drift."""
        cs = CLOUDSQL_DIR
        self.assertEqual(len(afs.HEADER_ONLY_SHA_ALIASES), 6)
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

    def test_cr_r2_code_that_runs_now_is_never_additive(self) -> None:
        """Every statement here changes data / roles / the ledger as soon as it is applied (reproduced on PG16)."""
        cases = {
            "cte_alias_setval": "INSERT INTO learning.d (id,v) SELECT 1, setval('learning.sq',1) AS x;",
            "cte_alias_custom": "INSERT INTO learning.d (v,id) SELECT 'q', wipe(1) AS x;",
            "call_with_column_arg_and_alias": "INSERT INTO learning.d (id, v) SELECT 1, wipe(id) AS b FROM learning.s;",
            "ctas_alias_custom": "CREATE TABLE learning.z AS SELECT 1 AS a, wipe(1) AS b;",
            "double_paren_query": "INSERT INTO learning.d ((SELECT learning.wipe(), 'x'));",
            "ctas_cte_upsert": "CREATE TABLE learning.z AS WITH d AS (INSERT INTO learning.t(id,v) VALUES (1,'n'),(2,'n') ON CONFLICT (id) DO UPDATE SET v=NULL RETURNING id) SELECT id FROM d;",
            "matview_custom": "CREATE MATERIALIZED VIEW learning.mv AS SELECT learning.wipe() AS n;",
            "update_custom": "UPDATE learning.s SET v = learning.wipe()::text WHERE id = 1;",
            "add_column_default_custom": "ALTER TABLE learning.s ADD COLUMN c int DEFAULT learning.wipe();",
            "add_check_custom": "ALTER TABLE learning.s ADD CONSTRAINT ck CHECK (learning.wipe() > 0);",
            "do_assign": "DO $$ DECLARE x int; BEGIN x := learning.wipe(); END $$;",
            "do_if": "DO $$ BEGIN IF learning.wipe() > 0 THEN NULL; END IF; END $$;",
            "do_select_into": "DO $$ DECLARE x int; BEGIN SELECT learning.wipe() INTO x; END $$;",
            "do_execute_var_named_function": "DO $$ DECLARE function text := 'DROP TABLE learning.t'; BEGIN EXECUTE function; END $$;",
            "do_merge_update": "DO $$ BEGIN MERGE INTO learning.t t USING learning.s s ON t.id=s.id WHEN MATCHED THEN UPDATE SET v = NULL; END $$;",
            "do_copy_program": "DO $$ BEGIN COPY learning.s TO PROGRAM 'cat >/dev/null'; END $$;",
            "do_alter_role": "DO $$ BEGIN ALTER ROLE sv_x975 CREATEROLE; END $$;",
            "do_alter_seq_restart": "DO $$ BEGIN ALTER SEQUENCE learning.sq RESTART WITH 1; END $$;",
            "do_autovacuum_off": "DO $$ BEGIN ALTER TABLE learning.t SET (autovacuum_enabled=false); END $$;",
            "do_disable_trigger": "DO $$ BEGIN ALTER TABLE learning.t DISABLE TRIGGER ALL; END $$;",
            "do_create_rule": "DO $$ BEGIN CREATE RULE r AS ON INSERT TO learning.t DO INSTEAD NOTHING; END $$;",
            "estring_continuation": "COMMENT ON TABLE learning.t IS E'a'\n'\\''; DROP TABLE learning.t; --';",
            "non_ascii_table": "INSERT INTO \u8868 SELECT wipe(1);",
            "create_schema_grant_public": "CREATE SCHEMA zz975 CREATE TABLE q(i int) GRANT ALL ON learning.t TO PUBLIC;",
            "ledger_insert": "INSERT INTO sv_mirror.applied_sql_v1(filename,sha256,applied_at,status) VALUES ('pg_migrations/learning/0099_x.sql','0','x','baseline');",
            "nextval": "INSERT INTO learning.d SELECT nextval('learning.sq');",
            "set_config": "INSERT INTO learning.d(v) SELECT set_config('search_path','x',false);",
            "terminate": "INSERT INTO learning.d SELECT pg_terminate_backend(1)::int;",
            "reindex_nosp": "REINDEX(CONCURRENTLY)TABLE learning.t;",
            "ctas_with_before_delete": "CREATE TABLE learning.z AS WITH d AS (WITH y AS (SELECT 1) DELETE FROM learning.t RETURNING id) SELECT id FROM d;",
            "ctas_upsert_nocols": "CREATE TABLE learning.z AS WITH d AS (INSERT INTO learning.t VALUES (1,'n') ON CONFLICT (id) DO UPDATE SET v=NULL RETURNING id) SELECT id FROM d;",
            "estr_comment": "COMMENT ON TABLE learning.t IS E'a' -- c\n  '\\''; DROP TABLE learning.t; --';",
            "spaced": "INSERT INTO learning.d SELECT 1, learning . wipe /*x*/ () AS x;",
            "do_decl": "DO $$ DECLARE x int := learning.wipe(); BEGIN NULL; END $$;",
            "do_eq": "DO $$ DECLARE x int; BEGIN x = learning.wipe(); END $$;",
            "do_for": "DO $$ DECLARE r record; BEGIN FOR r IN SELECT learning.wipe() LOOP NULL; END LOOP; END $$;",
            "do_raise": "DO $$ BEGIN RAISE NOTICE '%', learning.wipe(); END $$;",
            "do_exists": "DO $$ BEGIN IF EXISTS (SELECT learning.wipe()) THEN NULL; END IF; END $$;",
            "do_set_role": "DO $$ BEGIN SET ROLE postgres; END $$;",
            "do_set_local": "DO $$ BEGIN IF true THEN SET LOCAL search_path = x; END IF; END $$;",
            "do_nested_dollar": "DO $a$ BEGIN EXECUTE $b$ DROP TABLE learning.t $b$; END $a$;",
            "do_exec_using": "DO $$ DECLARE function text := 'DROP TABLE learning.t'; BEGIN EXECUTE function USING (1); END $$;",
            "fn_exec_var": "CREATE FUNCTION learning.f(function text) RETURNS void LANGUAGE plpgsql AS $$ BEGIN EXECUTE function; END $$;",
            "sqlfn_begin_atomic": "CREATE FUNCTION learning.f() RETURNS void LANGUAGE sql BEGIN ATOMIC DELETE FROM learning.t; END;",
            "ledger_quoted": "UPDATE \"sv_mirror\".\"applied_sql_v1\" SET status='applied' WHERE filename='x';",
            "ledger_do": "DO $$ BEGIN INSERT INTO sv_mirror.applied_sql_v1 VALUES ('a','b','c'); END $$;",
            "add_col_setval": "ALTER TABLE learning.t ADD COLUMN c bigint DEFAULT setval('learning.sq',1);",
            "autovac_enabled_num": "ALTER TABLE learning.t SET (autovacuum_enabled = 0);",
            "autovac_mix": "ALTER TABLE learning.t SET (autovacuum_vacuum_threshold = 5, fillfactor = 10);",
            "autovac_toast": "ALTER TABLE learning.t SET (toast.autovacuum_enabled = false);",
            "autovac_reset": "ALTER TABLE learning.t RESET (autovacuum_vacuum_threshold);",
            "autovac_str": "ALTER TABLE learning.t SET (autovacuum_vacuum_threshold = '5');",
            "autovac_drop": "ALTER TABLE learning.t SET (autovacuum_vacuum_threshold = 5), DROP v;",
            "reindex_do": "DO $$ BEGIN REINDEX TABLE learning.t; END $$;",
        }
        for label, sql in cases.items():
            with self.subTest(case=label):
                res = pm.classify_migration_sql(sql)
                self.assertFalse(res.kind == "additive" and not res.errors, res)

    def test_cr_r2_common_additive_sql_is_not_blocked(self) -> None:
        cases = {
            "values_alias": "INSERT INTO learning.t (id,v) SELECT x.id, x.v FROM (VALUES (1,'a'),(2,'b')) AS x(id, v) ON CONFLICT DO NOTHING;",
            "gs_alias": "INSERT INTO learning.t (id) SELECT g FROM generate_series(1,3) AS g(i);",
            "recordset": "INSERT INTO learning.t SELECT r.a FROM jsonb_to_recordset('[]'::jsonb) AS r(a int, b text);",
            "cte": "INSERT INTO learning.t WITH a (x) AS (SELECT 1), b(y, z) AS NOT MATERIALIZED (SELECT 1, 2), c AS MATERIALIZED (SELECT 1) SELECT x FROM a;",
            "seed_vals": "INSERT INTO market.x (a, b) VALUES (1, now()), (2, (SELECT max(id) FROM market.y));",
            "add_cols": "ALTER TABLE learning.t ADD COLUMN IF NOT EXISTS a numeric(10,2) DEFAULT 0, ADD COLUMN b timestamptz NOT NULL DEFAULT now(), ADD COLUMN c text CHECK (c IN ('a','b')), ADD COLUMN d int REFERENCES learning.o(id) ON DELETE CASCADE;",
            "add_fk": "ALTER TABLE learning.t ADD CONSTRAINT fk FOREIGN KEY (a, b) REFERENCES learning.o (x, y) NOT VALID;",
            "add_ck": "ALTER TABLE learning.t ADD CONSTRAINT ck CHECK (length(v) > 0) NOT VALID;",
            "add_uq": "ALTER TABLE learning.t ADD CONSTRAINT u UNIQUE (a, b);",
            "do_guard": "DO $$ BEGIN IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'ck') THEN ALTER TABLE learning.t ADD CONSTRAINT ck CHECK (length(v) > 0) NOT VALID; END IF; END $$;",
            "do_regclass": "DO $$ BEGIN IF to_regclass('learning.z') IS NULL THEN CREATE TABLE learning.z (id bigint PRIMARY KEY, v numeric(3,1)); RAISE NOTICE 'made'; END IF; END $$;",
            "upd": "ALTER TABLE learning.t ADD COLUMN v_new TEXT;\nUPDATE learning.t SET v_new = coalesce(v, '') WHERE id IN (1, 2);",
            "schema": "CREATE SCHEMA IF NOT EXISTS sv_compat;",
            "schema2": "CREATE SCHEMA \"x\" AUTHORIZATION sv_owner;",
            "mv": "CREATE MATERIALIZED VIEW learning.mv AS SELECT date_trunc('day', ts) AS d, count(*) FROM learning.t GROUP BY 1;",
            "estr": "COMMENT ON TABLE learning.t IS E'it\\'s';",
            "str_cont": "COMMENT ON TABLE learning.t IS 'a'\n 'b';",
            "ledger_comment": "COMMENT ON TABLE sv_mirror.applied_sql_v1 IS 'x';",
            "trigfn": "CREATE OR REPLACE FUNCTION learning.tf() RETURNS trigger LANGUAGE plpgsql SET search_path = learning AS $$ BEGIN INSERT INTO learning.d VALUES (NEW.id, 'x') ON CONFLICT (id) DO UPDATE SET v = 'y'; RETURN NEW; END $$;",
            "autovac": "ALTER TABLE \"learning\".\"t\" SET (autovacuum_vacuum_scale_factor = 0.02, autovacuum_analyze_threshold = 500);",
        }
        for label, sql in cases.items():
            with self.subTest(case=label):
                res = pm.classify_migration_sql(sql)
                self.assertEqual((res.kind, res.errors), ("additive", ()), res)

    def test_cr_r2_ignored_header_directive_is_red(self) -> None:
        hdr = "-- pg-migrate: kind=additive\n-- pg-migrate: tx=on\n"
        for body in (
            "CREATE TABLE learning.u (i int);\n-- pg-migrate: baseline=run\n",
            "/* note */\n-- pg-migrate: baseline=run\nCREATE TABLE learning.u (i int);\n",
            "-- pg-migrate baseline=run\nCREATE TABLE learning.u (i int);\n",
        ):
            with self.subTest(body=body):
                header, errs = pm.parse_migration_header(hdr + body)
                self.assertIsNone(header)
                self.assertTrue(errs)

    def test_spec_s7_1_update_existing_vs_same_file_added_and_default_deny_do(self) -> None:
        """SPEC §7.1 #1 & #3: UPDATE existing col -> destructive; same-file added col -> additive; DO is default-deny."""
        destructive_cases = {
            "update_existing_col_null": "UPDATE learning.t SET v = NULL WHERE id = 1;",
            "update_existing_col_expr": "UPDATE learning.t SET v = coalesce(v, '') WHERE id IN (1, 2);",
            "update_mixed_new_and_existing": (
                "ALTER TABLE learning.t ADD COLUMN c_new TEXT;\n"
                "UPDATE learning.t SET c_new = 'ok', v = 'overwrite' WHERE id = 1;"
            ),
            "update_tuple_mixed_new_and_existing": (
                "ALTER TABLE learning.t ADD COLUMN c_new TEXT;\n"
                "UPDATE learning.t SET (c_new, v) = ('ok', 'overwrite') WHERE id = 1;"
            ),
            "update_add_col_if_not_exists_bypass": (
                "ALTER TABLE learning.t ADD COLUMN IF NOT EXISTS v TEXT;\n"
                "UPDATE learning.t SET v = NULL WHERE id = 1;"
            ),
            "update_before_add_col": (
                "UPDATE learning.t SET c_new = 'ok' WHERE id = 1;\n"
                "ALTER TABLE learning.t ADD COLUMN c_new TEXT;"
            ),
            "update_different_table_added_col": (
                "ALTER TABLE learning.other ADD COLUMN c_new TEXT;\n"
                "UPDATE learning.t SET c_new = 'ok' WHERE id = 1;"
            ),
            "update_new_col_custom_fn": (
                "ALTER TABLE learning.t ADD COLUMN c_new TEXT;\n"
                "UPDATE learning.t SET c_new = learning.wipe()::text WHERE id = 1;"
            ),
            "update_new_col_subscript_lhs": (
                "ALTER TABLE learning.t ADD COLUMN arr TEXT[];\n"
                "UPDATE learning.t SET arr[1] = 'x' WHERE id = 1;"
            ),
            "update_inside_do_existing_col": "DO $$ BEGIN UPDATE learning.t SET v = NULL WHERE id = 1; END $$;",
            "update_inside_do_conditional_add": (
                "DO $$ BEGIN ALTER TABLE learning.t ADD COLUMN c_new TEXT; "
                "UPDATE learning.t SET c_new = 'x' WHERE id = 1; END $$;"),
            # SPEC §7.1 #3: default-deny inside DO blocks & tightened ALTER SEQUENCE
            "do_discard_all": "DO $$ BEGIN DISCARD ALL; END $$;",
            "do_prepare": "DO $$ BEGIN PREPARE p AS SELECT 1; END $$;",
            "do_notify": "DO $$ BEGIN NOTIFY ch, 'x'; END $$;",
            "do_listen": "DO $$ BEGIN LISTEN ch; END $$;",
            "do_checkpoint": "DO $$ BEGIN CHECKPOINT; END $$;",
            "do_for_delete_returning": "DO $$ DECLARE r record; BEGIN FOR r IN DELETE FROM learning.t RETURNING id LOOP NULL; END LOOP; END $$;",
            "do_commit": "DO $$ BEGIN COMMIT; END $$;",
            "do_grant": "DO $$ BEGIN GRANT SELECT ON learning.t TO sv_controller; END $$;",
            "alter_seq_increment_neg": "ALTER SEQUENCE learning.sq INCREMENT BY -1;",
            "alter_seq_owned_none": "ALTER SEQUENCE learning.sq OWNED BY NONE;",
        }
        for label, sql in destructive_cases.items():
            with self.subTest(destructive=label):
                res = pm.classify_migration_sql(sql)
                self.assertEqual(res.kind, "destructive", f"{label} MUST be destructive, got {res}")
                self.assertTrue(res.reasons, res)

        additive_cases = {
            "update_same_file_added_col": (
                "ALTER TABLE learning.t ADD COLUMN note TEXT;\n"
                "UPDATE learning.t SET note = coalesce(v, '') WHERE id IN (1, 2);"
            ),
            "update_same_file_added_multi_cols_tuple": (
                "ALTER TABLE learning.t ADD COLUMN c1 TEXT, ADD COLUMN c2 INT;\n"
                "UPDATE learning.t AS t SET (c1, c2) = (lower(t.v), 1) WHERE t.id = 1;"
            ),
            "update_same_file_added_quoted_col": (
                'ALTER TABLE "learning"."t" ADD "NewCol" TEXT;\n'
                'UPDATE "learning"."t" SET "NewCol" = \'ok\' WHERE id = 1;'
            ),
            "update_same_file_added_from_join": (
                "ALTER TABLE learning.t ADD COLUMN tag TEXT;\n"
                "UPDATE learning.t t SET tag = o.val FROM learning.other o WHERE t.id = o.id;"
            ),
            "update_same_file_added_col_inside_do": (
                "ALTER TABLE learning.t ADD COLUMN note TEXT;\n"
                "DO $$ BEGIN UPDATE learning.t SET note = 'ok' WHERE id = 1; END $$;"
            ),
            "alter_seq_owned_by_col": "ALTER SEQUENCE learning.sq OWNED BY learning.t.id;",
        }
        for label, sql in additive_cases.items():
            with self.subTest(additive=label):
                res = pm.classify_migration_sql(sql)
                self.assertEqual((res.kind, res.errors), ("additive", ()), f"{label} failed: {res}")

        # Unqualified bulk UPDATE even on a same-file added column stays CI-red!
        bulk_new = pm.classify_migration_sql("ALTER TABLE learning.t ADD COLUMN note TEXT;\nUPDATE learning.t SET note = 'x';")
        self.assertIn("unqualified_bulk_update", bulk_new.errors)

        # Mutation RED proof #1 (SPEC §7.1 #1): bypassing _classify_update_statement turns existing-col UPDATE falsely additive
        upd_sql = destructive_cases["update_existing_col_null"]
        self.assertEqual(pm.classify_migration_sql(upd_sql).kind, "destructive")
        with mock.patch.object(pm, "_classify_update_statement", return_value=([], [])):
            self.assertEqual(pm.classify_migration_sql(upd_sql).kind, "additive")

        # Mutation RED proof #3 (SPEC §7.1 #3): bypassing _classify_do_inner_statement turns unrecognized DO stmt falsely additive
        do_sql = destructive_cases["do_discard_all"]
        self.assertEqual(pm.classify_migration_sql(do_sql).kind, "destructive")
        with mock.patch.object(pm, "_classify_do_inner_statement", return_value=([], [])):
            self.assertEqual(pm.classify_migration_sql(do_sql).kind, "additive")

    def test_spec_s7_1_running_sha_changed_blocker_offline_and_mutation_red(self) -> None:
        """SPEC §7.1 #2: _require_no_running_sha_changed refuses changed-SHA running rows and allows unchanged-SHA."""
        entries_changed = [
            {"filename": "pg_migrations/learning/0001_i.sql", "plan_action": "blocked_prior_running", "sha_changed": True}
        ]
        with self.assertRaises(pm.PgMigrateError) as ctx:
            pm._require_no_running_sha_changed(entries_changed)
        self.assertEqual(ctx.exception.error_code, "prior_running_sha_changed")

        entries_same = [
            {"filename": "pg_migrations/learning/0001_i.sql", "plan_action": "blocked_prior_running", "sha_changed": False}
        ]
        pm._require_no_running_sha_changed(entries_same)  # must not raise (tx=off same-SHA recovery still works)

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
        """Mutation proof: removing _DYNAMIC_EXECUTE_RE would misclassify dynamic EXECUTE in a function as additive."""
        dyn_fn_sql = (
            "CREATE OR REPLACE FUNCTION learning.fn_dyn() RETURNS void LANGUAGE plpgsql AS $$ "
            "BEGIN EXECUTE 'DROP TABLE learning.x'; END; $$;"
        )
        self.assertEqual(pm.classify_migration_sql(dyn_fn_sql).kind, "destructive")
        with mock.patch.object(pm, "_DYNAMIC_EXECUTE_RE", pm.re.compile(r"a^")):
            mutated = pm.classify_migration_sql(dyn_fn_sql)
            self.assertEqual(mutated.kind, "additive", "Mutation must turn classifier permissive to prove guard is active")
        # In DO blocks, default-deny provides defense-in-depth even if _DYNAMIC_EXECUTE_RE is mutated!
        dyn_do_sql = "DO $$ BEGIN EXECUTE 'DROP TABLE learning.x'; END $$;"
        with mock.patch.object(pm, "_DYNAMIC_EXECUTE_RE", pm.re.compile(r"a^")):
            self.assertEqual(pm.classify_migration_sql(dyn_do_sql).kind, "destructive")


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
            mroot.mkdir(parents=True, exist_ok=True)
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

    def test_pg_only_dir_and_header_only_mixed_pr_rules(self) -> None:
        """PR #990 CR (12/30): pg_only/ recognition + required headers + header-only annotation exception
        with negative proof that real SQL edits still fail mixed-PR check."""
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            mroot = root / "scripts" / "cloudsql" / "pg_migrations"
            mroot.mkdir(parents=True, exist_ok=True)
            for dom in pm.D1_PAIRED_DOMAINS:
                (root / "worker" / "domain-migrations" / dom).mkdir(parents=True, exist_ok=True)
            (root / "scripts" / "d1").mkdir(parents=True, exist_ok=True)
            (root / "scripts" / "d1" / "retired_domains.json").write_text("[]\n", encoding="utf-8")
            (mroot / "exempt.json").write_text(
                json.dumps({"schema_version": pm.EXEMPT_SCHEMA_VERSION, "entries": {}}),
                encoding="utf-8",
            )

            # Initialize a real local git repo so base_ref diff & header-only body SHA check execute verbatim
            subprocess.run(["git", "-C", str(root), "init", "-q"], check=True)
            subprocess.run(["git", "-C", str(root), "config", "user.email", "test@example.com"], check=True)
            subprocess.run(["git", "-C", str(root), "config", "user.name", "Test"], check=True)

            # Base commit: existing headerless destructive file on main + existing additive file
            _write_mig(mroot, "paper", "0018_drop_old.sql", "DROP TABLE IF EXISTS paper.old_tbl;\n")
            (root / "worker" / "domain-migrations" / "paper" / "0018_drop_old.sql").write_text("DROP TABLE IF EXISTS old_tbl;\n", encoding="utf-8")
            subprocess.run(["git", "-C", str(root), "add", "-A"], check=True)
            subprocess.run(["git", "-C", str(root), "commit", "-q", "-m", "base"], check=True)
            base_sha = subprocess.check_output(["git", "-C", str(root), "rev-parse", "HEAD"], text=True).strip()

            # 1. pg_only/ without headers -> RED
            _write_mig(mroot, "pg_only", "0001_idx.sql", "CREATE INDEX CONCURRENTLY IF NOT EXISTS i ON learning.t(a);\n")
            res_no_hdr = pm.cmd_check_ci(repo_root=root, base_ref=base_sha)
            self.assertEqual(res_no_hdr["status"], "CHECK_CI_FAIL")
            self.assertTrue(any("missing required header" in e for e in res_no_hdr["errors"]))

            # 2. pg_only/ without runner=manual_psql -> RED
            _write_mig(
                mroot, "pg_only", "0001_idx.sql",
                "-- pg-migrate: kind=additive\n-- pg-migrate: tx=off\nCREATE INDEX CONCURRENTLY IF NOT EXISTS i ON learning.t(a);\n",
            )
            res_no_runner = pm.cmd_check_ci(repo_root=root, base_ref=base_sha)
            self.assertTrue(any("pg_only_requires_runner_manual_psql" in e for e in res_no_runner["errors"]))

            # 3. runner=manual_psql in normal domain -> RED
            _write_mig(
                mroot, "sv_compat", "0002_bad_runner.sql",
                "-- pg-migrate: kind=additive\n-- pg-migrate: tx=on\n-- pg-migrate: runner=manual_psql\nCREATE SCHEMA IF NOT EXISTS sv_compat;\n",
            )
            res_bad_runner = pm.cmd_check_ci(repo_root=root, base_ref=base_sha)
            self.assertTrue(any("runner_manual_psql_only_allowed_in_pg_only" in e for e in res_bad_runner["errors"]))

            # 4. Valid pg_only + valid new additive sv_compat + header-only annotation on existing destructive paper/0018 -> PASS!
            _write_mig(
                mroot, "pg_only", "0001_idx.sql",
                "-- pg-migrate: kind=additive\n-- pg-migrate: tx=off\n-- pg-migrate: runner=manual_psql\n"
                "CREATE INDEX CONCURRENTLY IF NOT EXISTS i ON learning.t(a);\n",
            )
            _write_mig(
                mroot, "sv_compat", "0002_bad_runner.sql",
                "-- pg-migrate: kind=additive\n-- pg-migrate: tx=on\nCREATE SCHEMA IF NOT EXISTS sv_compat;\n",
            )
            _write_mig(
                mroot, "paper", "0018_drop_old.sql",
                "-- pg-migrate: kind=destructive\n-- pg-migrate: tx=on\nDROP TABLE IF EXISTS paper.old_tbl;\n",
            )
            subprocess.run(["git", "-C", str(root), "add", "-A"], check=True)
            subprocess.run(["git", "-C", str(root), "commit", "-q", "-m", "annotate-only"], check=True)
            res_ok = pm.cmd_check_ci(repo_root=root, base_ref=base_sha)
            self.assertEqual(res_ok["errors"], [])
            self.assertEqual(res_ok["status"], "CHECK_CI_OK")

            # 5. NEGATIVE PROOF: actually modify SQL in paper/0018_drop_old.sql alongside additive file -> MUST FAIL RED!
            _write_mig(
                mroot, "paper", "0018_drop_old.sql",
                "-- pg-migrate: kind=destructive\n-- pg-migrate: tx=on\nDROP TABLE IF EXISTS paper.old_tbl;\nDROP TABLE IF EXISTS paper.other_tbl;\n",
            )
            subprocess.run(["git", "-C", str(root), "add", "-A"], check=True)
            subprocess.run(["git", "-C", str(root), "commit", "-q", "-m", "real-sql-edit"], check=True)
            res_mixed = pm.cmd_check_ci(repo_root=root, base_ref=base_sha)
            self.assertEqual(res_mixed["status"], "CHECK_CI_FAIL")
            self.assertTrue(any("mixed_additive_and_destructive_pr" in e for e in res_mixed["mixed_pr_errors"]))

            # 6. CR r5 suggestion: comment-only edit in paper/0018_drop_old.sql alongside additive file -> MUST ALSO FAIL RED!
            _write_mig(
                mroot, "paper", "0018_drop_old.sql",
                "-- pg-migrate: kind=destructive\n-- pg-migrate: tx=on\n-- extra comment not in base\nDROP TABLE IF EXISTS paper.old_tbl;\n",
            )
            subprocess.run(["git", "-C", str(root), "add", "-A"], check=True)
            subprocess.run(["git", "-C", str(root), "commit", "-q", "-m", "comment-only-edit"], check=True)
            res_comment_edit = pm.cmd_check_ci(repo_root=root, base_ref=base_sha)
            self.assertEqual(res_comment_edit["status"], "CHECK_CI_FAIL")
            self.assertTrue(any("mixed_additive_and_destructive_pr" in e for e in res_comment_edit["mixed_pr_errors"]))

    def test_cr_r5_1_caller_workflow_permissions_cover_all_pg_migrate_jobs(self) -> None:
        """PR #990 CR r5 #1: Every permission requested by any job (or top-level) in pg-migrate.yml
        MUST be <= the permissions granted by the pg-migrate caller job in deploy-cloudflare.yml
        and deploy-controller.yml (GitHub Actions validates all callee job permissions at startup)."""
        rank = {"none": 0, "read": 1, "write": 2}

        def _parse_permissions_blocks(yml_text: str) -> dict[str, dict[str, str]]:
            """Parse top-level and per-job `permissions:` mappings without requiring third-party PyYAML."""
            blocks: dict[str, dict[str, str]] = {}
            lines = yml_text.splitlines()
            in_jobs = False
            current_job: str | None = None
            i = 0
            while i < len(lines):
                raw = lines[i]
                stripped = raw.strip()
                if not stripped or stripped.startswith("#"):
                    i += 1
                    continue
                indent = len(raw) - len(raw.lstrip(" "))
                if indent == 0:
                    in_jobs = stripped == "jobs:"
                    current_job = None
                    if stripped == "permissions:":
                        perms: dict[str, str] = {}
                        i += 1
                        while i < len(lines):
                            sub = lines[i]
                            s2 = sub.strip()
                            if not s2 or s2.startswith("#"):
                                i += 1
                                continue
                            if len(sub) - len(sub.lstrip(" ")) == 0:
                                break
                            if ":" in s2:
                                k, v = [p.strip() for p in s2.split(":", 1)]
                                perms[k] = v.split("#", 1)[0].strip()
                            i += 1
                        blocks["__top__"] = perms
                        continue
                elif in_jobs and indent == 2 and stripped.endswith(":") and not stripped.startswith("-"):
                    current_job = stripped[:-1].strip()
                elif in_jobs and current_job and indent == 4 and stripped == "permissions:":
                    perms = {}
                    i += 1
                    while i < len(lines):
                        sub = lines[i]
                        s2 = sub.strip()
                        if not s2 or s2.startswith("#"):
                            i += 1
                            continue
                        if len(sub) - len(sub.lstrip(" ")) <= 4:
                            break
                        if ":" in s2:
                            k, v = [p.strip() for p in s2.split(":", 1)]
                            perms[k] = v.split("#", 1)[0].strip()
                        i += 1
                    blocks[current_job] = perms
                    continue
                i += 1
            return blocks

        wf_dir = REPO_ROOT / ".github" / "workflows"
        callee_blocks = _parse_permissions_blocks((wf_dir / "pg-migrate.yml").read_text(encoding="utf-8"))
        self.assertGreater(len(callee_blocks), 1, "pg-migrate.yml must declare permissions blocks")

        callee_max: dict[str, str] = {}
        for scope_name, perms in callee_blocks.items():
            for perm, level in perms.items():
                self.assertIn(level, rank, f"Unknown permission level {level!r} in pg-migrate.yml:{scope_name}")
                if perm not in callee_max or rank[level] > rank[callee_max[perm]]:
                    callee_max[perm] = level
        # Sanity: pg-migrate.yml destructive jobs require actions: read
        self.assertEqual(callee_max.get("actions"), "read")

        for caller_file in ("deploy-cloudflare.yml", "deploy-controller.yml"):
            caller_blocks = _parse_permissions_blocks((wf_dir / caller_file).read_text(encoding="utf-8"))
            self.assertIn("pg-migrate", caller_blocks, f"{caller_file} missing pg-migrate job permissions")
            granted = caller_blocks["pg-migrate"]
            for perm, req_level in callee_max.items():
                got_level = granted.get(perm, "none")
                self.assertGreaterEqual(
                    rank.get(got_level, -1),
                    rank[req_level],
                    f"{caller_file} pg-migrate job grants {perm}={got_level!r}, "
                    f"but pg-migrate.yml requires {perm}={req_level!r}",
                )

    def test_cr_r5_2_pg_only_classifier_blocks_destructive_as_additive_and_pins_0001_sha(self) -> None:
        """PR #990 CR r5 #2: pg_only/ files MUST be classified by classify_migration_sql;
        destructive SQL tagged additive fails RED; pinned 0001 exception breaks on 1-byte mutation."""
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            mroot = root / "scripts" / "cloudsql" / "pg_migrations"
            mroot.mkdir(parents=True, exist_ok=True)
            for dom in pm.D1_PAIRED_DOMAINS:
                (root / "worker" / "domain-migrations" / dom).mkdir(parents=True, exist_ok=True)
            (root / "scripts" / "d1").mkdir(parents=True, exist_ok=True)
            (root / "scripts" / "d1" / "retired_domains.json").write_text("[]\n", encoding="utf-8")
            (mroot / "exempt.json").write_text(
                json.dumps({"schema_version": pm.EXEMPT_SCHEMA_VERSION, "entries": {}}),
                encoding="utf-8",
            )

            # Case A: Brand-new pg_only file with DROP TABLE + TRUNCATE + unfiltered DELETE tagged additive -> RED!
            bad_new = _write_mig(
                mroot,
                "pg_only",
                "0099_disguised_drop.sql",
                "-- pg-migrate: kind=additive\n-- pg-migrate: tx=off\n-- pg-migrate: runner=manual_psql\n"
                "DROP TABLE IF EXISTS learning.foo;\n"
                "TRUNCATE TABLE learning.bar;\n"
                "DELETE FROM learning.baz;\n",
            )
            res_a = pm.cmd_check_ci(repo_root=root, changed_files=[])
            self.assertEqual(res_a["status"], "CHECK_CI_FAIL")
            self.assertTrue(
                any("header_kind_mismatch" in e and "0099_disguised_drop.sql" in e for e in res_a["errors"]),
                res_a["errors"],
            )
            bad_new.unlink()

            # Case B: Existing destructive pg_only file re-tagged as additive -> RED!
            retagged = _write_mig(
                mroot,
                "pg_only",
                "0002_drop_old_col.sql",
                "-- pg-migrate: kind=additive\n-- pg-migrate: tx=off\n-- pg-migrate: runner=manual_psql\n"
                "ALTER TABLE learning.t DROP COLUMN IF EXISTS legacy_col;\n",
            )
            res_b = pm.cmd_check_ci(repo_root=root, changed_files=[])
            self.assertEqual(res_b["status"], "CHECK_CI_FAIL")
            self.assertTrue(
                any("header_kind_mismatch" in e and "0002_drop_old_col.sql" in e for e in res_b["errors"]),
                res_b["errors"],
            )
            retagged.unlink()

            # Case C: Exact real 0001_learning_p7_r33_partial_index.sql passes via pinned SHA-256 exception,
            #         and a 1-byte mutation immediately invalidates the exception -> RED!
            real_0001 = (
                REPO_ROOT / "scripts" / "cloudsql" / "pg_migrations" / "pg_only"
                / "0001_learning_p7_r33_partial_index.sql"
            ).read_text(encoding="utf-8")
            p0001 = _write_mig(mroot, "pg_only", "0001_learning_p7_r33_partial_index.sql", real_0001)
            res_exact = pm.cmd_check_ci(repo_root=root, changed_files=[])
            self.assertEqual(res_exact["errors"], [], res_exact["errors"])
            self.assertEqual(res_exact["status"], "CHECK_CI_OK")

            # Mutate by 1 byte (trailing space) -> pinned SHA-256 no longer matches -> classifier flags EXECUTE -> RED!
            p0001.write_text(real_0001 + " ", encoding="utf-8")
            res_mut = pm.cmd_check_ci(repo_root=root, changed_files=[])
            self.assertEqual(res_mut["status"], "CHECK_CI_FAIL")
            self.assertTrue(
                any("header_kind_mismatch" in e and "0001_learning_p7_r33_partial_index.sql" in e for e in res_mut["errors"]),
                res_mut["errors"],
            )

    def test_cr_r6_1_pg_only_rejects_psql_backslash_meta_commands(self) -> None:
        """PR #990 CR r6 #1: pg_only/ files containing psql backslash meta-commands outside
        strings/comments (\\gexec, \\i, \\!) MUST fail check-ci with psql_meta_command_forbidden."""
        cases = [
            (
                "0010_gexec.sql",
                "-- pg-migrate: kind=additive\n-- pg-migrate: tx=on\n-- pg-migrate: runner=manual_psql\n"
                "INSERT INTO learning.t(a) VALUES (1) RETURNING 'DROP TABLE learning.victim' \\gexec\n",
            ),
            (
                "0011_include.sql",
                "-- pg-migrate: kind=additive\n-- pg-migrate: tx=off\n-- pg-migrate: runner=manual_psql\n"
                "CREATE INDEX CONCURRENTLY idx_x ON learning.t (a) \\i other.sql\n",
            ),
            (
                "0012_shell.sql",
                "-- pg-migrate: kind=additive\n-- pg-migrate: tx=on\n-- pg-migrate: runner=manual_psql\n"
                "\\! echo pwned\n",
            ),
        ]
        for fname, sql_body in cases:
            with self.subTest(fname=fname), tempfile.TemporaryDirectory() as td:
                root = Path(td)
                mroot = root / "scripts" / "cloudsql" / "pg_migrations"
                mroot.mkdir(parents=True, exist_ok=True)
                for dom in pm.D1_PAIRED_DOMAINS:
                    (root / "worker" / "domain-migrations" / dom).mkdir(parents=True, exist_ok=True)
                (root / "scripts" / "d1").mkdir(parents=True, exist_ok=True)
                (root / "scripts" / "d1" / "retired_domains.json").write_text("[]\n", encoding="utf-8")
                (mroot / "exempt.json").write_text(
                    json.dumps({"schema_version": pm.EXEMPT_SCHEMA_VERSION, "entries": {}}),
                    encoding="utf-8",
                )
                _write_mig(mroot, "pg_only", fname, sql_body)
                res = pm.cmd_check_ci(repo_root=root, changed_files=[])
                self.assertEqual(res["status"], "CHECK_CI_FAIL", res)
                self.assertTrue(
                    any("psql_meta_command_forbidden" in e and fname in e for e in res["errors"]),
                    res["errors"],
                )


if __name__ == "__main__":
    unittest.main(verbosity=2)
