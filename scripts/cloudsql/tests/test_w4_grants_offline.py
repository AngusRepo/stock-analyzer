#!/usr/bin/env python3
"""Offline unit, ratchet, and mutation RED tests for Card #990 (W4).

Verifies without needing a live PG server:
  1. `build_w4_grants.py --check` passes with 0 drift against `all_sql_inventory.json`.
  2. Policy validator catches forbidden mutations (RED tests):
     - Whole-schema `GRANT INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA ...`
     - Whole-schema `GRANT USAGE ON ALL SEQUENCES IN SCHEMA ...`
     - `ALTER DEFAULT PRIVILEGES ... GRANT INSERT ON TABLES ...`
     - `sv_readonly` write grant
     - `sv_gateway` grant on `paper.*` or `learning.*` or `DELETE` on `execution.*`
     - Runtime `TRUNCATE` / `CREATE` grant
     - Secret / GCP project ID / SA email / password literal leakage
  3. Connection budget `< 70%` ceiling passes for `db-custom-2-8192` (105/200 = 52.50%)
     and FAILS RED when mutated to `>= 70%` (e.g., 140/200 = 70.0% or 141/200 = 70.5%)
     or when effective usable pool ratio reaches `>= 70%` (e.g., 130/185 = 70.27%).
  4. Division of responsibility: Card #990 does NOT create `sv_owner` / CD logins
     (Card #74) while reserving Card #74's 4 CD connections in the unified budget.
  5. Execution Gateway audit proves 0 `paper` tables accessed in `Dockerfile.execution-gateway`.
"""
from __future__ import annotations

import copy
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest import mock

CLOUDSQL_DIR = Path(__file__).resolve().parents[1]
REPO_ROOT = CLOUDSQL_DIR.parents[1]
if str(CLOUDSQL_DIR) not in sys.path:
    sys.path.insert(0, str(CLOUDSQL_DIR))

import apply_formal_sql as afs  # noqa: E402
import build_w4_grants as bwg  # noqa: E402


class TestW4GrantsOfflineRatchet(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.roles_sql = bwg.OUT_ROLES_SQL_PATH.read_text(encoding="utf-8")
        cls.grants_sql = bwg.OUT_GRANTS_SQL_PATH.read_text(encoding="utf-8")
        cls.login_template_sql = bwg.OUT_LOGIN_TEMPLATE_SQL_PATH.read_text(encoding="utf-8")
        cls.stage1_grants_sql = (CLOUDSQL_DIR / "grants_stage1.sql").read_text(encoding="utf-8")
        cls.matrix = json.loads(bwg.OUT_MATRIX_PATH.read_text(encoding="utf-8"))
        cls.budget = json.loads(bwg.OUT_BUDGET_JSON_PATH.read_text(encoding="utf-8"))

    def test_01_check_mode_zero_drift(self) -> None:
        diffs = bwg.check_artifacts(repo_root=REPO_ROOT, inventory_path=bwg.INVENTORY_PATH)
        self.assertEqual(diffs, [], f"W4 artifacts drifted from inventory: {diffs}")
        self.assertEqual(bwg.main(["--check"]), 0)

    def test_02_static_policy_and_hygiene_pass(self) -> None:
        errs = bwg.validate_sql_policy(
            self.grants_sql, self.roles_sql, login_template_sql=self.login_template_sql
        )
        self.assertEqual(errs, [], f"Unexpected policy/hygiene violations: {errs}")

    def test_03_connection_budget_strictly_below_70_percent(self) -> None:
        errs = bwg.validate_connection_budget(self.budget, roles_sql=self.roles_sql)
        self.assertEqual(errs, [], f"Connection budget errors: {errs}")
        tot = self.budget["totals"]
        self.assertEqual(self.budget["instance"]["tier"], "db-custom-2-8192")
        self.assertEqual(self.budget["instance"]["db_max_connections"], 200)
        self.assertLess(tot["ratio_of_db_max_connections"], 0.70)
        self.assertLess(tot["ratio_of_effective_usable_connections"], 0.70)
        self.assertTrue(tot["passes_70pct_ceiling"])
        # Card #74 CD connections reserved (2 + 2 = 4)
        self.assertEqual(tot["card_74_cd_reserved_connections"], 4)
        # All 10 Cloud Run Jobs documented under sv_controller
        self.assertEqual(len(self.budget["cloud_run_jobs"]), 10)

    def test_04_card_74_division_of_responsibility(self) -> None:
        # Card #990 MUST NOT create sv_owner or CD logins (owned by Card #74 §4)
        self.assertNotIn("CREATE ROLE sv_owner", self.roles_sql)
        self.assertNotIn("CREATE ROLE sv_cd_migrate", self.roles_sql)
        self.assertNotIn("CREATE ROLE sv_cd_check", self.roles_sql)
        # Card #990 manages all 6 runtime roles
        self.assertEqual(
            sorted(self.matrix["roles"].keys()),
            sorted(["sv_trade", "sv_worker_bg", "sv_controller", "sv_readonly", "sv_gateway", "sv_m1c_ops"]),
        )

    def test_05_readonly_and_gateway_matrix_invariants(self) -> None:
        ro = self.matrix["roles"]["sv_readonly"]
        self.assertEqual(ro["summary"]["write_tables"], 0)
        self.assertEqual(ro["summary"]["identity_sequences"], 0)
        self.assertEqual(ro["default_transaction_read_only"], "on")
        for schema, tbls in ro["schemas"].items():
            for tbl, meta in tbls.items():
                self.assertEqual(meta["privileges"], ["SELECT"], f"sv_readonly write leak on {schema}.{tbl}")

        gw = self.matrix["roles"]["sv_gateway"]
        self.assertEqual(gw["allowed_schemas"], ["execution"])
        self.assertEqual(
            set(gw["denied_schemas"]),
            {"learning", "market", "ops", "core", "paper", "research", "sv_mirror"},
        )
        self.assertEqual(
            set(gw["schemas"]["execution"].keys()),
            {"broker_execution_intents", "broker_execution_legs", "broker_execution_events"},
        )
        for tbl, meta in gw["schemas"]["execution"].items():
            self.assertEqual(meta["privileges"], ["SELECT", "INSERT", "UPDATE"], f"sv_gateway unexpected privs on {tbl}")
        self.assertEqual(self.matrix["execution_gateway_audit"]["paper_tables_accessed"], [])

    def test_06_mutation_red_whole_schema_write_grant_rejected(self) -> None:
        mutated = self.grants_sql + "\nGRANT INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA learning TO sv_trade;\n"
        errs = bwg.validate_sql_policy(mutated, self.roles_sql)
        self.assertTrue(
            any("ON ALL TABLES IN SCHEMA" in e for e in errs),
            f"Mutation RED failed: expected whole-schema write grant rejection, got {errs}",
        )

    def test_07_mutation_red_whole_schema_sequence_grant_rejected(self) -> None:
        mutated = self.grants_sql + "\nGRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA paper TO sv_trade;\n"
        errs = bwg.validate_sql_policy(mutated, self.roles_sql)
        self.assertTrue(
            any("ON ALL SEQUENCES IN SCHEMA" in e for e in errs),
            f"Mutation RED failed: expected whole-schema sequence grant rejection, got {errs}",
        )

    def test_08_mutation_red_default_privileges_write_rejected(self) -> None:
        mutated = (
            self.grants_sql
            + "\nALTER DEFAULT PRIVILEGES FOR ROLE postgres IN SCHEMA learning GRANT INSERT ON TABLES TO sv_controller;\n"
        )
        errs = bwg.validate_sql_policy(mutated, self.roles_sql)
        self.assertTrue(
            any("ALTER DEFAULT PRIVILEGES" in e for e in errs),
            f"Mutation RED failed: expected default privileges write rejection, got {errs}",
        )

    def test_09_mutation_red_sv_readonly_write_rejected(self) -> None:
        mutated = self.grants_sql + "\n  GRANT INSERT ON TABLE ops.system_logs TO sv_readonly;\n"
        errs = bwg.validate_sql_policy(mutated, self.roles_sql)
        self.assertTrue(
            any("sv_readonly write grant" in e for e in errs),
            f"Mutation RED failed: expected sv_readonly write rejection, got {errs}",
        )

    def test_10_mutation_red_sv_gateway_paper_and_delete_rejected(self) -> None:
        mutated_paper = self.grants_sql + "\n  GRANT SELECT ON TABLE paper.paper_orders TO sv_gateway;\n"
        errs_p = bwg.validate_sql_policy(mutated_paper, self.roles_sql)
        self.assertTrue(any("sv_gateway forbidden grant" in e for e in errs_p), errs_p)

        mutated_del = self.grants_sql + "\n  GRANT DELETE ON TABLE execution.broker_execution_intents TO sv_gateway;\n"
        errs_d = bwg.validate_sql_policy(mutated_del, self.roles_sql)
        self.assertTrue(any("sv_gateway forbidden grant" in e for e in errs_d), errs_d)

    def test_11_mutation_red_connection_budget_exceeding_70pct_rejected(self) -> None:
        # Exceed nominal 70% ceiling (140/200 = 70.0% -> must fail strict < 70%)
        mutated_nominal = copy.deepcopy(self.budget)
        mutated_nominal["roles"][0]["connection_limit"] += 35  # 105 + 35 = 140 == 70.0%
        mutated_nominal["totals"]["total_budgeted_connections"] = 140
        errs = bwg.validate_connection_budget(mutated_nominal)
        self.assertTrue(
            any("BUDGET_CEILING_EXCEEDED" in e for e in errs),
            f"Mutation RED failed: expected >=70% nominal ceiling rejection, got {errs}",
        )

        # Exceed effective usable 70% ceiling (130/185 = 70.27% -> must fail even if < 140/200)
        mutated_eff = copy.deepcopy(self.budget)
        mutated_eff["roles"][0]["connection_limit"] += 25  # 105 + 25 = 130 (65% of 200, 70.27% of 185)
        mutated_eff["totals"]["total_budgeted_connections"] = 130
        errs_eff = bwg.validate_connection_budget(mutated_eff)
        self.assertTrue(
            any("BUDGET_EFFECTIVE_CEILING_EXCEEDED" in e for e in errs_eff),
            f"Mutation RED failed: expected >=70% effective ceiling rejection, got {errs_eff}",
        )

    def test_12_mutation_red_secret_or_sa_email_leak_rejected(self) -> None:
        mutated = self.roles_sql + "\n-- leaked@example-proj.iam.gserviceaccount.com\n"
        errs = bwg.validate_sql_policy(self.grants_sql, mutated)
        self.assertTrue(any("sa_email_literal" in e for e in errs), errs)

        mutated_pw = self.roles_sql + "\nALTER ROLE sv_trade WITH PASSWORD 'supersecret';\n"
        errs_pw = bwg.validate_sql_policy(self.grants_sql, mutated_pw)
        self.assertTrue(any("password_literal" in e for e in errs_pw), errs_pw)

    def test_13_upsert_requires_update_and_source_tables_stay_read_only(self) -> None:
        self.assertEqual(
            bwg._write_privs_by_target("INSERT INTO a (x) SELECT x FROM b ON CONFLICT(x) DO UPDATE SET x = excluded.x"),
            {"a": {"INSERT", "UPDATE"}},
        )
        self.assertEqual(bwg._write_privs_by_target("INSERT INTO a (x) VALUES (?) ON CONFLICT DO NOTHING"), {"a": {"INSERT"}})
        self.assertEqual(bwg._write_privs_by_target("INSERT OR REPLACE INTO a (x) VALUES (?)"), {"a": {"INSERT", "UPDATE"}})
        self.assertEqual(bwg._write_privs_by_target("REPLACE INTO a (x) VALUES (?)"), {"a": {"INSERT", "UPDATE"}})
        self.assertEqual(bwg._write_privs_by_target("DELETE FROM a WHERE x IN (SELECT x FROM b)"), {"a": {"DELETE"}})
        for role, table in (
            ("sv_trade", "paper.paper_daily_snapshots"),
            ("sv_trade", "paper.paper_intraday_nav_risk_v1"),
            ("sv_trade", "ops.canonical_run_heads"),
            ("sv_controller", "paper.premarket_serving_predictions_v1"),
        ):
            schema, name = table.split(".")
            self.assertIn("UPDATE", self.matrix["roles"][role]["schemas"][schema][name]["privileges"], f"{role} {table}")

    def test_14_pg_row_locks_lock_table_and_cte_writes(self) -> None:
        self.assertEqual(
            bwg.pg_native_privs("SELECT x FROM learning.a WHERE id IN (SELECT id FROM learning.b) FOR SHARE"),
            {("learning", "a"): {"SELECT", "UPDATE"}, ("learning", "b"): {"SELECT"}},
        )
        self.assertEqual(
            bwg.pg_native_privs("LOCK TABLE ops.a IN SHARE ROW EXCLUSIVE MODE"), {("ops", "a"): {"SELECT", "UPDATE"}}
        )
        self.assertEqual(
            bwg.pg_native_privs("WITH d AS (DELETE FROM paper.a WHERE id = $1 RETURNING id) INSERT INTO ops.b SELECT id FROM d"),
            {("paper", "a"): {"SELECT", "DELETE"}, ("ops", "b"): {"SELECT", "INSERT"}},
        )

    def test_15_trigger_side_effects_are_granted_to_the_writer(self) -> None:
        effects = bwg.load_trigger_side_effects(repo_root=REPO_ROOT)
        self.assertIn(("learning", "model_champion_pointers"), effects)
        for role in bwg.MANAGED_ROLE_NAMES:
            schemas = self.matrix["roles"][role]["schemas"]
            for (schema, table), entries in effects.items():
                held = set(schemas.get(schema, {}).get(table, {}).get("privileges", []))
                for event, needs in entries:
                    if event not in held:
                        continue
                    for (n_schema, n_table), need in needs.items():
                        have = set(schemas.get(n_schema, {}).get(n_table, {}).get("privileges", []))
                        self.assertLessEqual(need, have, f"{role} {event} {schema}.{table} -> {n_schema}.{n_table}")

    def test_16_learning_mirror_can_replay_every_learning_table(self) -> None:
        learning = self.matrix["roles"]["sv_controller"]["schemas"]["learning"]
        self.assertEqual(len(learning), self.matrix["schema_object_counts"]["learning"]["tables"]
                         + sum(1 for m in learning.values() if m["object_type"] == "view"))
        for table, meta in learning.items():
            if meta["object_type"] == "table":
                self.assertEqual(meta["privileges"], list(bwg.PRIV_ORDER), table)

    def test_17_monitoring_dynamic_tables_are_readable(self) -> None:
        market = self.matrix["roles"]["sv_readonly"]["schemas"]["market"]
        for table in ("canonical_chip_daily", "canonical_revenue_monthly", "concept_buzz", "theme_signals",
                      "canonical_market_index_daily", "canonical_futures_daily", "canonical_market_summary_daily",
                      "canonical_institutional_amount_daily"):
            self.assertEqual(market[table]["privileges"], ["SELECT"], table)

    def test_18_roles_rerun_never_resets_login(self) -> None:
        for line in self.roles_sql.splitlines():
            if line.startswith("ALTER ROLE"):
                self.assertNotIn("LOGIN", line)

    def test_19_controller_limit_covers_all_instances_and_jobs(self) -> None:
        self.assertGreaterEqual(bwg.SV_CONTROLLER_WORST_CASE_CONNECTIONS, 36)
        mutated = copy.deepcopy(self.budget)
        entry = next(r for r in mutated["roles"] if r["role"] == "sv_controller")
        mutated["totals"]["total_budgeted_connections"] -= entry["connection_limit"] - 20
        entry["connection_limit"] = 20
        self.assertTrue(any("BUDGET_CONTROLLER_PEAK" in e for e in bwg.validate_connection_budget(mutated)))

    def test_20_public_revoke_no_grant_option_and_timeouts_are_pinned(self) -> None:
        self.assertNotIn("WITH GRANT OPTION", self.grants_sql.upper())
        for needle in (
            "REVOKE ALL ON ALL TABLES IN SCHEMA %I FROM PUBLIC",
            "REVOKE ALL ON ALL SEQUENCES IN SCHEMA %I FROM PUBLIC",
            "REVOKE ALL ON SEQUENCES FROM %I",
            "REVOKE ALL ON TABLES FROM %I",
            "SECURITY VIOLATION (W4): sv_gateway",
            "SECURITY VIOLATION (W4): dormant sv_worker_bg",
            "sv_owner",
            "pg_default_acl",
        ):
            self.assertIn(needle, self.grants_sql)
        for role in bwg.MANAGED_ROLE_NAMES:
            for guc in ("statement_timeout", "lock_timeout", "idle_in_transaction_session_timeout"):
                self.assertRegex(self.roles_sql, rf"ALTER ROLE {role} SET {guc} = '[1-9][0-9]*(ms|s|min)'")

    def test_21_sv_worker_bg_dormant_merged_into_sv_trade(self) -> None:
        # SPEC §5.1 #1: single Worker Hyperdrive binding -> sv_trade holds union; sv_worker_bg is dormant (0 grants, cap=0)
        bg = self.matrix["roles"]["sv_worker_bg"]
        self.assertEqual(bg["status"], "dormant")
        self.assertEqual(bg["connection_limit"], 0)
        self.assertEqual(bg["summary"]["total_objects"], 0)
        self.assertEqual(bg["summary"]["identity_sequences"], 0)
        self.assertFalse(bg["sv_compat_execute"])
        self.assertEqual(bg["allowed_schemas"], [])

        trade = self.matrix["roles"]["sv_trade"]
        self.assertEqual(trade["connection_limit"], 40)
        # Background-origin tables are now in sv_trade (including PR #930's strategy_evidence_gap_dispositions_v1!)
        self.assertIn("SELECT", trade["schemas"]["learning"]["strategy_evidence_gap_dispositions_v1"]["privileges"])
        self.assertIn("UPDATE", trade["schemas"]["ops"]["canonical_run_heads"]["privileges"])
        self.assertIn("DELETE", trade["schemas"]["ops"]["scheduler_locks"]["privileges"])
        # Execution broker ledger writes remain strictly denied to sv_trade
        for tbl in ("broker_execution_intents", "broker_execution_legs", "broker_execution_events"):
            privs = trade["schemas"]["execution"].get(tbl, {}).get("privileges", [])
            self.assertEqual(set(privs) - {"SELECT"}, set(), f"sv_trade must not write execution.{tbl}: {privs}")

    def test_22_login_roles_template_and_budget_profiles(self) -> None:
        profiles = self.budget["login_role_profiles"]
        self.assertEqual(
            {p["profile"] for p in profiles},
            {"trade", "monitoring_readonly", "controller", "pipeline", "gateway", "m1c_ops"},
        )
        ctrl_sum = sum(p["connection_limit"] for p in profiles if p["group_role"] == "sv_controller")
        self.assertEqual(ctrl_sum, 40)
        ro_prof = next(p for p in profiles if p["group_role"] == "sv_readonly")
        self.assertEqual(ro_prof["default_transaction_read_only"], "on")
        self.assertIn("default_transaction_read_only = on", self.login_template_sql)

        # psql never substitutes :'var' inside $$...$$; the template must not rely on it
        broken = self.login_template_sql.replace("current_setting('sv_w4.login')", ":'trade_login'", 1)
        self.assertNotEqual(broken, self.login_template_sql)
        errs = bwg.validate_sql_policy(self.grants_sql, self.roles_sql, login_template_sql=broken)
        self.assertTrue(any("inside $$" in e for e in errs), errs)

        # Mutation RED: overflow controller + pipeline login caps > sv_controller cap (40)
        mutated = copy.deepcopy(self.budget)
        for p in mutated["login_role_profiles"]:
            if p["profile"] == "controller":
                p["connection_limit"] = 30  # 30 + 18 = 48 > 40
        errs = bwg.validate_connection_budget(mutated)
        self.assertTrue(any("BUDGET_LOGIN_OVERFLOW" in e for e in errs), errs)

    def test_23_apply_formal_sql_w4_allowlist_order_and_guards(self) -> None:
        # Allowlist includes W4 & Card #74 files
        for fname in ("roles_w4.sql", "roles_cd_74.sql", "grants_w4.sql"):
            self.assertTrue(afs.is_allowlisted_relpath(fname), fname)
            self.assertIn(fname, afs.REPEATABLE_FILES)

        # Canonical ordering always places roles_w4.sql < roles_cd_74.sql < grants_w4.sql
        ordered = sorted(["grants_w4.sql", "roles_cd_74.sql", "roles_w4.sql"], key=afs._canonical_sort_key)
        self.assertEqual(ordered, ["roles_w4.sql", "roles_cd_74.sql", "grants_w4.sql"])

        # Plan --stage w4 succeeds with 0 DB calls
        plan = afs.cmd_plan(repo_root=REPO_ROOT, stage="w4")
        self.assertEqual(plan["status"], "PLAN_OK")
        self.assertEqual(plan["stage"], "w4")
        self.assertEqual([f["filename"] for f in plan["files"]], ["roles_w4.sql", "grants_w4.sql"])
        self.assertEqual(plan["post_sql_step"], "configure-w4-logins")

        # Mixing Stage 1 and W4 files in one batch is REFUSED
        with self.assertRaises(afs.ApplySqlError):
            afs.resolve_target_files(repo_root=REPO_ROOT, explicit_files=["grants_stage1.sql", "grants_w4.sql"])
        with self.assertRaises(afs.ApplySqlError):
            afs.resolve_target_files(repo_root=REPO_ROOT, explicit_files=["roles.sql", "roles_w4.sql"])

        # grants_stage1.sql itself contains fail-closed W4 guard
        self.assertIn("REFUSED (W4 guard)", self.stage1_grants_sql)
        self.assertIn("grants_w4.sql", self.stage1_grants_sql)
        self.assertIn("sv_gateway", self.stage1_grants_sql)

    def test_25_runtime_composed_conflict_action_needs_update(self) -> None:
        # finlab_canonical_materializer.py builds `ON CONFLICT(...) {conflict_action}` (DO UPDATE SET ... at runtime)
        for sql in (
            "INSERT INTO market.t ({c}) SELECT 1 ON CONFLICT({k}) {conflict_action}",
            "INSERT INTO market.t (a) VALUES ($1) ON CONFLICT (a) ${action}",
        ):
            self.assertEqual(bwg.pg_native_privs(sql)[("market", "t")], {"SELECT", "INSERT", "UPDATE"}, sql)
        nothing = "INSERT INTO market.t (a) VALUES ($1) ON CONFLICT (a) DO NOTHING"
        self.assertEqual(bwg.pg_native_privs(nothing)[("market", "t")], {"SELECT", "INSERT"})
        ctrl = self.matrix["roles"]["sv_controller"]["schemas"]
        for schema, table in (
            ("ops", "data_source_inventory"),
            ("market", "canonical_fundamental_features"),
            ("market", "canonical_broker_flow_daily"),
        ):
            self.assertIn("UPDATE", ctrl[schema][table]["privileges"], f"{schema}.{table}")

    def test_27_pg_sql_in_an_unmapped_file_fails_closed(self) -> None:
        d1, pg, words = bwg.scan_source_sql()
        pg = {**pg, "worker/src/lib/__noEntrypoint.ts": ["DELETE FROM core.stocks WHERE id = $1"]}
        with mock.patch.object(bwg, "scan_source_sql", return_value=(d1, pg, words)):
            with self.assertRaisesRegex(RuntimeError, "maps to no W4 role"):
                bwg.build_role_grants_matrix()

    def test_26_formal_tool_profiles_match_generator(self) -> None:
        # apply_formal_sql.py keeps its own copy so it can run without the scanner modules; it must never drift
        keys = (
            "group_role", "connection_limit", "statement_timeout", "lock_timeout",
            "idle_in_transaction_session_timeout", "default_transaction_read_only", "search_path", "sa_prefix",
        )
        tool = {("monitoring_readonly" if k == "readonly" else k): v for k, v in afs.W4_LOGIN_ROLE_PROFILES.items()}
        self.assertEqual(
            {k: {f: v[f] for f in keys} for k, v in tool.items()},
            {p["profile"]: {f: p[f] for f in keys} for p in bwg.LOGIN_ROLE_PROFILES},
        )
        self.assertEqual(
            {r: (v["rolconnlimit"], v["dormant"]) for r, v in afs.EXPECTED_ROLES_W4.items()},
            {s["role"]: (s["connection_limit"], s["status"] == "dormant") for s in bwg.MANAGED_ROLE_SPECS},
        )
        self.assertEqual(afs.W4_APPLY_ORDER, ("roles_w4.sql", "grants_w4.sql"))
        self.assertEqual(afs.W4_APPLY_ORDER_WITH_CD74, ("roles_w4.sql", "roles_cd_74.sql", "grants_w4.sql"))

    def test_24_mutation_red_policy_catches_all_cr_r1_holes(self) -> None:
        # 1. WITH GRANT OPTION rejected
        mut_wgo = self.grants_sql.replace(
            "GRANT SELECT ON TABLE core.market_risk TO sv_readonly;",
            "GRANT SELECT ON TABLE core.market_risk TO sv_readonly WITH GRANT OPTION;",
            1,
        )
        self.assertNotEqual(mut_wgo, self.grants_sql)
        self.assertTrue(any("WITH GRANT OPTION" in e for e in bwg.validate_sql_policy(mut_wgo, self.roles_sql)))

        # 2. sv_trade statement_timeout = '0' rejected
        mut_to = self.roles_sql.replace(
            "ALTER ROLE sv_trade SET statement_timeout = '60s';",
            "ALTER ROLE sv_trade SET statement_timeout = '0';",
            1,
        )
        self.assertTrue(any("statement_timeout" in e for e in bwg.validate_sql_policy(self.grants_sql, mut_to)))

        # 3. Missing PUBLIC table revoke rejected
        mut_pub = self.grants_sql.replace("REVOKE ALL ON ALL TABLES IN SCHEMA %I FROM PUBLIC", "-- removed")
        self.assertTrue(any("PUBLIC table revoke" in e for e in bwg.validate_sql_policy(mut_pub, self.roles_sql)))

        # 4. Disabled sv_gateway assertion rejected
        mut_gw = self.grants_sql.replace("SECURITY VIOLATION (W4): sv_gateway", "disabled_check")
        self.assertTrue(any("sv_gateway fail-closed" in e for e in bwg.validate_sql_policy(mut_gw, self.roles_sql)))

        # 5. Missing default-privilege sequence revoke rejected
        mut_seq = self.grants_sql.replace("REVOKE ALL ON SEQUENCES FROM %I", "-- removed")
        self.assertTrue(any("default-privilege sequence revoke" in e for e in bwg.validate_sql_policy(mut_seq, self.roles_sql)))

        # 6. Missing sv_owner handling rejected
        mut_owner = self.grants_sql.replace("sv_owner", "sv_removed")
        self.assertTrue(any("sv_owner" in e for e in bwg.validate_sql_policy(mut_owner, self.roles_sql)))

    def test_28_tools_live_r4_readonly_grants_for_sv_m1c_ops(self) -> None:
        m1c = self.matrix["roles"]["sv_m1c_ops"]
        schemas = m1c["schemas"]

        expected_r4_all = (
            ("paper", "l4_portfolio_plans_v1"),
            ("paper", "pending_buy_runs"),
            ("paper", "pending_buy_items"),
            ("paper", "paper_execution_events"),
            ("paper", "paper_daily_snapshots"),
            ("paper", "paper_orders"),
            ("ops", "pipeline_stage_runs"),
            ("ops", "scheduler_execution_tickets_v1"),
            ("ops", "ops_chain_stage_state_v1"),
            ("execution", "live_account_observations_v1"),
            ("execution", "live_submission_control_v1"),
        )
        expected_r4_new = (
            ("paper", "pending_buy_runs"),
            ("paper", "pending_buy_items"),
            ("paper", "paper_execution_events"),
            ("paper", "paper_daily_snapshots"),
            ("paper", "paper_orders"),
            ("execution", "live_account_observations_v1"),
            ("execution", "live_submission_control_v1"),
        )

        # All 11 tools/live R4 tables have SELECT for sv_m1c_ops; 0 writes on the 7 newly added
        # tables (and 10 strictly read-only R4 tables) + 0 sequences added for any of them.
        seq_tables = {(s["schema"], s["table"]) for s in m1c["sequences"]}
        for schema, tbl in expected_r4_all:
            meta = schemas.get(schema, {}).get(tbl)
            self.assertIsNotNone(meta, f"sv_m1c_ops missing tools/live R4 table {schema}.{tbl}")
            privs = meta["privileges"]
            self.assertIn("SELECT", privs, f"sv_m1c_ops missing SELECT on {schema}.{tbl}")
            if (schema, tbl) != ("ops", "scheduler_execution_tickets_v1"):
                self.assertEqual(
                    privs,
                    ["SELECT"],
                    f"sv_m1c_ops must be strictly SELECT-only on {schema}.{tbl}, got {privs}",
                )
            else:
                self.assertNotIn("INSERT", privs)
                self.assertNotIn("DELETE", privs)
            self.assertNotIn((schema, tbl), seq_tables, f"sv_m1c_ops must not hold sequence grant on {schema}.{tbl}")

        # Audit metadata records all 11 tables and exact 7 newly added tables
        audit = self.matrix["tools_live_readonly_audit"]
        self.assertEqual(audit["role"], "sv_m1c_ops")
        self.assertEqual(audit["mode"], "SELECT_ONLY")
        self.assertEqual(audit["tables"], sorted(f"{s}.{t}" for s, t in expected_r4_all))
        self.assertEqual(audit["newly_added_tables"], sorted(f"{s}.{t}" for s, t in expected_r4_new))

        # Execution isolation: sv_m1c_ops can ONLY read the 2 live_* tables (never broker_execution_* or risk_audit_log)
        self.assertEqual(
            sorted(schemas["execution"].keys()),
            ["live_account_observations_v1", "live_submission_control_v1"],
        )
        for tbl in ("live_account_observations_v1", "live_submission_control_v1"):
            self.assertEqual(schemas["execution"][tbl]["privileges"], ["SELECT"])
            self.assertTrue(schemas["execution"][tbl].get("conditional_if_exists"))
            self.assertIn(f"IF to_regclass('execution.{tbl}') IS NOT NULL THEN", self.grants_sql)

        # Mutation RED #1: removing ANY of the 11 tools/live tables from sv_m1c_ops turns policy validator RED
        for schema, tbl in expected_r4_all:
            if (schema, tbl) == ("ops", "scheduler_execution_tickets_v1"):
                needle = f"GRANT SELECT, UPDATE ON TABLE {schema}.{tbl} TO sv_m1c_ops;"
            else:
                needle = f"GRANT SELECT ON TABLE {schema}.{tbl} TO sv_m1c_ops;"
            self.assertIn(needle, self.grants_sql, f"Expected grant line missing: {needle}")
            mutated = self.grants_sql.replace(needle, f"-- removed {schema}.{tbl}", 1)
            errs = bwg.validate_sql_policy(mutated, self.roles_sql)
            self.assertTrue(
                any(f"{schema}.{tbl}" in e for e in errs),
                f"Mutation RED failed: removing sv_m1c_ops SELECT on {schema}.{tbl} was not caught ({errs})",
            )

        # Mutation RED #2: escalating ANY of the 7 newly added tables to include writes turns policy validator RED
        for schema, tbl in expected_r4_new:
            needle = f"GRANT SELECT ON TABLE {schema}.{tbl} TO sv_m1c_ops;"
            mutated = self.grants_sql.replace(
                needle,
                f"GRANT SELECT, INSERT ON TABLE {schema}.{tbl} TO sv_m1c_ops;",
                1,
            )
            errs = bwg.validate_sql_policy(mutated, self.roles_sql)
            self.assertTrue(
                any(f"{schema}.{tbl}" in e or "write grant on execution" in e for e in errs),
                f"Mutation RED failed: write escalation on {schema}.{tbl} was not caught ({errs})",
            )

        # Dynamic scanner test: when tools/live/*.py exists in tree, extracts ONLY read-only PG-native SELECTs
        with tempfile.TemporaryDirectory() as tmp:
            tmp_root = Path(tmp)
            live_dir = tmp_root / "tools" / "live"
            live_dir.mkdir(parents=True)
            (live_dir / "live_db_reader.py").write_text(
                'Q_OK = "SELECT id FROM paper.paper_orders WHERE account_id = $1"\n'
                'Q_EXEC = "SELECT sequence FROM execution.live_submission_control_v1 ORDER BY sequence"\n'
                'Q_LOCK = "SELECT id FROM paper.paper_accounts WHERE id = $1 FOR UPDATE"\n'
                'Q_WRITE = "INSERT INTO paper.paper_orders (id) VALUES ($1)"\n',
                encoding="utf-8",
            )
            (live_dir / "t8_sim_harness.py").write_text(
                'Q_SIM = "SELECT id FROM paper.paper_positions WHERE id = $1"\n',
                encoding="utf-8",
            )
            (live_dir / "test_live_reader.py").write_text(
                'Q_TEST = "SELECT id FROM core.users WHERE id = $1"\n',
                encoding="utf-8",
            )
            found, scanned = bwg.scan_tools_live_readonly_tables(repo_root=tmp_root)
            self.assertEqual(scanned, ["tools/live/live_db_reader.py"])
            self.assertEqual(
                sorted(found.keys()),
                [("execution", "live_submission_control_v1"), ("paper", "paper_orders")],
            )


if __name__ == "__main__":
    unittest.main()
