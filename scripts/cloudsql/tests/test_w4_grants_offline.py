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
  3. Connection budget `< 70%` ceiling passes for `db-custom-2-8192` (85/200 = 42.50%)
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
import unittest

CLOUDSQL_DIR = Path(__file__).resolve().parents[1]
REPO_ROOT = CLOUDSQL_DIR.parents[1]
if str(CLOUDSQL_DIR) not in sys.path:
    sys.path.insert(0, str(CLOUDSQL_DIR))

import build_w4_grants as bwg  # noqa: E402


class TestW4GrantsOfflineRatchet(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.roles_sql = bwg.OUT_ROLES_SQL_PATH.read_text(encoding="utf-8")
        cls.grants_sql = bwg.OUT_GRANTS_SQL_PATH.read_text(encoding="utf-8")
        cls.matrix = json.loads(bwg.OUT_MATRIX_PATH.read_text(encoding="utf-8"))
        cls.budget = json.loads(bwg.OUT_BUDGET_JSON_PATH.read_text(encoding="utf-8"))

    def test_01_check_mode_zero_drift(self) -> None:
        diffs = bwg.check_artifacts(repo_root=REPO_ROOT, inventory_path=bwg.INVENTORY_PATH)
        self.assertEqual(diffs, [], f"W4 artifacts drifted from inventory: {diffs}")
        self.assertEqual(bwg.main(["--check"]), 0)

    def test_02_static_policy_and_hygiene_pass(self) -> None:
        errs = bwg.validate_sql_policy(self.grants_sql, self.roles_sql)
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
        mutated_nominal["roles"][0]["connection_limit"] += 55  # 85 + 55 = 140 == 70.0%
        mutated_nominal["totals"]["total_budgeted_connections"] = 140
        errs = bwg.validate_connection_budget(mutated_nominal)
        self.assertTrue(
            any("BUDGET_CEILING_EXCEEDED" in e for e in errs),
            f"Mutation RED failed: expected >=70% nominal ceiling rejection, got {errs}",
        )

        # Exceed effective usable 70% ceiling (130/185 = 70.27% -> must fail even if < 140/200)
        mutated_eff = copy.deepcopy(self.budget)
        mutated_eff["roles"][0]["connection_limit"] += 45  # 85 + 45 = 130 (65% of 200, 70.27% of 185)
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


if __name__ == "__main__":
    unittest.main()
