"""Card #988 W2 offline + mutation RED + optional live PG16 tests for `build_pg_sql_registry.py`."""
from __future__ import annotations

from dataclasses import dataclass
import json
import os
from pathlib import Path
import shutil
import sys
import tempfile
from typing import Any
import unittest

TESTS_DIR = Path(__file__).resolve().parent
CLOUDSQL_DIR = TESTS_DIR.parent
REPO_ROOT = CLOUDSQL_DIR.parents[1]
ML_CTRL_DIR = REPO_ROOT / "ml-controller"
for _p in (str(CLOUDSQL_DIR), str(ML_CTRL_DIR)):
    if _p not in sys.path:
        sys.path.insert(0, _p)

import build_pg_sql_registry as reg  # noqa: E402
from services import pg_sql_registry_loader as loader  # noqa: E402


class TestPgSqlRegistryGenerator(unittest.TestCase):
    _LIVE_CHECK_CACHE: tuple[bool, dict[str, Any], reg.RegistryBuildResult, dict[str, Any]] | None = None

    @classmethod
    def _get_live_repo_check(cls) -> tuple[bool, dict[str, Any], reg.RegistryBuildResult, dict[str, Any]]:
        """Run one immutable live-repo bidirectional check and share it across read-only tests
        that do not mutate any repo files (PR #1028 CR r3 #3). Mutating tests never use this cache."""
        if cls._LIVE_CHECK_CACHE is None:
            result = reg.build_registry(REPO_ROOT)
            errors = list(result.errors)
            errors.extend(reg.check_generated_freshness(REPO_ROOT, result))
            errors.extend(reg.verify_production_fidelity(REPO_ROOT, result))
            errors.extend(reg.validate_exempt_configuration(REPO_ROOT, result))
            accounting = reg.compute_inventory_accounting(REPO_ROOT, result)
            errors.extend(accounting["migrated_regressions"])
            summary = {
                "ok": len(errors) == 0,
                "loaded_catalogs": list(result.loaded_catalogs),
                "static_entries": len(result.static_entries),
                "template_entries": len(result.template_entries),
                "optional_where_templates": len(result.optional_where_templates),
                "adapter_unservable": result.unservable,
                "inventory": {
                    "total_statements": accounting["total_statements"],
                    "registered": accounting["registered"],
                    "exempt": accounting["exempt"],
                    "missing": accounting["missing"],
                    "locked_writes": accounting.get("locked_writes", 0),
                    "by_domain": {
                        k: {
                            "total": v["total"],
                            "registered": v["registered"],
                            "exempt": v["exempt"],
                            "missing": v["missing"],
                            "shared_missing": v.get("shared_missing", 0),
                            "effective_missing": v.get("effective_missing", v["missing"]),
                            "locked_writes": v.get("locked_writes", 0),
                        }
                        for k, v in accounting["by_domain"].items()
                    },
                },
                "errors": errors,
            }
            cls._LIVE_CHECK_CACHE = (len(errors) == 0, summary, result, accounting)
        return cls._LIVE_CHECK_CACHE

    def test_canonicalize_unifies_whitespace_and_preserves_string_literals(self) -> None:
        raw = "\n   SELECT  a,   b\tFROM   stocks\n WHERE  note = 'keep   two  spaces'  AND  id = ?  \n"
        canon = reg.canonicalize_d1_sql(raw)
        self.assertEqual(canon, "SELECT a, b FROM stocks WHERE note = 'keep   two  spaces' AND id = ?")
        # Python loader canonicalization and sha8 match generator 1:1
        self.assertEqual(loader.canonicalize_d1_sql(raw), canon)
        self.assertEqual(loader.d1_sql_sha8(raw), reg.sha8_of_canonical(canon))

    def test_bidirectional_check_passes_on_live_repo_and_cutover_gates(self) -> None:
        ok, summary, _result, accounting = self._get_live_repo_check()
        self.assertTrue(ok, f"Expected live repo check pass, got errors: {summary['errors']}")
        self.assertIn("p0_pilot_sql_catalog.py", summary["loaded_catalogs"])
        self.assertGreaterEqual(summary["static_entries"], 79)
        self.assertGreaterEqual(summary["template_entries"], 6)
        self.assertEqual(summary["inventory"]["by_domain"]["execution"]["missing"], 0)
        self.assertEqual(summary["inventory"]["by_domain"]["research"]["missing"], 0)
        self.assertGreater(summary["inventory"]["by_domain"]["paper"]["missing"], 0)
        # Card #1044 Req #3: cross-domain multi_domain/system_meta gaps count into every affected domain
        self.assertGreater(summary["inventory"]["by_domain"]["execution"]["shared_missing"], 0)
        self.assertGreater(summary["inventory"]["by_domain"]["research"]["shared_missing"], 0)
        gate_errors = reg.cutover_gate_errors(accounting, ("execution", "research"))
        self.assertTrue(gate_errors)
        self.assertTrue(
            any(e.startswith("cutover_gate_shared_missing_nonzero:execution:") for e in gate_errors),
            gate_errors,
        )
        self.assertTrue(
            any(e.startswith("cutover_gate_shared_missing_nonzero:research:") for e in gate_errors),
            gate_errors,
        )

    def test_cutover_gate_fails_red_when_domain_has_missing_statements(self) -> None:
        _ok, _summary, _result, accounting = self._get_live_repo_check()
        gate_errors = reg.cutover_gate_errors(accounting, ("paper",))
        self.assertTrue(gate_errors)
        self.assertTrue(
            any(e.startswith("cutover_gate_missing_nonzero:paper:") for e in gate_errors),
            gate_errors,
        )

    def test_lock_metadata_propagated_from_sql_write_locks(self) -> None:
        _ok, _summary, res, _accounting = self._get_live_repo_check()
        self.assertEqual(res.errors, [])
        backfill = [
            e
            for e in res.static_entries
            if "exec.risk_audit.backfill_insert_idempotent" in e["statement_ids"]
        ]
        self.assertEqual(len(backfill), 1)
        self.assertIn("pg_advisory_xact_lock", backfill[0]["lock"])
        self.assertEqual(backfill[0]["lock_timeout"], "SET LOCAL lock_timeout = '5s'")

    def test_dynamic_in_list_arity_1_2_250_500_and_out_of_range(self) -> None:
        r = loader.PgSqlRegistry.from_file(
            REPO_ROOT / "ml-controller" / "services" / "generated" / "pg_sql_registry.json"
        )
        for arity in (1, 2, 250, 500):
            marks = ", ".join("?" for _ in range(arity))
            d1_sql = (
                f"UPDATE strategy_backtest_results SET decision = ? "
                f"WHERE candidate_id IN ({marks}) AND run_id = ?"
            )
            params = ["superseded", *[f"c{i}" for i in range(arity)], "run-1"]
            hit = r.lookup("research", d1_sql, params)
            self.assertEqual(hit.kind, "template")
            self.assertEqual(hit.arities, (arity,))
            self.assertEqual(hit.expected_params, arity + 2)
            self.assertEqual(len(hit.params or ()), arity + 2)
            expected_in = ", ".join(f"${i}" for i in range(2, arity + 2))
            self.assertIn(f"IN ({expected_in})", hit.pg_sql)
            self.assertTrue(hit.pg_sql.endswith(f"AND run_id = ${arity + 2}"))

        # Out-of-range arity (501 > max_arity=500) must fail closed without leaking SQL
        marks_501 = ", ".join("?" for _ in range(501))
        bad_sql = f"UPDATE strategy_backtest_results SET decision = ? WHERE candidate_id IN ({marks_501}) AND run_id = ?"
        with self.assertRaises(loader.PgSqlRegistryError) as ctx:
            r.lookup("research", bad_sql)
        self.assertEqual(ctx.exception.code, "pg_sql_template_arity_out_of_range")
        self.assertNotIn("strategy_backtest_results", str(ctx.exception))

    def test_dynamic_multi_row_values_and_cast_and_reordered_params_arity_1_2_250_500(self) -> None:
        # 1. Multi-row VALUES with ::bigint cast + trailing fixed param
        val_pair = reg.RawCatalogPair(
            catalog_module="synthetic_values_catalog.py",
            statement_id="market.synth.values_cast",
            inventory_key=None,
            domain="market",
            domains=("market",),
            direction="read",
            file="worker/src/lib/riskAudit.ts",
            symbol="SYNTH_VALUES",
            d1_sql="WITH s(id) AS (VALUES (?),(?)) SELECT ti.stock_id FROM s JOIN technical_indicators ti ON ti.stock_id = s.id WHERE ti.date < ?",
            pg_sql="WITH s(id) AS (VALUES ($1::bigint), ($2::bigint)) SELECT ti.stock_id FROM s JOIN market.technical_indicators ti ON ti.stock_id = s.id WHERE ti.date < $3",
            max_arity=500,
        )
        # 2. Multi-column INSERT VALUES (3 cols)
        ins_pair = reg.RawCatalogPair(
            catalog_module="synthetic_values_catalog.py",
            statement_id="paper.synth.multi_insert",
            inventory_key=None,
            domain="paper",
            domains=("paper",),
            direction="write",
            file="worker/src/lib/riskAudit.ts",
            symbol="SYNTH_INS",
            d1_sql="INSERT INTO paper_orders (account_id, symbol, shares) VALUES (?, ?, ?), (?, ?, ?)",
            pg_sql="INSERT INTO paper.paper_orders (account_id, symbol, shares) VALUES ($1, $2, $3), ($4, $5, $6)",
            max_arity=500,
        )
        # 3. Reordered CTE PG placeholders ($2, $3 IN list before $1!)
        reordered_pair = reg.RawCatalogPair(
            catalog_module="synthetic_reordered_catalog.py",
            statement_id="market.synth.reordered_cte",
            inventory_key=None,
            domain="market",
            domains=("market",),
            direction="read",
            file="worker/src/lib/riskAudit.ts",
            symbol="SYNTH_REORDERED",
            d1_sql="SELECT CASE WHEN dt > ? THEN 1 ELSE 0 END FROM news WHERE stock_id IN (?, ?) AND dt <= ?",
            pg_sql="WITH r AS (SELECT dt FROM market.news WHERE stock_id IN ($2, $3) AND dt <= $4) SELECT CASE WHEN dt > $1 THEN 1 ELSE 0 END FROM r",
            max_arity=500,
        )
        # 4. Optional WHERE clause template (with optional IN list too!)
        opt_where = reg.OptionalWhereTemplateSpec(
            template_id="paper:opt:window_rows",
            domain="paper",
            direction="read",
            file="worker/src/lib/riskChecks/p5Losses.ts",
            base_d1="SELECT id, pnl FROM paper_orders WHERE account_id = ?",
            base_pg="SELECT id, pnl FROM paper.paper_orders WHERE account_id = $?",
            optional_clauses=(
                reg.OptionalWhereClauseSpec("end_date", "AND trade_date <= ?", "AND trade_date <= $?"),
                reg.OptionalWhereClauseSpec("max_id", "AND id <= ?", "AND id <= $?"),
                reg.OptionalWhereClauseSpec("symbols", "AND symbol IN (?*)", "AND symbol IN ($*)"),
            ),
            suffix_d1="ORDER BY id DESC LIMIT ?",
            suffix_pg="ORDER BY id DESC LIMIT $?",
            max_arity=250,
        )

        built = reg.build_registry(
            REPO_ROOT,
            extra_pairs=(val_pair, ins_pair, reordered_pair),
            extra_optional_where=(opt_where,),
        )
        self.assertEqual(built.errors, [])
        runtime = loader.PgSqlRegistry(reg.build_json_payload(built))

        # Test multi-row VALUES with cast at arity = 1, 2, 250, 500
        for arity in (1, 2, 250, 500):
            tuples_d1 = ",".join("(?)" for _ in range(arity))
            d1 = f"WITH s(id) AS (VALUES {tuples_d1}) SELECT ti.stock_id FROM s JOIN technical_indicators ti ON ti.stock_id = s.id WHERE ti.date < ?"
            hit = runtime.lookup("market", d1, [*range(arity), "2026-12-27"])
            self.assertEqual(hit.kind, "template")
            self.assertEqual(hit.expected_params, arity + 1)
            self.assertIn(f"($1::bigint)", hit.pg_sql)
            self.assertIn(f"(${arity}::bigint)", hit.pg_sql)
            self.assertTrue(hit.pg_sql.endswith(f"WHERE ti.date < ${arity + 1}"))

        # Test 3-column INSERT VALUES at arity = 1, 2, 250, 500
        for arity in (1, 2, 250, 500):
            tuples_d1 = ", ".join("(?, ?, ?)" for _ in range(arity))
            d1 = f"INSERT INTO paper_orders (account_id, symbol, shares) VALUES {tuples_d1}"
            hit = runtime.lookup("paper", d1, list(range(arity * 3)))
            self.assertEqual(hit.expected_params, arity * 3)
            self.assertIn(f"(${arity * 3 - 2}, ${arity * 3 - 1}, ${arity * 3})", hit.pg_sql)

        # Test reordered CTE at arity = 1, 2, 250
        for arity in (1, 2, 250):
            marks = ", ".join("?" for _ in range(arity))
            d1 = f"SELECT CASE WHEN dt > ? THEN 1 ELSE 0 END FROM news WHERE stock_id IN ({marks}) AND dt <= ?"
            hit = runtime.lookup("market", d1, ["13:30:00", *range(arity), "2026-12-27"])
            self.assertEqual(hit.expected_params, arity + 2)
            self.assertIn("CASE WHEN dt > $1", hit.pg_sql)
            self.assertIn(f"AND dt <= ${arity + 2}", hit.pg_sql)

        # Test optional_where across 0, 1, 2, and combined IN (?*) arity 1, 2, 250
        base_hit = runtime.lookup(
            "paper",
            "SELECT id, pnl FROM paper_orders WHERE account_id = ? ORDER BY id DESC LIMIT ?",
            ["acct-1", 50],
        )
        self.assertEqual(base_hit.kind, "optional_where")
        self.assertEqual(
            base_hit.pg_sql,
            "SELECT id, pnl FROM paper.paper_orders WHERE account_id = $1 ORDER BY id DESC LIMIT $2",
        )
        for arity in (1, 2, 250):
            marks = ", ".join("?" for _ in range(arity))
            d1 = (
                f"SELECT id, pnl FROM paper_orders WHERE account_id = ? "
                f"AND trade_date <= ? AND symbol IN ({marks}) ORDER BY id DESC LIMIT ?"
            )
            hit = runtime.lookup("paper", d1, ["acct-1", "2026-12-27", *[f"S{i}" for i in range(arity)], 20])
            self.assertEqual(hit.kind, "optional_where")
            self.assertEqual(hit.expected_params, arity + 3)
            self.assertIn(f"AND trade_date <= $2 AND symbol IN ($3", hit.pg_sql)
            self.assertTrue(hit.pg_sql.endswith(f"ORDER BY id DESC LIMIT ${arity + 3}"))

        # Unregistered optional clause fails closed with pg_sql_missing:<sha8>
        with self.assertRaises(loader.PgSqlMissingError) as ctx:
            runtime.lookup(
                "paper",
                "SELECT id, pnl FROM paper_orders WHERE account_id = ? AND evil_col = ? ORDER BY id DESC LIMIT ?",
                ["acct-1", "SECRET_VAL", 10],
            )
        self.assertRegex(str(ctx.exception), r"^pg_sql_missing:[0-9a-f]{8}$")
        self.assertNotIn("evil_col", str(ctx.exception))
        self.assertNotIn("SECRET_VAL", str(ctx.exception))

    def test_param_map_remapping_and_omission_of_identity(self) -> None:
        reordered = reg.RawCatalogPair(
            catalog_module="synth.py",
            statement_id="exec.synth.param_map",
            inventory_key=None,
            domain="execution",
            domains=("execution",),
            direction="read",
            file="worker/src/lib/riskAudit.ts",
            symbol="SYNTH_PM",
            d1_sql="SELECT id FROM risk_audit_log WHERE account_id = ? AND symbol = ?",
            pg_sql="SELECT id FROM execution.risk_audit_log WHERE symbol = $1 AND account_id = $2",
            param_map=(1, 0),
        )
        dedup = reg.RawCatalogPair(
            catalog_module="synth.py",
            statement_id="exec.synth.param_dedup",
            inventory_key=None,
            domain="execution",
            domains=("execution",),
            direction="read",
            file="worker/src/lib/riskAudit.ts",
            symbol="SYNTH_DEDUP",
            d1_sql="SELECT id FROM risk_audit_log WHERE account_id = ? OR trigger_event = ?",
            pg_sql="SELECT id FROM execution.risk_audit_log WHERE account_id = $1 OR trigger_event = $1",
            param_map=(0,),
        )
        built = reg.build_registry(REPO_ROOT, extra_pairs=(reordered, dedup))
        self.assertEqual(built.errors, [])
        payload = reg.build_json_payload(built)
        # Identity entries omit param_map (SPEC §3 #1)
        normal = [e for e in payload["static"] if "exec.risk_audit.insert" in e["statement_ids"]][0]
        self.assertNotIn("param_map", normal)
        runtime = loader.PgSqlRegistry(payload)
        hit = runtime.lookup("execution", reordered.d1_sql, ["ACCT-9", "2330"])
        self.assertEqual(hit.params, ("2330", "ACCT-9"))
        self.assertEqual(hit.param_map, (1, 0))
        hit_d = runtime.lookup("execution", dedup.d1_sql, ["SAME", "SAME"])
        self.assertEqual(hit_d.params, ("SAME",))

    def test_universal_catalog_discovery_supports_all_conventions(self) -> None:
        with tempfile.TemporaryDirectory(prefix="sv_w2_cat_") as tmp_s:
            tmp = Path(tmp_s)
            cat_file = tmp / "custom_batch_sql_catalog.py"
            cat_file.write_text(
                """
from dataclasses import dataclass

@dataclass(frozen=True)
class CustomPair:
    statement_id: str
    inventory_key: str
    domain: str
    direction: str
    file: str
    d1_sql: str
    pg_sql: str

LOCAL_SQLITE_EXEMPT_KEYS = frozenset({"paper:read:1111111111111111"})

CATALOG = [
    {
        "statement_id": "core.custom.dict_entry",
        "domain": "core",
        "direction": "read",
        "file": "worker/src/lib/riskAudit.ts",
        "d1_sql": "SELECT id FROM stocks WHERE symbol = ?",
        "pg_sql": "SELECT id FROM core.stocks WHERE symbol = $1",
    }
]

def load_custom_sql_pairs(repo_root):
    return {
        "k1": CustomPair(
            statement_id="core.custom.pair_loader",
            inventory_key="core:read:2222222222222222",
            domain="core",
            direction="read",
            file="worker/src/lib/riskAudit.ts",
            d1_sql="SELECT symbol FROM stocks WHERE id = ?",
            pg_sql="SELECT symbol FROM core.stocks WHERE id = $1",
        )
    }

def load_custom_secondary_variants(repo_root):
    return [
        CustomPair(
            statement_id="core.custom.secondary",
            inventory_key="core:read:3333333333333333",
            domain="core",
            direction="read",
            file="worker/src/lib/riskAudit.ts",
            d1_sql="SELECT name FROM stocks WHERE id = ?",
            pg_sql="SELECT name FROM core.stocks WHERE id = $1",
        )
    ]
""",
                encoding="utf-8",
            )
            pairs, _ow, exempt, loaded = reg.load_all_catalogs(REPO_ROOT, catalog_dir=tmp)
            self.assertEqual(loaded, ["custom_batch_sql_catalog.py"])
            self.assertEqual(len(pairs), 3)
            self.assertIn("paper:read:1111111111111111", exempt)

    # -----------------------------------------------------------------------
    # Mutation RED Tests (SPEC §3 #2 & Prompt)
    # -----------------------------------------------------------------------

    def test_mutation_red_conflicting_d1_to_pg_mapping_fails_generator(self) -> None:
        base = reg.build_registry(REPO_ROOT)
        sample = base.static_entries[0]
        conflict_pair = reg.RawCatalogPair(
            catalog_module="conflict_catalog.py",
            statement_id="conflict.evil.override",
            inventory_key=None,
            domain=sample["domain"],
            domains=(sample["domain"],),
            direction=sample["direction"],
            file=sample["source_files"][0],
            symbol="CONFLICT_PG_SQL",
            d1_sql="   " + sample["d1_sql"] + "   \n",  # whitespace-variant duplicate!
            pg_sql=sample["pg_sql"] + " /* MUTATED_CONFLICT */",
        )
        res = reg.build_registry(REPO_ROOT, extra_pairs=(conflict_pair,))
        self.assertTrue(
            any(e.startswith("conflicting_pg_sql_mapping:") for e in res.errors),
            f"Expected conflicting_pg_sql_mapping error, got: {res.errors}",
        )

    def test_mutation_red_stale_generated_file_fails_bidirectional_check(self) -> None:
        with tempfile.TemporaryDirectory(prefix="sv_w2_stale_") as tmp_s:
            tmp = Path(tmp_s)
            ts_dir = tmp / "worker" / "src" / "generated"
            json_path = tmp / "ml-controller" / "services" / "generated" / "pg_sql_registry.json"
            res = reg.build_registry(REPO_ROOT)
            reg.write_generated_files(REPO_ROOT, res, ts_dir=ts_dir, json_path=json_path)

            # Mutate generated JSON -> check_generated_freshness MUST fail RED
            json_path.write_text(json_path.read_text(encoding="utf-8") + "\n", encoding="utf-8")
            errs = reg.check_generated_freshness(REPO_ROOT, res, ts_dir=ts_dir, json_path=json_path)
            self.assertTrue(any("stale_generated_file:" in e for e in errs), errs)

    def test_mutation_red_mutated_production_d1_constant_fails_fidelity_check(self) -> None:
        """Mutate a real production D1 SQL constant in an isolated copy -> Direction 2 FAILS RED!"""
        with tempfile.TemporaryDirectory(prefix="sv_w2_mut_") as tmp_s:
            tmp = Path(tmp_s)
            # Copy ONLY the files needed for riskAudit fidelity check
            rel_file = "worker/src/lib/riskAudit.ts"
            src_file = REPO_ROOT / rel_file
            dst_file = tmp / rel_file
            dst_file.parent.mkdir(parents=True, exist_ok=True)

            # Build real registry from live repo first
            res = reg.build_registry(REPO_ROOT)
            risk_entries = [e for e in res.static_entries if rel_file in e["source_files"]]
            self.assertGreaterEqual(len(risk_entries), 3)

            # Mutate the production SQL constant on disk (simulating drift between prod file and registry)
            mutated_src = src_file.read_text(encoding="utf-8").replace(
                "DELETE FROM risk_audit_log WHERE timestamp < datetime('now', '-90 days')",
                "DELETE FROM risk_audit_log WHERE timestamp < datetime('now', '-180 days')",
            )
            self.assertNotEqual(mutated_src, src_file.read_text(encoding="utf-8"))
            dst_file.write_text(mutated_src, encoding="utf-8")

            subset = reg.RegistryBuildResult(
                static_entries=risk_entries,
                template_entries=[],
                optional_where_templates=[],
                loaded_catalogs=res.loaded_catalogs,
                exempt_keys={},
                raw_pairs=[],
            )
            fidelity_errors = reg.verify_production_fidelity(tmp, subset)
            self.assertTrue(
                any(e.startswith("ghost_registry_entry_not_in_production:execution:") for e in fidelity_errors),
                f"Expected ghost_registry_entry_not_in_production error, got: {fidelity_errors}",
            )

    def _fidelity_after(self, rel_file: str, old: str, new: str) -> list[str]:
        res = reg.build_registry(REPO_ROOT)
        source = (REPO_ROOT / rel_file).read_text(encoding="utf-8")
        self.assertEqual(source.count(old), 1)
        with tempfile.TemporaryDirectory(prefix="sv_w2_fid_") as tmp_s:
            target = Path(tmp_s) / rel_file
            target.parent.mkdir(parents=True)
            target.write_text(source.replace(old, new), encoding="utf-8")
            return reg.verify_production_fidelity(Path(tmp_s), reg.RegistryBuildResult(
                static_entries=[e for e in res.static_entries if e["source_files"] == [rel_file]],
                template_entries=[e for e in res.template_entries if e["source_files"] == [rel_file]],
                optional_where_templates=[], loaded_catalogs=[], exempt_keys={}, raw_pairs=[],
            ))

    def test_cr_r1_drift_in_appended_sql_or_dynamic_list_turns_red(self) -> None:
        """`sql += ' WHERE ...'` tails and text around `{marks}` are part of the statement."""
        ledger = "ml-controller/services/research_trial_ledger.py"
        self.assertEqual(self._fidelity_after(ledger, "' WHERE run_key=?'", "' WHERE run_key=?'"), [])
        for old, new in (
            ("' WHERE run_key=?'", "' WHERE logical_id=?'"),
            ("' ORDER BY receipt_id LIMIT ?'", "' ORDER BY recorded_at LIMIT ?'"),
        ):
            errors = self._fidelity_after(ledger, old, new)
            self.assertTrue(any(e.startswith("ghost_registry_entry_not_in_production:research:") for e in errors), errors)

    def test_cr_r1_one_item_sample_of_a_runtime_list_is_rejected(self) -> None:
        norms = [reg.canonicalize_d1_sql("SELECT id FROM t WHERE run_id = ? AND id IN ({marks})")]
        self.assertEqual(reg._match_prod_literal(norms, [], "SELECT id FROM t WHERE run_id = ? AND id IN (?)"), "placeholders")
        self.assertIsNone(reg._match_prod_literal(norms, [], "SELECT id FROM t WHERE run_id = ? AND id IN (SELECT x FROM y)"))
        prefix = ["SELECT id, status FROM some_table"]
        self.assertIsNone(reg._match_prod_literal(prefix, ["WHERE a = ?"], "SELECT id, status FROM some_table WHERE b = ?"))
        self.assertEqual(reg._match_prod_literal(prefix, ["WHERE a = ?"], "SELECT id, status FROM some_table WHERE a = ?"), "composed")
        self.assertTrue(reg.has_numbered_placeholders("SELECT ?1, ?1"))
        self.assertFalse(reg.has_numbered_placeholders("SELECT '?1', ?"))

    def test_cr_r2_numbered_placeholders_valid_and_invalid(self) -> None:
        valid_pair = reg.RawCatalogPair(
            catalog_module="test_cat.py",
            statement_id="market.test.numbered_valid",
            inventory_key=None,
            domain="market",
            domains=("market",),
            direction="read",
            file="worker/src/lib/tradingRestrictions.ts",
            symbol="TEST_NUM",
            d1_sql="SELECT symbol FROM t WHERE start_date <= ?1 AND end_date >= ?1 AND source_date >= ?2",
            pg_sql="SELECT symbol FROM market.t WHERE start_date <= $1 AND end_date >= $1 AND source_date >= $2",
        )
        res = reg.build_registry(REPO_ROOT, extra_pairs=[valid_pair])
        self.assertEqual(res.errors, [])
        hit = next(e for e in res.static_entries if "market.test.numbered_valid" in e["statement_ids"])
        self.assertEqual(hit["expected_params"], 2)
        self.assertNotIn("param_map", hit)

        bad_specs = (
            ("bad.zero", "SELECT ?0", "SELECT $1"),
            ("bad.leading_zero", "SELECT ?01", "SELECT $1"),
            ("bad.gap", "SELECT ?1, ?3", "SELECT $1, $2"),
            ("bad.mixed", "SELECT ?, ?1", "SELECT $1, $2"),
            ("bad.dyn_numbered", "SELECT * FROM t WHERE id IN (?, ?) AND d <= ?1", "SELECT * FROM market.t WHERE id IN ($1, $2) AND d <= $1"),
        )
        bad_pairs = [
            reg.RawCatalogPair(
                catalog_module="test_cat.py",
                statement_id=bad_id,
                inventory_key=None,
                domain="market",
                domains=("market",),
                direction="read",
                file="worker/src/lib/tradingRestrictions.ts",
                symbol="BAD",
                d1_sql=bad_d1,
                pg_sql=bad_pg,
            )
            for bad_id, bad_d1, bad_pg in bad_specs
        ]
        bad_res = reg.build_registry(REPO_ROOT, extra_pairs=bad_pairs)
        for bad_id, _bad_d1, _bad_pg in bad_specs:
            self.assertTrue(
                any(bad_id in err and "numbered_placeholder" in err for err in bad_res.errors),
                f"Expected numbered_placeholder rejection for {bad_id}, got {bad_res.errors}",
            )

    def test_cr_r2_sqlite_system_introspection_and_strict_normal_guard(self) -> None:
        sys_pairs = [
            reg.RawCatalogPair(
                catalog_module="test_cat.py",
                statement_id="sys.list_tables",
                inventory_key=None,
                domain="paper",
                domains=("paper",),
                direction="read",
                file="ml-controller/services/native_paper_bootstrap.py",
                symbol="SYS_TABLES",
                d1_sql="SELECT name,sql FROM sqlite_master WHERE type='table' ORDER BY name",
                pg_sql="SELECT c.relname AS name FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = $1",
            ),
            reg.RawCatalogPair(
                catalog_module="test_cat.py",
                statement_id="sys.pragma_info",
                inventory_key=None,
                domain="core",
                domains=("core",),
                direction="read",
                file="ml-controller/services/native_paper_bootstrap.py",
                symbol="SYS_PRAGMA",
                d1_sql="PRAGMA table_info({EXPR})",
                pg_sql="SELECT a.attname FROM pg_catalog.pg_attribute a JOIN pg_catalog.pg_class c ON c.oid = a.attrelid JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = $1 AND c.relname = $2",
            ),
        ]
        res = reg.build_registry(REPO_ROOT, extra_pairs=sys_pairs)
        self.assertEqual(res.errors, [])
        # The caller binds no parameters, so a registry hit could only end in `pg_sql_param_count_mismatch`.
        registered = {sid for e in res.static_entries for sid in e["statement_ids"]}
        self.assertFalse(registered & {"sys.list_tables", "sys.pragma_info"})
        self.assertEqual({u["statement_id"] for u in res.unservable if u["statement_id"].startswith("sys.")},
                         {"sys.list_tables", "sys.pragma_info"})
        accounting = reg.compute_inventory_accounting(REPO_ROOT, res)
        self.assertTrue(any(
            e.startswith("cutover_gate_adapter_unservable:paper:sys.list_tables:")
            for e in reg.cutover_gate_errors(accounting, ["paper"])
        ))
        self.assertFalse(
            any(
                e.startswith("cutover_gate_adapter_unservable:")
                for e in reg.cutover_gate_errors(accounting, ["execution", "research"])
            )
        )

        # Normal non-system query with mismatched param count MUST still fail closed
        non_sys = reg.RawCatalogPair(
            catalog_module="test_cat.py",
            statement_id="normal.param_mismatch",
            inventory_key=None,
            domain="core",
            domains=("core",),
            direction="read",
            file="worker/src/lib/test.ts",
            symbol="BAD_NORMAL",
            d1_sql="SELECT id FROM stocks WHERE active = 1",
            pg_sql="SELECT id FROM core.stocks WHERE active = $1",
        )
        bad_res = reg.build_registry(REPO_ROOT, extra_pairs=[non_sys])
        self.assertTrue(
            any("param_count_mismatch_without_param_map:normal.param_mismatch" in e for e in bad_res.errors),
            bad_res.errors,
        )

    def test_cr_r2_on_conflict_reconciliation_and_line_comment_rejection(self) -> None:
        d1_ins = "INSERT OR IGNORE INTO news (stock_id, url) VALUES (?, ?)"
        pg_bare = "INSERT INTO market.news (stock_id, url) VALUES ($1, $2) ON CONFLICT DO NOTHING"
        pg_explicit = "INSERT INTO market.news (stock_id, url) VALUES ($1, $2) ON CONFLICT (stock_id, url) DO NOTHING"
        pg_other_cols = "INSERT INTO market.news (stock_id, url) VALUES ($1, $2) ON CONFLICT (url) DO NOTHING"

        p_bare = reg.RawCatalogPair("c1.py", "ins.bare", None, "market", ("market",), "write", "a.ts", "A", d1_ins, pg_bare)
        p_exp = reg.RawCatalogPair("c2.py", "ins.explicit", None, "market", ("market",), "write", "b.ts", "B", d1_ins, pg_explicit)
        p_other = reg.RawCatalogPair("c3.py", "ins.other", None, "market", ("market",), "write", "c.ts", "C", d1_ins, pg_other_cols)

        # Both orders deterministically pick explicit target
        for order in ([p_bare, p_exp], [p_exp, p_bare]):
            res = reg.build_registry(REPO_ROOT, extra_pairs=order)
            self.assertEqual(res.errors, [])
            hit = next(e for e in res.static_entries if e["canonical_d1_sql"] == d1_ins)
            self.assertEqual(hit["pg_sql"], pg_explicit)

        # Different explicit conflict targets MUST still fail closed
        conflict_res = reg.build_registry(REPO_ROOT, extra_pairs=[p_exp, p_other])
        self.assertTrue(any("conflicting_pg_sql_mapping:market:" in e for e in conflict_res.errors), conflict_res.errors)

        # Any other table keeps failing: a second unique key makes the two forms behave differently.
        two_keys = [
            reg.RawCatalogPair(f"k{i}.py", f"two.{i}", None, "market", ("market",), "write", "a.ts", "K",
                               "INSERT OR IGNORE INTO two_keys (a, b) VALUES (?, ?)",
                               f"INSERT INTO market.two_keys (a, b) VALUES ($1, $2) ON CONFLICT {tgt}DO NOTHING")
            for i, tgt in enumerate(("", "(a) "))
        ]
        two_res = reg.build_registry(REPO_ROOT, extra_pairs=two_keys)
        self.assertTrue(any("conflicting_pg_sql_mapping:market:" in e for e in two_res.errors), two_res.errors)

        # Dynamic template with `--` line comment MUST fail closed
        commented_tpl = reg.RawCatalogPair(
            catalog_module="c.py",
            statement_id="tpl.line_comment",
            inventory_key=None,
            domain="market",
            domains=("market",),
            direction="read",
            file="a.ts",
            symbol="CMT",
            d1_sql="SELECT id FROM t WHERE id IN (?, ?)",
            pg_sql="SELECT id FROM market.t -- danger\n WHERE id IN ($1, $2)",
        )
        cmt_res = reg.build_registry(REPO_ROOT, extra_pairs=[commented_tpl])
        self.assertTrue(any("pg_template_line_comment_forbidden:tpl.line_comment" in e for e in cmt_res.errors), cmt_res.errors)

        # Quoted `'--'` inside string literal is NOT a comment
        self.assertFalse(reg.has_sql_line_comment("SELECT '--' FROM market.t WHERE id IN ($1, $2)"))

        # Empty `IN ()` fails closed with `pg_sql_missing`
        r = loader.PgSqlRegistry.from_file(REPO_ROOT / "ml-controller" / "services" / "generated" / "pg_sql_registry.json")
        with self.assertRaises(loader.PgSqlMissingError) as ctx:
            r.lookup("research", "SELECT candidate_id FROM strategy_backtest_results WHERE candidate_id IN () AND run_id = ?", ["r1"])
        self.assertRegex(str(ctx.exception), r"^pg_sql_missing:[0-9a-f]{8}$")

    def test_cr_r2_embedded_constants_optional_clauses_and_drift_rejection(self) -> None:
        with tempfile.TemporaryDirectory(prefix="sv_w2_f3_") as tmp_s:
            tmp = Path(tmp_s)
            ts_file = tmp / "worker/src/lib/sampleF3.ts"
            ts_file.parent.mkdir(parents=True)
            ts_file.write_text(
                """
const HISTORY_MONTHS = 36
export function q(flag: boolean, opt: boolean) {
  const activeClause = opt ? 'AND active = 1' : ''
  return `SELECT id FROM t WHERE 1 = 1 ${activeClause} AND ${flag ? 'event_id=?' : 'effective_at=?'} AND date >= date(?, '-${HISTORY_MONTHS} months')`
}
""".strip(),
                encoding="utf-8",
            )
            norms = reg._extract_file_production_sql_norms(tmp, "worker/src/lib/sampleF3.ts")
            frags = reg._extract_file_string_fragments(tmp, "worker/src/lib/sampleF3.ts")
            self.assertEqual(
                reg._match_prod_literal(
                    norms, frags, "SELECT id FROM t WHERE 1 = 1 AND event_id=? AND date >= date(?, '-36 months')"
                ),
                "composed",
            )
            self.assertEqual(
                reg._match_prod_literal(
                    norms, frags, "SELECT id FROM t WHERE 1 = 1 AND active = 1 AND effective_at=? AND date >= date(?, '-36 months')"
                ),
                "composed",
            )
            # Drifted column MUST still fail closed (None)
            self.assertIsNone(
                reg._match_prod_literal(
                    norms, frags, "SELECT id FROM t WHERE 1 = 1 AND drifted_col=? AND date >= date(?, '-36 months')"
                )
            )

    def test_cr_r2_marker_values_and_joiners_must_come_from_the_source(self) -> None:
        """`${NAME}` is not a wildcard: its value is what the production file binds, or at least writes."""
        def how(source: str, target: str, rel: str) -> str | None:
            with tempfile.TemporaryDirectory(prefix="sv_w2_scalar_") as tmp_s:
                tmp = Path(tmp_s)
                (tmp / rel).parent.mkdir(parents=True)
                (tmp / rel).write_text(source, encoding="utf-8")
                return reg._match_prod_literal(
                    reg._extract_file_production_sql_norms(tmp, rel), reg._extract_file_string_fragments(tmp, rel),
                    target, scalars=reg.SourceScalars(tmp, rel),
                )

        ts = "worker/src/lib/sample.ts"
        src = """
const HISTORY_MONTHS = 36
const COLS = 'id,name'
export const q = (table: string) =>
  `SELECT ${COLS} FROM ${table} WHERE active = 1 AND date >= date(?, '-${HISTORY_MONTHS} months') LIMIT ${HISTORY_MONTHS}`
q('stocks')
"""
        good = "SELECT id,name FROM stocks WHERE active = 1 AND date >= date(?, '-36 months') LIMIT 36"
        self.assertEqual(how(src, good, ts), "composed")
        for old, new in (
            ("'-36 months'", "'-48 months'"), ("LIMIT 36", "LIMIT 60"), ("LIMIT 36", "LIMIT"),
            ("id,name", "id"), ("id,name", "name,id"), ("FROM stocks", "FROM other_table"),
        ):
            self.assertIsNone(how(src, good.replace(old, new), ts), f"{old} -> {new}")
        # The same drift seen from the other side: production changes, the catalog does not.
        self.assertIsNone(how(src.replace("= 36", "= 48"), good, ts))

        py = "ml-controller/services/sample.py"
        psrc = """
LIMIT = 50
def q(where):
    clauses = ["status = ?", "run_date >= ?"]
    return f"SELECT id FROM runs_table WHERE {' AND '.join(clauses)} ORDER BY id LIMIT {LIMIT}"
"""
        pgood = "SELECT id FROM runs_table WHERE status = ? AND run_date >= ? ORDER BY id LIMIT 50"
        self.assertEqual(how(psrc, pgood, py), "composed")
        self.assertIsNone(how(psrc, pgood.replace("? AND run", "? OR run"), py))
        self.assertIsNone(how(psrc, pgood.replace("50", "500"), py))

    def test_cr_r2_constants_of_the_d1_text_must_survive_in_pg(self) -> None:
        """Production moves `LIMIT 60` to 90, the hand-typed PG text stays at 60: no silent pairing."""
        d1 = "SELECT id FROM t WHERE source = 'finlab.price' AND n <= 14 ORDER BY id LIMIT 60"
        pg = "SELECT id FROM market.t WHERE source = 'finlab.price' AND n <= 14 ORDER BY id LIMIT 60"

        def pair(d1_sql: str) -> Any:
            return reg.RawCatalogPair("cat", "cr.lit", None, "market", ("market",), "read", "f.ts", "P", d1_sql, pg)

        self.assertEqual(reg.pg_missing_literals(pair(d1), d1, pg), [])
        for old, new, lost in (
            ("LIMIT 60", "LIMIT 90", ["90", "LIMIT 90"]), ("<= 14", "<= 21", ["21"]),
            ("finlab.price", "twse.price", ["twse"]), ("LIMIT 60", "LIMIT 14", ["LIMIT 14"]),
        ):
            moved = d1.replace(old, new)
            self.assertEqual(reg.pg_missing_literals(pair(moved), moved, pg), lost)
        built = reg.build_registry(REPO_ROOT, extra_pairs=[pair(d1.replace("LIMIT 60", "LIMIT 90"))])
        self.assertIn("pg_literal_missing:market:cr.lit:90,LIMIT 90", built.errors)

    def test_split_by_domain_codegen_and_auto_threshold(self) -> None:
        res = reg.build_registry(REPO_ROOT)
        with tempfile.TemporaryDirectory(prefix="sv_w2_split_") as tmp_s:
            tmp = Path(tmp_s)
            ts_dir = tmp / "worker" / "src" / "generated"
            json_path = tmp / "ml-controller" / "services" / "generated" / "pg_sql_registry.json"
            # Force auto-split via tiny threshold (100 bytes < ~13 KB)
            written = reg.write_generated_files(
                REPO_ROOT,
                res,
                ts_dir=ts_dir,
                json_path=json_path,
                split_threshold_bytes=100,
            )
            self.assertEqual(written["mode"], "split-by-domain")
            self.assertIn("pgSqlRegistry.ts", written["ts_files"])
            self.assertIn("pgSqlRegistry.execution.ts", written["ts_files"])
            self.assertIn("pgSqlRegistry.research.ts", written["ts_files"])
            # Freshness passes with matching threshold
            errs = reg.check_generated_freshness(
                REPO_ROOT, res, ts_dir=ts_dir, json_path=json_path, split_threshold_bytes=100
            )
            self.assertEqual(errs, [])
            # Switching back to single-file mode cleans up stale split chunk files
            written2 = reg.write_generated_files(
                REPO_ROOT, res, ts_dir=ts_dir, json_path=json_path, split_by_domain=False
            )
            self.assertEqual(written2["mode"], "single-file")
            self.assertFalse((ts_dir / "pgSqlRegistry.execution.ts").exists())

    def test_card1044_shared_missing_blocks_every_affected_domain_cutover_gate(self) -> None:
        """Card #1044 Req #3: missing multi_domain/system_meta SQL must block cutover on every affected domain."""
        with tempfile.TemporaryDirectory(prefix="sv_1044_req3_") as tmp_s:
            tmp = Path(tmp_s)
            inv_path = tmp / "inv.json"
            inv_payload = {
                "statements": [
                    {
                        "statement_key": "execution:read:exec0001",
                        "domain": "execution",
                        "direction": "read",
                        "file": "worker/src/lib/riskAudit.ts",
                        "function": "readExec",
                        "pg_native_status": "migrated_verified",
                    },
                    {
                        "statement_key": "research:read:res0001",
                        "domain": "research",
                        "direction": "read",
                        "file": "worker/src/lib/researchGate.ts",
                        "function": "readRes",
                        "pg_native_status": "migrated_verified",
                    },
                    {
                        "statement_key": "multi_domain:read:md0001",
                        "domain": "multi_domain",
                        "domains": ["execution", "research"],
                        "direction": "read",
                        "file": "worker/src/lib/sharedJoin.ts",
                        "function": "crossJoin",
                        "pg_native_status": "pending",
                    },
                    {
                        "statement_key": "system_meta:read:sm0001",
                        "domain": "system_meta",
                        "domains": ["execution", "research"],
                        "direction": "read",
                        "file": "worker/src/lib/storageReadiness.ts",
                        "function": "probeMeta",
                        "pg_native_status": "pending",
                    },
                ]
            }
            inv_path.write_text(json.dumps(inv_payload), encoding="utf-8")

            def _make_entry(inv_key: str, dom: str, rel: str, sid: str) -> dict[str, Any]:
                return {
                    "domain": dom,
                    "d1_sql": f"SELECT '{sid}'",
                    "canonical_d1_sql": f"SELECT '{sid}'",
                    "pg_sql": f"SELECT '{sid}'",
                    "statement_ids": [sid],
                    "inventory_keys": [inv_key],
                    "source_files": [rel],
                }

            base_entries = [
                _make_entry("execution:read:exec0001", "execution", "worker/src/lib/riskAudit.ts", "e1"),
                _make_entry("research:read:res0001", "research", "worker/src/lib/researchGate.ts", "r1"),
            ]
            partial = reg.RegistryBuildResult(
                static_entries=base_entries,
                template_entries=[],
                optional_where_templates=[],
                loaded_catalogs=[],
                exempt_keys={},
                raw_pairs=[],
            )
            acc = reg.compute_inventory_accounting(REPO_ROOT, partial, inventory_path=inv_path)
            self.assertEqual(acc["by_domain"]["execution"]["missing"], 0)
            self.assertEqual(acc["by_domain"]["research"]["missing"], 0)
            self.assertEqual(acc["by_domain"]["execution"]["shared_missing"], 2)
            self.assertEqual(acc["by_domain"]["research"]["shared_missing"], 2)
            self.assertEqual(acc["by_domain"]["execution"]["effective_missing"], 2)
            gate_errs = reg.cutover_gate_errors(acc, ["execution", "research"])
            self.assertTrue(
                any(e.startswith("cutover_gate_shared_missing_nonzero:execution:missing=2:") for e in gate_errs),
                gate_errs,
            )
            self.assertTrue(
                any(e.startswith("cutover_gate_shared_missing_nonzero:research:missing=2:") for e in gate_errs),
                gate_errs,
            )

            # Card #1044 CR r1 Mandatory #3: registering ONLY `execution` for a multi-domain statement
            # MUST NOT clear `research`'s shared_missing!
            one_domain_only = reg.RegistryBuildResult(
                static_entries=[
                    *base_entries,
                    _make_entry("multi_domain:read:md0001", "execution", "worker/src/lib/sharedJoin.ts", "md1_e"),
                    _make_entry("system_meta:read:sm0001", "execution", "worker/src/lib/storageReadiness.ts", "sm1_e"),
                ],
                template_entries=[],
                optional_where_templates=[],
                loaded_catalogs=[],
                exempt_keys={},
                raw_pairs=[],
            )
            acc_one = reg.compute_inventory_accounting(REPO_ROOT, one_domain_only, inventory_path=inv_path)
            self.assertEqual(acc_one["by_domain"]["execution"]["shared_missing"], 0)
            self.assertEqual(acc_one["by_domain"]["research"]["shared_missing"], 2)
            self.assertEqual(reg.cutover_gate_errors(acc_one, ["execution"]), [])
            self.assertTrue(
                any(e.startswith("cutover_gate_shared_missing_nonzero:research:missing=2:") for e in reg.cutover_gate_errors(acc_one, ["research"]))
            )

            # Once BOTH affected domains are registered, cutover gates turn GREEN for both domains.
            full = reg.RegistryBuildResult(
                static_entries=[
                    *base_entries,
                    _make_entry("multi_domain:read:md0001", "execution", "worker/src/lib/sharedJoin.ts", "md1_e"),
                    _make_entry("multi_domain:read:md0001", "research", "worker/src/lib/sharedJoin.ts", "md1_r"),
                    _make_entry("system_meta:read:sm0001", "execution", "worker/src/lib/storageReadiness.ts", "sm1_e"),
                    _make_entry("system_meta:read:sm0001", "research", "worker/src/lib/storageReadiness.ts", "sm1_r"),
                ],
                template_entries=[],
                optional_where_templates=[],
                loaded_catalogs=[],
                exempt_keys={},
                raw_pairs=[],
            )
            acc_full = reg.compute_inventory_accounting(REPO_ROOT, full, inventory_path=inv_path)
            self.assertEqual(acc_full["by_domain"]["execution"]["shared_missing"], 0)
            self.assertEqual(acc_full["by_domain"]["research"]["shared_missing"], 0)
            self.assertEqual(reg.cutover_gate_errors(acc_full, ["execution", "research"]), [])

            # Card #1044 SA #2: an advisory-locked write MUST block --require-zero-missing until tx-wrapped
            with_locked_write = reg.RegistryBuildResult(
                static_entries=[
                    *full.static_entries,
                    {
                        **_make_entry("execution:write:lk0001", "execution", "worker/src/lib/riskAudit.ts", "lk1"),
                        "direction": "write",
                        "lock": "pg_advisory_xact_lock(hashtextextended('execution:lk:' || $1::text, 0))",
                    },
                ],
                template_entries=[],
                optional_where_templates=[],
                loaded_catalogs=[],
                exempt_keys={},
                raw_pairs=[],
            )
            acc_lk = reg.compute_inventory_accounting(REPO_ROOT, with_locked_write, inventory_path=inv_path)
            self.assertEqual(acc_lk["locked_writes"], 1)
            self.assertEqual(acc_lk["by_domain"]["execution"]["locked_writes"], 1)
            lk_errs = reg.cutover_gate_errors(acc_lk, ["execution"])
            self.assertTrue(
                any(e.startswith("cutover_gate_locked_writes_nonzero:execution:locked=1:") for e in lk_errs),
                lk_errs,
            )

    def test_card1044_cr_r1_exempt_guards_and_live_deployed_tool_exclusion(self) -> None:
        """Card #1044 CR r1 Mandatory #1 & SA #5 (M4/M5):
        - Live deployed tools (Dockerfile COPY / modal_app.py / ml-controller imports) MUST NOT be exempted.
        - Mutating OFFLINE_TOOL_PREFIXES with `ml-controller/services/` (M4) MUST fail.
        - Mutating D1_ONLY_EXEMPT_FILES with `worker/src/lib/pendingBuyStore.ts` (M5) MUST fail.
        """
        live_tools = reg._collect_live_deployed_tool_files(REPO_ROOT)
        for required_live in (
            "tools/finlab_v4_remote_backfill.py",
            "tools/finlab_macro_context_snapshot.py",
            "tools/finlab_revenue_monthly_release.py",
            "ml-controller/scripts/l4_distribution_refresh_job.py",
        ):
            self.assertIn(required_live, live_tools, f"{required_live} must be detected as live deployed tool")

        res = reg.build_registry(REPO_ROOT)
        self.assertEqual(reg.validate_exempt_configuration(REPO_ROOT, res), [])

        # Card #1044 CR r2 SA #3 (N8 mutation guard): live deployed tool statements MUST appear in
        # `missing` (NOT silently exempted by OFFLINE_TOOL_PREFIXES).
        acc = reg.compute_inventory_accounting(REPO_ROOT, res)
        learning_bucket = acc["by_domain"].get("learning", {})
        learning_missing_keys = {s["statement_key"] for s in learning_bucket.get("missing_statements", ())}
        learning_exempt_keys = {s["statement_key"] for s in learning_bucket.get("exempt_statements", ())}
        self.assertIn(
            "learning:read:1c253391be6d15b7",
            learning_missing_keys,
            "l4_distribution_refresh_job.py (live deployed tool) MUST remain in missing, never exempt",
        )
        self.assertNotIn("learning:read:1c253391be6d15b7", learning_exempt_keys)

        # Card #1044 CR r2: PG_NATIVE_DIRECT_CALLER_PROOFS dynamically verifies pgExecutorForDatabase
        # wiring + live PG16 test file, failing closed to unservable when absent.
        self.assertEqual(len(reg.PG_NATIVE_DIRECT_CALLER_PROOFS), 6)
        sample_proof = reg.PG_NATIVE_DIRECT_CALLER_PROOFS["multi_domain:read:72219b82333d7394"]
        with tempfile.TemporaryDirectory(prefix="sv_1044_pg_direct_") as tmp_s:
            tmp = Path(tmp_s)
            self.assertFalse(reg._verify_pg_native_direct_caller_proof(tmp, sample_proof))
            caller_f = tmp / sample_proof["caller_file"]
            caller_f.parent.mkdir(parents=True, exist_ok=True)
            caller_f.write_text("const pg = pgExecutorForDatabase(db)\nbuildBoundedRetentionSelectPg(src, cols)\n", encoding="utf-8")
            # Missing live test file -> still fail-closed False
            self.assertFalse(reg._verify_pg_native_direct_caller_proof(tmp, sample_proof))
            test_f = tmp / sample_proof["live_test_file"]
            test_f.parent.mkdir(parents=True, exist_ok=True)
            test_f.write_text("// live PG16 proof\n", encoding="utf-8")
            self.assertTrue(reg._verify_pg_native_direct_caller_proof(tmp, sample_proof))
            # Removing pgExecutorForDatabase -> back to fail-closed False
            caller_f.write_text("buildBoundedRetentionSelectPg(src, cols)\n", encoding="utf-8")
            self.assertFalse(reg._verify_pg_native_direct_caller_proof(tmp, sample_proof))

        # M4: adding ml-controller/services/ to OFFLINE_TOOL_PREFIXES must turn RED
        orig_prefixes = reg.OFFLINE_TOOL_PREFIXES
        try:
            reg.OFFLINE_TOOL_PREFIXES = (*orig_prefixes, "ml-controller/services/")
            m4_errs = reg.validate_exempt_configuration(REPO_ROOT, res)
            self.assertTrue(
                any("exempt_live_runtime_prefix:ml-controller/services/" in e for e in m4_errs),
                m4_errs,
            )
        finally:
            reg.OFFLINE_TOOL_PREFIXES = orig_prefixes

        # M5: adding worker/src/lib/pendingBuyStore.ts to D1_ONLY_EXEMPT_FILES must turn RED
        orig_d1 = dict(reg.D1_ONLY_EXEMPT_FILES)
        try:
            reg.D1_ONLY_EXEMPT_FILES["worker/src/lib/pendingBuyStore.ts"] = "d1_only_fake_test"
            m5_errs = reg.validate_exempt_configuration(REPO_ROOT, res)
            self.assertTrue(
                any("pendingBuyStore.ts" in e for e in m5_errs),
                m5_errs,
            )
        finally:
            reg.D1_ONLY_EXEMPT_FILES.clear()
            reg.D1_ONLY_EXEMPT_FILES.update(orig_d1)

    def test_card1044_cr_r1_read_entries_forbid_for_share_or_for_update(self) -> None:
        """Card #1044 CR r1 SQL Mandatory #1: registry read queries must NEVER carry FOR SHARE / FOR UPDATE."""
        for bad_clause in ("FOR SHARE", "FOR UPDATE"):
            bad_pair = reg.RawCatalogPair(
                catalog_module="test_cat.py",
                statement_id=f"paper.test.bad_{bad_clause.replace(' ', '_').lower()}",
                inventory_key=None,
                domain="paper",
                domains=("paper",),
                direction="read",
                file="worker/src/routes/paper.ts",
                symbol="BAD_LOCK_READ",
                d1_sql="SELECT id FROM paper_orders WHERE account_id = ? LIMIT 1",
                pg_sql=f"SELECT id FROM paper.paper_orders WHERE account_id = $1 LIMIT 1 {bad_clause}",
            )
            bad_res = reg.build_registry(REPO_ROOT, extra_pairs=[bad_pair])
            self.assertTrue(
                any("read_entry_forbids_row_lock:paper:" in e for e in bad_res.errors),
                bad_res.errors,
            )

        live_res = reg.build_registry(REPO_ROOT)
        for entry in (*live_res.static_entries, *live_res.template_entries):
            if entry["direction"] == "read":
                pg_text = entry.get("pg_sql") or entry.get("sample_pg_sql") or ""
                self.assertFalse(
                    reg._PG_READ_ROW_LOCK_RE.search(pg_text),
                    f"Read entry {entry.get('statement_ids')} must not contain FOR SHARE/UPDATE: {pg_text}",
                )

    def test_card1044_strip_sql_comments_preserves_quotes_and_ignores_comment_numbers(self) -> None:
        raw = "SELECT '-- 99', '/* 88 */', id FROM t -- ignore 123\n /* ignore 456 */ WHERE n = 14"
        stripped = reg._strip_sql_comments_outside_quotes(raw)
        self.assertIn("'-- 99'", stripped)
        self.assertIn("'/* 88 */'", stripped)
        self.assertNotIn("123", stripped)
        self.assertNotIn("456", stripped)
        pair = reg.RawCatalogPair(
            "cat", "cr.comment_lit", None, "market", ("market",), "read", "f.ts", "P",
            raw,
            "SELECT '-- 99', '/* 88 */', id FROM market.t WHERE n = 14",
        )
        self.assertEqual(
            reg.pg_missing_literals(pair, reg.canonicalize_d1_sql(raw), reg.canonicalize_d1_sql(pair.pg_sql)),
            [],
        )

    def test_live_pg16_dynamic_template_dispatch_if_dsn_configured(self) -> None:
        dsn = os.environ.get("TEST_PG988W2_DSN", "").strip()
        if not dsn:
            self.skipTest("TEST_PG988W2_DSN not set (offline mode)")
        import psycopg

        r = loader.PgSqlRegistry.from_file(
            REPO_ROOT / "ml-controller" / "services" / "generated" / "pg_sql_registry.json"
        )
        with psycopg.connect(dsn, autocommit=True) as conn:
            with conn.cursor() as cur:
                cur.execute("CREATE SCHEMA IF NOT EXISTS research;")
                cur.execute(
                    """
                    CREATE TABLE IF NOT EXISTS research.strategy_backtest_results (
                        candidate_id TEXT NOT NULL,
                        run_id TEXT NOT NULL,
                        decision TEXT
                    );
                    TRUNCATE research.strategy_backtest_results;
                    """
                )
                cur.executemany(
                    "INSERT INTO research.strategy_backtest_results (candidate_id, run_id, decision) VALUES (%s, %s, %s)",
                    [(f"cand_{i}", "run_live", "keep") for i in range(500)],
                )

            with psycopg.RawCursor(conn) as raw_cur:
                for arity in (1, 2, 250, 500):
                    marks = ", ".join("?" for _ in range(arity))
                    d1_sel = f"SELECT candidate_id FROM strategy_backtest_results WHERE candidate_id IN ({marks}) AND run_id = ?"
                    ids = [f"cand_{i}" for i in range(arity)]
                    hit = r.lookup("research", d1_sel, [*ids, "run_live"])
                    raw_cur.execute(hit.pg_sql, list(hit.params or ()))
                    rows = raw_cur.fetchall()
                    self.assertEqual(len(rows), arity)

                    d1_upd = f"UPDATE strategy_backtest_results SET decision = ? WHERE candidate_id IN ({marks}) AND run_id = ?"
                    hit_u = r.lookup("research", d1_upd, [f"upd_{arity}", *ids, "run_live"])
                    raw_cur.execute(hit_u.pg_sql, list(hit_u.params or ()))
                    self.assertEqual(raw_cur.rowcount, arity)


if __name__ == "__main__":
    unittest.main()
