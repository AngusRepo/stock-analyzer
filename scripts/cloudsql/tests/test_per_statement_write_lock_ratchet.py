#!/usr/bin/env python3
"""Card #1028 CI Ratchet & Retrospective Verification Suite.

Auto-collected offline in GitHub CI (`ci/run_suite.sh`, `controller-1` shard).

Enforces:
  1. 1-to-1 statement coverage against `scripts/cloudsql/all_sql_inventory.json`
     (every single write SQL statement across Worker + Controller + Tools).
  2. Committed `scripts/cloudsql/per_statement_write_lock_audit.json` matches live
     `audit_per_statement_write_locks.audit_repository()` (zero silent drift).
  3. Daily CI Red Gate: ANY write statement with `runs_daily == True` on a 1/9
     cutover domain whose status is NOT `verified` (`unproven` or `missing_lock`)
     FAILS CI RED — except explicitly tracked sibling-card items (`#1009` Paper
     trading path, `#1027` external-evidence) and the 5 pre-existing `b31e14068`
     defects surfaced by Card #1028 for Claude triage (listed explicitly by
     `statement_id` so ZERO new daily gaps can ever enter CI!).
  4. Honest Static Uncertainty + PG16 Runtime Merge: dynamic/cross-file writes
     (`finlab_canonical_materializer.py`) are `unproven` without PG16 runtime
     evidence and upgrade to `verified (pg16_runtime)` ONLY with valid `in_tx=True`
     + matching-lock PG16 evidence (never with `lock_satisfied=False`).
  5. Mandatory Requirement #5 Retrospective Verification: proves ALL 3 known bugs
     from PR #992 r2 (`recommendation_service.py`, `sector_flow_service.py`,
     `stocks.ts` remove-stock) are flagged `missing_lock` (CI RED!) on pre-fix
     commit `6bc92ad96`, and `verified` (CI GREEN!) on `b31e14068`/HEAD.
"""
from __future__ import annotations

import copy
import json
import subprocess
import sys
import unittest
from pathlib import Path
from typing import Any

SCRIPT_DIR = Path(__file__).resolve().parents[1]
REPO_ROOT = Path(__file__).resolve().parents[3]
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

import audit_per_statement_write_locks as audit_mod  # noqa: E402

INVENTORY_PATH = SCRIPT_DIR / "all_sql_inventory.json"
COMMITTED_AUDIT_PATH = SCRIPT_DIR / "per_statement_write_lock_audit.json"
RUNTIME_EVIDENCE_PATH = SCRIPT_DIR / "pg16_runtime_lock_evidence.json"

PRE_FIX_COMMIT = "6bc92ad96"

# Domains excluded from the 1/9 PG-only cutover gate: `learning` stays `dual_write_read_d1` on 1/9-1/11.
NON_CUTOVER_DAILY_DOMAINS = frozenset({"learning"})

# Manifest deferral categories explicitly owned by sibling/child cards tracked outside PR #992.
TRACKED_SIBLING_CARD_DEFERRALS = frozenset(
    {
        "card_1009_paper_trading_path",         # Card #1009 (Paper trading path tx pack A)
        "daily_unwired_blocks_market_cutover",  # Card #1027 (materialize_external_evidence_once.py)
        "learning_dual_write_1230",             # Learning dual-write only through 1/11
    }
)

# Pre-existing real daily gaps discovered by Card #1028 on PR #992 r3 (`b31e14068`)
# and reported on Card #1028 for Claude to assign (Card #1028 forbids modifying prod code).
# Removing a fixed item is allowed; adding ANY new daily unverified statement FAILS CI RED.
KNOWN_PREEXISTING_B31E_GAPS_FOR_CLAUDE: dict[str, str] = {
    "core:write:c6d04793923d2c7e": "worker/src/routes/other.ts:2479 alerts.delete('/:id') missing core:alert_rules:user:<userId> lock",
    "ops:write:b0b9a4d49c226866": "worker/src/lib/pipelineStageLease.ts:170 closePipelineExecutionChildRows EXISTS write outside withDomainTransaction",
    "ops:write:12b6390a1dc9d941": "worker/src/lib/schedulerExecutionTickets.ts:537 admitSchedulerChildTicket INSERT OR IGNORE missing ops:scheduler_ticket:<id> lock",
    "market:write:b4b61d51ab427520": "tools/finlab_v4_remote_backfill.py:4554 unreachable fallback d1_exec external_evidence_items outside lock tx",
    "multi_domain:write:ee7ea6e0343c5085": "worker/src/lib/auditJsonArchive.ts:809 dynamic sqlite_sequence retention rewrite (SQLite-only, paused 30d append-only)",
}


def evaluate_daily_write_lock_gate(
    audit: dict[str, Any],
    *,
    allow_tracked_sibling_deferrals: bool = True,
    known_preexisting_gaps: dict[str, str] | None = None,
) -> list[str]:
    """Return CI red-gate violation strings (empty list == PASS).

    Fails RED on ANY `runs_daily == True` statement on a 1/9 cutover domain whose
    `status != "verified"` (`unproven` or `missing_lock`) unless explicitly accounted
    for by a tracked sibling card or known pre-existing gap awaiting assignment.
    """
    gaps = KNOWN_PREEXISTING_B31E_GAPS_FOR_CLAUDE if known_preexisting_gaps is None else known_preexisting_gaps
    violations: list[str] = []
    for st in audit.get("statements", []):
        if not st.get("runs_daily"):
            continue
        if st.get("domain") in NON_CUTOVER_DAILY_DOMAINS:
            continue
        if st.get("status") == "verified":
            continue
        if allow_tracked_sibling_deferrals and any(
            cat in TRACKED_SIBLING_CARD_DEFERRALS for cat in (st.get("deferral_categories") or [])
        ):
            continue
        if st["statement_id"] in gaps:
            continue
        violations.append(
            f"daily_write_unverified:{st['status']}:{st['domain']}:{st['statement_id']}:"
            f"{st['file']}:{st['line']}:{st['function']}"
        )
    return violations


def _load_prefix_source(rel_path: str) -> str | None:
    """Load pre-fix source at commit `6bc92ad96` from git history if available."""
    proc = subprocess.run(
        ["git", "-C", str(REPO_ROOT), "show", f"{PRE_FIX_COMMIT}:{rel_path}"],
        capture_output=True,
        text=True,
    )
    if proc.returncode == 0 and proc.stdout:
        return proc.stdout
    return None


# Faithful minimal pre-fix fallback fixtures ONLY used if git history is a shallow clone without 6bc92ad96.
_FALLBACK_PRE_FIX_STOCKS_TS = """
import { Hono } from 'hono'
import { databaseForDataDomain } from '../lib/dataDomainRegistry'
import { advisoryLock, withDomainTransaction } from '../lib/pgDomainTransaction'

const stocks = new Hono()

stocks.post('/', async (c) => {
  await withDomainTransaction(c.env, 'core', [advisoryLock('core', 'core:stocks:screener_watchlist')], async () => {
    await databaseForDataDomain(c.env, 'core').prepare(
      'INSERT INTO stocks (symbol, name, market, sector) VALUES (?,?,?,?) RETURNING id'
    ).bind('2330', 'TSMC', 'TWSE', 'Tech').first()
  })
  return c.json({ ok: true })
})

stocks.delete('/:id', async (c) => {
  await databaseForDataDomain(c.env, 'core').prepare('UPDATE stocks SET in_current_watchlist=0 WHERE id=?').bind(1).run()
  return c.json({ success: true })
})
"""

_FALLBACK_PRE_FIX_RECOMMENDATION_PY = """
def build_recommendation_update_statements(recommendations, run_date):
    return [("UPDATE daily_recommendations SET score=? WHERE date=? AND stock_id=?", [1.0, run_date, 1])]

def build_filtered_recommendation_update_statements(filtered_symbols, run_date):
    return [("UPDATE daily_recommendations SET signal='HOLD' WHERE date=? AND symbol=?", [run_date, "AAA"])]

def update_recommendations_in_d1(recommendations, run_date):
    statements = build_recommendation_update_statements(recommendations, run_date)
    CORE_D1_CLIENT.batch_execute(statements)
    return len(statements)

def delete_filtered_recommendations(filtered_symbols, run_date):
    statements = build_filtered_recommendation_update_statements(filtered_symbols, run_date)
    CORE_D1_CLIENT.batch_execute(statements)
    return len(statements)

def re_rank_recommendations(run_date):
    from services.pg_d1_adapter import advisory_lock, with_domain_transaction
    with with_domain_transaction("core", [advisory_lock("core", f"core:daily_recommendations:date:{run_date}")]):
        CORE_D1_CLIENT.batch_execute([("UPDATE daily_recommendations SET rank=? WHERE date=? AND stock_id=?", [1, run_date, 1])])
"""

_FALLBACK_PRE_FIX_SECTOR_FLOW_PY = """
def _write_unchanged_taxonomy_receipt(tag_type, as_of_date):
    MARKET_D1_CLIENT.execute(
        "INSERT INTO sector_taxonomy_snapshot_runs_v1 (snapshot_date, tag_type, status) VALUES (?, ?, 'ready')",
        [as_of_date, tag_type],
    )
    return True

def _persist_taxonomy_snapshot(tag_type, as_of_date):
    _write_unchanged_taxonomy_receipt(tag_type, as_of_date)
    MARKET_D1_CLIENT.execute(
        "UPDATE sector_taxonomy_snapshot_runs_v1 SET status='ready' WHERE snapshot_date=? AND tag_type=?",
        [as_of_date, tag_type],
    )

def write_sector_flow_stock_details(as_of_date):
    statements = [("DELETE FROM sector_flow_stocks WHERE date=?", [as_of_date])]
    MARKET_D1_CLIENT.batch_execute(statements)

def write_sector_flow(as_of_date):
    from services.pg_d1_adapter import advisory_lock, with_domain_transaction
    statements = [("DELETE FROM sector_flow WHERE date=? AND classification=?", [as_of_date, "theme"])]
    with with_domain_transaction("market", [advisory_lock("market", "market:finlab_taxonomy_owner:repair", hash_fn="hashtext")]):
        MARKET_D1_CLIENT.batch_execute(statements)
"""


class TestPerStatementWriteLockRatchet(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.live_audit = audit_mod.audit_repository(
            REPO_ROOT, runtime_evidence_path=RUNTIME_EVIDENCE_PATH
        )
        cls.committed_audit = json.loads(COMMITTED_AUDIT_PATH.read_text(encoding="utf-8-sig"))
        cls.inventory = json.loads(INVENTORY_PATH.read_text(encoding="utf-8-sig"))

    def test_1_to_1_write_statement_coverage_matches_all_sql_inventory(self) -> None:
        inv_writes = {
            st["statement_key"] for st in self.inventory["statements"] if st["direction"] == "write"
        }
        aud_writes = {st["statement_id"] for st in self.live_audit["statements"]}
        self.assertEqual(inv_writes - aud_writes, set(), "Missing write statements in per-statement audit")
        self.assertEqual(aud_writes - inv_writes, set(), "Extra write statements in per-statement audit")
        self.assertEqual(len(aud_writes), 972)

    def test_committed_audit_report_matches_live_computation(self) -> None:
        self.assertEqual(
            self.live_audit["summary"],
            self.committed_audit["summary"],
            "per_statement_write_lock_audit.json drifted; regenerate with: "
            "python3 scripts/cloudsql/audit_per_statement_write_locks.py --write",
        )
        self.assertEqual(
            len(self.live_audit["statements"]),
            len(self.committed_audit["statements"]),
        )
        live_by_id = {s["statement_id"]: s for s in self.live_audit["statements"]}
        comm_by_id = {s["statement_id"]: s for s in self.committed_audit["statements"]}
        self.assertEqual(live_by_id, comm_by_id, "Per-statement audit entries drifted from committed snapshot")

    def test_daily_cutover_write_lock_ci_gate_is_green(self) -> None:
        violations = evaluate_daily_write_lock_gate(self.live_audit)
        self.assertEqual(
            violations,
            [],
            f"Daily write lock CI gate failed RED ({len(violations)} unverified daily statements): {violations[:10]}",
        )
        # Ensure our 5 reported pre-existing b31e14068 gaps are genuinely caught if zero-allowlist gate runs
        strict_violations = evaluate_daily_write_lock_gate(self.live_audit, known_preexisting_gaps={})
        self.assertEqual(len(strict_violations), len(KNOWN_PREEXISTING_B31E_GAPS_FOR_CLAUDE))

    def test_mutation_red_daily_unproven_or_missing_lock_fails_ci(self) -> None:
        # 1. Injecting a daily `unproven` statement MUST fail CI RED!
        mutated_unproven = copy.deepcopy(self.live_audit)
        target = next(
            s for s in mutated_unproven["statements"]
            if s["runs_daily"] and s["domain"] == "core" and s["status"] == "verified"
        )
        target["status"] = "unproven"
        target["proof_source"] = "none"
        v_unproven = evaluate_daily_write_lock_gate(mutated_unproven)
        self.assertTrue(
            any(f"daily_write_unverified:unproven:core:{target['statement_id']}" in v for v in v_unproven),
            f"Daily unproven statement must fail CI RED, got: {v_unproven}",
        )

        # 2. Injecting a daily `missing_lock` statement MUST fail CI RED!
        mutated_missing = copy.deepcopy(self.live_audit)
        target2 = next(
            s for s in mutated_missing["statements"]
            if s["runs_daily"] and s["domain"] == "market" and s["status"] == "verified"
        )
        target2["status"] = "missing_lock"
        target2["proof_source"] = "none"
        v_missing = evaluate_daily_write_lock_gate(mutated_missing)
        self.assertTrue(
            any(f"daily_write_unverified:missing_lock:market:{target2['statement_id']}" in v for v in v_missing),
            f"Daily missing_lock statement must fail CI RED, got: {v_missing}",
        )

    def test_honest_static_uncertainty_and_pg16_runtime_upgrade(self) -> None:
        # Without PG16 runtime evidence, finlab_canonical_materializer's 5 dynamic/cross-file
        # taxonomy writes MUST stay `unproven` (NEVER statically faked as verified!).
        static_only = audit_mod.audit_repository(
            REPO_ROOT,
            runtime_evidence_path=None,
            only_files={"ml-controller/services/finlab_canonical_materializer.py"},
        )
        tax_static = [
            s for s in static_only["statements"]
            if s["required_locks"] != ["single_row"]
        ]
        self.assertEqual(len(tax_static), 5)
        for st in tax_static:
            self.assertEqual(st["status"], "unproven", f"Dynamic/cross-file write must be statically unproven: {st}")
            self.assertEqual(st["pg16_runtime_executed"], False)

        # With committed live PG16 runtime evidence, all 5 upgrade to `verified (pg16_runtime)`!
        with_pg16 = audit_mod.audit_repository(
            REPO_ROOT,
            runtime_evidence_path=RUNTIME_EVIDENCE_PATH,
            only_files={"ml-controller/services/finlab_canonical_materializer.py"},
        )
        tax_pg16 = [
            s for s in with_pg16["statements"]
            if s["required_locks"] != ["single_row"]
        ]
        self.assertEqual(len(tax_pg16), 5)
        for st in tax_pg16:
            self.assertEqual(st["status"], "verified")
            self.assertEqual(st["proof_source"], "pg16_runtime")
            self.assertTrue(st["pg16_runtime_executed"])
            self.assertTrue(st["pg16_runtime_lock_verified"])

    def test_failed_runtime_evidence_never_upgrades_unproven_statement(self) -> None:
        executed, verified, _ = audit_mod.match_runtime_evidence(
            stmt_domain="market",
            stmt_sha8="deadbeef",
            stmt_norm_sha8="deadbeef",
            stmt_dyn_pattern="DELETE FROM finlab_taxonomy_tags WHERE symbol=?",
            stmt_norm_sql="DELETE FROM finlab_taxonomy_tags WHERE symbol=?",
            required_locks=["pg_advisory_xact_lock(hashtext($1::text))"],
            required_key_literals={"pg_advisory_xact_lock(hashtext($1::text))": "market:finlab_taxonomy_owner:repair"},
            evidence_records=[
                {
                    "direction": "write",
                    "domain": "market",
                    "sql_sha8": "deadbeef",
                    "normalized_sql_sha8": "deadbeef",
                    "dynamic_pattern": "DELETE FROM finlab_taxonomy_tags WHERE symbol=?",
                    "in_tx": False,
                    "held_locks": [],
                    "lock_satisfied": False,
                    "pg16_verified": True,
                    "test_file": "negative_test.py",
                }
            ],
        )
        self.assertTrue(executed)
        self.assertFalse(verified, "Unlocked PG16 execution (in_tx=False) must NEVER mark statement lock-verified")

    def test_retrospective_catches_all_3_pr992_r2_bugs_on_6bc92ad96_and_passes_on_head(self) -> None:
        """Requirement #5: Prove ALL 3 known bugs from PR #992 r2 are caught `missing_lock` (RED!)
        on pre-fix commit `6bc92ad96` and `verified` (GREEN!) on `b31e14068`/HEAD."""
        targets = {
            "ml-controller/services/recommendation_service.py",
            "ml-controller/services/sector_flow_service.py",
            "worker/src/routes/stocks.ts",
        }
        fallbacks = {
            "ml-controller/services/recommendation_service.py": _FALLBACK_PRE_FIX_RECOMMENDATION_PY,
            "ml-controller/services/sector_flow_service.py": _FALLBACK_PRE_FIX_SECTOR_FLOW_PY,
            "worker/src/routes/stocks.ts": _FALLBACK_PRE_FIX_STOCKS_TS,
        }
        overrides: dict[str, str] = {}
        for rel in targets:
            src = _load_prefix_source(rel)
            overrides[rel] = src if src is not None else fallbacks[rel]

        pre_audit = audit_mod.audit_repository(
            REPO_ROOT,
            runtime_evidence_path=None,
            file_overrides=overrides,
            only_files=targets,
        )
        post_audit = audit_mod.audit_repository(
            REPO_ROOT,
            runtime_evidence_path=RUNTIME_EVIDENCE_PATH,
            only_files=targets,
        )

        # Bug 1: recommendation_service.py (core daily_recommendations writers unlocked on 6bc92ad96)
        pre_rec_core_missing = [
            s for s in pre_audit["statements"]
            if s["file"] == "ml-controller/services/recommendation_service.py"
            and s["domain"] == "core"
            and s["status"] == "missing_lock"
        ]
        pre_rec_fns = {s["function"] for s in pre_rec_core_missing}
        self.assertIn("build_recommendation_update_statements", pre_rec_fns)
        self.assertIn("build_filtered_recommendation_update_statements", pre_rec_fns)

        post_rec_core_unverified = [
            s for s in post_audit["statements"]
            if s["file"] == "ml-controller/services/recommendation_service.py"
            and s["domain"] == "core"
            and s["status"] != "verified"
        ]
        self.assertEqual(post_rec_core_unverified, [])

        # Bug 2: sector_flow_service.py (market taxonomy & stock_details writers unlocked on 6bc92ad96)
        pre_sf_missing = [
            s for s in pre_audit["statements"]
            if s["file"] == "ml-controller/services/sector_flow_service.py"
            and s["domain"] == "market"
            and s["status"] == "missing_lock"
        ]
        pre_sf_fns = {s["function"] for s in pre_sf_missing}
        self.assertIn("_persist_taxonomy_snapshot", pre_sf_fns)
        self.assertIn("_write_unchanged_taxonomy_receipt", pre_sf_fns)
        self.assertIn("write_sector_flow_stock_details", pre_sf_fns)

        post_sf_unverified = [
            s for s in post_audit["statements"]
            if s["file"] == "ml-controller/services/sector_flow_service.py"
            and s["domain"] == "market"
            and s["status"] != "verified"
        ]
        self.assertEqual(post_sf_unverified, [])

        # Bug 3: worker/src/routes/stocks.ts (remove-stock DELETE /:id unlocked while POST / had lock!)
        pre_stocks_missing = [
            s for s in pre_audit["statements"]
            if s["file"] == "worker/src/routes/stocks.ts"
            and s["domain"] == "core"
            and s["status"] == "missing_lock"
        ]
        self.assertEqual([s["function"] for s in pre_stocks_missing], ["route:DELETE /:id"])
        pre_stocks_verified = [
            s for s in pre_audit["statements"]
            if s["file"] == "worker/src/routes/stocks.ts"
            and s["domain"] == "core"
            and s["status"] == "verified"
        ]
        self.assertTrue(
            any(s["function"] == "route:POST /" for s in pre_stocks_verified),
            "Per-statement check must keep POST / verified while flagging DELETE /:id missing_lock",
        )

        post_stocks_unverified = [
            s for s in post_audit["statements"]
            if s["file"] == "worker/src/routes/stocks.ts"
            and s["domain"] == "core"
            and s["status"] != "verified"
        ]
        self.assertEqual(post_stocks_unverified, [])

        # Confirm the CI daily gate goes RED on pre-fix 6bc92ad96 and GREEN on post-fix HEAD!
        pre_gate = evaluate_daily_write_lock_gate(pre_audit, known_preexisting_gaps={})
        self.assertTrue(any("recommendation_service.py" in v for v in pre_gate))
        self.assertTrue(any("sector_flow_service.py" in v for v in pre_gate))
        self.assertTrue(any("stocks.ts" in v for v in pre_gate))

        post_gate = evaluate_daily_write_lock_gate(post_audit, known_preexisting_gaps={})
        self.assertEqual(post_gate, [])


if __name__ == "__main__":
    unittest.main()
