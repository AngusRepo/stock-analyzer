#!/usr/bin/env python3
"""Card #1028 CI Ratchet & Retrospective Verification Suite.

Auto-collected offline in GitHub CI (`ci/run_suite.sh`, `controller-1` shard).

Enforces:
  1. 1-to-1 statement coverage against `scripts/cloudsql/all_sql_inventory.json`
     (every single write SQL statement across Worker + Controller + Tools).
  2. Committed `scripts/cloudsql/per_statement_write_lock_audit.json` matches live
     `audit_per_statement_write_locks.audit_repository()` (zero silent drift).
  3. Daily CI Red Gate: ANY write statement with `runs_daily == True` whose status is NOT
     `verified` FAILS CI RED unless that exact statement is listed with owner + reason in
     `per_statement_write_lock_exemptions.json`. The list may only shrink.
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
import re
import subprocess
import sys
import unittest
from collections import Counter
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

# Every daily statement that is not verified, one entry per statement: {statement_id: {"owner", "reason"}}.
# A whole file, category or domain is never excused: a new unverified daily statement is not listed and fails CI.
EXEMPTIONS_PATH = SCRIPT_DIR / "per_statement_write_lock_exemptions.json"
# The list may only shrink. Lower this number when entries are removed; raising it needs a CR decision.
EXEMPTION_CEILING = 121
# Direct PG-syntax writes bypassed by the SQLite-origin inventory (all 37 audited & resolved in Card #1034; ceiling = 0).
PG_NATIVE_WRITE_CEILING = 0


def load_exemptions() -> dict[str, dict[str, str]]:
    return json.loads(EXEMPTIONS_PATH.read_text(encoding="utf-8-sig"))["exemptions"]


def load_pg_native_exemptions() -> list[dict[str, str]]:
    return json.loads(EXEMPTIONS_PATH.read_text(encoding="utf-8-sig")).get("pg_native_writes_not_audited", [])


def _without_line_numbers(st: dict[str, Any]) -> dict[str, Any]:
    """Moving code up or down is not drift."""
    out = {k: v for k, v in st.items() if k != "line"}
    out["static_detail"] = re.sub(r"\bL\d+\b", "L", st["static_detail"])
    out["missing_paths"] = sorted(re.sub(r"\bL\d+\b", "L", p) for p in st["missing_paths"])
    return out


def evaluate_daily_write_lock_gate(
    audit: dict[str, Any],
    *,
    exemptions: dict[str, dict[str, str]] | None = None,
) -> list[str]:
    """Violations (empty list == PASS): every daily statement that is neither verified nor listed one by one."""
    listed = load_exemptions() if exemptions is None else exemptions
    return [
        f"daily_write_unverified:{st['status']}:{st['domain']}:{st['statement_id']}:"
        f"{st['file']}:{st['line']}:{st['function']}"
        for st in audit.get("statements", [])
        if st.get("runs_daily") and st.get("status") != "verified" and st["statement_id"] not in listed
    ]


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
        live_by_id = {s["statement_id"]: _without_line_numbers(s) for s in self.live_audit["statements"]}
        comm_by_id = {s["statement_id"]: _without_line_numbers(s) for s in self.committed_audit["statements"]}
        self.assertEqual(live_by_id, comm_by_id, "Per-statement audit entries drifted from committed snapshot")

    def test_daily_cutover_write_lock_ci_gate_is_green(self) -> None:
        violations = evaluate_daily_write_lock_gate(self.live_audit)
        self.assertEqual(
            violations,
            [],
            f"Daily write lock CI gate failed RED ({len(violations)} unverified daily statements): {violations[:10]}",
        )
        exemptions = load_exemptions()
        unverified = {
            st["statement_id"] for st in self.live_audit["statements"] if st["runs_daily"] and st["status"] != "verified"
        }
        self.assertEqual(set(exemptions) - unverified, set(), "fixed or removed statements must leave the exemption list")
        self.assertEqual(len(exemptions), EXEMPTION_CEILING, "the exemption list may only shrink (lower the ceiling with it)")
        for sid, entry in exemptions.items():
            self.assertTrue(entry.get("owner") and entry.get("reason"), f"exemption without owner/reason: {sid}")
            self.assertNotEqual(entry.get("owner"), "SA 待分派", f"unassigned SA placeholder left in exemptions: {sid}")

    def test_pg_native_writes_not_audited_tracked_with_owner(self) -> None:
        listed = load_pg_native_exemptions()
        self.assertEqual(
            len(listed),
            PG_NATIVE_WRITE_CEILING,
            "pg_native_writes_not_audited list may only shrink (lower PG_NATIVE_WRITE_CEILING with it)",
        )
        for idx, entry in enumerate(listed):
            self.assertTrue(entry.get("owner") and entry.get("reason"), f"pg_native entry #{idx} missing owner/reason")
            self.assertNotEqual(entry.get("owner"), "SA 待分派", f"unassigned SA placeholder in pg_native entry #{idx}")
        live_counts = Counter(
            (e["file"], e["function"], e["sql_preview"])
            for e in self.live_audit.get("pg_native_writes_not_audited", [])
        )
        listed_counts = Counter((e["file"], e["function"], e["sql_preview"]) for e in listed)
        self.assertEqual(
            live_counts,
            listed_counts,
            "Live pg_native_writes_not_audited drifted from per_statement_write_lock_exemptions.json",
        )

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
        pre_gate = evaluate_daily_write_lock_gate(pre_audit, exemptions={})
        self.assertTrue(any("recommendation_service.py" in v for v in pre_gate))
        self.assertTrue(any("sector_flow_service.py" in v for v in pre_gate))
        self.assertTrue(any("stocks.ts" in v for v in pre_gate))

        post_gate = evaluate_daily_write_lock_gate(post_audit)
        self.assertEqual(post_gate, [])

    def _statuses(self, rel: str, source: str) -> dict[str, dict[str, Any]]:
        audit = audit_mod.audit_repository(
            REPO_ROOT, runtime_evidence_path=RUNTIME_EVIDENCE_PATH, file_overrides={rel: source}, only_files={rel}
        )
        return {st["statement_id"]: st for st in audit["statements"]}

    def _assert_injection_is_red(self, rel: str, extra: str, replace: tuple[str, str] | None = None) -> None:
        source = (REPO_ROOT / rel).read_text(encoding="utf-8-sig")
        if replace:
            self.assertIn(replace[0], source)
            source = source.replace(*replace)
        audit = {"statements": list(self._statuses(rel, source + extra).values())}
        self.assertTrue(evaluate_daily_write_lock_gate(audit), f"unlocked write not caught in {rel}: {extra[:120]}")

    def test_file_without_its_own_flow_must_lock_a_table_other_files_lock(self) -> None:
        self._assert_injection_is_red(
            "worker/src/routes/scheduleReadRoutes.ts",
            "\nexport async function probe(db: any) {\n"
            "  await db.prepare('UPDATE daily_recommendations SET score=0 WHERE date=?').bind('d').run()\n}\n",
        )

    def test_reviewed_single_statement_does_not_excuse_the_rest_of_the_file(self) -> None:
        self._assert_injection_is_red(
            "worker/src/lib/postScreenerContinuation.ts",
            "\nexport async function probe(db: any) {\n  await db.prepare(\"INSERT INTO pipeline_stage_runs (run_id, stage) "
            "SELECT ?, 'x' WHERE NOT EXISTS (SELECT 1 FROM pipeline_stage_runs WHERE stage='x')\").bind('r').run()\n}\n",
        )

    def test_new_paper_write_is_not_excused_by_a_sibling_card(self) -> None:
        self._assert_injection_is_red(
            "worker/src/lib/paperOrderIntent.ts",
            "\nexport async function probe(db: any) {\n"
            "  await db.prepare('UPDATE paper_accounts SET cash=cash-1 WHERE id=?').bind(1).run()\n}\n",
        )

    def test_statement_run_outside_the_lock_is_red_however_it_is_built(self) -> None:
        rec = "ml-controller/services/recommendation_service.py"
        lock = 'with with_domain_transaction("core", [advisory_lock("core", f"core:daily_recommendations:date:{d}")]):'
        imp = "    from services.pg_d1_adapter import advisory_lock, with_domain_transaction\n"
        sql = '"UPDATE daily_recommendations SET score=1 WHERE date=? AND rank=77"'
        for extra in (
            f"\nP_SQL = {sql}\n\ndef p_build(d):\n    return [(P_SQL, [d])]\n\n"
            "def p_run(d):\n    stmts = p_build(d)\n    CORE_D1_CLIENT.batch_execute(stmts)\n",
            f"\ndef p_run(d):\n{imp}    {lock}\n        stmts = [({sql}, [d])]\n    CORE_D1_CLIENT.batch_execute(stmts)\n",
            f"\ndef p_run(d):\n{imp}    {lock.replace('daily_recommendations:date', 'daily_recommendation:date')}\n"
            f"        CORE_D1_CLIENT.execute({sql}, [d])\n",
        ):
            with self.subTest(extra=extra[:60]):
                self._assert_injection_is_red(rec, "\n" + extra)
        self._assert_injection_is_red(
            "worker/src/routes/stocks.ts",
            "\nfunction probeStmt(env: any, id: number) {\n"
            "  return databaseForDataDomain(env, 'core').prepare('UPDATE stocks SET pinned=0 WHERE id=?').bind(id)\n}\n"
            "stocks.put('/:id/probe', async (c) => {\n"
            "  await withDomainTransaction(c.env, 'core', [advisoryLock('core', 'core:stocks:screener_watchlist')], async () => 1)\n"
            "  const s = probeStmt(c.env, 1)\n  await s.run()\n  return c.json({})\n})\n",
        )

    def test_writes_the_inventory_cannot_see_are_red(self) -> None:
        self.assertEqual(self.live_audit["invisible_writes"], [])
        rel = "ml-controller/services/recommendation_service.py"
        source = (REPO_ROOT / rel).read_text(encoding="utf-8-sig")
        for sql in (
            "COPY daily_recommendations (date, symbol) FROM STDIN",
            "TRUNCATE daily_recommendations",
            "WITH d AS (DELETE FROM daily_recommendations WHERE date=? RETURNING symbol) SELECT symbol FROM d",
        ):
            audit = audit_mod.audit_repository(
                REPO_ROOT,
                runtime_evidence_path=None,
                file_overrides={rel: f'{source}\n\ndef probe(cur):\n    cur.execute("{sql}")\n'},
                only_files={rel},
            )
            self.assertEqual(len(audit["invisible_writes"]), 1, sql)

    def test_committed_pg16_evidence_expires_when_the_lock_code_changes(self) -> None:
        self._assert_injection_is_red(
            "ml-controller/services/finlab_canonical_materializer.py",
            "",
            ('with with_domain_transaction("market", [lock]):\n                res = executor(chunk)', "if True:\n                res = executor(chunk)"),
        )

    def test_moving_code_is_not_drift(self) -> None:
        rel = "ml-controller/services/recommendation_service.py"
        source = (REPO_ROOT / rel).read_text(encoding="utf-8-sig")
        moved = self._statuses(rel, source.replace("from __future__", "# moved\n\nfrom __future__", 1))
        committed = {
            s["statement_id"]: _without_line_numbers(s) for s in self.committed_audit["statements"] if s["file"] == rel
        }
        self.assertEqual({k: _without_line_numbers(v) for k, v in moved.items()}, committed)

    def test_card_1034_pg_native_write_mutations_fail_red(self) -> None:
        # 1. Removing with_domain_transaction from backtest_result_store.py MUST drop REPLAY_BACKTEST_INSERT_PG_SQL
        #    back into pg_native_writes_not_audited (CI RED!).
        rel = "ml-controller/services/backtest_result_store.py"
        src = (REPO_ROOT / rel).read_text(encoding="utf-8-sig")
        self.assertIn("with with_domain_transaction(", src)
        unlocked_src = src.replace("with with_domain_transaction(", "if True: # ")
        # Replace the multi-line with header cleanly so Python AST parses:
        unlocked_src = re.sub(
            r"with with_domain_transaction\([\s\S]*?\):",
            "if True:",
            src,
            count=1,
        )
        mut_audit = audit_mod.audit_repository(
            REPO_ROOT, runtime_evidence_path=None, file_overrides={rel: unlocked_src}, only_files={rel}
        )
        self.assertEqual(
            len(mut_audit["pg_native_writes_not_audited"]),
            1,
            f"Removing lock from backtest_result_store.py must fail PG-native audit RED: {mut_audit['pg_native_writes_not_audited']}",
        )

        # 2. Injecting an unaudited direct PG-native write MUST land in pg_native_writes_not_audited (CI RED!).
        injected = src + '\nNEW_ROGUE_PG_SQL = "INSERT INTO research.backtest_results (run_date, strategy) VALUES ($1, $2)"\n'
        rogue_audit = audit_mod.audit_repository(
            REPO_ROOT, runtime_evidence_path=None, file_overrides={rel: injected}, only_files={rel}
        )
        self.assertTrue(
            any("INSERT INTO research.backtest_results (run_date, strategy)" in e["sql_preview"] for e in rogue_audit["pg_native_writes_not_audited"]),
            f"Injected unaudited PG-native write must fail RED: {rogue_audit['pg_native_writes_not_audited']}",
        )

    def test_card_1034_catalog_constant_executed_from_another_file_fails_red(self) -> None:
        owner, caller = "worker/src/lib/updateOrchestrator.ts", "worker/src/lib/twseApi.ts"
        src = (REPO_ROOT / caller).read_text(encoding="utf-8-sig") + (
            "\nimport { SYNC_LEGACY_STOCK_PRICES_UPSERT_PG_SQL } from './updateOrchestrator'\n"
            "export async function rogue(client: any) { await client.query(SYNC_LEGACY_STOCK_PRICES_UPSERT_PG_SQL, [1]) }\n"
        )
        audit = audit_mod.audit_repository(
            REPO_ROOT, runtime_evidence_path=None, file_overrides={caller: src}, only_files={owner, caller}
        )
        self.assertTrue(any("INSERT INTO market.stock_prices" in e["sql_preview"] for e in audit["pg_native_writes_not_audited"]))

    def test_card_1034_reviewed_statement_does_not_excuse_its_neighbours(self) -> None:
        rel = "worker/src/lib/auditJsonArchive.ts"
        src = (REPO_ROOT / rel).read_text(encoding="utf-8-sig")
        anchor = "  const moveRowid = target.mode === 'ref_v2_move'\n  const statements: D1PreparedStatement[] = []\n"
        self.assertEqual(src.count(anchor), 1)
        rogue = (
            "  await db.prepare(\"INSERT INTO sector_taxonomy_snapshot_runs_v1 (snapshot_date, tag_type, status) "
            "SELECT ?, ?, 'ready' WHERE NOT EXISTS (SELECT 1 FROM sector_taxonomy_snapshot_runs_v1 WHERE snapshot_date=?)\")"
            ".bind('a', 'b', 'a').run()\n"
        )
        audit = audit_mod.audit_repository(
            REPO_ROOT, runtime_evidence_path=None, file_overrides={rel: src.replace(anchor, anchor + rogue)}, only_files={rel}
        )
        added = [s for s in audit["statements"] if "sector_taxonomy_snapshot_runs_v1" in s["tables"] and s["function"] == "scrubArchivedRows"]
        self.assertTrue(added and all(s["runs_daily"] and s["status"] != "verified" for s in added), added)


if __name__ == "__main__":
    unittest.main()
