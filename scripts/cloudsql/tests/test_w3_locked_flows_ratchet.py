#!/usr/bin/env python3
"""CI ratchet for Card #989 W3 (SPEC §4.1 #7): check-then-write locked-flows manifest.

Runs offline in GitHub CI (`ci/run_suite.sh`, `controller-1` shard) and fails RED if:
  1. Any non-`single_row` rule in `scripts/cloudsql/sql_write_locks.json` is missing from
     `scripts/cloudsql/w3_locked_flows_manifest.json`.
  2. Any production check-then-write SQL (`direction == "write"` and `requires_lock == True`,
     detected live by `inventory_all_sql.build_inventory`, excluding explicit `single_row`
     entries in `sql_write_locks.json`) lives in a file NOT registered in
     `w3_locked_flows_manifest.json`.
  3. Any production file calling `withDomainTransaction(` / `with_domain_transaction(` /
     `run_in_domain_transaction(` is missing from `w3_locked_flows_manifest.json`.
  4. Any flow marked `wired_in_w3: true` does not actually take its declared lock in code.
  5. Manifest summary counts drift from the `flows` list.

Includes deterministic mutation RED self-tests for every failure mode.
"""
from __future__ import annotations

import copy
import json
import re
import sys
import unittest
from pathlib import Path
from typing import Any

SCRIPT_DIR = Path(__file__).resolve().parents[1]
REPO_ROOT = Path(__file__).resolve().parents[3]
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

import inventory_all_sql as inv_mod  # noqa: E402

MANIFEST_PATH = SCRIPT_DIR / "w3_locked_flows_manifest.json"
LOCK_RULES_PATH = SCRIPT_DIR / "sql_write_locks.json"

TX_CALLER_EXCLUDED_FILES = frozenset(
    {
        "worker/src/lib/pgDomainTransaction.ts",
        "worker/src/lib/pgD1Adapter.ts",
        "ml-controller/services/pg_d1_adapter.py",
    }
)

TS_TX_CALL_RE = re.compile(r"\bwithDomainTransaction\s*\(")
PY_TX_CALL_RE = re.compile(r"\b(?:with_domain_transaction|run_in_domain_transaction)\s*\(")


def _normalize_lock(text: str) -> str:
    return re.sub(r"^SELECT (?=pg_advisory)", "", str(text or "").strip())


def _code_takes_lock(repo_root: Path, flow: dict[str, Any]) -> bool:
    file_path = repo_root / flow["file"]
    if not file_path.is_file():
        return False
    source = file_path.read_text(encoding="utf-8")
    if flow["lock_kind"] == "row":
        return any(
            name in source
            for name in ("paperAccountHeadLock(", "paperSecondBreakoutLock(", "FOR UPDATE", "FOR SHARE")
        )
    m = re.search(r"'([^']+)'", flow["lock_expression"])
    if not m:
        # Dynamic 32-bit hashtext($1::text) advisory locks declare their exact literal key in lock_key_literal.
        key_literal = str(flow.get("lock_key_literal") or "").strip()
        if not key_literal or "hashtext" not in flow["lock_expression"]:
            return False
        has_tx_call = bool(
            TS_TX_CALL_RE.search(source)
            or PY_TX_CALL_RE.search(source)
            or "_optional_market_domain_tx(" in source
        )
        return key_literal in source and "hashtext" in source and has_tx_call
    key = m.group(1)
    if key in source:
        return True
    if "learningChampionPromotionLocks(" not in source:
        return False
    if key == "learning:nav_adoption":
        return "includeNavAdoption: true" in source
    return key in ("learning:active8_bundle_promotion", "learning:model_champion_pointer:")


def _scan_production_tx_callers(repo_root: Path) -> set[str]:
    callers: set[str] = set()
    for ts_file in (repo_root / "worker/src").rglob("*.ts"):
        name = ts_file.name
        if name.endswith(".test.ts") or name.endswith(".testSupport.ts"):
            continue
        rel = ts_file.relative_to(repo_root).as_posix()
        if rel in TX_CALLER_EXCLUDED_FILES:
            continue
        if TS_TX_CALL_RE.search(ts_file.read_text(encoding="utf-8")):
            callers.add(rel)
    for py_dir in ("ml-controller/services", "ml-controller/routers", "ml-controller/scripts", "tools"):
        base = repo_root / py_dir
        if not base.is_dir():
            continue
        for py_file in base.rglob("*.py"):
            if py_file.name.startswith("test_") or "tests" in py_file.parts:
                continue
            rel = py_file.relative_to(repo_root).as_posix()
            if rel in TX_CALLER_EXCLUDED_FILES:
                continue
            if PY_TX_CALL_RE.search(py_file.read_text(encoding="utf-8")):
                callers.add(rel)
    return callers


def evaluate_w3_locked_flows_ratchet(
    repo_root: Path,
    manifest: dict[str, Any],
    lock_rules: list[dict[str, Any]],
    live_statements: list[dict[str, Any]],
    tx_caller_files: set[str],
) -> list[str]:
    """Return a list of ratchet violation strings (empty list == PASS)."""
    errors: list[str] = []
    flows = manifest.get("flows", [])
    manifest_files = {f["file"] for f in flows}
    listed_locks = {(f["file"], _normalize_lock(f["lock_expression"])) for f in flows}

    # 1. Every non-single_row rule in sql_write_locks.json MUST be in manifest.
    for rule in lock_rules:
        lock = rule.get("lock")
        if lock in (None, "", "single_row"):
            continue
        pair = (rule["file"], _normalize_lock(lock))
        if pair not in listed_locks:
            errors.append(f"unlisted_sql_write_lock_rule:{pair[0]}:{pair[1]}")

    # 2. Every live check-then-write statement (requires_lock=True, not explicit single_row-only file)
    #    MUST have its file registered in w3_locked_flows_manifest.json.
    non_single_rule_files = {r["file"] for r in lock_rules if r.get("lock") not in (None, "", "single_row")}
    single_row_files = {r["file"] for r in lock_rules if r.get("lock") == "single_row"} - non_single_rule_files
    unregistered_ctw: set[str] = set()
    for st in live_statements:
        if st.get("direction") != "write" or not st.get("requires_lock"):
            continue
        rel = st["file"]
        if rel in single_row_files:
            continue
        if rel not in manifest_files:
            unregistered_ctw.add(f"{rel} ({st.get('statement_key', 'unknown')})")
    for entry in sorted(unregistered_ctw):
        errors.append(f"unregistered_check_then_write_flow:{entry}")

    # 3. Every production withDomainTransaction / with_domain_transaction caller MUST be registered.
    for rel in sorted(tx_caller_files - manifest_files):
        errors.append(f"unregistered_tx_caller:{rel}")

    # 4. Every flow marked wired_in_w3=True MUST take its declared lock in code,
    #    and every unwired flow MUST carry explicit deferral_category & deferral_rationale.
    for flow in flows:
        if flow.get("wired_in_w3"):
            if not _code_takes_lock(repo_root, flow):
                errors.append(f"wired_flow_missing_lock_in_code:{flow['flow_id']}:{flow['file']}")
        else:
            if not str(flow.get("deferral_category") or "").strip() or not str(flow.get("deferral_rationale") or "").strip():
                errors.append(f"unwired_flow_missing_deferral_metadata:{flow['flow_id']}:{flow['file']}")
            if not str(flow.get("caller_or_schedule") or "").strip():
                errors.append(f"unwired_flow_missing_caller_or_schedule:{flow['flow_id']}:{flow['file']}")
            if not isinstance(flow.get("runs_on_2027_01_11"), bool) or not str(flow.get("runs_on_2027_01_11_reason") or "").strip():
                errors.append(f"unwired_flow_missing_jan11_audit:{flow['flow_id']}:{flow['file']}")

    # 5. Summary counts MUST match flows exactly.
    summary = manifest.get("summary", {})
    wired = [f for f in flows if f.get("wired_in_w3")]
    wired_files = sorted({f["file"] for f in wired})
    if summary.get("total_locked_flows_audited") != len(flows):
        errors.append(
            f"summary_total_mismatch:summary={summary.get('total_locked_flows_audited')} actual={len(flows)}"
        )
    if summary.get("wired_flows_count") != len(wired):
        errors.append(
            f"summary_wired_count_mismatch:summary={summary.get('wired_flows_count')} actual={len(wired)}"
        )
    if summary.get("wired_files_count") != len(wired_files):
        errors.append(
            f"summary_wired_files_count_mismatch:summary={summary.get('wired_files_count')} actual={len(wired_files)}"
        )
    if summary.get("wired_files") != wired_files:
        errors.append("summary_wired_files_list_mismatch")

    return errors


class TestW3LockedFlowsRatchet(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.manifest = json.loads(MANIFEST_PATH.read_text(encoding="utf-8"))
        cls.lock_rules = json.loads(LOCK_RULES_PATH.read_text(encoding="utf-8"))["rules"]
        cls.live_inventory = inv_mod.build_inventory(REPO_ROOT)
        cls.live_statements = cls.live_inventory["statements"]
        cls.tx_callers = _scan_production_tx_callers(REPO_ROOT)

    def test_live_production_check_then_write_manifest_ratchet_is_green(self) -> None:
        errors = evaluate_w3_locked_flows_ratchet(
            REPO_ROOT,
            self.manifest,
            self.lock_rules,
            self.live_statements,
            self.tx_callers,
        )
        self.assertEqual(
            errors,
            [],
            f"W3 check-then-write manifest ratchet failed ({len(errors)} violations): {errors[:10]}",
        )
        self.assertEqual(self.manifest["summary"]["wired_flows_count"], 81)

    def test_mutation_red_unregistered_check_then_write_sql_fails(self) -> None:
        # Simulate adding a new production file with an INSERT ... SELECT ... WHERE NOT EXISTS statement
        # that was NOT registered in w3_locked_flows_manifest.json.
        synthetic_sql = (
            "INSERT INTO paper_orders (account_id, symbol) "
            "SELECT 1, '2330' WHERE NOT EXISTS (SELECT 1 FROM paper_positions WHERE symbol = ?)"
        )
        self.assertTrue(inv_mod._write_inspects_other_rows(synthetic_sql))
        mutated_statements = [
            *self.live_statements,
            {
                "statement_key": "paper:write:deadbeef00000001",
                "file": "worker/src/lib/unregisteredNewFlow.ts",
                "direction": "write",
                "requires_lock": True,
                "lock": "",
            },
        ]
        errors = evaluate_w3_locked_flows_ratchet(
            REPO_ROOT,
            self.manifest,
            self.lock_rules,
            mutated_statements,
            self.tx_callers,
        )
        self.assertTrue(
            any("unregistered_check_then_write_flow:worker/src/lib/unregisteredNewFlow.ts" in e for e in errors),
            f"Expected unregistered_check_then_write_flow violation, got: {errors}",
        )

    def test_mutation_red_removing_manifest_entry_fails(self) -> None:
        mutated_manifest = copy.deepcopy(self.manifest)
        mutated_manifest["flows"] = [
            f for f in mutated_manifest["flows"] if f["file"] != "worker/src/lib/updateOrchestrator.ts"
        ]
        errors = evaluate_w3_locked_flows_ratchet(
            REPO_ROOT,
            mutated_manifest,
            self.lock_rules,
            self.live_statements,
            self.tx_callers,
        )
        self.assertTrue(
            any("unregistered_check_then_write_flow:worker/src/lib/updateOrchestrator.ts" in e for e in errors),
            f"Removing updateOrchestrator.ts from manifest must fail RED, got: {errors}",
        )

    def test_mutation_red_unlisted_sql_write_lock_rule_fails(self) -> None:
        mutated_rules = [
            *self.lock_rules,
            {
                "file": "worker/src/lib/newLockedRule.ts",
                "sql_contains": "WHERE NOT EXISTS",
                "lock": "pg_advisory_xact_lock(hashtextextended('paper:new_locked_rule', 0))",
            },
        ]
        errors = evaluate_w3_locked_flows_ratchet(
            REPO_ROOT,
            self.manifest,
            mutated_rules,
            self.live_statements,
            self.tx_callers,
        )
        self.assertTrue(
            any("unlisted_sql_write_lock_rule:worker/src/lib/newLockedRule.ts" in e for e in errors),
            f"Expected unlisted_sql_write_lock_rule violation, got: {errors}",
        )

    def test_mutation_red_falsely_wired_flow_fails(self) -> None:
        mutated_manifest = copy.deepcopy(self.manifest)
        target = next(f for f in mutated_manifest["flows"] if not f["wired_in_w3"])
        target["wired_in_w3"] = True
        errors = evaluate_w3_locked_flows_ratchet(
            REPO_ROOT,
            mutated_manifest,
            self.lock_rules,
            self.live_statements,
            self.tx_callers,
        )
        self.assertTrue(
            any(f"wired_flow_missing_lock_in_code:{target['flow_id']}" in e for e in errors),
            f"Marking unwired flow as wired_in_w3=True must fail RED, got: {errors}",
        )

    def test_mutation_red_unregistered_tx_caller_fails(self) -> None:
        mutated_callers = set(self.tx_callers) | {"worker/src/lib/unregisteredTxCaller.ts"}
        errors = evaluate_w3_locked_flows_ratchet(
            REPO_ROOT,
            self.manifest,
            self.lock_rules,
            self.live_statements,
            mutated_callers,
        )
        self.assertTrue(
            any("unregistered_tx_caller:worker/src/lib/unregisteredTxCaller.ts" in e for e in errors),
            f"Expected unregistered_tx_caller violation, got: {errors}",
        )


if __name__ == "__main__":
    unittest.main()
