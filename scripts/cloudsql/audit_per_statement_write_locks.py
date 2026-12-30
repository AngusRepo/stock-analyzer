#!/usr/bin/env python3
"""Card #1028: Per-Statement Write Lock Auditor & Runtime PG16 Evidence Merger.

Inspects EVERY SINGLE write SQL statement in the 7-domain SQL inventory
(`scripts/cloudsql/all_sql_inventory.json` + `sql_write_locks.json` +
`w3_locked_flows_manifest.json`) across BOTH Worker (TypeScript) and
Controller/Tools (Python) — at statement granularity, NEVER file granularity.

For every write SQL statement, answers 3 explicit questions:
  1. Which PG lock(s) are required (`required_locks`, or `["single_row"]`)?
  2. Are ALL call paths to that exact statement inside a domain transaction
     holding the required lock(s) (`static_status`: `proven` / `single_row` /
     `unproven` / `missing_lock`, with exact `missing_paths`)?
  3. Has a real PG16 test actually executed this exact statement while holding
     the required lock(s) (`pg16_runtime_executed`, `pg16_runtime_lock_verified`)?

Honest Static Uncertainty Rule:
  - Dynamic SQL templates or cross-file / indirect dispatch that static analysis
    cannot prove with 100% certainty are NEVER marked `verified` statically;
    they are marked `unproven` (`未證實`) unless proven by live PG16 runtime
    lock-execution evidence (`scripts/cloudsql/pg16_runtime_lock_evidence.json`).
  - Any concrete unlocked call path is ALWAYS marked `missing_lock` (`漏鎖`)
    regardless of runtime evidence on other paths.

Known Static-Analysis False-Positive Boundaries (Conservative / Fail-Strict):
  The following two valid coding patterns are intentionally NOT traced by the
  static analyzer and will be flagged as false positives (`missing_lock` or
  `unproven`) rather than silently passed:
  1. Aliased imports of transaction or lock helpers:
     - e.g. Python `from services.pg_d1_adapter import with_domain_transaction as tx`
       or TypeScript `import { withDomainTransaction as tx, advisoryLock as lock } ...`.
     - The static matcher recognizes the canonical helper identifiers
       (`with_domain_transaction`, `run_in_domain_transaction`, `advisory_lock`,
       `withDomainTransaction`, `advisoryLock`). Follow repo convention and import
       them under their canonical names without aliasing.
  2. Helper-generated lock specifications / lock keys:
     - e.g. passing a lock list or lock key constructed by an external/local helper
       function (`locks = build_locks(...)`; `withDomainTransaction(env, dom, makeLocks(), ...)`)
       instead of inline `advisory_lock(...)` / `advisoryLock(...)` expressions at the
       transaction site.
     - The static analyzer does not evaluate arbitrary helper return values into lock
       expressions. Declare lock specs inline at the transaction boundary (or verify
       via live PG16 runtime lock-execution evidence).
"""
from __future__ import annotations

import argparse
import ast
import functools
import hashlib
import json
import re
import sys
from collections import Counter, defaultdict
from dataclasses import dataclass
from pathlib import Path
from typing import Any

SCRIPT_DIR = Path(__file__).resolve().parent
REPO_ROOT = SCRIPT_DIR.parents[1]
ML_CONTROLLER_DIR = REPO_ROOT / "ml-controller"

for _p in (str(SCRIPT_DIR), str(ML_CONTROLLER_DIR)):
    if _p not in sys.path:
        sys.path.insert(0, _p)

import inventory_all_sql as inv_mod  # noqa: E402

SCHEMA_VERSION = "stockvision-cloudsql-per-statement-write-lock-audit-v1"
SPEC_REF = "stockvision-board#1028"

LOCK_RULES_PATH = SCRIPT_DIR / "sql_write_locks.json"
MANIFEST_PATH = SCRIPT_DIR / "w3_locked_flows_manifest.json"
RUNTIME_EVIDENCE_PATH = SCRIPT_DIR / "pg16_runtime_lock_evidence.json"
DEFAULT_OUT_JSON = SCRIPT_DIR / "per_statement_write_lock_audit.json"
DEFAULT_OUT_MD = SCRIPT_DIR / "per_statement_write_lock_audit.md"

# ─── PG009 Whole-Table Co-Owner Locks ────────────────────────────────────────
# Tables where ALL writes inside any file owning that lock MUST acquire the
# shared lock (symmetry rule: concurrent INSERT/UPDATE/DELETE race on the same
# slice/set; e.g. PR #992 r2 bugs in recommendation_service, sector_flow_service,
# stocks.ts, plus core.alert_rules, market.financials, etc.).
WHOLE_TABLE_LOCK_FAMILIES: dict[str, frozenset[str]] = {
    "market:finlab_taxonomy_owner:repair": frozenset(
        {
            "sector_flow",
            "sector_flow_stocks",
            "sector_taxonomy_snapshot_runs_v1",
            "sector_taxonomy_membership_snapshots_v1",
            "sector_flow_pit_generations_v1",
            "finlab_taxonomy_tags",
        }
    ),
    "core:daily_recommendations:date:": frozenset({"daily_recommendations"}),
    "core:stocks:screener_watchlist": frozenset({"stocks"}),
    "core:alert_rules:user:": frozenset({"alert_rules"}),
    "market:financials:": frozenset({"financials"}),
    "market:canonical_trading_restrictions:": frozenset({"canonical_trading_restrictions"}),
    "market:external_evidence_items:upsert": frozenset({"external_evidence_items"}),
    "market:sector_leaders:refresh": frozenset({"sector_leaders"}),
    "market:market_regime_state:": frozenset({"market_regime_state_v1"}),
    "ops:screener_funnel_items:": frozenset({"screener_funnel_items"}),
    "ops:pit_residual_funnel_enrichment:": frozenset({"screener_funnel_items"}),
    "paper:premarket_serving_predictions": frozenset({"premarket_serving_predictions_v1"}),
    "paper.l4_portfolio_head_v1": frozenset(
        {
            "l4_portfolio_head_v1",
            "l4_portfolio_plans_v1",
            "l4_replan_outbox_v1",
            "paper_accounts",
            "paper_orders",
            "paper_positions",
            "paper_settlements",
            "paper_daily_snapshots",
            "paper_p5_rearms_v1",
            "paper_order_intents_v1",
            "paper_order_intents",
            "paper_corporate_actions",
            "paper_daily_plans_v1",
            "paper_swing_state_v1",
            "paper_pending_buys_v1",
            "paper_buy_intents_v1",
            "paper_daily_plan_reviews_v1",
            "paper_daily_plan_heads_v1",
            "paper_intraday_portfolio_risk_v1",
        }
    ),
    "retention_exact_delete:": frozenset({"predictions"}),
    "learning:allocator_ev_snapshot_publish:": frozenset(
        {
            "allocator_ev_feature_snapshot_staging",
            "allocator_ev_feature_snapshots",
        }
    ),
}

# Scoped lock families (apply to check-then-write / sample-matched / guarded-column writes,
# NOT to unrelated single-row fenced lease heartbeats or non-invariant columns).
SCOPED_LOCK_TABLE_HINTS: dict[str, frozenset[str]] = {
    "paper:paper_second_breakout_state_v2": frozenset({"paper_second_breakout_signals_v2"}),
    "paper.paper_second_breakout_state_v2": frozenset({"paper_second_breakout_signals_v2"}),
    "ops:ops_chain_stage_state:": frozenset({"ops_chain_stage_state_v1", "ops_chain_stage_transitions_v1"}),
    "ops:artifact_hard_ref:": frozenset({"artifact_hard_references", "artifact_deletion_claims_v1", "run_artifacts"}),
    "ops:canonical_run_head:": frozenset({"canonical_run_heads", "canonical_run_promotions"}),
    "ops:strategy_learning_stage:": frozenset({"strategy_learning_runs", "pipeline_stage_runs"}),
    "ops:pipeline_execution_stage:": frozenset({"pipeline_stage_runs"}),
    "ops:premarket_event_chain:": frozenset({"pipeline_stage_runs"}),
    "ops:premarket_evidence_stage:": frozenset({"pipeline_stage_runs"}),
    "ops:premarket_readiness_settle:": frozenset({"scheduler_execution_tickets_v1", "pipeline_stage_runs"}),
    "ops:retention_cursor:": frozenset({"data_retention_cursors", "data_retention_run_items", "data_retention_runs"}),
    "ops:scheduler_lock:": frozenset({"scheduler_locks"}),
    "ops:scheduler_ticket:": frozenset({"scheduler_execution_tickets_v1"}),
    "ops:sector_flow_closure:": frozenset({"sector_flow_pit_rebuild_runs_v1"}),
    "ops:workers_ai_debate_budget:": frozenset({"workers_ai_debate_days_v2", "workers_ai_debate_calls_v2"}),
    "ops:observability_event:": frozenset({"observability_events"}),
    "ops:post_verify_receipt:": frozenset({"post_verify_task_receipts_v1"}),
    "ops:maintenance_lease:": frozenset({"maintenance_task_leases"}),
    "execution:risk_audit_backfill:": frozenset({"risk_audit_log"}),
    "core.users": frozenset({"users"}),
    "learning:active8_bundle_promotion": frozenset(
        {
            "model_artifact_registry",
            "model_champion_pointers",
            "model_champion_history",
            "active8_ensemble_artifacts_v1",
            "active8_ensemble_pointer_v1",
            "expected_return_artifact_payloads",
            "strategy_atomic_nav_adoptions_v1",
            "strategy_route_calibration_head_v1",
            "strategy_route_calibration_runs_v1",
        }
    ),
    "learning:model_champion_pointer:": frozenset(
        {
            "model_artifact_registry",
            "model_champion_pointers",
            "model_champion_history",
            "active8_ensemble_artifacts_v1",
            "active8_ensemble_pointer_v1",
            "expected_return_artifact_payloads",
        }
    ),
    "learning:nav_adoption": frozenset(
        {
            "strategy_atomic_nav_adoptions_v1",
            "strategy_spec_registry",
            "strategy_policy_state",
            "strategy_adaptive_policy_history_v2",
            "strategy_learning_head",
            "strategy_route_calibration_head_v1",
            "strategy_route_calibration_runs_v1",
        }
    ),
    "learning:decision_log_released_floor": frozenset({"strategy_decision_log", "strategy_reward_ledger"}),
    "learning:strategy_decision_grid_repair:": frozenset({"strategy_decision_log", "strategy_reward_ledger"}),
    "learning:selection_evidence_run:": frozenset({"selection_reference_snapshots_v1"}),
    "learning:paired_nav_frozen_parts:": frozenset({"paired_nav_cold_objects_v1", "paired_nav_frozen_manifests_v1"}),
    "learning:paired_nav_daily_journal:": frozenset({"paired_nav_daily_journal_v1"}),
    "research:backtest_results:": frozenset({"backtest_results"}),
}

# Files that only run on non-daily schedules / manual admin / offline scripts / research
NON_DAILY_PATH_PREFIXES: tuple[str, ...] = (
    "scripts/",
    "shioaji-research/",
    "worker/scripts/",
    "ml-controller/scripts/",
)

NON_DAILY_EXACT_FILES: frozenset[str] = frozenset(
    {
        "worker/src/lib/dataDomainCutoverCompletion.ts",
        "worker/src/lib/dataDomainFormalCutover.ts",
        "worker/src/lib/retentionColdRestamp.ts",
        "worker/src/lib/learningReleasedDateFloor.ts",
        "worker/src/lib/retentionRunLedger.ts",
        "worker/src/lib/artifactExpiry.ts",
        "worker/src/lib/artifactLifecycle.ts",
        "worker/src/lib/maintenanceLease.ts",
        "worker/src/lib/opbNavPublication.ts",
        "worker/src/lib/opbNavRetirement.ts",
        "worker/src/lib/expectedReturnServingRegistry.ts",
        "worker/src/lib/strategyAtomicNavAdoption.ts",
        "worker/src/lib/strategyRouteNavAdoption.ts",
        "ml-controller/services/model_artifact_registry.py",
        "ml-controller/services/learning_write_outbox.py",
        "tools/repair_finlab_taxonomy_owner.py",
        "tools/finlab_paper_benchmark_backfill.py",
        "tools/finlab_macro_context_snapshot.py",
    }
)

# Specific non-daily functions inside otherwise-daily files (e.g. weekly cleanup inside localMaintenance.ts)
NON_DAILY_FUNCTIONS: frozenset[tuple[str, str]] = frozenset(
    {
        ("worker/src/lib/localMaintenance.ts", "runWeeklyCleanup"),
        ("worker/src/lib/strategyLearning.ts", "rebuildHistoricalStrategyEvidenceV5"),
        ("worker/src/lib/strategyLearning.ts", "repairStrategyDecisionGridRows"),
    }
)

# Card #1034: reviewed statements that never write PG. Keyed by statement id (hash of the SQL), never by
# file or function: any other write added next to them still has to prove its own lock.
NON_DAILY_STATEMENT_IDS: dict[str, str] = {
    # No production caller (only screenerSeedQuality.test.ts); superseded by the locked pruneScreenerSeedRows.
    "core:write:930b9046e7a07090": "no_production_caller",
    "core:write:3a11cf991e375c5d": "no_production_caller",
    # `delete_sql` is a display string in a dry-run GET response.
    "multi_domain:write:4f1e2a0a844f3048": "display_string_never_executed",
    # SQLite-only sqlite_sequence step; scrubArchivedRows throws on PgD1Adapter.
    "multi_domain:write:ee7ea6e0343c5085": "sqlite_only_fail_closed_on_pg",
    # Manual admin tool bound to the legacy D1 database (`env.DB`), never a routed domain database.
    "multi_domain:write:1e1eacbc3ff314e8": "legacy_d1_binding_only",
    "multi_domain:write:a6b46f103198bc2d": "legacy_d1_binding_only",
}

DAILY_WIRED_FILES: frozenset[str] = frozenset(
    {
        "ml-controller/routers/finlab.py",
        "ml-controller/services/allocator_ev_feature_snapshot_backfill.py",
        "ml-controller/services/finlab_canonical_materializer.py",
        "ml-controller/services/recommendation_service.py",
        "ml-controller/services/sector_flow_pit_history.py",
        "ml-controller/services/sector_flow_service.py",
        "ml-controller/services/verify_service.py",
        "ml-controller/services/workers_ai_debate_budget.py",
        "tools/finlab_v4_remote_backfill.py",
        "tools/materialize_external_evidence_once.py",
        "worker/src/lib/allocatorEvFeatureArchive.ts",
        "worker/src/lib/intradayExecutionLease.ts",
        "worker/src/lib/l4PortfolioPlan.ts",
        "worker/src/lib/localMaintenance.ts",
        "worker/src/lib/marketRegimeState.ts",
        "worker/src/lib/marketScreener.ts",
        "worker/src/lib/observabilityEvents.ts",
        "worker/src/lib/paperEntryTasks.ts",
        "worker/src/lib/paperExitTasks.ts",
        "worker/src/lib/paperMarketData.ts",
        "worker/src/lib/paperSecondBreakoutState.ts",
        "worker/src/lib/paperSellTransaction.ts",
        "worker/src/lib/pipelineBatchProgress.ts",
        "worker/src/lib/pipelineL3SealAcceptance.ts",
        "worker/src/lib/pipelineProgress.ts",
        "worker/src/lib/pipelineStageLease.ts",
        "worker/src/lib/pitResidualFunnelEnrichment.ts",
        "worker/src/lib/postVerifyTaskCheckpoint.ts",
        "worker/src/lib/premarketEventChain.ts",
        "worker/src/lib/premarketEvidenceStage.ts",
        "worker/src/lib/premarketReadinessTickets.ts",
        "worker/src/lib/riskAudit.ts",
        "worker/src/lib/schedulerExecutionTickets.ts",
        "worker/src/lib/sectorCorrelation.ts",
        "worker/src/lib/strategyLearning.ts",
        "worker/src/lib/strategyLearningRunState.ts",
        "worker/src/lib/tradingRestrictions.ts",
        "worker/src/lib/updateOrchestrator.ts",
        "worker/src/routes/auth.ts",
        "worker/src/routes/other.ts",
        "worker/src/routes/paper.ts",
        "worker/src/routes/stocks.ts",
    }
)

_DYNAMIC_LIST_RE = re.compile(r"\(\s*\?(?:\s*,\s*\?)+\s*\)")
_DYNAMIC_TUPLES_RE = re.compile(r"\(\?\+\)(?:\s*,\s*\(\?\+\))+")
_ADVISORY_EXT_RE = re.compile(r"hashtextextended\s*\(\s*'([^']+)'\s*(\|\|)?", re.IGNORECASE)
_ADVISORY_HASH32_RE = re.compile(r"pg_advisory_xact_lock\s*\(\s*hashtext\s*\(", re.IGNORECASE)
_ROW_LOCK_TABLE_RE = re.compile(r"\bFROM\s+([a-zA-Z_][a-zA-Z0-9_.]*)", re.IGNORECASE)
_ROW_LOCK_FOR_UPDATE_RE = re.compile(r"\bFOR\s+(?:NO\s+KEY\s+)?UPDATE\b", re.IGNORECASE)
_ROW_LOCK_FOR_SHARE_RE = re.compile(r"\bFOR\s+(?:KEY\s+)?SHARE\b", re.IGNORECASE)


def sql_sha8(sql: str) -> str:
    return hashlib.sha256(str(sql or "").encode("utf-8")).hexdigest()[:8]


def normalize_dynamic_sql_pattern(sql: str) -> str:
    collapsed = " ".join(str(sql or "").strip().split())
    collapsed = _DYNAMIC_LIST_RE.sub("(?+)", collapsed)
    return _DYNAMIC_TUPLES_RE.sub("(?+)+", collapsed)


def normalize_lock_expr(text: str) -> str:
    return re.sub(r"^SELECT\s+(?=pg_advisory)", "", str(text or "").strip(), flags=re.IGNORECASE)


# Writes the SQL inventory cannot see (it reads them as SELECT, or not as SQL at all).
_INVISIBLE_WRITE_RE = re.compile(
    r"""(["'`])\s*(?:COPY\s+[\w."]+[^"'`]{0,400}?\bFROM\s+STDIN\b|TRUNCATE\s+(?:TABLE\s+)?[a-z_][\w.]*\s*(?:;|\1)|(?-i:MERGE)\s+INTO\s+\w+"""
    r"""|WITH\b[^"'`]{0,2000}?\bAS\s*(?:(?:NOT\s+)?MATERIALIZED\s*)?\(\s*(?:INSERT\s+INTO|UPDATE|DELETE\s+FROM)\b)""",
    re.IGNORECASE,
)


def _strip_leading_sql_comments(raw_sql: str) -> str:
    return re.sub(r"^\s*(?:--[^\n]*(?:\n|$)\s*)+", "", raw_sql).strip()


@dataclass(frozen=True)
class HeldLockSpec:
    kind: str  # "advisory" | "row"
    domain: str
    key: str
    key_is_prefix: bool = False
    hash_fn: str = "hashtextextended"
    sql: str = ""
    lock_tag: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "kind": self.kind,
            "domain": self.domain,
            "key": self.key,
            "key_is_prefix": self.key_is_prefix,
            "hash_fn": self.hash_fn,
            "sql": self.sql,
            "lock_tag": self.lock_tag,
        }


def lock_satisfies_requirement(
    held_locks: list[HeldLockSpec],
    required_lock: str,
    required_key_literal: str = "",
) -> bool:
    """Exact parity with pgD1Adapter.ts::isRequiredLockHeld + strict hashtext literal key check."""
    req = normalize_lock_expr(required_lock)
    if not req or req.lower() == "single_row":
        return True
    if req == "UNDECLARED_CHECK_THEN_WRITE_LOCK":
        return False

    ext_m = _ADVISORY_EXT_RE.search(req)
    if ext_m:
        literal = ext_m.group(1)
        is_prefix = bool(ext_m.group(2))
        for h in held_locks:
            if h.kind != "advisory":
                continue
            if h.hash_fn and h.hash_fn != "hashtextextended":
                continue
            if is_prefix:
                if h.key.startswith(literal) or (h.key_is_prefix and literal.startswith(h.key)):
                    return True
            else:
                if h.key == literal and not h.key_is_prefix:
                    return True
        return False

    if _ADVISORY_HASH32_RE.search(req):
        for h in held_locks:
            if h.kind != "advisory" or not h.key:
                continue
            if required_key_literal:
                if h.key == required_key_literal or h.key.startswith(required_key_literal):
                    return True
            else:
                return True
        return False

    tbl_m = _ROW_LOCK_TABLE_RE.search(req)
    req_upd = bool(_ROW_LOCK_FOR_UPDATE_RE.search(req))
    req_shr = bool(_ROW_LOCK_FOR_SHARE_RE.search(req))
    if tbl_m and (req_upd or req_shr):
        req_tbl = tbl_m.group(1).lower()
        for h in held_locks:
            if h.kind != "row" or not h.sql:
                continue
            ht_m = _ROW_LOCK_TABLE_RE.search(h.sql)
            if not ht_m:
                continue
            ht = ht_m.group(1).lower()
            if not (ht == req_tbl or ht.endswith(f".{req_tbl}") or req_tbl.endswith(f".{ht}")):
                continue
            h_upd = bool(_ROW_LOCK_FOR_UPDATE_RE.search(h.sql))
            h_shr = bool(_ROW_LOCK_FOR_SHARE_RE.search(h.sql))
            if req_upd and h_upd:
                return True
            if not req_upd and (h_upd or h_shr):
                return True
        return False

    req_l = req.lower()
    for h in held_locks:
        if h.lock_tag.lower() == req_l or h.key.lower() == req_l or h.sql.strip().lower() == req_l:
            return True
    return False


def all_required_locks_satisfied(
    held_locks: list[HeldLockSpec],
    required_locks: list[str],
    required_key_literals: dict[str, str],
) -> bool:
    for req in required_locks:
        if not lock_satisfies_requirement(held_locks, req, required_key_literals.get(req, "")):
            return False
    return True


def _flow_lock_family_key(flow: dict[str, Any]) -> str:
    lock_expr = normalize_lock_expr(flow.get("lock_expression") or "")
    key_lit = str(flow.get("lock_key_literal") or "")
    if key_lit:
        return key_lit
    ext_m = _ADVISORY_EXT_RE.search(lock_expr)
    if ext_m:
        return ext_m.group(1)
    tbl_m = _ROW_LOCK_TABLE_RE.search(lock_expr)
    if tbl_m:
        return tbl_m.group(1).lower()
    return ""


def _write_requires_cross_row_lock(norm_sql: str) -> bool:
    """True if write SQL inspects other rows/tables (EXISTS, NOT EXISTS, SELECT subquery,
    or 1-arg aggregate SUM/COUNT/AVG/MIN/MAX — excluding SQLite 2-arg scalar MAX(a, b)/MIN(a, b))."""
    no_str = re.sub(r"'(?:''|[^'])*'", "''", norm_sql)
    if re.search(r"\b(?:NOT\s+)?EXISTS\s*\(", no_str, re.IGNORECASE):
        return True
    if re.search(r"\bSELECT\b", no_str, re.IGNORECASE):
        return True
    if re.search(r"\b(?:SUM|COUNT|AVG)\s*\(", no_str, re.IGNORECASE):
        return True
    # Distinguish 1-arg aggregate MIN(x)/MAX(x) from SQLite 2-arg scalar MAX(0, x)/MIN(a, b)
    for m in re.finditer(r"\b(?:MIN|MAX)\s*\(", no_str, re.IGNORECASE):
        close = _find_matching_delim(no_str, m.end() - 1, "(", ")")
        if close > 0:
            inner = no_str[m.end() : close]
            if "," not in inner:
                return True
    return False


def _flow_matches_statement(
    flow: dict[str, Any],
    norm_sql: str,
    stmt_tables: set[str],
    inv_requires_lock: bool,
    all_known_tables: set[str],
    direct_held_locks: list[HeldLockSpec],
) -> bool:
    """Precisely decide whether manifest `flow` governs this specific write statement.

    Distinguishes:
      1. PG009 whole-table co-owner locks (ALL writes to the table in the file must hold it),
      2. Exact `sample_sql_contains` match,
      3. Check-then-write SQL (`inv_requires_lock == True`) touching the flow's tables,
      4. Statements already wrapped in a transaction taking this flow's lock.
    Avoids false-positively forcing scoped check-then-write locks onto unrelated single-row
    PK lease heartbeats or unrelated columns (e.g. `UPDATE users SET last_login=...`).
    """
    sample = inv_mod._normalize_sql_whitespace(str(flow.get("sample_sql_contains") or ""))
    if sample and sample.lower() in norm_sql.lower():
        return True

    fam_key = _flow_lock_family_key(flow)
    # 1. Whole-table PG009 co-owner lock family -> EVERY write touching those tables MUST hold it!
    whole_tables = WHOLE_TABLE_LOCK_FAMILIES.get(fam_key)
    if whole_tables and (stmt_tables & whole_tables):
        return True

    # 2. Special invariant-column check: core.users approval_status transitions
    if fam_key == "core.users" and "users" in stmt_tables:
        return "approval_status" in norm_sql.lower() and norm_sql.upper().lstrip().startswith("UPDATE")

    # 3. Scoped flow tables: applies if statement itself is check-then-write (`inv_requires_lock`)
    #    OR directly holds that flow's lock in code (verifies lock consistency).
    if fam_key == "ops:pipeline_execution_stage:" and "pipeline_stage_runs" in stmt_tables:
        if "pipeline_execution" not in norm_sql.lower():
            lock_expr = normalize_lock_expr(flow.get("lock_expression") or "")
            key_lit = str(flow.get("lock_key_literal") or "")
            return bool(direct_held_locks and lock_satisfies_requirement(direct_held_locks, lock_expr, key_lit))
    if fam_key == "ops:strategy_learning_stage:" and "pipeline_stage_runs" in stmt_tables:
        if "pipeline_execution" in norm_sql.lower() and "strategy_learning" not in norm_sql.lower():
            lock_expr = normalize_lock_expr(flow.get("lock_expression") or "")
            key_lit = str(flow.get("lock_key_literal") or "")
            return bool(direct_held_locks and lock_satisfies_requirement(direct_held_locks, lock_expr, key_lit))

    scoped_tables: set[str] = set()
    if fam_key in SCOPED_LOCK_TABLE_HINTS:
        scoped_tables.update(SCOPED_LOCK_TABLE_HINTS[fam_key])
    for tok in re.findall(r"\b[a-z_][a-z0-9_]*\b", sample.lower()):
        if tok in all_known_tables:
            scoped_tables.add(tok)

    if stmt_tables & scoped_tables:
        if inv_requires_lock:
            return True
        lock_expr = normalize_lock_expr(flow.get("lock_expression") or "")
        key_lit = str(flow.get("lock_key_literal") or "")
        if direct_held_locks and lock_satisfies_requirement(direct_held_locks, lock_expr, key_lit):
            return True

    return False


# ─── Python AST Per-Statement Extractor & Call-Graph Lock Analyzer ───────────

@dataclass
class PySqlOccurrence:
    inv_function: str
    true_function: str
    line: int
    raw_sql: str
    norm_sql: str
    node: ast.AST
    const_name: str | None = None
    local_var: str | None = None


def _eval_py_str_expr(node: ast.AST, str_consts: dict[str, str]) -> tuple[str, bool]:
    if isinstance(node, ast.Constant) and isinstance(node.value, str):
        return node.value, False
    if isinstance(node, ast.Name) and node.id in str_consts:
        return str_consts[node.id], False
    if isinstance(node, ast.JoinedStr):
        prefix_parts: list[str] = []
        has_expr = False
        for v in node.values:
            if isinstance(v, ast.Constant) and isinstance(v.value, str):
                if not has_expr:
                    prefix_parts.append(v.value)
            else:
                has_expr = True
        return "".join(prefix_parts), has_expr
    if isinstance(node, ast.BinOp) and isinstance(node.op, ast.Add):
        l_txt, l_pre = _eval_py_str_expr(node.left, str_consts)
        r_txt, r_pre = _eval_py_str_expr(node.right, str_consts)
        if l_pre:
            return l_txt, True
        return l_txt + r_txt, r_pre
    return "", True


def _extract_py_lock_from_call(
    call: ast.Call,
    str_consts: dict[str, str],
) -> list[HeldLockSpec]:
    fn_name = ""
    if isinstance(call.func, ast.Name):
        fn_name = call.func.id
    elif isinstance(call.func, ast.Attribute):
        fn_name = call.func.attr

    if fn_name == "advisory_lock":
        domain = ""
        key = ""
        key_is_prefix = False
        hash_fn = "hashtextextended"
        if len(call.args) >= 1:
            domain, _ = _eval_py_str_expr(call.args[0], str_consts)
        if len(call.args) >= 2:
            key, key_is_prefix = _eval_py_str_expr(call.args[1], str_consts)
        for kw in call.keywords:
            if kw.arg == "domain":
                domain, _ = _eval_py_str_expr(kw.value, str_consts)
            elif kw.arg == "key":
                key, key_is_prefix = _eval_py_str_expr(kw.value, str_consts)
            elif kw.arg == "hash_fn":
                hash_fn, _ = _eval_py_str_expr(kw.value, str_consts)
        return [HeldLockSpec(kind="advisory", domain=domain, key=key, key_is_prefix=key_is_prefix, hash_fn=hash_fn)]

    if fn_name == "row_lock":
        domain = ""
        key = ""
        sql = ""
        if len(call.args) >= 1:
            domain, _ = _eval_py_str_expr(call.args[0], str_consts)
        if len(call.args) >= 2:
            key, _ = _eval_py_str_expr(call.args[1], str_consts)
        if len(call.args) >= 3:
            sql, _ = _eval_py_str_expr(call.args[2], str_consts)
        for kw in call.keywords:
            if kw.arg == "domain":
                domain, _ = _eval_py_str_expr(kw.value, str_consts)
            elif kw.arg == "key":
                key, _ = _eval_py_str_expr(kw.value, str_consts)
            elif kw.arg == "sql":
                sql, _ = _eval_py_str_expr(kw.value, str_consts)
        return [HeldLockSpec(kind="row", domain=domain, key=key, sql=sql)]

    return []


def _extract_py_locks_from_expr(
    expr: ast.AST,
    str_consts: dict[str, str],
    local_lock_vars: dict[str, list[HeldLockSpec]],
) -> list[HeldLockSpec]:
    if isinstance(expr, ast.Name):
        return list(local_lock_vars.get(expr.id, []))
    if isinstance(expr, (ast.List, ast.Tuple, ast.Set)):
        out: list[HeldLockSpec] = []
        for elt in expr.elts:
            if isinstance(elt, ast.Starred):
                out.extend(_extract_py_locks_from_expr(elt.value, str_consts, local_lock_vars))
            else:
                out.extend(_extract_py_locks_from_expr(elt, str_consts, local_lock_vars))
        return out
    if isinstance(expr, (ast.ListComp, ast.GeneratorExp)):
        return _extract_py_locks_from_expr(expr.elt, str_consts, local_lock_vars)
    if isinstance(expr, ast.Call):
        return _extract_py_lock_from_call(expr, str_consts)
    return []


_PY_EXEC_ATTR_NAMES = frozenset(
    {"execute", "batch_execute", "executemany", "query", "query_one", "execute_write", "run"}
)
_PY_EXEC_FUNC_NAMES = frozenset(
    {
        "execute_pg_query",
        "execute_d1_sql",
        "d1_exec",
        "d1_batch_exec",
        "d1_batch",
        "p_writer",
        "routed_execute",
        "routed_batch_execute",
        "routed_atomic_batch_execute",
        "routed_async_execute_bool",
        "writer",
        "learning_writer",
        "paper_writer",
        "batch_writer",
        "_execute_taxonomy_statements",
        "_batch_execute_chunked",
    }
)


def _is_py_sql_exec_call(node: ast.Call) -> bool:
    if isinstance(node.func, ast.Attribute) and node.func.attr in _PY_EXEC_ATTR_NAMES:
        return True
    if isinstance(node.func, ast.Name) and (
        node.func.id in _PY_EXEC_FUNC_NAMES
        or node.func.id.endswith(("_writer", "_exec", "_batch_exec", "_execute"))
    ):
        return True
    return False


def _ast_names_in(node: ast.AST) -> set[str]:
    return {sub.id for sub in ast.walk(node) if isinstance(sub, ast.Name)}


class PyFileAnalyzer:
    """AST-based per-statement write lock analyzer for a single Python file."""

    def __init__(self, rel_path: str, source: str) -> None:
        self.rel_path = rel_path
        self.source = source
        self.tree = ast.parse(source, filename=rel_path)
        self.str_consts: dict[str, str] = {}
        self.tx_helper_defs: dict[str, tuple[str, list[HeldLockSpec], dict[str, str]]] = {}
        self.locked_exec_helpers: dict[str, tuple[str, list[HeldLockSpec], dict[str, str]]] = {}
        self.functions: dict[str, ast.FunctionDef | ast.AsyncFunctionDef] = {}
        self.func_calls: dict[str, list[tuple[str, list[HeldLockSpec], int]]] = defaultdict(list)
        self.func_executes_sql: dict[str, bool] = {}
        self.const_refs: dict[str, list[tuple[str, list[HeldLockSpec], int]]] = defaultdict(list)
        self.const_aliases: dict[str, set[str]] = defaultdict(set)
        self.sql_occurrences: list[PySqlOccurrence] = []
        self.occ_direct_locks: dict[int, list[HeldLockSpec]] = {}
        self._analyze()

    def _collect_str_consts(self, nodes: list[ast.stmt], target: dict[str, str]) -> None:
        for st in nodes:
            if isinstance(st, ast.Assign) and len(st.targets) == 1 and isinstance(st.targets[0], ast.Name):
                val, is_pre = _eval_py_str_expr(st.value, target)
                if val and not is_pre:
                    target[st.targets[0].id] = val
            elif isinstance(st, ast.AnnAssign) and isinstance(st.target, ast.Name) and st.value is not None:
                val, is_pre = _eval_py_str_expr(st.value, target)
                if val and not is_pre:
                    target[st.target.id] = val

    def _collect_local_lock_vars(
        self,
        fn_node: ast.AST,
        local_strs: dict[str, str],
    ) -> dict[str, list[HeldLockSpec]]:
        lock_vars: dict[str, list[HeldLockSpec]] = defaultdict(list)
        for node in ast.walk(fn_node):
            if isinstance(node, ast.Assign) and len(node.targets) == 1 and isinstance(node.targets[0], ast.Name):
                locks = _extract_py_locks_from_expr(node.value, local_strs, lock_vars)
                if locks:
                    lock_vars[node.targets[0].id].extend(locks)
            elif isinstance(node, ast.AnnAssign) and isinstance(node.target, ast.Name) and node.value is not None:
                locks = _extract_py_locks_from_expr(node.value, local_strs, lock_vars)
                if locks:
                    lock_vars[node.target.id].extend(locks)
            elif (
                isinstance(node, ast.Call)
                and isinstance(node.func, ast.Attribute)
                and node.func.attr in ("append", "extend")
                and isinstance(node.func.value, ast.Name)
                and node.args
            ):
                locks = _extract_py_locks_from_expr(node.args[0], local_strs, lock_vars)
                if locks:
                    lock_vars[node.func.value.id].extend(locks)
        return dict(lock_vars)

    def _resolve_tx_call(
        self,
        call: ast.Call,
        local_strs: dict[str, str],
        local_lock_vars: dict[str, list[HeldLockSpec]],
    ) -> tuple[str, list[HeldLockSpec]] | None:
        fn_name = ""
        if isinstance(call.func, ast.Name):
            fn_name = call.func.id
        elif isinstance(call.func, ast.Attribute):
            fn_name = call.func.attr

        if fn_name in ("with_domain_transaction", "run_in_domain_transaction"):
            domain = ""
            locks: list[HeldLockSpec] = []
            if len(call.args) >= 1:
                domain, _ = _eval_py_str_expr(call.args[0], local_strs)
            if len(call.args) >= 2:
                locks = _extract_py_locks_from_expr(call.args[1], local_strs, local_lock_vars)
            for kw in call.keywords:
                if kw.arg == "domain":
                    domain, _ = _eval_py_str_expr(kw.value, local_strs)
                elif kw.arg == "locks":
                    locks = _extract_py_locks_from_expr(kw.value, local_strs, local_lock_vars)
            return domain, locks

        if fn_name in self.tx_helper_defs:
            h_dom, h_locks, param_bindings = self.tx_helper_defs[fn_name]
            if param_bindings:
                bound_vals: dict[str, tuple[str, bool]] = {}
                for kw in call.keywords:
                    if kw.arg:
                        bound_vals[kw.arg] = _eval_py_str_expr(kw.value, local_strs)
                key_param = param_bindings.get("key_param", "")
                hash_param = param_bindings.get("hash_param", "")
                key, key_pre = bound_vals.get(key_param, ("", True))
                hash_fn = bound_vals.get(hash_param, ("hashtextextended", False))[0] or "hashtextextended"
                if key:
                    return h_dom, [
                        HeldLockSpec(
                            kind="advisory",
                            domain=h_dom,
                            key=key,
                            key_is_prefix=key_pre,
                            hash_fn=hash_fn,
                        )
                    ]
            return h_dom, list(h_locks)
        return None

    def _discover_tx_helpers(self) -> None:
        for node in self.tree.body:
            if not isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
                continue
            local_strs = dict(self.str_consts)
            self._collect_str_consts(node.body, local_strs)
            local_locks = self._collect_local_lock_vars(node, local_strs)
            for sub in ast.walk(node):
                if isinstance(sub, ast.Return) and isinstance(sub.value, ast.Call):
                    res = self._resolve_tx_call(sub.value, local_strs, local_locks)
                    if res is not None:
                        dom, locks = res
                        param_bindings: dict[str, str] = {}
                        arg_names = {a.arg for a in node.args.args + node.args.kwonlyargs}
                        for inner in ast.walk(sub.value):
                            if isinstance(inner, ast.Call) and (
                                (isinstance(inner.func, ast.Name) and inner.func.id == "advisory_lock")
                                or (isinstance(inner.func, ast.Attribute) and inner.func.attr == "advisory_lock")
                            ):
                                if len(inner.args) >= 2 and isinstance(inner.args[1], ast.Name) and inner.args[1].id in arg_names:
                                    param_bindings["key_param"] = inner.args[1].id
                                for kw in inner.keywords:
                                    if kw.arg == "hash_fn" and isinstance(kw.value, ast.Name) and kw.value.id in arg_names:
                                        param_bindings["hash_param"] = kw.value.id
                        self.tx_helper_defs[node.name] = (dom, locks, param_bindings)
                        break

        # Also discover local locked-batch executor helpers whose own body executes statements
        # inside `with with_domain_transaction(...)` or `with _optional_market_domain_tx(...)`
        # (e.g. `_run_locked_market_chunks`, `_execute_bounded_market_statements`).
        for node in self.tree.body:
            if not isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
                continue
            if node.name in self.tx_helper_defs:
                continue
            local_strs = dict(self.str_consts)
            self._collect_str_consts(node.body, local_strs)
            local_locks = self._collect_local_lock_vars(node, local_strs)
            arg_names = {a.arg for a in node.args.args + node.args.kwonlyargs}
            for sub in ast.walk(node):
                if isinstance(sub, (ast.With, ast.AsyncWith)):
                    for item in sub.items:
                        if isinstance(item.context_expr, ast.Call):
                            res = self._resolve_tx_call(item.context_expr, local_strs, local_locks)
                            if res is not None:
                                dom, locks = res
                                param_bindings: dict[str, str] = {}
                                # Check if the inner tx call forwards kw params like lock_key/hash_fn
                                for kw in item.context_expr.keywords:
                                    if kw.arg == "lock_key" and isinstance(kw.value, ast.Name) and kw.value.id in arg_names:
                                        param_bindings["key_param"] = kw.value.id
                                    if kw.arg == "hash_fn" and isinstance(kw.value, ast.Name) and kw.value.id in arg_names:
                                        param_bindings["hash_param"] = kw.value.id
                                self.locked_exec_helpers[node.name] = (dom, locks, param_bindings)
                                break
                    if node.name in self.locked_exec_helpers:
                        break

    def _analyze(self) -> None:
        self._collect_str_consts(self.tree.body, self.str_consts)
        self._discover_tx_helpers()

        # Map AST node id -> owning variable name (for module constants AND local vars like `statements`, `sql`, `batch_sql`)
        sql_assign_map: dict[int, str] = {}
        local_var_map: dict[int, str] = {}

        def index_var_targets(st: ast.AST, top_level: bool = False) -> None:
            if isinstance(st, ast.Assign) and len(st.targets) == 1 and isinstance(st.targets[0], ast.Name):
                var = st.targets[0].id
                if top_level:
                    sql_assign_map[id(st.value)] = var
                for sub in ast.walk(st.value):
                    if isinstance(sub, (ast.Constant, ast.JoinedStr, ast.BinOp)):
                        local_var_map[id(sub)] = var
            elif isinstance(st, ast.AnnAssign) and isinstance(st.target, ast.Name) and st.value is not None:
                var = st.target.id
                if top_level:
                    sql_assign_map[id(st.value)] = var
                for sub in ast.walk(st.value):
                    if isinstance(sub, (ast.Constant, ast.JoinedStr, ast.BinOp)):
                        local_var_map[id(sub)] = var
            elif (
                isinstance(st, ast.Expr)
                and isinstance(st.value, ast.Call)
                and isinstance(st.value.func, ast.Attribute)
                and st.value.func.attr in ("append", "extend")
                and isinstance(st.value.func.value, ast.Name)
            ):
                var = st.value.func.value.id
                for arg in st.value.args:
                    for sub in ast.walk(arg):
                        if isinstance(sub, (ast.Constant, ast.JoinedStr, ast.BinOp)):
                            local_var_map[id(sub)] = var

        for st in self.tree.body:
            index_var_targets(st, top_level=True)
            if isinstance(st, ast.Assign) and len(st.targets) == 1 and isinstance(st.targets[0], ast.Name):
                wrapper_name = st.targets[0].id
                for sub in ast.walk(st.value):
                    if isinstance(sub, ast.Name) and sub.id in self.str_consts and sub.id != wrapper_name:
                        self.const_aliases[wrapper_name].add(sub.id)
        for node in ast.walk(self.tree):
            if isinstance(node, (ast.Assign, ast.AnnAssign, ast.Expr)):
                index_var_targets(node, top_level=False)

        visited_ids: set[int] = set()
        for node in ast.walk(self.tree):
            if isinstance(node, (ast.Module, ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
                if (
                    node.body
                    and isinstance(node.body[0], ast.Expr)
                    and isinstance(node.body[0].value, ast.Constant)
                    and isinstance(node.body[0].value.value, str)
                ):
                    visited_ids.add(id(node.body[0]))
                    visited_ids.add(id(node.body[0].value))

        def walk_block(
            node: ast.AST,
            scope: list[str],
            held_locks: list[HeldLockSpec],
            local_strs: dict[str, str],
            local_lock_vars: dict[str, list[HeldLockSpec]],
        ) -> None:
            if id(node) in visited_ids:
                return

            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
                new_scope = [*scope, node.name]
                self.functions[node.name] = node
                fn_strs = dict(local_strs)
                self._collect_str_consts(node.body, fn_strs)
                fn_lock_vars = self._collect_local_lock_vars(node, fn_strs)
                execs = any(
                    isinstance(sub, ast.Call)
                    and (
                        _is_py_sql_exec_call(sub)
                        or (isinstance(sub.func, ast.Name) and sub.func.id in self.locked_exec_helpers)
                    )
                    for sub in ast.walk(node)
                )
                self.func_executes_sql[node.name] = execs
                for st in node.body:
                    walk_block(st, new_scope, [], fn_strs, fn_lock_vars)
                return

            if isinstance(node, ast.ClassDef):
                new_scope = [*scope, node.name]
                for st in node.body:
                    walk_block(st, new_scope, held_locks, local_strs, local_lock_vars)
                return

            if isinstance(node, ast.keyword) and node.arg == "pg_sql":
                true_fn_kw = scope[-1] if scope else "<module>"
                for sub in ast.walk(node.value):
                    if true_fn_kw != "<module>" and isinstance(sub, ast.Name):
                        if sub.id in self.str_consts:
                            self.const_refs[sub.id].append((true_fn_kw, list(held_locks), getattr(sub, "lineno", 0)))
                        for aliased in self.const_aliases.get(sub.id, ()):
                            self.const_refs[aliased].append((true_fn_kw, list(held_locks), getattr(sub, "lineno", 0)))
                    visited_ids.add(id(sub))
                return

            if isinstance(node, ast.Assign) and len(node.targets) == 1 and isinstance(node.targets[0], ast.Name):
                if node.targets[0].id.startswith("_PG_") or node.targets[0].id.startswith("PG_"):
                    for sub in ast.walk(node.value):
                        visited_ids.add(id(sub))
                    return

            if isinstance(node, (ast.With, ast.AsyncWith)):
                added_locks: list[HeldLockSpec] = []
                for item in node.items:
                    if isinstance(item.context_expr, ast.Call):
                        res = self._resolve_tx_call(item.context_expr, local_strs, local_lock_vars)
                        if res is not None:
                            added_locks.extend(res[1])
                new_locks = [*held_locks, *added_locks]
                for st in node.body:
                    walk_block(st, scope, new_locks, local_strs, local_lock_vars)
                return

            inv_fn = ".".join(scope) if scope else "<module>"
            true_fn = scope[-1] if scope else "<module>"

            if isinstance(node, ast.Call):
                callee = ""
                if isinstance(node.func, ast.Name):
                    callee = node.func.id
                elif isinstance(node.func, ast.Attribute):
                    callee = node.func.attr
                if callee and true_fn != "<module>":
                    self.func_calls[callee].append((true_fn, list(held_locks), getattr(node, "lineno", 0)))
                if callee == "run_in_domain_transaction" and len(node.args) >= 3:
                    res = self._resolve_tx_call(node, local_strs, local_lock_vars)
                    cb = node.args[2]
                    if res is not None and isinstance(cb, ast.Name):
                        self.func_calls[cb.id].append((true_fn, [*held_locks, *res[1]], getattr(node, "lineno", 0)))

            if isinstance(node, ast.Name) and true_fn != "<module>":
                if node.id in self.str_consts:
                    self.const_refs[node.id].append((true_fn, list(held_locks), getattr(node, "lineno", 0)))
                for aliased in self.const_aliases.get(node.id, ()):
                    self.const_refs[aliased].append((true_fn, list(held_locks), getattr(node, "lineno", 0)))

            if isinstance(node, (ast.Constant, ast.JoinedStr, ast.BinOp)):
                flat = inv_mod._flatten_py_expr(node)
                if flat is not None:
                    for sub in ast.walk(node):
                        visited_ids.add(id(sub))
                    if inv_mod._looks_like_sql(flat):
                        norm = inv_mod._normalize_sql_whitespace(flat)
                        occ = PySqlOccurrence(
                            inv_function=inv_fn,
                            true_function=true_fn,
                            line=getattr(node, "lineno", 0),
                            raw_sql=flat,
                            norm_sql=norm,
                            node=node,
                            const_name=sql_assign_map.get(id(node)),
                            local_var=local_var_map.get(id(node)),
                        )
                        self.sql_occurrences.append(occ)
                        self.occ_direct_locks[id(node)] = list(held_locks)
                    return

            for child in ast.iter_child_nodes(node):
                walk_block(child, scope, held_locks, local_strs, local_lock_vars)

        for st in self.tree.body:
            walk_block(st, [], [], dict(self.str_consts), {})

    def _trace_local_var_execution_in_fn(
        self,
        fn_name: str,
        seed_var: str,
        required_locks: list[str],
        required_key_literals: dict[str, str],
    ) -> tuple[str, list[str]] | None:
        """Trace intra-function deferred SQL variable (`sql` / `statements` / `batch_sql`) through
        derived variables (`chunk`, `batch`) to every execution site inside `fn_name`."""
        node = self.functions.get(fn_name)
        if node is None:
            return None
        local_strs = dict(self.str_consts)
        self._collect_str_consts(node.body, local_strs)
        local_lock_vars = self._collect_local_lock_vars(node, local_strs)

        # Fixed-point propagation of local variables derived from `seed_var`
        # (e.g. `insert_sql` -> `chunk.append((insert_sql, ...))` -> `batch_execute(chunk)`).
        # Skip scalar metrics like `inserted = len(batch_statements)` so count vars never taint unrelated SQL!
        def _is_non_sql_scalar_expr(expr: ast.AST) -> bool:
            return (
                isinstance(expr, ast.Call)
                and isinstance(expr.func, ast.Name)
                and expr.func.id in ("len", "int", "float", "bool", "str", "sum", "max", "min")
            )

        tracked: set[str] = {seed_var}
        changed = True
        while changed:
            changed = False
            for sub in ast.walk(node):
                if isinstance(sub, ast.Assign) and len(sub.targets) == 1 and isinstance(sub.targets[0], ast.Name):
                    if not _is_non_sql_scalar_expr(sub.value) and (_ast_names_in(sub.value) & tracked) and sub.targets[0].id not in tracked:
                        tracked.add(sub.targets[0].id)
                        changed = True
                elif isinstance(sub, ast.AnnAssign) and isinstance(sub.target, ast.Name) and sub.value is not None:
                    if not _is_non_sql_scalar_expr(sub.value) and (_ast_names_in(sub.value) & tracked) and sub.target.id not in tracked:
                        tracked.add(sub.target.id)
                        changed = True
                elif (
                    isinstance(sub, ast.Call)
                    and isinstance(sub.func, ast.Attribute)
                    and sub.func.attr in ("append", "extend")
                    and isinstance(sub.func.value, ast.Name)
                    and any(_ast_names_in(a) & tracked for a in sub.args)
                ):
                    if sub.func.value.id not in tracked:
                        tracked.add(sub.func.value.id)
                        changed = True
                elif isinstance(sub, ast.For) and isinstance(sub.target, ast.Name):
                    if _ast_names_in(sub.iter) & tracked and sub.target.id not in tracked:
                        tracked.add(sub.target.id)
                        changed = True

        exec_hits: list[tuple[int, bool]] = []

        def _call_is_exec_or_locked_helper(call: ast.Call) -> tuple[bool, list[HeldLockSpec]]:
            if isinstance(call.func, ast.Name) and call.func.id in self.locked_exec_helpers:
                h_dom, h_locks, p_bind = self.locked_exec_helpers[call.func.id]
                if p_bind:
                    bound: dict[str, tuple[str, bool]] = {}
                    for kw in call.keywords:
                        if kw.arg:
                            bound[kw.arg] = _eval_py_str_expr(kw.value, local_strs)
                    key, kpre = bound.get(p_bind.get("key_param", ""), ("", True))
                    hfn = bound.get(p_bind.get("hash_param", ""), ("hashtextextended", False))[0] or "hashtextextended"
                    if key:
                        return True, [HeldLockSpec(kind="advisory", domain=h_dom, key=key, key_is_prefix=kpre, hash_fn=hfn)]
                return True, list(h_locks)
            return _is_py_sql_exec_call(call), []

        def walk_fn(st: ast.AST, held: list[HeldLockSpec]) -> None:
            if isinstance(st, (ast.With, ast.AsyncWith)):
                added: list[HeldLockSpec] = []
                for item in st.items:
                    if isinstance(item.context_expr, ast.Call):
                        res = self._resolve_tx_call(item.context_expr, local_strs, local_lock_vars)
                        if res is not None:
                            added.extend(res[1])
                for body_st in st.body:
                    walk_fn(body_st, [*held, *added])
                return
            if isinstance(st, ast.Call):
                is_exec, helper_locks = _call_is_exec_or_locked_helper(st)
                if is_exec:
                    arg_names: set[str] = set()
                    for a in st.args:
                        arg_names.update(_ast_names_in(a))
                    for kw in st.keywords:
                        arg_names.update(_ast_names_in(kw.value))
                    if arg_names & tracked:
                        ok = all_required_locks_satisfied([*held, *helper_locks], required_locks, required_key_literals)
                        exec_hits.append((getattr(st, "lineno", 0), ok))
            for ch in ast.iter_child_nodes(st):
                walk_fn(ch, held)

        for body_st in node.body:
            walk_fn(body_st, [])

        if not exec_hits:
            return None
        missing = [
            f"{self.rel_path}:L{ln}:{fn_name} (deferred `{seed_var}` executed without required lock)"
            for ln, ok in exec_hits
            if not ok
        ]
        if missing:
            return "missing_lock", missing
        return "proven", []

    def prove_statement_locks(
        self,
        occ: PySqlOccurrence,
        required_locks: list[str],
        required_key_literals: dict[str, str],
        is_dynamic_table: bool,
    ) -> tuple[str, list[str], str]:
        if is_dynamic_table:
            return "unproven", [], "dynamic_table_template_requires_pg16_runtime"

        direct_locks = self.occ_direct_locks.get(id(occ.node), [])
        if direct_locks and all_required_locks_satisfied(direct_locks, required_locks, required_key_literals):
            ran = (
                self._trace_local_var_execution_in_fn(occ.true_function, occ.local_var, required_locks, required_key_literals)
                if occ.local_var
                else None
            )
            if ran is not None and ran[0] == "missing_lock":
                return "missing_lock", sorted(set(ran[1])), f"built_in_tx_executed_outside:{occ.true_function}:{occ.local_var}"
            return "proven", [], f"direct_with_domain_transaction:{occ.true_function}:L{occ.line}"

        # Case A: Module-level SQL constant
        if occ.true_function == "<module>":
            if not occ.const_name:
                return "unproven", [], "module_level_anonymous_sql"
            refs = self.const_refs.get(occ.const_name, [])
            if not refs:
                return "unproven", [], f"module_const_unreferenced_locally:{occ.const_name}"
            missing: list[str] = []
            for caller_fn, locks_at_ref, ref_line in refs:
                if not self.func_executes_sql.get(caller_fn, False):
                    if all_required_locks_satisfied(locks_at_ref, required_locks, required_key_literals):
                        continue
                    # The function only builds the statement: every function that runs it must hold the lock.
                    builder_callers = self.func_calls.get(caller_fn, [])
                    if not builder_callers:
                        return "unproven", [], f"module_const_builder_no_local_callers:{occ.const_name}->{caller_fn}"
                    for exec_fn, locks_at_call, call_line in builder_callers:
                        if all_required_locks_satisfied(locks_at_call, required_locks, required_key_literals):
                            continue
                        b_status, b_missing = self._check_builder_caller_exec_locked(
                            exec_fn, caller_fn, required_locks, required_key_literals
                        )
                        if b_status == "missing_lock":
                            missing.extend(b_missing)
                        elif b_status != "proven":
                            return "unproven", [], f"module_const_builder_unproven:{exec_fn}:L{call_line}->{caller_fn}"
                    continue
                if all_required_locks_satisfied(locks_at_ref, required_locks, required_key_literals):
                    continue
                sub_status, sub_missing = self._prove_function_callers(
                    caller_fn, required_locks, required_key_literals, seen={caller_fn}
                )
                if sub_status == "missing_lock":
                    missing.extend(sub_missing)
                elif sub_status == "unproven":
                    return "unproven", [], f"const_ref_indirect:{occ.const_name}->{caller_fn}:L{ref_line}"
            if missing:
                return "missing_lock", sorted(set(missing)), "module_const_executed_unlocked"
            return "proven", [], f"module_const_all_exec_sites_locked:{occ.const_name}"

        fn = occ.true_function
        is_executor = self.func_executes_sql.get(fn, True)
        callers = self.func_calls.get(fn, [])

        # Case B: Intra-function deferred SQL variable (e.g. `statements = [("DELETE ...", ...)]`
        # followed by `with with_domain_transaction(...): CLIENT.batch_execute(statements)`).
        if is_executor and occ.local_var:
            deferred = self._trace_local_var_execution_in_fn(
                fn, occ.local_var, required_locks, required_key_literals
            )
            if deferred is not None:
                d_status, d_missing = deferred
                if d_status == "proven":
                    return "proven", [], f"deferred_local_var_locked:{fn}:{occ.local_var}"
                # Before declaring missing_lock, check if `fn` is a private helper called exclusively under lock
                if fn.startswith("_") and callers:
                    sub_s, sub_m = self._prove_function_callers(
                        fn, required_locks, required_key_literals, seen={fn}
                    )
                    if sub_s == "proven":
                        return "proven", [], f"private_helper_all_callers_locked:{fn}"
                return "missing_lock", sorted(set(d_missing)), f"deferred_local_var_unlocked:{fn}:{occ.local_var}"

        # Case C: Pure SQL-builder function (e.g. `build_recommendation_update_statements`,
        # `_taxonomy_owner_snapshot_cleanup_statements`, `_snapshot_staging_statement`)
        if not is_executor:
            if not callers:
                return "unproven", [], f"sql_builder_no_local_callers:{fn}"
            missing_paths: list[str] = []
            proven_any = False
            for caller_fn, locks_at_call, call_line in callers:
                if all_required_locks_satisfied(locks_at_call, required_locks, required_key_literals):
                    proven_any = True
                    continue
                caller_status, caller_missing = self._check_builder_caller_exec_locked(
                    caller_fn, fn, required_locks, required_key_literals
                )
                if caller_status == "proven":
                    proven_any = True
                elif caller_status == "missing_lock":
                    missing_paths.extend(caller_missing)
                else:
                    return "unproven", [], f"builder_caller_unproven:{caller_fn}:L{call_line}->{fn}"
            if missing_paths:
                return "missing_lock", sorted(set(missing_paths)), f"builder_executed_unlocked:{fn}"
            if proven_any:
                return "proven", [], f"builder_all_callers_locked:{fn}"
            return "unproven", [], f"builder_no_verified_exec:{fn}"

        # Case D: Private helper executor called exclusively under lock
        if fn.startswith("_") and callers:
            sub_status, sub_missing = self._prove_function_callers(
                fn, required_locks, required_key_literals, seen={fn}
            )
            if sub_status == "proven":
                return "proven", [], f"private_helper_all_callers_locked:{fn}"
            if sub_status == "missing_lock":
                return "missing_lock", sorted(set(sub_missing)), f"private_helper_unlocked_caller:{fn}"
            return "unproven", [], f"private_helper_callers_unproven:{fn}"

        path = f"{self.rel_path}:L{occ.line}:{fn} (outside required lock tx)"
        return "missing_lock", [path], f"unlocked_direct_write:{fn}:L{occ.line}"

    def _prove_function_callers(
        self,
        fn_name: str,
        required_locks: list[str],
        required_key_literals: dict[str, str],
        seen: set[str],
    ) -> tuple[str, list[str]]:
        callers = self.func_calls.get(fn_name, [])
        if not callers:
            return "missing_lock", [f"{self.rel_path}:{fn_name} (no locked caller)"]
        missing: list[str] = []
        for caller_fn, locks_at_call, call_line in callers:
            if all_required_locks_satisfied(locks_at_call, required_locks, required_key_literals):
                continue
            if caller_fn in seen:
                return "unproven", []
            if caller_fn.startswith("_") and self.func_calls.get(caller_fn):
                sub_s, sub_m = self._prove_function_callers(
                    caller_fn, required_locks, required_key_literals, seen | {caller_fn}
                )
                if sub_s == "missing_lock":
                    missing.extend(f"{m} -> {fn_name}:L{call_line}" for m in sub_m)
                elif sub_s == "unproven":
                    return "unproven", []
            else:
                missing.append(f"{self.rel_path}:L{call_line}:{caller_fn} -> {fn_name} (missing lock)")
        if missing:
            return "missing_lock", missing
        return "proven", []

    def _check_builder_caller_exec_locked(
        self,
        caller_fn: str,
        builder_fn: str,
        required_locks: list[str],
        required_key_literals: dict[str, str],
    ) -> tuple[str, list[str]]:
        node = self.functions.get(caller_fn)
        if node is None:
            return "unproven", []
        local_strs = dict(self.str_consts)
        self._collect_str_consts(node.body, local_strs)
        local_lock_vars = self._collect_local_lock_vars(node, local_strs)

        stmt_vars: set[str] = set()
        for sub in ast.walk(node):
            if isinstance(sub, ast.Assign) and isinstance(sub.value, ast.Call):
                if isinstance(sub.value.func, ast.Name) and sub.value.func.id == builder_fn:
                    for t in sub.targets:
                        if isinstance(t, ast.Name):
                            stmt_vars.add(t.id)
                        elif isinstance(t, (ast.Tuple, ast.List)):
                            for elt in t.elts:
                                if isinstance(elt, ast.Name):
                                    stmt_vars.add(elt.id)
            elif isinstance(sub, ast.AnnAssign) and isinstance(sub.value, ast.Call):
                if isinstance(sub.value.func, ast.Name) and sub.value.func.id == builder_fn:
                    if isinstance(sub.target, ast.Name):
                        stmt_vars.add(sub.target.id)
            elif (
                isinstance(sub, ast.Assign)
                and len(sub.targets) == 1
                and isinstance(sub.targets[0], ast.Name)
                and any(
                    isinstance(c, ast.Call) and isinstance(c.func, ast.Name) and c.func.id == builder_fn
                    for c in ast.walk(sub.value)
                )
            ):
                stmt_vars.add(sub.targets[0].id)
            elif (
                isinstance(sub, ast.Call)
                and isinstance(sub.func, ast.Attribute)
                and sub.func.attr in ("append", "extend")
                and isinstance(sub.func.value, ast.Name)
                and sub.args
                and any(
                    isinstance(c, ast.Call) and isinstance(c.func, ast.Name) and c.func.id == builder_fn
                    for c in ast.walk(sub.args[0])
                )
            ):
                stmt_vars.add(sub.func.value.id)

        if stmt_vars:
            # Propagate derived local variables inside `caller_fn`
            missing_all: list[str] = []
            proven_any = False
            for var in sorted(stmt_vars):
                traced = self._trace_local_var_execution_in_fn(
                    caller_fn, var, required_locks, required_key_literals
                )
                if traced is None:
                    continue
                t_status, t_missing = traced
                if t_status == "proven":
                    proven_any = True
                else:
                    missing_all.extend(
                        f"{self.rel_path}:{caller_fn} -> {builder_fn} ({m})" for m in t_missing
                    )
            if missing_all:
                return "missing_lock", sorted(set(missing_all))
            if proven_any:
                return "proven", []

        # Direct call inside exec (e.g. `writer([builder_fn(...)])`) or locked helper (e.g. `execute_taxonomy_guarded_statements(...)`)
        exec_hits: list[tuple[int, bool]] = []

        def _caller_exec_info(call: ast.Call) -> tuple[bool, list[HeldLockSpec]]:
            if isinstance(call.func, ast.Name) and call.func.id in self.locked_exec_helpers:
                h_dom, h_locks, p_bind = self.locked_exec_helpers[call.func.id]
                if p_bind:
                    bound: dict[str, tuple[str, bool]] = {}
                    for kw in call.keywords:
                        if kw.arg:
                            bound[kw.arg] = _eval_py_str_expr(kw.value, local_strs)
                    key, kpre = bound.get(p_bind.get("key_param", ""), ("", True))
                    hfn = bound.get(p_bind.get("hash_param", ""), ("hashtextextended", False))[0] or "hashtextextended"
                    if key:
                        return True, [HeldLockSpec(kind="advisory", domain=h_dom, key=key, key_is_prefix=kpre, hash_fn=hfn)]
                return True, list(h_locks)
            return _is_py_sql_exec_call(call), []

        def walk_caller(st: ast.AST, held: list[HeldLockSpec]) -> None:
            if isinstance(st, (ast.With, ast.AsyncWith)):
                added: list[HeldLockSpec] = []
                for item in st.items:
                    if isinstance(item.context_expr, ast.Call):
                        res = self._resolve_tx_call(item.context_expr, local_strs, local_lock_vars)
                        if res is not None:
                            added.extend(res[1])
                for body_st in st.body:
                    walk_caller(body_st, [*held, *added])
                return
            if isinstance(st, ast.Call):
                is_exec, helper_locks = _caller_exec_info(st)
                if is_exec:
                    calls_builder = any(
                        isinstance(c, ast.Call) and isinstance(c.func, ast.Name) and c.func.id == builder_fn
                        for a in st.args
                        for c in ast.walk(a)
                    )
                    if calls_builder:
                        ok = all_required_locks_satisfied([*held, *helper_locks], required_locks, required_key_literals)
                        exec_hits.append((getattr(st, "lineno", 0), ok))
            for ch in ast.iter_child_nodes(st):
                walk_caller(ch, held)

        for body_st in node.body:
            walk_caller(body_st, [])

        if exec_hits:
            missing = [
                f"{self.rel_path}:L{ln}:{caller_fn} -> {builder_fn} (executed without required lock)"
                for ln, ok in exec_hits
                if not ok
            ]
            return ("missing_lock", missing) if missing else ("proven", [])

        if not self.func_executes_sql.get(caller_fn, False):
            # Public SQL-builder with no local callers (cross-file SQL builder like
            # `finlab_canonical_materializer.build_d1_upsert_statements` -> called from `tools/`):
            # cannot be statically proven or disproven locally -> mark honest `unproven`!
            if not caller_fn.startswith("_") and not self.func_calls.get(caller_fn):
                return "unproven", []
            return self._prove_function_callers(caller_fn, required_locks, required_key_literals, {caller_fn})
        return "unproven", []


# ─── TypeScript Token/Brace Per-Statement Lock Analyzer ──────────────────────

@dataclass
class TsSqlOccurrence:
    inv_function: str
    true_function: str
    line: int
    start_pos: int
    end_pos: int
    raw_sql: str
    norm_sql: str
    assigned_var: str | None = None
    module_const: str | None = None


@dataclass
class TsScope:
    name: str
    start_pos: int
    end_pos: int
    exported: bool = False
    is_route: bool = False


@dataclass
class TsTxSpan:
    domain: str
    held_locks: list[HeldLockSpec]
    cb_start: int
    cb_end: int
    call_line: int


def _ts_strip_comments_preserve_len(src: str) -> str:
    out = list(src)
    n = len(src)
    i = 0
    while i < n:
        ch = src[i]
        if ch in ("'", '"'):
            quote = ch
            i += 1
            while i < n:
                if src[i] == "\\":
                    i += 2
                    continue
                if src[i] == quote:
                    i += 1
                    break
                i += 1
            continue
        if ch == "`":
            i += 1
            depth = 0
            while i < n:
                if src[i] == "\\":
                    i += 2
                    continue
                if src[i] == "`" and depth == 0:
                    i += 1
                    break
                if src[i] == "$" and i + 1 < n and src[i + 1] == "{":
                    depth += 1
                    i += 2
                    continue
                if src[i] == "}" and depth > 0:
                    depth -= 1
                    i += 1
                    continue
                i += 1
            continue
        if ch == "/" and i + 1 < n and src[i + 1] == "/":
            while i < n and src[i] != "\n":
                out[i] = " "
                i += 1
            continue
        if ch == "/" and i + 1 < n and src[i + 1] == "*":
            out[i] = " "
            out[i + 1] = " "
            i += 2
            while i < n:
                if src[i] == "*" and i + 1 < n and src[i + 1] == "/":
                    out[i] = " "
                    out[i + 1] = " "
                    i += 2
                    break
                if src[i] != "\n":
                    out[i] = " "
                i += 1
            continue
        i += 1
    return "".join(out)


def _find_matching_delim(src: str, open_pos: int, open_ch: str, close_ch: str) -> int:
    n = len(src)
    depth = 0
    i = open_pos
    while i < n:
        ch = src[i]
        if ch in ("'", '"'):
            q = ch
            i += 1
            while i < n:
                if src[i] == "\\":
                    i += 2
                    continue
                if src[i] == q:
                    i += 1
                    break
                i += 1
            continue
        if ch == "`":
            i += 1
            tdepth = 0
            while i < n:
                if src[i] == "\\":
                    i += 2
                    continue
                if src[i] == "`" and tdepth == 0:
                    i += 1
                    break
                if src[i] == "$" and i + 1 < n and src[i + 1] == "{":
                    tdepth += 1
                    i += 2
                    continue
                if src[i] == "}" and tdepth > 0:
                    tdepth -= 1
                    i += 1
                    continue
                i += 1
            continue
        if ch == open_ch:
            depth += 1
        elif ch == close_ch:
            depth -= 1
            if depth == 0:
                return i
        i += 1
    return -1


def _split_top_level_args(arg_str: str, base_offset: int) -> list[tuple[str, int, int]]:
    args: list[tuple[str, int, int]] = []
    n = len(arg_str)
    i = 0
    start = 0
    p_depth = b_depth = s_depth = 0
    while i < n:
        ch = arg_str[i]
        if ch in ("'", '"'):
            q = ch
            i += 1
            while i < n:
                if arg_str[i] == "\\":
                    i += 2
                    continue
                if arg_str[i] == q:
                    i += 1
                    break
                i += 1
            continue
        if ch == "`":
            i += 1
            tdepth = 0
            while i < n:
                if arg_str[i] == "\\":
                    i += 2
                    continue
                if arg_str[i] == "`" and tdepth == 0:
                    i += 1
                    break
                if arg_str[i] == "$" and i + 1 < n and arg_str[i + 1] == "{":
                    tdepth += 1
                    i += 2
                    continue
                if arg_str[i] == "}" and tdepth > 0:
                    tdepth -= 1
                    i += 1
                    continue
                i += 1
            continue
        if ch == "(":
            p_depth += 1
        elif ch == ")":
            p_depth = max(0, p_depth - 1)
        elif ch == "{":
            b_depth += 1
        elif ch == "}":
            b_depth = max(0, b_depth - 1)
        elif ch == "[":
            s_depth += 1
        elif ch == "]":
            s_depth = max(0, s_depth - 1)
        elif ch == "," and p_depth == 0 and b_depth == 0 and s_depth == 0:
            seg = arg_str[start:i]
            args.append((seg.strip(), base_offset + start, base_offset + i))
            start = i + 1
        i += 1
    tail = arg_str[start:]
    if tail.strip():
        args.append((tail.strip(), base_offset + start, base_offset + n))
    return args


def _eval_ts_key_expr(expr: str, ts_consts: dict[str, str]) -> tuple[str, bool]:
    s = expr.strip()
    if (s.startswith("'") and s.endswith("'")) or (s.startswith('"') and s.endswith('"')):
        return s[1:-1], False
    if s.startswith("`") and s.endswith("`"):
        inner = s[1:-1]
        if "${" in inner:
            return inner.split("${", 1)[0], True
        return inner, False
    if s in ts_consts:
        return ts_consts[s], False
    return "", True


def _extract_ts_locks_from_expr(
    expr: str,
    ts_consts: dict[str, str],
    local_lock_vars: dict[str, list[HeldLockSpec]],
) -> list[HeldLockSpec]:
    locks: list[HeldLockSpec] = []
    stripped = expr.strip()
    if re.fullmatch(r"[A-Za-z_$][A-Za-z0-9_$]*", stripped) and stripped in local_lock_vars:
        return list(local_lock_vars[stripped])
    m_arr_var = re.fullmatch(r"\[\s*([A-Za-z_$][A-Za-z0-9_$]*)\s*\]", stripped)
    if m_arr_var and m_arr_var.group(1) in local_lock_vars:
        return list(local_lock_vars[m_arr_var.group(1)])

    for m in re.finditer(r"\badvisoryLock\s*\(", expr):
        open_p = m.end() - 1
        close_p = _find_matching_delim(expr, open_p, "(", ")")
        if close_p < 0:
            continue
        inner = expr[open_p + 1 : close_p]
        parts = _split_top_level_args(inner, 0)
        dom = _eval_ts_key_expr(parts[0][0], ts_consts)[0] if len(parts) >= 1 else ""
        key, is_pre = _eval_ts_key_expr(parts[1][0], ts_consts) if len(parts) >= 2 else ("", True)
        hash_fn = "hashtext" if (len(parts) >= 3 and ("'hashtext'" in parts[2][0] or '"hashtext"' in parts[2][0])) else "hashtextextended"
        locks.append(HeldLockSpec(kind="advisory", domain=dom, key=key, key_is_prefix=is_pre, hash_fn=hash_fn))

    for m in re.finditer(r"\browLock\s*\(", expr):
        open_p = m.end() - 1
        close_p = _find_matching_delim(expr, open_p, "(", ")")
        if close_p < 0:
            continue
        inner = expr[open_p + 1 : close_p]
        parts = _split_top_level_args(inner, 0)
        dom = _eval_ts_key_expr(parts[0][0], ts_consts)[0] if len(parts) >= 1 else ""
        key = _eval_ts_key_expr(parts[1][0], ts_consts)[0] if len(parts) >= 2 else ""
        sql = _eval_ts_key_expr(parts[2][0], ts_consts)[0] if len(parts) >= 3 else ""
        locks.append(HeldLockSpec(kind="row", domain=dom, key=key, sql=sql))

    if "paperAccountHeadLock(" in expr:
        locks.append(
            HeldLockSpec(
                kind="row",
                domain="paper",
                key="paper:l4_portfolio_head_v1:",
                key_is_prefix=True,
                sql="SELECT plan_id FROM paper.l4_portfolio_head_v1 WHERE account_id = $1 FOR UPDATE",
            )
        )

    if "paperSecondBreakoutLock(" in expr:
        locks.append(
            HeldLockSpec(
                kind="row",
                domain="paper",
                key="paper:paper_second_breakout_state_v2:",
                key_is_prefix=True,
                sql="SELECT first_signal_ms FROM paper.paper_second_breakout_state_v2 WHERE account_id = $1 AND trade_date = $2 AND symbol = $3 AND policy = $4 FOR SHARE",
            )
        )

    for m in re.finditer(r"\blearningChampionPromotionLocks\s*\(", expr):
        open_p = m.end() - 1
        close_p = _find_matching_delim(expr, open_p, "(", ")")
        inner = expr[open_p + 1 : close_p] if close_p > 0 else ""
        locks.append(HeldLockSpec(kind="advisory", domain="learning", key="learning:active8_bundle_promotion"))
        locks.append(HeldLockSpec(kind="advisory", domain="learning", key="learning:model_champion_pointer:", key_is_prefix=True))
        if "includeNavAdoption: true" in inner or "includeNavAdoption:true" in inner:
            locks.append(HeldLockSpec(kind="advisory", domain="learning", key="learning:nav_adoption"))
        if "pairIds" in inner:
            locks.append(HeldLockSpec(kind="advisory", domain="learning", key="learning:paired_nav_daily_journal:", key_is_prefix=True))

    return locks


class TsFileAnalyzer:
    """Brace- and token-aware per-statement write lock analyzer for TypeScript files."""

    def __init__(
        self,
        rel_path: str,
        source: str,
        cross_file_locked_helpers: dict[str, list[HeldLockSpec]] | None = None,
    ) -> None:
        self.rel_path = rel_path
        self.source = source
        self.clean = _ts_strip_comments_preserve_len(source)
        self.cross_file_locked_helpers = cross_file_locked_helpers or {}
        self.ts_consts: dict[str, str] = {}
        self.ts_const_spans: list[tuple[str, int, int]] = []
        self.scopes: list[TsScope] = []
        self.tx_spans: list[TsTxSpan] = []
        self.d1_only_spans: list[tuple[int, int]] = []
        self.sql_occurrences: list[TsSqlOccurrence] = []
        self._analyze()

    def _line_of(self, pos: int) -> int:
        return self.source.count("\n", 0, max(0, pos)) + 1

    def _collect_consts(self) -> None:
        # Handle single-line and multi-line string constants (`const X =\n  "..."`)
        for m in re.finditer(
            r"\b(?:export\s+)?const\s+([A-Za-z_$][A-Za-z0-9_$]*)(?:\s*:\s*[^=]+)?\s*=\s*(['\"`])((?:\\.|(?!\2)[\s\S])*?)\2",
            self.clean,
        ):
            self.ts_consts[m.group(1)] = m.group(3)
            self.ts_const_spans.append((m.group(1), m.start(), m.end()))
        # Also detect `export const FOO_SQL: DualSqlSpec = { ... }` object literals
        for m in re.finditer(
            r"\b(?:export\s+)?const\s+([A-Z][A-Z0-9_]*)(?:\s*:\s*[^=]+)?\s*=\s*\{",
            self.clean,
        ):
            b_close = _find_matching_delim(self.clean, m.end() - 1, "{", "}")
            if b_close > 0:
                self.ts_const_spans.append((m.group(1), m.start(), b_close + 1))

    def _collect_d1_only_spans(self) -> None:
        # Recognize `if (!(db instanceof PgD1Adapter)) { ... }` D1-only guard blocks
        for m in re.finditer(r"\bif\s*\(\s*!\s*\([^)]*instanceof\s+PgD1Adapter\s*\)\s*\)\s*\{", self.clean):
            b_close = _find_matching_delim(self.clean, m.end() - 1, "{", "}")
            if b_close > 0:
                self.d1_only_spans.append((m.start(), b_close + 1))

    def _in_d1_only_branch(self, pos: int) -> bool:
        return any(lo <= pos <= hi for lo, hi in self.d1_only_spans)

    def _find_fn_body_brace(self, after_paren_pos: int) -> int:
        """Skip TS return type annotations (including `Promise<{ ... }>` nested braces/angles)
        to locate the function body's opening `{`."""
        n = len(self.clean)
        i = after_paren_pos + 1
        angle = 0
        brace = 0
        paren = 0
        saw_colon = False
        while i < n and i - after_paren_pos < 2000:
            ch = self.clean[i]
            if ch == ":" and angle == 0 and brace == 0 and paren == 0 and not saw_colon:
                saw_colon = True
                i += 1
                continue
            if ch == "<" and saw_colon:
                angle += 1
            elif ch == ">" and angle > 0:
                # Ignore `=>` arrow inside function-type return annotation
                if i > 0 and self.clean[i - 1] == "=":
                    i += 1
                    continue
                angle -= 1
            elif ch == "(" and saw_colon:
                paren += 1
            elif ch == ")" and paren > 0:
                paren -= 1
            elif ch == "{":
                if angle == 0 and paren == 0 and brace == 0:
                    # Distinguish `{` of an object return type (`: { a: number } {`) from body `{`
                    if saw_colon:
                        close_b = _find_matching_delim(self.clean, i, "{", "}")
                        if close_b > 0:
                            nxt = self.clean[close_b + 1 : close_b + 40].lstrip()
                            if nxt.startswith(("{", "|", "&", "[")):
                                i = close_b + 1
                                continue
                    return i
                brace += 1
            elif ch == "}" and brace > 0:
                brace -= 1
            elif ch == ";" and angle == 0 and brace == 0 and paren == 0:
                return -1
            i += 1
        return -1

    def _collect_scopes(self) -> None:
        for m in re.finditer(
            r"(export\s+)?(?:async\s+)?function\s+([A-Za-z_$][A-Za-z0-9_$]*)\s*(?:<[^>]*>)?\s*\(",
            self.clean,
        ):
            p_close = _find_matching_delim(self.clean, m.end() - 1, "(", ")")
            if p_close < 0:
                continue
            brace = self._find_fn_body_brace(p_close)
            if brace < 0:
                continue
            b_close = _find_matching_delim(self.clean, brace, "{", "}")
            if b_close < 0:
                continue
            self.scopes.append(
                TsScope(name=m.group(2), start_pos=m.start(), end_pos=b_close + 1, exported=bool(m.group(1)))
            )

        for m in re.finditer(
            r"\b([A-Za-z_$][A-Za-z0-9_$]*)\.(get|post|put|patch|delete)\s*\(\s*(['\"])([^'\"]+)\3",
            self.clean,
        ):
            open_p = self.clean.find("(", m.start())
            close_p = _find_matching_delim(self.clean, open_p, "(", ")")
            if close_p < 0:
                continue
            self.scopes.append(
                TsScope(
                    name=f"route:{m.group(2).upper()} {m.group(4)}",
                    start_pos=m.start(),
                    end_pos=close_p + 1,
                    exported=True,
                    is_route=True,
                )
            )

        for m in re.finditer(
            r"(export\s+)?const\s+([A-Za-z_$][A-Za-z0-9_$]*)\s*=\s*(?:async\s+)?(?:\([^)]*\)|[A-Za-z_$][A-Za-z0-9_$]*)\s*(?::\s*[^=]+)?=>\s*\{",
            self.clean,
        ):
            brace = m.end() - 1
            b_close = _find_matching_delim(self.clean, brace, "{", "}")
            if b_close < 0:
                continue
            self.scopes.append(
                TsScope(name=m.group(2), start_pos=m.start(), end_pos=b_close + 1, exported=bool(m.group(1)))
            )

    def _enclosing_scope(self, pos: int) -> TsScope | None:
        best: TsScope | None = None
        for sc in self.scopes:
            if sc.start_pos <= pos <= sc.end_pos:
                if best is None or (sc.end_pos - sc.start_pos) < (best.end_pos - best.start_pos):
                    best = sc
        return best

    def _collect_local_lock_vars_for_range(self, start: int, end: int) -> dict[str, list[HeldLockSpec]]:
        snippet = self.clean[start:end]
        lock_vars: dict[str, list[HeldLockSpec]] = {}
        for m in re.finditer(r"\bconst\s+([A-Za-z_$][A-Za-z0-9_$]*)(?:\s*:\s*[^=]+)?\s*=", snippet):
            var = m.group(1)
            rhs_start = m.end()
            # Read up to 600 chars or next `const ` / `return ` / `await ` statement boundary
            chunk = snippet[rhs_start : min(len(snippet), rhs_start + 600)]
            stop = re.search(r"\n\s*(?:const|let|return|await|if|for)\b", chunk)
            rhs = chunk[: stop.start()] if stop else chunk
            locks = _extract_ts_locks_from_expr(rhs, self.ts_consts, lock_vars)
            if locks:
                lock_vars[var] = locks
        return lock_vars

    def _collect_tx_spans(self) -> None:
        for m in re.finditer(r"\bwithDomainTransaction\s*(?:<[^>]*>)?\s*\(", self.clean):
            open_p = m.end() - 1
            close_p = _find_matching_delim(self.clean, open_p, "(", ")")
            if close_p < 0:
                continue
            inner = self.clean[open_p + 1 : close_p]
            parts = _split_top_level_args(inner, open_p + 1)
            if len(parts) < 4:
                continue
            domain = _eval_ts_key_expr(parts[1][0], self.ts_consts)[0]
            scope = self._enclosing_scope(m.start())
            local_locks = (
                self._collect_local_lock_vars_for_range(scope.start_pos, m.start())
                if scope
                else {}
            )
            held = _extract_ts_locks_from_expr(parts[2][0], self.ts_consts, local_locks)
            self.tx_spans.append(
                TsTxSpan(
                    domain=domain,
                    held_locks=held,
                    cb_start=parts[3][1],
                    cb_end=parts[3][2],
                    call_line=self._line_of(m.start()),
                )
            )

        for m in re.finditer(r"\broutedLockedExecute\s*\(", self.clean):
            open_p = m.end() - 1
            close_p = _find_matching_delim(self.clean, open_p, "(", ")")
            if close_p < 0:
                continue
            body = self.clean[open_p + 1 : close_p]
            dom_m = re.search(r"\bdomain\s*:\s*['\"]([a-z]+)['\"]", body)
            domain = dom_m.group(1) if dom_m else ""
            held: list[HeldLockSpec] = []
            for key_m in _ADVISORY_EXT_RE.finditer(body):
                held.append(HeldLockSpec(kind="advisory", domain=domain, key=key_m.group(1), key_is_prefix=bool(key_m.group(2))))
            if not held:
                for const_name, const_val in self.ts_consts.items():
                    if const_name in body:
                        for key_m in _ADVISORY_EXT_RE.finditer(const_val):
                            held.append(HeldLockSpec(kind="advisory", domain=domain, key=key_m.group(1), key_is_prefix=bool(key_m.group(2))))
            self.tx_spans.append(
                TsTxSpan(domain=domain, held_locks=held, cb_start=open_p, cb_end=close_p + 1, call_line=self._line_of(m.start()))
            )

    def _enclosing_module_const(self, pos: int) -> str | None:
        for name, lo, hi in self.ts_const_spans:
            if lo <= pos <= hi:
                return name
        return None

    def _extract_sql_with_positions(self) -> None:
        extracted = inv_mod._extract_ts_sql_literals(self.source, self.rel_path)
        search_cursor: dict[str, int] = defaultdict(int)
        for inv_fn, raw_sql in extracted:
            norm_sql = inv_mod._normalize_sql_whitespace(raw_sql)
            start_pos = self._locate_sql_in_source(raw_sql, norm_sql, search_cursor)
            end_pos = start_pos + len(raw_sql) if start_pos >= 0 else -1
            line = self._line_of(start_pos) if start_pos >= 0 else 0
            sc = self._enclosing_scope(start_pos) if start_pos >= 0 else None
            mod_const = self._enclosing_module_const(start_pos) if (start_pos >= 0 and sc is None) else None
            true_fn = sc.name if sc is not None else (mod_const or inv_fn)
            assigned_var = self._detect_assigned_stmt_var(start_pos) if start_pos >= 0 else None
            self.sql_occurrences.append(
                TsSqlOccurrence(
                    inv_function=inv_fn,
                    true_function=true_fn,
                    line=line,
                    start_pos=start_pos,
                    end_pos=end_pos,
                    raw_sql=raw_sql,
                    norm_sql=norm_sql,
                    assigned_var=assigned_var,
                    module_const=mod_const,
                )
            )

    def _locate_sql_in_source(self, raw_sql: str, norm_sql: str, cursors: dict[str, int]) -> int:
        cur = cursors[norm_sql]
        idx = self.source.find(raw_sql, cur)
        if idx >= 0:
            cursors[norm_sql] = idx + 1
            return idx
        first_line = next((ln.strip() for ln in raw_sql.splitlines() if len(ln.strip()) >= 12), "")
        if first_line:
            idx = self.source.find(first_line, cur)
            if idx >= 0:
                cursors[norm_sql] = idx + 1
                return idx
        anchor = norm_sql[:40]
        parts = [re.escape(p) for p in anchor.split() if p and not p.startswith("${")]
        if parts:
            pat = re.compile(r"\s+".join(parts[:6]), re.IGNORECASE)
            m = pat.search(self.source, cur)
            if m:
                cursors[norm_sql] = m.start() + 1
                return m.start()
        return -1

    def _detect_assigned_stmt_var(self, sql_pos: int) -> str | None:
        # Use exact delimiter matching (`_find_matching_delim`) so `.prepare(` never falsely
        # matches an unrelated earlier `.map(` or `.push(`!
        win_start = max(0, sql_pos - 1800)
        lookback = self.clean[win_start:sql_pos]

        # 1. `const buildXxxStatements = (...) => [ ... db.prepare(` (enclosing `[` spans sql_pos)
        for m in reversed(list(re.finditer(r"\bconst\s+([A-Za-z_$][A-Za-z0-9_$]*)\s*=\s*\([^)]*\)\s*=>\s*\[", lookback))):
            abs_open = win_start + m.end() - 1
            abs_close = _find_matching_delim(self.clean, abs_open, "[", "]")
            if abs_open < sql_pos < abs_close:
                return m.group(1)

        # 2. `entries.push({ ..., statements: [ db.prepare(` or `statements.push(db.prepare(`
        for m in reversed(list(re.finditer(r"([A-Za-z_$][A-Za-z0-9_$]*)\s*\.\s*push\s*\(", lookback))):
            abs_open = win_start + m.end() - 1
            abs_close = _find_matching_delim(self.clean, abs_open, "(", ")")
            if abs_open < sql_pos < abs_close:
                return m.group(1)

        # 3. `const entries = ...flatMap/map(... => ... db.prepare(` (never cross another `const`/`let`!)
        for m in reversed(
            list(
                re.finditer(
                    r"\b(?:const|let)\s+([A-Za-z_$][A-Za-z0-9_$]*)(?:\s*:\s*[^=\n]+)?\s*=\s*(?:(?!\b(?:const|let)\b)[^;{])*?\.(?:flatMap|map)\s*\(",
                    lookback,
                )
            )
        ):
            abs_open = win_start + m.end() - 1
            abs_close = _find_matching_delim(self.clean, abs_open, "(", ")")
            if abs_open < sql_pos < abs_close:
                return m.group(1)

        # 4. `const statements: D1PreparedStatement[] = [ ... db.prepare(` (enclosing `[` spans sql_pos)
        for m in reversed(
            list(re.finditer(r"\b(?:const|let)\s+([A-Za-z_$][A-Za-z0-9_$]*)(?:\s*:\s*[^=\n]+)?\s*=\s*\[", lookback))
        ):
            abs_open = win_start + m.end() - 1
            abs_close = _find_matching_delim(self.clean, abs_open, "[", "]")
            if abs_open < sql_pos < abs_close:
                return m.group(1)

        # 5. Direct `const orderInsert = db.prepare(\`...` on same or preceding line
        short_lb = lookback[-240:]
        m_direct = re.search(
            r"\b(?:const|let)\s+([A-Za-z_$][A-Za-z0-9_$]*)(?:\s*:\s*[^=\n]+)?\s*=\s*[A-Za-z0-9_$.()? ]+\.prepare\s*\(\s*['\"`]?\s*$",
            short_lb,
        )
        if m_direct:
            return m_direct.group(1)
        return None

    def _held_locks_at_pos(self, pos: int) -> list[HeldLockSpec]:
        held: list[HeldLockSpec] = []
        for sp in self.tx_spans:
            if sp.cb_start <= pos <= sp.cb_end:
                held.extend(sp.held_locks)
        return held

    def _analyze(self) -> None:
        self._collect_consts()
        self._collect_d1_only_spans()
        self._collect_scopes()
        self._collect_tx_spans()
        self._extract_sql_with_positions()

    def prove_statement_locks(
        self,
        occ: TsSqlOccurrence,
        required_locks: list[str],
        required_key_literals: dict[str, str],
        is_dynamic_table: bool,
    ) -> tuple[str, list[str], str]:
        if is_dynamic_table:
            return "unproven", [], "dynamic_table_template_requires_pg16_runtime"
        if occ.start_pos < 0:
            return "unproven", [], "ts_sql_position_unlocated"

        # 1. Direct containment inside `withDomainTransaction` / `routedLockedExecute`
        direct_locks = self._held_locks_at_pos(occ.start_pos)
        if direct_locks and all_required_locks_satisfied(direct_locks, required_locks, required_key_literals):
            return "proven", [], f"direct_withDomainTransaction:{occ.true_function}:L{occ.line}"

        # 2. Module-level `export const FOO_SQL = ...` referenced inside locked execution (e.g. riskAudit.ts)
        if occ.module_const:
            ref_hits: list[tuple[int, bool]] = []
            for m in re.finditer(rf"\b{re.escape(occ.module_const)}\b", self.clean):
                pos = m.start()
                # Skip the definition itself
                if any(name == occ.module_const and lo <= pos <= hi for name, lo, hi in self.ts_const_spans):
                    continue
                if self._enclosing_scope(pos) is None:
                    continue
                ok = all_required_locks_satisfied(
                    self._held_locks_at_pos(pos), required_locks, required_key_literals
                )
                ref_hits.append((self._line_of(pos), ok))
            if ref_hits:
                missing = [
                    f"{self.rel_path}:L{ln}:{occ.module_const} (used without required lock)"
                    for ln, ok in ref_hits
                    if not ok
                ]
                if missing:
                    return "missing_lock", sorted(set(missing)), f"ts_const_unlocked:{occ.module_const}"
                return "proven", [], f"ts_const_all_refs_locked:{occ.module_const}"
            return "unproven", [], f"ts_const_no_local_refs:{occ.module_const}"

        scope = self._enclosing_scope(occ.start_pos)

        # 3. Deferred execution in same scope (balanced paren matching for `.batch(...)`,
        #    `runLockedFinancialsBatches(...)`, and verified cross-file helpers like `executePaperSellBatch`).
        if scope is not None and occ.assigned_var:
            var = occ.assigned_var
            var_word_re = re.compile(rf"\b{re.escape(var)}\b")
            after_start = max(occ.end_pos, occ.start_pos)
            after_text = self.clean[after_start : scope.end_pos]
            exec_sites: list[tuple[int, bool]] = []

            # 3a. `var.run()` / `var.all<T>()` / `var.first<T>()`
            for m in re.finditer(rf"\b{re.escape(var)}\s*\.\s*(?:run|all|first)\s*(?:<[^>]*>)?\s*\(", after_text):
                abs_pos = after_start + m.start()
                if self._in_d1_only_branch(abs_pos):
                    continue
                ok = all_required_locks_satisfied(
                    self._held_locks_at_pos(abs_pos), required_locks, required_key_literals
                )
                exec_sites.append((self._line_of(abs_pos), ok))

            # 3b. Balanced `.batch(...)`, `executeContinuousPaperBatch(...)`, `runLockedFinancialsBatches(...)`, and cross-file locked helpers
            call_names = ["batch", "executeContinuousPaperBatch", "runLockedFinancialsBatches", *sorted(self.cross_file_locked_helpers.keys())]
            call_re = re.compile(r"(?:\.|(?<![A-Za-z0-9_$]))(" + "|".join(re.escape(c) for c in call_names) + r")\s*\(")
            for m in call_re.finditer(after_text):
                abs_call_start = after_start + m.start()
                if self._in_d1_only_branch(abs_call_start):
                    continue
                open_p = after_start + m.end() - 1
                close_p = _find_matching_delim(self.clean, open_p, "(", ")")
                if close_p < 0:
                    continue
                call_args_txt = self.clean[open_p + 1 : close_p]
                if not var_word_re.search(call_args_txt):
                    continue
                cname = m.group(1)
                if cname == "runLockedFinancialsBatches":
                    rlfb_locks = self._held_locks_in_function("runLockedFinancialsBatches")
                    ok = all_required_locks_satisfied(rlfb_locks, required_locks, required_key_literals)
                elif cname in self.cross_file_locked_helpers:
                    ok = all_required_locks_satisfied(
                        self.cross_file_locked_helpers[cname], required_locks, required_key_literals
                    )
                else:
                    ok = all_required_locks_satisfied(
                        self._held_locks_at_pos(abs_call_start), required_locks, required_key_literals
                    )
                exec_sites.append((self._line_of(abs_call_start), ok))

            if exec_sites:
                missing = [
                    f"{self.rel_path}:L{ln}:{scope.name} (deferred `{var}` executed without required lock)"
                    for ln, ok in exec_sites
                    if not ok
                ]
                if missing:
                    return "missing_lock", missing, f"deferred_var_unlocked:{scope.name}:{var}"
                return "proven", [], f"deferred_var_locked:{scope.name}:{var}"

        # 4. Statement inside a helper function -> check ALL call sites in file
        if scope is not None and not scope.is_route:
            fn_name = scope.name
            call_sites = self._find_intrafile_callers(fn_name, exclude_scope=scope)
            scope_body = self.clean[scope.start_pos : scope.end_pos]
            executes_directly = bool(re.search(r"\.(?:run|batch|exec)\s*\(", scope_body))

            if not scope.exported and call_sites:
                missing_callers: list[str] = []
                for caller_scope, call_pos in call_sites:
                    locks = self._held_locks_at_pos(call_pos)
                    if all_required_locks_satisfied(locks, required_locks, required_key_literals):
                        continue
                    if not executes_directly:
                        caller_locks = self._held_locks_in_scope(caller_scope)
                        if caller_locks and all_required_locks_satisfied(
                            caller_locks, required_locks, required_key_literals
                        ):
                            if not self._has_unlocked_batch_in_scope(
                                caller_scope, required_locks, required_key_literals
                            ) and not self._runs_returned_statement_unlocked(
                                fn_name, call_pos, caller_scope, required_locks, required_key_literals
                            ):
                                continue
                    missing_callers.append(
                        f"{self.rel_path}:L{self._line_of(call_pos)}:{caller_scope.name} -> {fn_name} (missing lock)"
                    )
                if missing_callers:
                    return "missing_lock", sorted(set(missing_callers)), f"ts_helper_unlocked_caller:{fn_name}"
                return "proven", [], f"ts_helper_all_callers_locked:{fn_name}"

            if scope.exported and not executes_directly:
                return "unproven", [], f"exported_ts_sql_builder:{fn_name}"

        fn_label = scope.name if scope is not None else occ.true_function
        return (
            "missing_lock",
            [f"{self.rel_path}:L{occ.line}:{fn_label} (outside required lock tx)"],
            f"unlocked_ts_write:{fn_label}:L{occ.line}",
        )

    def _held_locks_in_function(self, fn_name: str) -> list[HeldLockSpec]:
        for sc in self.scopes:
            if sc.name == fn_name:
                return self._held_locks_in_scope(sc)
        return []

    def _held_locks_in_scope(self, sc: TsScope) -> list[HeldLockSpec]:
        out: list[HeldLockSpec] = []
        for sp in self.tx_spans:
            if sc.start_pos <= sp.cb_start and sp.cb_end <= sc.end_pos:
                out.extend(sp.held_locks)
        return out

    def _has_unlocked_batch_in_scope(
        self,
        sc: TsScope,
        required_locks: list[str],
        required_key_literals: dict[str, str],
    ) -> bool:
        body = self.clean[sc.start_pos : sc.end_pos]
        for m in re.finditer(r"\.batch\s*\(", body):
            abs_pos = sc.start_pos + m.start()
            if self._in_d1_only_branch(abs_pos):
                continue
            if not all_required_locks_satisfied(
                self._held_locks_at_pos(abs_pos), required_locks, required_key_literals
            ):
                return True
        return False

    def _runs_returned_statement_unlocked(
        self,
        fn_name: str,
        call_pos: int,
        sc: TsScope,
        required_locks: list[str],
        required_key_literals: dict[str, str],
    ) -> bool:
        """True when `fn(...).run()` or `const s = fn(...); s.run()` executes outside the lock."""
        run_re = r"\s*\.\s*(?:run|all|first)\s*(?:<[^>]*>)?\s*\("
        close_p = _find_matching_delim(self.clean, self.clean.index("(", call_pos + len(fn_name)), "(", ")")
        if close_p > 0 and re.match(run_re, self.clean[close_p + 1 : sc.end_pos]):
            return True  # the call site itself is already known to be outside the lock
        assigned = re.search(
            r"\b(?:const|let)\s+([A-Za-z_$][A-Za-z0-9_$]*)\s*(?::[^=\n]+)?=\s*(?:await\s+)?$", self.clean[sc.start_pos : call_pos]
        )
        if not assigned:
            return False
        for m in re.finditer(rf"\b{re.escape(assigned.group(1))}{run_re}", self.clean[call_pos : sc.end_pos]):
            if not all_required_locks_satisfied(
                self._held_locks_at_pos(call_pos + m.start()), required_locks, required_key_literals
            ):
                return True
        return False

    def _find_intrafile_callers(self, fn_name: str, exclude_scope: TsScope) -> list[tuple[TsScope, int]]:
        callers: list[tuple[TsScope, int]] = []
        pat = re.compile(rf"(?<![A-Za-z0-9_$.]){re.escape(fn_name)}\s*\(")
        for m in pat.finditer(self.clean):
            pos = m.start()
            if exclude_scope.start_pos <= pos <= exclude_scope.end_pos:
                continue
            sc = self._enclosing_scope(pos)
            if sc is not None:
                callers.append((sc, pos))
        return callers


# ─── Runtime PG16 Evidence Loader & Matcher ──────────────────────────────────

def load_runtime_evidence(path: Path | None) -> list[dict[str, Any]]:
    if path is None or not path.is_file():
        return []
    raw = path.read_text(encoding="utf-8-sig").strip()
    if not raw:
        return []
    if path.suffix == ".jsonl":
        return [json.loads(line) for line in raw.splitlines() if line.strip()]
    data = json.loads(raw)
    if isinstance(data, dict):
        return list(data.get("records", []))
    if isinstance(data, list):
        return data
    return []


def lock_code_fingerprint(rel_path: str, source: str) -> str:
    """Hash of the code that takes locks in a file. Python: every function that opens a domain transaction.
    TypeScript: the whole file."""
    if not rel_path.endswith(".py"):
        return hashlib.sha256(source.encode("utf-8")).hexdigest()
    parts = [
        ast.get_source_segment(source, node) or ""  # source text: `ast.dump` differs between Python versions
        for node in ast.walk(ast.parse(source))
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
        and any(
            isinstance(sub, ast.Name) and sub.id in ("with_domain_transaction", "run_in_domain_transaction")
            for sub in ast.walk(node)
        )
    ]
    return hashlib.sha256("\n".join(parts).encode("utf-8")).hexdigest()


def load_evidence_fingerprints(path: Path | None) -> dict[str, str] | None:
    """`{file: lock_code_fingerprint}` of a committed snapshot; None for a raw JSONL log of the current run."""
    if path is None or not path.is_file() or path.suffix == ".jsonl":
        return None
    data = json.loads(path.read_text(encoding="utf-8-sig"))
    return dict(data.get("lock_code_fingerprints") or {}) if isinstance(data, dict) else {}


def _evidence_held_locks(rec: dict[str, Any]) -> list[HeldLockSpec]:
    out: list[HeldLockSpec] = []
    for h in rec.get("held_locks") or []:
        if not isinstance(h, dict):
            continue
        out.append(
            HeldLockSpec(
                kind=str(h.get("kind") or "advisory"),
                domain=str(h.get("domain") or ""),
                key=str(h.get("key") or ""),
                key_is_prefix=False,
                hash_fn=str(h.get("hash_fn") or "hashtextextended"),
                sql=str(h.get("sql") or ""),
                lock_tag=str(h.get("lock_tag") or ""),
            )
        )
    return out


def _template_sql_matches_concrete(stmt_norm_sql: str, concrete_sql_preview: str, concrete_dyn_pattern: str) -> bool:
    """Match a dynamic template SQL (containing `{var}` / `${...}` / `{EXPR}`) against a concrete
    SQL statement executed on real PG16."""
    if not ("{" in stmt_norm_sql or "${" in stmt_norm_sql):
        return False
    escaped = re.escape(stmt_norm_sql)
    pattern_str = re.sub(r"\\\{[^}]+\\\}|\\\$\{[^}]+\\\}", r".+?", escaped)
    try:
        pat = re.compile(rf"^{pattern_str}$", re.IGNORECASE)
    except re.error:
        return False
    if concrete_dyn_pattern and pat.match(concrete_dyn_pattern):
        return True
    if concrete_sql_preview and pat.match(concrete_sql_preview):
        return True
    return False


def match_runtime_evidence(
    stmt_domain: str,
    stmt_sha8: str,
    stmt_norm_sha8: str,
    stmt_dyn_pattern: str,
    stmt_norm_sql: str,
    required_locks: list[str],
    required_key_literals: dict[str, str],
    evidence_records: list[dict[str, Any]],
) -> tuple[bool, bool, list[str]]:
    executed = False
    verified = False
    test_files: set[str] = set()
    is_single_row = required_locks == ["single_row"]

    for rec in evidence_records:
        if rec.get("direction") != "write":
            continue
        if not rec.get("pg16_verified"):
            continue
        rec_dom = str(rec.get("domain") or "").strip().lower()
        if stmt_domain != "multi_domain" and rec_dom and rec_dom != stmt_domain:
            continue

        matched = (
            rec.get("sql_sha8") == stmt_sha8
            or rec.get("normalized_sql_sha8") == stmt_norm_sha8
            or (stmt_dyn_pattern and rec.get("dynamic_pattern") == stmt_dyn_pattern)
            or _template_sql_matches_concrete(
                stmt_norm_sql,
                str(rec.get("d1_sql_preview") or ""),
                str(rec.get("dynamic_pattern") or ""),
            )
        )
        if not matched:
            continue

        executed = True
        tf = str(rec.get("test_file") or "").strip()
        if tf:
            test_files.add(tf)
        if is_single_row:
            verified = True
        elif rec.get("in_tx") and all_required_locks_satisfied(
            _evidence_held_locks(rec), required_locks, required_key_literals
        ):
            verified = True

    return executed, verified, sorted(test_files)


# ─── Core Audit Builder ──────────────────────────────────────────────────────

def _discover_cross_file_ts_locked_helpers(repo_root: Path) -> dict[str, list[HeldLockSpec]]:
    """Statically verify exported TS transaction wrappers (e.g. `executePaperSellBatch` in
    `paperSellTransaction.ts`) so callers passing prepared statement arrays get proven locks."""
    helpers: dict[str, list[HeldLockSpec]] = {}
    sell_tx_path = repo_root / "worker/src/lib/paperSellTransaction.ts"
    if sell_tx_path.is_file():
        an = TsFileAnalyzer("worker/src/lib/paperSellTransaction.ts", sell_tx_path.read_text(encoding="utf-8-sig"))
        locks = an._held_locks_in_function("executePaperSellBatch")
        if locks:
            helpers["executePaperSellBatch"] = locks
    return helpers


def _determine_runs_daily(
    rel_path: str,
    true_fn: str,
    matched_flows: list[dict[str, Any]],
    statement_id: str = "",
) -> tuple[bool, str]:
    if statement_id in NON_DAILY_STATEMENT_IDS:
        return False, f"non_daily_statement:{NON_DAILY_STATEMENT_IDS[statement_id]}"
    if (rel_path, true_fn) in NON_DAILY_FUNCTIONS:
        return False, f"non_daily_function:{true_fn}"

    explicit_jan11 = [f.get("runs_on_2027_01_11") for f in matched_flows if isinstance(f.get("runs_on_2027_01_11"), bool)]
    if explicit_jan11:
        if any(explicit_jan11):
            cats = sorted({str(f.get("deferral_category") or "manifest_daily") for f in matched_flows if f.get("runs_on_2027_01_11")})
            return True, f"manifest_runs_on_2027_01_11:{','.join(cats)}"
        cats = sorted({str(f.get("deferral_category") or "manifest_non_daily") for f in matched_flows})
        return False, f"manifest_not_on_2027_01_11:{','.join(cats)}"

    if any(rel_path.startswith(p) for p in NON_DAILY_PATH_PREFIXES) or rel_path in NON_DAILY_EXACT_FILES:
        return False, "non_daily_offline_or_admin_path"

    if rel_path in DAILY_WIRED_FILES:
        return True, "daily_scheduled_or_active_route"

    if rel_path.startswith(("worker/src/", "ml-controller/services/", "ml-controller/routers/")):
        return True, "production_runtime_path"
    return False, "non_daily_auxiliary_path"


@functools.lru_cache(maxsize=1)
def _load_item_b_pg_symbol_to_d1_keys() -> dict[tuple[str, str], tuple[str, ...]]:
    """Map (rel_file, pg_symbol) -> tuple of paired D1 inventory keys from Card #955 Item B catalog."""
    mapping: dict[tuple[str, str], list[str]] = defaultdict(list)
    import p2_market_core_item_b_sql_catalog as item_b_cat  # noqa: E402

    raw = item_b_cat.load_all_item_b_sql_pairs()
    pairs = raw.values() if isinstance(raw, dict) else raw
    for pair in pairs:
        if pair.direction == "write" and pair.pg_symbol:
            mapping[(pair.file, pair.pg_symbol)].append(pair.inventory_key)
    return {k: tuple(sorted(set(v))) for k, v in mapping.items()}


def audit_repository(
    repo_root: Path,
    *,
    runtime_evidence_path: Path | None = RUNTIME_EVIDENCE_PATH,
    file_overrides: dict[str, str] | None = None,
    only_files: set[str] | None = None,
) -> dict[str, Any]:
    tables_by_domain, domains_by_table = inv_mod.load_all_domain_tables(repo_root)
    all_known_tables = set(domains_by_table.keys())
    lock_rules = inv_mod._load_write_lock_rules(repo_root / "scripts" / "cloudsql" / "sql_write_locks.json")
    manifest = json.loads((repo_root / "scripts" / "cloudsql" / "w3_locked_flows_manifest.json").read_text(encoding="utf-8-sig"))
    evidence_records = load_runtime_evidence(runtime_evidence_path)
    evidence_fingerprints = load_evidence_fingerprints(runtime_evidence_path)
    cross_file_ts_helpers = _discover_cross_file_ts_locked_helpers(repo_root)

    flows_by_file_dom: dict[tuple[str, str], list[dict[str, Any]]] = defaultdict(list)
    flows_by_file: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for flow in manifest.get("flows", []):
        flows_by_file_dom[(flow["file"], flow["domain"])].append(flow)
        flows_by_file[flow["file"]].append(flow)

    overrides = file_overrides or {}
    audited_statements: list[dict[str, Any]] = []
    invisible_writes: list[str] = []
    pg_native_candidates: list[dict[str, Any]] = []
    pg_symbol_ref_files: dict[str, set[str]] = defaultdict(set)
    item_b_symbols = {sym for _, sym in _load_item_b_pg_symbol_to_d1_keys()}
    pg_native_writes: list[dict[str, Any]] = []
    pg_native_writes_audited: list[dict[str, Any]] = []
    seen_keys: set[str] = set()

    # Load Card #955 Item B catalog mapping (file, pg_symbol) -> tuple[d1 inventory_key]
    # so catalog-only non-executed PG constants are proven ONLY when their paired D1 statement is verified.
    item_b_pg_symbol_to_d1_keys = _load_item_b_pg_symbol_to_d1_keys()

    for sr in inv_mod.SCAN_ROOTS:
        root_dir = repo_root / sr
        if not root_dir.exists():
            continue
        for fpath in sorted(root_dir.rglob("*")):
            if not fpath.is_file() or fpath.suffix not in (".ts", ".tsx", ".js", ".mjs", ".py"):
                continue
            rel = fpath.relative_to(repo_root).as_posix()
            if inv_mod.EXCLUDED_PATH_RE.search(rel):
                continue
            if only_files is not None and rel not in only_files:
                continue

            txt = overrides[rel] if rel in overrides else fpath.read_text(encoding="utf-8-sig")
            # Item B constants are exported: a use in any other runtime file means the constant is executed.
            if not rel.startswith("scripts/cloudsql/") and "_PG_SQL" in txt:
                for word in item_b_symbols.intersection(re.findall(r"\b\w+_PG_SQL\b", txt)):
                    pg_symbol_ref_files[word].add(rel)
            invisible_writes.extend(
                f"{rel}: {' '.join(m.group(0).split())[:80]}" for m in _INVISIBLE_WRITE_RE.finditer(txt)
            )
            runtime = inv_mod._classify_runtime(rel)
            is_py = fpath.suffix == ".py"

            analyzer: PyFileAnalyzer | TsFileAnalyzer
            if is_py:
                analyzer = PyFileAnalyzer(rel, txt)
                occurrences: list[Any] = analyzer.sql_occurrences
            else:
                analyzer = TsFileAnalyzer(rel, txt, cross_file_locked_helpers=cross_file_ts_helpers)
                occurrences = analyzer.sql_occurrences

            occ_counter: Counter[tuple[str, str, str, str]] = Counter()

            for occ in occurrences:
                if inv_mod._is_pg_native_sql(occ.raw_sql):
                    if inv_mod._determine_direction_and_verb(occ.norm_sql)[0] == "write":
                        pg_native_candidates.append(
                            {
                                "file": rel,
                                "function": occ.true_function,
                                "const_name": (
                                    getattr(occ, "const_name", None)
                                    or (getattr(occ, "local_var", None) if occ.true_function == "<module>" else None)
                                    or (occ.true_function if not is_py else None)
                                ),
                                "line": occ.line,
                                "raw_sql": occ.raw_sql,
                                "norm_sql": occ.norm_sql,
                                "sql_preview": occ.norm_sql[:120],
                                "is_py": is_py,
                                "occ": occ,
                                "analyzer": analyzer,
                                "txt": txt,
                            }
                        )
                    continue
                norm_sql = occ.norm_sql
                if len(norm_sql) < 12:
                    continue
                direction, verb = inv_mod._determine_direction_and_verb(norm_sql)
                domain, domains_list, tables, is_dynamic = inv_mod._extract_tables_and_domains(
                    rel, norm_sql, tables_by_domain, domains_by_table
                )
                if domain == "non_domain_allowlisted":
                    continue

                sig_base = (rel, occ.inv_function, direction, norm_sql)
                occ_idx = occ_counter[sig_base]
                occ_counter[sig_base] += 1
                digest = hashlib.sha256(
                    f"{rel}|{occ.inv_function}|{direction}|{verb}|{norm_sql}|{occ_idx}".encode("utf-8")
                ).hexdigest()[:16]
                stmt_key = f"{domain}:{direction}:{digest}"
                if stmt_key in seen_keys:
                    continue
                seen_keys.add(stmt_key)

                if direction != "write":
                    continue

                # Handle comment-prefixed SELECT artifact in all_sql_inventory.json (e.g. marketScreener.ts:2048)
                stripped_raw = _strip_leading_sql_comments(occ.raw_sql)
                is_comment_prefixed_read = verb == "--" and stripped_raw.upper().startswith(("SELECT", "WITH"))

                # ─── Question 1: Required locks ──────────────────────────────
                inv_requires_lock = _write_requires_cross_row_lock(norm_sql)
                matched_flows: list[dict[str, Any]] = []
                required_locks: list[str] = []
                required_key_literals: dict[str, str] = {}
                lock_rule_source = "single_row_default"

                direct_held: list[HeldLockSpec] = (
                    analyzer.occ_direct_locks.get(id(occ.node), [])
                    if isinstance(analyzer, PyFileAnalyzer)
                    else (analyzer._held_locks_at_pos(occ.start_pos) if occ.start_pos >= 0 else [])
                )

                explicit_rule = None
                for rule in lock_rules:
                    if rule.get("file") == rel:
                        needle = inv_mod._normalize_sql_whitespace(rule.get("sql_contains", ""))
                        if needle and needle.lower() in norm_sql.lower():
                            explicit_rule = rule
                            break

                # Candidate manifest flows for this file (include cross-domain filed flows like
                # core:finlab_canonical_materializer:006 whose sample/lock governs market.finlab_taxonomy_tags!)
                candidate_flows: list[dict[str, Any]] = list(flows_by_file_dom.get((rel, domain), []))
                if domain == "multi_domain":
                    for d_sub in domains_list:
                        candidate_flows.extend(flows_by_file_dom.get((rel, d_sub), []))
                for fl in flows_by_file.get(rel, []):
                    if fl not in candidate_flows:
                        fam_k = _flow_lock_family_key(fl)
                        if fam_k in WHOLE_TABLE_LOCK_FAMILIES and (set(tables) & WHOLE_TABLE_LOCK_FAMILIES[fam_k]):
                            candidate_flows.append(fl)

                stmt_table_set = set(tables)
                exact_sample_flows: list[dict[str, Any]] = []
                other_matched_flows: list[dict[str, Any]] = []
                for fl in candidate_flows:
                    if fl.get("binding_status") == "daily_single_statement_no_lock":
                        # Reviewed per statement: the exemption covers only the statement keys its rationale names.
                        if stmt_key in str(fl.get("rationale") or ""):
                            exact_sample_flows.append(fl)
                        continue
                    sample_s = inv_mod._normalize_sql_whitespace(str(fl.get("sample_sql_contains") or ""))
                    if sample_s and sample_s.lower() in norm_sql.lower():
                        exact_sample_flows.append(fl)
                    elif _flow_matches_statement(
                        fl, norm_sql, stmt_table_set, inv_requires_lock, all_known_tables, direct_held
                    ):
                        other_matched_flows.append(fl)
                if exact_sample_flows:
                    matched_flows.extend(exact_sample_flows)
                    for fl in other_matched_flows:
                        fam_k = _flow_lock_family_key(fl)
                        if fam_k in WHOLE_TABLE_LOCK_FAMILIES and (stmt_table_set & WHOLE_TABLE_LOCK_FAMILIES[fam_k]):
                            matched_flows.append(fl)
                else:
                    matched_flows.extend(other_matched_flows)

                # A file without its own flow still races with the lock owners of the same table.
                if not matched_flows and explicit_rule is None and not is_comment_prefixed_read:
                    table_owner_flows = [
                        fl for fl in manifest.get("flows", [])
                        if fl.get("domain") in domains_list
                        and stmt_table_set & WHOLE_TABLE_LOCK_FAMILIES.get(_flow_lock_family_key(fl), frozenset())
                    ]
                    held_owner = [
                        fl for fl in table_owner_flows
                        if lock_satisfies_requirement(
                            direct_held, normalize_lock_expr(fl.get("lock_expression") or ""), str(fl.get("lock_key_literal") or "")
                        )
                    ]
                    if table_owner_flows:
                        owner = (held_owner or table_owner_flows)[0]
                        # Only the lock is borrowed: another file's deferral or schedule must not excuse this statement.
                        matched_flows = [
                            {
                                "flow_id": owner["flow_id"],
                                "lock_expression": owner.get("lock_expression"),
                                "lock_key_literal": owner.get("lock_key_literal"),
                                "binding_status": "table_owner_lock",
                            }
                        ]

                if is_comment_prefixed_read:
                    required_locks = ["single_row"]
                    lock_rule_source = "read_only_comment_prefixed_select"
                elif explicit_rule is not None:
                    raw_lock = str(explicit_rule.get("lock") or "").strip()
                    if raw_lock == "single_row":
                        required_locks = ["single_row"]
                        lock_rule_source = "sql_write_locks.json:single_row"
                    else:
                        norm_l = normalize_lock_expr(raw_lock)
                        required_locks = [norm_l]
                        lock_rule_source = "sql_write_locks.json"
                        for fl in matched_flows:
                            if normalize_lock_expr(fl.get("lock_expression") or "") == norm_l and fl.get("lock_key_literal"):
                                required_key_literals[norm_l] = str(fl["lock_key_literal"])
                elif matched_flows:
                    if all(fl.get("binding_status") == "daily_single_statement_no_lock" for fl in matched_flows):
                        required_locks = ["single_row"]
                        lock_rule_source = "manifest:daily_single_statement_no_lock"
                    else:
                        seen_l: set[str] = set()
                        for fl in matched_flows:
                            if fl.get("binding_status") == "daily_single_statement_no_lock":
                                continue
                            norm_l = normalize_lock_expr(fl.get("lock_expression") or "")
                            if norm_l and norm_l not in seen_l:
                                seen_l.add(norm_l)
                                required_locks.append(norm_l)
                                if fl.get("lock_key_literal"):
                                    required_key_literals[norm_l] = str(fl["lock_key_literal"])
                        lock_rule_source = "w3_locked_flows_manifest.json"
                elif inv_requires_lock:
                    required_locks = ["UNDECLARED_CHECK_THEN_WRITE_LOCK"]
                    lock_rule_source = "undeclared_check_then_write"
                else:
                    required_locks = ["single_row"]
                    lock_rule_source = "single_row_default"

                # ─── Question 2: Static per-statement call-graph proof ───────
                has_dynamic_table = bool(
                    re.search(
                        r"\b(?:INTO|UPDATE|FROM)\s+[\"`\[]?(?:\$\{[^}]+\}|\{[A-Za-z_][^}]*\})",
                        norm_sql,
                        re.IGNORECASE,
                    )
                )
                if required_locks == ["single_row"]:
                    static_status = "single_row"
                    missing_paths: list[str] = []
                    static_detail = lock_rule_source
                else:
                    static_status, missing_paths, static_detail = analyzer.prove_statement_locks(
                        occ,
                        required_locks,
                        required_key_literals,
                        is_dynamic_table=has_dynamic_table,
                    )

                # ─── Question 3: Live PG16 runtime lock-execution evidence ───
                s_sha8 = sql_sha8(occ.raw_sql)
                n_sha8 = sql_sha8(norm_sql)
                d_pat = normalize_dynamic_sql_pattern(norm_sql)
                pg16_exec, pg16_verified, pg16_tests = match_runtime_evidence(
                    domain,
                    s_sha8,
                    n_sha8,
                    d_pat,
                    norm_sql,
                    required_locks,
                    required_key_literals,
                    evidence_records,
                )

                # ─── Merge Static + PG16 Runtime into final honest status ────
                if static_status == "missing_lock":
                    status = "missing_lock"
                    proof_source = "none"
                elif static_status == "single_row":
                    status = "verified"
                    proof_source = "both" if pg16_exec else "static_single_row"
                elif static_status == "proven":
                    status = "verified"
                    proof_source = "both" if pg16_verified else "static_ast"
                else:
                    evidence_is_current = (
                        evidence_fingerprints is None
                        or evidence_fingerprints.get(rel) == lock_code_fingerprint(rel, txt)
                    )
                    if pg16_verified and not evidence_is_current:
                        static_detail = "pg16_evidence_stale_rerun_live_test"
                    if pg16_verified and evidence_is_current:
                        status = "verified"
                        proof_source = "pg16_runtime"
                    else:
                        status = "unproven"
                        proof_source = "none"

                runs_daily, daily_reason = _determine_runs_daily(rel, occ.true_function, matched_flows, stmt_key)
                deferral_categories = sorted(
                    {str(fl.get("deferral_category")) for fl in matched_flows if fl.get("deferral_category")}
                )
                manifest_flow_ids = sorted({fl["flow_id"] for fl in matched_flows})

                audited_statements.append(
                    {
                        "statement_id": stmt_key,
                        "file": rel,
                        "line": occ.line,
                        "function": occ.true_function,
                        "runtime": runtime,
                        "domain": domain,
                        "domains": domains_list,
                        "verb": verb,
                        "tables": tables,
                        "dynamic": is_dynamic,
                        "sql_sha8": s_sha8,
                        "normalized_sql_sha8": n_sha8,
                        "sql_preview": norm_sql[:140],
                        "required_locks": required_locks,
                        "required_lock_key_literals": required_key_literals,
                        "lock_rule_source": lock_rule_source,
                        "manifest_flow_ids": manifest_flow_ids,
                        "deferral_categories": deferral_categories,
                        "static_status": static_status,
                        "static_detail": static_detail,
                        "pg16_runtime_executed": pg16_exec,
                        "pg16_runtime_lock_verified": pg16_verified,
                        "pg16_runtime_test_files": pg16_tests,
                        "status": status,
                        "proof_source": proof_source,
                        "runs_daily": runs_daily,
                        "daily_reason": daily_reason,
                        "missing_paths": missing_paths,
                    }
                )

    audited_statements.sort(key=lambda s: (s["domain"], s["file"], s["line"], s["statement_id"]))

    # ─── Audit PG-native writes (Card #1034: never silently skip!) ────────────
    # A PG-native write is proven safe ONLY when one of 3 strict checks holds:
    #   1. Non-executed Card #955 Item B catalog constant whose paired D1 statement(s)
    #      are ALL `verified` in this audit run (and symbol has 0 runtime exec refs in file).
    #   2. Non-daily offline SQL-file generator with explicit `single_row` rule in `sql_write_locks.json`.
    #   3. Runtime-executed PG-native write matching an explicit `single_row` rule in
    #      `sql_write_locks.json` OR statically proven locked on ALL call paths via
    #      `w3_locked_flows_manifest.json` + `analyzer.prove_statement_locks(...)`.
    # Anything else stays in `pg_native_writes_not_audited` and FAILS CI RED.
    audited_by_id = {s["statement_id"]: s for s in audited_statements}
    for cand in pg_native_candidates:
        rel = cand["file"]
        sym = cand["const_name"]
        norm_sql = cand["norm_sql"]
        analyzer = cand["analyzer"]
        occ = cand["occ"]
        txt = cand["txt"]

        # Check 1: Non-executed Item B catalog constant paired with verified D1 counterpart(s)
        paired_d1_keys = item_b_pg_symbol_to_d1_keys.get((rel, sym), []) if sym else []
        if paired_d1_keys:
            if cand["is_py"]:
                has_local_exec_ref = bool(analyzer.const_refs.get(sym))
            else:
                # In TS, the export const definition itself is 1 occurrence; any additional reference in code fails.
                non_comment_txt = re.sub(r"//[^\n]*|/\*[\s\S]*?\*/", "", txt)
                has_local_exec_ref = len(re.findall(rf"\b{re.escape(sym)}\b", non_comment_txt)) > 1
            has_local_exec_ref = has_local_exec_ref or bool(pg_symbol_ref_files.get(sym, set()) - {rel})
            paired_statuses = [audited_by_id.get(k, {}).get("status") for k in paired_d1_keys]
            if not has_local_exec_ref and paired_statuses and all(st == "verified" for st in paired_statuses):
                pg_native_writes_audited.append(
                    {
                        "file": rel,
                        "function": cand["function"],
                        "symbol": sym,
                        "line": cand["line"],
                        "sql_preview": cand["sql_preview"],
                        "proof": "catalog_constant_paired_with_verified_d1",
                        "paired_d1_keys": sorted(paired_d1_keys),
                        "status": "verified",
                    }
                )
                continue

        # Check 2: Offline SQL-file generator / explicit single_row PG-native rule in sql_write_locks.json
        explicit_pg_rule = None
        for rule in lock_rules:
            if rule.get("file") == rel:
                needle = inv_mod._normalize_sql_whitespace(rule.get("sql_contains", ""))
                if needle and needle.lower() in norm_sql.lower():
                    explicit_pg_rule = rule
                    break
        if explicit_pg_rule is not None and str(explicit_pg_rule.get("lock") or "").strip() == "single_row":
            pg_native_writes_audited.append(
                {
                    "file": rel,
                    "function": cand["function"],
                    "symbol": sym or "",
                    "line": cand["line"],
                    "sql_preview": cand["sql_preview"],
                    "proof": "sql_write_locks.json:single_row",
                    "status": "verified",
                }
            )
            continue

        # Check 3: Runtime-executed PG-native write proven locked via manifest + AST call-graph
        pg_dom, pg_doms, pg_tables, _ = inv_mod._extract_tables_and_domains(
            rel, norm_sql, tables_by_domain, domains_by_table
        )
        pg_table_set = set(pg_tables)
        file_flows = [
            fl for fl in flows_by_file.get(rel, [])
            if fl.get("wired_in_w3")
            and (
                pg_table_set & SCOPED_LOCK_TABLE_HINTS.get(_flow_lock_family_key(fl), frozenset())
                or pg_table_set & WHOLE_TABLE_LOCK_FAMILIES.get(_flow_lock_family_key(fl), frozenset())
            )
        ]
        if file_flows:
            req_locks = [normalize_lock_expr(fl.get("lock_expression") or "") for fl in file_flows if fl.get("lock_expression")]
            req_lits = {
                normalize_lock_expr(fl["lock_expression"]): str(fl["lock_key_literal"])
                for fl in file_flows
                if fl.get("lock_expression") and fl.get("lock_key_literal")
            }
            if req_locks:
                pg_static_status, _, pg_detail = analyzer.prove_statement_locks(
                    occ, req_locks, req_lits, is_dynamic_table=False
                )
                if pg_static_status == "proven":
                    pg_native_writes_audited.append(
                        {
                            "file": rel,
                            "function": cand["function"],
                            "symbol": sym or "",
                            "line": cand["line"],
                            "sql_preview": cand["sql_preview"],
                            "proof": f"pg_native_ast_locked:{pg_detail}",
                            "required_locks": req_locks,
                            "status": "verified",
                        }
                    )
                    continue

        pg_native_writes.append(
            {"file": rel, "function": cand["function"], "sql_preview": cand["sql_preview"]}
        )

    status_counts = Counter(s["status"] for s in audited_statements)
    daily_stmts = [s for s in audited_statements if s["runs_daily"]]
    daily_status_counts = Counter(s["status"] for s in daily_stmts)
    locked_stmts = [s for s in audited_statements if s["required_locks"] != ["single_row"]]
    locked_status_counts = Counter(s["status"] for s in locked_stmts)
    daily_locked = [s for s in daily_stmts if s["required_locks"] != ["single_row"]]
    daily_locked_counts = Counter(s["status"] for s in daily_locked)

    by_domain: dict[str, dict[str, int]] = {}
    for dom in sorted({s["domain"] for s in audited_statements}):
        sub = [s for s in audited_statements if s["domain"] == dom]
        sub_daily = [s for s in sub if s["runs_daily"]]
        by_domain[dom] = {
            "total_writes": len(sub),
            "locked_writes": sum(1 for s in sub if s["required_locks"] != ["single_row"]),
            "verified": sum(1 for s in sub if s["status"] == "verified"),
            "unproven": sum(1 for s in sub if s["status"] == "unproven"),
            "missing_lock": sum(1 for s in sub if s["status"] == "missing_lock"),
            "pg16_runtime_executed": sum(1 for s in sub if s["pg16_runtime_executed"]),
            "daily_total": len(sub_daily),
            "daily_unverified": sum(1 for s in sub_daily if s["status"] != "verified"),
        }

    return {
        "schema_version": SCHEMA_VERSION,
        "spec_ref": SPEC_REF,
        "summary": {
            "total_write_statements": len(audited_statements),
            "total_locked_write_statements": len(locked_stmts),
            "total_single_row_write_statements": len(audited_statements) - len(locked_stmts),
            "by_status": {
                "verified": status_counts["verified"],
                "unproven": status_counts["unproven"],
                "missing_lock": status_counts["missing_lock"],
            },
            "locked_by_status": {
                "verified": locked_status_counts["verified"],
                "unproven": locked_status_counts["unproven"],
                "missing_lock": locked_status_counts["missing_lock"],
            },
            "daily_by_status": {
                "total": len(daily_stmts),
                "verified": daily_status_counts["verified"],
                "unproven": daily_status_counts["unproven"],
                "missing_lock": daily_status_counts["missing_lock"],
            },
            "daily_locked_by_status": {
                "total": len(daily_locked),
                "verified": daily_locked_counts["verified"],
                "unproven": daily_locked_counts["unproven"],
                "missing_lock": daily_locked_counts["missing_lock"],
            },
            "pg16_runtime_executed_count": sum(1 for s in audited_statements if s["pg16_runtime_executed"]),
            "pg16_runtime_lock_verified_count": sum(1 for s in audited_statements if s["pg16_runtime_lock_verified"]),
            "by_runtime": dict(Counter(s["runtime"] for s in audited_statements)),
            "by_proof_source": dict(Counter(s["proof_source"] for s in audited_statements)),
            "by_domain": by_domain,
        },
        "invisible_writes": sorted(invisible_writes),
        "pg_native_writes_audited": pg_native_writes_audited,
        "pg_native_writes_not_audited": pg_native_writes,
        "statements": audited_statements,
    }


def render_markdown_report(audit: dict[str, Any]) -> str:
    s = audit["summary"]
    lines = [
        "# StockVision Per-Statement Write Lock Audit (Card #1028)",
        "",
        f"- Schema version: `{audit['schema_version']}`",
        f"- Spec ref: `{audit['spec_ref']}`",
        f"- Total write SQL statements audited: **{s['total_write_statements']}** "
        f"(Locked: **{s['total_locked_write_statements']}**, Single-row: **{s['total_single_row_write_statements']}**)",
        f"- Overall status: **verified (已證實)={s['by_status']['verified']}**, "
        f"**unproven (未證實)={s['by_status']['unproven']}**, "
        f"**missing_lock (漏鎖)={s['by_status']['missing_lock']}**",
        f"- Locked statements status: **verified={s['locked_by_status']['verified']}**, "
        f"**unproven={s['locked_by_status']['unproven']}**, "
        f"**missing_lock={s['locked_by_status']['missing_lock']}**",
        f"- Daily write statements (`runs_daily=true`): total=**{s['daily_by_status']['total']}**, "
        f"verified=**{s['daily_by_status']['verified']}**, "
        f"unproven=**{s['daily_by_status']['unproven']}**, "
        f"missing_lock=**{s['daily_by_status']['missing_lock']}**",
        f"- PG16 live runtime executed statements: **{s['pg16_runtime_executed_count']}** "
        f"(lock-verified on PG16: **{s['pg16_runtime_lock_verified_count']}**)",
        "",
        "## Breakdown by Domain",
        "",
        "| Domain | Total Writes | Locked | Verified | Unproven | Missing Lock | PG16 Exec | Daily Total | Daily Unverified |",
        "|---|---:|---:|---:|---:|---:|---:|---:|---:|",
    ]
    for dom, d in s["by_domain"].items():
        lines.append(
            f"| `{dom}` | {d['total_writes']} | {d['locked_writes']} | {d['verified']} | "
            f"{d['unproven']} | {d['missing_lock']} | {d['pg16_runtime_executed']} | "
            f"{d['daily_total']} | {d['daily_unverified']} |"
        )

    unverified = [st for st in audit["statements"] if st["status"] != "verified"]
    lines.extend(
        [
            "",
            f"## Unverified / Missing-Lock Statements ({len(unverified)})",
            "",
            "| Statement ID | File:Line | Function | Domain | Daily | Status | Deferral / Owner | Required Locks | Missing Paths / Detail |",
            "|---|---|---|---|---|---|---|---|---|",
        ]
    )
    for st in unverified:
        locks_str = "; ".join(st["required_locks"])
        owner = ", ".join(st["deferral_categories"]) or "UNASSIGNED (new gap)"
        detail = "; ".join(st["missing_paths"]) if st["missing_paths"] else st["static_detail"]
        lines.append(
            f"| `{st['statement_id']}` | `{st['file']}:{st['line']}` | `{st['function']}` | "
            f"`{st['domain']}` | `{'yes' if st['runs_daily'] else 'no'}` | `{st['status']}` | "
            f"`{owner}` | `{locks_str[:70]}` | `{detail[:100]}` |"
        )

    locked_verified = [
        st for st in audit["statements"] if st["status"] == "verified" and st["required_locks"] != ["single_row"]
    ]
    lines.extend(
        [
            "",
            f"## Verified Locked Statements ({len(locked_verified)})",
            "",
            "| Statement ID | File:Line | Function | Domain | Daily | Proof Source | PG16 Exec | Required Locks |",
            "|---|---|---|---|---|---|---|---|",
        ]
    )
    for st in locked_verified:
        locks_str = "; ".join(st["required_locks"])
        lines.append(
            f"| `{st['statement_id']}` | `{st['file']}:{st['line']}` | `{st['function']}` | "
            f"`{st['domain']}` | `{'yes' if st['runs_daily'] else 'no'}` | `{st['proof_source']}` | "
            f"`{'yes' if st['pg16_runtime_executed'] else 'no'}` | `{locks_str[:70]}` |"
        )

    lines.append("")
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--write", action="store_true", help="Write JSON and Markdown audit reports")
    parser.add_argument("--out-json", type=Path, default=DEFAULT_OUT_JSON)
    parser.add_argument("--out-md", type=Path, default=DEFAULT_OUT_MD)
    parser.add_argument("--runtime-evidence", type=Path, default=RUNTIME_EVIDENCE_PATH)
    args = parser.parse_args(argv)

    audit = audit_repository(REPO_ROOT, runtime_evidence_path=args.runtime_evidence)
    if args.write:
        args.out_json.write_text(json.dumps(audit, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
        args.out_md.write_text(render_markdown_report(audit), encoding="utf-8")
        print(json.dumps({"written_json": str(args.out_json), "written_md": str(args.out_md), "summary": audit["summary"]}, indent=2))
        return 0

    print(json.dumps(audit["summary"], indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
