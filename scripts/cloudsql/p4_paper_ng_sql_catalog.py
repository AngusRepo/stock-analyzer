#!/usr/bin/env python3
"""Card #957 (P4 paper Phase 1 Batch 957-ng): Authoritative live-extracted `(d1_sql, pg_sql)`
catalog for ALL 42 files in `957-ng` (41 manifest files from `batches.json["957-ng"]` +
`worker/src/lib/paperCorporateSource.ts` deferred from PR #903).

ZERO hand-copied SQL fragments & ZERO hardcoded machine paths:
  - Every Python D1 SQL is extracted directly from live production `.py` via
    `inventory_all_sql._extract_python_sql_literals`.
  - Every Python PG SQL is loaded directly from live production `.py` AST (`PG_*_SQL`).
  - Every TypeScript D1 SQL is extracted directly from live production `.ts` via
    `inventory_all_sql._extract_ts_sql_literals`.
  - Every TypeScript PG SQL (constants & builders) is loaded directly from the live
    production `.ts` files via `tsx` (`extract_p4_ng_ts_runtime.ts`) when `worker/node_modules`
    is present, AND via a deterministic pure-Python live-TS parser/evaluator fallback when
    `worker/node_modules` is absent (offline test verifies BOTH paths match byte-for-byte!).
  - The 10 local in-memory `PrivatePaperStore` SQLite statements across `l4_private_execution.py` (2),
    `paired_native_sources.py` (3), and `paired_native_registration.py` (5) are explicitly tracked
    in `LOCAL_SQLITE_EXEMPT_KEYS` (SPEC Rule #3 / PG010: zero PG SQL generated for local SQLite).
"""
from __future__ import annotations

import ast
from collections import Counter
from dataclasses import dataclass
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
from typing import Any

SCRIPT_DIR = Path(__file__).resolve().parent
REPO_ROOT = SCRIPT_DIR.parents[1]
ML_CONTROLLER_DIR = REPO_ROOT / "ml-controller"

for _p in (str(SCRIPT_DIR), str(ML_CONTROLLER_DIR)):
    if _p not in sys.path:
        sys.path.insert(0, _p)

import inventory_all_sql as inv  # noqa: E402


# Exact 42-file manifest: 41 files from `batches.json["957-ng"]` + 1 deferred from PR #903
BATCH_NG_FILES: tuple[str, ...] = (
    "ml-controller/services/l4_private_execution.py",
    "ml-controller/services/paired_native_registration.py",
    "ml-controller/services/paired_native_sources.py",
    "worker/src/lib/dailyExecutionPaperLineage.ts",
    "worker/src/lib/dateUtils.ts",
    "worker/src/lib/intradayPortfolioRisk.ts",
    "worker/src/lib/l4AccountContext.ts",
    "worker/src/lib/l4AccountReward.ts",
    "worker/src/lib/l4EntryContinuation.ts",
    "worker/src/lib/l4PortfolioPlan.ts",
    "worker/src/lib/l4Replan.ts",
    "worker/src/lib/l4RotationGate.ts",
    "worker/src/lib/l4UnfillableFeedback.ts",
    "worker/src/lib/nativePaperExecutionFrame.ts",
    "worker/src/lib/paperAccountValue.ts",
    "worker/src/lib/paperActiveChallenger.ts",
    "worker/src/lib/paperAtrOnceState.ts",
    "worker/src/lib/paperCorporateActions.ts",
    "worker/src/lib/paperCorporateOpeningBasis.ts",
    "worker/src/lib/paperCorporateSource.ts",
    "worker/src/lib/paperDailyPlan.ts",
    "worker/src/lib/paperDailyPlanRuntime.ts",
    "worker/src/lib/paperEntryTasks.ts",
    "worker/src/lib/paperExecutionEvents.ts",
    "worker/src/lib/paperExitTasks.ts",
    "worker/src/lib/paperIntradayPriceCache.ts",
    "worker/src/lib/paperKellyCalibration.ts",
    "worker/src/lib/paperOrRangeState.ts",
    "worker/src/lib/paperOrderIntent.ts",
    "worker/src/lib/paperRotationAudit.ts",
    "worker/src/lib/paperSecondBreakoutState.ts",
    "worker/src/lib/paperSellTransaction.ts",
    "worker/src/lib/paperSettlementTasks.ts",
    "worker/src/lib/paperSnapshotAudit.ts",
    "worker/src/lib/paperSwingRuntime.ts",
    "worker/src/lib/paperWorkerTasks.ts",
    "worker/src/lib/pendingBuyOrchestrator.ts",
    "worker/src/lib/pendingBuyStore.ts",
    "worker/src/lib/postExit.ts",
    "worker/src/lib/riskChecks/p1Mdd.ts",
    "worker/src/lib/riskChecks/p5Losses.ts",
    "worker/src/lib/riskChecks/p8DailyPnl.ts",
)

LOCAL_SQLITE_EXEMPT_FILES: frozenset[str] = frozenset(
    {
        "ml-controller/services/l4_private_execution.py",
        "ml-controller/services/paired_native_sources.py",
    }
)

# All 10 local in-memory `PrivatePaperStore` SQLite statements across the 3 Python files
LOCAL_SQLITE_EXEMPT_KEYS: frozenset[str] = frozenset(
    {
        "paper:read:50ce3abe59a0dbf9",  # l4_private_execution.py
        "paper:read:1f6f3a892a65a2d4",  # l4_private_execution.py
        "paper:read:3978fab50ae6f660",  # paired_native_sources.py
        "paper:read:8baad51b77cba061",  # paired_native_sources.py
        "paper:read:fe22a9d50858debe",  # paired_native_sources.py
        "paper:read:f0890e5ee7e24154",  # paired_native_registration.py (store.db)
        "paper:read:a0bbb02d34e45e1f",  # paired_native_registration.py (store.db)
        "paper:read:d007cee7f5d79d1b",  # paired_native_registration.py (store.db)
        "paper:read:6fea977627bb1a64",  # paired_native_registration.py (store.db)
        "core:read:735dea4495b2d50c",   # paired_native_registration.py (store.db)
    }
)

# Already migrated & verified in P0 (`dailyExecutionPaperLineage.ts` execution queries)
P0_ALREADY_MIGRATED_KEYS: frozenset[str] = frozenset(
    {
        "execution:read:7086eef6aeba21eb",
        "execution:read:7f6782dcb7694cee",
    }
)

# Multi-mode expanded inventory keys (tested across ALL real production variants!)
ORDER_INTENT_ACQUIRE_KEY = "paper:write:adb02b0d70c0d02c"
ORDER_INTENT_RECOVER_KEY = "paper:write:8519548be413a32b"
ORDER_INTENT_MODES: tuple[str, ...] = ("none", "l4_only", "l4_daily_new", "l4_daily_continuing")

P5_WINDOW_ROWS_KEY = "paper:read:2501be29b05f20da"
P5_WINDOW_MODES: tuple[tuple[bool, bool, str], ...] = (
    (False, False, "base"),
    (True, False, "end"),
    (False, True, "maxid"),
    (True, True, "end_maxid"),
)

CORP_OPENING_EVENT_QUERY_KEY = "paper:read:60d1aa32f1113c38"
CORP_OPENING_VARIANTS: tuple[tuple[str, str], ...] = (
    ("session", "PAPER_CORPORATE_OPENING_BASIS_READ_SESSION_PG_SQL"),
    ("discovery_page", "PAPER_CORPORATE_OPENING_BASIS_DISCOVERY_PAGE_PG_SQL"),
    ("history", "PAPER_CORPORATE_OPENING_BASIS_HISTORY_PG_SQL"),
)

# Dynamic `pendingBuyStore.ts` column-toggle keys expanded across BOTH `with_turns` and `base_cols`
PENDING_BUY_TOGGLE_KEYS: dict[str, tuple[str, str]] = {
    "paper:read:7a8b86c752bce6cd": (
        "buildPendingBuyOpenItemsPgSql(true)",
        "buildPendingBuyOpenItemsPgSql(false)",
    ),
    "paper:read:c6d469e64ba535de": (
        "buildPendingBuyAllItemsPgSql(true)",
        "buildPendingBuyAllItemsPgSql(false)",
    ),
    "paper:read:59021c5d6a33cc4c": (
        "buildPendingBuyAllItemsPgSql(true)",
        "buildPendingBuyAllItemsPgSql(false)",
    ),
}

EXPANDED_INVENTORY_KEYS: frozenset[str] = frozenset(
    {
        ORDER_INTENT_ACQUIRE_KEY,
        ORDER_INTENT_RECOVER_KEY,
        P5_WINDOW_ROWS_KEY,
        CORP_OPENING_EVENT_QUERY_KEY,
        *PENDING_BUY_TOGGLE_KEYS.keys(),
    }
)


@dataclass(frozen=True)
class PaperNgDualSql:
    statement_key: str
    inventory_key: str
    file: str
    domain: str
    direction: str
    d1_sql: str
    pg_sql: str
    pg_symbol: str
    is_system_meta: bool = False


# Exact 1:1 mapping for all 241 non-expanded pending inventory keys -> (file, pg_symbol)
# (248 pending - 7 expanded = 241 direct keys; expanded keys add 20 concrete variants -> 261 total pairs!)
STATEMENT_KEY_TO_PG_SYMBOL: dict[str, tuple[str, str]] = {
    # 1. ml-controller/services/paired_native_registration.py (2 real D1/PG queries)
    "learning:read:8b2de3b898665055": (
        "ml-controller/services/paired_native_registration.py",
        "PG_PAIRED_NATIVE_REGISTRATION_EXISTS_SQL",
    ),
    "market:read:81a5874cde192642": (
        "ml-controller/services/paired_native_registration.py",
        "PG_PAIRED_NATIVE_INITIAL_MARK_SQL",
    ),
    # 2. worker/src/lib/dailyExecutionPaperLineage.ts (5 pending)
    "paper:read:097bcb30eef6593b": (
        "worker/src/lib/dailyExecutionPaperLineage.ts",
        "DAILY_LINEAGE_PAPER_SNAPSHOT_PG_SQL",
    ),
    "paper:read:32f8858316909659": (
        "worker/src/lib/dailyExecutionPaperLineage.ts",
        "DAILY_LINEAGE_PAPER_ORDERS_COUNT_PG_SQL",
    ),
    "paper:read:59991249dbcbffed": (
        "worker/src/lib/dailyExecutionPaperLineage.ts",
        "DAILY_LINEAGE_PAPER_EVENTS_COUNT_PG_SQL",
    ),
    "paper:read:25296604c8a1e89b": (
        "worker/src/lib/dailyExecutionPaperLineage.ts",
        "DAILY_LINEAGE_PAPER_SNAPSHOT_COUNT_PG_SQL",
    ),
    "ops:read:1922f13cb6523bd5": (
        "worker/src/lib/dailyExecutionPaperLineage.ts",
        "DAILY_LINEAGE_OPS_CLOSURE_ARTIFACTS_PG_SQL",
    ),
    # 3. worker/src/lib/dateUtils.ts (2)
    "paper:read:e234df77e159db48": ("worker/src/lib/dateUtils.ts", "PAPER_AVAILABLE_CASH_ACCOUNT_PG_SQL"),
    "paper:read:ead76cc1a7ebb0c8": (
        "worker/src/lib/dateUtils.ts",
        "PAPER_AVAILABLE_CASH_SETTLEMENT_BUCKETS_PG_SQL",
    ),
    # 4. worker/src/lib/intradayPortfolioRisk.ts (4)
    "paper:read:3e13a0a28418df08": (
        "worker/src/lib/intradayPortfolioRisk.ts",
        "PAPER_P9_INTRADAY_NAV_READ_PG_SQL",
    ),
    "paper:write:de4a89c9a15f6085": (
        "worker/src/lib/intradayPortfolioRisk.ts",
        "PAPER_P9_INTRADAY_NAV_ADOPT_UPSERT_PG_SQL",
    ),
    "paper:write:7749572fa0598484": (
        "worker/src/lib/intradayPortfolioRisk.ts",
        "PAPER_P9_INTRADAY_NAV_CHECK_UPSERT_PG_SQL",
    ),
    "paper:write:95f33da0830876cf": (
        "worker/src/lib/intradayPortfolioRisk.ts",
        "PAPER_P9_INTRADAY_NAV_GUARDED_UPSERT_PG_SQL",
    ),
    # 5. worker/src/lib/l4AccountContext.ts (12)
    "paper:read:bd1650a2c186734e": (
        "worker/src/lib/l4AccountContext.ts",
        "L4_ACCOUNT_CONTEXT_HEAD_PLAN_PG_SQL",
    ),
    "paper:read:3862f2ccc3853ef9": (
        "worker/src/lib/l4AccountContext.ts",
        "L4_ACCOUNT_CONTEXT_MAX_ORDER_ID_PG_SQL",
    ),
    "paper:read:8a042547b5070b7f": ("worker/src/lib/l4AccountContext.ts", "L4_ACCOUNT_CONTEXT_CASH_PG_SQL"),
    "paper:read:25d9f88a9d14a2e5": (
        "worker/src/lib/l4AccountContext.ts",
        "L4_ACCOUNT_CONTEXT_POSITIONS_PG_SQL",
    ),
    "paper:read:d0aa619acb9a3cc1": (
        "worker/src/lib/l4AccountContext.ts",
        "L4_ACCOUNT_CONTEXT_RUNNING_BUY_INTENTS_COUNT_PG_SQL",
    ),
    "paper:read:f6e6d26f4f1d55cf": (
        "worker/src/lib/l4AccountContext.ts",
        "L4_ACCOUNT_CONTEXT_SUBMITTING_EXIT_INTENTS_COUNT_PG_SQL",
    ),
    "paper:read:4a26fc7d523ea956": ("worker/src/lib/l4AccountContext.ts", "L4_ACCOUNT_CONTEXT_CASH_PG_SQL"),
    "paper:read:e2941459616905a2": (
        "worker/src/lib/l4AccountContext.ts",
        "L4_ACCOUNT_CONTEXT_POSITIONS_ORDERED_PG_SQL",
    ),
    "paper:read:81b809c496f22d27": (
        "worker/src/lib/l4AccountContext.ts",
        "L4_ACCOUNT_CONTEXT_HEAD_PLAN_PG_SQL",
    ),
    "paper:read:0b186182207f0164": (
        "worker/src/lib/l4AccountContext.ts",
        "L4_ACCOUNT_CONTEXT_MAX_ORDER_ID_PG_SQL",
    ),
    "paper:read:b16d58dbb54e91f0": (
        "worker/src/lib/l4AccountContext.ts",
        "L4_ACCOUNT_CONTEXT_ACTIVE_REPLAN_REQUESTS_PG_SQL",
    ),
    "core:read:200bfca638bd02f0": (
        "worker/src/lib/l4AccountContext.ts",
        "buildL4AccountContextStockSectorsPgSql(2)",
    ),
    # 6. worker/src/lib/l4AccountReward.ts (7)
    "paper:read:ddbf41ca2a185f4e": ("worker/src/lib/l4AccountReward.ts", "L4_REWARD_ACTIVATED_PLANS_PG_SQL"),
    "paper:read:0850c5599df02c71": ("worker/src/lib/l4AccountReward.ts", "L4_REWARD_DAILY_PLAN_HEAD_PG_SQL"),
    "paper:read:244947a288966a3c": ("worker/src/lib/l4AccountReward.ts", "L4_REWARD_MANUAL_ORDERS_COUNT_PG_SQL"),
    "paper:read:abef6e465bb38e0d": ("worker/src/lib/l4AccountReward.ts", "L4_REWARD_HOLDINGS_LIFECYCLE_PG_SQL"),
    "paper:read:a55d3550e067c4f3": ("worker/src/lib/l4AccountReward.ts", "L4_REWARD_DAY_ORDER_NOTES_PG_SQL"),
    "paper:write:a03dbc44c661164d": ("worker/src/lib/l4AccountReward.ts", "L4_REWARD_INSERT_RECEIPT_PG_SQL"),
    "paper:read:825744fb39c8fb26": ("worker/src/lib/l4AccountReward.ts", "L4_REWARD_READ_RECEIPT_PG_SQL"),
    # 7. worker/src/lib/l4EntryContinuation.ts (3)
    "paper:read:3b6ddb3c94f16896": (
        "worker/src/lib/l4EntryContinuation.ts",
        "L4_ENTRY_CONTINUATION_ORDERS_PG_SQL",
    ),
    "paper:write:b3203ecd36817cde": (
        "worker/src/lib/l4EntryContinuation.ts",
        "L4_ENTRY_CAPPED_COMPLETION_INSERT_PG_SQL",
    ),
    "paper:read:42be761f3f718b98": (
        "worker/src/lib/l4EntryContinuation.ts",
        "L4_ENTRY_CAPPED_COMPLETION_READ_PG_SQL",
    ),
    # 8. worker/src/lib/l4PortfolioPlan.ts (10)
    "ops:write:45690a74339723cb": (
        "worker/src/lib/l4PortfolioPlan.ts",
        "L4_PORTFOLIO_PLAN_LOG_PAYLOAD_SIZE_PG_SQL",
    ),
    "paper:read:9c1614c91fba0290": (
        "worker/src/lib/l4PortfolioPlan.ts",
        "L4_PORTFOLIO_PLAN_ACTIVATED_FOR_SIGNAL_DATE_PG_SQL",
    ),
    "paper:write:558424e5258e777e": ("worker/src/lib/l4PortfolioPlan.ts", "L4_PORTFOLIO_PLAN_INSERT_PG_SQL"),
    "paper:write:f13906f10a386956": ("worker/src/lib/l4PortfolioPlan.ts", "L4_PORTFOLIO_PLAN_CAS_HEAD_PG_SQL"),
    "paper:write:03e0c95fd3acdc6f": ("worker/src/lib/l4PortfolioPlan.ts", "L4_PORTFOLIO_PLAN_ACTIVATE_PG_SQL"),
    "paper:read:320161607c6ae30d": (
        "worker/src/lib/l4PortfolioPlan.ts",
        "L4_PORTFOLIO_PLAN_READ_PAYLOAD_AND_SNAPSHOT_PG_SQL",
    ),
    "paper:read:132a9ed0299c14d8": ("worker/src/lib/l4PortfolioPlan.ts", "L4_PORTFOLIO_PLAN_READ_HEAD_PG_SQL"),
    "paper:read:7092601bf6618d80": (
        "worker/src/lib/l4PortfolioPlan.ts",
        "L4_PORTFOLIO_PLAN_READ_ACTIVATED_BY_ID_PG_SQL",
    ),
    "paper:read:d05576ab79c30e91": (
        "worker/src/lib/l4PortfolioPlan.ts",
        "L4_PORTFOLIO_PLAN_READ_ACTIVE_HEAD_PAYLOAD_PG_SQL",
    ),
    "learning:read:bbc8d443350a9fe0": (
        "worker/src/lib/l4PortfolioPlan.ts",
        "L4_PORTFOLIO_PLAN_ACTIVE8_POINTER_PG_SQL",
    ),
    # 9. worker/src/lib/l4Replan.ts (7)
    "paper:write:93fb7bc66667afea": ("worker/src/lib/l4Replan.ts", "L4_REPLAN_INSERT_OUTBOX_PG_SQL"),
    "paper:write:0143b11648d6b8dc": ("worker/src/lib/l4Replan.ts", "L4_REPLAN_EXPIRE_STALE_OUTBOX_PG_SQL"),
    "paper:write:9f0d91306c59af14": ("worker/src/lib/l4Replan.ts", "L4_REPLAN_EXPIRE_DEBATE_OUTBOX_PG_SQL"),
    "paper:read:241c65a04039d473": ("worker/src/lib/l4Replan.ts", "L4_REPLAN_PENDING_OUTBOX_FOR_DATE_PG_SQL"),
    "paper:write:e9cda3f3130ac9a4": ("worker/src/lib/l4Replan.ts", "L4_REPLAN_COMPLETE_OUTBOX_PG_SQL"),
    "paper:write:a8ac79b5c887ec6c": ("worker/src/lib/l4Replan.ts", "L4_REPLAN_FAIL_OUTBOX_ATTEMPT_PG_SQL"),
    "paper:read:a6bda5889a2d9954": ("worker/src/lib/l4Replan.ts", "L4_REPLAN_PENDING_OUTBOX_COUNT_PG_SQL"),
    # 10. worker/src/lib/l4RotationGate.ts (6)
    "paper:read:e67db0746ab06d8f": (
        "worker/src/lib/l4RotationGate.ts",
        "L4_ROTATION_BUY_ORDERS_WINDOW_PG_SQL",
    ),
    "paper:read:07a5a32ea369a333": (
        "worker/src/lib/l4RotationGate.ts",
        "L4_ROTATION_EXECUTION_EVENTS_RECENT_PG_SQL",
    ),
    "paper:read:f13f7eac9d0e74bc": (
        "worker/src/lib/l4RotationGate.ts",
        "L4_ROTATION_ACTIVE_REPLAN_REQUESTS_PG_SQL",
    ),
    "paper:read:5d771a2ccc5e698f": (
        "worker/src/lib/l4RotationGate.ts",
        "L4_ROTATION_SYMBOL_BUY_ORDERS_WINDOW_PG_SQL",
    ),
    "paper:read:8e536a45bbe72ebd": (
        "worker/src/lib/l4RotationGate.ts",
        "L4_ROTATION_POOLED_BUY_SPEND_PG_SQL",
    ),
    "core:read:6c27a0164ac6fca0": (
        "worker/src/lib/l4RotationGate.ts",
        "buildL4RotationStockSectorsPgSql(2)",
    ),
    # 11. worker/src/lib/l4UnfillableFeedback.ts (5)
    "paper:read:787c3aa07447ac33": (
        "worker/src/lib/l4UnfillableFeedback.ts",
        "L4_UNFILLABLE_ACTIVATED_PLANS_PG_SQL",
    ),
    "paper:read:f210ddc9912daee3": (
        "worker/src/lib/l4UnfillableFeedback.ts",
        "L4_UNFILLABLE_BUY_ORDERS_PG_SQL",
    ),
    "paper:read:ffe1e53fb54f503f": (
        "worker/src/lib/l4UnfillableFeedback.ts",
        "L4_UNFILLABLE_TECH_DECISION_COUNTS_PG_SQL",
    ),
    "paper:read:2fcde495b0dbd5ee": (
        "worker/src/lib/l4UnfillableFeedback.ts",
        "L4_UNFILLABLE_PENDING_BUY_COUNTS_PG_SQL",
    ),
    "paper:read:7f13db3c3813e45a": (
        "worker/src/lib/l4UnfillableFeedback.ts",
        "L4_UNFILLABLE_FEEDBACK_RECORDED_PG_SQL",
    ),
    # 12. worker/src/lib/nativePaperExecutionFrame.ts (3)
    "paper:read:6669f8546b0cd2f8": (
        "worker/src/lib/nativePaperExecutionFrame.ts",
        "NATIVE_PAPER_FRAME_ACCOUNT_EXISTS_PG_SQL",
    ),
    "paper:read:3042eefaf90c7eb2": (
        "worker/src/lib/nativePaperExecutionFrame.ts",
        "NATIVE_PAPER_FRAME_ORDER_WATERMARK_PG_SQL",
    ),
    "paper:read:a6baed1188378c23": (
        "worker/src/lib/nativePaperExecutionFrame.ts",
        "NATIVE_PAPER_FRAME_NEW_ORDERS_PG_SQL",
    ),
    # 13. worker/src/lib/paperAccountValue.ts (1)
    "paper:read:523007008f00f0a0": (
        "worker/src/lib/paperAccountValue.ts",
        "PAPER_UNSETTLED_SETTLEMENT_SUMMARY_PG_SQL",
    ),
    # 14. worker/src/lib/paperActiveChallenger.ts (4)
    "paper:write:5cc65647fd71ba75": (
        "worker/src/lib/paperActiveChallenger.ts",
        "PAPER_CHALLENGER_UPSERT_CANDIDATE_PG_SQL",
    ),
    "paper:write:4f2504ef58591b8f": (
        "worker/src/lib/paperActiveChallenger.ts",
        "PAPER_CHALLENGER_INSERT_ATTRIBUTION_PG_SQL",
    ),
    "paper:write:807107abcb8a235d": (
        "worker/src/lib/paperActiveChallenger.ts",
        "PAPER_CHALLENGER_UPSERT_DAILY_METRICS_PG_SQL",
    ),
    "paper:write:7a9ba404bf2cc6f8": (
        "worker/src/lib/paperActiveChallenger.ts",
        "PAPER_CHALLENGER_INSERT_PROMOTION_AUDIT_PG_SQL",
    ),
    # 15. worker/src/lib/paperAtrOnceState.ts (2)
    "paper:read:0d0c5185b02dac81": ("worker/src/lib/paperAtrOnceState.ts", "PAPER_ATR_ONCE_READ_PG_SQL"),
    "paper:write:a4a1c6c4f302f1aa": (
        "worker/src/lib/paperAtrOnceState.ts",
        "PAPER_ATR_ONCE_LATCH_UPSERT_PG_SQL",
    ),
    # 16. worker/src/lib/paperCorporateActions.ts (25)
    "paper:read:de00859b5c0759aa": (
        "worker/src/lib/paperCorporateActions.ts",
        "PAPER_CORPORATE_OUTSTANDING_ENTITLEMENTS_PG_SQL",
    ),
    "paper:read:6eb821e1f5538a42": (
        "worker/src/lib/paperCorporateActions.ts",
        "PAPER_CORPORATE_APPLIED_CONVERSION_EVENTS_PG_SQL",
    ),
    "paper:read:d144abfa9ee8fe8a": (
        "worker/src/lib/paperCorporateActions.ts",
        "PAPER_CORPORATE_SESSION_CHECKSUM_PG_SQL",
    ),
    "paper:read:f2f9acd7f6ce411d": (
        "worker/src/lib/paperCorporateActions.ts",
        "PAPER_CORPORATE_PREV_SESSION_DATE_PG_SQL",
    ),
    "paper:read:bea27ad50f82cffa": (
        "worker/src/lib/paperCorporateActions.ts",
        "PAPER_CORPORATE_OPEN_POSITIONS_ENTRY_DATES_PG_SQL",
    ),
    "paper:read:00f6be4fe4ed37c7": (
        "worker/src/lib/paperCorporateActions.ts",
        "PAPER_CORPORATE_SESSION_CHECKSUM_PG_SQL",
    ),
    "paper:read:a9e25d2f1aabc3cc": (
        "worker/src/lib/paperCorporateActions.ts",
        "PAPER_CORPORATE_OPEN_POSITIONS_ALL_PG_SQL",
    ),
    "paper:write:b331eed0bae4d51a": (
        "worker/src/lib/paperCorporateActions.ts",
        "PAPER_CORPORATE_UPDATE_ENTITLEMENT_RIGHTS_PG_SQL",
    ),
    "paper:write:f16662366572660b": (
        "worker/src/lib/paperCorporateActions.ts",
        "PAPER_CORPORATE_UPDATE_ENTITLEMENT_PAYABLE_PG_SQL",
    ),
    "paper:read:bccc1c9f135800f5": (
        "worker/src/lib/paperCorporateActions.ts",
        "PAPER_CORPORATE_APPLIED_CONVERSION_EVENTS_PG_SQL",
    ),
    "paper:read:13ff1c65b1bcb385": (
        "worker/src/lib/paperCorporateActions.ts",
        "PAPER_CORPORATE_HAS_ORDER_SINCE_PG_SQL",
    ),
    "paper:read:6605d9b90c9fd974": (
        "worker/src/lib/paperCorporateActions.ts",
        "PAPER_CORPORATE_GET_ENTITLEMENT_PG_SQL",
    ),
    "paper:write:0d5d3a63abe4ec3c": (
        "worker/src/lib/paperCorporateActions.ts",
        "PAPER_CORPORATE_INSERT_ENTITLEMENT_FULL_PG_SQL",
    ),
    "paper:write:d7da4c0bf3cd488e": (
        "worker/src/lib/paperCorporateActions.ts",
        "PAPER_CORPORATE_INSERT_EVENT_NO_SYMBOL_PG_SQL",
    ),
    "paper:write:891104829488e2ae": (
        "worker/src/lib/paperCorporateActions.ts",
        "PAPER_CORPORATE_UPDATE_POSITION_SHARES_PG_SQL",
    ),
    "paper:write:ea295453ee85c819": (
        "worker/src/lib/paperCorporateActions.ts",
        "PAPER_CORPORATE_INSERT_EVENT_WITH_SYMBOL_PG_SQL",
    ),
    "paper:write:565af2fecf2e0475": (
        "worker/src/lib/paperCorporateActions.ts",
        "PAPER_CORPORATE_ADJUST_POSITION_BASIS_PG_SQL",
    ),
    "paper:write:a06c2e9e5f5c3587": (
        "worker/src/lib/paperCorporateActions.ts",
        "PAPER_CORPORATE_INSERT_ENTITLEMENT_RIGHTS_PG_SQL",
    ),
    "paper:read:4f4819f52ae74530": (
        "worker/src/lib/paperCorporateActions.ts",
        "PAPER_CORPORATE_ENTITLEMENT_PRESENT_PG_SQL",
    ),
    "paper:write:e1e7de0432f6c0d3": (
        "worker/src/lib/paperCorporateActions.ts",
        "PAPER_CORPORATE_INSERT_ENTITLEMENT_FULL_PG_SQL",
    ),
    "paper:write:ad99586113d8f8cc": (
        "worker/src/lib/paperCorporateActions.ts",
        "PAPER_CORPORATE_SETTLE_ENTITLEMENT_PG_SQL",
    ),
    "paper:write:ceb3f1ea28e245a7": (
        "worker/src/lib/paperCorporateActions.ts",
        "PAPER_CORPORATE_CREDIT_ACCOUNT_CASH_PG_SQL",
    ),
    "paper:write:d78ca8555231d69f": (
        "worker/src/lib/paperCorporateActions.ts",
        "PAPER_CORPORATE_UPSERT_STOCK_DIVIDEND_POSITION_PG_SQL",
    ),
    "paper:write:03bea5729b46be37": (
        "worker/src/lib/paperCorporateActions.ts",
        "PAPER_CORPORATE_SETTLE_ENTITLEMENT_PG_SQL",
    ),
    "paper:write:983feeda8deaf3dd": (
        "worker/src/lib/paperCorporateActions.ts",
        "PAPER_CORPORATE_INSERT_SESSION_PG_SQL",
    ),
    # 17. worker/src/lib/paperCorporateOpeningBasis.ts (1 direct + 1 expanded)
    "paper:write:eb54e4696a83ba27": (
        "worker/src/lib/paperCorporateOpeningBasis.ts",
        "PAPER_CORPORATE_OPENING_BASIS_INSERT_PG_SQL",
    ),
    # 18. worker/src/lib/paperCorporateSource.ts (2 — deferred from PR #903)
    "paper:read:b96602bd68a23677": (
        "worker/src/lib/paperCorporateSource.ts",
        "PAPER_CORPORATE_SOURCE_OPEN_POSITIONS_PG_SQL",
    ),
    "paper:read:002b6cd8ae55e166": (
        "worker/src/lib/paperCorporateSource.ts",
        "PAPER_CORPORATE_SOURCE_OUTSTANDING_ENTITLEMENTS_PG_SQL",
    ),
    # 19. worker/src/lib/paperDailyPlan.ts (8)
    "paper:read:2cb75528be3c73fa": (
        "worker/src/lib/paperDailyPlan.ts",
        "PAPER_DAILY_PLAN_HEAD_CHECKSUM_PG_SQL",
    ),
    "paper:write:d34d1caa799b3a91": (
        "worker/src/lib/paperDailyPlan.ts",
        "PAPER_DAILY_PLAN_INSERT_INITIAL_REVIEW_PG_SQL",
    ),
    "paper:write:92fbb1acbc44cb43": (
        "worker/src/lib/paperDailyPlan.ts",
        "PAPER_DAILY_PLAN_INSERT_INITIAL_HEAD_PG_SQL",
    ),
    "paper:read:7fddcdf1e3e3e1f6": (
        "worker/src/lib/paperDailyPlan.ts",
        "PAPER_DAILY_PLAN_READ_HEAD_REVIEW_PAYLOAD_PG_SQL",
    ),
    "paper:write:bc88256c7c426480": (
        "worker/src/lib/paperDailyPlan.ts",
        "PAPER_DAILY_PLAN_INSERT_REVISION_REVIEW_PG_SQL",
    ),
    "paper:write:dabf0b440c9c5bc7": (
        "worker/src/lib/paperDailyPlan.ts",
        "PAPER_DAILY_PLAN_CAS_ADVANCE_HEAD_PG_SQL",
    ),
    "paper:read:4a0a7f460577167f": (
        "worker/src/lib/paperDailyPlan.ts",
        "PAPER_DAILY_PLAN_HEAD_CHECKSUM_AND_PLAN_PG_SQL",
    ),
    "paper:read:db01002a29ea5c74": (
        "worker/src/lib/paperDailyPlan.ts",
        "PAPER_DAILY_PLAN_REVIEW_PAYLOAD_BY_CHECKSUM_PG_SQL",
    ),
    # 20. worker/src/lib/paperDailyPlanRuntime.ts (1)
    "paper:read:de602f93974db33c": (
        "worker/src/lib/paperDailyPlanRuntime.ts",
        "PAPER_DAILY_PLAN_RUNTIME_READ_REVIEW_PG_SQL",
    ),
    # 21. worker/src/lib/paperEntryTasks.ts (22)
    "market:read:437f921d4a7aa302": (
        "worker/src/lib/paperEntryTasks.ts",
        "buildIntradayTechnicalBaselinePgSql(2)",
    ),
    "paper:read:2fc2bdf5e4907bb7": (
        "worker/src/lib/paperEntryTasks.ts",
        "PAPER_ENTRY_FINLAB_L5_HISTORY_PG_SQL",
    ),
    "paper:read:96265562bd0eac86": (
        "worker/src/lib/paperEntryTasks.ts",
        "PAPER_ENTRY_HAS_FILLED_BUY_TODAY_PG_SQL",
    ),
    "paper:read:93386eacc19f22e7": ("worker/src/lib/paperEntryTasks.ts", "PAPER_ENTRY_ACCOUNT_PG_SQL"),
    "paper:read:22fab70817ffa7fc": (
        "worker/src/lib/paperEntryTasks.ts",
        "PAPER_ENTRY_OPEN_POSITIONS_BASIC_PG_SQL",
    ),
    "core:read:3a10a867706d5ea1": (
        "worker/src/lib/paperEntryTasks.ts",
        "buildPaperEntryStockNamesPgSql(2)",
    ),
    "paper:read:0d90263b57f94a22": (
        "worker/src/lib/paperEntryTasks.ts",
        "PAPER_ENTRY_L4_REPLACEMENT_EVENTS_PG_SQL",
    ),
    "paper:read:b63d111f9bbd489d": (
        "worker/src/lib/paperEntryTasks.ts",
        "PAPER_ENTRY_UNSETTLED_RECENT_SELLS_PG_SQL",
    ),
    "paper:read:f741fb2956d19e38": (
        "worker/src/lib/paperEntryTasks.ts",
        "PAPER_ENTRY_TODAY_BUY_SPEND_PG_SQL",
    ),
    "paper:read:1576ce30cf3abc2b": (
        "worker/src/lib/paperEntryTasks.ts",
        "PAPER_ENTRY_OPEN_POSITIONS_RISK_PG_SQL",
    ),
    "core:read:53636dd9c418ca53": (
        "worker/src/lib/paperEntryTasks.ts",
        "buildPaperEntryStockSectorsPgSql(2)",
    ),
    "paper:read:de21d9c6fea91652": (
        "worker/src/lib/paperEntryTasks.ts",
        "PAPER_ENTRY_OPEN_POSITIONS_WITH_NAME_PG_SQL",
    ),
    "paper:read:453cfa4b5af55b3e": (
        "worker/src/lib/paperEntryTasks.ts",
        "PAPER_ENTRY_OPEN_POSITIONS_COUNT_PG_SQL",
    ),
    "core:read:7fd372f5fa688b2d": (
        "worker/src/lib/paperEntryTasks.ts",
        "PAPER_ENTRY_SINGLE_STOCK_SECTOR_PG_SQL",
    ),
    "paper:read:af2a2b8ee6235df5": (
        "worker/src/lib/paperEntryTasks.ts",
        "PAPER_ENTRY_POSITION_FOR_BUY_PG_SQL",
    ),
    "paper:read:be75e938dbc49688": (
        "worker/src/lib/paperEntryTasks.ts",
        "PAPER_ENTRY_POSITION_SHARES_PG_SQL",
    ),
    "paper:write:c8eec34ee472ef0f": (
        "worker/src/lib/paperEntryTasks.ts",
        "PAPER_ENTRY_UPSERT_POSITION_PG_SQL",
    ),
    "paper:write:9ae6f927335e3f97": (
        "worker/src/lib/paperEntryTasks.ts",
        "PAPER_ENTRY_INSERT_BUY_ORDER_PG_SQL",
    ),
    "paper:read:1d8ed3efd8811e2d": (
        "worker/src/lib/paperEntryTasks.ts",
        "PAPER_ENTRY_LAST_BUY_ORDER_ID_PG_SQL",
    ),
    "paper:write:bb8347e9b01b6946": (
        "worker/src/lib/paperEntryTasks.ts",
        "PAPER_ENTRY_INSERT_ORDER_SIZING_PG_SQL",
    ),
    "paper:write:0a7079f9afcb27cd": (
        "worker/src/lib/paperEntryTasks.ts",
        "PAPER_ENTRY_INSERT_BUY_SETTLEMENT_PG_SQL",
    ),
    "core:read:7e120fe7826f1edd": (
        "worker/src/lib/paperEntryTasks.ts",
        "PAPER_ENTRY_RECO_SCORE_COMPONENTS_PG_SQL",
    ),
    "paper:write:8ae493dfff35dad1": (
        "worker/src/lib/paperEntryTasks.ts",
        "PAPER_ENTRY_UPSERT_DECISION_LOG_PG_SQL",
    ),
    # 22. worker/src/lib/paperExecutionEvents.ts (1)
    "paper:write:c580b7a7f9ac7e2a": (
        "worker/src/lib/paperExecutionEvents.ts",
        "PAPER_EXECUTION_EVENT_INSERT_PG_SQL",
    ),
    # 23. worker/src/lib/paperExitTasks.ts (26)
    "paper:write:440ea3b6812e3a79": (
        "worker/src/lib/paperExitTasks.ts",
        "PAPER_EXIT_UPDATE_POSITION_TRAIL_PG_SQL",
    ),
    "paper:write:cce50cca18b3c793": (
        "worker/src/lib/paperExitTasks.ts",
        "PAPER_EXIT_SUPERSEDE_PENDING_BY_NEW_STOP_PG_SQL",
    ),
    "paper:read:581db30b2cdd697b": (
        "worker/src/lib/paperExitTasks.ts",
        "PAPER_EXIT_FIND_PENDING_INTENT_PG_SQL",
    ),
    "paper:write:72115afbcd702296": (
        "worker/src/lib/paperExitTasks.ts",
        "PAPER_EXIT_UPDATE_PENDING_INTENT_PG_SQL",
    ),
    "paper:write:6b9e9f53b003d204": (
        "worker/src/lib/paperExitTasks.ts",
        "PAPER_EXIT_RESOLVE_PENDING_INTENT_PG_SQL",
    ),
    "paper:write:540e663dfa491c29": (
        "worker/src/lib/paperExitTasks.ts",
        "PAPER_EXIT_SUPERSEDE_PENDING_BY_RESOLUTION_PG_SQL",
    ),
    "paper:read:92f1e893714aa63c": (
        "worker/src/lib/paperExitTasks.ts",
        "PAPER_EXIT_DAYTRADE_POSITIONS_PG_SQL",
    ),
    "paper:write:324651c789a768ac": (
        "worker/src/lib/paperExitTasks.ts",
        "PAPER_EXIT_DELETE_POSITION_PG_SQL",
    ),
    "paper:write:9900c25d26bc3aac": (
        "worker/src/lib/paperExitTasks.ts",
        "PAPER_EXIT_INSERT_DAYTRADE_SELL_ORDER_PG_SQL",
    ),
    "paper:read:dc9cbfba115e1a9b": (
        "worker/src/lib/paperExitTasks.ts",
        "PAPER_EXIT_POSITIONS_WITH_ENTRY_NOTE_PG_SQL",
    ),
    "core:read:f1f27ac52b093927": (
        "worker/src/lib/paperExitTasks.ts",
        "buildPaperExitSellRecommendationsPgSql(2)",
    ),
    "paper:write:67e15db958fb72fc": (
        "worker/src/lib/paperExitTasks.ts",
        "PAPER_EXIT_DELETE_POSITION_PG_SQL",
    ),
    "paper:write:60c2bd1ecf01fc4b": (
        "worker/src/lib/paperExitTasks.ts",
        "PAPER_EXIT_INSERT_EOD_SELL_ORDER_PG_SQL",
    ),
    "paper:write:cecd36c711b615da": (
        "worker/src/lib/paperExitTasks.ts",
        "PAPER_EXIT_UPDATE_POSITION_EOD_TP1_PG_SQL",
    ),
    "paper:write:2c3e36535b6613b1": (
        "worker/src/lib/paperExitTasks.ts",
        "PAPER_EXIT_INSERT_EOD_TP1_SELL_ORDER_PG_SQL",
    ),
    "paper:read:816fc0f68d9fb52e": (
        "worker/src/lib/paperExitTasks.ts",
        "PAPER_EXIT_POSITIONS_WITH_ENTRY_NOTE_PG_SQL",
    ),
    "paper:read:3349fafda81854c7": (
        "worker/src/lib/paperExitTasks.ts",
        "PAPER_EXIT_RECENT_QUOTE_UNAVAILABLE_EVENT_PG_SQL",
    ),
    "paper:read:f8bb75f00745f12e": (
        "worker/src/lib/paperExitTasks.ts",
        "buildPaperExitUnreliableAllocatorSellSymbolsPgSql(2)",
    ),
    "paper:read:b374aca583216af7": ("worker/src/lib/paperExitTasks.ts", "PAPER_EXIT_ACCOUNT_CASH_PG_SQL"),
    "paper:read:569814b1c811a379": (
        "worker/src/lib/paperExitTasks.ts",
        "PAPER_EXIT_LATEST_OR15_VWAP_HOLDING_EVENT_PG_SQL",
    ),
    "paper:write:62db06dc4387ce2c": (
        "worker/src/lib/paperExitTasks.ts",
        "PAPER_EXIT_DELETE_POSITION_PG_SQL",
    ),
    "paper:write:908b13b6b5d7a613": (
        "worker/src/lib/paperExitTasks.ts",
        "PAPER_EXIT_UPDATE_POSITION_INTRADAY_PARTIAL_PG_SQL",
    ),
    "paper:write:90820c620693cf9e": (
        "worker/src/lib/paperExitTasks.ts",
        "PAPER_EXIT_INSERT_INTRADAY_EXIT_SELL_ORDER_PG_SQL",
    ),
    "paper:write:1cc0d3655e632fda": (
        "worker/src/lib/paperExitTasks.ts",
        "PAPER_EXIT_UPDATE_POSITION_INTRADAY_PARTIAL_PG_SQL",
    ),
    "paper:write:8e7c47d100d29d3d": (
        "worker/src/lib/paperExitTasks.ts",
        "PAPER_EXIT_INSERT_GENERIC_SELL_ORDER_PG_SQL",
    ),
    # 24. worker/src/lib/paperIntradayPriceCache.ts (3)
    "core:read:25bd0689760cdd72": (
        "worker/src/lib/paperIntradayPriceCache.ts",
        "buildPaperIntradaySymbolMarketsPgSql(2)",
    ),
    "paper:read:fd8d5c3cfa97e8ff": (
        "worker/src/lib/paperIntradayPriceCache.ts",
        "PAPER_INTRADAY_CACHE_OPEN_POSITIONS_PG_SQL",
    ),
    "paper:read:2d4a7641e5bfa68f": (
        "worker/src/lib/paperIntradayPriceCache.ts",
        "PAPER_INTRADAY_CACHE_OPEN_POSITIONS_PG_SQL",
    ),
    # 25. worker/src/lib/paperKellyCalibration.ts (6)
    "paper:read:57a8fe01240d2df0": (
        "worker/src/lib/paperKellyCalibration.ts",
        "PAPER_KELLY_LOAD_ORDERS_BEFORE_PG_SQL",
    ),
    "paper:write:ad9d3ea3e8988fd9": (
        "worker/src/lib/paperKellyCalibration.ts",
        "PAPER_KELLY_INSERT_RUN_PG_SQL",
    ),
    "paper:write:2bfeec481008bc9c": (
        "worker/src/lib/paperKellyCalibration.ts",
        "PAPER_KELLY_INSERT_ARTIFACT_PG_SQL",
    ),
    "paper:write:73bde90435a23c9a": (
        "worker/src/lib/paperKellyCalibration.ts",
        "PAPER_KELLY_UPSERT_HEAD_PG_SQL",
    ),
    "paper:read:43e752a48fb4b3a8": (
        "worker/src/lib/paperKellyCalibration.ts",
        "PAPER_KELLY_RUN_SUMMARY_PG_SQL",
    ),
    "paper:read:99f5e461b5d3f40b": (
        "worker/src/lib/paperKellyCalibration.ts",
        "PAPER_KELLY_LOAD_PROMOTED_BEFORE_PG_SQL",
    ),
    # 26. worker/src/lib/paperOrRangeState.ts (3)
    "paper:read:8d1f0a1d64ca7fb6": ("worker/src/lib/paperOrRangeState.ts", "PAPER_OR_RANGE_READ_PG_SQL"),
    "paper:write:3138c918d24b12c7": (
        "worker/src/lib/paperOrRangeState.ts",
        "PAPER_OR_RANGE_CAS_UPDATE_PG_SQL",
    ),
    "paper:write:ca236a0ac33e2b42": ("worker/src/lib/paperOrRangeState.ts", "PAPER_OR_RANGE_INSERT_PG_SQL"),
    # 27. worker/src/lib/paperOrderIntent.ts (4 direct + 2 expanded across 4 modes)
    "paper:read:e0a1aa84fcb97710": (
        "worker/src/lib/paperOrderIntent.ts",
        "PAPER_ORDER_INTENT_READ_STATUS_PG_SQL",
    ),
    "paper:write:032f8ad4e87f3ed0": (
        "worker/src/lib/paperOrderIntent.ts",
        "PAPER_ORDER_INTENT_COMPLETE_PG_SQL",
    ),
    "paper:write:e20e4b350109d9bb": (
        "worker/src/lib/paperOrderIntent.ts",
        "PAPER_ORDER_INTENT_L4_BUY_SETTLEMENT_PG_SQL",
    ),
    "paper:write:c3994fec621b8215": (
        "worker/src/lib/paperOrderIntent.ts",
        "PAPER_ORDER_INTENT_L4_COMPLETE_PG_SQL",
    ),
    # 28. worker/src/lib/paperRotationAudit.ts (3)
    "paper:read:b6f769fcca382c15": (
        "worker/src/lib/paperRotationAudit.ts",
        "PAPER_ROTATION_AUDIT_ORDERS_PG_SQL",
    ),
    "paper:read:4764d76ef695f8b7": (
        "worker/src/lib/paperRotationAudit.ts",
        "PAPER_ROTATION_AUDIT_ENTITLEMENTS_PG_SQL",
    ),
    "paper:write:999938727ba440d4": (
        "worker/src/lib/paperRotationAudit.ts",
        "PAPER_ROTATION_AUDIT_UPSERT_OUTCOME_PG_SQL",
    ),
    # 29. worker/src/lib/paperSecondBreakoutState.ts (5)
    "paper:read:771d706c0a0cec12": (
        "worker/src/lib/paperSecondBreakoutState.ts",
        "PAPER_SECOND_BREAKOUT_READ_PG_SQL",
    ),
    "paper:write:52d3fd1d8a726274": (
        "worker/src/lib/paperSecondBreakoutState.ts",
        "PAPER_SECOND_BREAKOUT_LATCH_STATE_PG_SQL",
    ),
    "paper:write:853f33fe29780203": (
        "worker/src/lib/paperSecondBreakoutState.ts",
        "PAPER_SECOND_BREAKOUT_INSERT_SIGNAL_PG_SQL",
    ),
    "paper:write:277b34ac2704ad95": (
        "worker/src/lib/paperSecondBreakoutState.ts",
        "PAPER_SECOND_BREAKOUT_AUTHORIZE_PG_SQL",
    ),
    "paper:write:9f6e9bd91cdd8187": (
        "worker/src/lib/paperSecondBreakoutState.ts",
        "PAPER_SECOND_BREAKOUT_LATCH_DEADLINE_AUTH_PG_SQL",
    ),
    # 30. worker/src/lib/paperSellTransaction.ts (3)
    "paper:read:556f9bf798f081f8": (
        "worker/src/lib/paperSellTransaction.ts",
        "PAPER_SELL_TX_READ_SHARES_PG_SQL",
    ),
    "paper:write:f62f48997c81c8c3": (
        "worker/src/lib/paperSellTransaction.ts",
        "PAPER_SELL_TX_INSERT_SETTLEMENT_PG_SQL",
    ),
    "paper:read:96cc2a6bf1f6451c": (
        "worker/src/lib/paperSellTransaction.ts",
        "PAPER_SELL_TX_READ_LAST_ORDER_ID_PG_SQL",
    ),
    # 31. worker/src/lib/paperSettlementTasks.ts (2)
    "paper:write:b0f8a7299ca2a146": (
        "worker/src/lib/paperSettlementTasks.ts",
        "PAPER_SETTLEMENT_APPLY_CASH_PG_SQL",
    ),
    "paper:write:c17a5ca51dc1c870": (
        "worker/src/lib/paperSettlementTasks.ts",
        "PAPER_SETTLEMENT_MARK_SETTLED_PG_SQL",
    ),
    # 32. worker/src/lib/paperSnapshotAudit.ts (8)
    "paper:read:a15253b709d6577d": (
        "worker/src/lib/paperSnapshotAudit.ts",
        "PAPER_SNAPSHOT_AUDIT_NEGATIVE_SELLS_COUNT_PG_SQL",
    ),
    "paper:read:f6be6e7a81ae76df": (
        "worker/src/lib/paperSnapshotAudit.ts",
        "PAPER_SNAPSHOT_AUDIT_INVALID_SETTLEMENT_ORDER_COUNT_PG_SQL",
    ),
    "paper:read:6dba562b9d6e08d6": (
        "worker/src/lib/paperSnapshotAudit.ts",
        "PAPER_SNAPSHOT_AUDIT_NONPOSITIVE_SETTLEMENT_AMOUNT_COUNT_PG_SQL",
    ),
    "paper:read:143d33c37e4ece81": (
        "worker/src/lib/paperSnapshotAudit.ts",
        "PAPER_SNAPSHOT_AUDIT_INVALID_POSITIONS_COUNT_PG_SQL",
    ),
    "paper:read:f50d95293bd756ae": (
        "worker/src/lib/paperSnapshotAudit.ts",
        "PAPER_SNAPSHOT_AUDIT_NAV_SETTLEMENT_FLOWS_PG_SQL",
    ),
    "paper:read:f680c9a29095508c": (
        "worker/src/lib/paperSnapshotAudit.ts",
        "PAPER_SNAPSHOT_AUDIT_NAV_CORPORATE_FLOWS_PG_SQL",
    ),
    "paper:read:8c80a0962e04298f": (
        "worker/src/lib/paperSnapshotAudit.ts",
        "PAPER_SNAPSHOT_AUDIT_NAV_CONVERSION_EVENTS_PG_SQL",
    ),
    "paper:read:779c312d3cebf8e8": (
        "worker/src/lib/paperSnapshotAudit.ts",
        "PAPER_SNAPSHOT_AUDIT_PREV_VERIFIED_MARK_PG_SQL",
    ),
    # 33. worker/src/lib/paperSwingRuntime.ts (4)
    "paper:read:9b9c21e36d076b4a": (
        "worker/src/lib/paperSwingRuntime.ts",
        "PAPER_SWING_ACTIVATED_PLAN_PG_SQL",
    ),
    "paper:write:152e613706df94d7": (
        "worker/src/lib/paperSwingRuntime.ts",
        "PAPER_SWING_UPDATE_POSITION_LIFECYCLE_CAS_PG_SQL",
    ),
    "paper:write:c35ff33bf50a877e": (
        "worker/src/lib/paperSwingRuntime.ts",
        "PAPER_SWING_UPDATE_POSITION_LIFECYCLE_CAS_PG_SQL",
    ),
    "paper:write:dc7ffc07572bc4ee": (
        "worker/src/lib/paperSwingRuntime.ts",
        "PAPER_SWING_INSERT_EXIT_SHADOW_LOG_PG_SQL",
    ),
    # 34. worker/src/lib/paperWorkerTasks.ts (13)
    "paper:read:1cde282f409e5c5d": (
        "worker/src/lib/paperWorkerTasks.ts",
        "PAPER_WORKER_SNAPSHOT_ACCOUNT_PG_SQL",
    ),
    "paper:read:dd7334da22a2a45d": (
        "worker/src/lib/paperWorkerTasks.ts",
        "PAPER_WORKER_SNAPSHOT_POSITIONS_PG_SQL",
    ),
    "paper:read:006e27fbd5a51927": (
        "worker/src/lib/paperWorkerTasks.ts",
        "PAPER_WORKER_SNAPSHOT_HISTORY_ASC_PG_SQL",
    ),
    "paper:read:d0a71aa86b26982d": (
        "worker/src/lib/paperWorkerTasks.ts",
        "PAPER_WORKER_SNAPSHOT_RECENT_30_PG_SQL",
    ),
    "paper:read:f9f5bd01d596db09": (
        "worker/src/lib/paperWorkerTasks.ts",
        "PAPER_WORKER_SNAPSHOT_FIRST_DATE_PG_SQL",
    ),
    "paper:write:b96c6ce2e4738135": (
        "worker/src/lib/paperWorkerTasks.ts",
        "PAPER_WORKER_UPSERT_DAILY_SNAPSHOT_PG_SQL",
    ),
    "paper:read:d7d57678bd453036": (
        "worker/src/lib/paperWorkerTasks.ts",
        "PAPER_WORKER_SNAPSHOT_PRESENT_PG_SQL",
    ),
    "paper:write:1959d299b20958a7": (
        "worker/src/lib/paperWorkerTasks.ts",
        "PAPER_WORKER_SNAPSHOT_AUDIT_EVENT_INSERT_PG_SQL",
    ),
    "paper:read:a73a9536bc950007": (
        "worker/src/lib/paperWorkerTasks.ts",
        "PAPER_WORKER_ORDERS_COUNT_SINCE_PG_SQL",
    ),
    "paper:read:1b67766638cba8c4": (
        "worker/src/lib/paperWorkerTasks.ts",
        "PAPER_WORKER_RESCORE_POSITION_PG_SQL",
    ),
    "paper:write:bfca10aad15d8921": (
        "worker/src/lib/paperWorkerTasks.ts",
        "PAPER_WORKER_RESCORE_DELETE_POSITION_PG_SQL",
    ),
    "paper:write:5a770f9a6327d17b": (
        "worker/src/lib/paperWorkerTasks.ts",
        "PAPER_WORKER_RESCORE_DECREMENT_POSITION_PG_SQL",
    ),
    "paper:write:59a6f7dc6b3b1b60": (
        "worker/src/lib/paperWorkerTasks.ts",
        "PAPER_WORKER_RESCORE_INSERT_SELL_ORDER_PG_SQL",
    ),
    # 35. worker/src/lib/pendingBuyOrchestrator.ts (5)
    "paper:write:ae6b668738063fb7": (
        "worker/src/lib/pendingBuyOrchestrator.ts",
        "PENDING_BUY_ORCH_INSERT_FILTER_AUDIT_PG_SQL",
    ),
    "ops:read:a9ff7601004cc56a": (
        "worker/src/lib/pendingBuyOrchestrator.ts",
        "PENDING_BUY_ORCH_PIPELINE_STAGE_STATUS_PG_SQL",
    ),
    "core:read:1083a3bba4d074aa": (
        "worker/src/lib/pendingBuyOrchestrator.ts",
        "PENDING_BUY_ORCH_CANDIDATE_RECOMMENDATIONS_PG_SQL",
    ),
    "paper:read:d20ad4692b08d7df": (
        "worker/src/lib/pendingBuyOrchestrator.ts",
        "buildPendingBuyPremarketPredictionsPgSql(2)",
    ),
    "learning:read:019d7f6af1c443b8": (
        "worker/src/lib/pendingBuyOrchestrator.ts",
        "buildPendingBuyPerModelPredictionsPgSql(2)",
    ),
    # 36. worker/src/lib/pendingBuyStore.ts (17 direct + 3 expanded across with_turns/base_cols)
    "system_meta:read:df86b57f416be9c1": (
        "worker/src/lib/pendingBuyStore.ts",
        "PENDING_BUY_STORE_HAS_DEBATE_TURNS_PG_SQL",
    ),
    "core:read:ceea134f531e95a9": (
        "worker/src/lib/pendingBuyStore.ts",
        "buildPendingBuyScoreV2BySymbolPgSql(2)",
    ),
    "paper:read:fa282cd87b98f4f4": (
        "worker/src/lib/pendingBuyStore.ts",
        "PENDING_BUY_STORE_LATEST_INTRADAY_EVENTS_PG_SQL",
    ),
    "paper:read:908e5a61b66c1d8d": (
        "worker/src/lib/pendingBuyStore.ts",
        "PENDING_BUY_STORE_FIND_RUN_FOR_DATE_PG_SQL",
    ),
    "paper:read:49a841baeae47805": (
        "worker/src/lib/pendingBuyStore.ts",
        "buildPendingBuyOpenItemsPgSql(false)",
    ),
    "paper:read:ce7201a9754dc090": (
        "worker/src/lib/pendingBuyStore.ts",
        "PENDING_BUY_STORE_EXECUTION_COUNTS_PG_SQL",
    ),
    "paper:read:c8707f7c3b920c22": (
        "worker/src/lib/pendingBuyStore.ts",
        "PENDING_BUY_STORE_DEBATE_COUNTS_PG_SQL",
    ),
    "paper:read:9bef9057990259b1": (
        "worker/src/lib/pendingBuyStore.ts",
        "PENDING_BUY_STORE_RUN_HISTORY_PG_SQL",
    ),
    "paper:read:8b504b913659bfa1": (
        "worker/src/lib/pendingBuyStore.ts",
        "PENDING_BUY_STORE_EXECUTION_COUNTS_PG_SQL",
    ),
    "paper:read:ba5a36ef6ed2e6d5": (
        "worker/src/lib/pendingBuyStore.ts",
        "PENDING_BUY_STORE_DEBATE_COUNTS_PG_SQL",
    ),
    "paper:read:68cd5f1d77dd981c": (
        "worker/src/lib/pendingBuyStore.ts",
        "PENDING_BUY_STORE_CURRENT_RUN_SUMMARY_PG_SQL",
    ),
    "paper:write:2784f18490021cd2": (
        "worker/src/lib/pendingBuyStore.ts",
        "buildPendingBuySupersedeRunsPgSql(4)",
    ),
    "paper:write:a719ca5e76f8adea": (
        "worker/src/lib/pendingBuyStore.ts",
        "PENDING_BUY_STORE_INSERT_RUN_PG_SQL",
    ),
    "paper:write:d86fcf89f8120a43": (
        "worker/src/lib/pendingBuyStore.ts",
        "PENDING_BUY_STORE_INSERT_ITEM_WITH_TURNS_PG_SQL",
    ),
    "paper:write:dcda8b04e680ea24": (
        "worker/src/lib/pendingBuyStore.ts",
        "PENDING_BUY_STORE_INSERT_ITEM_BASE_PG_SQL",
    ),
    "paper:write:4458fe8c8c56592f": (
        "worker/src/lib/pendingBuyStore.ts",
        "PENDING_BUY_STORE_INSERT_ITEM_BASE_PG_SQL",
    ),
    "paper:read:aeb6603dfa71e60a": (
        "worker/src/lib/pendingBuyStore.ts",
        "PENDING_BUY_STORE_COUNT_ITEMS_PG_SQL",
    ),
    # 37. worker/src/lib/postExit.ts (3)
    "paper:read:4758e4846ffc7ba4": ("worker/src/lib/postExit.ts", "POST_EXIT_POSITIONS_COUNT_PG_SQL"),
    "core:read:68239d573a5178e8": ("worker/src/lib/postExit.ts", "POST_EXIT_CANDIDATE_RECOMMENDATIONS_PG_SQL"),
    "paper:read:f10760834e49841c": ("worker/src/lib/postExit.ts", "POST_EXIT_HELD_SYMBOLS_PG_SQL"),
    # 38. worker/src/lib/riskChecks/p1Mdd.ts (2)
    "paper:read:fbd1553b099fff1e": ("worker/src/lib/riskChecks/p1Mdd.ts", "PAPER_P1_MDD_RECENT_SNAPSHOTS_PG_SQL"),
    "paper:read:79c9c7a5f73c553b": ("worker/src/lib/riskChecks/p1Mdd.ts", "PAPER_P1_MDD_SNAPSHOTS_BEFORE_PG_SQL"),
    # 39. worker/src/lib/riskChecks/p5Losses.ts (1 direct + 1 expanded across 4 modes)
    "paper:read:cb3924fb5e6c0801": ("worker/src/lib/riskChecks/p5Losses.ts", "PAPER_P5_HELD_POSITIONS_PG_SQL"),
    # 40. worker/src/lib/riskChecks/p8DailyPnl.ts (3)
    "paper:read:9fc2bfd7379964ba": (
        "worker/src/lib/riskChecks/p8DailyPnl.ts",
        "PAPER_P8_FRESH_ACCOUNT_BASELINE_PG_SQL",
    ),
    "paper:read:1cd691fafc8f5329": ("worker/src/lib/riskChecks/p8DailyPnl.ts", "PAPER_P8_SNAPSHOT_BY_DATE_PG_SQL"),
    "paper:read:df40948535adc2d5": (
        "worker/src/lib/riskChecks/p8DailyPnl.ts",
        "PAPER_P8_LATEST_TWO_SNAPSHOTS_PG_SQL",
    ),
}


def _find_tsx_bin(repo_root: Path | None = None) -> Path | None:
    """Resolve `tsx` from THIS repo's `worker/node_modules` (zero hardcoded machine paths)."""
    candidates: list[Path] = [
        REPO_ROOT / "worker" / "node_modules" / ".bin" / "tsx",
        REPO_ROOT / "node_modules" / ".bin" / "tsx",
    ]
    if repo_root is not None:
        rr = Path(repo_root).resolve()
        if rr != REPO_ROOT:
            candidates.extend(
                [
                    rr / "worker" / "node_modules" / ".bin" / "tsx",
                    rr / "node_modules" / ".bin" / "tsx",
                ]
            )
    which_tsx = shutil.which("tsx")
    if which_tsx:
        candidates.append(Path(which_tsx))

    for c in candidates:
        if c.exists():
            return c
    return None


# ---- Pure-Python live-TS extractor (zero `node_modules` dependency; parses actual `.ts` files!) ----

def _read_ts_string_token(src: str, pos: int) -> tuple[str, int]:
    """Read a single JS/TS string or template literal starting at `pos`."""
    q = src[pos]
    pos += 1
    out: list[str] = []
    n = len(src)
    while pos < n:
        ch = src[pos]
        if ch == "\\" and pos + 1 < n:
            nxt = src[pos + 1]
            if nxt == "n":
                out.append("\n")
            elif nxt == "r":
                out.append("\r")
            elif nxt == "t":
                out.append("\t")
            else:
                out.append(nxt)
            pos += 2
            continue
        if ch == q:
            return "".join(out), pos + 1
        out.append(ch)
        pos += 1
    raise RuntimeError(f"Unterminated TS string literal starting with {q!r}")


def _parse_ts_const_string_exports(src: str, known_consts: dict[str, str] | None = None) -> dict[str, str]:
    """Extract all `const FOO = ...` string expressions (supporting `+`, template `${CONST}`, and `({ pgSql: ... }).pgSql`)."""
    consts: dict[str, str] = dict(known_consts or {})
    decl_re = re.compile(r"(?:export\s+)?const\s+([A-Z][A-Z0-9_]+)\s*=\s*", re.MULTILINE)
    n = len(src)
    for m in decl_re.finditer(src):
        name = m.group(1)
        pos = m.end()
        # Handle `({ pgSql: ... }).pgSql`
        wrapper = False
        if src[pos : pos + 2] == "({":
            m_pg = re.match(r"\(\{\s*pgSql\s*:\s*", src[pos:])
            if m_pg:
                pos += m_pg.end()
                wrapper = True
        if pos >= n or src[pos] not in ("'", '"', "`"):
            continue
        parts: list[str] = []
        while pos < n:
            while pos < n and src[pos] in " \t\r\n":
                pos += 1
            if pos >= n or src[pos] not in ("'", '"', "`"):
                break
            q = src[pos]
            val, pos = _read_ts_string_token(src, pos)
            if q == "`" and "${" in val:
                def _sub_ref(rm: re.Match[str]) -> str:
                    ref = rm.group(1)
                    if ref not in consts:
                        raise RuntimeError(f"Unresolved TS template const ref {ref!r} in {name}")
                    return consts[ref]
                val = re.sub(r"\$\{([A-Z][A-Z0-9_]+)\}", _sub_ref, val)
            parts.append(val)
            # Check for `+` continuation
            j = pos
            while j < n and src[j] in " \t\r\n":
                j += 1
            if j < n and src[j] == "+":
                pos = j + 1
                continue
            break
        if parts:
            consts[name] = "".join(parts)
            if wrapper:
                # Advance past `}).pgSql` not required since regex finds next const
                pass
    return consts


def _extract_ts_function_body(src: str, func_name: str) -> str:
    m = re.search(rf"(?:export\s+)?function\s+{re.escape(func_name)}\s*\([^)]*\)[^{{]*\{{", src)
    if not m:
        raise RuntimeError(f"TS function {func_name} not found")
    pos = m.end()
    depth = 1
    n = len(src)
    while pos < n and depth > 0:
        ch = src[pos]
        if ch in ("'", '"', "`"):
            _, pos = _read_ts_string_token(src, pos)
            continue
        if ch == "{":
            depth += 1
        elif ch == "}":
            depth -= 1
        pos += 1
    return src[m.end() : pos - 1]


def _extract_ts_return_template(body: str) -> str:
    m = re.search(r"\breturn\s+`", body)
    if not m:
        raise RuntimeError("No return template literal found in TS function body")
    val, _ = _read_ts_string_token(body, m.end() - 1)
    return val


def _extract_ts_without_node_modules(repo_root: Path, arity: int = 2) -> dict[str, Any]:
    """Pure-Python live TS extractor reading every constant & builder directly from `.ts` source files."""
    pg_consts: dict[str, dict[str, str]] = {}
    pg_builders: dict[str, dict[str, str]] = {}
    runtime_d1_by_key: dict[str, str] = {}

    ts_files = [f for f in BATCH_NG_FILES if f.endswith(".ts")]
    file_consts: dict[str, dict[str, str]] = {}
    file_srcs: dict[str, str] = {}

    for rel in ts_files:
        src = (repo_root / rel).read_text(encoding="utf-8-sig")
        file_srcs[rel] = src
        all_c = _parse_ts_const_string_exports(src)
        file_consts[rel] = all_c
        pg_consts[rel] = {k: v for k, v in all_c.items() if k.endswith("_PG_SQL")}
        pg_builders[rel] = {}

    # Evaluate each dynamic builder directly from its live TS return template!
    in_params_1 = ", ".join(f"${i + 1}" for i in range(arity))
    in_params_2 = ", ".join(f"${i + 2}" for i in range(arity))

    # 1. l4AccountContext.ts
    rel = "worker/src/lib/l4AccountContext.ts"
    tmpl = _extract_ts_return_template(_extract_ts_function_body(file_srcs[rel], "buildL4AccountContextStockSectorsPgSql"))
    pg_builders[rel][f"buildL4AccountContextStockSectorsPgSql({arity})"] = tmpl.replace("${params}", in_params_1)

    # 2. l4RotationGate.ts
    rel = "worker/src/lib/l4RotationGate.ts"
    tmpl = _extract_ts_return_template(_extract_ts_function_body(file_srcs[rel], "buildL4RotationStockSectorsPgSql"))
    pg_builders[rel][f"buildL4RotationStockSectorsPgSql({arity})"] = tmpl.replace("${params}", in_params_1)

    # 3. paperIntradayPriceCache.ts
    rel = "worker/src/lib/paperIntradayPriceCache.ts"
    tmpl = _extract_ts_return_template(_extract_ts_function_body(file_srcs[rel], "buildPaperIntradaySymbolMarketsPgSql"))
    pg_builders[rel][f"buildPaperIntradaySymbolMarketsPgSql({arity})"] = tmpl.replace("${params}", in_params_1)

    # 4. paperEntryTasks.ts
    rel = "worker/src/lib/paperEntryTasks.ts"
    d1_tmpl = _extract_ts_return_template(_extract_ts_function_body(file_srcs[rel], "buildIntradayTechnicalBaselineSql"))
    runtime_d1_by_key["market:read:437f921d4a7aa302"] = d1_tmpl.replace(
        "${valueRows}", ",".join("(?)" for _ in range(arity))
    )
    pg_tmpl = _extract_ts_return_template(_extract_ts_function_body(file_srcs[rel], "buildIntradayTechnicalBaselinePgSql"))
    pg_builders[rel][f"buildIntradayTechnicalBaselinePgSql({arity})"] = pg_tmpl.replace(
        "${valueRows}", ", ".join(f"(${i + 1}::bigint)" for i in range(arity))
    ).replace("${dateParam}", f"${arity + 1}")
    tmpl = _extract_ts_return_template(_extract_ts_function_body(file_srcs[rel], "buildPaperEntryStockNamesPgSql"))
    pg_builders[rel][f"buildPaperEntryStockNamesPgSql({arity})"] = tmpl.replace("${params}", in_params_1)
    tmpl = _extract_ts_return_template(_extract_ts_function_body(file_srcs[rel], "buildPaperEntryStockSectorsPgSql"))
    pg_builders[rel][f"buildPaperEntryStockSectorsPgSql({arity})"] = tmpl.replace("${params}", in_params_1)

    # 5. paperExitTasks.ts
    rel = "worker/src/lib/paperExitTasks.ts"
    tmpl = _extract_ts_return_template(_extract_ts_function_body(file_srcs[rel], "buildPaperExitSellRecommendationsPgSql"))
    pg_builders[rel][f"buildPaperExitSellRecommendationsPgSql({arity})"] = tmpl.replace(
        "${params}", in_params_2
    ).replace("${confParam}", f"${arity + 2}")
    tmpl = _extract_ts_return_template(
        _extract_ts_function_body(file_srcs[rel], "buildPaperExitUnreliableAllocatorSellSymbolsPgSql")
    )
    pg_builders[rel][f"buildPaperExitUnreliableAllocatorSellSymbolsPgSql({arity})"] = tmpl.replace(
        "${params}", ", ".join(f"${i + 3}" for i in range(arity))
    )

    # 6. paperOrderIntent.ts (all 4 revisionGuard modes — extracted from live TS builder templates!)
    rel = "worker/src/lib/paperOrderIntent.ts"
    guard_body = _extract_ts_function_body(file_srcs[rel], "buildPaperOrderIntentRevisionGuardPg")
    acq_tmpl = _extract_ts_return_template(_extract_ts_function_body(file_srcs[rel], "buildPaperOrderIntentAcquirePgSql"))
    rec_tmpl = _extract_ts_return_template(_extract_ts_function_body(file_srcs[rel], "buildPaperOrderIntentRecoverPgSql"))
    # Extract the 4 template chunks inside `buildPaperOrderIntentRevisionGuardPg`
    guard_chunks: list[str] = []
    pos = 0
    while pos < len(guard_body):
        idx = guard_body.find("`", pos)
        if idx < 0:
            break
        chunk, pos = _read_ts_string_token(guard_body, idx)
        guard_chunks.append(chunk)
    if len(guard_chunks) != 4:
        raise RuntimeError(f"Expected 4 template chunks in buildPaperOrderIntentRevisionGuardPg, got {len(guard_chunks)}")

    def _eval_rev_guard(mode: str, start_idx: int) -> str:
        if mode == "none":
            return ""
        i = start_idx
        g = (
            guard_chunks[0].replace("${i}", str(i)).replace("${i + 1}", str(i + 1))
            + guard_chunks[1]
            .replace("${i + 2}", str(i + 2))
            .replace("${i + 3}", str(i + 3))
            .replace("${i + 4}", str(i + 4))
        )
        i += 5
        if mode in ("l4_daily_new", "l4_daily_continuing"):
            status_list = "'running'" if mode == "l4_daily_continuing" else "'filled', 'partial'"
            g += (
                guard_chunks[2]
                .replace("${i}", str(i))
                .replace("${i + 1}", str(i + 1))
                .replace("${i + 2}", str(i + 2))
                .replace("${i + 3}", str(i + 3))
                + guard_chunks[3]
                .replace("${i + 4}", str(i + 4))
                .replace("${i + 5}", str(i + 5))
                .replace("${i + 6}", str(i + 6))
                .replace("${statusList}", status_list)
            )
        return g

    for mode in ORDER_INTENT_MODES:
        pg_builders[rel][f"buildPaperOrderIntentAcquirePgSql({mode})"] = acq_tmpl.replace(
            "${guard}", _eval_rev_guard(mode, 5)
        )
        pg_builders[rel][f"buildPaperOrderIntentRecoverPgSql({mode})"] = rec_tmpl.replace(
            "${guard}", _eval_rev_guard(mode, 2)
        )

    # 7. pendingBuyOrchestrator.ts
    rel = "worker/src/lib/pendingBuyOrchestrator.ts"
    tmpl = _extract_ts_return_template(_extract_ts_function_body(file_srcs[rel], "buildPendingBuyPremarketPredictionsPgSql"))
    pg_builders[rel][f"buildPendingBuyPremarketPredictionsPgSql({arity})"] = tmpl.replace(
        "${params}", in_params_1
    ).replace("${dateParam}", f"${arity + 1}")
    tmpl = _extract_ts_return_template(_extract_ts_function_body(file_srcs[rel], "buildPendingBuyPerModelPredictionsPgSql"))
    pg_builders[rel][f"buildPendingBuyPerModelPredictionsPgSql({arity})"] = tmpl.replace(
        "${params}", in_params_1
    ).replace("${dateParam}", f"${arity + 1}")

    # 8. pendingBuyStore.ts
    rel = "worker/src/lib/pendingBuyStore.ts"
    base_cols = file_consts[rel]["PENDING_BUY_BASE_COLUMNS"].strip()
    turns_cols = file_consts[rel]["PENDING_BUY_COLUMNS_WITH_TURNS"].strip()
    tmpl = _extract_ts_return_template(_extract_ts_function_body(file_srcs[rel], "buildPendingBuyScoreV2BySymbolPgSql"))
    pg_builders[rel][f"buildPendingBuyScoreV2BySymbolPgSql({arity})"] = tmpl.replace("${params}", in_params_2)
    open_body = _extract_ts_function_body(file_srcs[rel], "buildPendingBuyOpenItemsPgSql")
    m_ret = re.search(r"\breturn\s+", open_body)
    if not m_ret:
        raise RuntimeError("Missing return in buildPendingBuyOpenItemsPgSql")
    p = m_ret.end()
    open_parts: list[str] = []
    while p < len(open_body):
        while p < len(open_body) and open_body[p] in " \t\r\n+":
            p += 1
        if p >= len(open_body) or open_body[p] not in ("'", '"', "`"):
            break
        part, p = _read_ts_string_token(open_body, p)
        open_parts.append(part)
    open_tmpl = "".join(open_parts)
    pg_builders[rel]["buildPendingBuyOpenItemsPgSql(true)"] = open_tmpl.replace("${cols}", turns_cols)
    pg_builders[rel]["buildPendingBuyOpenItemsPgSql(false)"] = open_tmpl.replace("${cols}", base_cols)
    all_tmpl = _extract_ts_return_template(_extract_ts_function_body(file_srcs[rel], "buildPendingBuyAllItemsPgSql"))
    pg_builders[rel]["buildPendingBuyAllItemsPgSql(true)"] = all_tmpl.replace("${cols}", turns_cols)
    pg_builders[rel]["buildPendingBuyAllItemsPgSql(false)"] = all_tmpl.replace("${cols}", base_cols)
    sup_tmpl = _extract_ts_return_template(_extract_ts_function_body(file_srcs[rel], "buildPendingBuySupersedeRunsPgSql"))
    pg_builders[rel]["buildPendingBuySupersedeRunsPgSql(4)"] = sup_tmpl.replace(
        "${params}", ", ".join(f"${i + 2}" for i in range(4))
    )

    # 9. riskChecks/p5Losses.ts
    rel = "worker/src/lib/riskChecks/p5Losses.ts"
    p5_tmpl = _extract_ts_return_template(_extract_ts_function_body(file_srcs[rel], "buildP5WindowRowsPgSql"))
    for has_end, has_max_id, _tag in P5_WINDOW_MODES:
        nxt = 3
        end_col = f", ${nxt}::text AS end_at" if has_end else ""
        if has_end:
            nxt += 1
        max_col = f", ${nxt}::bigint AS max_sell_id" if has_max_id else ""
        if has_max_id:
            nxt += 1
        cutoff_param = f"${nxt}::bigint"
        end_cond = " AND o.created_at < b.end_at" if has_end else ""
        max_cond = " AND o.id <= b.max_sell_id" if has_max_id else ""
        sql = (
            p5_tmpl.replace("${endCol}", end_col)
            .replace("${maxIdCol}", max_col)
            .replace("${cutoffAcctParam}", cutoff_param)
            .replace("${endCond}", end_cond)
            .replace("${maxIdCond}", max_cond)
        )
        pg_builders[rel][f"buildP5WindowRowsPgSql({str(has_end).lower()},{str(has_max_id).lower()})"] = sql

    return {"pgConsts": pg_consts, "pgBuilders": pg_builders, "runtimeD1ByKey": runtime_d1_by_key}


def _run_ts_runtime_extractor(
    repo_root: Path,
    arity: int = 2,
    *,
    force_pure_python: bool = False,
) -> dict[str, Any]:
    tsx_bin = None if force_pure_python else _find_tsx_bin(repo_root)
    if tsx_bin is None:
        return _extract_ts_without_node_modules(repo_root, arity=arity)
    extractor = SCRIPT_DIR / "extract_p4_ng_ts_runtime.ts"
    env = dict(os.environ)
    env["NODE_PATH"] = str(tsx_bin.parents[1])
    proc = subprocess.run(
        [str(tsx_bin), str(extractor), str(repo_root), str(arity)],
        capture_output=True,
        text=True,
        check=False,
        env=env,
    )
    if proc.returncode != 0:
        raise RuntimeError(
            f"ts_runtime_extractor_failed (rc={proc.returncode}): {proc.stderr.strip() or proc.stdout.strip()}"
        )
    return json.loads(proc.stdout)


def _extract_file_d1_by_key(repo_root: Path) -> dict[str, tuple[str, str, str, str]]:
    """Extract live D1 SQL for all 248 pending statements owned by `957-ng`."""
    tables_by_dom, doms_by_table = inv.load_all_domain_tables(repo_root)
    inv_doc = json.loads((repo_root / "scripts" / "cloudsql" / "all_sql_inventory.json").read_text(encoding="utf-8-sig"))
    ng_set = set(BATCH_NG_FILES)
    target_keys = {
        e["statement_key"]
        for e in inv_doc["statements"]
        if e["file"] in ng_set and e["pg_native_status"] == "pending"
    }
    found: dict[str, tuple[str, str, str, str]] = {}
    for rel in BATCH_NG_FILES:
        txt = (repo_root / rel).read_text(encoding="utf-8-sig")
        raw = inv._extract_python_sql_literals(txt, rel) if rel.endswith(".py") else inv._extract_ts_sql_literals(txt, rel)
        occ_counter: Counter[tuple[str, str, str, str]] = Counter()
        for fn, s in raw:
            if inv._is_pg_native_sql(s):
                continue
            ns = inv._normalize_sql_whitespace(s)
            direction, verb = inv._determine_direction_and_verb(ns)
            dom, _doms, _tbls, _dyn = inv._extract_tables_and_domains(rel, ns, tables_by_dom, doms_by_table)
            sig_base = (rel, fn, direction, ns)
            occ_idx = occ_counter[sig_base]
            occ_counter[sig_base] += 1
            h = hashlib.sha256(f"{rel}|{fn}|{direction}|{verb}|{ns}|{occ_idx}".encode("utf-8")).hexdigest()[:16]
            skey = f"{dom}:{direction}:{h}"
            if skey in target_keys:
                found[skey] = (rel, dom, direction, s)
    missing = sorted(target_keys - set(found.keys()))
    if missing:
        raise RuntimeError(f"p4_ng_d1_extract_missing_keys: {missing}")
    return found


def _instantiate_dynamic_d1(stmt_key: str, raw_d1: str, repo_root: Path, arity: int = 2) -> str:
    """Instantiate dynamic placeholders on live-extracted production D1 templates."""
    q_list = ",".join("?" for _ in range(arity))
    if "${placeholders}" in raw_d1:
        raw_d1 = raw_d1.replace("${placeholders}", q_list)
    if "${sectorPlaceholders}" in raw_d1:
        raw_d1 = raw_d1.replace("${sectorPlaceholders}", q_list)
    if "${marks}" in raw_d1:
        raw_d1 = raw_d1.replace("${marks}", q_list)
    if "${positions.map(()=>'?').join(',')}" in raw_d1:
        raw_d1 = raw_d1.replace("${positions.map(()=>'?').join(',')}", q_list)
    if "${[...after.map(p=>p.symbol),...targets].map(()=>'?').join(',')}" in raw_d1:
        raw_d1 = raw_d1.replace("${[...after.map(p=>p.symbol),...targets].map(()=>'?').join(',')}", q_list)
    if "${ACTIVE_RUN_STATUSES.map(() => '?').join(',')}" in raw_d1:
        raw_d1 = raw_d1.replace("${ACTIVE_RUN_STATUSES.map(() => '?').join(',')}", ",".join("?" for _ in range(4)))
    if "${PENDING_BUY_BASE_COLUMNS}" in raw_d1:
        pbs_src = (repo_root / "worker/src/lib/pendingBuyStore.ts").read_text(encoding="utf-8-sig")
        consts = _parse_ts_const_string_exports(pbs_src)
        raw_d1 = raw_d1.replace("${PENDING_BUY_BASE_COLUMNS}", consts["PENDING_BUY_BASE_COLUMNS"].strip())
    return raw_d1


def _build_d1_order_intent_revision_guard(repo_root: Path, mode: str) -> str:
    """Extract the real D1 `revisionGuard` fragments directly from `worker/src/lib/paperOrderIntent.ts`."""
    if mode == "none":
        return ""
    src = (repo_root / "worker/src/lib/paperOrderIntent.ts").read_text(encoding="utf-8-sig")
    m1 = re.search(r"let\s+revisionGuard\s*=\s*targetRevision\s*\?\s*`([^`]*)`", src, re.DOTALL)
    m2 = re.search(r"revisionGuard\s*\+=\s*`([^`]*)`", src, re.DOTALL)
    if not m1 or not m2:
        raise RuntimeError("revisionGuard_templates_not_found_in_paperOrderIntent")
    guard = m1.group(1)
    if mode in ("l4_daily_new", "l4_daily_continuing"):
        status_sql = "'running'" if mode == "l4_daily_continuing" else "'filled','partial'"
        guard += m2.group(1).replace("${continuing ? \"'running'\" : \"'filled','partial'\"}", status_sql)
    return guard


def _load_py_pg_sql(repo_root: Path, rel_file: str, pg_symbol: str) -> str:
    src_path = repo_root / rel_file
    src = src_path.read_text(encoding="utf-8-sig")
    tree = ast.parse(src, filename=str(src_path))
    keep_nodes = [
        node
        for node in tree.body
        if isinstance(node, ast.Assign)
        and len(node.targets) == 1
        and isinstance(node.targets[0], ast.Name)
        and node.targets[0].id.startswith("PG_")
    ]
    mod_ast = ast.Module(body=keep_nodes, type_ignores=[])
    ast.fix_missing_locations(mod_ast)
    ns: dict[str, Any] = {}
    exec(compile(mod_ast, str(src_path), "exec"), ns)
    val = ns.get(pg_symbol)
    if not isinstance(val, str):
        raise RuntimeError(f"Expected string PG SQL constant {rel_file}::{pg_symbol}, got {type(val).__name__}")
    return val


def load_ng_dual_sql(
    repo_root: Path = REPO_ROOT,
    *,
    arity: int = 2,
    force_pure_python: bool = False,
) -> dict[str, PaperNgDualSql]:
    """Load all 248 pending inventory statements (expanded into 268 concrete `(d1_sql, pg_sql)` pairs)."""
    repo_root = Path(repo_root).resolve()
    raw_d1_map = _extract_file_d1_by_key(repo_root)
    ts_data = _run_ts_runtime_extractor(repo_root, arity=arity, force_pure_python=force_pure_python)
    ts_consts: dict[str, dict[str, str]] = ts_data["pgConsts"]
    ts_builders: dict[str, dict[str, str]] = ts_data["pgBuilders"]
    ts_runtime_d1: dict[str, str] = ts_data["runtimeD1ByKey"]

    expected_inv_keys = set(STATEMENT_KEY_TO_PG_SYMBOL.keys()) | set(EXPANDED_INVENTORY_KEYS)
    actual_inv_keys = set(raw_d1_map.keys())
    if expected_inv_keys != actual_inv_keys:
        raise RuntimeError(
            f"p4_ng_inventory_key_mismatch: missing={sorted(actual_inv_keys - expected_inv_keys)} "
            f"extra={sorted(expected_inv_keys - actual_inv_keys)}"
        )

    catalog: dict[str, PaperNgDualSql] = {}

    for inv_key, (rel_file, pg_symbol) in sorted(STATEMENT_KEY_TO_PG_SYMBOL.items()):
        _file, dom, direction, raw_d1 = raw_d1_map[inv_key]
        if _file != rel_file:
            raise RuntimeError(f"file_mismatch for {inv_key}: expected {rel_file}, got {_file}")
        d1_sql = ts_runtime_d1[inv_key] if inv_key in ts_runtime_d1 else _instantiate_dynamic_d1(inv_key, raw_d1, repo_root, arity=arity)
        if rel_file.endswith(".py"):
            pg_sql = _load_py_pg_sql(repo_root, rel_file, pg_symbol)
        else:
            if pg_symbol in ts_consts.get(rel_file, {}):
                pg_sql = ts_consts[rel_file][pg_symbol]
            elif pg_symbol in ts_builders.get(rel_file, {}):
                pg_sql = ts_builders[rel_file][pg_symbol]
            else:
                raise RuntimeError(f"ts_pg_symbol_not_found: {rel_file}::{pg_symbol}")
        catalog[inv_key] = PaperNgDualSql(
            statement_key=inv_key,
            inventory_key=inv_key,
            file=rel_file,
            domain=dom,
            direction=direction,
            d1_sql=d1_sql,
            pg_sql=pg_sql,
            pg_symbol=pg_symbol,
            is_system_meta=(dom == "system_meta"),
        )

    # Expand 1: paperOrderIntent.ts acquire & recover across ALL 4 real production `revisionGuard` modes
    oi_rel = "worker/src/lib/paperOrderIntent.ts"
    for inv_key, builder_prefix in (
        (ORDER_INTENT_ACQUIRE_KEY, "buildPaperOrderIntentAcquirePgSql"),
        (ORDER_INTENT_RECOVER_KEY, "buildPaperOrderIntentRecoverPgSql"),
    ):
        _file, dom, direction, raw_d1 = raw_d1_map[inv_key]
        for mode in ORDER_INTENT_MODES:
            guard = _build_d1_order_intent_revision_guard(repo_root, mode)
            d1_sql = raw_d1.replace("${revisionGuard}", guard)
            pg_sym = f"{builder_prefix}({mode})"
            exp_key = f"{inv_key}:{mode}"
            catalog[exp_key] = PaperNgDualSql(
                statement_key=exp_key,
                inventory_key=inv_key,
                file=oi_rel,
                domain=dom,
                direction=direction,
                d1_sql=d1_sql,
                pg_sql=ts_builders[oi_rel][pg_sym],
                pg_symbol=pg_sym,
            )

    # Expand 2: riskChecks/p5Losses.ts across ALL 4 `(hasEnd, hasMaxId)` production combinations
    p5_rel = "worker/src/lib/riskChecks/p5Losses.ts"
    _file, dom, direction, raw_d1 = raw_d1_map[P5_WINDOW_ROWS_KEY]
    for has_end, has_max_id, tag in P5_WINDOW_MODES:
        d1_sql = (
            raw_d1.replace("${endCol}", ", ? AS end_at" if has_end else "")
            .replace("${maxIdCol}", ", ? AS max_sell_id" if has_max_id else "")
            .replace("${endCond}", " AND o.created_at<b.end_at" if has_end else "")
            .replace("${maxIdCond}", " AND o.id<=b.max_sell_id" if has_max_id else "")
        )
        pg_sym = f"buildP5WindowRowsPgSql({str(has_end).lower()},{str(has_max_id).lower()})"
        exp_key = f"{P5_WINDOW_ROWS_KEY}:{tag}"
        catalog[exp_key] = PaperNgDualSql(
            statement_key=exp_key,
            inventory_key=P5_WINDOW_ROWS_KEY,
            file=p5_rel,
            domain=dom,
            direction=direction,
            d1_sql=d1_sql,
            pg_sql=ts_builders[p5_rel][pg_sym],
            pg_symbol=pg_sym,
        )

    # Expand 3: paperCorporateOpeningBasis.ts `eventQuery` across all 3 real concatenated callers
    cob_rel = "worker/src/lib/paperCorporateOpeningBasis.ts"
    cob_src = (repo_root / cob_rel).read_text(encoding="utf-8-sig")
    _file, dom, direction, raw_d1 = raw_d1_map[CORP_OPENING_EVENT_QUERY_KEY]
    cob_suffixes = re.findall(r"eventQuery\s*\+\s*'([^']+)'", cob_src)
    if len(cob_suffixes) != 3:
        raise RuntimeError(f"Expected 3 eventQuery + '...' concatenations in {cob_rel}, got {len(cob_suffixes)}")
    for (tag, pg_sym), suffix in zip(CORP_OPENING_VARIANTS, cob_suffixes):
        exp_key = f"{CORP_OPENING_EVENT_QUERY_KEY}:{tag}"
        catalog[exp_key] = PaperNgDualSql(
            statement_key=exp_key,
            inventory_key=CORP_OPENING_EVENT_QUERY_KEY,
            file=cob_rel,
            domain=dom,
            direction=direction,
            d1_sql=raw_d1 + suffix,
            pg_sql=ts_consts[cob_rel][pg_sym],
            pg_symbol=pg_sym,
        )

    # Expand 4: pendingBuyStore.ts dynamic `withDebateTurns` column queries across BOTH true & false
    pbs_rel = "worker/src/lib/pendingBuyStore.ts"
    pbs_consts = _parse_ts_const_string_exports((repo_root / pbs_rel).read_text(encoding="utf-8-sig"))
    base_cols = pbs_consts["PENDING_BUY_BASE_COLUMNS"].strip()
    turns_cols = pbs_consts["PENDING_BUY_COLUMNS_WITH_TURNS"].strip()
    for inv_key, (pg_true, pg_false) in PENDING_BUY_TOGGLE_KEYS.items():
        _file, dom, direction, raw_d1 = raw_d1_map[inv_key]
        for suffix, cols_val, pg_sym in (
            ("with_turns", turns_cols, pg_true),
            ("base_cols", base_cols, pg_false),
        ):
            d1_sql = re.sub(r"\$\{[^}]+\}", cols_val, raw_d1)
            exp_key = f"{inv_key}:{suffix}"
            catalog[exp_key] = PaperNgDualSql(
                statement_key=exp_key,
                inventory_key=inv_key,
                file=pbs_rel,
                domain=dom,
                direction=direction,
                d1_sql=d1_sql,
                pg_sql=ts_builders[pbs_rel][pg_sym],
                pg_symbol=pg_sym,
            )

    return catalog


def load_ng_lock_statements(
    repo_root: Path = REPO_ROOT,
    *,
    force_pure_python: bool = False,
) -> dict[str, str]:
    """Load all live PG concurrency lock SQL constants directly from production TS modules."""
    repo_root = Path(repo_root).resolve()
    ts_data = _run_ts_runtime_extractor(repo_root, arity=2, force_pure_python=force_pure_python)
    c = ts_data["pgConsts"]
    return {
        "l4_plan_lock_timeout": c["worker/src/lib/l4PortfolioPlan.ts"]["L4_PORTFOLIO_PLAN_LOCK_TIMEOUT_PG_SQL"],
        "l4_plan_head_for_update": c["worker/src/lib/l4PortfolioPlan.ts"]["L4_PORTFOLIO_PLAN_HEAD_FOR_UPDATE_PG_SQL"],
        "l4_replan_lock_timeout": c["worker/src/lib/l4Replan.ts"]["L4_REPLAN_LOCK_TIMEOUT_PG_SQL"],
        "l4_replan_head_for_update": c["worker/src/lib/l4Replan.ts"]["L4_REPLAN_HEAD_FOR_UPDATE_PG_SQL"],
        "daily_plan_lock_timeout": c["worker/src/lib/paperDailyPlan.ts"]["PAPER_DAILY_PLAN_LOCK_TIMEOUT_PG_SQL"],
        "daily_plan_head_for_update": c["worker/src/lib/paperDailyPlan.ts"]["PAPER_DAILY_PLAN_HEAD_FOR_UPDATE_PG_SQL"],
        "order_intent_lock_timeout": c["worker/src/lib/paperOrderIntent.ts"]["PAPER_ORDER_INTENT_LOCK_TIMEOUT_PG_SQL"],
        "order_intent_head_for_update": c["worker/src/lib/paperOrderIntent.ts"]["PAPER_ORDER_INTENT_HEAD_FOR_UPDATE_PG_SQL"],
        "entry_lock_timeout": c["worker/src/lib/paperEntryTasks.ts"]["PAPER_ENTRY_LOCK_TIMEOUT_PG_SQL"],
        "entry_head_for_update": c["worker/src/lib/paperEntryTasks.ts"]["PAPER_ENTRY_HEAD_FOR_UPDATE_PG_SQL"],
        "exit_lock_timeout": c["worker/src/lib/paperExitTasks.ts"]["PAPER_EXIT_LOCK_TIMEOUT_PG_SQL"],
        "exit_head_for_update": c["worker/src/lib/paperExitTasks.ts"]["PAPER_EXIT_HEAD_FOR_UPDATE_PG_SQL"],
        "sell_tx_lock_timeout": c["worker/src/lib/paperSellTransaction.ts"]["PAPER_SELL_TX_LOCK_TIMEOUT_PG_SQL"],
        "sell_tx_head_for_update": c["worker/src/lib/paperSellTransaction.ts"]["PAPER_SELL_TX_HEAD_FOR_UPDATE_PG_SQL"],
        "settlement_lock_timeout": c["worker/src/lib/paperSettlementTasks.ts"]["PAPER_SETTLEMENT_LOCK_TIMEOUT_PG_SQL"],
        "settlement_head_for_update": c["worker/src/lib/paperSettlementTasks.ts"]["PAPER_SETTLEMENT_HEAD_FOR_UPDATE_PG_SQL"],
        "settlement_all_heads_for_update": c["worker/src/lib/paperSettlementTasks.ts"]["PAPER_SETTLEMENT_ALL_HEADS_FOR_UPDATE_PG_SQL"],
        "corporate_lock_timeout": c["worker/src/lib/paperCorporateActions.ts"]["PAPER_CORPORATE_LOCK_TIMEOUT_PG_SQL"],
        "corporate_head_for_update": c["worker/src/lib/paperCorporateActions.ts"]["PAPER_CORPORATE_HEAD_FOR_UPDATE_PG_SQL"],
        "worker_lock_timeout": c["worker/src/lib/paperWorkerTasks.ts"]["PAPER_WORKER_LOCK_TIMEOUT_PG_SQL"],
        "worker_head_for_update": c["worker/src/lib/paperWorkerTasks.ts"]["PAPER_WORKER_HEAD_FOR_UPDATE_PG_SQL"],
        "swing_lock_timeout": c["worker/src/lib/paperSwingRuntime.ts"]["PAPER_SWING_LOCK_TIMEOUT_PG_SQL"],
        "swing_head_for_update": c["worker/src/lib/paperSwingRuntime.ts"]["PAPER_SWING_HEAD_FOR_UPDATE_PG_SQL"],
        "pending_buy_lock_timeout": c["worker/src/lib/pendingBuyStore.ts"]["PENDING_BUY_STORE_LOCK_TIMEOUT_PG_SQL"],
        "pending_buy_head_for_update": c["worker/src/lib/pendingBuyStore.ts"]["PENDING_BUY_STORE_HEAD_FOR_UPDATE_PG_SQL"],
        "second_breakout_lock_timeout": c["worker/src/lib/paperSecondBreakoutState.ts"]["PAPER_SECOND_BREAKOUT_LOCK_TIMEOUT_PG_SQL"],
        "second_breakout_for_share": c["worker/src/lib/paperSecondBreakoutState.ts"]["PAPER_SECOND_BREAKOUT_STATE_FOR_SHARE_PG_SQL"],
    }


if __name__ == "__main__":
    cat_py = load_ng_dual_sql(REPO_ROOT, force_pure_python=True)
    locks_py = load_ng_lock_statements(REPO_ROOT, force_pure_python=True)
    tsx_matched = None
    if _find_tsx_bin(REPO_ROOT) is not None:
        cat_tsx = load_ng_dual_sql(REPO_ROOT, force_pure_python=False)
        assert cat_py == cat_tsx, "Pure-Python vs tsx catalog mismatch!"
        locks_tsx = load_ng_lock_statements(REPO_ROOT, force_pure_python=False)
        assert locks_py == locks_tsx, "Pure-Python vs tsx lock constants mismatch!"
        tsx_matched = True
    inv_keys = {s.inventory_key for s in cat_py.values()}
    writes = [s for s in cat_py.values() if s.direction == "write"]
    print(
        json.dumps(
            {
                "ok": True,
                "files": len(BATCH_NG_FILES),
                "pending_inventory_keys": len(inv_keys),
                "local_sqlite_exempt_keys": len(LOCAL_SQLITE_EXEMPT_KEYS),
                "p0_migrated_keys": len(P0_ALREADY_MIGRATED_KEYS),
                "catalog_entries": len(cat_py),
                "write_entries": len(writes),
                "lock_constants": len(locks_py),
                "tsx_cross_verified": tsx_matched,
            },
            indent=2,
        )
    )
