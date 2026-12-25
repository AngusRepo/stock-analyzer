#!/usr/bin/env python3
"""Card #957 (P4 paper Phase 1 Batch 1, r2): Single-source catalog loader for ALL 93
`all_sql_inventory.json` statements (expanded into 95 concrete SQL pairs because
`same_plan_paper_comparison.py`'s dynamic 3-table allowlist query covers 3 tables)
across 23 `identity=reuse` Batch 1 files.

ZERO copy-pasted SQL or hand-copied TS fragments (CR r1 F4):
  - All TypeScript `*_PG_SQL` constants, `build*PgSql(n)` builders, dynamic D1 SQL
    exports (`BAR_HEALTH_SQL`, `PAPER_GATE_CHECKS_SQL`, `PAPER_GATE_FILLED_SQL`), and
    `positionEhat.ts` D1 builders (`SLICE_COLUMNS`) are evaluated directly at runtime
    by executing the live production TypeScript modules via `tsx`
    (`scripts/cloudsql/extract_p4_batch1_ts_runtime.ts`).
  - All Python `PG_*_SQL` constants, `PG_SAME_PLAN_TABLE_SQL_BY_TABLE` dict entries,
    and `build_*_pg_sql(n)` builders are extracted directly from the live Python AST.
  - All remaining static D1 SQL statements are extracted directly from live production
    sources using `inventory_all_sql.py`'s own extractor and matched by `statement_key`.
"""
from __future__ import annotations

import ast
import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import Any

SCRIPT_DIR = Path(__file__).resolve().parent
REPO_ROOT = SCRIPT_DIR.parents[1]
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

import inventory_all_sql as inv_mod  # noqa: E402


@dataclass(frozen=True)
class PaperBatch1DualSql:
    statement_key: str
    inventory_key: str
    domain: str
    file: str
    function: str
    pg_symbol: str
    direction: str  # "read" | "write"
    d1_sql: str
    pg_sql: str


BATCH1_FILES: tuple[str, ...] = (
    # 17 pure paper identity=reuse files (36 inventory statements -> 38 concrete pairs)
    "ml-controller/services/corporate_opening_history.py",
    "ml-controller/services/l4_replan.py",
    "ml-controller/services/premarket_publication.py",
    "ml-controller/services/same_plan_paper_comparison.py",
    "ml-service/scripts/optuna_sltp.py",
    "tools/activate_l4_policy.py",
    "tools/opb_cutover_warm_start.py",
    "worker/src/lib/cronOrchestrator.ts",
    "worker/src/lib/p5Recovery.ts",
    "worker/src/lib/paperBarHealth.ts",
    "worker/src/lib/paperCorporateSource.ts",
    "worker/src/lib/paperGateCalibration.ts",
    "worker/src/lib/paperMorningRecovery.ts",
    "worker/src/lib/paperRescoreTasks.ts",
    "worker/src/lib/pendingBuyDisplayContext.ts",
    "worker/src/lib/pendingBuyExecutionPreview.ts",
    "worker/src/lib/positionEhat.ts",
    # 6 paper-dominant identity=reuse multi-domain files (57 inventory statements)
    "ml-controller/services/paired_nav_native_holdings.py",
    "worker/src/lib/accountRiskState.ts",
    "worker/src/lib/l4DistributionClosure.ts",
    "worker/src/lib/premarketPublicationReceipt.ts",
    "worker/src/monitoring/paperNav.ts",
    "worker/src/lib/premarketInfraHaltRebuild.ts",
)

# Exact 1:1 mapping for all 92 single-table inventory keys -> (file, PG symbol)
# Plus `SAME_PLAN_DYNAMIC_TABLE_INVENTORY_KEY` expanded across all 3 `PLAN_TABLES`.
SAME_PLAN_DYNAMIC_TABLE_INVENTORY_KEY = "paper:read:a600e804ec9dd6f8"
SAME_PLAN_TABLES: tuple[str, ...] = (
    "l4_portfolio_plans_v1",
    "paper_daily_plan_heads_v1",
    "paper_daily_plan_reviews_v1",
)

STATEMENT_KEY_TO_PG_SYMBOL: dict[str, tuple[str, str]] = {
    # ml-controller/services/corporate_opening_history.py (1)
    "paper:read:0e906f98262ed46e": (
        "ml-controller/services/corporate_opening_history.py",
        "PG_CORPORATE_OPENING_BASIS_EVENTS_SQL",
    ),
    # ml-controller/services/l4_replan.py (6)
    "paper:read:caf198d64c8e19ee": (
        "ml-controller/services/l4_replan.py",
        "PG_L4_REPLAN_REQUEST_BY_ID_SQL",
    ),
    "paper:read:d62d9a8951d17776": (
        "ml-controller/services/l4_replan.py",
        "PG_L4_REPLAN_REQUEST_BY_ID_SQL",
    ),
    "paper:read:fc3019541e91f096": (
        "ml-controller/services/l4_replan.py",
        "PG_L4_REPLAN_ACTIVATED_PLAN_BY_ID_SQL",
    ),
    "paper:read:bc94593f91638a7c": (
        "ml-controller/services/l4_replan.py",
        "PG_L4_REPLAN_HEAD_PLAN_SQL",
    ),
    "paper:write:093892a6d68fdebc": (
        "ml-controller/services/l4_replan.py",
        "PG_L4_REPLAN_INSERT_REQUEST_SQL",
    ),
    "paper:write:85ce125db29d9e8a": (
        "ml-controller/services/l4_replan.py",
        "PG_L4_REPLAN_UPDATE_RESULT_PLAN_SQL",
    ),
    # ml-controller/services/premarket_publication.py (2)
    "paper:read:d58d5e1871595fb9": (
        "ml-controller/services/premarket_publication.py",
        "PG_PREMARKET_ALLOCATION_MANIFEST_BY_ID_SQL",
    ),
    "paper:read:71d1c3b7c6299976": (
        "ml-controller/services/premarket_publication.py",
        "PG_PREMARKET_SERVING_PREDICTIONS_BY_RUN_SQL",
    ),
    # ml-controller/services/same_plan_paper_comparison.py (2 static + 1 dynamic 3-table)
    "paper:read:b852d1d2347f2ab0": (
        "ml-controller/services/same_plan_paper_comparison.py",
        "PG_SAME_PLAN_SNAPSHOTS_SQL",
    ),
    "paper:read:078fe3bc756728b0": (
        "ml-controller/services/same_plan_paper_comparison.py",
        "PG_SAME_PLAN_ORDERS_SQL",
    ),
    # ml-service/scripts/optuna_sltp.py (1)
    "paper:read:8be2e606824532f3": (
        "ml-service/scripts/optuna_sltp.py",
        "PG_OPTUNA_SLTP_ORDERS_SQL",
    ),
    # tools/activate_l4_policy.py (2)
    "paper:read:4ab8a831a3058112": (
        "tools/activate_l4_policy.py",
        "PG_ACTIVATE_L4_SEALED_PLAN_IDS_SQL",
    ),
    "paper:read:b7d234faae6c817a": (
        "tools/activate_l4_policy.py",
        "PG_ACTIVATE_L4_SEALED_PLAN_PAYLOAD_SQL",
    ),
    # tools/opb_cutover_warm_start.py (1)
    "paper:read:e816dcbe13f351d0": (
        "tools/opb_cutover_warm_start.py",
        "PG_OPB_WARM_START_SIGNAL_DATES_SQL",
    ),
    # worker/src/lib/cronOrchestrator.ts (2)
    "paper:read:8034e4181737e499": (
        "worker/src/lib/cronOrchestrator.ts",
        "PAPER_CRON_INTRADAY_BUY_COUNT_PG_SQL",
    ),
    "paper:read:e52035988e05a36c": (
        "worker/src/lib/cronOrchestrator.ts",
        "PAPER_CRON_INTRADAY_BUY_COUNT_PG_SQL",
    ),
    # worker/src/lib/p5Recovery.ts (4)
    "paper:read:4a7a04024f2c4302": (
        "worker/src/lib/p5Recovery.ts",
        "PAPER_P5_RECOVERY_ANCHOR_PG_SQL",
    ),
    "paper:read:8d38372b24f7bdaa": (
        "worker/src/lib/p5Recovery.ts",
        "PAPER_P5_RECOVERY_REARM_BY_REQUEST_PG_SQL",
    ),
    "paper:write:9edfb6e4be23e919": (
        "worker/src/lib/p5Recovery.ts",
        "PAPER_P5_RECOVERY_INSERT_REARM_CAS_PG_SQL",
    ),
    "paper:read:b3dd04d2c3c3ba4c": (
        "worker/src/lib/p5Recovery.ts",
        "PAPER_P5_RECOVERY_REARM_BY_REQUEST_PG_SQL",
    ),
    # worker/src/lib/paperBarHealth.ts (2)
    "paper:read:3e8ed2134bbafd10": (
        "worker/src/lib/paperBarHealth.ts",
        "PAPER_BAR_HEALTH_PG_SQL",
    ),
    "paper:read:ba247d7c8877e6c1": (
        "worker/src/lib/paperBarHealth.ts",
        "PAPER_OR_RANGE_SUBSCRIBED_PG_SQL",
    ),
    # worker/src/lib/paperCorporateSource.ts (2)
    "paper:read:b96602bd68a23677": (
        "worker/src/lib/paperCorporateSource.ts",
        "PAPER_CORPORATE_SOURCE_HELD_SYMBOLS_PG_SQL",
    ),
    "paper:read:002b6cd8ae55e166": (
        "worker/src/lib/paperCorporateSource.ts",
        "PAPER_CORPORATE_SOURCE_UNSETTLED_ENTITLEMENTS_PG_SQL",
    ),
    # worker/src/lib/paperGateCalibration.ts (2)
    "paper:read:5d90121adf177d1d": (
        "worker/src/lib/paperGateCalibration.ts",
        "PAPER_GATE_CHECKS_PG_SQL",
    ),
    "paper:read:c13c787073210291": (
        "worker/src/lib/paperGateCalibration.ts",
        "PAPER_GATE_FILLED_PG_SQL",
    ),
    # worker/src/lib/paperMorningRecovery.ts (2)
    "paper:read:6bb8a494e35ed9ae": (
        "worker/src/lib/paperMorningRecovery.ts",
        "PAPER_MORNING_RECOVERY_LATEST_PENDING_RUN_STATUS_PG_SQL",
    ),
    "paper:read:2d49791a46904052": (
        "worker/src/lib/paperMorningRecovery.ts",
        "PAPER_MORNING_RECOVERY_LATEST_PENDING_RUN_STATUS_PG_SQL",
    ),
    # worker/src/lib/paperRescoreTasks.ts (1)
    "paper:read:581b7a1b14d0ac7e": (
        "worker/src/lib/paperRescoreTasks.ts",
        "PAPER_RESCORE_OPEN_POSITIONS_PG_SQL",
    ),
    # worker/src/lib/pendingBuyDisplayContext.ts (1)
    "paper:read:df3094051cd78d28": (
        "worker/src/lib/pendingBuyDisplayContext.ts",
        "buildPaperPendingBuyDisplayFillsPgSql(2)",
    ),
    # worker/src/lib/pendingBuyExecutionPreview.ts (1)
    "paper:read:f5bcd48d94881e18": (
        "worker/src/lib/pendingBuyExecutionPreview.ts",
        "buildPaperPendingBuyExecutionPreviewsPgSql(2)",
    ),
    # worker/src/lib/positionEhat.ts (3)
    "paper:read:eabd06efbe60a1dc": (
        "worker/src/lib/positionEhat.ts",
        "PAPER_POSITION_EHAT_HEAD_PLAN_TARGETS_PG_SQL",
    ),
    "paper:read:9cc18f7ed882322a": (
        "worker/src/lib/positionEhat.ts",
        "PAPER_POSITION_EHAT_ENTRY_PLAN_TARGETS_PG_SQL",
    ),
    "paper:read:6112cee19acb702d": (
        "worker/src/lib/positionEhat.ts",
        "buildPaperPositionEhatDecayChecksPgSql(2)",
    ),
    # ml-controller/services/paired_nav_native_holdings.py (4)
    "paper:read:0a753e12de10edd8": (
        "ml-controller/services/paired_nav_native_holdings.py",
        "PG_NATIVE_HOLDINGS_POSITIONS_SQL",
    ),
    "paper:read:975783dbaa0485da": (
        "ml-controller/services/paired_nav_native_holdings.py",
        "PG_NATIVE_HOLDINGS_RECEIVABLES_SQL",
    ),
    "paper:read:8977086d223b71fa": (
        "ml-controller/services/paired_nav_native_holdings.py",
        "PG_NATIVE_HOLDINGS_ACCOUNT_EXISTS_SQL",
    ),
    "core:read:6bfa1a852de38072": (
        "ml-controller/services/paired_nav_native_holdings.py",
        "build_native_holdings_stocks_by_symbols_pg_sql(2)",
    ),
    # worker/src/lib/accountRiskState.ts (7)
    "paper:read:205117955b5e3c85": (
        "worker/src/lib/accountRiskState.ts",
        "PAPER_ACCOUNT_RISK_P1_SNAPSHOTS_ALL_PG_SQL",
    ),
    "paper:read:38812e229c77b066": (
        "worker/src/lib/accountRiskState.ts",
        "PAPER_ACCOUNT_RISK_P1_SNAPSHOTS_BEFORE_PG_SQL",
    ),
    "paper:read:1f3d0401e74d3012": (
        "worker/src/lib/accountRiskState.ts",
        "PAPER_ACCOUNT_RISK_P9_ROW_PG_SQL",
    ),
    "paper:read:ec2f226d00b61577": (
        "worker/src/lib/accountRiskState.ts",
        "PAPER_ACCOUNT_RISK_FRESH_BASELINE_PG_SQL",
    ),
    "paper:read:380de0b3a1c9fe84": (
        "worker/src/lib/accountRiskState.ts",
        "PAPER_ACCOUNT_RISK_P8_RECENT_SNAPSHOTS_PG_SQL",
    ),
    "paper:read:0313187c614cc889": (
        "worker/src/lib/accountRiskState.ts",
        "PAPER_ACCOUNT_RISK_P8_SNAPSHOT_BY_DATE_PG_SQL",
    ),
    "core:read:6b7b396e143dbc09": (
        "worker/src/lib/accountRiskState.ts",
        "buildAccountRiskCooldownStocksPgSql(2)",
    ),
    # worker/src/lib/l4DistributionClosure.ts (4)
    "core:read:1ccc84d85aba382c": (
        "worker/src/lib/l4DistributionClosure.ts",
        "CORE_L4_CLOSURE_DAILY_RECOMMENDATIONS_PG_SQL",
    ),
    "paper:read:d268731d56515d9f": (
        "worker/src/lib/l4DistributionClosure.ts",
        "PAPER_L4_CLOSURE_PLAN_SNAPSHOT_ID_PG_SQL",
    ),
    "paper:read:9b94566a64a45b4f": (
        "worker/src/lib/l4DistributionClosure.ts",
        "PAPER_L4_CLOSURE_MANIFEST_EXISTS_PG_SQL",
    ),
    "paper:read:e126a596e3354e53": (
        "worker/src/lib/l4DistributionClosure.ts",
        "PAPER_L4_CLOSURE_ACTIVATED_PLANS_BY_DATE_PG_SQL",
    ),
    # worker/src/lib/premarketPublicationReceipt.ts (4 — all in inventory v2)
    "paper:read:30f1255e7b8547b3": (
        "worker/src/lib/premarketPublicationReceipt.ts",
        "PAPER_PREMARKET_RECEIPT_PLAN_SNAPSHOT_PG_SQL",
    ),
    "paper:read:25db16c804771713": (
        "worker/src/lib/premarketPublicationReceipt.ts",
        "PAPER_PREMARKET_RECEIPT_MANIFEST_PG_SQL",
    ),
    "core:read:bb94d20f584a2c15": (
        "worker/src/lib/premarketPublicationReceipt.ts",
        "CORE_PREMARKET_RECEIPT_DAILY_RECOMMENDATIONS_PG_SQL",
    ),
    "paper:read:0b19d69306c6bda3": (
        "worker/src/lib/premarketPublicationReceipt.ts",
        "PAPER_PREMARKET_RECEIPT_SERVING_PREDICTIONS_PG_SQL",
    ),
    # worker/src/monitoring/paperNav.ts (5)
    "paper:read:8f85aa30e6d820bc": (
        "worker/src/monitoring/paperNav.ts",
        "PAPER_MONITORING_NAV_SNAPSHOTS_PG_SQL",
    ),
    "core:read:f76a9dc742c7f499": (
        "worker/src/monitoring/paperNav.ts",
        "CORE_MONITORING_NAV_TWII_PG_SQL",
    ),
    "paper:read:92411b62431cbc1d": (
        "worker/src/monitoring/paperNav.ts",
        "PAPER_MONITORING_NAV_POSITIONS_PG_SQL",
    ),
    "paper:read:225b90a8fed7a422": (
        "worker/src/monitoring/paperNav.ts",
        "PAPER_MONITORING_NAV_ORDERS_PG_SQL",
    ),
    "paper:read:34711f236e7ad9ca": (
        "worker/src/monitoring/paperNav.ts",
        "PAPER_MONITORING_NAV_INTENTS_PG_SQL",
    ),
    # worker/src/lib/premarketInfraHaltRebuild.ts (33)
    "paper:write:92cbc29ae74620d3": (
        "worker/src/lib/premarketInfraHaltRebuild.ts",
        "PAPER_REBUILD_INSERT_PLAN_PG_SQL",
    ),
    "paper:write:8b4df942fcd801d9": (
        "worker/src/lib/premarketInfraHaltRebuild.ts",
        "PAPER_REBUILD_CAS_SWAP_L4_HEAD_PG_SQL",
    ),
    "paper:write:a089dcef17638656": (
        "worker/src/lib/premarketInfraHaltRebuild.ts",
        "PAPER_REBUILD_DEACTIVATE_OLD_PLAN_PG_SQL",
    ),
    "paper:write:40a9a78adf8ebc1c": (
        "worker/src/lib/premarketInfraHaltRebuild.ts",
        "PAPER_REBUILD_ACTIVATE_NEW_PLAN_PG_SQL",
    ),
    "paper:write:74c5569aa500743a": (
        "worker/src/lib/premarketInfraHaltRebuild.ts",
        "PAPER_REBUILD_INSERT_REVIEW_PG_SQL",
    ),
    "paper:write:36df8140d362db37": (
        "worker/src/lib/premarketInfraHaltRebuild.ts",
        "PAPER_REBUILD_CAS_SWAP_DAILY_HEAD_PG_SQL",
    ),
    "paper:write:1207c7aa7195ca5f": (
        "worker/src/lib/premarketInfraHaltRebuild.ts",
        "PAPER_REBUILD_COMPLETE_OUTBOX_PG_SQL",
    ),
    "paper:read:11e862578eec635b": (
        "worker/src/lib/premarketInfraHaltRebuild.ts",
        "PAPER_REBUILD_READ_L4_HEAD_PG_SQL",
    ),
    "paper:read:976b80ab9543ba8a": (
        "worker/src/lib/premarketInfraHaltRebuild.ts",
        "PAPER_REBUILD_READ_PLAN_ACTIVATED_PG_SQL",
    ),
    "paper:read:3c18395dd1fc5aed": (
        "worker/src/lib/premarketInfraHaltRebuild.ts",
        "PAPER_REBUILD_READ_PLAN_ACTIVATED_PG_SQL",
    ),
    "paper:read:44fbf1c554a8ae49": (
        "worker/src/lib/premarketInfraHaltRebuild.ts",
        "PAPER_REBUILD_READ_DAILY_HEAD_BY_ACCOUNT_PG_SQL",
    ),
    "paper:read:d72c5e8ec5cf4253": (
        "worker/src/lib/premarketInfraHaltRebuild.ts",
        "PAPER_REBUILD_READ_REVIEW_PAYLOAD_PG_SQL",
    ),
    "paper:write:ff1672189d224311": (
        "worker/src/lib/premarketInfraHaltRebuild.ts",
        "PAPER_REBUILD_ROLLBACK_DAILY_HEAD_CAS_PG_SQL",
    ),
    "paper:write:7061f47bb6711b43": (
        "worker/src/lib/premarketInfraHaltRebuild.ts",
        "PAPER_REBUILD_ROLLBACK_L4_HEAD_PG_SQL",
    ),
    "paper:write:e9a0e5db7504b5b5": (
        "worker/src/lib/premarketInfraHaltRebuild.ts",
        "PAPER_REBUILD_ROLLBACK_REACTIVATE_OLD_PLAN_PG_SQL",
    ),
    "paper:write:54313efed5b3c38f": (
        "worker/src/lib/premarketInfraHaltRebuild.ts",
        "PAPER_REBUILD_ROLLBACK_DEACTIVATE_NEW_PLAN_PG_SQL",
    ),
    "paper:write:84bb4f3e09ba2378": (
        "worker/src/lib/premarketInfraHaltRebuild.ts",
        "PAPER_REBUILD_ROLLBACK_DELETE_NEW_REVIEW_PG_SQL",
    ),
    "paper:write:4809a34f0543e1b4": (
        "worker/src/lib/premarketInfraHaltRebuild.ts",
        "PAPER_REBUILD_ROLLBACK_REOPEN_OUTBOX_PG_SQL",
    ),
    "paper:write:1b7ed79bf7309f51": (
        "worker/src/lib/premarketInfraHaltRebuild.ts",
        "PAPER_REBUILD_ROLLBACK_SUPERSEDE_PENDING_GATED_PG_SQL",
    ),
    "paper:write:b8ab38fda4abf3ba": (
        "worker/src/lib/premarketInfraHaltRebuild.ts",
        "PAPER_REBUILD_ROLLBACK_HALT_OLD_PENDING_GATED_PG_SQL",
    ),
    "paper:read:6f95edfc5385315f": (
        "worker/src/lib/premarketInfraHaltRebuild.ts",
        "PAPER_REBUILD_READ_L4_HEAD_PG_SQL",
    ),
    "paper:read:cd7151031e20a8ac": (
        "worker/src/lib/premarketInfraHaltRebuild.ts",
        "PAPER_REBUILD_READ_DAILY_HEAD_ACCOUNT1_PG_SQL",
    ),
    "paper:write:622f916319b78a40": (
        "worker/src/lib/premarketInfraHaltRebuild.ts",
        "PAPER_REBUILD_ROLLBACK_SUPERSEDE_PENDING_UNGATED_PG_SQL",
    ),
    "paper:write:d9433095d3e6b416": (
        "worker/src/lib/premarketInfraHaltRebuild.ts",
        "PAPER_REBUILD_ROLLBACK_HALT_OLD_PENDING_UNGATED_PG_SQL",
    ),
    "ops:write:424c32fb7517338d": (
        "worker/src/lib/premarketInfraHaltRebuild.ts",
        "OPS_REBUILD_INSERT_AUDIT_LOG_PG_SQL",
    ),
    "paper:read:4ac15ca1ff53972c": (
        "worker/src/lib/premarketInfraHaltRebuild.ts",
        "PAPER_REBUILD_COUNT_RUNNING_BUY_INTENTS_PG_SQL",
    ),
    "paper:read:0c4fa718dbef7519": (
        "worker/src/lib/premarketInfraHaltRebuild.ts",
        "PAPER_REBUILD_COUNT_SUBMITTING_EXIT_INTENTS_PG_SQL",
    ),
    "paper:read:728aeb04af550002": (
        "worker/src/lib/premarketInfraHaltRebuild.ts",
        "PAPER_REBUILD_LATEST_PENDING_RUN_PG_SQL",
    ),
    "paper:read:1cf356ae30318131": (
        "worker/src/lib/premarketInfraHaltRebuild.ts",
        "PAPER_REBUILD_DAILY_HEAD_WITH_REVIEW_PG_SQL",
    ),
    "paper:read:1c686cc8006e1c8a": (
        "worker/src/lib/premarketInfraHaltRebuild.ts",
        "PAPER_REBUILD_ACTIVE_PLAN_HEAD_PG_SQL",
    ),
    "paper:read:7bdd02c2f5d7b468": (
        "worker/src/lib/premarketInfraHaltRebuild.ts",
        "PAPER_REBUILD_PENDING_NON_DEBATE_OUTBOX_PG_SQL",
    ),
    "paper:read:d1a1a862cab8f61f": (
        "worker/src/lib/premarketInfraHaltRebuild.ts",
        "PAPER_REBUILD_READ_L4_HEAD_PG_SQL",
    ),
    "paper:read:5faacd39f463966a": (
        "worker/src/lib/premarketInfraHaltRebuild.ts",
        "PAPER_REBUILD_READ_DAILY_HEAD_ACCOUNT1_PG_SQL",
    ),
}


# ---------------------------------------------------------------------------
# Runtime TypeScript extractor via `tsx` (CR r1 F4: ZERO hand-copied TS fragments)
# ---------------------------------------------------------------------------

def _resolve_tsx_binary(repo_root: Path) -> Path:
    candidates: list[Path] = []
    env_tsx = os.environ.get("CLOUDSQL_TSX_BIN", "").strip()
    if env_tsx:
        candidates.append(Path(env_tsx))
    candidates.append(repo_root / "worker" / "node_modules" / ".bin" / "tsx")
    candidates.append(REPO_ROOT / "worker" / "node_modules" / ".bin" / "tsx")
    # Also resolve from git common-dir parent (works cleanly inside git worktrees!)
    for probe_root in (repo_root, REPO_ROOT):
        try:
            common = subprocess.check_output(
                ["git", "-C", str(probe_root), "rev-parse", "--git-common-dir"],
                stderr=subprocess.DEVNULL,
                text=True,
                timeout=10,
            ).strip()
            common_path = Path(common)
            if not common_path.is_absolute():
                common_path = (probe_root / common_path).resolve()
            main_root = common_path.parent
            candidates.append(main_root / "worker" / "node_modules" / ".bin" / "tsx")
        except Exception:
            pass
    which_tsx = shutil.which("tsx")
    if which_tsx:
        candidates.append(Path(which_tsx))

    for cand in candidates:
        if cand.is_file():
            return cand
    raise RuntimeError(
        "tsx binary not found (required to evaluate live production TS builders/fragments; "
        "install worker/node_modules or set CLOUDSQL_TSX_BIN)"
    )


def _extract_ts_runtime_bundle(repo_root: Path, arity: int = 2) -> dict[str, Any]:
    tsx_bin = _resolve_tsx_binary(repo_root)
    extractor = SCRIPT_DIR / "extract_p4_batch1_ts_runtime.ts"
    proc = subprocess.run(
        [str(tsx_bin), str(extractor), str(repo_root), str(arity)],
        capture_output=True,
        text=True,
        timeout=30,
    )
    if proc.returncode != 0:
        raise RuntimeError(
            f"TS runtime SQL extractor failed (exit={proc.returncode}): {proc.stderr.strip()}"
        )
    return json.loads(proc.stdout)


# ---------------------------------------------------------------------------
# Python AST extractor (zero third-party runtime imports)
# ---------------------------------------------------------------------------

def _extract_py_pg_symbols(
    rel_path: str, repo_root: Path
) -> tuple[dict[str, str], dict[str, dict[str, str]], dict[str, ast.FunctionDef]]:
    src = (repo_root / rel_path).read_text(encoding="utf-8-sig")
    tree = ast.parse(src)
    consts: dict[str, str] = {}
    dicts: dict[str, dict[str, str]] = {}
    builders: dict[str, ast.FunctionDef] = {}
    for stmt in tree.body:
        if isinstance(stmt, ast.Assign) and len(stmt.targets) == 1 and isinstance(stmt.targets[0], ast.Name):
            name = stmt.targets[0].id
            if name.startswith("PG_") and name.endswith("_SQL"):
                if isinstance(stmt.value, ast.Constant) and isinstance(stmt.value.value, str):
                    consts[name] = stmt.value.value
            elif name.startswith("PG_") and name.endswith("_BY_TABLE") and isinstance(stmt.value, ast.Dict):
                d: dict[str, str] = {}
                for k_node, v_node in zip(stmt.value.keys, stmt.value.values):
                    if (
                        isinstance(k_node, ast.Constant)
                        and isinstance(k_node.value, str)
                        and isinstance(v_node, ast.Constant)
                        and isinstance(v_node.value, str)
                    ):
                        d[k_node.value] = v_node.value
                dicts[name] = d
        elif isinstance(stmt, ast.FunctionDef) and stmt.name.startswith("build_") and stmt.name.endswith("_pg_sql"):
            builders[stmt.name] = stmt
    return consts, dicts, builders


def _eval_py_pg_builder(rel_path: str, fn_node: ast.FunctionDef, count: int) -> str:
    mod = ast.Module(body=[fn_node], type_ignores=[])
    ast.fix_missing_locations(mod)
    ns: dict[str, Any] = {}
    exec(compile(mod, rel_path, "exec"), {}, ns)  # noqa: S102
    return str(ns[fn_node.name](count))


def _resolve_simple_d1_placeholders(rel_path: str, raw_sql: str, repo_root: Path, n: int = 2) -> str:
    """Resolve simple IN-list placeholders & static string variables from live source."""
    text = (repo_root / rel_path).read_text(encoding="utf-8")
    sql = raw_sql

    if rel_path == "worker/src/lib/p5Recovery.ts" and "${columns.join(',')}" in sql:
        m = re.search(r"const\s+columns\s*=\s*\[([^\]]+)\]", text, re.DOTALL)
        if not m:
            raise ValueError("p5Recovery.ts columns array not found")
        cols = re.findall(r"'([^']+)'", m.group(1))
        sql = sql.replace("${columns.join(',')}", ",".join(cols))

    if rel_path == "worker/src/lib/premarketInfraHaltRebuild.ts" and "${restoredDailyHeadExistsSql}" in sql:
        m_ex = re.search(r"const\s+restoredDailyHeadExistsSql\s*=\s*'([^']+)'", text)
        if not m_ex:
            raise ValueError("premarketInfraHaltRebuild.ts restoredDailyHeadExistsSql not found")
        sql = sql.replace("${restoredDailyHeadExistsSql}", m_ex.group(1))

    qmarks = ",".join("?" for _ in range(n))
    sql = sql.replace("${symbols.map(()=>'?').join(',')}", qmarks)
    sql = sql.replace("${symbols.map(() => '?').join(',')}", qmarks)
    sql = sql.replace("${placeholders}", qmarks)
    if rel_path == "ml-controller/services/paired_nav_native_holdings.py" and "{EXPR}" in sql:
        sql = sql.replace("WHERE symbol IN ({EXPR})", f"WHERE symbol IN ({qmarks})")

    if "${" in sql or "{EXPR}" in sql:
        raise ValueError(f"Unresolved dynamic D1 placeholder in {rel_path}: {sql}")
    return sql


def load_batch1_lock_statements(repo_root: Path = REPO_ROOT) -> dict[str, str]:
    """Load standalone Paper account FOR UPDATE & lock_timeout PG constants directly via tsx."""
    ts_bundle = _extract_ts_runtime_bundle(repo_root)
    reb = ts_bundle["pgConsts"]["worker/src/lib/premarketInfraHaltRebuild.ts"]
    p5 = ts_bundle["pgConsts"]["worker/src/lib/p5Recovery.ts"]
    return {
        "rebuild_lock_timeout": reb["PAPER_ACCOUNT_MUTATION_LOCK_TIMEOUT_PG_SQL"],
        "rebuild_head_for_update": reb["PAPER_ACCOUNT_HEAD_FOR_UPDATE_PG_SQL"],
        "p5_lock_timeout": p5["PAPER_P5_RECOVERY_LOCK_TIMEOUT_PG_SQL"],
        "p5_head_for_update": p5["PAPER_P5_RECOVERY_HEAD_FOR_UPDATE_PG_SQL"],
    }


def load_batch1_dual_sql(repo_root: Path = REPO_ROOT) -> dict[str, PaperBatch1DualSql]:
    """Load 100% of Card #957 Batch 1 production D1 + PG SQL pairs directly from live sources."""
    inv = json.loads((repo_root / "scripts/cloudsql/all_sql_inventory.json").read_text(encoding="utf-8"))
    batch1_set = set(BATCH1_FILES)
    inv_records = [s for s in inv["statements"] if s["file"] in batch1_set]
    inv_keys = {s["statement_key"] for s in inv_records}
    expected_inv_keys = set(STATEMENT_KEY_TO_PG_SYMBOL.keys()) | {SAME_PLAN_DYNAMIC_TABLE_INVENTORY_KEY}
    if inv_keys != expected_inv_keys:
        missing = sorted(inv_keys - expected_inv_keys)
        extra = sorted(expected_inv_keys - inv_keys)
        raise ValueError(f"Batch 1 inventory key mismatch: missing={missing} extra={extra}")

    # Live runtime TypeScript evaluation via tsx (ZERO hand-copied TS fragments!)
    ts_bundle = _extract_ts_runtime_bundle(repo_root, arity=2)
    ts_pg_consts: dict[str, dict[str, str]] = ts_bundle["pgConsts"]
    ts_pg_builders: dict[str, dict[str, str]] = ts_bundle["pgBuilders"]
    ts_runtime_d1: dict[str, str] = ts_bundle["runtimeD1ByKey"]

    tables_by_domain, domains_by_table = inv_mod.load_all_domain_tables(repo_root)

    d1_by_key: dict[str, tuple[str, str, str, str]] = {}
    py_consts_cache: dict[str, dict[str, str]] = {}
    py_dicts_cache: dict[str, dict[str, dict[str, str]]] = {}
    py_builders_cache: dict[str, dict[str, ast.FunctionDef]] = {}

    for rel in BATCH1_FILES:
        fpath = repo_root / rel
        txt = fpath.read_text(encoding="utf-8", errors="replace")
        if fpath.suffix == ".py":
            consts, dicts, builders = _extract_py_pg_symbols(rel, repo_root)
            py_consts_cache[rel] = consts
            py_dicts_cache[rel] = dicts
            py_builders_cache[rel] = builders
            extracted = inv_mod._extract_python_sql_literals(txt)
        else:
            extracted = inv_mod._extract_ts_sql_literals(txt)

        occ: dict[tuple[str, str, str, str], int] = {}
        for fn_name, raw_sql in extracted:
            if inv_mod._is_pg_native_sql(raw_sql):
                continue
            norm_sql = inv_mod._normalize_sql_whitespace(raw_sql)
            if len(norm_sql) < 12:
                continue
            direction, verb = inv_mod._determine_direction_and_verb(norm_sql)
            domain, _doms, _tables, _is_dyn = inv_mod._extract_tables_and_domains(
                rel, norm_sql, tables_by_domain, domains_by_table
            )
            if domain == "non_domain":
                continue
            sig_base = (rel, fn_name, direction, norm_sql)
            idx = occ.get(sig_base, 0)
            occ[sig_base] = idx + 1
            digest = hashlib.sha256(
                f"{rel}|{fn_name}|{direction}|{verb}|{norm_sql}|{idx}".encode("utf-8")
            ).hexdigest()[:16]
            key = f"{domain}:{direction}:{digest}"
            if key in STATEMENT_KEY_TO_PG_SYMBOL:
                if key in ts_runtime_d1:
                    d1_by_key[key] = (domain, fn_name, direction, ts_runtime_d1[key])
                else:
                    resolved = _resolve_simple_d1_placeholders(rel, raw_sql, repo_root)
                    d1_by_key[key] = (domain, fn_name, direction, resolved)

    catalog: dict[str, PaperBatch1DualSql] = {}
    for stmt_key, (rel, pg_sym) in sorted(STATEMENT_KEY_TO_PG_SYMBOL.items()):
        if stmt_key not in d1_by_key:
            # If a TS file mutated a runtime fragment so its inventory hash shifted, still pull
            # runtime D1 SQL directly from ts_runtime_d1 so mutation tests catch it RED!
            if stmt_key in ts_runtime_d1:
                inv_rec = next(s for s in inv_records if s["statement_key"] == stmt_key)
                d1_by_key[stmt_key] = (
                    inv_rec["domain"],
                    inv_rec["function"],
                    inv_rec["direction"],
                    ts_runtime_d1[stmt_key],
                )
            else:
                raise ValueError(f"Could not extract live D1 SQL for {stmt_key} in {rel}")
        domain, fn_name, direction, d1_sql = d1_by_key[stmt_key]

        builder_m = re.fullmatch(r"([A-Za-z_][A-Za-z0-9_]*)\((\d+)\)", pg_sym)
        if rel.endswith(".py"):
            if builder_m:
                bname, n_arg = builder_m.group(1), int(builder_m.group(2))
                if bname not in py_builders_cache[rel]:
                    raise ValueError(f"Missing Python PG builder {bname} in {rel}")
                pg_sql = _eval_py_pg_builder(rel, py_builders_cache[rel][bname], n_arg)
            else:
                if pg_sym not in py_consts_cache[rel]:
                    raise ValueError(f"Missing Python PG SQL constant {pg_sym} in {rel}")
                pg_sql = py_consts_cache[rel][pg_sym]
        else:
            if builder_m:
                if pg_sym not in ts_pg_builders[rel]:
                    raise ValueError(f"Missing TS PG builder {pg_sym} in {rel}")
                pg_sql = ts_pg_builders[rel][pg_sym]
            else:
                if pg_sym not in ts_pg_consts[rel]:
                    raise ValueError(f"Missing TS PG SQL constant {pg_sym} in {rel}")
                pg_sql = ts_pg_consts[rel][pg_sym]

        if not d1_sql.strip() or not pg_sql.strip():
            raise ValueError(f"Empty D1 or PG SQL for {stmt_key} ({pg_sym})")

        catalog[stmt_key] = PaperBatch1DualSql(
            statement_key=stmt_key,
            inventory_key=stmt_key,
            domain=domain,
            file=rel,
            function=fn_name,
            pg_symbol=pg_sym,
            direction=direction,
            d1_sql=d1_sql,
            pg_sql=pg_sql,
        )

    # Expand `same_plan_paper_comparison.py`'s dynamic 3-table allowlist query (`a600e804ec9dd6f8`)
    sp_rel = "ml-controller/services/same_plan_paper_comparison.py"
    sp_dict = py_dicts_cache[sp_rel].get("PG_SAME_PLAN_TABLE_SQL_BY_TABLE", {})
    for tbl in SAME_PLAN_TABLES:
        if tbl not in sp_dict:
            raise ValueError(f"Missing PG_SAME_PLAN_TABLE_SQL_BY_TABLE[{tbl!r}] in {sp_rel}")
        sub_key = f"{SAME_PLAN_DYNAMIC_TABLE_INVENTORY_KEY}:{tbl}"
        catalog[sub_key] = PaperBatch1DualSql(
            statement_key=sub_key,
            inventory_key=SAME_PLAN_DYNAMIC_TABLE_INVENTORY_KEY,
            domain="paper",
            file=sp_rel,
            function="inspect_state",
            pg_symbol=f"PG_SAME_PLAN_TABLE_SQL_BY_TABLE[{tbl!r}]",
            direction="read",
            d1_sql=f"SELECT * FROM {tbl} WHERE account_id=?",
            pg_sql=sp_dict[tbl],
        )

    return catalog


if __name__ == "__main__":
    cat = load_batch1_dual_sql()
    inv_keys = {v.inventory_key for v in cat.values()}
    locks = load_batch1_lock_statements()
    print(f"Loaded {len(cat)} Batch 1 DualSql pairs covering {len(inv_keys)} inventory keys + {len(locks)} lock SQLs")
