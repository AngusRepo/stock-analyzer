#!/usr/bin/env python3
"""Card #957 (P4 paper Phase 1 Batch 1): Single-source, stdlib-only catalog loader
for ALL 91 `all_sql_inventory.json` statements (plus 1 concatenated-string statement
in `premarketPublicationReceipt.ts` = 92 total) across 23 `identity=reuse` Batch 1 files.

ZERO copy-pasted SQL in tests:
  - Production D1 SQL is extracted directly from the live production `.ts` / `.py` files
    and matched by exact `statement_key` from `scripts/cloudsql/all_sql_inventory.json`.
  - Production PG SQL is extracted directly from the named `PG_*_SQL` / `*_PG_SQL`
    constants and `build*_pg_sql` / `build*PgSql` builders added in Phase 1 Batch 1.
"""
from __future__ import annotations

import ast
import hashlib
import json
import re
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
    domain: str
    file: str
    function: str
    pg_symbol: str
    direction: str  # "read" | "write"
    d1_sql: str
    pg_sql: str
    in_inventory: bool = True


BATCH1_FILES: tuple[str, ...] = (
    # 17 pure paper identity=reuse files (35 inventory statements)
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
    # 6 paper-dominant identity=reuse multi-domain files (56 inventory statements + 1 concat stmt)
    "ml-controller/services/paired_nav_native_holdings.py",
    "worker/src/lib/accountRiskState.ts",
    "worker/src/lib/l4DistributionClosure.ts",
    "worker/src/lib/premarketPublicationReceipt.ts",
    "worker/src/monitoring/paperNav.ts",
    "worker/src/lib/premarketInfraHaltRebuild.ts",
)

# Exact mapping: inventory statement_key -> (production file, PG symbol name in that file)
# Builder symbols use the form `"func_name(n)"` where `n` is the tested IN-list arity (n=2).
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
    # ml-controller/services/same_plan_paper_comparison.py (2)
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
    # worker/src/lib/premarketPublicationReceipt.ts (3 inventory + 1 concat)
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

# Extra statement in premarketPublicationReceipt.ts built with TS `+` string concat
# (not captured by inventory_all_sql.py's single-literal TS extractor, still migrated & verified).
EXTRA_CONCAT_STATEMENT_KEY = "paper:read:premarket_receipt_serving_predictions_concat"


# ---------------------------------------------------------------------------
# Extractors for production TS / Python PG SQL constants and builders
# ---------------------------------------------------------------------------

def _decode_ts_string(raw: str) -> str:
    q = raw[0]
    inner = raw[1:-1]
    if q == "`":
        return inner.replace("\\`", "`").replace("\\$", "$").replace("\\\\", "\\")
    if q == "'":
        return inner.replace("\\'", "'").replace("\\n", "\n").replace("\\\\", "\\")
    return inner.replace('\\"', '"').replace("\\n", "\n").replace("\\\\", "\\")


def _parse_ts_string_concat(expr: str) -> str:
    s = expr.strip().rstrip(";").strip()
    parts: list[str] = []
    i, n = 0, len(s)
    while i < n:
        while i < n and s[i] in " \t\r\n+()":
            i += 1
        if i >= n:
            break
        ch = s[i]
        if ch not in ("'", '"', "`"):
            raise ValueError(f"Unsupported TS string expr token near: {s[i:i+40]!r}")
        j = i + 1
        while j < n:
            if s[j] == "\\":
                j += 2
                continue
            if s[j] == ch:
                break
            j += 1
        if j >= n or s[j] != ch:
            raise ValueError(f"Unterminated TS string literal near: {s[i:i+40]!r}")
        parts.append(_decode_ts_string(s[i : j + 1]))
        i = j + 1
    return "".join(parts)


def _extract_ts_exported_pg_consts(rel_path: str, repo_root: Path) -> dict[str, str]:
    text = (repo_root / rel_path).read_text(encoding="utf-8")
    out: dict[str, str] = {}
    pat = re.compile(
        r"export\s+const\s+([A-Z0-9_]+_PG_SQL)\s*=\s*([\s\S]*?)(?=\n(?:\n|export\s|const\s|function\s|async\s|type\s|interface\s|/\*\*|//))",
    )
    for m in pat.finditer(text + "\n\n"):
        out[m.group(1)] = _parse_ts_string_concat(m.group(2))
    return out


def _eval_ts_pg_builder(rel_path: str, fn_name: str, count: int, repo_root: Path) -> str:
    """Evaluate a production TS `export function build...PgSql(symbolCount: number): string`
    directly from the live production TS source (stdlib-only, zero SQL duplication)."""
    text = (repo_root / rel_path).read_text(encoding="utf-8")
    m = re.search(
        rf"export\s+function\s+{re.escape(fn_name)}\s*\([^)]*\)\s*:\s*string\s*\{{([\s\S]*?)\n\}}",
        text,
    )
    if not m:
        raise ValueError(f"TS PG builder {fn_name} not found in {rel_path}")
    body = m.group(1)
    ret_m = re.search(r"\breturn\s+([\s\S]+)$", body)
    if not ret_m:
        raise ValueError(f"No return statement in TS PG builder {fn_name} ({rel_path})")
    ret_expr = ret_m.group(1).strip()

    # Bind dynamic template placeholders computed by the builder
    env: dict[str, str] = {}
    if fn_name == "buildPaperPendingBuyDisplayFillsPgSql":
        env["placeholders"] = ",".join(f"${i + 3}" for i in range(count))
    elif fn_name == "buildPaperPendingBuyExecutionPreviewsPgSql":
        second_base = count + 3
        env["firstSymbols"] = ",".join(f"${i + 3}" for i in range(count))
        env["secondBase"] = str(second_base)
        env["secondBase + 1"] = str(second_base + 1)
        env["secondSymbols"] = ",".join(f"${second_base + 2 + i}" for i in range(count))
    elif fn_name == "buildPaperPositionEhatDecayChecksPgSql":
        env["placeholders"] = ",".join(f"${i + 1}" for i in range(count))
        env["symbolCount + 1"] = str(count + 1)
        env["symbolCount + 2"] = str(count + 2)
    elif fn_name == "buildAccountRiskCooldownStocksPgSql":
        env["placeholders"] = ",".join(f"${i + 1}" for i in range(count))
    else:
        raise ValueError(f"Unhandled TS PG builder: {fn_name}")

    sql = _parse_ts_string_concat(ret_expr)
    for k, v in env.items():
        sql = sql.replace(f"${{{k}}}", v)
    if "${" in sql:
        raise ValueError(f"Unresolved template var in TS PG builder {fn_name}: {sql}")
    return sql


def _extract_py_pg_consts_and_builders(rel_path: str, repo_root: Path) -> tuple[dict[str, str], dict[str, ast.FunctionDef]]:
    src = (repo_root / rel_path).read_text(encoding="utf-8-sig")
    tree = ast.parse(src)
    consts: dict[str, str] = {}
    builders: dict[str, ast.FunctionDef] = {}
    for stmt in tree.body:
        if isinstance(stmt, ast.Assign) and len(stmt.targets) == 1 and isinstance(stmt.targets[0], ast.Name):
            name = stmt.targets[0].id
            if name.startswith("PG_") and name.endswith("_SQL"):
                if isinstance(stmt.value, ast.Constant) and isinstance(stmt.value.value, str):
                    consts[name] = stmt.value.value
        elif isinstance(stmt, ast.FunctionDef) and stmt.name.startswith("build_") and stmt.name.endswith("_pg_sql"):
            builders[stmt.name] = stmt
    return consts, builders


def _eval_py_pg_builder(rel_path: str, fn_node: ast.FunctionDef, count: int) -> str:
    """Safely execute the pure-string Python builder function extracted via AST."""
    mod = ast.Module(body=[fn_node], type_ignores=[])
    ast.fix_missing_locations(mod)
    ns: dict[str, Any] = {}
    exec(compile(mod, rel_path, "exec"), {}, ns)  # noqa: S102
    return str(ns[fn_node.name](count))


def _resolve_dynamic_d1_sql(rel_path: str, raw_sql: str, repo_root: Path, n: int = 2) -> str:
    """Resolve production D1 template expressions using the live production source's own constants."""
    text = (repo_root / rel_path).read_text(encoding="utf-8")
    sql = raw_sql

    if rel_path == "worker/src/lib/p5Recovery.ts" and "${columns.join(',')}" in sql:
        m = re.search(r"const\s+columns\s*=\s*\[([^\]]+)\]", text, re.DOTALL)
        if not m:
            raise ValueError("p5Recovery.ts columns array not found")
        cols = re.findall(r"'([^']+)'", m.group(1))
        sql = sql.replace("${columns.join(',')}", ",".join(cols))

    if rel_path == "worker/src/lib/paperBarHealth.ts" and "${BAR_HEALTH_DECISION_SOURCES" in sql:
        m = re.search(r"BAR_HEALTH_DECISION_SOURCES\s*=\s*\[([^\]]+)\]", text)
        if not m:
            raise ValueError("paperBarHealth.ts BAR_HEALTH_DECISION_SOURCES not found")
        vals = re.findall(r"'([^']+)'", m.group(1))
        sql = re.sub(r"\$\{BAR_HEALTH_DECISION_SOURCES[\s\S]*?\.join\(', '\)\}", ", ".join(f"'{v}'" for v in vals), sql)

    if rel_path == "worker/src/lib/paperGateCalibration.ts":
        m_win = re.search(r"const\s+COMPANION_ID_WINDOW\s*=\s*(\d+)", text)
        if not m_win:
            raise ValueError("paperGateCalibration.ts COMPANION_ID_WINDOW not found")
        sql = sql.replace("${COMPANION_ID_WINDOW}", m_win.group(1))
        def _slot_sql(minute_expr: str) -> str:
            return (
                f"CASE WHEN {minute_expr} IS NULL THEN 'unknown' "
                f"WHEN {minute_expr} < 540 THEN 'before' "
                f"WHEN {minute_expr} >= 810 THEN 'after' "
                f"ELSE CAST(({minute_expr} - 540) / 15 AS TEXT) END"
            )
        sql = re.sub(r"\$\{sqlSlotExpr\('([^']+)'\)\}", lambda mm: _slot_sql(mm.group(1)), sql)
        sql = re.sub(r'\$\{sqlSlotExpr\("([^"]+)"\)\}', lambda mm: _slot_sql(mm.group(1)), sql)

    if rel_path == "worker/src/lib/positionEhat.ts":
        m_tp = re.search(r"const\s+TARGET_PATH\s*=\s*`([^`]+)`", text)
        if not m_tp:
            raise ValueError("positionEhat.ts TARGET_PATH not found")
        target_path = m_tp.group(1)
        def _slice_cols(sym_expr: str) -> str:
            tp = target_path.replace("%s", sym_expr)
            return (
                f"p.plan_id, p.signal_date, json_extract(p.payload_json,'$.signal_date') AS payload_signal_date, "
                f"json_type(p.payload_json,'$.r33_projection') AS r33, {sym_expr} AS symbol, "
                f"p.payload_json -> ({tp}) AS target"
            )
        sql = re.sub(r"\$\{SLICE_COLUMNS\('([^']+)'\)\}", lambda mm: _slice_cols(mm.group(1)), sql)
        sql = re.sub(r'\$\{SLICE_COLUMNS\("([^"]+)"\)\}', lambda mm: _slice_cols(mm.group(1)), sql)

    if rel_path == "worker/src/lib/premarketInfraHaltRebuild.ts" and "${restoredDailyHeadExistsSql}" in sql:
        m_ex = re.search(r"const\s+restoredDailyHeadExistsSql\s*=\s*'([^']+)'", text)
        if not m_ex:
            raise ValueError("premarketInfraHaltRebuild.ts restoredDailyHeadExistsSql not found")
        sql = sql.replace("${restoredDailyHeadExistsSql}", m_ex.group(1))

    # Dynamic IN (...) placeholders
    qmarks = ",".join("?" for _ in range(n))
    sql = sql.replace("${symbols.map(()=>'?').join(',')}", qmarks)
    sql = sql.replace("${symbols.map(() => '?').join(',')}", qmarks)
    sql = sql.replace("${placeholders}", qmarks)
    if rel_path == "ml-controller/services/paired_nav_native_holdings.py" and "{EXPR}" in sql:
        # Production line: 'SELECT id,symbol,name,market FROM stocks WHERE symbol IN (' + ','.join('?' for _ in chunk) + ')'
        sql = sql.replace("WHERE symbol IN ({EXPR})", f"WHERE symbol IN ({qmarks})")

    if "${" in sql or "{EXPR}" in sql:
        raise ValueError(f"Unresolved dynamic D1 placeholder in {rel_path}: {sql}")
    return sql


def _extract_premarket_receipt_concat_d1(repo_root: Path) -> str:
    rel = "worker/src/lib/premarketPublicationReceipt.ts"
    text = (repo_root / rel).read_text(encoding="utf-8")
    m = re.search(
        r"paperDb\.prepare\(\s*('SELECT stock_id[\s\S]*?ORDER BY stock_id')\s*\)",
        text,
    )
    if not m:
        raise ValueError(f"Concatenated serving predictions D1 SQL not found in {rel}")
    return _parse_ts_string_concat(m.group(1))


def load_batch1_dual_sql(repo_root: Path = REPO_ROOT) -> dict[str, PaperBatch1DualSql]:
    """Load 100% of Card #957 Batch 1 production D1 + PG SQL pairs directly from live sources."""
    inv = json.loads((repo_root / "scripts/cloudsql/all_sql_inventory.json").read_text(encoding="utf-8"))
    batch1_set = set(BATCH1_FILES)
    inv_records = [s for s in inv["statements"] if s["file"] in batch1_set]
    inv_keys = {s["statement_key"] for s in inv_records}
    mapped_keys = set(STATEMENT_KEY_TO_PG_SYMBOL.keys())
    if inv_keys != mapped_keys:
        missing = sorted(inv_keys - mapped_keys)
        extra = sorted(mapped_keys - inv_keys)
        raise ValueError(f"Batch 1 inventory key mismatch: missing={missing} extra={extra}")

    tables_by_domain, domains_by_table = inv_mod.load_all_domain_tables(repo_root)

    # Extract raw D1 SQL per statement_key using the exact same algorithm as inventory_all_sql.py
    d1_by_key: dict[str, tuple[str, str, str, str]] = {}  # key -> (domain, fn_name, direction, resolved_d1_sql)
    pg_const_cache: dict[str, dict[str, str]] = {}
    py_builder_cache: dict[str, dict[str, ast.FunctionDef]] = {}

    for rel in BATCH1_FILES:
        fpath = repo_root / rel
        txt = fpath.read_text(encoding="utf-8", errors="replace")
        if fpath.suffix == ".py":
            consts, builders = _extract_py_pg_consts_and_builders(rel, repo_root)
            pg_const_cache[rel] = consts
            py_builder_cache[rel] = builders
            extracted = inv_mod._extract_python_sql_literals(txt)
        else:
            pg_const_cache[rel] = _extract_ts_exported_pg_consts(rel, repo_root)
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
            if key in mapped_keys:
                resolved = _resolve_dynamic_d1_sql(rel, raw_sql, repo_root)
                d1_by_key[key] = (domain, fn_name, direction, resolved)

    catalog: dict[str, PaperBatch1DualSql] = {}
    for stmt_key, (rel, pg_sym) in sorted(STATEMENT_KEY_TO_PG_SYMBOL.items()):
        if stmt_key not in d1_by_key:
            raise ValueError(f"Could not extract live D1 SQL for {stmt_key} in {rel}")
        domain, fn_name, direction, d1_sql = d1_by_key[stmt_key]

        builder_m = re.fullmatch(r"([A-Za-z_][A-Za-z0-9_]*)\((\d+)\)", pg_sym)
        if builder_m:
            bname, n_arg = builder_m.group(1), int(builder_m.group(2))
            if rel.endswith(".py"):
                if bname not in py_builder_cache[rel]:
                    raise ValueError(f"Missing Python PG builder {bname} in {rel}")
                pg_sql = _eval_py_pg_builder(rel, py_builder_cache[rel][bname], n_arg)
            else:
                pg_sql = _eval_ts_pg_builder(rel, bname, n_arg, repo_root)
        else:
            if pg_sym not in pg_const_cache[rel]:
                raise ValueError(f"Missing PG SQL constant {pg_sym} in {rel}")
            pg_sql = pg_const_cache[rel][pg_sym]

        if not d1_sql.strip() or not pg_sql.strip():
            raise ValueError(f"Empty D1 or PG SQL for {stmt_key} ({pg_sym})")

        catalog[stmt_key] = PaperBatch1DualSql(
            statement_key=stmt_key,
            domain=domain,
            file=rel,
            function=fn_name,
            pg_symbol=pg_sym,
            direction=direction,
            d1_sql=d1_sql,
            pg_sql=pg_sql,
            in_inventory=True,
        )

    # Extra concatenated-string statement in premarketPublicationReceipt.ts
    extra_rel = "worker/src/lib/premarketPublicationReceipt.ts"
    extra_sym = "PAPER_PREMARKET_RECEIPT_SERVING_PREDICTIONS_PG_SQL"
    if extra_sym not in pg_const_cache[extra_rel]:
        raise ValueError(f"Missing PG SQL constant {extra_sym} in {extra_rel}")
    catalog[EXTRA_CONCAT_STATEMENT_KEY] = PaperBatch1DualSql(
        statement_key=EXTRA_CONCAT_STATEMENT_KEY,
        domain="paper",
        file=extra_rel,
        function="verifyStoredPublication",
        pg_symbol=extra_sym,
        direction="read",
        d1_sql=_extract_premarket_receipt_concat_d1(repo_root),
        pg_sql=pg_const_cache[extra_rel][extra_sym],
        in_inventory=False,
    )

    return catalog


if __name__ == "__main__":
    cat = load_batch1_dual_sql()
    inv_cnt = sum(1 for v in cat.values() if v.in_inventory)
    print(f"Loaded {len(cat)} Batch 1 DualSql pairs ({inv_cnt} inventory + {len(cat) - inv_cnt} extra concat)")
