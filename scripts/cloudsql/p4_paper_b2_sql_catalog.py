#!/usr/bin/env python3
"""Card #957 (P4 paper Batch 2): Authoritative live-extracted (d1_sql, pg_sql) catalog
for all 14 files in `batches["957-b2"]` (12 core SQL files / 87 statements / 14 writes +
2 retention predicate fragment modules + `retentionArchiveOnly.ts:351` pending_buy_items fragment).

ZERO hand-copied SQL fragments & ZERO hardcoded machine paths:
  - Every Python D1 SQL is extracted directly from live production `.py` via
    `inventory_all_sql._extract_python_sql_literals`.
  - Every Python PG SQL is loaded directly from the live production `.py` module
    constants (`PG_*_SQL`) and builders (`build_pg_*_sql(...)`).
  - Every TypeScript D1 & PG SQL (including all 48 real `retentionR2PolicyConfig` sources
    and all 9 protected retention tables) is loaded directly from live production `.ts`
    via repo-local `tsx` (`extract_p4_b2_ts_runtime.ts`).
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
from collections import Counter
from dataclasses import dataclass
from pathlib import Path
from typing import Any

SCRIPT_DIR = Path(__file__).resolve().parent
REPO_ROOT = SCRIPT_DIR.parents[1]
ML_CONTROLLER_DIR = REPO_ROOT / "ml-controller"

for _p in (str(SCRIPT_DIR), str(ML_CONTROLLER_DIR)):
    if _p not in sys.path:
        sys.path.insert(0, _p)

import inventory_all_sql as inv  # noqa: E402


# Exact 14-file manifest matching Claude's updated `batches.json["957-b2"]`
# (`retention_archive.py` removed per F2; `retentionSourceProtection.ts` & `retentionMarketScan.ts` added per F3)
BATCH2_FILES: tuple[str, ...] = (
    "ml-controller/graphs/weekly_audit_graph.py",
    "ml-controller/services/backfill_paper_allocation_manifests.py",
    "ml-controller/services/monte_carlo_service.py",
    "ml-controller/services/obsidian_writer.py",
    "ml-controller/services/pbo_service.py",
    "ml-controller/services/portfolio_ml_shadow_inputs.py",
    "worker/src/lib/paperDrawdownCheck.ts",
    "worker/src/lib/pipelineEvCalibration.ts",
    "worker/src/lib/postVerifyOwnerEvidence.ts",
    "worker/src/lib/recommendationConfidence.ts",
    "worker/src/lib/retentionExactRows.ts",
    "worker/src/lib/retentionMarketScan.ts",
    "worker/src/lib/retentionSourceProtection.ts",
    "worker/src/routes/paper.ts",
)

# Extra fragment key in `retentionArchiveOnly.ts:351` owned by 957-b2 (F3: pending_buy_items)
PENDING_BUY_ITEMS_FRAGMENT_KEY = "paper:read:904fa90d78fa2de7"
PENDING_BUY_ITEMS_FRAGMENT_FILE = "worker/src/lib/retentionArchiveOnly.ts"

# Multi-variant dynamic statement keys expanded in catalog + live parity suite
POST_VERIFY_PAPER_ROWS_KEY = "paper:read:46dc447aa71fa798"
POST_VERIFY_PAPER_TABLES: tuple[str, ...] = (
    "paper_challenger_candidates",
    "paper_challenger_daily_metrics",
    "promotion_audit_events",
)

RETENTION_BACKLOG_STD_KEY = "multi_domain:read:7e660e637a6eaf9a"
RETENTION_SELECT_STD_KEY = "multi_domain:read:72219b82333d7394"
RETENTION_TEST_DOMAIN = "paper"


@dataclass(frozen=True)
class PaperB2DualSql:
    statement_key: str
    inventory_key: str
    file: str
    domain: str
    direction: str
    d1_sql: str
    pg_sql: str
    pg_symbol: str
    is_system_meta: bool = False
    is_fragment: bool = False


# Exact 1:1 mapping for all 98 non-expanded inventory keys -> (file, pg_symbol):
#   86 direct core statements (87 - 1 expanded `postVerifyOwnerEvidence` paperRows)
#   + 7 fragments in `retentionSourceProtection.ts`
#   + 4 fragments in `retentionMarketScan.ts`
#   + 1 fragment in `retentionArchiveOnly.ts:351` (`pending_buy_items`)
STATEMENT_KEY_TO_PG_SYMBOL: dict[str, tuple[str, str]] = {
    # 1. ml-controller/graphs/weekly_audit_graph.py (4)
    "paper:read:464a556d079e63e3": ("ml-controller/graphs/weekly_audit_graph.py", "PG_WEEKLY_AUDIT_SNAPSHOTS_SQL"),
    "paper:read:2ee6f91fefce0db5": ("ml-controller/graphs/weekly_audit_graph.py", "PG_WEEKLY_AUDIT_ORDERS_SQL"),
    "paper:read:7f215681a56ef40a": ("ml-controller/graphs/weekly_audit_graph.py", "PG_WEEKLY_AUDIT_DECISIONS_SQL"),
    "ops:write:33f48e48acd556b8": ("ml-controller/graphs/weekly_audit_graph.py", "PG_WEEKLY_AUDIT_UPSERT_REPORT_SQL"),
    # 2. ml-controller/services/backfill_paper_allocation_manifests.py (3)
    "paper:write:fb3decd572edee62": (
        "ml-controller/services/backfill_paper_allocation_manifests.py",
        "PG_BACKFILL_INSERT_SQL",
    ),
    "learning:read:56505a14dddb63c9": (
        "ml-controller/services/backfill_paper_allocation_manifests.py",
        "build_pg_load_learning_allocation_manifests_sql(min_max)",
    ),
    "paper:read:b192034c2cee9b5a": (
        "ml-controller/services/backfill_paper_allocation_manifests.py",
        "build_pg_fetch_paper_manifests_by_ids_sql(arity)",
    ),
    # 3. ml-controller/services/monte_carlo_service.py (1)
    "paper:read:455d8d0965b78b5e": ("ml-controller/services/monte_carlo_service.py", "PG_MC_PAPER_SNAPSHOTS_SQL"),
    # 4. ml-controller/services/obsidian_writer.py (8)
    "core:read:7a0b5bae7ea0c97a": ("ml-controller/services/obsidian_writer.py", "PG_OBSIDIAN_LATEST_MARKET_RISK_SQL"),
    "core:read:cdf4bd607deb6ed9": ("ml-controller/services/obsidian_writer.py", "PG_OBSIDIAN_DAILY_RECS_SQL"),
    "paper:read:0f0f52e8ad963db3": ("ml-controller/services/obsidian_writer.py", "PG_OBSIDIAN_DAILY_SNAPSHOT_SQL"),
    "paper:read:07d031fbe8ffa2a5": ("ml-controller/services/obsidian_writer.py", "PG_OBSIDIAN_DAILY_ORDERS_SQL"),
    "paper:read:635c11422200c155": ("ml-controller/services/obsidian_writer.py", "PG_OBSIDIAN_POSITIONS_SQL"),
    "paper:read:3405a03681f68f72": ("ml-controller/services/obsidian_writer.py", "PG_OBSIDIAN_DECISION_LOGS_SQL"),
    "ops:read:e951984a4e018807": ("ml-controller/services/obsidian_writer.py", "PG_OBSIDIAN_LATEST_WEEKLY_AUDIT_SQL"),
    "paper:read:3d37ecaca498d799": ("ml-controller/services/obsidian_writer.py", "PG_OBSIDIAN_WEEKLY_TRADES_SQL"),
    # 5. ml-controller/services/pbo_service.py (1)
    "paper:read:11219a3871f0467d": ("ml-controller/services/pbo_service.py", "PG_PBO_PAPER_ORDERS_SQL"),
    # 6. ml-controller/services/portfolio_ml_shadow_inputs.py (5)
    "learning:read:58c697ecb4be6a86": (
        "ml-controller/services/portfolio_ml_shadow_inputs.py",
        "PG_PORTFOLIO_ML_LOAD_TRAINING_ROWS_SQL",
    ),
    "paper:read:e8721b2a73df1ce7": (
        "ml-controller/services/portfolio_ml_shadow_inputs.py",
        "PG_PORTFOLIO_ML_PAPER_POSITIONS_SQL",
    ),
    "paper:read:d1ff2375c4ecb607": (
        "ml-controller/services/portfolio_ml_shadow_inputs.py",
        "PG_PORTFOLIO_ML_PAPER_ACCOUNT_SQL",
    ),
    "core:read:19b39321a1d94890": (
        "ml-controller/services/portfolio_ml_shadow_inputs.py",
        "build_pg_portfolio_ml_stock_identities_sql(arity)",
    ),
    "market:read:cb7820b86b6f3b7b": (
        "ml-controller/services/portfolio_ml_shadow_inputs.py",
        "build_pg_portfolio_ml_latest_prices_sql(arity)",
    ),
    # 7. worker/src/lib/paperDrawdownCheck.ts (7)
    "paper:read:c797baee386c8698": ("worker/src/lib/paperDrawdownCheck.ts", "DRAWDOWN_SNAPSHOTS_PG_SQL"),
    "paper:read:9305da35cf948609": ("worker/src/lib/paperDrawdownCheck.ts", "ENTRY_BUYS_PG_SQL"),
    "paper:read:0f42862ae7adffdd": ("worker/src/lib/paperDrawdownCheck.ts", "ENTRY_PLAN_SLICES_PG_SQL"),
    "paper:read:57accf186a878800": ("worker/src/lib/paperDrawdownCheck.ts", "PLAN_POOL_PG_SQL"),
    "core:read:67d6644b0a87239e": ("worker/src/lib/paperDrawdownCheck.ts", "STOCK_IDS_PG_SQL"),
    "learning:read:18ef704646722dd6": ("worker/src/lib/paperDrawdownCheck.ts", "HORIZON_LABELS_PG_SQL"),
    "learning:read:2732a0fcefb6c527": ("worker/src/lib/paperDrawdownCheck.ts", "HORIZON_LABELS_BY_DATE_PG_SQL"),
    # 8. worker/src/lib/pipelineEvCalibration.ts (6)
    "paper:read:f3597578aaf6a63e": ("worker/src/lib/pipelineEvCalibration.ts", "EV_CALIBRATION_PLANS_PG_SQL"),
    "paper:read:8f926fe95a8cb0cb": ("worker/src/lib/pipelineEvCalibration.ts", "EV_CALIBRATION_R33_PLANS_PG_SQL"),
    "ops:read:a6ead43b1dfdb9e1": ("worker/src/lib/pipelineEvCalibration.ts", "EV_CALIBRATION_MATURITY_PG_SQL"),
    "paper:read:d66344d38b8414dd": ("worker/src/lib/pipelineEvCalibration.ts", "EV_CALIBRATION_TARGETS_PG_SQL"),
    "core:read:d320b1c1527fe084": ("worker/src/lib/pipelineEvCalibration.ts", "EV_CALIBRATION_STOCK_IDS_PG_SQL"),
    "learning:read:6e98d5f601dee7ec": ("worker/src/lib/pipelineEvCalibration.ts", "EV_CALIBRATION_LABELS_PG_SQL"),
    # 9. worker/src/lib/postVerifyOwnerEvidence.ts (2 non-expanded + 1 expanded across 3 tables)
    "paper:read:bfaf049b92f59d24": (
        "worker/src/lib/postVerifyOwnerEvidence.ts",
        "buildPostVerifyAuditLookupPgSql(2)",
    ),
    "learning:read:5f8195275e9fc664": (
        "worker/src/lib/postVerifyOwnerEvidence.ts",
        "buildPostVerifySignalBucketCountPgSql(2)",
    ),
    # 10. worker/src/lib/recommendationConfidence.ts (4)
    "paper:read:216bd4c42a334479": (
        "worker/src/lib/recommendationConfidence.ts",
        "RECOMMENDATION_CONFIDENCE_LATEST_PLAN_PG_SQL",
    ),
    "paper:read:ea4013a85111d2a8": (
        "worker/src/lib/recommendationConfidence.ts",
        "RECOMMENDATION_CONFIDENCE_PLAN_HEADER_PG_SQL",
    ),
    "paper:read:7e0a158240fe0d34": (
        "worker/src/lib/recommendationConfidence.ts",
        "RECOMMENDATION_CONFIDENCE_PLAN_TARGETS_PG_SQL",
    ),
    "learning:read:7d0fe2fe9f2aa4bc": (
        "worker/src/lib/recommendationConfidence.ts",
        "RECOMMENDATION_CONFIDENCE_L3_POINTER_PG_SQL",
    ),
    # 11. worker/src/lib/retentionExactRows.ts (5)
    "multi_domain:write:37ecd834b9e17495": (
        "worker/src/lib/retentionExactRows.ts",
        "buildExactRetentionDeletePg(simple)",
    ),
    "multi_domain:read:77c0d8996c54cf83": (
        "worker/src/lib/retentionExactRows.ts",
        "buildRetentionBacklogProbePg(twoStage,true)",
    ),
    "multi_domain:read:7e660e637a6eaf9a": (
        "worker/src/lib/retentionExactRows.ts",
        "buildRetentionBacklogProbePg(simple,true)",
    ),
    "multi_domain:read:ee2228931b5d584c": (
        "worker/src/lib/retentionExactRows.ts",
        "buildBoundedRetentionSelectPg(twoStage)",
    ),
    "multi_domain:read:72219b82333d7394": (
        "worker/src/lib/retentionExactRows.ts",
        "buildBoundedRetentionSelectPg(simple)",
    ),
    # 12. worker/src/lib/retentionSourceProtection.ts (7 SQL predicate fragments — CR r2 F3)
    "market:read:9b08d67dd62bf8a5": (
        "worker/src/lib/retentionSourceProtection.ts",
        "recentMarketRowsPg(stock_prices,stock_id)",
    ),
    "market:read:a7a2d6ca27b88f69": (
        "worker/src/lib/retentionSourceProtection.ts",
        "fundamentalAnchorEligibilityPg(2026-06-01)",
    ),
    "market:read:5dbaf2bf985d14ab": (
        "worker/src/lib/retentionSourceProtection.ts",
        "fundamentalAnchorScanEligibilityPg(2026-06-01)",
    ),
    "execution:read:35218768c2c3f068": (
        "worker/src/lib/retentionSourceProtection.ts",
        "EXECUTION_EVENT_ELIGIBILITY_PG",
    ),
    "execution:read:7128f8f8c15ec827": (
        "worker/src/lib/retentionSourceProtection.ts",
        "EXECUTION_LEG_ELIGIBILITY_PG",
    ),
    "execution:read:26a83023dc10f081": (
        "worker/src/lib/retentionSourceProtection.ts",
        "EXECUTION_INTENT_ELIGIBILITY_PG",
    ),
    "execution:read:13a399151c99ff8a": (
        "worker/src/lib/retentionSourceProtection.ts",
        "EXECUTION_LEG_ELIGIBILITY_PG",
    ),
    # 13. worker/src/lib/retentionMarketScan.ts (4 SQL predicate fragments — CR r2 F3)
    "market:read:4ece388c6346a045": (
        "worker/src/lib/retentionMarketScan.ts",
        "recentMarketRowsScanPg(stock_prices,stock_id)",
    ),
    "market:read:2fae1ad32cdaebaf": (
        "worker/src/lib/retentionMarketScan.ts",
        "recentMarketRowsArchiveDateBoundPg(stock_prices,stock_id)",
    ),
    "market:read:935be8e9ca3d7986": (
        "worker/src/lib/retentionMarketScan.ts",
        "recentMarketRowsArchiveScanPg(stock_prices,stock_id)",
    ),
    "market:read:fd3a6295b8a40cc5": (
        "worker/src/lib/retentionMarketScan.ts",
        "recentMarketRowsArchiveDateBoundPg(retentionMarketDates)",
    ),
    # 13b. worker/src/lib/retentionArchiveOnly.ts:351 (1 SQL predicate fragment — CR r2 F3)
    PENDING_BUY_ITEMS_FRAGMENT_KEY: (
        PENDING_BUY_ITEMS_FRAGMENT_FILE,
        "pendingBuyItemsEligibilityPg(2026-06-01)",
    ),
    # 14. worker/src/routes/paper.ts (40)
    "market:read:4aafa5dbeefafc7c": ("worker/src/routes/paper.ts", "buildPaperPendingBuyChipDataPgSql(2)"),
    "system_meta:read:41c89cace24e60a4": (
        "worker/src/routes/paper.ts",
        "PAPER_PENDING_BUY_BROKER_RANK_TABLE_EXISTS_PG_SQL",
    ),
    "market:read:0a7e59528fb16306": ("worker/src/routes/paper.ts", "buildPaperPendingBuyBrokerRankPgSql(2)"),
    "market:read:f7968e690e6e1ea4": ("worker/src/routes/paper.ts", "buildPaperPendingBuyBrokerFlowPgSql(2)"),
    "core:read:97673575076821fb": ("worker/src/routes/paper.ts", "buildPaperPendingBuyRecommendationsPgSql(2)"),
    "learning:read:7d0e8bfb7c2676d7": ("worker/src/routes/paper.ts", "buildPaperPendingBuyEnsembleForecastPgSql(2)"),
    "learning:read:f7af4f3c2aa40550": (
        "worker/src/routes/paper.ts",
        "buildPaperPendingBuyPerModelPredictionsPgSql(2)",
    ),
    "core:read:d573e372eebefa2d": ("worker/src/routes/paper.ts", "PAPER_RESOLVE_SOURCE_RECO_DATE_PG_SQL"),
    "paper:read:62c1e9dc0a348237": ("worker/src/routes/paper.ts", "PAPER_GET_ACCOUNT_PG_SQL"),
    "paper:read:6d3a8c08e7fc9d90": ("worker/src/routes/paper.ts", "PAPER_GET_ACCOUNT_CASH_INITIAL_PG_SQL"),
    "paper:read:56d811f3c5a0e567": ("worker/src/routes/paper.ts", "PAPER_GET_OPEN_POSITIONS_PG_SQL"),
    "paper:read:33eccb19a372ced4": ("worker/src/routes/paper.ts", "buildPaperPositionsBuyOrdersPgSql(2,80)"),
    "paper:read:b385f4f9988b01ba": ("worker/src/routes/paper.ts", "PAPER_GET_ACCOUNT_CASH_INITIAL_PG_SQL"),
    "paper:read:287ad63bebfdf8db": ("worker/src/routes/paper.ts", "PAPER_GET_PNL_SNAPSHOTS_PG_SQL"),
    "paper:read:c19136a469b5057c": ("worker/src/routes/paper.ts", "PAPER_GET_ROTATION_AUDIT_PG_SQL"),
    "paper:read:d67770917207bf15": ("worker/src/routes/paper.ts", "PAPER_GET_ORDERS_COUNT_PG_SQL"),
    "paper:read:a7e254ab5e7fcb88": ("worker/src/routes/paper.ts", "PAPER_GET_ORDERS_PAGE_PG_SQL"),
    "paper:read:b61851ba9aec3395": ("worker/src/routes/paper.ts", "PAPER_GET_REALIZED_SELLS_PG_SQL"),
    "paper:read:01acabbee0c5dd57": ("worker/src/routes/paper.ts", "PAPER_GET_JOURNAL_ORDERS_PG_SQL"),
    "paper:read:93635e2b2e8619f5": ("worker/src/routes/paper.ts", "PAPER_GET_EXECUTION_EVENTS_PG_SQL"),
    "paper:read:a467e7e40d8e8348": ("worker/src/routes/paper.ts", "PAPER_GET_HELD_SYMBOLS_PG_SQL"),
    "paper:read:34803797d6d26c54": ("worker/src/routes/paper.ts", "PAPER_GET_PORTFOLIO_RISK_POSITIONS_PG_SQL"),
    "paper:read:93154b7bb53a5eb4": ("worker/src/routes/paper.ts", "PAPER_GET_ACCOUNT_CASH_PG_SQL"),
    "paper:read:c397103e8845dfe4": ("worker/src/routes/paper.ts", "PAPER_GET_TODAY_BUY_TOTAL_PG_SQL"),
    "paper:read:c37290524df488e9": ("worker/src/routes/paper.ts", "PAPER_GET_POSITION_SHARES_COST_PG_SQL"),
    "paper:write:99a532256f5b0ec6": ("worker/src/routes/paper.ts", "PAPER_INSERT_BUY_ORDER_PG_SQL"),
    "paper:write:0fdc896fb33b4389": ("worker/src/routes/paper.ts", "PAPER_UPSERT_BUY_POSITION_PG_SQL"),
    "paper:read:9586785820616ecd": ("worker/src/routes/paper.ts", "PAPER_GET_LAST_BUY_ORDER_ID_PG_SQL"),
    "paper:write:5d0203546af33254": ("worker/src/routes/paper.ts", "PAPER_INSERT_BUY_SETTLEMENT_PG_SQL"),
    "paper:read:a88c74a119e3cab4": ("worker/src/routes/paper.ts", "PAPER_GET_POSITION_BY_SYMBOL_PG_SQL"),
    "paper:write:f23e2bebcf0f6087": ("worker/src/routes/paper.ts", "PAPER_INSERT_SELL_ORDER_PG_SQL"),
    "paper:write:bd9a3b6f8055efdd": ("worker/src/routes/paper.ts", "PAPER_UPDATE_SELL_POSITION_PG_SQL"),
    "paper:write:fe65b7defe29d325": ("worker/src/routes/paper.ts", "PAPER_DELETE_SELL_POSITION_PG_SQL"),
    "paper:read:7e3c6be5cd2cee17": ("worker/src/routes/paper.ts", "PAPER_GET_LAST_SELL_ORDER_ID_PG_SQL"),
    "paper:write:97ebbbc7f9d5c15c": ("worker/src/routes/paper.ts", "PAPER_INSERT_SELL_SETTLEMENT_PG_SQL"),
    "paper:read:0dcb5fac0599e0f8": ("worker/src/routes/paper.ts", "PAPER_GET_SNAPSHOT_BY_DATE_PG_SQL"),
    "paper:write:487700935965d598": ("worker/src/routes/paper.ts", "PAPER_RESET_ACCOUNT_PG_SQL"),
    "paper:write:8e4e736adfcb6701": ("worker/src/routes/paper.ts", "PAPER_RESET_DELETE_POSITIONS_PG_SQL"),
    "paper:write:64283345b45d9d99": ("worker/src/routes/paper.ts", "PAPER_RESET_DELETE_ORDERS_PG_SQL"),
    "paper:write:d9e5b47583b37986": ("worker/src/routes/paper.ts", "PAPER_RESET_DELETE_SNAPSHOTS_PG_SQL"),
}

FRAGMENT_INVENTORY_KEYS: frozenset[str] = frozenset(
    {
        "market:read:9b08d67dd62bf8a5",
        "market:read:a7a2d6ca27b88f69",
        "market:read:5dbaf2bf985d14ab",
        "execution:read:35218768c2c3f068",
        "execution:read:7128f8f8c15ec827",
        "execution:read:26a83023dc10f081",
        "execution:read:13a399151c99ff8a",
        "market:read:4ece388c6346a045",
        "market:read:2fae1ad32cdaebaf",
        "market:read:935be8e9ca3d7986",
        "market:read:fd3a6295b8a40cc5",
        PENDING_BUY_ITEMS_FRAGMENT_KEY,
    }
)


def _find_tsx_bin(repo_root: Path | None = None) -> Path:
    """Resolve `tsx` from THIS repo's `worker/node_modules` (CR r2 F5: zero hardcoded Mac paths,
    and never relies on a temp mutation directory having its own `node_modules`).
    """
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
    raise RuntimeError(f"tsx_binary_not_found: checked {[str(c) for c in candidates]}")


def _run_ts_runtime_extractor(repo_root: Path, arity: int = 2) -> dict[str, Any]:
    tsx_bin = _find_tsx_bin(repo_root)
    extractor = SCRIPT_DIR / "extract_p4_b2_ts_runtime.ts"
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
    """Return `stmt_key -> (file, domain, direction, raw_d1_sql)` for all statements owned by `957-b2`."""
    tables_by_dom, doms_by_table = inv.load_all_domain_tables(repo_root)
    inv_doc = json.loads((repo_root / "scripts" / "cloudsql" / "all_sql_inventory.json").read_text(encoding="utf-8-sig"))
    b2_set = set(BATCH2_FILES)
    target_keys = {
        e["statement_key"]
        for e in inv_doc["statements"]
        if (
            (e["file"] in b2_set and e["pg_native_status"] == "pending")
            or e["file"] == "worker/src/lib/retentionSourceProtection.ts"
            or e["statement_key"] == PENDING_BUY_ITEMS_FRAGMENT_KEY
        )
    }
    scan_files = (*BATCH2_FILES, PENDING_BUY_ITEMS_FRAGMENT_FILE)
    found: dict[str, tuple[str, str, str, str]] = {}
    for rel in scan_files:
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
        raise RuntimeError(f"p4_b2_d1_extract_missing_keys: {missing}")
    return found


def _instantiate_dynamic_d1(stmt_key: str, raw_d1: str, repo_root: Path, arity: int = 2) -> str:
    """Instantiate dynamic placeholders on live-extracted production D1 templates (zero hand-copied SQL)."""
    q_list = ",".join("?" for _ in range(arity))
    pair_list = ",".join("(?, ?)" for _ in range(arity))

    if stmt_key == "learning:read:56505a14dddb63c9":
        return raw_d1.replace("{where_sql}", "m.snapshot_kind = 'allocation_context' AND m.signal_date >= ? AND m.signal_date <= ?")
    if stmt_key == "paper:read:b192034c2cee9b5a":
        return raw_d1.replace("{placeholders}", q_list)
    if stmt_key == "core:read:19b39321a1d94890":
        return raw_d1.replace("{placeholders}", q_list)
    if stmt_key == "market:read:cb7820b86b6f3b7b":
        return raw_d1.replace("{id_placeholders}", q_list)
    if stmt_key == PENDING_BUY_ITEMS_FRAGMENT_KEY:
        return raw_d1.replace("${cutoffDate}", "2026-06-01")

    if stmt_key == "paper:read:bfaf049b92f59d24":
        pv_src = (repo_root / "worker/src/lib/postVerifyOwnerEvidence.ts").read_text(encoding="utf-8-sig")
        m = re.search(r"const\s+auditColumns\s*=\s*`([^`]+)`", pv_src)
        if not m:
            raise RuntimeError("auditColumns_not_found_in_postVerifyOwnerEvidence")
        return raw_d1.replace("${auditColumns}", m.group(1)).replace("${page.map(()=>'?')}", q_list)

    if "${placeholders}" in raw_d1:
        raw_d1 = raw_d1.replace("${placeholders}", q_list)
    if "${keyPlaceholders}" in raw_d1:
        raw_d1 = raw_d1.replace("${keyPlaceholders}", pair_list)
    if "${perModelPlaceholders}" in raw_d1:
        raw_d1 = raw_d1.replace("${perModelPlaceholders}", pair_list)
    if "${orderLimit}" in raw_d1:
        raw_d1 = raw_d1.replace("${orderLimit}", "80")
    return raw_d1


def _load_py_pg_namespace(repo_root: Path, rel_file: str) -> dict[str, Any]:
    """Load ONLY PG SQL constants & `build_pg_*` helpers directly from a live production `.py` AST."""
    src_path = repo_root / rel_file
    src = src_path.read_text(encoding="utf-8-sig")
    tree = ast.parse(src, filename=str(src_path))
    keep_nodes: list[ast.stmt] = []
    for node in tree.body:
        if isinstance(node, ast.Assign) and len(node.targets) == 1 and isinstance(node.targets[0], ast.Name):
            name = node.targets[0].id
            if name.startswith("PG_") or name.startswith("_PG_") or name == "IDENTIFIER":
                keep_nodes.append(node)
        elif isinstance(node, ast.FunctionDef) and (
            node.name.startswith("build_pg_") or node.name in ("_ident", "_validate_pg_domain")
        ):
            keep_nodes.append(node)
    mod_ast = ast.Module(body=keep_nodes, type_ignores=[])
    ast.fix_missing_locations(mod_ast)
    ns: dict[str, Any] = {"re": re}
    exec(compile(mod_ast, str(src_path), "exec"), ns)
    return ns


def _load_py_pg_sql(repo_root: Path, rel_file: str, pg_symbol: str, arity: int = 2) -> str:
    ns = _load_py_pg_namespace(repo_root, rel_file)
    if pg_symbol == "build_pg_load_learning_allocation_manifests_sql(min_max)":
        return ns["build_pg_load_learning_allocation_manifests_sql"](has_min_date=True, has_max_date=True)
    if pg_symbol == "build_pg_fetch_paper_manifests_by_ids_sql(arity)":
        return ns["build_pg_fetch_paper_manifests_by_ids_sql"](arity)
    if pg_symbol == "build_pg_portfolio_ml_stock_identities_sql(arity)":
        return ns["build_pg_portfolio_ml_stock_identities_sql"](arity)
    if pg_symbol == "build_pg_portfolio_ml_latest_prices_sql(arity)":
        return ns["build_pg_portfolio_ml_latest_prices_sql"](arity)
    val = ns.get(pg_symbol)
    if not isinstance(val, str):
        raise RuntimeError(f"Expected string PG SQL constant {rel_file}::{pg_symbol}, got {type(val).__name__}")
    return val


def load_b2_dual_sql(repo_root: Path = REPO_ROOT, *, arity: int = 2) -> dict[str, PaperB2DualSql]:
    """Load all 99 inventory statements (103 concrete catalog entries with multi-table & archiveScan expansions)."""
    repo_root = Path(repo_root).resolve()
    raw_d1_map = _extract_file_d1_by_key(repo_root)
    ts_data = _run_ts_runtime_extractor(repo_root, arity=arity)
    ts_consts: dict[str, dict[str, str]] = ts_data["pgConsts"]
    ts_builders: dict[str, dict[str, str]] = ts_data["pgBuilders"]
    ts_runtime_d1: dict[str, str] = ts_data["runtimeD1ByKey"]

    expected_inv_keys = set(STATEMENT_KEY_TO_PG_SYMBOL.keys()) | {POST_VERIFY_PAPER_ROWS_KEY}
    actual_inv_keys = set(raw_d1_map.keys())
    if expected_inv_keys != actual_inv_keys:
        raise RuntimeError(
            f"b2_inventory_key_mismatch: missing={sorted(actual_inv_keys - expected_inv_keys)} "
            f"extra={sorted(expected_inv_keys - actual_inv_keys)}"
        )

    catalog: dict[str, PaperB2DualSql] = {}

    for inv_key, (rel_file, pg_symbol) in sorted(STATEMENT_KEY_TO_PG_SYMBOL.items()):
        _file, dom, direction, raw_d1 = raw_d1_map[inv_key]
        if _file != rel_file:
            raise RuntimeError(f"file_mismatch for {inv_key}: expected {rel_file}, got {_file}")
        if inv_key in ts_runtime_d1:
            d1_sql = ts_runtime_d1[inv_key]
        else:
            d1_sql = _instantiate_dynamic_d1(inv_key, raw_d1, repo_root, arity=arity)

        if rel_file.endswith(".py"):
            pg_sql = _load_py_pg_sql(repo_root, rel_file, pg_symbol, arity=arity)
        else:
            if pg_symbol in ts_consts.get(rel_file, {}):
                pg_sql = ts_consts[rel_file][pg_symbol]
            elif pg_symbol in ts_builders.get(rel_file, {}):
                pg_sql = ts_builders[rel_file][pg_symbol]
            else:
                raise RuntimeError(f"ts_pg_symbol_not_found: {rel_file}::{pg_symbol}")

        eff_dom = RETENTION_TEST_DOMAIN if dom == "multi_domain" else dom
        catalog[inv_key] = PaperB2DualSql(
            statement_key=inv_key,
            inventory_key=inv_key,
            file=rel_file,
            domain=eff_dom,
            direction=direction,
            d1_sql=d1_sql,
            pg_sql=pg_sql,
            pg_symbol=pg_symbol,
            is_system_meta=(dom == "system_meta"),
            is_fragment=(inv_key in FRAGMENT_INVENTORY_KEYS),
        )

    # Expand postVerifyOwnerEvidence.ts paperRows across all 3 real tables
    pv_rel = "worker/src/lib/postVerifyOwnerEvidence.ts"
    for tbl in POST_VERIFY_PAPER_TABLES:
        exp_key = f"{POST_VERIFY_PAPER_ROWS_KEY}:{tbl}"
        pg_sym = f"buildPostVerifyPaperRowsPgSql({tbl},{arity})"
        catalog[exp_key] = PaperB2DualSql(
            statement_key=exp_key,
            inventory_key=POST_VERIFY_PAPER_ROWS_KEY,
            file=pv_rel,
            domain="paper",
            direction="read",
            d1_sql=ts_runtime_d1[exp_key],
            pg_sql=ts_builders[pv_rel][pg_sym],
            pg_symbol=pg_sym,
        )

    # Expand retentionExactRows.ts archiveScan NULL-propagating min(?, dateBoundSql) variants
    ret_rel = "worker/src/lib/retentionExactRows.ts"
    for base_key, pg_sym in (
        (RETENTION_BACKLOG_STD_KEY, "buildRetentionBacklogProbePg(archiveScan,false)"),
        (RETENTION_SELECT_STD_KEY, "buildBoundedRetentionSelectPg(archiveScan)"),
    ):
        exp_key = f"{base_key}:archive_scan"
        catalog[exp_key] = PaperB2DualSql(
            statement_key=exp_key,
            inventory_key=base_key,
            file=ret_rel,
            domain="paper",
            direction="read",
            d1_sql=ts_runtime_d1[exp_key],
            pg_sql=ts_builders[ret_rel][pg_sym],
            pg_symbol=pg_sym,
        )

    return catalog


def load_b2_lock_statements(repo_root: Path = REPO_ROOT) -> dict[str, str]:
    """Load the live PG concurrency lock SQL constants & row-lock SQL directly from production TS files."""
    repo_root = Path(repo_root).resolve()
    ts_data = _run_ts_runtime_extractor(repo_root, arity=2)
    ts_consts = ts_data["pgConsts"]
    row_locks = ts_data["retentionRowLocks"]
    return {
        "paper_route_lock_timeout": ts_consts["worker/src/routes/paper.ts"]["PAPER_ROUTE_LOCK_TIMEOUT_PG_SQL"],
        "paper_route_head_for_update": ts_consts["worker/src/routes/paper.ts"]["PAPER_ROUTE_HEAD_FOR_UPDATE_PG_SQL"],
        "retention_lock_timeout": ts_consts["worker/src/lib/retentionExactRows.ts"]["RETENTION_EXACT_DELETE_LOCK_TIMEOUT_PG_SQL"],
        "retention_advisory_lock": ts_consts["worker/src/lib/retentionExactRows.ts"]["RETENTION_EXACT_DELETE_ADVISORY_LOCK_PG_SQL"],
        "retention_row_lock_id": row_locks["paper_execution_events_id"],
        "retention_row_lock_legacy_rowid": row_locks["canonical_fundamental_features_legacy_rowid"],
    }


def load_b2_retention_runtime_bundle(repo_root: Path = REPO_ROOT) -> dict[str, Any]:
    """Load ALL 48 real production retention sources, ALL 9 protected retention tables' D1/PG pairs,
    and the fail-closed check results directly from live production TypeScript builders.
    """
    repo_root = Path(repo_root).resolve()
    ts_data = _run_ts_runtime_extractor(repo_root, arity=2)
    return {
        "all48RetentionSources": ts_data["all48RetentionSources"],
        "protected9Tables": ts_data["protected9Tables"],
        "failClosedErrors": ts_data["failClosedErrors"],
        "retentionRowLocks": ts_data["retentionRowLocks"],
    }


if __name__ == "__main__":
    cat = load_b2_dual_sql(REPO_ROOT)
    locks = load_b2_lock_statements(REPO_ROOT)
    bundle = load_b2_retention_runtime_bundle(REPO_ROOT)
    inv_keys = {s.inventory_key for s in cat.values()}
    writes = [s for s in cat.values() if s.direction == "write"]
    print(
        json.dumps(
            {
                "ok": True,
                "files": len(BATCH2_FILES),
                "inventory_keys": len(inv_keys),
                "catalog_entries": len(cat),
                "writes": len(writes),
                "lock_constants": sorted(locks.keys()),
                "all48_sources": len(bundle["all48RetentionSources"]),
                "protected9_tables": sorted(bundle["protected9Tables"].keys()),
                "fail_closed": bundle["failClosedErrors"],
            },
            indent=2,
        )
    )
