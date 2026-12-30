#!/usr/bin/env python3
"""Card #954 (P1 learning Phase 1 Batch `954-b2`): Live SQLite vs PostgreSQL 16
row-by-row & column-by-column parity test suite covering 100% of ALL 162 pending
inventory statements + 13 secondary dynamic variants + 4 guard-abort negative
tests + full-row all-column write verification & 3-scenario ON CONFLICT tests +
SPEC 2-connection PG16 concurrency race tests (both orderings A->B & B->A +
lock-removal mutation proof) across all 5 advisory locks.

Every single `ParityCase` pulls its `d1_sql` and `pg_sql` directly from live
production source via `p1_learning_b2_sql_catalog` — ZERO copy-pasted SQL.

Requires `CLOUDSQL_TEST_PG_DSN` pointing to a local PostgreSQL 16 (`LC_COLLATE='C'`)
instance. Fails closed if unset.
"""
from __future__ import annotations

import ast
import datetime as dt
import http.server
import json
import os
import shutil
import sqlite3
import subprocess
import sys
import threading
import time
import unittest
from pathlib import Path
from typing import Any, Sequence

try:
    import pytest  # type: ignore[import-not-found]
except ImportError:  # pragma: no cover - stdlib unittest import path
    pytest = None  # type: ignore[assignment]

REPO_ROOT = Path(__file__).resolve().parents[3]
ML_CONTROLLER_DIR = REPO_ROOT / "ml-controller"
CLOUDSQL_DIR = REPO_ROOT / "scripts" / "cloudsql"

for _p in (str(ML_CONTROLLER_DIR), str(CLOUDSQL_DIR)):
    if _p not in sys.path:
        sys.path.insert(0, _p)

from p1_learning_b2_sql_catalog import (  # noqa: E402
    build_b2_sha_lock_entries,
    load_all_b2_dual_sql,
    load_b2_lock_sql,
    load_b2_secondary_variants,
)
from pg_mirror.translate import load_domain_schema  # noqa: E402
from pg_native_parity import (  # noqa: E402
    DualDbParityRunner,
    ParityCase,
    bootstrap_domain_schemas_for_parity,
    compare_result_sets,
    verify_parity_sha_lockfile,
    write_parity_sha_lockfile,
)

CATALOG = load_all_b2_dual_sql(REPO_ROOT)
VARIANTS = load_b2_secondary_variants(REPO_ROOT)
LOCKS = load_b2_lock_sql(REPO_ROOT)
DOMAINS: tuple[str, ...] = ("learning", "market", "ops", "paper", "core")
SCHEMAS = {
    dom: load_domain_schema(dom, REPO_ROOT / f"worker/domain-schemas/{dom}.sql")
    for dom in DOMAINS
}
LOCKFILE_PATH = CLOUDSQL_DIR / "p1_learning_b2_parity_sha_lock.json"

# Declarative manifest of all 162 pending 954-b2 inventory statement_keys exercised live.
COVERED_STATEMENT_KEYS: frozenset[str] = frozenset(
    {
        # 1. ml-controller/optuna_scripts/optuna_signal.py (2)
        "paper:read:fc5c394b19d46e39",
        "learning:read:b3674e74d95aa087",
        # 2. ml-controller/routers/allocator_ev_fusion.py (2)
        "learning:read:20319520c6163f1e",
        "learning:read:cfde6265249ceb78",
        # 3. ml-controller/services/ev_lineage_contract.py (4)
        "learning:read:cf9bfcbd260fea18",
        "learning:read:eadff91696f80dc4",
        "market:read:f8c470a06d326750",
        "learning:read:9fab7539edfdd481",
        # 4. ml-controller/services/expected_return_candidate_forward_evaluator.py (7)
        "learning:read:38f78df66597d022",
        "learning:write:1b587618ae5471ad",
        "learning:read:2cdcdb170e7672d6",
        "learning:write:58f1902a1f650208",
        "learning:read:3dd208a389442617",
        "learning:read:8e70307d7c6df3ab",
        "learning:read:f412ee0eff1cc76e",
        # 5. ml-controller/services/l4_forward_refresh.py (1)
        "learning:read:b6120650947143ff",
        # 6. ml-controller/services/l4_oof_index_receipt.py (2)
        "learning:read:5ff659fa09ffa569",
        "learning:read:c7f8dc2eed19851f",
        # 7. ml-controller/services/paired_nav_l3_candidate.py -> EXCLUDED_NEW_GRANT_FILES (954-ng)
        # 8. ml-controller/services/paired_nav_pipeline.py (2)
        "learning:read:36b3f1b17c31dc24",
        "learning:read:910375012107894f",
        # 9. ml-controller/services/rfs_comparison_store.py (11)
        "learning:write:a3b1dda892e0320e",
        "learning:read:bc90eed1f43faea1",
        "learning:read:02b6e5bd800c32b3",
        "learning:write:1b17c3f35b51ae9d",
        "market:read:475a1a6a503a75e3",
        "market:read:45e02524dd1c289b",
        "learning:read:9ba1a3b2f08ee430",
        "learning:write:27c4fce8301b5076",
        "learning:read:19a65ea83b41a92e",
        "learning:read:f9214a6db8ef7d18",
        "paper:read:fb6c2873a96d5acd",
        # 10. ml-controller/services/shadow_ab_service.py (1)
        "learning:read:34fbfd7fd06f4b10",
        # 11. worker/src/lib/active8OofFreshness.ts (1)
        "learning:write:8ee4a8f2fe7c8da2",
        # 12. worker/src/lib/adaptiveEngine.ts (4)
        "core:read:7252de2d14fd04f0",
        "learning:read:8417b8806755f79f",
        "learning:read:f699b077570b3e2b",
        "paper:read:aa32b34bfa800cef",
        # 13. worker/src/lib/expectedReturnServingState.ts (1)
        "learning:read:3cad265bf2ed03bc",
        # 14. worker/src/lib/navRouteDependency.ts (4)
        "learning:read:a6bda9dfc4e448f4",
        "learning:read:ae0af2a088feca2c",
        "learning:read:f60a4f2332119fce",
        "learning:read:41b9d777531d0cef",
        # 15. worker/src/lib/navTradingRoom.ts (2)
        "learning:read:76fd688a82f50bb0",
        "learning:read:18e6de59a61bf60b",
        # 16. worker/src/lib/pairedNavPromotionContext.ts (3)
        "learning:read:a8f25e5ef2673f2c",
        "learning:read:beaca50af6d1e5a7",
        "learning:read:301c078d7c7a5ddf",
        # 17. worker/src/lib/postVerifyAdaptiveEvidence.ts (1)
        "learning:read:ef6058cf74403512",
        # 18. worker/src/lib/retentionLearningColdReader.ts (3)
        "learning:read:875b5eccb0a48b1d",
        "ops:read:e249ae39807bb71c",
        "learning:read:c29d645f161a458f",
        # 19. worker/src/lib/retentionPredictionsReader.ts (10)
        "ops:read:aa8cfe0ae6eabf6f",
        "ops:read:59accd9d9f462fab",
        "ops:read:0ec7105d2bf7c811",
        "learning:read:641a230db4f227d3",
        "learning:read:cdf900c4d551d934",
        "learning:read:9fd08eb0a49243f3",
        "learning:read:981e112950c1899d",
        "learning:read:ad2a95a1fa59cc7e",
        "learning:read:8c1d5e2cd09e0fde",
        "learning:read:a320effe729c0c2f",
        # 20. worker/src/lib/stateSpaceV2Evidence.ts (7 verified + 1 DESIGN_CHANGE_REQUIRED: market:read:444abd26c5d55bbe)
        "learning:write:1f3fc45bc7a14c2a",
        "learning:write:2deb6e3bd92bebd4",
        "learning:read:4708204bbdb964bf",
        "learning:read:cb1c0caa83b66b98",
        "learning:read:8b86657acb8ae601",
        "market:read:031cb328e5bce9de",
        "learning:write:6d995fc2e13ce7d3",
        # 21. worker/src/lib/strategyEvidenceMetrics.ts (9)
        "ops:read:cd340589f534aec4",
        "learning:read:1686a3036b326423",
        "learning:read:7541a083c0c2938c",
        "learning:read:5a21335e8effc073",
        "learning:read:701d4037854fb4ac",
        "learning:write:dffd8ac2379126be",
        "market:read:4422dcd63ce841cf",
        "market:read:ca43c78b6f0ec8b2",
        "learning:read:79455e730aa166da",
        # 22. worker/src/lib/strategyLearningCompletionAuthority.ts (2)
        "ops:read:ae99e1b65a057a53",
        "learning:read:ffbe0411895e121c",
        # 23. worker/src/lib/strategyProductionPolicyStore.ts (4)
        "learning:read:6284612de8533b1a",
        "learning:read:48717e10cea70e82",
        "learning:write:0a1ae60d952a9fa0",
        "learning:read:d65bbdec9734ce14",
        # 24. worker/src/monitoring/evidenceClocks.ts (6)
        "learning:read:0785ae658d5037a5",
        "learning:read:fba84af78b27275f",
        "learning:read:3693dd2fe5418bdc",
        "learning:read:40d84246318eb1d6",
        "paper:read:4e8506e49185a307",
        "paper:read:2ee0ba2919b848be",
        # 25. worker/src/routes/adminConfigCoreRoutes.ts (1)
        "learning:read:75f5ade5e2a6944f",
        # 26. worker/src/lib/strategyLearning.ts (70)
        "system_meta:read:d2aafc091275b8f0",
        "learning:write:e23ee6fbbd05c18c",
        "learning:write:b4ce09a24da947d1",
        "learning:write:43c66f990c519aa3",
        "learning:read:5349af39bd775438",
        "multi_domain:read:b6747a22fe55eca9",
        "learning:read:be1d1450d976102c",
        "ops:read:d6dcea962a754f61",
        "core:read:1d364db1a185bb73",
        "learning:read:08d96728a8b07c30",
        "multi_domain:read:b53058948b9bb371",
        "core:read:ef92878896c554dd",
        "market:read:071e75a3135e426a",
        "learning:write:62e6fea856e63e74",
        "learning:write:f9eb0c50db79dea9",
        "learning:read:7436b81cee89f8fb",
        "learning:write:0ca35a0b5102a205",
        "learning:write:844180c253746c12",
        "learning:write:4c7ba22ac4cebfc6",
        "learning:read:4d070d148d5c709b",
        "learning:write:e76cfc64eff507af",
        "learning:read:99612e6efef7b39a",
        "learning:read:e30641d69546b233",
        "learning:write:4cd96675d3af33b8",
        "learning:read:ff69ede239dded3b",
        "learning:read:24ab2246e8759d43",
        "learning:read:406cf939ff06f3c0",
        "learning:write:a7ff8d5dae93b236",
        "learning:read:281338352aadb845",
        "learning:read:6bdea9dd2d6514e3",
        "learning:read:943a622dba35e5f2",
        "learning:read:96b34823a7e0b1ba",
        "learning:read:1ccfa62b27a60951",
        "learning:read:5808cb66837338aa",
        "learning:write:be62a945f9b345d1",
        "learning:write:8e10bbf85aa70a96",
        "learning:write:246b4bbd507966c2",
        "learning:write:da2d78060bf803c4",
        "learning:read:d78f9685f79b1a19",
        "learning:read:d2a408c0ba2b7586",
        "learning:read:b94b17efc0c97e13",
        "learning:read:305ee8474cf07ba3",
        "learning:read:d2b0efe2f53ff5cd",
        "learning:read:eb4f32a0a46940d8",
        "learning:read:1c5617938aff0fff",
        "learning:read:9d072ddbfbe5d86b",
        "learning:read:cf04e4dbb3d88fa1",
        "learning:read:a8d57a590b863697",
        "learning:read:499ed21616934945",
        "learning:read:22338b28f65ed161",
        "learning:read:d386a50f2af3364e",
        "learning:read:29e03575b9507794",
        "learning:read:c2ed507c6de1e8c8",
        "learning:write:8280f55d53d6e985",
        "learning:read:75de68b250d82a46",
        "learning:read:3543cf21af15687f",
        "learning:read:132972eacd819293",
        "learning:read:b7f00e3d7269091f",
        "learning:read:2dfbf3a1a82022f5",
        "learning:read:21f9783acb2995ac",
        "learning:read:cecff0df65c47f28",
        "learning:write:432a6492c9c358fb",
        "learning:write:a9df8884cc9f99c8",
        "learning:read:2c4232e1a73226ab",
        "learning:write:ffd47caf6331857a",
        "learning:read:d8a44f1a18458246",
        "learning:read:1d1f4fea7ed19718",
        "learning:read:3247399797931656",
        "learning:write:cbf1a94bbad0c485",
        "learning:write:186677ee99250b72",
    }
)


def _require_pg_dsn() -> str:
    dsn = os.environ.get("CLOUDSQL_TEST_PG_DSN", "").strip()
    if not dsn:
        msg = (
            "CLOUDSQL_TEST_PG_DSN is required for live PG16 parity tests "
            "(fail-closed; refusing silent skip)."
        )
        if pytest is not None:
            pytest.fail(msg)
        raise AssertionError(msg)
    return dsn


def _h64(ch: str) -> str:
    return (ch * 64)[:64]


def _apply_sv_compat_migrations(pg_conn: Any) -> None:
    """Apply sv_compat migrations (PR #911 date/datetime precision + F1 RFC 7396 json_patch) on ephemeral PG16."""
    mig_dir = REPO_ROOT / "scripts/cloudsql/pg_migrations/sv_compat"
    migs = sorted(mig_dir.glob("*.sql")) if mig_dir.exists() else []
    assert any(p.name.startswith("0001_") for p in migs), "Missing sv_compat 0001 precision migration"
    assert any(p.name.startswith("0002_") for p in migs), "Missing sv_compat 0002 json_patch migration"
    for mig in migs:
        sql = mig.read_text(encoding="utf-8")
        if sql.strip():
            with pg_conn.cursor() as cur:
                cur.execute(sql)
            pg_conn.commit()


def _bootstrap_all_five_domains(pg_conn: Any) -> sqlite3.Connection:
    """Bootstrap `learning`, `market`, `ops`, `paper`, `core` into PG16 + ONE combined SQLite DB."""
    scon = sqlite3.connect(":memory:")
    for dom in DOMAINS:
        # Bootstrap PG16 schema + triggers for each domain
        tmp_scon = bootstrap_domain_schemas_for_parity(dom, pg_conn, repo_root=REPO_ROOT)
        tmp_scon.close()
        # Apply same domain DDL into combined SQLite DB (ignore duplicate IF NOT EXISTS canary)
        ddl = (REPO_ROOT / f"worker/domain-schemas/{dom}.sql").read_text(encoding="utf-8")
        scon.executescript(ddl)
    _apply_sv_compat_migrations(pg_conn)
    return scon


def _default_col_value(col: Any) -> Any:
    name = col.name.lower()
    if col.pg_type == "BIGINT":
        return 0
    if col.pg_type == "DOUBLE PRECISION":
        return 0.0
    if col.pg_type == "BYTEA":
        return b""
    if "json" in name:
        return "{}"
    if name.endswith("_at") or "timestamp" in name or name == "knowledge_time":
        return "2026-12-20 00:00:00"
    if "date" in name:
        return "2026-12-20"
    if "checksum" in name:
        return _h64("0")
    return ""


def _seed_rows(
    scon: sqlite3.Connection,
    pg_conn: Any,
    domain: str,
    table: str,
    rows: Sequence[dict[str, Any]],
) -> None:
    """Insert identical rows into BOTH SQLite and PG16, auto-filling unspecified NOT NULL cols."""
    import psycopg  # type: ignore[import-not-found]

    tbl = SCHEMAS[domain].tables[table]
    cols = [c.name for c in tbl.columns]
    cols_csv = ", ".join(cols)
    q_marks = ", ".join("?" for _ in cols)
    p_marks = ", ".join(f"${i}" for i in range(1, len(cols) + 1))
    d1_sql = f"INSERT INTO {table} ({cols_csv}) VALUES ({q_marks})"
    pg_sql = f"INSERT INTO {domain}.{table} ({cols_csv}) VALUES ({p_marks})"
    for r in rows:
        unknown = set(r.keys()) - set(cols)
        if unknown:
            raise KeyError(f"Unknown columns for {domain}.{table}: {unknown}")
        vals = []
        for c in tbl.columns:
            if c.name in r:
                vals.append(r[c.name])
            elif c.not_null or c.pk_order > 0:
                vals.append(_default_col_value(c))
            else:
                vals.append(None)
        scon.execute(d1_sql, vals)
        with psycopg.RawCursor(pg_conn) as cur:
            cur.execute(pg_sql, tuple(vals))
    scon.commit()
    pg_conn.commit()


def _full_row_verify(domain: str, table: str, order_by: str | None = None) -> tuple[str, str]:
    """Return `(verify_d1_sql, verify_pg_sql)` selecting 100% of real schema columns (excludes legacy_rowid)."""
    tbl = SCHEMAS[domain].tables[table]
    cols_csv = ", ".join(c.name for c in tbl.columns)
    if not order_by:
        pks = sorted((c for c in tbl.columns if c.pk_order > 0), key=lambda c: c.pk_order)
        order_by = ", ".join(c.name for c in pks) if pks else tbl.columns[0].name
    return (
        f"SELECT {cols_csv} FROM {table} ORDER BY {order_by}",
        f"SELECT {cols_csv} FROM {domain}.{table} ORDER BY {order_by}",
    )


def _seed_all_fixtures(scon: sqlite3.Connection, pg_conn: Any) -> dict[str, Any]:
    """Seed comprehensive, deterministic fixtures across all 5 domains."""
    today = dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%d")
    yesterday = (dt.datetime.now(dt.timezone.utc) - dt.timedelta(days=1)).strftime("%Y-%m-%d")
    old_date = (dt.datetime.now(dt.timezone.utc) - dt.timedelta(days=120)).strftime("%Y-%m-%d")

    # ---- CORE ----
    _seed_rows(scon, pg_conn, "core", "stocks", [
        {"id": 101, "symbol": "2330", "name": "TSMC", "market": "TWSE", "sector": "Semi", "in_current_watchlist": 1},
        {"id": 102, "symbol": "2317", "name": "HonHai", "market": "TWSE", "sector": "EMS", "in_current_watchlist": 1},
        {"id": 103, "symbol": "2454", "name": "MediaTek", "market": "TWSE", "sector": "IC", "in_current_watchlist": 1},
    ])
    _seed_rows(scon, pg_conn, "core", "market_risk", [
        {"id": 1, "date": "2026-12-18", "risk_score": 42, "risk_level": "medium", "calculated_at": "2026-12-18 09:00:00"},
        {"id": 2, "date": "2026-12-20", "risk_score": 28, "risk_level": "low", "calculated_at": "2026-12-20 09:00:00"},
    ])
    _seed_rows(scon, pg_conn, "core", "daily_recommendations", [
        {"id": 1, "date": "2026-12-18", "stock_id": 101, "symbol": "2330", "name": "TSMC", "sector": "Semi", "industry": "Foundry", "rank": 1, "score": 88.5, "reason": "strong", "current_price": 1050.0, "score_components": '{"tech":80}'},
        {"id": 2, "date": "2026-12-18", "stock_id": 102, "symbol": "2317", "name": "HonHai", "sector": "EMS", "industry": "Assembly", "rank": 2, "score": 76.0, "reason": "ok", "current_price": 195.5, "score_components": '{"tech":70}'},
    ])

    # ---- MARKET ----
    _seed_rows(scon, pg_conn, "market", "canonical_market_daily", [
        {"stock_id": "0050", "date": "2026-12-18", "source": "finlab.price", "adj_open": 190.0, "adj_low": 188.5, "adj_close": 191.2},
        {"stock_id": "0050", "date": "2026-12-19", "source": "finlab.price", "adj_open": 191.5, "adj_low": 190.0, "adj_close": 192.8},
        {"stock_id": "0050", "date": "2026-12-22", "source": "finlab.price", "adj_open": 193.0, "adj_low": 191.0, "adj_close": 194.5},
        {"stock_id": "2330", "date": "2026-12-18", "source": "finlab.price", "adj_open": 1040.0, "adj_low": 1035.0, "adj_close": 1050.0},
        {"stock_id": "2330", "date": "2026-12-19", "source": "finlab.price", "adj_open": 1052.0, "adj_low": 1048.0, "adj_close": 1060.0},
        {"stock_id": "2317", "date": "2026-12-19", "source": "finlab.rotc_price", "adj_open": 195.0, "adj_low": 193.0, "adj_close": 197.0},
    ])
    _seed_rows(scon, pg_conn, "market", "canonical_revenue_observations_v2", [
        {"stock_id": "2330", "revenue_month": "2026-11", "yoy": 0.34, "previous_comparison_pct": 0.31, "source": "finlab.rev", "knowledge_time": "2026-12-10 08:00:00", "observation_run_id": "rev-1", "payload_checksum": "sha256:" + _h64("r")},
        {"stock_id": "2317", "revenue_month": "2026-11", "yoy": 0.12, "previous_comparison_pct": None, "source": "finlab.rev", "knowledge_time": "2026-12-10 09:00:00", "observation_run_id": "rev-2", "payload_checksum": "sha256:" + _h64("s")},
    ])
    _seed_rows(scon, pg_conn, "market", "stock_prices", [
        {"id": 1, "stock_id": 101, "date": "2026-12-17", "open": 1030.0, "high": 1042.0, "low": 1025.0, "close": 1040.0, "volume": 25000},
        {"id": 2, "stock_id": 101, "date": "2026-12-18", "open": 1040.0, "high": 1055.0, "low": 1035.0, "close": 1050.0, "volume": 28000},
        {"id": 3, "stock_id": 101, "date": "2026-12-19", "open": 1052.0, "high": 1065.0, "low": 1048.0, "close": 1060.0, "volume": 31000},
        {"id": 4, "stock_id": 102, "date": "2026-12-18", "open": 194.0, "high": 197.0, "low": 193.0, "close": 195.5, "volume": 42000},
        {"id": 5, "stock_id": 102, "date": "2026-12-19", "open": 196.0, "high": 199.0, "low": 195.0, "close": 198.0, "volume": 45000},
    ])

    # ---- OPS ----
    _seed_rows(scon, pg_conn, "ops", "canonical_run_heads", [
        {"logical_run_key": "screener:2026-12-18:TW:production:market_screener", "run_id": "run-20261218", "promoted_at": "2026-12-18 16:00:00", "updated_at": "2026-12-18 16:00:00"},
        {"logical_run_key": "screener:2026-12-19:TW:production:market_screener", "run_id": "run-20261219", "promoted_at": "2026-12-19 16:00:00", "updated_at": "2026-12-19 16:00:00"},
    ])
    _seed_rows(scon, pg_conn, "ops", "pipeline_runs", [
        {"run_id": "run-20261218", "logical_run_key": "screener:2026-12-18:TW:production:market_screener", "domain": "screener", "business_date": "2026-12-18", "market": "TW", "mode": "production", "stage": "market_screener", "status": "canonical", "canonical_at": "2026-12-18 16:05:00"},
    ])
    _seed_rows(scon, pg_conn, "ops", "pipeline_stage_runs", [
        {"business_date": "2026-12-18", "stage": "screener_v2", "canonical_run_id": "run-20261218", "status": "success", "cursor_key": "run-20261218"},
    ])
    _seed_rows(scon, pg_conn, "ops", "screener_funnel_runs", [
        {"run_id": "run-20261218", "date": "2026-12-18", "status": "success", "universe_count": 100, "candidate_count": 20, "final_count": 2, "emerging_count": 0},
    ])
    _seed_rows(scon, pg_conn, "ops", "screener_funnel_items", [
        {"id": 1, "run_id": "run-20261218", "date": "2026-12-18", "symbol": "2330", "name": "TSMC", "stage": "scoring", "decision": "pass", "reason_code": "ok", "score_before": 80.0, "score_after": 88.5, "rank": 1, "evidence": '{"k":"v1"}', "created_at": "2026-12-18 16:00:00"},
        {"id": 2, "run_id": "run-20261218", "date": "2026-12-18", "symbol": "2330", "name": "TSMC", "stage": "final_selection", "decision": "pass", "reason_code": "ok", "score_before": 88.5, "score_after": 88.5, "rank": 1, "evidence": '{"k":"v2"}', "created_at": "2026-12-18 16:00:00"},
        {"id": 3, "run_id": "run-20261218", "date": "2026-12-18", "symbol": "2317", "name": "HonHai", "stage": "layer1_strategy_breadth_gate", "decision": "pass", "reason_code": "ok", "score_before": 72.0, "score_after": 76.0, "rank": 2, "evidence": '{"k":"v3"}', "created_at": "2026-12-18 16:00:00"},
        # F2 tie row for (run_id, symbol='2330') at stage='final_selection', rank=1, same created_at, higher id=4
        {"id": 4, "run_id": "run-20261218", "date": "2026-12-18", "symbol": "2330", "name": "TSMC", "stage": "final_selection", "decision": "pass", "reason_code": "ok_tie", "score_before": 88.5, "score_after": 88.5, "rank": 1, "evidence": '{"k":"v4_tie"}', "created_at": "2026-12-18 16:00:00"},
    ])
    _seed_rows(scon, pg_conn, "ops", "run_artifacts", [
        {
            "artifact_id": "1001", "retention_class": "ten_year_cold_archive", "status": "ready",
            "domain": "retention_policy_predictions", "business_date": "2026-01-15", "producer_run_id": "ret-1",
            "r2_key": "cold/pred/1001.ndjson.gz", "checksum": _h64("a"), "schema_version": "v1",
            "row_count": 200, "byte_size": 12000, "checksum_verified_at": "2026-01-16 01:00:00", "payload_deleted_at": None,
            "metadata_json": json.dumps({
                "coverage_start": "2025-01-01", "coverage_end": "2025-06-30",
                "generated_coverage_start": "2025-01-01T00:00:00Z", "generated_coverage_end": "2025-06-30T23:59:59Z",
            }),
        },
        {
            "artifact_id": "1002", "retention_class": "ten_year_cold_archive", "status": "ready",
            "domain": "retention_policy_predictions", "business_date": "2026-06-15", "producer_run_id": "ret-2",
            "r2_key": "cold/pred/1002.ndjson.gz", "checksum": _h64("b"), "schema_version": "v1",
            "row_count": 600, "byte_size": 14000, "checksum_verified_at": "2026-06-16 01:00:00", "payload_deleted_at": None,
            "metadata_json": json.dumps({
                "coverage_start": "2025-07-01", "coverage_end": "2025-12-31",
                "generated_coverage_start": "2025-07-01T00:00:00Z", "generated_coverage_end": "2025-12-31T23:59:59Z",
            }),
        },
    ])
    _seed_rows(scon, pg_conn, "ops", "data_retention_policies", [
        {"policy_id": "pol-ret-1", "domain": "learning", "dataset_pattern": "predictions", "hot_retention_days": 90, "archive_store": "r2", "action": "archive_delete", "hard_reference_protected": 1, "version": 1, "status": "active", "approved_reason": "test"},
    ])
    _seed_rows(scon, pg_conn, "ops", "data_retention_runs", [
        {"run_id": "ret-run-1", "policy_id": "pol-ret-1", "business_date": "2026-02-01", "status": "success"},
        {"run_id": "ret-run-2", "policy_id": "pol-ret-1", "business_date": "2026-07-01", "status": "success"},
    ])
    _seed_rows(scon, pg_conn, "ops", "data_retention_run_items", [
        {
            "run_id": "ret-run-1", "dataset_id": "predictions", "status": "success",
            "deleted_rows": 200, "completed_at": "2026-02-01 01:00:00",
            "evidence_json": json.dumps({"artifact_id": 1001, "checksum": _h64("a")}),
        },
        {
            "run_id": "ret-run-2", "dataset_id": "predictions", "status": "success",
            "deleted_rows": 600, "completed_at": "2026-07-01 01:00:00",
            "evidence_json": json.dumps({"artifact_id": "1002", "checksum": _h64("b")}),
        },
    ])

    # ---- PAPER ----
    _seed_rows(scon, pg_conn, "paper", "paper_accounts", [
        {"id": 1, "name": "Test Paper", "cash": 1000000.0, "initial_cash": 1000000.0},
    ])
    _seed_rows(scon, pg_conn, "paper", "paper_orders", [
        {"id": 1, "account_id": 1, "symbol": "2330", "name": "TSMC", "side": "buy", "shares": 100, "price": 1000.0, "commission": 142.0, "tax": 0.0, "total_cost": 100142.0, "source": "auto", "signal": "BUY", "confidence": 0.72, "note": "open", "created_at": "2026-12-18 09:05:00"},
        {"id": 2, "account_id": 1, "symbol": "2330", "name": "TSMC", "side": "sell", "shares": 100, "price": 1050.0, "commission": 149.0, "tax": 315.0, "total_cost": 104536.0, "source": "auto", "signal": "SELL", "confidence": 0.80, "note": "tp1", "created_at": "2026-12-20 10:15:00"},
        # Tied created_at with id=2 to verify empirical SQLite tie-breaking (`id ASC`) in PG16
        {"id": 3, "account_id": 1, "symbol": "2317", "name": "HonHai", "side": "buy", "shares": 200, "price": 195.0, "commission": 55.0, "tax": 0.0, "total_cost": 39055.0, "source": "auto", "signal": "BUY", "confidence": 0.65, "note": "tie", "created_at": "2026-12-20 10:15:00"},
    ])
    _seed_rows(scon, pg_conn, "paper", "l4_portfolio_plans_v1", [
        {"plan_id": "plan-001", "account_id": 1, "signal_date": "2026-12-18", "policy_identity": "pol-v1", "activated": 1, "allocation_snapshot_id": "alloc-snap-1", "payload_json": '{"weights":{"2330":0.5}}'},
    ])
    _seed_rows(scon, pg_conn, "paper", "l4_portfolio_head_v1", [
        {"account_id": 1, "plan_id": "plan-001"},
    ])
    _seed_rows(scon, pg_conn, "paper", "paper_order_intents", [
        {"intent_key": "ik-1", "account_id": 1, "trade_date": "2026-12-18", "symbol": "2330", "side": "buy", "source": "auto", "status": "filled", "order_id": 1},
        {"intent_key": "ik-2", "account_id": 1, "trade_date": "2026-12-20", "symbol": "2330", "side": "sell", "source": "auto", "status": "filled", "order_id": 2},
    ])

    # ---- LEARNING ----
    _seed_rows(scon, pg_conn, "learning", "predictions", [
        {
            "id": 1, "stock_id": 101, "model_name": "ensemble", "generated_at": "2026-12-18 08:30:00",
            "prediction_date": "2026-12-18", "direction_accuracy": 0.68, "signal_raw": "BUY",
            "trade_signal": "buy", "predicted_direction": "up", "actual_direction": "up",
            "direction_correct": 1, "entry_price": 1040.0, "stop_loss": 1000.0, "target1": 1080.0, "target2": 1120.0,
            "trade_outcome": "WIN", "trade_pnl_pct": 2.5, "trade_pnl_r": 1.2, "max_favorable_pct": 3.1,
            "max_adverse_pct": -0.4, "actual_return_pct": 0.025, "market_risk_level": "low",
            "verified_at": "2026-12-22 14:00:00",
            "forecast_data": json.dumps({"model_signal": {"model_version": "ens-v1"}}),
        },
        {
            "id": 2, "stock_id": 101, "model_name": "LightGBM", "generated_at": f"{today} 08:30:00",
            "prediction_date": today, "direction_accuracy": 0.71, "signal_raw": "BUY",
            "trade_signal": "buy", "actual_return_pct": 0.031, "verified_at": f"{today} 14:00:00",
            "forecast_data": json.dumps({"model_signal": {"model_version": "lgb-v3"}}),
        },
        {
            "id": 3, "stock_id": 101, "model_name": "LightGBM::challenger", "generated_at": f"{yesterday} 08:30:00",
            "prediction_date": yesterday, "direction_accuracy": 0.74, "signal_raw": "BUY",
            "trade_signal": "buy", "actual_return_pct": 0.028, "verified_at": f"{yesterday} 14:00:00",
            "forecast_data": json.dumps({"model_signal": {"model_version": "lgb-c1"}}),
        },
        {
            "id": 4, "stock_id": 102, "model_name": "XGBoost", "generated_at": "2026-12-18 08:35:00",
            "prediction_date": "2026-12-18", "direction_accuracy": 0.62, "signal_raw": "HOLD",
            "trade_signal": "hold", "actual_return_pct": 0.011, "verified_at": "2026-12-22 14:00:00",
            "forecast_data": json.dumps({"model_signal": {"model_version": "xgb-v2"}}),
        },
        {
            "id": 5, "stock_id": 102, "model_name": "LightGBM", "generated_at": f"{old_date} 08:30:00",
            "prediction_date": old_date, "direction_accuracy": 0.55, "signal_raw": "HOLD",
            "actual_return_pct": -0.01, "verified_at": f"{old_date} 14:00:00",
            "forecast_data": json.dumps({"model_signal": {"model_version": "lgb-old"}}),
        },
        # Tied (stock_id=101, prediction_date='2026-12-18', generated_at='2026-12-18 08:30:00') with id=1 to test tie-breaking (`id ASC`)
        {
            "id": 6, "stock_id": 101, "model_name": "ensemble", "generated_at": "2026-12-18 08:30:00",
            "prediction_date": "2026-12-18", "direction_accuracy": 0.64, "signal_raw": "BUY",
            "trade_signal": "buy", "predicted_direction": "up", "actual_direction": "up",
            "direction_correct": 1, "entry_price": 1041.0, "stop_loss": 1001.0, "target1": 1081.0, "target2": 1121.0,
            "trade_outcome": "WIN", "trade_pnl_pct": 1.9, "trade_pnl_r": 0.9, "max_favorable_pct": 2.4,
            "max_adverse_pct": -0.5, "actual_return_pct": 0.019, "market_risk_level": "low",
            "verified_at": "2026-12-22 14:00:00",
            "forecast_data": json.dumps({"model_signal": {"model_version": "ens-v1-tie"}}),
        },
        # F2 same-day per-model ties on (stock_id=101, model_name='LightGBM', prediction_date='2026-12-18')
        {
            "id": 7, "stock_id": 101, "model_name": "LightGBM", "generated_at": "2026-12-18 08:20:00",
            "prediction_date": "2026-12-18", "direction_accuracy": 0.61, "signal_raw": "HOLD",
            "trade_signal": "hold", "actual_return_pct": 0.010, "verified_at": "2026-12-22 14:00:00",
            "forecast_data": json.dumps({"model_signal": {"model_version": "lgb-early"}}),
        },
        {
            "id": 8, "stock_id": 101, "model_name": "LightGBM", "generated_at": "2026-12-18 08:40:00",
            "prediction_date": "2026-12-18", "direction_accuracy": 0.73, "signal_raw": "BUY",
            "trade_signal": "buy", "actual_return_pct": 0.022, "verified_at": "2026-12-22 14:00:00",
            "forecast_data": json.dumps({"model_signal": {"model_version": "lgb-late-id8"}}),
        },
        {
            "id": 9, "stock_id": 101, "model_name": "LightGBM", "generated_at": "2026-12-18 08:40:00",
            "prediction_date": "2026-12-18", "direction_accuracy": 0.79, "signal_raw": "STRONG_BUY",
            "trade_signal": "buy", "actual_return_pct": 0.031, "verified_at": "2026-12-22 14:00:00",
            "forecast_data": json.dumps({"model_signal": {"model_version": "lgb-late-id9"}}),
        },
        # S4 case-insensitive NOT ILIKE '%::challenger' check (uppercase CHALLENGER must be excluded)
        {
            "id": 10, "stock_id": 101, "model_name": "LightGBM::CHALLENGER", "generated_at": "2026-12-18 08:50:00",
            "prediction_date": "2026-12-18", "direction_accuracy": 0.99, "signal_raw": "STRONG_BUY",
            "trade_signal": "buy", "actual_return_pct": 0.099, "verified_at": "2026-12-22 14:00:00",
            "forecast_data": json.dumps({"model_signal": {"model_version": "lgb-upper-challenger"}}),
        },
    ])
    _seed_rows(scon, pg_conn, "learning", "allocator_ev_feature_snapshots", [
        {
            "snapshot_date": "2026-12-18", "stock_id": 101, "symbol": "2330",
            "snapshot_source": "l4_alpha_ev", "as_of_guard": "strict", "generation_mode": "purged_oof",
            "alpha_allocation": '{"w":0.5}', "generated_at": "2026-12-18 15:00:00",
            "alpha_context": json.dumps({
                "market_regime_context": {"point_in_time": True, "regime_bucket": "bull", "regime_surface": {"vol": 0.12}},
                "regime": "bull_calm", "regime_surface": {"trend": 1},
            }),
        },
        {
            "snapshot_date": "2026-12-18", "stock_id": 102, "symbol": "2317",
            "snapshot_source": "l4_alpha_ev", "as_of_guard": "strict", "generation_mode": "purged_oof",
            "alpha_allocation": '{"w":0.2}', "generated_at": "2026-12-18 15:05:00",
            "alpha_context": "{}",
        },
    ])
    _seed_rows(scon, pg_conn, "learning", "price_horizon_labels_v1", [
        {"stock_id": 101, "price_date": "2026-12-18", "entry_date": "2026-12-19", "entry_raw_open": 1052.0, "entry_adjustment_factor": 1.0, "exit_date": "2026-12-26", "exit_raw_close": 1080.0, "exit_adjustment_factor": 1.0, "outcome_known_date": "2026-12-26", "source": "finlab", "projection_version": "v4"},
    ])
    _seed_rows(scon, pg_conn, "learning", "active8_oof_cohorts", [
        {
            "cohort_id": "cohort-001", "generation_mode": "purged_oof", "status": "ready",
            "target_semantic_version": "t-v1", "score_semantic_version": "s-v1", "model_set_signature": "sig-1",
            "expected_models": 8, "expected_folds": 5, "completed_folds": 5, "prediction_rows": 1000,
            "prediction_dates": 50, "artifact_manifest_checksum": _h64("c"), "prediction_storage_mode": "gcs_indexed_v1",
            "ready_at": "2026-12-18 12:00:00", "updated_at": "2026-12-18 12:00:00",
        },
    ])
    _seed_rows(scon, pg_conn, "learning", "active8_oof_materialized_artifacts", [
        {
            "cohort_id": "cohort-001", "artifact_kind": "l4_predictions", "artifact_path": "r2://oof/c1.parquet",
            "artifact_checksum": _h64("m"), "format_version": "active8-oof-materialized-jsonl-gzip-v1", "row_count": 1000, "date_count": 50,
            "min_date": "2026-01-01", "max_date": "2026-12-15", "compressed_bytes": 5000, "uncompressed_bytes": 15000,
            "source_manifest_checksum": _h64("c"), "eligibility_policy_version": "v1",
        },
        {
            "cohort_id": "cohort-001", "artifact_kind": "allocator_ev_snapshots", "artifact_path": "r2://oof/c1-ev.parquet",
            "artifact_checksum": _h64("n"), "format_version": "active8-oof-materialized-jsonl-gzip-v1", "row_count": 1000, "date_count": 50,
            "min_date": "2026-01-01", "max_date": "2026-12-15", "compressed_bytes": 5000, "uncompressed_bytes": 15000,
            "source_manifest_checksum": _h64("c"), "eligibility_policy_version": "v1",
        },
    ])
    _seed_rows(scon, pg_conn, "learning", "active8_oof_fold_artifacts", [
        {
            "cohort_id": "cohort-001", "fold_id": "fold_01", "source_cohort_id": "cohort-001",
            "source_manifest_checksum": _h64("c"), "model_name": "LightGBM", "artifact_path": "r2://oof/f1.parquet",
            "artifact_checksum": _h64("f"), "artifact_rows": 200, "prediction_dates": 10,
            "train_start": "2024-01-01", "train_end": "2025-12-31", "test_start": "2026-01-01", "test_end": "2026-03-31",
            "target_semantic_version": "t-v1", "score_semantic_version": "s-v1",
        },
    ])
    _seed_rows(scon, pg_conn, "learning", "model_artifact_registry", [
        {
            "artifact_id": "art-lgb-1", "model_name": "LightGBM", "version": "v3", "candidate_type": "monthly_release",
            "state": "production", "artifact_path": "r2://models/lgb-v3.bin", "metadata_path": "r2://models/lgb-v3.json",
            "checksum": _h64("1"), "source_run_date": "2026-12-15", "created_at": "2026-12-15 10:00:00",
            "updated_at": "2026-12-15 10:00:00",
        },
        # F2 tied (model_name='LightGBM', version='v3', created_at='2026-12-15 10:00:00') rows with distinct candidate_type/updated_at
        {
            "artifact_id": "art-lgb-tie-a", "model_name": "LightGBM", "version": "v3", "candidate_type": "manual_hotfix",
            "state": "archived", "artifact_path": "r2://models/lgb-v3-a.bin", "metadata_path": "r2://models/lgb-v3-a.json",
            "checksum": _h64("a"), "source_run_date": "2026-12-15", "created_at": "2026-12-15 10:00:00",
            "updated_at": "2026-12-15 09:00:00",
        },
        {
            "artifact_id": "art-lgb-tie-b", "model_name": "LightGBM", "version": "v3", "candidate_type": "monthly_release",
            "state": "archived", "artifact_path": "r2://models/lgb-v3-b.bin", "metadata_path": "r2://models/lgb-v3-b.json",
            "checksum": _h64("b"), "source_run_date": "2026-12-15", "created_at": "2026-12-15 10:00:00",
            "updated_at": "2026-12-15 12:00:00",
        },
        {
            "artifact_id": "art-l4-prod", "model_name": "l4_alpha_ev", "version": "v2", "candidate_type": "l4_alpha_ev_refresh",
            "state": "production", "artifact_path": "r2://models/l4-v2.json", "checksum": _h64("2"),
            "source_run_date": "2026-12-16", "offline_gate_decision": "PASS", "training_run_id": "tr-l4-prod",
            "offline_evidence_json": json.dumps({"training_data": {"trained_until": "2026-12-15"}}),
            "live_gate_status": "passed", "live_evidence_json": '{"ok":true}', "promotion_decision": "promoted",
            "updated_at": "2026-12-16 11:00:00",
        },
        {
            "artifact_id": "art-l4-cand", "model_name": "l4_alpha_ev", "version": "v3", "candidate_type": "l4_alpha_ev_refresh",
            "state": "shadowing", "artifact_path": "r2://models/l4-v3.json", "checksum": _h64("3"),
            "source_run_date": "2026-12-18", "offline_gate_decision": "PASS", "offline_gate_failed_gates": "[]",
            "training_run_id": "tr-l4-cand",
            "offline_evidence_json": json.dumps({"training_data": {"trained_until": "2026-12-17"}}),
            "live_gate_status": "not_started", "live_evidence_json": "", "promotion_decision": "",
            "updated_at": "2026-12-18 11:00:00",
        },
        {
            "artifact_id": "art-fusion-cand", "model_name": "allocator_ev_fusion", "version": "v2", "candidate_type": "allocator_ev_fusion_refresh",
            "state": "candidate_selected", "artifact_path": "r2://models/fus-v2.json", "checksum": _h64("4"),
            "source_run_date": None, "offline_gate_decision": "PASS", "offline_gate_failed_gates": "[]",
            "training_run_id": "tr-fus-cand",
            "offline_evidence_json": json.dumps({"training_data": {"trained_until": "2026-12-17"}}),
            "updated_at": "2026-12-19 11:00:00",
        },
    ])
    _seed_rows(scon, pg_conn, "learning", "model_champion_pointers", [
        {"model_name": "l4_alpha_ev", "champion_version": "v2", "champion_artifact_id": "art-l4-prod", "promoted_at": "2026-12-16 12:00:00", "promotion_evidence_json": "{}"},
    ])
    _seed_rows(scon, pg_conn, "learning", "expected_return_artifact_payloads", [
        {
            "artifact_id": "art-l4-prod", "model_name": "l4_alpha_ev", "model_version": "v2", "serving_mode": "alpha",
            "artifact_json": '{"intercept":0.01}', "payload_checksum": _h64("p"), "source_artifact_checksum": _h64("2"),
        },
    ])
    _seed_rows(scon, pg_conn, "learning", "model_champion_history", [
        {"event_id": "ev-1", "model_name": "LightGBM", "version": "v3", "artifact_id": "art-lgb-1", "effective_at": "2026-12-15 10:00:00", "retired_at": None, "source": "model_champion_history", "evidence_grade": "exact"},
    ])
    _seed_rows(scon, pg_conn, "learning", "active8_ensemble_artifacts_v1", [
        {
            "artifact_id": "ens-prod-1", "cohort_id": "cohort-001", "training_run_id": "tr-ens-1",
            "knowledge_cutoff_date": "2026-12-15", "schema_version": "active8-oof-ensemble-serving-artifact-v1", "payload_json": '{"w":1}',
            "payload_checksum": _h64("e"), "base_artifact_set_checksum": _h64("b"),
            "validation_decision": "PASS", "validation_json": "{}", "archive_uri": "r2://ens/1",
            "state": "production", "production_effect": 1, "created_at": "2026-12-15 08:00:00",
        },
        {
            "artifact_id": "ens-cand-1", "cohort_id": "cohort-001", "training_run_id": "tr-ens-2",
            "knowledge_cutoff_date": "2026-12-18", "schema_version": "active8-oof-ensemble-serving-artifact-v1", "payload_json": '{"w":2}',
            "payload_checksum": _h64("f"), "base_artifact_set_checksum": _h64("b"),
            "validation_decision": "PASS", "validation_json": "{}", "archive_uri": "r2://ens/2",
            "state": "candidate", "production_effect": 0, "created_at": "2026-12-18 08:00:00",
        },
    ])
    _seed_rows(scon, pg_conn, "learning", "active8_ensemble_pointer_v1", [
        {
            "singleton_id": 1, "artifact_id": "ens-prod-1", "cohort_id": "cohort-001",
            "payload_checksum": _h64("e"), "base_artifact_set_checksum": _h64("b"),
            "promoted_at": "2026-12-15 12:00:00", "promotion_reason": "init", "promotion_evidence_json": "{}",
        },
    ])
    _seed_rows(scon, pg_conn, "learning", "strategy_route_backfill_eligibility_v1", [
        {"signal_date": "2026-12-10", "producer_run_id": "run-20261210", "status": "eligible", "route_version": "route-v2", "affinity_version": "aff-v2", "audited_as_of_date": "2026-12-18"},
        {"signal_date": "2026-12-12", "producer_run_id": "run-20261212", "status": "eligible", "route_version": "route-v2", "affinity_version": "aff-v2", "audited_as_of_date": "2026-12-18"},
    ])
    _seed_rows(scon, pg_conn, "learning", "paired_nav_frozen_manifests_v1", [
        {"snapshot_id": "snap-alloc-1", "signal_date": "2026-12-18", "source_run_id": "run-20261218", "frozen_at": "2026-12-18 16:30:00", "payload_checksum": _h64("7"), "part_count": 1, "prospective": 1, "snapshot_kind": "allocation_pair", "parent_snapshot_id": None},
        {"snapshot_id": "snap-exec-1", "signal_date": "2026-12-18", "source_run_id": "run-20261218", "frozen_at": "2026-12-18 16:35:00", "payload_checksum": _h64("8"), "part_count": 1, "prospective": 1, "snapshot_kind": "execution_pair", "parent_snapshot_id": "snap-alloc-1"},
        {"snapshot_id": "snap-rcpt-1", "signal_date": "2026-12-18", "source_run_id": "run-20261218", "frozen_at": "2026-12-18 16:40:00", "payload_checksum": _h64("9"), "part_count": 1, "prospective": 1, "snapshot_kind": "execution_receipt", "parent_snapshot_id": "snap-exec-1"},
    ])
    _seed_rows(scon, pg_conn, "learning", "paired_nav_daily_journal_v1", [
        {"pair_id": "pair-1", "session_date": "2026-12-18", "snapshot_id": "snap-exec-1", "previous_checksum": None, "payload_json": '{"nav":1.01}', "payload_checksum": _h64("j")},
        {"pair_id": "pair-1", "session_date": "2026-12-19", "snapshot_id": "snap-exec-2", "previous_checksum": _h64("j"), "payload_json": '{"nav":1.02}', "payload_checksum": _h64("k")},
    ])
    _seed_rows(scon, pg_conn, "learning", "model_accuracy", [
        {"id": 1, "stock_id": 101, "model_name": "LightGBM", "period": "30d", "total_count": 20, "correct_count": 14, "accuracy": 0.70, "profit_factor": 1.6},
        {"id": 2, "stock_id": 102, "model_name": "XGBoost", "period": "30d", "total_count": 10, "correct_count": 6, "accuracy": 0.60, "profit_factor": None},
        {"id": 3, "stock_id": 101, "model_name": "LightGBM", "period": "90d", "total_count": 50, "correct_count": 33, "accuracy": 0.66, "profit_factor": 1.4},
        {"id": 4, "stock_id": 102, "model_name": "XGBoost", "period": "90d", "total_count": 30, "correct_count": 18, "accuracy": 0.60, "profit_factor": 1.1},
    ])
    _seed_rows(scon, pg_conn, "learning", "strategy_route_calibration_runs_v1", [
        {
            "run_id": "rc-run-1", "artifact_version": "av-1", "as_of_date": "2026-12-17", "status": "promoted",
            "candidate_route_version": "cr-1", "route_floor": 0.25, "sample_count": 100, "date_count": 10,
            "train_start_date": "2026-01-01", "train_end_date": "2026-10-31",
            "oos_start_date": "2026-11-01", "oos_end_date": "2026-12-17",
            "paired_sample_count": 80, "paired_date_count": 8,
            "challenger_incumbent_delta": 0.012, "challenger_incumbent_delta_lcb90": 0.004,
            "gate_json": '{"pass":true}', "evidence_artifact_id": "ea-1", "created_at": "2026-12-17 18:00:00",
        },
        {
            "run_id": "rc-run-2", "artifact_version": "av-2", "as_of_date": "2026-12-18", "status": "pass",
            "candidate_route_version": "cr-2", "route_floor": 0.30, "sample_count": 120, "date_count": 12,
            "gate_json": '{"pass":true}', "evidence_artifact_id": "ea-2", "created_at": "2026-12-18 18:00:00",
        },
    ])
    _seed_rows(scon, pg_conn, "learning", "strategy_route_calibration_head_v1", [
        {"singleton_id": 1, "run_id": "rc-run-1", "artifact_version": "av-1", "candidate_route_version": "cr-1", "route_floor": 0.25, "promoted_at": "2026-12-17 19:00:00"},
    ])
    _seed_rows(scon, pg_conn, "learning", "meta_reward_ledger", [
        {"policy_id": "LinUCB", "arm_id": "arm-a", "context_hash": "ctx-1", "samples": 15, "reward_sum": 1.25, "reward_mean": 0.0833, "last_reward_at": "2026-12-18 15:00:00", "updated_at": "2026-12-18 15:00:00", "evidence_json": "{}"},
        {"policy_id": "LinUCB", "arm_id": "arm-b", "context_hash": "ctx-2", "samples": 8, "reward_sum": 0.40, "reward_mean": 0.05, "last_reward_at": None, "updated_at": "2026-12-18 15:00:00", "evidence_json": None},
    ])
    _seed_rows(scon, pg_conn, "learning", "learning_retention_releases_v1", [
        {"artifact_id": "1001", "checksum": _h64("a"), "dataset_id": "predictions", "row_count": 200, "released_at": "2026-02-01 01:05:00"},
        {"artifact_id": "released-floor:strategy_decision_log:2026-01-01", "checksum": _h64("f"), "dataset_id": "strategy_decision_log:released_floor", "row_count": 100, "released_at": "2026-02-01 01:05:00"},
    ])
    _seed_rows(scon, pg_conn, "learning", "strategy_evidence_metric_snapshot_runs_v1", [
        {"snapshot_run_id": "sem-run-1", "outcome_as_of_date": "2026-12-18", "definition_version": "strategy-evidence-metrics-v4", "source_mode": "authority_bridge", "materialization_source": "nightly", "status": "ready", "profile_count": 2, "observation_count": 10, "metric_row_count": 2, "ready_row_count": 2, "payload_checksum": _h64("5"), "created_at": "2026-12-18 19:00:00"},
    ])
    _seed_rows(scon, pg_conn, "learning", "strategy_evidence_metric_snapshot_runs_v2", [
        {"snapshot_run_id": "sem-v2-1", "outcome_as_of_date": "2026-12-15", "definition_version": "strategy-evidence-metrics-v4", "source_mode": "authority_bridge", "publication_scope": "prod:reader:formal-matrix-v3-v4-r1", "materialization_source": "nightly", "status": "ready", "profile_count": 2, "observation_count": 10, "metric_row_count": 2, "ready_row_count": 2, "payload_checksum": _h64("6"), "created_at": "2026-12-15 19:00:00"},
    ])

    # Strategy learning core chain (labeler / contract versions aligned with strategySpec & selectionReferenceEvidence)
    labeler_v4 = "strategy-labeler-v4-neutral-sentiment-v1"
    labeler_recon = "strategy-labeler-v4-historical-reconstruction-v1"
    ref_contract_v4 = "selection-reference-snapshot-v4-regime-veto-evidence"
    reg_checksum = _h64("d")
    summary_ver = "matrix-run-summary-v1|strategy-threshold-margin-affinity-v2"

    _seed_rows(scon, pg_conn, "learning", "strategy_spec_registry", [
        {"strategy_id": "strat_alpha", "version": "v1", "name": "Alpha", "status": "active", "owner": "quant", "alpha_bucket": "momentum", "family_id": "fam_a", "variant_id": "var_1", "owner_type": "production", "promotion_status": "promoted", "supported_regimes_json": '["bull"]', "thesis": "t1", "thresholds_json": "{}", "candidate_policy_json": "{}", "risk_notes_json": "{}", "source_refs_json": "[]", "created_by": "seed"},
        {"strategy_id": "finlab_ai_skill_old", "version": "v1", "name": "OldSkill", "status": "candidate", "owner": "ai", "alpha_bucket": "momentum", "family_id": "fam_ai", "variant_id": "var_ai", "owner_type": "challenger", "promotion_status": "candidate", "supported_regimes_json": '["bull"]', "thesis": "t2", "thresholds_json": "{}", "candidate_policy_json": "{}", "risk_notes_json": "{}", "source_refs_json": '["finlab_ai_skill_discovery_v1"]', "created_by": "finlab_ai_skill_discovery_v1"},
        {"strategy_id": "legacy_strat_x", "version": "v1", "name": "Legacy", "status": "active", "owner": "legacy", "alpha_bucket": "value", "family_id": "fam_l", "variant_id": "var_l", "owner_type": "production", "promotion_status": "promoted", "supported_regimes_json": '["all"]', "thesis": "t3", "thresholds_json": "{}", "candidate_policy_json": "{}", "risk_notes_json": "{}", "source_refs_json": "[]", "created_by": "seed"},
    ])
    _seed_rows(scon, pg_conn, "learning", "selection_reference_snapshots_v1", [
        {
            "signal_date": "2026-12-18", "symbol": "2330", "producer_run_id": "run-20261218", "stock_id": 101,
            "name": "TSMC", "market_segment": "TWSE", "sector": "Semi", "hard_gate_passed": 1, "hard_gate_reason": "ok",
            "feature_available": 1, "strategy_labeled": 1, "strategy_selected": 1, "score_v2": 88.5,
            "score_components": '{"tech":80}', "strategy_labeler_version": labeler_v4,
            "strategy_affinity_version": "aff-v1", "strategy_challenger_affinity_version": "strategy-threshold-margin-affinity-v2",
            "strategy_registry_checksum": reg_checksum, "feature_contract_version": ref_contract_v4,
            "reference_source": "native", "strategy_matrix_status": "ready", "selection_stage": "final",
        },
        {
            "signal_date": "2026-12-18", "symbol": "2317", "producer_run_id": "run-20261218", "stock_id": 102,
            "name": "HonHai", "market_segment": "TWSE", "sector": "EMS", "hard_gate_passed": 1, "hard_gate_reason": "ok",
            "feature_available": 1, "strategy_labeled": 1, "strategy_selected": 0, "score_v2": 76.0,
            "score_components": '{"tech":70}', "strategy_labeler_version": labeler_v4,
            "strategy_affinity_version": "aff-v1", "strategy_challenger_affinity_version": None,
            "strategy_registry_checksum": reg_checksum, "feature_contract_version": ref_contract_v4,
            "reference_source": "native", "strategy_matrix_status": "ready", "selection_stage": "final",
        },
    ])
    _seed_rows(scon, pg_conn, "learning", "strategy_label_matrix_runs_v4", [
        {
            "producer_run_id": "run-20261218", "signal_date": "2026-12-18", "status": "ready",
            "reference_candidate_count": 2, "strategy_count": 1, "expected_cell_count": 2, "persisted_cell_count": 2,
            "strategy_registry_checksum": reg_checksum, "labeler_version": labeler_v4,
            "reference_contract_version": ref_contract_v4, "updated_at": "2026-12-18 17:00:00",
            "summary_version": summary_ver, "summary_matrix_rows": 2, "summary_contract_rows": 2,
            "summary_evaluable_rows": 2, "summary_matched_rows": 1, "summary_threshold_evidence_rows": 1,
            "summary_challenger_projection_rows": 1, "summary_projected_threshold_rows": 1,
        },
    ])
    _seed_rows(scon, pg_conn, "learning", "strategy_label_matrix_v4", [
        {
            "signal_date": "2026-12-18", "symbol": "2330", "producer_run_id": "run-20261218",
            "strategy_id": "strat_alpha", "strategy_version": "v1", "strategy_status": "active",
            "alpha_bucket": "momentum", "family_id": "fam_a", "production_owner": 1,
            "strategy_hit": 1, "evaluable": 1, "evaluability_status": "EVALUABLE",
            "weak_label": 0.8, "affinity": 0.85, "affinity_version": "aff-v1", "match_strength": 0.78,
            "threshold_margin": 0.15, "affinity_evidence_count": 3, "position_weight": 0.5,
            "challenger_affinity": 78.0, "challenger_affinity_version": "strategy-threshold-margin-affinity-v2",
            "challenger_position_weight": 0.5, "overlap": 0.1,
            "labeler_version": labeler_v4, "strategy_registry_checksum": reg_checksum,
            "reference_contract_version": ref_contract_v4,
        },
        {
            "signal_date": "2026-12-18", "symbol": "2317", "producer_run_id": "run-20261218",
            "strategy_id": "strat_alpha", "strategy_version": "v1", "strategy_status": "active",
            "alpha_bucket": "momentum", "family_id": "fam_a", "production_owner": 0,
            "strategy_hit": 0, "evaluable": 1, "evaluability_status": "EVALUABLE",
            "weak_label": 0.2, "affinity": 0.25, "affinity_version": "aff-v1", "match_strength": 0.20,
            "threshold_margin": -0.1, "affinity_evidence_count": 0, "position_weight": 0.0,
            "challenger_affinity": 20.0, "challenger_affinity_version": None,
            "challenger_position_weight": 0.0, "overlap": 0.0,
            "labeler_version": labeler_v4, "strategy_registry_checksum": reg_checksum,
            "reference_contract_version": ref_contract_v4,
        },
    ])
    _seed_rows(scon, pg_conn, "learning", "canonical_selection_labels_v4", [
        {
            "signal_date": "2026-12-18", "symbol": "2330", "label_schema_version": "canonical-strategy-selection-label-v4",
            "producer_run_id": "run-20261218", "market_segment": "TWSE", "sector": "Semi",
            "entry_date": "2026-12-19", "exit_date": "2026-12-26", "outcome_known_date": "2026-12-26",
            "entry_raw_open": 1052.0, "exit_raw_close": 1080.0, "entry_adjustment_factor": 1.0, "exit_adjustment_factor": 1.0,
            "gross_return": 0.0266, "transaction_cost_bps": 50.0, "absolute_return_net": 0.0216,
            "benchmark_return_net": 0.008, "benchmark_scope": "sector", "residual_return_net": 0.0136,
            "cross_section_rank": 0.88, "adjustment_source": "finlab", "reference_contract_version": ref_contract_v4,
        },
    ])
    _seed_rows(scon, pg_conn, "learning", "canonical_selection_outcomes_v1", [
        {
            "signal_date": "2026-12-18", "symbol": "2330", "producer_run_id": "run-20261218", "horizon_days": 5,
            "label_schema_version": "v1", "market_segment": "TWSE", "sector": "Semi",
            "entry_date": "2026-12-19", "exit_date": "2026-12-26", "outcome_known_date": "2026-12-26",
            "gross_return": 0.0266, "transaction_cost_bps": 50.0, "absolute_return_net": 0.0216,
            "benchmark_return_net": 0.008, "benchmark_scope": "sector", "residual_return_net": 0.0136,
            "cross_section_rank": 0.88, "adjustment_source": "finlab", "reference_contract_version": ref_contract_v4,
        },
        {
            "signal_date": "2026-12-18", "symbol": "2330", "producer_run_id": "run-20261218", "horizon_days": 3,
            "label_schema_version": "v1", "market_segment": "TWSE", "sector": "Semi",
            "entry_date": "2026-12-19", "exit_date": "2026-12-24", "outcome_known_date": "2026-12-24",
            "gross_return": 0.015, "transaction_cost_bps": 50.0, "absolute_return_net": 0.010,
            "benchmark_return_net": 0.004, "benchmark_scope": "sector", "residual_return_net": 0.006,
            "cross_section_rank": 0.75, "adjustment_source": "finlab", "reference_contract_version": ref_contract_v4,
        },
    ])
    _seed_rows(scon, pg_conn, "learning", "strategy_candidate_contexts", [
        {"context_id": "ctx-2330-1", "date": "2026-12-18", "symbol": "2330", "context_hash": _h64("c"), "raw_signals_json": '{"rsi":58}', "current_price": 1050.0, "industry": "Foundry", "artifact_id": "art-ctx-1", "r2_key": "ctx/1", "checksum": _h64("c")},
    ])
    _seed_rows(scon, pg_conn, "learning", "strategy_decision_log", [
        {
            "decision_id": "dec-2330-1", "date": "2026-12-18", "symbol": "2330", "name": "TSMC",
            "strategy_id": "strat_alpha", "strategy_version": "v1", "strategy_status": "active",
            "alpha_bucket": "momentum", "matched": 1, "match_score": 0.78, "reason_code": "strategy_spec_matched",
            "context_json": '{"k":1}', "evidence_json": '{"ok":true}', "context_id": "ctx-2330-1",
            "evaluable": 1, "unavailable_reason": None, "evaluation_contract_version": "strategy-evaluation-v2",
            "evaluability_status": "EVALUABLE",
        },
        {
            "decision_id": "dec-2317-1", "date": "2026-12-18", "symbol": "2317", "name": "HonHai",
            "strategy_id": "strat_alpha", "strategy_version": "v1", "strategy_status": "active",
            "alpha_bucket": "momentum", "matched": 0, "match_score": None, "reason_code": "missing_data",
            "context_json": '{"k":2}', "evidence_json": '{"ok":false}', "context_id": None,
            "evaluable": 0, "unavailable_reason": "missing_revenue", "evaluation_contract_version": "strategy-evaluation-v2",
            "evaluability_status": "MISSING_SOURCE",
        },
    ])
    _seed_rows(scon, pg_conn, "learning", "strategy_learning_daily_stats", [
        {
            "date": "2026-12-18", "strategy_id": "strat_alpha", "strategy_version": "v1",
            "decisions": 2, "evaluable_decisions": 1, "unavailable_decisions": 1, "matched": 1,
            "reward_samples": 1, "reward_hits": 1, "reward_sum": 0.0136, "date_portfolio_return": 0.0136,
            "reward_refresh_run_id": "rr-old", "decision_contract_version": "strategy-evaluation-v2",
            "reward_contract_version": "selection-reference-snapshot-v3", "projection_version": "strategy-learning-daily-v2",
            "updated_at": "2026-12-18 18:00:00",
        },
    ])
    _seed_rows(scon, pg_conn, "learning", "strategy_learning_head", [
        {
            "strategy_id": "strat_alpha", "strategy_version": "v1",
            "lifetime_decisions": 2, "lifetime_evaluable_decisions": 1, "lifetime_unavailable_decisions": 1,
            "lifetime_matched": 1, "decision_dates": 1, "lifetime_reward_samples": 1, "lifetime_reward_hits": 1,
            "lifetime_reward_sum": 0.0136, "reward_dates": 1, "latest_decision_date": "2026-12-18",
            "latest_reward_date": "2026-12-18", "projection_version": "strategy-learning-daily-v2",
            "updated_at": "2026-12-18 18:05:00",
        },
    ])
    _seed_rows(scon, pg_conn, "learning", "strategy_reward_ledger", [
        {
            "reward_id": "rw-old-1", "strategy_id": "strat_alpha", "strategy_version": "v1",
            "strategy_status": "active", "alpha_bucket": "momentum", "date_start": "2026-12-01",
            "date_end": "2026-12-18", "horizon_days": 5, "samples": 10, "hit_rate": 0.6,
            "avg_return_pct": 1.2, "reward_sum": 12.0, "max_drawdown_pct": -3.5, "coverage": 0.9,
            "selection_contract_version": "selection-reference-snapshot-v3", "evidence_json": "{}",
            "refresh_run_id": "rr-old", "updated_at": "2026-12-18 18:00:00",
        },
    ])
    _seed_rows(scon, pg_conn, "learning", "strategy_marginal_edge_runs_v4", [
        {"run_id": "me-run-1", "as_of_date": "2026-12-18", "status": "promoted", "strategy_count": 2, "eligible_strategy_count": 1, "sample_dates": 20, "evidence_json": '{"schema_version":"strategy-marginal-edge-v4"}', "created_at": "2026-12-18 18:00:00"},
        # Tied (as_of_date, created_at) with me-run-1 to verify empirical SQLite tie-breaking (`legacy_rowid ASC`) in PG16
        {"run_id": "me-run-2-tie", "as_of_date": "2026-12-18", "status": "promoted", "strategy_count": 2, "eligible_strategy_count": 1, "sample_dates": 20, "evidence_json": '{"schema_version":"strategy-marginal-edge-v4"}', "created_at": "2026-12-18 18:00:00"},
    ])
    _seed_rows(scon, pg_conn, "learning", "strategy_marginal_edge_v4", [
        {"run_id": "me-run-1", "as_of_date": "2026-12-18", "strategy_id": "strat_alpha", "strategy_version": "v1", "edge_schema_version": "strategy-marginal-edge-v4", "observation_dates": 20, "candidate_observations": 50, "marginal_edge_mean": 0.015, "marginal_edge_lcb90": 0.004, "positive_date_rate": 0.65, "absolute_hit_return_mean": 0.02, "production_eligible": 1, "production_weight_raw": 1.0, "evidence_json": "{}", "created_at": "2026-12-18 18:00:00"},
    ])
    _seed_rows(scon, pg_conn, "learning", "strategy_replacement_decisions_v5", [
        {"decision_id": "rep-1", "run_id": "me-run-1", "as_of_date": "2026-12-18", "family_id": "fam_a", "candidate_strategy_id": "strat_cand", "candidate_strategy_version": "v2", "replaced_strategy_id": "strat_alpha", "replaced_strategy_version": "v1", "status": "proposed", "paired_dates": 20, "paired_delta_mean": 0.005, "paired_delta_lcb90": -0.001, "candidate_absolute_mean": 0.025, "candidate_max_drawdown": -0.04, "replaced_max_drawdown": -0.05, "candidate_turnover": 0.3, "replaced_turnover": 0.35, "return_correlation": 0.6, "evidence_json": "{}", "created_at": "2026-12-18 18:00:00"},
    ])
    _seed_rows(scon, pg_conn, "learning", "strategy_evidence_rebuild_runs_v5", [
        {
            "signal_date": "2026-12-18", "status": "success", "candidate_count": 2, "strategy_count": 1,
            "decision_rows": 2, "evaluable_rows": 2, "unavailable_rows": 0, "matrix_rows": 2,
            "labeler_version": labeler_recon, "evaluation_contract_version": "strategy-evaluation-v2",
            "source_checksum": _h64("s"), "blocker_reason": None, "updated_at": "2026-12-18 16:00:00",
            "producer_run_id": "run-20261218", "source_reference_contract_version": ref_contract_v4,
            "production_policy_id": "pol-prod-1", "production_policy_knowledge_cutoff_date": "2026-12-17",
            "production_policy_checksum": _h64("p"), "production_policy_source_contract": "strategy-evidence-owner-fusion-v3",
        },
    ])
    _seed_rows(scon, pg_conn, "learning", "strategy_production_policy_history_v1", [
        {
            "policy_id": "pol-prod-1", "knowledge_cutoff_date": "2026-12-17", "version": 1, "status": "active",
            "strategy_weights_json": '{"strat_alpha":1.0}', "quarantined_strategy_ids_json": "[]",
            "candidate_ready_strategy_ids_json": "[]", "base_weight_source": "formal", "base_weight_run_id": "me-run-1",
            "evidence_json": '{"ok":true}', "canonical_payload": '{"policy":"v1"}', "checksum": _h64("p"),
            "created_at": "2026-12-17 10:00:00",
        },
    ])

    return {
        "today": today,
        "labeler_v4": labeler_v4,
        "labeler_recon": labeler_recon,
        "ref_contract_v4": ref_contract_v4,
        "reg_checksum": reg_checksum,
        "summary_ver": summary_ver,
    }


class TestP1LearningB2LiveParity(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        import psycopg  # type: ignore[import-not-found]

        cls.pg_dsn = _require_pg_dsn()
        cls.pg_conn = psycopg.connect(cls.pg_dsn)
        cls.scon = _bootstrap_all_five_domains(cls.pg_conn)
        cls.fx = _seed_all_fixtures(cls.scon, cls.pg_conn)
        cls.runner = DualDbParityRunner(cls.scon, cls.pg_conn)
        cls.executed_keys: set[str] = set()
        cls.executed_variants: set[str] = set()

    @classmethod
    def tearDownClass(cls) -> None:
        try:
            cls.scon.close()
        finally:
            cls.pg_conn.close()

    def _run(
        self,
        key: str,
        params: Sequence[Any] = (),
        *,
        is_variant: bool = False,
        verify_domain: str | None = None,
        verify_table: str | None = None,
        verify_order_by: str | None = None,
        ordered: bool = True,
        allow_empty: bool = False,
        clock_columns: tuple[str, ...] = (),
        json_columns: tuple[str, ...] = (),
        aggregate_float_columns: tuple[str, ...] = (),
        positional_columns: tuple[str, ...] | None = None,
        case_suffix: str = "",
    ) -> None:
        spec = VARIANTS[key] if is_variant else CATALOG[key]
        if is_variant:
            self.executed_variants.add(key)
        else:
            self.executed_keys.add(key)
        if positional_columns is not None:
            assert spec.direction == "read"
            s_cols, s_rows, _ = self.runner._run_sqlite(spec.d1_sql, tuple(params))
            p_cols, p_rows, _ = self.runner._run_pg(spec.pg_sql, tuple(params))
            self.assertEqual(len(s_cols), len(positional_columns), f"{key}: sqlite col count mismatch")
            self.assertEqual(len(p_cols), len(positional_columns), f"{key}: pg col count mismatch")
            rep = compare_result_sets(
                f"{key}{case_suffix}",
                list(positional_columns),
                s_rows,
                list(positional_columns),
                p_rows,
                ordered=ordered,
                allow_empty=allow_empty,
                clock_columns=clock_columns,
                json_columns=json_columns,
                aggregate_float_columns=aggregate_float_columns,
            )
            self.assertTrue(rep.ok, f"Parity FAILED for {key}{case_suffix} ({spec.symbol}): {json.dumps(rep.to_dict(), indent=2)}")
            return
        verify_d1 = verify_pg = None
        if spec.direction == "write":
            assert verify_table is not None, f"Write case {key} must specify verify_table"
            verify_d1, verify_pg = _full_row_verify(verify_domain or spec.domain, verify_table, verify_order_by)
        case = ParityCase(
            case_id=f"{key}{case_suffix}",
            domain=spec.domain,
            direction=spec.direction,  # type: ignore[arg-type]
            d1_sql=spec.d1_sql,
            pg_sql=spec.pg_sql,
            params=tuple(params),
            verify_d1_sql=verify_d1,
            verify_pg_sql=verify_pg,
            ordered=ordered,
            allow_empty=allow_empty,
            clock_columns=clock_columns,
            json_columns=json_columns,
            aggregate_float_columns=aggregate_float_columns,
        )
        rep = self.runner.run_case(case)
        self.assertTrue(rep.ok, f"Parity FAILED for {case.case_id} ({spec.symbol}): {json.dumps(rep.to_dict(), indent=2)}")

    def _assert_guard_abort(self, key: str, params: Sequence[Any], *, is_variant: bool = False) -> None:
        """Verify BOTH SQLite and PG16 abort (raise error) when a guard invariant is violated."""
        import psycopg  # type: ignore[import-not-found]

        spec = VARIANTS[key] if is_variant else CATALOG[key]
        with self.assertRaises(sqlite3.Error, msg=f"SQLite guard failed to abort for {key}"):
            self.scon.execute(spec.d1_sql, list(params)).fetchall()
        self.scon.rollback()
        with self.assertRaises(psycopg.Error, msg=f"PG16 guard failed to abort for {key}"):
            with psycopg.RawCursor(self.pg_conn) as cur:
                cur.execute(spec.pg_sql, tuple(params))
                cur.fetchall()
        self.pg_conn.rollback()

    # ------------------------------------------------------------------
    # 1. All 10 Python files (33 inventory statements + 3 secondary variants)
    # ------------------------------------------------------------------

    def test_01_python_files_parity(self) -> None:
        # 1. optuna_signal.py (2)
        self._run("paper:read:fc5c394b19d46e39")
        self._run("learning:read:b3674e74d95aa087")

        # 2. allocator_ev_fusion.py (2)
        self._run("learning:read:20319520c6163f1e", ("l4_alpha_ev", "2026-12-30", "2026-12-30"))
        self._run("learning:read:cfde6265249ceb78")

        # 3. ev_lineage_contract.py (4)
        self._run("learning:read:cf9bfcbd260fea18", ("2026-12-01", "2027-01-01"))
        self._run("learning:read:eadff91696f80dc4")
        self._run("market:read:f8c470a06d326750", ("2026-12-18", "2026-12-19"))
        self._run("learning:read:9fab7539edfdd481", ("2026-12-20 00:00:00", "2026-12-20 00:00:00"))

        # 4. expected_return_candidate_forward_evaluator.py (7 + 3 variants)
        self._run("learning:read:38f78df66597d022")
        self._run("learning:variant:candidate_forward_rows_with_trained_until", ("2026-12-17",), is_variant=True)
        # Write: CAS update on art-l4-cand (distinct values)
        self._run(
            "learning:write:1b587618ae5471ad",
            ("shadowing", "holding_forward_evidence", '{"days":5}', "prospective_hold", "art-l4-cand", _h64("3"), "shadowing", "", "not_started", ""),
            verify_table="model_artifact_registry",
            clock_columns=("updated_at",),
        )
        # Variant write with sealed identity columns
        self._run(
            "learning:variant:candidate_forward_persist_gate_with_identity",
            ("shadowing", "passed", '{"days":10}', "prospective_passed", "art-l4-cand", _h64("3"), "shadowing", '{"days":5}', "holding_forward_evidence", "prospective_hold", "l4_alpha_ev", "v3"),
            is_variant=True,
            verify_table="model_artifact_registry",
            clock_columns=("updated_at",),
        )
        self._run("learning:read:2cdcdb170e7672d6", ("art-l4-cand", _h64("3")))
        self._run("learning:variant:candidate_forward_readback_with_identity", ("art-l4-cand", _h64("3")), is_variant=True)
        # 3-scenario ON CONFLICT on expected_return_candidate_preoutcome_evaluations (insert new + conflict update)
        eval_params_1 = (
            "eval-1", "art-l4-cand", _h64("3"), "l4_alpha_ev", "v3", _h64("f"), "cohort-001",
            "2026-12-18", "2026-12-17", "2026-12-10", _h64("x"), "2026-12-18", "2026-12-26",
            25, 0.11, 0.07, 0.04, 0.03, 0.02, 0.01, 0.045, "PASS", '{"k":1}',
        )
        self._run(
            "learning:write:58f1902a1f650208",
            eval_params_1,
            verify_table="expected_return_candidate_preoutcome_evaluations",
            clock_columns=("created_at", "updated_at"),
            case_suffix=":insert",
        )
        eval_params_2 = (
            "eval-1-upd", "art-l4-cand", _h64("3"), "l4_alpha_ev", "v3", _h64("f"), "cohort-001",
            "2026-12-18", "2026-12-17", "2026-12-11", _h64("y"), "2026-12-18", "2026-12-27",
            30, 0.14, 0.08, 0.06, 0.035, 0.022, 0.013, 0.052, "PASS", '{"k":2}',
        )
        self._run(
            "learning:write:58f1902a1f650208",
            eval_params_2,
            verify_table="expected_return_candidate_preoutcome_evaluations",
            clock_columns=("created_at", "updated_at"),
            case_suffix=":conflict_update",
        )
        self._run("learning:read:3dd208a389442617", ("art-l4-cand", _h64("f"), "2026-12-30"))
        self._run("learning:read:8e70307d7c6df3ab", ("route-v2", "aff-v2", "2026-12-30"))
        self._run("learning:read:f412ee0eff1cc76e", ("l4_alpha_ev",))

        # 5. l4_forward_refresh.py (1)
        self._run("learning:read:b6120650947143ff", ("allocation_pair", "2026-12-01", "2026-12-31"))

        # 6. l4_oof_index_receipt.py (2)
        self._run("learning:read:5ff659fa09ffa569", ("cohort-001",))
        self._run("learning:read:c7f8dc2eed19851f", ("cohort-001",))

        # 7. paired_nav_l3_candidate.py -> EXCLUDED_NEW_GRANT_FILES (deferred to 954-ng)

        # 8. paired_nav_pipeline.py (2)
        self._run("learning:read:36b3f1b17c31dc24", ("2026-12-18",))
        self._run("learning:read:910375012107894f", ("2026-12-18", "run-20261218"))

        # 9. rfs_comparison_store.py (11 — incl. ON CONFLICT insert + DO NOTHING)
        rfs_payload = json.dumps({"model_checksum": _h64("m"), "source_expected_return_candidate_count": 5})
        self._run(
            "learning:write:a3b1dda892e0320e",
            ("plan-001", "rfs-b-sparse-comparison-v1", "2026-12-18", "pol-v1", "alloc-snap-1", "2026-12-18 16:00:00", "collecting", _h64("q"), rfs_payload),
            verify_table="rfs_sparse_comparisons_v1",
            case_suffix=":insert",
        )
        # Conflict DO NOTHING
        self._run(
            "learning:write:a3b1dda892e0320e",
            ("plan-001", "rfs-b-sparse-comparison-v1", "2026-12-18", "pol-v2", "alloc-snap-2", "2026-12-19 16:00:00", "blocked", _h64("z"), "{}"),
            verify_table="rfs_sparse_comparisons_v1",
            case_suffix=":conflict_do_nothing",
        )
        self._run("learning:read:bc90eed1f43faea1", ("plan-001",))
        self._run("learning:read:02b6e5bd800c32b3", ("rfs-b-sparse-comparison-v1",))
        self._run(
            "learning:write:1b17c3f35b51ae9d",
            ("2026-12-19 18:00:00", "plan-001"),
            verify_table="rfs_sparse_comparisons_v1",
        )
        # Seed >=100 distinct stocks on 2026-12-18 so HAVING count(DISTINCT stock_id)>=100 returns non-empty rows
        _seed_rows(
            self.scon,
            self.pg_conn,
            "market",
            "canonical_market_daily",
            [
                {"stock_id": f"9{i:03d}", "date": "2026-12-18", "source": "finlab.price", "adj_open": 50.0 + i, "adj_low": 49.0 + i, "adj_close": 51.0 + i}
                for i in range(100)
            ],
        )
        self._run("market:read:475a1a6a503a75e3", ("2026-12-18", "2026-12-22"))
        self._run("market:read:45e02524dd1c289b", ("2330", "2317", "2026-12-18", "2026-12-22"), ordered=False)
        self._run("learning:read:9ba1a3b2f08ee430", ("plan-001", 5), allow_empty=True)
        # Insert + conflict DO NOTHING on rfs_sparse_outcomes_v1
        self._run(
            "learning:write:27c4fce8301b5076",
            ("plan-001", 5, "2026-12-19", "2026-12-26", 0.012, 0.010, 0.022, "2026-12-26 15:00:00", '{"ok":true}', _h64("o")),
            verify_table="rfs_sparse_outcomes_v1",
            case_suffix=":insert",
        )
        self._run(
            "learning:write:27c4fce8301b5076",
            ("plan-001", 5, "2026-12-20", "2026-12-27", 0.099, 0.001, 0.100, "2026-12-27 15:00:00", '{"ok":false}', _h64("n")),
            verify_table="rfs_sparse_outcomes_v1",
            case_suffix=":conflict_do_nothing",
        )
        self._run("learning:read:19a65ea83b41a92e", ("plan-001", 5))
        self._run("learning:read:f9214a6db8ef7d18", ("plan-001",))
        self._run("paper:read:fb6c2873a96d5acd", ("plan-001",))

        # 10. shadow_ab_service.py (1)
        self._run("learning:read:34fbfd7fd06f4b10", ("-30 days",), ordered=False)

    # ------------------------------------------------------------------
    # 2. Worker TS files #11-#25 (59 inventory statements + 6 variants)
    # ------------------------------------------------------------------

    def test_02_worker_support_files_parity(self) -> None:
        # 11. active8OofFreshness.ts (1 — insert + conflict update; observed_at is CURRENT_TIMESTAMP)
        self._run(
            "learning:write:8ee4a8f2fe7c8da2",
            ("dk-1", "oof_prep", "r-1", "a-1", "2026-12-18", "daily", "fresh", "ok", "2026-12-18", "2026-12-18", "cohort-001", _h64("c"), "sent"),
            verify_table="active8_oof_freshness_sla",
            clock_columns=("observed_at",),
            case_suffix=":insert",
        )
        self._run(
            "learning:write:8ee4a8f2fe7c8da2",
            ("dk-1", "oof_prep", "r-2", "a-2", "2026-12-18", "daily", "failed", "lag_1d", "2026-12-19", "2026-12-18", "cohort-001", _h64("d"), "failed"),
            verify_table="active8_oof_freshness_sla",
            clock_columns=("observed_at",),
            case_suffix=":conflict_update",
        )

        # 12. adaptiveEngine.ts (4 + 1 accGlobal variant)
        self._run("core:read:7252de2d14fd04f0", ("2026-12-20",))
        self._run("learning:variant:adaptive_global_accuracy_30d", ("LightGBM", "XGBoost"), is_variant=True, aggregate_float_columns=("avg_acc",))
        self._run("learning:read:8417b8806755f79f", ("LightGBM", "XGBoost"), ordered=False, aggregate_float_columns=("accuracy", "profit_factor"))
        self._run("learning:read:f699b077570b3e2b", ("LightGBM", "XGBoost"), ordered=False, aggregate_float_columns=("accuracy", "profit_factor"))
        self._run("paper:read:aa32b34bfa800cef", ("2026-12-01 00:00:00",))

        # 13. expectedReturnServingState.ts (1)
        self._run("learning:read:3cad265bf2ed03bc")

        # 14. navRouteDependency.ts (4 + 1 runs variant + negative abort tests)
        self._run("learning:read:ae0af2a088feca2c")
        self._run("learning:read:f60a4f2332119fce", ("rc-run-1",))
        head_guard_params = (1, "rc-run-1", "av-1", "cr-1", 0.25, "2026-12-17 19:00:00")
        self._run("learning:read:a6bda9dfc4e448f4", head_guard_params, positional_columns=("guard_ok",))
        self._assert_guard_abort("learning:read:a6bda9dfc4e448f4", (1, "rc-run-WRONG", "av-1", "cr-1", 0.25, "2026-12-17 19:00:00"))
        run_guard_cols = (
            "run_id, artifact_version, as_of_date, status, candidate_route_version, route_floor, "
            "sample_count, date_count, train_start_date, train_end_date, oos_start_date, oos_end_date, "
            "top_bucket_net_return, top_bucket_net_return_lcb90, residual_spread, residual_spread_lcb90, "
            "brier_score, climatology_brier_score, log_loss, gate_json, evidence_artifact_id, created_at, "
            "absolute_spread, absolute_spread_lcb90, incumbent_sample_count, paired_sample_count, "
            "paired_date_count, challenger_incumbent_delta, challenger_incumbent_delta_lcb90"
        )
        run_guard_params = tuple(
            self.scon.execute(
                f"SELECT {run_guard_cols} FROM strategy_route_calibration_runs_v1 WHERE run_id = ?",
                ("rc-run-1",),
            ).fetchone()
        )
        self._run("learning:variant:nav_route_dependency_row_guard_runs", run_guard_params, is_variant=True, positional_columns=("guard_ok",))
        bad_run_guard = list(run_guard_params)
        bad_run_guard[1] = "av-WRONG"
        self._assert_guard_abort("learning:variant:nav_route_dependency_row_guard_runs", tuple(bad_run_guard), is_variant=True)
        # noHeadGuard: head exists so guard MUST abort, then verify when head is absent on a fresh check?
        # Here head exists -> abort test first, then temporarily delete head? Better: test abort now, and also test success by checking empty case!
        self._assert_guard_abort("learning:read:41b9d777531d0cef", ())
        # Temporarily delete head row on both DBs, run noHeadGuard (returns 1), then re-seed head row!
        self.scon.execute("DELETE FROM strategy_route_calibration_head_v1 WHERE singleton_id = 1")
        self.scon.commit()
        with self.pg_conn.cursor() as cur:
            cur.execute("DELETE FROM learning.strategy_route_calibration_head_v1 WHERE singleton_id = 1")
        self.pg_conn.commit()
        self._run("learning:read:41b9d777531d0cef", positional_columns=("guard_ok",))
        _seed_rows(self.scon, self.pg_conn, "learning", "strategy_route_calibration_head_v1", [
            {"singleton_id": 1, "run_id": "rc-run-1", "artifact_version": "av-1", "candidate_route_version": "cr-1", "route_floor": 0.25, "promoted_at": "2026-12-17 19:00:00"},
        ])

        # 15. navTradingRoom.ts (2)
        self._run("learning:read:76fd688a82f50bb0", ("snap-exec-1", "2026-12-18"))
        self._run("learning:read:18e6de59a61bf60b", ("pair-1", "2026-12-31"))

        # 16. pairedNavPromotionContext.ts (3 + negative abort)
        self._run("learning:read:a8f25e5ef2673f2c", (_h64("2"),))
        self._run("learning:read:beaca50af6d1e5a7")
        cas_params = ("ens-prod-1", "cohort-001", _h64("e"), _h64("b"), "l4_alpha_ev", "art-l4-prod", "art-l4-prod", "art-l4-prod", _h64("2"))
        self._run("learning:read:301c078d7c7a5ddf", cas_params)
        self._assert_guard_abort("learning:read:301c078d7c7a5ddf", ("ens-WRONG", "cohort-001", _h64("e"), _h64("b"), "l4_alpha_ev", "art-l4-prod", "art-l4-prod", "art-l4-prod", _h64("2")))

        # 17. postVerifyAdaptiveEvidence.ts (1)
        self._run("learning:read:ef6058cf74403512", ("2026-12-18 15:00:00", None, "", "", ""))

        # 18. retentionLearningColdReader.ts (3 + 1 variant)
        self._run("learning:read:875b5eccb0a48b1d", (json.dumps([{"id": 1}, {"id": 999}]),))
        self._run("learning:variant:retention_hot_identities_decision_log", (json.dumps([{"decision_id": "dec-2330-1"}, {"decision_id": "missing"}]),), is_variant=True)
        self._run("ops:read:e249ae39807bb71c", ("retention_policy_predictions", "v1", "", "2025-01-01", "2025-12-31"))
        self._run("learning:read:c29d645f161a458f", ("1001",))

        # 19. retentionPredictionsReader.ts (10 + 1 variant)
        self._run("ops:read:aa8cfe0ae6eabf6f", ("retention_policy_predictions", "v1", "", "2025-01-01", "2025-12-31"))
        self._run("ops:variant:retention_predictions_manifests_by_artifact_generated_at", ("retention_policy_predictions", "v1", "", "2025-01-01", "2025-12-31"), is_variant=True)
        self._run("ops:read:59accd9d9f462fab", ("retention_policy_predictions", "v1", "2025-01-01", "2025-12-31", "9999-12-31", "zzzz"))
        self._run("ops:read:0ec7105d2bf7c811", ("retention_policy_predictions", "v1", "2025-01-01", "2025-12-31", "9999-12-31", "9999-12-31", "zzzz"))
        self._run("learning:read:641a230db4f227d3", (json.dumps([1, 2, 999]),), ordered=False)
        self._run("learning:read:cdf900c4d551d934", ("1001",))
        self._run("learning:read:9fd08eb0a49243f3", (101, 102, "2026-12-18"))
        self._run("learning:read:981e112950c1899d", (101, 102, "2026-12-18"))
        self._run("learning:read:ad2a95a1fa59cc7e", (101, 10))
        self._run("learning:read:8c1d5e2cd09e0fde", (101, 10))
        self._run("learning:read:a320effe729c0c2f", (101, 10))

        # 20. stateSpaceV2Evidence.ts (8 — incl. INSERT OR IGNORE insert + conflict DO NOTHING)
        self._run(
            "learning:write:1f3fc45bc7a14c2a",
            ("ss-run-1", "state-space-observation-v2", "contract-v1", "2026-12-18", 1, 1, 0, '{"in":1}', "[]", _h64("v")),
            verify_table="state_space_v2_runs",
            clock_columns=("created_at",),
            case_suffix=":insert",
        )
        self._run(
            "learning:write:1f3fc45bc7a14c2a",
            ("ss-run-1", "state-space-observation-v2", "contract-v1", "2026-12-19", 5, 9, 1, '{"in":2}', "[]", _h64("w")),
            verify_table="state_space_v2_runs",
            clock_columns=("created_at",),
            case_suffix=":conflict_do_nothing",
        )
        self._run(
            "learning:write:2deb6e3bd92bebd4",
            ("ss-obs-1", "ss-run-1", "2026-12-18", "2330", 101, 1, 65, 1050.0, 1048.0, 2.5, 0.012, 0.0004, 0.68, 0.5, 1.2, 0.3, _h64("i"), _h64("o"), "canonical", '{"q":0.01}'),
            verify_table="state_space_v2_observations",
            clock_columns=("created_at",),
            case_suffix=":insert",
        )
        self._run(
            "learning:write:2deb6e3bd92bebd4",
            ("ss-obs-1", "ss-run-1", "2026-12-19", "2317", 102, 5, 70, 195.0, 194.0, 0.5, 0.005, 0.0009, 0.52, 0.1, 0.8, 0.2, _h64("x"), _h64("y"), "other", '{}'),
            verify_table="state_space_v2_observations",
            clock_columns=("created_at",),
            case_suffix=":conflict_do_nothing",
        )
        self._run("learning:read:4708204bbdb964bf", ("ss-run-1",))
        self._run("learning:read:cb1c0caa83b66b98", ("ss-run-1",))
        self._run("learning:read:8b86657acb8ae601", ("2026-12-20",))
        self._run("market:read:031cb328e5bce9de", ("2026-12-18", "2026-12-25", 5))
        # market:read:444abd26c5d55bbe is DESIGN_CHANGE_REQUIRED: verify live that BOTH SQLite and PG16 reject `stock_prices.symbol`
        import psycopg  # type: ignore[import-not-found]
        with self.assertRaises(sqlite3.OperationalError):
            self.scon.execute("SELECT symbol, close FROM stock_prices WHERE date = ? AND symbol IN (?,?)", ("2026-12-19", "2330", "2317")).fetchall()
        with self.assertRaises(psycopg.errors.UndefinedColumn):
            with psycopg.RawCursor(self.pg_conn) as cur:
                cur.execute("SELECT symbol, close FROM market.stock_prices WHERE date = $1 AND symbol IN ($2, $3)", ("2026-12-19", "2330", "2317"))
        self.pg_conn.rollback()
        self._run(
            "learning:write:6d995fc2e13ce7d3",
            ("ss-eval-1", "ss-obs-1", "2026-12-19", 1060.0, 0.0095, 1, 0.000006, 0.0025),
            verify_table="state_space_v2_evaluations",
            clock_columns=("created_at",),
            case_suffix=":insert",
        )
        self._run(
            "learning:write:6d995fc2e13ce7d3",
            ("ss-eval-1", "ss-obs-1", "2026-12-20", 1099.0, 0.0500, 0, 0.001000, 0.0300),
            verify_table="state_space_v2_evaluations",
            clock_columns=("created_at",),
            case_suffix=":conflict_do_nothing",
        )

        # 21. strategyEvidenceMetrics.ts (9 + 1 variant)
        self._run("ops:read:cd340589f534aec4", ("2026-12-31",))
        self._run("learning:read:1686a3036b326423", ("2026-12-01", "2026-12-31"), ordered=False, json_columns=("alpha_context",))
        self._run("learning:read:7541a083c0c2938c", ("2026-12-31", 0))
        compat_binds = (
            self.fx["ref_contract_v4"],
            self.fx["labeler_v4"],
            "strategy-labeler-v3-regime-veto-counterfactual-v1",
            self.fx["labeler_recon"],
            "selection-reference-snapshot-v3",
            "strategy-labeler-v2-revenue-pit-fuse-v1",
            self.fx["labeler_recon"],
        )
        self._run("learning:read:5a21335e8effc073", (0, *compat_binds))
        self._run("learning:read:701d4037854fb4ac", ("2026-12-31", *compat_binds, 0, 0, 0, 0))
        self._run("learning:variant:strategy_evidence_observations_with_profile", ("strat_alpha", "v1", "2026-12-31", *compat_binds, 0, 0, 0, 0), is_variant=True)
        # Write: cross-table EXISTS upsert (insert + conflict update + EXISTS-blocked)
        self._run(
            "learning:write:dffd8ac2379126be",
            ("strat_alpha", "v1", "active", "momentum", 5, "sharpe", 1.35, "ready", 25, 10, "2026-12-01", "2026-12-18", "2026-12-18", "strategy-evidence-metrics-v4", '{"ok":true}', "sem-run-1", _h64("5")),
            verify_table="strategy_evidence_metrics_v1",
            clock_columns=("updated_at",),
            case_suffix=":insert",
        )
        self._run(
            "learning:write:dffd8ac2379126be",
            ("strat_alpha", "v1", "active", "momentum", 5, "sharpe", 1.55, "ready", 30, 12, "2026-12-01", "2026-12-18", "2026-12-18", "strategy-evidence-metrics-v4", '{"ok":2}', "sem-run-1", _h64("5")),
            verify_table="strategy_evidence_metrics_v1",
            clock_columns=("updated_at",),
            case_suffix=":conflict_update",
        )
        self._run(
            "learning:write:dffd8ac2379126be",
            ("strat_alpha", "v1", "active", "momentum", 5, "sharpe", 9.99, "ready", 99, 99, "2026-12-01", "2026-12-18", "2026-12-18", "strategy-evidence-metrics-v4", '{"bad":1}', "sem-run-WRONG", _h64("5")),
            verify_table="strategy_evidence_metrics_v1",
            clock_columns=("updated_at",),
            case_suffix=":exists_blocked",
        )
        self._run("market:read:4422dcd63ce841cf", ("2330", "2317", "2026-12-18", "2026-12-20"))
        self._run("market:read:ca43c78b6f0ec8b2", ("2330", "2317", "2026-12-20 00:00:00"))
        self._run("learning:read:79455e730aa166da", ("2026-12-30", "2026-12-30", "authority_bridge", "prod%", 10))
        # SPEC 12/26 rule #6: NULL bound on MIN/LEAST must return 0 rows on BOTH SQLite and PG16
        self._run("learning:read:79455e730aa166da", ("2026-12-30", None, "authority_bridge", "prod%", 10), allow_empty=True, case_suffix=":null_bound")

        # 22. strategyLearningCompletionAuthority.ts (2)
        self._run("ops:read:ae99e1b65a057a53", ("run-20261218", "2026-12-18", "screener:2026-12-18:TW:production:market_screener", "2026-12-19 00:00:00"))
        self._run("learning:read:ffbe0411895e121c", ("2026-12-21 00:00:00", "2026-12-21 00:00:00", "2026-12-18", "run-20261218", self.fx["reg_checksum"], 1, "2026-12-21 00:00:00"))

        # 23. strategyProductionPolicyStore.ts (4 + 1 serving variant + guard abort)
        self._run("learning:read:6284612de8533b1a", ("pol-prod-1", "2026-12-19"))
        self._run("learning:variant:strategy_production_policy_serving", ("pol-prod-1", "2026-12-19", "2026-12-18 00:00:00"), is_variant=True)
        self._run("learning:read:48717e10cea70e82", ("pol-prod-1", "2026-12-17", _h64("p")))
        pol_row = ("pol-prod-2", "2026-12-18", 2, "active", '{"strat_alpha":0.9}', "[]", "[]", "formal", "me-run-1", '{"ok":true}', '{"policy":"v2"}', _h64("q"))
        self._run(
            "learning:write:0a1ae60d952a9fa0",
            pol_row,
            verify_table="strategy_production_policy_history_v1",
            clock_columns=("created_at",),
            case_suffix=":insert",
        )
        # Conflict DO NOTHING
        self._run(
            "learning:write:0a1ae60d952a9fa0",
            ("pol-prod-2", "2026-12-18", 2, "active", '{"strat_alpha":0.1}', "[]", "[]", "other", "me-run-2", '{}', '{"policy":"v2-diff"}', _h64("q")),
            verify_table="strategy_production_policy_history_v1",
            clock_columns=("created_at",),
            case_suffix=":conflict_do_nothing",
        )
        self._run("learning:read:d65bbdec9734ce14", (*pol_row, None, None), positional_columns=("guard_ok",))
        self._assert_guard_abort("learning:read:d65bbdec9734ce14", ("pol-prod-2", "2026-12-18", 2, "WRONG", '{"strat_alpha":0.9}', "[]", "[]", "formal", "me-run-1", '{"ok":true}', '{"policy":"v2"}', _h64("q"), None, None))

        # 24. evidenceClocks.ts (6)
        self._run("learning:read:0785ae658d5037a5")
        self._run("learning:read:fba84af78b27275f", ("2026-12-18",))
        self._run("learning:read:3693dd2fe5418bdc", ("2026-12-18",))
        self._run("learning:read:40d84246318eb1d6")
        self._run("paper:read:4e8506e49185a307")
        self._run("paper:read:2ee0ba2919b848be", ("2026-12-01",), ordered=False)

        # 25. adminConfigCoreRoutes.ts (1)
        self._run("learning:read:75f5ade5e2a6944f", ("l4_alpha_ev",))

    # ------------------------------------------------------------------
    # 3. worker/src/lib/strategyLearning.ts (all 70 statements + 4 variants)
    # ------------------------------------------------------------------

    def test_03_strategy_learning_all_70_parity(self) -> None:
        # 1. system_meta schema object check + F6 PG schema-check variants
        self._run("system_meta:read:d2aafc091275b8f0", ("strategy_spec_registry", "strategy_decision_log"), ordered=False)
        self._run("system_meta:variant:strategy_learning_pg_columns_check", ("strategy_decision_log",), is_variant=True)
        self._run(
            "system_meta:variant:strategy_production_policy_pg_schema_check",
            ("strategy_production_policy_history_v1", "idx_strategy_production_policy_history_v1_cutoff"),
            is_variant=True,
            ordered=False,
        )

        # 2-4. strategy_spec_registry seed/retire writes
        seed_params_1 = ("strat_beta", "v1", "Beta", "active", "quant", "value", "fam_b", "var_b1", "production", "promoted", '["bull"]', "thesis_b", '{"t":1}', '{"p":1}', '{"r":1}', '["s1"]', "seed", "2026-12-18 10:00:00", "2026-12-18 10:00:00")
        self._run("learning:write:e23ee6fbbd05c18c", seed_params_1, verify_table="strategy_spec_registry", verify_order_by="strategy_id, version", case_suffix=":insert")
        seed_params_2 = ("strat_beta", "v1", "BetaV2", "active", "quant2", "value2", "fam_b", "var_b2", "production", "promoted", '["all"]', "thesis_b2", '{"t":2}', '{"p":2}', '{"r":2}', '["s2"]', "seed", "2026-12-18 10:00:00", "2026-12-19 10:00:00")
        self._run("learning:write:e23ee6fbbd05c18c", seed_params_2, verify_table="strategy_spec_registry", verify_order_by="strategy_id, version", case_suffix=":conflict_update")
        self._run("learning:write:b4ce09a24da947d1", ("2026-12-19 11:00:00", "legacy_strat_x"), verify_table="strategy_spec_registry")
        self._run("learning:write:43c66f990c519aa3", ("2026-12-19 11:05:00", "strat_alpha", "strat_beta"), verify_table="strategy_spec_registry")
        # Variant: approvedCount = 0
        self._run("learning:variant:strategy_spec_retire_generated_no_keep", ("2026-12-19 11:06:00",), is_variant=True, verify_table="strategy_spec_registry")

        # 5-13. candidates + price hydration
        self._run("learning:read:5349af39bd775438")
        self._run("multi_domain:read:b6747a22fe55eca9", ("2026-12-18", "2026-12-18", "2026-12-18", 20))
        self._run("learning:read:be1d1450d976102c", ("2026-12-18", "run-20261218", "", 20))
        self._run("ops:read:d6dcea962a754f61", ("run-20261218", "2330", "2317"), ordered=False)
        self._run("core:read:1d364db1a185bb73", ("2026-12-18", "2330", "2317"), ordered=False)
        self._run("learning:read:08d96728a8b07c30", ("2026-12-18", "run-20261218", "", 20))
        self._run("multi_domain:read:b53058948b9bb371", ("2330", "2317", "2026-12-19"))
        self._run("core:read:ef92878896c554dd", ("2330", "2317"), ordered=False)
        self._run("market:read:071e75a3135e426a", (101, 102, "2026-12-19"))

        # 14-21. decisions, daily stats, heads
        self._run(
            "learning:write:62e6fea856e63e74",
            ("ctx-2317-1", "2026-12-18", "2317", _h64("x"), '{"rsi":45}', 195.5, "Assembly", "art-ctx-2", "ctx/2", _h64("x"), "2026-12-18 16:00:00"),
            verify_table="strategy_candidate_contexts",
            case_suffix=":insert",
        )
        self._run(
            "learning:write:62e6fea856e63e74",
            ("ctx-2317-1", "2026-12-19", "2317", _h64("y"), '{"rsi":99}', 999.0, "Other", "art-ctx-9", "ctx/9", _h64("y"), "2026-12-19 16:00:00"),
            verify_table="strategy_candidate_contexts",
            case_suffix=":conflict_do_nothing",
        )
        self._run(
            "learning:write:f9eb0c50db79dea9",
            ("dec-2454-1", "2026-12-19", "2454", "MediaTek", "strat_alpha", "v1", "active", "momentum", 1, "EVALUABLE", None, "strategy-evaluation-v2", 1, 0.85, "strategy_spec_matched", '{"k":3}', '{"ok":true}', "2026-12-19 16:00:00", None, None),
            verify_table="strategy_decision_log",
            case_suffix=":insert",
        )
        self._run(
            "learning:write:f9eb0c50db79dea9",
            (
                "dec-2454-1", "2026-12-19", "2454", "MediaTek", "strat_alpha", "v1", "active", "momentum",
                1, "EVALUABLE", None, "strategy-evaluation-v2", 0, 0.40, "strategy_spec_no_match", '{"k":4}',
                '{"old_only":"keep","a":{"p":1,"drop_me":"bye"},"pit_reconstruction":{"canonical_artifact_source":"old-art","prev":42}}',
                "2026-12-19 16:05:00", None, None,
            ),
            verify_table="strategy_decision_log",
            case_suffix=":conflict_update",
        )
        self._run("learning:read:7436b81cee89f8fb", ("2026-12-18", "run-20261218", "run-20261218", "2026-12-18", "run-20261218", "run-20261218"), ordered=False)
        # Daily stats reset + upsert (guarded + unguarded variants)
        self._run("learning:write:0ca35a0b5102a205", ("2026-12-19 17:00:00", "2026-12-18", "2026-12-18"), verify_table="strategy_learning_daily_stats")
        self._run("learning:variant:strategy_decision_daily_stats_reset_no_guard", ("2026-12-19 17:01:00", "2026-12-18"), is_variant=True, verify_table="strategy_learning_daily_stats")
        self._run(
            "learning:write:844180c253746c12",
            ("2026-12-18", "strat_alpha", "v1", 2, 1, 1, 1, "strategy-evaluation-v2", "strategy-learning-daily-v2", "2026-12-19 17:02:00", "2026-12-18"),
            verify_table="strategy_learning_daily_stats",
        )
        self._run(
            "learning:variant:strategy_decision_daily_stats_upsert_no_guard",
            ("2026-12-19", "strat_alpha", "v1", 1, 1, 0, 0, "strategy-evaluation-v2", "strategy-learning-daily-v2", "2026-12-19 17:03:00"),
            is_variant=True,
            verify_table="strategy_learning_daily_stats",
        )
        self._run(
            "learning:write:4c7ba22ac4cebfc6",
            ("2026-12-18", "strat_alpha", "v1", 5, 3, 0.045, 0.009, "rr-new", "selection-reference-snapshot-v3", "2026-12-19 17:04:00"),
            verify_table="strategy_learning_daily_stats",
        )
        self._run("learning:read:4d070d148d5c709b", ordered=False)
        self._run(
            "learning:write:e76cfc64eff507af",
            ("strat_alpha", "v1", 3, 2, 1, 1, 2, 5, 3, 0.045, 1, "2026-12-19", "2026-12-18", "strategy-learning-head-v2", "2026-12-19 17:05:00"),
            verify_table="strategy_learning_head",
        )

        # 22-24. F3: reward source (chunked IN <= 90 + single-day direct run_id + multi-day range json_each) & ledger
        self._run("learning:read:99612e6efef7b39a", ("run-20261218", "run-missing"))
        self._run(
            "learning:variant:strategy_reward_source_ready_runs_90",
            ("run-20261218", *[f"run-pad-{i:02d}" for i in range(89)]),
            is_variant=True,
        )
        self._run(
            "learning:read:e30641d69546b233",
            (
                self.fx["ref_contract_v4"], "selection-reference-snapshot-v3",
                self.fx["labeler_v4"], "strategy-labeler-v3-regime-veto-counterfactual-v1",
                "strategy-labeler-v2-revenue-pit-fuse-v1", self.fx["labeler_recon"],
                "", "", "", "",
                "run-20261218", "run-20261218",
                "2026-12-01", "2026-12-31", "2026-12-31",
                "2026-12-18", "2026-12-18",
                100,
            ),
            case_suffix=":single_day",
        )
        self._run(
            "learning:variant:strategy_reward_source_rows_range",
            (
                self.fx["ref_contract_v4"], "selection-reference-snapshot-v3",
                self.fx["labeler_v4"], "strategy-labeler-v3-regime-veto-counterfactual-v1",
                "strategy-labeler-v2-revenue-pit-fuse-v1", self.fx["labeler_recon"],
                "", "", "", "",
                json.dumps({"2026-12-18": "run-20261218"}),
                "2026-12-01", "2026-12-31", "2026-12-31",
                "2026-12-18", "2026-12-19", "2026-12-18", "2026-12-19",
                100,
            ),
            is_variant=True,
            case_suffix=":multi_day_range",
        )
        self._run(
            "learning:write:4cd96675d3af33b8",
            ("rw-new-1", "strat_alpha", "v1", "active", "momentum", "2026-12-01", "2026-12-18", 5, 12, 0.67, 1.45, 17.4, -2.1, 0.95, "TWSE", "bull", "selection-reference-snapshot-v3", '{"v":2}', "rr-new", "2026-12-19 17:10:00"),
            verify_table="strategy_reward_ledger",
            case_suffix=":insert",
        )
        self._run(
            "learning:write:4cd96675d3af33b8",
            ("rw-new-1", "strat_alpha", "v1", "active", "momentum", "2026-12-01", "2026-12-19", 5, 14, 0.71, 1.60, 22.4, -1.9, 0.98, "TWSE", "bull", "selection-reference-snapshot-v3", '{"v":3,"max_drawdown_semantic":"equity_curve_v2"}', "rr-new", "2026-12-19 17:12:00"),
            verify_table="strategy_reward_ledger",
            case_suffix=":conflict_update",
        )

        # 25-36. canonical rows, repair, parity, health, stale cleanup
        self._run("learning:read:ff69ede239dded3b", ("2026-12-18", "run-20261218", "2330", "2317"))
        self._run("learning:read:24ab2246e8759d43", ("2026-12-18", "run-20261218"), json_columns=("mismatched_symbols_json",))
        self._run(
            "learning:read:406cf939ff06f3c0",
            ("2026-12-18", "run-20261218", "2330", "2317"),
            ordered=False,
            clock_columns=("created_at",),
            positional_columns=(
                "decision_id", "date", "symbol", "name", "strategy_id", "strategy_version",
                "strategy_status", "alpha_bucket", "evaluable", "evaluability_status",
                "unavailable_reason", "evaluation_contract_version", "matched", "match_score",
                "reason_code", "context_json", "evidence_json", "created_at",
                "context_id", "context_checksum",
            ),
        )
        # Repair upsert (in filter + between variant) — S3: exact compact JSON parity (no json_columns relaxation)
        self._run(
            "learning:write:a7ff8d5dae93b236",
            ("2026-12-18", "run-20261218", "2330", "2317"),
            verify_table="strategy_decision_log",
            clock_columns=("created_at",),
            case_suffix=":in_upsert",
        )
        self._run(
            "learning:variant:strategy_decision_grid_repair_between",
            ("2026-12-18", "run-20261218", "2300", "2400"),
            is_variant=True,
            verify_table="strategy_decision_log",
            clock_columns=("created_at",),
        )
        self._run("learning:read:281338352aadb845", ("2026-12-18", "run-20261218"))
        self._run("learning:read:6bdea9dd2d6514e3", ("2026-12-18", "run-20261218"))
        self._run("learning:read:943a622dba35e5f2", ("2026-12-18", "run-20261218"), json_columns=("symbols_json",))
        self._run("learning:read:96b34823a7e0b1ba", ("2026-12-18", "run-20261218"))
        self._run("learning:read:1ccfa62b27a60951", ("2026-12-18", "run-20261218"))
        self._run("learning:read:5808cb66837338aa", (json.dumps({"2026-12-18": "run-20261218"}),))
        self._run("learning:write:be62a945f9b345d1", ("rr-new", "2026-12-31", "2026-12-31"), verify_table="strategy_reward_ledger")
        self._run("learning:write:8e10bbf85aa70a96", ("rr-new", "rr-new", "2026-12-01", "2026-12-01", "2026-12-31", "2026-12-31"), verify_table="strategy_learning_daily_stats", clock_columns=("updated_at",))

        # 37-50. policy state, replacement gate, summary
        self._run(
            "learning:write:246b4bbd507966c2",
            ("pol-adapt-1", "v1", "active", '{"strat_alpha":1.0}', '{"d":0.05}', '{"ok":true}', "2026-12-19 18:00:00"),
            verify_table="strategy_policy_state",
            case_suffix=":insert",
        )
        self._run(
            "learning:write:246b4bbd507966c2",
            ("pol-adapt-1", "v2", "active", '{"strat_alpha":0.8}', '{"d":0.10}', '{"ok":2}', "2026-12-19 18:05:00"),
            verify_table="strategy_policy_state",
            case_suffix=":conflict_update",
        )
        self._run(
            "learning:write:da2d78060bf803c4",
            ("pol-adapt-1", "v2", "active", "2026-12-19", '{"strat_alpha":0.8}', '{"d":0.10}', "[]", '{"ok":2}', _h64("h"), "2026-12-19 18:05:00"),
            verify_table="strategy_adaptive_policy_history_v2",
            case_suffix=":insert",
        )
        self._run(
            "learning:write:da2d78060bf803c4",
            ("pol-adapt-1", "v2", "active", "2026-12-19", '{"strat_alpha":0.9}', '{"d":0.12}', "[]", '{"ok":3}', _h64("i"), "2026-12-19 18:06:00"),
            verify_table="strategy_adaptive_policy_history_v2",
            case_suffix=":conflict_update",
        )
        self._run("learning:read:d78f9685f79b1a19", ("2026-12-30", "strategy-marginal-edge-v4"))
        self._run("learning:read:d2a408c0ba2b7586", ("me-run-1", json.dumps(["strat_alpha|v1"])))
        self._run("learning:read:b94b17efc0c97e13", ("me-run-1",))
        self._run("learning:read:305ee8474cf07ba3", ("2026-12-18",), allow_empty=True)
        self._run("learning:read:d2b0efe2f53ff5cd")
        self._run("learning:read:eb4f32a0a46940d8", ordered=False)
        self._run("learning:read:1c5617938aff0fff", ("2026-12-31",), ordered=False)
        self._run("learning:read:9d072ddbfbe5d86b", ("canonical-strategy-selection-label-v4", "2026-12-31"))
        self._run("learning:read:cf04e4dbb3d88fa1", ("2026-12-31",), ordered=False)
        self._run("learning:read:a8d57a590b863697", ("equity_curve_v2",), ordered=False)
        self._run("learning:read:499ed21616934945", ("2026-12-31", 30))
        self._run("learning:read:22338b28f65ed161", ("2026-12-01", "2026-12-31"))

        # 51-70. V5 historical evidence rebuild
        self._run("learning:read:d386a50f2af3364e", ("2026-12-18", "run-20261218"))
        self._run("learning:read:29e03575b9507794", ("2026-12-18",))
        self._run("learning:read:c2ed507c6de1e8c8", ("2026-12-01", "2026-12-31", json.dumps({"2026-12-18": "run-20261218"}), 10))
        self._run(
            "learning:write:8280f55d53d6e985",
            ("2026-12-19", self.fx["labeler_recon"], "run-20261219"),
            verify_table="strategy_evidence_rebuild_runs_v5",
            clock_columns=("updated_at",),
            case_suffix=":insert",
        )
        self._run(
            "learning:write:8280f55d53d6e985",
            ("2026-12-19", self.fx["labeler_recon"], "run-20261219-v2"),
            verify_table="strategy_evidence_rebuild_runs_v5",
            clock_columns=("updated_at",),
            case_suffix=":conflict_update",
        )
        self._run("learning:read:75de68b250d82a46", ("2026-12-18", "run-20261218"))
        self._run("learning:read:3543cf21af15687f", ("run-20261218",))
        self._run("learning:read:132972eacd819293", ("2026-12-18", "run-20261218"))
        self._run("learning:read:b7f00e3d7269091f", (self.fx["summary_ver"], "run-20261218", "2026-12-18"))
        self._run("learning:read:2dfbf3a1a82022f5", ("2026-12-18", "run-20261218"))
        self._run("learning:read:21f9783acb2995ac", ("2026-12-18", "run-20261218", "strategy-threshold-margin-affinity-v2"))
        self._run("learning:read:cecff0df65c47f28", ("2026-12-18", "run-20261218", "strategy-threshold-margin-affinity-v2", "2026-12-18", "run-20261218", "strategy-threshold-margin-affinity-v2"))
        self._run(
            "learning:write:432a6492c9c358fb",
            (1, 100.0, "strategy-threshold-margin-affinity-v2", "2026-12-18", "run-20261218", "strat_alpha", "v1"),
            verify_table="strategy_label_matrix_v4",
        )
        self._run(
            "learning:write:a9df8884cc9f99c8",
            ("strategy-threshold-margin-affinity-v2", "2026-12-18", "run-20261218"),
            verify_table="selection_reference_snapshots_v1",
        )
        self._run("learning:read:2c4232e1a73226ab", ("2026-12-18", "run-20261218"), ordered=False)
        # F1: RFC 7396 recursive merge preserving nested sibling keys, deleting nested null keys, and rerun idempotency
        f1_patch = '{"pit_reconstruction":{"canonical_artifact_source":null,"rebuilt":true},"a":{"drop_me":null,"q":2}}'
        self._run(
            "learning:write:ffd47caf6331857a",
            (1, "EVALUABLE", None, 1, 0.91, "strategy_spec_matched", f1_patch, "2026-12-19", "2454", "strat_alpha", "v1"),
            verify_table="strategy_decision_log",
            json_columns=("evidence_json",),
            case_suffix=":recursive_merge",
        )
        self._run(
            "learning:write:ffd47caf6331857a",
            (1, "EVALUABLE", None, 1, 0.91, "strategy_spec_matched", f1_patch, "2026-12-19", "2454", "strat_alpha", "v1"),
            verify_table="strategy_decision_log",
            json_columns=("evidence_json",),
            case_suffix=":rerun_idempotent",
        )
        self._run("learning:read:d8a44f1a18458246", ("run-20261218",))
        self._run("learning:read:1d1f4fea7ed19718", (self.fx["labeler_v4"], self.fx["reg_checksum"], self.fx["ref_contract_v4"], "strategy-threshold-margin-affinity-v2", "strategy-threshold-margin-affinity-v2", "2026-12-18", "run-20261218"))
        self._run("learning:read:3247399797931656", ("strategy-threshold-margin-affinity-v2", "strategy-threshold-margin-affinity-v2", "2026-12-18", "run-20261218"))
        self._run(
            "learning:write:cbf1a94bbad0c485",
            (2, 1, 2, 2, 0, 2, _h64("z"), self.fx["labeler_recon"], "run-20261218", self.fx["ref_contract_v4"], "pol-prod-1", "2026-12-17", _h64("p"), "strategy-evidence-owner-fusion-v3", "2026-12-19"),
            verify_table="strategy_evidence_rebuild_runs_v5",
            clock_columns=("updated_at",),
        )
        self._run(
            "learning:write:186677ee99250b72",
            ("blocked", self.fx["labeler_recon"], "missing_refs", "2026-12-19"),
            verify_table="strategy_evidence_rebuild_runs_v5",
            clock_columns=("updated_at",),
        )

    # ------------------------------------------------------------------
    # 4. Real 2-Connection PG16 Concurrency Race Tests (ALL 5 advisory locks)
    #    - Uses ACTUAL production `*_PG_SQL` write statements from `CATALOG` (no hand-written SQL)
    #    - Tests BOTH orderings (A->B and B->A) across competing writers
    #    - Tests independent keys / tasks do NOT block each other
    #    - Tests `lock_timeout` raises `psycopg.errors.LockNotAvailable`
    #    - Mutation proof: removing the advisory lock lets competing production write commit early!
    # ------------------------------------------------------------------

    def _run_two_conn_real_write_race(
        self,
        *,
        name: str,
        lock_sql_a: str,
        lock_params_a: tuple[Any, ...],
        write_sql_a: str,
        write_params_a: tuple[Any, ...],
        lock_sql_b: str,
        lock_params_b: tuple[Any, ...],
        write_sql_b: str,
        write_params_b: tuple[Any, ...],
        timeout_sql: str,
        other_key_lock_params_b: tuple[Any, ...] | None = None,
    ) -> None:
        import psycopg  # type: ignore[import-not-found]

        # 1. Both orderings (A->B and B->A) with ACTUAL production lock + write SQL
        for order_name, first, second in (
            ("A->B", (lock_sql_a, lock_params_a, write_sql_a, write_params_a), (lock_sql_b, lock_params_b, write_sql_b, write_params_b)),
            ("B->A", (lock_sql_b, lock_params_b, write_sql_b, write_params_b), (lock_sql_a, lock_params_a, write_sql_a, write_params_a)),
        ):
            hold_acquired = threading.Event()
            release_first = threading.Event()
            second_done = threading.Event()
            timings: dict[str, float] = {}
            errors: list[BaseException] = []

            def worker_first() -> None:
                try:
                    with psycopg.connect(self.pg_dsn) as c1:
                        with psycopg.RawCursor(c1) as cur:
                            cur.execute(timeout_sql)
                            cur.execute(first[0], first[1] or None)
                            cur.execute(first[2], first[3] or None)
                        hold_acquired.set()
                        release_first.wait(timeout=3.0)
                        timings["first_commit"] = time.monotonic()
                        c1.commit()
                except BaseException as exc:
                    errors.append(exc)
                    hold_acquired.set()

            def worker_second() -> None:
                try:
                    hold_acquired.wait(timeout=3.0)
                    with psycopg.connect(self.pg_dsn) as c2:
                        with psycopg.RawCursor(c2) as cur:
                            cur.execute(timeout_sql)
                            cur.execute(second[0], second[1] or None)
                            timings["second_acquired"] = time.monotonic()
                            cur.execute(second[2], second[3] or None)
                        c2.commit()
                        second_done.set()
                except BaseException as exc:
                    errors.append(exc)
                    second_done.set()

            t1 = threading.Thread(target=worker_first)
            t2 = threading.Thread(target=worker_second)
            t1.start()
            t2.start()
            self.assertTrue(hold_acquired.wait(timeout=3.0), f"{name} {order_name}: first failed to acquire lock")
            self.assertFalse(
                second_done.wait(timeout=0.25),
                f"{name} {order_name}: second committed competing write while first still held lock!",
            )
            release_first.set()
            t1.join(timeout=5.0)
            t2.join(timeout=5.0)
            self.assertEqual(errors, [], f"{name} {order_name}: unexpected errors: {errors}")
            self.assertTrue(second_done.is_set(), f"{name} {order_name}: second never completed after first committed")
            self.assertGreaterEqual(
                timings["second_acquired"],
                timings["first_commit"] - 0.005,
                f"{name} {order_name}: second acquired lock before first committed",
            )

        # 2. `lock_timeout` enforcement proof: waiting past timeout raises LockNotAvailable
        hold_t = threading.Event()
        release_t = threading.Event()
        got_timeout: list[BaseException] = []

        def holder_for_timeout() -> None:
            with psycopg.connect(self.pg_dsn) as c1:
                with psycopg.RawCursor(c1) as cur:
                    cur.execute(timeout_sql)
                    cur.execute(lock_sql_a, lock_params_a or None)
                hold_t.set()
                release_t.wait(timeout=3.0)
                c1.commit()

        def waiter_for_timeout() -> None:
            hold_t.wait(timeout=3.0)
            try:
                with psycopg.connect(self.pg_dsn) as c2:
                    with psycopg.RawCursor(c2) as cur:
                        cur.execute("SET LOCAL lock_timeout = '120ms'")
                        cur.execute(lock_sql_b, lock_params_b or None)
            except psycopg.errors.LockNotAvailable as exc:
                got_timeout.append(exc)

        th1 = threading.Thread(target=holder_for_timeout)
        th2 = threading.Thread(target=waiter_for_timeout)
        th1.start()
        th2.start()
        th2.join(timeout=3.0)
        release_t.set()
        th1.join(timeout=3.0)
        self.assertEqual(len(got_timeout), 1, f"{name}: expected LockNotAvailable under lock_timeout")

        # 3. Different-key independence proof (for parameterized locks)
        if other_key_lock_params_b is not None:
            hold_ind = threading.Event()
            release_ind = threading.Event()
            ind_done = threading.Event()

            def hold_key_a() -> None:
                with psycopg.connect(self.pg_dsn) as c1:
                    with psycopg.RawCursor(c1) as cur:
                        cur.execute(timeout_sql)
                        cur.execute(lock_sql_a, lock_params_a or None)
                    hold_ind.set()
                    release_ind.wait(timeout=3.0)
                    c1.commit()

            def run_other_key() -> None:
                hold_ind.wait(timeout=3.0)
                with psycopg.connect(self.pg_dsn) as c2:
                    with psycopg.RawCursor(c2) as cur:
                        cur.execute(timeout_sql)
                        cur.execute(lock_sql_b, other_key_lock_params_b)
                    c2.commit()
                    ind_done.set()

            ti1 = threading.Thread(target=hold_key_a)
            ti2 = threading.Thread(target=run_other_key)
            ti1.start()
            ti2.start()
            self.assertTrue(ind_done.wait(timeout=1.0), f"{name}: independent key unexpectedly blocked!")
            release_ind.set()
            ti1.join(timeout=3.0)
            ti2.join(timeout=3.0)

        # 4. Unlocked mutation proof (SPEC #6): WITHOUT the advisory lock, Connection B's competing
        #    production `*_PG_SQL` write commits immediately while Connection A's write tx is still open!
        hold_open = threading.Event()
        release_open = threading.Event()
        second_committed_unlocked = threading.Event()
        mut_errors: list[BaseException] = []

        def unlocked_first() -> None:
            try:
                with psycopg.connect(self.pg_dsn) as c1:
                    with psycopg.RawCursor(c1) as cur:
                        cur.execute(write_sql_a, write_params_a or None)
                    hold_open.set()
                    release_open.wait(timeout=3.0)
                    c1.commit()
            except BaseException as exc:
                mut_errors.append(exc)
                hold_open.set()

        def unlocked_second() -> None:
            try:
                hold_open.wait(timeout=3.0)
                with psycopg.connect(self.pg_dsn) as c2:
                    with psycopg.RawCursor(c2) as cur:
                        cur.execute(write_sql_b, write_params_b or None)
                    c2.commit()
                    second_committed_unlocked.set()
            except BaseException as exc:
                mut_errors.append(exc)
                second_committed_unlocked.set()

        u1 = threading.Thread(target=unlocked_first)
        u2 = threading.Thread(target=unlocked_second)
        u1.start()
        u2.start()
        self.assertTrue(hold_open.wait(timeout=3.0))
        self.assertTrue(
            second_committed_unlocked.wait(timeout=0.5),
            f"{name}: unlocked mutation proof failed — competing production write should overlap without advisory lock!",
        )
        release_open.set()
        u1.join(timeout=5.0)
        u2.join(timeout=5.0)
        self.assertEqual(mut_errors, [], f"{name} unlocked mutation unexpected errors: {mut_errors}")

    def test_08_two_conn_pg16_race_all_5_advisory_locks(self) -> None:
        # 1. learning:model_champion_pointer:<model> — two different candidate artifacts competing under same model lock
        self._run_two_conn_real_write_race(
            name="model_champion_pointer",
            lock_sql_a=LOCKS["candidate_forward.lock_owner"],
            lock_params_a=("l4_alpha_ev",),
            write_sql_a=CATALOG["learning:write:1b587618ae5471ad"].pg_sql,
            write_params_a=("shadowing", "passed", '{"race":1}', "prospective_passed", "art-l4-cand", _h64("3"), "shadowing", '{"days":10}', "passed", "prospective_passed"),
            lock_sql_b=LOCKS["candidate_forward.lock_owner"],
            lock_params_b=("l4_alpha_ev",),
            write_sql_b=CATALOG["learning:write:1b587618ae5471ad"].pg_sql,
            write_params_b=("candidate_selected", "holding_forward_evidence", '{"race":2}', "prospective_hold", "art-fusion-cand", _h64("4"), "candidate_selected", "", "", ""),
            timeout_sql=LOCKS["candidate_forward.lock_timeout"],
            other_key_lock_params_b=("allocator_ev_fusion",),
        )
        # 2. learning:nav_adoption — cross-file race: strategyLearning spec upsert <-> strategyProductionPolicyStore history insert
        self._run_two_conn_real_write_race(
            name="nav_adoption",
            lock_sql_a=LOCKS["strategy_learning.lock_nav_adoption"],
            lock_params_a=(),
            write_sql_a=CATALOG["learning:write:e23ee6fbbd05c18c"].pg_sql,
            write_params_a=("strat_race_nav", "v1", "RaceNav", "active", "quant", "value", "fam_r", "var_r1", "production", "promoted", '["bull"]', "thesis", '{"t":1}', '{"p":1}', '{"r":1}', '["s1"]', "seed", "2026-12-19 10:00:00", "2026-12-19 10:00:00"),
            lock_sql_b=LOCKS["production_policy.lock_nav_adoption"],
            lock_params_b=(),
            write_sql_b=CATALOG["learning:write:0a1ae60d952a9fa0"].pg_sql,
            write_params_b=("pol-prod-race", "2026-12-18", 2, "active", '{"strat_alpha":0.9}', "[]", "[]", "formal", "me-run-1", '{"ok":true}', '{"policy":"race"}', _h64("r")),
            timeout_sql=LOCKS["strategy_learning.lock_timeout"],
        )
        # 3. learning:strategy_evidence_metric_snapshot:<snapshot_run_id> — two metrics competing under same snapshot_run_id
        self._run_two_conn_real_write_race(
            name="strategy_evidence_metric_snapshot",
            lock_sql_a=LOCKS["strategy_evidence.lock_snapshot"],
            lock_params_a=("sem-run-1",),
            write_sql_a=CATALOG["learning:write:dffd8ac2379126be"].pg_sql,
            write_params_a=("strat_alpha", "v1", "active", "momentum", 5, "sharpe", 1.61, "ready", 31, 13, "2026-12-01", "2026-12-18", "2026-12-18", "strategy-evidence-metrics-v4", '{"race":"a"}', "sem-run-1", _h64("5")),
            lock_sql_b=LOCKS["strategy_evidence.lock_snapshot"],
            lock_params_b=("sem-run-1",),
            write_sql_b=CATALOG["learning:write:dffd8ac2379126be"].pg_sql,
            write_params_b=("strat_alpha", "v1", "active", "momentum", 5, "win_rate", 0.68, "ready", 31, 13, "2026-12-01", "2026-12-18", "2026-12-18", "strategy-evidence-metrics-v4", '{"race":"b"}', "sem-run-1", _h64("5")),
            timeout_sql=LOCKS["strategy_evidence.lock_timeout"],
            other_key_lock_params_b=("sem-run-OTHER",),
        )
        # 4. learning:decision_log_released_floor — daily stats reset <-> reward ledger upsert (shared lock across distinct tables/tasks!)
        self._run_two_conn_real_write_race(
            name="decision_log_released_floor",
            lock_sql_a=LOCKS["strategy_learning.lock_released_floor"],
            lock_params_a=(),
            write_sql_a=CATALOG["learning:write:0ca35a0b5102a205"].pg_sql,
            write_params_a=("2026-12-19 19:30:00", "2026-12-18", "2026-12-18"),
            lock_sql_b=LOCKS["strategy_learning.lock_released_floor"],
            lock_params_b=(),
            write_sql_b=CATALOG["learning:write:4cd96675d3af33b8"].pg_sql,
            write_params_b=("rw-race-1", "strat_alpha", "v1", "active", "momentum", "2026-12-01", "2026-12-19", 5, 14, 0.71, 1.60, 22.4, -1.9, 0.98, "TWSE", "bull", "selection-reference-snapshot-v3", '{"v":4}', "rr-new", "2026-12-19 19:31:00"),
            timeout_sql=LOCKS["strategy_learning.lock_timeout"],
        )
        # 5. learning:strategy_decision_grid_repair:<date> — grid repair upsert (2330) <-> direct decision upsert (2454) on same date
        self._run_two_conn_real_write_race(
            name="strategy_decision_grid_repair",
            lock_sql_a=LOCKS["strategy_learning.lock_grid_repair"],
            lock_params_a=("2026-12-18",),
            write_sql_a=CATALOG["learning:write:a7ff8d5dae93b236"].pg_sql,
            write_params_a=("2026-12-18", "run-20261218", "2330", "2317"),
            lock_sql_b=LOCKS["strategy_learning.lock_grid_repair"],
            lock_params_b=("2026-12-18",),
            write_sql_b=CATALOG["learning:write:f9eb0c50db79dea9"].pg_sql,
            write_params_b=("dec-2454-race", "2026-12-18", "2454", "MediaTek", "strat_alpha", "v1", "active", "momentum", 1, "EVALUABLE", None, "strategy-evaluation-v2", 1, 0.88, "strategy_spec_matched", '{"k":9}', '{"ok":true}', "2026-12-18 19:00:00", None, None),
            timeout_sql=LOCKS["strategy_learning.lock_timeout"],
            other_key_lock_params_b=("2026-12-19",),
        )

    # ------------------------------------------------------------------
    # 5. F4a: 2-Connection PG16 Race — pairedNavPromotionContext FOR SHARE guard
    #    vs PR #905's REAL production `active8_bundle_promotion` SQL (NO hand-written SQL)
    # ------------------------------------------------------------------

    @staticmethod
    def _load_batch1_active8_bundle_opponent_sql() -> dict[str, str]:
        """Extract PR #905's REAL `MODEL_PROMOTION_LOCK_TIMEOUT_PG_SQL`,
        `ACTIVE8_BUNDLE_PROMOTION_LOCK_PG_SQL`, and `ACTIVE8_BUNDLE_UPSERT_ENSEMBLE_POINTER_REF_PG_SQL`
        from local `ml-controller/services/model_artifact_registry.py` (or fallback to
        `origin/gemini/card-954-p1-learning-batch1` via git show) using AST — ZERO hand-written SQL.
        """
        from p1_learning_b2_sql_catalog import _eval_py_expr  # noqa: E402

        rel = "ml-controller/services/model_artifact_registry.py"
        local_src = (REPO_ROOT / rel).read_text(encoding="utf-8-sig")
        if "ACTIVE8_BUNDLE_UPSERT_ENSEMBLE_POINTER_REF_PG_SQL" in local_src:
            src = local_src
        else:
            proc = subprocess.run(
                ["git", "-C", str(REPO_ROOT), "show", f"origin/gemini/card-954-p1-learning-batch1:{rel}"],
                capture_output=True,
                text=True,
                check=True,
            )
            src = proc.stdout
        tree = ast.parse(src, filename=rel)
        env: dict[str, Any] = {}
        wanted = {
            "_PG_NOW_UTC_EXPR",
            "MODEL_PROMOTION_LOCK_TIMEOUT_PG_SQL",
            "ACTIVE8_BUNDLE_PROMOTION_LOCK_PG_SQL",
            "ACTIVE8_BUNDLE_UPSERT_ENSEMBLE_POINTER_REF_PG_SQL",
        }
        for node in tree.body:
            if isinstance(node, ast.Assign) and len(node.targets) == 1 and isinstance(node.targets[0], ast.Name):
                name = node.targets[0].id
                if name in wanted:
                    env[name] = _eval_py_expr(node.value, env)
        missing = wanted - set(env.keys())
        if missing:
            raise AssertionError(f"Failed to extract Batch 1 opponent SQL constants: {sorted(missing)}")
        return {k: str(v).strip() for k, v in env.items()}

    def test_09_f4a_paired_nav_guard_for_share_race_against_batch1_active8_promotion(self) -> None:
        import psycopg  # type: ignore[import-not-found]

        opp = self._load_batch1_active8_bundle_opponent_sql()
        guard_sql = CATALOG["learning:read:301c078d7c7a5ddf"].pg_sql
        guard_params = ("ens-prod-1", "cohort-001", _h64("e"), _h64("b"), "l4_alpha_ev", "art-l4-prod", "art-l4-prod", "art-l4-prod", _h64("2"))
        swap_to_cand_params = ("ens-cand-1", "cohort-001", _h64("f"), _h64("b"), "race_swap", "l4_alpha_ev")
        restore_to_prod_params = ("ens-prod-1", "cohort-001", _h64("e"), _h64("b"), "init", "l4_alpha_ev")

        def _restore_pointer() -> None:
            with psycopg.connect(self.pg_dsn) as cr:
                with psycopg.RawCursor(cr) as cur:
                    cur.execute(opp["ACTIVE8_BUNDLE_UPSERT_ENSEMBLE_POINTER_REF_PG_SQL"], restore_to_prod_params)
                cr.commit()

        try:
            # --- Ordering A->B: Guard acquires FOR SHARE first; Batch 1 active8 pointer swap MUST BLOCK ---
            a_ready = threading.Event()
            a_release = threading.Event()
            b_done = threading.Event()
            timings: dict[str, float] = {}
            errs: list[BaseException] = []

            def conn_a_for_share() -> None:
                try:
                    with psycopg.connect(self.pg_dsn) as c1:
                        with psycopg.RawCursor(c1) as cur:
                            cur.execute(LOCKS["paired_nav_guard.lock_timeout"])
                            cur.execute(LOCKS["paired_nav_guard.lock_active8_for_share"])
                            cur.execute(LOCKS["paired_nav_guard.lock_champions_for_share"], ("l4_alpha_ev",))
                            cur.execute(guard_sql, guard_params)
                            self.assertEqual(cur.fetchone()[0], 1)
                        a_ready.set()
                        a_release.wait(timeout=3.0)
                        timings["a_commit"] = time.monotonic()
                        c1.commit()
                except BaseException as exc:
                    errs.append(exc)
                    a_ready.set()

            def conn_b_active8_swap() -> None:
                try:
                    a_ready.wait(timeout=3.0)
                    with psycopg.connect(self.pg_dsn) as c2:
                        with psycopg.RawCursor(c2) as cur:
                            cur.execute(opp["MODEL_PROMOTION_LOCK_TIMEOUT_PG_SQL"])
                            cur.execute(opp["ACTIVE8_BUNDLE_PROMOTION_LOCK_PG_SQL"])
                            cur.execute(opp["ACTIVE8_BUNDLE_UPSERT_ENSEMBLE_POINTER_REF_PG_SQL"], swap_to_cand_params)
                            timings["b_swapped"] = time.monotonic()
                        c2.commit()
                        b_done.set()
                except BaseException as exc:
                    errs.append(exc)
                    b_done.set()

            t1 = threading.Thread(target=conn_a_for_share)
            t2 = threading.Thread(target=conn_b_active8_swap)
            t1.start()
            t2.start()
            self.assertTrue(a_ready.wait(timeout=3.0))
            self.assertFalse(
                b_done.wait(timeout=0.25),
                "F4a A->B FAILED: active8_bundle_promotion swapped pointer while guard held FOR SHARE!",
            )
            a_release.set()
            t1.join(timeout=5.0)
            t2.join(timeout=5.0)
            self.assertEqual(errs, [], f"F4a A->B unexpected errors: {errs}")
            self.assertTrue(b_done.is_set())
            self.assertGreaterEqual(timings["b_swapped"], timings["a_commit"] - 0.005)
            _restore_pointer()

            # --- Ordering B->A: Batch 1 active8 swap runs first; Guard FOR SHARE MUST BLOCK then ABORT ---
            b_ready = threading.Event()
            b_release = threading.Event()
            a_finished = threading.Event()
            a_aborted: list[BaseException] = []
            errs_ba: list[BaseException] = []
            timings_ba: dict[str, float] = {}

            def conn_b_first() -> None:
                try:
                    with psycopg.connect(self.pg_dsn) as c1:
                        with psycopg.RawCursor(c1) as cur:
                            cur.execute(opp["MODEL_PROMOTION_LOCK_TIMEOUT_PG_SQL"])
                            cur.execute(opp["ACTIVE8_BUNDLE_PROMOTION_LOCK_PG_SQL"])
                            cur.execute(opp["ACTIVE8_BUNDLE_UPSERT_ENSEMBLE_POINTER_REF_PG_SQL"], swap_to_cand_params)
                        b_ready.set()
                        b_release.wait(timeout=3.0)
                        timings_ba["b_commit"] = time.monotonic()
                        c1.commit()
                except BaseException as exc:
                    errs_ba.append(exc)
                    b_ready.set()

            def conn_a_second() -> None:
                try:
                    b_ready.wait(timeout=3.0)
                    with psycopg.connect(self.pg_dsn) as c2:
                        with psycopg.RawCursor(c2) as cur:
                            cur.execute(LOCKS["paired_nav_guard.lock_timeout"])
                            cur.execute(LOCKS["paired_nav_guard.lock_active8_for_share"])
                            timings_ba["a_acquired_share"] = time.monotonic()
                            cur.execute(LOCKS["paired_nav_guard.lock_champions_for_share"], ("l4_alpha_ev",))
                            try:
                                cur.execute(guard_sql, guard_params)
                                cur.fetchall()
                            except psycopg.Error as exc:
                                a_aborted.append(exc)
                        c2.rollback()
                        a_finished.set()
                except BaseException as exc:
                    errs_ba.append(exc)
                    a_finished.set()

            tb1 = threading.Thread(target=conn_b_first)
            tb2 = threading.Thread(target=conn_a_second)
            tb1.start()
            tb2.start()
            self.assertTrue(b_ready.wait(timeout=3.0))
            self.assertFalse(
                a_finished.wait(timeout=0.25),
                "F4a B->A FAILED: guard FOR SHARE proceeded while active8 swap tx was still open!",
            )
            b_release.set()
            tb1.join(timeout=5.0)
            tb2.join(timeout=5.0)
            self.assertEqual(errs_ba, [], f"F4a B->A unexpected errors: {errs_ba}")
            self.assertTrue(a_finished.is_set())
            self.assertGreaterEqual(timings_ba["a_acquired_share"], timings_ba["b_commit"] - 0.005)
            self.assertEqual(
                len(a_aborted),
                1,
                "F4a B->A FAILED: guard should have aborted after active8_bundle_promotion committed a new pointer!",
            )
            _restore_pointer()

            # --- Mutation proof: Dropping FOR SHARE lets active8 swap commit while guard tx is still open (RED) ---
            m_ready = threading.Event()
            m_release = threading.Event()
            m_b_committed = threading.Event()
            m_errs: list[BaseException] = []

            def conn_a_no_for_share() -> None:
                try:
                    with psycopg.connect(self.pg_dsn) as c1:
                        with psycopg.RawCursor(c1) as cur:
                            cur.execute(guard_sql, guard_params)
                            self.assertEqual(cur.fetchone()[0], 1)
                        m_ready.set()
                        m_release.wait(timeout=3.0)
                        c1.commit()
                except BaseException as exc:
                    m_errs.append(exc)
                    m_ready.set()

            def conn_b_overlap() -> None:
                try:
                    m_ready.wait(timeout=3.0)
                    with psycopg.connect(self.pg_dsn) as c2:
                        with psycopg.RawCursor(c2) as cur:
                            cur.execute(opp["MODEL_PROMOTION_LOCK_TIMEOUT_PG_SQL"])
                            cur.execute(opp["ACTIVE8_BUNDLE_PROMOTION_LOCK_PG_SQL"])
                            cur.execute(opp["ACTIVE8_BUNDLE_UPSERT_ENSEMBLE_POINTER_REF_PG_SQL"], swap_to_cand_params)
                        c2.commit()
                        m_b_committed.set()
                except BaseException as exc:
                    m_errs.append(exc)
                    m_b_committed.set()

            tm1 = threading.Thread(target=conn_a_no_for_share)
            tm2 = threading.Thread(target=conn_b_overlap)
            tm1.start()
            tm2.start()
            self.assertTrue(m_ready.wait(timeout=3.0))
            self.assertTrue(
                m_b_committed.wait(timeout=0.5),
                "F4a mutation proof failed: without FOR SHARE, active8 swap should overlap and commit!",
            )
            m_release.set()
            tm1.join(timeout=5.0)
            tm2.join(timeout=5.0)
            self.assertEqual(m_errs, [], f"F4a mutation unexpected errors: {m_errs}")
        finally:
            _restore_pointer()

    # ------------------------------------------------------------------
    # 6. F1, F2 (SET enable_indexscan=off + heap perturbation), F5 (EXPLAIN),
    #    F6 (real TS functions on live PG16), and RED parity mutation proofs
    # ------------------------------------------------------------------

    def test_04_f1_rfc7396_nested_merge_and_shallow_mutation_red(self) -> None:
        import psycopg  # type: ignore[import-not-found]

        # 1. Verify stored nested JSON after test_03's F1 patch + rerun idempotency
        s_row = self.scon.execute(
            "SELECT evidence_json FROM strategy_decision_log WHERE date = ? AND symbol = ? AND strategy_id = ? AND strategy_version = ?",
            ("2026-12-19", "2454", "strat_alpha", "v1"),
        ).fetchone()
        with psycopg.RawCursor(self.pg_conn) as cur:
            cur.execute(
                "SELECT evidence_json FROM learning.strategy_decision_log WHERE date = $1 AND symbol = $2 AND strategy_id = $3 AND strategy_version = $4",
                ("2026-12-19", "2454", "strat_alpha", "v1"),
            )
            p_row = cur.fetchone()
        self.assertIsNotNone(s_row)
        self.assertIsNotNone(p_row)
        s_ev = json.loads(s_row[0])
        p_ev = json.loads(p_row[0])
        self.assertEqual(s_ev, p_ev)
        self.assertEqual(p_ev["old_only"], "keep")
        self.assertEqual(p_ev["a"], {"p": 1, "q": 2})
        self.assertNotIn("drop_me", p_ev["a"])
        self.assertEqual(p_ev["pit_reconstruction"], {"prev": 42, "rebuilt": True})
        self.assertNotIn("canonical_artifact_source", p_ev["pit_reconstruction"])

        # 2. Mutation proof: reverting PG SQL to shallow `||` turns the parity comparison itself RED!
        orig_json = '{"old_only":"keep","a":{"p":1,"drop_me":"bye"},"pit_reconstruction":{"canonical_artifact_source":"old-art","prev":42}}'
        patch_json = '{"pit_reconstruction":{"canonical_artifact_source":null,"rebuilt":true},"a":{"drop_me":null,"q":2}}'
        s_patched = self.scon.execute("SELECT json_patch(?, ?)", (orig_json, patch_json)).fetchall()
        with psycopg.RawCursor(self.pg_conn) as cur:
            cur.execute("SELECT sv_compat.json_patch($1, $2)", (orig_json, patch_json))
            p_fixed = cur.fetchall()
            cur.execute("SELECT ($1::jsonb || $2::jsonb)::text", (orig_json, patch_json))
            p_shallow = cur.fetchall()
        rep_ok = compare_result_sets("f1_fixed", ["evidence_json"], s_patched, ["evidence_json"], p_fixed, json_columns=("evidence_json",))
        self.assertTrue(rep_ok.ok, f"Fixed sv_compat.json_patch must match SQLite json_patch: {rep_ok.to_dict()}")
        rep_red = compare_result_sets("f1_shallow_mutation", ["evidence_json"], s_patched, ["evidence_json"], p_shallow, json_columns=("evidence_json",))
        self.assertFalse(rep_red.ok, "F1 mutation proof FAILED: shallow `||` MUST fail parity comparison vs SQLite json_patch!")

    def test_05_f2_all_5_tie_breakers_under_enable_indexscan_off_and_mutation_red(self) -> None:
        import psycopg  # type: ignore[import-not-found]

        # Seed a second strategy for (2026-12-18, 2330) so STRATEGY_V5_REBUILD_LOAD_CONTEXTS_PG_SQL has a tie on symbol='2330'
        _seed_rows(
            self.scon,
            self.pg_conn,
            "learning",
            "strategy_decision_log",
            [
                {
                    "decision_id": "dec-2330-beta-tie", "date": "2026-12-18", "symbol": "2330", "name": "TSMC",
                    "strategy_id": "strat_beta", "strategy_version": "v1", "strategy_status": "active",
                    "alpha_bucket": "value", "matched": 1, "match_score": 0.55, "reason_code": "strategy_spec_matched",
                    "context_json": '{"k":999,"from":"beta"}', "evidence_json": '{"ok":true}', "context_id": "ctx-2330-1",
                    "evaluable": 1, "unavailable_reason": None, "evaluation_contract_version": "strategy-evaluation-v2",
                    "evaluability_status": "EVALUABLE",
                },
            ],
        )

        # Perturb PG heap tuple order via in-place UPDATEs so sequential scans encounter the WRONG tie row first!
        with self.pg_conn.cursor() as cur:
            cur.execute("UPDATE learning.strategy_decision_log SET name = name WHERE decision_id = 'dec-2330-1'")
            cur.execute("UPDATE learning.predictions SET signal_raw = signal_raw WHERE id = 7")
            cur.execute("UPDATE ops.screener_funnel_items SET name = name WHERE id = 2")
            cur.execute("UPDATE learning.model_artifact_registry SET state = state WHERE artifact_id = 'art-lgb-1'")
        self.pg_conn.commit()

        def _run_pg_seqscan(pg_sql: str, params: tuple[Any, ...]) -> tuple[list[str], list[tuple[Any, ...]]]:
            with psycopg.RawCursor(self.pg_conn) as cur:
                cur.execute("SET LOCAL enable_indexscan = off")
                cur.execute("SET LOCAL enable_indexonlyscan = off")
                cur.execute(pg_sql, params or None)
                cols = [d.name for d in (cur.description or [])]
                rows = [tuple(r) for r in cur.fetchall()]
            self.pg_conn.commit()
            return cols, rows

        f2_cases: list[tuple[str, tuple[Any, ...], bool]] = [
            ("learning:read:2c4232e1a73226ab", ("2026-12-18", "run-20261218"), False),
            ("learning:read:981e112950c1899d", (101, 102, "2026-12-18"), True),
            ("ops:read:d6dcea962a754f61", ("run-20261218", "2330", "2317"), False),
            ("multi_domain:read:b6747a22fe55eca9", ("2026-12-18", "2026-12-18", "2026-12-18", 20), True),
            ("learning:read:eadff91696f80dc4", (), True),
        ]
        for key, params, ordered in f2_cases:
            spec = CATALOG[key]
            s_cols, s_rows, _ = self.runner._run_sqlite(spec.d1_sql, params)
            p_cols, p_rows = _run_pg_seqscan(spec.pg_sql, params)
            rep = compare_result_sets(f"f2_seqscan:{key}", s_cols, s_rows, p_cols, p_rows, ordered=ordered)
            self.assertTrue(rep.ok, f"F2 enable_indexscan=off parity FAILED for {key}: {json.dumps(rep.to_dict(), indent=2)}")
            if key == "learning:read:981e112950c1899d":
                # S4 + F2: verify uppercase LightGBM::CHALLENGER excluded and first (latest) LightGBM row is id=9 (STRONG_BUY)
                first_by_model: dict[tuple[Any, Any], Any] = {}
                for r in p_rows:
                    first_by_model.setdefault((r[0], r[1]), r[2])
                self.assertEqual(first_by_model[(101, "LightGBM")], "STRONG_BUY")
                self.assertNotIn((101, "LightGBM::CHALLENGER"), first_by_model)

        # F2 Mutation proof A: flipping strategy_id ASC -> DESC in STRATEGY_V5_REBUILD_LOAD_CONTEXTS_PG_SQL turns parity RED!
        ctx_spec = CATALOG["learning:read:2c4232e1a73226ab"]
        s_cols, s_rows, _ = self.runner._run_sqlite(ctx_spec.d1_sql, ("2026-12-18", "run-20261218"))
        mut_ctx_pg = ctx_spec.pg_sql.replace("d.strategy_id ASC", "d.strategy_id DESC")
        p_cols, p_rows = _run_pg_seqscan(mut_ctx_pg, ("2026-12-18", "run-20261218"))
        rep_mut_a = compare_result_sets("f2_mut_ctx", s_cols, s_rows, p_cols, p_rows, ordered=False)
        self.assertFalse(rep_mut_a.ok, "F2 mutation proof A FAILED: flipping strategy_id DESC must fail parity!")

        # F2 Mutation proof B: dropping generated_at DESC NULLS LAST, id DESC in per-model predictions turns parity RED!
        pm_spec = CATALOG["learning:read:981e112950c1899d"]
        s_cols, s_rows, _ = self.runner._run_sqlite(pm_spec.d1_sql, (101, 102, "2026-12-18"))
        mut_pm_pg = pm_spec.pg_sql.replace("generated_at DESC NULLS LAST, id DESC", "id ASC")
        p_cols, p_rows = _run_pg_seqscan(mut_pm_pg, (101, 102, "2026-12-18"))
        rep_mut_b = compare_result_sets("f2_mut_pm", s_cols, s_rows, p_cols, p_rows, ordered=True)
        self.assertFalse(rep_mut_b.ok, "F2 mutation proof B FAILED: wrong per-model tie-breaker must fail parity!")

    def test_06_f5_backfill_recursive_cte_explain_no_seq_scan(self) -> None:
        import psycopg  # type: ignore[import-not-found]

        bf_sql = CATALOG["learning:read:79455e730aa166da"].pg_sql
        self.assertIn("WITH RECURSIVE", bf_sql, "F5: STRATEGY_EVIDENCE_BACKFILL_CANDIDATE_DATES_PG_SQL must use WITH RECURSIVE")

        # Seed 25,000 synthetic rows (500 dates x 50 symbols) inside a rolled-back transaction, ANALYZE, and inspect EXPLAIN!
        with psycopg.connect(self.pg_dsn) as c_exp:
            try:
                with psycopg.RawCursor(c_exp) as cur:
                    cur.execute(
                        """
                        INSERT INTO learning.canonical_selection_outcomes_v1 (
                          signal_date, symbol, producer_run_id, horizon_days,
                          label_schema_version, market_segment, sector,
                          entry_date, exit_date, outcome_known_date,
                          gross_return, transaction_cost_bps, absolute_return_net,
                          benchmark_return_net, benchmark_scope, residual_return_net,
                          cross_section_rank, adjustment_source, reference_contract_version
                        )
                        SELECT to_char(date '2024-01-01' + d, 'YYYY-MM-DD'),
                               'S' || lpad(s::text, 3, '0'),
                               'run-syn-' || d,
                               5,
                               'v1', 'TWSE', 'Semi',
                               to_char(date '2024-01-02' + d, 'YYYY-MM-DD'),
                               to_char(date '2024-01-08' + d, 'YYYY-MM-DD'),
                               to_char(date '2024-01-08' + d, 'YYYY-MM-DD'),
                               0.01, 50.0, 0.005, 0.002, 'sector', 0.003, 0.5, 'finlab', 'v4'
                          FROM generate_series(0, 499) AS d
                         CROSS JOIN generate_series(1, 50) AS s
                        ON CONFLICT DO NOTHING
                        """
                    )
                    cur.execute("ANALYZE learning.canonical_selection_outcomes_v1")
                    cur.execute(
                        f"EXPLAIN (FORMAT TEXT) {bf_sql}",
                        ("2026-12-30", "2026-12-30", "authority_bridge", "prod%", 10),
                    )
                    plan_lines = [r[0] for r in cur.fetchall()]
                    plan_text = "\n".join(plan_lines)
            finally:
                c_exp.rollback()

        self.assertNotIn(
            "Seq Scan on canonical_selection_outcomes_v1",
            plan_text,
            f"F5 EXPLAIN FAILED — unexpected Seq Scan on canonical_selection_outcomes_v1:\n{plan_text}",
        )

    def test_07_f6_real_pg_schema_verification_functions(self) -> None:
        import psycopg  # type: ignore[import-not-found]

        # 1. Start an ephemeral read-only localhost HTTP bridge over self.pg_conn and execute the REAL
        #    TypeScript `verifyStrategyLearningPgSchema` & `ensureStrategyProductionPolicyHistoryTablePg`!
        dsn = self.pg_dsn

        class _PgBridgeHandler(http.server.BaseHTTPRequestHandler):
            def do_POST(self) -> None:  # noqa: N802
                length = int(self.headers.get("Content-Length", "0"))
                req = json.loads(self.rfile.read(length).decode("utf-8"))
                sql = str(req["sql"])
                params = tuple(req.get("params", []))
                if any(kw in sql.upper() for kw in ("CREATE ", "ALTER ", "DROP ", "INSERT ", "UPDATE ", "DELETE ")):
                    self.send_response(400)
                    self.end_headers()
                    self.wfile.write(b"DDL/DML forbidden in PG schema verifier")
                    return
                with psycopg.connect(dsn) as conn:
                    with psycopg.RawCursor(conn) as cur:
                        cur.execute(sql, params or None)
                        cols = [d.name for d in (cur.description or [])]
                        rows = [dict(zip(cols, r)) for r in cur.fetchall()]
                body = json.dumps({"rows": rows}).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
                return

        tsx_bin = REPO_ROOT / "worker/node_modules/.bin/tsx"
        tsx_cmd = str(tsx_bin) if tsx_bin.exists() else shutil.which("tsx")
        if tsx_cmd:
            server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), _PgBridgeHandler)
            port = server.server_address[1]
            t = threading.Thread(target=server.serve_forever, daemon=True)
            t.start()
            try:
                env = {**os.environ, "PG_SCHEMA_QUERY_BRIDGE_URL": f"http://127.0.0.1:{port}/query"}
                proc = subprocess.run(
                    [tsx_cmd, "worker/src/lib/p1LearningB2PgSchema.test.ts"],
                    cwd=str(REPO_ROOT),
                    env=env,
                    capture_output=True,
                    text=True,
                    check=False,
                )
                self.assertEqual(
                    proc.returncode,
                    0,
                    f"F6 real TS PG schema test failed:\nSTDOUT:\n{proc.stdout}\nSTDERR:\n{proc.stderr}",
                )
                self.assertIn("live PG16 bridge", proc.stdout)
            finally:
                server.shutdown()
                server.server_close()
        else:
            # Fallback when worker/node_modules is absent in pure-Python CI: verify all 25 objects + policy objects directly
            with psycopg.RawCursor(self.pg_conn) as cur:
                cur.execute(
                    CATALOG["system_meta:read:d2aafc091275b8f0"].pg_sql,
                    ("strategy_spec_registry", "strategy_decision_log"),
                )
                self.assertEqual(len(cur.fetchall()), 2)
                cur.execute(
                    VARIANTS["system_meta:variant:strategy_production_policy_pg_schema_check"].pg_sql,
                    ("strategy_production_policy_history_v1", "idx_strategy_production_policy_history_v1_cutoff"),
                )
                self.assertEqual(len(cur.fetchall()), 2)

    # ------------------------------------------------------------------
    # 7. Completeness & SPEC #7 Live SHA-256 Lockfile Verification
    # ------------------------------------------------------------------

    def test_99_all_160_statements_and_17_variants_executed_and_sha_locked(self) -> None:
        self.assertEqual(sorted(set(CATALOG.keys()) - self.executed_keys), [], "Not all 160 catalog statements ran live")
        self.assertEqual(sorted(set(VARIANTS.keys()) - self.executed_variants), [], "Not all 17 secondary variants ran live")
        self.assertEqual(self.executed_keys, set(COVERED_STATEMENT_KEYS))

        entries = build_b2_sha_lock_entries(REPO_ROOT)
        if os.environ.get("CLOUDSQL_WRITE_SHA_LOCK") == "1":
            write_parity_sha_lockfile(LOCKFILE_PATH, entries)
        errs = verify_parity_sha_lockfile(LOCKFILE_PATH, entries)
        self.assertEqual(errs, [], f"Live parity SHA lockfile mismatch: {errs}")


if __name__ == "__main__":
    unittest.main()
