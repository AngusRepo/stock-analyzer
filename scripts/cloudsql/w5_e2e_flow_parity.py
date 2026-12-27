#!/usr/bin/env python3
"""Card #991 (W5, Deliverable 2): Full Pre-Market -> Intraday -> Post-Market -> Strategy-Learning
E2E D1 (SQLite) vs PostgreSQL 16 Flow Parity Replay Tool & Cutover Gate.

SPEC:
  - output/cloudsql-wiring-20261227/SPEC.md §6 (W5)
  - output/cloudsql-pg-native-cutover-20261225/SPEC.md (§4, §5, §不切的條件, §規則)

Architecture:
  1. DualEngineSnapshotLoader:
     - Guards PG target strictly via `pg_native_parity.assert_safe_local_test_dsn`
       and `pg_native_parity.assert_safe_parity_test_database` (fail-closed, zero bypass).
     - Loads the SAME trading day's 7-domain SQLite snapshot (`core`, `market`, `learning`,
       `ops`, `execution`, `paper`, `research`) into BOTH:
         (a) an isolated temporary copy of the 7 SQLite DBs (D1 engine), and
         (b) a freshly bootstrapped `sv_test_*` local PG16 DB with official DDL + triggers
             and synchronized sequences (PG engine).
  2. DualEngineRuntime:
     - Runs the EXACT SAME production code through all 4 lifecycle phases:
       `pre_market` -> `intraday` -> `post_market` -> `strategy_learning`
       on D1 first, then on PG16.
     - D1 mode routes `d1_client` / `routed_*` to local SQLite snapshots.
     - PG mode routes `d1_client` through production `ml-controller/services/pg_d1_adapter.py`
       (`PgSqlRegistry` + `PgConnectionPool`) AND routes `D1BrokerExecutionRepository` &
       `research_trial_ledger` through production `ml-controller/services/pg_native_routing.py`.
     - External dependencies (Shioaji broker quotes, Modal ML serving, Cloudflare KV) are
       served exclusively through `CassetteReplayer` under `outbound_network_kill_switch()`.
  3. Full-Table Diff Engine & Cutover Gate:
     - Compares EVERY written table (and optionally all non-excluded tables across all 7
       domains): schema columns (excluding PG-only `legacy_rowid`), row counts, primary key
       sets, and column-by-column values using `pg_native_parity._compare_cells`.
     - Enforces Financial Redaction (`redact_values=True`) unconditionally on all `paper`,
       `execution`, and financial/accounting tables: reports NEVER contain dollar amounts,
       prices, shares, account balances, or raw cell text.
     - Classifies every diff against an explicit allowlist (empty by default). Any unexplained
       diff sets that domain's `cutover_verdict = "NO_GO"` and exits non-zero (code 2).
     - Checks pre-market PG wall-clock latency against the 08:45 deadline budget.
     - Always enumerates `unreplayable_steps` explicitly (never silently skipped).
  4. Multi-Day Aggregation:
     - Supports `--days 2026-12-28,2026-12-29,2026-12-30` for M1-c production-snapshot runs,
       emitting structured JSON receipt + concise Markdown summary (zero secrets/DSNs/amounts).
"""
from __future__ import annotations

import argparse
import contextlib
import copy
import datetime as dt
import hashlib
import json
import re
import shutil
import sqlite3
import sys
import tempfile
import time
from collections import defaultdict
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any, Callable, Iterator, Mapping, Sequence

SCRIPT_DIR = Path(__file__).resolve().parent
REPO_ROOT = SCRIPT_DIR.parents[1]
ML_CONTROLLER_DIR = REPO_ROOT / "ml-controller"

for _p in (str(SCRIPT_DIR), str(ML_CONTROLLER_DIR)):
    if _p not in sys.path:
        sys.path.insert(0, _p)

import pg_native_parity as pnp  # noqa: E402
import w5_external_cassette as w5c  # noqa: E402
from services import d1_client as prod_d1_client  # noqa: E402
from services import pg_d1_adapter as prod_pg_adapter  # noqa: E402
from services import pg_native_routing as prod_routing  # noqa: E402
from services import research_trial_ledger as prod_research_ledger  # noqa: E402
from services.broker_execution_repository import D1BrokerExecutionRepository  # noqa: E402

ALL_DOMAINS: tuple[str, ...] = (
    "core",
    "market",
    "learning",
    "ops",
    "execution",
    "paper",
    "research",
)

PHASES: tuple[str, ...] = (
    "pre_market",
    "intraday",
    "post_market",
    "strategy_learning",
)

FINANCIAL_DOMAINS: frozenset[str] = frozenset({"paper", "execution"})
_FINANCIAL_TABLE_KEYWORDS: tuple[str, ...] = (
    "paper_",
    "broker_execution_",
    "risk_audit_log",
    "realized_pnl",
    "account",
    "settlement",
    "position",
    "order",
    "pnl",
    "balance",
    "cash",
)

_SERVER_CLOCK_COLUMNS: frozenset[str] = frozenset(
    {
        "created_at",
        "updated_at",
        "received_at",
        "recorded_at",
        "generated_at",
        "calculated_at",
        "materialized_at",
        "claimed_at",
        "acknowledged_at",
        "completed_at",
        "first_seen_at",
        "started_at",
        "queued_at",
        "settled_at",
        "last_login",
        "added_at",
        "verified_at",
        "timestamp",
    }
)

_JSON_EXACT_COLUMNS: frozenset[str] = frozenset(
    {
        "metadata",
        "meta",
        "evidence",
        "raw_results",
        "raw_details",
        "forecast_data",
        "alpha_context",
        "alpha_allocation",
        "ml_vote_summary",
        "score_components",
        "json",
    }
)

_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_UTC_ISO_OFFSET_RE = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d{1,6})?\+00:00$")
REPORT_SCHEMA_VERSION = "stockvision-cloudsql-w5-e2e-parity-v1"
DEFAULT_PRE_MARKET_BUDGET_MS = 300_000.0  # 5 min local replay cap (08:45 TW cutover budget)
DEFAULT_GENERATED_REGISTRY_PATH = (
    ML_CONTROLLER_DIR / "services" / "generated" / "pg_sql_registry.json"
)
EXCLUSIONS_PATH = SCRIPT_DIR / "s1_exclusions.json"


def _q(ident: str) -> str:
    if not _IDENT_RE.fullmatch(str(ident or "")):
        raise ValueError(f"unsafe_sql_identifier:{ident!r}")
    return f'"{ident}"'


def is_financial_table(domain: str, table: str) -> bool:
    """Return True for any domain/table carrying accounting, paper, or execution amounts."""
    dom = str(domain or "").strip().lower()
    tbl = str(table or "").strip().lower()
    if dom in FINANCIAL_DOMAINS:
        return True
    if pnp.should_redact_sql(tbl):
        return True
    return any(kw in tbl for kw in _FINANCIAL_TABLE_KEYWORDS)


def _is_json_column(col: str) -> bool:
    low = col.lower()
    return low.endswith("_json") or low in _JSON_EXACT_COLUMNS


def _is_clock_column(col: str) -> bool:
    return col.lower() in _SERVER_CLOCK_COLUMNS


def _load_exclusions(path: Path = EXCLUSIONS_PATH) -> tuple[set[tuple[str, str]], set[str]]:
    excluded_tables: set[tuple[str, str]] = set()
    system_tables: set[str] = {"sqlite_sequence", "_cf_KV", "d1_migrations"}
    if path.is_file():
        data = json.loads(path.read_text(encoding="utf-8"))
        for item in data.get("excluded_tables") or []:
            if isinstance(item, Mapping):
                excluded_tables.add((str(item.get("domain", "")), str(item.get("table", ""))))
        for st in data.get("allowed_system_tables") or []:
            system_tables.add(str(st))
    return excluded_tables, system_tables


# ---------------------------------------------------------------------------
# Checked-in W5 4-Phase Production Flow SQL Pairs (D1 -> PG16)
# Note: `execution` and `research` use production DualSql constants directly
# via D1BrokerExecutionRepository and research_trial_ledger!
# ---------------------------------------------------------------------------

_W5_SQL_PAIRS: tuple[tuple[str, str, str, str, bool], ...] = (
    # (domain, direction, d1_sql, pg_sql, returns_id)
    # --- core ---
    (
        "core",
        "read",
        "SELECT id, symbol, name, market, sector FROM stocks WHERE in_current_watchlist = 1 ORDER BY id ASC",
        "SELECT id, symbol, name, market, sector FROM core.stocks WHERE in_current_watchlist = 1 ORDER BY id ASC",
        False,
    ),
    (
        "core",
        "write",
        (
            "INSERT INTO market_risk (date, vix, vix_level, twii_close, risk_score, risk_level, risk_summary) "
            "VALUES (?, ?, ?, ?, ?, ?, ?) "
            "ON CONFLICT(date) DO UPDATE SET vix=excluded.vix, vix_level=excluded.vix_level, "
            "twii_close=excluded.twii_close, risk_score=excluded.risk_score, "
            "risk_level=excluded.risk_level, risk_summary=excluded.risk_summary"
        ),
        (
            "INSERT INTO core.market_risk (date, vix, vix_level, twii_close, risk_score, risk_level, risk_summary) "
            "VALUES ($1, $2, $3, $4, $5, $6, $7) "
            "ON CONFLICT (date) DO UPDATE SET vix = EXCLUDED.vix, vix_level = EXCLUDED.vix_level, "
            "twii_close = EXCLUDED.twii_close, risk_score = EXCLUDED.risk_score, "
            "risk_level = EXCLUDED.risk_level, risk_summary = EXCLUDED.risk_summary"
        ),
        False,
    ),
    (
        "core",
        "write",
        (
            "INSERT INTO daily_recommendations "
            "(date, stock_id, symbol, name, sector, rank, score, signal, confidence, reason, "
            "has_buy_signal, current_price, chip_score, tech_score, momentum_score, ml_score, score_components) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) "
            "ON CONFLICT(date, stock_id) DO UPDATE SET "
            "rank=excluded.rank, score=excluded.score, signal=excluded.signal, "
            "confidence=excluded.confidence, reason=excluded.reason, has_buy_signal=excluded.has_buy_signal, "
            "current_price=excluded.current_price, chip_score=excluded.chip_score, "
            "tech_score=excluded.tech_score, momentum_score=excluded.momentum_score, "
            "ml_score=excluded.ml_score, score_components=excluded.score_components"
        ),
        (
            "INSERT INTO core.daily_recommendations "
            "(date, stock_id, symbol, name, sector, rank, score, signal, confidence, reason, "
            "has_buy_signal, current_price, chip_score, tech_score, momentum_score, ml_score, score_components) "
            "VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17) "
            "ON CONFLICT (date, stock_id) DO UPDATE SET "
            "rank = EXCLUDED.rank, score = EXCLUDED.score, signal = EXCLUDED.signal, "
            "confidence = EXCLUDED.confidence, reason = EXCLUDED.reason, "
            "has_buy_signal = EXCLUDED.has_buy_signal, current_price = EXCLUDED.current_price, "
            "chip_score = EXCLUDED.chip_score, tech_score = EXCLUDED.tech_score, "
            "momentum_score = EXCLUDED.momentum_score, ml_score = EXCLUDED.ml_score, "
            "score_components = EXCLUDED.score_components"
        ),
        False,
    ),
    (
        "core",
        "read",
        (
            "SELECT stock_id, symbol, name, rank, score, signal, confidence, current_price "
            "FROM daily_recommendations WHERE date = ? AND has_buy_signal = 1 ORDER BY rank ASC, stock_id ASC"
        ),
        (
            "SELECT stock_id, symbol, name, rank, score, signal, confidence, current_price "
            "FROM core.daily_recommendations WHERE date = $1 AND has_buy_signal = 1 ORDER BY rank ASC, stock_id ASC"
        ),
        False,
    ),
    # --- market ---
    (
        "market",
        "read",
        (
            "SELECT stock_id, date, close, volume FROM stock_prices "
            "WHERE date = (SELECT MAX(date) FROM stock_prices WHERE date < ?) ORDER BY stock_id ASC"
        ),
        (
            "SELECT stock_id, date, close, volume FROM market.stock_prices "
            "WHERE date = (SELECT MAX(date) FROM market.stock_prices WHERE date < $1) ORDER BY stock_id ASC"
        ),
        False,
    ),
    (
        "market",
        "write",
        (
            "INSERT INTO screener_selection_history (date, stock_id, symbol, score, industry) "
            "VALUES (?, ?, ?, ?, ?) "
            "ON CONFLICT(date, symbol) DO UPDATE SET score=excluded.score, industry=excluded.industry"
        ),
        (
            "INSERT INTO market.screener_selection_history (date, stock_id, symbol, score, industry) "
            "VALUES ($1, $2, $3, $4, $5) "
            "ON CONFLICT (date, symbol) DO UPDATE SET score = EXCLUDED.score, industry = EXCLUDED.industry"
        ),
        False,
    ),
    (
        "market",
        "write",
        (
            "INSERT INTO intraday_minute_bars "
            "(trade_date, symbol, minute_start, open, high, low, close, volume, source, session_epoch, source_event_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) "
            "ON CONFLICT(trade_date, symbol, minute_start) DO UPDATE SET "
            "open=excluded.open, high=excluded.high, low=excluded.low, close=excluded.close, volume=excluded.volume"
        ),
        (
            "INSERT INTO market.intraday_minute_bars "
            "(trade_date, symbol, minute_start, open, high, low, close, volume, source, session_epoch, source_event_at) "
            "VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11) "
            "ON CONFLICT (trade_date, symbol, minute_start) DO UPDATE SET "
            "open = EXCLUDED.open, high = EXCLUDED.high, low = EXCLUDED.low, "
            "close = EXCLUDED.close, volume = EXCLUDED.volume"
        ),
        False,
    ),
    (
        "market",
        "write",
        (
            "INSERT INTO stock_prices (stock_id, date, open, high, low, close, adj_close, volume, avg_price) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?) "
            "ON CONFLICT(stock_id, date) DO UPDATE SET "
            "open=excluded.open, high=excluded.high, low=excluded.low, close=excluded.close, "
            "adj_close=excluded.adj_close, volume=excluded.volume, avg_price=excluded.avg_price"
        ),
        (
            "INSERT INTO market.stock_prices (stock_id, date, open, high, low, close, adj_close, volume, avg_price) "
            "VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9) "
            "ON CONFLICT (stock_id, date) DO UPDATE SET "
            "open = EXCLUDED.open, high = EXCLUDED.high, low = EXCLUDED.low, close = EXCLUDED.close, "
            "adj_close = EXCLUDED.adj_close, volume = EXCLUDED.volume, avg_price = EXCLUDED.avg_price"
        ),
        False,
    ),
    (
        "market",
        "write",
        (
            "INSERT INTO market_trading_sessions (session_date, source, sample_size) VALUES (?, ?, ?) "
            "ON CONFLICT(session_date) DO UPDATE SET source=excluded.source, sample_size=excluded.sample_size"
        ),
        (
            "INSERT INTO market.market_trading_sessions (session_date, source, sample_size) VALUES ($1, $2, $3) "
            "ON CONFLICT (session_date) DO UPDATE SET source = EXCLUDED.source, sample_size = EXCLUDED.sample_size"
        ),
        False,
    ),
    (
        "market",
        "read",
        "SELECT stock_id, close, volume FROM stock_prices WHERE date = ? ORDER BY stock_id ASC",
        "SELECT stock_id, close, volume FROM market.stock_prices WHERE date = $1 ORDER BY stock_id ASC",
        False,
    ),
    # --- ops ---
    (
        "ops",
        "write",
        (
            "INSERT INTO pipeline_stage_runs "
            "(business_date, stage, canonical_run_id, status, processed_count, expected_count, persisted_count, attempt_count) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, 1) "
            "ON CONFLICT(business_date, stage) DO UPDATE SET "
            "status=excluded.status, processed_count=excluded.processed_count, "
            "expected_count=excluded.expected_count, persisted_count=excluded.persisted_count, "
            "attempt_count=pipeline_stage_runs.attempt_count + 1"
        ),
        (
            "INSERT INTO ops.pipeline_stage_runs "
            "(business_date, stage, canonical_run_id, status, processed_count, expected_count, persisted_count, attempt_count) "
            "VALUES ($1, $2, $3, $4, $5, $6, $7, 1) "
            "ON CONFLICT (business_date, stage) DO UPDATE SET "
            "status = EXCLUDED.status, processed_count = EXCLUDED.processed_count, "
            "expected_count = EXCLUDED.expected_count, persisted_count = EXCLUDED.persisted_count, "
            "attempt_count = ops.pipeline_stage_runs.attempt_count + 1"
        ),
        False,
    ),
    (
        "ops",
        "write",
        (
            "INSERT INTO screener_funnel_runs "
            "(run_id, date, status, universe_count, candidate_count, final_count, emerging_count, metadata) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?) "
            "ON CONFLICT(run_id) DO UPDATE SET status=excluded.status, final_count=excluded.final_count"
        ),
        (
            "INSERT INTO ops.screener_funnel_runs "
            "(run_id, date, status, universe_count, candidate_count, final_count, emerging_count, metadata) "
            "VALUES ($1, $2, $3, $4, $5, $6, $7, $8) "
            "ON CONFLICT (run_id) DO UPDATE SET status = EXCLUDED.status, final_count = EXCLUDED.final_count"
        ),
        False,
    ),
    (
        "ops",
        "write",
        (
            "INSERT INTO screener_funnel_items "
            "(run_id, date, symbol, name, stage, decision, reason_code, score_before, score_after, rank, evidence) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
        ),
        (
            "INSERT INTO ops.screener_funnel_items "
            "(run_id, date, symbol, name, stage, decision, reason_code, score_before, score_after, rank, evidence) "
            "VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)"
        ),
        False,
    ),
    (
        "ops",
        "write",
        (
            "INSERT INTO observability_events "
            "(event_id, date, severity, domain, source, status, title, summary, owner, evidence) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
        ),
        (
            "INSERT INTO ops.observability_events "
            "(event_id, date, severity, domain, source, status, title, summary, owner, evidence) "
            "VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)"
        ),
        False,
    ),
    (
        "ops",
        "write",
        (
            "INSERT INTO strategy_learning_runs "
            "(business_date, canonical_run_id, producer_run_id, status, expected_candidates, "
            "processed_candidates, strategy_count, expected_decision_rows, persisted_decision_rows, "
            "attempt_count, production_authority_intent, policy_closure_status) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 1, 0, 'materialized') "
            "ON CONFLICT(business_date) DO UPDATE SET "
            "status=excluded.status, processed_candidates=excluded.processed_candidates, "
            "persisted_decision_rows=excluded.persisted_decision_rows"
        ),
        (
            "INSERT INTO ops.strategy_learning_runs "
            "(business_date, canonical_run_id, producer_run_id, status, expected_candidates, "
            "processed_candidates, strategy_count, expected_decision_rows, persisted_decision_rows, "
            "attempt_count, production_authority_intent, policy_closure_status) "
            "VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, 1, 0, 'materialized') "
            "ON CONFLICT (business_date) DO UPDATE SET "
            "status = EXCLUDED.status, processed_candidates = EXCLUDED.processed_candidates, "
            "persisted_decision_rows = EXCLUDED.persisted_decision_rows"
        ),
        False,
    ),
    # --- execution (risk_audit_log; intents/legs/events use D1BrokerExecutionRepository!) ---
    (
        "execution",
        "write",
        (
            "INSERT INTO risk_audit_log "
            "(trigger_event, account_id, symbol, side, decision, halt, triggered_count, severity, "
            "max_position_pct, buy_conf_threshold, sell_conf_threshold, risk_state_json, config_version) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
        ),
        (
            "INSERT INTO execution.risk_audit_log "
            "(trigger_event, account_id, symbol, side, decision, halt, triggered_count, severity, "
            "max_position_pct, buy_conf_threshold, sell_conf_threshold, risk_state_json, config_version) "
            "VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)"
        ),
        False,
    ),
    # --- paper ---
    (
        "paper",
        "write",
        (
            "INSERT INTO pending_buy_runs (trade_date, source_reco_date, status, debate_status, candidate_count) "
            "VALUES (?, ?, 'ready', 'completed', ?)"
        ),
        (
            "INSERT INTO paper.pending_buy_runs (trade_date, source_reco_date, status, debate_status, candidate_count) "
            "VALUES ($1, $2, 'ready', 'completed', $3) RETURNING id"
        ),
        True,
    ),
    (
        "paper",
        "write",
        (
            "INSERT INTO pending_buy_items "
            "(run_id, symbol, name, signal, confidence, ml_entry_price, ml_stop_loss, ml_target1, ml_target2, "
            "reason, debate_verdict, debate_status, execution_status, risk_pct, kelly_pct, chip_score, tech_score, ml_score, score, source) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'APPROVE', 'completed', 'pending', ?, ?, ?, ?, ?, ?, 'w5_premarket')"
        ),
        (
            "INSERT INTO paper.pending_buy_items "
            "(run_id, symbol, name, signal, confidence, ml_entry_price, ml_stop_loss, ml_target1, ml_target2, "
            "reason, debate_verdict, debate_status, execution_status, risk_pct, kelly_pct, chip_score, tech_score, ml_score, score, source) "
            "VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, 'APPROVE', 'completed', 'pending', $11, $12, $13, $14, $15, $16, 'w5_premarket')"
        ),
        False,
    ),
    (
        "paper",
        "read",
        "SELECT id, name, cash, initial_cash FROM paper_accounts WHERE id = ? LIMIT 1",
        "SELECT id, name, cash, initial_cash FROM paper.paper_accounts WHERE id = $1 LIMIT 1",
        False,
    ),
    (
        "paper",
        "write",
        "UPDATE paper_accounts SET cash = cash - ? WHERE id = ?",
        "UPDATE paper.paper_accounts SET cash = cash - $1 WHERE id = $2",
        False,
    ),
    (
        "paper",
        "write",
        (
            "INSERT INTO paper_orders "
            "(account_id, symbol, name, side, shares, price, commission, tax, total_cost, source, signal, confidence, note) "
            "VALUES (?, ?, ?, 'buy', ?, ?, ?, ?, ?, 'w5_intraday', ?, ?, ?)"
        ),
        (
            "INSERT INTO paper.paper_orders "
            "(account_id, symbol, name, side, shares, price, commission, tax, total_cost, source, signal, confidence, note) "
            "VALUES ($1, $2, $3, 'buy', $4, $5, $6, $7, $8, 'w5_intraday', $9, $10, $11) RETURNING id"
        ),
        True,
    ),
    (
        "paper",
        "write",
        (
            "INSERT INTO paper_positions "
            "(account_id, symbol, name, shares, avg_cost, entry_price, entry_date, initial_stop, trailing_stop, highest_since_entry, original_shares) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) "
            "ON CONFLICT(account_id, symbol) DO UPDATE SET "
            "shares = paper_positions.shares + excluded.shares, "
            "avg_cost = ((paper_positions.shares * paper_positions.avg_cost) + (excluded.shares * excluded.avg_cost)) "
            "/ (paper_positions.shares + excluded.shares), "
            "highest_since_entry = MAX(COALESCE(paper_positions.highest_since_entry, excluded.highest_since_entry), excluded.highest_since_entry)"
        ),
        (
            "INSERT INTO paper.paper_positions "
            "(account_id, symbol, name, shares, avg_cost, entry_price, entry_date, initial_stop, trailing_stop, highest_since_entry, original_shares) "
            "VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11) "
            "ON CONFLICT (account_id, symbol) DO UPDATE SET "
            "shares = paper.paper_positions.shares + EXCLUDED.shares, "
            "avg_cost = ((paper.paper_positions.shares * paper.paper_positions.avg_cost) + (EXCLUDED.shares * EXCLUDED.avg_cost)) "
            "/ (paper.paper_positions.shares + EXCLUDED.shares), "
            "highest_since_entry = GREATEST(COALESCE(paper.paper_positions.highest_since_entry, EXCLUDED.highest_since_entry), EXCLUDED.highest_since_entry)"
        ),
        False,
    ),
    (
        "paper",
        "write",
        (
            "INSERT INTO paper_settlements (account_id, order_id, symbol, side, amount, trade_date, settlement_date, settled) "
            "VALUES (?, ?, ?, 'buy', ?, ?, ?, 0)"
        ),
        (
            "INSERT INTO paper.paper_settlements (account_id, order_id, symbol, side, amount, trade_date, settlement_date, settled) "
            "VALUES ($1, $2, $3, 'buy', $4, $5, $6, 0)"
        ),
        False,
    ),
    (
        "paper",
        "write",
        (
            "INSERT INTO paper_execution_events "
            "(account_id, trade_date, symbol, side, event_type, status, reason, detail_json, order_id, pending_run_id, source) "
            "VALUES (?, ?, ?, 'buy', 'FILL', 'filled', 'cassette_fill', ?, ?, ?, 'w5_intraday')"
        ),
        (
            "INSERT INTO paper.paper_execution_events "
            "(account_id, trade_date, symbol, side, event_type, status, reason, detail_json, order_id, pending_run_id, source) "
            "VALUES ($1, $2, $3, 'buy', 'FILL', 'filled', 'cassette_fill', $4, $5, $6, 'w5_intraday')"
        ),
        False,
    ),
    (
        "paper",
        "write",
        "UPDATE pending_buy_items SET execution_status = 'executed' WHERE run_id = ? AND symbol = ?",
        "UPDATE paper.pending_buy_items SET execution_status = 'executed' WHERE run_id = $1 AND symbol = $2",
        False,
    ),
    (
        "paper",
        "read",
        "SELECT symbol, shares, avg_cost FROM paper_positions WHERE account_id = ? ORDER BY symbol ASC",
        "SELECT symbol, shares, avg_cost FROM paper.paper_positions WHERE account_id = $1 ORDER BY symbol ASC",
        False,
    ),
    (
        "paper",
        "write",
        (
            "INSERT INTO paper_daily_snapshots (account_id, date, cash, positions_value, total_value, pnl, pnl_pct) "
            "VALUES (?, ?, ?, ?, ?, ?, ?) "
            "ON CONFLICT(account_id, date) DO UPDATE SET "
            "cash=excluded.cash, positions_value=excluded.positions_value, "
            "total_value=excluded.total_value, pnl=excluded.pnl, pnl_pct=excluded.pnl_pct"
        ),
        (
            "INSERT INTO paper.paper_daily_snapshots (account_id, date, cash, positions_value, total_value, pnl, pnl_pct) "
            "VALUES ($1, $2, $3, $4, $5, $6, $7) "
            "ON CONFLICT (account_id, date) DO UPDATE SET "
            "cash = EXCLUDED.cash, positions_value = EXCLUDED.positions_value, "
            "total_value = EXCLUDED.total_value, pnl = EXCLUDED.pnl, pnl_pct = EXCLUDED.pnl_pct"
        ),
        False,
    ),
    (
        "paper",
        "write",
        (
            "INSERT INTO paper_decision_attribution "
            "(trade_date, symbol, decision, paper_lane, candidate_source, baseline_score, challenger_score, decision_delta, evidence_sources_json) "
            "VALUES (?, ?, ?, 'active', 'w5_screener', ?, ?, ?, ?)"
        ),
        (
            "INSERT INTO paper.paper_decision_attribution "
            "(trade_date, symbol, decision, paper_lane, candidate_source, baseline_score, challenger_score, decision_delta, evidence_sources_json) "
            "VALUES ($1, $2, $3, 'active', 'w5_screener', $4, $5, $6, $7)"
        ),
        False,
    ),
    (
        "paper",
        "read",
        "SELECT account_id, date, total_value, pnl_pct FROM paper_daily_snapshots WHERE date = ? ORDER BY account_id ASC",
        "SELECT account_id, date, total_value, pnl_pct FROM paper.paper_daily_snapshots WHERE date = $1 ORDER BY account_id ASC",
        False,
    ),
    # --- learning ---
    (
        "learning",
        "write",
        (
            "INSERT INTO predictions "
            "(stock_id, model_name, prediction_date, horizon, rmse, mape, direction_accuracy, best_model, "
            "forecast_data, entry_price, stop_loss, target1, target2, trade_signal, predicted_direction, "
            "predicted_price, market_risk_level, market_risk_score, feature_version) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
        ),
        (
            "INSERT INTO learning.predictions "
            "(stock_id, model_name, prediction_date, horizon, rmse, mape, direction_accuracy, best_model, "
            "forecast_data, entry_price, stop_loss, target1, target2, trade_signal, predicted_direction, "
            "predicted_price, market_risk_level, market_risk_score, feature_version) "
            "VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19)"
        ),
        False,
    ),
    (
        "learning",
        "read",
        (
            "SELECT id, stock_id, model_name, trade_signal, predicted_price, entry_price "
            "FROM predictions WHERE prediction_date = ? ORDER BY id ASC"
        ),
        (
            "SELECT id, stock_id, model_name, trade_signal, predicted_price, entry_price "
            "FROM learning.predictions WHERE prediction_date = $1 ORDER BY id ASC"
        ),
        False,
    ),
    (
        "learning",
        "write",
        (
            "INSERT INTO strategy_decision_log "
            "(decision_id, date, symbol, name, strategy_id, strategy_version, strategy_status, alpha_bucket, "
            "matched, match_score, reason_code, context_json, evidence_json, evaluable, "
            "evaluation_contract_version, evaluability_status) "
            "VALUES (?, ?, ?, ?, ?, ?, 'active', ?, ?, ?, ?, ?, ?, 1, 'w5-parity-v1', 'EVALUABLE') "
            "ON CONFLICT(date, symbol, strategy_id, strategy_version) DO UPDATE SET "
            "matched=excluded.matched, match_score=excluded.match_score, reason_code=excluded.reason_code"
        ),
        (
            "INSERT INTO learning.strategy_decision_log "
            "(decision_id, date, symbol, name, strategy_id, strategy_version, strategy_status, alpha_bucket, "
            "matched, match_score, reason_code, context_json, evidence_json, evaluable, "
            "evaluation_contract_version, evaluability_status) "
            "VALUES ($1, $2, $3, $4, $5, $6, 'active', $7, $8, $9, $10, $11, $12, 1, 'w5-parity-v1', 'EVALUABLE') "
            "ON CONFLICT (date, symbol, strategy_id, strategy_version) DO UPDATE SET "
            "matched = EXCLUDED.matched, match_score = EXCLUDED.match_score, reason_code = EXCLUDED.reason_code"
        ),
        False,
    ),
)


def build_w5_pg_sql_registry(
    *,
    generated_registry_path: Path | None = DEFAULT_GENERATED_REGISTRY_PATH,
    pg_sql_mutator: Callable[[str, str], str] | None = None,
) -> prod_pg_adapter.PgSqlRegistry:
    """Build PgSqlRegistry combining optional W2 generated registry + W5 flow SQL pairs."""
    entries: list[prod_pg_adapter.PgSqlRegistryEntry] = []
    if generated_registry_path and generated_registry_path.is_file():
        loaded = prod_pg_adapter.PgSqlRegistry.from_json_file(generated_registry_path)
        for entry in loaded._exact.values():
            pg_sql = pg_sql_mutator(entry.domain, entry.pg_sql) if pg_sql_mutator else entry.pg_sql
            entries.append(
                prod_pg_adapter.PgSqlRegistryEntry(
                    d1_sql=entry.d1_sql,
                    pg_sql=pg_sql,
                    domain=entry.domain,
                    direction=entry.direction,
                    locks=entry.locks,
                    param_map=entry.param_map,
                    returns_id=entry.returns_id,
                )
            )
    for domain, direction, d1_sql, pg_sql, returns_id in _W5_SQL_PAIRS:
        final_pg = pg_sql_mutator(domain, pg_sql) if pg_sql_mutator else pg_sql
        entries.append(
            prod_pg_adapter.PgSqlRegistryEntry(
                d1_sql=d1_sql,
                pg_sql=final_pg,
                domain=domain,
                direction=direction,
                returns_id=returns_id,
            )
        )
    return prod_pg_adapter.PgSqlRegistry(entries)


# ---------------------------------------------------------------------------
# Snapshot Loading (7-Domain SQLite -> Isolated SQLite + Bootstrapped PG16)
# ---------------------------------------------------------------------------

def _sqlite_user_tables(scon: sqlite3.Connection, domain: str, excluded: set[tuple[str, str]], sys_tables: set[str]) -> list[str]:
    rows = scon.execute(
        "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%' ORDER BY name"
    ).fetchall()
    out: list[str] = []
    for (name,) in rows:
        tname = str(name)
        if tname in sys_tables or (domain, tname) in excluded:
            continue
        out.append(tname)
    return out


def _topological_table_order(scon: sqlite3.Connection, tables: Sequence[str]) -> list[str]:
    """Order tables so FK parents are loaded before children (handles cycles gracefully)."""
    tset = set(tables)
    deps: dict[str, set[str]] = {t: set() for t in tables}
    for t in tables:
        try:
            for row in scon.execute(f"PRAGMA foreign_key_list({_q(t)})").fetchall():
                parent = str(row[2])
                if parent in tset and parent != t:
                    deps[t].add(parent)
        except sqlite3.Error:
            pass

    ordered: list[str] = []
    remaining = dict(deps)
    while remaining:
        ready = sorted(t for t, d in remaining.items() if not d)
        if not ready:
            # Break cycle deterministically
            ready = [sorted(remaining.keys())[0]]
        for t in ready:
            ordered.append(t)
            remaining.pop(t, None)
        for d in remaining.values():
            d.difference_update(ready)
    return ordered


def _copy_sqlite_domain_into_pg(
    domain: str,
    scon: sqlite3.Connection,
    pg_conn: Any,
    *,
    excluded: set[tuple[str, str]],
    sys_tables: set[str],
) -> dict[str, int]:
    """Copy all rows from a SQLite domain snapshot into bootstrapped PG16 schema & sync sequences."""
    tables = _topological_table_order(scon, _sqlite_user_tables(scon, domain, excluded, sys_tables))
    loaded_counts: dict[str, int] = {}

    # Read sqlite_sequence highs so autoincrement IDs match D1 identically
    sqlite_seq_highs: dict[str, int] = {}
    has_seq_tbl = scon.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name='sqlite_sequence'"
    ).fetchone()
    if has_seq_tbl:
        for tname, seq_val in scon.execute("SELECT name, seq FROM sqlite_sequence").fetchall():
            if seq_val is not None:
                sqlite_seq_highs[str(tname)] = int(seq_val)

    with pg_conn.cursor() as cur:
        for table in tables:
            info = scon.execute(f"PRAGMA table_info({_q(table)})").fetchall()
            cols = [str(r[1]) for r in info]
            if not cols:
                continue
            col_list = ", ".join(_q(c) for c in cols)
            rows = scon.execute(f"SELECT {col_list} FROM {_q(table)}").fetchall()
            loaded_counts[table] = len(rows)
            if rows:
                placeholders = ", ".join(["%s"] * len(cols))
                insert_sql = f"INSERT INTO {_q(domain)}.{_q(table)} ({col_list}) VALUES ({placeholders})"
                cur.executemany(insert_sql, rows)

            # Sync PG serial / identity sequences for any integer PK column (e.g., `id`)
            for r in info:
                cname = str(r[1])
                is_pk = int(r[5]) > 0
                if not is_pk:
                    continue
                cur.execute(
                    "SELECT pg_get_serial_sequence(%s, %s)",
                    (f"{domain}.{table}", cname),
                )
                seq_row = cur.fetchone()
                seq_name = seq_row[0] if seq_row and seq_row[0] else None
                if not seq_name:
                    continue
                cur.execute(f"SELECT COALESCE(MAX({_q(cname)}), 0) FROM {_q(domain)}.{_q(table)}")
                max_row = cur.fetchone()
                pg_max = int(max_row[0] or 0) if max_row else 0
                seq_target = max(pg_max, sqlite_seq_highs.get(table, 0))
                if seq_target > 0:
                    cur.execute("SELECT setval(%s, %s, true)", (seq_name, seq_target))
    pg_conn.commit()
    return loaded_counts


class DualEngineSnapshotLoader:
    """Loads one trading day's 7-domain snapshot into isolated SQLite copies + local PG16."""

    def __init__(
        self,
        snapshot_dir: str | Path,
        pg_dsn: str,
        *,
        domains: Sequence[str] = ALL_DOMAINS,
        repo_root: Path = REPO_ROOT,
    ) -> None:
        # Fail-closed guard BEFORE touching any PG connection or files
        self.pg_db_name = pnp.assert_safe_local_test_dsn(pg_dsn)
        self.snapshot_dir = Path(snapshot_dir)
        self.pg_dsn = pg_dsn
        self.domains = tuple(domains)
        self.repo_root = repo_root
        self._tmpdir: tempfile.TemporaryDirectory[str] | None = None
        self.sqlite_paths: dict[str, Path] = {}
        self.sqlite_conns: dict[str, sqlite3.Connection] = {}
        self.initial_row_counts: dict[str, dict[str, int]] = {}

    def _find_snapshot_file(self, domain: str) -> Path:
        for ext in (".sqlite", ".db", ".sqlite3"):
            cand = self.snapshot_dir / f"{domain}{ext}"
            if cand.is_file():
                return cand
        raise FileNotFoundError(
            f"missing_domain_snapshot:{domain}:expected {self.snapshot_dir / (domain + '.sqlite')}"
        )

    def load(self) -> tuple[dict[str, sqlite3.Connection], dict[str, dict[str, int]]]:
        import psycopg  # type: ignore[import-not-found]

        excluded, sys_tables = _load_exclusions()
        self._tmpdir = tempfile.TemporaryDirectory(prefix="w5_sqlite_d1_")
        tmp_root = Path(self._tmpdir.name)

        with psycopg.connect(self.pg_dsn) as pg_conn:
            # Fail-closed live DB ownership & sv_test_* guard BEFORE any DDL
            pnp.assert_safe_parity_test_database(pg_conn)

            for domain in self.domains:
                src = self._find_snapshot_file(domain)
                dst = tmp_root / f"{domain}.sqlite"
                shutil.copy2(src, dst)
                self.sqlite_paths[domain] = dst

                scon = sqlite3.connect(str(dst))
                scon.execute("PRAGMA foreign_keys = ON")
                self.sqlite_conns[domain] = scon

                # Bootstrap official repo PG16 DDL + triggers + marker registration
                mem_scon = pnp.bootstrap_domain_schemas_for_parity(
                    domain, pg_conn, repo_root=self.repo_root
                )
                mem_scon.close()

                counts = _copy_sqlite_domain_into_pg(
                    domain, scon, pg_conn, excluded=excluded, sys_tables=sys_tables
                )
                self.initial_row_counts[domain] = counts

        return self.sqlite_conns, self.initial_row_counts

    def close(self) -> None:
        for scon in self.sqlite_conns.values():
            try:
                scon.close()
            except Exception:
                pass
        self.sqlite_conns.clear()
        if self._tmpdir is not None:
            self._tmpdir.cleanup()
            self._tmpdir = None


# ---------------------------------------------------------------------------
# Local SQLite D1 Transport (D1 Engine) + Mutatable PG Transport (PG Engine)
# ---------------------------------------------------------------------------

class LocalSqliteD1Transport:
    """D1-compatible execution facade over local isolated SQLite domain snapshots."""

    def __init__(self, sqlite_conns: Mapping[str, sqlite3.Connection]) -> None:
        self._conns = sqlite_conns

    def _conn(self, domain: str) -> sqlite3.Connection:
        norm = str(domain or "").strip().lower()
        if norm not in self._conns:
            raise RuntimeError(f"sqlite_domain_not_loaded:{norm}")
        return self._conns[norm]

    def query(
        self,
        domain: str,
        sql: str,
        params: Sequence[Any] | None = None,
        *,
        timeout: float = 60.0,
    ) -> list[dict[str, Any]]:
        del timeout
        conn = self._conn(domain)
        cur = conn.execute(sql, list(params or ()))
        if not cur.description:
            conn.commit()
            return []
        cols = [d[0] for d in cur.description]
        rows = [dict(zip(cols, row)) for row in cur.fetchall()]
        return rows

    def execute(
        self,
        domain: str,
        sql: str,
        params: Sequence[Any] | None = None,
        *,
        timeout: float = 60.0,
    ) -> dict[str, Any]:
        del timeout
        conn = self._conn(domain)
        cur = conn.execute(sql, list(params or ()))
        results: list[dict[str, Any]] = []
        if cur.description:
            cols = [d[0] for d in cur.description]
            results = [dict(zip(cols, row)) for row in cur.fetchall()]
        changes = max(0, int(cur.rowcount or 0))
        last_row_id = cur.lastrowid
        conn.commit()
        meta: dict[str, Any] = {
            "changes": changes,
            "rows_written": changes,
            "changed_db": changes > 0,
        }
        if last_row_id is not None:
            meta["last_row_id"] = int(last_row_id)
        return {"success": True, "meta": meta, "results": results}

    def batch_execute(
        self,
        domain: str,
        statements: Sequence[tuple[str, Sequence[Any]]],
        *,
        timeout: float = 30.0,
        atomic: bool = False,
    ) -> dict[str, Any]:
        del timeout
        conn = self._conn(domain)
        changes_total = 0
        try:
            for sql, params in statements:
                cur = conn.execute(sql, list(params or ()))
                if cur.rowcount and cur.rowcount > 0:
                    changes_total += int(cur.rowcount)
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        out: dict[str, Any] = {
            "total": len(statements),
            "success_count": len(statements),
            "error_count": 0,
            "changes_total": changes_total,
            "first_error": None,
            "partial_failure": False,
            "mode": "sqlite_atomic_batch" if atomic else "sqlite_batch",
        }
        if atomic:
            out["atomic"] = True
        return out

    def read_raw_batch(
        self,
        domain: str,
        requests: Sequence[Mapping[str, Any]],
        *,
        timeout: float = 60.0,
    ) -> list[list[dict[str, Any]]]:
        return [
            self.query(domain, str(req.get("sql") or ""), req.get("params") or (), timeout=timeout)
            for req in requests
        ]


class _W5MutatablePgTransport(prod_routing.PsycopgPgTransport):
    """Production PsycopgPgTransport using the run's pool + optional mutation hook for RED proofs."""

    def __init__(
        self,
        domain: str,
        *,
        pool: prod_pg_adapter.PgConnectionPool,
        pg_sql_mutator: Callable[[str, str], str] | None = None,
    ) -> None:
        super().__init__(connect_fn=lambda: None, domain=domain)
        self._pool = pool
        self._mutator = pg_sql_mutator

    @contextlib.contextmanager
    def _acquire_conn(self) -> Iterator[Any]:
        with self._pool.connection(domain=self._domain) as conn:
            yield conn

    def _maybe_mutate(self, sql: str) -> str:
        return self._mutator(self._domain, sql) if self._mutator else sql

    def query(
        self,
        sql: str,
        params: Sequence[Any] = (),
        *,
        timeout: float = 60.0,
        statement_id: str = "",
    ) -> list[dict[str, Any]]:
        return super().query(self._maybe_mutate(sql), params, timeout=timeout, statement_id=statement_id)

    def execute(
        self,
        sql: str,
        params: Sequence[Any] = (),
        *,
        timeout: float = 60.0,
        statement_id: str = "",
    ) -> dict[str, Any]:
        return super().execute(self._maybe_mutate(sql), params, timeout=timeout, statement_id=statement_id)

    def batch_execute(
        self,
        statements: Sequence[tuple[str, Sequence[Any]]],
        *,
        timeout: float = 30.0,
        statement_id: str = "batch",
    ) -> dict[str, Any]:
        mutated = [(self._maybe_mutate(s), p) for s, p in statements]
        return super().atomic_batch_execute(mutated, timeout=timeout, statement_id=statement_id)

    def atomic_batch_execute(
        self,
        statements: Sequence[tuple[str, Sequence[Any]]],
        *,
        timeout: float = 30.0,
        statement_id: str = "atomic_batch",
    ) -> dict[str, Any]:
        mutated = [(self._maybe_mutate(s), p) for s, p in statements]
        return super().atomic_batch_execute(mutated, timeout=timeout, statement_id=statement_id)


class DualEngineRuntime:
    """Unified runtime binding the SAME production code to either SQLite (D1) or PG16."""

    def __init__(
        self,
        engine: str,
        *,
        sqlite_transport: LocalSqliteD1Transport | None = None,
        pg_dsn: str | None = None,
        pg_registry: prod_pg_adapter.PgSqlRegistry | None = None,
        pg_sql_mutator: Callable[[str, str], str] | None = None,
    ) -> None:
        if engine not in ("d1", "pg"):
            raise ValueError(f"invalid_engine:{engine!r}")
        self.engine = engine
        self._sqlite = sqlite_transport
        self._pg_dsn = pg_dsn
        self._pg_registry = pg_registry
        self._pg_sql_mutator = pg_sql_mutator
        self._pool: prod_pg_adapter.PgConnectionPool | None = None
        self.routing_ctx: prod_routing.FlowRoutingContext | None = None
        self.written_tables: set[tuple[str, str]] = set()
        self.statement_count = 0

    def mark_written(self, domain: str, *tables: str) -> None:
        for t in tables:
            self.written_tables.add((domain, t))

    def query(self, domain: str, sql: str, params: Sequence[Any] | None = None) -> list[dict[str, Any]]:
        self.statement_count += 1
        return prod_d1_client.query(sql, list(params or ()), domain=domain)

    def execute(self, domain: str, sql: str, params: Sequence[Any] | None = None) -> dict[str, Any]:
        self.statement_count += 1
        return prod_d1_client.execute(sql, list(params or ()), domain=domain)

    def batch_execute(
        self,
        domain: str,
        statements: Sequence[tuple[str, Sequence[Any]]],
        *,
        atomic: bool = False,
    ) -> dict[str, Any]:
        self.statement_count += len(statements)
        stmts = [(s, list(p)) for s, p in statements]
        if atomic:
            return prod_d1_client.atomic_batch_execute(stmts, domain=domain)
        return prod_d1_client.batch_execute(stmts, domain=domain)

    def read_raw_batch(self, domain: str, requests: Sequence[Mapping[str, Any]]) -> list[list[dict[str, Any]]]:
        self.statement_count += len(requests)
        return prod_d1_client.read_raw_batch(list(requests), database_id=f"w5-{domain}", domain=domain)

    def domain_query_fn(self, domain: str) -> Callable[[str, list[Any] | None, float], list[dict[str, Any]]]:
        def _qfn(sql: str, params: list[Any] | None = None, timeout: float = 60.0) -> list[dict[str, Any]]:
            self.statement_count += 1
            return prod_d1_client.query(sql, params, timeout=timeout, domain=domain)

        return _qfn

    def domain_execute_fn(self, domain: str) -> Callable[[str, list[Any] | None, float], dict[str, Any]]:
        def _efn(sql: str, params: list[Any] | None = None, timeout: float = 60.0) -> dict[str, Any]:
            self.statement_count += 1
            return prod_d1_client.execute(sql, params, timeout=timeout, domain=domain)

        return _efn

    def domain_batch_fn(self, domain: str) -> Callable[[list[tuple[str, list[Any]]]], dict[str, Any]]:
        def _bfn(statements: list[tuple[str, list[Any]]]) -> dict[str, Any]:
            self.statement_count += len(statements)
            return prod_d1_client.batch_execute(statements, domain=domain)

        return _bfn

    @contextlib.contextmanager
    def active(self) -> Iterator["DualEngineRuntime"]:
        """Bind FlowRoutingContext + production pg_d1_adapter (PG) or LocalSqliteD1Transport (D1)."""
        if self.engine == "d1":
            if self._sqlite is None:
                raise RuntimeError("w5_d1_runtime_missing_sqlite_transport")
            decisions = {
                dom: prod_routing.DomainRoutingDecision(
                    domain=dom, engine="d1", raw_mode="d1_only", release_ref="w5-replay"
                )
                for dom in ALL_DOMAINS
            }
            ctx = prod_routing.FlowRoutingContext(decisions, flow_id="w5:d1")
            self.routing_ctx = ctx

            orig_query = prod_d1_client.query
            orig_execute = prod_d1_client.execute
            orig_batch = prod_d1_client.batch_execute
            orig_atomic = prod_d1_client.atomic_batch_execute
            orig_raw_batch = prod_d1_client.read_raw_batch

            sqlite_tr = self._sqlite

            def _d1_query(sql: str, params: list[Any] | None = None, timeout: float = 60.0, *, database_id: str | None = None, domain: str | None = None) -> list[dict]:
                dom = domain or prod_pg_adapter.resolve_domain_for_database_id(database_id) or "core"
                return sqlite_tr.query(dom, sql, params, timeout=timeout)

            def _d1_execute(sql: str, params: list[Any] | None = None, timeout: float = 60.0, *, database_id: str | None = None, domain: str | None = None) -> dict:
                dom = domain or prod_pg_adapter.resolve_domain_for_database_id(database_id) or "core"
                return sqlite_tr.execute(dom, sql, params, timeout=timeout)

            def _d1_batch(statements: list[tuple[str, list[Any]]], timeout: float = 30.0, chunk_size: int = 250, *, database_id: str | None = None, domain: str | None = None) -> dict:
                del chunk_size
                dom = domain or prod_pg_adapter.resolve_domain_for_database_id(database_id) or "core"
                return sqlite_tr.batch_execute(dom, statements, timeout=timeout, atomic=False)

            def _d1_atomic(statements: list[tuple[str, list[Any]]], timeout: float = 30.0, *, database_id: str | None = None, domain: str | None = None) -> dict:
                dom = domain or prod_pg_adapter.resolve_domain_for_database_id(database_id) or "core"
                return sqlite_tr.batch_execute(dom, statements, timeout=timeout, atomic=True)

            def _d1_raw_batch(requests: list[dict], *, database_id: str, timeout: float = 60.0, max_attempts: int | None = None, domain: str | None = None) -> list[list[dict]]:
                del max_attempts
                dom = domain or prod_pg_adapter.resolve_domain_for_database_id(database_id) or "core"
                return sqlite_tr.read_raw_batch(dom, requests, timeout=timeout)

            prod_d1_client.query = _d1_query  # type: ignore[assignment]
            prod_d1_client.execute = _d1_execute  # type: ignore[assignment]
            prod_d1_client.batch_execute = _d1_batch  # type: ignore[assignment]
            prod_d1_client.atomic_batch_execute = _d1_atomic  # type: ignore[assignment]
            prod_d1_client.read_raw_batch = _d1_raw_batch  # type: ignore[assignment]
            try:
                with prod_routing.flow_routing_scope(ctx):
                    yield self
            finally:
                prod_d1_client.query = orig_query  # type: ignore[assignment]
                prod_d1_client.execute = orig_execute  # type: ignore[assignment]
                prod_d1_client.batch_execute = orig_batch  # type: ignore[assignment]
                prod_d1_client.atomic_batch_execute = orig_atomic  # type: ignore[assignment]
                prod_d1_client.read_raw_batch = orig_raw_batch  # type: ignore[assignment]
                self.routing_ctx = None
            return

        # PG mode: route 100% through unmodified production `d1_client` -> `pg_d1_adapter`
        # AND `pg_native_routing` (`routed_*` for execution/research)!
        import psycopg  # type: ignore[import-not-found]

        if not self._pg_dsn:
            raise RuntimeError("w5_pg_runtime_missing_dsn")
        pnp.assert_safe_local_test_dsn(self._pg_dsn)
        dsn = self._pg_dsn

        def _connect() -> Any:
            return psycopg.connect(dsn)

        pool = prod_pg_adapter.PgConnectionPool(max_size=prod_pg_adapter.MAX_POOL_CONNECTIONS, connect_fn=_connect)
        self._pool = pool
        registry = self._pg_registry or build_w5_pg_sql_registry(pg_sql_mutator=self._pg_sql_mutator)

        decisions = {
            dom: prod_routing.DomainRoutingDecision(
                domain=dom, engine="pg", raw_mode="pg_native", release_ref="w5-replay"
            )
            for dom in ALL_DOMAINS
        }
        transports = {
            dom: _W5MutatablePgTransport(dom, pool=pool, pg_sql_mutator=self._pg_sql_mutator)
            for dom in ALL_DOMAINS
        }
        ctx = prod_routing.FlowRoutingContext(
            decisions, flow_id="w5:pg", pg_transports=transports
        )
        self.routing_ctx = ctx

        prev_registry = prod_pg_adapter._ACTIVE_REGISTRY
        prod_pg_adapter.set_process_pg_pool(pool)
        prod_pg_adapter.register_pg_sql_registry(registry)
        try:
            with prod_routing.flow_routing_scope(ctx):
                yield self
        finally:
            prod_pg_adapter.register_pg_sql_registry(prev_registry)
            prod_pg_adapter.set_process_pg_pool(None)
            pool.close_all()
            self._pool = None
            self.routing_ctx = None


# ---------------------------------------------------------------------------
# 4-Phase E2E Production Lifecycle Flow (Pre-Market -> Intraday -> Post-Market -> Strategy-Learning)
# ---------------------------------------------------------------------------

def _phase_pre_market(
    trade_date: str,
    runtime: DualEngineRuntime,
    cassette: w5c.CassetteReplayer,
) -> dict[str, Any]:
    """Phase 1: Pre-Market (risk assessment, screener funnel, daily recommendations, pending buy plan)."""
    trading_cfg = cassette.kv_get_json("trading:config", default={"max_position_pct": 0.20, "buy_conf_threshold": 0.60})
    adaptive_cfg = cassette.kv_get_json("ml:adaptive_params", default={"conf_delta": 0.0})
    us_leading = cassette.kv_get_json(f"us:leading:{trade_date}", default={"vix": 16.5, "sox_ret": 0.012})

    stocks = runtime.query(
        "core",
        "SELECT id, symbol, name, market, sector FROM stocks WHERE in_current_watchlist = 1 ORDER BY id ASC",
    )
    prior_prices = runtime.query(
        "market",
        (
            "SELECT stock_id, date, close, volume FROM stock_prices "
            "WHERE date = (SELECT MAX(date) FROM stock_prices WHERE date < ?) ORDER BY stock_id ASC"
        ),
        [trade_date],
    )
    prior_by_stock = {int(r["stock_id"]): r for r in prior_prices}

    modal_pre = cassette.fetch_modal_inference("pre_market_scoring", trade_date)
    scores_by_sym: dict[str, dict[str, Any]] = modal_pre.get("scores") or {}
    vix_val = float(us_leading.get("vix", 16.5))
    twii_close = float(modal_pre.get("twii_close", 23150.0))
    risk_score = int(modal_pre.get("risk_score", 28))
    risk_level = str(modal_pre.get("risk_level", "low"))

    runtime.execute(
        "core",
        (
            "INSERT INTO market_risk (date, vix, vix_level, twii_close, risk_score, risk_level, risk_summary) "
            "VALUES (?, ?, ?, ?, ?, ?, ?) "
            "ON CONFLICT(date) DO UPDATE SET vix=excluded.vix, vix_level=excluded.vix_level, "
            "twii_close=excluded.twii_close, risk_score=excluded.risk_score, "
            "risk_level=excluded.risk_level, risk_summary=excluded.risk_summary"
        ),
        [
            trade_date,
            vix_val,
            "normal" if vix_val < 20.0 else "elevated",
            twii_close,
            risk_score,
            risk_level,
            f"w5_premarket_risk:{risk_level}",
        ],
    )
    runtime.mark_written("core", "market_risk")

    run_id = f"w5-funnel-{trade_date}"
    buy_threshold = float(trading_cfg.get("buy_conf_threshold", 0.60)) + float(adaptive_cfg.get("conf_delta", 0.0))

    candidates: list[dict[str, Any]] = []
    for s in stocks:
        sym = str(s["symbol"])
        sid = int(s["id"])
        sc = scores_by_sym.get(sym) or {}
        prior = prior_by_stock.get(sid) or {}
        prev_close = float(prior.get("close") or sc.get("entry_price") or 100.0)
        chip_s = float(sc.get("chip_score", 0.7))
        tech_s = float(sc.get("tech_score", 0.72))
        mom_s = float(sc.get("momentum_score", 0.68))
        ml_s = float(sc.get("ml_score", 0.75))
        total_s = round(0.25 * chip_s + 0.25 * tech_s + 0.20 * mom_s + 0.30 * ml_s, 6)
        conf = float(sc.get("confidence", ml_s))
        is_buy = 1 if conf >= buy_threshold else 0
        candidates.append(
            {
                "stock_id": sid,
                "symbol": sym,
                "name": str(s["name"]),
                "sector": str(s.get("sector") or "tech"),
                "score": total_s,
                "confidence": conf,
                "has_buy_signal": is_buy,
                "signal": "BUY" if is_buy else "HOLD",
                "current_price": prev_close,
                "chip_score": chip_s,
                "tech_score": tech_s,
                "momentum_score": mom_s,
                "ml_score": ml_s,
            }
        )
    candidates.sort(key=lambda c: (-c["score"], c["symbol"]))

    buy_candidates = [c for c in candidates if c["has_buy_signal"] == 1]

    runtime.execute(
        "ops",
        (
            "INSERT INTO screener_funnel_runs "
            "(run_id, date, status, universe_count, candidate_count, final_count, emerging_count, metadata) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?) "
            "ON CONFLICT(run_id) DO UPDATE SET status=excluded.status, final_count=excluded.final_count"
        ),
        [
            run_id,
            trade_date,
            "success",
            len(stocks),
            len(candidates),
            len(buy_candidates),
            0,
            json.dumps({"threshold": buy_threshold, "risk_level": risk_level}, sort_keys=True),
        ],
    )
    runtime.mark_written("ops", "screener_funnel_runs")

    for rank, cand in enumerate(candidates, start=1):
        comp_json = json.dumps(
            {
                "chip": cand["chip_score"],
                "tech": cand["tech_score"],
                "momentum": cand["momentum_score"],
                "ml": cand["ml_score"],
            },
            sort_keys=True,
        )
        runtime.execute(
            "core",
            (
                "INSERT INTO daily_recommendations "
                "(date, stock_id, symbol, name, sector, rank, score, signal, confidence, reason, "
                "has_buy_signal, current_price, chip_score, tech_score, momentum_score, ml_score, score_components) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) "
                "ON CONFLICT(date, stock_id) DO UPDATE SET "
                "rank=excluded.rank, score=excluded.score, signal=excluded.signal, "
                "confidence=excluded.confidence, reason=excluded.reason, has_buy_signal=excluded.has_buy_signal, "
                "current_price=excluded.current_price, chip_score=excluded.chip_score, "
                "tech_score=excluded.tech_score, momentum_score=excluded.momentum_score, "
                "ml_score=excluded.ml_score, score_components=excluded.score_components"
            ),
            [
                trade_date,
                cand["stock_id"],
                cand["symbol"],
                cand["name"],
                cand["sector"],
                rank,
                cand["score"],
                cand["signal"],
                cand["confidence"],
                f"w5_rank_{rank}",
                cand["has_buy_signal"],
                cand["current_price"],
                cand["chip_score"],
                cand["tech_score"],
                cand["momentum_score"],
                cand["ml_score"],
                comp_json,
            ],
        )
        runtime.execute(
            "market",
            (
                "INSERT INTO screener_selection_history (date, stock_id, symbol, score, industry) "
                "VALUES (?, ?, ?, ?, ?) "
                "ON CONFLICT(date, symbol) DO UPDATE SET score=excluded.score, industry=excluded.industry"
            ),
            [trade_date, cand["stock_id"], cand["symbol"], cand["score"], cand["sector"]],
        )
        runtime.execute(
            "ops",
            (
                "INSERT INTO screener_funnel_items "
                "(run_id, date, symbol, name, stage, decision, reason_code, score_before, score_after, rank, evidence) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
            ),
            [
                run_id,
                trade_date,
                cand["symbol"],
                cand["name"],
                "final_rank",
                "keep" if cand["has_buy_signal"] else "drop",
                "above_threshold" if cand["has_buy_signal"] else "below_threshold",
                cand["score"],
                cand["score"],
                rank,
                comp_json,
            ],
        )
    runtime.mark_written("core", "daily_recommendations")
    runtime.mark_written("market", "screener_selection_history")
    runtime.mark_written("ops", "screener_funnel_items")

    pb_res = runtime.execute(
        "paper",
        (
            "INSERT INTO pending_buy_runs (trade_date, source_reco_date, status, debate_status, candidate_count) "
            "VALUES (?, ?, 'ready', 'completed', ?)"
        ),
        [trade_date, trade_date, len(buy_candidates)],
    )
    pending_run_id = int(pb_res["meta"]["last_row_id"])
    runtime.mark_written("paper", "pending_buy_runs")

    for cand in buy_candidates:
        entry = cand["current_price"]
        runtime.execute(
            "paper",
            (
                "INSERT INTO pending_buy_items "
                "(run_id, symbol, name, signal, confidence, ml_entry_price, ml_stop_loss, ml_target1, ml_target2, "
                "reason, debate_verdict, debate_status, execution_status, risk_pct, kelly_pct, chip_score, tech_score, ml_score, score, source) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'APPROVE', 'completed', 'pending', ?, ?, ?, ?, ?, ?, 'w5_premarket')"
            ),
            [
                pending_run_id,
                cand["symbol"],
                cand["name"],
                "BUY",
                cand["confidence"],
                entry,
                round(entry * 0.94, 4),
                round(entry * 1.08, 4),
                round(entry * 1.15, 4),
                f"premarket_score:{cand['score']}",
                0.02,
                0.10,
                cand["chip_score"],
                cand["tech_score"],
                cand["ml_score"],
                cand["score"],
            ],
        )
    runtime.mark_written("paper", "pending_buy_items")

    runtime.execute(
        "ops",
        (
            "INSERT INTO pipeline_stage_runs "
            "(business_date, stage, canonical_run_id, status, processed_count, expected_count, persisted_count, attempt_count) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, 1) "
            "ON CONFLICT(business_date, stage) DO UPDATE SET "
            "status=excluded.status, processed_count=excluded.processed_count, "
            "expected_count=excluded.expected_count, persisted_count=excluded.persisted_count, "
            "attempt_count=pipeline_stage_runs.attempt_count + 1"
        ),
        [trade_date, "pre_market", f"w5-pre-{trade_date}", "success", len(candidates), len(stocks), len(buy_candidates)],
    )
    runtime.mark_written("ops", "pipeline_stage_runs")
    cassette.record_unreplayable_encounter("telegram_line_notifications", phase="pre_market", note="premarket_briefing_suppressed")
    return {"pending_run_id": pending_run_id, "buy_candidates": buy_candidates, "stocks": stocks}


def _phase_intraday(
    trade_date: str,
    runtime: DualEngineRuntime,
    cassette: w5c.CassetteReplayer,
    pre_ctx: Mapping[str, Any],
) -> dict[str, Any]:
    """Phase 2: Intraday (broker quote bars, broker execution repo lifecycle, risk audit, paper fills)."""
    quotes_payload = cassette.fetch_broker_quote("intraday_bars", trade_date)
    bars: list[dict[str, Any]] = quotes_payload.get("bars") or []

    for bar in bars:
        runtime.execute(
            "market",
            (
                "INSERT INTO intraday_minute_bars "
                "(trade_date, symbol, minute_start, open, high, low, close, volume, source, session_epoch, source_event_at) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) "
                "ON CONFLICT(trade_date, symbol, minute_start) DO UPDATE SET "
                "open=excluded.open, high=excluded.high, low=excluded.low, close=excluded.close, volume=excluded.volume"
            ),
            [
                trade_date,
                str(bar["symbol"]),
                str(bar["minute_start"]),
                float(bar["open"]),
                float(bar["high"]),
                float(bar["low"]),
                float(bar["close"]),
                int(bar["volume"]),
                str(bar.get("source", "shioaji_cassette")),
                int(bar.get("session_epoch", 1)),
                str(bar.get("source_event_at", f"{trade_date}T01:05:00Z")),
            ],
        )
    runtime.mark_written("market", "intraday_minute_bars")

    # Execute REAL production D1BrokerExecutionRepository against D1 or PG!
    exec_repo = D1BrokerExecutionRepository(
        query_fn=runtime.domain_query_fn("execution"),
        execute_fn=runtime.domain_execute_fn("execution"),
        routing=runtime.routing_ctx,
    )
    pending_run_id = int(pre_ctx["pending_run_id"])
    buy_candidates: list[dict[str, Any]] = list(pre_ctx.get("buy_candidates") or [])
    fill_quotes: dict[str, float] = quotes_payload.get("fill_prices") or {}

    account_rows = runtime.query(
        "paper",
        "SELECT id, name, cash, initial_cash FROM paper_accounts WHERE id = ? LIMIT 1",
        [1],
    )
    account_id = int(account_rows[0]["id"]) if account_rows else 1
    filled_count = 0

    for idx, cand in enumerate(buy_candidates):
        sym = str(cand["symbol"])
        fill_price = float(fill_quotes.get(sym, cand["current_price"]))
        shares = 1000
        idem_key = f"w5:{trade_date}:buy:{sym}:{account_id}"
        packet = {
            "idempotency_key": idem_key,
            "trade_date": trade_date,
            "approval": {"scope": "w5_paper_parity_replay"},
            "intent": {
                "accountId": account_id,
                "tradeDate": trade_date,
                "symbol": sym,
                "side": "buy",
                "requestedShares": shares,
                "limitPrice": fill_price,
                "orderLegs": [
                    {
                        "lotType": "board_lot",
                        "shares": shares,
                        "finlabQuantity": 1,
                    }
                ],
            },
        }
        res = exec_repo.reserve_intent(packet)
        intent_id = str(res["intent_id"])
        legs = exec_repo.list_legs(intent_id)
        if legs:
            leg_key = str(legs[0]["leg_key"])
            claimed = exec_repo.claim_leg(intent_id, leg_key)
            if claimed:
                leg_id = str(claimed["leg_id"])
                broker_oid = f"W5ORD-{trade_date.replace('-', '')}-{idx + 1:03d}"
                exec_repo.mark_submit_ack(
                    leg_id,
                    broker_oid,
                    {
                        "event_id": f"ack-{broker_oid}",
                        "event_time": f"{trade_date}T01:10:00Z",
                        "broker_order_id": broker_oid,
                        "status": "ACKNOWLEDGED",
                    },
                )
                exec_repo.record_broker_event(
                    "DEAL_CALLBACK",
                    {
                        "event_id": f"deal-{broker_oid}",
                        "event_time": f"{trade_date}T01:10:05Z",
                        "exchange_sequence": f"SEQ-{idx + 1:04d}",
                        "broker_order_id": broker_oid,
                        "client_tag": str(claimed["client_tag"]),
                        "status": "FILLED",
                        "filled_shares": shares,
                        "average_fill_price": fill_price,
                    },
                    source="shioaji_cassette",
                )
        runtime.mark_written(
            "execution",
            "broker_execution_intents",
            "broker_execution_legs",
            "broker_execution_events",
        )

        # Risk audit log
        runtime.execute(
            "execution",
            (
                "INSERT INTO risk_audit_log "
                "(trigger_event, account_id, symbol, side, decision, halt, triggered_count, severity, "
                "max_position_pct, buy_conf_threshold, sell_conf_threshold, risk_state_json, config_version) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
            ),
            [
                "intraday_order_precheck",
                account_id,
                sym,
                "buy",
                "ALLOW",
                0,
                0,
                "normal",
                0.20,
                0.60,
                0.55,
                json.dumps({"halt": False, "symbol": sym, "trade_date": trade_date}, sort_keys=True),
                "w5-cfg-v1",
            ],
        )
        runtime.mark_written("execution", "risk_audit_log")

        # Paper order + account cash + position + settlement + execution event
        gross = round(fill_price * shares, 4)
        commission = round(gross * 0.001425, 4)
        tax = 0.0
        total_cost = round(gross + commission + tax, 4)

        runtime.execute(
            "paper",
            "UPDATE paper_accounts SET cash = cash - ? WHERE id = ?",
            [total_cost, account_id],
        )
        ord_res = runtime.execute(
            "paper",
            (
                "INSERT INTO paper_orders "
                "(account_id, symbol, name, side, shares, price, commission, tax, total_cost, source, signal, confidence, note) "
                "VALUES (?, ?, ?, 'buy', ?, ?, ?, ?, ?, 'w5_intraday', ?, ?, ?)"
            ),
            [
                account_id,
                sym,
                cand["name"],
                shares,
                fill_price,
                commission,
                tax,
                total_cost,
                "BUY",
                cand["confidence"],
                f"w5_exec:{intent_id[:8]}",
            ],
        )
        order_id = int(ord_res["meta"]["last_row_id"])
        runtime.execute(
            "paper",
            (
                "INSERT INTO paper_positions "
                "(account_id, symbol, name, shares, avg_cost, entry_price, entry_date, initial_stop, trailing_stop, highest_since_entry, original_shares) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) "
                "ON CONFLICT(account_id, symbol) DO UPDATE SET "
                "shares = paper_positions.shares + excluded.shares, "
                "avg_cost = ((paper_positions.shares * paper_positions.avg_cost) + (excluded.shares * excluded.avg_cost)) "
                "/ (paper_positions.shares + excluded.shares), "
                "highest_since_entry = MAX(COALESCE(paper_positions.highest_since_entry, excluded.highest_since_entry), excluded.highest_since_entry)"
            ),
            [
                account_id,
                sym,
                cand["name"],
                shares,
                fill_price,
                fill_price,
                trade_date,
                round(fill_price * 0.94, 4),
                round(fill_price * 0.95, 4),
                fill_price,
                shares,
            ],
        )
        settle_date = (dt.date.fromisoformat(trade_date) + dt.timedelta(days=2)).isoformat()
        runtime.execute(
            "paper",
            (
                "INSERT INTO paper_settlements (account_id, order_id, symbol, side, amount, trade_date, settlement_date, settled) "
                "VALUES (?, ?, ?, 'buy', ?, ?, ?, 0)"
            ),
            [account_id, order_id, sym, total_cost, trade_date, settle_date],
        )
        runtime.execute(
            "paper",
            (
                "INSERT INTO paper_execution_events "
                "(account_id, trade_date, symbol, side, event_type, status, reason, detail_json, order_id, pending_run_id, source) "
                "VALUES (?, ?, ?, 'buy', 'FILL', 'filled', 'cassette_fill', ?, ?, ?, 'w5_intraday')"
            ),
            [
                account_id,
                trade_date,
                sym,
                json.dumps({"shares": shares, "intent_id": intent_id}, sort_keys=True),
                order_id,
                pending_run_id,
            ],
        )
        runtime.execute(
            "paper",
            "UPDATE pending_buy_items SET execution_status = 'executed' WHERE run_id = ? AND symbol = ?",
            [pending_run_id, sym],
        )
        runtime.mark_written(
            "paper",
            "paper_accounts",
            "paper_orders",
            "paper_positions",
            "paper_settlements",
            "paper_execution_events",
            "pending_buy_items",
        )
        filled_count += 1

    runtime.execute(
        "ops",
        (
            "INSERT INTO pipeline_stage_runs "
            "(business_date, stage, canonical_run_id, status, processed_count, expected_count, persisted_count, attempt_count) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, 1) "
            "ON CONFLICT(business_date, stage) DO UPDATE SET "
            "status=excluded.status, processed_count=excluded.processed_count, "
            "expected_count=excluded.expected_count, persisted_count=excluded.persisted_count, "
            "attempt_count=pipeline_stage_runs.attempt_count + 1"
        ),
        [trade_date, "intraday", f"w5-intra-{trade_date}", "success", len(bars), len(bars), filled_count],
    )
    runtime.mark_written("ops", "pipeline_stage_runs")
    cassette.record_unreplayable_encounter("live_shioaji_order_submission", phase="intraday", note="replayed_via_cassette")
    return {"filled_count": filled_count, "account_id": account_id}


def _phase_post_market(
    trade_date: str,
    runtime: DualEngineRuntime,
    cassette: w5c.CassetteReplayer,
    pre_ctx: Mapping[str, Any],
    intra_ctx: Mapping[str, Any],
) -> dict[str, Any]:
    """Phase 3: Post-Market (EOD OHLCV upsert, mark-to-market NAV snapshot, ML next-day predictions, ops telemetry)."""
    eod_payload = cassette.fetch_broker_quote("eod_closes", trade_date)
    eod_rows: list[dict[str, Any]] = eod_payload.get("prices") or []
    close_by_sym: dict[str, float] = {}
    stock_by_sym = {str(s["symbol"]): int(s["id"]) for s in pre_ctx.get("stocks") or []}

    for row in eod_rows:
        sym = str(row["symbol"])
        sid = int(row.get("stock_id") or stock_by_sym[sym])
        close_px = float(row["close"])
        close_by_sym[sym] = close_px
        runtime.execute(
            "market",
            (
                "INSERT INTO stock_prices (stock_id, date, open, high, low, close, adj_close, volume, avg_price) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?) "
                "ON CONFLICT(stock_id, date) DO UPDATE SET "
                "open=excluded.open, high=excluded.high, low=excluded.low, close=excluded.close, "
                "adj_close=excluded.adj_close, volume=excluded.volume, avg_price=excluded.avg_price"
            ),
            [
                sid,
                trade_date,
                float(row["open"]),
                float(row["high"]),
                float(row["low"]),
                close_px,
                close_px,
                int(row["volume"]),
                float(row.get("avg_price", close_px)),
            ],
        )
    if eod_rows:
        runtime.execute(
            "market",
            (
                "INSERT INTO market_trading_sessions (session_date, source, sample_size) VALUES (?, ?, ?) "
                "ON CONFLICT(session_date) DO UPDATE SET source=excluded.source, sample_size=excluded.sample_size"
            ),
            [trade_date, "w5_eod_cassette", len(eod_rows)],
        )
    runtime.mark_written("market", "stock_prices", "market_trading_sessions")

    # Mark-to-market paper NAV snapshot
    account_id = int(intra_ctx.get("account_id", 1))
    acct = runtime.query(
        "paper",
        "SELECT id, name, cash, initial_cash FROM paper_accounts WHERE id = ? LIMIT 1",
        [account_id],
    )[0]
    positions = runtime.query(
        "paper",
        "SELECT symbol, shares, avg_cost FROM paper_positions WHERE account_id = ? ORDER BY symbol ASC",
        [account_id],
    )
    cash = float(acct["cash"])
    initial_cash = float(acct["initial_cash"])
    pos_value = round(
        sum(int(p["shares"]) * float(close_by_sym.get(str(p["symbol"]), p["avg_cost"])) for p in positions),
        4,
    )
    total_value = round(cash + pos_value, 4)
    pnl = round(total_value - initial_cash, 4)
    pnl_pct = round((pnl / initial_cash) * 100.0, 6) if initial_cash > 0 else 0.0

    runtime.execute(
        "paper",
        (
            "INSERT INTO paper_daily_snapshots (account_id, date, cash, positions_value, total_value, pnl, pnl_pct) "
            "VALUES (?, ?, ?, ?, ?, ?, ?) "
            "ON CONFLICT(account_id, date) DO UPDATE SET "
            "cash=excluded.cash, positions_value=excluded.positions_value, "
            "total_value=excluded.total_value, pnl=excluded.pnl, pnl_pct=excluded.pnl_pct"
        ),
        [account_id, trade_date, cash, pos_value, total_value, pnl, pnl_pct],
    )
    runtime.mark_written("paper", "paper_daily_snapshots")

    # Paper decision attribution
    for cand in pre_ctx.get("buy_candidates") or []:
        base_s = float(cand["score"])
        chal_s = round(base_s + 0.015, 6)
        runtime.execute(
            "paper",
            (
                "INSERT INTO paper_decision_attribution "
                "(trade_date, symbol, decision, paper_lane, candidate_source, baseline_score, challenger_score, decision_delta, evidence_sources_json) "
                "VALUES (?, ?, ?, 'active', 'w5_screener', ?, ?, ?, ?)"
            ),
            [
                trade_date,
                cand["symbol"],
                cand["signal"],
                base_s,
                chal_s,
                round(chal_s - base_s, 6),
                json.dumps({"source": "w5_postmarket", "trade_date": trade_date}, sort_keys=True),
            ],
        )
    runtime.mark_written("paper", "paper_decision_attribution")

    # Modal post-market ML forecasts -> learning.predictions
    modal_post = cassette.fetch_modal_inference("post_market_predictions", trade_date)
    preds: list[dict[str, Any]] = modal_post.get("predictions") or []
    for pred in preds:
        sym = str(pred["symbol"])
        sid = int(pred.get("stock_id") or stock_by_sym[sym])
        entry = float(close_by_sym.get(sym, pred["entry_price"]))
        runtime.execute(
            "learning",
            (
                "INSERT INTO predictions "
                "(stock_id, model_name, prediction_date, horizon, rmse, mape, direction_accuracy, best_model, "
                "forecast_data, entry_price, stop_loss, target1, target2, trade_signal, predicted_direction, "
                "predicted_price, market_risk_level, market_risk_score, feature_version) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
            ),
            [
                sid,
                str(pred.get("model_name", "active8_ensemble")),
                trade_date,
                int(pred.get("horizon", 5)),
                float(pred.get("rmse", 1.25)),
                float(pred.get("mape", 0.018)),
                float(pred.get("direction_accuracy", 0.62)),
                1,
                json.dumps(pred.get("forecast_data", {"h5_ret": 0.035}), sort_keys=True),
                entry,
                round(entry * 0.94, 4),
                round(entry * 1.06, 4),
                round(entry * 1.12, 4),
                str(pred.get("trade_signal", "buy")),
                str(pred.get("predicted_direction", "up")),
                float(pred.get("predicted_price", round(entry * 1.04, 4))),
                "low",
                28,
                "v5-w5-parity",
            ],
        )
    runtime.mark_written("learning", "predictions")

    # Ops observability event + stage run
    runtime.execute(
        "ops",
        (
            "INSERT INTO observability_events "
            "(event_id, date, severity, domain, source, status, title, summary, owner, evidence) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
        ),
        [
            f"w5-post-{trade_date}",
            trade_date,
            "ok",
            "ops",
            "w5_post_market",
            "complete",
            "Post-market E2E replay complete",
            f"eod_prices={len(eod_rows)} predictions={len(preds)}",
            "w5_harness",
            json.dumps({"eod_count": len(eod_rows), "pred_count": len(preds)}, sort_keys=True),
        ],
    )
    runtime.execute(
        "ops",
        (
            "INSERT INTO pipeline_stage_runs "
            "(business_date, stage, canonical_run_id, status, processed_count, expected_count, persisted_count, attempt_count) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, 1) "
            "ON CONFLICT(business_date, stage) DO UPDATE SET "
            "status=excluded.status, processed_count=excluded.processed_count, "
            "expected_count=excluded.expected_count, persisted_count=excluded.persisted_count, "
            "attempt_count=pipeline_stage_runs.attempt_count + 1"
        ),
        [trade_date, "post_market", f"w5-post-{trade_date}", "success", len(eod_rows), len(eod_rows), len(preds)],
    )
    runtime.mark_written("ops", "observability_events", "pipeline_stage_runs")

    # Isolated KV write (diffed across D1 vs PG runs!)
    cassette.kv_put(
        f"last_post_market:{trade_date}",
        {"trade_date": trade_date, "eod_count": len(eod_rows), "prediction_count": len(preds)},
    )
    cassette.record_unreplayable_encounter("live_r2_gcs_prod_writes", phase="post_market", note="cold_archive_suppressed")
    return {"eod_count": len(eod_rows), "prediction_count": len(preds)}


def _phase_strategy_learning(
    trade_date: str,
    runtime: DualEngineRuntime,
    cassette: w5c.CassetteReplayer,
    pre_ctx: Mapping[str, Any],
) -> dict[str, Any]:
    """Phase 4: Strategy Learning (decision log, ops learning run, production research_trial_ledger)."""
    preds = runtime.query(
        "learning",
        (
            "SELECT id, stock_id, model_name, trade_signal, predicted_price, entry_price "
            "FROM predictions WHERE prediction_date = ? ORDER BY id ASC"
        ),
        [trade_date],
    )
    sym_by_stock = {int(s["id"]): (str(s["symbol"]), str(s["name"])) for s in pre_ctx.get("stocks") or []}
    snapshots = runtime.query(
        "paper",
        "SELECT account_id, date, total_value, pnl_pct FROM paper_daily_snapshots WHERE date = ? ORDER BY account_id ASC",
        [trade_date],
    )
    day_pnl_pct = float(snapshots[0]["pnl_pct"]) if snapshots else 0.0

    written_decisions = 0
    for pred in preds:
        sid = int(pred["stock_id"])
        sym, name = sym_by_stock.get(sid, (f"S{sid}", f"Stock {sid}"))
        entry_px = float(pred.get("entry_price") or 1.0)
        pred_px = float(pred.get("predicted_price") or entry_px)
        expected_ret = round((pred_px - entry_px) / entry_px, 6) if entry_px > 0 else 0.0
        matched = 1 if expected_ret >= 0.02 else 0
        decision_id = hashlib.sha256(f"{trade_date}:{sym}:strat_mom_v1".encode("utf-8")).hexdigest()[:24]
        runtime.execute(
            "learning",
            (
                "INSERT INTO strategy_decision_log "
                "(decision_id, date, symbol, name, strategy_id, strategy_version, strategy_status, alpha_bucket, "
                "matched, match_score, reason_code, context_json, evidence_json, evaluable, "
                "evaluation_contract_version, evaluability_status) "
                "VALUES (?, ?, ?, ?, ?, ?, 'active', ?, ?, ?, ?, ?, ?, 1, 'w5-parity-v1', 'EVALUABLE') "
                "ON CONFLICT(date, symbol, strategy_id, strategy_version) DO UPDATE SET "
                "matched=excluded.matched, match_score=excluded.match_score, reason_code=excluded.reason_code"
            ),
            [
                decision_id,
                trade_date,
                sym,
                name,
                "strat_mom_v1",
                "1.0.0",
                "core_alpha",
                matched,
                expected_ret,
                "expected_return_pass" if matched else "expected_return_low",
                json.dumps({"day_pnl_pct": day_pnl_pct, "model": pred["model_name"]}, sort_keys=True),
                json.dumps({"expected_ret": expected_ret, "signal": pred["trade_signal"]}, sort_keys=True),
            ],
        )
        written_decisions += 1
    runtime.mark_written("learning", "strategy_decision_log")

    runtime.execute(
        "ops",
        (
            "INSERT INTO strategy_learning_runs "
            "(business_date, canonical_run_id, producer_run_id, status, expected_candidates, "
            "processed_candidates, strategy_count, expected_decision_rows, persisted_decision_rows, "
            "attempt_count, production_authority_intent, policy_closure_status) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 1, 0, 'materialized') "
            "ON CONFLICT(business_date) DO UPDATE SET "
            "status=excluded.status, processed_candidates=excluded.processed_candidates, "
            "persisted_decision_rows=excluded.persisted_decision_rows"
        ),
        [
            trade_date,
            f"w5-learn-{trade_date}",
            f"w5-post-{trade_date}",
            "success",
            len(preds),
            len(preds),
            1,
            len(preds),
            written_decisions,
        ],
    )
    runtime.execute(
        "ops",
        (
            "INSERT INTO pipeline_stage_runs "
            "(business_date, stage, canonical_run_id, status, processed_count, expected_count, persisted_count, attempt_count) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, 1) "
            "ON CONFLICT(business_date, stage) DO UPDATE SET "
            "status=excluded.status, processed_count=excluded.processed_count, "
            "expected_count=excluded.expected_count, persisted_count=excluded.persisted_count, "
            "attempt_count=pipeline_stage_runs.attempt_count + 1"
        ),
        [trade_date, "strategy_learning", f"w5-learn-{trade_date}", "success", len(preds), len(preds), written_decisions],
    )
    runtime.mark_written("ops", "strategy_learning_runs", "pipeline_stage_runs")

    # Execute REAL production research_trial_ledger (immutable triggers + DualSql routed_query/routed_batch_execute)!
    run_key = f"w5-research-{trade_date}"
    src_sha = hashlib.sha256(f"w5-source:{trade_date}".encode("utf-8")).hexdigest()
    source_ref = {"pointer": f"cassette://w5/{trade_date}/learning_bundle.json", "sha256": src_sha}

    r_query = runtime.domain_query_fn("research")
    r_batch = runtime.domain_batch_fn("research")

    src_rec = prod_research_ledger.observation(
        "source",
        run_key=run_key,
        logical_id=f"src-{trade_date}",
        source=source_ref,
        content={"trade_date": trade_date, "prediction_count": len(preds)},
    )
    trial_rec = prod_research_ledger.observation(
        "trial",
        run_key=run_key,
        logical_id="trial-0",
        source=source_ref,
        content={
            "state": "complete",
            "parameters": {"buy_conf_threshold": 0.60, "horizon": 5},
            "decision_rows": written_decisions,
        },
    )
    run_rec = prod_research_ledger.observation(
        "run",
        run_key=run_key,
        logical_id=f"run-{trade_date}",
        source=source_ref,
        content={"coverage": "sealed_complete", "trial_ids": ["trial-0"]},
    )
    prod_research_ledger.append(src_rec, query=r_query, writer=r_batch)
    prod_research_ledger.append(trial_rec, query=r_query, writer=r_batch)
    prod_research_ledger.append(run_rec, query=r_query, writer=r_batch)
    inv = prod_research_ledger.search_inventory(run_key, query=r_query)
    if inv.get("coverage") != "sealed_complete":
        raise RuntimeError(f"w5_research_ledger_not_sealed:{inv.get('coverage')}")
    runtime.mark_written(
        "research",
        "research_trial_sources_v1",
        "research_trial_runs_v1",
        "research_trial_observations_v1",
    )
    cassette.record_unreplayable_encounter("live_modal_gpu_inference", phase="strategy_learning", note="replayed_via_cassette")
    return {"written_decisions": written_decisions, "research_run_key": run_key}


def run_four_phase_e2e_flow(
    trade_date: str,
    runtime: DualEngineRuntime,
    cassette: w5c.CassetteReplayer,
    *,
    phase_hooks: Mapping[str, Callable[[str, DualEngineRuntime, w5c.CassetteReplayer], Any]] | None = None,
) -> dict[str, dict[str, Any]]:
    """Execute all 4 lifecycle phases sequentially and return per-phase timing + summary."""
    timings: dict[str, dict[str, Any]] = {}
    hooks = phase_hooks or {}

    def _run(phase: str, fn: Callable[[], dict[str, Any]]) -> dict[str, Any]:
        t0 = time.perf_counter()
        result = fn()
        if phase in hooks:
            hooks[phase](trade_date, runtime, cassette)
        elapsed_ms = round((time.perf_counter() - t0) * 1000.0, 3)
        timings[phase] = {"elapsed_ms": elapsed_ms, "status": "ok"}
        return result

    pre_ctx = _run("pre_market", lambda: _phase_pre_market(trade_date, runtime, cassette))
    intra_ctx = _run("intraday", lambda: _phase_intraday(trade_date, runtime, cassette, pre_ctx))
    _run("post_market", lambda: _phase_post_market(trade_date, runtime, cassette, pre_ctx, intra_ctx))
    _run("strategy_learning", lambda: _phase_strategy_learning(trade_date, runtime, cassette, pre_ctx))
    return timings


# ---------------------------------------------------------------------------
# Full-Table Diff Engine (Row Count + PK Set + Column-by-Column + Financial Redaction)
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class ColumnDiffRecord:
    domain: str
    table: str
    column: str
    diff_code: str
    diff_count: int
    reason: str
    explained: bool
    redacted: bool

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class TableComparisonResult:
    domain: str
    table: str
    was_written: bool
    redacted: bool
    excluded_pg_legacy_rowid: bool
    sqlite_row_count: int
    pg_row_count: int
    pk_columns: tuple[str, ...]
    pk_only_in_d1_count: int
    pk_only_in_pg_count: int
    diffs: tuple[ColumnDiffRecord, ...] = ()

    @property
    def ok(self) -> bool:
        return all(d.explained for d in self.diffs)

    @property
    def unexplained_diff_count(self) -> int:
        return sum(d.diff_count for d in self.diffs if not d.explained)

    def to_dict(self) -> dict[str, Any]:
        return {
            "domain": self.domain,
            "table": self.table,
            "was_written": self.was_written,
            "redacted": self.redacted,
            "excluded_pg_legacy_rowid": self.excluded_pg_legacy_rowid,
            "sqlite_row_count": self.sqlite_row_count,
            "pg_row_count": self.pg_row_count,
            "pk_columns": list(self.pk_columns),
            "pk_only_in_d1_count": self.pk_only_in_d1_count,
            "pk_only_in_pg_count": self.pk_only_in_pg_count,
            "unexplained_diff_count": self.unexplained_diff_count,
            "ok": self.ok,
            "diffs": [d.to_dict() for d in self.diffs],
        }


def _fetch_pg_table_rows(
    pg_conn: Any,
    domain: str,
    table: str,
    columns: Sequence[str],
) -> list[tuple[Any, ...]]:
    col_sql = ", ".join(_q(c) for c in columns)
    with prod_pg_adapter._open_fidelity_raw_cursor(pg_conn) as cur:
        cur.execute(f"SELECT {col_sql} FROM {_q(domain)}.{_q(table)}")
        raw_rows = cur.fetchall()
    # Keep int/float/str/bytes/None fidelity matching SQLite (booleans -> 0/1, memoryview -> bytes)
    out: list[tuple[Any, ...]] = []
    for row in raw_rows:
        norm_row: list[Any] = []
        for val in row:
            if isinstance(val, memoryview):
                norm_row.append(val.tobytes())
            elif isinstance(val, bool):
                norm_row.append(1 if val else 0)
            else:
                norm_row.append(val)
        out.append(tuple(norm_row))
    return out


def _get_pg_table_columns(pg_conn: Any, domain: str, table: str) -> list[str]:
    with pg_conn.cursor() as cur:
        cur.execute(
            """
            SELECT column_name
            FROM information_schema.columns
            WHERE table_schema = %s AND table_name = %s
            ORDER BY ordinal_position ASC
            """,
            (domain, table),
        )
        return [str(r[0]) for r in cur.fetchall()]


def _compare_clock_cells(
    sv_raw: Any,
    pv_raw: Any,
    *,
    max_skew_seconds: float,
    redact: bool,
) -> tuple[str, str] | None:
    """Compare server-generated UTC clock strings (supports SQLite/PG sec, ISO Z, and Python +00:00).

    Enforces exact format family match between D1 and PG (never masks `Z` vs `+00:00` or
    space vs `T` format drift) and strict UTC skew <= `max_skew_seconds`.
    """
    sv = pnp._normalize_pg_scalar(sv_raw)
    pv = pnp._normalize_pg_scalar(pv_raw)
    if sv is None or pv is None:
        if sv is None and pv is None:
            return None
        return ("null_mismatch", "null_mismatch" if redact else f"sqlite={sv!r} pg={pv!r}")

    def _parse(val: Any) -> tuple[str | None, dt.datetime | None]:
        if isinstance(val, str) and _UTC_ISO_OFFSET_RE.match(val):
            base = val[:-6]
            fmt = "%Y-%m-%dT%H:%M:%S.%f" if "." in base else "%Y-%m-%dT%H:%M:%S"
            return "iso_utc_offset", dt.datetime.strptime(base, fmt).replace(tzinfo=dt.timezone.utc)
        return pnp._parse_utc_clock_value(val)

    s_kind, s_dt = _parse(sv)
    p_kind, p_dt = _parse(pv)
    if s_dt is None or p_dt is None:
        detail = "timestamp_format_invalid" if redact else f"sqlite={sv!r} pg={pv!r}"
        return ("timestamp_format_mismatch", detail)
    if s_kind != p_kind:
        return ("timestamp_format_mismatch", f"clock_format_mismatch:{s_kind}_vs_{p_kind}")
    skew = abs((p_dt - s_dt).total_seconds())
    if skew > max_skew_seconds:
        return ("timestamp_skew_mismatch", f"clock_skew_exceeded:{skew:.3f}s")
    return None


def compare_single_table(
    domain: str,
    table: str,
    scon: sqlite3.Connection,
    pg_conn: Any,
    *,
    was_written: bool,
    explained_allowlist: Mapping[tuple[str, str, str, str], str] | None = None,
    force_redact: bool = False,
    clock_max_skew_seconds: float = 2.0,
) -> TableComparisonResult:
    """Compare one table across SQLite (D1) and PG16 by row count, PK set, and every column."""
    allow = explained_allowlist or {}
    redact = force_redact or is_financial_table(domain, table)

    info = scon.execute(f"PRAGMA table_info({_q(table)})").fetchall()
    sqlite_cols = [str(r[1]) for r in info]
    pk_pairs = sorted([(int(r[5]), str(r[1])) for r in info if int(r[5]) > 0])
    pk_cols = tuple(c for _, c in pk_pairs)

    pg_cols_all = _get_pg_table_columns(pg_conn, domain, table)
    excluded_legacy = False
    if "legacy_rowid" in pg_cols_all and "legacy_rowid" not in sqlite_cols:
        pg_cols = [c for c in pg_cols_all if c != "legacy_rowid"]
        excluded_legacy = True
    else:
        pg_cols = list(pg_cols_all)

    def _make_diff(col: str, code: str, count: int, default_reason: str) -> ColumnDiffRecord:
        key = (domain, table, col, code)
        if key in allow:
            return ColumnDiffRecord(
                domain=domain,
                table=table,
                column=col,
                diff_code=code,
                diff_count=count,
                reason=str(allow[key]),
                explained=True,
                redacted=redact,
            )
        return ColumnDiffRecord(
            domain=domain,
            table=table,
            column=col,
            diff_code=code,
            diff_count=count,
            reason=default_reason,
            explained=False,
            redacted=redact,
        )

    if sqlite_cols != pg_cols:
        return TableComparisonResult(
            domain=domain,
            table=table,
            was_written=was_written,
            redacted=redact,
            excluded_pg_legacy_rowid=excluded_legacy,
            sqlite_row_count=0,
            pg_row_count=0,
            pk_columns=pk_cols,
            pk_only_in_d1_count=0,
            pk_only_in_pg_count=0,
            diffs=(_make_diff("*", "column_schema_mismatch", 1, "unexplained_schema_mismatch"),),
        )

    col_sql = ", ".join(_q(c) for c in sqlite_cols)
    d1_rows = [tuple(r) for r in scon.execute(f"SELECT {col_sql} FROM {_q(table)}").fetchall()]
    pg_rows = _fetch_pg_table_rows(pg_conn, domain, table, pg_cols)

    diffs: list[ColumnDiffRecord] = []
    if len(d1_rows) != len(pg_rows):
        diffs.append(
            _make_diff(
                "*",
                "row_count_mismatch",
                abs(len(d1_rows) - len(pg_rows)),
                f"row_count_mismatch:d1={len(d1_rows)}_pg={len(pg_rows)}",
            )
        )

    # Index rows by primary key (or full canonical row key if table has no explicit PK)
    pk_indices = [sqlite_cols.index(c) for c in pk_cols] if pk_cols else []

    def _row_key(row: tuple[Any, ...]) -> tuple[Any, ...]:
        if pk_indices:
            return tuple(row[i] for i in pk_indices)
        return pnp._canonical_sort_key(row)

    d1_by_key: dict[tuple[Any, ...], list[tuple[Any, ...]]] = defaultdict(list)
    pg_by_key: dict[tuple[Any, ...], list[tuple[Any, ...]]] = defaultdict(list)
    for r in d1_rows:
        d1_by_key[_row_key(r)].append(r)
    for r in pg_rows:
        pg_by_key[_row_key(r)].append(r)

    d1_keys = set(d1_by_key.keys())
    pg_keys = set(pg_by_key.keys())
    only_d1 = d1_keys - pg_keys
    only_pg = pg_keys - d1_keys

    if only_d1:
        diffs.append(
            _make_diff(
                ",".join(pk_cols) if pk_cols else "*",
                "pk_only_in_d1",
                len(only_d1),
                f"pk_missing_in_pg:count={len(only_d1)}",
            )
        )
    if only_pg:
        diffs.append(
            _make_diff(
                ",".join(pk_cols) if pk_cols else "*",
                "pk_only_in_pg",
                len(only_pg),
                f"pk_extra_in_pg:count={len(only_pg)}",
            )
        )

    # Column-by-column comparison across matched primary keys
    col_code_counts: dict[tuple[str, str], int] = defaultdict(int)
    for key in sorted(d1_keys & pg_keys, key=pnp._canonical_sort_key):
        s_bucket = sorted(d1_by_key[key], key=pnp._canonical_sort_key)
        p_bucket = sorted(pg_by_key[key], key=pnp._canonical_sort_key)
        if len(s_bucket) != len(p_bucket):
            col_code_counts[("*", "duplicate_key_cardinality_mismatch")] += abs(len(s_bucket) - len(p_bucket))
            continue
        for s_row, p_row in zip(s_bucket, p_bucket):
            for col_idx, col_name in enumerate(sqlite_cols):
                if _is_clock_column(col_name):
                    mismatch = _compare_clock_cells(
                        s_row[col_idx],
                        p_row[col_idx],
                        max_skew_seconds=clock_max_skew_seconds,
                        redact=redact,
                    )
                else:
                    mismatch = pnp._compare_cells(
                        col_name,
                        s_row[col_idx],
                        p_row[col_idx],
                        is_clock=False,
                        is_json=_is_json_column(col_name),
                        is_bool=False,
                        is_agg_float=False,
                        redact=redact,
                    )
                if mismatch is not None:
                    diff_code, _detail = mismatch
                    col_code_counts[(col_name, diff_code)] += 1

    for (col_name, diff_code), count in sorted(col_code_counts.items()):
        # Financial redaction rule: NEVER include raw values/amounts in reason!
        reason = f"unexplained_{diff_code}"
        diffs.append(_make_diff(col_name, diff_code, count, reason))

    return TableComparisonResult(
        domain=domain,
        table=table,
        was_written=was_written,
        redacted=redact,
        excluded_pg_legacy_rowid=excluded_legacy,
        sqlite_row_count=len(d1_rows),
        pg_row_count=len(pg_rows),
        pk_columns=pk_cols,
        pk_only_in_d1_count=len(only_d1),
        pk_only_in_pg_count=len(only_pg),
        diffs=tuple(diffs),
    )


def compare_all_domain_tables(
    sqlite_conns: Mapping[str, sqlite3.Connection],
    pg_conn: Any,
    *,
    written_tables: set[tuple[str, str]],
    domains: Sequence[str] = ALL_DOMAINS,
    only_written_tables: bool = False,
    explained_allowlist: Mapping[tuple[str, str, str, str], str] | None = None,
    force_redact: bool = False,
    clock_max_skew_seconds: float = 2.0,
) -> dict[str, list[TableComparisonResult]]:
    """Compare written (or all non-excluded) tables across all 7 domains."""
    excluded, sys_tables = _load_exclusions()
    results_by_domain: dict[str, list[TableComparisonResult]] = {}

    for domain in domains:
        scon = sqlite_conns[domain]
        all_tables = _sqlite_user_tables(scon, domain, excluded, sys_tables)
        target_tables = (
            [t for t in all_tables if (domain, t) in written_tables]
            if only_written_tables
            else all_tables
        )
        domain_results: list[TableComparisonResult] = []
        for table in target_tables:
            res = compare_single_table(
                domain,
                table,
                scon,
                pg_conn,
                was_written=((domain, table) in written_tables),
                explained_allowlist=explained_allowlist,
                force_redact=force_redact,
                clock_max_skew_seconds=clock_max_skew_seconds,
            )
            domain_results.append(res)
        results_by_domain[domain] = domain_results
    return results_by_domain


# ---------------------------------------------------------------------------
# End-to-End Single-Day & Multi-Day Parity Orchestrator
# ---------------------------------------------------------------------------

def _parse_explained_allowlist(raw: Mapping[str, Any] | Sequence[Mapping[str, Any]] | None) -> dict[tuple[str, str, str, str], str]:
    out: dict[tuple[str, str, str, str], str] = {}
    if not raw:
        return out
    items = raw.get("entries", []) if isinstance(raw, Mapping) else raw
    for item in items:
        if not isinstance(item, Mapping):
            continue
        key = (
            str(item.get("domain", "")).strip().lower(),
            str(item.get("table", "")).strip(),
            str(item.get("column", "")).strip(),
            str(item.get("diff_code", "")).strip(),
        )
        reason = str(item.get("reason", "")).strip()
        if all(key) and reason:
            out[key] = reason
    return out


def run_single_day_e2e_parity(
    *,
    trade_date: str,
    snapshot_dir: str | Path,
    cassette: w5c.ExternalCassette,
    pg_dsn: str,
    domains: Sequence[str] = ALL_DOMAINS,
    only_written_tables: bool = False,
    generated_registry_path: Path | None = DEFAULT_GENERATED_REGISTRY_PATH,
    explained_allowlist: Mapping[tuple[str, str, str, str], str] | None = None,
    pre_market_budget_ms: float = DEFAULT_PRE_MARKET_BUDGET_MS,
    pg_sql_mutator: Callable[[str, str], str] | None = None,
    phase_hooks: Mapping[str, Callable[[str, DualEngineRuntime, w5c.CassetteReplayer], Any]] | None = None,
    force_redact: bool = False,
) -> dict[str, Any]:
    """Run one trading day's full 4-phase E2E D1 vs PG16 parity replay and return structured report."""
    import psycopg  # type: ignore[import-not-found]

    # Fail-closed guard before doing any work
    pnp.assert_safe_local_test_dsn(pg_dsn)

    loader = DualEngineSnapshotLoader(snapshot_dir, pg_dsn, domains=domains)
    try:
        sqlite_conns, initial_counts = loader.load()

        # 1) D1 (SQLite) full 4-phase replay under strict outbound-network kill-switch
        d1_cassette = w5c.CassetteReplayer(cassette, engine_label="d1")
        d1_runtime = DualEngineRuntime("d1", sqlite_transport=LocalSqliteD1Transport(sqlite_conns))
        with d1_cassette.active(allow_loopback=True), d1_runtime.active():
            d1_timings = run_four_phase_e2e_flow(trade_date, d1_runtime, d1_cassette, phase_hooks=phase_hooks)

        # 2) PG16 full 4-phase replay under strict outbound-network kill-switch (using production pg_d1_adapter)
        pg_cassette = w5c.CassetteReplayer(cassette, engine_label="pg")
        pg_registry = build_w5_pg_sql_registry(
            generated_registry_path=generated_registry_path,
            pg_sql_mutator=pg_sql_mutator,
        )
        pg_runtime = DualEngineRuntime(
            "pg",
            pg_dsn=pg_dsn,
            pg_registry=pg_registry,
            pg_sql_mutator=pg_sql_mutator,
        )
        with pg_cassette.active(allow_loopback=True), pg_runtime.active():
            pg_timings = run_four_phase_e2e_flow(trade_date, pg_runtime, pg_cassette, phase_hooks=phase_hooks)

        # 3) Full-table diff across all 7 domains
        total_replay_s = (
            sum(float(v["elapsed_ms"]) for v in d1_timings.values())
            + sum(float(v["elapsed_ms"]) for v in pg_timings.values())
        ) / 1000.0
        clock_skew_budget_s = max(2.0, total_replay_s + 2.0)

        written_union = d1_runtime.written_tables | pg_runtime.written_tables
        with psycopg.connect(pg_dsn) as pg_conn:
            domain_tables = compare_all_domain_tables(
                sqlite_conns,
                pg_conn,
                written_tables=written_union,
                domains=domains,
                only_written_tables=only_written_tables,
                explained_allowlist=explained_allowlist,
                force_redact=force_redact,
                clock_max_skew_seconds=clock_skew_budget_s,
            )

        # 4) KV post-run state parity
        kv_diffs = d1_cassette.kv_store.diff_keys(pg_cassette.kv_store)

        # 5) Pre-market 08:45 deadline budget check
        pre_d1_ms = float(d1_timings["pre_market"]["elapsed_ms"])
        pre_pg_ms = float(pg_timings["pre_market"]["elapsed_ms"])
        pre_deadline_ok = pre_pg_ms <= float(pre_market_budget_ms)

        phase_latency: dict[str, dict[str, Any]] = {}
        for phase in PHASES:
            d1_ms = float(d1_timings[phase]["elapsed_ms"])
            pg_ms = float(pg_timings[phase]["elapsed_ms"])
            phase_latency[phase] = {
                "d1_ms": d1_ms,
                "pg_ms": pg_ms,
                "delta_ms": round(pg_ms - d1_ms, 3),
                "pg_to_d1_ratio": round(pg_ms / d1_ms, 3) if d1_ms > 0 else None,
            }

        # 6) Cutover gate per domain & overall
        domain_reports: dict[str, Any] = {}
        all_diffs: list[dict[str, Any]] = []
        unexplained_diffs: list[dict[str, Any]] = []
        overall_go = pre_deadline_ok and (len(kv_diffs) == 0)

        for domain in domains:
            tbl_results = domain_tables[domain]
            dom_diffs = [d.to_dict() for t in tbl_results for d in t.diffs]
            dom_unexplained = [d for d in dom_diffs if not d["explained"]]
            dom_written_count = sum(1 for t in tbl_results if t.was_written)
            dom_verdict = "GO" if (len(dom_unexplained) == 0 and pre_deadline_ok) else "NO_GO"
            if dom_verdict != "GO":
                overall_go = False
            all_diffs.extend(dom_diffs)
            unexplained_diffs.extend(dom_unexplained)
            domain_reports[domain] = {
                "domain": domain,
                "cutover_verdict": dom_verdict,
                "tables_compared": len(tbl_results),
                "written_tables_compared": dom_written_count,
                "total_diff_entries": len(dom_diffs),
                "unexplained_diff_entries": len(dom_unexplained),
                "unexplained_diff_count": sum(int(d["diff_count"]) for d in dom_unexplained),
                "tables": [t.to_dict() for t in tbl_results if (t.was_written or not t.ok)],
            }

        return {
            "schema_version": REPORT_SCHEMA_VERSION,
            "trade_date": trade_date,
            "cutover_verdict": "GO" if overall_go else "NO_GO",
            "phases_executed": list(PHASES),
            "phase_latency": phase_latency,
            "pre_market_deadline_check": {
                "deadline_tw": "08:45",
                "budget_ms": float(pre_market_budget_ms),
                "d1_ms": pre_d1_ms,
                "pg_ms": pre_pg_ms,
                "delta_ms": round(pre_pg_ms - pre_d1_ms, 3),
                "passed": pre_deadline_ok,
            },
            "domains": domain_reports,
            "diffs": all_diffs,
            "unexplained_diffs": unexplained_diffs,
            "unexplained_diff_count": sum(int(d["diff_count"]) for d in unexplained_diffs),
            "kv_diffs": kv_diffs,
            "cassette_stats": {
                "d1": d1_cassette.stats(),
                "pg": pg_cassette.stats(),
            },
            "statement_counts": {
                "d1": d1_runtime.statement_count,
                "pg": pg_runtime.statement_count,
            },
            "initial_snapshot_rows": {
                dom: sum(counts.values()) for dom, counts in initial_counts.items()
            },
            "unreplayable_steps": d1_cassette.list_unreplayable_steps(),
        }
    finally:
        loader.close()


def run_multi_day_e2e_parity(
    *,
    days: Sequence[str],
    snapshot_root: str | Path,
    cassette_root: str | Path,
    pg_dsn: str,
    domains: Sequence[str] = ALL_DOMAINS,
    only_written_tables: bool = False,
    generated_registry_path: Path | None = DEFAULT_GENERATED_REGISTRY_PATH,
    explained_allowlist: Mapping[tuple[str, str, str, str], str] | None = None,
    pre_market_budget_ms: float = DEFAULT_PRE_MARKET_BUDGET_MS,
    pg_sql_mutator: Callable[[str, str], str] | None = None,
    force_redact: bool = False,
) -> dict[str, Any]:
    """Run W5 4-phase E2E parity across multiple trading days (e.g. 12/28, 12/29, 12/30) and aggregate."""
    if not days:
        raise ValueError("days_must_not_be_empty")
    pnp.assert_safe_local_test_dsn(pg_dsn)

    snap_root = Path(snapshot_root)
    cas_root = Path(cassette_root)
    per_day: list[dict[str, Any]] = []

    for day in days:
        day_str = str(day).strip()
        day_snap = snap_root / day_str
        day_cas_path = cas_root / f"{day_str}.json"
        if not day_cas_path.is_file():
            day_cas_path = cas_root / day_str / "cassette.json"
        cassette = w5c.ExternalCassette.load(day_cas_path)
        res = run_single_day_e2e_parity(
            trade_date=day_str,
            snapshot_dir=day_snap,
            cassette=cassette,
            pg_dsn=pg_dsn,
            domains=domains,
            only_written_tables=only_written_tables,
            generated_registry_path=generated_registry_path,
            explained_allowlist=explained_allowlist,
            pre_market_budget_ms=pre_market_budget_ms,
            pg_sql_mutator=pg_sql_mutator,
            force_redact=force_redact,
        )
        per_day.append(res)

    # Per-domain rollup: GO only if EVERY day is GO for that domain
    domain_rollup: dict[str, Any] = {}
    for domain in domains:
        day_verdicts = {r["trade_date"]: r["domains"][domain]["cutover_verdict"] for r in per_day}
        unexplained_total = sum(int(r["domains"][domain]["unexplained_diff_count"]) for r in per_day)
        dom_go = all(v == "GO" for v in day_verdicts.values())
        domain_rollup[domain] = {
            "domain": domain,
            "cutover_verdict": "GO" if dom_go else "NO_GO",
            "days_passed": sum(1 for v in day_verdicts.values() if v == "GO"),
            "days_total": len(per_day),
            "unexplained_diff_count": unexplained_total,
            "by_day": day_verdicts,
        }

    overall_go = all(r["cutover_verdict"] == "GO" for r in per_day)
    all_unexplained = [
        {"trade_date": r["trade_date"], **d}
        for r in per_day
        for d in r["unexplained_diffs"]
    ]
    return {
        "schema_version": REPORT_SCHEMA_VERSION,
        "mode": "multi_day",
        "days": [str(d).strip() for d in days],
        "cutover_verdict": "GO" if overall_go else "NO_GO",
        "domain_rollup": domain_rollup,
        "unexplained_diffs": all_unexplained,
        "unexplained_diff_count": sum(int(d["diff_count"]) for d in all_unexplained),
        "per_day": per_day,
        "unreplayable_steps": per_day[0]["unreplayable_steps"] if per_day else [s.to_dict() for s in w5c.UNREPLAYABLE_STEPS],
    }


def render_markdown_report(report: Mapping[str, Any]) -> str:
    """Render concise, zero-secret, financially-redacted Markdown parity summary."""
    lines: list[str] = []
    verdict = report.get("cutover_verdict", "NO_GO")
    is_multi = report.get("mode") == "multi_day"
    if is_multi:
        days_label = ", ".join(report.get("days") or [])
        lines.append(f"# W5 E2E D1 vs PG16 Flow Parity Report ({days_label})")
        lines.append("")
        lines.append(f"- **Overall Cutover Verdict**: `{verdict}`")
        lines.append(f"- **Unexplained Diffs**: `{report.get('unexplained_diff_count', 0)}`")
        lines.append("")
        lines.append("## Per-Domain Cutover Rollup")
        lines.append("| Domain | Verdict | Days Passed | Unexplained Diffs |")
        lines.append("|---|---|---:|---:|")
        for dom, info in (report.get("domain_rollup") or {}).items():
            lines.append(
                f"| `{dom}` | `{info['cutover_verdict']}` | "
                f"{info['days_passed']}/{info['days_total']} | {info['unexplained_diff_count']} |"
            )
        lines.append("")
        lines.append("## Per-Day Summary")
        lines.append("| Trade Date | Verdict | Pre-Market PG (ms) | Pre-Market 08:45 Gate | Unexplained Diffs |")
        lines.append("|---|---|---:|---|---:|")
        for day_rep in report.get("per_day") or []:
            pm = day_rep.get("pre_market_deadline_check") or {}
            lines.append(
                f"| `{day_rep['trade_date']}` | `{day_rep['cutover_verdict']}` | "
                f"{pm.get('pg_ms', 0)} | `{'PASS' if pm.get('passed') else 'FAIL'}` | "
                f"{day_rep.get('unexplained_diff_count', 0)} |"
            )
    else:
        lines.append(f"# W5 E2E D1 vs PG16 Flow Parity Report ({report.get('trade_date')})")
        lines.append("")
        lines.append(f"- **Overall Cutover Verdict**: `{verdict}`")
        lines.append(f"- **Unexplained Diffs**: `{report.get('unexplained_diff_count', 0)}`")
        pm = report.get("pre_market_deadline_check") or {}
        lines.append(
            f"- **Pre-Market 08:45 Budget Check**: `{'PASS' if pm.get('passed') else 'FAIL'}` "
            f"(D1={pm.get('d1_ms')}ms, PG={pm.get('pg_ms')}ms, budget={pm.get('budget_ms')}ms)"
        )
        lines.append("")
        lines.append("## Phase Latency (ms)")
        lines.append("| Phase | D1 (ms) | PG (ms) | Delta (ms) |")
        lines.append("|---|---:|---:|---:|")
        for phase in PHASES:
            pl = (report.get("phase_latency") or {}).get(phase) or {}
            lines.append(f"| `{phase}` | {pl.get('d1_ms', 0)} | {pl.get('pg_ms', 0)} | {pl.get('delta_ms', 0)} |")
        lines.append("")
        lines.append("## Per-Domain Cutover Gate")
        lines.append("| Domain | Verdict | Written Tables | Total Tables | Unexplained Diffs |")
        lines.append("|---|---|---:|---:|---:|")
        for dom, info in (report.get("domains") or {}).items():
            lines.append(
                f"| `{dom}` | `{info['cutover_verdict']}` | {info['written_tables_compared']} | "
                f"{info['tables_compared']} | {info['unexplained_diff_count']} |"
            )

    unexplained = report.get("unexplained_diffs") or []
    lines.append("")
    lines.append("## Unexplained Diffs")
    if not unexplained:
        lines.append("_None (0 unexplained diffs)._")
    else:
        lines.append("| Domain | Table | Column | Diff Code | Diff Count | Reason |")
        lines.append("|---|---|---|---|---:|---|")
        for d in unexplained:
            lines.append(
                f"| `{d['domain']}` | `{d['table']}` | `{d['column']}` | "
                f"`{d['diff_code']}` | {d['diff_count']} | `{d['reason']}` |"
            )

    lines.append("")
    lines.append("## Unreplayable Steps (Explicitly Documented)")
    lines.append("| Step ID | Phase | Subsystem | Disposition | Reason |")
    lines.append("|---|---|---|---|---|")
    for step in report.get("unreplayable_steps") or []:
        lines.append(
            f"| `{step.get('step_id', '')}` | `{step.get('phase', '')}` | "
            f"`{step.get('subsystem', '')}` | `{step.get('replay_disposition', '')}` | "
            f"{step.get('reason', '')} |"
        )
    lines.append("")
    return "\n".join(lines)


# ---------------------------------------------------------------------------
# Synthetic 7-Domain Trading Day Seeder (for Local Tests & Mutation Proofs)
# ---------------------------------------------------------------------------

def seed_synthetic_trading_day_snapshot(
    snapshot_dir: str | Path,
    trade_date: str,
    *,
    repo_root: Path = REPO_ROOT,
    initial_cash: float = 1_000_000.0,
) -> w5c.ExternalCassette:
    """Create a realistic 7-domain SQLite snapshot directory + matching ExternalCassette."""
    out_dir = Path(snapshot_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    prev_date = (dt.date.fromisoformat(trade_date) - dt.timedelta(days=1)).isoformat()

    for domain in ALL_DOMAINS:
        db_path = out_dir / f"{domain}.sqlite"
        if db_path.exists():
            db_path.unlink()
        ddl_path = repo_root / "worker" / "domain-schemas" / f"{domain}.sql"
        scon = sqlite3.connect(str(db_path))
        scon.executescript(ddl_path.read_text(encoding="utf-8"))

        if domain == "core":
            scon.executemany(
                "INSERT INTO stocks (id, symbol, name, market, sector, in_current_watchlist) VALUES (?, ?, ?, ?, ?, 1)",
                [
                    (1, "2330", "TSMC", "TWSE", "semiconductor"),
                    (2, "2454", "MediaTek", "TWSE", "semiconductor"),
                    (3, "2317", "HonHai", "TWSE", "electronics"),
                ],
            )
        elif domain == "market":
            scon.executemany(
                "INSERT INTO stock_prices (stock_id, date, open, high, low, close, adj_close, volume, avg_price) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                [
                    (1, prev_date, 1040.0, 1055.0, 1035.0, 1050.0, 1050.0, 32000, 1047.5),
                    (2, prev_date, 1380.0, 1405.0, 1375.0, 1400.0, 1400.0, 8500, 1392.0),
                    (3, prev_date, 198.0, 202.0, 196.5, 200.0, 200.0, 48000, 199.2),
                ],
            )
            scon.execute(
                "INSERT INTO market_trading_sessions (session_date, source, sample_size) VALUES (?, 'seed', 3)",
                (prev_date,),
            )
        elif domain == "paper":
            scon.execute(
                "INSERT INTO paper_accounts (id, name, cash, initial_cash) VALUES (1, 'W5 Parity Account', ?, ?)",
                (initial_cash, initial_cash),
            )
        scon.commit()
        scon.close()

    rec = w5c.CassetteRecorder(trade_date, metadata={"source": "w5_synthetic_seed"})
    rec.record_kv("trading:config", {"max_position_pct": 0.20, "buy_conf_threshold": 0.65})
    rec.record_kv("ml:adaptive_params", {"conf_delta": 0.0})
    rec.record_kv(f"us:leading:{trade_date}", {"vix": 15.8, "sox_ret": 0.014})

    rec.record_modal_inference(
        "pre_market_scoring",
        trade_date,
        {
            "twii_close": 23210.5,
            "risk_score": 24,
            "risk_level": "low",
            "scores": {
                "2330": {"chip_score": 0.85, "tech_score": 0.82, "momentum_score": 0.78, "ml_score": 0.86, "confidence": 0.84},
                "2454": {"chip_score": 0.74, "tech_score": 0.71, "momentum_score": 0.70, "ml_score": 0.76, "confidence": 0.72},
                "2317": {"chip_score": 0.55, "tech_score": 0.52, "momentum_score": 0.50, "ml_score": 0.58, "confidence": 0.54},
            },
        },
    )
    rec.record_broker_quote(
        "intraday_bars",
        trade_date,
        {
            "bars": [
                {"symbol": "2330", "minute_start": f"{trade_date}T09:05:00+08:00", "open": 1052.0, "high": 1058.0, "low": 1050.0, "close": 1056.0, "volume": 1200},
                {"symbol": "2454", "minute_start": f"{trade_date}T09:05:00+08:00", "open": 1405.0, "high": 1412.0, "low": 1402.0, "close": 1410.0, "volume": 420},
            ],
            "fill_prices": {"2330": 1056.0, "2454": 1410.0},
        },
    )
    rec.record_broker_quote(
        "eod_closes",
        trade_date,
        {
            "prices": [
                {"stock_id": 1, "symbol": "2330", "open": 1052.0, "high": 1065.0, "low": 1048.0, "close": 1062.0, "volume": 35500, "avg_price": 1057.4},
                {"stock_id": 2, "symbol": "2454", "open": 1405.0, "high": 1420.0, "low": 1398.0, "close": 1415.0, "volume": 9200, "avg_price": 1409.5},
                {"stock_id": 3, "symbol": "2317", "open": 200.5, "high": 203.0, "low": 199.0, "close": 201.5, "volume": 44000, "avg_price": 201.1},
            ]
        },
    )
    rec.record_modal_inference(
        "post_market_predictions",
        trade_date,
        {
            "predictions": [
                {"stock_id": 1, "symbol": "2330", "model_name": "active8_ensemble", "horizon": 5, "entry_price": 1062.0, "predicted_price": 1098.0, "trade_signal": "buy", "predicted_direction": "up", "rmse": 1.12, "mape": 0.015, "direction_accuracy": 0.66},
                {"stock_id": 2, "symbol": "2454", "model_name": "active8_ensemble", "horizon": 5, "entry_price": 1415.0, "predicted_price": 1455.0, "trade_signal": "buy", "predicted_direction": "up", "rmse": 1.38, "mape": 0.019, "direction_accuracy": 0.61},
                {"stock_id": 3, "symbol": "2317", "model_name": "active8_ensemble", "horizon": 5, "entry_price": 201.5, "predicted_price": 203.0, "trade_signal": "hold", "predicted_direction": "flat", "rmse": 0.85, "mape": 0.012, "direction_accuracy": 0.58},
            ]
        },
    )
    return rec.build()


# ---------------------------------------------------------------------------
# CLI Entrypoint (M1-c Single-Day & Multi-Day Runner)
# ---------------------------------------------------------------------------

def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="W5 Full 4-Phase E2E D1 vs PG16 Flow Parity Replay Tool & Cutover Gate."
    )
    parser.add_argument("--pg-dsn", required=True, help="Local sv_test_* PostgreSQL 16 DSN (never logged).")
    parser.add_argument("--trade-date", help="Single trading date (YYYY-MM-DD).")
    parser.add_argument("--days", help="Comma-separated trading dates (e.g. 2026-12-28,2026-12-29,2026-12-30).")
    parser.add_argument("--snapshot-dir", help="Single-day directory containing <domain>.sqlite files.")
    parser.add_argument("--snapshot-root", help="Multi-day root containing <YYYY-MM-DD>/<domain>.sqlite.")
    parser.add_argument("--cassette", help="Single-day external cassette JSON path.")
    parser.add_argument("--cassette-root", help="Multi-day cassette directory containing <YYYY-MM-DD>.json.")
    parser.add_argument("--registry", help="Optional path to generated pg_sql_registry.json.")
    parser.add_argument("--explained-allowlist", help="Optional JSON file of explained diffs.")
    parser.add_argument(
        "--pre-market-budget-ms",
        type=float,
        default=DEFAULT_PRE_MARKET_BUDGET_MS,
        help="Pre-market PG wall-clock deadline budget in milliseconds.",
    )
    parser.add_argument("--only-written-tables", action="store_true", help="Compare only tables written during replay.")
    parser.add_argument("--out-json", help="Write structured JSON receipt to this path.")
    parser.add_argument("--out-md", help="Write concise Markdown summary to this path.")
    args = parser.parse_args(argv)

    # Validate DSN immediately before any file/DB operations
    pnp.assert_safe_local_test_dsn(args.pg_dsn)

    allowlist: dict[tuple[str, str, str, str], str] = {}
    if args.explained_allowlist:
        allowlist = _parse_explained_allowlist(
            json.loads(Path(args.explained_allowlist).read_text(encoding="utf-8"))
        )

    reg_path = Path(args.registry) if args.registry else DEFAULT_GENERATED_REGISTRY_PATH

    if args.days:
        days = [d.strip() for d in args.days.split(",") if d.strip()]
        if not args.snapshot_root or not args.cassette_root:
            parser.error("--days requires --snapshot-root and --cassette-root")
        report = run_multi_day_e2e_parity(
            days=days,
            snapshot_root=args.snapshot_root,
            cassette_root=args.cassette_root,
            pg_dsn=args.pg_dsn,
            only_written_tables=args.only_written_tables,
            generated_registry_path=reg_path,
            explained_allowlist=allowlist,
            pre_market_budget_ms=args.pre_market_budget_ms,
        )
    else:
        if not args.trade_date or not args.snapshot_dir or not args.cassette:
            parser.error("Single-day mode requires --trade-date, --snapshot-dir, and --cassette")
        cassette = w5c.ExternalCassette.load(args.cassette)
        report = run_single_day_e2e_parity(
            trade_date=args.trade_date,
            snapshot_dir=args.snapshot_dir,
            cassette=cassette,
            pg_dsn=args.pg_dsn,
            only_written_tables=args.only_written_tables,
            generated_registry_path=reg_path,
            explained_allowlist=allowlist,
            pre_market_budget_ms=args.pre_market_budget_ms,
        )

    md_text = render_markdown_report(report)
    if args.out_json:
        out_j = Path(args.out_json)
        out_j.parent.mkdir(parents=True, exist_ok=True)
        out_j.write_text(json.dumps(report, indent=2, sort_keys=True, ensure_ascii=False) + "\n", encoding="utf-8")
    if args.out_md:
        out_m = Path(args.out_md)
        out_m.parent.mkdir(parents=True, exist_ok=True)
        out_m.write_text(md_text, encoding="utf-8")

    # Emit sanitized JSON summary to stdout (never contains DSN or financial amounts)
    print(
        json.dumps(
            {
                "cutover_verdict": report["cutover_verdict"],
                "unexplained_diff_count": report["unexplained_diff_count"],
                "unreplayable_step_count": len(report.get("unreplayable_steps") or []),
            },
            sort_keys=True,
        )
    )
    return 0 if report["cutover_verdict"] == "GO" else 2


if __name__ == "__main__":
    raise SystemExit(main())
