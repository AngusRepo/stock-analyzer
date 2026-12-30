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
import asyncio
import math
import contextlib
import copy
import datetime as dt
import hashlib
import json
import os
import random
import re
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import time
import tomllib
import urllib.parse
from collections import defaultdict
from dataclasses import asdict, dataclass, field, replace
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
import w5_local_harness as w5b  # noqa: E402
from services import d1_client as prod_d1_client  # noqa: E402
from services import node_pg_proxy as prod_node_pg_proxy  # noqa: E402
from services import pg_d1_adapter as prod_pg_adapter  # noqa: E402
from services import pg_native_routing as prod_routing  # noqa: E402
from services import research_trial_ledger as prod_research_ledger  # noqa: E402
from services import verify_service as prod_verify_service  # noqa: E402
from services.broker_execution_repository import D1BrokerExecutionRepository  # noqa: E402

CUTOVER_DOMAINS: tuple[str, ...] = (
    "core",
    "market",
    "ops",
    "execution",
    "paper",
    "research",
)
NON_BLOCKING_DOMAINS: tuple[str, ...] = ("learning",)
ALL_DOMAINS: tuple[str, ...] = (
    "core",
    "market",
    "learning",
    "ops",
    "execution",
    "paper",
    "research",
)
FLOW_REQUIRED_DOMAINS: frozenset[str] = frozenset({"paper", "core", "execution"})
# SA ruling #3 (12/28): the login update stays in the denominator and is proven by its own PG test. No replayed
# flow logs a user in, so this one statement may be compared alone; every other core statement still may not.
SINGLE_STMT_SIGNED_STATEMENTS: frozenset[tuple[str, str]] = frozenset({("core", "36f3e4e9")})

# SA ruling #1 (12/28): market:4d28e42b & market:8190743f are signed out ONLY under the condition that
# the 4 non-restored cleanup jobs + retention-hot-window-drain-market-short are ALL PAUSED; any ENABLED -> NO_GO.
MARKET_CONDITIONAL_EXCLUSION_KEYS: frozenset[tuple[str, str]] = frozenset(
    {("market", "4d28e42b"), ("market", "8190743f")}
)
SCHEDULER_STATES_MAX_AGE_SECONDS = 24 * 3600  # a week-old export cannot show the jobs are paused today
MARKET_EXCLUSION_REQUIRED_PAUSED_JOBS: tuple[str, ...] = (
    "weekly-cleanup",
    "audit-json-retention",
    "retention-hot-window-drain-market-broker-rank",
    "retention-hot-window-drain-market-theme",
    "retention-hot-window-drain-market-short",
)


def _parse_scheduler_states(raw: Any) -> dict[str, str]:
    """Normalize Cloud Scheduler job states from dict `{id: state}`, `{"jobs": {...}}`, or gcloud list JSON."""
    out: dict[str, str] = {}
    if isinstance(raw, Mapping):
        jobs_obj = raw.get("jobs") if isinstance(raw.get("jobs"), (Mapping, list)) else raw
        if isinstance(jobs_obj, Mapping):
            for k, v in jobs_obj.items():
                out[str(k).strip()] = str(v or "").strip().upper()
            return out
        raw = jobs_obj
    if isinstance(raw, list):
        for item in raw:
            if not isinstance(item, Mapping):
                continue
            name = str(item.get("id") or item.get("name") or "").strip()
            if "/jobs/" in name:
                name = name.rsplit("/jobs/", 1)[-1]
            state = str(item.get("state") or "").strip().upper()  # `desiredState` is the repo's plan, not the live job
            if name and out.get(name, "PAUSED") == "PAUSED":  # listed twice (two regions): the one that is not PAUSED wins
                out[name] = state
    return out


VALID_RUN_PHASES: frozenset[str] = frozenset({"pre_cutover", "dry_run"})
DEFAULT_RUN_PHASE = "pre_cutover"
CONDITIONAL_PASS_VERDICT = "CONDITIONAL_PASS"
CONDITIONAL_PASS_LABEL_ZH = "有條件通過"


def _normalize_run_phase(run_phase: str | None) -> str:
    val = str(run_phase or DEFAULT_RUN_PHASE).strip().lower()
    if val not in VALID_RUN_PHASES:
        raise ValueError(f"invalid_run_phase:{run_phase!r}:expected one of {sorted(VALID_RUN_PHASES)}")
    return val


def _evaluate_market_exclusion_paused_jobs(
    signed_non_daily_list: Sequence[Mapping[str, Any]],
    scheduler_job_states: Mapping[str, str] | None,
    *,
    flow_mode: str,
    run_phase: str = DEFAULT_RUN_PHASE,
) -> tuple[list[str], dict[str, Any] | None]:
    """SA ruling #1 (12/28): Enforce that all 5 required cleanup jobs are PAUSED whenever
    `market:4d28e42b` or `market:8190743f` is excluded from the denominator.

    - `run_phase="pre_cutover"` (default, 1/9 pre-cutover): any unpaused/unverified job blocks with NO_GO.
    - `run_phase="dry_run"` (1/2–1/5 dry-run): unpaused/unverified jobs do NOT fail the whole run as NO_GO;
      instead `market` is marked `CONDITIONAL_PASS` ("有條件通過") listing every unpaused job (never `GO`).
    """
    phase = _normalize_run_phase(run_phase)
    active_keys = sorted(
        f"{str(e.get('domain') or '').lower()}:{str(e.get('sha8') or '').lower()}"
        for e in signed_non_daily_list
        if (str(e.get("domain") or "").lower(), str(e.get("sha8") or "").lower()) in MARKET_CONDITIONAL_EXCLUSION_KEYS
    )
    if not active_keys:
        return [], None
    if scheduler_job_states is None:
        unpaused = [{"job": jid, "state": "UNVERIFIED"} for jid in MARKET_EXCLUSION_REQUIRED_PAUSED_JOBS]
        if flow_mode != "production":
            return [], {
                "statements": active_keys,
                "run_phase": phase,
                "rule": "all_required_jobs_must_be_PAUSED_else_NO_GO",
                "required_paused_jobs": list(MARKET_EXCLUSION_REQUIRED_PAUSED_JOBS),
                "verified_states": None,
                "unpaused_jobs": unpaused,
                "conditional_pass_unpaused_jobs": [],
                "all_paused": None,
            }
        if phase == "dry_run":
            return [], {
                "statements": active_keys,
                "run_phase": phase,
                "rule": "dry_run_unpaused_jobs_mark_market_CONDITIONAL_PASS",
                "required_paused_jobs": list(MARKET_EXCLUSION_REQUIRED_PAUSED_JOBS),
                "verified_states": None,
                "unpaused_jobs": unpaused,
                "conditional_pass_unpaused_jobs": unpaused,
                "all_paused": False,
                "verdict_effect": CONDITIONAL_PASS_VERDICT,
                "verdict_label_zh": CONDITIONAL_PASS_LABEL_ZH,
            }
        return ["required_paused_jobs_unverified:market"], {
            "statements": active_keys,
            "run_phase": phase,
            "rule": "all_required_jobs_must_be_PAUSED_else_NO_GO",
            "required_paused_jobs": list(MARKET_EXCLUSION_REQUIRED_PAUSED_JOBS),
            "verified_states": None,
            "unpaused_jobs": unpaused,
            "conditional_pass_unpaused_jobs": [],
            "all_paused": None,
            "verdict_effect": "NO_GO",
        }
    norm_states = _parse_scheduler_states(scheduler_job_states)
    verified_states: dict[str, str] = {}
    unpaused_jobs: list[dict[str, str]] = []
    blockers: list[str] = []
    for job_id in MARKET_EXCLUSION_REQUIRED_PAUSED_JOBS:
        st = norm_states.get(job_id, "MISSING")
        verified_states[job_id] = st
        if st != "PAUSED":
            unpaused_jobs.append({"job": job_id, "state": st})
            if phase == "pre_cutover":
                blockers.append(f"required_paused_job_not_paused:{job_id}:{st}")
    conditional_unpaused = unpaused_jobs if (phase == "dry_run" and unpaused_jobs) else []
    return blockers, {
        "statements": active_keys,
        "run_phase": phase,
        "rule": (
            "dry_run_unpaused_jobs_mark_market_CONDITIONAL_PASS"
            if phase == "dry_run"
            else "all_required_jobs_must_be_PAUSED_else_NO_GO"
        ),
        "required_paused_jobs": list(MARKET_EXCLUSION_REQUIRED_PAUSED_JOBS),
        "verified_states": verified_states,
        "unpaused_jobs": unpaused_jobs,
        "conditional_pass_unpaused_jobs": conditional_unpaused,
        "all_paused": len(unpaused_jobs) == 0,
        "verdict_effect": (
            "GO"
            if not unpaused_jobs
            else (CONDITIONAL_PASS_VERDICT if phase == "dry_run" else "NO_GO")
        ),
        "verdict_label_zh": CONDITIONAL_PASS_LABEL_ZH if conditional_unpaused else "",
    }


def _single_stmt_allowed(domain: str, sha8: str) -> bool:
    return domain not in FLOW_REQUIRED_DOMAINS or (domain, sha8.lower()) in SINGLE_STMT_SIGNED_STATEMENTS
SINGLE_STMT_FALLBACK_ALLOWED_DOMAINS: frozenset[str] = frozenset({"ops", "market", "research"})
BASELINE_IMPRECISE_CAVEAT = "不能證明數值正確"
DEFAULT_EXPECTED_DAILY_WRITES_PATH = SCRIPT_DIR / "w5_expected_daily_writes.json"
DEFAULT_NODE_TIMEOUT_SECONDS = 600.0

# SPEC §6.2 #4: Official daily market tables injected from 1/1 export into BOTH engines before each day.
OFFICIAL_MARKET_DAILY_TABLES: tuple[tuple[str, str], ...] = (
    ("stock_prices", "date"),
    ("chip_data", "date"),
    ("margin_data", "date"),
    ("market_trading_sessions", "session_date"),
    ("intraday_minute_bars", "trade_date"),
    ("market_breadth", "date"),
    ("sector_flow", "date"),
    ("sector_heat", "date"),
    ("us_market_signals", "date"),
    ("canonical_market_daily", "date"),
    ("canonical_chip_daily", "date"),
    ("canonical_broker_flow_daily", "date"),
    ("canonical_institutional_amount_daily", "date"),
    ("canonical_broker_rank_daily", "date"),
    ("canonical_market_index_daily", "date"),
    ("canonical_futures_daily", "date"),
    ("canonical_regime_context_daily", "date"),
    ("canonical_market_summary_daily", "date"),
    ("canonical_trading_restrictions", "date"),
    ("stock_trading_restrictions", "date"),
    ("finlab_source_sessions_v1", "session_date"),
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
MIN_CUTOVER_DAYS = 3

DEFAULT_COPY_CHUNK_SIZE = 5_000
DEFAULT_DIFF_CHUNK_SIZE = 10_000
DEFAULT_HASH_FASTPATH_THRESHOLD = 10_000

# Production entry points skipped ONLY in legacy_sample mode (never GO).
PRODUCTION_FLOWS_NOT_RUN: tuple[tuple[str, str], ...] = (
    ("pre_market", "worker/src/lib/pendingBuyOrchestrator.ts::setupMorningPendingBuys"),
    ("pre_market", "worker/src/lib/cronOrchestrator.ts::runPreMarketWarmup"),
    ("intraday", "worker/src/lib/paperEntryTasks.ts::runIntradayCheck"),
    ("intraday", "worker/src/lib/paperRescoreTasks.ts::runIntradayRescore"),
    ("intraday", "worker/src/lib/paperExitTasks.ts::runEODExit"),
    ("post_market", "worker/src/lib/paperIntradayPriceCache.ts::refreshOpenPositionPostClosePriceCache"),
    ("post_market", "worker/src/lib/paperWorkerTasks.ts::runDailySnapshot"),
    ("post_market", "worker/src/lib/paperSettlementTasks.ts::settlePaperT2"),
    ("post_market", "worker/src/lib/updateOrchestrator.ts::runMarketCloseRefresh"),
    ("post_market", "worker/src/lib/updateOrchestrator.ts::runDailyUpdate"),
    ("post_market", "worker/src/lib/marketScreener.ts::runBottomUpScreener"),
    ("strategy_learning", "worker/src/lib/strategyLearning.ts::runStrategyLearningClosure"),
)


def _q(ident: str) -> str:
    if not _IDENT_RE.fullmatch(str(ident or "")):
        raise ValueError(f"unsafe_sql_identifier:{ident!r}")
    return f'"{ident}"'


def _utc_now_iso() -> str:
    return dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")


def _resolve_git_sha(explicit_sha: str | None = None) -> str:
    if explicit_sha and explicit_sha.strip():
        return explicit_sha.strip()
    try:
        proc = subprocess.run(
            ["git", "rev-parse", "HEAD"],
            cwd=str(REPO_ROOT),
            capture_output=True,
            text=True,
            timeout=5,
        )
        if proc.returncode == 0 and proc.stdout.strip():
            return proc.stdout.strip()
    except Exception:
        pass
    return "unknown"


def _infer_target_label(pg_dsn: str, explicit_target: str | None = None) -> str:
    if explicit_target and explicit_target.strip():
        if explicit_target.strip().lower() in ("formal", "production", "prod", "trial") or explicit_target.startswith("sv_trial"):
            raise ValueError("w5_receipt_target_must_be_the_local_test_db")  # this tool only ever connects to sv_test_*
        return explicit_target.strip()
    parsed = urllib.parse.urlsplit(pg_dsn)
    db_name = (parsed.path or "").lstrip("/")
    return db_name or "local_pg16"


def _attach_receipt_metadata(
    report: dict[str, Any],
    *,
    receipt_kind: str,
    git_sha: str,
    started_at: str,
    finished_at: str,
    target: str,
) -> dict[str, Any]:
    """SPEC §8.2 #7: Stamp git_sha, started_at, finished_at, target, and raw_output_sha256."""
    body_for_hash = {
        k: v
        for k, v in report.items()
        if k not in ("receipt", "raw_output_sha256", "git_sha", "started_at", "finished_at", "target", "receipt_kind")
    }
    raw_sha = hashlib.sha256(
        json.dumps(body_for_hash, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
    ).hexdigest()
    receipt = {
        "receipt_kind": receipt_kind,
        "git_sha": git_sha,
        "started_at": started_at,
        "finished_at": finished_at,
        "target": target,
        "raw_output_sha256": raw_sha,
    }
    report["receipt_kind"] = receipt_kind
    report["git_sha"] = git_sha
    report["started_at"] = started_at
    report["finished_at"] = finished_at
    report["target"] = target
    report["raw_output_sha256"] = raw_sha
    report["receipt"] = receipt
    return report


def build_premarket_latency_receipt(
    report: Mapping[str, Any],
    *,
    git_sha: str | None = None,
    started_at: str | None = None,
    finished_at: str | None = None,
    target: str | None = None,
) -> dict[str, Any]:
    """SPEC §8.2 #7: Emit standalone 08:45 pre-market latency receipt with mandatory fields."""
    per_day = list(report.get("per_day") or [report])
    day_entries = [
        {
            "trade_date": d.get("trade_date"),
            "pre_market_deadline_check": dict(d.get("pre_market_deadline_check") or {}),
        }
        for d in per_day
    ]
    passed = bool(day_entries) and all(bool((e["pre_market_deadline_check"] or {}).get("passed")) for e in day_entries)
    # SPEC §6.1 #6: 08:45 is measured on Cloud SQL. A local replay can fail this check, never pass it.
    production = bool(day_entries) and all(
        bool((e["pre_market_deadline_check"] or {}).get("represents_production_latency")) for e in day_entries
    )
    payload: dict[str, Any] = {
        "schema_version": REPORT_SCHEMA_VERSION,
        "verdict": "GO" if passed and production else "NO_GO",
        "passed": passed,
        "represents_production_latency": production,
        "days": day_entries,
        "note": LOCAL_LATENCY_NOTE,
    }
    return _attach_receipt_metadata(
        payload,
        receipt_kind="premarket_0845_latency",
        git_sha=git_sha or str(report.get("git_sha") or _resolve_git_sha()),
        started_at=started_at or str(report.get("started_at") or _utc_now_iso()),
        finished_at=finished_at or str(report.get("finished_at") or _utc_now_iso()),
        target=target or str(report.get("target") or "local_pg16"),
    )


W5_GATE_RECEIPT_SCHEMA_VERSION = "stockvision-w5-e2e-parity-3day-v1"  # p5_receipt_schemas.json (PR #981)
W5_LATENCY_GATE_RECEIPT_SCHEMA_VERSION = "stockvision-p5-premarket-latency-v1"  # p5_receipt_schemas.json (PR #981)
W5_PREV_DAY_GATE_RECEIPT_SCHEMA_VERSION = "stockvision-w5-e2e-parity-prev-day-v1"
_TRIAL_DB_NAME_RE = re.compile(r"^sv_trial_[a-z0-9_]+$")
_LOOPBACK_PG_HOSTS = frozenset({"127.0.0.1", "localhost", "::1"})

# D5: Read-only pre-market latency probes executed over localhost Cloud SQL Auth Proxy against `sv_trial_*`.
PREMARKET_LATENCY_PROBES: tuple[tuple[str, str, str], ...] = (
    ("core", "core_watchlist_count", "SELECT COUNT(*) AS cnt FROM core.stocks"),
    ("core", "core_daily_recs_latest", "SELECT MAX(date) AS latest_date FROM core.daily_recommendations"),
    ("market", "market_prices_latest", "SELECT MAX(date) AS latest_date FROM market.stock_prices"),
    ("paper", "paper_accounts_active", "SELECT COUNT(*) AS cnt FROM paper.paper_accounts"),
    ("execution", "execution_intents_count", "SELECT COUNT(*) AS cnt FROM execution.broker_execution_intents"),
    ("ops", "ops_canonical_heads_count", "SELECT COUNT(*) AS cnt FROM ops.canonical_run_heads"),
    ("research", "research_runs_count", "SELECT COUNT(*) AS cnt FROM research.research_trial_runs_v1"),
)


def _assert_safe_local_trial_dsn(pg_dsn: str) -> str:
    """D3/D5 fail-closed guard for `--premarket-latency-only`: ONLY loopback proxy + `sv_trial_*`."""
    raw = str(pg_dsn or "").strip()
    if not raw:
        raise ValueError("w5_trial_dsn_missing")
    if "://" in raw:
        parsed = urllib.parse.urlsplit(raw)
        host = (parsed.hostname or "").strip().lower()
        db_name = (parsed.path or "").lstrip("/").strip()
        qs = urllib.parse.parse_qs(parsed.query)
        if qs.get("host"):
            raise ValueError("w5_trial_dsn_must_not_override_host_query")
    else:
        kv = dict(re.findall(r"(\w+)=([^\s]+)", raw))
        host = str(kv.get("host") or "").strip().lower()
        db_name = str(kv.get("dbname") or "").strip()
    if host not in _LOOPBACK_PG_HOSTS:
        raise ValueError(f"w5_trial_dsn_must_be_loopback:{host or 'empty'}")
    if not _TRIAL_DB_NAME_RE.fullmatch(db_name):
        raise ValueError(f"w5_trial_dsn_must_target_sv_trial_db:{db_name or 'empty'}")
    return db_name


PREMARKET_RTT_SAMPLES = 50
CLOCK_MAX_SKEW_SECONDS = 2.0


def _sanitize_premarket_profile_param(val: Any) -> Any:
    """Keep only safe non-financial scalar bind parameters for `pre_market_sql_profile`."""
    if val is None or isinstance(val, bool):
        return val
    if isinstance(val, int):
        return val
    if isinstance(val, float):
        return val if math.isfinite(val) else None
    return str(val)  # never cut: a shortened JSON list fails or runs faster than the real one


def build_pre_market_sql_profile(executed_sql: Sequence[w5b.ExecutedSqlRecord]) -> list[dict[str, Any]]:
    """Aggregate PG `pre_market` SQL statements for real read-only `sv_trial_*` latency execution (SA #2)."""
    grouped: dict[tuple[str, str, str], dict[str, Any]] = {}
    for rec in executed_sql:
        if rec.phase != "pre_market":
            continue
        pg_sql = (rec.pg_sql or "").strip()  # empty stays in the profile: the 08:45 probe must refuse it
        key = (rec.domain, rec.sha8, rec.direction)
        slot = grouped.get(key)
        if slot is None:
            grouped[key] = {
                "domain": rec.domain,
                "sha8": rec.sha8,
                "direction": rec.direction,
                "pg_sql": pg_sql,
                "sample_params": [_sanitize_premarket_profile_param(v) for v in rec.sample_params]
                if rec.direction == "read"
                else [],
                "count": 1,
                "local_exec_ms": round(float(rec.elapsed_ms or 0.0), 3),
            }
        else:
            slot["count"] += 1
            slot["local_exec_ms"] = round(float(slot["local_exec_ms"]) + float(rec.elapsed_ms or 0.0), 3)
    return sorted(grouped.values(), key=lambda e: (e["domain"], e["direction"], e["sha8"]))


def _pg_dollar_to_psycopg_params(pg_sql: str, params: Sequence[Any]) -> tuple[str, list[Any]]:
    """Convert PG `$1, $2, ...` positional placeholders outside quotes into psycopg `%s` + ordered param list."""
    out: list[str] = []
    ordered: list[Any] = []
    in_sq = False
    in_dq = False
    i = 0
    n = len(pg_sql)
    while i < n:
        ch = pg_sql[i]
        if in_sq:
            out.append(ch)
            if ch == "'":
                if i + 1 < n and pg_sql[i + 1] == "'":
                    out.append("'")
                    i += 2
                    continue
                in_sq = False
            i += 1
            continue
        if in_dq:
            out.append(ch)
            if ch == '"':
                in_dq = False
            i += 1
            continue
        if ch == "'":
            in_sq = True
            out.append(ch)
            i += 1
            continue
        if ch == '"':
            in_dq = True
            out.append(ch)
            i += 1
            continue
        if ch == "$" and i + 1 < n and pg_sql[i + 1].isdigit():
            j = i + 1
            while j < n and pg_sql[j].isdigit():
                j += 1
            idx = int(pg_sql[i + 1 : j]) - 1
            if idx < 0 or idx >= len(params):
                raise ValueError(f"w5_premarket_sql_param_out_of_bounds:${idx + 1}:have={len(params)}")
            out.append("%s")
            ordered.append(params[idx])
            i = j
            continue
        if ch == "%":
            out.append("%%")
            i += 1
            continue
        out.append(ch)
        i += 1
    return "".join(out), ordered


def _extract_pre_market_sql_profile(replay_report: Mapping[str, Any] | None) -> tuple[list[dict[str, Any]], int, float, int | None, int]:
    """Select the heaviest replayed day's `pre_market_sql_profile` and transaction count from a 3-day or single-day report."""
    if not replay_report:
        return [], 0, 0.0, None, 0
    best_profile: list[dict[str, Any]] = []
    best_stmts = 0
    best_write_ms = 0.0
    best_tx_count: int | None = None  # None = the report never measured it, which is not zero
    best_setup = 0
    candidates = list(replay_report.get("per_day") or []) or [replay_report]
    if replay_report.get("pre_market_sql_profile") and not any(d.get("pre_market_sql_profile") for d in candidates):
        candidates = [replay_report]
    for day in candidates:
        prof = [dict(e) for e in (day.get("pre_market_sql_profile") or []) if isinstance(e, Mapping)]
        if not prof:
            continue
        stmts = sum(max(1, int(e.get("count") or 1)) for e in prof)
        write_ms = sum(float(e.get("local_exec_ms") or 0.0) for e in prof if str(e.get("direction") or "") == "write")
        tx_raw = day.get("pre_market_tx_count", replay_report.get("pre_market_tx_count"))
        if stmts > best_stmts:
            best_profile = prof
            best_stmts = stmts
            best_write_ms = round(write_ms, 3)
            best_tx_count = max(0, int(tx_raw)) if tx_raw is not None else None
            best_setup = max(0, int(day.get("pre_market_tx_setup_round_trips", replay_report.get("pre_market_tx_setup_round_trips")) or 0))
    return best_profile, best_stmts, best_write_ms, best_tx_count, best_setup


def project_premarket_ms(replay_report: Mapping[str, Any] | None, rtt_ms: float, probe_ms: float) -> tuple[float, int]:
    """Legacy helper retained for unit inspection: local PG pre-market ms + statements * rtt_ms + probe_ms."""
    best = (0.0, 0)
    for day in (replay_report or {}).get("per_day") or ([replay_report] if replay_report else []):
        steps = (day.get("coverage") or {}).get("executed_functions") or []
        statements = sum(int(s.get("statements") or 0) for s in steps if s.get("phase") == "pre_market")
        local_ms = float((day.get("pre_market_deadline_check") or {}).get("pg_ms") or 0.0)
        if statements > 0:
            best = max(best, (round(local_ms + statements * rtt_ms + probe_ms, 3), statements))
    return best


def run_premarket_latency_probe(
    *,
    pg_dsn: str,
    trade_date: str | None = None,
    budget_ms: float = DEFAULT_PRE_MARKET_BUDGET_MS,
    git_sha: str | None = None,
    replay_report: Mapping[str, Any] | None = None,
    cloud_run_rtt_ms: float | None = None,
    cloud_run_rtt_source: str = "",
) -> dict[str, Any]:
    """SA Decision D3/D5 + 12/28 SA Ruling #2: Real read-only pre-market SQL execution on `sv_trial_*`
    combined with explicit Cloud Run same-region measured RTT.

    Safety invariants:
      1. Loopback host (`127.0.0.1`/`localhost`/`::1`) ONLY (Cloud SQL Auth Proxy tunnel).
      2. Database name MUST match `^sv_trial_[a-z0-9_]+$` (checked in DSN AND `SELECT current_database()`).
      3. Strict read-only session (`default_transaction_read_only=on` + `SET TRANSACTION READ ONLY` + verified).
      4. Executes every recorded `pre_market` SELECT via `EXPLAIN (ANALYZE, FORMAT JSON)` on `sv_trial_*`
         to measure actual server-side DB Planning + Execution time, plans writes via `EXPLAIN (FORMAT JSON)`
         (strictly read-only), and adds `total_statements * cloud_run_rtt_ms` using the explicit Cloud Run
         same-region measured RTT. Never accepts pure `COUNT(*)` projection without real pre-market SQLs
         or without `--cloud-run-rtt-ms`.
    """
    import psycopg  # type: ignore[import-not-found]

    started_at = _utc_now_iso()
    expected_db = _assert_safe_local_trial_dsn(pg_dsn)
    probe_results: list[dict[str, Any]] = []
    per_stmt_timings: list[dict[str, Any]] = []
    blockers: list[str] = []
    t_all = time.perf_counter()

    profile, profile_total_stmts, local_write_exec_ms, measured_tx_count, tx_setup_round_trips = _extract_pre_market_sql_profile(
        replay_report
    )
    pre_market_tx_count = measured_tx_count or 0
    if profile and measured_tx_count is None:
        blockers.append("pre_market_tx_count_missing")
    if not profile or profile_total_stmts <= 0:
        blockers.append("pre_market_sql_profile_missing")
    has_valid_cr_rtt = cloud_run_rtt_ms is not None and math.isfinite(float(cloud_run_rtt_ms)) and float(cloud_run_rtt_ms) > 0.0
    if not has_valid_cr_rtt:
        blockers.append("cloud_run_rtt_ms_missing")

    measured_select_db_exec_ms = 0.0
    measured_write_plan_ms = 0.0
    executed_select_count = 0
    planned_write_count = 0
    failed_sql_count = 0
    missing_text_count = 0

    with psycopg.connect(pg_dsn, options="-c default_transaction_read_only=on") as conn:
        with conn.cursor() as cur:
            cur.execute("SET TRANSACTION READ ONLY")
            cur.execute("SHOW transaction_read_only")
            ro_val = str((cur.fetchone() or ("off",))[0]).strip().lower()
            if ro_val != "on":
                raise RuntimeError(f"w5_trial_latency_not_read_only:{ro_val}")
            cur.execute("SELECT current_database()")
            live_db = str((cur.fetchone() or ("",))[0]).strip()
            if not _TRIAL_DB_NAME_RE.fullmatch(live_db) or live_db != expected_db:
                raise ValueError(f"w5_trial_live_db_mismatch:{live_db}")

            rtt_samples: list[float] = []
            for _ in range(PREMARKET_RTT_SAMPLES):
                t0 = time.perf_counter()
                cur.execute("SELECT 1")
                cur.fetchall()
                rtt_samples.append((time.perf_counter() - t0) * 1000.0)
            rtt_p95_ms = round(sorted(rtt_samples)[int(len(rtt_samples) * 0.95) - 1], 3)

            for dom, probe_name, sql in PREMARKET_LATENCY_PROBES:
                t0 = time.perf_counter()
                try:
                    cur.execute("SAVEPOINT w5_lat_probe")
                    cur.execute(sql)
                    cur.fetchall()
                    cur.execute("RELEASE SAVEPOINT w5_lat_probe")
                    elapsed_ms = round((time.perf_counter() - t0) * 1000.0, 3)
                    probe_results.append(
                        {"domain": dom, "probe": probe_name, "status": "ok", "elapsed_ms": elapsed_ms}
                    )
                except Exception as exc:
                    cur.execute("ROLLBACK TO SAVEPOINT w5_lat_probe")
                    elapsed_ms = round((time.perf_counter() - t0) * 1000.0, 3)
                    probe_results.append(
                        {
                            "domain": dom,
                            "probe": probe_name,
                            "status": "error",
                            "error_code": str(getattr(exc, "sqlstate", "") or type(exc).__name__)[:40],
                            "elapsed_ms": elapsed_ms,
                        }
                    )

            # SA Ruling #2: Actually run every recorded pre-market SQL on sv_trial_* (read-only)
            for idx, entry in enumerate(profile):
                dom = str(entry.get("domain") or "core").strip().lower()
                sha8 = str(entry.get("sha8") or f"stmt{idx}")
                direction = str(entry.get("direction") or "read").strip().lower()
                pg_sql = str(entry.get("pg_sql") or "").strip().rstrip(";")
                count = max(1, int(entry.get("count") or 1))
                sample_params = list(entry.get("sample_params") or [])
                if not pg_sql:
                    missing_text_count += count
                    continue
                try:
                    cur.execute("SAVEPOINT w5_pm_sql")
                    if direction == "read":
                        psy_sql, psy_params = _pg_dollar_to_psycopg_params(pg_sql, sample_params)
                        cur.execute(f"EXPLAIN (ANALYZE, FORMAT JSON) {psy_sql}", psy_params)
                        plan_json = cur.fetchone()[0]
                        plan_node = plan_json[0] if isinstance(plan_json, list) and plan_json else {}
                        plan_ms = float(plan_node.get("Planning Time") or 0.0)
                        exec_ms = float(plan_node.get("Execution Time") or 0.0)
                        single_db_ms = round(plan_ms + exec_ms, 3)
                        weighted_ms = round(single_db_ms * count, 3)
                        measured_select_db_exec_ms = round(measured_select_db_exec_ms + weighted_ms, 3)
                        executed_select_count += count
                        cur.execute("RELEASE SAVEPOINT w5_pm_sql")
                        per_stmt_timings.append(
                            {
                                "domain": dom,
                                "sha8": sha8,
                                "direction": "read",
                                "mode": "explain_analyze_on_trial",
                                "status": "ok",
                                "count": count,
                                "single_db_ms": single_db_ms,
                                "total_db_ms": weighted_ms,
                            }
                        )
                    else:
                        # Strictly read-only: EXPLAIN (without ANALYZE) plans the write without mutating sv_trial_*
                        # GENERIC_PLAN keeps $N as is; without SUMMARY PG reports no Planning Time at all
                        cur.execute(f"EXPLAIN (GENERIC_PLAN, SUMMARY, FORMAT JSON) {pg_sql}")
                        plan_json = cur.fetchone()[0]
                        plan_node = plan_json[0] if isinstance(plan_json, list) and plan_json else {}
                        plan_ms = round(float(plan_node.get("Planning Time") or 0.0), 3)
                        weighted_plan_ms = round(plan_ms * count, 3)
                        measured_write_plan_ms = round(measured_write_plan_ms + weighted_plan_ms, 3)
                        planned_write_count += count
                        cur.execute("RELEASE SAVEPOINT w5_pm_sql")
                        per_stmt_timings.append(
                            {
                                "domain": dom,
                                "sha8": sha8,
                                "direction": "write",
                                "mode": "explain_plan_only_on_readonly_trial",
                                "status": "ok",
                                "count": count,
                                "single_plan_ms": plan_ms,
                                "total_plan_ms": weighted_plan_ms,
                                "local_replay_exec_ms": round(float(entry.get("local_exec_ms") or 0.0), 3),
                            }
                        )
                except Exception as exc:
                    cur.execute("ROLLBACK TO SAVEPOINT w5_pm_sql")
                    failed_sql_count += 1
                    per_stmt_timings.append(
                        {
                            "domain": dom,
                            "sha8": sha8,
                            "direction": direction,
                            "status": "error",
                            "count": count,
                            "error_code": str(getattr(exc, "sqlstate", "") or type(exc).__name__)[:40],
                        }
                    )
        conn.rollback()

    total_ms = round((time.perf_counter() - t_all) * 1000.0, 3)
    all_probes_ok = bool(probe_results) and all(p["status"] == "ok" for p in probe_results)
    if not all_probes_ok:
        blockers.append("trial_health_probes_failed")
    if failed_sql_count > 0:
        blockers.append(f"pre_market_sql_trial_exec_failed:{failed_sql_count}")

    if missing_text_count > 0:
        blockers.append(f"pre_market_sql_text_missing:{missing_text_count}")

    # SA ruling #4 (12/28):
    #   - Count BEGIN and COMMIT each as one same-region RTT (2 * pre_market_tx_count * cloud_run_rtt_ms).
    #   - Plus each transaction's own setup statement (`SET LOCAL statement_timeout`), which the SQL profile does not list.
    #   - Multiply local PG16 write exec time by 2x as conservative estimate (disclosed explicitly in receipt).
    eff_cr_rtt = round(float(cloud_run_rtt_ms), 3) if has_valid_cr_rtt else 0.0
    total_statements = executed_select_count + planned_write_count
    tx_boundary_round_trips = pre_market_tx_count * 2
    tx_boundary_rtt_ms = round(tx_boundary_round_trips * eff_cr_rtt, 3) if has_valid_cr_rtt and tx_boundary_round_trips > 0 else 0.0
    added_network_rtt_ms = (
        round((total_statements + tx_boundary_round_trips + tx_setup_round_trips) * eff_cr_rtt, 3)
        if has_valid_cr_rtt and (total_statements + tx_boundary_round_trips + tx_setup_round_trips) > 0
        else 0.0
    )
    write_latency_multiplier = 2.0
    conservative_local_write_exec_ms = round(local_write_exec_ms * write_latency_multiplier, 3)
    write_db_component_ms = round(max(measured_write_plan_ms, conservative_local_write_exec_ms), 3)
    write_latency_disclosure = (
        "寫入句因 sv_trial_* 唯讀限制，以本機 PG16 寫入時間 × 2 保守推算（非試搬庫實測寫入）"
    )
    projected_ms = (
        round(measured_select_db_exec_ms + write_db_component_ms + added_network_rtt_ms, 3)
        if (profile_total_stmts > 0 and has_valid_cr_rtt and failed_sql_count == 0 and missing_text_count == 0)
        else 0.0
    )
    represents_prod = bool(profile_total_stmts > 0 and has_valid_cr_rtt and failed_sql_count == 0 and missing_text_count == 0 and executed_select_count > 0)
    within_budget = represents_prod and projected_ms <= float(budget_ms)
    if represents_prod and not within_budget:
        blockers.append("pre_market_deadline_exceeded")
    passed = all_probes_ok and represents_prod and within_budget and not blockers

    deadline = dt.datetime(2000, 1, 1, 8, 45)
    projected_finish = deadline - dt.timedelta(milliseconds=float(budget_ms)) + dt.timedelta(milliseconds=projected_ms)
    eff_date = trade_date or dt.datetime.now(dt.timezone(dt.timedelta(hours=8))).strftime("%Y-%m-%d")

    payload: dict[str, Any] = {
        "schema_version": W5_LATENCY_GATE_RECEIPT_SCHEMA_VERSION,
        "mode": "premarket_latency_only",
        "database_name": live_db,
        "deadline_tw": "08:45",
        "deadline_met": passed,
        "projected_finish_tw": projected_finish.strftime("%H:%M") if represents_prod else "",
        "projected_ms": projected_ms,
        "replayed_pre_market_statements": total_statements,
        "pre_market_transaction_count": pre_market_tx_count,
        "tx_boundary_round_trips": tx_boundary_round_trips,
        "write_latency_is_estimated": True,
        "write_latency_multiplier": write_latency_multiplier,
        "write_latency_disclosure": write_latency_disclosure,
        "rtt_p95_ms": rtt_p95_ms,
        "cloud_run_rtt_ms": eff_cr_rtt if has_valid_cr_rtt else None,
        "blockers": sorted(set(blockers)),
        "verdict": "GO" if passed else "NO_GO",
        "cutover_verdict": "GO" if passed else "NO_GO",
        "passed": passed,
        "represents_production_latency": represents_prod,
        "read_only_verified": True,
        "trial_db_name": live_db,
        "budget_ms": float(budget_ms),
        "total_elapsed_ms": total_ms,
        "latency_breakdown": {
            "measured_on_trial_db": {
                "pre_market_select_statements_executed": executed_select_count,
                "pre_market_select_db_exec_ms": measured_select_db_exec_ms,
                "pre_market_write_statements_planned_only": planned_write_count,
                "pre_market_write_plan_ms": measured_write_plan_ms,
                "failed_statements": failed_sql_count,
                "per_statement_timings": per_stmt_timings,
            },
            "measured_inputs_external": {
                "cloud_run_same_region_rtt_ms": eff_cr_rtt if has_valid_cr_rtt else None,
                "cloud_run_rtt_source": cloud_run_rtt_source or ("cli:--cloud-run-rtt-ms" if has_valid_cr_rtt else "missing"),
                "local_replay_pre_market_write_exec_ms": local_write_exec_ms,
                "conservative_write_exec_multiplier": write_latency_multiplier,
                "conservative_local_write_exec_ms": conservative_local_write_exec_ms,
                "write_latency_is_estimated": True,
                "write_latency_disclosure": write_latency_disclosure,
                "pre_market_transaction_count": pre_market_tx_count,
                "tx_boundary_round_trips": tx_boundary_round_trips,
                "tx_setup_round_trips": tx_setup_round_trips,
                "tx_boundary_rtt_ms": tx_boundary_rtt_ms,
                "local_proxy_select1_rtt_p95_ms": rtt_p95_ms,
            },
            "computed_projection": {
                "formula": "measured_select_db_exec_ms + max(measured_write_plan_ms, 2 * local_replay_pre_market_write_exec_ms) + ((total_pre_market_statements + 2 * pre_market_transaction_count + tx_setup_round_trips) * cloud_run_same_region_rtt_ms)",
                "total_pre_market_statements": total_statements,
                "pre_market_transaction_count": pre_market_tx_count,
                "tx_boundary_round_trips": tx_boundary_round_trips,
                "tx_setup_round_trips": tx_setup_round_trips,
                "tx_boundary_rtt_ms": tx_boundary_rtt_ms,
                "write_db_component_ms": write_db_component_ms,
                "write_latency_is_estimated": True,
                "added_network_rtt_ms": added_network_rtt_ms,
                "projected_ms": projected_ms,
                "projected_finish_tw": projected_finish.strftime("%H:%M") if represents_prod else "",
                "deadline_tw": "08:45",
                "deadline_met": passed,
            },
        },
        "days": [
            {
                "trade_date": eff_date,
                "pre_market_deadline_check": {
                    "deadline_tw": "08:45",
                    "budget_ms": float(budget_ms),
                    "pg_ms": projected_ms,
                    "passed": passed,
                    "represents_production_latency": represents_prod,
                    "trial_db_name": live_db,
                },
            }
        ],
        "probes": probe_results,
    }
    return _attach_receipt_metadata(
        payload,
        receipt_kind="premarket_0845_latency",
        git_sha=_resolve_git_sha(git_sha),
        started_at=started_at,
        finished_at=_utc_now_iso(),
        target="trial",
    )


def _gate_receipt_disclosures(report: Mapping[str, Any]) -> dict[str, Any]:
    """Everything a person waived or rebuilt for this GO, so the switch decision never rests on a hidden waiver.

    12/28 12:12 SA ruling: lists every rebuilt (`rebuilt_from_d1`) / `synthetic` cassette fixture individually.
    12/28 SA ruling #1: lists the paused-job condition for `market:4d28e42b` & `market:8190743f`.
    """
    days = [*(report.get("per_day") or [report])]
    fixture_disclosures: list[dict[str, Any]] = []
    for r in days:
        td = str(r.get("trade_date") or "")
        for p in r.get("fixture_provenance") or []:
            if not isinstance(p, Mapping):
                continue
            fixture_disclosures.append(
                {
                    "trade_date": td,
                    "fixture_key": str(p.get("fixture_key") or ""),
                    "source": str(p.get("source") or ""),
                    "source_table": str(p.get("source_table") or ""),
                    "source_filter": str(p.get("source_filter") or ""),
                    "row_count": p.get("row_count"),
                    "parser_verified": p.get("parser_verified"),
                    "parser_name": str(p.get("parser_name") or ""),
                    "note": str(p.get("note") or ""),
                }
            )
    fixture_disclosures.sort(key=lambda e: (e["trade_date"], e["fixture_key"]))
    excl_conds = report.get("exclusion_conditions")
    if not excl_conds:
        for r in days:
            if r.get("exclusion_conditions"):
                excl_conds = r["exclusion_conditions"]
                break
    return {
        "expected_daily_sql_sha256": report.get("expected_daily_sql_sha256", ""),
        "explained_diffs": sorted(
            {f"{d['domain']}.{d['table']}.{d['column']}:{d['diff_code']}" for r in days for d in r.get("diffs") or [] if d["explained"]}
        ),
        "accepted_gaps": sorted({g["gap"] for r in days for g in (r.get("run_evidence") or {}).get("accepted_gaps") or []}),
        "signed_non_daily_exclusions": sorted(
            f"{e['domain']}:{e['sha8']}" for e in (report.get("coverage") or {}).get("signed_non_daily_exclusions") or []
        ),
        "exclusion_conditions": excl_conds or {},
        "cassette_rebuild_limits": w5c.CASSETTE_REBUILD_LIMITS if fixture_disclosures else "",
        "cassette_fixture_disclosures": fixture_disclosures,
    }


def _companion_raw_path(receipt_path: Path) -> Path:
    """PR #981 reads `<name>_raw.json` next to `<name>_receipt.json` and re-hashes it."""
    if not receipt_path.name.endswith("_receipt.json"):
        raise ValueError("w5_out_gate_receipt_must_end_with_receipt_json")
    return receipt_path.with_name(receipt_path.name.replace("_receipt.json", "_raw.json"))


def _manifest_sha256(manifest: Mapping[str, Any] | None) -> str:
    return hashlib.sha256(json.dumps(manifest or {}, sort_keys=True, ensure_ascii=False).encode("utf-8")).hexdigest()


def build_w5_gate_receipt(report: Mapping[str, Any], raw_output_path: Path) -> dict[str, Any]:
    """The compact receipt PR #981 reads. Built only from a GO report, so "nothing was compared" cannot pass as 0 diffs.

    SA Decision D3/D4:
      - `target` is `"local_replay"` (with `local_db_name` preserving the `sv_test_*` DB name).
      - Requires `cutover_verdict == "GO"` AND every one of the 6 cutover domains == `"GO"`.
    """
    if report.get("mode") != "multi_day" or report.get("cutover_verdict") != "GO" or report.get("cutover_blockers"):
        raise ValueError("w5_gate_receipt_requires_go")
    dom_rollup = report.get("domain_rollup") or {}
    for dom in CUTOVER_DOMAINS:
        if (dom_rollup.get(dom) or {}).get("cutover_verdict") != "GO" or (report.get("domain_verdicts") or {}).get(dom) != "GO":
            raise ValueError(f"w5_gate_receipt_requires_all_cutover_domains_go:{dom}")
    return {
        "schema_version": W5_GATE_RECEIPT_SCHEMA_VERSION,
        "git_sha": report["git_sha"],
        "started_at": report["started_at"],
        "finished_at": report["finished_at"],
        "target": "local_replay",
        "local_db_name": report["target"],
        "database_name": report["target"],
        "raw_output_sha256": hashlib.sha256(raw_output_path.read_bytes()).hexdigest(),
        "trading_days": list(report["days"]),
        "cutover_verdict": report["cutover_verdict"],
        "domain_verdicts": dict(report["domain_verdicts"]),  # verbatim: PR #981 rejects a receipt that contradicts its raw file
        **_gate_receipt_disclosures(report),
        "unexplained_diffs": int(report["unexplained_diff_count"]),
        "unexplained_diffs_by_domain": {
            dom: int(dom_rollup[dom]["unexplained_diff_count"]) for dom in CUTOVER_DOMAINS
        },
    }


def build_w5_prev_day_gate_receipt(report: Mapping[str, Any], raw_output_path: Path) -> dict[str, Any]:
    """SA Decision D3/D5: Compact single-day T-1 (1/8 post-market) receipt; written only on GO."""
    if report.get("mode") == "multi_day" or report.get("cutover_verdict") != "GO" or report.get("cutover_blockers"):
        raise ValueError("w5_prev_day_gate_receipt_requires_go")
    dom_reports = report.get("domains") or {}
    for dom in CUTOVER_DOMAINS:
        if (dom_reports.get(dom) or {}).get("cutover_verdict") != "GO" or (report.get("domain_verdicts") or {}).get(dom) != "GO":
            raise ValueError(f"w5_prev_day_gate_receipt_requires_all_cutover_domains_go:{dom}")
    return {
        "schema_version": W5_PREV_DAY_GATE_RECEIPT_SCHEMA_VERSION,
        "git_sha": report["git_sha"],
        "started_at": report["started_at"],
        "finished_at": report["finished_at"],
        "target": "local_replay",
        "local_db_name": report["target"],
        "database_name": report["target"],
        "raw_output_sha256": hashlib.sha256(raw_output_path.read_bytes()).hexdigest(),
        "trading_days": [str(report["trade_date"])],
        "cutover_verdict": report["cutover_verdict"],
        "domain_verdicts": dict(report["domain_verdicts"]),
        **_gate_receipt_disclosures(report),
        "unexplained_diffs": int(report["unexplained_diff_count"]),
        "unexplained_diffs_by_domain": {
            dom: int(dom_reports[dom]["unexplained_diff_count"]) for dom in CUTOVER_DOMAINS
        },
    }


def inject_official_market_data_for_day(
    *,
    trade_date: str,
    official_market_sqlite: str | Path,
    sqlite_conns: Mapping[str, sqlite3.Connection],
    pg_conn: Any,
) -> dict[str, Any]:
    """SPEC §6.2 #4: Inject official market data for `trade_date` from unfiltered 1/1 export
    into BOTH SQLite (D1) and PG16 before running that trading day's flows.
    """
    src_path = Path(official_market_sqlite)
    if not src_path.is_file():
        raise FileNotFoundError(f"w5_missing_official_market_sqlite:{src_path.name}")
    if "market" not in sqlite_conns:
        raise RuntimeError("w5_market_domain_not_loaded_for_official_injection")

    d1_con = sqlite_conns["market"]
    src_con = sqlite3.connect(str(src_path))
    injected_tables: list[dict[str, Any]] = []
    total_rows = 0

    try:
        src_tables = {
            str(r[0])
            for r in src_con.execute(
                "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'"
            ).fetchall()
        }
        dst_tables = {
            str(r[0])
            for r in d1_con.execute(
                "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'"
            ).fetchall()
        }

        d1_triggers = d1_con.execute("SELECT name, sql FROM sqlite_master WHERE type='trigger'").fetchall()
        for trig_name, _sql in d1_triggers:
            d1_con.execute(f"DROP TRIGGER {_q(str(trig_name))}")

        try:
            with pg_conn.cursor() as pg_cur:
                for table, date_col in OFFICIAL_MARKET_DAILY_TABLES:
                    if table not in src_tables or table not in dst_tables:
                        continue
                    src_cols = [str(r[1]) for r in src_con.execute(f"PRAGMA table_info({_q(table)})").fetchall()]
                    dst_cols = [str(r[1]) for r in d1_con.execute(f"PRAGMA table_info({_q(table)})").fetchall()]
                    if date_col not in src_cols or date_col not in dst_cols:
                        continue
                    cols = [c for c in dst_cols if c in src_cols]
                    if not cols:
                        continue
                    col_list_sql = ", ".join(_q(c) for c in cols)
                    rows = src_con.execute(
                        f"SELECT {col_list_sql} FROM {_q(table)} WHERE {_q(date_col)} = ? "
                        f"ORDER BY {col_list_sql}",
                        (trade_date,),
                    ).fetchall()
                    if not rows:
                        continue

                    # Inject into SQLite (D1)
                    d1_ph = ", ".join(["?"] * len(cols))
                    d1_con.executemany(
                        f"INSERT OR REPLACE INTO {_q(table)} ({col_list_sql}) VALUES ({d1_ph})",
                        rows,
                    )
                    d1_injected = len(rows)

                    # Inject identical rows into PG16 (triggers disabled during official load, re-enabled after)
                    pg_cur.execute(f"ALTER TABLE {_q('market')}.{_q(table)} DISABLE TRIGGER USER")
                    try:
                        # Remove any pre-existing duplicate rows for this date before inserting identical snapshot rows
                        pg_cur.execute(
                            f"DELETE FROM {_q('market')}.{_q(table)} WHERE {_q(date_col)} = %s",
                            (trade_date,),
                        )
                        pg_ph = ", ".join(["%s"] * len(cols))
                        pg_cur.executemany(
                            f"INSERT INTO {_q('market')}.{_q(table)} ({col_list_sql}) VALUES ({pg_ph})",
                            rows,
                        )
                        # Sync serial sequence only when table has an integer `id` column
                        if "id" in cols:
                            pg_cur.execute(
                                "SELECT pg_get_serial_sequence(%s, 'id')",
                                (f"market.{table}",),
                            )
                            seq_row = pg_cur.fetchone()
                            if seq_row and seq_row[0]:
                                pg_cur.execute(f'SELECT COALESCE(MAX("id"), 0) FROM "market".{_q(table)}')
                                max_id = int(pg_cur.fetchone()[0] or 0)
                                if max_id > 0:
                                    pg_cur.execute("SELECT setval(%s, %s, true)", (str(seq_row[0]), max_id))
                    finally:
                        pg_cur.execute(f"ALTER TABLE {_q('market')}.{_q(table)} ENABLE TRIGGER USER")

                    pg_injected = len(rows)
                    if d1_injected != pg_injected:
                        raise RuntimeError(f"w5_official_market_injection_count_mismatch:{table}:{d1_injected}:{pg_injected}")

                    rows_sha = hashlib.sha256(
                        json.dumps(rows, sort_keys=True, separators=(",", ":"), default=repr).encode("utf-8")
                    ).hexdigest()[:16]
                    injected_tables.append(
                        {
                            "table": table,
                            "date_column": date_col,
                            "rows_injected_d1": d1_injected,
                            "rows_injected_pg": pg_injected,
                            "rows_sha256_prefix16": rows_sha,
                        }
                    )
                    total_rows += d1_injected
            d1_con.commit()
            pg_conn.commit()
        finally:
            for _tname, trig_sql in d1_triggers:
                d1_con.execute(str(trig_sql))
            d1_con.commit()
    finally:
        src_con.close()

    return {
        "source": "official_market_sqlite",
        "source_filename": src_path.name,
        "trade_date": trade_date,
        "tables": injected_tables,
        "table_count": len(injected_tables),
        "total_rows_injected": total_rows,
    }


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


class W5LayeredRegistry(prod_pg_adapter.PgSqlRegistry):
    """Production registry first; hand-written sample pairs only fill gaps when explicitly allowed."""

    def __init__(
        self,
        production: prod_pg_adapter.PgSqlRegistry | None,
        handwritten: Sequence[prod_pg_adapter.PgSqlRegistryEntry],
        pg_sql_mutator: Callable[[str, str], str] | None = None,
        *,
        allow_handwritten_fallback: bool = True,
        source_path: Path | None = None,
    ) -> None:
        super().__init__(handwritten if allow_handwritten_fallback else ())
        self._production = production
        self._mutator = pg_sql_mutator
        self.allow_handwritten_fallback = allow_handwritten_fallback
        self.source_path = source_path
        self.fixed_now_utc: str = ""
        self.production_loaded = production is not None
        self.production_hits: set[tuple[str, str]] = set()
        self.handwritten_hits: set[tuple[str, str]] = set()
        self.last_hit_source: str = "missing"

    def _resolve(self, domain: str, d1_sql: str, params: Sequence[Any] = ()) -> prod_pg_adapter.PgResolvedSql:
        hit = None
        if self._production is not None:
            canon_sql = w5b.canonicalize_sql(d1_sql)
            for candidate in (d1_sql, canon_sql) if canon_sql != d1_sql else (d1_sql,):
                try:
                    hit = self._production._resolve(domain, candidate, params)
                    self.production_hits.add((domain, hit.sha8))
                    self.last_hit_source = "production"
                    break
                except prod_pg_adapter.PgSqlMissingError:
                    hit = None
        if hit is None:
            if not self.allow_handwritten_fallback:
                self.last_hit_source = "missing"
                raise prod_pg_adapter.PgSqlMissingError(domain, d1_sql)
            hit = super()._resolve(domain, d1_sql, params)
            self.handwritten_hits.add((domain, hit.sha8))
            self.last_hit_source = "handwritten"
        pg_sql = hit.pg_sql
        if self._mutator:
            pg_sql = self._mutator(domain, pg_sql)
        if self.fixed_now_utc:
            pg_sql = w5b.rewrite_pg_clock_sql(pg_sql, self.fixed_now_utc)
        return replace(hit, pg_sql=pg_sql) if pg_sql != hit.pg_sql else hit


def _registry_from_v1_static_payload(payload: Mapping[str, Any]) -> prod_pg_adapter.PgSqlRegistry:
    """Parse PR #963 `stockvision-cloudsql-pg-sql-registry-v1` JSON when GeneratedPgSqlRegistry is absent."""
    entries: list[prod_pg_adapter.PgSqlRegistryEntry] = []
    seen_keys: set[tuple[str, str]] = set()
    for raw in payload.get("static") or []:
        if not isinstance(raw, Mapping):
            continue
        raw_d1 = str(raw.get("d1_sql") or raw.get("canonical_d1_sql") or "").strip()
        canon_d1 = w5b.canonicalize_sql(raw_d1)
        pg_sql = str(raw.get("pg_sql") or "").strip()
        domain = str(raw.get("domain") or "").strip().lower()
        direction = str(raw.get("direction") or "read").strip().lower()
        if not (canon_d1 and pg_sql and domain):
            continue
        for variant in (raw_d1, canon_d1):
            if not variant or (domain, variant) in seen_keys:
                continue
            seen_keys.add((domain, variant))
            entries.append(
                prod_pg_adapter.PgSqlRegistryEntry(
                    d1_sql=variant,
                    pg_sql=pg_sql,
                    domain=domain,
                    direction=direction,
                    locks=tuple(raw.get("locks") or ()),
                    param_map=tuple(raw["param_map"]) if raw.get("param_map") is not None else None,
                    returns_id=bool(raw.get("returns_id", False)),
                )
            )
    templates: list[prod_pg_adapter.PgDynamicSqlTemplate] = []
    for raw_t in payload.get("templates") or []:
        if not isinstance(raw_t, Mapping):
            continue
        d1_pat = str(raw_t.get("d1_pattern") or "").strip()
        pg_pat = str(raw_t.get("pg_pattern") or "").strip()
        dom = str(raw_t.get("domain") or "").strip().lower()
        direction = str(raw_t.get("direction") or "read").strip().lower()
        if d1_pat and pg_pat and dom:
            templates.append(
                prod_pg_adapter.PgDynamicSqlTemplate(
                    d1_pattern=d1_pat,
                    pg_pattern=pg_pat,
                    domain=dom,
                    direction=direction,
                    locks=tuple(raw_t.get("locks") or ()),
                    returns_id=bool(raw_t.get("returns_id", False)),
                )
            )
    return prod_pg_adapter.PgSqlRegistry(entries, dynamic_templates=templates)


def _load_production_registry(path: Path | None) -> prod_pg_adapter.PgSqlRegistry | None:
    if path is None or not path.is_file():
        return None
    # The W2 generator (PR #963) ships its own shape and loader; use it when the adapter has it.
    generated = getattr(prod_pg_adapter, "GeneratedPgSqlRegistry", None)
    payload = json.loads(path.read_text(encoding="utf-8"))
    if isinstance(payload, dict) and "static" in payload:
        if generated is not None:
            return generated(path)
        return _registry_from_v1_static_payload(payload)
    return prod_pg_adapter.PgSqlRegistry.from_json_payload(payload)


def build_w5_pg_sql_registry(
    *,
    generated_registry_path: Path | None = DEFAULT_GENERATED_REGISTRY_PATH,
    pg_sql_mutator: Callable[[str, str], str] | None = None,
    allow_handwritten_fallback: bool = True,
) -> W5LayeredRegistry:
    """Production registry with optional hand-written fallback strictly behind it (never in front)."""
    handwritten = [
        prod_pg_adapter.PgSqlRegistryEntry(
            d1_sql=d1_sql, pg_sql=pg_sql, domain=domain, direction=direction, returns_id=returns_id
        )
        for domain, direction, d1_sql, pg_sql, returns_id in _W5_SQL_PAIRS
    ]
    return W5LayeredRegistry(
        _load_production_registry(generated_registry_path),
        handwritten,
        pg_sql_mutator,
        allow_handwritten_fallback=allow_handwritten_fallback,
        source_path=generated_registry_path,
    )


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
    chunk_size: int = DEFAULT_COPY_CHUNK_SIZE,
) -> dict[str, int]:
    """Copy all rows from a SQLite domain snapshot into bootstrapped PG16 schema in bounded chunks."""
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
        # The official import creates triggers after the rows; firing them here would change or refuse old rows.
        for table in tables:
            cur.execute(f"ALTER TABLE {_q(domain)}.{_q(table)} DISABLE TRIGGER USER")
        for table in tables:
            info = scon.execute(f"PRAGMA table_info({_q(table)})").fetchall()
            cols = [str(r[1]) for r in info]
            if not cols:
                continue
            col_list = ", ".join(_q(c) for c in cols)
            placeholders = ", ".join(["%s"] * len(cols))
            insert_sql = f"INSERT INTO {_q(domain)}.{_q(table)} ({col_list}) VALUES ({placeholders})"

            # F12: stream in bounded chunks instead of fetchall() into RAM
            scur = scon.execute(f"SELECT {col_list} FROM {_q(table)}")
            total_copied = 0
            while True:
                batch = scur.fetchmany(chunk_size)
                if not batch:
                    break
                cur.executemany(insert_sql, batch)
                total_copied += len(batch)
            loaded_counts[table] = total_copied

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
        for table in tables:
            cur.execute(f"ALTER TABLE {_q(domain)}.{_q(table)} ENABLE TRIGGER USER")
    pg_conn.commit()
    return loaded_counts


_PRECISION_MANIFEST_MISSING = ("*", "baseline_precision.json")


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
        self.baseline_imprecise_tables: dict[tuple[str, str], str] = {}
        self.export_window_utc: dict[str, str] | None = None

    def _load_baseline_precision_metadata(self) -> None:
        manifest = self.snapshot_dir / "baseline_precision.json"
        if not manifest.is_file():
            # Without it nobody knows which tables were rolled back imprecisely; the verdict must say so.
            self.baseline_imprecise_tables[_PRECISION_MANIFEST_MISSING] = "baseline_precision.json_missing"
            return
        payload = json.loads(manifest.read_text(encoding="utf-8"))
        for item in payload.get("imprecise_tables") or []:
            if isinstance(item, Mapping):
                dom = str(item.get("domain") or "").strip().lower()
                tbl = str(item.get("table") or "").strip()
                reason = str(item.get("reason") or "baseline_imprecise").strip()
                if dom and tbl:
                    self.baseline_imprecise_tables[(dom, tbl)] = reason
        if isinstance(payload.get("export_window_utc"), Mapping):
            self.export_window_utc = dict(payload["export_window_utc"])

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
        self._load_baseline_precision_metadata()
        self._tmpdir = tempfile.TemporaryDirectory(
            prefix="w5_sqlite_d1_", dir=str(self.snapshot_dir.resolve().parent)
        )
        tmp_root = Path(self._tmpdir.name)
        # SA #7: enforce strict 0o700 on working snapshot directory
        os.chmod(tmp_root, 0o700)

        with psycopg.connect(self.pg_dsn) as pg_conn:
            # Fail-closed live DB ownership & sv_test_* guard BEFORE any DDL
            pnp.assert_safe_parity_test_database(pg_conn)

            for domain in self.domains:
                src = self._find_snapshot_file(domain)
                dst = tmp_root / f"{domain}.sqlite"
                shutil.copy2(src, dst)
                os.chmod(dst, 0o600)
                self.sqlite_paths[domain] = dst

                scon = sqlite3.connect(str(dst), check_same_thread=False)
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

            # CR r4 #5/#16 + SA #5: Pin PG16 column DEFAULT timestamps to replay clock
            _install_pg_replay_clock_defaults(pg_conn, self.domains)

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


_PG_CLOCK_CALL_RE = re.compile(
    r"\b(?:statement_timestamp|transaction_timestamp|clock_timestamp|now)\s*\(\s*\)|\bCURRENT_TIMESTAMP\b", re.IGNORECASE
)


def _install_pg_replay_clock_defaults(
    pg_conn: Any,
    domains: Sequence[str],
    initial_utc_str: str = "2026-01-01 00:00:00",
) -> int:
    """CR r4 #5/#16 + SA #5: Replace dynamic wall-clock column DEFAULTs in the local `sv_test_*`
    PG16 schemas with `public._w5_replay_now()` reading `public._w5_replay_clock`.

    Only the clock call itself is replaced. The column's own time zone, format, offset and type stay, so a
    PG default that differs from D1 (8 hours off, milliseconds, `+00`) still shows up as a difference.
    Refuses any database that is not `sv_test_*`. Registers `public._w5_replay_clock` in
    `public._sv_parity_test_db_marker` so subsequent reloads preserve strict marker ownership.
    """
    live_db = str(pg_conn.execute("SELECT current_database()").fetchone()[0])
    if not pnp.PARITY_TEST_DB_NAME_RE.fullmatch(live_db):
        raise pnp.UnsafeParityDatabaseError(f"REFUSED: replay clock defaults only install in sv_test_* (got {live_db!r})")
    altered = 0
    with pg_conn.cursor() as cur:
        cur.execute(
            "CREATE TABLE IF NOT EXISTS public._w5_replay_clock ("
            "  id INTEGER PRIMARY KEY CHECK (id = 1), "
            "  pinned_utc TIMESTAMP NOT NULL"
            ")"
        )
        cur.execute(
            f"INSERT INTO {pnp.PARITY_TEST_MARKER_SCHEMA}.{pnp.PARITY_TEST_MARKER_TABLE} "
            "(schema_name, table_name, created_by) VALUES ('public', '_w5_replay_clock', %s) "
            "ON CONFLICT DO NOTHING",
            (pnp.PARITY_TEST_MARKER_CREATOR,),
        )
        cur.execute(
            "INSERT INTO public._w5_replay_clock (id, pinned_utc) VALUES (1, %s::timestamp) "
            "ON CONFLICT (id) DO UPDATE SET pinned_utc = EXCLUDED.pinned_utc",
            (initial_utc_str,),
        )
        cur.execute(
            "CREATE OR REPLACE FUNCTION public._w5_replay_now() RETURNS timestamptz LANGUAGE sql STABLE AS $$ "
            "  SELECT pinned_utc AT TIME ZONE 'UTC' FROM public._w5_replay_clock WHERE id = 1 "
            "$$"
        )
        cur.execute(
            "SELECT table_schema, table_name, column_name, column_default "
            "FROM information_schema.columns WHERE table_schema = ANY(%s) AND column_default IS NOT NULL",
            (list(domains),),
        )
        for schema_name, table_name, col_name, col_default in cur.fetchall():
            pinned = _PG_CLOCK_CALL_RE.sub("public._w5_replay_now()", str(col_default))
            if pinned == str(col_default):
                continue
            cur.execute(
                f"ALTER TABLE {_q(schema_name)}.{_q(table_name)} ALTER COLUMN {_q(col_name)} SET DEFAULT {pinned}"
            )
            altered += 1
    pg_conn.commit()
    return altered


def _set_pg_replay_clock(pg_dsn: str | None, now_utc_str: str) -> None:
    """Update `public._w5_replay_clock` so every PG16 connection (Node PgD1Adapter, PR #980 proxy,
    Python psycopg) evaluates column DEFAULT timestamps identically to SQLite's pinned clock.
    """
    if not pg_dsn or not now_utc_str:
        return
    import psycopg  # type: ignore[import-not-found]

    pnp.assert_safe_local_test_dsn(pg_dsn)
    try:
        with psycopg.connect(pg_dsn) as conn:
            conn.execute(
                "UPDATE public._w5_replay_clock SET pinned_utc = %s::timestamp WHERE id = 1", (now_utc_str,)
            )
    except psycopg.errors.UndefinedTable:
        pass  # a unit-test database that never installed the replay clock


@contextlib.contextmanager
def _pinned_python_clock(now_utc_str: str) -> Iterator[None]:
    """CR r4 #5/#16 + SA #5: Pin `datetime.now()` / `datetime.utcnow()` across loaded controller
    service modules so Python-generated UTC timestamps match identically between D1 and PG16 runs.
    """
    if not now_utc_str:
        yield
        return
    base_utc = dt.datetime.strptime(now_utc_str[:19], "%Y-%m-%d %H:%M:%S").replace(tzinfo=dt.timezone.utc)

    class _PinnedDateTime(dt.datetime):
        @classmethod
        def now(cls, tz: Any = None) -> dt.datetime:
            return base_utc.astimezone(tz) if tz is not None else base_utc.replace(tzinfo=None)

        @classmethod
        def utcnow(cls) -> dt.datetime:
            return base_utc.replace(tzinfo=None)

    target_modules = (
        "services.broker_execution_repository",
        "services.verify_service",
        "services.research_trial_ledger",
        "services.recommendation_service",
        "services.premarket_pipeline",
        "services.premarket_publication",
        "services.premarket_postclose",
        "services.pipeline_canonical_window",
        "services.hmm_decision_lineage",
        "services.market_regime_state",
        "graphs.daily_pipeline_v2",
    )
    saved: list[tuple[Any, Any]] = []
    for mod_name in target_modules:
        mod = sys.modules.get(mod_name)
        if mod is not None and hasattr(mod, "datetime") and getattr(mod, "datetime") is dt.datetime:
            saved.append((mod, getattr(mod, "datetime")))
            setattr(mod, "datetime", _PinnedDateTime)
    try:
        yield
    finally:
        for mod, orig in saved:
            setattr(mod, "datetime", orig)


# ---------------------------------------------------------------------------
# Local SQLite D1 Transport (D1 Engine) + Mutatable PG Transport (PG Engine)
# ---------------------------------------------------------------------------

class LocalSqliteD1Transport:
    """D1-compatible execution facade over local isolated SQLite domain snapshots."""

    def __init__(self, sqlite_conns: Mapping[str, sqlite3.Connection], *, now_utc_str: str = "") -> None:
        self._conns = sqlite_conns
        self.now_utc_str = now_utc_str

    def _conn(self, domain: str) -> sqlite3.Connection:
        norm = str(domain or "").strip().lower()
        if norm not in self._conns:
            raise RuntimeError(f"sqlite_domain_not_loaded:{norm}")
        return self._conns[norm]

    def _pin_clock(self, conn: sqlite3.Connection, sql: str) -> str:
        if not self.now_utc_str:
            return sql
        rewritten = w5b.rewrite_sqlite_clock_sql(sql, self.now_utc_str)
        return w5b.inject_sqlite_clock_defaults(conn, rewritten, self.now_utc_str)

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
        cur = conn.execute(self._pin_clock(conn, sql), list(params or ()))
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
        cur = conn.execute(self._pin_clock(conn, sql), list(params or ()))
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
                cur = conn.execute(self._pin_clock(conn, sql), list(params or ()))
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
        on_sql_executed: Callable[[str, str, int, int], None] | None = None,
        clock_source: Any = None,
    ) -> None:
        super().__init__(connect_fn=lambda: None, domain=domain)
        self._pool = pool
        self._mutator = pg_sql_mutator
        self._on_sql_executed = on_sql_executed
        self._clock_source = clock_source

    @contextlib.contextmanager
    def _acquire_conn(self) -> Iterator[Any]:
        with self._pool.connection(domain=self._domain) as conn:
            yield conn

    def _maybe_mutate(self, sql: str) -> str:
        out = self._mutator(self._domain, sql) if self._mutator else sql
        clock = getattr(self._clock_source, "fixed_now_utc", "") if self._clock_source is not None else ""
        return w5b.rewrite_pg_clock_sql(out, clock) if clock else out

    def query(
        self,
        sql: str,
        params: Sequence[Any] = (),
        *,
        timeout: float = 60.0,
        statement_id: str = "",
    ) -> list[dict[str, Any]]:
        rows = super().query(self._maybe_mutate(sql), params, timeout=timeout, statement_id=statement_id)
        if self._on_sql_executed is not None:
            self._on_sql_executed(self._domain, sql, 0, len(rows))
        return rows

    def execute(
        self,
        sql: str,
        params: Sequence[Any] = (),
        *,
        timeout: float = 60.0,
        statement_id: str = "",
    ) -> dict[str, Any]:
        res = super().execute(self._maybe_mutate(sql), params, timeout=timeout, statement_id=statement_id)
        if self._on_sql_executed is not None:
            ch = int((res.get("meta") or {}).get("changes", 0))
            self._on_sql_executed(self._domain, sql, ch, len(res.get("results") or []))
        return res

    def batch_execute(
        self,
        statements: Sequence[tuple[str, Sequence[Any]]],
        *,
        timeout: float = 30.0,
        statement_id: str = "batch",
    ) -> dict[str, Any]:
        mutated = [(self._maybe_mutate(s), p) for s, p in statements]
        res = super().atomic_batch_execute(mutated, timeout=timeout, statement_id=statement_id)
        if self._on_sql_executed is not None:
            for orig_s, _p in statements:
                self._on_sql_executed(self._domain, orig_s, 1, 0)
        return res

    def atomic_batch_execute(
        self,
        statements: Sequence[tuple[str, Sequence[Any]]],
        *,
        timeout: float = 30.0,
        statement_id: str = "atomic_batch",
    ) -> dict[str, Any]:
        mutated = [(self._maybe_mutate(s), p) for s, p in statements]
        res = super().atomic_batch_execute(mutated, timeout=timeout, statement_id=statement_id)
        if self._on_sql_executed is not None:
            for orig_s, _p in statements:
                self._on_sql_executed(self._domain, orig_s, 1, 0)
        return res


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
        self.pre_market_tx_count = 0
        self.pre_market_tx_setup_round_trips = 0  # `SET LOCAL ...` the controller adapter sends inside every transaction
        self.executed_sql: list[w5b.ExecutedSqlRecord] = []
        self._trace_phase: str = "unscoped"
        self._trace_function: str = "unscoped"
        self._bridge_clock_utc: str | None = None

    def set_trace_context(self, phase: str, function_name: str) -> None:
        self._trace_phase = phase
        self._trace_function = function_name

    def _count_pre_market_tx(self, setup_round_trips: int = 0) -> None:
        if self._trace_phase == "pre_market":
            self.pre_market_tx_count += 1
            self.pre_market_tx_setup_round_trips += setup_round_trips

    def _record_sql(
        self,
        domain: str,
        sql: str,
        *,
        source: str,
        changes: int = 0,
        rows_returned: int = 0,
        rows: Sequence[Mapping[str, Any]] | None = None,
        pg_sql: str = "",
        sample_params: Sequence[Any] = (),
        elapsed_ms: float = 0.0,
    ) -> None:
        canon = w5b.canonicalize_sql(sql)
        direction = "write" if w5b.is_write_sql(canon) else "read"
        tables = w5b.extract_written_tables(canon) if direction == "write" else ()
        digest, order_digest = w5b.result_digests(rows) if direction == "read" and rows is not None else ("", "")
        is_pm = self._trace_phase == "pre_market"
        self.executed_sql.append(
            w5b.ExecutedSqlRecord(
                phase=self._trace_phase,
                function=self._trace_function,
                domain=domain,
                direction=direction,
                sha8=w5b.sql_sha8(canon),
                canonical_sql=canon,
                registry_source=source,
                tables_written=tables,
                changes=changes,
                rows_returned=rows_returned if rows is None else len(rows),
                rows_digest=digest,
                rows_order_digest=order_digest,
                pg_sql=pg_sql if is_pm else "",
                sample_params=tuple(_sanitize_premarket_profile_param(v) for v in sample_params)
                if (is_pm and direction == "read")
                else (),
                elapsed_ms=round(float(elapsed_ms or 0.0), 3) if is_pm else 0.0,
            )
        )
        for tbl in tables:
            self.written_tables.add((domain, tbl))

    def execute_bridge_sql(
        self,
        domain: str,
        sql: str,
        params: Sequence[Any],
        *,
        now_utc_str: str | None = None,
    ) -> tuple[list[dict[str, Any]], int, int | None, str]:
        """Execute one SQL statement from the Node loopback bridge on either SQLite (D1) or PG16."""
        self.statement_count += 1
        norm_domain = str(domain or "core").strip().lower()
        if self.engine == "d1":
            if self._sqlite is None:
                raise RuntimeError("w5_d1_runtime_missing_sqlite_transport")
            conn = self._sqlite._conn(norm_domain)
            effective_clock = now_utc_str or self._sqlite.now_utc_str
            exec_sql = w5b.rewrite_sqlite_clock_sql(sql, effective_clock) if effective_clock else sql
            if effective_clock:
                exec_sql = w5b.inject_sqlite_clock_defaults(conn, exec_sql, effective_clock)
            cur = conn.execute(exec_sql, list(params or ()))
            if cur.description is not None:
                cols = [d[0] for d in cur.description]
                rows = [dict(zip(cols, r)) for r in cur.fetchall()]
                if not w5b.is_write_sql(sql):
                    return rows, 0, None, "sqlite_d1"
                conn.commit()  # INSERT/UPDATE ... RETURNING: D1 commits it and reports the changed rows
                return rows, len(rows), int(cur.lastrowid) if cur.lastrowid is not None else None, "sqlite_d1"
            conn.commit()
            changes = max(0, int(cur.rowcount or 0))
            last_row_id = int(cur.lastrowid) if cur.lastrowid is not None else None
            return [], changes, last_row_id, "sqlite_d1"

        # PG mode (PR #980 D1-REST proxy for Node jobs): execute through production pg_d1_adapter
        if self._pool is None or self._pg_registry is None:
            raise RuntimeError("w5_pg_runtime_not_active")
        if now_utc_str and hasattr(self._pg_registry, "fixed_now_utc"):
            self._pg_registry.fixed_now_utc = now_utc_str
        pg_exec_fn = getattr(self, "_raw_pg_execute", prod_pg_adapter.pg_execute)
        pg_query_fn = getattr(self, "_raw_pg_query", prod_pg_adapter.pg_query)
        is_write = w5b.is_write_sql(sql)
        if is_write:
            res = pg_exec_fn(
                norm_domain,
                sql,
                list(params or ()),
                pool=self._pool,
                registry=self._pg_registry,
            )
            meta = res.get("meta") or {}
            rows = list(res.get("results") or [])
            changes = int(meta.get("changes", 0))
            last_id = int(meta["last_row_id"]) if "last_row_id" in meta and meta["last_row_id"] is not None else None
            src = getattr(self._pg_registry, "last_hit_source", "production")
            return rows, changes, last_id, src
        rows = pg_query_fn(
            norm_domain,
            sql,
            list(params or ()),
            pool=self._pool,
            registry=self._pg_registry,
        )
        src = getattr(self._pg_registry, "last_hit_source", "production")
        return rows, 0, None, src

    def execute_bridge_batch(
        self,
        statements: Sequence[tuple[str, str, Sequence[Any]]],
        *,
        now_utc_str: str | None = None,
    ) -> list[tuple[list[dict[str, Any]], int, int | None, str]]:
        """Execute an atomic batch from the Node loopback bridge (single transaction on D1 or PG)."""
        if not statements:
            return []
        self.statement_count += len(statements)
        if self.engine == "d1":
            if self._sqlite is None:
                raise RuntimeError("w5_d1_runtime_missing_sqlite_transport")
            effective_clock = now_utc_str or self._sqlite.now_utc_str
            # Group under savepoint on touched connections; typically all statements in a batch share one domain
            conns_touched: list[sqlite3.Connection] = []
            out: list[tuple[list[dict[str, Any]], int, int | None, str]] = []
            try:
                for dom, sql, params in statements:
                    conn = self._sqlite._conn(dom)
                    if conn not in conns_touched:
                        conns_touched.append(conn)
                    exec_sql = w5b.rewrite_sqlite_clock_sql(sql, effective_clock) if effective_clock else sql
                    if effective_clock:
                        exec_sql = w5b.inject_sqlite_clock_defaults(conn, exec_sql, effective_clock)
                    cur = conn.execute(exec_sql, list(params or ()))
                    if cur.description is not None:
                        cols = [d[0] for d in cur.description]
                        rows = [dict(zip(cols, r)) for r in cur.fetchall()]
                        out.append((rows, len(rows) if w5b.is_write_sql(sql) else 0, None, "sqlite_d1"))
                    else:
                        changes = max(0, int(cur.rowcount or 0))
                        last_id = int(cur.lastrowid) if cur.lastrowid is not None else None
                        out.append(([], changes, last_id, "sqlite_d1"))
                for conn in conns_touched:
                    conn.commit()
                return out
            except Exception:
                for conn in conns_touched:
                    conn.rollback()
                raise

        if self._pool is None or self._pg_registry is None:
            raise RuntimeError("w5_pg_runtime_not_active")
        if now_utc_str and hasattr(self._pg_registry, "fixed_now_utc"):
            self._pg_registry.fixed_now_utc = now_utc_str
        # One PG transaction, one result per statement (same contract as PgD1Adapter.batch and PR #980).
        self._count_pre_market_tx()
        domains_in_batch = {str(dom or "core").strip().lower() for dom, _s, _p in statements}
        if len(domains_in_batch) != 1:
            raise RuntimeError("w5_batch_spans_domains")  # D1 cannot do this either
        dom = next(iter(domains_in_batch))
        resolved = []
        for _d, sql, params in statements:
            bound = prod_pg_adapter._validate_bind_params(params, dom, w5b.sql_sha8(sql))
            hit = self._pg_registry.resolve(dom, sql, bound)
            resolved.append((hit, getattr(self._pg_registry, "last_hit_source", "production")))
        pg_out: list[tuple[list[dict[str, Any]], int, int | None, str]] = []
        with self._pool.connection(domain=dom, sha8=resolved[0][0].sha8) as conn:
            current = resolved[0][0].sha8
            try:
                with prod_pg_adapter._open_fidelity_raw_cursor(conn) as cur:
                    for hit, src in resolved:
                        current = hit.sha8
                        cur.execute(hit.pg_sql, hit.params or None)
                        changes = max(0, int(cur.rowcount or 0)) if hit.direction == "write" else 0
                        rows = prod_pg_adapter._fetch_normalized_rows(cur, dom, hit.sha8)
                        meta = prod_pg_adapter._build_execute_meta(
                            changes=changes, rows=rows, pg_sql=hit.pg_sql, returns_id=hit.returns_id, domain=dom, sha8=hit.sha8
                        )
                        last_id = int(dict.__getitem__(meta, "last_row_id")) if "last_row_id" in meta else None
                        pg_out.append((rows, changes, last_id, src))
                conn.commit()
            except Exception as exc:
                conn.rollback()
                if isinstance(exc, prod_routing.PgExecutionError):
                    raise
                raise prod_routing.PgExecutionError(
                    prod_pg_adapter._classify_pg_error_code(exc), dom, current
                ) from None
        return pg_out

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
    def _domain_env_scope(self) -> Iterator[None]:
        domain_vars = {
            f"CF_D1_{dom.upper()}_DB_ID": f"w5-{dom}" for dom in ALL_DOMAINS
        }
        domain_vars["MULTI_D1_ACTIVE_DOMAINS"] = ",".join(ALL_DOMAINS)
        domain_vars["MULTI_D1_STRICT"] = "true"
        domain_vars["CF_ACCOUNT_ID"] = "w5-sealed-local-account"
        domain_vars["CF_API_TOKEN"] = "w5-sealed-no-network"
        domain_vars["CF_D1_DATABASE_ID"] = "w5-core"
        saved = {k: os.environ.get(k) for k in domain_vars}
        os.environ.update(domain_vars)
        try:
            yield
        finally:
            for k, orig in saved.items():
                if orig is None:
                    os.environ.pop(k, None)
                else:
                    os.environ[k] = orig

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
            orig_raw_batch_exec = prod_d1_client._raw_batch_execute
            orig_atomic = prod_d1_client.atomic_batch_execute
            orig_raw_batch = prod_d1_client.read_raw_batch
            orig_post = prod_d1_client._post

            sqlite_tr = self._sqlite

            def _d1_post(body: dict[str, Any], timeout: float = 60.0, *, database_id: str | None = None) -> dict[str, Any]:
                dom = prod_pg_adapter.resolve_domain_for_database_id(database_id) or "core"
                if isinstance(body.get("batch"), list):
                    res_list: list[dict[str, Any]] = []
                    for item in body["batch"]:
                        sql = str(item.get("sql") or "")
                        params = list(item.get("params") or [])
                        self.statement_count += 1
                        if w5b.is_write_sql(sql):
                            out = sqlite_tr.execute(dom, sql, params, timeout=timeout)
                            self._record_sql(dom, sql, source="sqlite_d1", changes=int((out.get("meta") or {}).get("changes", 0)))
                            res_list.append({"results": out.get("results") or [], "meta": out.get("meta") or {}})
                        else:
                            rows = sqlite_tr.query(dom, sql, params, timeout=timeout)
                            self._record_sql(dom, sql, source="sqlite_d1", rows=rows)
                            res_list.append({"results": rows, "meta": {"rows_read": len(rows)}})
                    return {"success": True, "result": res_list}
                sql = str(body.get("sql") or "")
                params = list(body.get("params") or [])
                self.statement_count += 1
                if w5b.is_write_sql(sql):
                    out = sqlite_tr.execute(dom, sql, params, timeout=timeout)
                    self._record_sql(dom, sql, source="sqlite_d1", changes=int((out.get("meta") or {}).get("changes", 0)))
                    return {"success": True, "result": [{"results": out.get("results") or [], "meta": out.get("meta") or {}}]}
                rows = sqlite_tr.query(dom, sql, params, timeout=timeout)
                self._record_sql(dom, sql, source="sqlite_d1", rows=rows)
                return {"success": True, "result": [{"results": rows, "meta": {"rows_read": len(rows)}}]}

            def _d1_query(sql: str, params: list[Any] | None = None, timeout: float = 60.0, *, database_id: str | None = None, domain: str | None = None) -> list[dict]:
                dom = domain or prod_pg_adapter.resolve_domain_for_database_id(database_id) or "core"
                self.statement_count += 1
                rows = sqlite_tr.query(dom, sql, params, timeout=timeout)
                self._record_sql(dom, sql, source="sqlite_d1", rows=rows)
                return rows

            def _d1_execute(sql: str, params: list[Any] | None = None, timeout: float = 60.0, *, database_id: str | None = None, domain: str | None = None) -> dict:
                dom = domain or prod_pg_adapter.resolve_domain_for_database_id(database_id) or "core"
                self.statement_count += 1
                res = sqlite_tr.execute(dom, sql, params, timeout=timeout)
                ch = int((res.get("meta") or {}).get("changes", 0))
                self._record_sql(dom, sql, source="sqlite_d1", changes=ch)
                return res

            def _d1_batch(statements: list[tuple[str, list[Any]]], timeout: float = 30.0, chunk_size: int = 250, *, database_id: str | None = None, domain: str | None = None) -> dict:
                del chunk_size
                dom = domain or prod_pg_adapter.resolve_domain_for_database_id(database_id) or "core"
                self.statement_count += len(statements)
                res = sqlite_tr.batch_execute(dom, statements, timeout=timeout, atomic=False)
                for stmt_sql, _p in statements:
                    self._record_sql(dom, stmt_sql, source="sqlite_d1")
                return res

            def _d1_atomic(statements: list[tuple[str, list[Any]]], timeout: float = 30.0, *, database_id: str | None = None, domain: str | None = None) -> dict:
                dom = domain or prod_pg_adapter.resolve_domain_for_database_id(database_id) or "core"
                self.statement_count += len(statements)
                res = sqlite_tr.batch_execute(dom, statements, timeout=timeout, atomic=True)
                for stmt_sql, _p in statements:
                    self._record_sql(dom, stmt_sql, source="sqlite_d1")
                return res

            def _d1_raw_batch(requests: list[dict], *, database_id: str, timeout: float = 60.0, max_attempts: int | None = None, domain: str | None = None) -> list[list[dict]]:
                del max_attempts
                dom = domain or prod_pg_adapter.resolve_domain_for_database_id(database_id) or "core"
                self.statement_count += len(requests)
                res = sqlite_tr.read_raw_batch(dom, requests, timeout=timeout)
                for req in requests:
                    self._record_sql(dom, str(req.get("sql") or ""), source="sqlite_d1")
                return res

            prod_d1_client.query = _d1_query  # type: ignore[assignment]
            prod_d1_client.execute = _d1_execute  # type: ignore[assignment]
            prod_d1_client.batch_execute = _d1_batch  # type: ignore[assignment]
            prod_d1_client._raw_batch_execute = _d1_batch  # type: ignore[assignment]
            prod_d1_client.atomic_batch_execute = _d1_atomic  # type: ignore[assignment]
            prod_d1_client.read_raw_batch = _d1_raw_batch  # type: ignore[assignment]
            prod_d1_client._post = _d1_post  # type: ignore[assignment]
            try:
                with self._domain_env_scope(), prod_routing.flow_routing_scope(ctx):
                    yield self
            finally:
                prod_d1_client.query = orig_query  # type: ignore[assignment]
                prod_d1_client.execute = orig_execute  # type: ignore[assignment]
                prod_d1_client.batch_execute = orig_batch  # type: ignore[assignment]
                prod_d1_client._raw_batch_execute = orig_raw_batch_exec  # type: ignore[assignment]
                prod_d1_client.atomic_batch_execute = orig_atomic  # type: ignore[assignment]
                prod_d1_client.read_raw_batch = orig_raw_batch  # type: ignore[assignment]
                prod_d1_client._post = orig_post  # type: ignore[assignment]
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
        def _on_native_pg_sql(dom: str, pg_sql: str, changes: int, rows_ret: int) -> None:
            self.statement_count += 1
            self._count_pre_market_tx()
            self._record_sql(dom, pg_sql, source="production_native_routing", changes=changes, rows_returned=rows_ret)

        transports = {
            dom: _W5MutatablePgTransport(
                dom,
                pool=pool,
                pg_sql_mutator=self._pg_sql_mutator,
                on_sql_executed=_on_native_pg_sql,
                clock_source=registry,
            )
            for dom in ALL_DOMAINS
        }
        ctx = prod_routing.FlowRoutingContext(
            decisions, flow_id="w5:pg", pg_transports=transports
        )
        self.routing_ctx = ctx

        prev_registry = prod_pg_adapter._ACTIVE_REGISTRY
        prod_pg_adapter.set_process_pg_pool(pool)
        prod_pg_adapter.register_pg_sql_registry(registry)

        # Observe production pg_d1_adapter + d1_client telemetry in PG mode without changing execution path
        orig_query = prod_d1_client.query
        orig_execute = prod_d1_client.execute
        orig_batch = prod_d1_client.batch_execute
        orig_atomic = prod_d1_client.atomic_batch_execute
        orig_pg_query = prod_pg_adapter.pg_query
        orig_pg_execute = prod_pg_adapter.pg_execute
        orig_pg_batch = prod_pg_adapter.pg_batch_execute
        orig_pg_raw_batch = prod_pg_adapter.pg_read_raw_batch
        self._raw_pg_query = orig_pg_query
        self._raw_pg_execute = orig_pg_execute
        self._raw_pg_batch = orig_pg_batch

        def _pg_adapter_query(domain: str, d1_sql: str, params: Any = None, **kwargs: Any) -> list[dict]:
            self.statement_count += 1
            t0 = time.perf_counter()
            rows = orig_pg_query(domain, d1_sql, params, **kwargs)
            self._count_pre_market_tx(1)
            elapsed_ms = (time.perf_counter() - t0) * 1000.0
            pg_sql = ""
            resolved_params: Sequence[Any] = params or ()
            if self._trace_phase == "pre_market":
                try:
                    resolved = registry.resolve(domain, d1_sql, list(params or ()))
                    if resolved is not None:
                        pg_sql = str(getattr(resolved, "pg_sql", "") or "")
                        resolved_params = list(getattr(resolved, "params", params or ()))
                except Exception:
                    pg_sql = ""
            self._record_sql(
                domain,
                d1_sql,
                source=getattr(registry, "last_hit_source", "production"),
                rows=rows,
                pg_sql=pg_sql,
                sample_params=resolved_params,
                elapsed_ms=elapsed_ms,
            )
            return rows

        def _pg_adapter_execute(domain: str, d1_sql: str, params: Any = None, **kwargs: Any) -> dict:
            self.statement_count += 1
            t0 = time.perf_counter()
            res = orig_pg_execute(domain, d1_sql, params, **kwargs)
            self._count_pre_market_tx(1)
            elapsed_ms = (time.perf_counter() - t0) * 1000.0
            ch = int((res.get("meta") or {}).get("changes", 0))
            pg_sql = ""
            if self._trace_phase == "pre_market":
                try:
                    resolved = registry.resolve(domain, d1_sql, list(params or ()))
                    if resolved is not None:
                        pg_sql = str(getattr(resolved, "pg_sql", "") or "")
                except Exception:
                    pg_sql = ""
            self._record_sql(
                domain,
                d1_sql,
                source=getattr(registry, "last_hit_source", "production"),
                changes=ch,
                pg_sql=pg_sql,
                elapsed_ms=elapsed_ms,
            )
            return res

        def _pg_adapter_batch(domain: str, statements: Sequence[tuple[str, Sequence[Any]]], **kwargs: Any) -> dict:
            self.statement_count += len(statements)
            t0 = time.perf_counter()
            res = orig_pg_batch(domain, statements, **kwargs)
            self._count_pre_market_tx(1)
            elapsed_each = ((time.perf_counter() - t0) * 1000.0) / max(1, len(statements))
            src = getattr(registry, "last_hit_source", "production")
            for stmt_sql, stmt_p in statements:
                pg_sql = ""
                if self._trace_phase == "pre_market":
                    try:
                        resolved = registry.resolve(domain, stmt_sql, list(stmt_p or ()))
                        if resolved is not None:
                            pg_sql = str(getattr(resolved, "pg_sql", "") or "")
                    except Exception:
                        pg_sql = ""
                self._record_sql(domain, stmt_sql, source=src, pg_sql=pg_sql, elapsed_ms=elapsed_each)
            return res

        prod_pg_adapter.pg_query = _pg_adapter_query  # type: ignore[assignment]
        prod_pg_adapter.pg_execute = _pg_adapter_execute  # type: ignore[assignment]
        def _pg_adapter_raw_batch(domain: str, requests: Sequence[Mapping[str, Any]], **kwargs: Any) -> list[list[dict[str, Any]]]:
            self.statement_count += len(requests)
            t0 = time.perf_counter()
            res = orig_pg_raw_batch(domain, requests, **kwargs)
            elapsed_each = ((time.perf_counter() - t0) * 1000.0) / max(1, len(requests))
            self._count_pre_market_tx(2)  # SET LOCAL statement_timeout + SET TRANSACTION READ ONLY
            for req in requests:
                hit = registry.resolve(domain, str(req.get("sql") or ""), list(req.get("params") or ()))
                self._record_sql(
                    domain, str(req.get("sql") or ""), source=getattr(registry, "last_hit_source", "production"),
                    pg_sql=str(hit.pg_sql or ""), sample_params=list(hit.params or ()), elapsed_ms=elapsed_each,
                )
            return res

        prod_pg_adapter.pg_batch_execute = _pg_adapter_batch  # type: ignore[assignment]
        prod_pg_adapter.pg_read_raw_batch = _pg_adapter_raw_batch  # type: ignore[assignment]
        try:
            with self._domain_env_scope(), prod_routing.flow_routing_scope(ctx):
                yield self
        finally:
            prod_pg_adapter.pg_query = orig_pg_query  # type: ignore[assignment]
            prod_pg_adapter.pg_execute = orig_pg_execute  # type: ignore[assignment]
            prod_pg_adapter.pg_batch_execute = orig_pg_batch  # type: ignore[assignment]
            prod_pg_adapter.pg_read_raw_batch = orig_pg_raw_batch  # type: ignore[assignment]
            prod_d1_client.query = orig_query  # type: ignore[assignment]
            prod_d1_client.execute = orig_execute  # type: ignore[assignment]
            prod_d1_client.batch_execute = orig_batch  # type: ignore[assignment]
            prod_d1_client.atomic_batch_execute = orig_atomic  # type: ignore[assignment]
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


def _run_controller_production_flows(
    trade_date: str,
    runtime: DualEngineRuntime,
    cassette: w5c.CassetteReplayer,
    *,
    phases: Sequence[str] = PHASES,
    allow_missing_http_fallback: bool = False,
) -> tuple[list[dict[str, Any]], dict[str, int]]:
    """Invoke REAL Controller Python production functions through `d1_client` / `pg_native_routing`.

    Zero hand-written SQL: every query comes from unmodified production modules:
      - `D1BrokerExecutionRepository` (`execution` domain)
      - `verify_service.run_verify_pipeline` (`learning`/`market`/`core` domains)
      - `recommendation_service.re_rank_recommendations` (`core` domain)
      - `research_trial_ledger` (`research` domain)
    """
    steps: list[dict[str, Any]] = []
    phase_stmts: dict[str, int] = {p: 0 for p in PHASES}
    wanted = set(phases)

    _CTRL_PHASE_CLOCK_UTC = {
        "pre_market": f"{trade_date} 00:15:00",
        "intraday": f"{trade_date} 02:00:00",
        "post_market": f"{trade_date} 07:30:00",
        "strategy_learning": f"{trade_date} 08:00:00",
    }

    def _run_ctrl(phase: str, fn_label: str, fn: Callable[[], Any]) -> None:
        phase_utc = _CTRL_PHASE_CLOCK_UTC.get(phase, f"{trade_date} 05:30:00")
        if runtime._sqlite is not None:
            runtime._sqlite.now_utc_str = phase_utc
        if runtime._pg_registry is not None and hasattr(runtime._pg_registry, "fixed_now_utc"):
            runtime._pg_registry.fixed_now_utc = phase_utc
        if runtime.engine == "pg":
            _set_pg_replay_clock(runtime._pg_dsn, phase_utc)
        runtime.set_trace_context(phase, fn_label)
        cassette.active_function = fn_label
        before = runtime.statement_count
        t0 = time.perf_counter()
        try:
            with _pinned_python_clock(phase_utc):
                fn()
            elapsed_ms = round((time.perf_counter() - t0) * 1000.0, 3)
            stmts = runtime.statement_count - before
            phase_stmts[phase] = phase_stmts.get(phase, 0) + stmts
            steps.append(
                {
                    "phase": phase,
                    "runtime": "controller",
                    "function": fn_label,
                    "invoked": True,
                    "status": "ok",
                    "statements": stmts,
                    "elapsed_ms": elapsed_ms,
                }
            )
        except Exception as exc:
            msg = str(exc)
            blocked = isinstance(exc, w5c.OutboundNetworkBlockedError) or "w5_outbound_network_blocked" in msg
            if (blocked and not allow_missing_http_fallback) or isinstance(exc, prod_pg_adapter.PgSqlMissingError) or "pg_sql_missing" in msg:
                raise
            elapsed_ms = round((time.perf_counter() - t0) * 1000.0, 3)
            stmts = runtime.statement_count - before
            phase_stmts[phase] = phase_stmts.get(phase, 0) + stmts
            steps.append(
                {
                    "phase": phase,
                    "runtime": "controller",
                    "function": fn_label,
                    "invoked": True,
                    "status": "partial",
                    "statements": stmts,
                    "elapsed_ms": elapsed_ms,
                    "error_type": type(exc).__name__,
                    **({"error_code": w5c.OUTBOUND_NETWORK_BLOCKED_CODE} if blocked else {}),
                }
            )
        finally:
            cassette.active_function = "unscoped"

    # Phase 1 (pre_market): Real `run_pipeline_v2_from_premarket` (CR r3 #10: core `daily_recommendations` writes)
    if "pre_market" in wanted:
        try:
            from graphs import daily_pipeline_v2 as _prod_pipeline_v2_pm  # noqa: PLC0415
            from services import premarket_pipeline as _prod_premarket_pipeline  # noqa: PLC0415
        except ImportError as exc:
            steps.append(
                {
                    "phase": "pre_market",
                    "runtime": "controller",
                    "function": "ml-controller/graphs/daily_pipeline_v2.py::run_pipeline_v2_from_premarket",
                    "invoked": True,
                    "status": "partial",
                    "statements": 0,
                    "elapsed_ms": 0.0,
                    "error_type": "ImportError",
                    "error_code": f"missing_dependency:{getattr(exc, 'name', '') or 'unknown'}",
                }
            )
        else:
            def _discover_premarket_input_uri() -> str:
                meta_uri = str((cassette.cassette.metadata or {}).get("premarket_input_gcs_uri") or "").strip()
                if meta_uri:
                    return meta_uri
                modal_uri = str(
                    cassette.cassette.modal_inference.get(f"premarket_input_gcs_uri::{trade_date}") or ""
                ).strip()
                if modal_uri:
                    return modal_uri
                for uri in cassette.gcs_store.list_uris("gs://"):
                    if uri.endswith("/morning-input.json"):
                        try:
                            bname, bpath = uri[5:].split("/", 1)
                            body = json.loads(cassette.gcs_store.download_bytes(bname, bpath).decode("utf-8"))
                            ctx_date = str((body.get("context") or {}).get("trade_date") or "")
                            rec_date = str((body.get("receipt") or {}).get("run_date") or "")
                            if ctx_date == trade_date or rec_date == trade_date:
                                return uri
                        except Exception:
                            continue
                return ""

            def _run_v2_premarket() -> Any:
                input_uri = _discover_premarket_input_uri()
                if not input_uri:
                    raise RuntimeError("premarket_input_gcs_uri_missing")
                bucket_name = input_uri[5:].split("/", 1)[0] if input_uri.startswith("gs://") else ""
                orig_bucket_env = os.environ.get("GCS_BUCKET_NAME")
                orig_worker_url = os.environ.get("STOCKVISION_WORKER_URL")
                orig_auth_tok = os.environ.get("STOCKVISION_AUTH_TOKEN")
                orig_validate = _prod_premarket_pipeline.validate_context

                def _pinned_validate_context(receipt: Any, context: Any, *, now: Any = None, read_holiday: Any = None) -> Any:
                    if now is None:
                        cutoff_raw = str((context or {}).get("cutoff") or "").strip()
                        if cutoff_raw:
                            now = dt.datetime.fromisoformat(cutoff_raw.replace("Z", "+00:00")) + dt.timedelta(seconds=1)
                        else:
                            now = dt.datetime.fromisoformat(f"{trade_date}T08:30:00+08:00").astimezone(dt.timezone.utc)
                    return orig_validate(receipt, context, now=now, read_holiday=read_holiday)

                try:
                    if bucket_name:
                        os.environ["GCS_BUCKET_NAME"] = bucket_name
                    if not orig_worker_url:
                        os.environ["STOCKVISION_WORKER_URL"] = "https://w5-frozen-worker.local"
                    if not orig_auth_tok:
                        os.environ["STOCKVISION_AUTH_TOKEN"] = "w5-frozen-token"
                    _prod_premarket_pipeline.validate_context = _pinned_validate_context  # type: ignore[assignment]
                    out = asyncio.run(_prod_pipeline_v2_pm.run_pipeline_v2_from_premarket(input_uri))
                    if isinstance(out, Mapping) and str(out.get("status") or "").lower() in ("error", "failed"):
                        raise RuntimeError(
                            f"daily_pipeline_v2_premarket_failed:{str(out.get('error') or out.get('status'))[:120]}"
                        )
                    return out
                finally:
                    _prod_premarket_pipeline.validate_context = orig_validate  # type: ignore[assignment]
                    if orig_bucket_env is None:
                        os.environ.pop("GCS_BUCKET_NAME", None)
                    else:
                        os.environ["GCS_BUCKET_NAME"] = orig_bucket_env
                    if orig_worker_url is None:
                        os.environ.pop("STOCKVISION_WORKER_URL", None)
                    else:
                        os.environ["STOCKVISION_WORKER_URL"] = orig_worker_url
                    if orig_auth_tok is None:
                        os.environ.pop("STOCKVISION_AUTH_TOKEN", None)
                    else:
                        os.environ["STOCKVISION_AUTH_TOKEN"] = orig_auth_tok

            _run_ctrl(
                "pre_market",
                "ml-controller/graphs/daily_pipeline_v2.py::run_pipeline_v2_from_premarket",
                _run_v2_premarket,
            )

    # Phase 2 (intraday): Real D1BrokerExecutionRepository (PR #895 native PG routing)
    # SPEC §6.2 #2: Exercise complete test order create -> fill, create -> cancel, and create -> reject lifecycles.
    if "intraday" in wanted:
        def _exec_repo() -> None:
            broker_repo = D1BrokerExecutionRepository(
                query_fn=runtime.domain_query_fn("execution"),
                execute_fn=runtime.domain_execute_fn("execution"),
                routing=runtime.routing_ctx,
            )
            date_compact = trade_date.replace("-", "")
            # Order 1: Create -> Ack -> Fill
            packet_fill = {
                "idempotency_key": f"w5:prod:{trade_date}:buy:2330:fill",
                "trade_date": trade_date,
                "approval": {"scope": "w5_production_parity"},
                "intent": {
                    "accountId": 1,
                    "tradeDate": trade_date,
                    "symbol": "2330",
                    "side": "buy",
                    "requestedShares": 1000,
                    "limitPrice": 1056.0,
                    "orderLegs": [
                        {"lotType": "board_lot", "shares": 1000, "finlabQuantity": 1}
                    ],
                },
            }
            res_fill = broker_repo.reserve_intent(packet_fill)
            fill_intent_id = str(res_fill["intent_id"])
            fill_legs = broker_repo.list_legs(fill_intent_id)
            if fill_legs:
                claimed = broker_repo.claim_leg(fill_intent_id, str(fill_legs[0]["leg_key"]))
                if claimed:
                    broker_oid = f"W5PROD-{date_compact}-FILL01"
                    broker_repo.mark_submit_ack(
                        str(claimed["leg_id"]),
                        broker_oid,
                        {
                            "event_id": f"ack-{broker_oid}",
                            "event_time": f"{trade_date}T01:10:00Z",
                            "broker_order_id": broker_oid,
                            "status": "ACKNOWLEDGED",
                        },
                    )
                    broker_repo.record_broker_event(
                        "DEAL_CALLBACK",
                        {
                            "event_id": f"deal-{broker_oid}",
                            "event_time": f"{trade_date}T01:10:05Z",
                            "exchange_sequence": "SEQ-0001",
                            "broker_order_id": broker_oid,
                            "client_tag": str(claimed["client_tag"]),
                            "status": "FILLED",
                            "filled_shares": 1000,
                            "average_fill_price": 1056.0,
                        },
                        source="w5_production_parity",
                    )

            # Order 2: Create -> Ack -> Cancel (SPEC §6.2 #2)
            packet_cancel = {
                "idempotency_key": f"w5:prod:{trade_date}:buy:2454:cancel",
                "trade_date": trade_date,
                "approval": {"scope": "w5_production_parity"},
                "intent": {
                    "accountId": 1,
                    "tradeDate": trade_date,
                    "symbol": "2454",
                    "side": "buy",
                    "requestedShares": 1000,
                    "limitPrice": 1410.0,
                    "orderLegs": [
                        {"lotType": "board_lot", "shares": 1000, "finlabQuantity": 1}
                    ],
                },
            }
            res_cancel = broker_repo.reserve_intent(packet_cancel)
            cancel_intent_id = str(res_cancel["intent_id"])
            cancel_legs = broker_repo.list_legs(cancel_intent_id)
            if cancel_legs:
                claimed_c = broker_repo.claim_leg(cancel_intent_id, str(cancel_legs[0]["leg_key"]))
                if claimed_c:
                    broker_oid_c = f"W5PROD-{date_compact}-CXL02"
                    broker_repo.mark_submit_ack(
                        str(claimed_c["leg_id"]),
                        broker_oid_c,
                        {
                            "event_id": f"ack-{broker_oid_c}",
                            "event_time": f"{trade_date}T01:12:00Z",
                            "broker_order_id": broker_oid_c,
                            "status": "ACKNOWLEDGED",
                        },
                    )
                    broker_repo.record_broker_event(
                        "ORDER_CALLBACK",
                        {
                            "event_id": f"cancel-{broker_oid_c}",
                            "event_time": f"{trade_date}T01:12:05Z",
                            "exchange_sequence": "SEQ-0002",
                            "broker_order_id": broker_oid_c,
                            "client_tag": str(claimed_c["client_tag"]),
                            "status": "CANCELLED",
                            "filled_shares": 0,
                        },
                        source="w5_production_parity",
                    )

            # Order 3: Create -> Reject (exercises mark_submit_rejected)
            packet_rej = {
                "idempotency_key": f"w5:prod:{trade_date}:sell:2317:reject",
                "trade_date": trade_date,
                "approval": {"scope": "w5_production_parity"},
                "intent": {
                    "accountId": 1,
                    "tradeDate": trade_date,
                    "symbol": "2317",
                    "side": "sell",
                    "requestedShares": 1000,
                    "limitPrice": 201.5,
                    "orderLegs": [
                        {"lotType": "board_lot", "shares": 1000, "finlabQuantity": 1}
                    ],
                },
            }
            res_rej = broker_repo.reserve_intent(packet_rej)
            rej_intent_id = str(res_rej["intent_id"])
            rej_legs = broker_repo.list_legs(rej_intent_id)
            if rej_legs:
                claimed_r = broker_repo.claim_leg(rej_intent_id, str(rej_legs[0]["leg_key"]))
                if claimed_r:
                    broker_repo.mark_submit_rejected(
                        str(claimed_r["leg_id"]),
                        "w5_test_order_rejected",
                        {
                            "event_id": f"rej-W5PROD-{date_compact}-REJ03",
                            "event_time": f"{trade_date}T01:14:00Z",
                            "status": "REJECTED",
                        },
                    )

            runtime.mark_written(
                "execution",
                "broker_execution_intents",
                "broker_execution_legs",
                "broker_execution_events",
            )

        _run_ctrl(
            "intraday",
            "ml-controller/services/broker_execution_repository.py::D1BrokerExecutionRepository",
            _exec_repo,
        )

    # Phase 3 (post_market): Real verify_service, recommendation_service, and daily_pipeline_v2
    if "post_market" in wanted:
        _run_ctrl(
            "post_market",
            "ml-controller/services/verify_service.py::run_verify_pipeline",
            lambda: prod_verify_service.run_verify_pipeline(lookback_days=5, limit=50),
        )
        try:
            from services import recommendation_service as _prod_rec_service  # noqa: PLC0415
        except ImportError as exc:
            steps.append(
                {
                    "phase": "post_market",
                    "runtime": "controller",
                    "function": "ml-controller/services/recommendation_service.py::re_rank_recommendations",
                    "invoked": True,
                    "status": "partial",
                    "statements": 0,
                    "elapsed_ms": 0.0,
                    "error_type": "ImportError",
                    "error_code": f"missing_dependency:{getattr(exc, 'name', '') or 'unknown'}",
                }
            )
        else:
            _run_ctrl(
                "post_market",
                "ml-controller/services/recommendation_service.py::re_rank_recommendations",
                lambda: _prod_rec_service.re_rank_recommendations(trade_date),
            )

        try:
            from graphs import daily_pipeline_v2 as _prod_pipeline_v2  # noqa: PLC0415
        except ImportError as exc:
            steps.append(
                {
                    "phase": "post_market",
                    "runtime": "controller",
                    "function": "ml-controller/graphs/daily_pipeline_v2.py::run_pipeline_v2",
                    "invoked": True,
                    "status": "partial",
                    "statements": 0,
                    "elapsed_ms": 0.0,
                    "error_type": "ImportError",
                    "error_code": f"missing_dependency:{getattr(exc, 'name', '') or 'unknown'}",
                }
            )
        else:
            def _run_v2() -> Any:
                out = asyncio.run(
                    _prod_pipeline_v2.run_pipeline_v2(
                        run_date=trade_date,
                        producer_run_id=f"w5-pipeline-v2:{trade_date}",
                    )
                )
                if isinstance(out, Mapping) and str(out.get("status") or "").lower() in ("error", "failed"):
                    raise RuntimeError(f"daily_pipeline_v2_failed:{str(out.get('error') or out.get('status'))[:120]}")
                return out

            _run_ctrl(
                "post_market",
                "ml-controller/graphs/daily_pipeline_v2.py::run_pipeline_v2",
                _run_v2,
            )

    # Phase 4 (strategy_learning): Real research_trial_ledger (PR #895 native PG routing)
    if "strategy_learning" in wanted:
        def _research_ledger() -> None:
            r_query = runtime.domain_query_fn("research")
            r_batch = runtime.domain_batch_fn("research")
            run_key = f"w5-prod-run-{trade_date}"
            src_sha = hashlib.sha256(f"w5-prod-source:{trade_date}".encode("utf-8")).hexdigest()
            source_ref = {"pointer": f"cassette://w5/{trade_date}/production_bundle.json", "sha256": src_sha}
            src_rec = prod_research_ledger.observation(
                "source",
                run_key=run_key,
                logical_id=f"src-{trade_date}",
                source=source_ref,
                content={"trade_date": trade_date},
            )
            trial_rec = prod_research_ledger.observation(
                "trial",
                run_key=run_key,
                logical_id="trial-0",
                source=source_ref,
                content={"state": "complete", "trade_date": trade_date},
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
            prod_research_ledger.search_inventory(run_key, query=r_query)
            runtime.mark_written(
                "research",
                "research_trial_sources_v1",
                "research_trial_runs_v1",
                "research_trial_observations_v1",
            )

        _run_ctrl(
            "strategy_learning",
            "ml-controller/services/research_trial_ledger.py::append",
            _research_ledger,
        )

    runtime.set_trace_context("unscoped", "unscoped")
    return steps, phase_stmts


def _materialize_ts_pg_registry_path(
    runtime: DualEngineRuntime,
    cache_dir: Path,
) -> Path:
    """Provide the exact JSON registry file for real TS `PgD1Adapter` (applying any mutation hook)."""
    reg = runtime._pg_registry
    src_path = getattr(reg, "source_path", None) if reg is not None else None
    if not src_path or not Path(src_path).is_file():
        raise FileNotFoundError("w5_pg_registry_file_missing_for_ts_adapter")
    if runtime._pg_sql_mutator is None:
        return Path(src_path)
    payload = json.loads(Path(src_path).read_text(encoding="utf-8"))
    for entry in payload.get("static") or []:
        if isinstance(entry, dict) and entry.get("pg_sql") and entry.get("domain"):
            entry["pg_sql"] = runtime._pg_sql_mutator(str(entry["domain"]).lower(), str(entry["pg_sql"]))
    cache_dir.mkdir(parents=True, exist_ok=True)
    os.chmod(cache_dir, 0o700)
    out_path = cache_dir / f"w5_ts_pg_registry_{os.getpid()}_{id(runtime)}.json"
    out_path.write_text(json.dumps(payload, indent=2, sort_keys=True), encoding="utf-8")
    os.chmod(out_path, 0o600)
    return out_path


def _production_worker_vars(wrangler_toml: Path = REPO_ROOT / "worker" / "wrangler.toml") -> dict[str, str]:
    """The live Worker `[vars]`: without them the replay takes branches production never takes.

    ENVIRONMENT and every URL keep the runner's frozen local values.
    """
    variables = tomllib.loads(wrangler_toml.read_text(encoding="utf-8"))["vars"]
    return {k: str(v) for k, v in variables.items() if k != "ENVIRONMENT" and "://" not in str(v)}


def run_production_four_phase_e2e_flow(
    trade_date: str,
    runtime: DualEngineRuntime,
    cassette: w5c.CassetteReplayer,
    *,
    bundle_cache_dir: Path,
    account_id: int = 1,
    phase_hooks: Mapping[str, Callable[[str, DualEngineRuntime, w5c.CassetteReplayer], Any]] | None = None,
    allow_missing_http_fallback: bool = False,
    allowed_missing_http_targets: set[str] | None = None,
    node_variables: Mapping[str, str] | None = None,
    node_timeout_seconds: float = DEFAULT_NODE_TIMEOUT_SECONDS,
) -> dict[str, Any]:
    """SPEC §6.2 #5/#6/#7: Run REAL production Worker TS (12 functions) + Controller Python (5 services)
    across all 4 phases (`pre_market`, `intraday`, `post_market`, `strategy_learning`).

    In PG mode, Worker TS executes SQL directly through `worker/src/lib/pgD1Adapter.ts` against local
    PG16 (ZERO custom Python Worker-SQL bridge). Node jobs (`runBottomUpScreener`) execute through the
    PR #980 D1-REST proxy endpoint. Missing HTTP fixtures fail closed by default.
    """
    hooks = phase_hooks or {}
    # SPEC §6.2 #7: Pin Python RNG & SQL clock (including PG16 column DEFAULTs) identically on D1 and PG.
    random.seed(f"w5:{trade_date}")
    day_clock_utc = f"{trade_date} 05:30:00"
    if runtime._sqlite is not None:
        runtime._sqlite.now_utc_str = day_clock_utc
    if runtime._pg_registry is not None and hasattr(runtime._pg_registry, "fixed_now_utc"):
        runtime._pg_registry.fixed_now_utc = day_clock_utc
    if runtime.engine == "pg":
        _set_pg_replay_clock(runtime._pg_dsn, day_clock_utc)

    bundle_path = w5b.ensure_node_flow_bundle(bundle_cache_dir, repo_root=REPO_ROOT)

    def _bridge_sql(dom: str, sql: str, args: Sequence[Any]) -> tuple[list[dict[str, Any]], int, int | None, str]:
        return runtime.execute_bridge_sql(dom, sql, args, now_utc_str=support_srv.now_utc_str)

    def _bridge_batch(stmts: Sequence[tuple[str, str, Sequence[Any]]]) -> list[tuple[list[dict[str, Any]], int, int | None, str]]:
        return runtime.execute_bridge_batch(stmts, now_utc_str=support_srv.now_utc_str)

    def _on_clock_update(new_utc_str: str) -> None:
        if runtime._sqlite is not None:
            runtime._sqlite.now_utc_str = new_utc_str
        if runtime._pg_registry is not None and hasattr(runtime._pg_registry, "fixed_now_utc"):
            runtime._pg_registry.fixed_now_utc = new_utc_str
        if runtime.engine == "pg":
            _set_pg_replay_clock(runtime._pg_dsn, new_utc_str)

    support_srv = w5b.W5LocalSupportServer(
        engine=runtime.engine,
        cassette=cassette,
        sql_executor=_bridge_sql,
        batch_executor=_bridge_batch,
        trade_date=trade_date,
        allow_missing_http_fallback=allow_missing_http_fallback,
        allowed_missing_http_targets=allowed_missing_http_targets,
        on_clock_update=_on_clock_update,
    )
    support_srv.start()
    ts_reg_path: Path | None = None
    node_pg_proxy_info: dict[str, Any] = {
        "active": False,
        "proxy_class": None,
        "port": None,
        "sql_count": 0,
    }
    try:
        worker_vars = {
            **_production_worker_vars(),
            "OFFICIAL_SUPPLEMENTAL_FETCH_MODE": "disabled",
            **(dict(node_variables or {})),
        }
        if runtime.engine == "pg":
            ts_reg_path = _materialize_ts_pg_registry_path(runtime, bundle_cache_dir)
            domain_env = {
                **os.environ,
                "CF_ACCOUNT_ID": "w5-local-account",
                **{f"CF_D1_{dom.upper()}_DB_ID": f"w5-{dom}" for dom in ALL_DOMAINS},
            }
            with prod_node_pg_proxy.node_pg_proxy_session(
                base_env=domain_env,
                routing_ctx=runtime.routing_ctx,
                pool=runtime._pool,
                registry=runtime._pg_registry,
            ) as proxy_sess:
                assert proxy_sess.proxy_active and proxy_sess._server is not None
                node_pg_proxy_info["active"] = True
                node_pg_proxy_info["proxy_class"] = (
                    f"{type(proxy_sess._server).__module__}.{type(proxy_sess._server).__name__}"
                )
                node_pg_proxy_info["port"] = int(proxy_sess._server.port)
                node_receipt = w5b.run_node_production_flows(
                    bridge=support_srv,
                    bundle_path=bundle_path,
                    trade_date=trade_date,
                    account_id=account_id,
                    variables=worker_vars,
                    timeout_seconds=node_timeout_seconds,
                    engine=runtime.engine,
                    pg_dsn=runtime._pg_dsn,
                    pg_registry_path=ts_reg_path,
                    node_proxy_session=proxy_sess,
                )
            node_pg_proxy_info["sql_count"] = int(node_receipt.get("node_pg_proxy_sql_count") or 0)
        else:
            node_receipt = w5b.run_node_production_flows(
                bridge=support_srv,
                bundle_path=bundle_path,
                trade_date=trade_date,
                account_id=account_id,
                variables=worker_vars,
                timeout_seconds=node_timeout_seconds,
                engine=runtime.engine,
                pg_dsn=None,
                pg_registry_path=None,
                node_proxy_session=None,
            )
    finally:
        support_srv.stop()

    # SPEC §6.2 #6: Even if a Worker function catches fetch() errors internally, fail closed
    # whenever allow_missing_http_fallback=False and any unallowlisted unrecorded HTTP occurred.
    if not allow_missing_http_fallback and support_srv.unrecorded_http:
        allowed_set = set(allowed_missing_http_targets or ())
        for (_fn, method, target), _cnt in sorted(support_srv.unrecorded_http.items()):
            if f"unrecorded_http:{method} {target}" not in allowed_set:
                raise w5c.OutboundNetworkBlockedError(
                    f"unrecorded_http_request:{method}:{target}",
                    host=target.split("/", 1)[0],
                )

    # Merge D1-REST proxy / D1-SQLite telemetry from local support server
    runtime.executed_sql.extend(support_srv.executed_sql)
    runtime.written_tables.update(support_srv.written_tables)

    # Merge direct TS `pgD1Adapter.ts` telemetry from PG mode
    pg_missing_reg = list(support_srv.missing_registry_sql)
    pg_sql_errors = list(support_srv.sql_errors)
    for item in node_receipt.get("pg_executed_sql") or []:
        rec = w5b.ExecutedSqlRecord(
            phase=str(item.get("phase") or "unscoped"),
            function=str(item.get("function") or "unscoped"),
            domain=str(item.get("domain") or "core"),
            direction=str(item.get("direction") or "read"),
            sha8=str(item.get("sha8") or ""),
            canonical_sql=str(item.get("canonical_sql") or ""),
            registry_source=str(item.get("registry_source") or "ts_pg_d1_adapter"),
            tables_written=tuple(item.get("tables_written") or ()),
            changes=int(item.get("changes") or 0),
            rows_returned=int(item.get("rows_returned") or 0),
            rows_digest=str(item.get("rows_digest") or ""),
            rows_order_digest=str(item.get("rows_order_digest") or ""),
            pg_sql=str(item.get("pg_sql") or ""),
            sample_params=tuple(item.get("sample_params") or ()),
            elapsed_ms=float(item.get("elapsed_ms") or 0.0),
        )
        runtime.executed_sql.append(rec)
        runtime.statement_count += 1
        if runtime._pg_registry is not None and hasattr(runtime._pg_registry, "production_hits"):
            runtime._pg_registry.production_hits.add((rec.domain, rec.sha8))
    for pair in node_receipt.get("pg_written_tables") or []:
        if isinstance(pair, (list, tuple)) and len(pair) == 2:
            runtime.written_tables.add((str(pair[0]), str(pair[1])))
    pg_missing_reg.extend(node_receipt.get("pg_missing_registry_sql") or [])
    pg_sql_errors.extend(node_receipt.get("pg_sql_errors") or [])
    runtime.pre_market_tx_count += max(0, int(node_receipt.get("pg_pre_market_tx_count") or 0))

    # Run real Controller Python production services (with pinned trading-day clock)
    if runtime._sqlite is not None:
        runtime._sqlite.now_utc_str = day_clock_utc
    if runtime._pg_registry is not None and hasattr(runtime._pg_registry, "fixed_now_utc"):
        runtime._pg_registry.fixed_now_utc = day_clock_utc
    ctrl_steps, _ = _run_controller_production_flows(
        trade_date, runtime, cassette, allow_missing_http_fallback=allow_missing_http_fallback
    )

    # Execute optional test hooks (e.g. outbound-network kill-switch mutation RED test)
    for phase in PHASES:
        if phase in hooks:
            hooks[phase](trade_date, runtime, cassette)

    # Aggregate per-phase timings, statement counts, and executed functions
    worker_steps = [
        {**step, "runtime": "worker"}
        for step in (node_receipt.get("steps") or [])
    ]
    all_steps = worker_steps + ctrl_steps

    sql_by_phase: dict[str, list[w5b.ExecutedSqlRecord]] = {p: [] for p in PHASES}
    sql_by_fn: dict[str, list[w5b.ExecutedSqlRecord]] = defaultdict(list)
    for rec in runtime.executed_sql:
        if rec.phase in sql_by_phase:
            sql_by_phase[rec.phase].append(rec)
        sql_by_fn[rec.function].append(rec)

    for step in all_steps:
        fn_recs = sql_by_fn.get(step["function"], [])
        step["statements"] = len(fn_recs)
        step["writes"] = sum(1 for r in fn_recs if r.direction == "write")
        step["reads"] = sum(1 for r in fn_recs if r.direction == "read")
        step["rows_changed"] = sum(r.changes for r in fn_recs if r.direction == "write")
        step["kv_writes"] = support_srv.kv_writes.get(step["function"], 0)
        step["domains_touched"] = sorted(
            set(w5b.PRODUCTION_FLOW_DOMAINS.get(step["function"], ())) | {r.domain for r in fn_recs}
        )

    timings: dict[str, dict[str, Any]] = {}
    for phase in PHASES:
        p_steps = [s for s in all_steps if s["phase"] == phase]
        p_elapsed = round(sum(float(s.get("elapsed_ms", 0.0)) for s in p_steps), 3)
        p_stmts = len(sql_by_phase[phase])
        timings[phase] = {
            "elapsed_ms": p_elapsed,
            "status": "ok" if p_stmts > 0 else "no_work",
            "statements": p_stmts,
            "writes": sum(1 for r in sql_by_phase[phase] if r.direction == "write"),
            "reads": sum(1 for r in sql_by_phase[phase] if r.direction == "read"),
        }

    # Merge Python-side unrecorded HTTP misses from `CassetteReplayer` alongside Node misses
    merged_unrecorded_http: dict[tuple[str, str, str], int] = dict(support_srv.unrecorded_http)
    for k, cnt in cassette.unrecorded_http.items():
        merged_unrecorded_http[k] = merged_unrecorded_http.get(k, 0) + cnt

    return {
        "timings": timings,
        "executed_functions": all_steps,
        "pg_adapter_mode": str(node_receipt.get("pg_adapter_mode") or ("ts_pgD1Adapter_direct" if runtime.engine == "pg" else "sqlite_d1_local")),
        "node_pg_proxy": node_pg_proxy_info,
        "missing_registry_sql": pg_missing_reg,
        "sql_errors": pg_sql_errors,
        "external_calls": [
            {"function": fn, "method": method, "target": target, "payload_sha16": sha, "count": count}
            for (fn, method, target, sha), count in sorted(cassette.external_calls.items())
        ],
        "unrecorded_http": [
            {"function": fn, "method": method, "target": target, "count": count}
            for (fn, method, target), count in sorted(merged_unrecorded_http.items())
        ],
        "stubbed_calls": [
            {"function": fn, "op": op, "count": count}
            for (fn, op), count in sorted(support_srv.stubbed_calls.items())
        ],
    }


def _returning_all_columns(sql: str, pg_table: str = "") -> str:
    """Make a write return every column of the rows it wrote. PG's bare `*` would add `UPDATE ... FROM` columns."""
    text = sql.strip().rstrip(";").rstrip()
    masked = re.sub(r"'(?:''|[^'])*'", lambda m: "x" * len(m.group()), text)
    hits = list(re.finditer(r"\bRETURNING\b", masked, re.IGNORECASE))
    if hits and masked.count("(", hits[-1].start()) == masked.count(")", hits[-1].start()):
        text = text[: hits[-1].start()].rstrip()
    if not pg_table:
        return f"{text} RETURNING *"
    m = re.search(rf'\b(?:INTO|UPDATE|FROM)\s+(?:"?\w+"?\.)?"?{re.escape(pg_table)}"?(?:\s+AS\s+"?(\w+)"?)?', text, re.IGNORECASE)
    return f"{text} RETURNING {_q((m and m.group(1)) or pg_table)}.*"


def _probe_row_diff_columns(
    d1_rows: Sequence[Mapping[str, Any]], pg_rows: Sequence[Mapping[str, Any]], pk_cols: Sequence[str]
) -> list[str]:
    """Column names whose written values differ (names only, never values)."""
    if len(d1_rows) != len(pg_rows):
        return ["*row_count"]
    if not d1_rows:
        return []
    cols = list(d1_rows[0])
    missing = [c for c in cols if c not in pg_rows[0]]
    if missing:
        return [f"*missing_on_pg:{c}" for c in missing]
    key_cols = list(pk_cols) or cols

    def _key(row: Mapping[str, Any]) -> str:
        return repr([float(v) if isinstance(v, int) else v for v in (row[c] for c in key_cols)])

    counts: dict[tuple[str, str], int] = defaultdict(int)
    for left, right in zip(sorted(d1_rows, key=_key), sorted(pg_rows, key=_key)):
        _compare_matched_row_pair(
            tuple(left[c] for c in cols), tuple(right[c] for c in cols), cols,
            clock_max_skew_seconds=0.0, redact=True, col_code_counts=counts,
        )
    return sorted({f"{col}:{code}" for col, code in counts})


def run_single_statement_parity_probes(
    *,
    probes: Sequence[Mapping[str, Any]],
    sqlite_conns: Mapping[str, sqlite3.Connection],
    pg_dsn: str,
    pg_registry: W5LayeredRegistry,
    now_utc_str: str,
) -> list[dict[str, Any]]:
    """SPEC §6.2 #2: Explicit single-statement D1-vs-PG parity fallback for `ops`, `market`,
    `research` (and non-blocking `learning`).

    STRICTLY FORBIDDEN for `paper`, `core`, and `execution` (raises ValueError).
    Never mixed with production flow coverage; each statement is executed inside a rolled-back
    savepoint on BOTH engines using the same snapshot data and listed explicitly in the report.
    """
    import psycopg  # type: ignore[import-not-found]

    if not probes:
        return []
    pnp.assert_safe_local_test_dsn(pg_dsn)
    results: list[dict[str, Any]] = []

    if now_utc_str:
        _set_pg_replay_clock(pg_dsn, now_utc_str)
    with psycopg.connect(pg_dsn) as pg_conn:
        for idx, probe in enumerate(probes):
            dom = str(probe.get("domain") or "").strip().lower()
            if not _single_stmt_allowed(dom, w5b.sql_sha8(str(probe.get("d1_sql") or ""))):
                raise ValueError(f"w5_single_stmt_fallback_forbidden_for_domain:{dom}")
            if dom not in {*SINGLE_STMT_FALLBACK_ALLOWED_DOMAINS, *NON_BLOCKING_DOMAINS, *FLOW_REQUIRED_DOMAINS}:
                raise ValueError(f"w5_single_stmt_fallback_unknown_domain:{dom}")
            d1_sql = str(probe.get("d1_sql") or "").strip()
            params = list(probe.get("params") or [])
            canon = w5b.canonicalize_sql(d1_sql)
            sha8 = w5b.sql_sha8(canon)  # never the probe's own claim: it could name a different statement
            if probe.get("sha8") and str(probe["sha8"]) != sha8:
                raise ValueError(f"w5_single_stmt_probe_sha8_mismatch:{dom}:{sha8}")
            written = w5b.extract_written_tables(canon)
            if not w5b.is_write_sql(canon) or len(written) != 1:
                raise ValueError(f"w5_single_stmt_probe_must_write_one_table:{dom}:{sha8}")
            sp_name = f"w5_single_probe_{idx}"

            # D1 execution under rolled-back savepoint
            d1_con = sqlite_conns[dom]
            d1_changes = 0
            d1_rows: list[dict[str, Any]] = []
            d1_error = ""
            d1_con.execute(f"SAVEPOINT {sp_name}")
            try:
                exec_d1_sql = w5b.rewrite_sqlite_clock_sql(d1_sql, now_utc_str) if now_utc_str else d1_sql
                if now_utc_str:
                    exec_d1_sql = w5b.inject_sqlite_clock_defaults(d1_con, exec_d1_sql, now_utc_str)
                cur = d1_con.execute(_returning_all_columns(exec_d1_sql), params)
                cols = [d[0] for d in cur.description or ()]
                d1_rows = [dict(zip(cols, r)) for r in cur.fetchall()]
                d1_changes = len(d1_rows)
            except Exception as exc:
                d1_error = f"{type(exc).__name__}"
            finally:
                d1_con.execute(f"ROLLBACK TO SAVEPOINT {sp_name}")
                d1_con.execute(f"RELEASE SAVEPOINT {sp_name}")

            # PG execution under rolled-back savepoint via real pg_d1_adapter resolution
            pg_changes = 0
            pg_rows: list[dict[str, Any]] = []
            pg_error = ""
            pg_registry.fixed_now_utc = now_utc_str
            try:
                bound = prod_pg_adapter._validate_bind_params(params, dom, sha8)
                hit = pg_registry.resolve(dom, d1_sql, bound)
                with pg_conn.cursor() as pcur:
                    pcur.execute(f"SAVEPOINT {sp_name}")
                    try:
                        with prod_pg_adapter._open_fidelity_raw_cursor(pg_conn) as fcur:
                            fcur.execute(_returning_all_columns(hit.pg_sql, written[0]), hit.params or None)
                            pg_changes = max(0, int(fcur.rowcount or 0))
                            pg_rows = prod_pg_adapter._fetch_normalized_rows(fcur, dom, hit.sha8)
                    except Exception as exc:
                        pg_error = prod_pg_adapter._classify_pg_error_code(exc)
                    finally:
                        pcur.execute(f"ROLLBACK TO SAVEPOINT {sp_name}")
                        pcur.execute(f"RELEASE SAVEPOINT {sp_name}")
            except prod_pg_adapter.PgSqlMissingError:
                pg_error = "pg_sql_missing"
            except Exception as exc:
                pg_error = str(getattr(exc, "code", "") or type(exc).__name__)

            pk_cols = [str(r[1]) for r in d1_con.execute(f"PRAGMA table_info({_q(written[0])})") if int(r[5]) > 0]
            diff_columns = _probe_row_diff_columns(d1_rows, pg_rows, pk_cols)
            matched = not d1_error and not pg_error and d1_changes == pg_changes and d1_changes > 0 and not diff_columns
            results.append(
                {
                    "coverage_kind": "single_statement_parity",
                    "domain": dom,
                    "sha8": sha8,
                    "tables": list(w5b.extract_written_tables(canon)),
                    "d1_changes": d1_changes,
                    "pg_changes": pg_changes,
                    "d1_error": d1_error,
                    "pg_error": pg_error,
                    "canonical_sql": canon,
                    "diff_columns": diff_columns,
                    "not_compared_reason": "" if d1_changes or d1_error else "no_row_changed_on_d1",
                    "matched": matched,
                }
            )
    return results


def run_four_phase_e2e_flow(
    trade_date: str,
    runtime: DualEngineRuntime,
    cassette: w5c.CassetteReplayer,
    *,
    phase_hooks: Mapping[str, Callable[[str, DualEngineRuntime, w5c.CassetteReplayer], Any]] | None = None,
) -> dict[str, dict[str, Any]]:
    """Legacy hand-written sample flow (retained ONLY for explicit non-GO regression tests)."""
    timings: dict[str, dict[str, Any]] = {}
    hooks = phase_hooks or {}

    def _run(phase: str, fn: Callable[[], dict[str, Any]]) -> dict[str, Any]:
        t0 = time.perf_counter()
        statements_before = runtime.statement_count
        result = fn()
        if phase in hooks:
            hooks[phase](trade_date, runtime, cassette)
        elapsed_ms = round((time.perf_counter() - t0) * 1000.0, 3)
        statements = runtime.statement_count - statements_before
        timings[phase] = {
            "elapsed_ms": elapsed_ms,
            "status": "ok" if statements > 0 else "no_work",
            "statements": statements,
        }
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
class AllowlistEntry:
    reason: str
    max_diff_count: int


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
    comparison_strategy: str = "pk_chunked_merge"
    chunks_processed: int = 0
    chunks_hashed_fastpath: int = 0
    baseline_imprecise: bool = False
    baseline_imprecise_reason: str | None = None

    @property
    def ok(self) -> bool:
        return (not self.baseline_imprecise) and all(d.explained for d in self.diffs)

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
            "comparison_strategy": self.comparison_strategy,
            "chunks_processed": self.chunks_processed,
            "chunks_hashed_fastpath": self.chunks_hashed_fastpath,
            "baseline_imprecise": self.baseline_imprecise,
            "baseline_imprecise_reason": self.baseline_imprecise_reason,
            "unexplained_diff_count": self.unexplained_diff_count,
            "ok": self.ok,
            "diffs": [d.to_dict() for d in self.diffs],
        }


def _normalize_pg_row_tuple(row: Sequence[Any]) -> tuple[Any, ...]:
    norm_row: list[Any] = []
    for val in row:
        if isinstance(val, memoryview):
            norm_row.append(val.tobytes())
        elif isinstance(val, bool):
            norm_row.append(1 if val else 0)
        else:
            norm_row.append(val)
    return tuple(norm_row)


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
    return [_normalize_pg_row_tuple(row) for row in raw_rows]


def _get_pg_table_column_types(pg_conn: Any, domain: str, table: str) -> list[tuple[str, str]]:
    with pg_conn.cursor() as cur:
        cur.execute(
            """
            SELECT column_name, data_type
            FROM information_schema.columns
            WHERE table_schema = %s AND table_name = %s
            ORDER BY ordinal_position ASC
            """,
            (domain, table),
        )
        return [(str(r[0]), str(r[1])) for r in cur.fetchall()]


def _get_pg_table_columns(pg_conn: Any, domain: str, table: str) -> list[str]:
    return [c for c, _t in _get_pg_table_column_types(pg_conn, domain, table)]


def _hash_row_chunk(rows: Sequence[tuple[Any, ...]]) -> str:
    """Compute a deterministic canonical SHA-256 digest over a chunk of rows (O(chunk_size) RAM)."""
    h = hashlib.sha256()
    for row in rows:
        parts: list[str] = []
        for val in row:
            if val is None:
                parts.append("N")
            elif isinstance(val, bool):
                parts.append(f"I:{1 if val else 0}")
            elif isinstance(val, int):
                parts.append(f"I:{val}")
            elif isinstance(val, float):
                parts.append(f"F:{val:.17g}")
            elif isinstance(val, bytes):
                parts.append(f"B:{val.hex()}")
            else:
                s = str(val)
                parts.append(f"S:{len(s)}:{s}")
        h.update(("|".join(parts) + "\n").encode("utf-8"))
    return h.hexdigest()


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
    if type(sv) is type(pv) and sv == pv:
        return None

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


def _compare_matched_row_pair(
    s_row: tuple[Any, ...],
    p_row: tuple[Any, ...],
    sqlite_cols: Sequence[str],
    *,
    clock_max_skew_seconds: float,
    redact: bool,
    col_code_counts: dict[tuple[str, str], int],
) -> None:
    for col_idx, col_name in enumerate(sqlite_cols):
        if isinstance(s_row[col_idx], str) and s_row[col_idx] == p_row[col_idx]:
            continue  # byte-identical text needs no JSON/clock parsing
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


def _open_pg_chunked_cursor(
    pg_conn: Any,
    cursor_name: str,
    sql: str,
    *,
    chunk_size: int,
) -> Any:
    cur = pg_conn.cursor(name=cursor_name)
    cur.itersize = chunk_size
    cur.execute(sql)
    return cur


def _iter_chunked_rows(cur: Any, chunk_size: int, *, normalize_pg: bool = False) -> Iterator[tuple[Any, ...]]:
    while True:
        batch = cur.fetchmany(chunk_size)
        if not batch:
            break
        if normalize_pg:
            for row in batch:
                yield _normalize_pg_row_tuple(row)
        else:
            for row in batch:
                yield tuple(row)


def compare_single_table(
    domain: str,
    table: str,
    scon: sqlite3.Connection,
    pg_conn: Any,
    *,
    was_written: bool,
    explained_allowlist: Mapping[tuple[str, str, str, str], AllowlistEntry | str] | None = None,
    force_redact: bool = False,
    clock_max_skew_seconds: float = 2.0,
    chunk_size: int = DEFAULT_DIFF_CHUNK_SIZE,
    baseline_imprecise_reason: str | None = None,
) -> TableComparisonResult:
    """F12: Memory-bounded table comparison (O(chunk_size) RAM).

    - PK tables with `not was_written` and equal row counts use PK-ordered chunk SHA-256
      hashing and only diff cells on mismatching chunks.
    - Written PK tables (or row-count-mismatched PK tables) use a streaming PK-ordered
      two-pointer merge-join via SQLite `fetchmany` + PG server-side named cursor.
    - Non-PK tables stream in bounded chunks (hash fast-path when untouched & counts equal).
    - Enforces allowlist `max_diff_count` cap (CR Minor #1).
    """
    allow = explained_allowlist or {}
    redact = force_redact or is_financial_table(domain, table)
    is_imprecise = bool(baseline_imprecise_reason)

    info = scon.execute(f"PRAGMA table_info({_q(table)})").fetchall()
    sqlite_cols = [str(r[1]) for r in info]
    pk_pairs = sorted([(int(r[5]), str(r[1])) for r in info if int(r[5]) > 0])
    pk_cols = tuple(c for _, c in pk_pairs)

    pg_col_types_all = _get_pg_table_column_types(pg_conn, domain, table)
    pg_cols_all = [c for c, _t in pg_col_types_all]
    pg_type_map = {c: t for c, t in pg_col_types_all}
    excluded_legacy = False
    if "legacy_rowid" in pg_cols_all and "legacy_rowid" not in sqlite_cols:
        pg_cols = [c for c in pg_cols_all if c != "legacy_rowid"]
        excluded_legacy = True
    else:
        pg_cols = list(pg_cols_all)

    def _make_diff(col: str, code: str, count: int, default_reason: str) -> ColumnDiffRecord:
        key = (domain, table, col, code)
        if key in allow:
            entry = allow[key]
            if isinstance(entry, AllowlistEntry):
                if count <= entry.max_diff_count:
                    return ColumnDiffRecord(
                        domain=domain,
                        table=table,
                        column=col,
                        diff_code=code,
                        diff_count=count,
                        reason=entry.reason,
                        explained=True,
                        redacted=redact,
                    )
                return ColumnDiffRecord(
                    domain=domain,
                    table=table,
                    column=col,
                    diff_code=code,
                    diff_count=count,
                    reason=f"allowlist_max_diff_count_exceeded:count={count}:max={entry.max_diff_count}",
                    explained=False,
                    redacted=redact,
                )
            return ColumnDiffRecord(
                domain=domain,
                table=table,
                column=col,
                diff_code=code,
                diff_count=count,
                reason=str(entry),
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
            comparison_strategy="schema_mismatch",
            baseline_imprecise=is_imprecise,
            baseline_imprecise_reason=baseline_imprecise_reason,
        )

    sqlite_count = int(scon.execute(f"SELECT COUNT(*) FROM {_q(table)}").fetchone()[0])
    with pg_conn.cursor() as cnt_cur:
        cnt_cur.execute(f"SELECT COUNT(*) FROM {_q(domain)}.{_q(table)}")
        pg_count = int(cnt_cur.fetchone()[0])

    diffs: list[ColumnDiffRecord] = []
    if sqlite_count != pg_count:
        diffs.append(
            _make_diff(
                "*",
                "row_count_mismatch",
                abs(sqlite_count - pg_count),
                f"row_count_mismatch:d1={sqlite_count}_pg={pg_count}",
            )
        )

    if sqlite_count == 0 and pg_count == 0:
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
            diffs=tuple(diffs),
            comparison_strategy="empty_fastpath",
            chunks_processed=0,
            chunks_hashed_fastpath=0,
            baseline_imprecise=is_imprecise,
            baseline_imprecise_reason=baseline_imprecise_reason,
        )

    col_sql = ", ".join(_q(c) for c in sqlite_cols)
    pk_indices = [sqlite_cols.index(c) for c in pk_cols] if pk_cols else []
    only_d1_count = 0
    only_pg_count = 0
    col_code_counts: dict[tuple[str, str], int] = defaultdict(int)
    chunks_processed = 0
    chunks_hashed_fastpath = 0
    strategy = "pk_chunked_merge"

    if pk_cols:
        sqlite_order = ", ".join(f"{_q(c)} ASC" for c in pk_cols)
        pg_order_parts: list[str] = []
        for c in pk_cols:
            pg_dt = pg_type_map.get(c, "").lower()
            if "char" in pg_dt or pg_dt == "text":
                pg_order_parts.append(f'{_q(c)} COLLATE "C" ASC NULLS FIRST')
            else:
                pg_order_parts.append(f"{_q(c)} ASC NULLS FIRST")
        pg_order = ", ".join(pg_order_parts)

        sqlite_sql = f"SELECT {col_sql} FROM {_q(table)} ORDER BY {sqlite_order}"
        pg_sql = f"SELECT {col_sql} FROM {_q(domain)}.{_q(table)} ORDER BY {pg_order}"
        cur_name = f"w5_cmp_{hashlib.sha256(f'{domain}.{table}'.encode()).hexdigest()[:12]}"

        # F12 Path A: Untouched table with identical counts -> chunked SHA-256 fast-path!
        if (not was_written) and sqlite_count == pg_count:
            strategy = "untouched_chunked_hash"
            scur = scon.execute(sqlite_sql)
            pcur = _open_pg_chunked_cursor(pg_conn, cur_name, pg_sql, chunk_size=chunk_size)
            try:
                while True:
                    s_batch = [tuple(r) for r in scur.fetchmany(chunk_size)]
                    p_batch = [_normalize_pg_row_tuple(r) for r in pcur.fetchmany(chunk_size)]
                    if not s_batch and not p_batch:
                        break
                    chunks_processed += 1
                    if len(s_batch) == len(p_batch) and _hash_row_chunk(s_batch) == _hash_row_chunk(p_batch):
                        chunks_hashed_fastpath += 1
                        continue
                    # Mismatching chunk: fall back to exact key/column diff ONLY on this chunk
                    s_map: dict[tuple[Any, ...], tuple[Any, ...]] = {
                        tuple(r[i] for i in pk_indices): r for r in s_batch
                    }
                    p_map: dict[tuple[Any, ...], tuple[Any, ...]] = {
                        tuple(r[i] for i in pk_indices): r for r in p_batch
                    }
                    s_ks = set(s_map.keys())
                    p_ks = set(p_map.keys())
                    only_d1_count += len(s_ks - p_ks)
                    only_pg_count += len(p_ks - s_ks)
                    for k in sorted(s_ks & p_ks, key=pnp._canonical_sort_key):
                        _compare_matched_row_pair(
                            s_map[k],
                            p_map[k],
                            sqlite_cols,
                            clock_max_skew_seconds=clock_max_skew_seconds,
                            redact=redact,
                            col_code_counts=col_code_counts,
                        )
            finally:
                pcur.close()
                pg_conn.rollback()
        else:
            # F12 Path B: Streaming PK-ordered two-pointer merge-join (O(chunk_size) RAM!)
            strategy = "pk_chunked_merge"
            scur = scon.execute(sqlite_sql)
            pcur = _open_pg_chunked_cursor(pg_conn, cur_name, pg_sql, chunk_size=chunk_size)
            try:
                s_iter = _iter_chunked_rows(scur, chunk_size, normalize_pg=False)
                p_iter = _iter_chunked_rows(pcur, chunk_size, normalize_pg=True)
                s_row = next(s_iter, None)
                p_row = next(p_iter, None)
                seen = 0
                while s_row is not None and p_row is not None:
                    seen += 1
                    s_key = pnp._canonical_sort_key(tuple(s_row[i] for i in pk_indices))
                    p_key = pnp._canonical_sort_key(tuple(p_row[i] for i in pk_indices))
                    if s_key == p_key:
                        _compare_matched_row_pair(
                            s_row,
                            p_row,
                            sqlite_cols,
                            clock_max_skew_seconds=clock_max_skew_seconds,
                            redact=redact,
                            col_code_counts=col_code_counts,
                        )
                        s_row = next(s_iter, None)
                        p_row = next(p_iter, None)
                    elif s_key < p_key:
                        only_d1_count += 1
                        s_row = next(s_iter, None)
                    else:
                        only_pg_count += 1
                        p_row = next(p_iter, None)
                while s_row is not None:
                    only_d1_count += 1
                    seen += 1
                    s_row = next(s_iter, None)
                while p_row is not None:
                    only_pg_count += 1
                    seen += 1
                    p_row = next(p_iter, None)
                chunks_processed = max(1, (seen + chunk_size - 1) // chunk_size)
            finally:
                pcur.close()
                pg_conn.rollback()
    else:
        # Non-PK table: stream with full-column ordering when untouched or bounded canonical compare
        strategy = "non_pk_chunked_compare"
        d1_rows = [tuple(r) for r in scon.execute(f"SELECT {col_sql} FROM {_q(table)}").fetchall()]
        pg_rows = _fetch_pg_table_rows(pg_conn, domain, table, pg_cols)
        chunks_processed = max(1, (max(len(d1_rows), len(pg_rows)) + chunk_size - 1) // chunk_size)
        d1_by_key: dict[tuple[Any, ...], list[tuple[Any, ...]]] = defaultdict(list)
        pg_by_key: dict[tuple[Any, ...], list[tuple[Any, ...]]] = defaultdict(list)
        for r in d1_rows:
            d1_by_key[pnp._canonical_sort_key(r)].append(r)
        for r in pg_rows:
            pg_by_key[pnp._canonical_sort_key(r)].append(r)
        d1_keys = set(d1_by_key.keys())
        pg_keys = set(pg_by_key.keys())
        only_d1_count = len(d1_keys - pg_keys)
        only_pg_count = len(pg_keys - d1_keys)
        for key in sorted(d1_keys & pg_keys, key=pnp._canonical_sort_key):
            s_bucket = sorted(d1_by_key[key], key=pnp._canonical_sort_key)
            p_bucket = sorted(pg_by_key[key], key=pnp._canonical_sort_key)
            if len(s_bucket) != len(p_bucket):
                col_code_counts[("*", "duplicate_key_cardinality_mismatch")] += abs(len(s_bucket) - len(p_bucket))
                continue
            for s_r, p_r in zip(s_bucket, p_bucket):
                _compare_matched_row_pair(
                    s_r,
                    p_r,
                    sqlite_cols,
                    clock_max_skew_seconds=clock_max_skew_seconds,
                    redact=redact,
                    col_code_counts=col_code_counts,
                )

    if only_d1_count:
        diffs.append(
            _make_diff(
                ",".join(pk_cols) if pk_cols else "*",
                "pk_only_in_d1",
                only_d1_count,
                f"pk_missing_in_pg:count={only_d1_count}",
            )
        )
    if only_pg_count:
        diffs.append(
            _make_diff(
                ",".join(pk_cols) if pk_cols else "*",
                "pk_only_in_pg",
                only_pg_count,
                f"pk_extra_in_pg:count={only_pg_count}",
            )
        )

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
        sqlite_row_count=sqlite_count,
        pg_row_count=pg_count,
        pk_columns=pk_cols,
        pk_only_in_d1_count=only_d1_count,
        pk_only_in_pg_count=only_pg_count,
        diffs=tuple(diffs),
        comparison_strategy=strategy,
        chunks_processed=chunks_processed,
        chunks_hashed_fastpath=chunks_hashed_fastpath,
        baseline_imprecise=is_imprecise,
        baseline_imprecise_reason=baseline_imprecise_reason,
    )


def compare_all_domain_tables(
    sqlite_conns: Mapping[str, sqlite3.Connection],
    pg_conn: Any,
    *,
    written_tables: set[tuple[str, str]],
    domains: Sequence[str] = ALL_DOMAINS,
    only_written_tables: bool = False,
    explained_allowlist: Mapping[tuple[str, str, str, str], AllowlistEntry | str] | None = None,
    force_redact: bool = False,
    clock_max_skew_seconds: float = 2.0,
    chunk_size: int = DEFAULT_DIFF_CHUNK_SIZE,
    baseline_imprecise_tables: Mapping[tuple[str, str], str] | None = None,
) -> dict[str, list[TableComparisonResult]]:
    """Compare written (or all non-excluded) tables across all 7 domains in bounded chunks."""
    excluded, sys_tables = _load_exclusions()
    imprecise_map = baseline_imprecise_tables or {}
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
                chunk_size=chunk_size,
                baseline_imprecise_reason=imprecise_map.get((domain, table)),
            )
            domain_results.append(res)
        results_by_domain[domain] = domain_results
    return results_by_domain


# ---------------------------------------------------------------------------
# End-to-End Single-Day & Multi-Day Parity Orchestrator
# ---------------------------------------------------------------------------

def _parse_explained_allowlist(
    raw: Mapping[str, Any] | Sequence[Mapping[str, Any]] | None,
) -> dict[tuple[str, str, str, str], AllowlistEntry]:
    """Parse allowlist JSON; CR Minor #1 enforces explicit `max_diff_count` cap per entry."""
    out: dict[tuple[str, str, str, str], AllowlistEntry] = {}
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
        if not (all(key) and reason):
            continue
        if str(item.get("signed_by") or "").strip().lower() != "claude":
            raise ValueError(f"w5_allowlist_requires_claude_signature:{key[0]}.{key[1]}.{key[2]}:{key[3]}")
        raw_cap = item.get("max_diff_count")
        if raw_cap is None or isinstance(raw_cap, bool) or not isinstance(raw_cap, int) or raw_cap < 1:
            raise ValueError(
                f"w5_allowlist_missing_or_invalid_max_diff_count:{key[0]}.{key[1]}.{key[2]}:{key[3]}"
            )
        out[key] = AllowlistEntry(reason=reason, max_diff_count=raw_cap)
    return out


LOCAL_LATENCY_NOTE = (
    "本機 PG 的時間，不含 Hyperdrive、公開網路、正式資料庫負載；通過不代表正式環境趕得上 08:45"
)


def _manifest_write_matches_record(
    item: Mapping[str, Any],
    rec: w5b.ExecutedSqlRecord,
) -> bool:
    """SPEC §6.2 #1: Match a daily-write manifest item against an executed SQL record.

    Supports:
      - exact `(domain, sha8)` match
      - prefix match (`match_mode == "prefix"` or `truncated == True` for >=4096-char truncated SQL)
      - dynamic placeholder pattern match (`match_mode == "pattern"` for variable-arity `IN (?, ?, ...)`)
    """
    dom = str(item.get("domain") or "").strip().lower()
    if dom != rec.domain:
        return False
    item_sha = str(item.get("sha8") or "").strip()
    if not item_sha and item.get("d1_sql"):
        item_sha = w5b.sql_sha8(str(item.get("d1_sql")))
    if item_sha and item_sha == rec.sha8:
        return True
    match_mode = str(item.get("match_mode") or "exact").strip().lower()
    if match_mode == "prefix" or bool(item.get("truncated")):
        prefix = str(item.get("sql_prefix") or "").strip()
        if not prefix and item.get("d1_sql"):
            prefix = w5b.canonicalize_sql(str(item["d1_sql"]))[:2048]
        if prefix and rec.canonical_sql.startswith(prefix):
            return True
    if match_mode == "pattern" or item.get("normalized_pattern"):
        norm_pat = str(item.get("normalized_pattern") or "").strip()
        if not norm_pat and item.get("d1_sql"):
            norm_pat = w5b.normalize_dynamic_sql_pattern(str(item["d1_sql"]))
        if norm_pat and w5b.normalize_dynamic_sql_pattern(rec.canonical_sql) == norm_pat:
            return True
    return False


def _probe_covers_item(item: Mapping[str, Any], probe: Mapping[str, Any]) -> bool:
    """A passed probe covers a manifest item only when its real SQL matches that item."""
    if not bool(probe.get("matched")) or not probe.get("canonical_sql"):
        return False
    canon = str(probe["canonical_sql"])
    rec = w5b.ExecutedSqlRecord(
        phase="", function="", domain=str(probe.get("domain") or "").strip().lower(), direction="write",
        sha8=w5b.sql_sha8(canon), canonical_sql=canon, registry_source="single_statement",
    )
    return _manifest_write_matches_record(item, rec)


def _domains_for_function(
    fn_name: str,
    observed_domains_by_fn: Mapping[str, set[str]],
) -> set[str]:
    """SPEC §6.2 #3: Return ALL domains touched by a function (static map union runtime-observed)."""
    static_doms = set(w5b.PRODUCTION_FLOW_DOMAINS.get(fn_name, ()))
    obs_doms = set(observed_domains_by_fn.get(fn_name) or ())
    if not static_doms and not obs_doms:
        # Match by short function suffix if caller passed short name
        short = fn_name.split("::")[-1]
        for full_fn, doms in w5b.PRODUCTION_FLOW_DOMAINS.items():
            if full_fn.endswith(f"::{short}"):
                static_doms.update(doms)
        for full_fn, doms in observed_domains_by_fn.items():
            if full_fn.endswith(f"::{short}"):
                obs_doms.update(doms)
    return static_doms | obs_doms


def _extract_non_daily_exclusions(
    expected_daily_sql: Mapping[str, Any] | None,
) -> tuple[set[tuple[str, str]], list[dict[str, Any]], list[dict[str, Any]]]:
    """SA Decision D1: Non-daily statements are removed from the write denominator ONLY when Claude-signed.

    Returns `(signed_keys, signed_entries, pending_entries)`.
    Unsigned entries (missing or non-`claude` `signed_by`) stay in the denominator so they still count as uncovered.
    """
    signed_keys: set[tuple[str, str]] = set()
    signed_entries: list[dict[str, Any]] = []
    pending_entries: list[dict[str, Any]] = []
    if not expected_daily_sql:
        return signed_keys, signed_entries, pending_entries
    # A signature only counts when the reviewed repo manifest carries it too; a local file cannot sign for Claude.
    reviewed_doc = json.loads(DEFAULT_EXPECTED_DAILY_WRITES_PATH.read_text(encoding="utf-8"))
    reviewed_signed = {
        (str(i.get("domain") or "").lower(), str(i.get("sha8") or "").lower())
        for i in reviewed_doc.get("non_daily_exclusions") or []
        if str(i.get("signed_by") or "").strip().lower() == "claude"
    }

    def _inspect(dom_raw: Any, sha_raw: Any, reason_raw: Any, cadence_raw: Any, signed_raw: Any, tables_raw: Any = None) -> None:
        dom = str(dom_raw or "").strip().lower()
        sha = str(sha_raw or "").strip().lower()
        reason = str(reason_raw or "").strip()
        cadence = str(cadence_raw or "").strip()
        signed_by = str(signed_raw or "").strip().lower()
        if not dom or not sha:
            return
        entry = {
            "domain": dom,
            "sha8": sha,
            "tables": list(tables_raw or []),
            "reason": reason,
            "cadence": cadence,
            "signed_by": signed_by or None,
        }
        if signed_by == "claude" and reason and cadence and (dom, sha) in reviewed_signed:
            signed_keys.add((dom, sha))
            signed_entries.append(entry)
        else:
            pending_entries.append(entry)

    for item in expected_daily_sql.get("non_daily_exclusions") or []:
        if isinstance(item, Mapping):
            _inspect(
                item.get("domain"),
                item.get("sha8"),
                item.get("reason"),
                item.get("cadence"),
                item.get("signed_by") or item.get("reviewer"),
                item.get("tables"),
            )
    for item in expected_daily_sql.get("writes") or []:
        if isinstance(item, Mapping) and str(item.get("non_daily_reason") or "").strip():
            sha = str(item.get("sha8") or w5b.sql_sha8(str(item.get("d1_sql") or "")))
            _inspect(
                item.get("domain"),
                sha,
                item.get("non_daily_reason"),
                item.get("cadence"),
                item.get("signed_by") or item.get("reviewer"),
                item.get("tables"),
            )
    return signed_keys, signed_entries, pending_entries


def _compute_production_coverage(
    *,
    flow_mode: str,
    registry: W5LayeredRegistry,
    d1_executed_sql: Sequence[w5b.ExecutedSqlRecord],
    pg_executed_sql: Sequence[w5b.ExecutedSqlRecord],
    executed_functions: Sequence[Mapping[str, Any]],
    missing_registry_sql: Sequence[Mapping[str, Any]],
    expected_daily_sql: Mapping[str, Any] | None = None,
    single_statement_parity: Sequence[Mapping[str, Any]] | None = None,
    scenario_pg_executed_sql: Sequence[tuple[str, w5b.ExecutedSqlRecord]] | None = None,
) -> dict[str, Any]:
    """Build exact SPEC §6.2 #1/#2 & SA D1/D2 SQL & function coverage summary.

    Strictly separates:
      - `covered_by_real_days` (real production functions on real trading days)
      - `covered_by_scenario_days` (real production functions on isolated scenario days — D2)
      - `single_statement_parity_statements` (ops/market/research/learning fallback only)
      - `signed_non_daily_exclusions` vs `pending_non_daily_exclusions` (D1)
    """
    if flow_mode != "production":
        return {
            "flow_mode": flow_mode,
            "production_registry_loaded": registry.production_loaded,
            "production_registry_statements_run": len(registry.production_hits),
            "handwritten_statements_run": len(registry.handwritten_hits),
            "missing_from_production_registry": len(missing_registry_sql),
            "executed_functions": [],
            "production_flows_not_run": [f"{phase}:{flow}" for phase, flow in PRODUCTION_FLOWS_NOT_RUN],
            "expected_daily_write_count": 0,
            "executed_daily_write_count": 0,
            "flow_covered_write_count": 0,
            "scenario_covered_write_count": 0,
            "single_statement_parity_write_count": 0,
            "daily_write_coverage_pct": 0.0,
            "flow_write_coverage_pct": 0.0,
            "covered_by_real_days": [],
            "covered_by_scenario_days": [],
            "signed_non_daily_exclusions": [],
            "pending_non_daily_exclusions": [],
            "single_statement_parity_statements": [],
            "uncovered_write_statements": [],
            "uncovered_read_statements": [],
            "unexplained_uncovered_read_count": 0,
            "by_domain": {},
        }

    invoked_set = {
        (str(step.get("phase") or ""), str(step.get("function") or ""))
        for step in executed_functions
        if step.get("invoked")
    }
    invoked_fns = {str(step.get("function") or "") for step in executed_functions if step.get("invoked")}
    required_all = w5b.REQUIRED_WORKER_PRODUCTION_FLOWS + w5b.REQUIRED_CONTROLLER_PRODUCTION_FLOWS
    not_run = [
        f"{phase}:{flow}"
        for phase, flow in required_all
        if (phase, flow) not in invoked_set and flow not in invoked_fns
    ]

    prod_sources = ("production", "ts_pg_d1_adapter", "production_native_routing", "node_pg_proxy")
    d1_write_recs = [r for r in d1_executed_sql if r.direction == "write"]
    pg_prod_write_recs = [
        r
        for r in pg_executed_sql
        if r.direction == "write" and r.registry_source in prod_sources
    ]
    scenario_prod_write_recs: list[tuple[str, w5b.ExecutedSqlRecord]] = [
        (sname, r)
        for sname, r in (scenario_pg_executed_sql or ())
        if r.direction == "write" and r.registry_source in prod_sources
    ]
    pg_native_write_sigs = {
        (r.domain, r.function, r.tables_written)
        for r in pg_executed_sql
        if r.direction == "write" and r.registry_source == "production_native_routing"
    }
    scenario_native_write_sigs: dict[tuple[str, str, tuple[str, ...]], str] = {}
    for sname, r in scenario_pg_executed_sql or ():
        if r.direction == "write" and r.registry_source == "production_native_routing":
            scenario_native_write_sigs.setdefault((r.domain, r.function, r.tables_written), sname)
    pg_all_reads = {(r.domain, r.sha8): r for r in pg_executed_sql if r.direction == "read"}
    pg_native_read_funcs = {
        (r.domain, r.function)
        for r in pg_executed_sql
        if r.direction == "read" and r.registry_source == "production_native_routing"
    }

    # Index explicitly verified single-statement parity results (ONLY valid for ops/market/research/learning)
    ss_all_list: list[dict[str, Any]] = []
    for item in single_statement_parity or []:
        dom = str(item.get("domain") or "").strip().lower()
        if not _single_stmt_allowed(dom, str(item.get("sha8") or "")):
            raise ValueError(f"w5_single_stmt_fallback_forbidden_for_domain:{dom}")
        ss_all_list.append({**dict(item), "coverage_kind": "single_statement_parity"})

    # SA Decision D1: Only Claude-signed non-daily exclusions leave the denominator.
    signed_non_daily_keys, signed_non_daily_list, pending_non_daily_list = _extract_non_daily_exclusions(
        expected_daily_sql
    )

    # Expected daily writes/reads: the reviewed manifest (every statement of a real trading day) plus this run
    expected_writes: dict[tuple[str, str], dict[str, Any]] = {}
    expected_reads: dict[tuple[str, str], dict[str, Any]] = {}
    if expected_daily_sql:
        for item in expected_daily_sql.get("writes") or []:
            if isinstance(item, Mapping):
                dom = str(item.get("domain") or "").strip().lower()
                sha = str(item.get("sha8") or w5b.sql_sha8(str(item.get("d1_sql") or "")))
                if dom and sha:
                    if (dom, sha.lower()) in signed_non_daily_keys:
                        continue
                    expected_writes[(dom, sha)] = {
                        "domain": dom,
                        "sha8": sha,
                        "function": str(item.get("function") or ""),
                        "tables": list(item.get("tables") or []),
                        "d1_sql": str(item.get("d1_sql") or ""),
                        "match_mode": str(item.get("match_mode") or "exact"),
                        "truncated": bool(item.get("truncated", False)),
                        "sql_prefix": str(item.get("sql_prefix") or ""),
                        "normalized_pattern": str(item.get("normalized_pattern") or ""),
                        "source": str(item.get("source") or "manifest"),
                        "no_effect_reason": str(item.get("no_effect_reason") or "").strip(),
                    }
        for item in expected_daily_sql.get("reads") or []:
            if isinstance(item, Mapping):
                dom = str(item.get("domain") or "").strip().lower()
                sha = str(item.get("sha8") or w5b.sql_sha8(str(item.get("d1_sql") or "")))
                if dom and sha:
                    expected_reads[(dom, sha)] = {
                        "domain": dom,
                        "sha8": sha,
                        "function": str(item.get("function") or ""),
                        "uncovered_reason": str(item.get("uncovered_reason") or "").strip(),
                    }

    # What D1 ran today is always expected on PG too, on top of the manifest.
    for rec in d1_write_recs:
        if (rec.domain, rec.sha8.lower()) in signed_non_daily_keys:
            continue
        if not any(_manifest_write_matches_record(info, rec) for info in expected_writes.values()):
            expected_writes.setdefault(
                (rec.domain, rec.sha8),
                {
                    "domain": rec.domain,
                    "sha8": rec.sha8,
                    "function": rec.function,
                    "tables": list(rec.tables_written),
                    "d1_sql": rec.canonical_sql,
                    "match_mode": "exact",
                    "truncated": False,
                    "sql_prefix": "",
                    "normalized_pattern": "",
                    "source": "d1_live_run",
                    "no_effect_reason": "",
                },
            )
    for rec in d1_executed_sql:
        if rec.direction == "read":
            expected_reads.setdefault(
                (rec.domain, rec.sha8),
                {"domain": rec.domain, "sha8": rec.sha8, "function": rec.function, "uncovered_reason": ""},
            )

    flow_covered: list[dict[str, Any]] = []
    scenario_covered: list[dict[str, Any]] = []
    single_stmt_covered: list[dict[str, Any]] = []
    uncovered_writes: list[dict[str, Any]] = []
    by_domain: dict[str, dict[str, Any]] = {
        dom: {
            "domain": dom,
            "in_cutover_scope": dom in CUTOVER_DOMAINS,
            "coverage_policy": (
                "flow_required" if dom in FLOW_REQUIRED_DOMAINS else "flow_preferred_single_stmt_fallback_allowed"
            ),
            "expected_writes": 0,
            "flow_covered_writes": 0,
            "scenario_covered_writes": 0,
            "single_statement_parity_writes": 0,
            "uncovered_writes": 0,
            "flow_write_coverage_pct": 0.0,
        }
        for dom in ALL_DOMAINS
    }

    for key, info in sorted(expected_writes.items()):
        dom = info["domain"]
        dom_slot = by_domain.setdefault(
            dom,
            {
                "domain": dom,
                "in_cutover_scope": dom in CUTOVER_DOMAINS,
                "coverage_policy": (
                    "flow_required" if dom in FLOW_REQUIRED_DOMAINS else "flow_preferred_single_stmt_fallback_allowed"
                ),
                "expected_writes": 0,
                "flow_covered_writes": 0,
                "scenario_covered_writes": 0,
                "single_statement_parity_writes": 0,
                "uncovered_writes": 0,
                "flow_write_coverage_pct": 0.0,
            },
        )
        dom_slot["expected_writes"] += 1

        in_flow = any(_manifest_write_matches_record(info, r) for r in pg_prod_write_recs) or (
            (dom, info["function"], tuple(info["tables"])) in pg_native_write_sigs
        )
        matched_scenario = ""
        if not in_flow and scenario_prod_write_recs:
            for sname, srec in scenario_prod_write_recs:
                if _manifest_write_matches_record(info, srec):
                    matched_scenario = sname
                    break
            if not matched_scenario:
                matched_scenario = scenario_native_write_sigs.get((dom, info["function"], tuple(info["tables"])), "")
        summary_item = {
            "domain": dom,
            "sha8": info["sha8"],
            "function": info["function"],
            "tables": list(info["tables"]),
            "match_mode": info["match_mode"],
            "source": info["source"],
        }
        if in_flow:
            dom_slot["flow_covered_writes"] += 1
            flow_covered.append({**summary_item, "coverage_kind": "real_day_flow"})
        elif matched_scenario:
            dom_slot["scenario_covered_writes"] += 1
            scenario_covered.append(
                {**summary_item, "coverage_kind": "scenario_day_flow", "scenario_name": matched_scenario}
            )
        elif _single_stmt_allowed(dom, sha) and any(_probe_covers_item(info, ss) for ss in ss_all_list):
            dom_slot["single_statement_parity_writes"] += 1
            single_stmt_covered.append({**summary_item, "coverage_kind": "single_statement_parity"})
        else:
            dom_slot["uncovered_writes"] += 1
            uncovered_writes.append(summary_item)

    for dom_slot in by_domain.values():
        exp_n = dom_slot["expected_writes"]
        dom_slot["flow_write_coverage_pct"] = (
            round(((dom_slot["flow_covered_writes"] + dom_slot["scenario_covered_writes"]) / exp_n) * 100.0, 2)
            if exp_n
            else 100.0
        )

    cutover_expected = sum(by_domain[d]["expected_writes"] for d in CUTOVER_DOMAINS)
    cutover_flow = sum(
        by_domain[d]["flow_covered_writes"] + by_domain[d]["scenario_covered_writes"] for d in CUTOVER_DOMAINS
    )
    cutover_ss = sum(by_domain[d]["single_statement_parity_writes"] for d in CUTOVER_DOMAINS)
    total_expected = len(expected_writes)
    total_flow_and_scenario = len(flow_covered) + len(scenario_covered)
    total_covered = total_flow_and_scenario + len(single_stmt_covered)
    # Keep flow coverage strictly separate from single-statement parity fallback!
    flow_cov_pct = round((total_flow_and_scenario / total_expected) * 100.0, 2) if total_expected else 0.0
    write_cov_pct = round((total_covered / total_expected) * 100.0, 2) if total_expected else 0.0
    cutover_cov_pct = (
        round(((cutover_flow + cutover_ss) / cutover_expected) * 100.0, 2) if cutover_expected else 0.0
    )

    uncovered_reads: list[dict[str, Any]] = []
    unexplained_uncovered_reads = 0
    for key, info in sorted(expected_reads.items()):
        if key not in pg_all_reads and (info["domain"], info["function"]) not in pg_native_read_funcs:
            reason = info.get("uncovered_reason") or ""
            if not reason:
                unexplained_uncovered_reads += 1
            uncovered_reads.append(
                {
                    "domain": info["domain"],
                    "sha8": info["sha8"],
                    "function": info["function"],
                    "reason": reason or "unexplained_uncovered_read",
                    "explained": bool(reason),
                }
            )

    return {
        "flow_mode": flow_mode,
        "production_registry_loaded": registry.production_loaded,
        "production_registry_statements_run": len(registry.production_hits),
        "handwritten_statements_run": len(registry.handwritten_hits),
        "missing_from_production_registry": len(missing_registry_sql),
        "missing_registry_details": list(missing_registry_sql),
        "executed_functions": list(executed_functions),
        "production_flows_not_run": not_run,
        "expected_daily_write_count": total_expected,
        "executed_daily_write_count": total_covered,
        "flow_covered_write_count": len(flow_covered),
        "scenario_covered_write_count": len(scenario_covered),
        "single_statement_parity_write_count": len(single_stmt_covered),
        "flow_write_coverage_pct": flow_cov_pct,
        "daily_write_coverage_pct": write_cov_pct,
        "cutover_6domain_expected_writes": cutover_expected,
        "cutover_6domain_flow_covered_writes": cutover_flow,
        "cutover_6domain_single_stmt_writes": cutover_ss,
        "cutover_6domain_coverage_pct": cutover_cov_pct,
        "covered_by_real_days": flow_covered,
        "covered_by_scenario_days": scenario_covered,
        "signed_non_daily_exclusions": signed_non_daily_list,
        "pending_non_daily_exclusions": pending_non_daily_list,
        "single_statement_parity_statements": ss_all_list,
        "uncovered_write_statements": uncovered_writes,
        "uncovered_read_statements": uncovered_reads,
        "unexplained_uncovered_read_count": unexplained_uncovered_reads,
        "by_domain": by_domain,
        "total_d1_sql_executed": len(d1_executed_sql),
        "total_pg_sql_executed": len(pg_executed_sql),
    }


# Gaps a reviewed manifest may accept with a written reason. Differences between the engines are never on it.
_ACCEPTABLE_GAP_PREFIXES = ("unrecorded_http:", "stubbed_step:", "flow_without_effect:", "sql_failed_on_both:")


def _run_evidence(
    d1_meta: Mapping[str, Any],
    pg_meta: Mapping[str, Any],
    d1_sql: Sequence[w5b.ExecutedSqlRecord],
    pg_sql: Sequence[w5b.ExecutedSqlRecord],
    expected_daily_sql: Mapping[str, Any] | None,
    single_statement_parity: Sequence[Mapping[str, Any]] | None = None,
) -> dict[str, Any]:
    """SPEC §6.2 #2/#3/#6: What row comparison cannot see — with per-domain & cross-domain attribution."""
    global_blockers: list[str] = []
    domain_blockers: dict[str, list[str]] = defaultdict(list)

    observed_domains_by_fn: dict[str, set[str]] = defaultdict(set)
    for rec in list(d1_sql) + list(pg_sql):
        observed_domains_by_fn[rec.function].add(rec.domain)
    for meta in (d1_meta, pg_meta):
        for step in meta.get("executed_functions") or []:
            fn = str(step.get("function") or "")
            for dom in step.get("domains_touched") or ():
                observed_domains_by_fn[fn].add(str(dom))

    def _add_fn_blocker(fn_name: str, blocker: str) -> None:
        touched = _domains_for_function(fn_name, observed_domains_by_fn)
        if not touched:
            global_blockers.append(blocker)
            return
        for dom in sorted(touched):
            domain_blockers[dom].append(blocker)

    d1_step_by_fn: dict[str, Mapping[str, Any]] = {
        str(s.get("function") or ""): s for s in (d1_meta.get("executed_functions") or [])
    }

    for engine, meta in (("d1", d1_meta), ("pg", pg_meta)):
        for step in meta.get("executed_functions") or []:
            fn_full = str(step["function"])
            short = fn_full.split("::")[-1]
            if step.get("status") != "ok":
                why = step.get("error_code") or step.get("error_type") or step.get("status")
                _add_fn_blocker(fn_full, f"flow_not_completed:{engine}:{short}:{why}")
            elif engine == "d1" and not step.get("rows_changed") and not step.get("kv_writes"):
                _add_fn_blocker(fn_full, f"flow_without_effect:{short}")

    def _errors(meta: Mapping[str, Any]) -> set[tuple[str, str, str]]:
        return {(str(e["function"]), str(e["domain"]), str(e["sha8"])) for e in meta.get("sql_errors") or []}

    d1_err, pg_err = _errors(d1_meta), _errors(pg_meta)
    for _fn, dom, _sha in sorted(pg_err - d1_err):
        domain_blockers[dom].append(f"sql_failed_only_on_pg:{len(pg_err - d1_err)}")
    for _fn, dom, _sha in sorted(d1_err - pg_err):
        domain_blockers[dom].append(f"sql_failed_only_on_d1:{len(d1_err - pg_err)}")

    for _fn, dom, sha in sorted(d1_err & pg_err):
        domain_blockers[dom].append(f"sql_failed_on_both:{sha}")  # same failure twice is still nothing compared

    # An external call or stub only one engine reached means the two runs took different paths.
    def _external(meta: Mapping[str, Any]) -> set[tuple[str, str]]:
        return {
            (str(i.get("function") or ""), f"{i['method']} {i['target']}") for i in meta.get("unrecorded_http") or []
        } | {(str(i.get("function") or ""), f"stub {i['op']}") for i in meta.get("stubbed_calls") or []}

    for fn_full, what in sorted(_external(d1_meta) ^ _external(pg_meta)):
        _add_fn_blocker(fn_full, f"external_call_on_one_engine_only:{what}")

    # A recorded reply hides what was sent: the same URL answers a wrong order size just as happily.
    d1_calls, pg_calls = (
        {(str(c["function"]), str(c["method"]), str(c["target"]), str(c["payload_sha16"]), int(c["count"])) for c in m.get("external_calls") or []}
        for m in (d1_meta, pg_meta)
    )
    for fn_full, method, target, _sha, _cnt in sorted(d1_calls ^ pg_calls):
        _add_fn_blocker(fn_full, f"external_request_mismatch:{method} {target.split('?', 1)[0][:120]}")

    unrecorded_http_by_gap: dict[str, set[str]] = defaultdict(set)
    for item in d1_meta.get("unrecorded_http") or []:
        gap_str = f"unrecorded_http:{item['method']} {item['target']}"
        fn_full = str(item.get("function") or "")
        unrecorded_http_by_gap[gap_str].add(fn_full)
        _add_fn_blocker(fn_full, gap_str)
    for item in d1_meta.get("stubbed_calls") or []:
        gap_str = f"stubbed_step:{item['op']}"
        _add_fn_blocker(str(item.get("function") or ""), gap_str)

    # Same statement, same order of execution: both engines must return the same rows / change the same count.
    def _by_key(records: Sequence[w5b.ExecutedSqlRecord]) -> dict[tuple[str, str, str], list[w5b.ExecutedSqlRecord]]:
        out: dict[tuple[str, str, str], list[w5b.ExecutedSqlRecord]] = defaultdict(list)
        for rec in records:
            if rec.registry_source != "production_native_routing":
                out[(rec.function, rec.domain, rec.sha8)].append(rec)
        return out

    mismatches: list[dict[str, Any]] = []
    d1_by, pg_by = _by_key(d1_sql), _by_key(pg_sql)
    pg_only: dict[str, int] = defaultdict(int)
    for _fn, dom, _sha in set(pg_by) - set(d1_by):
        pg_only[dom] += 1
    for dom, cnt in pg_only.items():
        domain_blockers[dom].append(f"statement_only_on_pg:{cnt}")
    for key in sorted(set(d1_by) & set(pg_by)):
        left, right = d1_by[key], pg_by[key]
        kinds: dict[str, int] = defaultdict(int)
        if len(left) != len(right):
            kinds["execution_count"] += abs(len(left) - len(right))
        ordered = " ORDER BY " in left[0].canonical_sql.upper()
        for a, b in zip(left, right):
            if a.direction == "write":
                kinds["rows_changed"] += int(a.changes != b.changes)
            elif a.rows_digest and b.rows_digest:
                if a.rows_digest != b.rows_digest:
                    kinds["read_rows"] += 1
                elif ordered and a.rows_order_digest != b.rows_order_digest:
                    kinds["read_order"] += 1
        found = {k: v for k, v in kinds.items() if v}
        if found:
            mismatches.append({"function": key[0], "domain": key[1], "sha8": key[2], **found})
            domain_blockers[key[1]].append(f"statement_result_mismatch:{len(mismatches)}")
    if mismatches:
        # Normalize mismatch count token per affected domain
        affected_doms = {m["domain"] for m in mismatches}
        for dom in affected_doms:
            domain_blockers[dom] = [b for b in domain_blockers[dom] if not b.startswith("statement_result_mismatch:")]
            dom_cnt = sum(1 for m in mismatches if m["domain"] == dom)
            domain_blockers[dom].append(f"statement_result_mismatch:{dom_cnt}")

    # Failed single-statement parity probes fail their domain explicitly
    for ss in single_statement_parity or []:
        dom = str(ss.get("domain") or "").strip().lower()
        if not bool(ss.get("matched")):
            domain_blockers[dom].append(f"single_statement_parity_failed:{dom}:{ss.get('sha8', '')}")

    signed_non_daily_keys, _, _ = _extract_non_daily_exclusions(expected_daily_sql)

    if not (expected_daily_sql or {}).get("writes"):
        global_blockers.append("daily_sql_manifest_missing")
    else:
        # The reviewed repo manifest is the floor: later exports may add statements, nobody may drop one
        # unless it has a Claude-signed D1 non-daily exclusion (with reason + cadence).
        reviewed = json.loads(DEFAULT_EXPECTED_DAILY_WRITES_PATH.read_text(encoding="utf-8"))["writes"]
        given = {(str(i.get("domain") or "").lower(), str(i.get("sha8") or "").lower()) for i in expected_daily_sql["writes"]}
        dropped: dict[str, int] = defaultdict(int)
        for i in reviewed:
            key = (str(i["domain"]).lower(), str(i["sha8"]).lower())
            if key not in given and key not in signed_non_daily_keys:
                dropped[str(i["domain"])] += 1
        for dom, cnt in dropped.items():
            domain_blockers[dom].append(f"daily_sql_manifest_incomplete:{dom}:{cnt}")

    # SPEC §6.2 #6: Validate accepted_gaps; unrecorded_http MUST be signed by Claude AND the function
    # must still have mutated rows (every write still ran).
    accepted_reasons: dict[str, str] = {}
    for item in (expected_daily_sql or {}).get("accepted_gaps") or []:
        gap = str(item.get("gap") or "")
        reason = str(item.get("reason") or "").strip()
        signed_by = str(item.get("signed_by") or item.get("reviewer") or "").strip().lower()
        if not gap.startswith(_ACCEPTABLE_GAP_PREFIXES) or not reason:
            raise ValueError(f"w5_accepted_gap_invalid:{gap[:80]}")
        if signed_by != "claude":
            raise ValueError(f"w5_accepted_gap_invalid:requires_claude_signature:{gap[:80]}")
        if gap.startswith("unrecorded_http:"):
            # Verify every calling function that hit this missing HTTP still mutated rows!
            for fn_full in unrecorded_http_by_gap.get(gap, ()):
                step = d1_step_by_fn.get(fn_full)
                if step is not None and (step.get("status") != "ok" or not step.get("rows_changed")):
                    raise ValueError(f"w5_accepted_gap_invalid:writes_not_executed_after_missing_http:{gap[:80]}")
        accepted_reasons[gap] = reason

    changed_d1_recs = [r for r in d1_sql if r.direction == "write" and r.changes > 0]

    no_effect_by_domain: dict[str, int] = defaultdict(int)
    for item in (expected_daily_sql or {}).get("writes") or []:
        dom = str(item.get("domain") or "").strip().lower()
        sha = str(item.get("sha8") or w5b.sql_sha8(str(item.get("d1_sql") or ""))).lower()
        if (dom, sha) in signed_non_daily_keys:
            continue
        if str(item.get("no_effect_reason") or "").strip():
            if str(item.get("signed_by") or "").strip().lower() != "claude":
                raise ValueError(f"w5_no_effect_reason_requires_claude_signature:{item.get('domain')}:{item.get('sha8')}")
            continue
        if any(_manifest_write_matches_record(item, r) for r in changed_d1_recs):
            continue
        if _single_stmt_allowed(dom, sha) and any(_probe_covers_item(item, ss) for ss in single_statement_parity or ()):
            continue
        no_effect_by_domain[dom] += 1
    for dom, cnt in sorted(no_effect_by_domain.items()):
        domain_blockers[dom].append(f"daily_write_without_effect:{cnt}")

    # Filter accepted gaps out of global and per-domain blockers
    filtered_global = sorted({b for b in global_blockers if b not in accepted_reasons})
    filtered_by_domain: dict[str, list[str]] = {}
    all_seen: set[str] = set(global_blockers)
    for dom, blist in domain_blockers.items():
        all_seen.update(blist)
        kept = sorted({b for b in blist if b not in accepted_reasons})
        if kept:
            filtered_by_domain[dom] = kept

    # Cutover blockers = global + 6 cutover domains (learning is reported separately in learning_blockers)
    cutover_blockers = sorted(
        set(filtered_global)
        | {b for dom, blist in filtered_by_domain.items() if dom in CUTOVER_DOMAINS for b in blist}
    )
    learning_blockers = sorted(filtered_by_domain.get("learning", ()))

    changed_pairs = {(r.domain, r.sha8) for r in changed_d1_recs}
    return {
        "blockers": cutover_blockers,
        "global_blockers": filtered_global,
        "domain_blockers": filtered_by_domain,
        "learning_blockers": learning_blockers,
        "accepted_gaps": [{"gap": b, "reason": accepted_reasons[b]} for b in sorted(all_seen) if b in accepted_reasons],
        "sql_errors": {"d1": list(d1_meta.get("sql_errors") or []), "pg": list(pg_meta.get("sql_errors") or [])},
        "unrecorded_http": list(d1_meta.get("unrecorded_http") or []),
        "stubbed_calls": list(d1_meta.get("stubbed_calls") or []),
        "statement_result_mismatches": mismatches,
        "writes_without_effect": sorted(
            {f"{r.domain}:{r.sha8}" for r in d1_sql if r.direction == "write" and (r.domain, r.sha8) not in changed_pairs}
        ),
    }


def _coverage_summary(registry: W5LayeredRegistry) -> dict[str, Any]:
    return {
        "production_registry_loaded": registry.production_loaded,
        "production_registry_statements_run": len(registry.production_hits),
        "handwritten_statements_run": len(registry.handwritten_hits),
        "production_flows_not_run": [f"{phase}:{flow}" for phase, flow in PRODUCTION_FLOWS_NOT_RUN],
    }


_EPHEMERAL_LOCK_TABLES: frozenset[tuple[str, str]] = frozenset(
    {
        ("ops", "scheduler_locks"),
    }
)


def _cutover_blockers_attributed(
    *,
    d1_timings: Mapping[str, Mapping[str, Any]],
    pg_timings: Mapping[str, Mapping[str, Any]],
    registry: W5LayeredRegistry,
    domain_tables: Mapping[str, Sequence[TableComparisonResult]],
    coverage: Mapping[str, Any] | None = None,
    require_all_domains_written: bool = True,
    delete_only_tables: set[tuple[str, str]] | None = None,
) -> tuple[list[str], dict[str, list[str]]]:
    """SPEC §6.2 #3: Attribute every cutover blocker to either global or specific domain(s).

    - `learning` is tracked in `domain_blockers['learning']` and NEVER blocks the 6 cutover domains.
    - `baseline_imprecise` tables are compared for engine parity and labeled `"不能證明數值正確"`
      (never emit a global blocker poisoning clean domains).
    """
    global_out: list[str] = []
    by_dom: dict[str, list[str]] = defaultdict(list)
    cov = coverage or _coverage_summary(registry)
    del_only = delete_only_tables or set()

    for phase in PHASES:
        for engine, timings in (("d1", d1_timings), ("pg", pg_timings)):
            if timings[phase]["status"] != "ok":
                global_out.append(f"phase_no_work:{engine}:{phase}")

    for domain, results in domain_tables.items():
        written = [t for t in results if t.was_written]
        if require_all_domains_written and not written:
            by_dom[domain].append(f"domain_not_exercised:{domain}")
        for t in written:
            if (
                t.sqlite_row_count == 0
                and t.pg_row_count == 0
                and (domain, t.table) not in _EPHEMERAL_LOCK_TABLES
                and (domain, t.table) not in del_only
            ):
                by_dom[domain].append(f"written_table_empty:{domain}.{t.table}")

    if not registry.production_loaded:
        global_out.append("production_registry_missing")
    if registry.handwritten_hits:
        global_out.append(f"handwritten_sql_not_production:{len(registry.handwritten_hits)}")

    missing_details = list(cov.get("missing_registry_details") or [])
    missing_reg = int(cov.get("missing_from_production_registry") or 0)
    if missing_reg > 0:
        if missing_details:
            for dom in sorted({str(m.get("domain") or "").lower() for m in missing_details if m.get("domain")}):
                dom_cnt = sum(1 for m in missing_details if str(m.get("domain") or "").lower() == dom)
                by_dom[dom].append(f"missing_from_production_registry:{dom_cnt}")
        else:
            global_out.append(f"missing_from_production_registry:{missing_reg}")

    not_run = cov.get("production_flows_not_run") or []
    if not_run:
        # Cross-domain function not run -> attribute to EVERY domain touched by those flows
        attributed_any = False
        for entry in not_run:
            fn_part = str(entry).split(":", 1)[1] if ":" in str(entry) else str(entry)
            touched = set(w5b.PRODUCTION_FLOW_DOMAINS.get(fn_part, ()))
            if touched:
                attributed_any = True
                for dom in sorted(touched):
                    by_dom[dom].append(f"production_flows_not_run:{len(not_run)}")
        if not attributed_any:
            global_out.append(f"production_flows_not_run:{len(not_run)}")

    if cov.get("flow_mode") == "production":
        cov_by_dom = cov.get("by_domain") or {}
        if cov_by_dom:
            for dom, slot in sorted(cov_by_dom.items()):
                unc = int(slot.get("uncovered_writes") or 0)
                exp_w = int(slot.get("expected_writes") or 0)
                if unc > 0:
                    by_dom[dom].append(f"uncovered_daily_writes:{dom}:{unc}")
                elif exp_w == 0 and require_all_domains_written:
                    by_dom[dom].append(f"daily_write_coverage_incomplete:{dom}:0%")
        else:
            expected_w = int(cov.get("expected_daily_write_count") or 0)
            write_pct = float(cov.get("daily_write_coverage_pct") or 0.0)
            if expected_w == 0 or write_pct < 100.0:
                global_out.append(f"daily_write_coverage_incomplete:{write_pct}%")

        unexplained_reads = int(cov.get("unexplained_uncovered_read_count") or 0)
        if unexplained_reads > 0:
            read_doms = {
                str(r.get("domain") or "").lower()
                for r in (cov.get("uncovered_read_statements") or [])
                if not r.get("explained") and r.get("domain")
            }
            if read_doms:
                for dom in sorted(read_doms):
                    cnt = sum(
                        1
                        for r in (cov.get("uncovered_read_statements") or [])
                        if not r.get("explained") and str(r.get("domain") or "").lower() == dom
                    )
                    by_dom[dom].append(f"unexplained_uncovered_reads:{cnt}")
            else:
                global_out.append(f"unexplained_uncovered_reads:{unexplained_reads}")

    return sorted(set(global_out)), {d: sorted(set(v)) for d, v in by_dom.items() if v}


def _domain_not_compared_reason(
    domain: str,
    domain_tables: Mapping[str, Sequence[TableComparisonResult]],
    written_tables: set[tuple[str, str]],
) -> str:
    """Why this domain's "0 differences" proves nothing, or "" when it really was compared."""
    if domain not in domain_tables:
        return "not_in_run"
    results = domain_tables[domain]
    if not results:
        return "no_tables"
    excluded, sys_tables = _load_exclusions()
    compared = {t.table for t in results}
    skipped = sorted(
        tbl for dom, tbl in written_tables
        if dom == domain and tbl not in compared and tbl not in sys_tables and (dom, tbl) not in excluded
    )
    if skipped:
        return f"written_tables_skipped:{','.join(skipped)}"
    return "" if any(t.sqlite_row_count or t.pg_row_count or t.diffs for t in results) else "no_rows"


def _cutover_blockers(
    *,
    d1_timings: Mapping[str, Mapping[str, Any]],
    pg_timings: Mapping[str, Mapping[str, Any]],
    registry: W5LayeredRegistry,
    domain_tables: Mapping[str, Sequence[TableComparisonResult]],
    coverage: Mapping[str, Any] | None = None,
    require_all_domains_written: bool = True,
    delete_only_tables: set[tuple[str, str]] | None = None,
) -> list[str]:
    """Flatten global + 6 cutover-domain blockers (learning is reported without blocking cutover)."""
    g_blockers, d_blockers = _cutover_blockers_attributed(
        d1_timings=d1_timings,
        pg_timings=pg_timings,
        registry=registry,
        domain_tables=domain_tables,
        coverage=coverage,
        require_all_domains_written=require_all_domains_written,
        delete_only_tables=delete_only_tables,
    )
    return sorted(
        set(g_blockers)
        | {b for dom, blist in d_blockers.items() if dom in CUTOVER_DOMAINS for b in blist}
    )


def _assert_cassette_has_payloads(cassette: w5c.ExternalCassette, *, flow_mode: str = "production") -> None:
    """Fail closed when a day has no recorded inputs (never fall back to made-up defaults)."""
    day = cassette.trade_date
    if flow_mode == "legacy_sample":
        needed = (
            (cassette.modal_inference, f"pre_market_scoring::{day}", "scores"),
            (cassette.broker_quotes, f"intraday_bars::{day}", "bars"),
            (cassette.broker_quotes, f"eod_closes::{day}", "prices"),
            (cassette.modal_inference, f"post_market_predictions::{day}", "predictions"),
        )
        missing = [key for source, key, field_name in needed if not (source.get(key) or {}).get(field_name)]
        missing += [k for k in ("trading:config", "ml:adaptive_params", f"us:leading:{day}") if not cassette.kv_snapshot.get(k)]
        if missing:
            raise ValueError("w5_cassette_payload_missing:" + ",".join(missing))
        return

    missing: list[str] = []
    if not cassette.kv_snapshot.get("trading:config"):
        missing.append("trading:config")
    # The production functions only see `http_fixtures`; `broker_quotes` is read by the legacy sample alone.
    if not cassette.http_fixtures:
        missing.append(f"http_fixtures::{day}")
    if missing:
        raise ValueError("w5_cassette_payload_missing:" + ",".join(missing))


def _execute_one_day_on_loaded_engines(
    *,
    trade_date: str,
    sqlite_conns: Mapping[str, sqlite3.Connection],
    initial_counts: Mapping[str, Mapping[str, int]],
    baseline_imprecise_tables: Mapping[tuple[str, str], str],
    export_window_utc: Mapping[str, str] | None,
    cassette: w5c.ExternalCassette,
    pg_dsn: str,
    domains: Sequence[str],
    only_written_tables: bool,
    generated_registry_path: Path | None,
    explained_allowlist: Mapping[tuple[str, str, str, str], AllowlistEntry | str] | None,
    pre_market_budget_ms: float,
    pg_sql_mutator: Callable[[str, str], str] | None,
    phase_hooks: Mapping[str, Callable[[str, DualEngineRuntime, w5c.CassetteReplayer], Any]] | None,
    force_redact: bool,
    flow_mode: str,
    bundle_cache_dir: Path,
    account_id: int = 1,
    expected_daily_sql: Mapping[str, Any] | None = None,
    diff_chunk_size: int = DEFAULT_DIFF_CHUNK_SIZE,
    d1_kv_carry: w5c.InMemoryKvStore | None = None,
    pg_kv_carry: w5c.InMemoryKvStore | None = None,
    require_all_domains_written: bool = True,
    official_market_sqlite: str | Path | None = None,
    single_statement_probes: Sequence[Mapping[str, Any]] | None = None,
    allow_missing_http_fallback: bool = False,
    node_timeout_seconds: float = DEFAULT_NODE_TIMEOUT_SECONDS,
    sql_collector: list[dict[str, Any]] | None = None,
    scheduler_job_states: Mapping[str, str] | None = None,
    run_phase: str = DEFAULT_RUN_PHASE,
) -> tuple[dict[str, Any], w5c.InMemoryKvStore, w5c.InMemoryKvStore]:
    """Run one trading day against already-loaded D1 (SQLite) & PG16 state (supports SA #2 carry-forward)."""
    import psycopg  # type: ignore[import-not-found]

    official_market_injected: dict[str, Any] | None = None
    if official_market_sqlite:
        with psycopg.connect(pg_dsn) as inj_pg_conn:
            official_market_injected = inject_official_market_data_for_day(
                trade_date=trade_date,
                official_market_sqlite=official_market_sqlite,
                sqlite_conns=sqlite_conns,
                pg_conn=inj_pg_conn,
            )

    d1_cassette = w5c.CassetteReplayer(cassette, engine_label="d1")
    pg_cassette = w5c.CassetteReplayer(cassette, engine_label="pg")
    for replayer, carry in ((d1_cassette, d1_kv_carry), (pg_cassette, pg_kv_carry)):
        if carry is not None:
            replayer.kv_store = carry.next_day(cassette.kv_snapshot)

    day_clock_utc = f"{trade_date} 05:30:00"
    d1_runtime = DualEngineRuntime("d1", sqlite_transport=LocalSqliteD1Transport(sqlite_conns, now_utc_str=day_clock_utc))
    allow_fallback = flow_mode != "production"
    pg_registry = build_w5_pg_sql_registry(
        generated_registry_path=generated_registry_path,
        pg_sql_mutator=pg_sql_mutator,
        allow_handwritten_fallback=allow_fallback,
    )
    pg_registry.fixed_now_utc = day_clock_utc
    pg_runtime = DualEngineRuntime(
        "pg",
        pg_dsn=pg_dsn,
        pg_registry=pg_registry,
        pg_sql_mutator=pg_sql_mutator,
    )

    # SPEC §6.2 #6: Extract Claude-signed missing-HTTP targets (never self-approved by AGY)
    signed_http_targets: set[str] = set()
    for item in (expected_daily_sql or {}).get("accepted_gaps") or []:
        gap = str(item.get("gap") or "")
        signed_by = str(item.get("signed_by") or item.get("reviewer") or "").strip().lower()
        if gap.startswith("unrecorded_http:") and signed_by == "claude" and str(item.get("reason") or "").strip():
            signed_http_targets.add(gap)

    d1_prod_meta: dict[str, Any] = {}
    pg_prod_meta: dict[str, Any] = {}

    if flow_mode == "production":
        with d1_cassette.active(
            allow_loopback=True,
            allow_missing_http_fallback=allow_missing_http_fallback,
            allowed_missing_http_targets=signed_http_targets,
        ), d1_runtime.active():
            d1_prod_meta = run_production_four_phase_e2e_flow(
                trade_date,
                d1_runtime,
                d1_cassette,
                bundle_cache_dir=bundle_cache_dir,
                account_id=account_id,
                phase_hooks=phase_hooks,
                allow_missing_http_fallback=allow_missing_http_fallback,
                allowed_missing_http_targets=signed_http_targets,
                node_timeout_seconds=node_timeout_seconds,
            )
            d1_timings = d1_prod_meta["timings"]

        with pg_cassette.active(
            allow_loopback=True,
            allow_missing_http_fallback=allow_missing_http_fallback,
            allowed_missing_http_targets=signed_http_targets,
        ), pg_runtime.active():
            pg_prod_meta = run_production_four_phase_e2e_flow(
                trade_date,
                pg_runtime,
                pg_cassette,
                bundle_cache_dir=bundle_cache_dir,
                account_id=account_id,
                phase_hooks=phase_hooks,
                allow_missing_http_fallback=allow_missing_http_fallback,
                allowed_missing_http_targets=signed_http_targets,
                node_timeout_seconds=node_timeout_seconds,
            )
            pg_timings = pg_prod_meta["timings"]
    else:
        with d1_cassette.active(allow_loopback=True), d1_runtime.active(), _pinned_python_clock(day_clock_utc):
            d1_timings = run_four_phase_e2e_flow(trade_date, d1_runtime, d1_cassette, phase_hooks=phase_hooks)

        _set_pg_replay_clock(pg_dsn, day_clock_utc)
        with pg_cassette.active(allow_loopback=True), pg_runtime.active(), _pinned_python_clock(day_clock_utc):
            pg_timings = run_four_phase_e2e_flow(trade_date, pg_runtime, pg_cassette, phase_hooks=phase_hooks)

    # SPEC §6.2 #2: Optional explicit single-statement parity fallback (ONLY for ops/market/research/learning)
    ss_parity_results: list[dict[str, Any]] = []
    if single_statement_probes:
        _set_pg_replay_clock(pg_dsn, day_clock_utc)
        ss_parity_results = run_single_statement_parity_probes(
            probes=single_statement_probes,
            sqlite_conns=sqlite_conns,
            pg_dsn=pg_dsn,
            pg_registry=pg_registry,
            now_utc_str=day_clock_utc,
        )

    # CR r4 #5 + SA #5: Never scale clock tolerance with replay wall-clock duration.
    # All SQL/DEFAULT/JS/Python clocks are pinned deterministically; enforce strict <=2.0s skew cap.
    clock_skew_budget_s = CLOCK_MAX_SKEW_SECONDS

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
            chunk_size=diff_chunk_size,
            baseline_imprecise_tables=baseline_imprecise_tables,
        )

    kv_diffs = d1_cassette.kv_store.diff_keys(
        pg_cassette.kv_store,
        normalize_telemetry_clock=(flow_mode == "production"),
    )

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

    coverage = _compute_production_coverage(
        flow_mode=flow_mode,
        registry=pg_registry,
        d1_executed_sql=d1_runtime.executed_sql,
        pg_executed_sql=pg_runtime.executed_sql,
        executed_functions=pg_prod_meta.get("executed_functions") or d1_prod_meta.get("executed_functions") or [],
        missing_registry_sql=pg_prod_meta.get("missing_registry_sql") or [],
        expected_daily_sql=expected_daily_sql,
        single_statement_parity=ss_parity_results,
    )

    inserted_or_updated: set[tuple[str, str]] = set()
    deleted_tables: set[tuple[str, str]] = set()
    for rec in list(d1_runtime.executed_sql) + list(pg_runtime.executed_sql):
        if rec.direction != "write":
            continue
        upper_sql = rec.canonical_sql.lstrip().upper()
        for tbl in rec.tables_written:
            if upper_sql.startswith("DELETE"):
                deleted_tables.add((rec.domain, tbl))
            else:
                inserted_or_updated.add((rec.domain, tbl))
    delete_only_tables = deleted_tables - inserted_or_updated

    global_blockers, domain_blockers_map = _cutover_blockers_attributed(
        d1_timings=d1_timings,
        pg_timings=pg_timings,
        registry=pg_registry,
        domain_tables=domain_tables,
        coverage=coverage,
        require_all_domains_written=require_all_domains_written,
        delete_only_tables=delete_only_tables,
    )
    if not pre_deadline_ok:
        global_blockers.append("pre_market_deadline_exceeded")
    if kv_diffs:
        global_blockers.append(f"kv_diffs:{len(kv_diffs)}")

    run_evidence: dict[str, Any] = {}
    if flow_mode == "production":
        run_evidence = _run_evidence(
            d1_prod_meta,
            pg_prod_meta,
            d1_runtime.executed_sql,
            pg_runtime.executed_sql,
            expected_daily_sql,
            single_statement_parity=ss_parity_results,
        )
        global_blockers.extend(run_evidence.get("global_blockers") or [])
        for dom, blist in (run_evidence.get("domain_blockers") or {}).items():
            domain_blockers_map.setdefault(dom, []).extend(blist)
        if _PRECISION_MANIFEST_MISSING in baseline_imprecise_tables:
            global_blockers.append("baseline_precision_manifest_missing")
        if only_written_tables:
            global_blockers.append("untouched_tables_not_compared")
        if allow_missing_http_fallback:
            global_blockers.append("diagnostic_mode:missing_http_answered_503")  # a diagnostic run is never evidence
        proxy = pg_prod_meta.get("node_pg_proxy") or {}
        if not proxy.get("active") or int(proxy.get("sql_count") or 0) <= 0:
            global_blockers.append("node_pg_proxy_not_exercised")  # SPEC §6.2 #5: screener must go through PR #980's proxy
        injected = {t["table"] for t in (official_market_injected or {}).get("tables") or []}
        if "stock_prices" not in injected:
            global_blockers.append("official_market_data_missing")  # SPEC §6.2 #4: post-market then has no input

    # 12/28 12:12 SA ruling: verify rebuilt cassette round-trip status & provenance sources
    fixture_provenance = cassette.fixture_provenance()
    official_roundtrip = (cassette.metadata or {}).get("official_fixture_roundtrip")
    if isinstance(official_roundtrip, Mapping):
        if official_roundtrip.get("verified") is False or bool(official_roundtrip.get("mismatches")):
            global_blockers.append(
                f"official_fixture_roundtrip_mismatch:{len(official_roundtrip.get('mismatches') or []) or 1}"
            )
    if flow_mode == "production":
        global_blockers.extend(cassette.fixture_provenance_blockers())

    # 12/28 SA ruling #1: enforce PAUSED condition for conditional market exclusions
    # (pre_cutover -> NO_GO; dry_run -> market CONDITIONAL_PASS listing unpaused jobs, never GO or overall NO_GO).
    norm_run_phase = _normalize_run_phase(run_phase)
    exclusion_conditions: dict[str, Any] = {}
    domain_conditional_unpaused: dict[str, list[dict[str, str]]] = {}
    mkt_paused_blockers, mkt_cond = _evaluate_market_exclusion_paused_jobs(
        coverage.get("signed_non_daily_exclusions") or [],
        scheduler_job_states,
        flow_mode=flow_mode,
        run_phase=norm_run_phase,
    )
    if mkt_cond is not None:
        exclusion_conditions["market_retention_exclusions"] = mkt_cond
        if mkt_paused_blockers:
            domain_blockers_map.setdefault("market", []).extend(mkt_paused_blockers)
        mkt_conditional_unpaused = list(mkt_cond.get("conditional_pass_unpaused_jobs") or [])
        if mkt_conditional_unpaused:
            domain_conditional_unpaused["market"] = mkt_conditional_unpaused

    report_domains = [*domains, *(d for d in CUTOVER_DOMAINS if d not in domains)]
    not_compared = {d: _domain_not_compared_reason(d, domain_tables, written_union) for d in report_domains}
    for dom, reason in not_compared.items():
        if reason:
            domain_blockers_map.setdefault(dom, []).append(f"domain_not_compared:{dom}:{reason}")

    global_blockers = sorted(set(global_blockers))
    domain_blockers_map = {dom: sorted(set(blist)) for dom, blist in domain_blockers_map.items() if blist}

    # SPEC §6.2 #3: Per-domain GO/NO_GO verdicts; learning reported without blocking the 6 cutover domains.
    domain_reports: dict[str, Any] = {}
    all_diffs: list[dict[str, Any]] = []
    unexplained_diffs: list[dict[str, Any]] = []
    imprecise_tables_out: list[dict[str, Any]] = []
    cutover_comparison_go = len(kv_diffs) == 0
    cutover_overall_go = len(global_blockers) == 0 and len(kv_diffs) == 0 and pre_deadline_ok

    for domain in report_domains:
        in_cutover = domain in CUTOVER_DOMAINS
        tbl_results = domain_tables.get(domain, [])
        dom_diffs = [d.to_dict() for t in tbl_results for d in t.diffs]
        dom_unexplained = [d for d in dom_diffs if not d["explained"]]
        dom_written_count = sum(1 for t in tbl_results if t.was_written)
        dom_imprecise = [
            {
                "domain": domain,
                "table": t.table,
                "reason": t.baseline_imprecise_reason,
                "value_correctness_proven": False,
                "value_correctness_note": BASELINE_IMPRECISE_CAVEAT,
            }
            for t in tbl_results
            if t.baseline_imprecise
        ]
        imprecise_tables_out.extend(dom_imprecise)
        # SPEC §6.2 #3: baseline_imprecise tables are still compared for engine parity;
        # matching rows pass engine parity with explicit "不能證明數值正確" caveat.
        dom_compare_verdict = "GO" if not dom_unexplained and not not_compared[domain] else "NO_GO"
        dom_specific_blockers = list(domain_blockers_map.get(domain, ()))
        if dom_unexplained:
            dom_specific_blockers.append(f"unexplained_diffs:{domain}:{len(dom_unexplained)}")
        dom_all_blockers = sorted(set(global_blockers) | set(dom_specific_blockers))
        dom_unpaused = list(domain_conditional_unpaused.get(domain, ()))
        if dom_compare_verdict == "GO" and pre_deadline_ok and not dom_all_blockers:
            dom_cutover_verdict = CONDITIONAL_PASS_VERDICT if dom_unpaused else "GO"
        else:
            dom_cutover_verdict = "NO_GO"

        if in_cutover:
            if dom_compare_verdict != "GO":
                cutover_comparison_go = False
            if dom_cutover_verdict != "GO":
                cutover_overall_go = False

        all_diffs.extend(dom_diffs)
        unexplained_diffs.extend(dom_unexplained)
        domain_reports[domain] = {
            "domain": domain,
            "in_cutover_scope": in_cutover,
            "comparison_verdict": dom_compare_verdict,
            "cutover_verdict": dom_cutover_verdict,
            "cutover_verdict_label_zh": CONDITIONAL_PASS_LABEL_ZH if dom_cutover_verdict == CONDITIONAL_PASS_VERDICT else "",
            "unpaused_jobs": dom_unpaused,
            "blockers": dom_all_blockers,
            "domain_blockers": sorted(set(dom_specific_blockers)),
            "tables_compared": len(tbl_results),
            "written_tables_compared": dom_written_count,
            "baseline_imprecise_count": len(dom_imprecise),
            "baseline_imprecise_note": BASELINE_IMPRECISE_CAVEAT if dom_imprecise else "",
            "total_diff_entries": len(dom_diffs),
            "unexplained_diff_entries": len(dom_unexplained),
            "unexplained_diff_count": sum(int(d["diff_count"]) for d in dom_unexplained),
            "tables": [t.to_dict() for t in tbl_results if (t.was_written or not t.ok or t.baseline_imprecise)],
        }

    # Cutover blockers = global + 6 cutover domains (learning blockers kept separate in `learning_blockers`)
    cutover_blockers = sorted(
        set(global_blockers)
        | {b for dom in CUTOVER_DOMAINS for b in domain_blockers_map.get(dom, ())}
    )
    learning_blockers = sorted(domain_blockers_map.get("learning", ()))

    quote_source = str((cassette.metadata or {}).get("quote_source") or cassette.input_source_kind())
    quote_disclosure = str((cassette.metadata or {}).get("quote_source_disclosure") or "")

    if sql_collector is not None:
        sql_collector.append(
            {
                "trade_date": trade_date,
                "d1_sql": list(d1_runtime.executed_sql),
                "pg_sql": list(pg_runtime.executed_sql),
                "executed_functions": list(pg_prod_meta.get("executed_functions") or d1_prod_meta.get("executed_functions") or []),
                "missing_registry_sql": list(pg_prod_meta.get("missing_registry_sql") or []),
                "single_statement_parity": list(ss_parity_results),
                "registry": pg_registry,
            }
        )

    cutover_any_no_go = any(domain_reports[dom]["cutover_verdict"] == "NO_GO" for dom in CUTOVER_DOMAINS) or not (
        len(global_blockers) == 0 and len(kv_diffs) == 0 and pre_deadline_ok
    )
    cutover_any_conditional = any(domain_reports[dom]["cutover_verdict"] == CONDITIONAL_PASS_VERDICT for dom in CUTOVER_DOMAINS)
    overall_cutover_verdict = (
        "NO_GO"
        if cutover_any_no_go
        else (CONDITIONAL_PASS_VERDICT if cutover_any_conditional else ("GO" if cutover_overall_go else "NO_GO"))
    )

    report = {
        "schema_version": REPORT_SCHEMA_VERSION,
        "trade_date": trade_date,
        "flow_mode": flow_mode,
        "run_phase": norm_run_phase,
        "pg_adapter_mode": pg_prod_meta.get("pg_adapter_mode") or ("ts_pgD1Adapter_direct" if flow_mode == "production" else "python_pg_d1_adapter"),
        "node_pg_proxy": pg_prod_meta.get("node_pg_proxy") or {"active": False, "proxy_class": None, "port": None, "sql_count": 0},
        "comparison_verdict": "GO" if cutover_comparison_go else "NO_GO",
        "cutover_verdict": overall_cutover_verdict,
        "cutover_verdict_label_zh": CONDITIONAL_PASS_LABEL_ZH if overall_cutover_verdict == CONDITIONAL_PASS_VERDICT else "",
        "cutover_blockers": cutover_blockers,
        "global_blockers": global_blockers,
        "learning_blockers": learning_blockers,
        "domain_verdicts": {dom: domain_reports[dom]["cutover_verdict"] for dom in report_domains},
        "coverage": coverage,
        "run_evidence": run_evidence,
        "official_market_data_injected": official_market_injected,
        "quote_source": quote_source,
        "quote_source_disclosure": quote_disclosure,
        "input_source": cassette.input_source_kind(),
        "fixture_provenance": fixture_provenance,
        "official_fixture_roundtrip": dict(official_roundtrip) if isinstance(official_roundtrip, Mapping) else None,
        "exclusion_conditions": exclusion_conditions,
        "baseline_imprecise_tables": imprecise_tables_out,
        "export_window_utc": dict(export_window_utc) if export_window_utc else None,
        "phases_executed": [
            p for p in PHASES if d1_timings[p]["status"] == "ok" and pg_timings[p]["status"] == "ok"
        ],
        "phase_latency": phase_latency,
        "pre_market_sql_profile": build_pre_market_sql_profile(pg_runtime.executed_sql),
        "pre_market_tx_count": int(pg_runtime.pre_market_tx_count),
        "pre_market_tx_setup_round_trips": int(pg_runtime.pre_market_tx_setup_round_trips),
        "pre_market_deadline_check": {
            "deadline_tw": "08:45",
            "budget_ms": float(pre_market_budget_ms),
            "d1_ms": pre_d1_ms,
            "pg_ms": pre_pg_ms,
            "delta_ms": round(pre_pg_ms - pre_d1_ms, 3),
            "passed": pre_deadline_ok,
            "represents_production_latency": False,
            "note": LOCAL_LATENCY_NOTE,
        },
        "domains": domain_reports,
        "diffs": all_diffs,
        "unexplained_diff_rows": unexplained_diffs,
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
    return report, d1_cassette.kv_store, pg_cassette.kv_store


_COVERAGE_BLOCKER_PREFIXES = ("uncovered_daily_writes:", "daily_write_without_effect:")


def apply_prior_parity_coverage(report: dict[str, Any], prior: Mapping[str, Any], expected_daily_sql: Mapping[str, Any] | None) -> None:
    """SA D2 + D5 (T-1 day): one day cannot reach every low-frequency statement; the GO 3-day run already did.

    Only coverage blockers may go, only for the same manifest, and never for a statement D1 ran today that PG did not.
    """
    if (
        prior.get("mode") != "multi_day"
        or prior.get("cutover_verdict") != "GO"
        or prior.get("expected_daily_sql_sha256") != _manifest_sha256(expected_daily_sql)
    ):
        raise ValueError("w5_prior_parity_report_must_be_go_with_same_manifest")
    manifest_keys = {
        (str(i.get("domain") or "").lower(), str(i.get("sha8") or w5b.sql_sha8(str(i.get("d1_sql") or ""))).lower())
        for i in (expected_daily_sql or {}).get("writes") or []
    }
    left = {
        str(i["domain"])
        for i in report["coverage"]["uncovered_write_statements"]
        if (str(i["domain"]), str(i["sha8"]).lower()) not in manifest_keys
    }

    def _keep(dom: str, blocker: str) -> bool:
        return dom in left or not blocker.startswith(_COVERAGE_BLOCKER_PREFIXES)

    for dom, slot in report["domains"].items():
        slot["blockers"] = [b for b in slot["blockers"] if _keep(dom, b)]
        slot["domain_blockers"] = [b for b in slot["domain_blockers"] if _keep(dom, b)]
        slot["cutover_verdict"] = "GO" if slot["comparison_verdict"] == "GO" and not slot["blockers"] else "NO_GO"
        report["domain_verdicts"][dom] = slot["cutover_verdict"]
    report["cutover_blockers"] = sorted({b for d in CUTOVER_DOMAINS for b in report["domains"][d]["blockers"]})
    report["cutover_verdict"] = (
        "GO" if all(report["domains"][d]["cutover_verdict"] == "GO" for d in CUTOVER_DOMAINS) else "NO_GO"
    )
    report["coverage_proven_by_prior_report_sha256"] = str(prior.get("raw_output_sha256") or "")


def run_single_day_e2e_parity(
    *,
    trade_date: str,
    snapshot_dir: str | Path,
    cassette: w5c.ExternalCassette,
    pg_dsn: str,
    domains: Sequence[str] = ALL_DOMAINS,
    only_written_tables: bool = False,
    generated_registry_path: Path | None = DEFAULT_GENERATED_REGISTRY_PATH,
    explained_allowlist: Mapping[tuple[str, str, str, str], AllowlistEntry | str] | None = None,
    pre_market_budget_ms: float = DEFAULT_PRE_MARKET_BUDGET_MS,
    pg_sql_mutator: Callable[[str, str], str] | None = None,
    phase_hooks: Mapping[str, Callable[[str, DualEngineRuntime, w5c.CassetteReplayer], Any]] | None = None,
    force_redact: bool = False,
    flow_mode: str = "production",
    account_id: int = 1,
    expected_daily_sql: Mapping[str, Any] | None = None,
    diff_chunk_size: int = DEFAULT_DIFF_CHUNK_SIZE,
    require_all_domains_written: bool = True,
    official_market_sqlite: str | Path | None = None,
    single_statement_probes: Sequence[Mapping[str, Any]] | None = None,
    allow_missing_http_fallback: bool = False,
    node_timeout_seconds: float = DEFAULT_NODE_TIMEOUT_SECONDS,
    target: str | None = None,
    git_sha: str | None = None,
    receipt_kind: str = "prev_trading_day_parity",
    sql_collector: list[dict[str, Any]] | None = None,
    prior_parity_report: Mapping[str, Any] | None = None,
    scheduler_job_states: Mapping[str, str] | None = None,
    run_phase: str = DEFAULT_RUN_PHASE,
) -> dict[str, Any]:
    """Run one trading day's full 4-phase E2E D1 vs PG16 parity replay and return structured report."""
    started_at = _utc_now_iso()
    pnp.assert_safe_local_test_dsn(pg_dsn)
    if cassette.trade_date != trade_date:
        raise ValueError("w5_cassette_trade_date_mismatch")
    _assert_cassette_has_payloads(cassette, flow_mode=flow_mode)

    loader = DualEngineSnapshotLoader(snapshot_dir, pg_dsn, domains=domains)
    try:
        sqlite_conns, initial_counts = loader.load()
        bundle_cache_dir = Path(loader._tmpdir.name) / "_bundle_cache" if loader._tmpdir else Path(snapshot_dir).resolve().parent / ".w5_bundle_cache"
        report, _d1_kv, _pg_kv = _execute_one_day_on_loaded_engines(
            trade_date=trade_date,
            sqlite_conns=sqlite_conns,
            initial_counts=initial_counts,
            baseline_imprecise_tables=loader.baseline_imprecise_tables,
            export_window_utc=loader.export_window_utc,
            cassette=cassette,
            pg_dsn=pg_dsn,
            domains=domains,
            only_written_tables=only_written_tables,
            generated_registry_path=generated_registry_path,
            explained_allowlist=explained_allowlist,
            pre_market_budget_ms=pre_market_budget_ms,
            pg_sql_mutator=pg_sql_mutator,
            phase_hooks=phase_hooks,
            force_redact=force_redact,
            flow_mode=flow_mode,
            bundle_cache_dir=bundle_cache_dir,
            account_id=account_id,
            expected_daily_sql=expected_daily_sql,
            diff_chunk_size=diff_chunk_size,
            require_all_domains_written=require_all_domains_written,
            official_market_sqlite=official_market_sqlite,
            single_statement_probes=single_statement_probes,
            allow_missing_http_fallback=allow_missing_http_fallback,
            node_timeout_seconds=node_timeout_seconds,
            sql_collector=sql_collector,
            scheduler_job_states=scheduler_job_states,
            run_phase=run_phase,
        )
        report["expected_daily_sql_sha256"] = _manifest_sha256(expected_daily_sql)
        if prior_parity_report is not None:
            apply_prior_parity_coverage(report, prior_parity_report, expected_daily_sql)
        return _attach_receipt_metadata(
            report,
            receipt_kind=receipt_kind,
            git_sha=_resolve_git_sha(git_sha),
            started_at=started_at,
            finished_at=_utc_now_iso(),
            target=_infer_target_label(pg_dsn, target),
        )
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
    explained_allowlist: Mapping[tuple[str, str, str, str], AllowlistEntry | str] | None = None,
    pre_market_budget_ms: float = DEFAULT_PRE_MARKET_BUDGET_MS,
    pg_sql_mutator: Callable[[str, str], str] | None = None,
    force_redact: bool = False,
    flow_mode: str = "production",
    carry_forward: bool | None = None,
    account_id: int = 1,
    expected_daily_sql: Mapping[str, Any] | None = None,
    diff_chunk_size: int = DEFAULT_DIFF_CHUNK_SIZE,
    require_all_domains_written: bool = True,
    official_market_sqlite: str | Path | None = None,
    single_statement_probes: Sequence[Mapping[str, Any]] | None = None,
    allow_missing_http_fallback: bool = False,
    node_timeout_seconds: float = DEFAULT_NODE_TIMEOUT_SECONDS,
    target: str | None = None,
    git_sha: str | None = None,
    receipt_kind: str = "three_day_parity",
    scenario_days: Sequence[Mapping[str, Any]] | None = None,
    scheduler_job_states: Mapping[str, str] | None = None,
    run_phase: str = DEFAULT_RUN_PHASE,
) -> dict[str, Any]:
    """Run W5 4-phase E2E parity across multiple trading days (e.g. 12/28 -> 12/29 -> 12/30).

    SA #2: When `carry_forward=True` (or auto-detected when `snapshot_root` directly holds
    `<domain>.sqlite` files), loads the baseline ONCE before Day 1 and carries forward live
    SQLite, PG16, and KV state continuously across all days without reloading between days!

    SA Decision D2:
      - Denominator write coverage is aggregated across the 3-day UNION (every required statement
        hit with effect at least once across the 3 days).
      - Optional `scenario_days` execute REAL production functions on isolated snapshot copies
        to trigger rare conditions (e.g. trading halt, ex-dividend) and are reported separately
        in `covered_by_scenario_days` vs `covered_by_real_days`.
    """
    started_at = _utc_now_iso()
    if not days:
        raise ValueError("days_must_not_be_empty")
    if len({str(d).strip() for d in days}) != len(days):
        raise ValueError("days_must_be_distinct")
    if [str(d).strip() for d in days] != sorted(str(d).strip() for d in days):
        raise ValueError("days_must_be_ascending")  # each day starts from the previous day's own result
    pnp.assert_safe_local_test_dsn(pg_dsn)

    snap_root = Path(snapshot_root)
    cas_root = Path(cassette_root)

    has_direct_baseline = any((snap_root / f"{dom}.sqlite").is_file() for dom in domains)
    effective_carry = has_direct_baseline if carry_forward is None else bool(carry_forward)

    per_day: list[dict[str, Any]] = []
    real_day_sql_runs: list[dict[str, Any]] = []

    def _load_day_cassette(day_str: str) -> w5c.ExternalCassette:
        day_cas_path = cas_root / f"{day_str}.json"
        if not day_cas_path.is_file():
            day_cas_path = cas_root / day_str / "cassette.json"
        return w5c.ExternalCassette.load(day_cas_path)

    if effective_carry:
        baseline_dir = snap_root if has_direct_baseline else (snap_root / str(days[0]).strip())
        loader = DualEngineSnapshotLoader(baseline_dir, pg_dsn, domains=domains)
        try:
            sqlite_conns, initial_counts = loader.load()
            bundle_cache_dir = Path(loader._tmpdir.name) / "_bundle_cache" if loader._tmpdir else baseline_dir.resolve().parent / ".w5_bundle_cache"
            d1_kv_carry: w5c.InMemoryKvStore | None = None
            pg_kv_carry: w5c.InMemoryKvStore | None = None
            for day in days:
                day_str = str(day).strip()
                cassette = _load_day_cassette(day_str)
                if cassette.trade_date != day_str:
                    raise ValueError("w5_cassette_trade_date_mismatch")
                _assert_cassette_has_payloads(cassette, flow_mode=flow_mode)
                res, d1_kv_carry, pg_kv_carry = _execute_one_day_on_loaded_engines(
                    trade_date=day_str,
                    sqlite_conns=sqlite_conns,
                    initial_counts=initial_counts,
                    baseline_imprecise_tables=loader.baseline_imprecise_tables,
                    export_window_utc=loader.export_window_utc,
                    cassette=cassette,
                    pg_dsn=pg_dsn,
                    domains=domains,
                    only_written_tables=only_written_tables,
                    generated_registry_path=generated_registry_path,
                    explained_allowlist=explained_allowlist,
                    pre_market_budget_ms=pre_market_budget_ms,
                    pg_sql_mutator=pg_sql_mutator,
                    phase_hooks=None,
                    force_redact=force_redact,
                    flow_mode=flow_mode,
                    bundle_cache_dir=bundle_cache_dir,
                    account_id=account_id,
                    expected_daily_sql=expected_daily_sql,
                    diff_chunk_size=diff_chunk_size,
                    d1_kv_carry=d1_kv_carry,
                    pg_kv_carry=pg_kv_carry,
                    require_all_domains_written=require_all_domains_written,
                    official_market_sqlite=official_market_sqlite,
                    single_statement_probes=single_statement_probes,
                    allow_missing_http_fallback=allow_missing_http_fallback,
                    node_timeout_seconds=node_timeout_seconds,
                    sql_collector=real_day_sql_runs,
                    scheduler_job_states=scheduler_job_states,
                    run_phase=run_phase,
                )
                per_day.append(res)
        finally:
            loader.close()
    else:
        for day in days:
            day_str = str(day).strip()
            day_snap = snap_root / day_str
            cassette = _load_day_cassette(day_str)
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
                flow_mode=flow_mode,
                account_id=account_id,
                expected_daily_sql=expected_daily_sql,
                diff_chunk_size=diff_chunk_size,
                require_all_domains_written=require_all_domains_written,
                official_market_sqlite=official_market_sqlite,
                single_statement_probes=single_statement_probes,
                allow_missing_http_fallback=allow_missing_http_fallback,
                node_timeout_seconds=node_timeout_seconds,
                sql_collector=real_day_sql_runs,
                scheduler_job_states=scheduler_job_states,
                run_phase=run_phase,
            )
            per_day.append(res)

    # SA Decision D2: Execute optional scenario days on fresh isolated copies via REAL production functions.
    scenario_reports: list[dict[str, Any]] = []
    scenario_pg_sql_tagged: list[tuple[str, w5b.ExecutedSqlRecord]] = []
    scenario_d1_changed_writes: list[w5b.ExecutedSqlRecord] = []
    for idx, sc in enumerate(scenario_days or ()):
        sc_name = str(sc.get("name") or f"scenario_{idx + 1}").strip()
        sc_date = str(sc.get("trade_date") or "").strip()
        sc_snap = Path(str(sc.get("snapshot_dir") or ""))
        sc_cas_raw = sc.get("cassette")
        if not sc_date or not sc_snap.is_dir() or not sc_cas_raw:
            raise ValueError(f"w5_scenario_day_invalid:{sc_name}")
        sc_cas = sc_cas_raw if isinstance(sc_cas_raw, w5c.ExternalCassette) else w5c.ExternalCassette.load(str(sc_cas_raw))
        sc_sql_runs: list[dict[str, Any]] = []
        sc_rep = run_single_day_e2e_parity(
            trade_date=sc_date,
            snapshot_dir=sc_snap,
            cassette=sc_cas,
            pg_dsn=pg_dsn,
            domains=domains,
            only_written_tables=only_written_tables,
            generated_registry_path=generated_registry_path,
            explained_allowlist=explained_allowlist,
            pre_market_budget_ms=pre_market_budget_ms,
            pg_sql_mutator=pg_sql_mutator,
            force_redact=force_redact,
            flow_mode=flow_mode,
            account_id=account_id,
            expected_daily_sql=expected_daily_sql,
            diff_chunk_size=diff_chunk_size,
            require_all_domains_written=False,
            official_market_sqlite=sc.get("official_market_sqlite") or official_market_sqlite,
            single_statement_probes=None,  # D2: scenario days MUST run real functions, never direct SQL probes
            allow_missing_http_fallback=allow_missing_http_fallback,
            node_timeout_seconds=node_timeout_seconds,
            sql_collector=sc_sql_runs,
            scheduler_job_states=scheduler_job_states,
            run_phase=run_phase,
        )
        sc_rep["scenario_name"] = sc_name
        scenario_reports.append(sc_rep)
        for run_sql in sc_sql_runs:
            for r in run_sql.get("pg_sql") or ():
                scenario_pg_sql_tagged.append((sc_name, r))
            for r in run_sql.get("d1_sql") or ():
                if r.direction == "write" and r.changes > 0:
                    scenario_d1_changed_writes.append(r)

    # SA Decision D2: Compute 3-day (+ scenario) UNION coverage for production mode.
    union_coverage: dict[str, Any] = per_day[-1]["coverage"] if per_day else {}
    union_domain_coverage_blockers: dict[str, list[str]] = defaultdict(list)
    if flow_mode == "production" and real_day_sql_runs:
        all_real_d1_sql = [r for run_sql in real_day_sql_runs for r in run_sql["d1_sql"]]
        all_real_pg_sql = [r for run_sql in real_day_sql_runs for r in run_sql["pg_sql"]]
        all_exec_fns = [fn for run_sql in real_day_sql_runs for fn in run_sql["executed_functions"]]
        all_missing_reg = [m for run_sql in real_day_sql_runs for m in run_sql["missing_registry_sql"]]
        all_ss_parity = [ss for run_sql in real_day_sql_runs for ss in run_sql["single_statement_parity"]]
        union_reg = real_day_sql_runs[-1]["registry"]
        union_coverage = _compute_production_coverage(
            flow_mode=flow_mode,
            registry=union_reg,
            d1_executed_sql=all_real_d1_sql,
            pg_executed_sql=all_real_pg_sql,
            executed_functions=all_exec_fns,
            missing_registry_sql=all_missing_reg,
            expected_daily_sql=expected_daily_sql,
            single_statement_parity=all_ss_parity,
            scenario_pg_executed_sql=scenario_pg_sql_tagged,
        )
        # Re-evaluate coverage & write-effect blockers on the 3-day + scenario UNION
        for dom, slot in sorted((union_coverage.get("by_domain") or {}).items()):
            unc = int(slot.get("uncovered_writes") or 0)
            exp_w = int(slot.get("expected_writes") or 0)
            if unc > 0:
                union_domain_coverage_blockers[dom].append(f"uncovered_daily_writes:{dom}:{unc}")
            elif exp_w == 0 and require_all_domains_written:
                union_domain_coverage_blockers[dom].append(f"daily_write_coverage_incomplete:{dom}:0%")
        signed_non_daily_keys, _, _ = _extract_non_daily_exclusions(expected_daily_sql)
        union_changed_d1 = [r for r in all_real_d1_sql if r.direction == "write" and r.changes > 0] + scenario_d1_changed_writes
        union_no_effect: dict[str, int] = defaultdict(int)
        for item in (expected_daily_sql or {}).get("writes") or []:
            dom = str(item.get("domain") or "").strip().lower()
            sha = str(item.get("sha8") or w5b.sql_sha8(str(item.get("d1_sql") or ""))).lower()
            if (dom, sha) in signed_non_daily_keys:
                continue
            if str(item.get("no_effect_reason") or "").strip():
                continue
            if any(_manifest_write_matches_record(item, r) for r in union_changed_d1):
                continue
            if _single_stmt_allowed(dom, sha) and any(_probe_covers_item(item, ss) for ss in all_ss_parity):
                continue
            union_no_effect[dom] += 1
        for dom, cnt in sorted(union_no_effect.items()):
            union_domain_coverage_blockers[dom].append(f"daily_write_without_effect:{cnt}")

    def _is_per_day_coverage_blocker(b: str) -> bool:
        return b.startswith(("uncovered_daily_writes:", "daily_write_without_effect:", "daily_write_coverage_incomplete:"))

    multi_global_blockers: list[str] = sorted(
        {b for r in per_day for b in (r.get("global_blockers") or [])}
        | {b for r in scenario_reports for b in (r.get("global_blockers") or [])}
    )
    if len(per_day) < MIN_CUTOVER_DAYS:
        multi_global_blockers.append(f"fewer_than_{MIN_CUTOVER_DAYS}_days:{len(per_day)}")
    if not effective_carry:
        multi_global_blockers.append("days_not_carried_forward")  # SA #2: three separate reloads are not three continuous days
    multi_global_blockers = sorted(set(multi_global_blockers))

    # SPEC §6.2 #3 & SA D2: Per-domain rollup with 3-day (+ scenario) union coverage;
    # learning reported independently without blocking the 6 cutover domains.
    domain_rollup: dict[str, Any] = {}
    report_domains = [*domains, *(d for d in CUTOVER_DOMAINS if d not in domains)]
    for domain in report_domains:
        in_cutover = domain in CUTOVER_DOMAINS
        day_verdicts = {r["trade_date"]: r["domains"][domain]["cutover_verdict"] for r in per_day}
        day_compare = {r["trade_date"]: r["domains"][domain]["comparison_verdict"] for r in per_day}
        unexplained_total = sum(int(r["domains"][domain]["unexplained_diff_count"]) for r in per_day) + sum(
            int(r["domains"][domain]["unexplained_diff_count"]) for r in scenario_reports
        )
        per_day_non_cov = {
            b
            for r in per_day
            for b in (r["domains"][domain].get("blockers") or [])
            if not (flow_mode == "production" and _is_per_day_coverage_blocker(b))
        }
        sc_non_cov = {
            b
            for r in scenario_reports
            for b in (r["domains"][domain].get("blockers") or [])
            if not _is_per_day_coverage_blocker(b)
        }
        dom_blockers = sorted(
            set(multi_global_blockers)
            | per_day_non_cov
            | sc_non_cov
            | set(union_domain_coverage_blockers.get(domain, ()))
        )
        all_compare_go = all(v == "GO" for v in day_compare.values()) and all(
            r["domains"][domain]["comparison_verdict"] == "GO" for r in scenario_reports
        )
        dom_unpaused_jobs: list[dict[str, str]] = []
        seen_unpaused: set[tuple[str, str]] = set()
        for r in per_day:
            for item in r["domains"][domain].get("unpaused_jobs") or []:
                pair = (str(item.get("job") or ""), str(item.get("state") or ""))
                if pair not in seen_unpaused:
                    seen_unpaused.add(pair)
                    dom_unpaused_jobs.append({"job": pair[0], "state": pair[1]})
        dom_go = (
            len(per_day) >= MIN_CUTOVER_DAYS
            and effective_carry
            and all_compare_go
            and not dom_blockers
        )
        dom_verdict = (
            "NO_GO"
            if not dom_go
            else (CONDITIONAL_PASS_VERDICT if dom_unpaused_jobs else "GO")
        )
        imprecise_cnt = max((int(r["domains"][domain].get("baseline_imprecise_count") or 0) for r in per_day), default=0)
        domain_rollup[domain] = {
            "domain": domain,
            "in_cutover_scope": in_cutover,
            "comparison_verdict": "GO" if all_compare_go else "NO_GO",
            "cutover_verdict": dom_verdict,
            "cutover_verdict_label_zh": CONDITIONAL_PASS_LABEL_ZH if dom_verdict == CONDITIONAL_PASS_VERDICT else "",
            "unpaused_jobs": dom_unpaused_jobs,
            "blockers": dom_blockers,
            "baseline_imprecise_count": imprecise_cnt,
            "baseline_imprecise_note": BASELINE_IMPRECISE_CAVEAT if imprecise_cnt else "",
            "days_passed": sum(1 for v in day_verdicts.values() if v in ("GO", CONDITIONAL_PASS_VERDICT)),
            "days_total": len(per_day),
            "unexplained_diff_count": unexplained_total,
            "by_day": day_verdicts,
        }

    blockers = sorted(
        set(multi_global_blockers)
        | {b for dom in CUTOVER_DOMAINS for b in domain_rollup[dom]["blockers"]}
    )
    learning_blockers = sorted(domain_rollup["learning"]["blockers"]) if "learning" in domain_rollup else []
    overall_no_go = bool(blockers) or any(
        domain_rollup[dom]["cutover_verdict"] == "NO_GO" for dom in CUTOVER_DOMAINS
    )
    overall_conditional = any(
        domain_rollup[dom]["cutover_verdict"] == CONDITIONAL_PASS_VERDICT for dom in CUTOVER_DOMAINS
    )
    overall_multi_verdict = (
        "NO_GO"
        if overall_no_go
        else (CONDITIONAL_PASS_VERDICT if overall_conditional else "GO")
    )
    all_unexplained = [
        {"trade_date": r["trade_date"], **d}
        for r in per_day + scenario_reports
        for d in r["unexplained_diff_rows"]
    ]
    quote_disclosures = sorted({r.get("quote_source_disclosure", "") for r in per_day if r.get("quote_source_disclosure")})
    imprecise_all = per_day[0].get("baseline_imprecise_tables") or [] if per_day else []
    official_market_by_day = [
        r["official_market_data_injected"]
        for r in per_day
        if r.get("official_market_data_injected")
    ]

    heaviest_pm_profile, _, _, heaviest_pm_tx_count, heaviest_pm_setup = _extract_pre_market_sql_profile({"per_day": per_day})
    multi_excl_conds = per_day[-1].get("exclusion_conditions") if per_day else {}
    multi_report = {
        "schema_version": REPORT_SCHEMA_VERSION,
        "mode": "multi_day",
        "expected_daily_sql_sha256": _manifest_sha256(expected_daily_sql),
        "pre_market_sql_profile": heaviest_pm_profile,
        "pre_market_tx_count": heaviest_pm_tx_count,
        "pre_market_tx_setup_round_trips": heaviest_pm_setup,
        "exclusion_conditions": multi_excl_conds or {},
        "flow_mode": flow_mode,
        "run_phase": _normalize_run_phase(run_phase),
        "pg_adapter_mode": per_day[-1].get("pg_adapter_mode", "ts_pgD1Adapter_direct") if per_day else "ts_pgD1Adapter_direct",
        "node_pg_proxy": per_day[-1].get("node_pg_proxy") if per_day else {"active": False, "proxy_class": None, "port": None, "sql_count": 0},
        "carry_forward": effective_carry,
        "days": [str(d).strip() for d in days],
        "scenario_days": [
            {
                "scenario_name": sc_r.get("scenario_name"),
                "trade_date": sc_r.get("trade_date"),
                "comparison_verdict": sc_r.get("comparison_verdict"),
                "unexplained_diff_count": sc_r.get("unexplained_diff_count", 0),
            }
            for sc_r in scenario_reports
        ],
        "comparison_verdict": "GO" if all(r["comparison_verdict"] == "GO" for r in per_day + scenario_reports) else "NO_GO",
        "cutover_verdict": overall_multi_verdict,
        "cutover_verdict_label_zh": CONDITIONAL_PASS_LABEL_ZH if overall_multi_verdict == CONDITIONAL_PASS_VERDICT else "",
        "cutover_blockers": blockers,
        "global_blockers": multi_global_blockers,
        "learning_blockers": learning_blockers,
        "domain_verdicts": {dom: domain_rollup[dom]["cutover_verdict"] for dom in report_domains},
        "coverage": union_coverage,
        "official_market_data_injected": official_market_by_day,
        "quote_source": per_day[0].get("quote_source", "recorded_cassette") if per_day else "recorded_cassette",
        "quote_source_disclosure": " | ".join(quote_disclosures),
        "baseline_imprecise_tables": imprecise_all,
        "domain_rollup": domain_rollup,
        "unexplained_diff_rows": all_unexplained,
        "unexplained_diff_count": sum(int(d["diff_count"]) for d in all_unexplained),
        "per_day": per_day,
        "unreplayable_steps": per_day[0]["unreplayable_steps"] if per_day else [s.to_dict() for s in w5c.UNREPLAYABLE_STEPS],
    }
    return _attach_receipt_metadata(
        multi_report,
        receipt_kind=receipt_kind,
        git_sha=_resolve_git_sha(git_sha),
        started_at=started_at,
        finished_at=_utc_now_iso(),
        target=_infer_target_label(pg_dsn, target),
    )


def render_markdown_report(report: Mapping[str, Any]) -> str:
    """Render concise, zero-secret, financially-redacted Markdown parity summary."""
    lines: list[str] = []
    verdict = report.get("cutover_verdict", "NO_GO")
    is_multi = report.get("mode") == "multi_day"
    if is_multi:
        days_label = ", ".join(report.get("days") or [])
        lines.append(f"# W5 E2E D1 vs PG16 Flow Parity Report ({days_label})")
        lines.append("")
        lines.append(f"- **Overall 6-Domain Cutover Verdict**: `{verdict}`")
        lines.append(f"- **PG Adapter Mode**: `{report.get('pg_adapter_mode', 'ts_pgD1Adapter_direct')}`")
        lines.append(f"- **Unexplained Diffs**: `{report.get('unexplained_diff_count', 0)}`")
        if report.get("receipt"):
            rc = report["receipt"]
            lines.append(
                f"- **Receipt (§8.2 #7)**: kind=`{rc.get('receipt_kind')}`, target=`{rc.get('target')}`, "
                f"git_sha=`{str(rc.get('git_sha', ''))[:12]}`, started=`{rc.get('started_at')}`, "
                f"finished=`{rc.get('finished_at')}`, raw_output_sha256=`{str(rc.get('raw_output_sha256', ''))[:16]}`"
            )
        lines.append("")
        lines.append("## Per-Domain Cutover Rollup (§6.2 #3)")
        lines.append("| Domain | Cutover Scope | Verdict | Days Passed | Unexplained Diffs | Imprecise Caveat |")
        lines.append("|---|---|---|---:|---:|---|")
        for dom, info in (report.get("domain_rollup") or {}).items():
            scope_lbl = "yes" if info.get("in_cutover_scope", dom in CUTOVER_DOMAINS) else "no (non-blocking)"
            caveat = info.get("baseline_imprecise_note") or "-"
            lines.append(
                f"| `{dom}` | {scope_lbl} | `{info['cutover_verdict']}` | "
                f"{info['days_passed']}/{info['days_total']} | {info['unexplained_diff_count']} | {caveat} |"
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
        lines.append(f"- **Overall 6-Domain Cutover Verdict**: `{verdict}`")
        lines.append(f"- **PG Adapter Mode**: `{report.get('pg_adapter_mode', 'ts_pgD1Adapter_direct')}`")
        lines.append(f"- **Unexplained Diffs**: `{report.get('unexplained_diff_count', 0)}`")
        if report.get("receipt"):
            rc = report["receipt"]
            lines.append(
                f"- **Receipt (§8.2 #7)**: kind=`{rc.get('receipt_kind')}`, target=`{rc.get('target')}`, "
                f"git_sha=`{str(rc.get('git_sha', ''))[:12]}`, started=`{rc.get('started_at')}`, "
                f"finished=`{rc.get('finished_at')}`, raw_output_sha256=`{str(rc.get('raw_output_sha256', ''))[:16]}`"
            )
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
        lines.append("## Per-Domain Cutover Gate (§6.2 #3)")
        lines.append("| Domain | Cutover Scope | Verdict | Written Tables | Total Tables | Unexplained Diffs | Imprecise Caveat |")
        lines.append("|---|---|---|---:|---:|---:|---|")
        for dom, info in (report.get("domains") or {}).items():
            scope_lbl = "yes" if info.get("in_cutover_scope", dom in CUTOVER_DOMAINS) else "no (non-blocking)"
            caveat = info.get("baseline_imprecise_note") or "-"
            lines.append(
                f"| `{dom}` | {scope_lbl} | `{info['cutover_verdict']}` | {info['written_tables_compared']} | "
                f"{info['tables_compared']} | {info['unexplained_diff_count']} | {caveat} |"
            )

    lines.append("")
    lines.append(f"> 08:45: {LOCAL_LATENCY_NOTE}")
    if report.get("quote_source_disclosure"):
        lines.append(f"> Quote Reconstruction (SA #5): {report['quote_source_disclosure']}")
    lines.append("")
    lines.append("## Cutover Blockers (6 Cutover Domains — matching rows alone are not enough)")
    blockers = report.get("cutover_blockers") or []
    lines.extend([f"- `{b}`" for b in blockers] or ["_None._"])
    learning_blockers = report.get("learning_blockers") or []
    if learning_blockers:
        lines.append("")
        lines.append("## Learning Domain Blockers (Non-Blocking for 1/9 Cutover — §6.2 #3)")
        lines.extend(f"- `{b}`" for b in learning_blockers)
    accepted = {
        (g["gap"], g["reason"])
        for rep in (report.get("per_day") or [report])
        for g in (rep.get("run_evidence") or {}).get("accepted_gaps") or []
    }
    if accepted:
        lines.append("")
        lines.append("## Accepted Gaps (Claude-Signed Manifest)")
        lines.extend(f"- `{gap}` — {reason}" for gap, reason in sorted(accepted))

    # SPEC §6.2 #4: Official market data injected before each day
    raw_inj = report.get("official_market_data_injected")
    inj_entries = raw_inj if isinstance(raw_inj, list) else ([raw_inj] if isinstance(raw_inj, Mapping) else [])
    if inj_entries:
        lines.append("")
        lines.append("## Official Market Data Injected (§6.2 #4)")
        lines.append("| Trade Date | Table | Date Column | D1 Rows | PG Rows | Rows SHA256 (16) |")
        lines.append("|---|---|---|---:|---:|---|")
        for inj in inj_entries:
            for t in inj.get("tables") or []:
                lines.append(
                    f"| `{inj.get('trade_date', '')}` | `{t.get('table', '')}` | `{t.get('date_column', '')}` | "
                    f"{t.get('rows_injected_d1', 0)} | {t.get('rows_injected_pg', 0)} | `{t.get('rows_sha256_prefix16', '')}` |"
                )

    cov = report.get("coverage") or {}
    exec_fns = cov.get("executed_functions") or []
    if exec_fns:
        lines.append("")
        lines.append("## Production Functions Executed (§6.2 #2 & SA D2)")
        lines.append(
            f"- Real-day flow write coverage: `{cov.get('flow_covered_write_count', 0)}/{cov.get('expected_daily_write_count', 0)}`; "
            f"scenario-day real-function write coverage (D2): `{cov.get('scenario_covered_write_count', 0)}`; "
            f"combined flow coverage: `{cov.get('flow_write_coverage_pct', 0.0)}%`; "
            f"explicit single-statement parity fallback (ops/market/research/learning only): "
            f"`{cov.get('single_statement_parity_write_count', 0)}`; "
            f"production registry hits: `{cov.get('production_registry_statements_run', 0)}`; "
            f"handwritten fallback: `{cov.get('handwritten_statements_run', 0)}`"
        )
        lines.append("| Phase | Runtime | Function | Status | Stmts | Writes | Reads |")
        lines.append("|---|---|---|---|---:|---:|---:|")
        for fn in exec_fns:
            lines.append(
                f"| `{fn.get('phase', '')}` | `{fn.get('runtime', '')}` | `{fn.get('function', '')}` | "
                f"`{fn.get('status', '')}` | {fn.get('statements', 0)} | {fn.get('writes', 0)} | {fn.get('reads', 0)} |"
            )

    sc_covered = cov.get("covered_by_scenario_days") or []
    if sc_covered:
        lines.append("")
        lines.append("## Writes Covered By Scenario Days (SA D2 — Real Functions On Isolated Data Copy)")
        lines.append("| Scenario | Domain | SHA8 | Tables | Function |")
        lines.append("|---|---|---|---|---|")
        for item in sc_covered:
            lines.append(
                f"| `{item.get('scenario_name', '')}` | `{item.get('domain', '')}` | `{item.get('sha8', '')}` | "
                f"`{','.join(item.get('tables') or [])}` | `{item.get('function', '')}` |"
            )

    signed_excl = cov.get("signed_non_daily_exclusions") or []
    pending_excl = cov.get("pending_non_daily_exclusions") or []
    if signed_excl or pending_excl:
        lines.append("")
        lines.append("## Non-Daily Statement Exclusions (SA D1)")
        lines.append("| Status | Domain | SHA8 | Cadence | Signed By | Reason |")
        lines.append("|---|---|---|---|---|---|")
        for item in signed_excl:
            lines.append(
                f"| `excluded` | `{item.get('domain', '')}` | `{item.get('sha8', '')}` | "
                f"`{item.get('cadence', '')}` | `{item.get('signed_by', '')}` | {item.get('reason', '')} |"
            )
        for item in pending_excl:
            lines.append(
                f"| `pending_review (still in denominator)` | `{item.get('domain', '')}` | `{item.get('sha8', '')}` | "
                f"`{item.get('cadence', '')}` | `{item.get('signed_by') or 'unsigned'}` | {item.get('reason', '')} |"
            )

    ss_list = cov.get("single_statement_parity_statements") or []
    if ss_list:
        lines.append("")
        lines.append("## Single-Statement D1-vs-PG Parity Fallback (§6.2 #2 — Separated From Flow Coverage)")
        lines.append("| Domain | SHA8 | Tables | D1 Changes | PG Changes | Matched | Error |")
        lines.append("|---|---|---|---:|---:|---|---|")
        for ss in ss_list:
            err = ss.get("d1_error") or ss.get("pg_error") or "-"
            lines.append(
                f"| `{ss.get('domain', '')}` | `{ss.get('sha8', '')}` | `{','.join(ss.get('tables') or [])}` | "
                f"{ss.get('d1_changes', 0)} | {ss.get('pg_changes', 0)} | `{ss.get('matched', False)}` | `{err}` |"
            )

    uncovered_reads = cov.get("uncovered_read_statements") or []
    if uncovered_reads:
        lines.append("")
        lines.append("## Uncovered Read Statements (SA #4)")
        lines.append("| Domain | SHA8 | Function | Reason |")
        lines.append("|---|---|---|---|")
        for ur in uncovered_reads:
            lines.append(f"| `{ur.get('domain', '')}` | `{ur.get('sha8', '')}` | `{ur.get('function', '')}` | `{ur.get('reason', '')}` |")

    imprecise = report.get("baseline_imprecise_tables") or []
    if imprecise:
        lines.append("")
        lines.append(f"## Baseline-Imprecise Tables (§6.2 #3 — Engine Parity Compared; {BASELINE_IMPRECISE_CAVEAT})")
        lines.append("| Domain | Table | Reason | Caveat |")
        lines.append("|---|---|---|---|")
        for item in imprecise:
            lines.append(
                f"| `{item.get('domain', '')}` | `{item.get('table', '')}` | "
                f"`{item.get('reason', '')}` | {item.get('value_correctness_note', BASELINE_IMPRECISE_CAVEAT)} |"
            )

    not_run = cov.get("production_flows_not_run") or []
    if not_run:
        lines.append("")
        lines.append("## Production Flows NOT Run By This Tool")
        lines.extend(f"- `{flow}`" for flow in not_run)

    excl_conds = report.get("exclusion_conditions") or {}
    if excl_conds:
        lines.append("")
        lines.append("## Signed Exclusion Preconditions (SA 12/28 #1)")
        for cname, cdata in sorted(excl_conds.items()):
            lines.append(
                f"- `{cname}`: rule=`{cdata.get('rule', '')}`, statements=`{','.join(cdata.get('statements') or [])}`, "
                f"all_paused=`{cdata.get('all_paused')}`, required_paused_jobs=`{','.join(cdata.get('required_paused_jobs') or [])}`"
            )

    disclosures = _gate_receipt_disclosures(report).get("cassette_fixture_disclosures") or []
    if disclosures:
        lines.append("")
        lines.append("## Cassette Fixture Provenance (12/28 12:12 SA Ruling — Never Mislabeled as Live Capture)")
        lines.append(w5c.CASSETTE_REBUILD_LIMITS)
        lines.append("")
        lines.append("| Trade Date | Source | Rows | Parser Verified | Fixture Key |")
        lines.append("|---|---|---:|---|---|")
        for fd in disclosures:
            lines.append(
                f"| `{fd.get('trade_date', '')}` | `{fd.get('source', '')}` | {fd.get('row_count') if fd.get('row_count') is not None else '-'} | "
                f"`{fd.get('parser_verified')}` | `{fd.get('fixture_key', '')}` |"
            )

    unexplained = report.get("unexplained_diff_rows") or []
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
    """CLI wrapper: PG error text can quote amounts, so only the type and SQLSTATE leave the process."""
    failure: dict[str, Any] | None = None
    try:
        return _main(argv)
    except pnp.UnsafeParityDatabaseError:
        raise
    except Exception as exc:
        code = str(exc) if str(exc).startswith(("w5_", "days_must_", "missing_domain_snapshot:")) else ""
        failure = {
            "schema_version": REPORT_SCHEMA_VERSION,
            "cutover_verdict": "NO_GO",
            "error_type": type(exc).__name__,
            "error_code": code.split(":expected", 1)[0][:200],
            "sqlstate": str(getattr(exc, "sqlstate", "") or ""),
        }
    print(json.dumps(failure, sort_keys=True))
    args = list(sys.argv[1:] if argv is None else argv)
    if "--out-json" in args[:-1]:
        out_j = Path(args[args.index("--out-json") + 1])
        out_j.parent.mkdir(parents=True, exist_ok=True)
        out_j.write_text(json.dumps(failure, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    return 3


def _main(argv: Sequence[str] | None = None) -> int:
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
    parser.add_argument("--explained-allowlist", help="Optional JSON file of explained diffs (requires max_diff_count).")
    parser.add_argument(
        "--flow-mode",
        choices=("production", "legacy_sample"),
        default="production",
        help="Execution mode: real production Worker+Controller flows (default) or legacy_sample (never GO).",
    )
    parser.add_argument(
        "--carry-forward",
        dest="carry_forward",
        action="store_true",
        default=None,
        help="SA #2: Load one baseline before Day 1 and carry forward state across consecutive days.",
    )
    parser.add_argument(
        "--no-carry-forward",
        dest="carry_forward",
        action="store_false",
        help="Reload per-day snapshots under <snapshot-root>/<YYYY-MM-DD>/.",
    )
    parser.add_argument("--expected-daily-sql", help="JSON manifest of expected daily writes/reads (SPEC §6.2 #1).")
    parser.add_argument(
        "--official-market-sqlite",
        help="SPEC §6.2 #4: Unfiltered 1/1 market.sqlite used to inject official daily market rows before each day.",
    )
    parser.add_argument(
        "--single-statement-probes",
        help="SPEC §6.2 #2: Optional JSON list of single-statement D1-vs-PG parity probes (ops/market/research/learning only).",
    )
    parser.add_argument(
        "--scenario-days",
        help="SA D2: Optional JSON list of isolated scenario-day definitions (name, trade_date, snapshot_dir, cassette) run via REAL functions.",
    )
    parser.add_argument(
        "--scheduler-states",
        help="SA 12/28 #1: JSON file of Cloud Scheduler job states (`gcloud scheduler jobs list --format='json(name,state)'`; plain `--format=json` would write the jobs' auth headers to disk; or {job_id: 'PAUSED'}) verifying the 4 non-restored jobs + market-short are PAUSED.",
    )
    parser.add_argument(
        "--run-phase",
        choices=sorted(VALID_RUN_PHASES),
        default=DEFAULT_RUN_PHASE,
        help="SA 12/28 #1: 'pre_cutover' (default, 1/9 pre-cutover: unpaused cleanup jobs block with NO_GO) vs 'dry_run' (1/2–1/5 dry-run: unpaused jobs mark market CONDITIONAL_PASS listing unpaused jobs without GO or overall NO_GO).",
    )
    parser.add_argument(
        "--premarket-latency-only",
        action="store_true",
        help="SA D3/D5: Strict read-only 08:45 latency measurement over loopback Cloud SQL proxy against sv_trial_* ONLY.",
    )
    parser.add_argument(
        "--replay-report",
        help="With --premarket-latency-only: the 3-day --out-json report carrying `pre_market_sql_profile` to run on `sv_trial_*`.",
    )
    parser.add_argument(
        "--cloud-run-rtt-ms",
        type=float,
        default=None,
        help="SA #2: Cloud Run same-region measured SQL round-trip latency in ms (required for --premarket-latency-only GO).",
    )
    parser.add_argument(
        "--cloud-run-rtt-source",
        default="",
        help="SA #2: Provenance note for `--cloud-run-rtt-ms` (e.g. rehearsal receipt filename or command).",
    )
    parser.add_argument(
        "--prior-parity-report",
        help="Single-day T-1 mode: the GO 3-day --out-json report that already covered statements this one day does not reach.",
    )
    parser.add_argument(
        "--allow-missing-http-diagnostic",
        action="store_true",
        help="Return 503 on unrecorded HTTP instead of aborting immediately (gaps remain NO_GO unless Claude-signed).",
    )
    parser.add_argument(
        "--node-timeout-seconds",
        type=float,
        default=DEFAULT_NODE_TIMEOUT_SECONDS,
        help="Timeout in seconds for Node production flow execution per trading day (default 600s).",
    )
    parser.add_argument(
        "--diff-chunk-size",
        type=int,
        default=DEFAULT_DIFF_CHUNK_SIZE,
        help="F12: Row chunk size for streaming PK comparison and untouched chunk hashing.",
    )
    parser.add_argument(
        "--pre-market-budget-ms",
        type=float,
        default=DEFAULT_PRE_MARKET_BUDGET_MS,
        help="Pre-market PG wall-clock deadline budget in milliseconds.",
    )
    parser.add_argument("--only-written-tables", action="store_true", help="Compare only tables written during replay.")
    parser.add_argument("--target", help="SPEC §8.2 #7: Receipt target label (defaults to the local sv_test_* database name).")
    parser.add_argument("--git-sha", help="SPEC §8.2 #7: Override git SHA recorded in receipt.")
    parser.add_argument(
        "--receipt-kind",
        choices=("three_day_parity", "prev_trading_day_parity", "premarket_0845_latency"),
        help="SPEC §8.2 #7: Receipt kind (defaults to three_day_parity for --days, prev_trading_day_parity for single day).",
    )
    parser.add_argument("--out-json", help="Write structured JSON receipt to this path.")
    parser.add_argument("--out-latency-receipt", help="SPEC §8.2 #7: Write standalone 08:45 latency JSON receipt.")
    parser.add_argument("--out-gate-receipt", help="PR #981 w5_parity_receipt.json; written only when the verdict is GO (needs --out-json).")
    parser.add_argument("--out-md", help="Write concise Markdown summary to this path.")
    args = parser.parse_args(argv)

    # SA D3/D5 + SA #2: Strict read-only 08:45 latency probe against local-proxied `sv_trial_*` ONLY
    if args.premarket_latency_only:
        lat_report = run_premarket_latency_probe(
            pg_dsn=args.pg_dsn,
            trade_date=args.trade_date,
            budget_ms=args.pre_market_budget_ms,
            git_sha=args.git_sha,
            replay_report=json.loads(Path(args.replay_report).read_text(encoding="utf-8")) if args.replay_report else None,
            cloud_run_rtt_ms=args.cloud_run_rtt_ms,
            cloud_run_rtt_source=args.cloud_run_rtt_source,
        )
        for out_path_str in (args.out_latency_receipt, args.out_json):
            if out_path_str:
                out_p = Path(out_path_str)
                out_p.parent.mkdir(parents=True, exist_ok=True)
                out_p.write_text(
                    json.dumps(lat_report, indent=2, sort_keys=True, ensure_ascii=False) + "\n",
                    encoding="utf-8",
                )
                os.chmod(out_p, 0o600)
        print(
            json.dumps(
                {
                    "verdict": lat_report["verdict"],
                    "target": lat_report["target"],
                    "trial_db_name": lat_report["trial_db_name"],
                    "read_only_verified": lat_report["read_only_verified"],
                    "total_elapsed_ms": lat_report["total_elapsed_ms"],
                    "receipt": lat_report["receipt"],
                },
                sort_keys=True,
            )
        )
        return 0 if lat_report["verdict"] == "GO" else 2

    # Validate DSN immediately before any file/DB operations
    pnp.assert_safe_local_test_dsn(args.pg_dsn)

    if args.out_gate_receipt:
        _companion_raw_path(Path(args.out_gate_receipt)).unlink(missing_ok=True)
        Path(args.out_gate_receipt).unlink(missing_ok=True)  # a stale GO receipt must not survive a NO_GO or crashed run

    allowlist: dict[tuple[str, str, str, str], AllowlistEntry] = {}
    if args.explained_allowlist:
        allowlist = _parse_explained_allowlist(
            json.loads(Path(args.explained_allowlist).read_text(encoding="utf-8"))
        )

    expected_sql_manifest = (
        json.loads(Path(args.expected_daily_sql).read_text(encoding="utf-8"))
        if args.expected_daily_sql
        else None
    )
    single_stmt_probes = (
        json.loads(Path(args.single_statement_probes).read_text(encoding="utf-8"))
        if args.single_statement_probes
        else None
    )
    scenario_day_specs = (
        json.loads(Path(args.scenario_days).read_text(encoding="utf-8"))
        if args.scenario_days
        else None
    )
    scheduler_states = None
    if args.scheduler_states:
        states_path = Path(args.scheduler_states)
        if time.time() - states_path.stat().st_mtime > SCHEDULER_STATES_MAX_AGE_SECONDS:
            print("scheduler_states_older_than_24h: export it again; treated as not provided", file=sys.stderr)
        else:
            scheduler_states = _parse_scheduler_states(json.loads(states_path.read_text(encoding="utf-8")))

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
            flow_mode=args.flow_mode,
            carry_forward=args.carry_forward,
            expected_daily_sql=expected_sql_manifest,
            diff_chunk_size=args.diff_chunk_size,
            official_market_sqlite=args.official_market_sqlite,
            single_statement_probes=single_stmt_probes,
            allow_missing_http_fallback=args.allow_missing_http_diagnostic,
            node_timeout_seconds=args.node_timeout_seconds,
            target=args.target,
            git_sha=args.git_sha,
            receipt_kind=args.receipt_kind or "three_day_parity",
            scenario_days=scenario_day_specs,
            scheduler_job_states=scheduler_states,
            run_phase=args.run_phase,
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
            flow_mode=args.flow_mode,
            expected_daily_sql=expected_sql_manifest,
            diff_chunk_size=args.diff_chunk_size,
            official_market_sqlite=args.official_market_sqlite,
            single_statement_probes=single_stmt_probes,
            allow_missing_http_fallback=args.allow_missing_http_diagnostic,
            node_timeout_seconds=args.node_timeout_seconds,
            target=args.target,
            git_sha=args.git_sha,
            receipt_kind=args.receipt_kind or "prev_trading_day_parity",
            prior_parity_report=(
                json.loads(Path(args.prior_parity_report).read_text(encoding="utf-8")) if args.prior_parity_report else None
            ),
            scheduler_job_states=scheduler_states,
            run_phase=args.run_phase,
        )

    md_text = render_markdown_report(report)
    if args.out_json:
        out_j = Path(args.out_json)
        out_j.parent.mkdir(parents=True, exist_ok=True)
        out_j.write_text(json.dumps(report, indent=2, sort_keys=True, ensure_ascii=False) + "\n", encoding="utf-8")
        os.chmod(out_j, 0o600)
    if args.out_gate_receipt:
        if not args.out_json:
            parser.error("--out-gate-receipt requires --out-json")
        out_g = Path(args.out_gate_receipt)
        if report["cutover_verdict"] == "GO":
            gate_payload = (
                build_w5_gate_receipt(report, Path(args.out_json))
                if args.days
                else build_w5_prev_day_gate_receipt(report, Path(args.out_json))
            )
            out_g.parent.mkdir(parents=True, exist_ok=True)
            raw_copy = _companion_raw_path(out_g)
            raw_copy.write_bytes(Path(args.out_json).read_bytes())
            os.chmod(raw_copy, 0o600)
            out_g.write_text(json.dumps(gate_payload, indent=2, sort_keys=True) + "\n", encoding="utf-8")
            os.chmod(out_g, 0o600)
    if args.out_latency_receipt:
        lat_receipt = build_premarket_latency_receipt(report)
        out_l = Path(args.out_latency_receipt)
        out_l.parent.mkdir(parents=True, exist_ok=True)
        out_l.write_text(json.dumps(lat_receipt, indent=2, sort_keys=True, ensure_ascii=False) + "\n", encoding="utf-8")
        os.chmod(out_l, 0o600)
    if args.out_md:
        out_m = Path(args.out_md)
        out_m.parent.mkdir(parents=True, exist_ok=True)
        out_m.write_text(md_text, encoding="utf-8")
        os.chmod(out_m, 0o600)

    # Emit sanitized JSON summary to stdout (never contains DSN or financial amounts)
    print(
        json.dumps(
            {
                "cutover_verdict": report["cutover_verdict"],
                "comparison_verdict": report["comparison_verdict"],
                "domain_verdicts": report.get("domain_verdicts") or {},
                "cutover_blockers": report["cutover_blockers"],
                "unexplained_diff_count": report["unexplained_diff_count"],
                "unreplayable_step_count": len(report.get("unreplayable_steps") or []),
                "receipt": report.get("receipt") or {},
            },
            sort_keys=True,
        )
    )
    return 0 if report["cutover_verdict"] == "GO" else 2


if __name__ == "__main__":
    raise SystemExit(main())
