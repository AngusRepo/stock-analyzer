from __future__ import annotations

import json
import os
import asyncio
import re
import time
from typing import Any, Mapping

from fastapi import APIRouter, Header, HTTPException, Request
from pydantic import BaseModel, ConfigDict, Field
from starlette.concurrency import run_in_threadpool

from services.pause_pending_store import attach_to_controller
from services.finlab_execution_smoke import run_finlab_execution_smoke
from services.finlab_execution_preview_service import run_finlab_execution_preview
from services.finlab_live_submit_service import run_finlab_live_submit
from services.execution_gateway_shadow_relay import relay_execution_shadow
from services.execution_gateway_live_relay import relay_execution_live_submit, relay_execution_live_status
from services.execution_submission_control import (
    D1SubmissionControl,
    SubmissionControlConflict,
    UI_STATUS_MAX_ATTEMPTS,
    UI_STATUS_READ_TIMEOUT_SECONDS,
)
from services.finlab_production_simulated_loop import (
    build_execution_loop_plan as build_production_simulated_loop_plan,
    run_production_simulated_execution_loop,
)
from services.finlab_sinopac_l5_market_data import run_finlab_l5_market_data

router = APIRouter(prefix="/finlab", tags=["finlab"])

DEFAULT_CONTROLLER_PUBLIC_URL = "https://ml-controller-530028717113.asia-east1.run.app"
D1_PROXY_ALLOWED_READ = frozenset({"SELECT", "PRAGMA"})
D1_PROXY_ALLOWED_DML = frozenset({"INSERT", "UPDATE", "DELETE", "REPLACE"})
D1_PROXY_ALLOWED_TABLE_FUNCTIONS = frozenset({"json_each"})

# Derived strictly from tools/finlab_v4_remote_backfill.py, tools/finlab_revenue_monthly_release.py,
# tools/finlab_macro_context_snapshot.py, tools/finlab_canonical_apply_d1.py,
# tools/canonical_adj_repair.py, and services/finlab_canonical_materializer.py.
D1_PROXY_DOMAIN_TABLE_WHITELIST: dict[str, dict[str, frozenset[str]]] = {
    "core": {
        "read": frozenset({
            "stocks",
            "sqlite_master",  # read-only trigger check (stocks_listing_capture_conflict)
        }),
        "dml": frozenset({
            "stocks",
        }),
    },
    "market": {
        "read": frozenset({
            "stock_prices",
            "chip_data",
            "monthly_revenue",
            "canonical_market_daily",
            "canonical_chip_daily",
            "canonical_institutional_amount_daily",
            "canonical_market_index_daily",
            "canonical_futures_daily",
            "canonical_market_summary_daily",
            "canonical_regime_context_daily",
            "canonical_revenue_monthly",
            "canonical_fundamental_features",
            "canonical_broker_flow_daily",
            "canonical_broker_rank_daily",
            "canonical_lineage_runs",
            "finlab_taxonomy_tags",
            "source_quality_metrics",
            "market_retention_releases_v1",  # read-only retention floor check
            "external_evidence_items",
        }),
        "dml": frozenset({
            "stock_prices",
            "canonical_market_daily",
            "canonical_chip_daily",
            "canonical_institutional_amount_daily",
            "canonical_market_index_daily",
            "canonical_futures_daily",
            "canonical_market_summary_daily",
            "canonical_regime_context_daily",
            "canonical_revenue_monthly",
            "canonical_fundamental_features",
            "canonical_broker_flow_daily",
            "canonical_broker_rank_daily",
            "canonical_lineage_runs",
            "finlab_taxonomy_tags",
            "source_quality_metrics",
            "finlab_source_sessions_v1",
            "canonical_revenue_observations_v2",
            "canonical_trading_restrictions",
            "external_evidence_items",
        }),
    },
    "ops": {
        "read": frozenset({
            "source_key_report",
            "canonical_adjusted_rebase_repairs_v1",
        }),
        "dml": frozenset({
            "finlab_backfill_runs",
            "source_diff_report",
            "gap_fill_candidates",
            "source_key_attempts",
            "source_key_report",
            "system_logs",
            "data_source_inventory",
            "finlab_materialization_manifest",
            "finlab_materialization_receipts_v1",
            "canonical_adjusted_rebase_repairs_v1",
        }),
    },
}
D1_PROXY_ALLOWED_DOMAINS = frozenset(D1_PROXY_DOMAIN_TABLE_WHITELIST)

_SQL_CONFLICT_ACTIONS = frozenset({"ABORT", "FAIL", "IGNORE", "REPLACE", "ROLLBACK"})
_SQL_JOIN_MODIFIERS = frozenset({"INNER", "LEFT", "RIGHT", "FULL", "CROSS", "NATURAL", "OUTER"})
_SQL_FROM_TERMINATORS = frozenset({
    "WHERE", "GROUP", "HAVING", "WINDOW", "ORDER", "LIMIT",
    "UNION", "INTERSECT", "EXCEPT", "SET", "VALUES", "RETURNING",
})
_SQL_FORBIDDEN_SUBQUERY_VERBS = frozenset({
    "INSERT", "UPDATE", "DELETE", "REPLACE", "PRAGMA",
    "CREATE", "DROP", "ALTER", "ATTACH", "DETACH", "VACUUM", "REINDEX", "ANALYZE",
})
_D1_PROXY_LOCK = asyncio.Lock()
_FINLAB_EXECUTION_SMOKE_LOCK = asyncio.Lock()
_FINLAB_LIVE_SUBMIT_LOCK = asyncio.Lock()


class FinLabBackfillRunRequest(BaseModel):
    years: int = Field(3, description="FinLab archive lookback years. Production supports 3 or 5.")
    run_id: str | None = None
    run_date: str | None = None
    write_d1: bool = True
    apply_canonical_d1: bool = True
    canonical_window_days: int = Field(7, ge=1, le=30)
    canonical_start_date: str | None = None
    canonical_end_date: str | None = None
    source_start_date: str | None = None
    source_end_date: str | None = None
    source_window_days: int | None = None
    require_official_market_summary: bool = False
    canonical_datasets: str | None = None
    canonical_limit_per_dataset: int | None = None
    canonical_d1_chunk_size: int | None = None
    canonical_dry_run: bool = False
    gcs_bucket: str | None = None
    gcs_prefix: str = "finlab/v4/backfill"
    callback_task: str = "finlab-v4-backfill"
    trigger_source: str = "controller"
    trigger_id: str | None = None
    force: bool = False
    continue_evening_chain: bool = False
    daily_source_refresh: bool = False
    callback_mode: str | None = None
    lanes: str | None = None
    key_scope_json: str | None = None
    reuse_successful_artifacts: bool = False
    canonical_keep_existing_when_null: str | None = None
    skip_diff_counts: bool = False
    # M6: false skips the daily macro-context and external-evidence writebacks (taxonomy-only refresh).
    post_writebacks: bool = True
    # HL1-1#B2: true runs tools/finlab_revenue_monthly_release.py (as-of index date) instead of the shared
    # tool. None keeps every other payload unchanged; so does a None deadline (Modal's own default applies).
    monthly_release_asof: bool | None = None
    capture_deadline_seconds: float | None = Field(None, ge=60, le=6600)
    dispatch_attempt: int = Field(1, ge=1, le=5)
    supersede_function_call_id: str | None = None
    dry_run: bool = False


class FinLabD1QueryRequest(BaseModel):
    sql: str
    params: list[Any] = Field(default_factory=list)
    domain: str = 'legacy'


class FinLabD1BatchStatement(BaseModel):
    sql: str
    params: list[Any] = Field(default_factory=list)


class FinLabD1BatchRequest(BaseModel):
    statements: list[FinLabD1BatchStatement]
    chunk_size: int = Field(250, ge=1, le=500)
    domain: str = 'legacy'


class FinLabBackfillCallbackRequest(BaseModel):
    task: str = "finlab-v4-backfill"
    status: str
    summary: str = ""
    duration_ms: int = 0
    run_id: str | None = None
    run_date: str | None = None
    error: str | None = None
    continue_evening_chain: bool = False
    daily_source_refresh: bool = False
    callback_mode: str | None = None
    result: dict[str, Any] = Field(default_factory=dict)
    metadata: dict[str, Any] = Field(default_factory=dict)


class FinLabExecutionSmokeRequest(BaseModel):
    allow_broker_login: bool = False
    preview_noop: bool = True


class FinLabL5MarketDataRequest(BaseModel):
    symbols: list[str] = Field(default_factory=list)
    allow_broker_login: bool = False


class FinLabExecutionPreviewRequest(BaseModel):
    intent: dict[str, Any] = Field(default_factory=dict)
    allow_broker_login: bool = False


class FinLabPaperReturnRequest(BaseModel):
    request_id: str = Field(min_length=1, max_length=128)
    actor: str = Field(min_length=1, max_length=160)
    reason: str = Field(min_length=1, max_length=500)


class FinLabLiveResumeRequest(FinLabPaperReturnRequest):
    approval_scope: str = Field(min_length=1, max_length=200)
    approval_expires_at: str = Field(min_length=1, max_length=64)
    gate_receipt_sha256: str = Field(min_length=64, max_length=64)


class FinLabLiveTrialResumeRequest(FinLabPaperReturnRequest):
    """R1 / SA Ruling #1: HTTP resume-trial accepts ONLY confirmation_code + Worker HMAC (never raw SHA)."""
    model_config = ConfigDict(extra="forbid")
    use_deployed_authorization: bool = True
    confirmation_code: str = Field(min_length=1, max_length=128)
class FinLabLiveSubmitRequest(BaseModel):
    packet: dict[str, Any] = Field(default_factory=dict)
    # Retained only so legacy callers receive an explicit fail-closed response.
    intent: dict[str, Any] | None = None
    allow_live_submit: bool = False


class FinLabExecutionShadowRelayRequest(BaseModel):
    packet: dict[str, Any] = Field(default_factory=dict)


class FinLabProductionSimulatedLoopRequest(BaseModel):
    duration_seconds: int = Field(0, ge=0, le=300)
    poll_seconds: int = Field(10, ge=1, le=60)
    rolling_bar_seconds: int = Field(30, ge=1, le=300)
    max_symbols: int = Field(5, ge=1, le=20)
    dry_run: bool = True
    allow_worker_paper_order: bool = True


def _model_dump(model: BaseModel) -> dict[str, Any]:
    if hasattr(model, "model_dump"):
        return model.model_dump()
    return model.dict()


def _controller_base_url() -> str:
    return (
        os.environ.get("ML_CONTROLLER_PUBLIC_URL", "").strip()
        or os.environ.get("ML_CONTROLLER_URL", "").strip()
        or DEFAULT_CONTROLLER_PUBLIC_URL
    ).rstrip("/")


def _controller_token() -> str:
    return (
        os.environ.get("ML_CONTROLLER_TOKEN", "").strip()
        or os.environ.get("ML_CONTROLLER_SECRET", "").strip()
        or os.environ.get("INTERNAL_TOKEN", "").strip()
    )


def _tokenize_d1_proxy_sql(sql: str) -> list[tuple[str, str]]:
    """Lex SQLite SQL into typed tokens, stripping comments and rejecting multi-statement `;`."""
    if not isinstance(sql, str) or not sql.strip():
        raise ValueError("sql is required")
    if "\x00" in sql:
        raise ValueError("null bytes are not allowed in SQL")

    tokens: list[tuple[str, str]] = []
    i = 0
    n = len(sql)
    while i < n:
        ch = sql[i]
        if ch.isspace():
            i += 1
            continue
        if ch == "-" and i + 1 < n and sql[i + 1] == "-":
            newline = sql.find("\n", i + 2)
            i = n if newline == -1 else newline + 1
            continue
        if ch == "/" and i + 1 < n and sql[i + 1] == "*":
            end = sql.find("*/", i + 2)
            if end == -1:
                raise ValueError("unterminated SQL block comment")
            i = end + 2
            continue
        if ch == ";":
            raise ValueError("multiple SQL statements are not allowed")
        if ch == "'" or (ch in ("x", "X") and i + 1 < n and sql[i + 1] == "'"):
            if ch in ("x", "X"):
                i += 1
            i += 1
            buf: list[str] = []
            closed = False
            while i < n:
                if sql[i] == "'":
                    if i + 1 < n and sql[i + 1] == "'":
                        buf.append("'")
                        i += 2
                        continue
                    i += 1
                    closed = True
                    break
                buf.append(sql[i])
                i += 1
            if not closed:
                raise ValueError("unterminated SQL string literal")
            tokens.append(("STRING", "".join(buf)))
            continue
        if ch in ('"', "`"):
            quote = ch
            i += 1
            buf = []
            closed = False
            while i < n:
                if sql[i] == quote:
                    if i + 1 < n and sql[i + 1] == quote:
                        buf.append(quote)
                        i += 2
                        continue
                    i += 1
                    closed = True
                    break
                buf.append(sql[i])
                i += 1
            if not closed:
                raise ValueError("unterminated quoted SQL identifier")
            ident = "".join(buf)
            if not ident:
                raise ValueError("empty quoted SQL identifier")
            tokens.append(("IDENT", ident))
            continue
        if ch == "[":
            end = sql.find("]", i + 1)
            if end == -1:
                raise ValueError("unterminated bracketed SQL identifier")
            ident = sql[i + 1 : end]
            if not ident:
                raise ValueError("empty bracketed SQL identifier")
            tokens.append(("IDENT", ident))
            i = end + 1
            continue
        if ch.isdigit():
            start = i
            i += 1
            while i < n and (sql[i].isalnum() or sql[i] in (".", "_")):
                i += 1
            tokens.append(("NUMBER", sql[start:i]))
            continue
        if ch.isalpha() or ch == "_":
            start = i
            i += 1
            while i < n and (sql[i].isalnum() or sql[i] in ("_", "$")):
                i += 1
            tokens.append(("WORD", sql[start:i]))
            continue
        if ch in ("(", ")", ",", ".", "=", "?"):
            tokens.append(("PUNCT", ch))
            i += 1
            continue
        if ch in ("+", "-", "*", "/", "%", "<", ">", "!", "|", "&", "~", ":", "@", "$"):
            tokens.append(("OP", ch))
            i += 1
            continue
        raise ValueError(f"unsupported SQL character: {ch!r}")

    if not tokens:
        raise ValueError("sql is required")

    depth = 0
    for kind, value in tokens:
        if kind == "PUNCT" and value == "(":
            depth += 1
        elif kind == "PUNCT" and value == ")":
            depth -= 1
            if depth < 0:
                raise ValueError("unbalanced parentheses in SQL")
    if depth != 0:
        raise ValueError("unbalanced parentheses in SQL")
    return tokens


def _tok_is_kw(tok: tuple[str, str], *keywords: str) -> bool:
    return tok[0] == "WORD" and tok[1].upper() in keywords


def _tok_is_ident_like(tok: tuple[str, str]) -> bool:
    return tok[0] in ("WORD", "IDENT")


def _tok_is_punct(tok: tuple[str, str], ch: str) -> bool:
    return tok[0] == "PUNCT" and tok[1] == ch


def _find_matching_paren(tokens: list[tuple[str, str]], open_idx: int) -> int:
    depth = 0
    for idx in range(open_idx, len(tokens)):
        if _tok_is_punct(tokens[idx], "("):
            depth += 1
        elif _tok_is_punct(tokens[idx], ")"):
            depth -= 1
            if depth == 0:
                return idx
    raise ValueError("unbalanced parentheses in SQL")


def _parse_d1_proxy_from_clause(
    tokens: list[tuple[str, str]],
    start_idx: int,
    visible_ctes: frozenset[str],
) -> tuple[int, set[str]]:
    """Parse a full SQLite FROM clause (including comma joins, JOINs, subqueries, and table functions)."""
    found_reads: set[str] = set()
    j = start_idx
    expect_source = True
    seen_alias = False

    while j < len(tokens):
        tok = tokens[j]
        if expect_source:
            if _tok_is_punct(tok, "("):
                close = _find_matching_paren(tokens, j)
                inner = tokens[j + 1 : close]
                if not inner:
                    raise ValueError("empty parenthesized expression in FROM clause")
                if _tok_is_kw(inner[0], "SELECT", "WITH"):
                    _, sub_reads, _ = _parse_d1_proxy_statement(
                        inner, visible_ctes, allow_dml=False, allow_pragma=False,
                    )
                    found_reads.update(sub_reads)
                else:
                    _, sub_reads = _parse_d1_proxy_from_clause(inner, 0, visible_ctes)
                    found_reads.update(sub_reads)
                j = close + 1
                expect_source = False
                seen_alias = False
                continue
            if _tok_is_ident_like(tok):
                name = tok[1].lower()
                if j + 1 < len(tokens) and _tok_is_punct(tokens[j + 1], "."):
                    raise ValueError(f"schema-qualified table names are not allowed: {name}")
                if j + 1 < len(tokens) and _tok_is_punct(tokens[j + 1], "("):
                    if name not in D1_PROXY_ALLOWED_TABLE_FUNCTIONS:
                        raise ValueError(f"SQL table function not allowed for FinLab D1 proxy: {name}")
                    close = _find_matching_paren(tokens, j + 1)
                    found_reads.update(_scan_d1_proxy_read_clauses(tokens[j + 2 : close], visible_ctes))
                    j = close + 1
                    expect_source = False
                    seen_alias = False
                    continue
                if name not in visible_ctes:
                    found_reads.add(name)
                j += 1
                expect_source = False
                seen_alias = False
                continue
            raise ValueError(f"unexpected token after FROM/JOIN: {tok[1]!r}")

        if _tok_is_kw(tok, *_SQL_FROM_TERMINATORS):
            break
        if _tok_is_kw(tok, "ON") and j + 1 < len(tokens) and _tok_is_kw(tokens[j + 1], "CONFLICT"):
            break
        if _tok_is_punct(tok, ","):
            j += 1
            expect_source = True
            seen_alias = False
            continue
        if _tok_is_kw(tok, "JOIN"):
            j += 1
            expect_source = True
            seen_alias = False
            continue
        if _tok_is_kw(tok, *_SQL_JOIN_MODIFIERS):
            while j < len(tokens) and _tok_is_kw(tokens[j], *_SQL_JOIN_MODIFIERS):
                j += 1
            if j >= len(tokens) or not _tok_is_kw(tokens[j], "JOIN"):
                raise ValueError("malformed JOIN clause in SQL")
            j += 1
            expect_source = True
            seen_alias = False
            continue
        if _tok_is_kw(tok, "AS"):
            if seen_alias or j + 1 >= len(tokens) or not _tok_is_ident_like(tokens[j + 1]):
                raise ValueError("malformed table alias in FROM clause")
            j += 2
            seen_alias = True
            continue
        if _tok_is_kw(tok, "INDEXED") and j + 2 < len(tokens) and _tok_is_kw(tokens[j + 1], "BY"):
            if not _tok_is_ident_like(tokens[j + 2]):
                raise ValueError("malformed index-hint clause in SQL")
            j += 3
            continue
        if _tok_is_kw(tok, "NOT") and j + 1 < len(tokens) and _tok_is_kw(tokens[j + 1], "INDEXED"):
            j += 2
            continue
        if _tok_is_kw(tok, "ON"):
            j += 1
            while j < len(tokens):
                t = tokens[j]
                if _tok_is_punct(t, "("):
                    close = _find_matching_paren(tokens, j)
                    inner = tokens[j + 1 : close]
                    if inner and _tok_is_kw(inner[0], "SELECT", "WITH"):
                        _, sub_reads, _ = _parse_d1_proxy_statement(
                            inner, visible_ctes, allow_dml=False, allow_pragma=False,
                        )
                        found_reads.update(sub_reads)
                    else:
                        found_reads.update(_scan_d1_proxy_read_clauses(inner, visible_ctes))
                    j = close + 1
                    continue
                if _tok_is_kw(t, "IN") and (j + 1 >= len(tokens) or not _tok_is_punct(tokens[j + 1], "(")):
                    raise ValueError("IN <table> is not allowed; use IN (SELECT ... FROM <table>)")
                if (
                    _tok_is_punct(t, ",")
                    or _tok_is_kw(t, "JOIN", *_SQL_JOIN_MODIFIERS)
                    or _tok_is_kw(t, *_SQL_FROM_TERMINATORS)
                    or (_tok_is_kw(t, "ON") and j + 1 < len(tokens) and _tok_is_kw(tokens[j + 1], "CONFLICT"))
                ):
                    break
                j += 1
            continue
        if _tok_is_kw(tok, "USING"):
            if j + 1 >= len(tokens) or not _tok_is_punct(tokens[j + 1], "("):
                raise ValueError("malformed USING clause in SQL")
            j = _find_matching_paren(tokens, j + 1) + 1
            continue
        if not seen_alias and _tok_is_ident_like(tok):
            j += 1
            seen_alias = True
            continue
        raise ValueError(f"unexpected token in FROM clause: {tok[1]!r}")

    if expect_source:
        raise ValueError("incomplete FROM/JOIN clause in SQL")
    return j, found_reads


def _scan_d1_proxy_read_clauses(
    tokens: list[tuple[str, str]],
    visible_ctes: frozenset[str],
) -> set[str]:
    """Scan tokens for all FROM/JOIN table references and nested subqueries."""
    read_tables: set[str] = set()
    i = 0
    while i < len(tokens):
        tok = tokens[i]
        if _tok_is_punct(tok, "("):
            close = _find_matching_paren(tokens, i)
            inner = tokens[i + 1 : close]
            if inner:
                if _tok_is_kw(inner[0], "SELECT", "WITH"):
                    _, sub_reads, _ = _parse_d1_proxy_statement(
                        inner, visible_ctes, allow_dml=False, allow_pragma=False,
                    )
                    read_tables.update(sub_reads)
                elif _tok_is_kw(inner[0], *_SQL_FORBIDDEN_SUBQUERY_VERBS):
                    raise ValueError(f"SQL verb not allowed inside subquery: {inner[0][1].upper()}")
                else:
                    read_tables.update(_scan_d1_proxy_read_clauses(inner, visible_ctes))
            i = close + 1
            continue
        if _tok_is_kw(tok, "FROM"):
            next_idx, found = _parse_d1_proxy_from_clause(tokens, i + 1, visible_ctes)
            read_tables.update(found)
            i = next_idx
            continue
        if _tok_is_kw(tok, "JOIN"):
            raise ValueError("unexpected JOIN outside FROM clause")
        if _tok_is_kw(tok, "IN") and (i + 1 >= len(tokens) or not _tok_is_punct(tokens[i + 1], "(")):
            raise ValueError("IN <table> is not allowed; use IN (SELECT ... FROM <table>)")
        i += 1
    return read_tables


def _extract_d1_proxy_dml_target(
    tokens: list[tuple[str, str]],
    verb_idx: int,
    verb: str,
) -> tuple[str, int]:
    """Extract the target table of an INSERT/REPLACE/UPDATE/DELETE statement."""
    idx = verb_idx + 1
    if verb == "INSERT":
        if idx < len(tokens) and _tok_is_kw(tokens[idx], "OR"):
            if idx + 1 >= len(tokens) or not _tok_is_kw(tokens[idx + 1], *_SQL_CONFLICT_ACTIONS):
                raise ValueError("malformed INSERT OR clause in SQL")
            idx += 2
        if idx >= len(tokens) or not _tok_is_kw(tokens[idx], "INTO"):
            raise ValueError("INSERT statement must specify INTO <table>")
        idx += 1
    elif verb == "REPLACE":
        if idx >= len(tokens) or not _tok_is_kw(tokens[idx], "INTO"):
            raise ValueError("REPLACE statement must specify INTO <table>")
        idx += 1
    elif verb == "UPDATE":
        if idx < len(tokens) and _tok_is_kw(tokens[idx], "OR"):
            if idx + 1 >= len(tokens) or not _tok_is_kw(tokens[idx + 1], *_SQL_CONFLICT_ACTIONS):
                raise ValueError("malformed UPDATE OR clause in SQL")
            idx += 2
    elif verb == "DELETE":
        if idx >= len(tokens) or not _tok_is_kw(tokens[idx], "FROM"):
            raise ValueError("DELETE statement must specify FROM <table>")
        idx += 1
    else:
        raise ValueError(f"SQL verb not allowed for FinLab D1 proxy: {verb}")

    if idx >= len(tokens) or not _tok_is_ident_like(tokens[idx]):
        raise ValueError(f"missing target table for {verb} statement")
    target = tokens[idx][1].lower()
    if idx + 1 < len(tokens) and _tok_is_punct(tokens[idx + 1], "."):
        raise ValueError(f"schema-qualified table names are not allowed: {target}")
    return target, idx + 1


def _parse_d1_proxy_statement(
    tokens: list[tuple[str, str]],
    visible_ctes: frozenset[str],
    *,
    allow_dml: bool,
    allow_pragma: bool,
) -> tuple[str, set[str], set[str]]:
    """Parse a single SQLite statement into (verb, read_tables, write_tables)."""
    if not tokens:
        raise ValueError("sql is required")

    if _tok_is_kw(tokens[0], "PRAGMA"):
        if not allow_pragma:
            raise ValueError("PRAGMA is not allowed in this context")
        if (
            len(tokens) != 5
            or not _tok_is_kw(tokens[1], "TABLE_INFO")
            or not _tok_is_punct(tokens[2], "(")
            or tokens[3][0] not in ("WORD", "IDENT", "STRING")
            or not _tok_is_punct(tokens[4], ")")
        ):
            raise ValueError("only read-only PRAGMA table_info(<table>) is allowed")
        table = tokens[3][1].strip().lower()
        if not table or "." in table or any(ch.isspace() for ch in table):
            raise ValueError(f"invalid PRAGMA table_info target: {tokens[3][1]!r}")
        return "PRAGMA", {table}, set()

    idx = 0
    local_ctes = set(visible_ctes)
    read_tables: set[str] = set()
    write_tables: set[str] = set()

    if _tok_is_kw(tokens[0], "WITH"):
        idx = 1
        if idx < len(tokens) and _tok_is_kw(tokens[idx], "RECURSIVE"):
            idx += 1
        while True:
            if idx >= len(tokens) or not _tok_is_ident_like(tokens[idx]):
                raise ValueError("malformed CTE: expected identifier")
            cte_name = tokens[idx][1].lower()
            idx += 1
            if idx < len(tokens) and _tok_is_punct(tokens[idx], "("):
                close = _find_matching_paren(tokens, idx)
                for col_tok in tokens[idx + 1 : close]:
                    if not (_tok_is_ident_like(col_tok) or _tok_is_punct(col_tok, ",")):
                        raise ValueError("malformed CTE column list")
                idx = close + 1
            if idx >= len(tokens) or not _tok_is_kw(tokens[idx], "AS"):
                raise ValueError("malformed CTE: expected AS")
            idx += 1
            if idx + 1 < len(tokens) and _tok_is_kw(tokens[idx], "NOT") and _tok_is_kw(tokens[idx + 1], "MATERIALIZED"):
                idx += 2
            elif idx < len(tokens) and _tok_is_kw(tokens[idx], "MATERIALIZED"):
                idx += 1
            if idx >= len(tokens) or not _tok_is_punct(tokens[idx], "("):
                raise ValueError("malformed CTE: expected (")
            close = _find_matching_paren(tokens, idx)
            cte_body = tokens[idx + 1 : close]
            if not cte_body:
                raise ValueError("empty CTE body")
            # Validate CTE body before adding cte_name to local_ctes to prevent table shadowing.
            cte_verb, cte_reads, cte_writes = _parse_d1_proxy_statement(
                cte_body, frozenset(local_ctes), allow_dml=False, allow_pragma=False,
            )
            if cte_verb != "SELECT" or cte_writes:
                raise ValueError("CTE body must be read-only SELECT")
            read_tables.update(cte_reads)
            local_ctes.add(cte_name)
            idx = close + 1
            if idx < len(tokens) and _tok_is_punct(tokens[idx], ","):
                idx += 1
                continue
            break

    if idx >= len(tokens) or tokens[idx][0] != "WORD":
        raise ValueError("missing SQL statement verb")

    verb = tokens[idx][1].upper()
    cte_scope = frozenset(local_ctes)
    if verb == "SELECT":
        read_tables.update(_scan_d1_proxy_read_clauses(tokens[idx + 1 :], cte_scope))
        return verb, read_tables, write_tables

    if verb in D1_PROXY_ALLOWED_DML:
        if not allow_dml:
            raise ValueError(f"SQL verb not allowed for FinLab D1 proxy: {verb}")
        target, scan_start = _extract_d1_proxy_dml_target(tokens, idx, verb)
        write_tables.add(target)
        read_tables.update(_scan_d1_proxy_read_clauses(tokens[scan_start:], cte_scope))
        return verb, read_tables, write_tables

    raise ValueError(f"SQL verb not allowed for FinLab D1 proxy: {verb}")


def _validate_d1_proxy_sql(
    sql: str,
    *,
    domain: str,
    allow_read: bool,
    allow_dml: bool,
) -> str:
    normalized_domain = str(domain or "").strip().lower()
    if normalized_domain not in D1_PROXY_DOMAIN_TABLE_WHITELIST:
        raise ValueError(f"D1 proxy domain not allowed: {normalized_domain or 'empty'}")

    tokens = _tokenize_d1_proxy_sql(sql)
    verb, read_tables, write_tables = _parse_d1_proxy_statement(
        tokens, frozenset(), allow_dml=allow_dml, allow_pragma=allow_read,
    )

    allowed_verbs: set[str] = set()
    if allow_read:
        allowed_verbs.update(D1_PROXY_ALLOWED_READ)
    if allow_dml:
        allowed_verbs.update(D1_PROXY_ALLOWED_DML)
    if verb not in allowed_verbs:
        raise ValueError(f"SQL verb not allowed for FinLab D1 proxy: {verb}")

    domain_policy = D1_PROXY_DOMAIN_TABLE_WHITELIST[normalized_domain]
    if verb == "SELECT" and not read_tables:
        raise ValueError("SELECT statement must reference an allowed table")
    if verb in D1_PROXY_ALLOWED_DML and not write_tables:
        raise ValueError(f"{verb} statement must target an allowed table")

    disallowed_reads = sorted(read_tables - domain_policy["read"])
    if disallowed_reads:
        raise ValueError(
            f"D1 proxy read table not allowed for domain '{normalized_domain}': {', '.join(disallowed_reads)}"
        )
    disallowed_writes = sorted(write_tables - domain_policy["dml"])
    if disallowed_writes:
        raise ValueError(
            f"D1 proxy write table not allowed for domain '{normalized_domain}': {', '.join(disallowed_writes)}"
        )
    return verb


def _d1_proxy_client(domain: str):
    normalized = str(domain or "").strip().lower()
    if normalized not in D1_PROXY_ALLOWED_DOMAINS:
        raise HTTPException(status_code=400, detail=f"D1 proxy domain not allowed: {normalized or 'empty'}")
    from services.d1_domain_client import D1DataDomain, client_for_domain

    try:
        resolved = D1DataDomain(normalized)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=f"invalid D1 proxy domain: {normalized}") from exc
    return client_for_domain(resolved)


def build_finlab_backfill_modal_payload(req: FinLabBackfillRunRequest) -> dict[str, Any]:
    if req.years not in {3, 5}:
        raise ValueError("years must be 3 or 5")
    payload = {
        key: value
        for key, value in _model_dump(req).items()
        if value is not None and key != "dry_run"
    }
    payload["executor"] = "modal"
    payload["source"] = "finlab_v4_backfill"
    worker_url = os.environ.get("STOCKVISION_WORKER_URL", "").strip().rstrip("/")
    worker_token = os.environ.get("STOCKVISION_AUTH_TOKEN", "").strip()
    if worker_url:
        payload["callback_url"] = f"{worker_url}/api/admin/scheduler-callback"
    if worker_token:
        payload["callback_token"] = worker_token
    controller_base_url = _controller_base_url()
    controller_token = _controller_token()
    if controller_base_url:
        payload["controller_callback_url"] = f"{controller_base_url}/finlab/backfill/callback"
        payload["controller_d1_query_url"] = f"{controller_base_url}/finlab/backfill/d1/query"
        payload["controller_d1_batch_url"] = f"{controller_base_url}/finlab/backfill/d1/batch"
    if controller_token:
        payload["controller_token"] = controller_token
    market_database_id = os.environ.get("CF_D1_MARKET_DB_ID", "").strip()
    if market_database_id:
        payload["cf_d1_market_db_id"] = market_database_id
    core_database_id = os.environ.get("CF_D1_CORE_DB_ID", "").strip()
    if core_database_id:
        payload["cf_d1_core_db_id"] = core_database_id
    active_domains = os.environ.get("MULTI_D1_ACTIVE_DOMAINS", "").strip()
    if active_domains:
        payload["multi_d1_active_domains"] = active_domains
    return payload


def _truthy_flag(value: str | None) -> bool:
    return str(value or "").strip().lower() in {"1", "true", "yes"}


def _int_env(name: str, default: int) -> int:
    try:
        value = int(str(os.environ.get(name) or "").strip())
    except (TypeError, ValueError):
        return default
    return value if value > 0 else default


def _csv_env(name: str, default: str) -> list[str]:
    text = str(os.environ.get(name) or default or "").strip()
    return [item.strip() for item in text.split(",") if item.strip()]


def _finlab_backfill_prefix() -> str:
    return os.environ.get("FINLAB_BACKFILL_GCS_PREFIX", "finlab/v4/backfill").strip().strip("/") or "finlab/v4/backfill"


def _long_sequence_base_5y_prefix(bucket_name: str) -> str:
    explicit = os.environ.get("FINLAB_LONG_SEQUENCE_5Y_BASE_PREFIX", "").strip().rstrip("/")
    if explicit:
        return explicit
    run_id = os.environ.get("FINLAB_LONG_SEQUENCE_5Y_BASE_RUN_ID", "finlab-v4-5y-20260518-024944").strip()
    return f"gs://{bucket_name}/{_finlab_backfill_prefix()}/{run_id}"


def _latest_verified_sequence_sources(bucket_name: str, cutoff: str) -> list[str]:
    if not cutoff:
        return []
    try:
        from google.cloud import storage
        from services.active8_prep_lifecycle import (
            Active8PrepDependencyPending,
            _latest_immutable_sequence,
        )

        _, manifest = _latest_immutable_sequence(storage.Client().bucket(bucket_name), cutoff)
    except Active8PrepDependencyPending:
        return []
    source = manifest.get("source") if isinstance(manifest.get("source"), dict) else {}
    prefixes = source.get("source_gcs_prefixes") if isinstance(source, dict) else []
    verified: list[str] = []
    for prefix in prefixes or []:
        normalized = str(prefix).rstrip("/")
        match = re.search(r"/finlab-v4-(?:daily|3y|5y)-(\d{8})(?:-|$)", normalized)
        if not normalized.startswith(f"gs://{bucket_name}/") or not match:
            continue
        raw_date = match.group(1)
        source_date = f"{raw_date[:4]}-{raw_date[4:6]}-{raw_date[6:8]}"
        if source_date <= cutoff:
            verified.append(normalized)
    return verified


def _is_long_sequence_tail_backfill_run(run_id: str) -> bool:
    return "-3y-" in run_id or "-daily-" in run_id


def _gcs_object_exists(gcs_uri: str) -> bool:
    if not gcs_uri.startswith("gs://"):
        return False
    bucket_name, key = gcs_uri[5:].split("/", 1)
    from google.cloud import storage

    return storage.Client().bucket(bucket_name).blob(key).exists()


async def _maybe_spawn_long_sequence_refresh(body: dict[str, Any]) -> dict[str, Any]:
    """Refresh long-history sequence prep after a successful daily FinLab run."""
    if not _truthy_flag(os.environ.get("FINLAB_LONG_SEQUENCE_REFRESH_ENABLED", "1")):
        return {"status": "skipped", "reason": "disabled"}
    if str(body.get("status") or "").lower() != "success":
        return {"status": "skipped", "reason": "non_success_backfill"}

    result = body.get("result") if isinstance(body.get("result"), dict) else {}
    run_id = str(result.get("run_id") or body.get("run_id") or "").strip()
    if not run_id or not _is_long_sequence_tail_backfill_run(run_id):
        return {"status": "skipped", "reason": "not_daily_tail_backfill", "run_id": run_id}

    bucket_name = os.environ.get("GCS_BUCKET_NAME", "").strip()
    if not bucket_name:
        return {"status": "skipped", "reason": "GCS_BUCKET_NAME_not_configured"}

    configured_root = os.environ.get(
        "FINLAB_LONG_SEQUENCE_OUTPUT_PREFIX", "universal/sequence_long/runs"
    ).strip().strip("/")
    if configured_root.endswith("/latest"):
        configured_root = f"{configured_root[:-7].rstrip('/')}/runs"
    elif not configured_root.endswith("/runs"):
        configured_root = f"{configured_root}/runs"
    safe_run_id = "".join(char if char.isalnum() or char in {"-", "_"} else "-" for char in run_id)
    output_prefix = f"{configured_root}/{safe_run_id}"
    tail_prefix = f"gs://{bucket_name}/{_finlab_backfill_prefix()}/{run_id}"
    source_prefixes = [tail_prefix]
    lanes = _csv_env("FINLAB_LONG_SEQUENCE_LANES", "daily_price")
    if "daily_price" in lanes:
        required_uris = [f"{tail_prefix}/raw/daily_price_full_vintage/{name}"
                         for name in ("adj_close.parquet", "adj_open.parquet", "manifest.json")]
        missing_uris = await asyncio.to_thread(
            lambda: [uri for uri in required_uris if not _gcs_object_exists(uri)]
        )
        if missing_uris:
            return {
                "status": "skipped",
                "reason": "tail_daily_price_adjusted_ohlc_label_contract_missing",
                "run_id": run_id,
                "required_uris": required_uris,
                "missing_uris": missing_uris,
            }

    payload = {
        "source_gcs_prefixes": source_prefixes,
        "output_gcs_prefix": output_prefix,
        "lanes": lanes,
        "min_len": _int_env("FINLAB_LONG_SEQUENCE_MIN_LEN", 65),
        "batch_size": _int_env("FINLAB_LONG_SEQUENCE_BATCH_SIZE", 512),
        "trigger_source": "finlab_backfill_controller_callback",
        "trigger_run_id": run_id,
        "run_date": body.get("run_date"),
        "end_date": body.get("run_date"),
        "require_single_adjustment_capture": True,
    }

    from services import modal_client

    spawned = await modal_client.build_finlab_long_sequence_prep(payload, fire_and_forget=True)
    return {
        "status": spawned.get("status", "spawned"),
        "function": "build_finlab_long_sequence_prep",
        "output_gcs_prefix": output_prefix,
        "source_gcs_prefixes": payload["source_gcs_prefixes"],
        "base_source_status": "excluded_single_capture_required",
        "base_missing_uris": [],
        "prior_sequence_source_count": 0,
        "trigger_run_id": run_id,
    }


@router.post("/backfill/run")
async def run_finlab_backfill(req: FinLabBackfillRunRequest) -> dict:
    """Spawn FinLab backfill on Modal; do not run the long job in ml-controller."""
    try:
        payload = build_finlab_backfill_modal_payload(req)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc

    executor = os.environ.get("FINLAB_BACKFILL_EXECUTOR", "").strip().lower()
    if req.dry_run:
        safe_payload = {
            **payload,
            "callback_token": "***" if payload.get("callback_token") else "",
            "controller_token": "***" if payload.get("controller_token") else "",
        }
        return {
            "status": "dry_run",
            "executor": executor or "not_configured",
            "payload": safe_payload,
        }
    if req.continue_evening_chain and not (payload.get("callback_url") and payload.get("callback_token")):
        raise HTTPException(
            status_code=409,
            detail="STOCKVISION_WORKER_URL and STOCKVISION_AUTH_TOKEN are required for FinLab evening-chain callback",
        )
    if not (
        payload.get("controller_callback_url")
        and payload.get("controller_d1_query_url")
        and payload.get("controller_d1_batch_url")
        and payload.get("controller_token")
    ):
        raise HTTPException(
            status_code=409,
            detail="ML_CONTROLLER_PUBLIC_URL and ML_CONTROLLER_SECRET are required for Modal FinLab controller callback/D1 proxy",
        )
    if executor != "modal":
        raise HTTPException(
            status_code=409,
            detail="FINLAB_BACKFILL_EXECUTOR=modal is required before spawning Modal FinLab backfill",
        )
    from services import modal_client
    supersede_call_id = str(payload.get("supersede_function_call_id") or "").strip()
    cancel_result = None
    if supersede_call_id:
        # Fail closed: spawning after a failed cancellation can run two writers
        # for the same idempotency key and let a stale callback advance the DAG.
        cancel_result = await modal_client.cancel_finlab_v4_backfill(supersede_call_id)
    spawned = await modal_client.spawn_finlab_v4_backfill(payload)
    if cancel_result is not None:
        spawned["superseded_call"] = cancel_result
    return spawned


@router.post("/backfill/d1/query")
async def finlab_backfill_d1_query(req: FinLabD1QueryRequest) -> dict:
    """Controller-owned D1 proxy for Modal FinLab backfill read/write steps."""
    try:
        verb = _validate_d1_proxy_sql(req.sql, domain=req.domain, allow_read=True, allow_dml=True)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc

    async with _D1_PROXY_LOCK:
        client = _d1_proxy_client(req.domain)

        if verb in D1_PROXY_ALLOWED_READ:
            rows = await asyncio.to_thread(client.query, req.sql, req.params, timeout=120.0)
            item = {
                "success": True,
                "results": rows,
                "meta": {"mode": "controller_d1_proxy", "operation": "query"},
            }
        else:
            result = await asyncio.to_thread(client.execute, req.sql, req.params, timeout=120.0)
            item = {
                "success": True,
                "results": result.get("results", []),
                "meta": {**(result.get("meta") or {}), "mode": "controller_d1_proxy", "operation": "execute"},
            }
    return {"success": True, "result": [item]}


@router.post("/backfill/d1/batch")
async def finlab_backfill_d1_batch(req: FinLabD1BatchRequest) -> dict:
    """Controller-owned D1 batch proxy for Modal FinLab canonical writes."""
    if not req.statements:
        raise HTTPException(status_code=400, detail="statements must be a non-empty array")
    statements: list[tuple[str, list[Any]]] = []
    try:
        for statement in req.statements:
            _validate_d1_proxy_sql(statement.sql, domain=req.domain, allow_read=False, allow_dml=True)
            statements.append((statement.sql, statement.params))
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc

    async with _D1_PROXY_LOCK:
        client = _d1_proxy_client(req.domain)
        result = await asyncio.to_thread(client.batch_execute, statements, timeout=120.0, chunk_size=req.chunk_size)
    return {"ok": True, **result}


@router.post("/backfill/callback")
async def finlab_backfill_controller_callback(req: FinLabBackfillCallbackRequest) -> dict:
    """Receive Modal FinLab completion on GCP, then forward scheduler callback to Worker."""
    from routers.pipeline import _callback_worker

    body = _model_dump(req)
    # Worker atomically records market + sequence outbox before acknowledging.
    # Slow GCS probing must not hold the Modal completion callback open.
    await _callback_worker(body)
    return {
        "ok": True,
        "forwarded": True,
        "task": body.get("task"),
        "status": body.get("status"),
        "run_id": body.get("run_id"),
        "run_date": body.get("run_date"),
        "long_sequence_refresh": {"status": "queued_by_worker_outbox"},
    }


@router.post("/backfill/sequence-refresh")
async def finlab_sequence_refresh(req: FinLabBackfillCallbackRequest) -> dict:
    # Synchronous GCS probes are offloaded inside preparation; Modal stays on
    # the request event loop with the rest of the async client lifecycle.
    return await _maybe_spawn_long_sequence_refresh(_model_dump(req))


@router.post("/execution/smoke")
async def run_finlab_execution_smoke_route(req: FinLabExecutionSmokeRequest) -> dict:
    """Read-only FinLab/Sinopac execution lane smoke check.

    This route never submits live orders. Broker login is blocked unless the
    caller explicitly sets allow_broker_login=true.
    """
    async with _FINLAB_EXECUTION_SMOKE_LOCK:
        return await asyncio.to_thread(
            run_finlab_execution_smoke,
            allow_broker_login=req.allow_broker_login,
            preview_noop=req.preview_noop,
        )


@router.post("/execution/l5-market-data")
async def run_finlab_l5_market_data_route(req: FinLabL5MarketDataRequest) -> dict:
    """Production-simulated L5 market-data readback.

    This route may log in for live market data when explicitly allowed, but it
    never creates, previews, submits, updates, or cancels orders.
    """
    payload = await asyncio.to_thread(
        run_finlab_l5_market_data,
        symbols=req.symbols,
        allow_broker_login=req.allow_broker_login,
    )
    payload["production_like_market_data"] = True
    payload["live_submit_enabled"] = False
    payload["can_submit_real_order"] = False
    return payload


@router.post("/execution/preview")
async def run_finlab_execution_preview_route(req: FinLabExecutionPreviewRequest) -> dict:
    """Preview a StockVision order intent through the pre-pilot FinLab adapter.

    This route never submits live orders. Without an enabled broker preview
    factory it fails closed with a visible reason.
    """
    return await asyncio.to_thread(
        run_finlab_execution_preview,
        intent=req.intent,
        allow_broker_login=req.allow_broker_login,
    )


@router.post("/execution/live-submit")
async def run_finlab_live_submit_route(
    req: FinLabLiveSubmitRequest,
    x_execution_signature: str | None = Header(default=None, alias="X-Execution-Signature"),
) -> dict:
    """Submit a validated StockVision order intent through FinLab/Sinopac.

    The route is installed before real trading so the execution contract is
    production-shaped, but it stays blocked unless FINLAB_LIVE_SUBMIT_ENABLED
    and request allow_live_submit are both explicit.
    """
    async with _FINLAB_LIVE_SUBMIT_LOCK:
        return await asyncio.to_thread(
            run_finlab_live_submit,
            packet=req.packet or None,
            intent=req.intent,
            signature=x_execution_signature,
            allow_live_submit=req.allow_live_submit,
        )


@router.post("/execution/shadow-relay")
def relay_finlab_execution_shadow_route(
    req: FinLabExecutionShadowRelayRequest,
    x_execution_signature: str | None = Header(default=None, alias="X-Execution-Signature"),
) -> dict:
    """Relay a signed non-mutating shadow packet to the IAM-private gateway."""
    return relay_execution_shadow(packet=req.packet, signature=x_execution_signature)


@router.post("/execution/live-relay")
def relay_finlab_execution_live_route(
    req: FinLabLiveSubmitRequest,
    x_execution_signature: str | None = Header(default=None, alias="X-Execution-Signature"),
) -> dict:
    """Forward a signed live packet to the IAM-private gateway once."""
    if req.intent is not None:
        return {"status": "blocked", "reason": "legacy_live_submit_intent_not_allowed"}
    return relay_execution_live_submit(
        packet=req.packet,
        signature=x_execution_signature,
        allow_live_submit=req.allow_live_submit,
    )


attach_to_controller()  # 停止沒停成的標記存 GCS，換 instance 也找得到

PAUSE_ROUTING_ATTEMPTS = 3
PAUSE_ROUTING_BUDGET_SECONDS = 6.0


def _with_execution_routing(fn, *, attempts: int = 1):
    """Freeze `db:routing:v1:execution` ONCE per request if caller has not already frozen it."""
    from services.pg_native_routing import (
        current_flow_routing,
        flow_routing_scope,
        freeze_flow_routing,
    )

    ctx = current_flow_routing()
    if ctx is not None and "execution" in ctx.domains:
        return fn()
    started = time.monotonic()
    for attempt in range(1, max(1, attempts) + 1):
        try:
            frozen = freeze_flow_routing(["execution"])
            break
        except Exception:
            if attempt >= attempts or time.monotonic() - started >= PAUSE_ROUTING_BUDGET_SECONDS:
                raise
            time.sleep(0.3)
    with flow_routing_scope(frozen):
        return fn()


@router.post("/execution/return-to-paper")
def return_to_paper_route(req: FinLabPaperReturnRequest) -> dict:
    """R17 one-click pause: no approval, stops new Live buys and sells, keeps reconciliation."""
    from services.execution_submission_control import (
        clear_pending_pause_retry,
        record_unconfirmed_pause_failure,
    )

    def _run() -> dict:
        control = D1SubmissionControl()
        try:
            result = control.pause(request_id=req.request_id, actor=req.actor, reason=req.reason)
            clear_pending_pause_retry()
            return result
        except SubmissionControlConflict as exc:
            raise HTTPException(409, str(exc)) from exc
        except Exception:
            # A lost write must never read as confirmed; alert & flag retry until durable pause succeeds.
            record_unconfirmed_pause_failure(reason="pause_write_failed")
            return {
                **control.state(
                    timeout=UI_STATUS_READ_TIMEOUT_SECONDS,
                    max_attempts=UI_STATUS_MAX_ATTEMPTS,
                ),
                "pause_confirmed": False,
                "pending_pause_retry": True,
                "reason_detail": "paper_return_unconfirmed_read_submission_state",
            }
    try:
        # 停止鍵不可以因為 KV 抖一下就沒寫進去。
        return _with_execution_routing(_run, attempts=PAUSE_ROUTING_ATTEMPTS)
    except HTTPException:
        raise
    except Exception:
        # SA #1 (12/28): KV 全斷時不雙寫；明確回報沒有停成、立刻發 Discord、並標記待 KV 恢復後提醒再按一次停止。
        record_unconfirmed_pause_failure(reason="pause_routing_unavailable")
        control = D1SubmissionControl()
        return {
            **control.state(
                timeout=UI_STATUS_READ_TIMEOUT_SECONDS,
                max_attempts=UI_STATUS_MAX_ATTEMPTS,
            ),
            "pause_confirmed": False,
            "pending_pause_retry": True,
            "reason_detail": "pause_routing_unavailable",
        }


@router.post("/execution/resume")
async def resume_live_route(request: Request) -> dict:
    """R17 resume (Wei D-8). The raw body is parsed in resume_live, not by FastAPI, whose
    422 body echoes what was submitted (the approval values)."""
    return await run_in_threadpool(resume_live, await request.body(), headers=request.headers)


def resume_live(
    body: Any,
    *,
    headers: Mapping[str, str] | None = None,
    env: Mapping[str, str] | None = None,
    now: Any = None,
) -> dict:
    """Wei scope, expiry and R4-gate receipt must match deployed values AND carry a valid
    one-time Worker HMAC signature binding Wei's actor identity (CR r3 F3 + SA 12/26 ruling).
    """
    from services.live_trial import verify_formal_resume_worker_signature

    try:
        req = FinLabLiveResumeRequest.model_validate(json.loads(body) if isinstance(body, (bytes, str)) else body)
    except ValueError:  # malformed JSON or a ValidationError
        raise HTTPException(422, "live_resume_request_invalid") from None

    verified_actor, sig_err = verify_formal_resume_worker_signature(
        env=env,
        headers=headers,
        request_id=req.request_id,
        approval_scope=req.approval_scope,
        approval_expires_at=req.approval_expires_at,
        gate_receipt_sha256=req.gate_receipt_sha256,
        actor=req.actor,
        now=now,
    )
    if sig_err is not None or not verified_actor:
        raise HTTPException(422, sig_err or "live_trial_worker_signature_invalid")

    def _run() -> dict:
        control = D1SubmissionControl(env=env) if env is not None else D1SubmissionControl()
        claim_fn = getattr(control, "claim_resume_request_id", None)
        if callable(claim_fn):
            try:
                claim_fn(req.request_id, kind="formal")
            except SubmissionControlConflict as exc:
                raise HTTPException(409, str(exc)) from exc
        try:
            return control.resume(
                request_id=req.request_id,
                actor=verified_actor,
                reason=req.reason,
                approval_scope=req.approval_scope,
                approval_expires_at=req.approval_expires_at,
                gate_receipt_sha256=req.gate_receipt_sha256,
            )
        except SubmissionControlConflict as exc:
            raise HTTPException(409, str(exc)) from exc
        except Exception:
            return {**control.state(), "resume_confirmed": False}

    try:
        return _with_execution_routing(_run)
    except HTTPException:
        raise
    except Exception:
        control = D1SubmissionControl(env=env) if env is not None else D1SubmissionControl()
        return {**control.state(), "resume_confirmed": False}


@router.post("/execution/resume-trial")
async def resume_trial_live_route(request: Request) -> dict:
    """Card #926 (832-TR) + Card #964 F5/F3 trial resume. Parsed outside FastAPI so 422 never echoes authorization values."""
    return await run_in_threadpool(resume_trial_live, await request.body(), headers=request.headers)


def resume_trial_live(
    body: Any,
    *,
    headers: Mapping[str, str] | None = None,
    env: Mapping[str, str] | None = None,
    now: Any = None,
) -> dict:
    """Open trial submission using the separate Trial Authorization (never formal R4 receipt).

    CR r3 F3 + SA Ruling #1: Accepts ONLY confirmation_code + Worker HMAC signature binding
    Wei's actor + one-time request_id (signed with LIVE_TRIAL_RESUME_WORKER_SECRET).
    Passing trial_authorization_sha256 or bad/missing/tampered-actor HMAC returns 422;
    replaying any previously seen request_id (including rejected attempts) returns 409.
    """
    from services.live_trial import verify_trial_resume_worker_signature

    try:
        parsed = json.loads(body) if isinstance(body, (bytes, str)) else body
        if not isinstance(parsed, Mapping) or "trial_authorization_sha256" in parsed:
            raise ValueError("raw_trial_authorization_sha256_forbidden")
        req = FinLabLiveTrialResumeRequest.model_validate(parsed)
    except ValueError:
        raise HTTPException(422, "live_trial_resume_request_invalid") from None
    if req.use_deployed_authorization is not True:
        raise HTTPException(422, "live_trial_resume_request_invalid")
    if not req.confirmation_code.strip():
        raise HTTPException(422, "live_trial_confirmation_code_required")

    verified_actor, sig_err = verify_trial_resume_worker_signature(
        env=env,
        headers=headers,
        request_id=req.request_id,
        confirmation_code=req.confirmation_code,
        actor=req.actor,
        now=now,
    )
    if sig_err is not None or not verified_actor:
        raise HTTPException(422, sig_err or "live_trial_worker_signature_invalid")

    def _run() -> dict:
        control = D1SubmissionControl(env=env) if env is not None else D1SubmissionControl()
        claim_fn = getattr(control, "claim_resume_request_id", None)
        if callable(claim_fn):
            try:
                claim_fn(req.request_id, kind="trial")
            except SubmissionControlConflict as exc:
                raise HTTPException(409, str(exc)) from exc
        try:
            return control.resume_trial_deployed(
                request_id=req.request_id,
                actor=verified_actor,
                reason=req.reason,
                confirmation_code=req.confirmation_code,
            )
        except SubmissionControlConflict as exc:
            if getattr(exc, "details", None):
                raise HTTPException(409, {"reason": str(exc), **exc.details}) from exc
            raise HTTPException(409, str(exc)) from exc
        except Exception:
            return {**control.state(), "resume_confirmed": False}

    try:
        return _with_execution_routing(_run)
    except HTTPException:
        raise
    except Exception:
        control = D1SubmissionControl(env=env) if env is not None else D1SubmissionControl()
        return {**control.state(), "resume_confirmed": False}


@router.get("/execution/trial-broker-check")
async def trial_broker_check_route() -> dict:
    """CR r3 F2: On-demand read-only, ZERO-DB-WRITE broker holdings/open-orders readiness check."""
    return await run_in_threadpool(trial_broker_check_live)


def trial_broker_check_live(*, env: Mapping[str, str] | None = None) -> dict:
    def _run() -> dict:
        control = D1SubmissionControl(env=env) if env is not None else D1SubmissionControl()
        return control.trial_broker_check()
    try:
        return _with_execution_routing(_run)
    except Exception:
        control = D1SubmissionControl(env=env) if env is not None else D1SubmissionControl()
        return control.trial_broker_check()


@router.get("/execution/trial-preflight-status")
async def trial_preflight_status_route() -> dict:
    """CR r3 F4: Read-only preflight status (gateway trial status + broker readiness, zero secrets/DB writes)."""
    return await run_in_threadpool(trial_preflight_status_live)


def trial_preflight_status_live(*, env: Mapping[str, str] | None = None) -> dict:
    def _run() -> dict:
        control = D1SubmissionControl(env=env) if env is not None else D1SubmissionControl()
        return control.trial_preflight_status()
    try:
        return _with_execution_routing(_run)
    except Exception:
        control = D1SubmissionControl(env=env) if env is not None else D1SubmissionControl()
        return control.trial_preflight_status()


@router.get("/execution/submission-state")
def submission_state_route() -> dict:
    from services.execution_submission_control import check_pending_pause_retry_on_recovery

    def _read_state() -> dict:
        control = D1SubmissionControl()
        combined_fn = getattr(control, "state_with_trial_ui_status", None)
        if callable(combined_fn):
            return combined_fn(
                timeout=UI_STATUS_READ_TIMEOUT_SECONDS,
                max_attempts=UI_STATUS_MAX_ATTEMPTS,
            )
        base = control.state(
            timeout=UI_STATUS_READ_TIMEOUT_SECONDS,
            max_attempts=UI_STATUS_MAX_ATTEMPTS,
        )
        ui_status_fn = getattr(control, "trial_authorization_ui_status", None)
        if callable(ui_status_fn):
            return {**base, "trial_authorization": ui_status_fn()}
        return base

    def _run_with_recovery_check() -> dict:
        state_payload = _read_state()
        if check_pending_pause_retry_on_recovery(state_payload=state_payload):
            return {**state_payload, "pending_pause_retry": True}
        return state_payload

    try:
        return _with_execution_routing(_run_with_recovery_check)
    except Exception:
        return _read_state()


@router.get("/execution/live-intents/{idempotency_key}")
def relay_finlab_execution_live_status_route(idempotency_key: str) -> dict:
    return relay_execution_live_status(idempotency_key)


async def _run_finlab_production_simulated_loop(req: FinLabProductionSimulatedLoopRequest) -> dict:
    """Run a bounded 10-second execution loop with simulated paper orders.

    dry_run=true returns the plan only. dry_run=false calls Worker
    intraday-check every poll interval, so StockVision still owns the decision
    and paper order path. This route never submits real broker orders.
    """
    plan = build_production_simulated_loop_plan(
        duration_seconds=req.duration_seconds,
        poll_seconds=req.poll_seconds,
        rolling_bar_seconds=req.rolling_bar_seconds,
        max_symbols=req.max_symbols,
    )
    if req.dry_run:
        return {"status": "dry_run", "reason": None, "plan": plan}
    if not req.allow_worker_paper_order:
        return {"status": "blocked", "reason": "worker_paper_order_not_allowed", "plan": plan, "live_submit_enabled": False}
    if not _truthy_flag(os.environ.get("FINLAB_EXECUTION_LOOP_ENABLED")):
        return {"status": "blocked", "reason": "finlab_execution_loop_disabled", "plan": plan, "live_submit_enabled": False}
    return await run_production_simulated_execution_loop(
        duration_seconds=req.duration_seconds,
        poll_seconds=req.poll_seconds,
        rolling_bar_seconds=req.rolling_bar_seconds,
        max_symbols=req.max_symbols,
        worker_url=os.environ.get("STOCKVISION_WORKER_URL", ""),
        worker_auth_token=os.environ.get("STOCKVISION_AUTH_TOKEN", ""),
    )


@router.post("/execution/production-simulated-loop")
async def run_finlab_execution_production_simulated_loop_route(req: FinLabProductionSimulatedLoopRequest) -> dict:
    """Run the production-like loop with simulated paper orders only.

    This is the preferred route name for the pre-real-order stage: live market
    data and active Worker gates are allowed, but broker submit stays disabled.
    """
    return await _run_finlab_production_simulated_loop(req)
