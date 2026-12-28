#!/usr/bin/env python3
"""Card #991 (W5, SPEC §6.2 #5 & #7): Local Harness for Executing Real Worker TS Flows.

Replaces the legacy custom `w5_loopback_bridge.py` SQL bridge:
  - In **PG mode**, Worker TS executes SQL DIRECTLY through the real production TypeScript
    `worker/src/lib/pgD1Adapter.ts` (`PgD1Adapter` + `InvocationPgConnection` -> `node-postgres`
    -> local `sv_test_*` PG16). This server **REFUSES** `/bridge` `sql`/`batch` RPCs in PG mode.
  - Node Cloud Run jobs (`runBottomUpScreener` via `RestD1Database`) route through the
    PR #980 D1-REST PG proxy (`/client/v4/accounts/<acct>/d1/database/w5-<domain>/(query|raw)`),
    using `services.node_pg_proxy` when present in the repo or its protocol-identical handler
    backed by `pg_d1_adapter` (`PgConnectionPool`, atomic `BEGIN...COMMIT` batches).
  - In **D1 mode**, serves isolated local SQLite domain snapshots (with deterministic trading-day
    clock rewriting `rewrite_sqlite_clock_sql`).
  - In BOTH modes, serves strictly `127.0.0.1:0` authenticated (`hmac.compare_digest`) local
    KV, artifact store, and fail-closed cassette HTTP responses (`frozen_fetch`, `l4_allocate`,
    `frozen_ai`), with zero secrets leaked to child environment variables.
"""
from __future__ import annotations

import datetime as dt
import hashlib
import hmac
import json
import os
import re
import secrets
import shutil
import subprocess
import sys
import threading
import urllib.parse
from dataclasses import dataclass
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any, Callable, Mapping, Sequence

SCRIPT_DIR = Path(__file__).resolve().parent
REPO_ROOT = SCRIPT_DIR.parents[1]
ML_CONTROLLER_DIR = REPO_ROOT / "ml-controller"

for _p in (str(SCRIPT_DIR), str(ML_CONTROLLER_DIR)):
    if _p not in sys.path:
        sys.path.insert(0, _p)

import w5_external_cassette as w5c  # noqa: E402
from services import node_pg_proxy as prod_node_pg_proxy  # noqa: E402
from services import pg_d1_adapter as prod_pg_adapter  # noqa: E402

_D1_REST_PATH_RE = re.compile(
    r"^/client/v4/accounts/([^/]+)/d1/database/w5-([a-z_]+)/(query|raw)$"
)
_WRITE_VERB_RE = re.compile(r"^\s*(?:INSERT|UPDATE|DELETE|REPLACE|CREATE|ALTER|DROP)\b", re.IGNORECASE)
_WRITE_TABLE_RE = re.compile(
    r"(?:^\s*|;\s*|\b)"
    r"(?:INSERT\s+(?:OR\s+\w+\s+)?INTO|(?<!DO\s)UPDATE(?:\s+OR\s+\w+)?(?!\s+SET\b)|DELETE\s+FROM|REPLACE\s+INTO)\s+"
    r"(?:[\"`\[]?[A-Za-z_][A-Za-z0-9_]*[\"`\]]?\.)?[\"`\[]?([A-Za-z_][A-Za-z0-9_]*)[\"`\]]?",
    re.IGNORECASE,
)
_CTE_WRITE_RE = re.compile(r"^\s*WITH\b[\s\S]*?\)\s*(?:INSERT|UPDATE|DELETE|REPLACE)\b", re.IGNORECASE)
_TOKENS_RE = re.compile(
    r"--[^\n]*|/\*[\s\S]*?\*/|'[^']*(?:''[^']*)*'|\"[^\"]*(?:\"\"[^\"]*)*\"|`[^`]*(?:``[^`]*)*`|\[[^\]]*\]|[A-Za-z_][A-Za-z_0-9]*|\s+|."
)
_URL_ID_RE = re.compile(r"/[^/]*\d[^/]*(?=/|$)")

# Canonical 12 Worker production entrypoints required across the 4 daily phases
REQUIRED_WORKER_PRODUCTION_FLOWS: tuple[tuple[str, str], ...] = (
    ("pre_market", "worker/src/lib/cronOrchestrator.ts::runPreMarketWarmup"),
    ("pre_market", "worker/src/lib/pendingBuyOrchestrator.ts::setupMorningPendingBuys"),
    ("intraday", "worker/src/lib/paperEntryTasks.ts::runIntradayCheck"),
    ("intraday", "worker/src/lib/paperRescoreTasks.ts::runIntradayRescore"),
    ("intraday", "worker/src/lib/paperExitTasks.ts::runEODExit"),
    ("post_market", "worker/src/lib/paperIntradayPriceCache.ts::refreshOpenPositionPostClosePriceCache"),
    ("post_market", "worker/src/lib/paperSettlementTasks.ts::settlePaperT2"),
    ("post_market", "worker/src/lib/paperWorkerTasks.ts::runDailySnapshot"),
    ("post_market", "worker/src/lib/updateOrchestrator.ts::runMarketCloseRefresh"),
    ("post_market", "worker/src/lib/updateOrchestrator.ts::runDailyUpdate"),
    ("post_market", "worker/src/lib/marketScreener.ts::runBottomUpScreener"),
    ("strategy_learning", "worker/src/lib/strategyLearning.ts::runStrategyLearningClosure"),
)

REQUIRED_CONTROLLER_PRODUCTION_FLOWS: tuple[tuple[str, str], ...] = (
    ("pre_market", "ml-controller/graphs/daily_pipeline_v2.py::run_pipeline_v2_from_premarket"),
    ("intraday", "ml-controller/services/broker_execution_repository.py::D1BrokerExecutionRepository"),
    ("post_market", "ml-controller/services/verify_service.py::run_verify_pipeline"),
    ("post_market", "ml-controller/services/recommendation_service.py::re_rank_recommendations"),
    ("post_market", "ml-controller/graphs/daily_pipeline_v2.py::run_pipeline_v2"),
    ("strategy_learning", "ml-controller/services/research_trial_ledger.py::append"),
)

# SPEC §6.2 #3: Static cross-domain attribution map (unioned with runtime-observed domains per function).
# When a cross-domain function fails, EVERY domain it touches becomes NO_GO.
PRODUCTION_FLOW_DOMAINS: Mapping[str, tuple[str, ...]] = {
    "worker/src/lib/cronOrchestrator.ts::runPreMarketWarmup": ("ops",),
    "worker/src/lib/paperSettlementTasks.ts::settlePaperT2": ("paper",),
    "worker/src/lib/pendingBuyOrchestrator.ts::setupMorningPendingBuys": ("paper", "core", "market", "execution", "ops"),
    "worker/src/lib/paperEntryTasks.ts::runIntradayCheck": ("paper", "core", "market", "execution", "ops"),
    "worker/src/lib/paperRescoreTasks.ts::runIntradayRescore": ("paper", "core", "market"),
    "worker/src/lib/paperExitTasks.ts::runEODExit": ("paper", "core", "market", "execution", "ops"),
    "worker/src/lib/paperIntradayPriceCache.ts::refreshOpenPositionPostClosePriceCache": ("paper", "market"),
    "worker/src/lib/paperWorkerTasks.ts::runDailySnapshot": ("paper", "core", "market", "ops"),
    "worker/src/lib/updateOrchestrator.ts::runMarketCloseRefresh": ("core", "market", "ops"),
    "worker/src/lib/updateOrchestrator.ts::runDailyUpdate": ("core", "market", "ops"),
    "worker/src/lib/marketScreener.ts::runBottomUpScreener": ("core", "market", "ops", "learning"),
    "worker/src/lib/strategyLearning.ts::runStrategyLearningClosure": ("learning", "core", "ops"),
    "ml-controller/services/broker_execution_repository.py::D1BrokerExecutionRepository": ("execution",),
    "ml-controller/services/verify_service.py::run_verify_pipeline": ("learning", "core", "market"),
    "ml-controller/services/recommendation_service.py::re_rank_recommendations": ("core",),
    "ml-controller/graphs/daily_pipeline_v2.py::run_pipeline_v2_from_premarket": ("core", "market", "paper", "ops", "learning"),
    "ml-controller/graphs/daily_pipeline_v2.py::run_pipeline_v2": ("core", "market", "paper", "ops", "learning"),
    "ml-controller/services/research_trial_ledger.py::append": ("research",),
}


def canonicalize_sql(sql: str) -> str:
    """Strip `--` line comments outside quotes and collapse ASCII whitespace outside quotes."""
    out: list[str] = []
    i = 0
    n = len(sql)
    in_quote: str | None = None
    prev_ws = False
    while i < n:
        ch = sql[i]
        if in_quote is not None:
            out.append(ch)
            if ch == in_quote:
                if i + 1 < n and sql[i + 1] == in_quote:
                    out.append(sql[i + 1])
                    i += 2
                    continue
                in_quote = None
            i += 1
            continue
        if ch == "-" and i + 1 < n and sql[i + 1] == "-":
            j = sql.find("\n", i + 2)
            i = n if j == -1 else j
            continue
        if ch in ("'", '"'):
            in_quote = ch
            prev_ws = False
            out.append(ch)
            i += 1
            continue
        if ch in " \t\r\n\f\v":
            if out and not prev_ws:
                out.append(" ")
                prev_ws = True
            i += 1
            continue
        prev_ws = False
        out.append(ch)
        i += 1
    if out and out[-1] == " ":
        out.pop()
    return "".join(out)


def sql_sha8(sql: str) -> str:
    return hashlib.sha256(canonicalize_sql(sql).encode("utf-8")).hexdigest()[:8]


def normalize_dynamic_sql_pattern(sql: str) -> str:
    """Collapse repeated placeholder tuples (`(?, ?, ...)` -> `(?+)`) matching `pgD1Adapter.ts`."""
    canon = canonicalize_sql(sql)
    collapsed_lists = re.sub(r"\(\s*\?(?:\s*,\s*\?)+\s*\)", "(?+)", canon)
    return re.sub(r"\(\?\+\)(?:\s*,\s*\(\?\+\))+", "(?+)+", collapsed_lists)


def extract_written_tables(sql: str) -> tuple[str, ...]:
    tables: list[str] = []
    for m in _WRITE_TABLE_RE.finditer(sql):
        t = m.group(1)
        if t and t not in tables:
            tables.append(t)
    return tuple(tables)


def is_write_sql(sql: str) -> bool:
    text = canonicalize_sql(sql or "")
    return bool(_WRITE_VERB_RE.match(text) or _CTE_WRITE_RE.match(text))


# Written by the database clock, so the two runs legitimately differ by a few seconds.
_READ_CLOCK_COLUMNS = frozenset(
    {"created_at", "updated_at", "recorded_at", "received_at", "started_at", "completed_at", "claimed_at", "generated_at"}
)


def _digest_row(row: Mapping[str, Any]) -> str:
    if "cid" in row and "dflt_value" in row:  # PRAGMA table_info: SQLite and PG type names always differ
        return json.dumps(row.get("name"), ensure_ascii=False, separators=(",", ":"))
    return json.dumps(
        {
            # 0 and 0.0 are the same number to the TypeScript caller (SUM over nothing differs only in this)
            k: int(v) if isinstance(v, float) and v.is_integer() else v
            for k, v in row.items()
            if k not in _READ_CLOCK_COLUMNS
        },
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
        default=repr,
    )


def result_digests(rows: Sequence[Mapping[str, Any]]) -> tuple[str, str]:
    """(order-independent, order-sensitive) digests of one result set; the values are never stored."""
    lines = [_digest_row(r) for r in rows if r.get("name") != "legacy_rowid"]
    ordered = hashlib.sha256("\n".join(lines).encode("utf-8")).hexdigest()[:16]
    return hashlib.sha256("\n".join(sorted(lines)).encode("utf-8")).hexdigest()[:16], ordered


def rewrite_sqlite_clock_sql(sql: str, now_utc_str: str) -> str:
    """SPEC §6.2 #7: Replace SQLite dynamic clock expressions with deterministic trading-day UTC timestamp."""
    if not now_utc_str:
        return sql
    quoted_now = "'" + now_utc_str.replace("'", "''") + "'"
    prior: list[str] = []
    output: list[str] = []
    for match in _TOKENS_RE.finditer(sql):
        tok = match.group()
        repl = tok
        if tok.upper() == "CURRENT_TIMESTAMP":
            repl = quoted_now
        elif tok.lower() == "'now'" and len(prior) >= 2 and prior[-1] == "(" and prior[-2].lower() in {
            "datetime",
            "date",
            "time",
            "julianday",
            "unixepoch",
        }:
            repl = quoted_now
        elif tok.lower() == "'now'" and len(prior) >= 4 and prior[-1] == "," and prior[-3] == "(" and prior[-4].lower() == "strftime":
            repl = quoted_now
        output.append(repl)
        if not tok.isspace() and not tok.startswith(("--", "/*")):
            prior.append(tok)
            del prior[:-4]
    return "".join(output)


_SQLITE_CLOCK_DEFAULT_CACHE: dict[tuple[int, str], list[tuple[str, str]]] = {}
_INSERT_HEAD_RE = re.compile(
    r"""^\s*(INSERT(?:\s+OR\s+\w+)?\s+INTO|REPLACE\s+INTO)\s+(?:["`\[]?[A-Za-z_][A-Za-z0-9_]*["`\]]?\.)?["`\[]?([A-Za-z_][A-Za-z0-9_]*)["`\]]?\s*""",
    re.IGNORECASE,
)


def _eval_sqlite_clock_default_literal(dflt_kind: str, now_utc_str: str) -> str:
    """Format a pinned UTC timestamp to match the SQLite column DEFAULT expression."""
    base = dt.datetime.strptime(now_utc_str[:19], "%Y-%m-%d %H:%M:%S")
    if dflt_kind == "iso_ms":
        return base.strftime("%Y-%m-%dT%H:%M:%S.000Z")
    if dflt_kind.startswith("days:"):
        offset = int(dflt_kind.split(":", 1)[1])
        return (base + dt.timedelta(days=offset)).strftime("%Y-%m-%d %H:%M:%S")
    if dflt_kind.startswith("hours:"):
        offset = int(dflt_kind.split(":", 1)[1])
        return (base + dt.timedelta(hours=offset)).strftime("%Y-%m-%d %H:%M:%S")
    return base.strftime("%Y-%m-%d %H:%M:%S")


def _sqlite_table_clock_defaults(conn: Any, table_name: str) -> list[tuple[str, str]]:
    """Return `[(col_name, default_kind), ...]` for columns whose SQLite DEFAULT uses real wall-clock time."""
    key = (id(conn), table_name.lower())
    cached = _SQLITE_CLOCK_DEFAULT_CACHE.get(key)
    if cached is not None:
        return cached
    out: list[tuple[str, str]] = []
    try:
        rows = conn.execute(f'PRAGMA table_info("{table_name.replace(chr(34), chr(34)*2)}")').fetchall()
    except Exception:
        return out
    for row in rows:
        col_name = str(row[1])
        dflt = str(row[4] or "").strip()
        if not dflt:
            continue
        low = dflt.lower()
        if low == "current_timestamp":
            out.append((col_name, "utc_sec"))
        elif "strftime" in low and "'now'" in low:
            out.append((col_name, "iso_ms" if "%f" in low or "t%h" in low else "utc_sec"))
        elif "datetime" in low and "'now'" in low:
            m_days = re.search(r"'\s*([+-]?\d+)\s+days?\s*'", low)
            m_hours = re.search(r"'\s*([+-]?\d+)\s+hours?\s*'", low)
            if m_days:
                out.append((col_name, f"days:{int(m_days.group(1))}"))
            elif m_hours:
                out.append((col_name, f"hours:{int(m_hours.group(1))}"))
            else:
                out.append((col_name, "utc_sec"))
    _SQLITE_CLOCK_DEFAULT_CACHE[key] = out
    return out


def _find_matching_paren(sql: str, open_idx: int) -> int:
    """Find matching `)` for `sql[open_idx] == '('`, respecting single/double quotes and SQL comments."""
    depth = 0
    i = open_idx
    n = len(sql)
    in_q: str | None = None
    while i < n:
        ch = sql[i]
        if in_q is not None:
            if ch == in_q:
                if i + 1 < n and sql[i + 1] == in_q:
                    i += 2
                    continue
                in_q = None
            i += 1
            continue
        if ch == "-" and i + 1 < n and sql[i + 1] == "-":
            nl = sql.find("\n", i + 2)
            i = n if nl == -1 else nl + 1
            continue
        if ch in ("'", '"'):
            in_q = ch
            i += 1
            continue
        if ch == "(":
            depth += 1
        elif ch == ")":
            depth -= 1
            if depth == 0:
                return i
        i += 1
    return -1


def inject_sqlite_clock_defaults(conn: Any, sql: str, now_utc_str: str) -> str:
    """CR r4 #5/#16 + SA #5: Pin SQLite column DEFAULT wall-clock timestamps on INSERT statements.

    SQLite's `DEFAULT CURRENT_TIMESTAMP` and `DEFAULT (datetime('now'))` read the live OS clock
    whenever an INSERT omits the column. Injecting omitted clock-default columns with the exact
    pinned `now_utc_str` guarantees D1 (SQLite) and PG16 (`public._w5_replay_clock`) produce
    byte-identical timestamps (0.000s skew) even on long replays.
    """
    if not now_utc_str:
        return sql
    m = _INSERT_HEAD_RE.match(sql)
    if not m:
        return sql
    table_name = m.group(2)
    clock_cols = _sqlite_table_clock_defaults(conn, table_name)
    if not clock_cols:
        return sql
    pos = m.end()
    n = len(sql)
    while pos < n and sql[pos].isspace():
        pos += 1
    if pos >= n:
        return sql

    # Case 1: INSERT INTO tbl DEFAULT VALUES ...
    if re.match(r"DEFAULT\s+VALUES\b", sql[pos:], re.IGNORECASE):
        m_dv = re.match(r"DEFAULT\s+VALUES\b", sql[pos:], re.IGNORECASE)
        assert m_dv is not None
        cols_s = ", ".join(f'"{c}"' for c, _ in clock_cols)
        vals_s = ", ".join(f"'{_eval_sqlite_clock_default_literal(k, now_utc_str)}'" for _, k in clock_cols)
        return f"{sql[:pos]}({cols_s}) VALUES ({vals_s}){sql[pos + m_dv.end():]}"

    # Case 2: Explicit column list INSERT INTO tbl (col1, col2, ...) VALUES (...) / SELECT ...
    if sql[pos] != "(":
        return sql
    col_close = _find_matching_paren(sql, pos)
    if col_close == -1:
        return sql
    raw_cols = sql[pos + 1 : col_close]
    present_cols = {
        c.strip().strip('"`[]').lower()
        for c in raw_cols.split(",")
        if c.strip()
    }
    missing = [(c, k) for c, k in clock_cols if c.lower() not in present_cols]
    if not missing:
        return sql

    after_cols = col_close + 1
    while after_cols < n and sql[after_cols].isspace():
        after_cols += 1

    add_cols_sql = ", " + ", ".join(f'"{c}"' for c, _ in missing)
    add_vals_sql = ", " + ", ".join(f"'{_eval_sqlite_clock_default_literal(k, now_utc_str)}'" for _, k in missing)

    # Subcase 2a: VALUES (...), (...) [ON CONFLICT ... | RETURNING ...]
    m_vals = re.match(r"VALUES\b", sql[after_cols:], re.IGNORECASE)
    if m_vals:
        cur_idx = after_cols + m_vals.end()
        insert_points: list[int] = []
        while cur_idx < n:
            while cur_idx < n and sql[cur_idx].isspace():
                cur_idx += 1
            if cur_idx >= n or sql[cur_idx] != "(":
                break
            tup_close = _find_matching_paren(sql, cur_idx)
            if tup_close == -1:
                return sql
            insert_points.append(tup_close)
            cur_idx = tup_close + 1
            while cur_idx < n and sql[cur_idx].isspace():
                cur_idx += 1
            if cur_idx < n and sql[cur_idx] == ",":
                cur_idx += 1
                continue
            break
        if not insert_points:
            return sql
        out_parts: list[str] = [sql[:col_close], add_cols_sql]
        prev = col_close
        for pt in insert_points:
            out_parts.append(sql[prev:pt])
            out_parts.append(add_vals_sql)
            prev = pt
        out_parts.append(sql[prev:])
        return "".join(out_parts)

    # Subcase 2b: Simple SELECT ... (without UNION/EXCEPT/INTERSECT at depth 0)
    m_sel = re.match(r"SELECT\b", sql[after_cols:], re.IGNORECASE)
    if m_sel:
        depth = 0
        in_q: str | None = None
        i = after_cols + m_sel.end()
        sel_insert_pos = n
        while i < n:
            ch = sql[i]
            if in_q is not None:
                if ch == in_q:
                    if i + 1 < n and sql[i + 1] == in_q:
                        i += 2
                        continue
                    in_q = None
                i += 1
                continue
            if ch in ("'", '"'):
                in_q = ch
                i += 1
                continue
            if ch == "(":
                depth += 1
                i += 1
                continue
            if ch == ")":
                depth -= 1
                i += 1
                continue
            if depth == 0:
                rem = sql[i:]
                if re.match(r"\b(?:UNION|INTERSECT|EXCEPT)\b", rem, re.IGNORECASE):
                    return sql
                if re.match(r"\b(?:FROM|WHERE|GROUP|ORDER|LIMIT|ON\s+CONFLICT|RETURNING)\b", rem, re.IGNORECASE):
                    sel_insert_pos = i
                    break
            i += 1
        return f"{sql[:col_close]}{add_cols_sql}{sql[col_close:sel_insert_pos]}{add_vals_sql} {sql[sel_insert_pos:]}"

    return sql


def rewrite_pg_clock_sql(pg_sql: str, now_utc_str: str) -> str:
    """SPEC §6.2 #7: Pin PG dynamic clock calls (`NOW()`, `CURRENT_TIMESTAMP`, `statement_timestamp()`)
    to the exact same trading-day UTC timestamp used by SQLite (`rewrite_sqlite_clock_sql`).
    """
    if not now_utc_str:
        return pg_sql
    quoted_ts = f"TIMESTAMP '{now_utc_str.replace(chr(39), chr(39)*2)}'"
    quoted_tstz = f"TIMESTAMPTZ '{now_utc_str.replace(chr(39), chr(39)*2)}+00'"
    out = re.sub(
        r"\btimezone\s*\(\s*'UTC'\s*,\s*(?:now|statement_timestamp|clock_timestamp)\s*\(\s*\)\s*\)",
        quoted_ts,
        pg_sql,
        flags=re.IGNORECASE,
    )
    out = re.sub(
        r"\b(?:now|statement_timestamp|clock_timestamp)\s*\(\s*\)\s+AT\s+TIME\s+ZONE\s+'UTC'",
        quoted_ts,
        out,
        flags=re.IGNORECASE,
    )
    out = re.sub(
        r"\b(?:now|statement_timestamp|clock_timestamp)\s*\(\s*\)",
        quoted_tstz,
        out,
        flags=re.IGNORECASE,
    )
    out = re.sub(
        r"\bCURRENT_TIMESTAMP\b",
        quoted_tstz,
        out,
        flags=re.IGNORECASE,
    )
    return out


@dataclass(frozen=True)
class ExecutedSqlRecord:
    phase: str
    function: str
    domain: str
    direction: str
    sha8: str
    canonical_sql: str
    registry_source: str  # "sqlite_d1" | "ts_pg_d1_adapter" | "production" | "production_native_routing" | "handwritten" | "missing"
    tables_written: tuple[str, ...] = ()
    changes: int = 0
    rows_returned: int = 0
    rows_digest: str = ""
    rows_order_digest: str = ""
    pg_sql: str = ""
    sample_params: tuple[Any, ...] = ()
    elapsed_ms: float = 0.0


def find_worker_node_modules(repo_root: Path = REPO_ROOT, *, require_pg: bool = False) -> Path:
    """Locate `worker/node_modules` (current worktree first, then sibling main repo on FireCuda)."""
    candidates = [
        repo_root / "worker" / "node_modules",
        Path("/Volumes/FireCuda/CloudCode/stockvision-cloudflare-v12/worker/node_modules"),
    ]
    for cand in candidates:
        if (cand / "esbuild").is_dir() and (not require_pg or (cand / "pg").is_dir()):
            return cand
    if require_pg:
        raise RuntimeError("w5_pg_node_modules_missing:install worker dependencies including pg (npm ci --prefix worker)")
    raise RuntimeError("w5_esbuild_node_modules_missing:install worker dependencies first")


_BUNDLE_LOCK = threading.Lock()
_CACHED_BUNDLE_PATH: Path | None = None
_CACHED_BUNDLE_SIG: str | None = None


def ensure_node_flow_bundle(
    cache_dir: Path,
    *,
    repo_root: Path = REPO_ROOT,
) -> Path:
    """Compile `scripts/cloudsql/w5_node_flow_runner.ts` once via esbuild into a CJS bundle."""
    global _CACHED_BUNDLE_PATH, _CACHED_BUNDLE_SIG
    runner_ts = repo_root / "scripts" / "cloudsql" / "w5_node_flow_runner.ts"
    adapter_ts = repo_root / "worker" / "src" / "lib" / "pgD1Adapter.ts"
    sig = f"{repo_root.resolve()}:{runner_ts.stat().st_mtime_ns}:{adapter_ts.stat().st_mtime_ns}"
    with _BUNDLE_LOCK:
        if _CACHED_BUNDLE_PATH and _CACHED_BUNDLE_PATH.is_file() and _CACHED_BUNDLE_SIG == sig:
            return _CACHED_BUNDLE_PATH

        node_bin = shutil.which("node")
        if not node_bin:
            raise RuntimeError("w5_node_binary_missing")
        node_modules = find_worker_node_modules(repo_root, require_pg=False)
        cache_dir.mkdir(parents=True, exist_ok=True)
        os.chmod(cache_dir, 0o700)
        outfile = cache_dir / "w5_node_flow_runner.bundle.cjs"

        build_opts = {
            "entryPoints": [str(runner_ts)],
            "outfile": str(outfile),
            "bundle": True,
            "platform": "node",
            "format": "cjs",
            "nodePaths": [str(node_modules)],
            "external": ["pg"],
        }
        script = "require('esbuild').buildSync(" + json.dumps(build_opts) + ")"
        env = {
            "PATH": os.environ.get("PATH", ""),
            "HOME": os.environ.get("HOME", ""),
            "NODE_PATH": str(node_modules),
        }
        proc = subprocess.run(
            [node_bin, "-e", script],
            cwd=str(repo_root / "worker"),
            env=env,
            capture_output=True,
            text=True,
            timeout=60,
        )
        if proc.returncode != 0:
            raise RuntimeError(f"w5_esbuild_bundle_failed:{(proc.stderr or proc.stdout)[:400]}")
        _CACHED_BUNDLE_PATH = outfile
        _CACHED_BUNDLE_SIG = sig
        return outfile


class _LoopbackServer(ThreadingHTTPServer):
    allow_reuse_address = True
    request_queue_size = 256
    daemon_threads = True


class W5LocalSupportServer:
    """Authenticated `127.0.0.1:0` local support server for W5 Worker TS execution.

    SPEC §6.2 #5:
      - In PG mode: Worker TS uses REAL `worker/src/lib/pgD1Adapter.ts` directly against PG16.
        This server REFUSES `/bridge` `sql`/`batch` RPCs in PG mode and serves ONLY KV,
        artifacts, fail-closed frozen HTTP fixtures, and the PR #980 D1-REST proxy endpoint
        (`/client/v4/...`) for Node jobs (`runBottomUpScreener`).
      - In D1 mode: serves local SQLite D1 execution + KV + artifacts + frozen HTTP fixtures.
    """

    def __init__(
        self,
        *,
        engine: str,
        cassette: w5c.CassetteReplayer,
        sql_executor: Callable[[str, str, Sequence[Any]], tuple[list[dict[str, Any]], int, int | None, str]],
        batch_executor: Callable[[Sequence[tuple[str, str, Sequence[Any]]]], list[tuple[list[dict[str, Any]], int, int | None, str]]] | None = None,
        trade_date: str,
        bind_host: str = "127.0.0.1",
        allow_missing_http_fallback: bool = False,
        allowed_missing_http_targets: set[str] | None = None,
        on_clock_update: Callable[[str], None] | None = None,
    ) -> None:
        if bind_host != "127.0.0.1":
            raise ValueError("w5_bridge_bind_host_must_be_127_0_0_1")
        self.engine = engine
        self.cassette = cassette
        self._sql_executor = sql_executor
        self._batch_executor = batch_executor
        self.trade_date = trade_date
        self.allow_missing_http_fallback = allow_missing_http_fallback
        self._allowed_missing_http_targets = set(allowed_missing_http_targets or ())
        self._on_clock_update = on_clock_update

        self._token = secrets.token_urlsafe(32)
        self._lock = threading.Lock()
        self._artifacts: dict[str, str] = {}
        self._now_ms: int = int(
            dt.datetime.fromisoformat(f"{trade_date}T08:30:00+08:00").timestamp() * 1000
        )
        self._current_phase: str = "unscoped"
        self._current_function: str = "unscoped"
        self.executed_sql: list[ExecutedSqlRecord] = []
        self.written_tables: set[tuple[str, str]] = set()
        self.missing_registry_sql: list[dict[str, str]] = []
        self.sql_errors: list[dict[str, str]] = []
        self.unrecorded_http: dict[tuple[str, str, str], int] = {}
        self.stubbed_calls: dict[tuple[str, str], int] = {}
        self.kv_writes: dict[str, int] = {}

        self._server: _LoopbackServer | None = None
        self._thread: threading.Thread | None = None
        self._port: int | None = None

    @property
    def port(self) -> int:
        if self._port is None:
            raise RuntimeError("w5_bridge_not_started")
        return self._port

    @property
    def url(self) -> str:
        return f"http://127.0.0.1:{self.port}"

    @property
    def token(self) -> str:
        return self._token

    @property
    def now_utc_str(self) -> str:
        return dt.datetime.fromtimestamp(self._now_ms / 1000.0, tz=dt.timezone.utc).strftime(
            "%Y-%m-%d %H:%M:%S"
        )

    def start(self) -> None:
        if self._server is not None:
            return
        bridge = self

        class _Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
                return

            def do_POST(self) -> None:  # noqa: N802
                bridge._handle_post(self)

            def do_GET(self) -> None:  # noqa: N802
                bridge._send_json(self, 405, {"ok": False, "error_code": "method_not_allowed"})

        server = _LoopbackServer(("127.0.0.1", 0), _Handler)
        self._server = server
        self._port = int(server.server_address[1])
        self._thread = threading.Thread(
            target=server.serve_forever,
            kwargs={"poll_interval": 0.02},
            name=f"w5-support-{self.engine}-{self._port}",
            daemon=True,
        )
        self._thread.start()

    def stop(self) -> None:
        srv = self._server
        thr = self._thread
        self._server = None
        self._thread = None
        if srv is not None:
            try:
                srv.shutdown()
            except Exception:
                pass
            try:
                srv.server_close()
            except Exception:
                pass
        if thr is not None:
            thr.join(timeout=5.0)

    def _send_json(self, handler: BaseHTTPRequestHandler, status: int, body: Mapping[str, Any]) -> None:
        raw = json.dumps(body, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        handler.send_response(status)
        handler.send_header("Content-Type", "application/json")
        handler.send_header("Content-Length", str(len(raw)))
        handler.end_headers()
        handler.wfile.write(raw)

    def _check_auth(self, handler: BaseHTTPRequestHandler) -> bool:
        auth = str(handler.headers.get("Authorization") or "")
        expected = f"Bearer {self._token}"
        return hmac.compare_digest(auth.encode("utf-8"), expected.encode("utf-8"))

    def _record_sql(
        self,
        *,
        domain: str,
        sql: str,
        source: str,
        changes: int,
        rows: Sequence[Mapping[str, Any]],
    ) -> None:
        canon = canonicalize_sql(sql)
        direction = "write" if is_write_sql(canon) else "read"
        tables = extract_written_tables(canon) if direction == "write" else ()
        digest, order_digest = result_digests(rows) if direction == "read" else ("", "")
        rec = ExecutedSqlRecord(
            phase=self._current_phase,
            function=self._current_function,
            domain=domain,
            direction=direction,
            sha8=sql_sha8(canon),
            canonical_sql=canon,
            registry_source=source,
            tables_written=tables,
            changes=changes,
            rows_returned=len(rows),
            rows_digest=digest,
            rows_order_digest=order_digest,
        )
        self.executed_sql.append(rec)
        for t in tables:
            self.written_tables.add((domain, t))

    def _exec_one_sql(self, domain: str, sql: str, args: Sequence[Any]) -> dict[str, Any]:
        norm_domain = str(domain or "core").strip().lower()
        rows, changes, last_row_id, source = self._sql_executor(norm_domain, sql, args)
        self._record_sql(
            domain=norm_domain,
            sql=sql,
            source=source,
            changes=changes,
            rows=rows,
        )
        meta: dict[str, Any] = {
            "changes": changes,
            "rows_written": changes if is_write_sql(sql) else 0,
            "rows_read": 0 if is_write_sql(sql) else len(rows),
            "changed_db": bool(changes > 0),
            "duration": 0,
        }
        if last_row_id is not None:
            meta["last_row_id"] = last_row_id
        return {"success": True, "results": rows, "meta": meta}

    def _exec_batch_sql(self, stmts: Sequence[Mapping[str, Any]]) -> list[dict[str, Any]]:
        parsed: list[tuple[str, str, Sequence[Any]]] = [
            (str(s.get("domain") or "core").strip().lower(), str(s.get("sql") or ""), list(s.get("args") or []))
            for s in stmts
        ]
        if self._batch_executor is not None:
            raw_results = self._batch_executor(parsed)
            out: list[dict[str, Any]] = []
            for (dom, sql, _args), (rows, changes, last_row_id, source) in zip(parsed, raw_results):
                self._record_sql(
                    domain=dom,
                    sql=sql,
                    source=source,
                    changes=changes,
                    rows=rows,
                )
                meta: dict[str, Any] = {
                    "changes": changes,
                    "rows_written": changes if is_write_sql(sql) else 0,
                    "rows_read": 0 if is_write_sql(sql) else len(rows),
                    "changed_db": bool(changes > 0),
                    "duration": 0,
                }
                if last_row_id is not None:
                    meta["last_row_id"] = last_row_id
                out.append({"success": True, "results": rows, "meta": meta})
            return out
        return [self._exec_one_sql(dom, sql, args) for dom, sql, args in parsed]

    def _record_sql_error(self, payload: Mapping[str, Any], exc: Exception) -> None:
        """Production code often swallows these; the run must still remember that a statement failed."""
        stmts = payload.get("statements") or [payload]
        shas = sorted({sql_sha8(str(s.get("sql") or "")) for s in stmts if isinstance(s, Mapping)})
        self.sql_errors.append(
            {
                "phase": self._current_phase,
                "function": self._current_function,
                "domain": str(payload.get("domain") or (stmts[0].get("domain") if isinstance(stmts[0], Mapping) else "") or "core"),
                "sha8": ",".join(shas[:20]),
                "error_code": str(getattr(exc, "code", "") or type(exc).__name__)[:60],
            }
        )

    def _handle_bridge_op(self, op: str, payload: Mapping[str, Any]) -> Any:
        if op == "set_trace_context":
            self._current_phase = str(payload.get("phase") or "unscoped")
            self._current_function = str(payload.get("function_name") or "unscoped")
            if payload.get("clock_ms") is not None:
                self._now_ms = int(payload["clock_ms"])
                if self._on_clock_update is not None:
                    self._on_clock_update(self.now_utc_str)
            return {"ok": True}
        if op == "frame_input":
            if payload.get("now_ms") is not None:
                self._now_ms = int(payload["now_ms"])
                if self._on_clock_update is not None:
                    self._on_clock_update(self.now_utc_str)
            return None
        if op in ("frame_begin", "frame_commit", "frame_rollback"):
            return None
        if op in ("sql", "batch"):
            if self.engine == "pg":
                raise RuntimeError("w5_custom_pg_bridge_removed:use_ts_pgD1Adapter")
            if op == "sql":
                return self._exec_one_sql(
                    str(payload.get("domain") or "core"),
                    str(payload.get("sql") or ""),
                    list(payload.get("args") or []),
                )
            return self._exec_batch_sql(list(payload.get("statements") or []))
        if op == "kv_get":
            key = str(payload.get("key") or "")
            return self.cassette.kv_get(key)
        if op == "kv_put":
            key = str(payload.get("key") or "")
            val = str(payload.get("value") or "")
            self.cassette.kv_put(key, val)
            if not key.startswith(w5c._TELEMETRY_KV_PREFIXES):
                self.kv_writes[self._current_function] = self.kv_writes.get(self._current_function, 0) + 1
            return None
        if op == "kv_delete":
            key = str(payload.get("key") or "")
            self.cassette.kv_delete(key)
            return None
        if op == "kv_list":
            prefix = str(payload.get("prefix") or "")
            keys = [
                {"name": k}
                for k in sorted(self.cassette.kv_store.snapshot().keys())
                if not prefix or k.startswith(prefix)
            ]
            return {"keys": keys, "list_complete": True}
        if op == "artifact_put":
            key = str(payload.get("key") or "")
            val = str(payload.get("value") or "")
            self._artifacts[key] = val
            return {"key": key}
        if op == "artifact_get":
            key = str(payload.get("key") or "")
            return self._artifacts.get(key)
        if op == "frozen_fetch":
            method = str(payload.get("method") or "GET").upper()
            url = str(payload.get("url") or "")
            self.cassette.note_external_call(self._current_function, method, url, payload.get("body"))
            try:
                resp = self.cassette.request_http(method, url)
                return {
                    "status": resp.status_code,
                    "headers": dict(resp.headers),
                    "body": resp.body if isinstance(resp.body, str) else json.dumps(resp.body),
                }
            except w5c.OutboundNetworkBlockedError:
                parts = urllib.parse.urlsplit(url)
                target = f"{parts.hostname or ''}{_URL_ID_RE.sub('/<id>', parts.path)}"
                miss = (self._current_function, method, target)
                self.unrecorded_http[miss] = self.unrecorded_http.get(miss, 0) + 1
                gap_key = f"unrecorded_http:{method} {target}"
                if self.allow_missing_http_fallback or gap_key in self._allowed_missing_http_targets:
                    return {"status": 503, "headers": {"Content-Type": "application/json"}, "body": '{"error":"unrecorded_fixture"}'}
                raise
        if op in ("l4_allocate", "frozen_ai"):
            self.cassette.note_external_call(self._current_function, "BRIDGE", op, dict(payload))
        if op == "l4_allocate":
            recorded = self.cassette.cassette.modal_inference.get(f"l4_allocate::{self.trade_date}")
            if isinstance(recorded, Mapping):
                return dict(recorded)
            stub = (self._current_function, op)
            self.stubbed_calls[stub] = self.stubbed_calls.get(stub, 0) + 1
            return {"allocations": [], "status": "w5_sealed_empty"}
        if op == "frozen_ai":
            recorded = self.cassette.cassette.modal_inference.get(f"frozen_ai::{self.trade_date}")
            if isinstance(recorded, Mapping):
                return dict(recorded)
            stub = (self._current_function, op)
            self.stubbed_calls[stub] = self.stubbed_calls.get(stub, 0) + 1
            return {"response": '{"ok":true,"source":"w5_frozen_ai"}'}
        raise ValueError(f"w5_unknown_bridge_op:{op}")

    def _handle_post(self, handler: BaseHTTPRequestHandler) -> None:
        if not self._check_auth(handler):
            self._send_json(handler, 401, {"ok": False, "success": False, "error_code": "unauthorized"})
            return

        length = int(handler.headers.get("Content-Length") or 0)
        raw = handler.rfile.read(length) if length > 0 else b"{}"
        try:
            body = json.loads(raw.decode("utf-8"))
        except json.JSONDecodeError:
            self._send_json(handler, 400, {"ok": False, "success": False, "error_code": "invalid_json"})
            return

        path = handler.path.split("?", 1)[0]
        with self._lock:
            # Route 1: /bridge RPC (KV / artifacts / frozen_fetch; D1-only SQLite sql/batch)
            if path == "/bridge":
                op = str(body.get("op") or "")
                payload = body.get("payload") or {}
                try:
                    result = self._handle_bridge_op(op, payload)
                    self._send_json(handler, 200, {"ok": True, "result": result})
                except w5c.OutboundNetworkBlockedError as exc:
                    self._send_json(
                        handler,
                        403,
                        {"ok": False, "error_code": exc.code, "error": str(exc)},
                    )
                except prod_pg_adapter.PgSqlMissingError:
                    dom = str(payload.get("domain") or "core")
                    sql = str(payload.get("sql") or "")
                    self.missing_registry_sql.append(
                        {
                            "phase": self._current_phase,
                            "function": self._current_function,
                            "domain": dom,
                            "sha8": sql_sha8(sql),
                            "direction": "write" if is_write_sql(sql) else "read",
                        }
                    )
                    self._send_json(
                        handler,
                        500,
                        {"ok": False, "error_code": "pg_sql_missing", "error": f"pg_sql_missing:{dom}:{sql_sha8(sql)}"},
                    )
                except Exception as exc:
                    if op in ("sql", "batch"):
                        self._record_sql_error(payload, exc)
                    self._send_json(
                        handler,
                        500,
                        {"ok": False, "error_code": type(exc).__name__, "error": f"{type(exc).__name__}:{str(exc)[:180]}"},
                    )
                return

            # Route 2: Cloudflare D1 REST protocol (D1 SQLite mode ONLY; PG mode MUST use real PR #980 LocalPgD1ProxyServer)
            m = _D1_REST_PATH_RE.match(path)
            if m:
                if self.engine == "pg":
                    self._send_json(
                        handler,
                        500,
                        {
                            "success": False,
                            "result": [],
                            "errors": [{"code": 7500, "message": "w5_custom_pg_proxy_removed:use_node_pg_proxy"}],
                        },
                    )
                    return
                domain = m.group(2)
                endpoint = m.group(3)
                try:
                    if isinstance(body.get("batch"), list):
                        stmts = [
                            {"domain": domain, "sql": item.get("sql", ""), "args": item.get("params") or []}
                            for item in body["batch"]
                        ]
                        res_list = self._exec_batch_sql(stmts)
                    else:
                        one = self._exec_one_sql(
                            domain,
                            str(body.get("sql") or ""),
                            list(body.get("params") or []),
                        )
                        res_list = [one]
                    if endpoint == "raw":
                        for item in res_list:
                            rows = item.get("results") or []
                            cols = list(rows[0].keys()) if rows and isinstance(rows[0], dict) else []
                            item["results"] = {
                                "columns": cols,
                                "rows": [[r.get(c) for c in cols] for r in rows],
                            }
                    self._send_json(handler, 200, {"success": True, "result": res_list, "errors": []})
                except prod_pg_adapter.PgSqlMissingError:
                    sql = str(body.get("sql") or "")
                    self.missing_registry_sql.append(
                        {
                            "phase": self._current_phase,
                            "function": self._current_function,
                            "domain": domain,
                            "sha8": sql_sha8(sql),
                            "direction": "write" if is_write_sql(sql) else "read",
                        }
                    )
                    self._send_json(
                        handler,
                        500,
                        {
                            "success": False,
                            "result": [],
                            "errors": [{"code": 7500, "message": f"pg_sql_missing:{domain}:{sql_sha8(sql)}"}],
                        },
                    )
                except Exception as exc:
                    self._record_sql_error({"domain": domain, "sql": body.get("sql"), "statements": body.get("batch")}, exc)
                    self._send_json(
                        handler,
                        500,
                        {
                            "success": False,
                            "result": [],
                            "errors": [{"code": 7500, "message": f"{type(exc).__name__}:{str(exc)[:180]}"}],
                        },
                    )
                return

        self._send_json(handler, 404, {"ok": False, "error_code": "not_found"})


def _extract_local_pg_port(pg_dsn: str) -> int:
    parsed = urllib.parse.urlsplit(pg_dsn)
    host = (parsed.hostname or "").strip().lower()
    if host not in ("127.0.0.1", "localhost", "::1"):
        raise ValueError("w5_pg_dsn_must_be_loopback")
    return int(parsed.port or 5432)


def run_node_production_flows(
    *,
    bridge: W5LocalSupportServer,
    bundle_path: Path,
    trade_date: str,
    account_id: int = 1,
    phases: Sequence[str] | None = None,
    variables: Mapping[str, str] | None = None,
    timeout_seconds: float = 600.0,
    engine: str = "d1",
    pg_dsn: str | None = None,
    pg_registry_path: Path | None = None,
    node_proxy_session: prod_node_pg_proxy.NodePgProxySession | None = None,
) -> dict[str, Any]:
    """Execute bundled `w5_node_flow_runner.ts` in a network-guarded Node child process.

    In PG mode:
      - Worker TS executes SQL directly through `worker/src/lib/pgD1Adapter.ts` against local
        `sv_test_*` PG16 (DSN passed solely via stdin pipe, never env var or disk).
      - Node Cloud Run jobs (`runBottomUpScreener`) execute SQL strictly through the REAL PR #980
        `ml-controller/services/node_pg_proxy.py` (`LocalPgD1ProxyServer`), receiving
        `NODE_D1_PROXY_URL`, `NODE_D1_PROXY_TOKEN`, and `NODE_DB_ROUTING_JSON` via
        `node_proxy_session.prepare_child_env(...)`.
    """
    node_bin = shutil.which("node")
    if not node_bin:
        raise RuntimeError("w5_node_binary_missing")
    guard_cjs = SCRIPT_DIR / "w5_node_network_guard.cjs"
    if not guard_cjs.is_file():
        raise FileNotFoundError(f"missing_node_network_guard:{guard_cjs.name}")

    # Minimal allowlisted environment (no parent tokens/DSNs ever leak into Node child)
    child_env = {k: os.environ[k] for k in ("PATH", "HOME", "LANG", "TMPDIR", "W5_NODE_VERBOSE") if k in os.environ}
    child_env["W5_BRIDGE_URL"] = bridge.url
    child_env["W5_BRIDGE_TOKEN"] = bridge.token
    child_env["W5_ALLOWED_LOOPBACK_PORT"] = str(bridge.port)

    payload: dict[str, Any] = {
        "action": "run_day",
        "engine": engine,
        "trade_date": trade_date,
        "account_id": int(account_id),
        "phases": list(phases) if phases else ["pre_market", "intraday", "post_market", "strategy_learning"],
        "variables": dict(variables or {}),
    }

    if engine == "pg":
        if not pg_dsn:
            raise ValueError("w5_pg_mode_requires_local_pg_dsn")
        if not pg_registry_path or not Path(pg_registry_path).is_file():
            raise ValueError("w5_pg_mode_requires_pg_registry_path")
        if node_proxy_session is None or not node_proxy_session.proxy_active or node_proxy_session._server is None:
            raise ValueError("w5_pg_mode_requires_node_pg_proxy_session")
        pg_port = _extract_local_pg_port(pg_dsn)
        node_modules = find_worker_node_modules(REPO_ROOT, require_pg=True)
        child_env = node_proxy_session.prepare_child_env(child_env)
        child_env["NODE_PATH"] = str(node_modules)
        child_env["W5_ALLOWED_PG_PORT"] = str(pg_port)
        child_env["W5_ALLOWED_NODE_PROXY_PORT"] = str(node_proxy_session._server.port)
        child_env["CF_ACCOUNT_ID"] = "w5-local-account"
        for dom in ("core", "market", "learning", "ops", "execution", "paper", "research"):
            child_env[f"CF_D1_{dom.upper()}_DB_ID"] = f"w5-{dom}"
        payload["pg_dsn"] = pg_dsn
        payload["pg_registry_path"] = str(Path(pg_registry_path).resolve())

    proc = subprocess.run(
        [node_bin, "--require", str(guard_cjs), str(bundle_path)],
        input=json.dumps(payload),
        capture_output=True,
        text=True,
        env=child_env,
        timeout=timeout_seconds,
    )
    stdout_lines = [ln for ln in (proc.stdout or "").splitlines() if ln.strip()]
    if not stdout_lines:
        raise RuntimeError(
            f"w5_node_runner_no_output:rc={proc.returncode}:stderr={(proc.stderr or '')[:300]}"
        )
    receipt = json.loads(stdout_lines[-1])
    if not receipt.get("ok"):
        code = str(receipt.get("error_code") or "")
        err_msg = str(receipt.get("error") or "node_runner_failed")
        if "w5_outbound_network_blocked" in err_msg or code == "w5_outbound_network_blocked":
            raise w5c.OutboundNetworkBlockedError(err_msg)
        if "pg_sql_missing" in err_msg or code == "pg_sql_missing":
            raise prod_pg_adapter.PgSqlMissingError("worker", code or "unknown")
        raise RuntimeError(f"w5_node_runner_failed:{code}:{err_msg}")
    return receipt


def run_node_network_guard_probe(
    *,
    bundle_path: Path,
    probe_target: str = "fetch",
    allowed_port: int = 1,
    timeout_seconds: float = 15.0,
) -> dict[str, Any]:
    """Mutation RED probe verifying `w5_node_network_guard.cjs` blocks outbound TCP/UDP/fetch in Node."""
    node_bin = shutil.which("node")
    if not node_bin:
        raise RuntimeError("w5_node_binary_missing")
    guard_cjs = SCRIPT_DIR / "w5_node_network_guard.cjs"
    child_env = {
        "PATH": os.environ.get("PATH", ""),
        "HOME": os.environ.get("HOME", ""),
        "W5_ALLOWED_LOOPBACK_PORT": str(allowed_port),
    }
    proc = subprocess.run(
        [node_bin, "--require", str(guard_cjs), str(bundle_path)],
        input=json.dumps({"action": "probe_network", "trade_date": "2026-12-28", "account_id": 1, "probe_target": probe_target}),
        capture_output=True,
        text=True,
        env=child_env,
        timeout=timeout_seconds,
    )
    stdout_lines = [ln for ln in (proc.stdout or "").splitlines() if ln.strip()]
    parsed = json.loads(stdout_lines[-1]) if stdout_lines else {"ok": False, "blocked": False, "error": proc.stderr[:200]}
    parsed["returncode"] = proc.returncode
    return parsed
