#!/usr/bin/env python3
"""Card #991 (W5, F1 + SA #3/#4): Local Loopback Bridge (D1 SQLite / PG16 + KV + Frozen Fetch)
for executing real Worker TypeScript flows (`w5_node_flow_runner.ts`) under PR #980's loopback
security model.

Security & Isolation Invariants (aligned with PR #980 `node_pg_proxy.py`):
  - Strictly `127.0.0.1:0` loopback only; refuses any non-loopback bind host.
  - One-time cryptographic bearer token (`secrets.token_urlsafe(32)`) checked via
    `hmac.compare_digest` (NEVER logged or written to disk).
  - Strips all `PG_*` credentials from Node child environment.
  - Serves BOTH:
      1. `POST /bridge`: RPC bridge for `sealedPaperBindings` (`sql`, `batch`, `kv_*`,
         `artifact_*`, `frozen_fetch`, `frozen_ai`, `l4_allocate`, `frame_*`, `set_trace_context`).
      2. `POST /client/v4/accounts/<acct>/d1/database/w5-<domain>/(query|raw)`: Cloudflare D1
         REST protocol for `RestD1Database` (`screenerJobMain.ts` / `runBottomUpScreener`!).
  - Tracks EVERY executed SQL statement with `(phase, function, domain, direction, sha8,
    registry_source, tables_written)` for SA #4 exact coverage reporting.
  - In D1 mode, executes against isolated local SQLite domain snapshots (with deterministic
    clock rewriting matching `native_paper_sandbox.py`).
  - In PG mode, routes every SQL statement through `pg_d1_adapter` (`W5LayeredRegistry` +
    `PgConnectionPool`) against local `sv_test_*` PG16!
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
import sqlite3
import subprocess
import sys
import threading
import time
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
_TOKENS_RE = re.compile(
    r"--[^\n]*|/\*[\s\S]*?\*/|'[^']*(?:''[^']*)*'|\"[^\"]*(?:\"\"[^\"]*)*\"|`[^`]*(?:``[^`]*)*`|\[[^\]]*\]|[A-Za-z_][A-Za-z_0-9]*|\s+|."
)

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
    ("intraday", "ml-controller/services/broker_execution_repository.py::D1BrokerExecutionRepository"),
    ("post_market", "ml-controller/services/verify_service.py::run_verify_pipeline"),
    ("strategy_learning", "ml-controller/services/research_trial_ledger.py::upsert_research_trial"),
)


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
            # Skip `-- ...` line comment up to newline so collapsing whitespace never comments out SQL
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


def extract_written_tables(sql: str) -> tuple[str, ...]:
    tables: list[str] = []
    for m in _WRITE_TABLE_RE.finditer(sql):
        t = m.group(1)
        if t and t not in tables:
            tables.append(t)
    return tuple(tables)


def is_write_sql(sql: str) -> bool:
    return bool(_WRITE_VERB_RE.match(sql or ""))


def rewrite_sqlite_clock_sql(sql: str, now_utc_str: str) -> str:
    """Replace SQLite dynamic clock expressions with deterministic frame timestamp literal."""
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


@dataclass(frozen=True)
class ExecutedSqlRecord:
    phase: str
    function: str
    domain: str
    direction: str
    sha8: str
    canonical_sql: str
    registry_source: str  # "sqlite_d1" | "production" | "handwritten" | "missing"
    tables_written: tuple[str, ...] = ()
    changes: int = 0
    rows_returned: int = 0


def find_worker_node_modules(repo_root: Path = REPO_ROOT) -> Path:
    """Locate `worker/node_modules` (current worktree first, then sibling main repo on FireCuda)."""
    candidates = [
        repo_root / "worker" / "node_modules",
        Path("/Volumes/FireCuda/CloudCode/stockvision-cloudflare-v12/worker/node_modules"),
    ]
    for cand in candidates:
        if (cand / "esbuild").is_dir():
            return cand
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
    sig = f"{repo_root.resolve()}:{runner_ts.stat().st_mtime_ns}"
    with _BUNDLE_LOCK:
        if _CACHED_BUNDLE_PATH and _CACHED_BUNDLE_PATH.is_file() and _CACHED_BUNDLE_SIG == sig:
            return _CACHED_BUNDLE_PATH

        node_bin = shutil.which("node")
        if not node_bin:
            raise RuntimeError("w5_node_binary_missing")
        node_modules = find_worker_node_modules(repo_root)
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


class W5LoopbackBridgeServer:
    """Authenticated `127.0.0.1:0` bridge routing Worker TS SQL/KV/fetch to SQLite (D1) or PG16."""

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
    ) -> None:
        if bind_host != "127.0.0.1":
            raise ValueError("w5_bridge_bind_host_must_be_127_0_0_1")
        self.engine = engine
        self.cassette = cassette
        self._sql_executor = sql_executor
        self._batch_executor = batch_executor
        self.trade_date = trade_date
        self.allow_missing_http_fallback = allow_missing_http_fallback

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
            name=f"w5-bridge-{self.engine}-{self._port}",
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
        rows_returned: int,
    ) -> None:
        canon = canonicalize_sql(sql)
        direction = "write" if is_write_sql(canon) else "read"
        tables = extract_written_tables(canon) if direction == "write" else ()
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
            rows_returned=rows_returned,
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
            rows_returned=len(rows),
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
                    rows_returned=len(rows),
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

    def _handle_bridge_op(self, op: str, payload: Mapping[str, Any]) -> Any:
        if op == "set_trace_context":
            self._current_phase = str(payload.get("phase") or "unscoped")
            self._current_function = str(payload.get("function_name") or "unscoped")
            return {"ok": True}
        if op == "frame_input":
            if payload.get("now_ms") is not None:
                self._now_ms = int(payload["now_ms"])
            return None
        if op in ("frame_begin", "frame_commit", "frame_rollback"):
            return None
        if op == "sql":
            return self._exec_one_sql(
                str(payload.get("domain") or "core"),
                str(payload.get("sql") or ""),
                list(payload.get("args") or []),
            )
        if op == "batch":
            return self._exec_batch_sql(list(payload.get("statements") or []))
        if op == "kv_get":
            key = str(payload.get("key") or "")
            return self.cassette.kv_get(key)
        if op == "kv_put":
            key = str(payload.get("key") or "")
            val = str(payload.get("value") or "")
            self.cassette.kv_put(key, val)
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
            try:
                resp = self.cassette.request_http(method, url)
                return {
                    "status": resp.status_code,
                    "headers": dict(resp.headers),
                    "body": resp.body if isinstance(resp.body, str) else json.dumps(resp.body),
                }
            except w5c.OutboundNetworkBlockedError:
                if self.allow_missing_http_fallback:
                    return {"status": 503, "headers": {"Content-Type": "application/json"}, "body": '{"error":"unrecorded_fixture"}'}
                raise
        if op == "frozen_ai":
            return {"response": '{"ok":true,"source":"w5_frozen_ai"}'}
        if op == "l4_allocate":
            return {"allocations": [], "status": "w5_sealed_empty"}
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
            # Route 1: /bridge RPC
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
                except prod_pg_adapter.PgSqlMissingError as exc:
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
                    self._send_json(
                        handler,
                        500,
                        {"ok": False, "error_code": type(exc).__name__, "error": f"{type(exc).__name__}:{str(exc)[:180]}"},
                    )
                return

            # Route 2: Cloudflare D1 REST protocol (PR #980 compatible)
            m = _D1_REST_PATH_RE.match(path)
            if m:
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


def run_node_production_flows(
    *,
    bridge: W5LoopbackBridgeServer,
    bundle_path: Path,
    trade_date: str,
    account_id: int = 1,
    phases: Sequence[str] | None = None,
    variables: Mapping[str, str] | None = None,
    timeout_seconds: float = 120.0,
) -> dict[str, Any]:
    """Execute bundled `w5_node_flow_runner.ts` in a network-guarded Node child process."""
    node_bin = shutil.which("node")
    if not node_bin:
        raise RuntimeError("w5_node_binary_missing")
    guard_cjs = SCRIPT_DIR / "w5_node_network_guard.cjs"
    if not guard_cjs.is_file():
        raise FileNotFoundError(f"missing_node_network_guard:{guard_cjs.name}")

    # Strip ALL PG_* credentials from Node child environment (matches PR #980 invariant #3)
    child_env = {
        k: v
        for k, v in os.environ.items()
        if not k.upper().startswith("PG")
        and k not in {"CLOUDSQL_TEST_PG_DSN", "DATABASE_URL", "CLOUDFLARE_API_TOKEN", "CF_API_TOKEN"}
    }
    child_env["W5_BRIDGE_URL"] = bridge.url
    child_env["W5_BRIDGE_TOKEN"] = bridge.token
    child_env["W5_ALLOWED_LOOPBACK_PORT"] = str(bridge.port)

    payload = {
        "action": "run_day",
        "trade_date": trade_date,
        "account_id": int(account_id),
        "phases": list(phases) if phases else ["pre_market", "intraday", "post_market", "strategy_learning"],
        "variables": dict(variables or {}),
    }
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
