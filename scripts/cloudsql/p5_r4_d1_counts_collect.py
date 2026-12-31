#!/usr/bin/env python3
"""Card #958 (CR r7 C1): Standalone Read-Only D1 R4 Per-Trading-Day Table Counts Collector.

Purpose:
  Run by M1-c on 2027-01-09 morning BEFORE cutover to produce the per-trading-day R4 D1 receipt
  verified by `pg_native_routing_switch.py:check_r4_d1_receipt` without modifying PR #1000 (`r4_gate_collect.py`).

Guarantees:
  - Strictly read-only (SELECT + EXPLAIN QUERY PLAN only; refuses any non-SELECT SQL).
  - Single source of truth: loads required tables from `docs/live/r4_required_tables.json`.
  - EXPLAIN QUERY PLAN gate BEFORE every table count query: refuses full-table SCAN on every required table
    (every query uses indexed equality/range predicates matching `worker/domain-schemas/{paper,ops,execution}.sql`).
  - Emits one JSON object per Taiwan trading day (`data_source: "d1"`, `collection_status: "ok"`),
    verifies `paper.paper_daily_snapshots > 0` for every trading day, and outputs exact SHA-256.
"""
from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import json
import os
import sqlite3
import sys
import urllib.request
from pathlib import Path
from typing import Any, Callable, Mapping, Sequence

SCRIPT_DIR = Path(__file__).resolve().parent
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

import p5_common as common  # noqa: E402
import pg_native_routing_switch as switch_mod  # noqa: E402

SCHEMA_VERSION = "stockvision-p5-r4-d1-counts-v1"
LIVE_ACCOUNT_SCOPE_PREFIX = "live:sinopac:"
LIVE_ACCOUNT_SCOPE_UPPER = "live:sinopac;"
LIVE_ACCOUNT_SCOPE_MAX = 64


class ExplainPlanScanError(RuntimeError):
    """Raised fail-closed when EXPLAIN QUERY PLAN shows a full-table SCAN on a required R4 table."""


def _next_iso_day(day: str) -> str:
    return (dt.date.fromisoformat(day) + dt.timedelta(days=1)).isoformat()


def _assert_read_only_sql(sql: str) -> None:
    head = " ".join(str(sql or "").strip().split()).upper()
    if not (head.startswith("SELECT ") or head.startswith("EXPLAIN QUERY PLAN SELECT ")):
        raise ValueError(f"REFUSED: non-read-only SQL blocked in R4 collector: {head[:48]!r}")


def _assert_explain_plan_uses_index(table: str, plan_lines: Sequence[str]) -> None:
    joined = " | ".join(str(x) for x in plan_lines)
    upper = joined.upper()
    tbl_u = table.upper()
    if f"SCAN {tbl_u}" in upper or f"SCAN TABLE {tbl_u}" in upper:
        raise ExplainPlanScanError(f"REFUSED: full-table SCAN detected on {table}: {joined}")
    if "SEARCH " not in upper:
        raise ExplainPlanScanError(f"REFUSED: EXPLAIN QUERY PLAN lacks index SEARCH on {table}: {joined}")


class LocalSqliteD1Reader:
    """Read-only local SQLite reader matching `--sqlite-dir` layout (`<domain>.sqlite` or `<domain>.db`)."""

    def __init__(self, sqlite_dir: Path) -> None:
        self.sqlite_dir = sqlite_dir
        self._conns: dict[str, sqlite3.Connection] = {}

    def _conn(self, domain: str) -> sqlite3.Connection:
        if domain in self._conns:
            return self._conns[domain]
        for suffix in (".sqlite", ".db", ".sqlite3"):
            p = self.sqlite_dir / f"{domain}{suffix}"
            if p.is_file():
                uri = f"file:{p.resolve()}?mode=ro"
                conn = sqlite3.connect(uri, uri=True)
                conn.row_factory = sqlite3.Row
                self._conns[domain] = conn
                return conn
        raise FileNotFoundError(f"SQLite file for domain {domain!r} not found in {self.sqlite_dir}")

    def query(self, domain: str, sql: str, params: Sequence[Any] = ()) -> list[dict[str, Any]]:
        _assert_read_only_sql(sql)
        cur = self._conn(domain).execute(sql, tuple(params))
        return [dict(r) for r in cur.fetchall()]

    def explain_query_plan(self, domain: str, sql: str, params: Sequence[Any] = ()) -> list[str]:
        _assert_read_only_sql(sql)
        cur = self._conn(domain).execute(f"EXPLAIN QUERY PLAN {sql}", tuple(params))
        out: list[str] = []
        for row in cur.fetchall():
            vals = list(row)
            out.append(str(vals[3] if len(vals) >= 4 else vals[-1]))
        return out

    def close(self) -> None:
        for c in self._conns.values():
            c.close()
        self._conns.clear()


class CloudflareD1RestReader:
    """Strictly read-only Cloudflare D1 REST API reader for M1-c prod R4 collection."""

    def __init__(
        self,
        *,
        account_id: str | None = None,
        api_token: str | None = None,
        database_ids: Mapping[str, str] | None = None,
        opener: Callable[..., Any] | None = None,
    ) -> None:
        self.account_id = (account_id or os.environ.get("CLOUDFLARE_ACCOUNT_ID") or "").strip()
        self.api_token = (api_token or os.environ.get("CLOUDFLARE_API_TOKEN") or "").strip()
        if not self.account_id or not self.api_token:
            raise RuntimeError("CLOUDFLARE_ACCOUNT_ID and CLOUDFLARE_API_TOKEN are required for prod D1 reads")
        self.database_ids = dict(database_ids or self._resolve_database_ids_from_wrangler())
        self._opener = opener or urllib.request.urlopen

    @staticmethod
    def _resolve_database_ids_from_wrangler() -> dict[str, str]:
        toml_path = common.REPO_ROOT / "worker" / "wrangler.toml"
        text = toml_path.read_text(encoding="utf-8")
        binding_to_dom = {
            "PAPER_DB": "paper",
            "OPS_DB": "ops",
            "EXECUTION_DB": "execution",
            "CORE_DB": "core",
            "MARKET_DB": "market",
            "RESEARCH_DB": "research",
            "LEARNING_DB": "learning",
        }
        out: dict[str, str] = {}
        cur_binding: str | None = None
        for raw_line in text.splitlines():
            line = raw_line.strip()
            if line.startswith("[[d1_databases]]"):
                cur_binding = None
            elif line.startswith("binding"):
                val = line.split("=", 1)[1].strip().strip('"').strip("'")
                cur_binding = val
            elif line.startswith("database_id") and cur_binding in binding_to_dom:
                did = line.split("=", 1)[1].strip().strip('"').strip("'")
                if did:
                    out[binding_to_dom[cur_binding]] = did
        return out

    def query(self, domain: str, sql: str, params: Sequence[Any] = ()) -> list[dict[str, Any]]:
        _assert_read_only_sql(sql)
        db_id = self.database_ids.get(domain)
        if not db_id:
            raise RuntimeError(f"D1 database_id missing for domain {domain!r}")
        url = f"https://api.cloudflare.com/client/v4/accounts/{self.account_id}/d1/database/{db_id}/query"
        body = json.dumps({"sql": sql, "params": list(params)}).encode("utf-8")
        req = urllib.request.Request(
            url,
            data=body,
            method="POST",
            headers={
                "Authorization": f"Bearer {self.api_token}",
                "Content-Type": "application/json",
            },
        )
        with self._opener(req, timeout=30) as resp:
            payload = json.loads(resp.read().decode("utf-8"))
        if payload.get("success") is not True:
            raise RuntimeError(f"d1_query_failed:{domain}")
        results = payload.get("result") or []
        if not results or not isinstance(results[0], Mapping):
            return []
        rows = results[0].get("results") or []
        return [dict(r) for r in rows if isinstance(r, Mapping)]

    def explain_query_plan(self, domain: str, sql: str, params: Sequence[Any] = ()) -> list[str]:
        rows = self.query(domain, f"EXPLAIN QUERY PLAN {sql}", params)
        out: list[str] = []
        for r in rows:
            detail = r.get("detail") or r.get("DETAIL")
            if detail is None and r:
                detail = list(r.values())[-1]
            out.append(str(detail or ""))
        return out


def _enumerate_live_account_scopes(reader: Any) -> list[str]:
    """Index-only range walk over `live_account_observations_v1(account_scope, ...)` (0 SCAN)."""
    sql_first = (
        "SELECT MIN(account_scope) AS account_scope FROM live_account_observations_v1 "
        "WHERE account_scope >= ? AND account_scope < ?"
    )
    sql_next = (
        "SELECT MIN(account_scope) AS account_scope FROM live_account_observations_v1 "
        "WHERE account_scope > ? AND account_scope < ?"
    )
    scopes: list[str] = []
    rows = reader.query("execution", sql_first, (LIVE_ACCOUNT_SCOPE_PREFIX, LIVE_ACCOUNT_SCOPE_UPPER))
    cur = rows[0].get("account_scope") if rows else None
    while cur and len(scopes) < LIVE_ACCOUNT_SCOPE_MAX:
        s = str(cur)
        scopes.append(s)
        rows = reader.query("execution", sql_next, (s, LIVE_ACCOUNT_SCOPE_UPPER))
        cur = rows[0].get("account_scope") if rows else None
    return scopes


def _table_query_spec(domain: str, table: str) -> tuple[str, Callable[[str, Sequence[int], Sequence[str]], list[tuple[Any, ...]]]]:
    """Return `(parameterized_sql, param_sets_fn)` guaranteed to use a B-tree index SEARCH (0 SCAN)."""
    if domain == "paper" and table == "l4_portfolio_plans_v1":
        return (
            "SELECT COUNT(*) AS n FROM l4_portfolio_plans_v1 WHERE account_id = ? AND signal_date = ?",
            lambda day, acct_ids, _scopes: [(aid, day) for aid in acct_ids],
        )
    if domain == "paper" and table == "pending_buy_runs":
        return (
            "SELECT COUNT(*) AS n FROM pending_buy_runs WHERE trade_date = ?",
            lambda day, _acct_ids, _scopes: [(day,)],
        )
    if domain == "paper" and table == "pending_buy_items":
        return (
            "SELECT COUNT(*) AS n FROM pending_buy_runs r JOIN pending_buy_items i ON i.run_id = r.id WHERE r.trade_date = ?",
            lambda day, _acct_ids, _scopes: [(day,)],
        )
    if domain == "paper" and table == "paper_execution_events":
        return (
            "SELECT COUNT(*) AS n FROM paper_execution_events WHERE trade_date = ?",
            lambda day, _acct_ids, _scopes: [(day,)],
        )
    if domain == "paper" and table == "paper_daily_snapshots":
        return (
            "SELECT COUNT(*) AS n FROM paper_daily_snapshots WHERE account_id = ? AND date = ?",
            lambda day, acct_ids, _scopes: [(aid, day) for aid in acct_ids],
        )
    if domain == "paper" and table == "paper_orders":
        return (
            "SELECT COUNT(*) AS n FROM paper_orders WHERE account_id = ? AND created_at >= ? AND created_at < ?",
            lambda day, acct_ids, _scopes: [(aid, day, _next_iso_day(day)) for aid in acct_ids],
        )
    if domain == "ops" and table == "pipeline_stage_runs":
        return (
            "SELECT COUNT(*) AS n FROM pipeline_stage_runs WHERE business_date = ?",
            lambda day, _acct_ids, _scopes: [(day,)],
        )
    if domain == "ops" and table == "scheduler_execution_tickets_v1":
        return (
            "SELECT COUNT(*) AS n FROM scheduler_execution_tickets_v1 WHERE business_date = ?",
            lambda day, _acct_ids, _scopes: [(day,)],
        )
    if domain == "ops" and table == "ops_chain_stage_state_v1":
        return (
            "SELECT COUNT(*) AS n FROM ops_chain_stage_state_v1 WHERE business_date = ?",
            lambda day, _acct_ids, _scopes: [(day,)],
        )
    if domain == "execution" and table == "live_account_observations_v1":
        return (
            "SELECT COUNT(*) AS n FROM live_account_observations_v1 WHERE account_scope = ? AND observed_at >= ? AND observed_at < ?",
            lambda day, _acct_ids, scopes: [(sc, day, _next_iso_day(day)) for sc in scopes],
        )
    raise ValueError(f"Unsupported R4 required table without indexed query spec: {domain}.{table}")


def collect_r4_d1_daily_counts(
    *,
    start_date: str,
    end_date: str,
    reader: Any,
    read_holiday: Callable[[str], str | None] | None = None,
    official_closures: Sequence[str] | frozenset[str] | None = None,
    required_tables_path: Path | None = None,
    out_path: Path | None = None,
) -> dict[str, Any]:
    """Collect per-trading-day integer row counts from D1 for every table in `r4_required_tables.json`.

    Runs EXPLAIN QUERY PLAN for every required table BEFORE counting rows and fails closed on any full-table SCAN.
    """
    required_by_domain = common.load_r4_required_tables(required_tables_path)
    trading_days = common.trading_days_in_window(
        start_date,
        end_date,
        official_closures=official_closures,
        read_holiday=read_holiday,
    )
    if not trading_days:
        raise ValueError(f"R4 window {start_date}..{end_date} has 0 trading days")

    # Small dimension lookup for paper accounts (typically 1-3 rows) so all paper queries bind account_id = ?.
    acct_rows = reader.query("paper", "SELECT id FROM paper_accounts ORDER BY id")
    account_ids = [int(r["id"]) for r in acct_rows if r.get("id") is not None]
    if not account_ids:
        account_ids = [1]

    # Index-only walk for live execution account scopes.
    live_scopes: list[str] = []
    if "execution" in required_by_domain and "live_account_observations_v1" in required_by_domain["execution"]:
        live_scopes = _enumerate_live_account_scopes(reader)

    sample_day = trading_days[0]
    explain_plans: dict[str, list[str]] = {}
    specs: dict[tuple[str, str], tuple[str, Callable[[str, Sequence[int], Sequence[str]], list[tuple[Any, ...]]]]] = {}

    # Phase 1: Run EXPLAIN QUERY PLAN on EVERY required table BEFORE reading counts!
    for dom, tbls in required_by_domain.items():
        for tbl in tbls:
            sql, pfn = _table_query_spec(dom, tbl)
            specs[(dom, tbl)] = (sql, pfn)
            sample_params_list = pfn(sample_day, account_ids, live_scopes or ["live:sinopac:probe"])
            plan = reader.explain_query_plan(dom, sql, sample_params_list[0])
            _assert_explain_plan_uses_index(tbl, plan)
            explain_plans[f"{dom}.{tbl}"] = plan

    # Phase 2: Collect per-trading-day counts (1 object per trading day).
    days_out: list[dict[str, Any]] = []
    for day in trading_days:
        per_dom: dict[str, dict[str, int]] = {}
        for dom, tbls in required_by_domain.items():
            per_dom[dom] = {}
            for tbl in tbls:
                sql, pfn = specs[(dom, tbl)]
                total = 0
                for params in pfn(day, account_ids, live_scopes):
                    rows = reader.query(dom, sql, params)
                    total += int((rows[0].get("n") if rows else 0) or 0)
                per_dom[dom][tbl] = total
        days_out.append(
            {
                "date": day,
                "ok": True,
                "status": "ok",
                "data_source": "d1",
                "tables": per_dom,
            }
        )

    receipt: dict[str, Any] = {
        "schema_version": SCHEMA_VERSION,
        "collection_status": "ok",
        "data_source": "d1",
        "collected_at_utc": common.utc_now_iso(),
        "git_sha": common.git_head_sha(),
        "window": [start_date, end_date],
        "trading_day_count": len(trading_days),
        "explain_verified": True,
        "explain_plans": explain_plans,
        "days": days_out,
    }
    common.assert_receipt_clean(receipt)
    if out_path is not None:
        common.atomic_write_json(out_path, receipt)
        raw_sha = hashlib.sha256(out_path.read_bytes()).hexdigest()
        # Self-verify against pg_native_routing_switch.check_r4_d1_receipt!
        switch_mod.check_r4_d1_receipt(
            out_path,
            raw_sha,
            [start_date, end_date],
            read_holiday=read_holiday,
            official_closures=official_closures,
            required_tables_path=required_tables_path,
        )
    return receipt


def build_arg_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        description="Card #958 C1: Strictly read-only D1 R4 per-trading-day counts collector (M1-c only)."
    )
    p.add_argument("--start-date", required=True, help="Window start YYYY-MM-DD (e.g. 2026-12-24)")
    p.add_argument("--end-date", required=True, help="Window end YYYY-MM-DD (e.g. 2027-01-08)")
    p.add_argument("--target", choices=("local", "prod"), default="local")
    p.add_argument("--sqlite-dir", type=Path, default=None, help="Local SQLite directory for --target local")
    p.add_argument("--required-tables-json", type=Path, default=None)
    p.add_argument("--out", type=Path, required=True, help="Output R4 D1 receipt JSON path")
    return p


def main(argv: list[str] | None = None) -> int:
    args = build_arg_parser().parse_args(argv)
    reader: Any = None
    try:
        read_holiday: Callable[[str], str | None] | None = None
        if args.target == "local":
            if args.sqlite_dir is None:
                raise ValueError("--sqlite-dir is required for --target local")
            reader = LocalSqliteD1Reader(args.sqlite_dir)
        else:
            reader = CloudflareD1RestReader()
            kv_get, _ = switch_mod._build_kv_get_put("prod", None)
            read_holiday = kv_get

        receipt = collect_r4_d1_daily_counts(
            start_date=args.start_date,
            end_date=args.end_date,
            reader=reader,
            read_holiday=read_holiday,
            required_tables_path=args.required_tables_json,
            out_path=args.out,
        )
        sha = hashlib.sha256(args.out.read_bytes()).hexdigest()
        print(json.dumps({"ok": True, "out": str(args.out), "sha256": sha, "trading_day_count": receipt["trading_day_count"]}, indent=2))
        return 0
    except Exception as exc:
        print(f"ERROR: {common.sanitize_text(str(exc))}", file=sys.stderr)
        return 2
    finally:
        if hasattr(reader, "close"):
            reader.close()


if __name__ == "__main__":
    raise SystemExit(main())
