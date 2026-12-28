#!/usr/bin/env python3
"""Card #991 (W5): Live Local PostgreSQL 16 E2E 4-Phase Flow Parity & Mandatory Mutation RED Proofs.

Requires a local ephemeral `sv_test_*` PostgreSQL 16 instance passed via `CLOUDSQL_TEST_PG_DSN`
(e.g. `CLOUDSQL_TEST_PG_DSN='host=127.0.0.1 port=55570 user=postgres dbname=sv_test_982r2'`).
Never hardcodes Mac-specific paths or credentials.
"""
from __future__ import annotations

import hashlib
import json
import os
import re
import shutil
import sqlite3
import subprocess
import sys
import urllib.request
from pathlib import Path
from typing import Any, Sequence

import pytest

SCRIPTS_DIR = Path(__file__).resolve().parents[1]
if str(SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPTS_DIR))

import pg_native_parity as pnp  # noqa: E402
import w5_e2e_flow_parity as w5  # noqa: E402
import w5_external_cassette as w5c  # noqa: E402
import w5_jsonl_to_sqlite as w5j  # noqa: E402
import w5_local_harness as w5b  # noqa: E402


def _get_live_pg_dsn() -> str:
    dsn = os.environ.get("CLOUDSQL_TEST_PG_DSN", "").strip()
    if not dsn:
        pytest.skip("CLOUDSQL_TEST_PG_DSN not set; skipping live PG16 W5 E2E parity tests")
    pnp.assert_safe_local_test_dsn(dsn)
    return dsn


# ---------------------------------------------------------------------------
# Test-Only Helpers for Building a Complete v1 Registry for Real 15-Flow Tests
# (NEVER part of production runtime — production fails closed on missing SQL!)
# ---------------------------------------------------------------------------

def _qualify_domain_tables(sql: str, domain: str, table_names: set[str]) -> str:
    if not table_names:
        return sql
    ordered = sorted(table_names, key=len, reverse=True)
    t_alt = "|".join(re.escape(t) for t in ordered)
    kw_pat = re.compile(
        rf"(\b(?:FROM|JOIN|INTO|(?<!DO\s)UPDATE)\s+)(?!{re.escape(domain)}\.)({t_alt})\b",
        re.IGNORECASE,
    )
    parts = re.split(r"('(?:''|[^'])*')", sql)
    for i in range(0, len(parts), 2):
        parts[i] = kw_pat.sub(lambda m: f"{m.group(1)}{domain}.{m.group(2)}", parts[i])
    return "".join(parts)


def _translate_captured_sql_for_test_registry(
    domain: str,
    d1_sql: str,
    table_names: set[str],
    *,
    pinned_utc: str | None = None,
) -> tuple[str, bool]:
    """Translate a captured real production SQLite SQL into PG16 SQL for live parity tests."""
    s = w5b.canonicalize_sql(d1_sql).strip().rstrip(";")
    low = s.lower()

    m_pragma = re.match(r'^pragma\s+table_info\s*\(\s*["\'`]?([a-z_][a-z0-9_]*)["\'`]?\s*\)$', low)
    if m_pragma:
        tbl = m_pragma.group(1)
        return (
            f"SELECT (ordinal_position - 1)::bigint AS cid, column_name AS name, data_type AS type, "
            f"CASE WHEN is_nullable = 'NO' THEN 1 ELSE 0 END AS notnull, column_default AS dflt_value, 0 AS pk "
            f"FROM information_schema.columns WHERE table_schema = '{domain}' AND table_name = '{tbl}' "
            f"ORDER BY ordinal_position",
            False,
        )
    if "pragma_table_info(?)" in low:
        cnt = low.count("pragma_table_info(?)")
        unions = [
            f"SELECT ${2 * i + 1}::text AS table_name, column_name AS name "
            f"FROM information_schema.columns WHERE table_schema = '{domain}' AND table_name = ${2 * i + 2}::text"
            for i in range(cnt)
        ]
        return " UNION ALL ".join(unions), False
    if "sqlite_master" in low:
        if "tbl_name" in low:
            return (
                "SELECT tgname AS name, pg_get_triggerdef(oid) AS sql "
                "FROM pg_trigger WHERE NOT tgisinternal LIMIT 0",
                False,
            )
        m_in = re.search(r"name\s+in\s*\(([^)]+)\)", low)
        if m_in:
            cnt = m_in.group(1).count("?")
            ph = ", ".join(f"${i + 1}" for i in range(cnt))
            return (
                f"SELECT name FROM ("
                f"SELECT tablename AS name FROM pg_tables WHERE schemaname = '{domain}' "
                f"UNION ALL SELECT indexname AS name FROM pg_indexes WHERE schemaname = '{domain}'"
                f") cat WHERE name IN ({ph})",
                False,
            )
        return f"SELECT tablename AS name FROM pg_tables WHERE schemaname = '{domain}'", False

    now_expr = (
        f"'{pinned_utc}'"
        if pinned_utc
        else "to_char(NOW() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')"
    )
    pg = re.sub(r"\bCURRENT_TIMESTAMP\b", now_expr, s, flags=re.IGNORECASE)
    pg = re.sub(r"datetime\s*\(\s*'now'\s*\)", now_expr, pg, flags=re.IGNORECASE)
    pg = re.sub(
        r"datetime\s*\(\s*'now'\s*,\s*'([^']+)'\s*\)",
        lambda m: f"to_char((NOW() AT TIME ZONE 'UTC') + INTERVAL '{m.group(1)}', 'YYYY-MM-DD HH24:MI:SS')",
        pg,
        flags=re.IGNORECASE,
    )
    pg = re.sub(
        r"date\s*\(\s*'now'\s*\)",
        "to_char(NOW() AT TIME ZONE 'UTC', 'YYYY-MM-DD')",
        pg,
        flags=re.IGNORECASE,
    )
    pg = re.sub(
        r"\bdate\s*\(\s*([A-Za-z_][A-Za-z0-9_.]*)\s*,\s*'([^']+)'\s*\)",
        lambda m: f"to_char((({m.group(1)})::timestamptz + INTERVAL '{m.group(2)}') AT TIME ZONE 'UTC', 'YYYY-MM-DD')",
        pg,
        flags=re.IGNORECASE,
    )
    pg = re.sub(
        r"julianday\s*\(([^()]+)\)",
        r"(EXTRACT(EPOCH FROM (\1)::timestamptz) / 86400.0 + 2440587.5)",
        pg,
        flags=re.IGNORECASE,
    )
    pg = re.sub(
        r"\btypeof\s*\(\s*([A-Za-z_][A-Za-z0-9_]*)\s*\)",
        r"(CASE WHEN \1 IS NULL THEN 'null' ELSE 'real' END)",
        pg,
        flags=re.IGNORECASE,
    )
    pg = re.sub(
        r"\bIS\s+NOT\s+(?!NULL\b|TRUE\b|FALSE\b|UNKNOWN\b|DISTINCT\b)",
        "IS DISTINCT FROM ",
        pg,
        flags=re.IGNORECASE,
    )
    was_ignore = bool(re.search(r"\bINSERT\s+OR\s+IGNORE\s+INTO\b", s, flags=re.IGNORECASE))
    pg = re.sub(r"\bINSERT\s+OR\s+IGNORE\s+INTO\b", "INSERT INTO", pg, flags=re.IGNORECASE)
    if was_ignore and "on conflict" not in pg.lower():
        pg += " ON CONFLICT DO NOTHING"

    pg = _qualify_domain_tables(pg, domain, table_names)

    # Convert ?N numbered placeholders and positional ? placeholders outside single quotes
    out: list[str] = []
    in_q = False
    pidx = 0
    i = 0
    n = len(pg)
    while i < n:
        ch = pg[i]
        if ch == "'":
            in_q = not in_q
            out.append(ch)
            i += 1
        elif ch == "?" and not in_q:
            j = i + 1
            while j < n and pg[j].isdigit():
                j += 1
            if j > i + 1:
                out.append("$" + pg[i + 1 : j])
                i = j
            else:
                pidx += 1
                out.append(f"${pidx}")
                i += 1
        else:
            out.append(ch)
            i += 1
    pg = "".join(out)
    pg = re.sub(r"\(\$(\d+)\s+IS\s+NULL\s+OR\s+id\s*=\s*\$(\d+)\)", r"($\1::bigint IS NULL OR id = $\2::bigint)", pg)
    pg = re.sub(
        r"\(\$(\d+)\s+IS\s+NULL\s+OR\s+account_id\s*=\s*\$(\d+)\)",
        r"($\1::bigint IS NULL OR account_id = $\2::bigint)",
        pg,
    )
    pg = re.sub(
        r"\bjson_each\s*\(\s*\$(\d+)\s*\)",
        r"jsonb_each_text($\1::jsonb)",
        pg,
        flags=re.IGNORECASE,
    )
    pg = re.sub(r"\bmr\.summary_usable\s*=\s*1\b", "mr.summary_usable IS TRUE", pg)
    pg = re.sub(r"\bmr\.summary_usable\s+IS\s+DISTINCT\s+FROM\s+1\b", "mr.summary_usable IS NOT TRUE", pg, flags=re.IGNORECASE)
    pg = pg.replace("COALESCE(mr.expected_cell_count, 0)", "COALESCE(MAX(mr.expected_cell_count), 0)")
    pg = pg.replace(
        "GROUP BY h.signal_date, h.producer_run_id ORDER BY h.signal_date",
        "GROUP BY h.signal_date, h.producer_run_id, mr.reference_contract_version ORDER BY h.signal_date",
    )
    pg = pg.replace("`", '"')
    returns_id = bool(
        re.match(
            r"^\s*INSERT\s+INTO\s+[a-z_]+\.(?:pending_buy_runs|paper_orders|paper_execution_events|system_logs)\b",
            pg,
            flags=re.IGNORECASE,
        )
    )
    if returns_id and "returning" not in pg.lower():
        pg += " RETURNING id"
    return pg, returns_id


def _seed_production_ready_day(
    snap_dir: Path,
    trade_date: str,
    *,
    bundle_cache: Path,
    initial_cash: float = 1_000_000.0,
    extra_days: tuple[str, ...] = (),
) -> w5c.ExternalCassette:
    """Seed a realistic 7-domain baseline + valid trading:config + corporate actions for real Worker/Controller flows."""
    bundle = w5b.ensure_node_flow_bundle(bundle_cache)
    proc = subprocess.run(
        [shutil.which("node") or "node", str(bundle)],
        input=json.dumps({"action": "default_trading_config", "trade_date": trade_date, "account_id": 1}),
        capture_output=True,
        text=True,
        check=True,
    )
    default_cfg = json.loads(proc.stdout.strip())["config"]

    cas = w5.seed_synthetic_trading_day_snapshot(snap_dir, trade_date, initial_cash=initial_cash)
    cas.kv_snapshot["trading:config"] = json.dumps(default_cfg)

    all_days = (trade_date,) + tuple(extra_days)
    for d in all_days:
        cas.kv_snapshot[f"market:corporate_actions:v1:{d}"] = json.dumps(
            {
                "schema_version": "paper-corporate-source-v1",
                "session_date": d,
                "observed_at": f"{d}T00:00:00+08:00",
                "source_checksum": "c" * 64,
                "covered_symbols": ["2330", "2317", "2454"],
                "actions": [],
                "blockers": {},
                "tax_basis": "gross_before_personal_tax",
            }
        )

    pcon = sqlite3.connect(snap_dir / "paper.sqlite")
    pcon.execute(
        "INSERT INTO paper_settlements (account_id, order_id, symbol, side, amount, trade_date, settlement_date, settled) "
        "VALUES (1, 1, '2330', 'sell', 5000.0, '2026-12-24', ?, 0)",
        (trade_date,),
    )
    pcon.execute(
        "INSERT INTO paper_positions (account_id, symbol, name, shares, avg_cost, entry_price, entry_date) "
        "VALUES (1, '2330', 'TSMC', 1000, 1050.0, 1050.0, '2026-12-24')"
    )
    pcon.commit()
    pcon.close()

    mcon = sqlite3.connect(snap_dir / "market.sqlite")
    for idx, d in enumerate(all_days):
        close_px = 1062.0 + idx * 5.0
        mcon.execute(
            "INSERT INTO stock_prices (stock_id, date, open, high, low, close, adj_close, volume, avg_price) "
            "VALUES (1, ?, ?, ?, ?, ?, ?, 35500, ?)",
            (d, close_px - 5.0, close_px + 3.0, close_px - 8.0, close_px, close_px, close_px - 1.0),
        )
        mcon.execute(
            "INSERT INTO intraday_minute_bars (trade_date, symbol, minute_start, open, high, low, close, volume, source) "
            "VALUES (?, '2330', ?, ?, ?, ?, ?, 1200, 'shioaji')",
            (d, f"{d}T13:25:00+08:00", close_px - 2.0, close_px + 1.0, close_px - 3.0, close_px),
        )
    mcon.commit()
    mcon.close()

    ccon = sqlite3.connect(snap_dir / "core.sqlite")
    for idx, d in enumerate(all_days):
        ccon.execute("INSERT INTO market_risk (date, twii_close) VALUES (?, ?)", (d, 23210.5 + idx * 40.0))
        ccon.execute(
            "INSERT INTO daily_recommendations (date, stock_id, symbol, name, sector, score, rank, signal, confidence, reason) "
            "VALUES (?, 1, '2330', 'TSMC', 'semiconductor', 0.85, 1, 'buy', 0.84, 'seed')",
            (d,),
        )
    ccon.commit()
    ccon.close()
    (snap_dir / "baseline_precision.json").write_text(json.dumps({"imprecise_tables": []}), encoding="utf-8")
    for fixture in w5j.reconstruct_quotes_from_minute_bars(snap_dir / "market.sqlite", trade_date)["http_fixtures"]:
        cas.http_fixtures[f"{fixture['method']} {fixture['url']}"] = {
            k: fixture[k] for k in ("status_code", "headers", "body")
        }
    return cas


def _loader_fields(d1_sql: str) -> dict:
    """Fields the real registry loader (PR #963) requires on every static entry."""
    marks = re.findall(r"\?(\d*)", re.sub(r"'[^']*'", "", d1_sql))
    return {"d1_sha8": w5b.sql_sha8(d1_sql), "expected_params": max((int(m) for m in marks if m), default=len(marks))}


def _build_test_v1_registry_for_production_day(
    snap_dir: Path,
    cas: w5c.ExternalCassette,
    trade_date: str,
    pg_dsn: str,
    out_reg_path: Path,
    bundle_cache: Path,
    *,
    extra_days: Sequence[str] = (),
) -> Path:
    """Capture the exact SQL statements emitted on D1 across 1+ carry-forward days and emit a v1 test registry."""
    dmap: dict[str, set[str]] = {}
    for dom in w5.ALL_DOMAINS:
        c = sqlite3.connect(snap_dir / f"{dom}.sqlite")
        dmap[dom] = {
            r[0]
            for r in c.execute(
                "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'"
            ).fetchall()
        }
        c.close()

    captured: list[tuple[str, str, str]] = []
    orig_exec_one = w5b.W5LocalSupportServer._exec_one_sql
    orig_exec_batch = w5b.W5LocalSupportServer._exec_batch_sql

    def _cap_one(self: Any, dom: str, sql: str, args: Any) -> Any:
        if self.engine == "d1":
            captured.append((dom, w5b.canonicalize_sql(sql), "write" if w5b.is_write_sql(sql) else "read"))
        return orig_exec_one(self, dom, sql, args)

    def _cap_batch(self: Any, stmts: Any) -> Any:
        if self.engine == "d1":
            for st in stmts:
                s = str(st.get("sql") or "")
                dom = str(st.get("domain") or "core").strip().lower()
                captured.append((dom, w5b.canonicalize_sql(s), "write" if w5b.is_write_sql(s) else "read"))
        return orig_exec_batch(self, stmts)

    w5b.W5LocalSupportServer._exec_one_sql = _cap_one  # type: ignore[method-assign]
    w5b.W5LocalSupportServer._exec_batch_sql = _cap_batch  # type: ignore[method-assign]
    loader = w5.DualEngineSnapshotLoader(snap_dir, pg_dsn)
    try:
        conns, _ = loader.load()
        all_days = (trade_date,) + tuple(extra_days)
        for day in all_days:
            day_cas = w5c.ExternalCassette(
                trade_date=day,
                broker_quotes={
                    f"intraday_bars::{day}": cas.broker_quotes[f"intraday_bars::{trade_date}"],
                    f"eod_closes::{day}": cas.broker_quotes[f"eod_closes::{trade_date}"],
                },
                kv_snapshot=dict(cas.kv_snapshot),
                http_fixtures=dict(cas.http_fixtures),
            )
            rep_d1 = w5c.CassetteReplayer(day_cas, engine_label="d1")
            rt_d1 = w5.DualEngineRuntime("d1", sqlite_transport=w5.LocalSqliteD1Transport(conns))
            with rep_d1.active(allow_loopback=True), rt_d1.active():
                w5.run_production_four_phase_e2e_flow(
                    day, rt_d1, rep_d1, bundle_cache_dir=bundle_cache, allow_missing_http_fallback=True
                )
            for r in rt_d1.executed_sql:
                captured.append((r.domain, r.canonical_sql, r.direction))
    finally:
        w5b.W5LocalSupportServer._exec_one_sql = orig_exec_one  # type: ignore[method-assign]
        w5b.W5LocalSupportServer._exec_batch_sql = orig_exec_batch  # type: ignore[method-assign]
        loader.close()

    entries: list[dict[str, Any]] = []
    seen: set[tuple[str, str]] = set()
    for dom, csql, direction in captured:
        k = (dom, w5b.sql_sha8(csql))
        if k in seen:
            continue
        seen.add(k)
        pg_sql, rid = _translate_captured_sql_for_test_registry(dom, csql, dmap[dom])
        entries.append(
            {
                "domain": dom,
                "direction": direction,
                "d1_sql": csql,
                **_loader_fields(csql),
                "pg_sql": pg_sql,
                "returns_id": rid,
            }
        )
    out_reg_path.write_text(
        json.dumps(
            {
                "schema_version": "stockvision-cloudsql-pg-sql-registry-v1",
                "static": entries,
                "templates": [],
                "optional_where_templates": [],
            },
            indent=2,
        ),
        encoding="utf-8",
    )
    return out_reg_path


# ---------------------------------------------------------------------------
# NEW F1 / SA #1-#8 / F11 / F12 Live PG16 Production Parity Tests
# ---------------------------------------------------------------------------

# The synthetic day records almost no external answers, so most flows stop half way: that must read as NO_GO.
_SYNTHETIC_DAY_GAPS = (
    "daily_sql_manifest_missing",
    "diagnostic_mode:",
    "flow_not_completed:",
    "flow_without_effect:",
    "node_pg_proxy_not_exercised",
    "official_market_data_missing",
    "production_flows_not_run:",
    "stubbed_step:",
    "unrecorded_http:",
)


def _assert_only_synthetic_gaps(blockers: list[str]) -> None:
    assert [b for b in blockers if not b.startswith(_SYNTHETIC_DAY_GAPS)] == []
    assert "daily_sql_manifest_missing" in blockers
    assert any(b.startswith("flow_not_completed:pg:runBottomUpScreener:") for b in blockers)
    assert any("daily_pipeline_v2" in b or "run_pipeline_v2" in b for b in blockers)


def test_w5_production_real_4phase_worker_and_controller_parity_live(tmp_path: Path) -> None:
    """SPEC §6.2 #5: Execute ALL 12 real Worker TS functions directly through real `pgD1Adapter.ts`
    against local PG16 + Controller real Python services on SQLite vs PG16."""
    pg_dsn = _get_live_pg_dsn()
    snap_dir = tmp_path / "prod_snap"
    cache_dir = tmp_path / "bundle_cache"
    cas = _seed_production_ready_day(snap_dir, "2026-12-28", bundle_cache=cache_dir)
    reg_path = _build_test_v1_registry_for_production_day(
        snap_dir, cas, "2026-12-28", pg_dsn, tmp_path / "prod_reg.json", cache_dir
    )

    # Allow 1-row content-hash artifact_id variance caused by 1s SQLite datetime('now') vs PG NOW() skew
    allowlist = w5._parse_explained_allowlist(
        [
            {
                "domain": "ops",
                "table": "run_artifacts",
                "column": "artifact_id",
                "diff_code": "pk_only_in_d1",
                "reason": "paper_daily_closure artifact_id hashes paper_accounts.updated_at (<=2s wall-clock skew)",
                "max_diff_count": 1,
                "signed_by": "claude",
            },
            {
                "domain": "ops",
                "table": "run_artifacts",
                "column": "artifact_id",
                "diff_code": "pk_only_in_pg",
                "reason": "paper_daily_closure artifact_id hashes paper_accounts.updated_at (<=2s wall-clock skew)",
                "max_diff_count": 1,
                "signed_by": "claude",
            },
        ]
    )

    report = w5.run_single_day_e2e_parity(
        trade_date="2026-12-28",
        snapshot_dir=snap_dir,
        cassette=cas,
        pg_dsn=pg_dsn,
        generated_registry_path=reg_path,
        explained_allowlist=allowlist,
        flow_mode="production",
        require_all_domains_written=False,
        allow_missing_http_fallback=True,
        target="sv_test_982r3",
    )

    assert report["flow_mode"] == "production"
    assert report["pg_adapter_mode"] == "ts_pgD1Adapter_direct"
    assert report["comparison_verdict"] == "GO", json.dumps(
        {"diffs": report["unexplained_diff_rows"], "kv_diffs": report["kv_diffs"]}, indent=2
    )
    assert report["cutover_verdict"] == "NO_GO"
    _assert_only_synthetic_gaps(report["cutover_blockers"])
    assert report["unexplained_diff_count"] == 0
    assert report["kv_diffs"] == []
    assert report["phases_executed"] == ["pre_market", "intraday", "post_market", "strategy_learning"]

    # §8.2 #7 receipt fields present
    for field in ("git_sha", "started_at", "finished_at", "target", "raw_output_sha256", "receipt_kind"):
        assert report["receipt"][field]
    assert report["receipt"]["target"] == "sv_test_982r3"

    cov = report["coverage"]
    assert cov["production_registry_loaded"] is True
    assert cov["handwritten_statements_run"] == 0
    assert cov["missing_from_production_registry"] == 0
    assert cov["daily_write_coverage_pct"] == 100.0
    assert cov["unexplained_uncovered_read_count"] == 0
    assert cov["production_registry_statements_run"] >= 90
    assert len(cov["executed_functions"]) >= 16

    # SA #7: strategyLearningClosure received candidateDb=OPS_DB (no canonical_run_heads missing table error)
    sl_errors = [
        e
        for e in (report["run_evidence"].get("sql_errors") or {}).get("d1", [])
        if "strategyLearning" in str(e.get("function") or "")
    ]
    assert sl_errors == []

    # Verify Markdown report surfaces executed production functions, receipt metadata, and local latency note
    md = w5.render_markdown_report(report)
    assert "Production Functions Executed" in md
    assert "ts_pgD1Adapter_direct" in md
    assert "Receipt (§8.2 #7)" in md
    assert "paperSettlementTasks.ts::settlePaperT2" in md
    assert "paperEntryTasks.ts::runIntradayCheck" in md
    assert "strategyLearning.ts::runStrategyLearningClosure" in md
    assert w5.LOCAL_LATENCY_NOTE in md


def test_w5_production_3day_carry_forward_rows_match_but_synthetic_day_stays_no_go_live(tmp_path: Path) -> None:
    """SA #2 + SA #4: Single baseline carried forward across 12/28 -> 12/29 -> 12/30: rows match; 2 days add their own blocker."""
    pg_dsn = _get_live_pg_dsn()
    snap_dir = tmp_path / "single_baseline"
    cas_root = tmp_path / "cassettes"
    cas_root.mkdir(parents=True)
    cache_dir = tmp_path / "bundle_cache"
    days = ["2026-12-28", "2026-12-29", "2026-12-30"]

    base_cas = _seed_production_ready_day(
        snap_dir,
        days[0],
        bundle_cache=cache_dir,
        extra_days=tuple(days[1:]),
    )
    reg_path = _build_test_v1_registry_for_production_day(
        snap_dir,
        base_cas,
        days[0],
        pg_dsn,
        tmp_path / "prod_reg_3d.json",
        cache_dir,
        extra_days=tuple(days[1:]),
    )

    for day in days:
        day_cas = w5c.ExternalCassette(
            trade_date=day,
            broker_quotes={
                f"intraday_bars::{day}": base_cas.broker_quotes[f"intraday_bars::{days[0]}"],
                f"eod_closes::{day}": base_cas.broker_quotes[f"eod_closes::{days[0]}"],
            },
            modal_inference={},
            kv_snapshot=dict(base_cas.kv_snapshot),
            http_fixtures=dict(base_cas.http_fixtures),
            metadata={"quote_source": "reconstructed_from_intraday_minute_bars", "quote_source_disclosure": w5j.QUOTE_RECONSTRUCTION_DISCLOSURE},
        )
        day_cas.save(cas_root / f"{day}.json")

    allow_file = tmp_path / "allow.json"
    allow_file.write_text(
        json.dumps(
            {
                "entries": [
                    {
                        "domain": "ops",
                        "table": "run_artifacts",
                        "column": "artifact_id",
                        "diff_code": "pk_only_in_d1",
                        "reason": "paper_daily_closure hashes updated_at (<=2s clock skew)",
                        "max_diff_count": 3,
                        "signed_by": "claude",
                    },
                    {
                        "domain": "ops",
                        "table": "run_artifacts",
                        "column": "artifact_id",
                        "diff_code": "pk_only_in_pg",
                        "reason": "paper_daily_closure hashes updated_at (<=2s clock skew)",
                        "max_diff_count": 3,
                        "signed_by": "claude",
                    },
                ]
            }
        ),
        encoding="utf-8",
    )

    # 1) 2 distinct days -> MUST remain NO_GO (SA #4: < 3 days never GO)
    rep_2d = w5.run_multi_day_e2e_parity(
        days=days[:2],
        snapshot_root=snap_dir,
        cassette_root=cas_root,
        pg_dsn=pg_dsn,
        generated_registry_path=reg_path,
        explained_allowlist=w5._parse_explained_allowlist(json.loads(allow_file.read_text(encoding="utf-8"))),
        flow_mode="production",
        carry_forward=True,
        require_all_domains_written=False,
        allow_missing_http_fallback=True,
    )
    assert rep_2d["carry_forward"] is True
    assert rep_2d["comparison_verdict"] == "GO"
    assert rep_2d["cutover_verdict"] == "NO_GO"
    assert "fewer_than_3_days:2" in rep_2d["cutover_blockers"]

    # 2) 3 distinct continuous carry-forward days -> rows match, synthetic gaps stay NO_GO
    rep_3d = w5.run_multi_day_e2e_parity(
        days=days,
        snapshot_root=snap_dir,
        cassette_root=cas_root,
        pg_dsn=pg_dsn,
        generated_registry_path=reg_path,
        explained_allowlist=w5._parse_explained_allowlist(json.loads(allow_file.read_text(encoding="utf-8"))),
        flow_mode="production",
        carry_forward=True,
        require_all_domains_written=False,
        allow_missing_http_fallback=True,
    )
    assert rep_3d["carry_forward"] is True
    assert rep_3d["pg_adapter_mode"] == "ts_pgD1Adapter_direct"
    assert rep_3d["comparison_verdict"] == "GO"
    assert rep_3d["cutover_verdict"] == "NO_GO"
    _assert_only_synthetic_gaps(rep_3d["cutover_blockers"])
    assert rep_3d["unexplained_diff_count"] == 0
    assert rep_3d["receipt"]["receipt_kind"] == "three_day_parity"
    assert rep_3d["quote_source"] == "reconstructed_from_intraday_minute_bars"
    assert w5j.QUOTE_RECONSTRUCTION_DISCLOSURE in rep_3d["quote_source_disclosure"]
    md = w5.render_markdown_report(rep_3d)
    assert w5j.QUOTE_RECONSTRUCTION_DISCLOSURE in md


def test_w5_production_mutation_red_real_sql_and_coverage_gates_live(tmp_path: Path) -> None:
    """F1 Mutation RED: Mutating real settlePaperT2 SQL -> NO_GO with 0 dollar leakage; unexplained uncovered read -> NO_GO."""
    pg_dsn = _get_live_pg_dsn()
    snap_dir = tmp_path / "prod_mut"
    cache_dir = tmp_path / "bundle_cache"
    sentinel_cash = 987654.32
    cas = _seed_production_ready_day(snap_dir, "2026-12-28", bundle_cache=cache_dir, initial_cash=sentinel_cash)
    reg_path = _build_test_v1_registry_for_production_day(
        snap_dir, cas, "2026-12-28", pg_dsn, tmp_path / "prod_reg_mut.json", cache_dir
    )

    # 1) Mutate REAL settlePaperT2 SQL in PG (+77.77 cash drift)
    def _mutate_settle_t2(domain: str, pg_sql: str) -> str:
        if domain == "paper" and "UPDATE paper.paper_accounts SET cash=cash+(" in pg_sql:
            return pg_sql.replace("SET cash=cash+(", "SET cash=cash+77.77+(")
        return pg_sql

    rep = w5.run_single_day_e2e_parity(
        trade_date="2026-12-28",
        snapshot_dir=snap_dir,
        cassette=cas,
        pg_dsn=pg_dsn,
        generated_registry_path=reg_path,
        pg_sql_mutator=_mutate_settle_t2,
        flow_mode="production",
        require_all_domains_written=False,
        allow_missing_http_fallback=True,
    )
    assert rep["comparison_verdict"] == "NO_GO"
    assert rep["cutover_verdict"] == "NO_GO"
    assert any(
        d["domain"] == "paper" and d["table"] == "paper_accounts" and d["column"] == "cash"
        for d in rep["unexplained_diff_rows"]
    )
    blob = json.dumps(rep) + w5.render_markdown_report(rep)
    assert "987654" not in blob and "77.77" not in blob

    # 2) Unexplained uncovered read in expected_daily_sql -> NO_GO; explicit reason -> passes that gate
    reg_data = json.loads(reg_path.read_text(encoding="utf-8"))
    expected_writes = [
        {"domain": e["domain"], "sha8": w5b.sql_sha8(e["d1_sql"]), "d1_sql": e["d1_sql"]}
        for e in reg_data["static"]
        if e["direction"] == "write"
    ]
    rep_unexp = w5.run_single_day_e2e_parity(
        trade_date="2026-12-28",
        snapshot_dir=snap_dir,
        cassette=cas,
        pg_dsn=pg_dsn,
        generated_registry_path=reg_path,
        flow_mode="production",
        require_all_domains_written=False,
        allow_missing_http_fallback=True,
        expected_daily_sql={
            "writes": expected_writes,
            "reads": [{"domain": "core", "sha8": "deadbeef", "function": "optional_branch", "uncovered_reason": ""}],
        },
    )
    assert rep_unexp["cutover_verdict"] == "NO_GO"
    assert "unexplained_uncovered_reads:1" in rep_unexp["cutover_blockers"]

    # 3) Missing SQL in production registry fails closed in real TS pgD1Adapter.ts
    reg_data["static"] = reg_data["static"][:5]
    broken_reg = tmp_path / "broken_reg.json"
    broken_reg.write_text(json.dumps(reg_data), encoding="utf-8")
    with pytest.raises((RuntimeError, w5.prod_pg_adapter.PgSqlMissingError), match="pg_sql_missing"):
        w5.run_single_day_e2e_parity(
            trade_date="2026-12-28",
            snapshot_dir=snap_dir,
            cassette=cas,
            pg_dsn=pg_dsn,
            generated_registry_path=broken_reg,
            flow_mode="production",
            require_all_domains_written=False,
            allow_missing_http_fallback=True,
        )


def test_w5_sa2_baseline_imprecise_table_labeled_and_compared_live(tmp_path: Path) -> None:
    """SPEC §6.2 #3: baseline_imprecise tables are still compared for engine parity, labeled
    '不能證明數值正確', and do NOT globally poison clean domains."""
    pg_dsn = _get_live_pg_dsn()
    snap_dir = tmp_path / "snap_imprecise"
    cas = w5.seed_synthetic_trading_day_snapshot(snap_dir, "2026-12-28")
    prec = w5j.filter_baseline_before_date(snap_dir / "market.sqlite", "market", cutoff_date="2026-12-28")
    w5j.write_baseline_precision_manifest(snap_dir, {"market": prec})

    rep = w5.run_single_day_e2e_parity(
        trade_date="2026-12-28",
        snapshot_dir=snap_dir,
        cassette=cas,
        pg_dsn=pg_dsn,
        flow_mode="legacy_sample",
    )
    # legacy_sample is never GO due to production_flows_not_run, but engine parity still ran on market
    assert rep["cutover_verdict"] == "NO_GO"
    assert rep["domains"]["market"]["comparison_verdict"] == "GO"
    assert rep["domains"]["market"]["baseline_imprecise_count"] >= 1
    assert rep["domains"]["market"]["baseline_imprecise_note"] == "不能證明數值正確"
    assert len(rep["baseline_imprecise_tables"]) >= 1
    assert all(t["value_correctness_note"] == "不能證明數值正確" for t in rep["baseline_imprecise_tables"])
    assert rep["domains"]["paper"]["baseline_imprecise_count"] == 0
    md = w5.render_markdown_report(rep)
    assert "不能證明數值正確" in md


def test_w5_s62_official_market_injection_and_single_stmt_parity_live(tmp_path: Path) -> None:
    """SPEC §6.2 #2 & #4: Official market data injected into BOTH engines before day start +
    single-statement parity fallback on ops/market/research kept strictly separate from flow coverage."""
    import psycopg

    pg_dsn = _get_live_pg_dsn()
    snap_dir = tmp_path / "base_before_1228"
    cas = w5.seed_synthetic_trading_day_snapshot(snap_dir, "2026-12-28")
    (snap_dir / "baseline_precision.json").write_text(json.dumps({"imprecise_tables": []}), encoding="utf-8")

    # Build unfiltered 1/1 official market.sqlite containing 2026-12-28 rows absent from base_before_1228
    official_market = tmp_path / "official_market.sqlite"
    shutil.copy2(snap_dir / "market.sqlite", official_market)
    ocon = sqlite3.connect(official_market)
    ocon.execute(
        "INSERT INTO stock_prices (stock_id, date, open, high, low, close, adj_close, volume, avg_price) "
        "VALUES (1, '2026-12-28', 1052.0, 1066.0, 1049.0, 1063.0, 1063.0, 41000, 1058.5)"
    )
    ocon.execute(
        "INSERT INTO market_trading_sessions (session_date, source, sample_size) VALUES ('2026-12-28', 'twse_official', 3)"
    )
    ocon.commit()
    ocon.close()

    # Build single-statement parity probe for `ops` (allowed) and verify it passes cleanly
    probe_sql = "INSERT INTO scheduler_locks (lock_key, owner, expires_at) VALUES (?, ?, ?) ON CONFLICT(lock_key) DO UPDATE SET owner = excluded.owner, expires_at = excluded.expires_at"
    probe_pg = "INSERT INTO ops.scheduler_locks (lock_key, owner, expires_at) VALUES ($1, $2, $3) ON CONFLICT (lock_key) DO UPDATE SET owner = EXCLUDED.owner, expires_at = EXCLUDED.expires_at"
    reg_path = tmp_path / "probe_reg.json"
    reg_path.write_text(
        json.dumps(
            {
                "schema_version": "stockvision-cloudsql-pg-sql-registry-v1",
                "static": [
                    {
                        "domain": "ops",
                        "direction": "write",
                        "d1_sql": probe_sql,
                        **_loader_fields(probe_sql),
                        "pg_sql": probe_pg,
                        "returns_id": False,
                    }
                ],
                "templates": [],
                "optional_where_templates": [],
            }
        ),
        encoding="utf-8",
    )

    loader = w5.DualEngineSnapshotLoader(snap_dir, pg_dsn)
    try:
        sqlite_conns, _ = loader.load()
        with psycopg.connect(pg_dsn) as pg_conn:
            inj = w5.inject_official_market_data_for_day(
                trade_date="2026-12-28",
                official_market_sqlite=official_market,
                sqlite_conns=sqlite_conns,
                pg_conn=pg_conn,
            )
            assert inj["total_rows_injected"] == 2
            assert {t["table"] for t in inj["tables"]} == {"stock_prices", "market_trading_sessions"}
            d1_cnt = sqlite_conns["market"].execute(
                "SELECT COUNT(*) FROM stock_prices WHERE date = '2026-12-28'"
            ).fetchone()[0]
            with pg_conn.cursor() as cur:
                cur.execute("SELECT COUNT(*) FROM market.stock_prices WHERE date = '2026-12-28'")
                pg_cnt = cur.fetchone()[0]
            assert d1_cnt == 1 and pg_cnt == 1

        reg = w5.build_w5_pg_sql_registry(generated_registry_path=reg_path, allow_handwritten_fallback=False)
        ss_res = w5.run_single_statement_parity_probes(
            probes=[{"domain": "ops", "d1_sql": probe_sql, "params": ["w5:probe", "owner1", "2026-12-28T06:00:00Z"]}],
            sqlite_conns=sqlite_conns,
            pg_dsn=pg_dsn,
            pg_registry=reg,
            now_utc_str="2026-12-28 05:30:00",
        )
        assert len(ss_res) == 1
        assert ss_res[0]["coverage_kind"] == "single_statement_parity"
        assert ss_res[0]["matched"] is True
        assert ss_res[0]["d1_changes"] == 1 and ss_res[0]["pg_changes"] == 1

        # The rows themselves are compared: a wrong value, a wrong column or zero changed rows never counts as covered
        px_sql = "UPDATE stock_prices SET close = ? WHERE stock_id = ? AND date = ?"
        for pg_set, sid, want in (("close = $1", 1, True), ("close = $1 + 9", 1, False), ("open = $1", 1, False), ("close = $1", 404, False)):
            reg_doc = json.loads(reg_path.read_text(encoding="utf-8"))
            reg_doc["static"].append(
                {
                    "domain": "market", "direction": "write", "d1_sql": px_sql, **_loader_fields(px_sql), "returns_id": False,
                    "pg_sql": f"UPDATE market.stock_prices SET {pg_set} WHERE stock_id = $2 AND date = $3",
                }
            )
            one_reg = tmp_path / "px_reg.json"
            one_reg.write_text(json.dumps(reg_doc), encoding="utf-8")
            got = w5.run_single_statement_parity_probes(
                probes=[{"domain": "market", "d1_sql": px_sql, "params": [777.0, sid, "2026-12-28"]}],
                sqlite_conns=sqlite_conns,
                pg_dsn=pg_dsn,
                pg_registry=w5.build_w5_pg_sql_registry(generated_registry_path=one_reg, allow_handwritten_fallback=False),
                now_utc_str="2026-12-28 05:30:00",
            )[0]
            assert got["matched"] is want, (pg_set, sid, got["diff_columns"], got["pg_error"])
        with pytest.raises(ValueError, match="w5_single_stmt_probe_sha8_mismatch"):
            w5.run_single_statement_parity_probes(
                probes=[{"domain": "ops", "sha8": "deadbeef", "d1_sql": probe_sql, "params": ["a", "b", "c"]}],
                sqlite_conns=sqlite_conns, pg_dsn=pg_dsn, pg_registry=reg, now_utc_str="2026-12-28 05:30:00",
            )

        # Forbidden for paper/core/execution
        with pytest.raises(ValueError, match="w5_single_stmt_fallback_forbidden_for_domain:paper"):
            w5.run_single_statement_parity_probes(
                probes=[{"domain": "paper", "d1_sql": "UPDATE paper_accounts SET cash = cash", "params": []}],
                sqlite_conns=sqlite_conns,
                pg_dsn=pg_dsn,
                pg_registry=reg,
                now_utc_str="2026-12-28 05:30:00",
            )
    finally:
        loader.close()


def test_w5_s62_execution_create_fill_cancel_reject_and_fail_closed_http_live(tmp_path: Path) -> None:
    """SPEC §6.2 #2 & #6: Execution runs complete create/fill/cancel/reject lifecycle identically on
    D1 & PG16; missing external HTTP fixture fails closed by default."""
    import psycopg

    pg_dsn = _get_live_pg_dsn()
    snap_dir = tmp_path / "exec_snap"
    cache_dir = tmp_path / "bundle_cache"
    cas = _seed_production_ready_day(snap_dir, "2026-12-28", bundle_cache=cache_dir)

    # 1) Default allow_missing_http_fallback=False MUST fail closed on unrecorded external HTTP
    reg_path = _build_test_v1_registry_for_production_day(
        snap_dir, cas, "2026-12-28", pg_dsn, tmp_path / "exec_reg.json", cache_dir
    )
    # Strip controller /warmup fixture so runPreMarketWarmup hits an unrecorded URL and fails closed!
    stripped_cas = w5c.ExternalCassette(
        trade_date=cas.trade_date,
        kv_snapshot=dict(cas.kv_snapshot),
        http_fixtures={"GET https://example.invalid/only-dummy": {"status_code": 200, "headers": {}, "body": "{}"}},
    )
    with pytest.raises(w5c.OutboundNetworkBlockedError):
        w5.run_single_day_e2e_parity(
            trade_date="2026-12-28",
            snapshot_dir=snap_dir,
            cassette=stripped_cas,
            pg_dsn=pg_dsn,
            generated_registry_path=reg_path,
            flow_mode="production",
            require_all_domains_written=False,
        )

    # 2) Verify execution domain recorded FILLED, CANCELLED, and REJECTED intents identically on D1 & PG16
    loader = w5.DualEngineSnapshotLoader(snap_dir, pg_dsn)
    try:
        sqlite_conns, _ = loader.load()
        d1_rt = w5.DualEngineRuntime("d1", sqlite_transport=w5.LocalSqliteD1Transport(sqlite_conns, now_utc_str="2026-12-28 05:30:00"))
        pg_rt = w5.DualEngineRuntime("pg", pg_dsn=pg_dsn, pg_registry=w5.build_w5_pg_sql_registry(generated_registry_path=reg_path))
        rep_d1 = w5c.CassetteReplayer(cas, engine_label="d1")
        rep_pg = w5c.CassetteReplayer(cas, engine_label="pg")
        with rep_d1.active(allow_loopback=True), d1_rt.active():
            w5._run_controller_production_flows("2026-12-28", d1_rt, rep_d1, phases=("intraday",))
        with rep_pg.active(allow_loopback=True), pg_rt.active():
            w5._run_controller_production_flows("2026-12-28", pg_rt, rep_pg, phases=("intraday",))

        d1_statuses = {
            r[0] for r in sqlite_conns["execution"].execute("SELECT status FROM broker_execution_intents").fetchall()
        }
        with psycopg.connect(pg_dsn) as pg_conn:
            with pg_conn.cursor() as cur:
                cur.execute("SELECT status FROM execution.broker_execution_intents")
                pg_statuses = {r[0] for r in cur.fetchall()}
        assert d1_statuses == {"FILLED", "CANCELLED", "REJECTED"}
        assert pg_statuses == {"FILLED", "CANCELLED", "REJECTED"}
    finally:
        loader.close()


def test_w5_f12_chunked_diff_hash_fastpath_and_allowlist_cap_live(tmp_path: Path) -> None:
    """F12 + CR Minor #1: Verify chunked PK merge, untouched chunk SHA-256 fast-path, and max_diff_count cap."""
    import psycopg

    pg_dsn = _get_live_pg_dsn()
    snap_dir = tmp_path / "snap_f12"
    w5.seed_synthetic_trading_day_snapshot(snap_dir, "2026-12-28")

    # Seed 35 rows in core.stocks so chunk_size=10 exercises 4 distinct chunks
    ccon = sqlite3.connect(snap_dir / "core.sqlite")
    for idx in range(10, 42):
        ccon.execute(
            "INSERT INTO stocks (id, symbol, name, market, sector, in_current_watchlist) VALUES (?, ?, ?, 'TWSE', 'tech', 1)",
            (idx, f"{3000 + idx}", f"Stock{idx}"),
        )
    ccon.commit()
    ccon.close()

    loader = w5.DualEngineSnapshotLoader(snap_dir, pg_dsn, domains=("core",))
    try:
        conns, _ = loader.load()
        with psycopg.connect(pg_dsn) as pg_conn:
            # 1) Untouched identical table -> chunked SHA-256 fast-path across 4 chunks!
            res_hash = w5.compare_single_table(
                "core",
                "stocks",
                conns["core"],
                pg_conn,
                was_written=False,
                chunk_size=10,
            )
            assert res_hash.ok is True
            assert res_hash.comparison_strategy == "untouched_chunked_hash"
            assert res_hash.chunks_processed == 4
            assert res_hash.chunks_hashed_fastpath == 4
            assert res_hash.sqlite_row_count == 35 and res_hash.pg_row_count == 35

            # 2) Mutate 3 rows in PG (chunks #2 and #3) -> untouched hash fast-path catches exact column diffs!
            with pg_conn.cursor() as cur:
                cur.execute("UPDATE core.stocks SET sector = 'mutated' WHERE id IN (25, 26, 27)")
            pg_conn.commit()

            res_mut = w5.compare_single_table(
                "core",
                "stocks",
                conns["core"],
                pg_conn,
                was_written=False,
                chunk_size=10,
            )
            assert res_mut.ok is False
            assert res_mut.comparison_strategy == "untouched_chunked_hash"
            assert res_mut.chunks_hashed_fastpath < res_mut.chunks_processed
            sector_diffs = [d for d in res_mut.diffs if d.column == "sector"]
            assert len(sector_diffs) == 1 and sector_diffs[0].diff_count == 3

            # 3) CR Minor #1: allowlist with max_diff_count=1 MUST reject count=3, while max_diff_count=3 accepts!
            allow_small = w5._parse_explained_allowlist(
                [{"domain": "core", "table": "stocks", "column": "sector", "diff_code": sector_diffs[0].diff_code, "reason": "cap 1", "max_diff_count": 1, "signed_by": "claude"}]
            )
            res_cap_fail = w5.compare_single_table(
                "core", "stocks", conns["core"], pg_conn, was_written=True, chunk_size=10, explained_allowlist=allow_small
            )
            assert res_cap_fail.comparison_strategy == "pk_chunked_merge"
            assert res_cap_fail.ok is False
            assert any("allowlist_max_diff_count_exceeded:count=3:max=1" in d.reason for d in res_cap_fail.diffs)

            allow_ok = w5._parse_explained_allowlist(
                [{"domain": "core", "table": "stocks", "column": "sector", "diff_code": sector_diffs[0].diff_code, "reason": "cap 3", "max_diff_count": 3, "signed_by": "claude"}]
            )
            res_cap_ok = w5.compare_single_table(
                "core", "stocks", conns["core"], pg_conn, was_written=True, chunk_size=10, explained_allowlist=allow_ok
            )
            assert res_cap_ok.ok is True
    finally:
        loader.close()


# ---------------------------------------------------------------------------
# Patched r1 Safety-Latch & Regression Tests (Legacy Sample + All 4 Mutation RED Proofs)
# ---------------------------------------------------------------------------

def test_w5_full_4phase_e2e_parity_go_live(tmp_path: Path) -> None:
    """Patched r1 safety latch: hand-written legacy_sample has 0 diffs but MUST stay cutover_verdict=NO_GO."""
    pg_dsn = _get_live_pg_dsn()
    snap_dir = tmp_path / "snap_2026-12-28"
    cassette = w5.seed_synthetic_trading_day_snapshot(snap_dir, "2026-12-28")

    report = w5.run_single_day_e2e_parity(
        trade_date="2026-12-28",
        snapshot_dir=snap_dir,
        cassette=cassette,
        pg_dsn=pg_dsn,
        flow_mode="legacy_sample",
    )

    assert report["comparison_verdict"] == "GO", json.dumps(report["unexplained_diff_rows"], indent=2)
    assert report["unexplained_diff_count"] == 0
    assert report["unexplained_diff_rows"] == []
    assert report["kv_diffs"] == []
    # Equal rows from the hand-written sample must never read as "safe to cut over".
    assert report["cutover_verdict"] == "NO_GO"
    assert any(b.startswith("handwritten_sql_not_production:") for b in report["cutover_blockers"])
    assert any(b.startswith("production_flows_not_run:") for b in report["cutover_blockers"])
    assert "production_registry_missing" in report["cutover_blockers"] or report["coverage"]["production_registry_loaded"]
    md = w5.render_markdown_report(report)
    assert "paperEntryTasks.ts::runIntradayCheck" in md and w5.LOCAL_LATENCY_NOTE in md
    assert report["phases_executed"] == ["pre_market", "intraday", "post_market", "strategy_learning"]
    assert report["pre_market_deadline_check"]["passed"] is True
    assert report["pre_market_deadline_check"]["deadline_tw"] == "08:45"

    for phase in w5.PHASES:
        assert report["phase_latency"][phase]["d1_ms"] >= 0.0
        assert report["phase_latency"][phase]["pg_ms"] >= 0.0

    for dom in w5.ALL_DOMAINS:
        dom_rep = report["domains"][dom]
        assert dom_rep["comparison_verdict"] == "GO"
        assert dom_rep["cutover_verdict"] == "NO_GO"
        assert dom_rep["written_tables_compared"] >= 1
        assert dom_rep["unexplained_diff_count"] == 0

    step_ids = {s["step_id"] for s in report["unreplayable_steps"]}
    assert "telegram_line_notifications" in step_ids
    assert "live_shioaji_order_submission" in step_ids
    assert "live_modal_gpu_inference" in step_ids
    assert "live_r2_gcs_prod_writes" in step_ids

    assert report["cassette_stats"]["d1"]["broker_hits"] == report["cassette_stats"]["pg"]["broker_hits"] > 0
    assert report["cassette_stats"]["d1"]["modal_hits"] == report["cassette_stats"]["pg"]["modal_hits"] > 0


def test_w5_mutation_red_1_pg_sql_value_and_row_mutation_detected(tmp_path: Path) -> None:
    """Mandatory Mutation RED #1: Alter 1 PG SQL write -> exact table/column/diff_count caught, NO_GO, non-zero exit."""
    pg_dsn = _get_live_pg_dsn()
    snap_dir = tmp_path / "snap_mut1"
    cassette = w5.seed_synthetic_trading_day_snapshot(snap_dir, "2026-12-28")

    def _mutate_core_score(domain: str, pg_sql: str) -> str:
        if domain == "core" and "INSERT INTO core.daily_recommendations" in pg_sql:
            return pg_sql.replace(
                "VALUES ($1, $2, $3, $4, $5, $6, $7,",
                "VALUES ($1, $2, $3, $4, $5, $6, ($7::double precision + 0.25),",
            )
        return pg_sql

    report = w5.run_single_day_e2e_parity(
        trade_date="2026-12-28",
        snapshot_dir=snap_dir,
        cassette=cassette,
        pg_dsn=pg_dsn,
        pg_sql_mutator=_mutate_core_score,
        flow_mode="legacy_sample",
    )
    assert report["cutover_verdict"] == "NO_GO"
    assert report["domains"]["core"]["cutover_verdict"] == "NO_GO"
    assert report["domains"]["core"]["comparison_verdict"] == "NO_GO"
    assert report["domains"]["market"]["comparison_verdict"] == "GO"

    core_diffs = [
        d for d in report["unexplained_diff_rows"]
        if d["domain"] == "core" and d["table"] == "daily_recommendations" and d["column"] == "score"
    ]
    assert len(core_diffs) == 1
    assert core_diffs[0]["diff_count"] == 3
    assert core_diffs[0]["explained"] is False

    def _mutate_execution_shares(domain: str, pg_sql: str) -> str:
        if domain == "execution" and "INSERT INTO execution.broker_execution_intents" in pg_sql:
            return pg_sql.replace(
                "VALUES ($1, $2, $3, $4, $5, $6, 'RESERVED', $7, $8, $9,",
                "VALUES ($1, $2, $3, $4, $5, $6, 'RESERVED', $7, $8, ($9::bigint + 500),",
            )
        return pg_sql

    exec_report = w5.run_single_day_e2e_parity(
        trade_date="2026-12-28",
        snapshot_dir=snap_dir,
        cassette=cassette,
        pg_dsn=pg_dsn,
        pg_sql_mutator=_mutate_execution_shares,
        flow_mode="legacy_sample",
    )
    assert exec_report["cutover_verdict"] == "NO_GO"
    assert exec_report["domains"]["execution"]["comparison_verdict"] == "NO_GO"
    exec_diffs = [
        d for d in exec_report["unexplained_diff_rows"]
        if d["domain"] == "execution"
        and d["table"] == "broker_execution_intents"
        and d["column"] == "requested_shares"
    ]
    assert len(exec_diffs) == 1
    assert exec_diffs[0]["diff_count"] >= 1
    assert exec_diffs[0]["redacted"] is True

    cas_path = cassette.save(tmp_path / "cassette_mut.json")
    reg_entries = []
    for dom, direction, d1_sql, pg_sql, returns_id in w5._W5_SQL_PAIRS:
        reg_entries.append(
            {
                "domain": dom,
                "direction": direction,
                "d1_sql": d1_sql,
                **_loader_fields(d1_sql),
                "pg_sql": _mutate_core_score(dom, pg_sql),
                "returns_id": returns_id,
            }
        )
    mut_reg_path = tmp_path / "mutated_registry.json"
    mut_reg_path.write_text(json.dumps({"entries": reg_entries}), encoding="utf-8")

    reg_report = w5.run_single_day_e2e_parity(
        trade_date="2026-12-28",
        snapshot_dir=snap_dir,
        cassette=cassette,
        pg_dsn=pg_dsn,
        generated_registry_path=mut_reg_path,
        flow_mode="legacy_sample",
    )
    assert reg_report["domains"]["core"]["comparison_verdict"] == "NO_GO"
    assert reg_report["coverage"]["handwritten_statements_run"] == 0

    orig_pairs = w5._W5_SQL_PAIRS
    try:
        w5._W5_SQL_PAIRS = tuple(
            (dom, direction, d1_sql, _mutate_core_score(dom, pg_sql), returns_id)
            for dom, direction, d1_sql, pg_sql, returns_id in orig_pairs
        )
        rc = w5.main(
            [
                "--pg-dsn",
                pg_dsn,
                "--trade-date",
                "2026-12-28",
                "--snapshot-dir",
                str(snap_dir),
                "--cassette",
                str(cas_path),
                "--flow-mode",
                "legacy_sample",
                "--out-json",
                str(tmp_path / "mut_out.json"),
                "--out-md",
                str(tmp_path / "mut_out.md"),
            ]
        )
    finally:
        w5._W5_SQL_PAIRS = orig_pairs

    assert rc == 2
    saved_json = json.loads((tmp_path / "mut_out.json").read_text(encoding="utf-8"))
    assert saved_json["comparison_verdict"] == "NO_GO"


def test_w5_mutation_red_2_outbound_network_blocked_during_replay(tmp_path: Path) -> None:
    """Mandatory Mutation RED #2: Unrecorded external HTTP call during replay -> w5_outbound_network_blocked."""
    pg_dsn = _get_live_pg_dsn()
    snap_dir = tmp_path / "snap_net"
    cassette = w5.seed_synthetic_trading_day_snapshot(snap_dir, "2026-12-28")

    def _rogue_external_http(trade_date: str, runtime: Any, replayer: w5c.CassetteReplayer) -> None:
        del trade_date, runtime, replayer
        urllib.request.urlopen("https://api.cloudflare.com/client/v4/accounts/rogue/d1", timeout=1)

    with pytest.raises(w5c.OutboundNetworkBlockedError) as exc_info:
        w5.run_single_day_e2e_parity(
            trade_date="2026-12-28",
            snapshot_dir=snap_dir,
            cassette=cassette,
            pg_dsn=pg_dsn,
            phase_hooks={"intraday": _rogue_external_http},
            flow_mode="legacy_sample",
        )
    assert exc_info.value.code == "w5_outbound_network_blocked"


def test_w5_mutation_red_3_financial_redaction_zero_dollar_leakage(tmp_path: Path) -> None:
    """Mandatory Mutation RED #3: Sentinel dollar amount 987654.32 MUST NEVER appear in JSON/MD diff reports."""
    pg_dsn = _get_live_pg_dsn()
    snap_dir = tmp_path / "snap_redact"
    sentinel_cash = 987654.32
    cassette = w5.seed_synthetic_trading_day_snapshot(
        snap_dir,
        "2026-12-28",
        initial_cash=sentinel_cash,
    )

    def _mutate_paper_amounts(domain: str, pg_sql: str) -> str:
        if domain == "paper" and "UPDATE paper.paper_accounts SET cash = cash - $1" in pg_sql:
            return "UPDATE paper.paper_accounts SET cash = cash - ($1::double precision + 111.11) WHERE id = $2"
        return pg_sql

    report = w5.run_single_day_e2e_parity(
        trade_date="2026-12-28",
        snapshot_dir=snap_dir,
        cassette=cassette,
        pg_dsn=pg_dsn,
        pg_sql_mutator=_mutate_paper_amounts,
        flow_mode="legacy_sample",
    )
    assert report["cutover_verdict"] == "NO_GO"
    assert report["domains"]["paper"]["comparison_verdict"] == "NO_GO"

    paper_diff_tables = {(d["table"], d["column"]) for d in report["unexplained_diff_rows"] if d["domain"] == "paper"}
    assert ("paper_accounts", "cash") in paper_diff_tables
    assert ("paper_daily_snapshots", "cash") in paper_diff_tables
    assert ("paper_daily_snapshots", "total_value") in paper_diff_tables

    json_text = json.dumps(report, sort_keys=True)
    md_text = w5.render_markdown_report(report)

    for payload_name, text in (("JSON", json_text), ("Markdown", md_text)):
        assert "987654" not in text, f"Sentinel dollar amount leaked in {payload_name}!"
        assert "111.11" not in text, f"Mutated delta dollar amount leaked in {payload_name}!"
        assert "sv_test_982r2" not in text, f"Database name/DSN leaked in {payload_name}!"


def test_w5_mutation_red_4_safe_db_guard_live(tmp_path: Path) -> None:
    """Mandatory Mutation RED #4: Refuse non-sv_test_* DB name before any DDL."""
    pg_dsn = _get_live_pg_dsn()
    bad_dsn = re.sub(r"sv_test_\w+", "stockvision_prod", pg_dsn)
    snap_dir = tmp_path / "snap_guard"
    cassette = w5.seed_synthetic_trading_day_snapshot(snap_dir, "2026-12-28")

    with pytest.raises(pnp.UnsafeParityDatabaseError):
        w5.run_single_day_e2e_parity(
            trade_date="2026-12-28",
            snapshot_dir=snap_dir,
            cassette=cassette,
            pg_dsn=bad_dsn,
            flow_mode="legacy_sample",
        )


def test_w5_multi_day_3day_aggregation_and_cli_live(tmp_path: Path) -> None:
    """Multi-day legacy_sample workflow via CLI -> comparison GO, cutover NO_GO + JSON/MD receipts."""
    pg_dsn = _get_live_pg_dsn()
    snap_root = tmp_path / "snapshots"
    cas_root = tmp_path / "cassettes"
    days = ["2026-12-28", "2026-12-29", "2026-12-30"]

    for day in days:
        cas = w5.seed_synthetic_trading_day_snapshot(snap_root / day, day)
        cas.save(cas_root / f"{day}.json")

    out_json = tmp_path / "w5_3day_report.json"
    out_md = tmp_path / "w5_3day_report.md"

    rc = w5.main(
        [
            "--pg-dsn",
            pg_dsn,
            "--days",
            ",".join(days),
            "--snapshot-root",
            str(snap_root),
            "--cassette-root",
            str(cas_root),
            "--flow-mode",
            "legacy_sample",
            "--no-carry-forward",
            "--out-json",
            str(out_json),
            "--out-md",
            str(out_md),
        ]
    )
    assert rc == 2  # rows match, but legacy_sample cutover gate stays closed
    data = json.loads(out_json.read_text(encoding="utf-8"))
    md = out_md.read_text(encoding="utf-8")

    assert data["comparison_verdict"] == "GO"
    assert data["cutover_verdict"] == "NO_GO"
    assert data["days"] == days
    assert data["unexplained_diff_count"] == 0
    for dom in w5.ALL_DOMAINS:
        assert data["domain_rollup"][dom]["comparison_verdict"] == "GO"
        assert data["domain_rollup"][dom]["days_total"] == 3
    assert "2026-12-28" in md and "2026-12-29" in md and "2026-12-30" in md
    assert "sv_test_982r2" not in md


def test_w5_pre_market_deadline_budget_gate_flips_no_go_live(tmp_path: Path) -> None:
    """Pre-market 08:45 latency budget breach MUST flip cutover_verdict to NO_GO."""
    pg_dsn = _get_live_pg_dsn()
    snap_dir = tmp_path / "snap_budget"
    cassette = w5.seed_synthetic_trading_day_snapshot(snap_dir, "2026-12-28")

    report = w5.run_single_day_e2e_parity(
        trade_date="2026-12-28",
        snapshot_dir=snap_dir,
        cassette=cassette,
        pg_dsn=pg_dsn,
        pre_market_budget_ms=0.0001,
        flow_mode="legacy_sample",
    )
    assert report["pre_market_deadline_check"]["passed"] is False
    assert report["cutover_verdict"] == "NO_GO"


def test_w5_day_without_work_is_not_go_live(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Both engines doing nothing gives equal tables; that must be a blocker, not a pass."""
    pg_dsn = _get_live_pg_dsn()
    snap_dir = tmp_path / "snap_idle"
    cassette = w5.seed_synthetic_trading_day_snapshot(snap_dir, "2026-12-28")
    monkeypatch.setattr(w5, "PRODUCTION_FLOWS_NOT_RUN", ())
    monkeypatch.setattr(w5, "_phase_intraday", lambda *a, **k: {"filled_count": 0, "account_id": 1})

    report = w5.run_single_day_e2e_parity(
        trade_date="2026-12-28",
        snapshot_dir=snap_dir,
        cassette=cassette,
        pg_dsn=pg_dsn,
        flow_mode="legacy_sample",
    )
    assert report["unexplained_diff_count"] == 0
    assert report["cutover_verdict"] == "NO_GO"
    assert "phase_no_work:d1:intraday" in report["cutover_blockers"]
    assert "phase_no_work:pg:intraday" in report["cutover_blockers"]
    assert "domain_not_exercised:execution" in report["cutover_blockers"]
    assert "intraday" not in report["phases_executed"]


def test_w5_identical_old_rows_are_not_diffs_live(tmp_path: Path) -> None:
    """Rows already in the snapshot and byte-identical in PG are equal, whatever their text format."""
    pg_dsn = _get_live_pg_dsn()
    snap_dir = tmp_path / "snap_old"
    cassette = w5.seed_synthetic_trading_day_snapshot(snap_dir, "2026-12-28")
    con = sqlite3.connect(snap_dir / "ops.sqlite")
    con.execute(
        "INSERT INTO observability_events (event_id, date, severity, domain, source, status, title, summary, owner, evidence, created_at) "
        "VALUES ('old', '2026-12-24', 'ok', 'ops', 's', 'complete', 't', 's', 'o', 'not json', '2026-12-24T09:00:00+08:00')"
    )
    con.commit()
    con.close()
    report = w5.run_single_day_e2e_parity(
        trade_date="2026-12-28",
        snapshot_dir=snap_dir,
        cassette=cassette,
        pg_dsn=pg_dsn,
        flow_mode="legacy_sample",
    )
    assert report["unexplained_diff_rows"] == []


def test_w5_cli_failure_never_prints_amounts_live(tmp_path: Path, capfd: pytest.CaptureFixture[str]) -> None:
    """A PG load error quotes the bad cell; the CLI must keep it out of stdout, stderr and the receipt."""
    pg_dsn = _get_live_pg_dsn()
    snap_dir = tmp_path / "snap_bad"
    cas = w5.seed_synthetic_trading_day_snapshot(snap_dir, "2026-12-28").save(tmp_path / "c.json")
    con = sqlite3.connect(snap_dir / "paper.sqlite")
    con.execute("UPDATE paper_accounts SET cash = '987654.32x' WHERE id = 1")
    con.commit()
    con.close()
    out_json = tmp_path / "fail.json"
    rc = w5.main(
        [
            "--pg-dsn",
            pg_dsn,
            "--trade-date",
            "2026-12-28",
            "--snapshot-dir",
            str(snap_dir),
            "--cassette",
            str(cas),
            "--flow-mode",
            "legacy_sample",
            "--out-json",
            str(out_json),
        ]
    )
    out = capfd.readouterr()
    assert rc == 3
    receipt = json.loads(out_json.read_text(encoding="utf-8"))
    assert receipt["cutover_verdict"] == "NO_GO" and receipt["sqlstate"] == "22P02"
    for text in (out.out, out.err, json.dumps(receipt)):
        assert "987654" not in text


# ---------------------------------------------------------------------------
# CR r3 #11 (Real PR #980 LocalPgD1ProxyServer), #10 (Premarket GCS Replay),
# and SA D5 (08:45 Read-Only sv_trial_* Latency Probe) Live PG16 Tests
# ---------------------------------------------------------------------------

def test_w5_cr_r3_11_real_node_pg_proxy_handles_screener_live(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """CR r3 #11 proof + Mutation RED:
    1. Running W5 PG production mode MUST instantiate REAL `services.node_pg_proxy.LocalPgD1ProxyServer`
       and route `runBottomUpScreener` SQL through its HTTP D1-REST handler against live PG16.
    2. Bypassing `LocalPgD1ProxyServer` (missing proxy session or hitting W5LocalSupportServer)
       MUST fail RED.
    """
    from services import node_pg_proxy as prod_node_pg_proxy

    pg_dsn = _get_live_pg_dsn()
    snap_dir = tmp_path / "snap_proxy"
    cache_dir = tmp_path / "bundle_cache"
    cas = _seed_production_ready_day(snap_dir, "2026-12-28", bundle_cache=cache_dir)
    # Seed valid HMM regime state + adaptive params provenance so real `runBottomUpScreener`
    # passes its KV gates and executes SQL directly through real PR #980 `LocalPgD1ProxyServer`
    hmm_contract = "8b6542b50ea5c57c768e76bd517712e42579141cc1533169f2046cffce1a5e5f"
    cas.kv_snapshot["market_regime_state"] = json.dumps(
        {
            "schema_version": "market-regime-state-v1",
            "label": "bull",
            "run_date": "2026-12-28",
            "computed_at": "2026-12-28T07:00:00Z",
            "source": "hmm",
            "regime_evidence": {
                "hmm_provenance": {
                    "input_contract": hmm_contract,
                    "feature_date": "2026-12-28",
                    "input_checksum": "a" * 64,
                    "risk_quality_checksum": "b" * 64,
                    "model": {
                        "input_contract": hmm_contract,
                        "sha256": "c" * 64,
                        "generation": "1",
                    },
                }
            },
        }
    )
    cas.kv_snapshot["ml:adaptive_params"] = json.dumps(
        {
            "computed_at": "2026-12-28T07:00:00Z",
            "conf_delta": 0.0,
            "provenance": {"source": "controller_t1", "fallback": False},
        }
    )
    reg_path = _build_test_v1_registry_for_production_day(
        snap_dir, cas, "2026-12-28", pg_dsn, tmp_path / "proxy_reg.json", cache_dir
    )

    instantiated_servers: list[Any] = []
    handled_paths: list[str] = []
    orig_init = prod_node_pg_proxy.LocalPgD1ProxyServer.__init__
    orig_handle_post = prod_node_pg_proxy.LocalPgD1ProxyServer._handle_post

    def _spy_init(self: Any, *args: Any, **kwargs: Any) -> None:
        orig_init(self, *args, **kwargs)
        instantiated_servers.append(self)

    def _spy_handle_post(self: Any, handler: Any) -> None:
        handled_paths.append(str(handler.path))
        return orig_handle_post(self, handler)

    monkeypatch.setattr(prod_node_pg_proxy.LocalPgD1ProxyServer, "__init__", _spy_init)
    monkeypatch.setattr(prod_node_pg_proxy.LocalPgD1ProxyServer, "_handle_post", _spy_handle_post)

    report = w5.run_single_day_e2e_parity(
        trade_date="2026-12-28",
        snapshot_dir=snap_dir,
        cassette=cas,
        pg_dsn=pg_dsn,
        generated_registry_path=reg_path,
        flow_mode="production",
        allow_missing_http_fallback=True,
    )

    # Real PR #980 LocalPgD1ProxyServer was instantiated and served real screener SQL over 127.0.0.1
    assert len(instantiated_servers) == 1
    assert len(handled_paths) > 0, "Expected real LocalPgD1ProxyServer._handle_post to serve Node screener SQL"
    assert all("/client/v4/accounts/" in p and "/d1/database/" in p for p in handled_paths)
    proxy_meta = report["node_pg_proxy"]
    assert proxy_meta["active"] is True
    assert proxy_meta["proxy_class"] == "services.node_pg_proxy.LocalPgD1ProxyServer"
    assert isinstance(proxy_meta["port"], int) and proxy_meta["port"] > 0
    assert proxy_meta["sql_count"] > 0

    # Mutation RED: if NODE_D1_PROXY_URL is stripped (bypassing real LocalPgD1ProxyServer), Node runner FAILS RED
    orig_prepare = prod_node_pg_proxy.NodePgProxySession.prepare_child_env

    def _stripped_env(self: Any, base: Any) -> dict[str, str]:
        env = orig_prepare(self, base)
        env.pop(prod_node_pg_proxy.PROXY_URL_ENV, None)
        env.pop(prod_node_pg_proxy.ROUTING_JSON_ENV, None)
        return env

    monkeypatch.setattr(prod_node_pg_proxy.NodePgProxySession, "prepare_child_env", _stripped_env)
    with pytest.raises(RuntimeError, match="w5_node_pg_proxy_routing_missing"):
        w5.run_single_day_e2e_parity(
            trade_date="2026-12-28",
            snapshot_dir=snap_dir,
            cassette=cas,
            pg_dsn=pg_dsn,
            generated_registry_path=reg_path,
            flow_mode="production",
            allow_missing_http_fallback=True,
        )


def test_w5_cr_r3_10_premarket_pipeline_v2_gcs_replay_writes_daily_recommendations_live(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """CR r3 #10 proof: `run_pipeline_v2_from_premarket` reads sealed GCS artifacts from
    `ExternalCassette.gcs_objects` (isolated per engine) and writes `core.daily_recommendations`
    identically on D1 (SQLite) and PG16 with 0 unexplained diffs.
    """
    import types
    from services import d1_client as prod_d1_client

    pg_dsn = _get_live_pg_dsn()
    snap_dir = tmp_path / "snap_pm"
    cache_dir = tmp_path / "bundle_cache"
    cas = _seed_production_ready_day(snap_dir, "2026-12-28", bundle_cache=cache_dir)

    input_uri = "gs://sv-w5-replay-bucket/pipeline-v2/premarket/2026-12-27/runhash/morning-input.json"
    morning_input = {
        "receipt": {"run_date": "2026-12-27", "run_id": "w5-pm-run-1", "checksum": "abc"},
        "context": {"trade_date": "2026-12-28", "cutoff": "2026-12-28T00:25:00Z", "checksum": "def"},
    }
    cas.gcs_objects[input_uri] = json.dumps(morning_input)
    cas.metadata["premarket_input_gcs_uri"] = input_uri

    # Ensure google.cloud.storage shim is patchable even in minimal PG test venvs without google-cloud-storage
    gcs_mod = sys.modules.get("google.cloud.storage")
    if gcs_mod is None:
        try:
            from google.cloud import storage as gcs_mod  # type: ignore[import-not-found]
        except Exception:
            google_pkg = sys.modules.get("google") or types.ModuleType("google")
            cloud_pkg = sys.modules.get("google.cloud") or types.ModuleType("google.cloud")
            gcs_mod = types.ModuleType("google.cloud.storage")
            gcs_mod.Client = object  # type: ignore[attr-defined]
            cloud_pkg.storage = gcs_mod  # type: ignore[attr-defined]
            google_pkg.cloud = cloud_pkg  # type: ignore[attr-defined]
            monkeypatch.setitem(sys.modules, "google", google_pkg)
            monkeypatch.setitem(sys.modules, "google.cloud", cloud_pkg)
            monkeypatch.setitem(sys.modules, "google.cloud.storage", gcs_mod)

    observed_calls: list[dict[str, Any]] = []
    validate_calls: list[Any] = []
    rec_write_sql = (
        "INSERT INTO daily_recommendations "
        "(date, stock_id, symbol, name, rank, score, signal, confidence, reason, current_price) "
        "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?) "
        "ON CONFLICT(date, stock_id) DO UPDATE SET score=excluded.score, reason=excluded.reason"
    )

    pm_mod = types.ModuleType("services.premarket_pipeline")

    def _stub_validate(receipt: Any, context: Any, *, now: Any = None, read_holiday: Any = None) -> None:
        validate_calls.append(now)
        assert now is not None, "Expected W5 harness to pin historical premarket clock"

    pm_mod.validate_context = _stub_validate  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "services.premarket_pipeline", pm_mod)
    import services  # `from services import x` prefers the package attribute once the real module was imported

    monkeypatch.setattr(services, "premarket_pipeline", pm_mod, raising=False)

    async def _verified_premarket_run(uri: str) -> dict[str, Any]:
        # Prove GCS_BUCKET_NAME was wired and InMemoryGcsClient serves the recorded morning-input.json
        assert os.environ.get("GCS_BUCKET_NAME") == "sv-w5-replay-bucket"
        b = sys.modules["google.cloud.storage"].Client().bucket(os.environ["GCS_BUCKET_NAME"])
        loaded = json.loads(b.blob(uri.split("sv-w5-replay-bucket/", 1)[1]).download_as_bytes())
        assert loaded["context"]["trade_date"] == "2026-12-28"
        pm_mod.validate_context(loaded["receipt"], loaded["context"])
        # Prove real daily_recommendations write executes through production d1_client (routed to SQLite then PG16)
        prod_d1_client.execute(
            rec_write_sql,
            ["2026-12-28", 1, "2330", "TSMC", 1, 88.5, "BUY", 0.84, "w5_premarket_test", 1062.0],
            domain="core",
        )
        # Prove GCS write isolation between D1 and PG runs (each engine starts with a clean InMemoryGcsStore)
        pub_blob = b.blob("pipeline-v2/premarket/2026-12-27/runhash/serving-publication.json")
        pub_blob.upload_from_string('{"status":"published"}', if_generation_match=0)
        observed_calls.append({"uri": uri, "pub_exists": pub_blob.exists()})
        return {"status": "completed", "run_date": "2026-12-28"}

    async def _stub_run_v2(run_date: str = "", producer_run_id: str = "") -> dict[str, Any]:
        return {"status": "completed", "run_date": run_date}

    graphs_pkg = sys.modules.get("graphs") or types.ModuleType("graphs")
    dpv2_mod = types.ModuleType("graphs.daily_pipeline_v2")
    dpv2_mod.run_pipeline_v2_from_premarket = _verified_premarket_run  # type: ignore[attr-defined]
    dpv2_mod.run_pipeline_v2 = _stub_run_v2  # type: ignore[attr-defined]
    monkeypatch.setattr(graphs_pkg, "daily_pipeline_v2", dpv2_mod, raising=False)
    monkeypatch.setitem(sys.modules, "graphs", graphs_pkg)
    monkeypatch.setitem(sys.modules, "graphs.daily_pipeline_v2", dpv2_mod)

    reg_path = _build_test_v1_registry_for_production_day(
        snap_dir, cas, "2026-12-28", pg_dsn, tmp_path / "pm_reg.json", cache_dir
    )
    # Ensure the daily_recommendations UPSERT is present in the test v1 registry
    reg_payload = json.loads(reg_path.read_text(encoding="utf-8"))
    rec_sha8 = w5b.sql_sha8(rec_write_sql)
    if not any(e.get("domain") == "core" and e.get("d1_sha8") == rec_sha8 for e in reg_payload["static"]):
        reg_payload["static"].append(
            {
                "domain": "core",
                "d1_sha8": rec_sha8,
                "expected_params": 10,
                "direction": "write",
                "d1_sql": rec_write_sql,
                "pg_sql": (
                    'INSERT INTO "core"."daily_recommendations" '
                    "(date, stock_id, symbol, name, rank, score, signal, confidence, reason, current_price) "
                    "VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10) "
                    "ON CONFLICT(date, stock_id) DO UPDATE SET score=EXCLUDED.score, reason=EXCLUDED.reason"
                ),
                "returns_id": False,
            }
        )
        reg_path.write_text(json.dumps(reg_payload, indent=2), encoding="utf-8")
    # Reset spy counters from registry-discovery pass before the actual parity run
    observed_calls.clear()
    validate_calls.clear()

    report = w5.run_single_day_e2e_parity(
        trade_date="2026-12-28",
        snapshot_dir=snap_dir,
        cassette=cas,
        pg_dsn=pg_dsn,
        generated_registry_path=reg_path,
        flow_mode="production",
        allow_missing_http_fallback=True,
    )
    pm_all = [s for s in report["coverage"]["executed_functions"] if "run_pipeline_v2" in s["function"]]
    assert len(observed_calls) == 2, pm_all  # Ran once on D1 and once on PG16 with isolated GCS stores
    assert len(validate_calls) == 2  # Premarket clock pinned on both D1 and PG16
    pm_steps = [
        s for s in report["coverage"]["executed_functions"]
        if s["function"] == "ml-controller/graphs/daily_pipeline_v2.py::run_pipeline_v2_from_premarket"
    ]
    assert len(pm_steps) == 1 and pm_steps[0]["status"] == "ok" and pm_steps[0]["writes"] >= 1
    assert report["domains"]["core"]["comparison_verdict"] == "GO"
    assert report["domains"]["core"]["unexplained_diff_count"] == 0


def test_w5_sa_d5_premarket_latency_only_sv_trial_readonly_live(tmp_path: Path) -> None:
    """SA Decision D3/D5: `--premarket-latency-only` connects strictly read-only to loopback `sv_trial_*`,
    emits `target="trial"` + `trial_db_name` + `represents_production_latency=True`, and rejects `sv_test_*`."""
    import urllib.parse
    import psycopg

    base_dsn = _get_live_pg_dsn()
    parsed = urllib.parse.urlsplit(base_dsn)
    trial_db = "sv_trial_w5_982r4"
    admin_dsn = urllib.parse.urlunsplit((parsed.scheme, parsed.netloc, "/postgres", "", ""))
    trial_dsn = urllib.parse.urlunsplit((parsed.scheme, parsed.netloc, f"/{trial_db}", "", ""))

    with psycopg.connect(admin_dsn, autocommit=True) as admin_conn:
        admin_conn.execute(f'DROP DATABASE IF EXISTS "{trial_db}"')
        admin_conn.execute(f'CREATE DATABASE "{trial_db}" TEMPLATE template0 LC_COLLATE \'C\' LC_CTYPE \'C\'')

    try:
        # Bootstrap minimal 6-domain tables in sv_trial_w5_982r4 so all 7 read-only probes succeed
        with psycopg.connect(trial_dsn) as tconn:
            with tconn.cursor() as cur:
                for dom in w5.CUTOVER_DOMAINS:
                    cur.execute(f'CREATE SCHEMA IF NOT EXISTS "{dom}"')
                cur.execute("CREATE TABLE core.stocks (id INTEGER PRIMARY KEY)")
                cur.execute("CREATE TABLE core.daily_recommendations (id INTEGER PRIMARY KEY, date TEXT)")
                cur.execute("CREATE TABLE market.stock_prices (id INTEGER PRIMARY KEY, date TEXT)")
                cur.execute("CREATE TABLE paper.paper_accounts (id INTEGER PRIMARY KEY)")
                cur.execute("CREATE TABLE execution.broker_execution_intents (id TEXT PRIMARY KEY)")
                cur.execute("CREATE TABLE ops.canonical_run_heads (logical_run_key TEXT PRIMARY KEY)")
                cur.execute("CREATE TABLE research.research_trial_runs_v1 (id INTEGER PRIMARY KEY)")
            tconn.commit()

        out_lat = tmp_path / "premarket_0845_latency.json"
        rc = w5.main(
            [
                "--premarket-latency-only",
                "--pg-dsn",
                trial_dsn,
                "--trade-date",
                "2027-01-02",
                "--out-latency-receipt",
                str(out_lat),
            ]
        )
        # Seven COUNT(*) alone prove nothing about the pre-market run
        assert rc == 2
        assert json.loads(out_lat.read_text(encoding="utf-8"))["represents_production_latency"] is False

        replay = tmp_path / "w5_3day_full.json"
        replay.write_text(
            json.dumps(
                {
                    "per_day": [
                        {
                            "coverage": {"executed_functions": [{"phase": "pre_market", "statements": 400}]},
                            "pre_market_deadline_check": {"pg_ms": 1000.0},
                        }
                    ]
                }
            ),
            encoding="utf-8",
        )
        latency_args = ["--premarket-latency-only", "--pg-dsn", trial_dsn, "--replay-report", str(replay), "--out-latency-receipt", str(out_lat)]
        assert w5.main([*latency_args, "--pre-market-budget-ms", "500"]) == 2  # the projection can fail
        rc = w5.main(latency_args)
        assert rc == 0
        receipt = json.loads(out_lat.read_text(encoding="utf-8"))
        assert receipt["verdict"] == "GO"
        assert receipt["target"] == "trial"
        assert receipt["receipt"]["target"] == "trial"
        assert receipt["trial_db_name"] == trial_db
        assert receipt["read_only_verified"] is True
        assert receipt["represents_production_latency"] is True
        assert receipt["schema_version"] == "stockvision-p5-premarket-latency-v1" and receipt["database_name"] == trial_db
        assert receipt["deadline_met"] is True and receipt["projected_finish_tw"] <= receipt["deadline_tw"] == "08:45"
        assert receipt["replayed_pre_market_statements"] == 400 and receipt["projected_ms"] > 1000.0
        assert len(receipt["probes"]) == len(w5.PREMARKET_LATENCY_PROBES)
        assert all(p["status"] == "ok" for p in receipt["probes"])

        # Rejects sv_test_* DB (must be sv_trial_* only!)
        rc_bad = w5.main(["--premarket-latency-only", "--pg-dsn", base_dsn])
        assert rc_bad == 3
    finally:
        with psycopg.connect(admin_dsn, autocommit=True) as admin_conn:
            admin_conn.execute(
                "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = %s AND pid <> pg_backend_pid()",
                (trial_db,),
            )
            admin_conn.execute(f'DROP DATABASE IF EXISTS "{trial_db}"')
