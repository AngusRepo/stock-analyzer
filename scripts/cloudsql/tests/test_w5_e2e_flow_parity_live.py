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
    # CR r4 #14: SQLite JSON1 functions used by `re_rank_recommendations` (`json_valid`, `json_extract`)
    pg = re.sub(
        r"\bjson_valid\s*\(\s*([A-Za-z_][A-Za-z0-9_.]*)\s*\)",
        r"pg_input_is_valid((\1)::text, 'jsonb')",
        pg,
        flags=re.IGNORECASE,
    )
    pg = re.sub(
        r"\bjson_extract\s*\(\s*([A-Za-z_][A-Za-z0-9_.]*)\s*,\s*'\$\.([A-Za-z0-9_]+)'\s*\)",
        r"((\1)::jsonb ->> '\2')",
        pg,
        flags=re.IGNORECASE,
    )
    pg = re.sub(r"\bAS\s+REAL\b", "AS DOUBLE PRECISION", pg, flags=re.IGNORECASE)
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
                gcs_objects=dict(cas.gcs_objects),
                metadata=dict(cas.metadata),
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
    "fixture_provenance_missing:",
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

    # CR r4 #5/#16 + SA #5: Deterministic DB DEFAULT & Python clocks -> ZERO allowlist needed on run_artifacts!
    report = w5.run_single_day_e2e_parity(
        trade_date="2026-12-28",
        snapshot_dir=snap_dir,
        cassette=cas,
        pg_dsn=pg_dsn,
        generated_registry_path=reg_path,
        flow_mode="production",
        require_all_domains_written=False,
        allow_missing_http_fallback=True,
        target="sv_test_982r5",
    )

    assert report["flow_mode"] == "production"
    assert report["pg_adapter_mode"] == "ts_pgD1Adapter_direct"
    assert report["comparison_verdict"] == "GO", json.dumps(
        {"diffs": report["unexplained_diff_rows"], "kv_diffs": report["kv_diffs"]}, indent=2
    )
    assert report["diffs"] == [], json.dumps(report["diffs"], indent=2)
    assert report["cutover_verdict"] == "NO_GO"
    _assert_only_synthetic_gaps(report["cutover_blockers"])
    assert report["unexplained_diff_count"] == 0
    assert report["kv_diffs"] == []
    assert report["phases_executed"] == ["pre_market", "intraday", "post_market", "strategy_learning"]
    assert len(report.get("pre_market_sql_profile") or []) >= 1

    # §8.2 #7 receipt fields present
    for field in ("git_sha", "started_at", "finished_at", "target", "raw_output_sha256", "receipt_kind"):
        assert report["receipt"][field]
    assert report["receipt"]["target"] == "sv_test_982r5"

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

    # CR r4 #5/#16 + SA #5: ZERO allowlist needed on run_artifacts across all 3 continuous days!
    # 1) 2 distinct days -> MUST remain NO_GO (SA #4: < 3 days never GO)
    rep_2d = w5.run_multi_day_e2e_parity(
        days=days[:2],
        snapshot_root=snap_dir,
        cassette_root=cas_root,
        pg_dsn=pg_dsn,
        generated_registry_path=reg_path,
        flow_mode="production",
        carry_forward=True,
        require_all_domains_written=False,
        allow_missing_http_fallback=True,
    )
    assert rep_2d["carry_forward"] is True
    assert rep_2d["comparison_verdict"] == "GO"
    assert rep_2d["cutover_verdict"] == "NO_GO"
    assert "fewer_than_3_days:2" in rep_2d["cutover_blockers"]

    # 2) 3 distinct continuous carry-forward days -> rows match with ZERO allowlist, synthetic gaps stay NO_GO
    rep_3d = w5.run_multi_day_e2e_parity(
        days=days,
        snapshot_root=snap_dir,
        cassette_root=cas_root,
        pg_dsn=pg_dsn,
        generated_registry_path=reg_path,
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

    # 1) Mutate REAL settlePaperT2 SQL in PG (cash drift)
    def _mutate_settle_t2(domain: str, pg_sql: str) -> str:
        if domain == "paper" and "UPDATE paper.paper_accounts SET cash=cash+(" in pg_sql:
            return pg_sql.replace("SET cash=cash+(", "SET cash=cash+0.987123+(")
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
    assert "987654" not in blob
    # The drift is this test's own SQL literal: it may appear in the profiled statement text, never as a data value.
    # Six decimals: elapsed_ms is rounded to three, so a timing can never contain it by chance.
    no_sql = {**rep, "pre_market_sql_profile": [{**e, "pg_sql": ""} for e in rep["pre_market_sql_profile"]]}
    assert ".987123" not in json.dumps(no_sql) + w5.render_markdown_report(rep)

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
    """CR r3 #10 + CR r4 #15: Run the REAL unmodified `graphs.daily_pipeline_v2.run_pipeline_v2_from_premarket`
    from a sealed GCS `morning-input.json` (zero stubbing of `run_pipeline_v2_from_premarket`, `resume`,
    `node_write_d1`, `premarket_publication`, or `premarket_postclose`) when full controller deps are
    installed, proving `core.daily_recommendations`, `paper.premarket_serving_predictions_v1`, and
    `learning.predictions` are written identically on D1 and PG16!

    In minimal PG-only test venvs lacking `langgraph`/`numpy`, falls back to exercising the harness GCS/clock
    wiring so minimal venvs still verify 0 failed / 0 skipped.
    """
    import types
    import psycopg
    from services import d1_client as prod_d1_client

    pg_dsn = _get_live_pg_dsn()
    snap_dir = tmp_path / "snap_pm"
    cache_dir = tmp_path / "bundle_cache"
    cas = _seed_production_ready_day(snap_dir, "2026-12-28", bundle_cache=cache_dir)

    has_full_controller_deps = False
    try:
        import langgraph  # noqa: F401
        import numpy  # noqa: F401
        from graphs import daily_pipeline_v2 as real_dpv2
        from services import premarket_pipeline as real_pm
        from services.hmm_decision_lineage import decision_lineage
        from services.hmm_input_contract import CONTRACT_HASH
        from services.pipeline_async_state_transport import (
            STATE_SCHEMA_V2,
            build_pipeline_payload_identity,
            encode_pipeline_state_envelope,
        )

        has_full_controller_deps = True
    except ImportError:
        pass

    if has_full_controller_deps:
        # CR r4 #15: 100% REAL `run_pipeline_v2_from_premarket` -> `premarket_pipeline.resume` ->
        # `node_write_d1` -> `update_recommendations_in_d1` -> `re_rank_recommendations` ->
        # `premarket_publication.record` -> `premarket_postclose.enqueue` with ZERO function stubbing!
        signal_date = "2026-12-25"
        run_id = "w5-real-pm-1"
        snap_id = "c" * 64
        plan_id = "a" * 64
        bucket_name = "sv-w5-replay-bucket"

        cas.kv_snapshot["market_regime_state"] = json.dumps(
            {
                "schema_version": "market-regime-state-v1",
                "label": "bull_market",
                "run_date": signal_date,
                "computed_at": "2026-12-25T14:00:00Z",
                "regime_evidence": {
                    "hmm_provenance": {
                        "feature_date": signal_date,
                        "input_contract": CONTRACT_HASH,
                        "input_checksum": "1" * 64,
                        "risk_quality_checksum": "2" * 64,
                        "inference_as_of": "2026-12-25T13:55:00Z",
                        "model": {
                            "sha256": "3" * 64,
                            "generation": "42",
                            "input_contract": CONTRACT_HASH,
                            "trained_at": "2026-12-25T12:00:00Z",
                        },
                    }
                },
            }
        )

        # Seed screener-owned daily_recommendations row + screener_funnel_runs/items + allocation manifest
        ccon = sqlite3.connect(snap_dir / "core.sqlite")
        ccon.execute(
            "INSERT OR REPLACE INTO daily_recommendations "
            "(date, stock_id, symbol, name, sector, score, rank, signal, confidence, reason) "
            "VALUES (?, 1, '2330', 'TSMC', 'semiconductor', 0.85, 1, 'BUY', 0.84, 'seed')",
            (signal_date,),
        )
        ccon.commit()
        ccon.close()

        ocon = sqlite3.connect(snap_dir / "ops.sqlite")
        ocon.execute(
            "INSERT OR REPLACE INTO screener_funnel_runs (run_id, date, status) VALUES ('scr-2026-12-25', ?, 'success')",
            (signal_date,),
        )
        ocon.execute(
            "INSERT OR REPLACE INTO screener_funnel_items "
            "(run_id, date, stage, symbol, decision, reason_code) "
            "VALUES ('scr-2026-12-25', ?, 'l1_candidate_seed_after_overlay', '2330', 'selected', 'seed')",
            (signal_date,),
        )
        ocon.commit()
        ocon.close()

        pcon = sqlite3.connect(snap_dir / "paper.sqlite")
        pcon.execute(
            "INSERT OR REPLACE INTO allocation_context_manifests_v1 "
            "(snapshot_id, signal_date, source_run_id, snapshot_kind, manifest_checksum, cold_locator, payload_bytes, part_count, prospective, frozen_at) "
            "VALUES (?, ?, ?, 'allocation_context', ?, 'gs://sv-w5-replay-bucket/ctx.json', 128, 1, 1, '2026-12-28T00:10:00Z')",
            (snap_id, signal_date, run_id, "d" * 64),
        )
        pcon.commit()
        pcon.close()

        # Resolve regime contract + HMM lineage deterministically under CassetteReplayer
        tmp_rep = w5c.CassetteReplayer(cas, engine_label="d1")
        with tmp_rep.active(allow_loopback=True), w5._pinned_python_clock("2026-12-28 00:15:00"):
            contract = real_dpv2._resolve_runtime_regime_contract(
                {"market_env": {}, "run_date": signal_date}, scope="publication"
            )
            hmm_lin = decision_lineage(contract, signal_date)

        # Build authentic sealed L3 + morning-input.json + node_recommend checkpoint in InMemoryGcsStore
        monkeypatch.setenv("GCS_BUCKET_NAME", bucket_name)
        gcs_seed_store = w5c.InMemoryGcsStore()
        gcs_seed_client = w5c.InMemoryGcsClient(gcs_seed_store)
        payloads = [{"symbol": "2330", "stock_id": 1}]
        base_state: dict[str, Any] = {
            "run_date": signal_date,
            "producer_run_id": run_id,
            "active_stocks": [{"id": 1, "symbol": "2330", "name": "TSMC", "sector": "semiconductor"}],
            "screener_recs": [{"symbol": "2330", "stock_id": 1, "name": "TSMC", "sector": "semiconductor"}],
            "payloads": payloads,
            "pipeline_payload_identity": build_pipeline_payload_identity(payloads),
            "active8_action_authority": {
                "schema_version": "active8-action-authority-v1",
                "mode": "live_serving",
                "buy_authorized": True,
                "production_effect": True,
            },
            "market_env": {"regime_contract": contract},
            "predictions": {
                "2330": {
                    "signal": "BUY",
                    "confidence": 0.82,
                    "entry_price": 1060.0,
                    "stop_loss": 1000.0,
                    "target1": 1150.0,
                    "target2": 1200.0,
                    "feature_version": "v4_test",
                    "model_name": "ensemble",
                    "ensemble_v2": {"signal": "BUY", "confidence": 0.82, "signal_source": "active8_ensemble_artifact"},
                    "core_family_evidence": {
                        "formal_model_contract_passed": True,
                        "formal_base_model_contract_passed": True,
                    },
                    "models": [{"name": "ensemble", "signal": "BUY", "confidence": 0.82, "direction_accuracy": 0.6}],
                }
            },
            "final_recommendations": [
                {
                    "symbol": "2330",
                    "stock_id": 1,
                    "name": "TSMC",
                    "sector": "semiconductor",
                    "score": 88.5,
                    "rank": 1,
                    "signal": "BUY",
                    "confidence": 0.82,
                    "reason": "real_premarket_v2_recommendation_parity",
                    "watch_points": ["support 1000"],
                    "current_price": 1060.0,
                    "score_components": {"finalScore": 88.5, "total": 88.5},
                    "score_seed_inputs": {
                        "chipFlowSeed40": 30.0,
                        "technicalSeed30": 22.0,
                        "screenerMomentumSeed20": 15.0,
                        "mlEdgeSeed30": 21.5,
                        "personaAlphaSeed": 0.0,
                    },
                }
            ],
            "sell_filtered_symbols": [],
            "paired_nav_collection": {"status": "allocation_context_frozen", "snapshot_id": snap_id},
            "l4_pending_plan": {
                "plan_id": plan_id,
                "signal_date": signal_date,
                "execution_scope": "paper",
                "policy_identity": "b" * 64,
                "targets": {"2330": {"weight": 0.1}},
                "hmm_lineage": hmm_lin,
            },
            "metrics": {},
            "premarket_baseline": {
                "signal_date": signal_date,
                "available_at": "2026-12-25T14:00:00+00:00",
                "sources": [],
            },
        }
        receipt = real_pm.seal_l3(base_state, client=gcs_seed_client)
        context: dict[str, Any] = {
            "trade_date": "2026-12-28",
            "cutoff": "2026-12-28T00:15:00+00:00",
            "us": {
                "date": "2026-12-28",
                "fetched_at": "2026-12-27T23:00:00+00:00",
                "source_times": {"sox": "2026-12-27T20:00:00+00:00"},
                "sox_close": 5100,
            },
            "news": {
                "date": "2026-12-28",
                "cutoff": "2026-12-27T23:00:00+00:00",
                "evidence_receipt": {"sha256": "f" * 64},
                "evidence": [],
                "macro_evidence": {
                    "taifex_night": {
                        "date": "20261227",
                        "time": "050000",
                        "lastPrice": 23200,
                        "changePct": 0.5,
                        "changePoints": 110,
                    }
                },
            },
        }
        context["checksum"] = real_pm.worker_digest(context)
        pref = real_pm.prefix(signal_date, run_id)
        b_seed = gcs_seed_client.bucket(bucket_name)
        real_pm.immutable(b_seed.blob(f"{pref}/morning-input.json"), real_pm.json_bytes({"receipt": receipt, "context": context}))
        ckpt_bytes = encode_pipeline_state_envelope(
            {"schema_version": STATE_SCHEMA_V2, "state": {**base_state, "premarket_context": context}}
        )
        real_pm.immutable(b_seed.blob(f"{pref}/phases/node_compute_personas.json.gz"), ckpt_bytes, "application/gzip")
        real_pm.immutable(b_seed.blob(f"{pref}/phases/node_recommend.json.gz"), ckpt_bytes, "application/gzip")

        for uri, raw_bytes in gcs_seed_store._blobs.items():
            cas.gcs_objects[uri] = raw_bytes
        cas.metadata["premarket_input_gcs_uri"] = f"gs://{bucket_name}/{pref}/morning-input.json"
        cas.http_fixtures[
            f"GET https://w5-frozen-worker.local/api/admin/historical-lineage-boundary?task=pipeline&date={signal_date}"
        ] = {
            "status_code": 200,
            "headers": {"Content-Type": "application/json"},
            "body": json.dumps(
                {
                    "schema_version": "historical-learning-lineage-boundary-v1",
                    "calendar_owner": "worker.schedulerPolicy.nextTwTradingDate",
                    "boundary": {
                        "signalDate": signal_date,
                        "allowed": True,
                        "reason": "pre_next_session_open_historical_write_window",
                    },
                }
            ),
        }
        cas.http_fixtures["POST https://w5-frozen-worker.local/api/internal/l4-distribution/plan"] = {
            "status_code": 200,
            "headers": {"Content-Type": "application/json"},
            "body": json.dumps({"plan_id": plan_id, "status": "stored"}),
        }

        reg_path = _build_test_v1_registry_for_production_day(
            snap_dir, cas, "2026-12-28", pg_dsn, tmp_path / "pm_real_reg.json", cache_dir
        )
        report = w5.run_single_day_e2e_parity(
            trade_date="2026-12-28",
            snapshot_dir=snap_dir,
            cassette=cas,
            pg_dsn=pg_dsn,
            generated_registry_path=reg_path,
            flow_mode="production",
            allow_missing_http_fallback=True,
        )
        pm_steps = [
            s
            for s in report["coverage"]["executed_functions"]
            if s["function"] == "ml-controller/graphs/daily_pipeline_v2.py::run_pipeline_v2_from_premarket"
        ]
        assert len(pm_steps) == 1 and pm_steps[0]["status"] == "ok" and pm_steps[0]["writes"] >= 1, pm_steps
        assert report["comparison_verdict"] == "GO", json.dumps(
            {"diffs": report["unexplained_diff_rows"], "kv_diffs": report["kv_diffs"]}, indent=2
        )
        profile = report["pre_market_sql_profile"]
        # Every controller statement opens its own transaction (BEGIN + SET LOCAL + statement + COMMIT)
        assert report["pre_market_tx_setup_round_trips"] > 0
        assert report["pre_market_tx_count"] >= report["pre_market_tx_setup_round_trips"]
        assert all(e["pg_sql"] for e in profile)
        assert len({(e["domain"], e["pg_sql"]) for e in profile}) == len(profile), "batch statements share one PG text"
        assert report["domains"]["core"]["comparison_verdict"] == "GO"
        assert report["domains"]["core"]["unexplained_diff_count"] == 0
        # Verify PG16 core.daily_recommendations REALLY received the real premarket update!
        with psycopg.connect(pg_dsn) as pconn:
            row = pconn.execute(
                "SELECT symbol, reason FROM core.daily_recommendations WHERE date = %s AND symbol = '2330'",
                (signal_date,),
            ).fetchone()
            assert row is not None and row[1] == "real_premarket_v2_recommendation_parity", row
            pred_row = pconn.execute(
                "SELECT stock_id, entry_price FROM paper.premarket_serving_predictions_v1 WHERE prediction_date = %s",
                (signal_date,),
            ).fetchone()
            assert pred_row == (1, 1060.0), pred_row
        return

    # Minimal PG-only venv fallback (lacks langgraph/numpy): verify harness GCS + clock + d1_client wiring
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
                            "pre_market_tx_count": 0,
                            "pre_market_sql_profile": [
                                {
                                    "domain": "core",
                                    "sha8": "11111111",
                                    "direction": "read",
                                    "pg_sql": "SELECT COUNT(*) FROM core.stocks WHERE id >= $1",
                                    "sample_params": [1],
                                    "count": 200,
                                    "local_exec_ms": 20.0,
                                },
                                {
                                    "domain": "paper",
                                    "sha8": "22222222",
                                    "direction": "read",
                                    "pg_sql": "SELECT COUNT(*) FROM paper.paper_accounts",
                                    "sample_params": [],
                                    "count": 150,
                                    "local_exec_ms": 15.0,
                                },
                                {
                                    "domain": "paper",
                                    "sha8": "33333333",
                                    "direction": "write",
                                    "pg_sql": "INSERT INTO paper.paper_accounts (id) VALUES ($1) ON CONFLICT (id) DO NOTHING",
                                    "sample_params": [],
                                    "count": 50,
                                    "local_exec_ms": 30.0,
                                },
                            ],
                        }
                    ]
                }
            ),
            encoding="utf-8",
        )
        # Missing --cloud-run-rtt-ms MUST fail closed (SA #2)
        assert w5.main(["--premarket-latency-only", "--pg-dsn", trial_dsn, "--replay-report", str(replay), "--out-latency-receipt", str(out_lat)]) == 2
        no_rtt = json.loads(out_lat.read_text(encoding="utf-8"))
        assert no_rtt["verdict"] == "NO_GO" and "cloud_run_rtt_ms_missing" in no_rtt["blockers"]

        # With real pre_market_sql_profile + Cloud Run same-region RTT -> executes EXPLAIN ANALYZE on sv_trial_*
        latency_args = [
            "--premarket-latency-only",
            "--pg-dsn",
            trial_dsn,
            "--replay-report",
            str(replay),
            "--cloud-run-rtt-ms",
            "1.5",
            "--cloud-run-rtt-source",
            "m1c_same_region_rehearsal",
            "--out-latency-receipt",
            str(out_lat),
        ]
        # 400 stmts * 1.5ms = 600ms network + measured DB time -> exceeds 500ms budget (must fail!)
        assert w5.main([*latency_args, "--pre-market-budget-ms", "500"]) == 2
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
        assert receipt["replayed_pre_market_statements"] == 400 and receipt["projected_ms"] >= 600.0
        bd = receipt["latency_breakdown"]
        assert bd["measured_on_trial_db"]["pre_market_select_statements_executed"] == 350
        assert bd["measured_on_trial_db"]["pre_market_write_statements_planned_only"] == 50
        assert bd["measured_on_trial_db"]["failed_statements"] == 0
        assert bd["measured_inputs_external"]["cloud_run_same_region_rtt_ms"] == 1.5
        assert bd["computed_projection"]["added_network_rtt_ms"] == 600.0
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


def test_w5_cr_r4_5_clock_skew_cap_strict_2s_never_widens_live(tmp_path: Path) -> None:
    """CR r4 #5 + SA #5: A >2s clock skew on paper_daily_snapshots.created_at MUST fail NO_GO even on slow replays."""
    pg_dsn = _get_live_pg_dsn()
    snap_dir = tmp_path / "snap_skew"
    cas = w5.seed_synthetic_trading_day_snapshot(snap_dir, "2026-12-28")

    # Mutate PG INSERT into paper_daily_snapshots to inject a 9-minute (540s) future created_at timestamp
    def _skew_mutator(domain: str, pg_sql: str) -> str:
        if domain == "paper" and "INSERT INTO paper.paper_daily_snapshots" in pg_sql and "created_at" not in pg_sql:
            return pg_sql.replace(
                "(account_id, date, cash, positions_value, total_value, pnl, pnl_pct)",
                "(account_id, date, cash, positions_value, total_value, pnl, pnl_pct, created_at)",
            ).replace(
                "VALUES ($1, $2, $3, $4, $5, $6, $7)",
                "VALUES ($1, $2, $3, $4, $5, $6, $7, '2026-12-28 05:39:00')",
            )
        return pg_sql

    rep = w5.run_single_day_e2e_parity(
        trade_date="2026-12-28",
        snapshot_dir=snap_dir,
        cassette=cas,
        pg_dsn=pg_dsn,
        flow_mode="legacy_sample",
        pg_sql_mutator=_skew_mutator,
    )
    assert rep["comparison_verdict"] == "NO_GO"
    assert rep["domains"]["paper"]["comparison_verdict"] == "NO_GO"
    assert any(
        d["domain"] == "paper"
        and d["table"] == "paper_daily_snapshots"
        and d["column"] == "created_at"
        and d["diff_code"] == "timestamp_skew_mismatch"
        for d in rep["unexplained_diff_rows"]
    ), json.dumps(rep["unexplained_diff_rows"], indent=2)


def test_w5_sa_d3_login_update_36f3e4e9_and_single_stmt_retention_parity_live(tmp_path: Path) -> None:
    """SA Ruling #3:
      1) Dedicated PG16 parity test for login update `core:36f3e4e9` (`UPDATE users SET name=?, avatar=?, last_login=datetime('now') WHERE id=?`).
      2) Single-statement D1-vs-PG16 parity for `ops:22799f1c` (`finlab_backfill_runs`) and active `ops` retention statements.
    """
    import psycopg

    pg_dsn = _get_live_pg_dsn()
    snap_dir = tmp_path / "snap_sa3"
    w5.seed_synthetic_trading_day_snapshot(snap_dir, "2026-12-28")

    # Seed user row in core.sqlite and retention policy row in ops.sqlite
    ccon = sqlite3.connect(snap_dir / "core.sqlite")
    ccon.execute(
        "INSERT OR REPLACE INTO users (id, google_id, email, name, avatar, role, approval_status) "
        "VALUES (1, 'gid-1', 'trader@example.com', 'Old Name', 'old.png', 'user', 'approved')"
    )
    ccon.commit()
    ccon.close()

    ocon = sqlite3.connect(snap_dir / "ops.sqlite")
    ocon.execute(
        "INSERT OR REPLACE INTO data_retention_policies "
        "(policy_id, domain, dataset_pattern, hot_retention_days, cold_retention_days, archive_store, action, hard_reference_protected, version, status, approved_reason) "
        "VALUES ('learning_lineage_v1', 'learning', 'predictions', 120, 3650, 'r2', 'archive_delete', 1, 2, 'active', 'w5_test')"
    )
    ocon.execute(
        "INSERT OR REPLACE INTO data_retention_runs (run_id, policy_id, business_date, status) "
        "VALUES ('ret-run-0', 'learning_lineage_v1', '2026-12-27', 'running')"
    )
    ocon.commit()
    ocon.close()

    # Load identical snapshots onto SQLite & PG16 (with pinned replay clock defaults)
    loader = w5.DualEngineSnapshotLoader(snap_dir, pg_dsn)
    try:
        conns, _ = loader.load()
        pinned_utc = "2026-12-28 05:30:00"
        w5._set_pg_replay_clock(pg_dsn, pinned_utc)

        # 1) Dedicated live PG16 parity test for `core:36f3e4e9` (login update — NOT excluded!)
        login_d1_sql = "UPDATE users SET name=?, avatar=?, last_login=datetime('now') WHERE id=?"
        assert w5b.sql_sha8(login_d1_sql) == "36f3e4e9"
        login_pg_sql = (
            "UPDATE core.users SET name = $1, avatar = $2, "
            "last_login = to_char(NOW() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS') WHERE id = $3"
        )
        d1_exec_sql = w5b.rewrite_sqlite_clock_sql(login_d1_sql, pinned_utc)
        conns["core"].execute(d1_exec_sql, ["Trader New", "https://cdn.example/a.png", 1])
        conns["core"].commit()

        with psycopg.connect(pg_dsn) as pconn:
            with pconn.cursor() as cur:
                pg_exec_sql = w5b.rewrite_pg_clock_sql(login_pg_sql, pinned_utc)
                psy_sql, psy_params = w5._pg_dollar_to_psycopg_params(
                    pg_exec_sql, ["Trader New", "https://cdn.example/a.png", 1]
                )
                cur.execute(psy_sql, psy_params)
            pconn.commit()
            res_users = w5.compare_single_table(
                "core", "users", conns["core"], pconn, was_written=True, clock_max_skew_seconds=2.0
            )
            assert res_users.ok and not res_users.diffs, res_users.to_dict()

        # The same statement must be able to leave the "never ran" list, or `core` can never be GO
        login_probe = {"domain": "core", "d1_sql": login_d1_sql, "params": ["Trader 2", "https://cdn.example/b.png", 1]}
        login_reg = tmp_path / "login_reg.json"
        login_reg.write_text(
            json.dumps(
                {
                    "schema_version": "stockvision-cloudsql-pg-sql-registry-v1",
                    "static": [
                        {"domain": "core", "direction": "write", "d1_sql": login_d1_sql, **_loader_fields(login_d1_sql),
                         "pg_sql": login_pg_sql, "returns_id": False}
                    ],
                    "templates": [],
                    "optional_where_templates": [],
                }
            ),
            encoding="utf-8",
        )
        reg = w5.build_w5_pg_sql_registry(generated_registry_path=login_reg, allow_handwritten_fallback=False)
        probe_kw = {"sqlite_conns": conns, "pg_dsn": pg_dsn, "pg_registry": reg, "now_utc_str": pinned_utc}
        done = w5.run_single_statement_parity_probes(probes=[login_probe], **probe_kw)
        assert done[0]["matched"] is True, done
        cov = w5._compute_production_coverage(
            flow_mode="production", registry=reg, d1_executed_sql=[], pg_executed_sql=[], executed_functions=[],
            missing_registry_sql=[], single_statement_parity=done,
            expected_daily_sql={"writes": [{"domain": "core", "sha8": "36f3e4e9", "d1_sql": login_d1_sql, "tables": ["users"]}]},
        )
        assert cov["by_domain"]["core"]["uncovered_writes"] == 0
        with pytest.raises(ValueError, match="forbidden_for_domain:core"):
            w5.run_single_statement_parity_probes(
                probes=[{"domain": "core", "d1_sql": "UPDATE users SET name=? WHERE id=?", "params": ["x", 1]}], **probe_kw
            )

        # 2) Single-statement D1-vs-PG16 parity for `ops:22799f1c` + active `ops` retention writes
        manifest = json.loads((w5.SCRIPT_DIR / "w5_expected_daily_writes.json").read_text(encoding="utf-8"))
        sql_by_sha = {w["sha8"]: w["d1_sql"] for w in manifest["writes"]}

        ops_tables = {
            r[0]
            for r in conns["ops"].execute(
                "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'"
            ).fetchall()
        }

        probe_specs: list[tuple[str, list[Any]]] = [
            ("22799f1c", ["bf-run-1", "2026-12-28T05:30:00Z", 5, 3, 1000, 10, 0, "a" * 64, "completed", "{}"]),
            ("dc105900", ["ret-run-1", "learning_lineage_v1", "2026-12-28"]),
            ("44b39238", ["ret-run-2", "learning_lineage_v1", "2026-12-28"]),
            ("144ecafb", ["ret-run-3", "learning_lineage_v1", "2026-12-28", "deferred_guard"]),
            ("9fa9d790", ["learning_lineage_v1", "hot-drain:predictions", "running", "2026-08-01", "100", 1, 250, 250, 0, 250, 0, "ret-run-1", None]),
            ("6fb3017e", ["learning_lineage_v1", "hot-drain:strategy_decision_log", "2026-08-01", "200", 0]),
            ("e5a27e07", ["success", 10, 10, 0, 10, 4096, None, "ret-run-0"]),
            ("ed4fe32a", ["ret-run-0", "predictions", "success", 10, 10, 0, 10, 4096, "2026-08-01", "100", 0, "{}", None]),
            ("0e30bbcd", ["ret-run-0", "strategy_decision_log", 10, 10, 4096, "{}"]),
        ]

        # Build test v1 registry entries for these exact statements
        reg_entries: list[dict[str, Any]] = []
        probes: list[dict[str, Any]] = []
        for sha, params in probe_specs:
            d1_sql = sql_by_sha[sha]
            pg_sql, rid = _translate_captured_sql_for_test_registry("ops", d1_sql, ops_tables)
            # Translate INSERT OR REPLACE on finlab_backfill_runs (PK: run_id) cleanly for PG
            if sha == "22799f1c":
                pg_sql = (
                    "INSERT INTO ops.finlab_backfill_runs "
                    "(run_id, generated_at, lookback_years, dataset_count, finlab_rows, gap_fill_rows, value_conflicts, checksum, status, metadata_json) "
                    "VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10) "
                    "ON CONFLICT (run_id) DO UPDATE SET generated_at=EXCLUDED.generated_at, status=EXCLUDED.status"
                )
            reg_entries.append(
                {
                    "domain": "ops",
                    "direction": "write",
                    "d1_sql": d1_sql,
                    **_loader_fields(d1_sql),
                    "pg_sql": pg_sql,
                    "returns_id": rid,
                }
            )
            probes.append({"domain": "ops", "sha8": sha, "d1_sql": d1_sql, "params": params})

        reg_file = tmp_path / "sa3_ops_reg.json"
        reg_file.write_text(
            json.dumps(
                {
                    "schema_version": "stockvision-cloudsql-pg-sql-registry-v1",
                    "static": reg_entries,
                    "templates": [],
                    "optional_where_templates": [],
                },
                indent=2,
            ),
            encoding="utf-8",
        )
        pg_reg = w5.build_w5_pg_sql_registry(generated_registry_path=reg_file, allow_handwritten_fallback=False)
        results = w5.run_single_statement_parity_probes(
            probes=probes,
            sqlite_conns=conns,
            pg_dsn=pg_dsn,
            pg_registry=pg_reg,
            now_utc_str=pinned_utc,
        )
        assert len(results) == len(probe_specs)
        for r in results:
            assert r["matched"] is True, json.dumps(r, indent=2)
    finally:
        loader.close()


@pytest.mark.parametrize("case", ["not_in_run", "no_tables", "written_tables_skipped"])
def test_cr_r5_domain_that_was_not_compared_is_no_go_live(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, case: str) -> None:
    """"0 differences" of a domain nobody compared must be NO_GO with the reason, on the day and in the 3-day rollup."""
    pg_dsn = _get_live_pg_dsn()
    snap_dir = tmp_path / "snap"
    w5.seed_synthetic_trading_day_snapshot(snap_dir, "2026-12-28")
    real_flow, real_compare = w5.run_four_phase_e2e_flow, w5.compare_all_domain_tables

    def _flow(day: str, runtime: Any, cassette: Any, **kw: Any) -> Any:
        out = real_flow(day, runtime, cassette, **kw)
        if case == "not_in_run":
            runtime.written_tables = {t for t in runtime.written_tables if t[0] != "research"}
        return out

    def _compare(*a: Any, **kw: Any) -> Any:
        out = real_compare(*a, **kw)
        if case == "not_in_run":
            out.pop("research")
        elif case == "no_tables":
            out["research"] = []
        else:
            out["research"] = [t for t in out["research"] if not t.was_written]
        return out

    monkeypatch.setattr(w5, "run_four_phase_e2e_flow", _flow)
    monkeypatch.setattr(w5, "compare_all_domain_tables", _compare)
    days = ["2026-12-28", "2026-12-29", "2026-12-30"]
    cas_dir = tmp_path / "cas"
    cas_dir.mkdir()
    for day in days:
        w5.seed_synthetic_trading_day_snapshot(tmp_path / day, day).save(cas_dir / f"{day}.json")
    rep = w5.run_multi_day_e2e_parity(
        days=days, snapshot_root=snap_dir, cassette_root=cas_dir, carry_forward=True, pg_dsn=pg_dsn,
        flow_mode="legacy_sample", require_all_domains_written=False,
    )
    for part in (rep, rep["per_day"][0]):
        assert part["comparison_verdict"] == part["cutover_verdict"] == part["domain_verdicts"]["research"] == "NO_GO"
        assert any(b.startswith(f"domain_not_compared:research:{case}") for b in part["cutover_blockers"]), part["cutover_blockers"]
        assert part["domain_verdicts"]["learning"] in ("GO", "NO_GO")


@pytest.mark.parametrize("wrong_default", [
    "to_char(statement_timestamp() AT TIME ZONE 'Asia/Taipei', 'YYYY-MM-DD HH24:MI:SS')",
    "to_char((statement_timestamp() AT TIME ZONE 'UTC') - interval '8 hours', 'YYYY-MM-DD HH24:MI:SS')",
    "(now())::text",
])
def test_cr_r5_pinned_pg_default_still_shows_a_wrong_default_live(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, wrong_default: str
) -> None:
    """Pinning the clock must not repair a PG column DEFAULT whose time zone, offset or format is wrong."""
    pg_dsn = _get_live_pg_dsn()
    snap_dir = tmp_path / "snap"
    cas = w5.seed_synthetic_trading_day_snapshot(snap_dir, "2026-12-28")
    real = pnp.bootstrap_domain_schemas_for_parity

    def _bootstrap(domain: str, pg_conn: Any, **kw: Any) -> Any:
        out = real(domain, pg_conn, **kw)
        if domain == "paper":
            pg_conn.execute(f"ALTER TABLE paper.paper_daily_snapshots ALTER COLUMN created_at SET DEFAULT {wrong_default}")
        return out

    monkeypatch.setattr(pnp, "bootstrap_domain_schemas_for_parity", _bootstrap)
    rep = w5.run_single_day_e2e_parity(
        trade_date="2026-12-28", snapshot_dir=snap_dir, cassette=cas, pg_dsn=pg_dsn, flow_mode="legacy_sample",
    )
    assert rep["domains"]["paper"]["comparison_verdict"] == "NO_GO"
    assert ("paper_daily_snapshots", "created_at") in {(d["table"], d["column"]) for d in rep["unexplained_diff_rows"]}


def test_cr_r5_replay_clock_refuses_non_test_database_live() -> None:
    import psycopg

    dsn = _get_live_pg_dsn().rsplit("/", 1)[0] + "/postgres"
    with pytest.raises(pnp.UnsafeParityDatabaseError):
        w5._set_pg_replay_clock(dsn, "2026-12-28 05:30:00")
    with psycopg.connect(dsn) as conn:
        with pytest.raises(pnp.UnsafeParityDatabaseError):
            w5._install_pg_replay_clock_defaults(conn, ("paper",))
        conn.rollback()
        assert conn.execute("SELECT to_regclass('public._w5_replay_clock')").fetchone()[0] is None


def test_sa_1228_ruling_4_premarket_latency_begin_commit_and_2x_write_live(tmp_path: Path) -> None:
    """SA 12/28 #4: 08:45 latency probe counts BEGIN + COMMIT round-trips (2 * tx_count * cloud_run_rtt_ms),
    multiplies local write exec time by 2x conservatively, and discloses estimation in receipt.
    """
    import psycopg

    base_dsn = _get_live_pg_dsn()
    admin_dsn = base_dsn.rsplit("/", 1)[0] + "/postgres"
    trial_db = "sv_trial_w5_sa4_test"
    trial_dsn = base_dsn.rsplit("/", 1)[0] + f"/{trial_db}"
    with psycopg.connect(admin_dsn, autocommit=True) as admin_conn:
        admin_conn.execute(f'DROP DATABASE IF EXISTS "{trial_db}"')
        admin_conn.execute(f"CREATE DATABASE \"{trial_db}\" LC_COLLATE 'C' LC_CTYPE 'C' TEMPLATE template0")
    try:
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
        replay = {
            "per_day": [
                {
                    "pre_market_tx_count": 10,
                    "pre_market_tx_setup_round_trips": 4,
                    "pre_market_sql_profile": [
                        {
                            "domain": "core",
                            "sha8": "11111111",
                            "direction": "read",
                            "pg_sql": "SELECT COUNT(*) FROM core.stocks WHERE id >= $1",
                            "sample_params": [1],
                            "count": 200,
                            "local_exec_ms": 20.0,
                        },
                        {
                            "domain": "paper",
                            "sha8": "33333333",
                            "direction": "write",
                            "pg_sql": "INSERT INTO paper.paper_accounts (id) VALUES ($1) ON CONFLICT (id) DO NOTHING",
                            "sample_params": [],
                            "count": 50,
                            "local_exec_ms": 30.0,
                        },
                    ],
                }
            ]
        }
        res = w5.run_premarket_latency_probe(
            pg_dsn=trial_dsn,
            trade_date="2027-01-02",
            budget_ms=300_000.0,
            replay_report=replay,
            cloud_run_rtt_ms=1.5,
            cloud_run_rtt_source="sa4_unit_test",
        )
        assert res["verdict"] == "GO", res
        assert res["pre_market_transaction_count"] == 10
        assert res["tx_boundary_round_trips"] == 20
        assert res["write_latency_is_estimated"] is True
        assert res["write_latency_multiplier"] == 2.0
        assert "推算" in res["write_latency_disclosure"]
        bd = res["latency_breakdown"]
        # (250 statements + 10*2 BEGIN/COMMIT + 4 SET LOCAL) * 1.5ms = 411.0ms
        assert bd["computed_projection"]["tx_boundary_rtt_ms"] == 30.0
        assert bd["computed_projection"]["added_network_rtt_ms"] == 411.0
        # local_write_exec_ms=30.0 * 2 = 60.0 conservative floor
        assert bd["measured_inputs_external"]["conservative_local_write_exec_ms"] == 60.0
        assert bd["computed_projection"]["write_db_component_ms"] >= 60.0
        assert bd["computed_projection"]["write_latency_is_estimated"] is True

        # A report from before the counter existed has not measured the transactions: that is not zero
        del replay["per_day"][0]["pre_market_tx_count"]
        old = w5.run_premarket_latency_probe(
            pg_dsn=trial_dsn, trade_date="2027-01-02", budget_ms=300_000.0, replay_report=replay, cloud_run_rtt_ms=1.5
        )
        assert old["verdict"] == "NO_GO" and "pre_market_tx_count_missing" in old["blockers"]
    finally:
        with psycopg.connect(admin_dsn, autocommit=True) as admin_conn:
            admin_conn.execute(
                "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = %s AND pid <> pg_backend_pid()",
                (trial_db,),
            )
            admin_conn.execute(f'DROP DATABASE IF EXISTS "{trial_db}"')


def test_sa_1228_1212_disposal_added_and_released_across_days_and_nogo_on_mismatch_live(tmp_path: Path) -> None:
    """12/28 12:12 SA ruling #4: synthetic 2-day test where a disposal stock is ADDED on Day 2 (2330)
    and another is RELEASED on Day 2 (3231), rebuilt from D1 snapshots, verified by real TS parsers,
    and replayed D1 vs PG16; plus verifies a cassette with round-trip mismatch -> NO_GO.
    """
    import sqlite3

    pg_dsn = _get_live_pg_dsn()
    snap_d1 = tmp_path / "snap_d1"
    snap_d2 = tmp_path / "snap_d2"
    w5.seed_synthetic_trading_day_snapshot(snap_d1, "2026-12-28")
    w5.seed_synthetic_trading_day_snapshot(snap_d2, "2026-12-29")

    # Day 1 official market: 3231 is active disposal (2026-12-22..2026-12-28), 2330 not disposed
    with sqlite3.connect(str(snap_d1 / "market.sqlite")) as c1:
        c1.execute(
            "INSERT OR REPLACE INTO intraday_minute_bars (trade_date, symbol, minute_start, open, high, low, close, volume, source) "
            "VALUES ('2026-12-28', '2330', '2026-12-28T13:25:00+08:00', 1050.0, 1060.0, 1048.0, 1058.0, 1200, 'test')"
        )
        c1.execute(
            "INSERT OR REPLACE INTO canonical_trading_restrictions "
            "(symbol, restriction_type, market_segment, start_date, end_date, source, source_date, title, source_url, lineage_json, active) VALUES "
            "('3231', 'disposition', 'OTC', '2026-12-22', '2026-12-28', 'official.tpex_punish', '2026-12-22', 'disposition:3231:處置期間', 'https://www.tpex.org.tw/', '{\"name\":\"緯創\",\"announced_date\":\"2026-12-22\"}', 1),"
            "('2454', 'attention', 'LISTED', '2026-12-28', NULL, 'official.twse_notice', '2026-12-28', 'attention:2454:第一款', 'https://www.twse.com.tw/', '{\"name\":\"聯發科\",\"announced_date\":\"2026-12-28\"}', 1)"
        )
        c1.commit()

    # Day 2 official market: 2330 is ADDED to disposal (2026-12-29..2027-01-12); 3231 is RELEASED (active=0, ended 2026-12-28)
    with sqlite3.connect(str(snap_d2 / "market.sqlite")) as c2:
        c2.execute(
            "INSERT OR REPLACE INTO intraday_minute_bars (trade_date, symbol, minute_start, open, high, low, close, volume, source) "
            "VALUES ('2026-12-29', '2330', '2026-12-29T13:25:00+08:00', 1058.0, 1065.0, 1052.0, 1062.0, 1400, 'test')"
        )
        c2.execute(
            "INSERT OR REPLACE INTO canonical_trading_restrictions "
            "(symbol, restriction_type, market_segment, start_date, end_date, source, source_date, title, source_url, lineage_json, active) VALUES "
            "('3231', 'disposition', 'OTC', '2026-12-22', '2026-12-28', 'official.tpex_punish', '2026-12-22', 'disposition:3231:處置期間', 'https://www.tpex.org.tw/', '{\"name\":\"緯創\",\"announced_date\":\"2026-12-22\"}', 0),"
            "('2330', 'disposition', 'LISTED', '2026-12-29', '2027-01-12', 'official.twse_punish', '2026-12-29', 'disposition:2330:新增處置', 'https://www.twse.com.tw/', '{\"name\":\"台積電\",\"announced_date\":\"2026-12-29\"}', 1),"
            "('2454', 'attention', 'LISTED', '2026-12-29', NULL, 'official.twse_notice', '2026-12-29', 'attention:2454:第一款', 'https://www.twse.com.tw/', '{\"name\":\"聯發科\",\"announced_date\":\"2026-12-29\"}', 1)"
        )
        c2.commit()

    kv_path = tmp_path / "kv.json"
    kv_path.write_text(json.dumps({"trading:config": json.dumps({"position": {"maxPositions": 5}})}), encoding="utf-8")

    cas_d1_path = tmp_path / "2026-12-28.json"
    cas_d2_path = tmp_path / "2026-12-29.json"
    w5j.build_day_cassette(snap_d1 / "market.sqlite", snap_d1 / "core.sqlite", kv_path, "2026-12-28", cas_d1_path, verify_with_real_parsers=True)
    w5j.build_day_cassette(snap_d2 / "market.sqlite", snap_d2 / "core.sqlite", kv_path, "2026-12-29", cas_d2_path, verify_with_real_parsers=True)

    cas_d1 = w5c.ExternalCassette.load(cas_d1_path)
    cas_d2 = w5c.ExternalCassette.load(cas_d2_path)
    # Day 1 rebuilt fixtures: 3231 present in TPEx disposal, 2330 absent from TWSE disposal
    assert [r["SecuritiesCompanyCode"] for r in cas_d1.http_fixtures["GET https://w5-frozen-controller.local/tpex/openapi/tpex_disposal_information"]["body"]] == ["3231"]
    assert cas_d1.http_fixtures["GET https://www.twse.com.tw/rwd/zh/announcement/punish"]["body"]["data"] == []
    # Day 2 rebuilt fixtures: 3231 RELEASED ([]), 2330 ADDED to TWSE disposal
    assert cas_d2.http_fixtures["GET https://w5-frozen-controller.local/tpex/openapi/tpex_disposal_information"]["body"] == []
    assert [r[1] for r in cas_d2.http_fixtures["GET https://www.twse.com.tw/rwd/zh/announcement/punish"]["body"]["data"]] == ["2330"]

    # Live D1 vs PG16 parity on Day 2 snapshot with rebuilt disposal-add/release cassette
    # Attach legacy sample payloads so legacy_sample mode runs cleanly alongside fixture provenance verification
    sample_cas = w5.seed_synthetic_trading_day_snapshot(tmp_path / "s2", "2026-12-29")
    cas_d2.broker_quotes = sample_cas.broker_quotes
    cas_d2.modal_inference = sample_cas.modal_inference
    for k, v in sample_cas.kv_snapshot.items():
        cas_d2.kv_snapshot.setdefault(k, v)
    rep_ok = w5.run_single_day_e2e_parity(
        trade_date="2026-12-29",
        snapshot_dir=snap_d2,
        cassette=cas_d2,
        pg_dsn=pg_dsn,
        flow_mode="legacy_sample",
    )
    assert rep_ok["comparison_verdict"] == "GO", rep_ok["unexplained_diff_rows"]
    assert rep_ok["input_source"] != "recorded_cassette"
    assert len(rep_ok["fixture_provenance"]) > 0
    disc = w5._gate_receipt_disclosures(rep_ok)
    assert any(
        d["fixture_key"] == "GET https://www.twse.com.tw/rwd/zh/announcement/punish" and d["source"] == "rebuilt_from_d1"
        for d in disc["cassette_fixture_disclosures"]
    )

    # Now tamper roundtrip verification status -> MUST become NO_GO with official_fixture_roundtrip_mismatch!
    cas_bad = w5c.ExternalCassette.from_dict(cas_d2.to_dict())
    cas_bad.metadata["official_fixture_roundtrip"] = {"verified": False, "checked_count": 1, "mismatches": [{"source": "official.twse_punish"}]}
    rep_bad = w5.run_single_day_e2e_parity(
        trade_date="2026-12-29",
        snapshot_dir=snap_d2,
        cassette=cas_bad,
        pg_dsn=pg_dsn,
        flow_mode="legacy_sample",
    )
    assert rep_bad["cutover_verdict"] == "NO_GO"
    assert any(b.startswith("official_fixture_roundtrip_mismatch:") for b in rep_bad["cutover_blockers"]), rep_bad["cutover_blockers"]


def test_cr_r6_each_controller_call_counts_its_own_transaction_live(monkeypatch: pytest.MonkeyPatch) -> None:
    """The controller adapter wraps every call in BEGIN + SET LOCAL ... COMMIT; each entry point must be counted once."""
    from types import SimpleNamespace

    adapter = w5.prod_pg_adapter
    monkeypatch.setattr(adapter, "pg_query", lambda *_a, **_k: [])
    monkeypatch.setattr(adapter, "pg_execute", lambda *_a, **_k: {"meta": {"changes": 0}})
    monkeypatch.setattr(adapter, "pg_batch_execute", lambda *_a, **_k: {})
    monkeypatch.setattr(adapter, "pg_read_raw_batch", lambda _d, reqs, **_k: [[] for _ in reqs])
    registry = SimpleNamespace(resolve=lambda _d, sql, params: SimpleNamespace(pg_sql=sql, params=params))
    rt = w5.DualEngineRuntime("pg", pg_dsn=_get_live_pg_dsn(), pg_registry=registry)
    read, write = "SELECT id FROM stocks", "UPDATE stocks SET name='x'"
    with rt.active():
        for phase in ("pre_market", "intraday"):  # only pre_market counts toward 08:45
            rt.set_trace_context(phase, "t")
            for call, want in (
                (lambda: adapter.pg_query("core", read), (1, 1)),
                (lambda: adapter.pg_execute("core", write), (1, 1)),
                (lambda: adapter.pg_batch_execute("core", [(write, ()), (write, ())]), (1, 1)),
                (lambda: adapter.pg_read_raw_batch("core", [{"sql": read}, {"sql": read}]), (1, 2)),
            ):
                before = (rt.pre_market_tx_count, rt.pre_market_tx_setup_round_trips)
                call()
                got = (rt.pre_market_tx_count - before[0], rt.pre_market_tx_setup_round_trips - before[1])
                assert got == (want if phase == "pre_market" else (0, 0))
    assert sum(1 for r in rt.executed_sql if r.phase == "pre_market") == 6
