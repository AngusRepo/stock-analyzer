"""MK-3: FinLab canonical rows reference one canonical_lineage_runs copy (market migration 0016)."""
from __future__ import annotations

import json
import sqlite3
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "ml-controller"))
sys.path.insert(0, str(ROOT))

from services.finlab_canonical_materializer import (  # noqa: E402
    LINEAGE_REF_PLACEHOLDER,
    LINEAGE_REF_TABLES,
    FinLabCanonicalOutputs,
    build_d1_upsert_statements,
    canonical_lineage_id,
    canonical_lineage_select_sql,
)

MIGRATION = ROOT / "worker/domain-migrations/market/0016_canonical_lineage_runs.sql"
KEYS = {
    "canonical_regime_context_daily": ("date", "dataset", "field", "category", "source"),
    "canonical_broker_rank_daily": ("stock_id", "date", "source", "rank_side", "rank_no"),
    "canonical_chip_daily": ("stock_id", "date", "source"),
    "canonical_broker_flow_daily": ("stock_id", "date", "source"),
    "canonical_fundamental_features": ("stock_id", "period", "source"),
}


def _lineage(run_id: str, lane: str) -> str:
    return json.dumps({"schema_version": "finlab-canonical-materializer-v1", "run_id": run_id,
                       "dataset_lane": lane, "fields": ["a", "b"], "artifact_root": "/tmp/x", "source": "finlab"})


def _outputs(run_id: str = "run-1", value: float = 1.0) -> FinLabCanonicalOutputs:
    day = "2026-12-02"
    regime = [{"date": day, "dataset": "market_context", "field": f"f{i}", "category": "market", "value": value,
               "source": "finlab.market_context", "lineage_json": _lineage(run_id, "regime_context"),
               "as_of_date": day} for i in range(3)]
    rank = [{"stock_id": "2330", "date": day, "market_segment": "LISTED_OTC", "rank_side": side, "rank_no": 1,
             "broker_code": "1234", "buy_lots": value, "source": "finlab.broker_transactions",
             "lineage_json": _lineage(run_id, "broker_transactions"), "as_of_date": day} for side in ("buy", "sell")]
    chip = [{"stock_id": stock, "date": day, "market_segment": "listed", "foreign_net": value, "source": "finlab.chip",
             "lineage_json": _lineage(run_id, "chip"), "as_of_date": day} for stock in ("2330", "2317")]
    # Two lanes write one table: each distinct lineage gets its own run row.
    chip.append({"stock_id": "6488", "date": day, "market_segment": "otc", "foreign_net": value,
                 "source": "finlab.chip_otc", "lineage_json": _lineage(run_id, "chip_otc"), "as_of_date": day})
    flow = [{"stock_id": "7777", "date": day, "market_segment": "EMERGING", "net_shares": value,
             "source": "finlab.rotc_broker_transactions", "lineage_json": _lineage(run_id, "rotc"), "as_of_date": day}]
    fundamental = [{"stock_id": "2330", "period": "2026Q3", "available_date": day, "roe": value,
                    "source": "finlab.fundamental_features", "lineage_json": _lineage(run_id, "fundamental"),
                    "as_of_date": day}]
    market = [{"stock_id": "2330", "date": day, "market_segment": "listed", "open": 1.0, "high": 1.0, "low": 1.0,
               "close": 1.0, "volume": 1, "source": "finlab.price", "lineage_json": _lineage(run_id, "price"),
               "as_of_date": day}]
    rows = {
        "canonical_market_daily": market, "canonical_chip_daily": chip, "canonical_regime_context_daily": regime,
        "canonical_fundamental_features": fundamental, "canonical_broker_flow_daily": flow,
        "canonical_broker_rank_daily": rank,
    }
    empty = {name: [] for name in (
        "canonical_institutional_amount_daily", "canonical_market_index_daily", "canonical_futures_daily",
        "canonical_market_summary_daily", "canonical_revenue_monthly", "finlab_taxonomy_tags",
        "data_source_inventory", "source_quality_metrics")}
    return FinLabCanonicalOutputs(
        run_id=run_id, generated_at=f"{day}T12:00:00+00:00", artifact_root="/tmp/x",
        manifest={"filters": {}, "row_counts": {name: len(value) for name, value in rows.items()}},
        **rows, **empty)


def _market_db() -> sqlite3.Connection:
    """Production order: the market schema as it was before 0016, then 0016."""
    db = sqlite3.connect(":memory:")
    schema = (ROOT / "worker/domain-schemas/market.sql").read_text()
    pre_0016 = schema.replace("  lineage_id TEXT,\n", "").replace(" lineage_id TEXT,", "")
    pre_0016 = pre_0016.split("-- MK-3 (0016)")[0] + pre_0016.split("-- MK-3 (0016)")[1].split(");\n", 1)[1]
    db.executescript(pre_0016)
    db.executescript(MIGRATION.read_text())
    return db


def _apply(db: sqlite3.Connection, statements: list[tuple[str, list]]) -> None:
    for sql, params in statements:
        if "finlab_materialization_" in sql or sql.startswith("INSERT INTO stocks"):
            continue
        db.execute(sql, params)


def _resolved(db: sqlite3.Connection, table: str) -> dict[tuple, str]:
    keys = KEYS[table]
    sql = (f"SELECT {', '.join('t.' + key for key in keys)}, {canonical_lineage_select_sql('t')} FROM {table} t "
           "LEFT JOIN canonical_lineage_runs l ON l.lineage_id=t.lineage_id")
    return {tuple(row[:-1]): row[-1] for row in db.execute(sql)}


def _original(outputs: FinLabCanonicalOutputs, table: str) -> dict[tuple, str]:
    return {tuple(row.get(key) for key in KEYS[table]): row["lineage_json"] for row in getattr(outputs, table)}


def test_domain_schema_matches_pre_0016_schema_plus_migration() -> None:
    def shape(db: sqlite3.Connection) -> dict[str, list]:
        names = ["canonical_lineage_runs", *sorted(LINEAGE_REF_TABLES)]
        return {name: sorted(row[1:4] for row in db.execute(f"PRAGMA table_info({name})")) for name in names}

    current = sqlite3.connect(":memory:")
    current.executescript((ROOT / "worker/domain-schemas/market.sql").read_text())
    assert shape(current) == shape(_market_db())


def test_ref_rows_store_one_lineage_copy_and_join_back_to_the_original() -> None:
    outputs = _outputs()
    db = _market_db()
    _apply(db, build_d1_upsert_statements(outputs, lineage_refs=True))

    for table in LINEAGE_REF_TABLES:
        stored = db.execute(f"SELECT lineage_json, lineage_id FROM {table}").fetchall()
        assert stored and all(lineage == LINEAGE_REF_PLACEHOLDER and lineage_id for lineage, lineage_id in stored)
        assert _resolved(db, table) == _original(outputs, table)
    # One run row per distinct lineage (6 lanes), not one per data row (10).
    distinct = {row["lineage_json"] for table in LINEAGE_REF_TABLES for row in getattr(outputs, table)}
    runs = dict(db.execute("SELECT lineage_id, lineage_json FROM canonical_lineage_runs"))
    assert runs == {canonical_lineage_id(lineage): lineage for lineage in distinct}
    assert len(runs) == 6
    # canonical_market_daily is a native identity input: it keeps inline lineage and has no lineage_id.
    (market_lineage,) = db.execute("SELECT lineage_json FROM canonical_market_daily").fetchone()
    assert market_lineage == outputs.canonical_market_daily[0]["lineage_json"]
    assert "canonical_market_daily" not in LINEAGE_REF_TABLES


def test_ref_statements_precede_data_and_replays_are_idempotent() -> None:
    statements = build_d1_upsert_statements(_outputs(), lineage_refs=True)
    run_positions = [i for i, (sql, _) in enumerate(statements) if "INTO canonical_lineage_runs" in sql]
    data_positions = [i for i, (sql, _) in enumerate(statements)
                      if any(f"INTO {table} " in sql for table in LINEAGE_REF_TABLES)]
    assert run_positions and max(run_positions) < min(data_positions)
    assert all("DO NOTHING" in statements[i][0] for i in run_positions)

    db = _market_db()
    _apply(db, statements)
    _apply(db, statements)
    assert db.execute("SELECT COUNT(*) FROM canonical_lineage_runs").fetchone() == (6,)
    # The next night's run re-upserts the same keys with a new lineage.
    second = _outputs(run_id="run-2", value=2.0)
    _apply(db, build_d1_upsert_statements(second, lineage_refs=True))
    assert db.execute("SELECT COUNT(*) FROM canonical_lineage_runs").fetchone() == (12,)
    for table in LINEAGE_REF_TABLES:
        assert _resolved(db, table) == _original(second, table)


def test_inline_writers_and_history_still_resolve() -> None:
    db = _market_db()
    # A pre-0016 row: lineage_id NULL, lineage inline.
    _apply(db, build_d1_upsert_statements(_outputs(run_id="history"), lineage_refs=False))
    assert _resolved(db, "canonical_chip_daily") == _original(_outputs(run_id="history"), "canonical_chip_daily")
    _apply(db, build_d1_upsert_statements(_outputs(), lineage_refs=True))
    # twseApi.ts and finlab_macro_context_snapshot.py set lineage_json only; their row wins over a stale lineage_id.
    db.execute("UPDATE canonical_chip_daily SET lineage_json=? WHERE stock_id='2330'", ['{"provider":"twse_tpex"}'])
    resolved = _resolved(db, "canonical_chip_daily")
    assert resolved[("2330", "2026-12-02", "finlab.chip")] == '{"provider":"twse_tpex"}'
    assert resolved[("2317", "2026-12-02", "finlab.chip")] == _lineage("run-1", "chip")


def test_default_statements_and_receipt_checksums_are_unchanged() -> None:
    outputs = _outputs()
    inline = build_d1_upsert_statements(outputs)
    assert inline == build_d1_upsert_statements(outputs, lineage_refs=False)
    assert not any("lineage_id" in sql or "canonical_lineage_runs" in sql for sql, _ in inline)
    refs = build_d1_upsert_statements(outputs, lineage_refs=True)

    def receipts(statements):
        return [params for sql, params in statements if "finlab_materialization_receipts_v1" in sql]

    assert receipts(inline) == receipts(refs) and receipts(inline)
    # The outputs themselves are not mutated (artifacts and checksums hash the full lineage).
    assert all(row["lineage_json"].startswith("{\"schema_version\"")
               for table in LINEAGE_REF_TABLES for row in getattr(outputs, table))


def test_ref_bytes_are_a_fraction_of_inline_bytes() -> None:
    outputs = _outputs()

    def lineage_bytes(lineage_refs: bool) -> int:
        db = _market_db()
        _apply(db, build_d1_upsert_statements(outputs, lineage_refs=lineage_refs))
        return sum(db.execute(
            f"SELECT COALESCE(SUM(length(lineage_json) + COALESCE(length(lineage_id), 0)), 0) FROM {table}"
        ).fetchone()[0] for table in LINEAGE_REF_TABLES)

    assert lineage_bytes(True) * 5 < lineage_bytes(False)


@pytest.mark.parametrize(("market_active", "dry_run", "probe_error", "expected"), [
    (False, False, None, "inline:market_domain_inactive"),
    (True, True, None, "ref:unprobed_dry_run"),
    (True, False, None, "ref"),
    (True, False, RuntimeError("D1_ERROR: no such column: lineage_id"), "inline:migration_0016_missing"),
    (True, False, TimeoutError("proxy"), "inline:probe_failed:TimeoutError"),
])
def test_writer_uses_refs_only_after_migration_0016(monkeypatch, market_active, dry_run, probe_error, expected) -> None:
    import tools.finlab_v4_remote_backfill as tool

    probes: list[str] = []

    def probe(sql, params=None):
        probes.append(sql)
        if probe_error:
            raise probe_error
        return [{}]

    monkeypatch.setattr(tool, "market_domain_active", lambda: market_active)
    monkeypatch.setattr(tool, "market_d1_query", probe)
    assert tool.canonical_lineage_storage(["canonical_chip_daily"], dry_run=dry_run) == expected
    assert tool.canonical_lineage_storage(["canonical_market_daily"], dry_run=dry_run) == "inline:no_ref_tables"
    if probes:
        db = _market_db()
        assert db.execute(probes[0]).fetchall() == [(None,) * 6]
        assert all(f"FROM {table} LIMIT 0" in probes[0] for table in (*LINEAGE_REF_TABLES, "canonical_lineage_runs"))
        pre = sqlite3.connect(":memory:")
        pre.executescript((ROOT / "worker/domain-schemas/market.sql").read_text().replace("lineage_id TEXT,", ""))
        with pytest.raises(sqlite3.OperationalError, match="no such column"):
            pre.execute(probes[0])


def test_lineage_runs_route_to_the_market_domain() -> None:
    import tools.finlab_v4_remote_backfill as tool

    legacy, _ops, market = tool.partition_finlab_canonical_statements(
        build_d1_upsert_statements(_outputs(), lineage_refs=True), market_active=True)
    assert not any("canonical_lineage_runs" in sql for sql, _ in legacy)
    assert any("INTO canonical_lineage_runs" in sql for sql, _ in market)
