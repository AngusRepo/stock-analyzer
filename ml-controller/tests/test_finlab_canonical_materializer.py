from __future__ import annotations

import math
import json
import sqlite3
import sys
from datetime import datetime
from pathlib import Path

import polars as pl
import pytest

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "ml-controller"))

from services.finlab_canonical_materializer import (
    build_d1_upsert_statements,
    build_market_domain_insert_statements,
    build_broker_rank_rows,
    build_emerging_broker_rows,
    build_fundamental_rows,
    build_valuation_rows,
    build_listed_broker_flow_rows,
    build_market_summary_rows,
    build_taxonomy_rows,
    materialize_finlab_canonical_outputs,
    normalize_symbol,
)
from tools.finlab_v4_remote_backfill import default_canonical_window, parse_canonical_datasets, parse_lanes


def _write(path: Path, df: pl.DataFrame) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    df.write_parquet(path)


def _root(name: str) -> Path:
    return Path("data") / "tmp" / "finlab_materializer_tests" / name


def test_normalize_symbol_handles_rotc_name_suffix() -> None:
    assert normalize_symbol("6682 Test Emerging") == "6682"
    assert normalize_symbol("2330") == "2330"


def test_remote_backfill_canonical_defaults_are_incremental() -> None:
    start, end = default_canonical_window(generated_at="2026-05-20T14:00:00+00:00", window_days=7)
    assert (start, end) == ("2026-05-13", "2026-05-20")
    datasets = parse_canonical_datasets("")
    assert "canonical_market_daily" in datasets
    assert "canonical_institutional_amount_daily" in datasets
    assert "canonical_market_index_daily" in datasets
    assert "canonical_futures_daily" in datasets
    assert "canonical_market_summary_daily" in datasets
    assert "canonical_regime_context_daily" in datasets
    assert "canonical_broker_flow_daily" in datasets
    assert "canonical_broker_rank_daily" in datasets
    assert "canonical_fundamental_features" in datasets
    assert parse_canonical_datasets("canonical_chip_daily, finlab_taxonomy_tags") == [
        "canonical_chip_daily",
        "finlab_taxonomy_tags",
    ]
    assert parse_canonical_datasets("canonical_broker_flow_daily") == [
        "canonical_broker_flow_daily",
        "canonical_broker_rank_daily",
    ]
    assert parse_lanes("daily_price, chip_diversity") == ["daily_price", "chip_diversity"]


def test_emerging_broker_rows_materialize_canonical_chip_and_lineage() -> None:
    root = _root("broker_rows")
    _write(
        root / "raw" / "emerging_chip_diversity" / "rotc_broker_daily.parquet",
        pl.DataFrame(
            {
                "date": ["2026-05-15", "2026-05-15"],
                "stock_id": ["6682 Test Emerging", "7820 Test Emerging B"],
                "buy_shares": [12000.0, 5000.0],
                "sell_shares": [2000.0, 8000.0],
                "buy_sell_net": [10000.0, -3000.0],
                "dominant_net_shares": [9000.0, -2500.0],
                "gross_imbalance_shares": [14000.0, 6000.0],
                "broker_count": [9, 4],
            }
        ),
    )
    _write(
        root / "raw" / "emerging_price_diversity" / "close.parquet",
        pl.DataFrame({"date": ["2026-05-15"], "6682": [15.0], "7820": [42.0]}),
    )

    chip_rows, broker_rows = build_emerging_broker_rows(
        root,
        run_id="finlab-v4-test",
        generated_at="2026-05-18T00:00:00+00:00",
        start_date="2026-05-15",
        end_date="2026-05-15",
    )

    chip_6682 = next(row for row in chip_rows if row["stock_id"] == "6682")
    broker_6682 = next(row for row in broker_rows if row["stock_id"] == "6682")
    assert chip_6682["market_segment"] == "EMERGING"
    assert chip_6682["dealer_net"] == 9000.0
    assert chip_6682["source"] == "finlab.rotc_broker_transactions"
    assert broker_6682["estimated_amount"] == 135000.0
    assert broker_6682["dominant_net_shares"] == 9000.0
    assert broker_6682["gross_imbalance_shares"] == 14000.0
    assert broker_6682["broker_count"] == 9
    assert broker_6682["concentration"] > 0


def test_listed_broker_transactions_materialize_canonical_broker_flow() -> None:
    root = _root("listed_broker_rows")
    _write(
        root / "raw" / "broker_flow_diversity" / "broker_daily.parquet",
        pl.DataFrame(
            {
                "date": ["2026-06-15", "2026-06-15"],
                "stock_id": ["2330", "2317"],
                "buy_shares": [16000.0, 4000.0],
                "sell_shares": [7000.0, 9000.0],
                "buy_sell_net": [9000.0, -5000.0],
                "dominant_net_shares": [6000.0, -4200.0],
                "gross_imbalance_shares": [11000.0, 7600.0],
                "broker_count": [11, 5],
                "source": ["finlab.broker_transactions", "finlab.broker_transactions"],
                "market_segment": ["LISTED_OTC", "LISTED_OTC"],
            }
        ),
    )
    _write(
        root / "raw" / "daily_price" / "close.parquet",
        pl.DataFrame({"date": ["2026-06-15"], "2330": [100.0], "2317": [50.0]}),
    )

    rows = build_listed_broker_flow_rows(
        root,
        run_id="finlab-v4-test",
        generated_at="2026-06-16T00:00:00+00:00",
        start_date="2026-06-15",
        end_date="2026-06-15",
    )

    row_2330 = next(row for row in rows if row["stock_id"] == "2330")
    assert row_2330["market_segment"] == "LISTED_OTC"
    assert row_2330["source"] == "finlab.broker_transactions"
    assert row_2330["net_shares"] == 6000.0
    assert row_2330["estimated_amount"] == 600000000.0
    assert row_2330["broker_count"] == 11
    assert row_2330["concentration"] > 0


def test_listed_broker_rank_rows_materialize_top_buy_sell() -> None:
    root = _root("listed_broker_rank_rows")
    _write(
        root / "raw" / "broker_flow_diversity" / "broker_rank_daily.parquet",
        pl.DataFrame(
            {
                "date": ["2026-06-15", "2026-06-15"],
                "stock_id": ["2330", "2330"],
                "rank_side": ["buy", "sell"],
                "rank_no": [1, 1],
                "broker_code": ["9200", "9800"],
                "broker_name": ["Broker Buy", "Broker Sell"],
                "buy_lots": [8000.0, 1000.0],
                "sell_lots": [2000.0, 7000.0],
                "net_lots": [6000.0, -6000.0],
                "source": ["finlab.broker_transactions", "finlab.broker_transactions"],
                "market_segment": ["LISTED_OTC", "LISTED_OTC"],
            }
        ),
    )

    rows = build_broker_rank_rows(
        root,
        run_id="finlab-v4-test",
        generated_at="2026-06-16T00:00:00+00:00",
        lane="broker_flow_diversity",
        filename="broker_rank_daily.parquet",
        market_segment="LISTED_OTC",
        source="finlab.broker_transactions",
        start_date="2026-06-15",
        end_date="2026-06-15",
    )

    buy = next(row for row in rows if row["rank_side"] == "buy")
    sell = next(row for row in rows if row["rank_side"] == "sell")
    assert buy["stock_id"] == "2330"
    assert buy["rank_no"] == 1
    assert buy["broker_code"] == "9200"
    assert buy["net_lots"] == 6000.0
    assert sell["broker_code"] == "9800"
    assert sell["net_lots"] == -6000.0


def test_taxonomy_rows_build_four_layer_finlab_tags() -> None:
    root = _root("taxonomy_rows")
    _write(
        root / "raw" / "security_master" / "table.parquet",
        pl.DataFrame(
            {
                "symbol": ["2330"],
                "stock_id": ["2330"],
                "name": ["TSMC"],
                "category": ["Semiconductor"],
                "market": ["sii"],
            }
        ),
    )
    _write(
        root / "raw" / "taxonomy_expansion" / "table.parquet",
        pl.DataFrame(
            {
                "symbol": ["2330"],
                "stock_id": ["2330"],
                "name": ["TSMC"],
                "category": ["['AI', 'Semiconductor:Foundry', 'CoWoS']"],
                "key_date": ["2026-05-15"],
            }
        ),
    )

    rows = build_taxonomy_rows(root, generated_at="2026-05-18T00:00:00+00:00")
    tags = {(row["tag_type"], row["tag"]) for row in rows}
    assert ("industry", "Semiconductor") in tags
    assert ("industry_theme", "Semiconductor") in tags
    assert ("subindustry", "Foundry") in tags
    assert ("industry_theme", "AI") in tags
    assert ("industry_theme", "CoWoS") in tags


def test_taxonomy_rows_strip_finlab_display_bullets_and_keep_raw_lineage() -> None:
    root = _root("taxonomy_rows_bullet_cleanup")
    _write(
        root / "raw" / "security_master" / "table.parquet",
        pl.DataFrame(
            {
                "symbol": ["3551"],
                "stock_id": ["3551"],
                "name": ["Clean Process"],
                "category": ["\u25baGreen Energy"],
                "market": ["otc"],
            }
        ),
    )
    _write(
        root / "raw" / "taxonomy_expansion" / "table.parquet",
        pl.DataFrame(
            {
                "symbol": ["3551"],
                "stock_id": ["3551"],
                "name": ["Clean Process"],
                "category": ["['\u25baSemiconductor:\u25baProcess Equipment', '\u200b\u25baAI']"],
                "key_date": ["2026-09-03"],
            }
        ),
    )

    rows = build_taxonomy_rows(root, generated_at="2026-09-03T00:00:00+00:00")
    tags = {(row["tag_type"], row["tag"]) for row in rows}
    assert ("industry", "Green Energy") in tags
    assert ("industry_theme", "Semiconductor") in tags
    assert ("subindustry", "Process Equipment") in tags
    assert ("industry_theme", "AI") in tags
    assert all(not row["tag"].startswith(("\u25ba", "\u25b6", "\u25b8", "\u25b9", "\u2022", "\u00b7")) for row in rows)
    semiconductor = next(row for row in rows if row["tag_type"] == "industry_theme" and row["tag"] == "Semiconductor")
    assert json.loads(semiconductor["lineage_json"])["raw_tag"] == "\u25baSemiconductor:\u25baProcess Equipment"
    assert json.loads(semiconductor["lineage_json"])["raw_emitted_tag"] == "\u25baSemiconductor"
    assert json.loads(semiconductor["lineage_json"])["materialization_id"] == "2026-09-03T00:00:00+00:00"

    outputs = materialize_finlab_canonical_outputs(
        root,
        generated_at="2026-09-03T00:00:00+00:00",
        datasets=["finlab_taxonomy_tags"],
    )
    cleanup = [
        params
        for sql, params in build_d1_upsert_statements(outputs)
        if sql.startswith("DELETE FROM finlab_taxonomy_tags")
    ]
    assert ["3551", "\u25baGreen Energy", "industry", "finlab.security_categories"] in cleanup
    assert ["3551", "\u25baSemiconductor", "industry_theme", "finlab.security_industry_themes"] in cleanup
    assert ["3551", "\u25baProcess Equipment", "subindustry", "finlab.security_industry_themes"] in cleanup
    assert ["3551", "\u200b\u25baAI", "industry_theme", "finlab.security_industry_themes"] in cleanup
    snapshot = [params[:3] for params in cleanup if len(params) == 7]
    assert ["finlab.security_categories", "industry", "2026-09-03T00:00:00+00:00"] in snapshot
    assert ["finlab.security_industry_themes", "industry_theme", "2026-09-03T00:00:00+00:00"] in snapshot
    assert ["finlab.security_industry_themes", "subindustry", "2026-09-03T00:00:00+00:00"] in snapshot


_Q02_SOURCE = "finlab.security_industry_themes"
_Q02_DATASET = "finlab_taxonomy_tags.prune_guard:industry_theme"


def _q02_outputs(tags: dict[str, str], materialization_id: str):
    from services.finlab_canonical_materializer import FinLabCanonicalOutputs

    rows = [{"symbol": symbol, "tag": tag, "tag_type": "industry_theme", "source": _Q02_SOURCE, "weight": 1.0,
             "lineage_json": json.dumps({"materialization_id": materialization_id}),
             "as_of_date": materialization_id[:10]} for symbol, tag in tags.items()]
    empty = {name: [] for name in (
        "canonical_market_daily", "canonical_chip_daily", "canonical_institutional_amount_daily",
        "canonical_market_index_daily", "canonical_futures_daily", "canonical_market_summary_daily",
        "canonical_regime_context_daily", "canonical_revenue_monthly", "canonical_fundamental_features",
        "canonical_broker_flow_daily", "canonical_broker_rank_daily", "data_source_inventory", "source_quality_metrics")}
    return FinLabCanonicalOutputs(run_id="q02", generated_at=materialization_id, artifact_root="",
                                  finlab_taxonomy_tags=rows, manifest={"filters": {}}, **empty)


class _Q02Domains:
    """Market and ops D1 as sqlite with the repo's domain schemas."""

    def __init__(self, monkeypatch) -> None:
        import tools.finlab_v4_remote_backfill as tool

        self.tool = tool
        self.market = sqlite3.connect(":memory:")
        self.market.executescript((ROOT / "worker/domain-schemas/market.sql").read_text())
        self.ops = sqlite3.connect(":memory:")
        self.ops.executescript((ROOT / "worker/domain-schemas/ops.sql").read_text())

        def market_query(sql, params=None):
            cursor = self.market.execute(sql, params or [])
            return [dict(zip([column[0] for column in cursor.description], row)) for row in cursor.fetchall()]

        def ops_batch(statements, **_):
            for sql, params in statements:
                self.ops.execute(sql, params)
            return {"success_count": len(statements), "error_count": 0}

        monkeypatch.setattr(tool, "market_d1_query", market_query)
        monkeypatch.setattr(tool, "ops_d1_batch_execute", ops_batch)

    def run(self, tags: dict[str, str], materialization_id: str) -> list[dict]:
        """Apply the generated statements in production order, then the skip report."""
        from services.finlab_canonical_materializer import build_d1_upsert_statements

        legacy, _ops_metadata, market = self.tool.partition_finlab_canonical_statements(
            build_d1_upsert_statements(_q02_outputs(tags, materialization_id)), market_active=True)
        assert legacy == []
        for sql, params in market:
            self.market.execute(sql, params)
        return self.tool.report_taxonomy_prune_skips(materialization_id)

    def count(self) -> int:
        return self.market.execute("SELECT COUNT(*) FROM finlab_taxonomy_tags").fetchone()[0]

    def receipt(self, day: str) -> tuple[str, dict]:
        status, metrics = self.market.execute(
            "SELECT freshness_status, metrics_json FROM source_quality_metrics WHERE dataset=? AND as_of_date=?",
            [_Q02_DATASET, day]).fetchone()
        return status, json.loads(metrics)

    def logs(self) -> list[tuple[str, str, dict]]:
        return [(level, cron, json.loads(meta)) for level, cron, meta in
                self.ops.execute("SELECT level, cron_name, meta FROM system_logs ORDER BY id")]


def test_q02_prune_guard_compares_with_the_last_applied_snapshot_and_logs_every_skip(monkeypatch) -> None:
    monkeypatch.delenv("FINLAB_TAXONOMY_PRUNE_MIN_RETAINED_RATIO", raising=False)
    monkeypatch.delenv("FINLAB_TAXONOMY_PRUNE_SKIP_ESCALATE_AFTER", raising=False)
    d = _Q02Domains(monkeypatch)

    # First run on an empty group: nothing to protect, applied.
    assert d.run({str(i): "A" for i in range(100)}, "2026-09-01T00:00:00+00:00") == []
    assert d.receipt("2026-09-01")[0] == "prune_applied"
    assert d.receipt("2026-09-01")[1]["baseline_source"] == "group_rows_before"
    # Tag churn at an unchanged size: 10 symbols move from A to B, the stale A rows are pruned.
    d.run({str(i): ("B" if i < 10 else "A") for i in range(100)}, "2026-09-02T00:00:00+00:00")
    assert d.count() == 100
    status, metrics = d.receipt("2026-09-02")
    assert status == "prune_applied"
    assert (metrics["baseline_rows"], metrics["retained_rows"], metrics["next_baseline_rows"]) == (100, 100, 100)
    assert metrics["baseline_source"] == "last_applied_snapshot"

    # The vendor loses 10 symbols (>5%) and 5 symbols change tag: upsert only, every night logged.
    shrunk = {str(i): ("C" if i < 15 else "B" if i < 10 else "A") for i in range(10, 100)}
    for night, day in enumerate(("2026-09-03", "2026-09-04", "2026-09-05"), start=1):
        skipped = d.run(shrunk, f"{day}T00:00:00+00:00")
        status, metrics = d.receipt(day)
        assert status == "prune_skipped"
        assert metrics["consecutive_skips"] == night
        # Stale rows left by the skips raise the group count but never the baseline.
        assert metrics["baseline_rows"] == 100 and metrics["retained_rows"] == 90
        assert [log["consecutive_skips"] for log in skipped] == [night]
    assert d.count() == 105
    assert d.receipt("2026-09-05")[1]["group_rows_before"] == 105
    assert [(level, cron, meta["consecutive_skips"], meta["escalated"]) for level, cron, meta in d.logs()] == [
        ("warn", "finlab-taxonomy-prune-guard", 1, False),
        ("warn", "finlab-taxonomy-prune-guard", 2, False),
        ("error", "finlab-taxonomy-prune-guard", 3, True),
    ]
    assert d.logs()[0][2]["blocking"] is False

    # Back within 5% of the last applied snapshot: applied, although the stale-inflated group
    # count (105) would have kept the guard skipping.
    recovered = {str(i): "A" for i in range(4, 100)}
    assert d.run(recovered, "2026-09-06T00:00:00+00:00") == []
    status, metrics = d.receipt("2026-09-06")
    assert status == "prune_applied"
    assert (metrics["group_rows_before"], metrics["baseline_rows"], metrics["consecutive_skips"]) == (105, 100, 0)
    # The baseline is fixed: a smaller applied snapshot does not lower it.
    assert (metrics["next_baseline_rows"], metrics["next_baseline_source"]) == (100, "last_applied_snapshot")
    assert d.count() == 96

    # A real shrink is accepted once with ratio 0; it then becomes the baseline and nothing stays stuck.
    d.run({str(i): "A" for i in range(10, 100)}, "2026-09-07T00:00:00+00:00")
    assert d.receipt("2026-09-07")[0] == "prune_skipped"
    monkeypatch.setenv("FINLAB_TAXONOMY_PRUNE_MIN_RETAINED_RATIO", "0")
    d.run({str(i): "A" for i in range(10, 100)}, "2026-09-08T00:00:00+00:00")
    assert d.receipt("2026-09-08")[0] == "prune_applied"
    assert d.receipt("2026-09-08")[1]["next_baseline_rows"] == 90
    monkeypatch.delenv("FINLAB_TAXONOMY_PRUNE_MIN_RETAINED_RATIO")
    d.run({str(i): "A" for i in range(10, 100)}, "2026-09-09T00:00:00+00:00")
    assert d.receipt("2026-09-09")[0] == "prune_applied"
    assert (d.receipt("2026-09-09")[1]["baseline_rows"], d.receipt("2026-09-09")[1]["baseline_source"]) == (
        90, "accepted_snapshot")
    assert d.count() == 90


def test_q02_baseline_stays_fixed_so_a_slow_decline_skips_once_it_adds_up(monkeypatch) -> None:
    monkeypatch.delenv("FINLAB_TAXONOMY_PRUNE_MIN_RETAINED_RATIO", raising=False)
    monkeypatch.delenv("FINLAB_TAXONOMY_PRUNE_SKIP_ESCALATE_AFTER", raising=False)
    d = _Q02Domains(monkeypatch)
    d.run({str(i): "A" for i in range(1000)}, "2026-09-01T00:00:00+00:00")
    # Each night loses 4.9% of the previous night; the baseline stays at 1000.
    assert d.run({str(i): "A" for i in range(951)}, "2026-09-02T00:00:00+00:00") == []
    status, metrics = d.receipt("2026-09-02")
    assert status == "prune_applied"
    assert (metrics["baseline_rows"], metrics["retained_rows"], metrics["next_baseline_rows"]) == (1000, 951, 1000)
    assert d.count() == 951
    # 904 is 4.9% below 951 but 9.6% below the fixed baseline: skipped and logged.
    skipped = d.run({str(i): "A" for i in range(904)}, "2026-09-03T00:00:00+00:00")
    status, metrics = d.receipt("2026-09-03")
    assert status == "prune_skipped"
    assert (metrics["baseline_rows"], metrics["retained_rows"], metrics["next_baseline_rows"]) == (1000, 904, 1000)
    assert [log["retained_rows"] for log in skipped] == [904]
    assert [(level, cron) for level, cron, _ in d.logs()] == [("warn", "finlab-taxonomy-prune-guard")]
    assert d.count() == 951
    # Growth past the baseline raises it.
    d.run({str(i): "A" for i in range(1010)}, "2026-09-04T00:00:00+00:00")
    status, metrics = d.receipt("2026-09-04")
    assert status == "prune_applied"
    assert (metrics["next_baseline_rows"], metrics["next_baseline_source"]) == (1010, "last_applied_snapshot")


def test_q02_first_run_without_a_receipt_uses_the_current_group_count(monkeypatch) -> None:
    monkeypatch.delenv("FINLAB_TAXONOMY_PRUNE_MIN_RETAINED_RATIO", raising=False)
    monkeypatch.setenv("FINLAB_TAXONOMY_PRUNE_SKIP_ESCALATE_AFTER", "1")
    d = _Q02Domains(monkeypatch)
    # Rows written before the guard existed, no receipt yet.
    for i in range(100):
        d.market.execute("INSERT INTO finlab_taxonomy_tags (symbol, tag, tag_type, source, lineage_json, as_of_date) "
                         "VALUES (?, 'A', 'industry_theme', ?, '{}', '2026-08-31')", [str(i), _Q02_SOURCE])
    skipped = d.run({str(i): "A" for i in range(90)}, "2026-09-01T00:00:00+00:00")
    status, metrics = d.receipt("2026-09-01")
    assert status == "prune_skipped"
    assert (metrics["baseline_source"], metrics["baseline_rows"], metrics["consecutive_skips"]) == (
        "group_rows_before", 100, 1)
    assert d.count() == 100
    assert [(level, meta["escalated"]) for level, _, meta in d.logs()] == [("error", True)]
    assert skipped[0]["retained_rows"] == 90


def test_q02_consecutive_skips_count_nights_not_reruns(monkeypatch) -> None:
    monkeypatch.delenv("FINLAB_TAXONOMY_PRUNE_MIN_RETAINED_RATIO", raising=False)
    monkeypatch.delenv("FINLAB_TAXONOMY_PRUNE_SKIP_ESCALATE_AFTER", raising=False)
    d = _Q02Domains(monkeypatch)
    d.run({str(i): "A" for i in range(100)}, "2026-09-01T00:00:00+00:00")
    shrunk = {str(i): "A" for i in range(90)}
    # A retry with the same materialization id and a rerun later that day stay night 1.
    for mid in ("2026-09-02T00:00:00+00:00", "2026-09-02T00:00:00+00:00", "2026-09-02T12:00:00+00:00"):
        d.run(shrunk, mid)
        assert d.receipt("2026-09-02")[1]["consecutive_skips"] == 1
    d.run(shrunk, "2026-09-03T00:00:00+00:00")
    assert d.receipt("2026-09-03")[1]["consecutive_skips"] == 2
    assert [level for level, _, _ in d.logs()] == ["warn"] * 4


def test_q02_skip_report_never_raises(monkeypatch, capsys) -> None:
    import tools.finlab_v4_remote_backfill as tool

    def broken(*_args, **_kwargs):
        raise RuntimeError("D1 unavailable")

    monkeypatch.setattr(tool, "market_d1_query", broken)
    assert tool.report_taxonomy_prune_skips("2026-09-01T00:00:00+00:00") == []
    assert "prune_guard_report_failed" in capsys.readouterr().err

    # A batch that reports errors without raising is surfaced too.
    receipt = {"source": _Q02_SOURCE, "dataset": _Q02_DATASET, "freshness_status": "prune_skipped",
               "metrics_json": json.dumps({"consecutive_skips": 1, "retained_rows": 90, "baseline_rows": 100})}
    monkeypatch.setattr(tool, "market_d1_query", lambda *_args, **_kwargs: [receipt])
    monkeypatch.setattr(tool, "ops_d1_batch_execute", lambda *_args, **_kwargs: {"success_count": 0, "error_count": 1})
    assert len(tool.report_taxonomy_prune_skips("2026-09-01T00:00:00+00:00")) == 1
    assert "prune_guard_report_failed system_logs write errors" in capsys.readouterr().err


def test_q02_prune_without_its_receipt_deletes_nothing() -> None:
    from services.finlab_canonical_materializer import _taxonomy_owner_snapshot_cleanup_statements

    db = sqlite3.connect(":memory:")
    db.execute("CREATE TABLE finlab_taxonomy_tags (symbol TEXT, tag TEXT, tag_type TEXT, source TEXT, lineage_json TEXT)")
    db.execute("CREATE TABLE source_quality_metrics (source TEXT, dataset TEXT, as_of_date TEXT, "
               "freshness_status TEXT, latest_materialization TEXT, metrics_json TEXT)")
    db.execute("INSERT INTO finlab_taxonomy_tags VALUES ('2330', 'old', 'industry', 'finlab.security_categories', '{}')")
    rows = [{"symbol": "2317", "tag": "new", "tag_type": "industry", "source": "finlab.security_categories"}]
    for sql, params in _taxonomy_owner_snapshot_cleanup_statements(
            rows, materialization_id="2026-09-01T00:00:00+00:00", full_snapshot=True)[:-1]:
        db.execute(sql, params)
    assert db.execute("SELECT COUNT(*) FROM finlab_taxonomy_tags").fetchone()[0] == 1


def test_q02_taxonomy_prune_ratio_comes_from_the_environment(monkeypatch) -> None:
    from services.finlab_canonical_materializer import (
        taxonomy_prune_min_retained_ratio,
        taxonomy_prune_skip_escalate_after,
    )

    monkeypatch.delenv("FINLAB_TAXONOMY_PRUNE_MIN_RETAINED_RATIO", raising=False)
    assert taxonomy_prune_min_retained_ratio() == 0.95
    monkeypatch.setenv("FINLAB_TAXONOMY_PRUNE_MIN_RETAINED_RATIO", "0.9")
    assert taxonomy_prune_min_retained_ratio() == 0.9
    monkeypatch.setenv("FINLAB_TAXONOMY_PRUNE_MIN_RETAINED_RATIO", "2")
    assert taxonomy_prune_min_retained_ratio() == 0.95
    monkeypatch.delenv("FINLAB_TAXONOMY_PRUNE_SKIP_ESCALATE_AFTER", raising=False)
    assert taxonomy_prune_skip_escalate_after() == 3
    monkeypatch.setenv("FINLAB_TAXONOMY_PRUNE_SKIP_ESCALATE_AFTER", "5")
    assert taxonomy_prune_skip_escalate_after() == 5
    monkeypatch.setenv("FINLAB_TAXONOMY_PRUNE_SKIP_ESCALATE_AFTER", "0")
    assert taxonomy_prune_skip_escalate_after() == 3


def test_single_day_materialization_does_not_carry_prior_financial_fields() -> None:
    root = _root("fundamental_single_day_snapshot")
    lane = root / "raw" / "fundamental_factor_diversity"
    for field, (date, value) in {
        "pe": ("2026-06-29", 17.8),
        "pb": ("2026-06-29", 4.2),
        "eps": ("2026-01-01", 16.2),
        "roe": ("2026-01-01", 18.4),
        "ebitda": ("2026-01-01", 123456.0),
        "financial_cost": ("2026-01-01", 88.0),
        "operating_expenses": ("2026-01-01", 777.0),
        "revenue": ("2026-01-01", 9999.0),
        "operating_income": ("2026-01-01", 1200.0),
        "net_income": ("2026-01-01", 1000.0),
    }.items():
        _write(lane / f"{field}.parquet", pl.DataFrame({"date": [date], "2330": [value]}))

    financial_rows = build_fundamental_rows(
        root,
        run_id="finlab-v4-test",
        generated_at="2026-06-30T00:00:00+00:00",
        start_date="2026-06-29",
        end_date="2026-06-29",
    )

    valuation_rows = build_valuation_rows(
        root,
        run_id="finlab-v4-test",
        generated_at="2026-06-30T00:00:00+00:00",
        end_date="2026-06-29",
    )

    assert financial_rows == []
    row = next(item for item in valuation_rows if item["stock_id"] == "2330")
    assert row["available_date"] == "2026-06-29"
    assert row["as_of_date"] == "2026-06-29"
    assert row["period"] == "2026-06-29"
    assert row["report_date"] == "2026-06-29"
    assert row["source"] == "finlab.daily_valuation"
    assert row["pe"] == 17.8
    assert row["pb"] == 4.2
    assert row.get("eps") is None
    assert row.get("roe") is None


def test_materialize_outputs_report_nonzero_canonical_rows() -> None:
    root = _root("materialize_outputs")
    _write(root / "raw" / "daily_price" / "close.parquet", pl.DataFrame({"date": ["2026-05-15"], "2330": [100.0]}))
    for field in ["open", "high", "low", "volume", "value"]:
        _write(root / "raw" / "daily_price" / f"{field}.parquet", pl.DataFrame({"date": ["2026-05-15"], "2330": [1.0]}))
    for field, value in {
        "trade_count": 1200.0,
        "avg_price": 100.2,
        "last_bid_price": 99.8,
        "last_ask_price": 100.1,
        "last_bid_volume": 15.0,
        "last_ask_volume": 20.0,
    }.items():
        _write(root / "raw" / "daily_price" / f"{field}.parquet", pl.DataFrame({"date": ["2026-05-15"], "2330": [value]}))
    _write(root / "raw" / "daily_price" / "market_value.parquet", pl.DataFrame({"date": ["2026-05-15"], "2330": [123456789.0]}))
    for field, value in {"adj_open": 0.9, "adj_high": 1.1, "adj_low": 0.8, "adj_close": 99.5}.items():
        _write(root / "raw" / "daily_price" / f"{field}.parquet", pl.DataFrame({"date": ["2026-05-15"], "2330": [value]}))
    _write(root / "raw" / "chip_diversity" / "foreign_net.parquet", pl.DataFrame({"date": ["2026-05-15"], "2330": [1000.0]}))
    for field in ["trust_net", "dealer_self_net", "dealer_hedge_net", "margin_balance", "short_balance"]:
        _write(root / "raw" / "chip_diversity" / f"{field}.parquet", pl.DataFrame({"date": ["2026-05-15"], "2330": [0.0]}))
    for field, value in {
        "foreign_buy": 3000.0,
        "foreign_sell": 2000.0,
        "foreign_dealer_buy": 30.0,
        "foreign_dealer_sell": 10.0,
        "foreign_dealer_net": 20.0,
        "trust_buy": 500.0,
        "trust_sell": 400.0,
        "dealer_self_buy": 70.0,
        "dealer_self_sell": 50.0,
        "dealer_hedge_buy": 40.0,
        "dealer_hedge_sell": 25.0,
    }.items():
        _write(root / "raw" / "chip_diversity" / f"{field}.parquet", pl.DataFrame({"date": ["2026-05-15"], "2330": [value]}))
    for field, value in {
        "margin_buy": 101.0,
        "margin_sell": 92.0,
        "margin_cash_repayment": 3.0,
        "margin_prev_balance": 990.0,
        "margin_limit": 5000.0,
        "short_buy": 11.0,
        "short_sell": 13.0,
        "short_stock_repayment": 2.0,
        "short_prev_balance": 210.0,
        "short_limit": 1000.0,
        "margin_short_offset": 7.0,
        "margin_usage_ratio": 19.8,
        "short_usage_ratio": 21.0,
        "margin_balance_total_buy": 120.0,
        "margin_balance_total_sell": 115.0,
        "margin_balance_total_repayment": 9.0,
        "margin_balance_total_balance": 1800.0,
        "security_lending_prev_balance": 300.0,
        "security_lending_borrow": 33.0,
        "security_lending_return": 12.0,
        "security_lending_delta": 21.0,
        "security_lending_balance": 321.0,
        "security_lending_sell": 15.0,
        "security_lending_sell_return": 4.0,
        "security_lending_sell_balance": 80.0,
        "security_lending_sell_limit": 200.0,
    }.items():
        _write(root / "raw" / "chip_diversity" / f"{field}.parquet", pl.DataFrame({"date": ["2026-05-15"], "2330": [value]}))
    for field, value in {
        "broker_top15_buy": 1500.0,
        "broker_top15_sell": 900.0,
        "broker_buy_sell_ratio": 1.67,
        "broker_balance_index": 0.42,
    }.items():
        _write(root / "raw" / "chip_diversity" / f"{field}.parquet", pl.DataFrame({"date": ["2026-05-15"], "2330": [value]}))
    _write(root / "raw" / "revenue" / "revenue.parquet", pl.DataFrame({"date": ["2026-05-01"], "2330": [100.0]}))
    for field in ["mom", "yoy"]:
        _write(root / "raw" / "revenue" / f"{field}.parquet", pl.DataFrame({"date": ["2026-05-01"], "2330": [1.0]}))

    _write(root / "raw" / "security_master" / "company_basic_info.parquet", pl.DataFrame({
        'symbol': ['2330'], '公司簡稱': ['TSMC'], '市場別': ['sii'], '上市日期': ['1994-09-05'],
        '上櫃日期': [None], '興櫃日期': [None], '__observed_at': ['2026-05-18T00:00:00+00:00'],
    }))
    _write(root / 'raw' / 'security_master' / 'tw_etf_basic_info.parquet', pl.DataFrame({
        'symbol': ['0050'], '證券簡稱': ['元大台灣50'], '上市日期': ['2003-06-30'],
        'ETF詳情頁': ['https://www.twse.com.tw/zh/ETFortune-institute/etfInfo/0050'],
        '__observed_at': ['2026-05-18T00:00:00+00:00'],
    }))
    outputs = materialize_finlab_canonical_outputs(
        root,
        generated_at="2026-05-18T00:00:00+00:00",
        start_date="2026-05-01",
        end_date="2026-05-15",
    )

    assert outputs.manifest["row_counts"]["canonical_market_daily"] == 1
    assert outputs.canonical_market_daily[0]["adj_close"] == 99.5
    assert outputs.canonical_market_daily[0]["market_value"] == 123456789.0
    assert outputs.canonical_market_daily[0]["trade_count"] == 1200.0
    assert outputs.canonical_market_daily[0]["avg_price"] == 100.2
    assert outputs.canonical_market_daily[0]["last_bid_price"] == 99.8
    assert outputs.manifest["row_counts"]["canonical_chip_daily"] == 1
    assert outputs.canonical_chip_daily[0]["foreign_buy"] == 3000.0
    assert outputs.canonical_chip_daily[0]["trust_sell"] == 400.0
    assert outputs.canonical_chip_daily[0]["dealer_buy"] == 110.0
    assert outputs.canonical_chip_daily[0]["dealer_sell"] == 75.0
    assert outputs.canonical_chip_daily[0]["broker_top15_buy"] == 1500.0
    assert outputs.canonical_chip_daily[0]["broker_top15_sell"] == 900.0
    assert outputs.canonical_chip_daily[0]["broker_buy_sell_ratio"] == 1.67
    assert outputs.canonical_chip_daily[0]["broker_balance_index"] == 0.42
    assert outputs.canonical_chip_daily[0]["margin_buy"] == 101.0
    assert outputs.canonical_chip_daily[0]["margin_usage_ratio"] == 19.8
    assert outputs.canonical_chip_daily[0]["short_stock_repayment"] == 2.0
    assert outputs.canonical_chip_daily[0]["margin_balance_total_balance"] == 1800.0
    assert outputs.canonical_chip_daily[0]["security_lending_balance"] == 321.0
    assert outputs.canonical_chip_daily[0]["security_lending_sell_balance"] == 80.0
    assert outputs.manifest["row_counts"]["canonical_revenue_monthly"] == 1
    assert outputs.source_quality_metrics
    statements = build_d1_upsert_statements(outputs)
    assert statements
    assert any("INSERT INTO canonical_market_daily" in sql for sql, _ in statements)
    market_sql = next(sql for sql, _ in statements if "INSERT INTO canonical_market_daily" in sql)
    assert "adj_close" in market_sql
    assert "market_value" in market_sql
    assert "trade_count" in market_sql
    assert "avg_price" in market_sql
    chip_sql = next(sql for sql, _ in statements if "INSERT INTO canonical_chip_daily" in sql)
    assert "foreign_buy" in chip_sql
    assert "dealer_buy" in chip_sql
    assert "broker_balance_index" in chip_sql
    assert "margin_usage_ratio" in chip_sql
    assert "security_lending_balance" in chip_sql
    assert any("INSERT INTO finlab_materialization_manifest" in sql for sql, _ in statements)


def test_d1_upsert_statements_sanitize_non_finite_values() -> None:
    root = _root("non_finite_d1_params")
    _write(root / "raw" / "daily_price" / "close.parquet", pl.DataFrame({"date": ["2026-05-15"], "2330": [math.nan]}))
    for field in ["open", "high", "low", "volume", "value"]:
        _write(root / "raw" / "daily_price" / f"{field}.parquet", pl.DataFrame({"date": ["2026-05-15"], "2330": [1.0]}))

    outputs = materialize_finlab_canonical_outputs(
        root,
        generated_at="2026-05-18T00:00:00+00:00",
        start_date="2026-05-15",
        end_date="2026-05-15",
        datasets=["canonical_market_daily"],
    )

    market_statement = next(
        params
        for sql, params in build_d1_upsert_statements(outputs)
        if "INSERT INTO canonical_market_daily" in sql
    )
    assert market_statement[6] is None


def test_materialize_outputs_can_exclude_emerging_rows_from_daily_primary() -> None:
    root = _root("exclude_emerging")
    for lane in ["daily_price", "emerging_price_diversity"]:
        _write(root / "raw" / lane / "close.parquet", pl.DataFrame({"date": ["2026-06-15"], "2330" if lane == "daily_price" else "6682": [100.0]}))
        for field in ["open", "high", "low", "volume", "value"]:
            _write(root / "raw" / lane / f"{field}.parquet", pl.DataFrame({"date": ["2026-06-15"], "2330" if lane == "daily_price" else "6682": [1.0]}))

    outputs = materialize_finlab_canonical_outputs(
        root,
        generated_at="2026-06-16T00:00:00+00:00",
        start_date="2026-06-15",
        end_date="2026-06-15",
        datasets=["canonical_market_daily"],
        include_emerging=False,
    )

    assert outputs.manifest["filters"]["include_emerging"] is False
    assert outputs.manifest["row_counts"]["canonical_market_daily"] == 1
    assert {row["market_segment"] for row in outputs.canonical_market_daily} == {"LISTED_OTC"}


def test_materialize_outputs_include_institutional_amount_summary() -> None:
    root = _root("institutional_amount")
    categories = ["上市外資及陸資(不含外資自營商)", "上櫃投信"]
    _write(
        root / "raw" / "institutional_amount_summary" / "buy_amount.parquet",
        pl.DataFrame({"date": ["2026-06-05"], categories[0]: [100.0], categories[1]: [30.0]}),
    )
    _write(
        root / "raw" / "institutional_amount_summary" / "sell_amount.parquet",
        pl.DataFrame({"date": ["2026-06-05"], categories[0]: [70.0], categories[1]: [50.0]}),
    )
    _write(
        root / "raw" / "institutional_amount_summary" / "net_amount.parquet",
        pl.DataFrame({"date": ["2026-06-05"], categories[0]: [30.0], categories[1]: [-20.0]}),
    )

    outputs = materialize_finlab_canonical_outputs(
        root,
        generated_at="2026-06-06T00:00:00+00:00",
        start_date="2026-06-05",
        end_date="2026-06-05",
        datasets=["canonical_institutional_amount_daily"],
    )

    assert outputs.manifest["row_counts"]["canonical_institutional_amount_daily"] == 2
    listed_foreign = next(row for row in outputs.canonical_institutional_amount_daily if row["market_segment"] == "LISTED")
    otc_trust = next(row for row in outputs.canonical_institutional_amount_daily if row["market_segment"] == "OTC")
    assert listed_foreign["investor"] == "foreign"
    assert listed_foreign["net_amount"] == 30.0
    assert otc_trust["investor"] == "trust"
    assert otc_trust["net_amount"] == -20.0
    statements = build_d1_upsert_statements(outputs)
    assert any("INSERT INTO canonical_institutional_amount_daily" in sql for sql, _ in statements)


def test_materialize_institutional_amount_summary_fails_on_missing_buy_amount() -> None:
    root = _root("institutional_amount_missing_buy")
    category = "foreign"
    _write(
        root / "raw" / "institutional_amount_summary" / "sell_amount.parquet",
        pl.DataFrame({"date": ["2026-07-03"], category: [70.0]}),
    )
    _write(
        root / "raw" / "institutional_amount_summary" / "net_amount.parquet",
        pl.DataFrame({"date": ["2026-07-03"], category: [30.0]}),
    )

    try:
        materialize_finlab_canonical_outputs(
            root,
            generated_at="2026-07-03T10:30:00+00:00",
            start_date="2026-07-03",
            end_date="2026-07-03",
            datasets=["canonical_institutional_amount_daily"],
        )
    except RuntimeError as exc:
        assert "canonical_institutional_amount_missing_fields" in str(exc)
        assert "buy_amount" in str(exc)
    else:
        raise AssertionError("institutional amount materialization must fail closed on partial source fields")


def test_materialize_outputs_include_regime_context_market_index_and_futures() -> None:
    root = _root("regime_context")
    _write(
        root / "raw" / "regime_context" / "tw_stock_market_ind.parquet",
        pl.DataFrame({"date": ["2026-06-26"], "加權指數": [22500.0], "櫃買指數": [280.5]}),
    )
    _write(
        root / "raw" / "regime_context" / "futures_contract_month.parquet",
        pl.DataFrame({"date": ["2026-06-26"], "TX": ["202607"]}),
    )
    _write(
        root / "raw" / "regime_context" / "futures_close.parquet",
        pl.DataFrame({"date": ["2026-06-26"], "TX": [22480.0]}),
    )
    _write(
        root / "raw" / "regime_context" / "business_signal_score.parquet",
        pl.DataFrame({"date": ["2026-05-01"], "景氣對策信號(分)": [39.0]}),
    )
    _write(
        root / "raw" / "regime_context" / "tw_option_put_call_ratio.parquet",
        pl.DataFrame({"date": ["2026-06-26"], "pcr": [0.9]}),
    )
    _write(
        root / "raw" / "regime_context" / "tw_taifex_futures_large_trader.parquet",
        pl.DataFrame({"date": ["2026-06-26"], "symbol": ["臺股期貨(TX+MTX/4+TMF/20)"],
                      "到期月份(週別)": ["所有契約"], "net_position": [2315.0]}),
    )
    _write(
        root / "raw" / "regime_context" / "futures_inst_net_oi_amount_k.parquet",
        pl.DataFrame({"date": ["2026-06-26"], "foreign": [128000.0]}),
    )
    _write(
        root / "raw" / "global_context" / "world_close.parquet",
        pl.DataFrame({"date": ["2026-06-26"], "USDTWD": [31.825]}),
    )
    _write(
        root / "raw" / "global_context" / "world_adj_close.parquet",
        pl.DataFrame({"date": ["2026-06-26"], "USDTWD": [31.8]}),
    )

    outputs = materialize_finlab_canonical_outputs(
        root,
        generated_at="2026-06-27T00:00:00+00:00",
        start_date="2026-05-01",
        end_date="2026-06-27",
        datasets=[
            "canonical_market_index_daily",
            "canonical_futures_daily",
            "canonical_regime_context_daily",
        ],
    )

    assert outputs.manifest["row_counts"]["canonical_market_index_daily"] == 2
    assert outputs.manifest["row_counts"]["canonical_futures_daily"] == 1
    assert outputs.manifest["row_counts"]["canonical_regime_context_daily"] == 6
    assert {row["symbol"] for row in outputs.canonical_market_index_daily} == {"TWII", "TWOII"}
    assert outputs.canonical_futures_daily[0]["symbol"] == "TXF"
    context_fields = {(row["dataset"], row["field"]) for row in outputs.canonical_regime_context_daily}
    assert ("tw_business_indicators", "business_signal_score") in context_fields
    assert ("tw_option_put_call_ratio", "pcr") in context_fields
    assert ("tw_taifex_futures_large_trader", "net_position") in context_fields
    assert ("futures_institutional_investors_trading_summary", "futures_inst_net_oi_amount_k") in context_fields
    assert ("world_index", "world_close") in context_fields
    assert ("world_index", "world_adj_close") in context_fields
    statements = build_d1_upsert_statements(outputs)
    assert any("INSERT INTO canonical_market_index_daily" in sql for sql, _ in statements)
    assert any("INSERT INTO canonical_futures_daily" in sql for sql, _ in statements)
    assert any("INSERT INTO canonical_regime_context_daily" in sql for sql, _ in statements)


def test_large_trader_regime_context_preserves_contract_expiry_scope() -> None:
    root = _root("large_trader_expiry_scope")
    _write(
        root / "raw" / "regime_context" / "tw_taifex_futures_large_trader.parquet",
        pl.DataFrame(
            {
                "date": ["2026-06-30", "2026-06-30", "2026-06-30"],
                "symbol": [
                    "臺股期貨(TX+MTX/4+TMF/20)",
                    "臺股期貨(TX+MTX/4+TMF/20)",
                    "臺股期貨(TX+MTX/4+TMF/20)",
                ],
                "到期月份(週別)": ["所有契約", "202607", "週契約"],
                "買方前五大交易人部位數": [68607.0, 68561.0, 16.0],
                "賣方前五大交易人部位數": [60602.0, 59479.0, 19.0],
                "全市場未沖銷部位數": [117672.0, 111735.0, 22.0],
            }
        ),
    )

    outputs = materialize_finlab_canonical_outputs(
        root,
        generated_at="2026-07-01T00:00:00+00:00",
        start_date="2026-06-30",
        end_date="2026-06-30",
        datasets=["canonical_regime_context_daily"],
    )

    rows = [
        row for row in outputs.canonical_regime_context_daily
        if row["dataset"] == "tw_taifex_futures_large_trader"
    ]
    categories = {row["category"] for row in rows}
    assert "臺股期貨(TX+MTX/4+TMF/20) / 所有契約" in categories
    assert "臺股期貨(TX+MTX/4+TMF/20) / 202607" in categories
    assert "臺股期貨(TX+MTX/4+TMF/20) / 週契約" in categories
    assert all(row["field"] != "到期月份(週別)" for row in rows)
    all_contract_buy = next(
        row for row in rows
        if row["category"].endswith("所有契約") and row["field"] == "買方前五大交易人部位數"
    )
    weekly_oi = next(
        row for row in rows
        if row["category"].endswith("週契約") and row["field"] == "全市場未沖銷部位數"
    )
    assert all_contract_buy["value"] == 68607.0
    assert weekly_oi["value"] == 22.0


def test_option_large_trader_regime_context_preserves_option_type_scope() -> None:
    root = _root("option_large_trader_option_type_scope")
    symbol = "\u81fa\u6307"
    option_type_col = "\u8cb7\u8ce3\u6b0a"
    expiry_col = "\u5230\u671f\u6708\u4efd(\u9031\u5225)"
    all_contracts = "\u6240\u6709\u5951\u7d04"
    call = "\u8cb7\u6b0a"
    put = "\u8ce3\u6b0a"
    buy_top5_col = "\u8cb7\u65b9\u524d\u4e94\u5927\u4ea4\u6613\u4eba\u90e8\u4f4d\u6578"
    sell_top5_col = "\u8ce3\u65b9\u524d\u4e94\u5927\u4ea4\u6613\u4eba\u90e8\u4f4d\u6578"
    market_oi_col = "\u5168\u5e02\u5834\u672a\u6c96\u92b7\u90e8\u4f4d\u6578"
    _write(
        root / "raw" / "regime_context" / "tw_taifex_option_large_trader.parquet",
        pl.DataFrame(
            {
                "date": ["2026-07-02", "2026-07-02"],
                "symbol": [symbol, symbol],
                option_type_col: [call, put],
                expiry_col: [all_contracts, all_contracts],
                buy_top5_col: [24784.0, 26588.0],
                sell_top5_col: [27639.0, 34754.0],
                market_oi_col: [72364.0, 87173.0],
            }
        ),
    )

    outputs = materialize_finlab_canonical_outputs(
        root,
        generated_at="2026-07-03T00:00:00+00:00",
        start_date="2026-07-02",
        end_date="2026-07-02",
        datasets=["canonical_regime_context_daily"],
    )

    rows = [
        row for row in outputs.canonical_regime_context_daily
        if row["dataset"] == "tw_taifex_option_large_trader"
    ]
    categories = {row["category"] for row in rows}
    assert f"{symbol} / {call} / {all_contracts}" in categories
    assert f"{symbol} / {put} / {all_contracts}" in categories
    assert all(row["field"] != option_type_col for row in rows)
    assert all(row["field"] != expiry_col for row in rows)
    call_market_oi = next(
        row for row in rows
        if row["category"] == f"{symbol} / {call} / {all_contracts}" and row["field"] == market_oi_col
    )
    put_market_oi = next(
        row for row in rows
        if row["category"] == f"{symbol} / {put} / {all_contracts}" and row["field"] == market_oi_col
    )
    assert call_market_oi["value"] == 72364.0
    assert put_market_oi["value"] == 87173.0


def test_large_trader_d1_rows_keep_only_contract_category_scope() -> None:
    from services.finlab_canonical_materializer import regime_context_d1_category_scope

    contract = json.loads((Path(__file__).resolve().parents[2] / "data" / "finlab_source_contract.json").read_text("utf-8"))
    scope = contract["lanes"]["regime_context"]["d1_category_scope"]
    assert regime_context_d1_category_scope() == {dataset: tuple(parts) for dataset, parts in scope.items()}
    assert set(scope) == {"tw_taifex_futures_large_trader", "tw_taifex_option_large_trader"}

    root = _root("large_trader_d1_category_scope")
    expiry, buy5, oi = "到期月份(週別)", "買方前五大交易人部位數", "全市場未沖銷部位數"
    _write(
        root / "raw" / "regime_context" / "tw_taifex_futures_large_trader.parquet",
        pl.DataFrame({
            "date": ["2026-11-24"] * 3,
            "symbol": ["臺股期貨(TX+MTX/4+TMF/20)", "萬海期貨", "澳幣兌美元期貨"],
            expiry: ["所有契約", "所有契約", "202612"],
            buy5: [68607.0, 120.0, 30.0],
            oi: [117672.0, 900.0, 80.0],
        }),
    )
    _write(
        root / "raw" / "regime_context" / "tw_taifex_option_large_trader.parquet",
        pl.DataFrame({
            "date": ["2026-11-24"] * 2,
            "symbol": ["臺指", "鴻海"],
            "買賣權": ["買權", "買權"],
            expiry: ["所有契約", "所有契約"],
            buy5: [24784.0, 10.0],
            oi: [72364.0, 50.0],
        }),
    )
    _write(
        root / "raw" / "regime_context" / "tw_option_put_call_ratio.parquet",
        pl.DataFrame({"date": ["2026-11-24"], "pcr": [0.9]}),
    )

    outputs = materialize_finlab_canonical_outputs(
        root,
        generated_at="2026-11-25T00:00:00+00:00",
        start_date="2026-11-24",
        end_date="2026-11-24",
        datasets=["canonical_regime_context_daily"],
    )

    categories = {(row["dataset"], row["category"]) for row in outputs.canonical_regime_context_daily}
    assert categories == {
        ("tw_taifex_futures_large_trader", "臺股期貨(TX+MTX/4+TMF/20) / 所有契約"),
        ("tw_taifex_option_large_trader", "臺指 / 買權 / 所有契約"),
        ("tw_option_put_call_ratio", "market"),
    }
    # 2 fields x 2 kept large-trader categories + pcr; receipts and D1 rows count the same kept rows.
    assert outputs.manifest["row_counts"]["canonical_regime_context_daily"] == 5
    statements = build_d1_upsert_statements(outputs)
    written = [params for sql, params in statements if "INSERT INTO canonical_regime_context_daily" in sql]
    flat = [str(value) for params in written for value in params]
    assert not any("萬海" in value or "鴻海" in value or "澳幣" in value for value in flat)
    receipts = [params for sql, params in statements if "finlab_materialization_receipts_v1" in sql
                and params[2] == "canonical_regime_context_daily"]
    assert [params[5] for params in receipts] == [5]


def test_futures_rows_keep_regular_and_after_hours_sessions_separate() -> None:
    root = _root("regime_context_futures_sessions")
    _write(
        root / "raw" / "regime_context" / "futures_contract_month.parquet",
        pl.DataFrame({"date": ["2026-06-29"], "TX一般": ["202607"], "TX盤後": ["202607"]}),
    )
    _write(
        root / "raw" / "regime_context" / "futures_close.parquet",
        pl.DataFrame({"date": ["2026-06-29"], "TX一般": [45550.0], "TX盤後": [44995.0]}),
    )

    outputs = materialize_finlab_canonical_outputs(
        root,
        generated_at="2026-06-30T00:00:00+00:00",
        start_date="2026-06-29",
        end_date="2026-06-29",
        datasets=["canonical_futures_daily"],
    )

    by_session = {row["session"]: row for row in outputs.canonical_futures_daily}
    assert outputs.manifest["row_counts"]["canonical_futures_daily"] == 2
    assert by_session["day"]["close"] == 45550.0
    assert by_session["night"]["close"] == 44995.0


def test_market_index_single_score_column_is_not_treated_as_twii() -> None:
    root = _root("regime_context_market_index_score_alias")
    _write(
        root / "raw" / "regime_context" / "tw_stock_market_ind.parquet",
        pl.DataFrame({"date": ["2026-06-26"], "score": [5.0]}),
    )

    outputs = materialize_finlab_canonical_outputs(
        root,
        generated_at="2026-06-27T00:00:00+00:00",
        start_date="2026-06-20",
        end_date="2026-06-27",
        datasets=["canonical_market_index_daily"],
    )

    assert outputs.manifest["row_counts"]["canonical_market_index_daily"] == 0
    assert outputs.canonical_market_index_daily == []


def test_materialize_outputs_include_finlab_taiex_total_index() -> None:
    root = _root("finlab_taiex_total_index")
    regime_dir = root / "raw" / "regime_context"
    _write(regime_dir / "taiex_open.parquet", pl.DataFrame({"date": ["2026-06-30"], "TAIEX": [45165.80]}))
    _write(regime_dir / "taiex_high.parquet", pl.DataFrame({"date": ["2026-06-30"], "TAIEX": [46637.86]}))
    _write(regime_dir / "taiex_low.parquet", pl.DataFrame({"date": ["2026-06-30"], "TAIEX": [45165.80]}))
    _write(regime_dir / "taiex_close.parquet", pl.DataFrame({"date": ["2026-06-30"], "TAIEX": [46125.91]}))

    outputs = materialize_finlab_canonical_outputs(
        root,
        generated_at="2026-07-01T00:00:00+00:00",
        start_date="2026-06-30",
        end_date="2026-06-30",
        datasets=["canonical_market_index_daily"],
    )

    assert outputs.manifest["row_counts"]["canonical_market_index_daily"] == 1
    row = outputs.canonical_market_index_daily[0]
    assert row["symbol"] == "TWII"
    assert row["source"] == "finlab.taiex_total_index"
    assert row["close"] == 46125.91
    assert row["open"] == 45165.80


def test_market_index_prefers_finlab_taiex_over_official_same_date() -> None:
    root = _root("finlab_taiex_preferred_over_official")
    regime_dir = root / "raw" / "regime_context"
    _write(regime_dir / "taiex_close.parquet", pl.DataFrame({"date": ["2026-06-30"], "TAIEX": [46125.91]}))
    _write(
        regime_dir / "official_twse_index.parquet",
        pl.DataFrame(
            {
                "date": ["2026-06-30"],
                "symbol": ["TWII"],
                "name": ["發行量加權股價指數"],
                "close": [46000.00],
            }
        ),
    )

    outputs = materialize_finlab_canonical_outputs(
        root,
        generated_at="2026-07-01T00:00:00+00:00",
        start_date="2026-06-30",
        end_date="2026-06-30",
        datasets=["canonical_market_index_daily"],
    )

    assert outputs.manifest["row_counts"]["canonical_market_index_daily"] == 1
    row = outputs.canonical_market_index_daily[0]
    assert row["symbol"] == "TWII"
    assert row["source"] == "finlab.taiex_total_index"
    assert row["close"] == 46125.91


def test_materialize_outputs_include_official_twse_index_artifact() -> None:
    root = _root("official_twse_index")
    _write(
        root / "raw" / "regime_context" / "official_twse_index.parquet",
        pl.DataFrame(
            {
                "date": ["2026-06-29"],
                "symbol": ["TWII"],
                "name": ["發行量加權股價指數"],
                "close": [44999.90],
                "change": [428.14],
                "change_pct": [0.96],
            }
        ),
    )

    outputs = materialize_finlab_canonical_outputs(
        root,
        generated_at="2026-06-30T00:00:00+00:00",
        start_date="2026-06-29",
        end_date="2026-06-29",
        datasets=["canonical_market_index_daily"],
    )

    assert outputs.manifest["row_counts"]["canonical_market_index_daily"] == 1
    assert outputs.canonical_market_index_daily[0]["symbol"] == "TWII"
    assert outputs.canonical_market_index_daily[0]["close"] == 44999.90
    assert outputs.canonical_market_index_daily[0]["source"] == "twse.mi_5mins_hist.official"
    statements = build_d1_upsert_statements(outputs)
    assert any(params[0] == "TWII" for sql, params in statements if "INSERT INTO canonical_market_index_daily" in sql)


def test_regime_context_keeps_monthly_business_signal_outside_daily_window() -> None:
    root = _root("regime_context_monthly_business_signal")
    _write(
        root / "raw" / "regime_context" / "business_signal_score.parquet",
        pl.DataFrame({"date": ["2026-05-01"], "景氣對策信號(分)": [39.0]}),
    )
    _write(
        root / "raw" / "regime_context" / "tw_option_put_call_ratio.parquet",
        pl.DataFrame({"date": ["2026-06-26"], "pcr": [0.9]}),
    )

    outputs = materialize_finlab_canonical_outputs(
        root,
        generated_at="2026-06-27T00:00:00+00:00",
        start_date="2026-06-20",
        end_date="2026-06-27",
        datasets=["canonical_regime_context_daily"],
    )

    fields = {
        (row["dataset"], row["field"], row["date"], row["value"])
        for row in outputs.canonical_regime_context_daily
    }
    assert ("tw_business_indicators", "business_signal_score", "2026-05-01", 39.0) in fields
    assert ("tw_option_put_call_ratio", "pcr", "2026-06-26", 0.9) in fields


def test_materialize_outputs_include_official_tpex_index_artifact() -> None:
    root = _root("official_tpex_index")
    _write(
        root / "raw" / "regime_context" / "official_tpex_index.parquet",
        pl.DataFrame(
            {
                "date": ["2026-06-26"],
                "symbol": ["TWOII"],
                "name": ["櫃買指數"],
                "close": [415.26],
                "change": [-24.58],
            }
        ),
    )

    outputs = materialize_finlab_canonical_outputs(
        root,
        generated_at="2026-06-27T00:00:00+00:00",
        start_date="2026-06-26",
        end_date="2026-06-26",
        datasets=["canonical_market_index_daily"],
    )

    assert outputs.manifest["row_counts"]["canonical_market_index_daily"] == 1
    assert outputs.canonical_market_index_daily[0]["symbol"] == "TWOII"
    assert outputs.canonical_market_index_daily[0]["source"] == "tpex.openapi.tpex_index"


def test_market_summary_rows_materialize_market_level_margin_amounts() -> None:
    root = _root("market_summary")
    _write(
        root / "raw" / "market_summary" / "twse_margin_trading_summary.parquet",
        pl.DataFrame(
            {
                "date": ["2026-06-26", "2026-06-26", "2026-06-26"],
                "market_segment": ["LISTED", "LISTED", "LISTED"],
                "item": ["融資(交易單位)", "融券(交易單位)", "融資金額(仟元)"],
                "買進": [209790.0, 10000.0, 15_000_000.0],
                "賣出": [160478.0, 9000.0, 14_000_000.0],
                "現金(券)償還": [17028.0, 1000.0, 500_000.0],
                "今日餘額": [8_826_342.0, 203_932.0, 590_925_882.0],
            }
        ),
    )

    rows = build_market_summary_rows(
        root,
        run_id="finlab-v4-test",
        generated_at="2026-06-27T00:00:00+00:00",
        start_date="2026-06-26",
        end_date="2026-06-26",
    )

    assert len(rows) == 1
    row = rows[0]
    assert row["market_segment"] == "LISTED"
    assert row["margin_balance_units"] == 8_826_342.0
    assert row["margin_balance_value"] == 590_925_882_000.0
    assert row["short_balance_units"] == 203_932.0

    outputs = materialize_finlab_canonical_outputs(
        root,
        generated_at="2026-06-27T00:00:00+00:00",
        start_date="2026-06-26",
        end_date="2026-06-26",
        datasets=["canonical_market_summary_daily"],
    )
    assert outputs.manifest["row_counts"] == {"canonical_market_summary_daily": 1}
    statements = build_d1_upsert_statements(outputs)
    assert any("INSERT INTO canonical_market_summary_daily" in sql for sql, _ in statements)


def test_materialize_outputs_can_apply_revenue_dataset_only() -> None:
    root = _root("materialize_revenue_only")
    _write(root / "raw" / "revenue" / "revenue.parquet", pl.DataFrame({"date": ["2026-05-01"], "2330": [100.0]}))
    for field, value in {
        "previous_month_revenue": 90.0,
        "last_year_month_revenue": 80.0,
        "mom": 11.1,
        "yoy": 25.0,
        "cumulative_revenue": 500.0,
        "last_year_cumulative_revenue": 430.0,
        "previous_comparison_pct": 16.3,
    }.items():
        _write(root / "raw" / "revenue" / f"{field}.parquet", pl.DataFrame({"date": ["2026-05-01"], "2330": [value]}))

    outputs = materialize_finlab_canonical_outputs(
        root,
        generated_at="2026-05-18T00:00:00+00:00",
        start_date="2026-05-01",
        end_date="2026-05-31",
        datasets=["canonical_revenue_monthly"],
    )

    assert outputs.manifest["row_counts"] == {"canonical_revenue_monthly": 1}
    assert outputs.canonical_market_daily == []
    assert outputs.canonical_chip_daily == []
    assert outputs.canonical_revenue_monthly[0]["stock_id"] == "2330"
    assert outputs.canonical_revenue_monthly[0]["previous_month_revenue"] == 90.0
    assert outputs.canonical_revenue_monthly[0]["last_year_cumulative_revenue"] == 430.0
    assert outputs.canonical_revenue_monthly[0]["previous_comparison_pct"] == 16.3
    assert outputs.source_quality_metrics[0]["dataset"] == "canonical_revenue_monthly"
    revenue_sql = next(sql for sql, _ in build_d1_upsert_statements(outputs) if "INSERT INTO canonical_revenue_monthly" in sql)
    assert outputs.canonical_revenue_monthly[0]["knowledge_time"] == "2026-05-18T00:00:00+00:00"
    assert outputs.canonical_revenue_monthly[0]["payload_checksum"].startswith("sha256:")
    observation_sql = next(
        sql for sql, _ in build_market_domain_insert_statements(outputs)
        if "INSERT INTO canonical_revenue_observations_v2" in sql
    )
    assert not any(
        "INSERT INTO canonical_revenue_observations_v2" in sql
        for sql, _ in build_d1_upsert_statements(outputs)
    )
    assert "ON CONFLICT(stock_id, revenue_month, source, payload_checksum) DO NOTHING" in observation_sql
    assert "knowledge_time" in observation_sql
    assert "previous_month_revenue" in revenue_sql
    assert "last_year_cumulative_revenue" in revenue_sql


def test_materialize_outputs_include_finlab_fundamental_capital_fields() -> None:
    root = _root("fundamental_features")
    lane = root / "raw" / "fundamental_factor_diversity"
    fields = {
        "revenue_growth_yoy": 12.5,
        "gross_margin": 53.2,
        "operating_margin": 42.1,
        "roe": 25.3,
        "eps": 9.87,
        "pe": 18.5,
        "pb": 4.2,
        "dividend_yield": 2.1,
        "debt_ratio": 38.4,
        "current_ratio": 210.0,
        "operating_cash_flow": 1_000_000.0,
        "roa": 13.5,
        "roa_comprehensive": 12.8,
        "roe_comprehensive": 24.1,
        "ebitda": 2_500_000.0,
        "free_cash_flow": 800_000.0,
        "ebitda_margin": 45.0,
        "pretax_margin": 39.5,
        "net_margin": 31.2,
        "non_operating_income_revenue_ratio": 1.3,
        "berry_ratio": 1.8,
        "operating_expense_ratio": 8.2,
        "sales_expense_ratio": 2.1,
        "admin_expense_ratio": 3.2,
        "rd_expense_ratio": 4.7,
        "cash_flow_ratio": 28.4,
        "tax_rate": 17.0,
        "sales_per_share": 110.5,
        "operating_income_per_share": 46.0,
        "comprehensive_income_per_share": 10.4,
        "liabilities_to_equity": 33.3,
        "equity_to_assets": 61.2,
        "gross_margin_growth": 6.1,
        "operating_income_growth": 5.9,
        "pretax_income_growth": 4.8,
        "net_income_growth": 4.2,
        "recurring_income_growth": 3.7,
        "total_assets_growth": 8.6,
        "equity_growth": 7.4,
        "quick_ratio": 180.0,
        "interest_expense_ratio": 0.9,
        "total_asset_turnover": 0.61,
        "receivables_turnover": 5.4,
        "inventory_turnover": 7.8,
        "fixed_asset_turnover": 1.2,
        "equity_turnover": 0.95,
        "revenue": 9_900_000.0,
        "operating_income": 4_100_000.0,
        "net_income": 3_300_000.0,
        "financial_cost": 120_000.0,
        "operating_expenses": 700_000.0,
        "cash_flow_per_share": 4.2,
        "pretax_income_per_share": 11.3,
        "property_plant_equipment": 12_300_000.0,
        "working_capital": 5_500_000.0,
        "current_liabilities": 6_700_000.0,
        "operating_cash_flow_statement": 1_100_000.0,
        "capital_amount": 259_303_800.0,
        "common_stock_capital": 259_303_800.0,
        "preferred_stock_capital": 0.0,
        "total_assets": 4_000_000_000.0,
        "total_liabilities": 1_000_000_000.0,
        "equity_parent": 3_000_000_000.0,
    }
    for field, value in fields.items():
        _write(lane / f"{field}.parquet", pl.DataFrame({"date": ["2026-03-31"], "2330": [value]}))

    outputs = materialize_finlab_canonical_outputs(
        root,
        generated_at="2026-06-27T00:00:00+00:00",
        start_date="2026-03-01",
        end_date="2026-03-31",
        datasets=["canonical_fundamental_features"],
    )

    assert outputs.manifest["row_counts"] == {"canonical_fundamental_features": 2}
    row = next(
        item for item in outputs.canonical_fundamental_features
        if item["source"] == "finlab.fundamental_factor_diversity"
    )
    valuation = next(
        item for item in outputs.canonical_fundamental_features
        if item["source"] == "finlab.daily_valuation"
    )
    assert row["stock_id"] == "2330"
    assert row["gross_margin"] == 53.2
    assert row["pe"] is None
    assert row["pb"] is None
    assert row["dividend_yield"] is None
    assert valuation["pe"] == 18.5
    assert valuation["pb"] == 4.2
    assert valuation["dividend_yield"] == 2.1
    assert row["revenue"] == 9_900_000_000.0
    assert row["operating_income"] == 4_100_000_000.0
    assert row["net_income"] == 3_300_000_000.0
    assert row["ebitda"] == 2_500_000.0
    assert row["roa_comprehensive"] == 12.8
    assert row["roe_comprehensive"] == 24.1
    assert row["net_margin"] == 31.2
    assert row["quick_ratio"] == 180.0
    assert row["inventory_turnover"] == 7.8
    assert row["financial_cost"] == 120_000_000.0
    assert row["cash_flow_per_share"] == 4.2
    assert row["property_plant_equipment"] == 12_300_000_000.0
    assert row["current_liabilities"] == 6_700_000_000.0
    assert row["operating_cash_flow_statement"] == 1_100_000_000.0
    assert row["capital_amount"] == 259_303_800_000.0
    assert row["source"] == "finlab.fundamental_factor_diversity"
    assert json.loads(row["lineage_json"])["date_alignment"] == "finlab_deadline"
    assert json.loads(valuation["lineage_json"])["row_owner"] == "daily_valuation"
    statements = build_d1_upsert_statements(outputs)
    assert any("INSERT INTO canonical_fundamental_features" in sql for sql, _ in statements)
    fundamental_sql = next(sql for sql, _ in statements if "INSERT INTO canonical_fundamental_features" in sql)
    assert "revenue" in fundamental_sql
    assert "operating_income" in fundamental_sql
    assert "net_income" in fundamental_sql
    assert "net_margin" in fundamental_sql
    assert "inventory_turnover" in fundamental_sql


def test_fundamental_materialization_drops_valuation_only_daily_rows() -> None:
    root = _root("fundamental_valuation_only_daily")
    lane = root / "raw" / "fundamental_factor_diversity"
    _write(
        lane / "pe.parquet",
        pl.DataFrame({"date": ["2026-06-27", "2026-06-29"], "2330": [18.2, 18.5]}),
    )
    _write(
        lane / "pb.parquet",
        pl.DataFrame({"date": ["2026-06-27", "2026-06-29"], "2330": [4.1, 4.2]}),
    )
    _write(
        lane / "dividend_yield.parquet",
        pl.DataFrame({"date": ["2026-06-27", "2026-06-29"], "2330": [2.0, 2.1]}),
    )
    _write(
        lane / "ebitda.parquet",
        pl.DataFrame({"date": ["2026-04-01"], "2330": [2_500_000.0]}),
    )

    rows = build_fundamental_rows(
        root,
        run_id="finlab-v4-test",
        generated_at="2026-06-30T00:00:00+00:00",
        start_date="2026-04-01",
        end_date="2026-06-29",
    )

    assert len(rows) == 1
    assert rows[0]["available_date"] == "2026-04-01"
    assert rows[0]["ebitda"] == 2_500_000.0


def test_fundamental_materialization_keeps_single_day_valuation_snapshot() -> None:
    root = _root("fundamental_single_day_valuation_snapshot")
    lane = root / "raw" / "fundamental_factor_diversity"
    _write(
        lane / "pe.parquet",
        pl.DataFrame({"date": ["2026-06-27", "2026-06-29"], "2330": [18.2, 18.5]}),
    )
    _write(
        lane / "pb.parquet",
        pl.DataFrame({"date": ["2026-06-27", "2026-06-29"], "2330": [4.1, 4.2]}),
    )

    outputs = materialize_finlab_canonical_outputs(
        root,
        generated_at="2026-06-29T18:30:00+08:00",
        start_date="2026-06-29",
        end_date="2026-06-29",
        datasets=["canonical_fundamental_features"],
    )

    assert outputs.manifest["row_counts"] == {"canonical_fundamental_features": 1}
    row = outputs.canonical_fundamental_features[0]
    assert row["stock_id"] == "2330"
    assert row["period"] == "2026-06-29"
    assert row["available_date"] == "2026-06-29"
    assert row["pe"] == 18.5
    assert row["pb"] == 4.2
    assert row.get("gross_margin") is None
    assert row["source"] == "finlab.daily_valuation"


def test_fundamental_materialization_keeps_pb_only_snapshot_with_owned_period() -> None:
    root = _root("fundamental_single_day_pb_only_snapshot")
    lane = root / "raw" / "fundamental_factor_diversity"
    _write(
        lane / "pe.parquet",
        pl.DataFrame({"date": ["2026-07-09"], "1101": [None], "2330": [18.5]}),
    )
    _write(
        lane / "pb.parquet",
        pl.DataFrame({"date": ["2026-07-09"], "1101": [0.72], "2330": [4.2]}),
    )

    rows = build_valuation_rows(
        root,
        run_id="finlab-v4-pb-only-test",
        generated_at="2026-07-10T13:00:00+00:00",
        end_date="2026-07-09",
    )

    pb_only = next(row for row in rows if row["stock_id"] == "1101")
    assert pb_only["pe"] is None
    assert pb_only["pb"] == 0.72
    assert pb_only["period"] == "2026-07-09"
    assert pb_only["report_date"] == "2026-07-09"
    assert pb_only["available_date"] == "2026-07-09"
    assert pb_only["as_of_date"] == "2026-07-09"
    assert pb_only["source"] == "finlab.daily_valuation"


def test_fundamental_d1_statement_preflight_rejects_null_period() -> None:
    root = _root("fundamental_null_period_preflight")
    lane = root / "raw" / "fundamental_factor_diversity"
    _write(
        lane / "pb.parquet",
        pl.DataFrame({"date": ["2026-07-09"], "1101": [0.72]}),
    )
    outputs = materialize_finlab_canonical_outputs(
        root,
        generated_at="2026-07-10T13:00:00+00:00",
        start_date="2026-07-09",
        end_date="2026-07-09",
        datasets=["canonical_fundamental_features"],
    )
    outputs.canonical_fundamental_features[0]["period"] = None

    with pytest.raises(ValueError, match="missing required D1 columns: period"):
        build_d1_upsert_statements(outputs)


def test_fundamental_materialization_drops_all_null_sparse_dates() -> None:
    root = _root("fundamental_sparse_null_dates")
    lane = root / "raw" / "fundamental_factor_diversity"
    _write(lane / "gross_margin.parquet", pl.DataFrame({"date": ["2026-01-01", "2026-06-02"], "2330": [66.2, None]}))
    _write(lane / "eps.parquet", pl.DataFrame({"date": ["2026-01-01", "2026-06-02"], "2330": [22.0, None]}))
    _write(lane / "capital_amount.parquet", pl.DataFrame({"date": ["2026-01-01", "2026-06-02"], "2330": [259_303_800.0, None]}))

    outputs = materialize_finlab_canonical_outputs(
        root,
        generated_at="2026-06-29T00:00:00+00:00",
        start_date="2026-01-01",
        end_date="2026-06-02",
        datasets=["canonical_fundamental_features"],
    )

    assert outputs.manifest["row_counts"] == {"canonical_fundamental_features": 1}
    assert outputs.canonical_fundamental_features[0]["available_date"] == "2026-01-01"
    assert outputs.canonical_fundamental_features[0]["capital_amount"] == 259_303_800_000.0


def test_fundamental_materialization_accepts_finlab_deadline_datetime_index() -> None:
    root = _root("fundamental_deadline_datetime_index")
    lane = root / "raw" / "fundamental_factor_diversity"
    _write(
        lane / "gross_margin.parquet",
        pl.DataFrame({
            "2330": [53.2],
            "__index_level_0__": [datetime(2026, 6, 1)],
        }),
    )

    rows = build_fundamental_rows(
        root,
        run_id="finlab-deadline-datetime-index-test",
        generated_at="2026-07-17T00:00:00+00:00",
        start_date="2026-06-01",
        end_date="2026-06-01",
    )

    assert len(rows) == 1
    assert rows[0]["stock_id"] == "2330"
    assert rows[0]["gross_margin"] == 53.2
    assert rows[0]["available_date"] == "2026-06-01"
    assert json.loads(rows[0]["lineage_json"])["date_alignment"] == "finlab_deadline"


def test_fundamental_d1_upserts_pack_ten_rows_per_statement() -> None:
    root = _root("fundamental_multi_row_upsert")
    lane = root / "raw" / "fundamental_factor_diversity"
    symbols = [str(2300 + offset) for offset in range(11)]
    _write(
        lane / "gross_margin.parquet",
        pl.DataFrame({"date": ["2026-06-01"], **{symbol: [50.0 + index] for index, symbol in enumerate(symbols)}}),
    )
    outputs = materialize_finlab_canonical_outputs(
        root,
        generated_at="2026-07-17T00:00:00+00:00",
        start_date="2026-06-01",
        end_date="2026-06-01",
        datasets=["canonical_fundamental_features"],
    )

    statements = [
        (sql, params)
        for sql, params in build_d1_upsert_statements(outputs)
        if sql.startswith("INSERT INTO canonical_fundamental_features")
    ]

    assert len(statements) == 2
    assert len(statements[0][1]) == 1
    assert len(statements[1][1]) == 1
    assert len(json.loads(statements[0][1][0])) == 10
    assert len(json.loads(statements[1][1][0])) == 1
    assert "FROM json_each(?) WHERE 1" in statements[0][0]


def test_json_multi_row_upsert_executes_and_updates_in_sqlite() -> None:
    from services.finlab_canonical_materializer import _row_statements

    rows = [
        {"stock_id": "2330", "period": "2026-06-01", "value": 1.0},
        {"stock_id": "2317", "period": "2026-06-01", "value": 2.0},
    ]
    sql, params = _row_statements(
        "sample_fundamentals",
        rows,
        ["stock_id", "period", "value"],
        ["stock_id", "period"],
        ["value"],
        required_columns=["stock_id", "period"],
        rows_per_statement=10,
    )[0]
    db = sqlite3.connect(":memory:")
    db.execute("CREATE TABLE sample_fundamentals (stock_id TEXT, period TEXT, value REAL, PRIMARY KEY(stock_id, period))")
    db.execute(sql, params)
    db.execute(sql, [json.dumps([["2330", "2026-06-01", 3.0]])])

    assert db.execute("SELECT stock_id, value FROM sample_fundamentals ORDER BY stock_id").fetchall() == [
        ("2317", 2.0),
        ("2330", 3.0),
    ]


def test_canonical_upsert_keeps_stored_adjusted_prices_when_the_run_has_none() -> None:
    """A run whose adjusted prices failed (e.g. the rights source) must not erase them in the window."""
    from services.finlab_canonical_materializer import FinLabCanonicalOutputs

    def outputs(close, adj):
        row = {"stock_id": "2330", "date": "2026-11-27", "market_segment": "listed", "open": close, "high": close,
               "low": close, "close": close, "adj_open": adj, "adj_high": adj, "adj_low": adj, "adj_close": adj,
               "volume": 1, "source": "finlab.price", "lineage_json": "{}", "as_of_date": "2026-11-27"}
        empty = {name: [] for name in (
            "canonical_chip_daily", "canonical_institutional_amount_daily", "finlab_taxonomy_tags",
            "canonical_market_index_daily", "canonical_futures_daily", "canonical_market_summary_daily",
            "canonical_regime_context_daily", "canonical_revenue_monthly", "canonical_fundamental_features",
            "canonical_broker_flow_daily", "canonical_broker_rank_daily", "data_source_inventory",
            "source_quality_metrics")}
        return FinLabCanonicalOutputs(run_id="r", generated_at="2026-11-27T00:00:00+00:00", artifact_root="",
                                      canonical_market_daily=[row], manifest={"filters": {}}, **empty)

    db = sqlite3.connect(":memory:")
    db.executescript((ROOT / "worker/domain-schemas/market.sql").read_text())
    for close, adj in ((100.0, 80.0), (101.0, None), (102.0, 81.6)):
        for sql, params in build_d1_upsert_statements(outputs(close, adj)):
            if "canonical_market_daily" in sql:
                db.execute(sql, params)
        stored = db.execute("SELECT close, adj_open, adj_high, adj_low, adj_close FROM canonical_market_daily").fetchall()
        assert stored == [(close, *([80.0] * 4 if adj is None else [adj] * 4))]
