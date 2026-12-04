from __future__ import annotations

import json
import sqlite3
import sys
import types
from datetime import date, timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from services import verify_service  # noqa: E402

RISK_LEVEL = 6
RISK_SCORE = 7

MARKET_RISK_ROWS = [
    ("2026-11-02", "orange", 50),
    ("2026-11-03", "red", 71),
    ("2026-11-06", "black", 86),
    ("2026-11-09", "red", 79),
    ("2026-12-01", "orange", 51),
]


def _install_core(monkeypatch, rows=MARKET_RISK_ROWS):
    """Run the production as-of SQL against a real SQLite market_risk table."""
    db = sqlite3.connect(":memory:")
    db.row_factory = sqlite3.Row
    db.execute("CREATE TABLE market_risk (id INTEGER PRIMARY KEY, date TEXT NOT NULL UNIQUE, risk_score INTEGER, risk_level TEXT)")
    db.execute("CREATE INDEX idx_market_risk_date ON market_risk(date)")
    db.executemany("INSERT INTO market_risk (date, risk_level, risk_score) VALUES (?, ?, ?)", rows)
    calls: list[tuple[str, list]] = []

    def query(sql, params=None, timeout=60.0):
        calls.append((sql, list(params or [])))
        return [dict(row) for row in db.execute(sql, params or [])]

    monkeypatch.setattr(verify_service, "CORE_D1_CLIENT", types.SimpleNamespace(query=query))
    return db, calls


def _bars_after(business_date: str) -> list[dict]:
    start = date.fromisoformat(business_date)
    return [
        {
            "date": (start + timedelta(days=offset)).isoformat(),
            "open": 100.0, "high": 102.0, "low": 99.0, "close": 101.0,
            "adj_open": 100.0, "adj_high": 102.0, "adj_low": 99.0, "adj_close": 101.0,
        }
        for offset in range(1, 8)
    ]


def _prediction(pred_id: int, prediction_date: str | None, *, signal: str = "HOLD", generated_at: str | None = None) -> dict:
    return {
        "id": pred_id,
        "stock_id": pred_id,
        "symbol": str(2300 + pred_id),
        "model_name": "XGBoost",
        "generated_at": generated_at or f"{prediction_date}T10:00:00Z",
        "prediction_date": prediction_date,
        "entry_price": 100.0,
        "forecast_data": json.dumps({"signal": signal, "rank_score": 0.5}),
    }


def _install_bars(monkeypatch, preds: list[dict]) -> None:
    bars = {int(p["stock_id"]): _bars_after(verify_service._prediction_bar_start(p)) for p in preds}
    monkeypatch.setattr(verify_service, "load_bars_for_predictions", lambda pending: bars)


def _stamps(result: dict) -> dict[int, tuple]:
    return {int(u["id"]): (u["bind"][RISK_LEVEL], u["bind"][RISK_SCORE]) for u in result["verify_updates"]}


def test_backfilled_old_prediction_gets_its_own_date_risk(monkeypatch):
    _install_core(monkeypatch)
    preds = [_prediction(1, "2026-11-03", signal="BUY")]
    _install_bars(monkeypatch, preds)

    result = verify_service.prepare_verification_updates(preds)

    assert _stamps(result) == {1: ("red", 71)}


def test_missing_market_risk_row_stays_null_instead_of_latest(monkeypatch):
    _install_core(monkeypatch)
    preds = [_prediction(1, "2026-10-30")]
    _install_bars(monkeypatch, preds)

    result = verify_service.prepare_verification_updates(preds)

    assert _stamps(result) == {1: (None, None)}


def test_empty_market_risk_table_stamps_null(monkeypatch):
    _install_core(monkeypatch, rows=[])
    preds = [_prediction(1, "2026-11-03")]
    _install_bars(monkeypatch, preds)

    result = verify_service.prepare_verification_updates(preds)

    assert _stamps(result) == {1: (None, None)}


def test_mixed_dates_in_one_batch_each_get_their_asof_row_with_one_read(monkeypatch):
    _, calls = _install_core(monkeypatch)
    preds = [
        _prediction(1, "2026-11-03", signal="BUY"),
        _prediction(2, "2026-11-04"),           # no row that day: carries 2026-11-03
        _prediction(3, "2026-11-06", signal="SELL"),
        _prediction(4, "2026-11-08"),           # weekend: carries 2026-11-06
        _prediction(5, "2026-11-09"),
        _prediction(6, "2026-10-29"),           # before the first row: NULL
        _prediction(7, "2026-11-20"),           # long gap: last row on or before, never the later 2026-12-01
    ]
    _install_bars(monkeypatch, preds)

    result = verify_service.prepare_verification_updates(preds)

    assert _stamps(result) == {
        1: ("red", 71),
        2: ("red", 71),
        3: ("black", 86),
        4: ("black", 86),
        5: ("red", 79),
        6: (None, None),
        7: ("red", 79),
    }
    assert len(calls) == 1
    assert calls[0][1] == ["2026-11-20", "2026-10-29", "2026-10-29"]


def test_generated_at_fallback_matches_bar_window_date(monkeypatch):
    _install_core(monkeypatch)
    preds = [_prediction(1, None, generated_at="2026-11-06T06:30:00Z")]
    _install_bars(monkeypatch, preds)

    result = verify_service.prepare_verification_updates(preds)

    assert _stamps(result) == {1: ("black", 86)}


def test_asof_lookup_reads_only_the_needed_date_range(monkeypatch):
    db, calls = _install_core(monkeypatch)

    resolved = verify_service.load_market_risk_asof(["2026-11-06", "2026-11-04"])

    assert resolved == {
        "2026-11-04": {"date": "2026-11-03", "risk_level": "red", "risk_score": 71},
        "2026-11-06": {"date": "2026-11-06", "risk_level": "black", "risk_score": 86},
    }
    sql, params = calls[0]
    returned = [dict(row) for row in db.execute(sql, params)]
    assert [row["date"] for row in returned] == ["2026-11-03", "2026-11-06"]
    plan = " ".join(str(row[3]) for row in db.execute(f"EXPLAIN QUERY PLAN {sql}", params))
    assert "SCAN" not in plan
    assert "idx_market_risk_date" in plan


def test_asof_lookup_without_dates_does_not_query(monkeypatch):
    _, calls = _install_core(monkeypatch)

    assert verify_service.load_market_risk_asof([]) == {}
    assert calls == []
