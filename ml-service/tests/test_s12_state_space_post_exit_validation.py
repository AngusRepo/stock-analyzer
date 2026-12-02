from __future__ import annotations

import importlib.util
from pathlib import Path

import polars as pl


REPO_ROOT = Path(__file__).resolve().parents[2]
SPEC = importlib.util.spec_from_file_location(
    "s12_state_space_post_exit_validation",
    REPO_ROOT / "tools/s12_state_space_post_exit_validation.py",
)
assert SPEC and SPEC.loader
MODULE = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(MODULE)


def test_post_exit_evaluation_is_continuous_and_no_top_k() -> None:
    rows = []
    for day in ("2026-08-01", "2026-08-02", "2026-08-03"):
        for index in range(10):
            forecast = (index - 4.5) / 100.0
            rows.append(
                {
                    "signal_date": day,
                    "symbol": f"{day}-{index}",
                    "forecast_return": forecast,
                    "forecast_positive": forecast > 0,
                    "continuation_30m": forecast,
                    "continuation_60m": forecast,
                    "continuation_120m": forecast,
                    "continuation_session_close": forecast,
                    "continuation_next_session_close": forecast,
                }
            )
    report = MODULE.evaluate_post_exit(pl.DataFrame(rows))
    assert report["rank_or_top_k_used"] is False
    assert report["formal_promotion_effect"] is False
    assert report["horizons"]["continuation_60m"]["row_pearson"] > 0.99
    assert report["horizons"]["continuation_60m"]["positive_date_mean_lcb90"]["lcb90"] > 0
    assert report["horizons"]["continuation_60m"]["positive_minus_non_positive_date_spread"]["lcb90"] > 0


def test_required_manifest_selection_is_symbol_and_date_fenced() -> None:
    outcomes = pl.DataFrame([{"symbol": "2330", "trade_date": "2026-08-01"}])
    manifests = [
        {
            "producer_run_id": "shioaji-research:2026-08-02:2330",
            "business_date": "2026-08-02",
            "r2_key": "keep",
        },
        {
            "producer_run_id": "shioaji-research:2026-08-02:2317",
            "business_date": "2026-08-02",
            "r2_key": "wrong-symbol",
        },
        {
            "producer_run_id": "shioaji-research:2026-08-20:2330",
            "business_date": "2026-08-20",
            "r2_key": "future-window",
        },
    ]
    selected = MODULE.select_required_manifests(outcomes, manifests)
    assert [row["r2_key"] for row in selected] == ["keep"]


def _tw_ms(text: str) -> int:
    from datetime import datetime

    return int(datetime.fromisoformat(text).timestamp() * 1000)


def test_v2_end_labels_and_v3_start_labels_read_as_the_same_minutes() -> None:
    # v2 `startMs` held the SDK END label and lacked the 13:30 auction; v3 holds true START labels (auction 13:29).
    outcomes = pl.DataFrame([{
        "symbol": "2330", "signal_date": "2026-12-01", "forecast_positive": True,
        "exit_ms": _tw_ms("2026-12-02T12:50:00+08:00"), "exit_price": 100.0,
    }])
    manifest = {"r2_key": "k", "business_date": "2026-12-02", "producer_run_id": "shioaji-research:2026-12-02:2330"}

    def bar(minute: str, close: float) -> dict:
        return {"startMs": _tw_ms(f"2026-12-02T{minute}:00+08:00"), "close": close, "high": close, "low": close}

    v2 = {"schema_version": "s12-research-minute-bars-v2", "business_date": "2026-12-02",
          "payload": {"symbol": "2330", "bars": [bar("13:01", 101.0), bar("13:20", 102.0)]}}
    v3 = {"schema_version": "s12-research-minute-bars-v3", "business_date": "2026-12-02",
          "payload": {"symbol": "2330", "bars": [bar("13:00", 101.0), bar("13:19", 102.0), bar("13:29", 103.0)]}}
    assert MODULE.research_artifact_matches(v2, manifest) and MODULE.research_artifact_matches(v3, manifest)
    assert not MODULE.research_artifact_matches({**v3, "schema_version": "s12-research-minute-bars-v1"}, manifest)
    from_v2, _ = MODULE.build_post_exit_samples(outcomes, [manifest], {"k": v2})
    from_v3, _ = MODULE.build_post_exit_samples(outcomes, [manifest], {"k": v3})
    # Same 30-minute read (13:20 end = 13:19 start); only v3 carries the closing auction as the session close.
    assert abs(from_v2["continuation_30m"][0] - 0.02) < 1e-12
    assert from_v3["continuation_30m"][0] == from_v2["continuation_30m"][0]
    assert abs(from_v2["continuation_session_close"][0] - 0.02) < 1e-12
    assert abs(from_v3["continuation_session_close"][0] - 0.03) < 1e-12
    # Overlapping v2 and v3 artifacts: v3 wins regardless of manifest order.
    both = [dict(manifest, r2_key="v3"), dict(manifest, r2_key="v2")]
    merged, _ = MODULE.build_post_exit_samples(outcomes, both, {"v2": v2, "v3": v3})
    assert abs(merged["continuation_session_close"][0] - 0.03) < 1e-12
