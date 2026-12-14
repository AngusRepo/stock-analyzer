from __future__ import annotations

from datetime import date, timedelta
import importlib.util
import io
import json
from pathlib import Path
import subprocess
import sys

import numpy as np
import pytest

from app import universal_training
from app.chip_source_coverage import (
    AGE_BUCKETS,
    BY_DATE_FIELDS,
    CHIP_FIELDS,
    FILL_MODE,
    SCHEMA_VERSION,
    chip_source_coverage,
    merge_chip_source_coverage,
)
from app.pit_contract import CONTRACT_VERSION, content_sha256, feature_lags, load


class MemoryBucket:
    def __init__(self):
        self.files = {}

    def blob(self, name):
        bucket = self

        class Blob:
            def upload_from_file(self, stream, **kwargs):
                bucket.files[name] = stream.read()

            def upload_from_string(self, value, **kwargs):
                bucket.files[name] = value

        return Blob()


def _trading_days(n: int, start: date = date(2026, 1, 2)) -> list[str]:
    out: list[str] = []
    cur = start
    while len(out) < n:
        if cur.weekday() < 5:
            out.append(cur.isoformat())
        cur += timedelta(days=1)
    return out


def _prices(days: list[str], base: float = 100.0) -> list[dict]:
    return [
        {
            "date": d,
            "open": base + i * 0.25,
            "high": base + 2.0 + i * 0.25,
            "low": base - 1.0 + i * 0.25,
            "close": base + 0.5 + i * 0.25,
            "adj_close": base + 0.5 + i * 0.25,
            "volume": 10000 + i * 100,
        }
        for i, d in enumerate(days)
    ]


def _load_report_tool():
    tool_path = Path(__file__).resolve().parents[2] / "tools" / "chip_source_coverage_report.py"
    spec = importlib.util.spec_from_file_location("chip_source_coverage_report", tool_path)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = mod
    spec.loader.exec_module(mod)
    return mod


def _assert_partition_invariant(cov: dict) -> None:
    for col in CHIP_FIELDS:
        entry = cov["fields"][col]
        total_unobserved = sum(entry["age_hist"][b] for b in AGE_BUCKETS)
        assert entry["observed"] + total_unobserved == entry["rows"], (col, entry)


def test_schema_and_tool_constants_match():
    assert len(CHIP_FIELDS) == 9
    assert FILL_MODE["foreign_net"] == "zero"
    assert FILL_MODE["trust_net"] == "zero"
    assert FILL_MODE["dealer_net"] == "zero"
    for col in (
        "margin_balance",
        "short_balance",
        "broker_net_shares",
        "broker_estimated_amount",
        "broker_count",
        "broker_concentration",
    ):
        assert FILL_MODE[col] == "ffill"

    tool = _load_report_tool()
    assert tool.CHIP_FIELDS == CHIP_FIELDS
    assert tool.FILL_MODE == FILL_MODE
    assert tool.BY_DATE_FIELDS == BY_DATE_FIELDS
    assert tool.AGE_BUCKETS == AGE_BUCKETS
    assert tool.SOURCE_SCHEMA_VERSION == SCHEMA_VERSION


def test_gap_1d_2d_7d_gt20_and_never_observed():
    days = _trading_days(40)
    # foreign_net:
    #   idx 0..1 never observed (2 rows -> never_observed=2)
    #   obs at idx 2, gap 1d at idx 3 -> age=1
    #   obs at idx 4, gap 2d at idx 5,6 -> age=1, age=2
    #   obs at idx 7, gap 7d at idx 8..14 -> age=1,2,3,4,5,6,7
    #   obs at idx 15, gap 22d at idx 16..37 -> age=1,2,3..5(3),6..20(15),21..22(2)
    #   obs at idx 38,39
    observed_indices = {2, 4, 7, 15, 38, 39}
    chips = [
        {"date": days[i], "foreign_net": 0.0 if i == 4 else float(i * 10)}
        for i in sorted(observed_indices)
    ]
    # Add non-finite / null values on gap days that MUST NOT count as observed.
    chips.extend(
        [
            {"date": days[3], "foreign_net": None},
            {"date": days[5], "foreign_net": float("nan")},
            {"date": days[6], "foreign_net": float("inf")},
            {"date": days[8], "foreign_net": "not-a-number"},
        ]
    )

    cov = chip_source_coverage(days, chips, {}, market="TW", pit_lags={})
    _assert_partition_invariant(cov)
    assert cov["schema_version"] == SCHEMA_VERSION
    assert cov["no_chip_market_rows"] == 0

    fn = cov["fields"]["foreign_net"]
    assert fn["rows"] == 40
    assert fn["observed"] == 6
    assert fn["fill_mode"] == "zero"
    assert fn["contract_lag_sessions"] == 0
    assert fn["age_hist"] == {
        "1": 4,       # idx 3, 5, 8, 16
        "2": 3,       # idx 6, 9, 17
        "3-5": 6,     # idx 10..12 (3) + idx 18..20 (3)
        "6-20": 17,   # idx 13..14 (2) + idx 21..35 (15)
        ">20": 2,     # idx 36, 37
        "never_observed": 2,  # idx 0, 1
    }

    # Unpopulated column must be 100% never_observed.
    bc = cov["fields"]["broker_count"]
    assert bc["rows"] == 40
    assert bc["observed"] == 0
    assert bc["age_hist"] == {
        "1": 0,
        "2": 0,
        "3-5": 0,
        "6-20": 0,
        ">20": 0,
        "never_observed": 40,
    }

    # by_date contains only foreign_net and margin_balance.
    assert set(cov["by_date"].keys()) == {"foreign_net", "margin_balance"}
    assert cov["by_date"]["foreign_net"][days[0]] == [0, 1]
    assert cov["by_date"]["foreign_net"][days[2]] == [1, 1]
    assert cov["by_date"]["foreign_net"][days[3]] == [0, 1]
    assert cov["by_date"]["foreign_net"][days[4]] == [1, 1]
    assert cov["by_date"]["margin_balance"][days[2]] == [0, 1]


def test_per_stock_ts_month_start_only_counts_same_day_and_pit_fields():
    days = _trading_days(12, start=date(2026, 1, 2))
    # Month-start session date (days[0] = 2026-01-02) has margin_balance & short_balance.
    # A weekend date (2026-01-03) and non-PIT chip fields (foreign_net, broker_count) must NOT count.
    per_stock_ts = {
        days[0]: {
            "margin_balance": 1200.0,
            "short_balance": 50.0,
            "foreign_net": 999.0,
            "broker_count": 5,
        },
        "2026-01-03": {
            "margin_balance": 1250.0,
            "short_balance": 55.0,
        },
        days[5]: {
            "margin_balance": None,
            "short_balance": float("nan"),
        },
    }
    lags = feature_lags(CONTRACT_VERSION)
    cov = chip_source_coverage(days, [], per_stock_ts, market="TW", pit_lags=lags)
    _assert_partition_invariant(cov)

    mb = cov["fields"]["margin_balance"]
    sb = cov["fields"]["short_balance"]
    assert mb["contract_lag_sessions"] == 1
    assert sb["contract_lag_sessions"] == 1
    assert mb["observed"] == 1
    assert sb["observed"] == 1
    # idx 0 observed -> idx 1..11 ages are 1,2,3,4,5,6,7,8,9,10,11
    expected_hist = {"1": 1, "2": 1, "3-5": 3, "6-20": 6, ">20": 0, "never_observed": 0}
    assert mb["age_hist"] == expected_hist
    assert sb["age_hist"] == expected_hist

    # Non-PIT chip fields in per_stock_ts are ignored.
    assert cov["fields"]["foreign_net"]["observed"] == 0
    assert cov["fields"]["foreign_net"]["contract_lag_sessions"] == 0
    assert cov["fields"]["broker_count"]["observed"] == 0

    # by_date margin_balance only observed on days[0].
    assert cov["by_date"]["margin_balance"][days[0]] == [1, 1]
    assert all(cov["by_date"]["margin_balance"][d] == [0, 1] for d in days[1:])


@pytest.mark.parametrize("market", ["US", "NYSE", "NASDAQ", "us"])
def test_us_markets_excluded_and_counted_in_no_chip_market_rows(market):
    days = _trading_days(15)
    chips = [{"date": d, "foreign_net": 100.0, "margin_balance": 500.0} for d in days]
    ts = {days[0]: {"margin_balance": 500.0}}
    cov = chip_source_coverage(days, chips, ts, market=market, pit_lags={"margin_balance": 1})

    assert cov["no_chip_market_rows"] == 15
    assert cov["by_date"] == {"foreign_net": {}, "margin_balance": {}}
    for col in CHIP_FIELDS:
        assert cov["fields"][col]["rows"] == 0
        assert cov["fields"][col]["observed"] == 0
        assert all(v == 0 for v in cov["fields"][col]["age_hist"].values())


def test_duplicate_chip_dates_and_merge_across_stocks():
    days = _trading_days(6)
    chips_a = [
        {"date": days[0], "foreign_net": None, "margin_balance": 100.0},
        {"date": days[0], "foreign_net": 50.0, "margin_balance": None},
        {"date": days[2], "foreign_net": 10.0},
    ]
    chips_b = [
        {"date": days[0], "foreign_net": 20.0},
        {"date": days[1], "foreign_net": 30.0},
    ]
    cov_a = chip_source_coverage(days, chips_a, {}, market="TW", pit_lags={"margin_balance": 1})
    cov_b = chip_source_coverage(days, chips_b, {}, market="TW", pit_lags={"margin_balance": 1})
    cov_us = chip_source_coverage(days, [], {}, market="US", pit_lags={"margin_balance": 1})

    merged = merge_chip_source_coverage([cov_a, cov_b, cov_us, {}], pit_lags={"margin_balance": 1})
    _assert_partition_invariant(merged)
    assert merged["no_chip_market_rows"] == 6
    assert merged["fields"]["foreign_net"]["rows"] == 12
    assert merged["fields"]["foreign_net"]["observed"] == 4
    assert merged["fields"]["margin_balance"]["contract_lag_sessions"] == 1
    assert merged["by_date"]["foreign_net"][days[0]] == [2, 2]
    assert merged["by_date"]["foreign_net"][days[1]] == [1, 2]
    assert merged["by_date"]["foreign_net"][days[2]] == [1, 2]
    assert merged["by_date"]["foreign_net"][days[3]] == [0, 2]


def test_prep_universal_batch_byte_identical_with_and_without_chip_coverage(monkeypatch):
    days = _trading_days(110)
    warmup = 20
    pit_sha = content_sha256(load(CONTRACT_VERSION))

    # TW stock 1: chips with 1d, 2d, 7d gaps + month-start per_stock_ts margin/short.
    tw1_gap_indices = {25, 30, 31, 40, 41, 42, 43, 44, 45, 46}
    tw1_chips = [
        {
            "date": days[i],
            "foreign_net": None if i in tw1_gap_indices else float(100 + i),
            "trust_net": float(50 - i),
            "dealer_net": float(i % 7),
            "margin_balance": None if i >= 50 else float(1000 + i * 5),
            "short_balance": float(200 + i) if i % 3 == 0 else None,
            "broker_net_shares": float(i * 10) if i % 4 == 0 else None,
            "broker_estimated_amount": float(i * 1000) if i % 4 == 0 else None,
            "broker_count": 3 if i % 4 == 0 else None,
            "broker_concentration": 0.25 if i % 4 == 0 else None,
        }
        for i in range(len(days))
        if i not in {25, 30, 31}
    ]
    tw1_ts = {
        days[20]: {"margin_balance": 1500.0, "short_balance": 250.0, "pe": 15.0},
        days[60]: {"margin_balance": 1600.0, "short_balance": 260.0, "pe": 16.0},
    }

    # TW stock 2: sparse chips.
    tw2_chips = [
        {"date": days[i], "foreign_net": float(i), "margin_balance": float(500 + i)}
        for i in range(0, len(days), 5)
    ]

    # US stock: should be excluded from field counts and tallied in no_chip_market_rows.
    payloads = [
        {"stock_id": 1, "symbol": "2330", "market": "TW", "prices": _prices(days, 100.0), "chips": tw1_chips},
        {"stock_id": 2, "symbol": "2317", "market": "TW", "prices": _prices(days, 80.0), "chips": tw2_chips},
        {"stock_id": 3, "symbol": "AAPL", "market": "US", "prices": _prices(days, 180.0), "chips": tw1_chips},
    ]

    def _run(disable_coverage: bool) -> tuple[MemoryBucket, dict]:
        bucket = MemoryBucket()
        monkeypatch.setattr(universal_training, "_get_bucket", lambda: bucket)
        if disable_coverage:
            monkeypatch.setattr(universal_training, "chip_source_coverage", lambda *args, **kwargs: {})
        req = universal_training.UniversalPrepRequest(
            payloads=json.loads(json.dumps(payloads)),
            per_stock_ts_map={"1": json.loads(json.dumps(tw1_ts))},
            gcs_prefix="chip-cov-parity",
            batch_index=0,
            feature_warmup_rows=warmup,
            pit_contract_version=CONTRACT_VERSION,
            pit_contract_sha256=pit_sha,
        )
        res = universal_training.prep_universal_batch(req)
        return bucket, res

    bucket_real, res_real = _run(disable_coverage=False)
    bucket_noop, res_noop = _run(disable_coverage=True)

    npz_key = "chip-cov-parity/prep/batch_0.npz"
    fn_key = "chip-cov-parity/prep/feature_names.json"
    rep_key = "chip-cov-parity/prep/cleaning_report_batch_0.json"

    assert bucket_real.files[npz_key] == bucket_noop.files[npz_key]
    assert bucket_real.files[fn_key] == bucket_noop.files[fn_key]

    report_real = json.loads(bucket_real.files[rep_key])
    report_noop = json.loads(bucket_noop.files[rep_key])
    cov = report_real.pop("chip_source_coverage")
    report_noop.pop("chip_source_coverage")
    assert report_real == report_noop
    assert res_real["rows"] == res_noop["rows"]
    assert res_real["features"] == res_noop["features"]

    # Validate the recorded chip_source_coverage evidence itself.
    assert cov["schema_version"] == SCHEMA_VERSION
    _assert_partition_invariant(cov)
    post_warmup_rows = len(days) - warmup
    assert cov["no_chip_market_rows"] == post_warmup_rows
    assert cov["fields"]["foreign_net"]["rows"] == 2 * post_warmup_rows
    assert cov["fields"]["margin_balance"]["contract_lag_sessions"] == 1
    assert cov["fields"]["short_balance"]["contract_lag_sessions"] == 1
    assert cov["fields"]["foreign_net"]["contract_lag_sessions"] == 0
    assert cov["fields"]["foreign_net"]["age_hist"]["1"] > 0
    assert cov["fields"]["foreign_net"]["age_hist"]["2"] > 0
    assert cov["fields"]["foreign_net"]["age_hist"]["3-5"] > 0
    assert cov["fields"]["foreign_net"]["age_hist"]["6-20"] > 0
    # Post-warmup date days[60] has margin_balance via per_stock_ts for tw1 and chips for tw2.
    assert cov["by_date"]["margin_balance"][days[60]] == [2, 2]
    # Pre-warmup dates must not appear in by_date.
    assert days[0] not in cov["by_date"]["foreign_net"]


def test_report_cli_local_merge_and_markdown(tmp_path):
    tool = _load_report_tool()
    days = _trading_days(25)
    lags = feature_lags(CONTRACT_VERSION)

    cov0 = chip_source_coverage(
        days,
        [{"date": days[i], "foreign_net": float(i), "margin_balance": float(i)} for i in range(0, 25, 2)],
        {},
        market="TW",
        pit_lags=lags,
    )
    cov1 = chip_source_coverage(
        days,
        [{"date": days[i], "foreign_net": float(i)} for i in range(5, 25)],
        {days[0]: {"margin_balance": 100.0, "short_balance": 10.0}},
        market="TW",
        pit_lags=lags,
    )
    cov1_us = chip_source_coverage(days, [], {}, market="US", pit_lags=lags)
    cov1_merged = merge_chip_source_coverage([cov1, cov1_us], pit_lags=lags)

    prep_dir = tmp_path / "prep"
    prep_dir.mkdir()
    (prep_dir / "cleaning_report_batch_0.json").write_text(
        json.dumps({"pit_contract_version": CONTRACT_VERSION, "chip_source_coverage": cov0}),
        encoding="utf-8",
    )
    (prep_dir / "cleaning_report_batch_1.json").write_text(
        json.dumps({"pit_contract_version": CONTRACT_VERSION, "chip_source_coverage": cov1_merged}),
        encoding="utf-8",
    )

    out_dir = tmp_path / "out"
    rc = tool.main(["--local-dir", str(tmp_path), "--out-dir", str(out_dir)])
    assert rc == 0

    report = json.loads((out_dir / "report.json").read_text(encoding="utf-8"))
    md = (out_dir / "report.md").read_text(encoding="utf-8")

    assert report["schema_version"] == "chip-source-coverage-report-v1"
    assert report["batch_count"] == 2
    assert report["batches_with_coverage"] == 2
    assert report["batches_missing_coverage"] == []
    assert report["pit_contract_versions"] == [CONTRACT_VERSION]
    assert report["no_chip_market_rows"] == 25

    mb = report["fields"]["margin_balance"]
    assert mb["rows"] == 50
    assert mb["contract_lag_sessions"] == 1
    assert mb["within_contract_lag_rows"] == mb["age_hist"]["1"]
    assert mb["age_ge_2_rows"] == (
        mb["age_hist"]["2"] + mb["age_hist"]["3-5"] + mb["age_hist"]["6-20"] + mb["age_hist"][">20"]
    )
    assert len(report["worst_dates"]["foreign_net"]) == 20
    assert len(report["worst_dates"]["margin_balance"]) == 20
    # Worst dates are ordered by descending missing_rate.
    miss_rates = [row["missing_rate"] for row in report["worst_dates"]["foreign_net"]]
    assert miss_rates == sorted(miss_rates, reverse=True)

    assert "contract_lag_sessions=1" in md
    assert "**NOT** missing data" in md
    assert "## Worst 20 Dates — `foreign_net`" in md
    assert "## Worst 20 Dates — `margin_balance`" in md


def test_report_cli_gcs_uses_single_stream_gcloud_storage_cat(monkeypatch, tmp_path):
    tool = _load_report_tool()
    days = _trading_days(4)
    cov = chip_source_coverage(days, [{"date": days[0], "foreign_net": 1.0}], {}, market="TW", pit_lags={})
    payload_json = json.dumps({"chip_source_coverage": cov})

    calls: list[list[str]] = []

    def fake_run(cmd, **kwargs):
        calls.append(list(cmd))
        if cmd[:3] == ["gcloud", "storage", "ls"]:
            stdout = (
                "gs://test-bucket/run-x/prep/cleaning_report_batch_10.json\n"
                "gs://test-bucket/run-x/prep/cleaning_report_batch_2.json\n"
            )
            return subprocess.CompletedProcess(cmd, 0, stdout=stdout, stderr="")
        if cmd[:3] == ["gcloud", "storage", "cat"]:
            return subprocess.CompletedProcess(cmd, 0, stdout=payload_json, stderr="")
        raise AssertionError(f"unexpected command: {cmd}")

    monkeypatch.setattr(tool.subprocess, "run", fake_run)
    rc = tool.main(["--prefix", "gs://test-bucket/run-x", "--out-dir", str(tmp_path)])
    assert rc == 0

    assert calls == [
        ["gcloud", "storage", "ls", "gs://test-bucket/run-x/prep/cleaning_report_batch_*.json"],
        ["gcloud", "storage", "cat", "gs://test-bucket/run-x/prep/cleaning_report_batch_2.json"],
        ["gcloud", "storage", "cat", "gs://test-bucket/run-x/prep/cleaning_report_batch_10.json"],
    ]
    report_text = (tmp_path / "report.json").read_text(encoding="utf-8")
    md_text = (tmp_path / "report.md").read_text(encoding="utf-8")
    assert "test-bucket" not in report_text
    assert "test-bucket" not in md_text
    report = json.loads(report_text)
    assert report["prefix"] == "gs://<bucket>/run-x"
    assert report["batch_count"] == 2
    assert report["fields"]["foreign_net"]["rows"] == 8
    assert report["fields"]["foreign_net"]["observed"] == 2


def test_prep_universal_batch_survives_chip_coverage_struct_error_byte_identical(monkeypatch):
    """F1: malformed struct value in a chip column raises in coverage but MUST NOT fail prep."""
    days = _trading_days(90)
    warmup = 10
    # broker_count as dict (struct) succeeds in build_feature_matrix but raises InvalidOperationError
    # inside chip_source_coverage; prep must catch it, record errors=1, and produce byte-identical npz.
    bad_chips = [
        {"date": days[0], "foreign_net": 100.0, "broker_count": {"unexpected": 1}},
        {"date": days[20], "foreign_net": 150.0, "broker_count": {"unexpected": 2}},
    ]
    good_chips = [{"date": days[i], "foreign_net": float(i), "margin_balance": 1000.0 + i} for i in range(0, len(days), 2)]

    # Confirm the raw fixture genuinely raises InvalidOperationError in chip_source_coverage.
    with pytest.raises(Exception) as exc_info:
        chip_source_coverage(days[warmup:], bad_chips, {}, market="TW", pit_lags={})
    assert type(exc_info.value).__name__ == "InvalidOperationError"

    payloads = [
        {"stock_id": 1, "symbol": "2330", "market": "TW", "prices": _prices(days, 100.0), "chips": bad_chips},
        {"stock_id": 2, "symbol": "2317", "market": "TW", "prices": _prices(days, 80.0), "chips": good_chips},
    ]

    def _run(disable_coverage: bool) -> MemoryBucket:
        bucket = MemoryBucket()
        monkeypatch.setattr(universal_training, "_get_bucket", lambda: bucket)
        if disable_coverage:
            monkeypatch.setattr(universal_training, "chip_source_coverage", lambda *args, **kwargs: {})
        req = universal_training.UniversalPrepRequest(
            payloads=json.loads(json.dumps(payloads)),
            gcs_prefix="chip-cov-err",
            batch_index=0,
            feature_warmup_rows=warmup,
        )
        universal_training.prep_universal_batch(req)
        return bucket

    bucket_real = _run(disable_coverage=False)
    bucket_noop = _run(disable_coverage=True)

    npz_key = "chip-cov-err/prep/batch_0.npz"
    fn_key = "chip-cov-err/prep/feature_names.json"
    rep_key = "chip-cov-err/prep/cleaning_report_batch_0.json"

    assert bucket_real.files[npz_key] == bucket_noop.files[npz_key]
    assert bucket_real.files[fn_key] == bucket_noop.files[fn_key]

    report_real = json.loads(bucket_real.files[rep_key])
    report_noop = json.loads(bucket_noop.files[rep_key])
    cov = report_real.pop("chip_source_coverage")
    report_noop.pop("chip_source_coverage")
    assert report_real == report_noop

    assert cov["errors"] == 1
    assert cov["error_types"] == {"InvalidOperationError": 1}
    # Stock 2's coverage is still preserved.
    assert cov["fields"]["foreign_net"]["rows"] == len(days) - warmup


def test_report_redacts_bucket_name_and_aggregates_coverage_errors(monkeypatch, tmp_path):
    """S4 + F1: bucket name is never leaked into report.json or report.md; coverage errors aggregate."""
    tool = _load_report_tool()
    days = _trading_days(5)
    cov_ok = chip_source_coverage(days, [{"date": days[0], "foreign_net": 1.0}], {}, market="TW", pit_lags={})
    merged_with_err = merge_chip_source_coverage(
        [cov_ok, {"error": "InvalidOperationError"}, {"error": "ValueError"}]
    )
    assert merged_with_err["errors"] == 2
    assert merged_with_err["error_types"] == {"InvalidOperationError": 1, "ValueError": 1}

    secret_bucket = "private-prod-models-bucket-999"
    batch0 = json.dumps({"chip_source_coverage": merged_with_err})
    batch1 = json.dumps({"quality_status": "source_checks_passed"})  # missing chip_source_coverage

    def fake_run(cmd, **kwargs):
        if cmd[:3] == ["gcloud", "storage", "ls"]:
            stdout = (
                f"gs://{secret_bucket}/monthly-202701/prep/cleaning_report_batch_0.json\n"
                f"gs://{secret_bucket}/monthly-202701/prep/cleaning_report_batch_1.json\n"
            )
            return subprocess.CompletedProcess(cmd, 0, stdout=stdout, stderr="")
        if cmd[:3] == ["gcloud", "storage", "cat"]:
            body = batch0 if cmd[3].endswith("_0.json") else batch1
            return subprocess.CompletedProcess(cmd, 0, stdout=body, stderr="")
        raise AssertionError(f"unexpected command: {cmd}")

    monkeypatch.setattr(tool.subprocess, "run", fake_run)
    rc = tool.main(["--prefix", f"gs://{secret_bucket}/monthly-202701", "--out-dir", str(tmp_path)])
    assert rc == 0

    report_raw = (tmp_path / "report.json").read_text(encoding="utf-8")
    md_raw = (tmp_path / "report.md").read_text(encoding="utf-8")
    assert secret_bucket not in report_raw
    assert secret_bucket not in md_raw

    report = json.loads(report_raw)
    assert report["prefix"] == "gs://<bucket>/monthly-202701"
    assert report["batches_missing_coverage"] == ["gs://<bucket>/monthly-202701/prep/cleaning_report_batch_1.json"]
    assert report["errors"] == 2
    assert report["error_types"] == {"InvalidOperationError": 1, "ValueError": 1}
    assert "Coverage computation errors (non-fatal)" in md_raw
    assert "InvalidOperationError=1" in md_raw
