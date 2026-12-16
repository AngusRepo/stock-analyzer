from __future__ import annotations

import importlib.util
import json
import sys
from pathlib import Path
from types import SimpleNamespace

import numpy as np
import pandas as pd
import pytest


ROOT = Path(__file__).resolve().parents[2]
TOOL_PATH = ROOT / "tools" / "finlab_v4_remote_backfill.py"


def _load_tool_module():
    spec = importlib.util.spec_from_file_location("finlab_v4_remote_backfill_tool", TOOL_PATH)
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


def _load_rights_tool():
    spec = importlib.util.spec_from_file_location("finlab_rights_adjustment_fake", TOOL_PATH.with_name("finlab_rights_adjustment.py"))
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_adjusted_vintage_keeps_history_separate_from_daily_canonical(monkeypatch, tmp_path):
    import hashlib
    tool = _load_tool_module()
    monkeypatch.setattr(tool, "start_date_for_years", lambda _years: "2026-09-01")
    dates = pd.to_datetime(["2026-09-24", "2026-09-29", "2026-09-30"])
    frames = {field: tool.normalize_wide_index(pd.DataFrame({"3004": [16.619, 16.690, 99.0]}, index=dates))
              for field in ("adj_close", "adj_open")}
    canonical = tmp_path / "raw/daily_price/adj_close.parquet"
    tool.write_parquet(canonical, frames["adj_close"].loc[[dates[1]]])
    original = canonical.read_bytes()
    tool.write_adjusted_price_vintage(frames, run_dir=tmp_path, years=3, end_date="2026-09-29")
    root = tmp_path / "raw/daily_price_full_vintage"
    receipt = json.loads((root / "manifest.json").read_text())
    assert canonical.read_bytes() == original
    assert receipt["end_date"] == "2026-09-29"
    for field in frames:
        path = root / f"{field}.parquet"
        assert hashlib.sha256(path.read_bytes()).hexdigest() == receipt["checksums"][field]
        assert list(pd.read_parquet(path).index.strftime("%Y-%m-%d")) == ["2026-09-24", "2026-09-29"]


def test_adjusted_vintage_missing_pair_never_seals_receipt(tmp_path):
    tool = _load_tool_module()
    tool.write_adjusted_price_vintage({"adj_close": pd.DataFrame()}, run_dir=tmp_path, years=3, end_date="2026-09-29")
    assert not (tmp_path / "raw/daily_price_full_vintage/manifest.json").exists()


def test_cleanup_finlab_trading_restrictions_tolerates_empty_d1_exec(monkeypatch):
    tool = _load_tool_module()

    monkeypatch.setattr(tool, "d1_exec", lambda _sql, _params=None: None)

    assert tool.cleanup_finlab_trading_restrictions(retention_days=31) == 0


def test_cleanup_finlab_trading_restrictions_reads_d1_changes(monkeypatch):
    tool = _load_tool_module()

    monkeypatch.setattr(tool, "TRADING_RESTRICTION_CLEANUP_ENABLED", True)
    monkeypatch.setattr(tool, "d1_exec", lambda _sql, _params=None, **_kwargs: {"meta": {"changes": 7}})

    assert tool.cleanup_finlab_trading_restrictions(retention_days=31) == 7


def test_finlab_esb_attention_disposal_writes_canonical_restrictions(monkeypatch, tmp_path):
    tool = _load_tool_module()
    raw_dir = tmp_path / "raw" / "trading_restrictions"
    raw_dir.mkdir(parents=True)

    pd.DataFrame(
        {"2330": [True], "2317": [False]},
        index=pd.to_datetime(["2026-06-30"]),
    ).to_parquet(raw_dir / "esb_attention_flag.parquet")
    pd.DataFrame(
        {"2330": ["注意交易資訊"]},
        index=pd.to_datetime(["2026-06-30"]),
    ).to_parquet(raw_dir / "esb_attention_info.parquet")
    pd.DataFrame(
        {"6586": [True]},
        index=pd.to_datetime(["2026-06-25"]),
    ).to_parquet(raw_dir / "esb_disposition_flag.parquet")
    pd.DataFrame(
        {"6586": ["處置原因"]},
        index=pd.to_datetime(["2026-06-25"]),
    ).to_parquet(raw_dir / "esb_disposition_reason.parquet")
    pd.DataFrame(
        {"6586": ["2026-06-26"]},
        index=pd.to_datetime(["2026-06-25"]),
    ).to_parquet(raw_dir / "esb_disposition_start.parquet")
    pd.DataFrame(
        {"6586": ["2026-07-02"]},
        index=pd.to_datetime(["2026-06-25"]),
    ).to_parquet(raw_dir / "esb_disposition_end.parquet")

    manifest = {
        "run_id": "finlab-esb-test",
        "generated_at": "2026-07-01T00:00:00+00:00",
        "datasets": [
            {
                "lane": "trading_restrictions",
                "artifacts": [{"path": str(path)} for path in sorted(raw_dir.glob("*.parquet"))],
            }
        ],
    }
    captured = {}

    def fake_batch_execute(statements, **_kwargs):
        captured["statements"] = statements
        return {"success_count": len(statements)}

    monkeypatch.setattr(tool, "d1_batch_execute", fake_batch_execute)
    d1_calls: list[tuple[str, list]] = []
    monkeypatch.setattr(tool, "d1_exec", lambda sql, params=None, **_kwargs: d1_calls.append((sql, list(params or []))) or {"success": True})

    assert tool.insert_finlab_trading_restrictions(manifest, lookback_days=31, max_rows=20) == 2
    params = [item[1] for item in captured["statements"]]
    assert ["2330", "attention", "2026-06-30", "2026-07-31", "2026-06-30"] == params[0][:5]
    assert ["6586", "disposition", "2026-06-26", "2026-07-02", "2026-06-25"] == params[1][:5]
    source_quality = next(params for sql, params in d1_calls if "INSERT INTO source_quality_metrics" in sql)
    assert source_quality[1] == "trading_restrictions"
    assert source_quality[2] == "2026-07-01"
    assert source_quality[3] == "ok"


def test_remote_backfill_tool_bootstraps_cloud_run_app_root():
    source = TOOL_PATH.read_text(encoding="utf-8")

    assert "for candidate in (ROOT, ROOT / \"ml-controller\")" in source


def test_remote_backfill_tool_honors_requested_lanes_before_finlab_fetch():
    tool = _load_tool_module()
    source = TOOL_PATH.read_text(encoding="utf-8")

    assert tool.parse_lanes("daily_price, chip_diversity, market_summary") == ["daily_price", "chip_diversity", "market_summary"]
    assert 'parser.add_argument("--lanes"' in source
    assert "spec.lane in requested_lanes" in source
    assert "unknown FinLab lanes" in source
    assert 'lane="market_summary"' in source


def test_remote_backfill_tool_supports_daily_source_window_contract():
    tool = _load_tool_module()
    source = TOOL_PATH.read_text(encoding="utf-8")

    frame = pd.DataFrame(
        {"close": [10, 11, 12]},
        index=pd.to_datetime(["2026-06-29", "2026-06-30", "2026-07-01"]),
    )

    assert 'parser.add_argument("--source-start-date"' in source
    assert 'parser.add_argument("--source-end-date"' in source
    assert 'parser.add_argument("--require-official-market-summary"' in source
    assert "source_start_date or start_date_for_years(years)" in source
    assert "validate_official_market_summary_frames(frames, target_date=source_end_date)" in source
    assert "controller_d1_batch chunk=" in source
    assert list(tool.filter_date_range(frame, start_date="2026-07-01", end_date="2026-07-01")["close"]) == [12]


def test_finlab_fundamental_fields_require_deadline_alignment():
    tool = _load_tool_module()

    class DeadlineFrame(pd.DataFrame):
        _metadata = ["deadline_called"]

        @property
        def _constructor(self):
            return DeadlineFrame

        def deadline(self):
            self.deadline_called = True
            out = self.copy()
            out.index = pd.to_datetime(["2026-03-31"])
            return out

    raw = DeadlineFrame(
        {"2330": [66.2]},
        index=["2025-Q4"],
    )
    aligned = tool.normalize_finlab_wide_field(
        raw,
        api_key_name="fundamental_features:gross_margin",
        date_owners=(pd.DataFrame({"2330": pd.to_datetime(["2026-03-30"])}, index=["2025-Q4"]),
                     pd.DataFrame({"2330": pd.to_datetime(["2026-03-31"])}, index=["2025-Q4"])),
        sessions=pd.to_datetime(["2026-03-30", "2026-03-31"]),
    )

    assert not getattr(raw, "deadline_called", False)
    assert list(aligned.index) == [pd.Timestamp("2026-03-31")]
    assert aligned.index.name == "date"


def test_fundamental_canonical_apply_caps_multi_row_requests_at_ten_statements():
    tool = _load_tool_module()

    assert tool.canonical_dataset_chunk_size("canonical_fundamental_features", 500) == 10


def test_controller_d1_batch_preserves_zero_success_and_fails_fast(monkeypatch):
    tool = _load_tool_module()

    class Response:
        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return False

        def read(self):
            return json.dumps({
                "ok": True,
                "total": 1,
                "success_count": 0,
                "error_count": 1,
                "first_error": "too many SQL variables",
            }).encode("utf-8")

    monkeypatch.setattr(tool, "controller_d1_batch_url", lambda: "https://controller.example/d1/batch")
    monkeypatch.setattr(tool, "controller_proxy_token", lambda: "token")
    monkeypatch.setattr(tool.urllib.request, "urlopen", lambda *_args, **_kwargs: Response())

    with pytest.raises(RuntimeError, match="success_count=0.*too many SQL variables"):
        tool.controller_d1_batch_execute([("INSERT INTO sample VALUES (?)", [1])])


def test_controller_d1_batch_forwards_ops_domain(monkeypatch):
    tool = _load_tool_module()
    captured: dict = {}

    class Response:
        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return False

        def read(self):
            return json.dumps({
                "ok": True,
                "total": 1,
                "success_count": 1,
                "error_count": 0,
            }).encode("utf-8")

    def fake_urlopen(request, **_kwargs):
        captured.update(json.loads(request.data.decode("utf-8")))
        return Response()

    monkeypatch.setattr(tool, "controller_d1_batch_url", lambda: "https://controller.example/d1/batch")
    monkeypatch.setattr(tool, "controller_proxy_token", lambda: "token")
    monkeypatch.setattr(tool.urllib.request, "urlopen", fake_urlopen)

    result = tool.controller_d1_batch_execute(
        [("INSERT INTO source_key_report VALUES (?)", [1])],
        domain="ops",
    )

    assert result["success_count"] == 1
    assert captured["domain"] == "ops"


def _d1_post_harness(monkeypatch, tool, outcomes):
    """Feed urlopen a scripted list of outcomes; returns the request bodies it saw and the sleeps taken."""
    import io

    class Response:
        def __init__(self, payload):
            self.payload = payload

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return False

        def read(self):
            return json.dumps(self.payload).encode("utf-8")

    bodies: list[dict] = []
    sleeps: list[float] = []
    queue = list(outcomes)

    def fake_urlopen(request, **_kwargs):
        bodies.append(json.loads(request.data.decode("utf-8")))
        outcome = queue.pop(0)
        if isinstance(outcome, int):
            raise tool.urllib.error.HTTPError(
                request.full_url, outcome, "edge", hdrs=None, fp=io.BytesIO(f"edge status {outcome}".encode()))
        if isinstance(outcome, BaseException):
            raise outcome
        return Response(outcome)

    monkeypatch.setattr(tool, "controller_d1_batch_url", lambda: "https://controller.example/d1/batch")
    monkeypatch.setattr(tool, "controller_d1_query_url", lambda: "https://controller.example/d1/query")
    monkeypatch.setattr(tool, "controller_proxy_token", lambda: "token")
    monkeypatch.setattr(tool, "D1_PROXY_RETRY_DELAYS_SECONDS", (2.0, 8.0))
    monkeypatch.setattr(tool, "D1_PROXY_RETRIES", [])
    monkeypatch.setattr(tool.urllib.request, "urlopen", fake_urlopen)
    monkeypatch.setattr(tool.time, "sleep", sleeps.append)
    return bodies, sleeps


BATCH_OK = {"ok": True, "total": 1, "success_count": 1, "error_count": 0}


def test_controller_d1_batch_replays_the_same_chunk_once_after_a_502(monkeypatch):
    tool = _load_tool_module()
    bodies, sleeps = _d1_post_harness(monkeypatch, tool, [BATCH_OK, 502, BATCH_OK])

    result = tool.controller_d1_batch_execute(
        [("INSERT INTO a VALUES (?)", [1]), ("INSERT INTO a VALUES (?)", [2])],
        chunk_size=1, domain="market", retry_transient=True,
    )

    assert result["success_count"] == 2 and result["chunk_count"] == 2
    assert [body["statements"][0]["params"] for body in bodies] == [[1], [2], [2]]
    assert bodies[1] == bodies[2]
    assert sleeps == [2.0]
    assert tool.D1_PROXY_RETRIES == [
        {"label": "controller_d1_batch:market:chunk=2/2", "attempt": 1, "reason": "http_502"}]


@pytest.mark.parametrize("status", [400, 401, 500])
def test_controller_d1_batch_never_replays_non_transient_http_errors(monkeypatch, status):
    tool = _load_tool_module()
    bodies, sleeps = _d1_post_harness(monkeypatch, tool, [status])

    with pytest.raises(RuntimeError, match=f"edge status {status}"):
        tool.controller_d1_batch_execute([("INSERT INTO a VALUES (?)", [1])], retry_transient=True)

    assert len(bodies) == 1 and sleeps == [] and tool.D1_PROXY_RETRIES == []


def test_controller_d1_batch_never_replays_sql_errors_reported_in_a_200_body(monkeypatch):
    tool = _load_tool_module()
    failed = {"ok": True, "total": 1, "success_count": 0, "error_count": 1, "first_error": "no such table"}
    bodies, sleeps = _d1_post_harness(monkeypatch, tool, [failed])

    with pytest.raises(RuntimeError, match="no such table"):
        tool.controller_d1_batch_execute([("INSERT INTO a VALUES (?)", [1])], retry_transient=True)

    assert len(bodies) == 1 and sleeps == []


def test_controller_d1_batch_raises_the_last_response_when_retries_run_out(monkeypatch):
    tool = _load_tool_module()
    bodies, sleeps = _d1_post_harness(monkeypatch, tool, [502, 503, 504])

    with pytest.raises(RuntimeError, match=r"edge status 504 \(http_504 after 3 attempts\)"):
        tool.controller_d1_batch_execute([("INSERT INTO a VALUES (?)", [1])], retry_transient=True)

    assert len(bodies) == 3 and sleeps == [2.0, 8.0]


def test_controller_d1_batch_replays_connection_errors_and_timeouts(monkeypatch):
    tool = _load_tool_module()
    bodies, sleeps = _d1_post_harness(
        monkeypatch, tool, [tool.urllib.error.URLError("connection reset"), TimeoutError("read timed out"), BATCH_OK])

    result = tool.controller_d1_batch_execute([("INSERT INTO a VALUES (?)", [1])], retry_transient=True)

    assert result["success_count"] == 1 and len(bodies) == 3
    assert [item["reason"] for item in tool.D1_PROXY_RETRIES] == ["URLError", "TimeoutError"]


def test_d1_writes_without_opt_in_fail_on_the_first_502(monkeypatch):
    tool = _load_tool_module()
    bodies, sleeps = _d1_post_harness(monkeypatch, tool, [502, 502])

    with pytest.raises(RuntimeError, match="edge status 502"):
        tool.controller_d1_batch_execute([("INSERT INTO system_logs VALUES (?)", [1])])
    with pytest.raises(RuntimeError, match="edge status 502"):
        tool.d1_exec("INSERT INTO source_diff_report VALUES (?)", [1], domain="ops")

    assert len(bodies) == 2 and sleeps == []


def test_d1_reads_replay_a_transient_502(monkeypatch):
    tool = _load_tool_module()
    bodies, sleeps = _d1_post_harness(
        monkeypatch, tool, [503, {"success": True, "result": [{"results": [{"n": 1}]}]}])

    assert tool.d1_query("SELECT 1 AS n", domain="ops") == [{"n": 1}]
    assert len(bodies) == 2 and sleeps == [2.0]


def test_only_canonical_materializer_writes_opt_into_transient_replay():
    source = TOOL_PATH.read_text(encoding="utf-8")
    materializer = source.split("def materialize_canonical_to_d1(", 1)[1].split("\ndef ", 1)[0]

    assert materializer.count("retry_transient=True") == 4
    # Everything else that writes stays single-shot: those statements are plain INSERTs.
    outside = source.replace(materializer, "")
    assert outside.count("retry_transient=True") == 2  # the two d1_query read paths


def test_finlab_canonical_statement_partition_routes_domain_owners():
    tool = _load_tool_module()
    statements = [
        ("INSERT INTO canonical_market_daily VALUES (?)", [1]),
        ("INSERT INTO data_source_inventory VALUES (?)", [2]),
        ("INSERT OR REPLACE INTO finlab_materialization_manifest VALUES (?)", [3]),
        ("DELETE FROM finlab_taxonomy_tags WHERE symbol=?", [4]),
    ]

    legacy, ops, market = tool.partition_finlab_canonical_statements(statements, market_active=True)

    assert legacy == []
    assert [params for _sql, params in ops] == [[2], [3]]
    assert [params for _sql, params in market] == [[1], [4]]


def test_finlab_fundamental_fields_fail_closed_without_deadline_owner():
    import pytest

    tool = _load_tool_module()
    raw = pd.DataFrame({"2330": [66.2]}, index=pd.to_datetime(["2026-01-01"]))

    with pytest.raises(ValueError, match="finlab_deadline_alignment_unavailable"):
        tool.normalize_finlab_wide_field(
            raw,
            api_key_name="financial_statement:revenue",
        )


def test_finlab_daily_valuation_fields_keep_source_observation_dates():
    tool = _load_tool_module()
    raw = pd.DataFrame({"2330": [18.5]}, index=pd.to_datetime(["2026-07-16"]))

    aligned = tool.normalize_finlab_wide_field(
        raw,
        api_key_name="price_earning_ratio:pe",
    )

    assert list(aligned.index) == [pd.Timestamp("2026-07-16")]


def test_key_scoped_repair_validates_only_requested_required_fields():
    tool = _load_tool_module()
    gross = pd.DataFrame({"2330": [66.2]}, index=pd.to_datetime(["2026-06-01"]))

    assert tool.required_wide_field_errors(
        "fundamental_factor_diversity",
        {"gross_margin": gross},
        requested_fields={"gross_margin"},
    ) == []
    assert tool.required_wide_field_errors(
        "fundamental_factor_diversity",
        {"gross_margin": gross},
    ) == ["pb=missing", "pe=missing"]


def test_source_quality_zero_finlab_rows_is_empty_not_ok(monkeypatch):
    tool = _load_tool_module()
    calls: list[tuple[str, list]] = []

    def fake_d1_exec(sql, params=None, **_kwargs):
        calls.append((sql, list(params or [])))
        return {"success": True}

    monkeypatch.setattr(tool, "d1_exec", fake_d1_exec)
    manifest = {
        "run_id": "finlab-zero-row-test",
        "generated_at": "2026-07-02T10:30:00+00:00",
        "source_end_date": "2026-07-01",
        "lookback_years": 3,
        "checksum": "checksum",
        "mode": "daily_price_primary",
        "artifact_root": "gs://bucket/run",
        "summary": {
            "dataset_count": 1,
            "finlab_rows": 0,
            "gap_fill_rows": 0,
            "value_conflicts": 0,
        },
        "diff_reports": [{
            "dataset_lane": "chip_diversity",
            "source": "finlab",
            "generated_at": "2026-07-02T10:30:00+00:00",
            "summary": {
                "finlab_rows": 0,
                "stockvision_rows": 0,
                "matched": 0,
                "missing_in_stockvision": 0,
                "missing_in_finlab": 0,
                "value_conflicts": 0,
                "schema_extra_fields": [],
            },
        }],
    }

    tool.insert_d1_summary(manifest)

    source_quality = next(params for sql, params in calls if "INSERT INTO source_quality_metrics" in sql)
    assert source_quality[1] == "chip_diversity"
    assert source_quality[2] == "2026-07-01"
    assert source_quality[3] == "empty"
    assert source_quality[4] == 1.0


def test_source_quality_aggregates_duplicate_lane_reports_without_empty_overwrite(monkeypatch):
    tool = _load_tool_module()
    calls: list[tuple[str, list]] = []

    def fake_d1_exec(sql, params=None, **_kwargs):
        calls.append((sql, list(params or [])))
        return {"success": True}

    monkeypatch.setattr(tool, "d1_exec", fake_d1_exec)
    manifest = {
        "run_id": "finlab-duplicate-lane-test",
        "generated_at": "2026-07-05T10:30:00+00:00",
        "source_end_date": "2026-07-03",
        "lookback_years": 3,
        "checksum": "checksum",
        "mode": "daily_price_primary",
        "artifact_root": "gs://bucket/run",
        "summary": {
            "dataset_count": 2,
            "finlab_rows": 95,
            "gap_fill_rows": 0,
            "value_conflicts": 0,
        },
        "diff_reports": [
            {
                "dataset_lane": "trading_restrictions",
                "source": "finlab",
                "generated_at": "2026-07-05T10:30:00+00:00",
                "summary": {
                    "finlab_rows": 95,
                    "stockvision_rows": 95,
                    "matched": 95,
                    "missing_in_stockvision": 0,
                    "missing_in_finlab": 0,
                    "value_conflicts": 0,
                    "schema_extra_fields": [],
                },
            },
            {
                "dataset_lane": "trading_restrictions",
                "source": "finlab",
                "generated_at": "2026-07-05T10:31:00+00:00",
                "summary": {
                    "finlab_rows": 0,
                    "stockvision_rows": 0,
                    "matched": 0,
                    "missing_in_stockvision": 0,
                    "missing_in_finlab": 0,
                    "value_conflicts": 0,
                    "schema_extra_fields": [],
                },
            },
        ],
    }

    tool.insert_d1_summary(manifest)

    source_quality_calls = [
        params for sql, params in calls if "INSERT INTO source_quality_metrics" in sql
    ]
    assert len(source_quality_calls) == 1
    source_quality = source_quality_calls[0]
    assert source_quality[1] == "trading_restrictions"
    assert source_quality[2] == "2026-07-03"
    assert source_quality[3] == "ok"
    assert source_quality[4] == 0.0
    metrics = json.loads(source_quality[9])
    assert metrics["finlab_rows"] == 95
    assert metrics["report_count"] == 2


def test_core_specs_include_finlab_wave2_official_replacement_keys():
    tool = _load_tool_module()
    fundamental = next(spec for spec in tool.CORE_SPECS if spec.lane == "fundamental_factor_diversity")
    revenue = next(spec for spec in tool.CORE_SPECS if spec.lane == "revenue")
    daily_price = next(spec for spec in tool.CORE_SPECS if spec.lane == "daily_price")
    emerging_price = next(spec for spec in tool.CORE_SPECS if spec.lane == "emerging_price_diversity")
    chip = next(spec for spec in tool.CORE_SPECS if spec.lane == "chip_diversity")
    global_context = next(spec for spec in tool.CORE_SPECS if spec.lane == "global_context")
    regime_context = next(spec for spec in tool.CORE_SPECS if spec.lane == "regime_context")
    trading_restrictions = next(
        spec for spec in tool.CORE_SPECS
        if spec.lane == "trading_restrictions" and "esb_attention_flag" in spec.keys
    )

    assert daily_price.keys["close"] == "price:收盤價"
    assert daily_price.keys["adj_open"] == "etl:adj_open"
    assert daily_price.keys["adj_high"] == "etl:adj_high"
    assert daily_price.keys["adj_low"] == "etl:adj_low"
    assert daily_price.keys["adj_close"] == "etl:adj_close"
    assert daily_price.keys["market_value"] == "etl:market_value"
    assert daily_price.keys["trade_count"] == "price:成交筆數"
    assert daily_price.keys["last_bid_price"] == "price:最後揭示買價"
    assert daily_price.keys["last_ask_volume"] == "price:最後揭示賣量"
    assert emerging_price.keys["avg_price"] == "rotc_price:日均價"
    assert emerging_price.keys["trade_count"] == "rotc_price:成交筆數"
    assert chip.keys["foreign_buy"] == "institutional_investors_trading_summary:外陸資買進股數(不含外資自營商)"
    assert chip.keys["foreign_sell"] == "institutional_investors_trading_summary:外陸資賣出股數(不含外資自營商)"
    assert chip.keys["trust_buy"] == "institutional_investors_trading_summary:投信買進股數"
    assert chip.keys["trust_sell"] == "institutional_investors_trading_summary:投信賣出股數"
    assert chip.keys["dealer_self_buy"] == "institutional_investors_trading_summary:自營商買進股數(自行買賣)"
    assert chip.keys["dealer_hedge_sell"] == "institutional_investors_trading_summary:自營商賣出股數(避險)"
    assert chip.keys["margin_buy"] == "margin_transactions:融資買進"
    assert chip.keys["margin_cash_repayment"] == "margin_transactions:融資現金償還"
    assert chip.keys["margin_usage_ratio"] == "margin_transactions:融資使用率"
    assert chip.keys["short_stock_repayment"] == "margin_transactions:融券現券償還"
    assert chip.keys["short_usage_ratio"] == "margin_transactions:融券使用率"
    assert chip.keys["margin_balance_total_balance"] == "margin_balance:融資券總餘額"
    assert chip.keys["security_lending_balance"] == "security_lending:借券餘額"
    assert chip.keys["security_lending_sell_balance"] == "security_lending_sell:借券賣出餘額"
    assert chip.keys["broker_top15_buy"] == "etl:broker_transactions:top15_buy"
    assert chip.keys["broker_top15_sell"] == "etl:broker_transactions:top15_sell"
    assert chip.keys["broker_buy_sell_ratio"] == "etl:broker_transactions:buy_sell_ratio"
    assert chip.keys["broker_balance_index"] == "etl:broker_transactions:balance_index"
    assert global_context.keys["world_adj_close"] == "world_index:adj_close"
    assert regime_context.keys["taiex_open"] == "taiex_total_index:開盤指數"
    assert regime_context.keys["taiex_high"] == "taiex_total_index:最高指數"
    assert regime_context.keys["taiex_low"] == "taiex_total_index:最低指數"
    assert regime_context.keys["taiex_close"] == "taiex_total_index:收盤指數"
    assert regime_context.keys["futures_inst_long_trade_lots"] == "futures_institutional_investors_trading_summary:多方交易口數"
    assert regime_context.keys["futures_inst_net_oi_amount_k"] == "futures_institutional_investors_trading_summary:多空未平倉契約金額淨額(千元)"
    assert trading_restrictions.keys["esb_attention_flag"] == "esb_attention_disposal:注意有價證券"
    assert trading_restrictions.keys["esb_disposition_flag"] == "esb_attention_disposal:處置有價證券"
    assert trading_restrictions.keys["esb_disposition_end"] == "esb_attention_disposal:處置結束時間"
    assert revenue.keys["revenue"] == "monthly_revenue:當月營收"
    assert revenue.keys["previous_month_revenue"] == "monthly_revenue:上月營收"
    assert revenue.keys["last_year_cumulative_revenue"] == "monthly_revenue:去年累計營收"
    assert revenue.keys["previous_comparison_pct"] == "monthly_revenue:前期比較增減(%)"
    assert fundamental.keys["pe"] == "price_earning_ratio:本益比"
    assert fundamental.keys["pb"] == "price_earning_ratio:股價淨值比"
    assert fundamental.keys["dividend_yield"] == "price_earning_ratio:殖利率(%)"
    assert fundamental.keys["revenue"] == "financial_statement:營業收入淨額"
    assert fundamental.keys["operating_income"] == "financial_statement:營業利益"
    assert fundamental.keys["net_income"] == "financial_statement:歸屬母公司淨利_損"
    assert fundamental.keys["net_margin"] == "fundamental_features:稅後淨利率"
    assert fundamental.keys["quick_ratio"] == "fundamental_features:速動比率"
    assert fundamental.keys["inventory_turnover"] == "fundamental_features:存貨週轉率"
    assert fundamental.keys["roe_comprehensive"] == "fundamental_features:ROE綜合損益"


def test_official_market_summary_parser_materializes_margin_and_breadth(monkeypatch):
    tool = _load_tool_module()

    def fake_json_get(url, *, label, timeout=30.0):
        if "twtazu_od" in url:
            return [{"市場": "上市股票", "出表日期": "1150626", "上漲": "291", "持平": "84", "下跌": "1965"}]
        if "MI_MARGN" in url:
            return {
                "stat": "OK",
                "date": "20260626",
                "tables": [
                    {},
                    {
                        "data": [
                            ["2330", "台積電", "1", "2", "3", "4", "5", "6", "7", "8", "9", "10", "11"],
                            ["2317", "鴻海", "10", "20", "30", "40", "50", "60", "70", "80", "90", "100", "110"],
                        ]
                    },
                ],
            }
        if "tpex_mainboard_margin_balance" in url:
            return [
                {
                    "Date": "20260626",
                    "SecuritiesCompanyCode": "6488",
                    "MarginPurchase": "2",
                    "MarginSales": "3",
                    "MarginPurchaseBalance": "4",
                    "ShortBuy": "5",
                    "ShortSale": "6",
                    "ShortSaleBalance": "7",
                }
            ]
        return []

    monkeypatch.setattr(tool, "official_json_get", fake_json_get)
    monkeypatch.setattr(tool, "recent_calendar_dates", lambda _days: ["2026-06-26"])
    frames = tool.fetch_official_market_summary_frames(lookback_days=1)

    assert set(frames) == {"market_breadth_summary", "twse_margin_trading_summary", "tpex_margin_trading_summary"}
    assert frames["market_breadth_summary"].iloc[0]["advance_count"] == 291
    assert frames["twse_margin_trading_summary"].iloc[0]["margin_balance_units"] == 55
    assert frames["tpex_margin_trading_summary"].iloc[0]["short_balance_units"] == 7


def test_official_market_summary_required_validator_fails_when_tpex_missing():
    tool = _load_tool_module()
    frames = {
        "twse_margin_trading_summary": pd.DataFrame([{
            "date": "2026-07-01",
            "market_segment": "LISTED",
            "margin_balance_units": 1,
        }]),
    }

    try:
        tool.validate_official_market_summary_frames(frames, target_date="2026-07-01")
    except RuntimeError as exc:
        assert "official_market_summary_missing" in str(exc)
        assert "tpex_margin_trading_summary=missing" in str(exc)
    else:
        raise AssertionError("required official market summary validator must fail when OTC/TPEX is missing")


def test_official_twse_index_parser_materializes_taiex_history(monkeypatch):
    tool = _load_tool_module()

    def fake_json_get(url, *, label, timeout=30.0):
        assert "MI_5MINS_HIST" in url
        return {
            "stat": "OK",
            "data": [
                ["115/06/29", "44,594.81", "45,521.63", "44,594.81", "44,999.90"],
            ],
        }

    monkeypatch.setattr(tool, "official_json_get", fake_json_get)
    monkeypatch.setattr(tool, "taipei_today", lambda: "2026-06-30")

    frame = tool.fetch_official_twse_index_frame()

    assert frame.iloc[0]["date"] == "2026-06-29"
    assert frame.iloc[0]["symbol"] == "TWII"
    assert frame.iloc[0]["close"] == 44999.90


def test_write_parquet_ignores_nonserializable_dataframe_attrs(tmp_path):
    tool = _load_tool_module()
    frame = pd.DataFrame({"date": ["2026-06-26"], "stock_id": ["2330"]})
    rank_rows = pd.DataFrame({"rank_side": ["buy"], "rank_no": [1]})
    frame.attrs["broker_rank_daily"] = rank_rows

    path = tmp_path / "broker_daily.parquet"
    tool.write_parquet(path, frame)

    assert path.exists()
    assert frame.attrs["broker_rank_daily"].equals(rank_rows)


def test_latest_index_uses_date_column_before_range_index():
    tool = _load_tool_module()
    frame = pd.DataFrame({"date": ["2026-06-28", "2026-06-29"], "close": [100.0, 101.0]})

    assert tool.latest_index(frame) == "2026-06-29"


def test_latest_index_does_not_parse_plain_numeric_index_as_epoch_date():
    tool = _load_tool_module()
    frame = pd.DataFrame({"close": [100.0, 101.0]})

    assert tool.latest_index(frame) is None


def test_apply_canonical_d1_waits_for_source_key_report_but_not_summary_writeback():
    source = TOOL_PATH.read_text(encoding="utf-8")

    assert 'manifest["source_key_report_writeback"] = insert_source_key_report' in source
    assert "\n    if args.apply_canonical_d1:" in source
    assert source.index('manifest["source_key_report_writeback"] = insert_source_key_report') < source.index("if args.apply_canonical_d1:")
    assert "materialize_canonical_plan_to_d1" in source
    assert "source_key_blockers=source_key_blockers" in source
    assert 'if manifest["canonical_d1_apply"].get("status") == "ready":' in source
    assert 'manifest["backfill_status"] = "partial_failed"' in source
    assert "validate_canonical_apply_result(manifest.get(\"canonical_d1_apply\"), dry_run=args.canonical_dry_run)" in source
    assert source.index("validate_canonical_apply_result(manifest.get(\"canonical_d1_apply\")") < source.index("insert_d1_summary(manifest)")


def test_finlab_source_contract_drives_required_fields_and_flags():
    tool = _load_tool_module()

    assert tool.FINLAB_SOURCE_CONTRACT["schema_version"] == "stockvision-finlab-source-contract-v1"
    assert tool.finlab_contract_flag_default("FINLAB_KEY_REPORT_ENABLED") is True
    assert tool.finlab_contract_flag_default("FINLAB_KEY_LEVEL_RETRY_ENABLED") is True
    assert tool.finlab_contract_flag_default("FINLAB_ARTIFACT_REUSE_ENABLED") is True
    assert tool.REQUIRED_ATOMIC_WIDE_FIELDS["institutional_amount_summary"] == {"buy_amount", "sell_amount", "net_amount"}
    assert tool.source_key_required("daily_price", "close") is True
    assert tool.source_key_required("daily_price", "trade_count") is False


def test_source_key_status_for_exception_classifies_schema_and_quota():
    tool = _load_tool_module()

    assert tool.source_key_status_for_exception(RuntimeError('ColumnNotFoundError: unable to find column "buy_amount"')) == "schema_mismatch"
    assert tool.source_key_status_for_exception(RuntimeError("Usage exceed 5000 MB/day")) == "quota_blocked"
    assert tool.source_key_status_for_exception(RuntimeError("temporary network issue")) == "failed"


def test_validate_canonical_apply_result_rejects_zero_row_ready_false_positive():
    tool = _load_tool_module()

    try:
        tool.validate_canonical_apply_result(
            {
                "statement_count": 0,
                "row_counts": {"canonical_market_daily": 0},
                "apply_result": {"success_count": 0, "error_count": 0},
            }
        )
    except RuntimeError as exc:
        assert "wrote no D1 statements" in str(exc)
    else:
        raise AssertionError("canonical D1 apply with no writes must not be accepted as ready")


def test_validate_canonical_apply_result_rejects_d1_batch_errors():
    tool = _load_tool_module()

    try:
        tool.validate_canonical_apply_result(
            {
                "statement_count": 3,
                "row_counts": {"canonical_market_daily": 3},
                "apply_result": {"success_count": 2, "error_count": 1},
            }
        )
    except RuntimeError as exc:
        assert "canonical_d1_apply failed" in str(exc)
    else:
        raise AssertionError("canonical D1 apply with batch errors must not be accepted as ready")


def test_required_institutional_amount_fields_fail_closed_when_partial():
    tool = _load_tool_module()
    frames = {
        "sell_amount": pd.DataFrame({"foreign": [70.0]}, index=pd.to_datetime(["2026-07-03"])),
        "net_amount": pd.DataFrame({"foreign": [30.0]}, index=pd.to_datetime(["2026-07-03"])),
    }

    try:
        tool.validate_required_wide_field_completeness(
            "institutional_amount_summary",
            frames,
            target_date="2026-07-03",
        )
    except RuntimeError as exc:
        assert "finlab_required_wide_field_incomplete" in str(exc)
        assert "buy_amount=missing" in str(exc)
    else:
        raise AssertionError("partial institutional_amount_summary artifacts must fail closed")


def test_required_institutional_amount_fields_validate_target_date():
    tool = _load_tool_module()
    frames = {
        "buy_amount": pd.DataFrame({"foreign": [100.0]}, index=pd.to_datetime(["2026-07-02"])),
        "sell_amount": pd.DataFrame({"foreign": [70.0]}, index=pd.to_datetime(["2026-07-03"])),
        "net_amount": pd.DataFrame({"foreign": [30.0]}, index=pd.to_datetime(["2026-07-03"])),
    }

    try:
        tool.validate_required_wide_field_completeness(
            "institutional_amount_summary",
            frames,
            target_date="2026-07-03",
        )
    except RuntimeError as exc:
        assert "buy_amount=missing_target_date:2026-07-03" in str(exc)
    else:
        raise AssertionError("required field with stale-only data must fail closed")


def test_key_scope_json_limits_finlab_data_get_fields():
    tool = _load_tool_module()
    spec = next(spec for spec in tool.CORE_SPECS if spec.lane == "institutional_amount_summary")
    scope = tool.parse_key_scope_json('[{"lane":"institutional_amount_summary","fields":["buy_amount"]}]')

    assert scope == {"institutional_amount_summary": {"buy_amount"}}
    assert tool.spec_keys_for_scope(spec, scope) == {"buy_amount": spec.keys["buy_amount"]}


def test_key_scope_json_empty_fields_keeps_lane_full_fetch():
    tool = _load_tool_module()
    spec = next(spec for spec in tool.CORE_SPECS if spec.lane == "daily_price")
    scope = tool.parse_key_scope_json('[{"lane":"daily_price","fields":[]},{"lane":"fundamental_factor_diversity","fields":["pe","pb"]}]')

    assert tool.spec_keys_for_scope(spec, scope) == spec.keys


def test_source_key_report_writeback_records_attempt_and_latest_state(monkeypatch):
    tool = _load_tool_module()
    captured = {}

    def fake_batch_execute(statements, **kwargs):
        captured["statements"] = statements
        captured["kwargs"] = kwargs
        return {"success_count": len(statements), "error_count": 0}

    monkeypatch.setattr(tool, "d1_batch_execute", fake_batch_execute)
    manifest = {
        "source_key_reports": [{
            "run_id": "finlab-v4-daily-20260703-test",
            "target_date": "2026-07-03",
            "lane": "institutional_amount_summary",
            "canonical_dataset": "canonical_institutional_amount_daily",
            "field": "buy_amount",
            "api_key": "institutional_investors_trading_summary:buy",
            "source": "finlab",
            "required": 1,
            "status": "failed",
            "rows": 0,
            "target_rows": 0,
            "latest_date": None,
            "artifact_uri": None,
            "artifact_path": None,
            "artifact_checksum": None,
            "error_code": "ColumnNotFoundError",
            "error_message": "unable to find column buy_amount",
            "generated_at": "2026-07-03T10:34:00+00:00",
            "metadata_json": "{}",
        }],
    }

    result = tool.insert_source_key_report(manifest)

    assert result["status"] == "written"
    assert result["rows"] == 1
    assert captured["kwargs"]["domain"] == "ops"
    assert len(captured["statements"]) == 2
    assert "INSERT INTO source_key_attempts" in captured["statements"][0][0]
    assert "INSERT INTO source_key_report" in captured["statements"][1][0]


def test_reuse_ready_field_artifacts_completes_partial_institutional_lane(monkeypatch, tmp_path):
    tool = _load_tool_module()
    previous_dir = tmp_path / "previous"
    previous_dir.mkdir()
    sell_path = previous_dir / "sell_amount.parquet"
    net_path = previous_dir / "net_amount.parquet"
    pd.DataFrame({"foreign": [70.0]}, index=pd.to_datetime(["2026-07-03"])).to_parquet(sell_path)
    pd.DataFrame({"foreign": [30.0]}, index=pd.to_datetime(["2026-07-03"])).to_parquet(net_path)
    for key in ("CF_API_TOKEN", "CF_ACCOUNT_ID", "CF_D1_DB_ID"):  # reuse lookup needs D1 credentials
        monkeypatch.setenv(key, "test-only")

    def fake_d1_query(_sql, params=None, **kwargs):
        assert kwargs.get("domain") == "ops"
        assert params[:2] == ["2026-07-03", "institutional_amount_summary"]
        return [
            {
                "field": "sell_amount",
                "api_key": "sell_api",
                "status": "ok",
                "rows": 1,
                "target_rows": 1,
                "latest_date": "2026-07-03",
                "artifact_path": str(sell_path),
                "artifact_uri": None,
                "artifact_checksum": tool.file_sha256(sell_path),
                "last_run_id": "previous-run",
            },
            {
                "field": "net_amount",
                "api_key": "net_api",
                "status": "ok",
                "rows": 1,
                "target_rows": 1,
                "latest_date": "2026-07-03",
                "artifact_path": str(net_path),
                "artifact_uri": None,
                "artifact_checksum": tool.file_sha256(net_path),
                "last_run_id": "previous-run",
            },
        ]

    monkeypatch.setattr(tool, "d1_query", fake_d1_query)
    field_frames = {
        "buy_amount": pd.DataFrame({"foreign": [100.0]}, index=pd.to_datetime(["2026-07-03"])),
    }
    artifacts, reports = tool.reuse_ready_field_artifacts(
        run_id="current-run",
        generated_at="2026-07-03T11:00:00+00:00",
        target_date="2026-07-03",
        lane="institutional_amount_summary",
        lane_dir=tmp_path / "current" / "raw" / "institutional_amount_summary",
        requested_field_frames=field_frames,
        all_keys={
            "buy_amount": "buy_api",
            "sell_amount": "sell_api",
            "net_amount": "net_api",
        },
        run_dir=tmp_path / "current",
        gcs_bucket=None,
        gcs_prefix=None,
    )

    assert sorted(field_frames) == ["buy_amount", "net_amount", "sell_amount"]
    assert not tool.required_wide_field_errors("institutional_amount_summary", field_frames, target_date="2026-07-03")
    assert [artifact["field"] for artifact in artifacts] == ["sell_amount", "net_amount"]
    assert {report["status"] for report in reports} == {"skipped_reused"}


def test_materialize_canonical_plan_applies_ready_datasets_and_marks_blocked(monkeypatch):
    tool = _load_tool_module()
    called = []

    def fake_materialize(_manifest, *, datasets, **_kwargs):
        called.extend(datasets)
        dataset = datasets[0]
        return {
            "statement_count": 1,
            "row_counts": {dataset: 3},
            "apply_result": {"total": 1, "success_count": 1, "error_count": 0, "changes_total": 3},
        }

    monkeypatch.setattr(tool, "materialize_canonical_to_d1", fake_materialize)
    manifest = {
        "run_id": "finlab-v4-daily-20260703-test",
        "generated_at": "2026-07-03T11:00:00+00:00",
        "artifact_root": "/tmp/finlab-test",
    }
    result = tool.materialize_canonical_plan_to_d1(
        manifest,
        start_date="2026-07-03",
        end_date="2026-07-03",
        datasets=["canonical_market_daily", "canonical_institutional_amount_daily"],
        source_key_blockers=[{"lane": "institutional_amount_summary", "reason": "required_wide_field_incomplete"}],
        dry_run=False,
    )

    assert result["status"] == "partial_failed"
    assert called == ["canonical_market_daily"]
    assert result["materialized_datasets"] == ["canonical_market_daily"]
    assert result["blocked_datasets"] == ["canonical_institutional_amount_daily"]
    assert result["per_dataset"]["canonical_institutional_amount_daily"]["status"] == "materializer_blocked"


def test_materialize_canonical_plan_caps_wide_fundamental_chunk_size(monkeypatch):
    tool = _load_tool_module()
    calls = []

    def fake_materialize(_manifest, *, datasets, chunk_size, **_kwargs):
        dataset = datasets[0]
        calls.append((dataset, chunk_size))
        return {
            "statement_count": 1,
            "row_counts": {dataset: 3},
            "apply_result": {"total": 1, "success_count": 1, "error_count": 0, "changes_total": 3},
        }

    monkeypatch.setattr(tool, "materialize_canonical_to_d1", fake_materialize)
    manifest = {
        "run_id": "finlab-v4-daily-20260707-test",
        "generated_at": "2026-07-07T13:00:00+00:00",
        "artifact_root": "/tmp/finlab-test",
    }

    result = tool.materialize_canonical_plan_to_d1(
        manifest,
        start_date="2026-07-07",
        end_date="2026-07-07",
        datasets=["canonical_market_daily", "canonical_fundamental_features"],
        source_key_blockers=[],
        chunk_size=250,
        dry_run=False,
    )

    assert calls == [
        ("canonical_market_daily", 250),
        ("canonical_fundamental_features", 10),
    ]
    assert result["per_dataset"]["canonical_fundamental_features"]["chunk_size"] == 10
    assert result["per_dataset"]["canonical_market_daily"]["chunk_size"] == 250


def test_materialize_canonical_plan_uses_direct_trading_restrictions_owner(monkeypatch):
    tool = _load_tool_module()
    monkeypatch.setattr(tool, "materialize_canonical_to_d1", lambda *_args, **_kwargs: pytest.fail("generic owner must not run"))
    monkeypatch.setattr(tool, "insert_finlab_trading_restrictions", lambda _manifest: 12)
    manifest = {"run_id": "finlab-v4-daily-20260720-test", "generated_at": "2026-07-20T13:00:00+00:00", "artifact_root": "/tmp/finlab-test"}
    result = tool.materialize_canonical_plan_to_d1(manifest, start_date="2026-07-20", end_date="2026-07-20", datasets=["canonical_trading_restrictions"], source_key_blockers=[], dry_run=False)
    assert result["status"] == "ready"
    assert result["row_counts"]["canonical_trading_restrictions"] == 12
    assert result["per_dataset"]["canonical_trading_restrictions"]["materializer"] == "finlab_trading_restrictions_direct"


def test_materialize_canonical_plan_marks_all_blocked_without_throwing():
    tool = _load_tool_module()
    manifest = {
        "run_id": "finlab-v4-daily-20260703-test",
        "generated_at": "2026-07-03T11:00:00+00:00",
        "artifact_root": "/tmp/finlab-test",
    }

    result = tool.materialize_canonical_plan_to_d1(
        manifest,
        start_date="2026-07-03",
        end_date="2026-07-03",
        datasets=["canonical_institutional_amount_daily"],
        source_key_blockers=[{"lane": "institutional_amount_summary", "reason": "required_wide_field_incomplete"}],
        dry_run=False,
    )

    assert result["status"] == "materializer_blocked"
    assert result["statement_count"] == 0
    assert result["materialized_datasets"] == []
    assert result["blocked_datasets"] == ["canonical_institutional_amount_daily"]

def test_broker_raw_observation_distinguishes_provider_delay_from_normalized_empty():
    tool = _load_tool_module()
    raw = pd.DataFrame({"date": ["2026-09-18"], "stock_id": ["2330"],
                        "broker": ["A"], "buy": [1000], "sell": [500]})
    observation = tool.broker_source_observation(raw, "2026-09-21")
    assert observation["required_columns_valid"] is True
    assert observation["raw_rows"] == observation["valid_date_rows"] == 1
    assert observation["raw_max_date"] == "2026-09-18"
    assert observation["target_rows"] == 0
    assert tool.normalize_broker_transactions_daily(raw, "2026-09-21").empty
    assert not tool.broker_source_observation(raw.drop(columns=["buy"]), "2026-09-21")["required_columns_valid"]
    raw.loc[0, "date"] = "invalid"
    assert tool.broker_source_observation(raw, "2026-09-21")["valid_date_rows"] == 0



def test_actual_daily_materialize_entry_seals_full_market_cap_history(monkeypatch,tmp_path):
    from types import SimpleNamespace
    tool=_load_tool_module()
    days=pd.to_datetime(["2026-09-28","2026-09-29"])
    source=pd.DataFrame({str(symbol):[100.,101.] for symbol in range(3000,3100)},index=days)
    announcement=_load_rights_tool().no_rights_announcement()
    monkeypatch.setitem(sys.modules,"finlab",SimpleNamespace(data=SimpleNamespace(
        get=lambda key:announcement if key=="dividend_announcement" else source.copy()),login=lambda:None))
    monkeypatch.setattr(tool,"login_finlab_sdk",lambda login:None)
    monkeypatch.setattr(tool,"d1_counts",lambda start,keys=None:{})
    monkeypatch.setattr(tool,"start_date_for_years",lambda years:"2026-09-01")
    from test_training_session_calendar import calendar_fixture
    calendar,_=calendar_fixture()
    def official(url,**kwargs):
        if "type=MS" in url:
            from urllib.parse import urlparse,parse_qs
            day=parse_qs(urlparse(url).query)["date"][0]
            return {"stat":"OK","date":day,"tables":[{"fields":["類型","整體市場","股票"],"data":[["上漲","90","60"],["下跌","90","40"]]}]}
        market="TWSE" if "twse.com" in url else "TPEX"
        return json.loads(calendar.data[f"capture/raw/daily_price_full_vintage/official_calendar/{market}-2026-09.json"])
    monkeypatch.setattr(tool,"official_json_get",official)
    from services import training_us_capture
    monkeypatch.setattr(training_us_capture,"write_us_quote_capture",lambda **kw: None)
    monkeypatch.setattr(tool.time,"sleep",lambda seconds:None)
    tool.materialize_specs(years=4,run_dir=tmp_path,lanes=["daily_price"],
        source_start_date="2026-09-29",source_end_date="2026-09-29")
    manifest=json.loads((tmp_path/"raw/daily_price_full_vintage/manifest.json").read_text())
    assert "market_value" in manifest["checksums"]
    full=pd.read_parquet(tmp_path/"raw/daily_price_full_vintage/market_value.parquet")
    daily=pd.read_parquet(tmp_path/"raw/daily_price/market_value.parquet")
    assert list(full.index.strftime("%Y-%m-%d"))==["2026-09-28","2026-09-29"]
    assert list(daily.index.strftime("%Y-%m-%d"))==["2026-09-29"]
    assert full["3004"].tolist()==[100.,101.]


def test_daily_materialize_retains_auxiliary_history_before_daily_canonical_clip(monkeypatch, tmp_path):
    from types import SimpleNamespace
    tool = _load_tool_module()
    days = pd.to_datetime(['2026-10-12', '2026-10-13'])
    frame = pd.DataFrame({'2330': [0., 2.]}, index=days)
    monkeypatch.setitem(sys.modules, 'finlab', SimpleNamespace(data=SimpleNamespace(get=lambda _: frame.copy()), login=lambda: None))
    monkeypatch.setattr(tool, 'login_finlab_sdk', lambda _: None)
    monkeypatch.setattr(tool, 'd1_counts', lambda _, keys=None: {})
    monkeypatch.setattr(tool, 'start_date_for_years', lambda _: '2023-10-13')
    monkeypatch.setattr(tool, 'required_wide_field_errors', lambda *a, **kw: [])
    tool.materialize_specs(years=3, run_dir=tmp_path, lanes=['fundamental_factor_diversity'],
        source_start_date='2026-10-13', source_end_date='2026-10-13', daily_refresh=True,
        key_scope={'fundamental_factor_diversity': {'pe', 'pb'}})
    full = pd.read_parquet(tmp_path / 'raw/training_auxiliary_full_vintage/pe.parquet')
    canonical = pd.read_parquet(tmp_path / 'raw/fundamental_factor_diversity/pe.parquet')
    assert full['2330'].tolist() == [0., 2.]
    assert canonical['2330'].tolist() == [2.]


def _legacy_normalize_broker(tool, frame, start):
    """Pre-window implementation, kept verbatim as the output oracle."""
    date_col = tool._first_existing_column(frame, ("date", "日期", "trade_date"))
    stock_col = tool._first_existing_column(frame, ("stock_id", "symbol", "股票代號", "證券代號"))
    broker_col = tool._first_existing_column(frame, ("broker", "broker_code", "securities_broker", "分點", "券商", "證券商"))
    buy_col = tool._first_existing_column(frame, ("buy_shares", "buy_volume", "buy_qty", "buy", "買進股數", "買進張數"))
    sell_col = tool._first_existing_column(frame, ("sell_shares", "sell_volume", "sell_qty", "sell", "賣出股數", "賣出張數"))
    out = frame.copy()
    out["date"] = pd.to_datetime(out[date_col], errors="coerce")
    out = out[out["date"] >= pd.Timestamp(start)]
    out["stock_id"] = [tool._clean_symbol(row.get(stock_col), row) for row in out.to_dict(orient="records")]
    out["broker_code"] = out[broker_col].astype(str).str.strip() if broker_col else "unknown"
    out["buy_shares_raw"] = pd.to_numeric(out[buy_col], errors="coerce").fillna(0)
    out["sell_shares_raw"] = pd.to_numeric(out[sell_col], errors="coerce").fillna(0)
    out["broker_net"] = out["buy_shares_raw"] - out["sell_shares_raw"]
    out = out[(out["stock_id"] != "") & out["date"].notna()]
    if out.empty:
        return pd.DataFrame()
    broker_daily = out.groupby(["date", "stock_id", "broker_code"], observed=True).agg(
        broker_buy_shares=("buy_shares_raw", "sum"), broker_sell_shares=("sell_shares_raw", "sum"),
        broker_net=("broker_net", "sum")).reset_index()
    broker_daily["abs_broker_net"] = broker_daily["broker_net"].abs()
    dominant = (broker_daily.sort_values(["date", "stock_id", "abs_broker_net"], ascending=[True, True, False])
        .groupby(["date", "stock_id"], observed=True).head(1)[["date", "stock_id", "broker_code", "broker_net", "abs_broker_net"]]
        .rename(columns={"broker_code": "dominant_broker_code", "broker_net": "dominant_net_shares",
                         "abs_broker_net": "dominant_abs_net_shares"}))
    pressure = broker_daily.groupby(["date", "stock_id"], observed=True).agg(
        gross_imbalance_shares=("abs_broker_net", "sum"),
        directional_broker_count=("abs_broker_net", lambda values: int((values > 0).sum()))).reset_index()
    grouped = out.groupby(["date", "stock_id"], observed=True).agg(
        buy_shares=("buy_shares_raw", "sum"), sell_shares=("sell_shares_raw", "sum"),
        broker_count=("broker_code", "nunique")).reset_index()
    grouped = grouped.merge(dominant, on=["date", "stock_id"], how="left").merge(pressure, on=["date", "stock_id"], how="left")
    grouped["buy_sell_net"] = grouped["dominant_net_shares"].fillna(0)
    grouped["source"] = "finlab.broker_transactions"
    grouped["market_segment"] = "LISTED_OTC"
    grouped.attrs["broker_rank_daily"] = tool.build_broker_rank_daily(
        broker_daily, market_segment="LISTED_OTC", source="finlab.broker_transactions")
    return grouped


def _synthetic_broker_frame(string_dates=False):
    import numpy as np
    rng = np.random.default_rng(7)
    days = pd.bdate_range("2026-07-20", "2026-09-30")
    symbols = ["2330", "2330 台積電", "00878", "6488", "invalid", None]
    brokers = ["1020", " 1020", "9A00", "1030", "8440 "]
    rows = []
    for day in days:
        for symbol in symbols:
            for broker in brokers:
                buy, sell = float(rng.integers(0, 6) * 1000), float(rng.integers(0, 6) * 1000)
                rows.append([day, symbol, broker, buy, sell])
        # Exact |net| tie with opposite signs on the same symbol/day.
        rows.append([day, "3008", "1020", 5000.0, 0.0])
        rows.append([day, "3008", "9A00", 0.0, 5000.0])
    frame = pd.DataFrame(rows, columns=["date", "symbol", "broker", "buy", "sell"])
    frame.loc[3, "buy"] = float("nan")
    frame.loc[11, "sell"] = None
    frame.loc[17, "date"] = pd.NaT
    frame = frame.sample(frac=1.0, random_state=3).reset_index(drop=True)
    frame["stock_id"] = frame["symbol"]
    if string_dates:
        frame["date"] = frame["date"].dt.strftime("%Y-%m-%d")
    return frame


@pytest.mark.parametrize("string_dates", [False, True])
def test_windowed_broker_normalization_matches_single_pass(tmp_path, string_dates):
    import hashlib
    tool = _load_tool_module()
    frame = _synthetic_broker_frame(string_dates)
    before = frame.copy()
    expected = _legacy_normalize_broker(tool, frame, "2026-08-03")
    actual = tool.normalize_broker_transactions_daily(frame, "2026-08-03")
    pd.testing.assert_frame_equal(frame, before)
    pd.testing.assert_frame_equal(actual, expected)
    pd.testing.assert_frame_equal(actual.attrs["broker_rank_daily"], expected.attrs["broker_rank_daily"])
    assert expected["date"].nunique() > 14
    for name, left, right in (("daily", actual, expected),
                              ("rank", actual.attrs["broker_rank_daily"], expected.attrs["broker_rank_daily"])):
        a, b = tmp_path / f"{name}-new.parquet", tmp_path / f"{name}-old.parquet"
        tool.write_parquet(a, tool.filter_rows_date_range(left, start_date="2026-08-03", end_date="2026-09-29"))
        tool.write_parquet(b, tool.filter_rows_date_range(right, start_date="2026-08-03", end_date="2026-09-29"))
        assert hashlib.sha256(a.read_bytes()).hexdigest() == hashlib.sha256(b.read_bytes()).hexdigest()
    assert tool.normalize_broker_transactions_daily(frame, "2026-12-01").empty


def test_filter_rows_date_range_matches_copy_first_version():
    import warnings
    tool = _load_tool_module()
    frame = _synthetic_broker_frame()

    def legacy(df, start_date=None, end_date=None):
        out = pd.DataFrame(df).copy()
        if out.empty or "date" not in out.columns or (not start_date and not end_date):
            return out
        parsed = pd.to_datetime(out["date"], errors="coerce")
        mask = parsed.notna()
        if start_date:
            mask &= parsed >= pd.Timestamp(start_date)
        if end_date:
            mask &= parsed <= pd.Timestamp(end_date)
        return out[mask.to_numpy()].copy()

    for start, end in (("2026-08-03", "2026-09-29"), (None, None), ("2026-09-01", None)):
        actual = tool.filter_rows_date_range(frame, start_date=start, end_date=end)
        pd.testing.assert_frame_equal(actual, legacy(frame, start, end))
        assert actual is not frame
        with warnings.catch_warnings():
            warnings.simplefilter("error")
            actual["buy"] = -1.0
        assert (frame["buy"] != -1.0).all()


_D1_ENV = ("CF_API_TOKEN", "CF_ACCOUNT_ID", "CF_D1_DB_ID", "FINLAB_CONTROLLER_TOKEN", "ML_CONTROLLER_TOKEN",
           "ML_CONTROLLER_SECRET", "FINLAB_CONTROLLER_D1_QUERY_URL", "ML_CONTROLLER_D1_QUERY_URL")


def _no_d1_env(monkeypatch, tmp_path, *extra):
    for key in (*_D1_ENV, "GCS_BUCKET_NAME", "FINLAB_DAILY_HISTORY_BOOTSTRAP_REF"):
        monkeypatch.delenv(key, raising=False)
    monkeypatch.setenv("FINLAB_API_KEY", "test-only")
    monkeypatch.setattr(sys, "argv", ["finlab_v4_remote_backfill.py", "--years", "3", "--run-id", "no-d1",
                                      "--output-dir", str(tmp_path), *extra])


def test_read_only_run_without_d1_credentials_skips_d1_and_records_it(monkeypatch, tmp_path):
    tool = _load_tool_module()
    _no_d1_env(monkeypatch, tmp_path)

    def forbidden(*args, **kwargs):
        raise AssertionError("d1_touched_without_credentials")

    for name in ("market_d1_query", "ops_d1_query", "d1_query", "d1_request", "d1_exec"):
        monkeypatch.setattr(tool, name, forbidden)

    def materialize(**kwargs):
        assert tool.d1_counts("2023-10-25") is None
        assert tool.read_ready_source_key_artifacts(target_date="2026-10-28", lane="broker", fields=["x"]) == {}
        diff = {"summary": {"missing_in_stockvision": None, "value_conflicts": 0}}
        return [{"finlab_rows": 3, "stockvision_rows": None}], [diff], [], []

    monkeypatch.setattr(tool, "materialize_specs", materialize)
    # A reused Modal container still holds the previous run's retry log.
    monkeypatch.setattr(tool, "D1_PROXY_RETRIES", [{"label": "previous-run", "attempt": 1, "reason": "HTTP 502"}])
    assert tool.main() == 0
    assert tool.D1_PROXY_RETRIES == []
    manifest = json.loads((tmp_path / "no-d1" / "manifest.json").read_text(encoding="utf-8"))
    assert manifest["d1_unavailable"] == {"reason": "no_d1_credentials", "stockvision_rows_observed": False,
                                          "skipped": ["d1_counts", "source_key_report_reuse"]}
    assert manifest["summary"]["missing_in_stockvision"] == 0 and "gcs_upload" not in manifest


@pytest.mark.parametrize("flag", ["--write-d1", "--apply-canonical-d1"])
def test_d1_writing_run_without_credentials_still_exits_missing_env(monkeypatch, tmp_path, flag):
    tool = _load_tool_module()
    _no_d1_env(monkeypatch, tmp_path, flag)
    monkeypatch.setattr(tool, "materialize_specs", lambda **kwargs: pytest.fail("must exit before fetching"))
    with pytest.raises(SystemExit, match="missing env vars: CF_API_TOKEN,CF_ACCOUNT_ID,CF_D1_DB_ID"):
        tool.main()


def test_d1_counts_unchanged_when_credentials_exist(monkeypatch):
    tool = _load_tool_module()
    for key in _D1_ENV:
        monkeypatch.delenv(key, raising=False)
    for key in ("CF_API_TOKEN", "CF_ACCOUNT_ID", "CF_D1_DB_ID"):
        monkeypatch.setenv(key, "test-only")
    monkeypatch.setattr(tool, "market_d1_query", lambda sql, params: [{"n": 7}])
    counts = tool.d1_counts("2023-10-25")
    assert counts["daily_price"] == 7 and tool.D1_UNAVAILABLE_SKIPS == []


SIX_LANES = "daily_price,chip_diversity,revenue,fundamental_factor_diversity,training_shareholding,broker_flow_diversity"


def test_fundamental_training_fields_only_keeps_every_requested_lane(monkeypatch, tmp_path):
    tool = _load_tool_module()
    _no_d1_env(monkeypatch, tmp_path, "--lanes", SIX_LANES, "--fundamental-training-fields-only")
    seen = {}

    def materialize(**kwargs):
        seen.update(kwargs)
        return [], [], [], []

    monkeypatch.setattr(tool, "materialize_specs", materialize)
    assert tool.main() == 0
    lanes = SIX_LANES.split(",")
    assert set(seen["key_scope"]) == set(lanes) and set(seen["lanes"]) == set(lanes)
    fundamental = {"eps", "roe", "pe", "pb", "dividend_yield", "revenue_growth_yoy"}
    assert seen["key_scope"]["fundamental_factor_diversity"] == fundamental
    for spec in tool.CORE_SPECS:
        if spec.lane not in lanes:
            continue
        keys = tool.spec_keys_for_scope(spec, seen["key_scope"])
        if spec.lane == "fundamental_factor_diversity":
            financial = {k for k in keys.values() if k.startswith(tool.PIT_DEADLINE_NAMESPACES)}
            assert financial == {"fundamental_features:每股稅後淨利", "fundamental_features:ROE稅後", "fundamental_features:營收成長率"}
            assert "fundamental_features:營業費用率" not in keys.values()  # unconsumed ratio with vendor inf
        else:
            assert keys == dict(spec.keys)  # every other requested lane keeps all its keys

    for extra, reason in ((["--key-scope-json", '{"fundamental_factor_diversity":["eps"]}'],
                           "fundamental_training_fields_only_conflicts_with_key_scope_json"),
                          ([], "fundamental_training_fields_only_requires_explicit_fundamental_lane")):
        lanes_arg = SIX_LANES if extra else "daily_price"
        _no_d1_env(monkeypatch, tmp_path, "--lanes", lanes_arg, "--fundamental-training-fields-only", *extra)
        with pytest.raises(SystemExit, match=reason):
            tool.main()


def test_training_capture_fails_closed_when_requested_lane_is_skipped(monkeypatch, tmp_path):
    """A key_scope naming only one lane used to skip the rest and still report ready."""
    tool = _load_tool_module()
    sessions = pd.bdate_range("2026-10-01", "2026-10-22")
    frames = {}

    def get(key):
        if key not in frames:
            frames[key] = pd.DataFrame({"2330": np.arange(len(sessions), dtype=float) + 100.0}, index=sessions)
        return frames[key]

    monkeypatch.setitem(sys.modules, "finlab", SimpleNamespace(data=SimpleNamespace(get=get), login=lambda *a: None))
    monkeypatch.setattr(tool, "login_finlab_sdk", lambda fn: None)
    monkeypatch.setattr(tool, "d1_counts", lambda *a, **k: None)
    for name in ("write_official_training_calendar", "write_training_breadth_capture"):
        monkeypatch.setattr(tool, name, lambda **kwargs: None)
    common = dict(years=3, lanes=["chip_diversity", "fundamental_factor_diversity"], source_start_date="2026-10-01",
                  source_end_date="2026-10-22", training_capture_start_date="2026-10-01")
    only_fundamental = {"fundamental_factor_diversity": {"pe", "pb"}}
    summaries, _, _, blockers = tool.materialize_specs(run_dir=tmp_path / "skipped", key_scope=only_fundamental, **common)
    assert [s["lane"] for s in summaries] == ["fundamental_factor_diversity"]
    assert {"lane": "chip_diversity", "reason": "requested_lane_produced_no_dataset"} in blockers
    both = {"chip_diversity": set(), **only_fundamental}
    summaries, _, _, blockers = tool.materialize_specs(run_dir=tmp_path / "both", key_scope=both, **common)
    assert sorted(s["lane"] for s in summaries) == ["chip_diversity", "fundamental_factor_diversity"]
    assert not [b for b in blockers if b.get("reason") == "requested_lane_produced_no_dataset"]


def test_monthly_revenue_required_field_uses_release_window_only_when_asked():
    tool = _load_tool_module()
    frame = pd.DataFrame({"2330": [1.0, 2.0]}, index=pd.to_datetime(["2026-09-10", "2026-10-12"]))
    target = "2026-10-22"
    assert tool.required_wide_field_errors("revenue", {"revenue": frame}, target_date=target) == [
        "revenue=missing_target_date:2026-10-22"]  # daily semantics unchanged
    assert tool.required_wide_field_errors("revenue", {"revenue": frame}, target_date=target,
                                           target_window_days=tool.MONTHLY_RELEASE_WINDOW_DAYS) == []
    stale = frame.loc[:"2026-09-10"]
    assert tool.required_wide_field_errors("revenue", {"revenue": stale}, target_date="2026-10-30",
                                           target_window_days=45) == ["revenue=missing_target_date:2026-10-30:window_days=45"]
    assert tool.MONTHLY_RELEASE_LANES == {"revenue"}


def test_lane_first_seen_records_observed_wall_clock_per_field():
    tool = _load_tool_module()
    row = tool.source_key_report_row(run_id="r", target_date="2026-10-30", lane="margin",
                                     field="margin_balance", api_key="k", status="ok", rows=3,
                                     target_rows=2, latest_date="2026-10-30", generated_at="2026-10-30T13:00:00+00:00")
    assert row["observed_at"].endswith("+00:00") and row["generated_at"] == "2026-10-30T13:00:00+00:00"
    reports = [{**row, "observed_at": "2026-10-30T13:07:00+00:00"}, {**row, "observed_at": "2026-10-30T13:05:00+00:00"},
               {**row, "field": "short_balance", "status": "skipped_reused", "observed_at": "2026-10-30T13:01:00+00:00"},
               {**row, "field": "eps", "error_code": "KeyError", "observed_at": "2026-10-30T13:01:00+00:00"},
               {**row, "field": "short_ratio", "status": "missing_target_date", "target_rows": 0,
                "observed_at": "2026-10-30T13:01:00+00:00"},
               {**row, "field": "roe", "status": "empty", "rows": 0, "target_rows": 0,
                "observed_at": "2026-10-30T13:01:00+00:00"},
               # status ok but nothing for the target date is not a first sighting either.
               {**row, "field": "pe", "target_rows": 0, "observed_at": "2026-10-30T13:01:00+00:00"}]
    seen = tool.lane_first_seen(reports)
    assert list(seen) == ["margin:margin_balance"]
    assert seen["margin:margin_balance"]["observed_at"] == "2026-10-30T13:05:00+00:00"
    assert seen["margin:margin_balance"]["target_rows"] == 2


def _sealed_vintage(tool, run_dir, monkeypatch, fields=("close", "open", "high", "low")):
    monkeypatch.setattr(tool, "start_date_for_years", lambda _years: "2026-09-01")
    dates = pd.to_datetime(["2026-09-24", "2026-09-29", "2026-09-30"])
    raw = {"close": [100.0, 102.0, 101.0], "open": [99.0, 101.0, 102.0], "high": [101.0, 103.0, 104.0], "low": [98.0, 100.0, 100.5]}
    frames = {field: pd.DataFrame({"2357": values, "2330": values}, index=dates) for field, values in raw.items()}
    frames["adj_close"] = frames["close"] * 2.0
    frames["adj_open"] = frames["open"] * 2.0
    frames = {field: tool.normalize_wide_index(frame) for field, frame in frames.items()
              if field in fields or field.startswith("adj_")}
    tool.write_adjusted_price_vintage(frames, run_dir=run_dir, years=3, end_date="2026-09-30")


def _reader(anchor, *, stored_through="2026-09-29", ids=None, calls=None, open_events=None, kbreak_rows=None):
    """A D1 reader for the rebase planner: latest stored date, ops open events, anchor/kbreak rows, stock identities."""
    def query(sql, params, domain):
        if calls is not None:
            calls.append((domain, list(params)))
        if domain == "ops":
            return list(open_events or [])
        if domain == "core":
            return [{"id": ids[s], "symbol": s} for s in params if s in (ids or {})]
        if "AS max_date" in sql:
            return [{"max_date": stored_through}]
        if "date>=? AND date<?" in sql:
            return list(anchor if kbreak_rows is None else kbreak_rows)
        return anchor
    return query


def test_rebased_anchor_rewrites_stock_outside_the_window_and_the_whole_legacy_mirror(monkeypatch, tmp_path):
    tool = _load_tool_module()
    _sealed_vintage(tool, tmp_path, monkeypatch)
    calls = []
    # 2330 was stored on this capture's basis; 2357 on a stale one.
    anchor = [{"stock_id": "2330", "date": "2026-09-24", "adj_close": 200.0},
              {"stock_id": "2357", "date": "2026-09-24", "adj_close": 200.0 / 1.4927}]
    receipt, statements = tool.plan_adjusted_rebase_repair(
        {"artifact_root": str(tmp_path), "run_id": "finlab-v4-daily-20260930-1"},
        start_date="2026-09-29", end_date="2026-09-30", query=_reader(anchor, ids={"2357": 77}, calls=calls))
    # The anchor is the last date before the upsert window, which this run rewrites anyway.
    assert calls == [
        ("market", []),
        ("ops", []),
        ("market", ["2026-09-24"]),
        ("market", ["2357", "2026-05-02", "2026-10-01"]),
        ("core", ["2357"]),
    ]
    assert receipt["status"] == "checked" and [r["stock_id"] for r in receipt["rebased"]] == ["2357"]
    assert abs(receipt["rebased"][0]["k"] - 1.4927) < 1e-9
    assert receipt["canonical_rows"] == 1 and receipt["legacy_mirror_rows"] == 3
    assert all("as_of_date" not in sql for sql, _ in statements)
    # Mirror first, canonical after it, so a write that stops part way leaves the canonical anchor stale.
    assert [sql.split()[1] for sql, _ in statements] == ["stock_prices"] * 3 + ["canonical_market_daily"]
    assert statements[0][1] == [200.0, 77, "2026-09-24"]
    canonical = statements[-1][1]
    # adj_open, adj_high, adj_low, adj_close, lineage, stock_id, date, source
    assert canonical[:4] == [198.0, 202.0, 196.0, 200.0] and canonical[5:] == ["2357", "2026-09-24", "finlab.price"]
    assert json.loads(canonical[4]) == {"run_id": "finlab-v4-daily-20260930-1", "reason": "vendor_adjustment_rebase",
                                        "anchor_first": "2026-09-24", "anchor_last": "2026-09-24", "anchor_count": 1}


def _sealed_trading_days(tool, run_dir, monkeypatch, dates):
    monkeypatch.setattr(tool, "start_date_for_years", lambda _years: dates[0])
    index = pd.to_datetime(dates)
    close = [100.0 + i for i in range(len(dates))]
    raw = {"close": close, "open": close, "high": [c + 1 for c in close], "low": [c - 1 for c in close]}
    frames = {field: pd.DataFrame({"2357": values}, index=index) for field, values in raw.items()}
    frames["adj_close"] = frames["close"] * 2.0
    frames["adj_open"] = frames["open"] * 2.0
    frames = {field: tool.normalize_wide_index(frame) for field, frame in frames.items()}
    tool.write_adjusted_price_vintage(frames, run_dir=run_dir, years=3, end_date=dates[-1])
    return dict(zip(dates, close))


@pytest.mark.parametrize("missed_runs", [1, 2])
def test_runs_that_skipped_the_check_are_repaired_by_the_next_sealed_run(monkeypatch, tmp_path, missed_runs):
    """Daily windows are 7 calendar days and overlap day by day: a run that skipped the check still
    upserts its window on the new basis, so the next run must compare dates further back than one."""
    import sqlite3

    tool = _load_tool_module()
    days = [d.strftime("%Y-%m-%d") for d in pd.bdate_range("2026-09-01", "2026-10-09")]
    close = _sealed_trading_days(tool, tmp_path, monkeypatch, days)
    db = sqlite3.connect(":memory:")
    db.row_factory = sqlite3.Row
    db.execute("CREATE TABLE canonical_market_daily (stock_id TEXT, date TEXT, source TEXT, adj_open REAL, "
               "adj_high REAL, adj_low REAL, adj_close REAL, lineage_json TEXT)")
    db.execute("CREATE TABLE stock_prices (stock_id INTEGER, date TEXT, adj_close REAL)")
    db.execute("CREATE TABLE stocks (id INTEGER, symbol TEXT)")
    db.execute("INSERT INTO stocks VALUES (77, '2357')")
    stale = 1 / 1.4927

    def upsert(start, end, basis):
        for date in (d for d in days if start <= d <= end):
            db.execute("DELETE FROM canonical_market_daily WHERE date=?", [date])
            db.execute("INSERT INTO canonical_market_daily VALUES ('2357', ?, 'finlab.price', 0, 0, 0, ?, '{}')",
                       [date, 2 * close[date] * basis])
            db.execute("DELETE FROM stock_prices WHERE date=?", [date])
            db.execute("INSERT INTO stock_prices VALUES (77, ?, ?)", [date, 2 * close[date] * basis])

    def window(end):
        return tool.default_canonical_window(generated_at=f"{end}T13:00:00+00:00", window_days=7)

    def query(sql, params, domain):
        return [dict(row) for row in db.execute(sql, params).fetchall()]

    upsert(days[0], "2026-10-06", stale)  # history before the vendor correction
    runs = ["2026-10-07", "2026-10-08", "2026-10-09"]
    for end in runs[:missed_runs]:  # sealed runs whose check was skipped still rewrite their window
        upsert(*window(end), 1.0)
    end = runs[missed_runs]
    start, _ = window(end)
    receipt, statements = tool.plan_adjusted_rebase_repair(
        {"artifact_root": str(tmp_path), "run_id": "r"}, start_date=start, end_date=end, query=query)
    assert [r["stock_id"] for r in receipt["rebased"]] == ["2357"]
    for sql, params in statements:
        db.execute(sql, params)
    upsert(start, end, 1.0)
    stored = {r["date"]: r["adj_close"] for r in query("SELECT date, adj_close FROM canonical_market_daily", [], "market")}
    mirror = {r["date"]: r["adj_close"] for r in query("SELECT date, adj_close FROM stock_prices", [], "market")}
    expected = {d: 2 * close[d] for d in days if d <= end}
    assert stored == expected and mirror == expected
    # One anchor date (the previous design) no longer reaches the stale history.
    monkeypatch.setattr(tool, "ADJUSTED_REBASE_ANCHOR_DATES", 1)
    upsert(days[0], "2026-10-06", stale)
    for run_end in runs[:missed_runs]:
        upsert(*window(run_end), 1.0)
    receipt, _ = tool.plan_adjusted_rebase_repair(
        {"artifact_root": str(tmp_path), "run_id": "r"}, start_date=start, end_date=end, query=query)
    assert receipt["rebased"] == []


def test_matching_anchor_writes_nothing_and_missing_capture_stays_unverified(monkeypatch, tmp_path):
    tool = _load_tool_module()
    receipt, statements = tool.plan_adjusted_rebase_repair(
        {"artifact_root": str(tmp_path), "run_id": "r"}, end_date="2026-09-30", query=lambda *a, **k: [])
    assert receipt == {"status": "unverified_no_full_vintage"} and statements == []
    _sealed_vintage(tool, tmp_path, monkeypatch)
    anchor = [{"stock_id": s, "date": "2026-09-29", "adj_close": 204.0} for s in ("2330", "2357")]
    receipt, statements = tool.plan_adjusted_rebase_repair(
        {"artifact_root": str(tmp_path), "run_id": "r"}, end_date="2026-09-30", query=_reader(anchor))
    assert receipt["status"] == "checked" and receipt["rebased"] == [] and statements == []
    assert receipt["checked"] == 2


def test_zero_stored_anchor_is_rewritten_not_divided(monkeypatch, tmp_path):
    tool = _load_tool_module()
    _sealed_vintage(tool, tmp_path, monkeypatch)
    anchor = [{"stock_id": "2357", "date": "2026-09-24", "adj_close": 0.0},
              {"stock_id": "2330", "date": "2026-09-24", "adj_close": 200.0}]
    receipt, statements = tool.plan_adjusted_rebase_repair(
        {"artifact_root": str(tmp_path), "run_id": "r"}, start_date="2026-09-29", end_date="2026-09-30",
        query=_reader(anchor, ids={"2357": 77}))
    assert receipt["status"] == "checked" and receipt["rebased"] == [{"stock_id": "2357", "k": None}]
    assert len(statements) == 4


def test_replayed_older_capture_never_rewrites_newer_history(monkeypatch, tmp_path):
    tool = _load_tool_module()
    _sealed_vintage(tool, tmp_path, monkeypatch)
    anchor = [{"stock_id": "2357", "date": "2026-09-29", "adj_close": 1.0}]
    receipt, statements = tool.plan_adjusted_rebase_repair(
        {"artifact_root": str(tmp_path), "run_id": "r"}, end_date="2026-09-30",
        query=_reader(anchor, stored_through="2026-10-02", ids={"2357": 77}))
    assert receipt == {"status": "skipped_not_latest", "stored_through": "2026-10-02"} and statements == []


def test_anchor_outside_the_capture_is_unverified_not_checked(monkeypatch, tmp_path):
    tool = _load_tool_module()
    _sealed_vintage(tool, tmp_path, monkeypatch)
    anchor = [{"stock_id": "2357", "date": "2026-08-31", "adj_close": 1.0}]
    receipt, statements = tool.plan_adjusted_rebase_repair(
        {"artifact_root": str(tmp_path), "run_id": "r"}, start_date="2026-09-01", end_date="2026-09-30",
        query=_reader(anchor, stored_through="2026-08-31"))
    assert receipt["status"] == "unverified_anchor_not_in_capture" and receipt["stored_through"] == "2026-08-31"
    assert statements == []


def test_oversized_single_stock_rebase_is_reported_and_left_to_the_operator_tool(monkeypatch, tmp_path):
    """If even the first single stock exceeds ADJUSTED_REBASE_MAX_STATEMENTS, stay unverified_rebase_too_large."""
    tool = _load_tool_module()
    _sealed_vintage(tool, tmp_path, monkeypatch)
    monkeypatch.setattr(tool, "ADJUSTED_REBASE_MAX_STATEMENTS", 3)
    anchor = [{"stock_id": "2357", "date": "2026-09-24", "adj_close": 1.0}]
    receipt, statements = tool.plan_adjusted_rebase_repair(
        {"artifact_root": str(tmp_path), "run_id": "r"}, start_date="2026-09-29", end_date="2026-09-30",
        query=_reader(anchor, ids={"2357": 77}))
    assert receipt["status"] == "unverified_rebase_too_large" and statements == []


def test_partial_batching_pinned_anchors_and_event_close_across_days(monkeypatch, tmp_path):
    """Card #672: cap=3 with two 2-statement stocks repairs 1 stock/day (mirror before canonical),
    resumes via pinned anchors even past the 20-day anchor window, and closes the event on day 3 (0 rebased)."""
    import sqlite3

    tool = _load_tool_module()
    monkeypatch.setattr(tool, "ADJUSTED_REBASE_MAX_STATEMENTS", 3)
    monkeypatch.setattr(tool, "start_date_for_years", lambda _years: "2026-09-01")

    # Day 1 vintage has 1 date before window (cost per stock = 1 mirror + 1 canonical = 2 <= 3; 2 stocks = 4 > 3).
    d1_dates = pd.to_datetime(["2026-09-24"])
    raw1 = {"close": [100.0], "open": [99.0], "high": [101.0], "low": [98.0]}
    frames1 = {f: pd.DataFrame({"2330": v, "2357": v}, index=d1_dates) for f, v in raw1.items()}
    frames1["adj_close"] = frames1["close"] * 2.0
    frames1["adj_open"] = frames1["open"] * 2.0
    frames1 = {f: tool.normalize_wide_index(df) for f, df in frames1.items()}
    tool.write_adjusted_price_vintage(frames1, run_dir=tmp_path, years=3, end_date="2026-09-30")

    db = sqlite3.connect(":memory:")
    db.row_factory = sqlite3.Row
    db.execute(
        "CREATE TABLE canonical_market_daily (stock_id TEXT, date TEXT, source TEXT, "
        "adj_open REAL, adj_high REAL, adj_low REAL, adj_close REAL, lineage_json TEXT)"
    )
    db.execute("CREATE TABLE stock_prices (stock_id INTEGER, date TEXT, adj_close REAL)")
    db.execute("CREATE TABLE stocks (id INTEGER, symbol TEXT)")
    db.execute("INSERT INTO stocks VALUES (8, '2330'), (77, '2357')")
    db.execute(
        "CREATE TABLE canonical_adjusted_rebase_repairs_v1 ("
        "run_id TEXT PRIMARY KEY, event_id TEXT NOT NULL, business_date TEXT NOT NULL, window_start TEXT NOT NULL, "
        "status TEXT NOT NULL, rebased_total INTEGER NOT NULL, repaired_count INTEGER NOT NULL, "
        "remaining_count INTEGER NOT NULL, repair_statements INTEGER NOT NULL, "
        "remaining_statements_estimate INTEGER NOT NULL, anchor_dates_json TEXT NOT NULL, "
        "kbreak_dates_json TEXT NOT NULL, repaired_symbols_json TEXT NOT NULL, "
        "created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP, applied_at TEXT, event_closed_at TEXT, labels_done_at TEXT)"
    )
    db.execute("CREATE TABLE system_logs (level TEXT, cron_name TEXT, message TEXT, meta TEXT, created_at TEXT)")
    for sym, sid in (("2330", 8), ("2357", 77)):
        db.execute("INSERT INTO canonical_market_daily VALUES (?, '2026-09-24', 'finlab.price', 0, 0, 0, 100.0, '{}')", [sym])
        db.execute("INSERT INTO stock_prices VALUES (?, '2026-09-24', 100.0)", [sid])

    def db_query(sql, params=None, *, domain=None):
        return [dict(r) for r in db.execute(sql, list(params or [])).fetchall()]

    def db_batch(statements, *args, **kwargs):
        for sql, params in statements:
            db.execute(sql, list(params))
        n = len(statements)
        return {"total": n, "success_count": n, "error_count": 0, "changes_total": n}

    # Day 1: plan & check exact partial receipt + statement order (mirror first, canonical second, single stock 2330).
    r1, stmts1 = tool.plan_adjusted_rebase_repair(
        {"artifact_root": str(tmp_path), "run_id": "run-day-1"},
        start_date="2026-09-29", end_date="2026-09-30", query=db_query,
    )
    assert r1["status"] == "checked_partial"
    assert r1["rebased_total"] == 2
    assert r1["repaired_symbols"] == ["2330"]
    assert r1["remaining_count"] == 1
    assert r1["remaining_statements_estimate"] == 2
    assert r1["projected_runs"] == 1
    assert len(stmts1) == 2
    assert [sql.split()[1] for sql, _ in stmts1] == ["stock_prices", "canonical_market_daily"]
    assert stmts1[0][1][1] == 8 and stmts1[1][1][5] == "2330"

    # Execute Day 1 through materialize_canonical_to_d1 so ops ledger & partial alert are exercised end-to-end.
    monkeypatch.setattr(tool, "d1_query", db_query)
    monkeypatch.setattr(tool, "market_domain_active", lambda: True)
    monkeypatch.setattr(tool, "ops_d1_batch_execute", db_batch)
    monkeypatch.setattr(tool, "d1_batch_execute", db_batch)
    monkeypatch.setattr(tool, "controller_d1_batch_execute", db_batch)
    monkeypatch.setattr(tool, "partition_finlab_canonical_statements", lambda _all: ([], [], []))
    res1 = tool.materialize_canonical_to_d1(
        {"run_id": "run-day-1", "artifact_root": str(tmp_path), "generated_at": "2026-09-30T13:00:00Z"},
        start_date="2026-09-29", end_date="2026-09-30", datasets=["canonical_market_daily"],
    )
    assert res1["adjusted_rebase"]["status"] == "checked_partial"
    assert res1["adjusted_rebase"]["alert"] == "system_logs"
    ledger1 = db_query("SELECT * FROM canonical_adjusted_rebase_repairs_v1 WHERE run_id='run-day-1'")
    assert len(ledger1) == 1 and ledger1[0]["status"] == "applied" and ledger1[0]["event_closed_at"] is None
    assert ledger1[0]["remaining_count"] == 1 and json.loads(ledger1[0]["anchor_dates_json"]) == ["2026-09-24"]
    logs = db_query("SELECT level, message FROM system_logs")
    assert logs[0]["level"] == "warn" and "1/2" in logs[0]["message"] and "1 remaining" in logs[0]["message"]

    # Day 2: advance beyond 20 trading days (all newer dates on new basis); only pinned anchor 2026-09-24 detects 2357!
    later_days = ["2026-09-24"] + [d.strftime("%Y-%m-%d") for d in pd.bdate_range("2026-10-01", "2026-11-05")]
    # Allow 1 stock (27 dates -> 54 statements) in Day 2 cap so 2357 completes in Day 2.
    monkeypatch.setattr(tool, "ADJUSTED_REBASE_MAX_STATEMENTS", 100)
    idx2 = pd.to_datetime(later_days)
    raw2 = {"close": [100.0] * len(later_days), "open": [99.0] * len(later_days),
            "high": [101.0] * len(later_days), "low": [98.0] * len(later_days)}
    frames2 = {f: pd.DataFrame({"2330": v, "2357": v}, index=idx2) for f, v in raw2.items()}
    frames2["adj_close"] = frames2["close"] * 2.0
    frames2["adj_open"] = frames2["open"] * 2.0
    frames2 = {f: tool.normalize_wide_index(df) for f, df in frames2.items()}
    tool.write_adjusted_price_vintage(frames2, run_dir=tmp_path, years=3, end_date=later_days[-1])
    for dt in later_days[1:]:
        for sym, sid in (("2330", 8), ("2357", 77)):
            db.execute("INSERT INTO canonical_market_daily VALUES (?, ?, 'finlab.price', 198.0, 202.0, 196.0, 200.0, '{}')", [sym, dt])
            db.execute("INSERT INTO stock_prices VALUES (?, ?, 200.0)", [sid, dt])

    res2 = tool.materialize_canonical_to_d1(
        {"run_id": "run-day-2", "artifact_root": str(tmp_path), "generated_at": "2026-11-05T13:00:00Z"},
        start_date="2026-11-02", end_date="2026-11-05", datasets=["canonical_market_daily"],
    )
    reb2 = res2["adjusted_rebase"]
    assert reb2["status"] == "checked"
    assert reb2["event_id"] == "run-day-1"
    assert reb2["repaired_symbols"] == ["2357"]
    assert reb2["remaining_count"] == 0
    assert "2026-09-24" in reb2["anchor_dates"]
    # Event stays open until Day 3 verifies 0 remaining stocks against pinned anchors.
    assert db_query("SELECT event_closed_at FROM canonical_adjusted_rebase_repairs_v1 WHERE run_id='run-day-1'")[0]["event_closed_at"] is None

    # Day 3: pinned anchors find 0 rebased stocks -> event marked closed.
    res3 = tool.materialize_canonical_to_d1(
        {"run_id": "run-day-3", "artifact_root": str(tmp_path), "generated_at": "2026-11-05T14:00:00Z"},
        start_date="2026-11-02", end_date="2026-11-05", datasets=["canonical_market_daily"],
    )
    assert res3["adjusted_rebase"]["status"] == "checked"
    assert res3["adjusted_rebase"]["rebased"] == []
    assert res3["adjusted_rebase"]["events_closed"] == ["run-day-1"]
    closed_rows = db_query("SELECT run_id, event_closed_at FROM canonical_adjusted_rebase_repairs_v1 ORDER BY run_id")
    assert all(row["event_closed_at"] is not None for row in closed_rows)


def test_ledger_write_failure_blocks_market_repair_and_dry_run_skips_ledger(monkeypatch, tmp_path):
    """Card #672 fail-safe: if ops ledger status='planned' write fails, zero market repair statements run;
    and dry_run with injected rebase_query never writes ledger rows."""
    tool = _load_tool_module()
    _sealed_vintage(tool, tmp_path, monkeypatch)
    reader = _reader([{"stock_id": "2357", "date": "2026-09-24", "adj_close": 1.0}], ids={"2357": 77})
    logs, market_batches, ops_calls = [], [], []

    def ops_fail_ledger(statements, *args, **kwargs):
        ops_calls.append(statements)
        if any("INTO canonical_adjusted_rebase_repairs_v1" in sql for sql, _ in statements):
            raise RuntimeError("ops ledger unavailable")
        if any("INTO system_logs" in sql for sql, _ in statements):
            logs.extend(statements)
        n = len(statements)
        return {"total": n, "success_count": n, "error_count": 0, "changes_total": n}

    def market_ack(statements, *args, **kwargs):
        if kwargs.get("domain") == "market":
            market_batches.append(statements)
        n = len(statements)
        return {"total": n, "success_count": n, "error_count": 0, "changes_total": n}

    today = ("INSERT INTO canonical_market_daily (stock_id, date) VALUES (?, ?)", ["2330", "2026-09-30"])
    monkeypatch.setattr(tool, "d1_query", lambda sql, params=None, *, domain=None: reader(sql, params or [], domain))
    monkeypatch.setattr(tool, "market_domain_active", lambda: True)
    monkeypatch.setattr(tool, "ops_d1_batch_execute", ops_fail_ledger)
    monkeypatch.setattr(tool, "d1_batch_execute", market_ack)
    monkeypatch.setattr(tool, "controller_d1_batch_execute", market_ack)
    monkeypatch.setattr(tool, "partition_finlab_canonical_statements", lambda _all: ([], [], [today]))

    result = tool.materialize_canonical_to_d1(
        {"run_id": "finlab-v4-daily-20260930-1", "artifact_root": str(tmp_path), "generated_at": "2026-09-30T13:00:00Z"},
        start_date="2026-09-29", end_date="2026-09-30", datasets=["canonical_market_daily"],
    )
    assert result["adjusted_rebase"]["status"] == "ledger_write_failed"
    assert result["adjusted_rebase"]["alert"] == "system_logs"
    assert len(market_batches) == 1 and market_batches[0] == [today]
    assert not any(sql.startswith("UPDATE") for batch in market_batches for sql, _ in batch)
    assert len(logs) == 1 and logs[0][1][0] == "warn"

    # Dry-run with injected rebase_query must NOT call ops_d1_batch_execute at all.
    ops_calls.clear()
    dry_res = tool.materialize_canonical_to_d1(
        {"run_id": "finlab-v4-dry-20260930", "artifact_root": str(tmp_path), "generated_at": "2026-09-30T13:00:00Z"},
        start_date="2026-09-29", end_date="2026-09-30", datasets=["canonical_market_daily"],
        dry_run=True, rebase_query=reader,
    )
    assert dry_res["adjusted_rebase"]["status"] == "checked"
    assert dry_res["adjusted_rebase"]["repaired_symbols"] == ["2357"]
    assert ops_calls == []


def test_partial_rebase_alert_escalates_to_error_above_20_runs(monkeypatch):
    tool = _load_tool_module()
    logged = []

    def ops(statements, *args, **kwargs):
        logged.extend(statements)
        return {"total": len(statements), "success_count": len(statements), "error_count": 0, "changes_total": 1}

    monkeypatch.setattr(tool, "ops_d1_batch_execute", ops)
    base = {
        "status": "checked_partial",
        "event_id": "evt-1",
        "rebased_total": 331,
        "repaired_symbols": ["2330"] * 42,
        "remaining_count": 289,
        "remaining_statements_estimate": 424_667,
        "projected_runs": 9,
        "kbreak_dates": ["2026-12-01"],
    }
    assert tool.report_partial_adjusted_rebase("run-1", "2026-12-07", base) == "system_logs"
    assert logged[-1][1][0] == "warn"
    assert tool.report_partial_adjusted_rebase("run-2", "2026-12-07", {**base, "projected_runs": 21}) == "system_logs"
    assert logged[-1][1][0] == "error"


def test_kbreak_detection_finds_vendor_correction_and_seam_and_matches_ts_lookback():
    """Card #672 SPEC §2.1 #3 & §5: k-break finds {d3, d6} and 150d lookback covers TS DEFAULT_LOOKBACK_DAYS + 14."""
    import re
    import polars as pl
    from services.finlab_canonical_materializer import compute_adjusted_rebase_kbreaks

    tool = _load_tool_module()
    dates = ["2026-11-24", "2026-11-25", "2026-11-26", "2026-11-27", "2026-11-30", "2026-12-01", "2026-12-02"]
    # Vintage adj_close = 200 on every day; stored has k=1.5 on d1..d2, vendor correction k=1.2 on d3..d5, new-basis seam k=1.0 on d6..d7.
    k_by_date = {
        "2026-11-24": 1.5,
        "2026-11-25": 1.5,
        "2026-11-26": 1.2,  # d3: vendor correction
        "2026-11-27": 1.2,
        "2026-11-30": 1.2,
        "2026-12-01": 1.0,  # d6: seam
        "2026-12-02": 1.0,
    }
    vintage = pl.DataFrame({
        "stock_id": ["2357"] * len(dates),
        "date": dates,
        "open": [100.0] * len(dates),
        "high": [101.0] * len(dates),
        "low": [99.0] * len(dates),
        "close": [100.0] * len(dates),
        "adj_open": [200.0] * len(dates),
        "adj_close": [200.0] * len(dates),
    })
    stored = [{"stock_id": "2357", "date": d, "adj_close": 200.0 / k_by_date[d]} for d in dates]
    assert compute_adjusted_rebase_kbreaks(vintage, stored, symbols=["2357"]) == ["2026-11-26", "2026-12-01"]

    ts_path = Path(__file__).resolve().parents[2] / "worker" / "src" / "lib" / "priceHorizonProjection.ts"
    match = re.search(r"export\s+const\s+DEFAULT_LOOKBACK_DAYS\s*=\s*(\d+)", ts_path.read_text(encoding="utf-8"))
    assert match is not None
    ts_lookback = int(match.group(1))
    assert tool.ADJUSTED_REBASE_KBREAK_LOOKBACK_DAYS >= ts_lookback + 14


def test_partial_batching_enforces_strict_ascending_prefix_without_skipping_large_stock(monkeypatch, tmp_path):
    """Card #672 r2 (M2): ascending stock_id prefix stops when the next stock exceeds budget instead of skipping it."""
    tool = _load_tool_module()
    monkeypatch.setattr(tool, "ADJUSTED_REBASE_MAX_STATEMENTS", 4)
    monkeypatch.setattr(tool, "start_date_for_years", lambda _years: "2026-09-01")
    # 1101 has 1 pre-window date (cost 2), 2330 has 2 pre-window dates (cost 4), 2357 has 1 pre-window date (cost 2).
    # With cap=4: 1101 fits (2<=4), 2330 does not (2+4=6>4) -> must stop and NOT skip 2330 to grab 2357.
    dates = pd.to_datetime(["2026-09-23", "2026-09-24"])
    frames = {}
    for field, val in (("close", 100.0), ("open", 99.0), ("high", 101.0), ("low", 98.0)):
        df = pd.DataFrame({
            "1101": [float("nan"), val],
            "2330": [val, val],
            "2357": [float("nan"), val],
        }, index=dates)
        frames[field] = df
    frames["adj_close"] = frames["close"] * 2.0
    frames["adj_open"] = frames["open"] * 2.0
    frames = {f: tool.normalize_wide_index(df) for f, df in frames.items()}
    tool.write_adjusted_price_vintage(frames, run_dir=tmp_path, years=3, end_date="2026-09-30")

    anchor = [
        {"stock_id": "1101", "date": "2026-09-24", "adj_close": 100.0},
        {"stock_id": "2330", "date": "2026-09-24", "adj_close": 100.0},
        {"stock_id": "2357", "date": "2026-09-24", "adj_close": 100.0},
    ]
    receipt, stmts = tool.plan_adjusted_rebase_repair(
        {"artifact_root": str(tmp_path), "run_id": "run-prefix"},
        start_date="2026-09-29", end_date="2026-09-30",
        query=_reader(anchor, ids={"1101": 1, "2330": 8, "2357": 77}),
    )
    assert receipt["status"] == "checked_partial"
    assert receipt["rebased_total"] == 3
    assert receipt["repaired_symbols"] == ["1101"]
    assert receipt["remaining_count"] == 2
    assert len(stmts) == 2


def test_same_run_id_retry_upserts_ledger_after_write_failed(monkeypatch, tmp_path):
    """Card #672 r2 (SA #4): retrying materialize_canonical_to_d1 with the same run_id after write_failed
    updates the ledger row via ON CONFLICT(run_id) DO UPDATE instead of colliding on PK."""
    import sqlite3

    tool = _load_tool_module()
    _sealed_vintage(tool, tmp_path, monkeypatch)
    db = sqlite3.connect(":memory:")
    db.row_factory = sqlite3.Row
    db.execute(
        "CREATE TABLE canonical_market_daily (stock_id TEXT, date TEXT, source TEXT, "
        "adj_open REAL, adj_high REAL, adj_low REAL, adj_close REAL, lineage_json TEXT)"
    )
    db.execute("CREATE TABLE stock_prices (stock_id INTEGER, date TEXT, adj_close REAL)")
    db.execute("CREATE TABLE stocks (id INTEGER, symbol TEXT)")
    db.execute("INSERT INTO stocks VALUES (77, '2357')")
    db.execute("INSERT INTO canonical_market_daily VALUES ('2357', '2026-09-24', 'finlab.price', 0, 0, 0, 100.0, '{}')")
    db.execute("INSERT INTO stock_prices VALUES (77, '2026-09-24', 100.0)")
    db.execute(
        "CREATE TABLE canonical_adjusted_rebase_repairs_v1 ("
        "run_id TEXT PRIMARY KEY, event_id TEXT NOT NULL, business_date TEXT NOT NULL, window_start TEXT NOT NULL, "
        "status TEXT NOT NULL, rebased_total INTEGER NOT NULL, repaired_count INTEGER NOT NULL, "
        "remaining_count INTEGER NOT NULL, repair_statements INTEGER NOT NULL, "
        "remaining_statements_estimate INTEGER NOT NULL, anchor_dates_json TEXT NOT NULL, "
        "kbreak_dates_json TEXT NOT NULL, repaired_symbols_json TEXT NOT NULL, "
        "created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP, applied_at TEXT, event_closed_at TEXT, labels_done_at TEXT)"
    )
    db.execute("CREATE TABLE system_logs (level TEXT, cron_name TEXT, message TEXT, meta TEXT, created_at TEXT)")

    fail_market = {"flag": True}
    mid_repair_rows: list[dict] = []

    def db_query(sql, params=None, *, domain=None):
        return [dict(r) for r in db.execute(sql, list(params or [])).fetchall()]

    def db_batch(statements, *args, **kwargs):
        if kwargs.get("domain") == "market" and any(s.startswith("UPDATE") for s, _ in statements):
            if fail_market["flag"]:
                raise RuntimeError("transient market 503")
            mid_repair_rows.extend(
                db_query(
                    "SELECT status, applied_at, labels_done_at, event_closed_at "
                    "FROM canonical_adjusted_rebase_repairs_v1 WHERE run_id='run-retry-same-id'"
                )
            )
        for sql, params in statements:
            db.execute(sql, list(params))
        n = len(statements)
        return {"total": n, "success_count": n, "error_count": 0, "changes_total": n}

    monkeypatch.setattr(tool, "d1_query", db_query)
    monkeypatch.setattr(tool, "market_domain_active", lambda: True)
    monkeypatch.setattr(tool, "ops_d1_batch_execute", db_batch)
    monkeypatch.setattr(tool, "d1_batch_execute", db_batch)
    monkeypatch.setattr(tool, "controller_d1_batch_execute", db_batch)
    monkeypatch.setattr(tool, "partition_finlab_canonical_statements", lambda _all: ([], [], []))

    manifest = {"run_id": "run-retry-same-id", "artifact_root": str(tmp_path), "generated_at": "2026-09-30T13:00:00Z"}
    first = tool.materialize_canonical_to_d1(
        manifest, start_date="2026-09-29", end_date="2026-09-30", datasets=["canonical_market_daily"]
    )
    assert first["adjusted_rebase"]["status"] == "repair_write_failed"
    row1 = db_query("SELECT status, applied_at FROM canonical_adjusted_rebase_repairs_v1 WHERE run_id='run-retry-same-id'")[0]
    assert row1["status"] == "write_failed" and row1["applied_at"] is None

    # Simulate stale post-verify completion / old payload on the same run_id before retrying (CR r2 S1 / M10 / M11).
    db.execute(
        "UPDATE canonical_adjusted_rebase_repairs_v1 "
        "SET labels_done_at='2026-09-30T14:00:00Z', event_closed_at='2026-09-30T14:05:00Z', "
        "kbreak_dates_json='[\"1999-01-01\"]', repaired_symbols_json='[\"0000\"]' "
        "WHERE run_id='run-retry-same-id'"
    )

    # Retry with the exact same run_id after market recovers -> must reset status/timestamps and overwrite payload.
    fail_market["flag"] = False
    second = tool.materialize_canonical_to_d1(
        manifest, start_date="2026-09-29", end_date="2026-09-30", datasets=["canonical_market_daily"]
    )
    assert second["adjusted_rebase"]["status"] == "checked"
    assert len(mid_repair_rows) == 1
    assert mid_repair_rows[0]["status"] == "planned"
    assert mid_repair_rows[0]["applied_at"] is None
    assert mid_repair_rows[0]["labels_done_at"] is None
    assert mid_repair_rows[0]["event_closed_at"] is None

    row2 = db_query(
        "SELECT status, applied_at, labels_done_at, event_closed_at, kbreak_dates_json, repaired_symbols_json "
        "FROM canonical_adjusted_rebase_repairs_v1 WHERE run_id='run-retry-same-id'"
    )[0]
    assert row2["status"] == "applied" and row2["applied_at"] is not None
    assert row2["labels_done_at"] is None
    assert row2["event_closed_at"] is not None and row2["event_closed_at"] != "2026-09-30T14:05:00Z"
    assert json.loads(row2["kbreak_dates_json"]) == second["adjusted_rebase"]["kbreak_dates"]
    assert json.loads(row2["kbreak_dates_json"]) != ["1999-01-01"]
    assert json.loads(row2["repaired_symbols_json"]) == ["2357"]


def test_identity_lookup_is_chunked_under_the_d1_parameter_limit(monkeypatch, tmp_path):
    tool = _load_tool_module()
    _sealed_vintage(tool, tmp_path, monkeypatch)
    monkeypatch.setattr(tool, "CORE_IDENTITY_CHUNK", 1)
    calls = []
    anchor = [{"stock_id": s, "date": "2026-09-24", "adj_close": 1.0} for s in ("2330", "2357")]
    receipt, statements = tool.plan_adjusted_rebase_repair(
        {"artifact_root": str(tmp_path), "run_id": "r"}, start_date="2026-09-29", end_date="2026-09-30",
        query=_reader(anchor, ids={"2330": 8, "2357": 77}, calls=calls))
    assert [params for domain, params in calls if domain == "core"] == [["2330"], ["2357"]]
    assert receipt["legacy_mirror_rows"] == 6 and receipt["legacy_mirror_unmapped"] == []


def test_capture_missing_ohlc_is_unverified_not_raised(monkeypatch, tmp_path):
    tool = _load_tool_module()
    _sealed_vintage(tool, tmp_path, monkeypatch, fields=("close",))
    anchor = [{"stock_id": "2357", "date": "2026-09-24", "adj_close": 1.0}]
    receipt, statements = tool.plan_adjusted_rebase_repair(
        {"artifact_root": str(tmp_path), "run_id": "r"}, start_date="2026-09-29", end_date="2026-09-30",
        query=_reader(anchor))
    assert receipt["status"] == "unverified_plan_failed" and receipt["stage"] in {"vintage_load", "plan"}
    assert statements == []


def _ack_recorder(logs, market_batches, *, fail_repair=False):
    def ack(statements, *args, **kwargs):
        if any("INTO system_logs" in sql for sql, _ in statements):
            logs.extend(statements)
        elif kwargs.get("domain") == "market":
            if fail_repair and any(sql.startswith("UPDATE") for sql, _ in statements):
                raise RuntimeError("proxy 503")
            market_batches.append(statements)
        n = len(statements)
        return {"total": n, "success_count": n, "error_count": 0, "changes_total": n}
    return ack


@pytest.mark.parametrize("alert_fails", [False, True])
def test_missing_capture_continues_and_warns_in_system_logs(monkeypatch, tmp_path, alert_fails):
    tool = _load_tool_module()
    logs = []

    def ack(statements, *args, **kwargs):
        if any("INTO system_logs" in sql for sql, _ in statements):
            logs.extend(statements)
            if alert_fails:
                raise RuntimeError("ops down")
        n = len(statements)
        return {"total": n, "success_count": n, "error_count": 0, "changes_total": n}

    monkeypatch.setattr(tool, "market_domain_active", lambda: True)
    monkeypatch.setattr(tool, "ops_d1_batch_execute", ack)
    monkeypatch.setattr(tool, "d1_batch_execute", ack)
    monkeypatch.setattr(tool, "controller_d1_batch_execute", ack)
    result = tool.materialize_canonical_to_d1(
        {"run_id": "finlab-v4-daily-20260930-1", "artifact_root": str(tmp_path), "generated_at": "2026-09-30T13:00:00Z"},
        start_date="2026-09-30", end_date="2026-09-30", datasets=["canonical_market_daily"])
    assert result["adjusted_rebase"] == {"status": "unverified_no_full_vintage",
                                         "alert": "failed" if alert_fails else "system_logs"}
    assert len(logs) == 1
    sql, params = logs[0]
    assert params[:2] == ["warn", "finlab-adjusted-rebase"] and "2026-09-30" in params[2]
    assert json.loads(params[3])["blocking"] is False


def test_diff_recounts_stockvision_after_apply_and_marks_unmapped_lanes_unobserved(monkeypatch):
    """11/27 run: diff counted D1 before its own canonical apply (every row read as missing) and
    trading_restrictions / fundamental_factor_diversity, with no StockVision counterpart, counted as 0."""
    tool = _load_tool_module()
    calls: list[tuple[str, list]] = []
    monkeypatch.setattr(tool, "d1_exec", lambda sql, params=None, **_k: calls.append((sql, list(params or []))) or {"success": True})

    def unread(*_a, **_k):
        raise RuntimeError("proxy 503")

    monkeypatch.setattr(tool, "market_d1_query", unread)
    monkeypatch.setattr(tool, "d1_unavailable", lambda _step: False)
    assert tool.d1_counts("2026-11-27") == {}  # unread counts are absent, never 0
    assert tool.stockvision_count_for_lane({}, "daily_price") is None
    assert tool.stockvision_count_for_lane({"canonical_market_daily": 2416}, "daily_price") == 2416
    assert tool.stockvision_count_for_lane({"canonical_broker_flow_daily": 2394, "canonical_broker_rank_daily": 13595},
                                           "broker_flow_diversity") == 2394
    assert tool.stockvision_count_for_lane({"canonical_chip_daily": 1}, "trading_restrictions") is None

    def before_apply(lane, finlab_rows):
        return {"dataset_lane": lane, "generated_at": "2026-11-27T22:55:08+00:00",
                "summary": tool.aggregate_diff_summary(finlab_rows, 0, [])}

    manifest = {
        "run_id": "finlab-diff-after-apply", "generated_at": "2026-11-27T22:55:08+00:00", "source_end_date": "2026-11-27",
        "lookback_years": 5, "checksum": "c", "mode": "m", "artifact_root": "gs://b/r",
        "summary": {"dataset_count": 3, "finlab_rows": 101414, "gap_fill_rows": 3, "value_conflicts": 0, "missing_in_stockvision": 101414},
        "diff_reports": [before_apply("broker_flow_diversity", 2394), before_apply("trading_restrictions", 99020),
                         before_apply("daily_price", 2804)],
    }
    after = {"canonical_broker_flow_daily": 2394, "canonical_broker_rank_daily": 13595, "canonical_market_daily": 2416}
    monkeypatch.setattr(tool, "d1_counts", lambda start, keys=None: after if start == "2026-11-27" else pytest.fail(start))
    tool.refresh_stockvision_diff_counts(manifest, start="2026-11-27")

    by_lane = {diff["dataset_lane"]: diff["summary"] for diff in manifest["diff_reports"]}
    assert by_lane["broker_flow_diversity"]["missing_in_stockvision"] == 0
    assert by_lane["trading_restrictions"]["stockvision_observed"] is False
    assert by_lane["trading_restrictions"]["missing_in_stockvision"] is None
    assert by_lane["daily_price"]["missing_in_stockvision"] == 388
    assert manifest["summary"]["missing_in_stockvision"] == 388 and manifest["summary"]["gap_fill_rows"] == 1

    tool.insert_d1_summary(manifest)
    diff_rows = {params[1]: params for sql, params in calls if "INSERT INTO source_diff_report" in sql}
    assert diff_rows["trading_restrictions"][4:10] == [99020, 0, 0, 0, 0, 0]
    assert json.loads(diff_rows["trading_restrictions"][11])["summary"]["stockvision_observed"] is False
    gap_lanes = [params[1] for sql, params in calls if "INSERT INTO gap_fill_candidates" in sql]
    assert gap_lanes == ["daily_price"]


@pytest.mark.parametrize("failing_domain", ["market", "core"])
def test_anchor_read_failure_skips_the_repair_without_raising(monkeypatch, tmp_path, failing_domain):
    tool = _load_tool_module()
    _sealed_vintage(tool, tmp_path, monkeypatch)
    healthy = _reader([{"stock_id": "2357", "date": "2026-09-24", "adj_close": 1.0}], ids={"2357": 77})

    def query(sql, params, domain):
        if domain == failing_domain:
            raise RuntimeError("controller_d1_query:market HTTP 503 after retries")
        return healthy(sql, params, domain)

    receipt, statements = tool.plan_adjusted_rebase_repair(
        {"artifact_root": str(tmp_path), "run_id": "r"}, start_date="2026-09-29", end_date="2026-09-30", query=query)
    assert statements == []
    assert receipt == {"status": "unverified_anchor_read_failed",
                       "stage": "market_anchor" if failing_domain == "market" else "core_identity",
                       "error": "RuntimeError: controller_d1_query:market HTTP 503 after retries"}


def _materialize_with(tool, tmp_path, monkeypatch, *, reader, fail_repair=False):
    logs, market_batches, ops_batches = [], [], []
    ack = _ack_recorder(logs, market_batches, fail_repair=fail_repair)

    def ops(statements, *args, **kwargs):
        if not any("INTO system_logs" in sql for sql, _ in statements):
            ops_batches.append(statements)
        return ack(statements, *args, **kwargs)

    today = ("INSERT INTO canonical_market_daily (stock_id, date) VALUES (?, ?)", ["2330", "2026-09-30"])
    receipt = ("INSERT INTO finlab_receipt (run_id) VALUES (?)", ["finlab-v4-daily-20260930-1"])
    monkeypatch.setattr(tool, "d1_query", reader)
    monkeypatch.setattr(tool, "market_domain_active", lambda: True)
    monkeypatch.setattr(tool, "ops_d1_batch_execute", ops)
    monkeypatch.setattr(tool, "d1_batch_execute", ack)
    monkeypatch.setattr(tool, "controller_d1_batch_execute", ack)
    monkeypatch.setattr(tool, "partition_finlab_canonical_statements", lambda _all: ([], [receipt], [today]))
    result = tool.materialize_canonical_to_d1(
        {"run_id": "finlab-v4-daily-20260930-1", "artifact_root": str(tmp_path), "generated_at": "2026-09-30T13:00:00Z"},
        start_date="2026-09-29", end_date="2026-09-30", datasets=["canonical_market_daily"])
    assert any(today in batch for batch in market_batches)  # the day's prices land
    assert any(receipt in batch for batch in ops_batches)  # and so do its receipts
    return result, logs, market_batches


def test_anchor_read_failure_still_writes_prices_and_warns(monkeypatch, tmp_path):
    tool = _load_tool_module()
    _sealed_vintage(tool, tmp_path, monkeypatch)

    def unreadable(sql, params=None, *, domain=None):
        raise RuntimeError("proxy 503")

    result, logs, _ = _materialize_with(tool, tmp_path, monkeypatch, reader=unreadable)
    assert result["adjusted_rebase"]["status"] == "unverified_anchor_read_failed"
    assert result["adjusted_rebase"]["alert"] == "system_logs"
    assert len(logs) == 1
    params = logs[0][1]
    assert params[:2] == ["warn", "finlab-adjusted-rebase"] and "could not read the stored anchor" in params[2]
    meta = json.loads(params[3])
    assert meta["blocking"] is False and meta["stage"] == "market_anchor" and meta["status"] == "unverified_anchor_read_failed"


@pytest.mark.parametrize("fail_repair", [False, True])
def test_repair_rides_its_own_batch_after_the_prices(monkeypatch, tmp_path, fail_repair):
    tool = _load_tool_module()
    _sealed_vintage(tool, tmp_path, monkeypatch)
    reader = _reader([{"stock_id": "2357", "date": "2026-09-24", "adj_close": 1.0}], ids={"2357": 77})

    def d1_query(sql, params=None, *, domain=None):
        return reader(sql, params or [], domain)

    result, logs, market_batches = _materialize_with(tool, tmp_path, monkeypatch, reader=d1_query, fail_repair=fail_repair)
    rebase = result["adjusted_rebase"]
    assert result["writes_by_domain"]["market_rebase_repair"] == 4
    if fail_repair:
        assert rebase["status"] == "repair_write_failed" and rebase["checked_status"] == "checked"
        assert rebase["alert"] == "system_logs" and "could not write the repair" in logs[0][1][2]
        meta = json.loads(logs[0][1][3])
        assert meta["rebased_count"] == 1 and meta["anchor_first"] == meta["anchor_last"] == "2026-09-24"
        assert "fewer than 20 sealed runs in a row" in logs[0][1][2]
    else:
        assert rebase["status"] == "checked" and rebase["apply_result"]["success_count"] == 4 and logs == []
        assert [sql.split()[1] for sql, _ in market_batches[-1]] == ["stock_prices"] * 3 + ["canonical_market_daily"]
