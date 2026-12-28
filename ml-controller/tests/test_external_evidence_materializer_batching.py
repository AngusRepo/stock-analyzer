from __future__ import annotations

import importlib
import importlib.util
import sqlite3
import urllib.error
from pathlib import Path
from typing import Any


ROOT = Path(__file__).resolve().parents[2]
MATERIALIZER = ROOT / "tools" / "materialize_external_evidence_once.py"


def load_materializer(monkeypatch):
    monkeypatch.setenv("CF_ACCOUNT_ID", "test-account")
    monkeypatch.setenv("CF_D1_DB_ID", "test-db")
    monkeypatch.setenv("CF_API_TOKEN", "test-token")
    spec = importlib.util.spec_from_file_location("external_evidence_materializer_batch_test", MATERIALIZER)
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_materializer_batches_d1_writes_under_parameter_limit(monkeypatch) -> None:
    module = load_materializer(monkeypatch)
    calls: list[tuple[str, list[Any]]] = []

    def capture(sql: str, params: list[Any] | None = None, **_kwargs: Any) -> list[dict[str, Any]]:
        calls.append((sql, params or []))
        return []

    monkeypatch.setattr(module, "d1", capture)
    module.reset_d1_stats()

    feature_rows = [
        {
            "date": "2026-08-08",
            "symbol": f"{1000 + index}",
            "concept": "theme",
            "score": 1,
            "evidence_count": 1,
            "source_breakdown_json": "{}",
            "top_titles": "[]",
            "generated_at": "2026-08-08T00:00:00Z",
        }
        for index in range(25)
    ]
    module.upsert_features(feature_rows)
    assert len(calls) == 3
    assert [len(params) for _, params in calls] == [88, 88, 24]
    assert all(len(params) <= module.D1_MAX_BOUND_PARAMS for _, params in calls)
    assert module.D1_STATS["rows_submitted"] == 25

    calls.clear()
    module.reset_d1_stats()
    external_rows = [
        {
            "source_id": "official_rss",
            "source_kind": "official",
            "title": f"event-{index}",
            "published_at": "2026-08-08",
            "source_url": f"https://example.test/{index}",
        }
        for index in range(13)
    ]
    external_rows.append(dict(external_rows[0]))
    module.upsert_external(external_rows)
    assert len(calls) == 3
    assert [len(params) for _, params in calls] == [90, 90, 15]
    assert all("WITH incoming" in sql for sql, _ in calls)
    assert module.D1_STATS["rows_submitted"] == 13


def test_d1_retries_transient_transport_failure(monkeypatch) -> None:
    import httpx
    from services import d1_client

    module = load_materializer(monkeypatch)
    attempts = 0

    class Response:
        status_code = 200
        text = '{"success":true,"result":[{"success":true,"results":[{"ok":1}]}]}'
        content = b'{"success":true,"result":[{"success":true,"results":[{"ok":1}]}]}'
        headers: dict[str, str] = {}

        def json(self):
            return {"success": True, "result": [{"success": True, "results": [{"ok": 1}]}]}

    def fake_post(*_args, **_kwargs):
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            raise httpx.ConnectError("temporary")
        return Response()

    monkeypatch.setattr(d1_client, "CF_ACCOUNT_ID", "test-account")
    monkeypatch.setattr(d1_client, "CF_D1_DB_ID", "test-db")
    monkeypatch.setattr(d1_client, "CF_API_TOKEN", "test-token")
    monkeypatch.setattr(d1_client, "pooled_http_client", lambda *_a, **_kw: None)
    monkeypatch.setattr(d1_client, "_sleep_before_retry", lambda _attempt: None)
    monkeypatch.setattr(httpx, "post", fake_post)
    module.reset_d1_stats()

    assert module.d1("SELECT 1") == [{"ok": 1}]
    assert module.D1_STATS["logical_queries"] == 1
    assert attempts == 2


def test_source_quality_freshness_is_relative_to_as_of_date(monkeypatch) -> None:
    module = load_materializer(monkeypatch)
    params_seen: list[list[Any]] = []

    def capture(_sql: str, params: list[Any] | None = None, **_kwargs: Any) -> list[dict[str, Any]]:
        params_seen.append(params or [])
        return []

    monkeypatch.setattr(module, "d1", capture)
    module.AS_OF_DATE = "2026-08-08"

    module.upsert_quality("official_rss", "official", 1, "2026-08-04", 0.9)
    module.upsert_quality("official_rss", "official", 1, "2026-08-03", 0.9)

    assert params_seen[0][3] == "present"
    assert params_seen[1][3] == "stale"


def _receipt_database() -> sqlite3.Connection:
    conn = sqlite3.connect(":memory:")
    conn.execute("CREATE TABLE theme_signals (date TEXT NOT NULL, concept TEXT, source TEXT, score REAL, generated_at TEXT)")
    conn.execute("CREATE INDEX idx_theme_signals_date_score ON theme_signals(date DESC, score DESC)")
    conn.execute("CREATE TABLE stock_theme_features (date TEXT NOT NULL, symbol TEXT, concept TEXT, score REAL, generated_at TEXT)")
    conn.execute("CREATE INDEX idx_stock_theme_features_date_score ON stock_theme_features(date DESC, score DESC)")
    conn.execute("CREATE TABLE source_quality_metrics (source TEXT, dataset TEXT, as_of_date TEXT)")
    conn.execute("CREATE INDEX idx_source_quality_metrics_source ON source_quality_metrics(source, dataset, as_of_date DESC)")
    return conn


def test_materialization_receipt_counts_this_run_by_date_index(monkeypatch) -> None:
    module = load_materializer(monkeypatch)
    conn = _receipt_database()
    run, other = "2026-08-08T01:02:03.123456+00:00", "2026-08-07T01:02:03.123456+00:00"
    theme_dates = ["2026-08-01", "2026-08-08", ""]
    for n, day in enumerate(["2026-08-01", "2026-08-08", "2026-08-08", "", "2026-08-08"]):
        conn.execute("INSERT INTO theme_signals VALUES (?, ?, 's', ?, ?)", (day, f"c{n}", n, run))
    for n in range(4):
        conn.execute("INSERT INTO theme_signals VALUES ('2026-08-08', ?, 's', 1, ?)", (f"old{n}", other))
    for n in range(7):
        conn.execute("INSERT INTO stock_theme_features VALUES ('2026-08-08', ?, 'c', 1, ?)", (f"{1000 + n}", run))
        conn.execute("INSERT INTO stock_theme_features VALUES ('2026-08-07', ?, 'c', 1, ?)", (f"{1000 + n}", other))
    for source in ("official_rss", "company_ir_rss", "gdelt_events"):
        conn.execute("INSERT INTO source_quality_metrics VALUES (?, 'd', '2026-08-08')", (source,))
    calls: list[tuple[str, list[Any]]] = []

    def query(sql: str, params: list[Any] | None = None, **_kwargs: Any) -> list[dict[str, Any]]:
        calls.append((sql, list(params or [])))
        cur = conn.execute(sql, params or [])
        return [dict(zip([c[0] for c in cur.description], row)) for row in cur.fetchall()]

    monkeypatch.setattr(module, "d1", query)
    module.TARGET_DATE = module.AS_OF_DATE = "2026-08-08"
    module.GENERATED_AT = run
    old_theme = conn.execute("SELECT COUNT(*) FROM theme_signals WHERE generated_at=?", (run,)).fetchone()[0]
    old_features = conn.execute("SELECT COUNT(*) FROM stock_theme_features WHERE generated_at=?", (run,)).fetchone()[0]

    receipt = module.build_materialization_receipt(5, 7, theme_dates=theme_dates, feature_dates=["2026-08-08"])

    assert (receipt["actual_theme_rows"], receipt["actual_feature_rows"]) == (old_theme, old_features) == (5, 7)
    assert receipt["status"] == "ready" and receipt["source_quality_rows"] == 3
    for sql, params in calls:
        plan = " ".join(row[3] for row in conn.execute("EXPLAIN QUERY PLAN " + sql, params))
        assert "SCAN" not in plan, (sql, plan)

    module.D1_MAX_BOUND_PARAMS = 3
    calls.clear()
    assert module.count_generated_rows("theme_signals", theme_dates) == 5
    assert [len(params) for _, params in calls] == [3, 2]
    assert module.count_generated_rows("theme_signals", []) == 0


def _make_gkg_zip(rows: list[list[str]]) -> bytes:
    import io
    import zipfile

    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        content = "\n".join("\t".join(cols) for cols in rows) + "\n"
        zf.writestr("20261209054500.gkg.csv", content.encode("utf-8"))
    return buf.getvalue()


def _gkg_row(
    *,
    record_id: str,
    ts: str,
    domain: str,
    url: str,
    title: str,
    themes: str,
    locations: str,
    orgs: str = "",
    tone: str = "-1.5,2.0,3.5,5.5,10.0,0.0,300",
) -> list[str]:
    cols = [""] * 27
    cols[0] = record_id
    cols[1] = ts
    cols[3] = domain
    cols[4] = url
    cols[7] = themes
    cols[8] = themes
    cols[9] = locations
    cols[10] = locations
    cols[13] = orgs
    cols[14] = orgs
    cols[15] = tone
    cols[26] = f"<PAGE_TITLE>{title}</PAGE_TITLE>"
    return cols


def test_gdelt_raw_gkg_filters_dedupes_caps_and_skips_single_file_failure(tmp_path) -> None:
    from services.external_evidence_runtime import (
        fetch_gdelt_raw_gkg_events,
        gdelt_gkg_window_timestamps,
    )

    timestamps_96 = gdelt_gkg_window_timestamps("2026-12-09", max_files=200)
    assert len(timestamps_96) == 96
    assert timestamps_96[0] == "20261208060000"
    assert timestamps_96[-1] == "20261209054500"

    slice_ok_1 = _make_gkg_zip([
        _gkg_row(
            record_id="r1",
            ts="20261209050000",
            domain="reuters.com",
            url="https://www.reuters.com/tech/tsmc-ai-chip-demand-2026/",
            title="TSMC sees strong AI chip demand &#x2014; Taiwan foundry outlook rises",
            themes="ECON_STOCKMARKET,10",
            locations="1#Taiwan#TW#TW#23.5#121.0#TW",
            orgs="tsmc,10",
            tone="2.4,4.0,1.6,5.6,10.0,0.0,400",
        ),
        # Duplicate URL should be dropped
        _gkg_row(
            record_id="r1-dup",
            ts="20261209050000",
            domain="reuters.com",
            url="https://www.reuters.com/tech/tsmc-ai-chip-demand-2026/#frag",
            title="TSMC sees strong AI chip demand &#x2014; Taiwan foundry outlook rises",
            themes="ECON_STOCKMARKET,10",
            locations="1#Taiwan#TW#TW#23.5#121.0#TW",
            orgs="tsmc,10",
        ),
        # Syndicated duplicate title on different URL should be dropped
        _gkg_row(
            record_id="r1-synd",
            ts="20261209050000",
            domain="syndicate.example",
            url="https://syndicate.example/reprint/tsmc-ai-chip",
            title="TSMC sees strong AI chip demand — Taiwan foundry outlook rises",
            themes="ECON_STOCKMARKET,10",
            locations="1#Taiwan#TW#TW#23.5#121.0#TW",
        ),
        # Irrelevant non-market lifestyle article in Taiwan must be filtered out
        _gkg_row(
            record_id="r-irrel",
            ts="20261209050000",
            domain="travel.example",
            url="https://travel.example/taipei-food-festival",
            title="Taipei street food night market festival attracts weekend visitors",
            themes="TOURISM,10",
            locations="1#Taiwan#TW#TW#23.5#121.0#TW",
        ),
    ])
    slice_ok_2 = _make_gkg_zip([
        _gkg_row(
            record_id="r2",
            ts="20261209051500",
            domain="bloomberg.com",
            url="https://www.bloomberg.com/news/fed-rate-cut-usd-yields",
            title="Federal Reserve signals cautious path on interest rate cuts as US dollar firms",
            themes="ECON_CENTRALBANK,10;ECON_INTEREST_RATE,20;ECON_CURRENCY_EXCHANGE_RATE,30",
            locations="1#United States#US#US#38#-97#US",
            tone="-1.2,1.0,2.2,3.2,8.0,0.0,500",
        ),
        _gkg_row(
            record_id="r3",
            ts="20261209051500",
            domain="nikkei.com",
            url="https://asia.nikkei.com/politics/us-china-sanctions-taiwan-strait",
            title="US and China clash over export controls and sanctions near Taiwan Strait",
            themes="SANCTIONS,10;MILITARY,20",
            locations="1#China#CH#CH#35#105#CH;1#United States#US#US#38#-97#US;1#Taiwan#TW#TW#23.5#121.0#TW",
            tone="-4.1,0.5,4.6,5.1,12.0,0.0,450",
        ),
        _gkg_row(
            record_id="r4",
            ts="20261209051500",
            domain="cna.com.tw",
            url="https://www.cna.com.tw/news/afe/202612090001.aspx",
            title="聯發科發表新一代旗艦晶片 法人看好營收動能",
            themes="ECON_STOCKMARKET,10",
            locations="1#Taiwan#TW#TW#23.5#121.0#TW",
            tone="3.1,4.0,0.9,4.9,9.0,0.0,320",
        ),
    ])

    calls: list[str] = []

    def fake_bytes_fetcher(url: str, _headers: dict[str, str] | None) -> bytes:
        calls.append(url)
        if url.endswith("050000.gkg.csv.zip"):
            return slice_ok_1
        if url.endswith("051500.gkg.csv.zip"):
            return slice_ok_2
        if url.endswith("053000.gkg.csv.zip"):
            raise urllib.error.HTTPError(url, 404, "Not Found", {}, None)
        return _make_gkg_zip([])

    items, status, diag = fetch_gdelt_raw_gkg_events(
        as_of_date="2026-12-09",
        recommendations=[{"symbol": "2454", "name": "聯發科"}],
        tags_by_symbol={"2454": ["IC設計"]},
        max_files=4,
        max_total_items=3,
        max_workers=2,
        bytes_fetcher=fake_bytes_fetcher,
    )
    assert status == "ok"
    assert len(calls) == 4
    assert diag["files_attempted"] == 4
    assert diag["files_ok"] == 3
    assert diag["files_failed"] == 1
    assert "404" in diag["reason"] and "053000.gkg.csv.zip" in diag["reason"]
    assert len(items) == 3  # capped at max_total_items=3 (4 distinct candidates -> 3)
    assert all(item["source_id"] == "gdelt_events" for item in items)
    assert all(item["source_kind"] == "gdelt_gkg_article" for item in items)
    assert all(item["allowed_use"] == "formal_shadow" for item in items)
    assert all(item["decision_effect"] == "risk_context_only" for item in items)
    assert len({item["url"] for item in items}) == 3
    assert not any("night market" in item["title"].lower() for item in items)
    # HTML entity decoded cleanly
    tsmc_items = [item for item in items if "TSMC" in item["title"]]
    assert tsmc_items and "—" in tsmc_items[0]["title"] and "&#x2014;" not in tsmc_items[0]["title"]
    # Zero raw files written to disk
    assert list(tmp_path.iterdir()) == []


def test_gdelt_raw_gkg_below_50pct_returns_fetch_failed_with_bounded_reason_and_accepted_0(monkeypatch) -> None:
    import json

    module = load_materializer(monkeypatch)
    module.AS_OF_DATE = "2026-12-09"
    module.TARGET_DATE = "2026-12-09"
    monkeypatch.setenv("GDELT_RAW_MAX_FILES", "4")
    monkeypatch.setenv("GDELT_RAW_MAX_WORKERS", "1")

    def mostly_failing(url: str, _headers: dict[str, str] | None) -> bytes:
        if url.endswith("050000.gkg.csv.zip"):
            return _make_gkg_zip([])
        raise urllib.error.HTTPError(url, 503, "Service Unavailable " + ("x" * 300), {}, None)

    monkeypatch.setattr(
        module,
        "fetch_gdelt_raw_gkg_events",
        lambda **kw: __import__(
            "services.external_evidence_runtime", fromlist=["fetch_gdelt_raw_gkg_events"]
        ).fetch_gdelt_raw_gkg_events(**{**kw, "bytes_fetcher": mostly_failing}),
    )

    items, status = module.build_gdelt_items([], {})
    assert items == []
    assert status == "fetch_failed"
    reason = module.LAST_GDELT_DIAGNOSTICS["reason"]
    assert "1/4" in reason and "HTTPError" in reason and "503" in reason
    assert len(reason) <= 200

    status_row = module.build_gdelt_status_d1_row(status, reason)
    assert status_row["accepted"] == 0
    assert status_row["source_id"] == "gdelt_events"
    assert status_row["source_kind"] == "global_event_graph_status"
    raw_payload = json.loads(status_row["raw_json"])
    assert raw_payload["status"] == "fetch_failed"
    assert raw_payload["reason"] == reason


def test_external_batch_sql_is_sqlite_compatible_and_idempotent(monkeypatch) -> None:
    module = load_materializer(monkeypatch)
    conn = sqlite3.connect(":memory:")
    conn.execute(
        """
        CREATE TABLE external_evidence_items (
          source_id TEXT NOT NULL,
          source_kind TEXT NOT NULL,
          title TEXT NOT NULL,
          published_at TEXT NOT NULL,
          source_url TEXT NOT NULL,
          symbols_json TEXT,
          themes_json TEXT,
          allowed_use TEXT NOT NULL,
          decision_effect TEXT NOT NULL,
          source_quality_score REAL NOT NULL,
          entity_linking_confidence REAL NOT NULL,
          spam_filter_status TEXT NOT NULL,
          accepted INTEGER NOT NULL,
          packet_checksum TEXT,
          raw_json TEXT
        )
        """
    )

    def execute(sql: str, params: list[Any] | None = None, **_kwargs: Any) -> list[dict[str, Any]]:
        conn.execute(sql, params or [])
        conn.commit()
        return []

    monkeypatch.setattr(module, "d1", execute)
    rows = [
        {
            "source_id": "official_rss",
            "source_kind": "official",
            "title": f"event-{index}",
            "published_at": "2026-08-08",
            "source_url": f"https://example.test/{index}",
            "symbols_json": "[]",
            "themes_json": "[]",
            "allowed_use": "risk_context",
            "decision_effect": "risk_context_only",
            "source_quality_score": 0.9,
            "entity_linking_confidence": 0.9,
            "spam_filter_status": "clean",
            "accepted": 1,
            "packet_checksum": "checksum",
            "raw_json": "{}",
        }
        for index in range(7)
    ]

    module.upsert_external(rows)
    module.upsert_external(rows)

    assert conn.execute("SELECT COUNT(*) FROM external_evidence_items").fetchone()[0] == 7


def test_upsert_quality_marks_gdelt_fetch_failed_with_reason(monkeypatch) -> None:
    import json

    module = load_materializer(monkeypatch)
    params_seen: list[list[Any]] = []
    monkeypatch.setattr(module, "d1", lambda _sql, params=None, **_kw: params_seen.append(params or []) or [])
    module.AS_OF_DATE = "2026-12-09"

    module.upsert_quality(
        "gdelt_events",
        "global_event_pressure",
        0,
        None,
        None,
        "formal_shadow_fetch_failed",
        extra_metrics={"reason": "only 0/96 GKG files succeeded; HTTPError: HTTP 503", "files_ok": 0, "files_attempted": 96},
    )
    assert len(params_seen) == 1
    assert params_seen[0][3] == "fetch_failed"
    assert params_seen[0][4] == 1
    metrics = json.loads(params_seen[0][9])
    assert metrics["reason"] == "only 0/96 GKG files succeeded; HTTPError: HTTP 503"
    assert metrics["files_ok"] == 0
    assert metrics["files_attempted"] == 96


def test_gdelt_raw_gkg_circuit_breaker_and_overall_deadline_bound_calls_and_time() -> None:
    import threading
    import time

    from services.external_evidence_runtime import fetch_gdelt_raw_gkg_events

    # 1. Early-stop circuit breaker: 96 files all timing out must abort well before 96 calls
    cb_calls = 0
    cb_lock = threading.Lock()

    def timeout_fetcher(_url: str, _headers: dict[str, str] | None) -> bytes:
        nonlocal cb_calls
        with cb_lock:
            cb_calls += 1
        raise TimeoutError("simulated socket timeout")

    items, status, diag = fetch_gdelt_raw_gkg_events(
        as_of_date="2026-12-09",
        max_files=96,
        max_workers=4,
        max_total_seconds=10.0,
        bytes_fetcher=timeout_fetcher,
    )
    assert items == []
    assert status == "fetch_failed"
    assert diag["aborted_by"] == "circuit_breaker"
    assert diag["files_skipped"] > 0
    assert cb_calls <= 52  # 49 failures to trip + at most 3 already in-flight
    assert cb_calls < 96
    assert len(diag["reason"]) <= 200

    # 2. Overall wall-clock deadline: slow/hanging fetcher must return near deadline without waiting for all files
    release = threading.Event()
    slow_calls = 0
    slow_lock = threading.Lock()

    def hanging_fetcher(_url: str, _headers: dict[str, str] | None) -> bytes:
        nonlocal slow_calls
        with slow_lock:
            slow_calls += 1
        release.wait(timeout=5.0)
        raise TimeoutError("late return after release")

    started = time.monotonic()
    try:
        items_dl, status_dl, diag_dl = fetch_gdelt_raw_gkg_events(
            as_of_date="2026-12-09",
            max_files=24,
            max_workers=3,
            max_total_seconds=0.2,
            bytes_fetcher=hanging_fetcher,
        )
        elapsed = time.monotonic() - started
    finally:
        release.set()

    assert items_dl == []
    assert status_dl == "fetch_failed"
    assert diag_dl["aborted_by"] == "deadline_exceeded"
    assert slow_calls <= 3
    assert elapsed < 1.0
    assert "deadline" in diag_dl["reason"].lower()
    assert len(diag_dl["reason"]) <= 200


def test_gdelt_raw_gkg_https_zip_size_guard_and_oversized_line_skip() -> None:
    import io
    import zipfile
    import pytest

    from services.external_evidence_runtime import (
        GDELT_GKG_BASE_URL,
        parse_gdelt_gkg_zip_bytes,
    )

    assert GDELT_GKG_BASE_URL.startswith("https://")

    # 1. ZipInfo.file_size guard rejects zip bombs before opening
    big_buf = io.BytesIO()
    with zipfile.ZipFile(big_buf, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr("bomb.gkg.csv", b"A" * 4096)
    with pytest.raises(ValueError, match="max uncompressed size"):
        parse_gdelt_gkg_zip_bytes(big_buf.getvalue(), max_uncompressed_bytes=1024)

    # 2. Oversized TSV line (> max_line_bytes) is skipped while valid lines before and after are preserved
    row_before = _gkg_row(
        record_id="r-before",
        ts="20261209050000",
        domain="reuters.com",
        url="https://www.reuters.com/tech/tsmc-before/",
        title="TSMC AI chip demand lifts Taiwan foundry outlook before oversized row",
        themes="ECON_STOCKMARKET,10",
        locations="1#Taiwan#TW#TW#23.5#121.0#TW",
        orgs="tsmc,10",
    )
    row_oversized = _gkg_row(
        record_id="r-huge",
        ts="20261209050000",
        domain="reuters.com",
        url="https://www.reuters.com/tech/tsmc-huge/",
        title="TSMC AI chip demand oversized row that must be skipped",
        themes="ECON_STOCKMARKET,10;" + ("X" * 3000),
        locations="1#Taiwan#TW#TW#23.5#121.0#TW",
        orgs="tsmc,10",
    )
    row_after = _gkg_row(
        record_id="r-after",
        ts="20261209050000",
        domain="bloomberg.com",
        url="https://www.bloomberg.com/news/fed-after/",
        title="Federal Reserve signals steady interest rate path as US dollar firms",
        themes="ECON_CENTRALBANK,10;ECON_INTEREST_RATE,20",
        locations="1#United States#US#US#38#-97#US",
    )
    payload = _make_gkg_zip([row_before, row_oversized, row_after])
    parsed = parse_gdelt_gkg_zip_bytes(payload, max_line_bytes=2048, max_uncompressed_bytes=65536)
    urls = {row["url"] for row in parsed}
    assert urls == {
        "https://www.reuters.com/tech/tsmc-before/",
        "https://www.bloomberg.com/news/fed-after/",
    }


def test_gdelt_raw_gkg_same_url_across_slices_keeps_earliest_published_at() -> None:
    import time

    from services.external_evidence_runtime import fetch_gdelt_raw_gkg_events

    shared_url = "https://www.reuters.com/tech/tsmc-cross-slice-dedup/"
    slice_early = _make_gkg_zip([
        _gkg_row(
            record_id="r-early",
            ts="20261209051500",
            domain="reuters.com",
            url=shared_url,
            title="TSMC foundry expansion accelerates Taiwan AI chip production",
            themes="ECON_STOCKMARKET,10",
            locations="1#Taiwan#TW#TW#23.5#121.0#TW",
            orgs="tsmc,10",
        ),
    ])
    slice_late = _make_gkg_zip([
        _gkg_row(
            record_id="r-late",
            ts="20261209053000",
            domain="reuters.com",
            url=shared_url,
            title="TSMC foundry expansion accelerates Taiwan AI chip production",
            themes="ECON_STOCKMARKET,10",
            locations="1#Taiwan#TW#TW#23.5#121.0#TW",
            orgs="tsmc,10",
        ),
    ])

    def out_of_order_fetcher(url: str, _headers: dict[str, str] | None) -> bytes:
        if url.endswith("051500.gkg.csv.zip"):
            time.sleep(0.05)  # finish AFTER 05:30 to verify completion order does not matter
            return slice_early
        if url.endswith("053000.gkg.csv.zip"):
            return slice_late
        return _make_gkg_zip([])

    items, status, _diag = fetch_gdelt_raw_gkg_events(
        as_of_date="2026-12-09",
        max_files=4,
        max_workers=2,
        bytes_fetcher=out_of_order_fetcher,
    )
    assert status == "ok"
    assert len(items) == 1
    assert items[0]["url"] == shared_url
    assert items[0]["published_at"] == "2026-12-09T05:15:00Z"


def test_build_gdelt_items_passes_now_utc_and_clamps_future_slices(monkeypatch) -> None:
    from datetime import datetime, timezone

    module = load_materializer(monkeypatch)
    module.AS_OF_DATE = "2026-12-10"
    monkeypatch.setenv("GDELT_RAW_MAX_FILES", "4")
    monkeypatch.setenv("GDELT_RAW_MAX_WORKERS", "1")

    captured: dict[str, Any] = {}

    def spy_fetch(**kwargs: Any):
        captured.update(kwargs)
        return [], "no_rows", {"files_attempted": 4, "files_ok": 4, "files_failed": 0, "reason": ""}

    monkeypatch.setattr(module, "fetch_gdelt_raw_gkg_events", spy_fetch)
    module.build_gdelt_items([], {})
    assert isinstance(captured.get("now_utc"), datetime)
    assert captured["now_utc"].tzinfo is not None

    # Verify real clamping when now_utc is 10:47 TW (02:47 UTC, before 14:00 TW / 06:00 UTC)
    from services.external_evidence_runtime import fetch_gdelt_raw_gkg_events as real_fetch

    seen_urls: list[str] = []
    monkeypatch.setattr(
        module,
        "fetch_gdelt_raw_gkg_events",
        lambda **kw: real_fetch(**{**kw, "bytes_fetcher": lambda url, _h: seen_urls.append(url) or _make_gkg_zip([])}),
    )
    module.build_gdelt_items([], {}, now_utc=datetime(2026, 12, 10, 2, 47, tzinfo=timezone.utc))
    assert len(seen_urls) == 4
    assert all(url.startswith("https://data.gdeltproject.org/gdeltv2/") for url in seen_urls)
    assert module.LAST_GDELT_DIAGNOSTICS["window_end_ts"] == "20261210021500"
    assert not any("20261210054500" in url for url in seen_urls)


def _post_materialize(monkeypatch, kv_get, *, strict_marker: str | None = None):
    """POST /external-evidence/materialize behind the real routing middleware; D1 answers are canned."""
    from fastapi import FastAPI
    from fastapi.testclient import TestClient
    from routers import external_evidence
    from services import d1_client, kv_client
    from services.pg_d1_adapter import DbRoutingMiddleware, reset_db_routing_scope_missing_counts

    for name in ("CF_ACCOUNT_ID", "CF_API_TOKEN", "CF_D1_DB_ID", "CF_KV_NAMESPACE_ID"):
        monkeypatch.setenv(name, "test")
    monkeypatch.delenv("DB_ROUTING_STRICT", raising=False)
    if strict_marker is not None:
        monkeypatch.setenv("DB_ROUTING_STRICT", strict_marker)
    module = importlib.import_module("tools.materialize_external_evidence_once")
    monkeypatch.setattr(module, "build_official_items", lambda _tags: [])
    monkeypatch.setattr(module, "load_company_ir_allowlist", lambda _t, _s: ([], "disabled_pending_allowlist"))
    monkeypatch.setattr(module, "build_gdelt_items", lambda _r, _t: ([], "no_rows"))
    statements: list[str] = []

    def fake_post(body, **_kwargs):
        sql = body["sql"]
        statements.append(sql)
        rows: list[dict[str, Any]] = []
        if "FROM daily_recommendations" in sql:
            rows = [{"symbol": "TEST", "name": "n", "market_segment": "X", "score": 1}]
        elif "quality_rows" in sql:
            rows = [{"quality_rows": 3}]
        elif "COUNT(*) AS n" in sql:
            rows = [{"n": 0}]
        return {"success": True, "result": [{"success": True, "results": rows, "meta": {}}]}

    monkeypatch.setattr(d1_client, "_post", fake_post)
    monkeypatch.setattr(kv_client, "get", kv_get)
    reset_db_routing_scope_missing_counts()
    app = FastAPI()
    app.include_router(external_evidence.router)
    app.add_middleware(DbRoutingMiddleware)
    try:
        response = TestClient(app, raise_server_exceptions=False).post(
            "/external-evidence/materialize", json={"target_date": "2027-01-04"},
        )
    finally:
        reset_db_routing_scope_missing_counts()
    return response, statements


def test_materialize_keeps_writing_d1_while_the_routing_keys_do_not_exist_yet(monkeypatch) -> None:
    # The six keys are created on the cutover weekend; this code is live before that.
    response, statements = _post_materialize(monkeypatch, lambda _key, **_kw: None)
    assert response.status_code == 200, response.text
    assert any("INSERT INTO external_evidence_items" in sql for sql in statements)
    assert any("INSERT INTO source_quality_metrics" in sql for sql in statements)


def test_materialize_missing_key_after_the_cutover_marker_never_writes_d1(monkeypatch) -> None:
    response, statements = _post_materialize(monkeypatch, lambda _key, **_kw: None, strict_marker="true")
    assert response.status_code == 500 and "routing_config_missing" in response.text
    assert statements == []


def test_materialize_unreadable_routing_never_writes_d1(monkeypatch) -> None:
    def unreadable(_key, **_kw):
        raise RuntimeError("kv_read_http_failed:503")

    response, statements = _post_materialize(monkeypatch, unreadable)
    assert response.status_code == 500 and "routing_config_unreadable" in response.text
    assert statements == []
