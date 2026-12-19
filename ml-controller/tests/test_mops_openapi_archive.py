"""Tests and mutation-killers for MOPS OpenAPI daily archive (#617) + mopsfin dividend CSV (#595).

All HTTP and storage calls use in-memory fakes (0 external network calls, 0 prod writes).
"""
from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
import gzip
import io
import json
from typing import Any

from fastapi import FastAPI
from fastapi.testclient import TestClient
import pyarrow.parquet as pq
import pytest

from routers import mops_openapi_archive as mops_router
from services.mops_openapi_archive import (
    MOPS_OPENAPI_ATTRIBUTION,
    MOPS_OPENAPI_SCHEMA_VERSION,
    MOPSFIN_DIVIDEND_ATTRIBUTION,
    MOPSFIN_DIVIDEND_SCHEMA_VERSION,
    TPEX_MOPS_OPENAPI_URL,
    TPEX_MOPSFIN_DIVIDEND_EXPECTED_HEADER,
    TPEX_MOPSFIN_DIVIDEND_URL,
    TWSE_MOPS_OPENAPI_URL,
    TWSE_MOPSFIN_DIVIDEND_URL,
    HttpFetchResult,
    MopsArchiveUrlNotAllowed,
    ObjectAlreadyExistsError,
    archive_mops_openapi_market,
    archive_mopsfin_dividend_market,
    default_http_fetch,
    detect_recent_trading_day_gaps,
    detect_trading_day_gaps,
    maybe_build_previous_month_parquet,
    normalize_mops_rows,
    normalize_published_time,
    run_mops_openapi_daily_archive,
    validate_archive_url,
)


class FakeArchiveStore:
    """In-memory write-once GCS store mirroring if_generation_match=0."""

    def __init__(self) -> None:
        self.objects: dict[str, bytes] = {}
        self.write_count: dict[str, int] = {}

    def exists(self, path: str) -> bool:
        return path in self.objects

    def read_bytes(self, path: str) -> bytes:
        return self.objects[path]

    def list_paths(self, prefix: str) -> list[str]:
        return sorted(k for k in self.objects if k.startswith(prefix))

    def write_once(self, path: str, data: bytes, *, content_type: str) -> None:
        if path in self.objects:
            raise ObjectAlreadyExistsError(f"object_exists:{path}")
        self.objects[path] = bytes(data)
        self.write_count[path] = self.write_count.get(path, 0) + 1


def _twse_mops_fixture(snap_roc: str = "1151204", pub_roc: str = "1151203") -> bytes:
    # Field schema matches 12/03 snapshot (note trailing space in "主旨 "), synthetic text only.
    rows = [
        {
            "出表日期": snap_roc,
            "發言日期": pub_roc,
            "發言時間": "70004",
            "公司代號": "9001",
            "公司名稱": "假想甲公司",
            "主旨 ": "測試主旨一",
            "符合條款": "第51款",
            "事實發生日": pub_roc,
            "說明": "測試說明一",
        },
        {
            "出表日期": snap_roc,
            "發言日期": pub_roc,
            "發言時間": "90620",
            "公司代號": "9002",
            "公司名稱": "假想乙公司",
            "主旨 ": "測試主旨二",
            "符合條款": "第20款",
            "事實發生日": pub_roc,
            "說明": "測試說明二",
        },
    ]
    return json.dumps(rows, ensure_ascii=False).encode("utf-8")


def _tpex_mops_fixture(snap_roc: str = "1151204", pub_roc: str = "1151203") -> bytes:
    rows = [
        {
            "Date": snap_roc,
            "發言日期": pub_roc,
            "發言時間": "80501",
            "SecuritiesCompanyCode": "9003",
            "CompanyName": "假想丙公司",
            "主旨": "測試上櫃主旨",
            "符合條款": "第11款",
            "事實發生日": pub_roc,
            "說明": "測試上櫃說明",
        },
    ]
    return json.dumps(rows, ensure_ascii=False).encode("utf-8")


def _dividend_csv_fixture(
    snap_roc: str = "1151215",
    *,
    header: tuple[str, ...] = TPEX_MOPSFIN_DIVIDEND_EXPECTED_HEADER,
    bom: bool = True,
    extra_row_date: str | None = None,
) -> bytes:
    def _row(d: str, code: str, name: str) -> list[str]:
        base = {
            "出表日期": d,
            "公司代號": code,
            "公司名稱": name,
            "決議（擬議）進度": "董事會擬議",
            "股利年度": "114",
            "股利所屬年(季)度": "114",
            "股利所屬期間": "114/01/01-114/12/31",
            "期別": "1",
            "董事會（擬議）股利分派日": "115/03/10",
            "股東會日期": "115/06/15",
            "期初未分配盈餘/待彌補虧損(元)": "1000",
            "本期淨利(淨損)(元)": "500",
            "可分配盈餘(元)": "1500",
            "分配後期末未分配盈餘(元)": "900",
            "股東配發-盈餘分配之現金股利(元/股)": "2.5",
            "股東配發-法定盈餘公積發放之現金(元/股)": "0",
            "股東配發-資本公積發放之現金(元/股)": "0",
            "股東配發-股東配發之現金(股利)總金額(元)": "250000",
            "股東配發-盈餘轉增資配股(元/股)": "0.5",
            "股東配發-法定盈餘公積轉增資配股(元/股)": "0",
            "股東配發-資本公積轉增資配股(元/股)": "0",
            "股東配發-股東配股總股數(股)": "50000",
            "摘錄公司章程-股利分派部分": "假章程",
            "備註": "",
        }
        return [base.get(col, "x") for col in header]

    lines = [",".join(f'"{c}"' for c in header)]
    lines.append(",".join(f'"{v}"' for v in _row(snap_roc, "9011", "假股利甲")))
    lines.append(",".join(f'"{v}"' for v in _row(extra_row_date or snap_roc, "9012", "假股利乙")))
    lines.append(",".join(f'"{v}"' for v in _row(snap_roc, "9013", "假股利丙")))
    raw = ("\r\n".join(lines) + "\r\n").encode("utf-8")
    return (b"\xef\xbb\xbf" + raw) if bom else raw


def test_allowlist_blocks_mops_mopsov_and_same_host_unlisted_paths_with_zero_http():
    calls: list[str] = []

    def spy_fetch(url: str) -> HttpFetchResult:
        calls.append(url)
        return HttpFetchResult(status_code=200, content_type="application/json", body=b"[]")

    store = FakeArchiveStore()
    now = datetime(2026, 12, 16, 16, 40, tzinfo=timezone.utc)
    blocked = [
        "https://mops.twse.com.tw/mops/web/t05sr01_1",
        "https://mopsov.twse.com.tw/mops/web/ajax_t05st09_2",
        "https://mopsfin.twse.com.tw/opendata/t187ap04_L.csv",
        "https://openapi.twse.com.tw/v1/opendata/t187ap45_L",
        "https://example.com/evil",
    ]
    for bad in blocked:
        with pytest.raises(MopsArchiveUrlNotAllowed, match="mops_openapi_url_not_allowed"):
            validate_archive_url(bad)
        with pytest.raises(MopsArchiveUrlNotAllowed):
            archive_mops_openapi_market(
                "twse", store=store, fetcher=spy_fetch, now_utc=now, holidays=frozenset(), url_override=bad
            )
        with pytest.raises(MopsArchiveUrlNotAllowed):
            archive_mopsfin_dividend_market(
                "twse",
                target_date=date(2026, 12, 15),
                run_id="r1",
                store=store,
                fetcher=spy_fetch,
                now_utc=now,
                holidays=frozenset(),
                url_override=bad,
            )
    assert calls == [], "blocked URLs must raise before any HTTP call"


def test_mops_openapi_error_conditions_and_published_time_padding():
    assert normalize_published_time("70004") == "070004"
    assert normalize_published_time("90620") == "090620"
    assert normalize_published_time("133000") == "133000"

    store = FakeArchiveStore()
    now = datetime(2026, 12, 5, 16, 40, tzinfo=timezone.utc)

    # 302 redirect -> error:redirect
    r302 = archive_mops_openapi_market(
        "tpex",
        store=store,
        fetcher=lambda _u: HttpFetchResult(302, "text/html", b"", redirect_url="https://other"),
        now_utc=now,
        holidays=frozenset(),
    )
    assert r302["status"] == "error:redirect"

    # Non-JSON Content-Type -> error:content_type
    r_html = archive_mops_openapi_market(
        "twse",
        store=store,
        fetcher=lambda _u: HttpFetchResult(200, "text/html", b"<html></html>"),
        now_utc=now,
        holidays=frozenset(),
    )
    assert r_html["status"] == "error:content_type"

    # Empty array -> error:empty
    r_empty = archive_mops_openapi_market(
        "twse",
        store=store,
        fetcher=lambda _u: HttpFetchResult(200, "application/json", b"[]"),
        now_utc=now,
        holidays=frozenset(),
    )
    assert r_empty["status"] == "error:empty"

    # Missing required column -> error:schema_missing
    r_missing = archive_mops_openapi_market(
        "twse",
        store=store,
        fetcher=lambda _u: HttpFetchResult(200, "application/json", json.dumps([{"出表日期": "1151204"}]).encode()),
        now_utc=now,
        holidays=frozenset(),
    )
    assert r_missing["status"].startswith("error:schema_missing:")

    # Non-array JSON -> error:body_not_array
    r_obj = archive_mops_openapi_market(
        "twse",
        store=store,
        fetcher=lambda _u: HttpFetchResult(200, "application/json", b'{"ok":true}'),
        now_utc=now,
        holidays=frozenset(),
    )
    assert r_obj["status"] == "error:body_not_array"


def test_mops_openapi_write_once_dedup_attribution_and_object_exists():
    store = FakeArchiveStore()
    twse_body = _twse_mops_fixture("1151204", "1151203")
    fetcher = lambda _u: HttpFetchResult(200, "application/json; charset=utf-8", twse_body)

    t1 = datetime(2026, 12, 4, 16, 40, tzinfo=timezone.utc)
    res1 = archive_mops_openapi_market("twse", store=store, fetcher=fetcher, now_utc=t1, holidays=frozenset(), source_sha="abc123")
    assert res1["status"] == "ok"
    assert res1["rows"] == 2
    assert res1["raw_path"] == "mops_openapi/raw/twse/2026-12-04/2026-12-04T164000Z.json.gz"
    assert gzip.decompress(store.read_bytes(res1["raw_path"])) == twse_body

    manifest1 = json.loads(store.read_bytes(res1["manifest_path"]).decode("utf-8"))
    assert manifest1["schema_version"] == MOPS_OPENAPI_SCHEMA_VERSION
    assert manifest1["attribution"] == MOPS_OPENAPI_ATTRIBUTION
    assert manifest1["rows"] == 2
    assert manifest1["source_sha"] == "abc123"

    # Same content later -> unchanged, raw NOT rewritten, manifest still has attribution
    t2 = datetime(2026, 12, 4, 17, 40, tzinfo=timezone.utc)
    res2 = archive_mops_openapi_market("twse", store=store, fetcher=fetcher, now_utc=t2, holidays=frozenset())
    assert res2["status"] == "unchanged"
    assert res2["raw_path"] is None
    assert len([p for p in store.list_paths("mops_openapi/raw/twse/") if p.endswith(".json.gz")]) == 1
    manifest2 = json.loads(store.read_bytes(res2["manifest_path"]).decode("utf-8"))
    assert manifest2["attribution"] == MOPS_OPENAPI_ATTRIBUTION

    # Exact same timestamp (collision) -> write-once fails explicitly as error:object_exists (never overwrites!)
    res_dup = archive_mops_openapi_market(
        "twse",
        store=store,
        fetcher=lambda _u: HttpFetchResult(200, "application/json", _twse_mops_fixture("1151204", "1151202")),
        now_utc=t1,
        holidays=frozenset(),
    )
    assert res_dup["status"] == "error:object_exists"
    assert gzip.decompress(store.read_bytes(res1["raw_path"])) == twse_body


def test_trading_day_gap_detection_respects_weekends_and_kv_holidays():
    # 2026-12-03 (Thu) -> 2026-12-05 (Sat): 2026-12-04 (Fri) is missing trading day -> gap
    assert detect_trading_day_gaps(["2026-12-03", "2026-12-05"], frozenset()) == ["2026-12-04"]
    # When 2026-12-04 is in KV holiday:* -> no gap!
    assert detect_trading_day_gaps(["2026-12-03", "2026-12-05"], frozenset({"2026-12-04"})) == []
    # 2026-12-11 (Fri) -> 2026-12-14 (Mon): weekend in between -> no gap!
    assert detect_trading_day_gaps(["2026-12-11", "2026-12-14"], frozenset()) == []


def test_monthly_parquet_builds_once_with_attribution_metadata_and_normalized_time():
    store = FakeArchiveStore()
    twse_body = _twse_mops_fixture("1151204", "1151203")
    tpex_body = _tpex_mops_fixture("1151204", "1151203")
    t_dec = datetime(2026, 12, 4, 16, 40, tzinfo=timezone.utc)
    archive_mops_openapi_market("twse", store=store, fetcher=lambda _u: HttpFetchResult(200, "application/json", twse_body), now_utc=t_dec, holidays=frozenset())
    archive_mops_openapi_market("tpex", store=store, fetcher=lambda _u: HttpFetchResult(200, "application/json", tpex_body), now_utc=t_dec, holidays=frozenset())

    # On 2027-01-01 first run -> builds 2026-12.parquet
    pq_res1 = maybe_build_previous_month_parquet(
        store, run_date=date(2027, 1, 1), captured_at_utc="2027-01-01T164000Z", source_sha="sha1"
    )
    assert pq_res1["status"] == "written"
    assert pq_res1["month"] == "2026-12"
    assert pq_res1["rows"] == 3

    table = pq.read_table(io.BytesIO(store.read_bytes(pq_res1["path"])))
    assert table.schema.metadata[b"attribution"].decode("utf-8") == MOPS_OPENAPI_ATTRIBUTION
    assert table.schema.metadata[b"processed"] == b"normalized"
    rows = table.to_pylist()
    assert [r["published_time"] for r in rows] == ["070004", "090620", "080501"]

    pq_manifest = json.loads(store.read_bytes("mops_openapi/parquet/2026-12.manifest.json").decode("utf-8"))
    assert pq_manifest["attribution"] == MOPS_OPENAPI_ATTRIBUTION
    assert pq_manifest["processed"] == "normalized"

    # Second call skips because write-once parquet already exists
    pq_res2 = maybe_build_previous_month_parquet(
        store, run_date=date(2027, 1, 2), captured_at_utc="2027-01-02T164000Z", source_sha="sha1"
    )
    assert pq_res2["status"] == "exists"


def test_mopsfin_dividend_trading_day_attempt_marker_bom_header_pin_and_dedup():
    store = FakeArchiveStore()
    calls: list[str] = []
    now = datetime(2026, 12, 16, 16, 40, tzinfo=timezone.utc)

    def fetcher(url: str) -> HttpFetchResult:
        calls.append(url)
        if url == TPEX_MOPSFIN_DIVIDEND_URL:
            return HttpFetchResult(200, "text/csv; charset=utf-8", _dividend_csv_fixture("1151215", bom=True), last_modified="Tue, 15 Dec 2026 15:06:00 GMT")
        return HttpFetchResult(200, "text/csv", _dividend_csv_fixture("1151215", bom=False))

    # Saturday (2026-12-12) and holiday (2026-12-15 in holidays) -> skipped:non_trading_day, 0 HTTP calls
    r_sat = archive_mopsfin_dividend_market("tpex", target_date=date(2026, 12, 12), run_id="r0", store=store, fetcher=fetcher, now_utc=now, holidays=frozenset())
    r_hol = archive_mopsfin_dividend_market("tpex", target_date=date(2026, 12, 15), run_id="r0", store=store, fetcher=fetcher, now_utc=now, holidays=frozenset({"2026-12-15"}))
    assert r_sat["status"] == "skipped:non_trading_day"
    assert r_hol["status"] == "skipped:non_trading_day"
    assert calls == []

    # Trading day -> exactly 1 HTTP call per market; O pinned=True, L pinned=False; BOM and no-BOM both work
    r_o = archive_mopsfin_dividend_market("tpex", target_date=date(2026, 12, 15), run_id="r1", store=store, fetcher=fetcher, now_utc=now, holidays=frozenset())
    r_l = archive_mopsfin_dividend_market("twse", target_date=date(2026, 12, 15), run_id="r1", store=store, fetcher=fetcher, now_utc=now, holidays=frozenset())
    assert r_o["status"] == "ok" and r_o["header_pinned"] is True and r_o["rows"] == 3
    assert r_l["status"] == "ok" and r_l["header_pinned"] is False and r_l["rows"] == 3
    assert calls == [TPEX_MOPSFIN_DIVIDEND_URL, TWSE_MOPSFIN_DIVIDEND_URL]

    m_o = json.loads(store.read_bytes(r_o["manifest_path"]).decode("utf-8"))
    assert m_o["schema_version"] == MOPSFIN_DIVIDEND_SCHEMA_VERSION
    assert m_o["attribution"] == MOPSFIN_DIVIDEND_ATTRIBUTION
    assert m_o["bom"] is True and m_o["header_pinned"] is True
    assert gzip.decompress(store.read_bytes(r_o["raw_path"])).startswith(b"\xef\xbb\xbf")

    # Retry same day (different run_id) -> skipped:already_attempted, 0 additional HTTP calls!
    r_retry = archive_mopsfin_dividend_market("tpex", target_date=date(2026, 12, 15), run_id="r2", store=store, fetcher=fetcher, now_utc=now, holidays=frozenset())
    assert r_retry["status"] == "skipped:already_attempted"
    assert len(calls) == 2

    # Next trading day HTTP failure -> error, attempt marker STILL written so retry does NOT re-hit mopsfin!
    fail_calls = 0

    def fail_fetcher(_u: str) -> HttpFetchResult:
        nonlocal fail_calls
        fail_calls += 1
        return HttpFetchResult(503, "text/plain", b"down")

    r_fail1 = archive_mopsfin_dividend_market("tpex", target_date=date(2026, 12, 16), run_id="r3", store=store, fetcher=fail_fetcher, now_utc=now, holidays=frozenset())
    r_fail2 = archive_mopsfin_dividend_market("tpex", target_date=date(2026, 12, 16), run_id="r4", store=store, fetcher=fail_fetcher, now_utc=now, holidays=frozenset())
    assert r_fail1["status"] == "error:http_503"
    assert r_fail2["status"] == "error:prior_attempt_failed"
    assert fail_calls == 1

    # Next trading day with same content sha -> unchanged (raw NOT rewritten)
    r_unchanged = archive_mopsfin_dividend_market(
        "twse",
        target_date=date(2026, 12, 16),
        run_id="r5",
        store=store,
        fetcher=lambda _u: HttpFetchResult(200, "text/csv", _dividend_csv_fixture("1151216", bom=False)),
        now_utc=datetime(2026, 12, 17, 16, 40, tzinfo=timezone.utc),
        holidays=frozenset(),
    )
    assert r_unchanged["status"] == "ok"
    r_same = archive_mopsfin_dividend_market(
        "twse",
        target_date=date(2026, 12, 17),
        run_id="r6",
        store=store,
        fetcher=lambda _u: HttpFetchResult(200, "text/csv", _dividend_csv_fixture("1151216", bom=False)),
        now_utc=datetime(2026, 12, 18, 16, 40, tzinfo=timezone.utc),
        holidays=frozenset(),
    )
    # 1151216 < 2026-12-17 -> error:stale!
    assert r_same["status"] == "error:stale"

    # Unchanged on identical content for same date (fresh store)
    store2 = FakeArchiveStore()
    same_csv = _dividend_csv_fixture("1151218", bom=False)
    archive_mopsfin_dividend_market("twse", target_date=date(2026, 12, 17), run_id="a1", store=store2, fetcher=lambda _u: HttpFetchResult(200, "text/csv", same_csv), now_utc=datetime(2026, 12, 17, 16, 40, tzinfo=timezone.utc), holidays=frozenset())
    r_u2 = archive_mopsfin_dividend_market("twse", target_date=date(2026, 12, 18), run_id="a2", store=store2, fetcher=lambda _u: HttpFetchResult(200, "text/csv", same_csv), now_utc=datetime(2026, 12, 18, 16, 40, tzinfo=timezone.utc), holidays=frozenset())
    assert r_u2["status"] == "unchanged"
    assert r_u2["raw_path"] is None


def test_mopsfin_dividend_header_changed_preserves_evidence_and_fails_and_rejects_bad_rows():
    store = FakeArchiveStore()
    now = datetime(2026, 12, 16, 16, 40, tzinfo=timezone.utc)
    # O header drifted (extra column added) -> error:header_changed AND raw+manifest still persisted!
    changed_header = TPEX_MOPSFIN_DIVIDEND_EXPECTED_HEADER + ("新增欄位",)
    drifted_csv = _dividend_csv_fixture("1151215", header=changed_header)
    res = archive_mopsfin_dividend_market(
        "tpex",
        target_date=date(2026, 12, 15),
        run_id="hc1",
        store=store,
        fetcher=lambda _u: HttpFetchResult(200, "text/csv", drifted_csv),
        now_utc=now,
        holidays=frozenset(),
    )
    assert res["status"] == "error:header_changed"
    assert res["raw_path"] is not None and store.exists(res["raw_path"])
    assert store.exists(res["manifest_path"])
    manifest = json.loads(store.read_bytes(res["manifest_path"]).decode("utf-8"))
    assert manifest["attribution"] == MOPSFIN_DIVIDEND_ATTRIBUTION
    assert manifest["columns"] == list(changed_header)

    # Multiple snapshot dates -> error:multiple_snapshot_dates
    r_multi = archive_mopsfin_dividend_market(
        "twse",
        target_date=date(2026, 12, 15),
        run_id="m1",
        store=store,
        fetcher=lambda _u: HttpFetchResult(200, "text/csv", _dividend_csv_fixture("1151215", extra_row_date="1151214")),
        now_utc=now,
        holidays=frozenset(),
    )
    assert r_multi["status"] == "error:multiple_snapshot_dates"

    # Missing required column -> error:schema_missing
    r_miss = archive_mopsfin_dividend_market(
        "twse",
        target_date=date(2026, 12, 16),
        run_id="m2",
        store=store,
        fetcher=lambda _u: HttpFetchResult(200, "text/csv", _dividend_csv_fixture("1151216", header=("出表日期", "公司代號"))),
        now_utc=now,
        holidays=frozenset(),
    )
    assert r_miss["status"].startswith("error:schema_missing:")

    # 0 data rows -> error:empty
    header_only = (",".join(f'"{c}"' for c in TPEX_MOPSFIN_DIVIDEND_EXPECTED_HEADER) + "\r\n").encode("utf-8")
    r_empty = archive_mopsfin_dividend_market(
        "twse",
        target_date=date(2026, 12, 17),
        run_id="m3",
        store=store,
        fetcher=lambda _u: HttpFetchResult(200, "text/csv", header_only),
        now_utc=now,
        holidays=frozenset(),
    )
    assert r_empty["status"] == "error:empty"


def test_run_id_idempotency_and_router_validation(monkeypatch):
    store = FakeArchiveStore()
    calls: list[str] = []

    def fetcher(url: str) -> HttpFetchResult:
        calls.append(url)
        if url == TWSE_MOPS_OPENAPI_URL:
            return HttpFetchResult(200, "application/json", _twse_mops_fixture("1151215", "1151214"))
        if url == TPEX_MOPS_OPENAPI_URL:
            return HttpFetchResult(200, "application/json", _tpex_mops_fixture("1151215", "1151214"))
        return HttpFetchResult(200, "text/csv", _dividend_csv_fixture("1151215"))

    now = datetime(2026, 12, 15, 16, 40, tzinfo=timezone.utc)
    r1 = run_mops_openapi_daily_archive(
        run_id="mops-openapi-archive-2026-12-16-abcdef12",
        run_date="2026-12-16",
        holidays=[],
        store=store,
        fetcher=fetcher,
        now_utc=now,
    )
    assert r1["status"] == "ok"
    assert r1["idempotent_replay"] is False
    assert r1["summary"] == "twse=ok tpex=ok dividend:twse=ok,tpex=ok"
    assert len(calls) == 4

    # Same run_id second call -> 0 HTTP requests, returns cached receipt
    r2 = run_mops_openapi_daily_archive(
        run_id="mops-openapi-archive-2026-12-16-abcdef12",
        run_date="2026-12-16",
        holidays=[],
        store=store,
        fetcher=fetcher,
        now_utc=now,
    )
    assert r2["idempotent_replay"] is True
    assert r2["summary"] == r1["summary"]
    assert len(calls) == 4

    # Router rejects run_id / run_date mismatch with 422
    app = FastAPI()
    app.include_router(mops_router.router)
    client = TestClient(app)
    bad = client.post("/archive/mops-openapi/run", json={
        "run_id": "mops-openapi-archive-2026-12-15-abcdef12",
        "run_date": "2026-12-16",
    })
    assert bad.status_code == 422

    monkeypatch.setattr(mops_router, "run_mops_openapi_daily_archive", lambda **kw: {"status": "ok", "summary": "twse=ok tpex=ok dividend:twse=ok,tpex=ok", "run_id": kw["run_id"]})
    ok = client.post("/archive/mops-openapi/run", json={
        "run_id": "mops-openapi-archive-2026-12-16-abcdef12",
        "run_date": "2026-12-16",
        "holidays": ["2026-12-25"],
    })
    assert ok.status_code == 200
    assert ok.json()["status"] == "ok"


def test_service_results_never_carry_exception_or_payload_text():
    """r4 CR: fix at the source so neither item errors, statuses nor summary echo exception/payload text."""
    secret = "SECRET-gs-bucket-token-abc123"
    now = datetime(2026, 12, 16, 16, 40, tzinfo=timezone.utc)

    def boom(_u):
        raise RuntimeError(secret)

    full = run_mops_openapi_daily_archive(
        run_id="mops-openapi-archive-2026-12-16-deadbeef", run_date="2026-12-16", holidays=[],
        store=FakeArchiveStore(), fetcher=boom, now_utc=now,
    )
    assert secret not in json.dumps(full, default=str)
    assert "error:fetch_failed:RuntimeError" in full["summary"]

    bad_snap = archive_mops_openapi_market(
        "twse", store=FakeArchiveStore(),
        fetcher=lambda _u: HttpFetchResult(200, "application/json", _twse_mops_fixture(snap_roc=secret)),
        now_utc=now, holidays=frozenset(),
    )
    assert bad_snap["status"] == "error:invalid_snapshot_date"
    assert secret not in json.dumps(bad_snap, default=str)


_LEAK = "SECRET-gs-bucket-token-xyz789"


class _ExistsStore(FakeArchiveStore):
    """Attempt markers write normally; the snapshot write collides (object_exists path)."""

    def write_once(self, path, data, *, content_type):
        if "attempt" in path:
            return super().write_once(path, data, content_type=content_type)
        raise ObjectAlreadyExistsError(_LEAK)


class _BadUtf8(bytes):
    def decode(self, *a, **k):
        raise UnicodeDecodeError("utf-8", b"\xff", 0, 1, _LEAK)


def _mops(fetch_body=None, store=None):
    return archive_mops_openapi_market(
        "twse", store=store or FakeArchiveStore(),
        fetcher=lambda _u: HttpFetchResult(200, "application/json", fetch_body or _twse_mops_fixture("1151215", "1151214")),
        now_utc=datetime(2026, 12, 15, 16, 40, tzinfo=timezone.utc), holidays=frozenset(),
    )


def _div(body=None, store=None):
    return archive_mopsfin_dividend_market(
        "tpex", target_date=date(2026, 12, 15), run_id="r-leak", store=store or FakeArchiveStore(),
        fetcher=lambda _u: HttpFetchResult(200, "text/csv", body if body is not None else _dividend_csv_fixture("1151215")),
        now_utc=datetime(2026, 12, 15, 16, 40, tzinfo=timezone.utc), holidays=frozenset(),
    )


@pytest.mark.parametrize("case", ["mops_invalid_json", "mops_object_exists", "div_invalid_utf8", "div_invalid_csv",
                                  "div_snapshot_date", "div_object_exists", "parquet"])
def test_each_error_path_keeps_secret_out(case, monkeypatch):
    """r5 CR: every service error path (incl. parquet) must keep exception/payload text out of results."""
    import csv as _csv
    import services.mops_openapi_archive as mod
    if case == "mops_invalid_json":
        real = mod.json.loads
        monkeypatch.setattr(mod.json, "loads", lambda *a, **k: (_ for _ in ()).throw(ValueError(_LEAK)))
        try:
            res = _mops()
        finally:
            monkeypatch.setattr(mod.json, "loads", real)
        expect = "error:invalid_json"
    elif case == "mops_object_exists":
        res, expect = _mops(store=_ExistsStore()), "error:object_exists"
    elif case == "div_invalid_utf8":
        res, expect = _div(body=_BadUtf8(b"x")), "error:invalid_utf8"
    elif case == "div_invalid_csv":
        monkeypatch.setattr(_csv, "reader", lambda *a, **k: (_ for _ in ()).throw(_csv.Error(_LEAK)))
        res, expect = _div(), "error:invalid_csv"
    elif case == "div_snapshot_date":
        res, expect = _div(body=_dividend_csv_fixture(_LEAK)), "error:invalid_snapshot_date"
    elif case == "div_object_exists":
        res, expect = _div(store=_ExistsStore()), "error:object_exists"
    else:
        monkeypatch.setattr(mod, "maybe_build_previous_month_parquet", lambda *a, **k: (_ for _ in ()).throw(RuntimeError(_LEAK)))

        def fetcher(url):
            if url == TWSE_MOPS_OPENAPI_URL:
                return HttpFetchResult(200, "application/json", _twse_mops_fixture("1151215", "1151214"))
            if url == TPEX_MOPS_OPENAPI_URL:
                return HttpFetchResult(200, "application/json", _tpex_mops_fixture("1151215", "1151214"))
            return HttpFetchResult(200, "text/csv", _dividend_csv_fixture("1151215"))

        res = run_mops_openapi_daily_archive(
            run_id="mops-openapi-archive-2026-12-16-0badc0de", run_date="2026-12-16", holidays=[],
            store=FakeArchiveStore(), fetcher=fetcher, now_utc=datetime(2026, 12, 15, 16, 40, tzinfo=timezone.utc))
        expect = None
        assert json.dumps(res.get("parquet", res), default=str).find("parquet") >= 0
    dumped = json.dumps(res, default=str, ensure_ascii=False)
    assert _LEAK not in dumped, dumped
    if expect:
        assert res["status"].startswith(expect), res["status"]


def test_router_never_returns_exception_text(monkeypatch):
    """CodeQL py/stack-trace-exposure on train-20261219: free-text exception messages stay server-side."""
    from routers import mops_openapi_archive as mops_router
    secret = "gs://private-bucket/path token=abc123 Traceback (most recent call last)"
    fake = {
        "status": "error",
        "summary": "twse=error:fetch_failed:TimeoutError tpex=ok",
        "mops": [
            {"market": "twse", "status": "error:fetch_failed:TimeoutError", "error": secret},
            {"market": "tpex", "status": f"error:{secret}", "error": "header_changed"},
        ],
        "parquet": {"status": "parquet_error", "error": secret},
    }
    monkeypatch.setattr(mops_router, "run_mops_openapi_daily_archive", lambda **kw: fake)
    app = FastAPI()
    app.include_router(mops_router.router)
    resp = TestClient(app).post("/archive/mops-openapi/run", json={
        "run_id": "mops-openapi-archive-2026-12-16-abcdef12", "run_date": "2026-12-16"})
    assert resp.status_code == 200
    body = resp.json()
    assert secret not in resp.text and "private-bucket" not in resp.text and "Traceback" not in resp.text
    assert body["summary"] == fake["summary"]  # Worker's summary/status checks unchanged
    assert body["mops"][0] == {"market": "twse", "status": "error:fetch_failed:TimeoutError", "error": "redacted"}
    assert body["mops"][1]["status"] == "error:redacted" and body["mops"][1]["error"] == "header_changed"
    assert body["parquet"]["error"] == "redacted"


def test_default_http_fetch_disables_redirects_and_kills_m2(monkeypatch):
    import httpx
    from services import mops_openapi_archive as mod

    seen_urls: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen_urls.append(str(request.url))
        if str(request.url) == TPEX_MOPS_OPENAPI_URL:
            return httpx.Response(302, headers={"location": "https://redirected.invalid/final"})
        return httpx.Response(200, headers={"content-type": "application/json"}, content=b"[]")

    real_client = httpx.Client

    def patched_client(*args, **kwargs):
        kwargs["transport"] = httpx.MockTransport(handler)
        return real_client(*args, **kwargs)

    monkeypatch.setattr(mod.httpx, "Client", patched_client)
    res = default_http_fetch(TPEX_MOPS_OPENAPI_URL)
    assert res.status_code == 302
    assert res.redirect_url == "https://redirected.invalid/final"
    assert seen_urls == [TPEX_MOPS_OPENAPI_URL], "follow_redirects must stay False (never follow 302)"


def _roc_yyyymmdd(d: date) -> str:
    return f"{d.year - 1911:03d}{d.month:02d}{d.day:02d}"


def test_gap_detection_alerts_once_ignores_old_holidays_and_seed_history():
    # Pre-populate GCS with pre-launch seed_local/manual_prelaunch snapshots matching live bucket (12/04, 12/11, 12/12)
    store = FakeArchiveStore()
    for seed_day, mode in (
        (date(2026, 12, 4), "seed_local"),
        (date(2026, 12, 11), "manual_prelaunch"),
        (date(2026, 12, 12), "manual_prelaunch"),
    ):
        roc = _roc_yyyymmdd(seed_day)
        res = archive_mops_openapi_market(
            "twse",
            store=store,
            fetcher=lambda _u, r=roc: HttpFetchResult(200, "application/json", _twse_mops_fixture(r, r)),
            now_utc=datetime(seed_day.year, seed_day.month, seed_day.day, 14, 0, tzinfo=timezone.utc),
            holidays=frozenset(),
            capture_mode=mode,
        )
        assert res["status"] == "ok" and res["gaps"] == []

    # First scheduled run on 2026-12-22 must NOT trigger false gaps against pre-launch seed dates (12/07-12/10, 12/15-12/21)
    r_day1 = archive_mops_openapi_market(
        "twse",
        store=store,
        fetcher=lambda _u: HttpFetchResult(200, "application/json", _twse_mops_fixture("1151222", "1151222")),
        now_utc=datetime(2026, 12, 22, 16, 40, tzinfo=timezone.utc),
        holidays=frozenset(),
        capture_mode="scheduled",
    )
    assert r_day1["status"] == "ok" and r_day1["gaps"] == []
    # Manifest records top-level fields for schema-drift visibility
    m_day1 = json.loads(store.read_bytes(r_day1["manifest_path"]).decode("utf-8"))
    assert "出表日期" in m_day1["fields"] and "公司代號" in m_day1["fields"]

    # Scenario A: miss trading day 2026-12-23 -> 12/24 alerts ONCE, same-night retry STILL alerts,
    # next-day weekend unchanged & next trading day 12/25 do NOT re-alert 12/23!
    r_24 = archive_mops_openapi_market(
        "twse",
        store=store,
        fetcher=lambda _u: HttpFetchResult(200, "application/json", _twse_mops_fixture("1151224", "1151224")),
        now_utc=datetime(2026, 12, 24, 16, 40, tzinfo=timezone.utc),
        holidays=frozenset(),
        capture_mode="scheduled",
        run_date="2026-12-25",
    )
    assert r_24["gaps"] == ["2026-12-23"]

    # Same-night Scheduler retry (same TW run_date=2026-12-25) MUST keep reporting the same gap (never mask as ok)
    r_24_same_night_retry = archive_mops_openapi_market(
        "twse",
        store=store,
        fetcher=lambda _u: HttpFetchResult(200, "application/json", _twse_mops_fixture("1151224", "1151224")),
        now_utc=datetime(2026, 12, 24, 16, 41, tzinfo=timezone.utc),
        holidays=frozenset(),
        capture_mode="scheduled",
        run_date="2026-12-25",
    )
    assert r_24_same_night_retry["status"] == "unchanged"
    assert r_24_same_night_retry["gaps"] == ["2026-12-23"]

    # Next calendar day (e.g. weekend) with unchanged upstream snapshot MUST NOT re-alert
    r_24_next_day_unchanged = archive_mops_openapi_market(
        "twse",
        store=store,
        fetcher=lambda _u: HttpFetchResult(200, "application/json", _twse_mops_fixture("1151224", "1151224")),
        now_utc=datetime(2026, 12, 25, 16, 40, tzinfo=timezone.utc),
        holidays=frozenset(),
        capture_mode="scheduled",
        run_date="2026-12-26",
    )
    assert r_24_next_day_unchanged["status"] == "unchanged"
    assert r_24_next_day_unchanged["gaps"] == []

    # Next trading day 12/25 must NOT re-alert old 12/23 gap
    r_25 = archive_mops_openapi_market(
        "twse",
        store=store,
        fetcher=lambda _u: HttpFetchResult(200, "application/json", _twse_mops_fixture("1151225", "1151225")),
        now_utc=datetime(2026, 12, 26, 16, 40, tzinfo=timezone.utc),
        holidays=frozenset(),
        capture_mode="scheduled",
        run_date="2026-12-27",
    )
    assert r_25["status"] == "ok" and r_25["gaps"] == []

    # Long outage (>13d) must clamp gap scan to [curr - 13, curr) so holidays outside Worker's 14d KV window never false-alert (kills M6b)
    long_outage_gaps = detect_recent_trading_day_gaps(
        "2026-12-31",
        "2027-01-15",
        holidays=frozenset(),  # 2027-01-01 already aged out of 14d KV window on run_date=2027-01-16
    )
    assert "2027-01-01" not in long_outage_gaps, "13-day clamp must exclude 2027-01-01 when curr=2027-01-15"
    assert long_outage_gaps[0] == "2027-01-04"

    # Scenario B: holiday 2027-01-01 ages >14 days past Worker's 14-day KV holiday lookback window -> 0 false gaps
    store_b = FakeArchiveStore()
    all_holidays = {"2027-01-01"}
    day = date(2026, 12, 28)
    while day <= date(2027, 1, 22):
        if day.weekday() < 5 and day.isoformat() not in all_holidays:
            # Emulate Worker's 14-day rolling holiday window: 2027-01-01 drops out starting 2027-01-16
            visible_holidays = frozenset(
                h for h in all_holidays if 0 <= (day - date.fromisoformat(h)).days <= 14
            )
            roc = _roc_yyyymmdd(day)
            res = archive_mops_openapi_market(
                "twse",
                store=store_b,
                fetcher=lambda _u, r=roc: HttpFetchResult(200, "application/json", _twse_mops_fixture(r, r)),
                now_utc=datetime(day.year, day.month, day.day, 16, 40, tzinfo=timezone.utc),
                holidays=visible_holidays,
                capture_mode="scheduled",
            )
            assert res["gaps"] == [], f"Unexpected gap on {day}: {res['gaps']}"
        day += timedelta(days=1)


def test_gap_retry_with_new_run_id_stays_error_then_clears_next_day_and_weekend():
    store = FakeArchiveStore()

    def make_fetcher(snap_roc: str, div_roc: str):
        def _fetch(url: str) -> HttpFetchResult:
            if url == TWSE_MOPS_OPENAPI_URL:
                return HttpFetchResult(200, "application/json", _twse_mops_fixture(snap_roc, snap_roc))
            if url == TPEX_MOPS_OPENAPI_URL:
                return HttpFetchResult(200, "application/json", _tpex_mops_fixture(snap_roc, snap_roc))
            return HttpFetchResult(200, "text/csv", _dividend_csv_fixture(div_roc))
        return _fetch

    # Day 1 (run_date 12/23, snap 12/22) succeeds
    r_day1 = run_mops_openapi_daily_archive(
        run_id="mops-openapi-archive-2026-12-23-aaaa1111",
        run_date="2026-12-23",
        holidays=[],
        store=store,
        fetcher=make_fetcher("1151222", "1151222"),
        now_utc=datetime(2026, 12, 22, 16, 40, tzinfo=timezone.utc),
    )
    assert r_day1["status"] == "ok" and r_day1["gaps"] == []

    # 12/23 missed -> 12/25 00:40 TW (run_date 12/25, snap 12/24) reports error with gap:twse/tpex:2026-12-23
    r_gap_1 = run_mops_openapi_daily_archive(
        run_id="mops-openapi-archive-2026-12-25-aaaa2222",
        run_date="2026-12-25",
        holidays=[],
        store=store,
        fetcher=make_fetcher("1151224", "1151224"),
        now_utc=datetime(2026, 12, 24, 16, 40, tzinfo=timezone.utc),
    )
    assert r_gap_1["status"] == "error"
    assert "gap:twse:2026-12-23" in r_gap_1["gaps"]
    assert "gap:tpex:2026-12-23" in r_gap_1["gaps"]

    # Cloud Scheduler retries 30s later with a NEW run_id on the SAME run_date=2026-12-25 -> MUST stay error!
    r_gap_retry = run_mops_openapi_daily_archive(
        run_id="mops-openapi-archive-2026-12-25-bbbb3333",
        run_date="2026-12-25",
        holidays=[],
        store=store,
        fetcher=make_fetcher("1151224", "1151224"),
        now_utc=datetime(2026, 12, 24, 16, 41, tzinfo=timezone.utc),
    )
    assert r_gap_retry["status"] == "error"
    assert "gap:twse:2026-12-23" in r_gap_retry["gaps"]
    assert "gap:tpex:2026-12-23" in r_gap_retry["gaps"]

    # Next day (Saturday 12/26, MOPS unchanged still snap 12/24, dividend target Friday 12/25) -> MUST return ok with 0 gaps!
    r_sat_unchanged = run_mops_openapi_daily_archive(
        run_id="mops-openapi-archive-2026-12-26-cccc4444",
        run_date="2026-12-26",
        holidays=[],
        store=store,
        fetcher=make_fetcher("1151224", "1151225"),
        now_utc=datetime(2026, 12, 25, 16, 40, tzinfo=timezone.utc),
    )
    assert r_sat_unchanged["status"] == "ok" and r_sat_unchanged["gaps"] == []

    # Sunday 12/27 (weekend: MOPS still unchanged snap 12/24, dividend target Saturday 12/26 skipped) -> MUST return ok with 0 gaps!
    r_sun_unchanged = run_mops_openapi_daily_archive(
        run_id="mops-openapi-archive-2026-12-27-dddd5555",
        run_date="2026-12-27",
        holidays=[],
        store=store,
        fetcher=make_fetcher("1151224", "1151225"),
        now_utc=datetime(2026, 12, 26, 16, 40, tzinfo=timezone.utc),
    )
    assert r_sun_unchanged["status"] == "ok" and r_sun_unchanged["gaps"] == []
    assert r_sun_unchanged["mops_openapi"]["twse"]["status"] == "unchanged"
    assert r_sun_unchanged["mopsfin_dividend"]["twse"]["status"] == "skipped:non_trading_day"


def test_gap_detection_manifest_reads_are_constant_o1_regardless_of_history_size():
    class CountingStore(FakeArchiveStore):
        def __init__(self):
            super().__init__()
            self.read_count = 0

        def read_bytes(self, path: str) -> bytes:
            self.read_count += 1
            return super().read_bytes(path)

    store = CountingStore()
    # Seed 60 consecutive historical scheduled daily snapshots
    day = date(2026, 10, 1)
    for _ in range(60):
        roc = _roc_yyyymmdd(day)
        run_day = (day + timedelta(days=1)).isoformat()
        res = archive_mops_openapi_market(
            "twse",
            store=store,
            fetcher=lambda _u, r=roc: HttpFetchResult(200, "application/json", _twse_mops_fixture(r, r)),
            now_utc=datetime(day.year, day.month, day.day, 16, 40, tzinfo=timezone.utc),
            holidays=frozenset(),
            capture_mode="scheduled",
            run_date=run_day,
        )
        assert res["status"] == "ok"
        day += timedelta(days=1)

    # Reset counter and run Day 61: must read O(1) manifests (<= 2 reads: 1 for gap prev + 1 for latest_sha)
    store.read_count = 0
    roc_61 = _roc_yyyymmdd(day)
    res_61 = archive_mops_openapi_market(
        "twse",
        store=store,
        fetcher=lambda _u, r=roc_61: HttpFetchResult(200, "application/json", _twse_mops_fixture(r, r)),
        now_utc=datetime(day.year, day.month, day.day, 16, 40, tzinfo=timezone.utc),
        holidays=frozenset(),
        capture_mode="scheduled",
        run_date=(day + timedelta(days=1)).isoformat(),
    )
    assert res_61["status"] == "ok" and res_61["gaps"] == []
    assert store.read_count <= 2, f"expected O(1) manifest reads (<=2) with 60 historical days, got {store.read_count}"


def test_dividend_retry_after_header_changed_manifest_stays_error_with_zero_extra_http():
    store = FakeArchiveStore()
    dividend_http_calls: list[str] = []

    def mutated_header_csv(roc_date: str) -> bytes:
        base = _dividend_csv_fixture(roc_date).decode("utf-8-sig")
        lines = base.splitlines()
        lines[0] = lines[0] + ",額外未預期欄位"
        lines[1:] = [line + ",x" for line in lines[1:]]
        return ("\n".join(lines) + "\n").encode("utf-8-sig")

    def fetcher(url: str) -> HttpFetchResult:
        if url == TWSE_MOPS_OPENAPI_URL:
            return HttpFetchResult(200, "application/json", _twse_mops_fixture("1151215", "1151214"))
        if url == TPEX_MOPS_OPENAPI_URL:
            return HttpFetchResult(200, "application/json", _tpex_mops_fixture("1151215", "1151214"))
        dividend_http_calls.append(url)
        if url == TPEX_MOPSFIN_DIVIDEND_URL:
            return HttpFetchResult(200, "text/csv", mutated_header_csv("1151215"))
        return HttpFetchResult(200, "text/csv", _dividend_csv_fixture("1151215"))

    # First run writes raw + manifest with status="error:header_changed" (TPEx has pinned header) and attempt marker
    r1 = run_mops_openapi_daily_archive(
        run_id="mops-openapi-archive-2026-12-16-cccc1111",
        run_date="2026-12-16",
        holidays=[],
        store=store,
        fetcher=fetcher,
        now_utc=datetime(2026, 12, 15, 16, 40, tzinfo=timezone.utc),
    )
    assert r1["status"] == "error"
    assert r1["mopsfin_dividend"]["tpex"]["status"] == "error:header_changed"
    assert r1["mopsfin_dividend"]["tpex"]["manifest_path"] is not None
    assert len(dividend_http_calls) == 2

    # Retry with NEW run_id sees the error:header_changed manifest -> MUST NOT treat it as success (kills M7b)
    r2 = run_mops_openapi_daily_archive(
        run_id="mops-openapi-archive-2026-12-16-dddd2222",
        run_date="2026-12-16",
        holidays=[],
        store=store,
        fetcher=fetcher,
        now_utc=datetime(2026, 12, 15, 16, 45, tzinfo=timezone.utc),
    )
    assert r2["status"] == "error"
    assert r2["mopsfin_dividend"]["tpex"]["status"] == "error:prior_attempt_failed"
    assert r2["mopsfin_dividend"]["twse"]["status"] == "skipped:already_attempted"
    assert len(dividend_http_calls) == 2, "retry after error:header_changed must issue 0 extra HTTP requests"


def test_dividend_retry_with_new_run_id_after_failure_stays_error_with_zero_extra_http():
    store = FakeArchiveStore()
    dividend_http_calls: list[str] = []

    def fetcher(url: str) -> HttpFetchResult:
        if url == TWSE_MOPS_OPENAPI_URL:
            return HttpFetchResult(200, "application/json", _twse_mops_fixture("1151215", "1151214"))
        if url == TPEX_MOPS_OPENAPI_URL:
            return HttpFetchResult(200, "application/json", _tpex_mops_fixture("1151215", "1151214"))
        dividend_http_calls.append(url)
        if url == TWSE_MOPSFIN_DIVIDEND_URL:
            raise TimeoutError("mopsfin timed out")
        return HttpFetchResult(200, "text/csv", _dividend_csv_fixture("1151215"))

    # First attempt fails on TWSE dividend fetch -> overall_status == error
    r1 = run_mops_openapi_daily_archive(
        run_id="mops-openapi-archive-2026-12-16-aaaa1111",
        run_date="2026-12-16",
        holidays=[],
        store=store,
        fetcher=fetcher,
        now_utc=datetime(2026, 12, 15, 16, 40, tzinfo=timezone.utc),
    )
    assert r1["status"] == "error"
    assert r1["mopsfin_dividend"]["twse"]["status"] == "error:fetch_failed:TimeoutError"
    assert r1["mopsfin_dividend"]["tpex"]["status"] == "ok"
    assert len(dividend_http_calls) == 2

    # Scheduler retry arrives with a NEW run_id -> MUST stay error (never mask as ok) and issue 0 extra dividend HTTP calls!
    r2 = run_mops_openapi_daily_archive(
        run_id="mops-openapi-archive-2026-12-16-bbbb2222",
        run_date="2026-12-16",
        holidays=[],
        store=store,
        fetcher=fetcher,
        now_utc=datetime(2026, 12, 15, 16, 45, tzinfo=timezone.utc),
    )
    assert r2["status"] == "error"
    assert r2["mopsfin_dividend"]["twse"]["status"] == "error:prior_attempt_failed"
    assert r2["mopsfin_dividend"]["tpex"]["status"] == "skipped:already_attempted"
    assert len(dividend_http_calls) == 2, "retry must never issue extra HTTP requests to mopsfin"


def test_gcs_archive_store_enforces_if_generation_match_zero_and_maps_precondition_failed():
    from google.api_core.exceptions import PreconditionFailed
    from services.mops_openapi_archive import GcsArchiveStore

    upload_calls: list[dict[str, object]] = []
    written: set[str] = set()

    class FakeBlob:
        def __init__(self, name: str):
            self.name = name

        def upload_from_string(self, data: bytes, *, content_type: str, if_generation_match: int | None = None):
            upload_calls.append({
                "name": self.name,
                "data": data,
                "content_type": content_type,
                "if_generation_match": if_generation_match,
            })
            if if_generation_match == 0 and self.name in written:
                raise PreconditionFailed("At least one of the pre-conditions you specified did not hold.")
            written.add(self.name)

    class FakeBucket:
        def blob(self, path: str) -> FakeBlob:
            return FakeBlob(path)

    class FakeClient:
        def bucket(self, name: str) -> FakeBucket:
            assert name == "unit-test-archive-bucket"
            return FakeBucket()

    gcs = GcsArchiveStore(bucket_name="unit-test-archive-bucket", client=FakeClient())
    gcs.write_once("mops_openapi/raw/twse/2026-12-16/a.json.gz", b"payload", content_type="application/gzip")
    assert len(upload_calls) == 1
    assert upload_calls[0]["if_generation_match"] == 0
    assert upload_calls[0]["content_type"] == "application/gzip"

    with pytest.raises(ObjectAlreadyExistsError):
        gcs.write_once("mops_openapi/raw/twse/2026-12-16/a.json.gz", b"payload2", content_type="application/gzip")


def test_mops_openapi_non_200_valid_json_array_fails_with_zero_writes():
    store = FakeArchiveStore()
    valid_twse_body = _twse_mops_fixture("1151215", "1151214")
    res = archive_mops_openapi_market(
        "twse",
        store=store,
        fetcher=lambda _u: HttpFetchResult(500, "application/json", valid_twse_body),
        now_utc=datetime(2026, 12, 15, 16, 40, tzinfo=timezone.utc),
        holidays=frozenset(),
    )
    assert res["status"] == "error:http_500"
    assert store.list_paths("mops_openapi/raw/") == [], "HTTP 500 must perform 0 store writes even with valid JSON body"


