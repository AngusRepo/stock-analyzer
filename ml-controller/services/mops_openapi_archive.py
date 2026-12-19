"""Daily write-once GCS archive for official TWSE/TPEx MOPS OpenAPI material information
(board#617) and mopsfin dividend CSVs (board#595 merged per Wei 12/14 AQ).

Only the 4 hardcoded official open-data URLs are permitted; mops.twse.com.tw and
mopsov.twse.com.tw are unconditionally blocked before any HTTP call. Raw bytes are
preserved untouched (gzipped, if_generation_match=0) with mandatory OGDL v1
attribution in every manifest and derived Parquet metadata.
"""
from __future__ import annotations

import csv
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
import gzip
import hashlib
import io
import json
import logging
import os
from typing import Any, Callable, Protocol
from urllib.parse import urlparse

import httpx

from services.official_market_events import roc_to_iso

logger = logging.getLogger(__name__)

MOPS_OPENAPI_SCHEMA_VERSION = "mops-openapi-archive-v1"
MOPSFIN_DIVIDEND_SCHEMA_VERSION = "mopsfin-dividend-archive-v1"

TWSE_MOPS_OPENAPI_URL = "https://openapi.twse.com.tw/v1/opendata/t187ap04_L"
TPEX_MOPS_OPENAPI_URL = "https://www.tpex.org.tw/openapi/v1/mopsfin_t187ap04_O"
TWSE_MOPSFIN_DIVIDEND_URL = "https://mopsfin.twse.com.tw/opendata/t187ap45_L.csv"
TPEX_MOPSFIN_DIVIDEND_URL = "https://mopsfin.twse.com.tw/opendata/t187ap45_O.csv"

MOPS_OPENAPI_URLS: dict[str, str] = {
    "twse": TWSE_MOPS_OPENAPI_URL,
    "tpex": TPEX_MOPS_OPENAPI_URL,
}

MOPSFIN_DIVIDEND_URLS: dict[str, str] = {
    "twse": TWSE_MOPSFIN_DIVIDEND_URL,
    "tpex": TPEX_MOPSFIN_DIVIDEND_URL,
}

# Security boundary (design D2 & #595 §2.1): exact URL allowlist, never host-level.
ALLOWED_ARCHIVE_URLS: frozenset[str] = frozenset({
    TWSE_MOPS_OPENAPI_URL,
    TPEX_MOPS_OPENAPI_URL,
    TWSE_MOPSFIN_DIVIDEND_URL,
    TPEX_MOPSFIN_DIVIDEND_URL,
})

FORBIDDEN_HOSTS: frozenset[str] = frozenset({
    "mops.twse.com.tw",
    "mopsov.twse.com.tw",
})

GENERIC_USER_AGENT = "Mozilla/5.0 (compatible; OpenDataArchive/1.0)"
DEFAULT_BUCKET_ENV = "MOPS_ARCHIVE_GCS_BUCKET"
DEFAULT_GAP_WINDOW_DAYS = 13
TW_TZ = timezone(timedelta(hours=8))
MOPS_OPENAPI_PREFIX = "mops_openapi"
MOPSFIN_DIVIDEND_PREFIX = "mopsfin_dividend"

# design D8 (OGDL v1 mandatory attribution — verbatim 3 lines)
MOPS_OPENAPI_ATTRIBUTION = (
    "金融監督管理委員會證券期貨局 2026 上市公司每日重大訊息（data.gov.tw 18415）、上櫃公司每日重大訊息（data.gov.tw 18418）\n"
    "此開放資料依政府資料開放授權條款 (Open Government Data License) 進行公眾釋出，使用者於遵守本條款各項規定之前提下，得利用之。\n"
    "政府資料開放授權條款： https://data.gov.tw/license"
)

# board#595 §2.4 (OGDL v1 mandatory attribution — verbatim 3 lines)
MOPSFIN_DIVIDEND_ATTRIBUTION = (
    "金融監督管理委員會證券期貨局 2026 上市公司股利分派情形（data.gov.tw 31612）、上櫃股利分派情形（data.gov.tw 58285）\n"
    "此開放資料依政府資料開放授權條款 (Open Government Data License) 進行公眾釋出，使用者於遵守本條款各項規定之前提下，得利用之。\n"
    "政府資料開放授權條款： https://data.gov.tw/license"
)

TWSE_MOPS_REQUIRED_BASE = (
    "出表日期",
    "發言日期",
    "發言時間",
    "公司代號",
    "公司名稱",
    "符合條款",
    "事實發生日",
    "說明",
)

TPEX_MOPS_REQUIRED_FIELDS = (
    "Date",
    "發言日期",
    "發言時間",
    "SecuritiesCompanyCode",
    "CompanyName",
    "主旨",
    "符合條款",
    "事實發生日",
    "說明",
)

MOPSFIN_DIVIDEND_REQUIRED_COLUMNS: tuple[str, ...] = (
    "出表日期",
    "公司代號",
    "公司名稱",
    "決議（擬議）進度",
    "股利年度",
    "董事會（擬議）股利分派日",
    "股東會日期",
    "股東配發-盈餘分配之現金股利(元/股)",
    "股東配發-盈餘轉增資配股(元/股)",
)

# Verified 12/13 probe-595 (20261213T154741Z.csv, 24 columns)
TPEX_MOPSFIN_DIVIDEND_EXPECTED_HEADER: tuple[str, ...] = (
    "出表日期",
    "公司代號",
    "公司名稱",
    "決議（擬議）進度",
    "股利年度",
    "股利所屬年(季)度",
    "股利所屬期間",
    "期別",
    "董事會（擬議）股利分派日",
    "股東會日期",
    "期初未分配盈餘/待彌補虧損(元)",
    "本期淨利(淨損)(元)",
    "可分配盈餘(元)",
    "分配後期末未分配盈餘(元)",
    "股東配發-盈餘分配之現金股利(元/股)",
    "股東配發-法定盈餘公積發放之現金(元/股)",
    "股東配發-資本公積發放之現金(元/股)",
    "股東配發-股東配發之現金(股利)總金額(元)",
    "股東配發-盈餘轉增資配股(元/股)",
    "股東配發-法定盈餘公積轉增資配股(元/股)",
    "股東配發-資本公積轉增資配股(元/股)",
    "股東配發-股東配股總股數(股)",
    "摘錄公司章程-股利分派部分",
    "備註",
)

# TWSE L CSV has not been live-captured yet (CR S1): pin after first capture.
TWSE_MOPSFIN_DIVIDEND_EXPECTED_HEADER: tuple[str, ...] | None = None


class MopsArchiveUrlNotAllowed(ValueError):
    """Raised before any HTTP call when a URL is forbidden or outside the allowlist."""


class ObjectAlreadyExistsError(FileExistsError):
    """Raised by write-once storage when the destination object already exists."""


@dataclass(frozen=True)
class HttpFetchResult:
    status_code: int
    content_type: str
    body: bytes
    redirect_url: str | None = None
    last_modified: str | None = None


HttpFetcher = Callable[[str], HttpFetchResult]


class ArchiveStore(Protocol):
    def exists(self, path: str) -> bool: ...
    def read_bytes(self, path: str) -> bytes: ...
    def list_paths(self, prefix: str) -> list[str]: ...
    def write_once(self, path: str, data: bytes, *, content_type: str) -> None: ...


class GcsArchiveStore:
    """Write-once GCS store backed by MOPS_ARCHIVE_GCS_BUCKET (if_generation_match=0)."""

    def __init__(self, bucket_name: str | None = None, client: Any = None):
        resolved = (bucket_name or os.environ.get(DEFAULT_BUCKET_ENV, "")).strip()
        if not resolved:
            raise RuntimeError(f"mops_archive_env_missing:{DEFAULT_BUCKET_ENV}")
        self._bucket_name = resolved
        self._client = client

    def _bucket(self):
        if self._client is None:
            from google.cloud import storage
            self._client = storage.Client()
        return self._client.bucket(self._bucket_name)

    def exists(self, path: str) -> bool:
        return bool(self._bucket().blob(path).exists())

    def read_bytes(self, path: str) -> bytes:
        return bytes(self._bucket().blob(path).download_as_bytes())

    def list_paths(self, prefix: str) -> list[str]:
        return sorted(blob.name for blob in self._bucket().list_blobs(prefix=prefix))

    def write_once(self, path: str, data: bytes, *, content_type: str) -> None:
        from google.api_core.exceptions import PreconditionFailed

        blob = self._bucket().blob(path)
        try:
            blob.upload_from_string(data, content_type=content_type, if_generation_match=0)
        except PreconditionFailed as exc:
            raise ObjectAlreadyExistsError(f"object_exists:{path}") from exc


def validate_archive_url(url: str) -> str:
    """Enforce exact URL allowlist and explicit mops/mopsov host rejection before HTTP."""
    parsed = urlparse(str(url or "").strip())
    host = (parsed.hostname or "").lower()
    if host in FORBIDDEN_HOSTS or host.endswith(".mops.twse.com.tw") or host.endswith(".mopsov.twse.com.tw"):
        raise MopsArchiveUrlNotAllowed(f"mops_openapi_url_not_allowed:forbidden_host:{host}")
    if url not in ALLOWED_ARCHIVE_URLS:
        raise MopsArchiveUrlNotAllowed(f"mops_openapi_url_not_allowed:{url}")
    return url


def default_http_fetch(url: str, *, timeout_seconds: float = 30.0) -> HttpFetchResult:
    """Fetch one allowlisted URL with redirects disabled and generic User-Agent."""
    checked = validate_archive_url(url)
    with httpx.Client(
        follow_redirects=False,
        timeout=httpx.Timeout(timeout_seconds),
        headers={"User-Agent": GENERIC_USER_AGENT},
    ) as client:
        resp = client.get(checked)
    redirect_url = resp.headers.get("location") if 300 <= resp.status_code < 400 else None
    return HttpFetchResult(
        status_code=int(resp.status_code),
        content_type=str(resp.headers.get("content-type") or ""),
        body=bytes(resp.content),
        redirect_url=redirect_url,
        last_modified=resp.headers.get("last-modified"),
    )


def _sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _gzip_bytes(data: bytes) -> bytes:
    buf = io.BytesIO()
    with gzip.GzipFile(fileobj=buf, mode="wb", mtime=0) as gz:
        gz.write(data)
    return buf.getvalue()


def _json_bytes(obj: Any) -> bytes:
    return (json.dumps(obj, ensure_ascii=False, indent=2, sort_keys=False) + "\n").encode("utf-8")


def _captured_at_stamp(now_utc: datetime) -> str:
    return now_utc.astimezone(timezone.utc).strftime("%Y-%m-%dT%H%M%SZ")


def _source_sha() -> str:
    return (
        os.environ.get("STOCKVISION_SOURCE_SHA")
        or os.environ.get("SOURCE_SHA")
        or os.environ.get("K_REVISION")
        or "unknown"
    ).strip()


def normalize_published_time(value: Any) -> str:
    """Pad ROC HHMMSS strings like '70004' -> '070004', '90620' -> '090620'."""
    digits = "".join(ch for ch in str(value or "").strip() if ch.isdigit())
    if not digits:
        return ""
    return digits.zfill(6)



_NORMALIZE_STATUS = {
    "body_not_array": "error:body_not_array",
    "empty": "error:empty",
    "row_not_object": "error:row_not_object",
    "schema_missing": "error:schema_missing:see_server_log",
    "unsupported_market": "error:unsupported_market",
    "invalid_snapshot_date": "error:invalid_snapshot_date",
}


def _normalize_status(exc: ValueError) -> str:
    """Map normalize_mops_rows ValueError codes to constant statuses (no remote payload text in responses)."""
    return _NORMALIZE_STATUS.get(str(exc).split(":", 1)[0], "error:normalize_failed")


def normalize_mops_rows(market: str, payload: Any) -> tuple[list[dict[str, Any]], dict[str, int], dict[str, int]]:
    """Validate and normalize TWSE/TPEx MOPS OpenAPI JSON rows into unified schema."""
    if not isinstance(payload, list):
        raise ValueError("body_not_array")
    if len(payload) == 0:
        raise ValueError("empty")

    normalized: list[dict[str, Any]] = []
    snapshot_dates: dict[str, int] = {}
    published_dates: dict[str, int] = {}

    for idx, row in enumerate(payload):
        if not isinstance(row, dict):
            raise ValueError(f"row_not_object:{idx}")
        if market == "twse":
            missing = [k for k in TWSE_MOPS_REQUIRED_BASE if k not in row]
            has_title = ("主旨 " in row) or ("主旨" in row)
            if not has_title:
                missing.append("主旨")
            if missing:
                raise ValueError("schema_missing:" + "|".join(missing))
            raw_snap = str(row.get("出表日期") or "").strip()
            raw_pub = str(row.get("發言日期") or "").strip()
            raw_fact = str(row.get("事實發生日") or "").strip()
            title = str(row["主旨 "] if "主旨 " in row else row["主旨"]).strip()
            symbol = str(row.get("公司代號") or "").strip()
            company = str(row.get("公司名稱") or "").strip()
        elif market == "tpex":
            missing = [k for k in TPEX_MOPS_REQUIRED_FIELDS if k not in row]
            if missing:
                raise ValueError("schema_missing:" + "|".join(missing))
            raw_snap = str(row.get("Date") or "").strip()
            raw_pub = str(row.get("發言日期") or "").strip()
            raw_fact = str(row.get("事實發生日") or "").strip()
            title = str(row.get("主旨") or "").strip()
            symbol = str(row.get("SecuritiesCompanyCode") or "").strip()
            company = str(row.get("CompanyName") or "").strip()
        else:
            raise ValueError(f"unsupported_market:{market}")

        snap_iso = roc_to_iso(raw_snap)
        if not snap_iso:
            raise ValueError(f"invalid_snapshot_date:{raw_snap}")
        pub_iso = roc_to_iso(raw_pub) or raw_pub
        fact_iso = roc_to_iso(raw_fact) or raw_fact
        pub_time = normalize_published_time(row.get("發言時間"))

        snapshot_dates[snap_iso] = snapshot_dates.get(snap_iso, 0) + 1
        published_dates[pub_iso] = published_dates.get(pub_iso, 0) + 1
        normalized.append({
            "market": market,
            "published_date": pub_iso,
            "published_time": pub_time,
            "snapshot_date": snap_iso,
            "symbol": symbol,
            "company": company,
            "title": title,
            "clause": str(row.get("符合條款") or "").strip(),
            "fact_date": fact_iso,
            "body": str(row.get("說明") or "").strip(),
        })
    return normalized, snapshot_dates, published_dates


def is_taiwan_trading_day(day: date, holidays: set[str] | frozenset[str]) -> bool:
    """Mon–Fri and not in KV holiday:YYYY-MM-DD set."""
    if day.weekday() >= 5:
        return False
    return day.isoformat() not in holidays


def detect_trading_day_gaps(
    archived_dates: list[str] | set[str],
    holidays: set[str] | frozenset[str],
) -> list[str]:
    """Return missing trading days strictly between consecutive archived snapshot dates."""
    valid = sorted({d for d in archived_dates if isinstance(d, str) and len(d) == 10})
    if len(valid) < 2:
        return []
    gaps: list[str] = []
    for prev_s, curr_s in zip(valid, valid[1:]):
        prev_d = date.fromisoformat(prev_s)
        curr_d = date.fromisoformat(curr_s)
        cursor = prev_d + timedelta(days=1)
        while cursor < curr_d:
            if is_taiwan_trading_day(cursor, holidays):
                gaps.append(cursor.isoformat())
            cursor += timedelta(days=1)
    return gaps


def _manifest_tw_run_date(doc: dict[str, Any]) -> str | None:
    raw_run_date = doc.get("run_date")
    if isinstance(raw_run_date, str) and len(raw_run_date) == 10:
        try:
            date.fromisoformat(raw_run_date)
            return raw_run_date
        except ValueError:
            pass
    raw_ts = doc.get("captured_at_utc")
    if not isinstance(raw_ts, str) or not raw_ts.strip():
        return None
    ts = raw_ts.strip()
    try:
        dt = datetime.strptime(ts, "%Y%m%dT%H%M%SZ").replace(tzinfo=timezone.utc)
    except ValueError:
        try:
            dt = datetime.fromisoformat(ts.replace("Z", "+00:00"))
        except ValueError:
            return None
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(TW_TZ).date().isoformat()


def detect_recent_trading_day_gaps(
    prev_scheduled_date: str | None,
    current_snapshot_date: str,
    holidays: set[str] | frozenset[str],
    *,
    window_days: int = DEFAULT_GAP_WINDOW_DAYS,
    already_archived_prior_day: bool = False,
) -> list[str]:
    """Check only the newly closed interval (prev_scheduled_date, current_snapshot_date),
    clamped to [current_snapshot_date - window_days, current_snapshot_date).

    Prevents: (1) an already-reported gap re-alerting forever on subsequent days,
    (2) holidays older than the Worker's 14-day KV holiday lookback window becoming false gaps,
    (3) pre-launch seed/manual snapshots triggering Day-1 permanent gap errors,
    (4) same-run-date Scheduler retries masking a detected gap as ok.
    """
    if already_archived_prior_day or not prev_scheduled_date:
        return []
    if prev_scheduled_date >= current_snapshot_date:
        return []

    prev_d = date.fromisoformat(prev_scheduled_date)
    curr_d = date.fromisoformat(current_snapshot_date)
    cursor = prev_d + timedelta(days=1)
    if window_days >= 0:
        window_floor = curr_d - timedelta(days=window_days)
        if cursor < window_floor:
            cursor = window_floor

    gaps: list[str] = []
    while cursor < curr_d:
        if is_taiwan_trading_day(cursor, holidays):
            gaps.append(cursor.isoformat())
        cursor += timedelta(days=1)
    return gaps


def _latest_manifest_sha(store: ArchiveStore, raw_prefix: str) -> str | None:
    manifests = [p for p in store.list_paths(raw_prefix) if p.endswith(".manifest.json")]
    for path in reversed(manifests):
        try:
            doc = json.loads(store.read_bytes(path).decode("utf-8"))
        except Exception:
            continue
        if doc.get("status") in ("ok", "unchanged") and isinstance(doc.get("sha256"), str):
            return doc["sha256"]
    return None


def _latest_prior_scheduled_snapshot(
    store: ArchiveStore,
    market: str,
    *,
    current_snapshot_date: str,
    current_run_date: str,
) -> tuple[str | None, bool]:
    """Reverse-scan sorted manifest paths in O(1) reads to locate the latest scheduled ok/unchanged
    snapshot recorded on an earlier TW run_date (< current_run_date).

    Returns (prev_snapshot_date, already_archived_on_earlier_run_date).
    """
    prefix = f"{MOPS_OPENAPI_PREFIX}/raw/{market}/"
    for path in reversed(store.list_paths(prefix)):
        if not path.endswith(".manifest.json"):
            continue
        parts = path[len(prefix):].split("/")
        if len(parts) < 2 or len(parts[0]) != 10:
            continue
        snap_date = parts[0]
        if snap_date > current_snapshot_date:
            continue
        try:
            date.fromisoformat(snap_date)
        except ValueError:
            continue
        try:
            doc = json.loads(store.read_bytes(path).decode("utf-8"))
        except Exception:
            continue
        if doc.get("capture_mode") != "scheduled":
            continue
        if doc.get("status") not in ("ok", "unchanged"):
            continue
        manifest_run_date = _manifest_tw_run_date(doc)
        if manifest_run_date is not None and manifest_run_date >= current_run_date:
            continue
        return (snap_date, snap_date == current_snapshot_date)
    return (None, False)


def _has_successful_dividend_manifest(
    store: ArchiveStore,
    market: str,
    min_snapshot_date: str,
) -> bool:
    prefix = f"{MOPSFIN_DIVIDEND_PREFIX}/raw/{market}/"
    for path in reversed(store.list_paths(prefix)):
        if not path.endswith(".manifest.json"):
            continue
        parts = path[len(prefix):].split("/")
        if len(parts) < 2 or len(parts[0]) != 10:
            continue
        if parts[0] < min_snapshot_date:
            continue
        try:
            doc = json.loads(store.read_bytes(path).decode("utf-8"))
        except Exception:
            continue
        if doc.get("status") in ("ok", "unchanged"):
            return True
    return False


def _previous_month(day: date) -> str:
    first_of_month = day.replace(day=1)
    prev_last = first_of_month - timedelta(days=1)
    return prev_last.strftime("%Y-%m")


def maybe_build_previous_month_parquet(
    store: ArchiveStore,
    *,
    run_date: date,
    captured_at_utc: str,
    source_sha: str,
) -> dict[str, Any]:
    """Build write-once parquet/<YYYY-MM>.parquet for the previous month if absent."""
    target_month = _previous_month(run_date)
    parquet_path = f"{MOPS_OPENAPI_PREFIX}/parquet/{target_month}.parquet"
    manifest_path = f"{MOPS_OPENAPI_PREFIX}/parquet/{target_month}.manifest.json"
    if store.exists(parquet_path):
        return {"status": "exists", "month": target_month, "path": parquet_path}

    seen_shas: set[str] = set()
    all_rows: list[dict[str, Any]] = []
    source_files: list[str] = []

    for market in ("twse", "tpex"):
        prefix = f"{MOPS_OPENAPI_PREFIX}/raw/{market}/{target_month}-"
        for path in store.list_paths(prefix):
            if not path.endswith(".json.gz"):
                continue
            raw_bytes = gzip.decompress(store.read_bytes(path))
            digest = _sha256(raw_bytes)
            if digest in seen_shas:
                continue
            seen_shas.add(digest)
            payload = json.loads(raw_bytes.decode("utf-8"))
            rows, _, _ = normalize_mops_rows(market, payload)
            all_rows.extend(rows)
            source_files.append(path)

    if not all_rows:
        return {"status": "skipped_no_raw", "month": target_month}

    import pyarrow as pa
    import pyarrow.parquet as pq

    schema = pa.schema(
        [
            ("market", pa.string()),
            ("published_date", pa.string()),
            ("published_time", pa.string()),
            ("snapshot_date", pa.string()),
            ("symbol", pa.string()),
            ("company", pa.string()),
            ("title", pa.string()),
            ("clause", pa.string()),
            ("fact_date", pa.string()),
            ("body", pa.string()),
        ],
        metadata={
            b"attribution": MOPS_OPENAPI_ATTRIBUTION.encode("utf-8"),
            b"processed": b"normalized",
            b"month": target_month.encode("utf-8"),
            b"schema_version": MOPS_OPENAPI_SCHEMA_VERSION.encode("utf-8"),
        },
    )
    table = pa.Table.from_pylist(all_rows, schema=schema)
    buf = io.BytesIO()
    pq.write_table(table, buf, compression="snappy")
    parquet_bytes = buf.getvalue()

    store.write_once(parquet_path, parquet_bytes, content_type="application/octet-stream")
    manifest = {
        "schema_version": MOPS_OPENAPI_SCHEMA_VERSION,
        "month": target_month,
        "processed": "normalized",
        "rows": len(all_rows),
        "bytes": len(parquet_bytes),
        "sha256": _sha256(parquet_bytes),
        "source_files": source_files,
        "captured_at_utc": captured_at_utc,
        "source_sha": source_sha,
        "attribution": MOPS_OPENAPI_ATTRIBUTION,
    }
    store.write_once(manifest_path, _json_bytes(manifest), content_type="application/json")
    return {"status": "written", "month": target_month, "rows": len(all_rows), "path": parquet_path}


def archive_mops_openapi_market(
    market: str,
    *,
    store: ArchiveStore,
    fetcher: HttpFetcher,
    now_utc: datetime,
    holidays: set[str] | frozenset[str],
    capture_mode: str = "scheduled",
    source_sha: str | None = None,
    url_override: str | None = None,
    gap_window_days: int = DEFAULT_GAP_WINDOW_DAYS,
    run_date: str | None = None,
) -> dict[str, Any]:
    """Fetch, validate, deduplicate, write-once archive, and gap-check one MOPS OpenAPI market."""
    url = validate_archive_url(url_override or MOPS_OPENAPI_URLS[market])
    captured_at_utc = _captured_at_stamp(now_utc)
    resolved_sha = source_sha or _source_sha()
    effective_run_date = run_date or now_utc.astimezone(TW_TZ).date().isoformat()

    try:
        res = fetcher(url)
    except MopsArchiveUrlNotAllowed:
        raise
    except Exception as exc:
        logger.warning("mops_openapi_archive fetch_failed (market=%s)", market, exc_info=True)
        return {"market": market, "status": f"error:fetch_failed:{type(exc).__name__}", "url": url, "error": "fetch_failed"}

    if 300 <= res.status_code < 400:
        return {"market": market, "status": "error:redirect", "url": url, "http_status": res.status_code, "redirect_url": res.redirect_url}
    if res.status_code != 200:
        return {"market": market, "status": f"error:http_{res.status_code}", "url": url, "http_status": res.status_code}
    if "json" not in res.content_type.lower():
        return {"market": market, "status": "error:content_type", "url": url, "content_type": res.content_type}

    try:
        payload = json.loads(res.body.decode("utf-8"))
    except Exception as exc:
        logger.warning("mops_openapi_archive invalid_json (market=%s)", market, exc_info=True)
        return {"market": market, "status": "error:invalid_json", "url": url, "error": "invalid_json"}

    try:
        rows, snapshot_dates, published_dates = normalize_mops_rows(market, payload)
    except ValueError as exc:
        logger.warning("mops_openapi_archive normalize (market=%s)", market, exc_info=True)
        return {"market": market, "status": _normalize_status(exc), "url": url, "error": "normalize_failed"}

    primary_snapshot_date = max(snapshot_dates.keys())
    prev_scheduled_date, already_archived_prior_day = (
        _latest_prior_scheduled_snapshot(
            store,
            market,
            current_snapshot_date=primary_snapshot_date,
            current_run_date=effective_run_date,
        )
        if capture_mode == "scheduled"
        else (None, False)
    )
    raw_sha = _sha256(res.body)
    latest_sha = _latest_manifest_sha(store, f"{MOPS_OPENAPI_PREFIX}/raw/{market}/")
    unchanged = (latest_sha is not None and latest_sha == raw_sha)

    raw_path = f"{MOPS_OPENAPI_PREFIX}/raw/{market}/{primary_snapshot_date}/{captured_at_utc}.json.gz"
    manifest_path = f"{MOPS_OPENAPI_PREFIX}/raw/{market}/{primary_snapshot_date}/{captured_at_utc}.manifest.json"
    status = "unchanged" if unchanged else "ok"
    fields = list(payload[0].keys()) if payload and isinstance(payload[0], dict) else []

    try:
        if not unchanged:
            store.write_once(raw_path, _gzip_bytes(res.body), content_type="application/gzip")
        manifest = {
            "schema_version": MOPS_OPENAPI_SCHEMA_VERSION,
            "market": market,
            "url": url,
            "http_status": res.status_code,
            "content_type": res.content_type,
            "bytes": len(res.body),
            "sha256": raw_sha,
            "rows": len(rows),
            "fields": fields,
            "snapshot_dates": snapshot_dates,
            "published_dates": published_dates,
            "captured_at_utc": captured_at_utc,
            "run_date": effective_run_date,
            "capture_mode": capture_mode,
            "source_sha": resolved_sha,
            "attribution": MOPS_OPENAPI_ATTRIBUTION,
            "status": status,
            "error": None,
        }
        store.write_once(manifest_path, _json_bytes(manifest), content_type="application/json")
    except ObjectAlreadyExistsError as exc:
        logger.warning("mops_openapi_archive object_exists (market=%s)", market, exc_info=True)
        return {"market": market, "status": "error:object_exists", "url": url, "error": "object_exists"}

    gaps = (
        detect_recent_trading_day_gaps(
            prev_scheduled_date,
            primary_snapshot_date,
            holidays,
            window_days=gap_window_days,
            already_archived_prior_day=already_archived_prior_day,
        )
        if capture_mode == "scheduled"
        else []
    )
    return {
        "market": market,
        "status": status,
        "url": url,
        "snapshot_date": primary_snapshot_date,
        "rows": len(rows),
        "sha256": raw_sha,
        "raw_path": None if unchanged else raw_path,
        "manifest_path": manifest_path,
        "gaps": gaps,
    }


def archive_mopsfin_dividend_market(
    market: str,
    *,
    target_date: date,
    run_id: str,
    store: ArchiveStore,
    fetcher: HttpFetcher,
    now_utc: datetime,
    holidays: set[str] | frozenset[str],
    capture_mode: str = "scheduled",
    source_sha: str | None = None,
    url_override: str | None = None,
) -> dict[str, Any]:
    """Daily once-per-trading-day write-once archive for mopsfin dividend CSV (#595)."""
    url = validate_archive_url(url_override or MOPSFIN_DIVIDEND_URLS[market])
    target_iso = target_date.isoformat()
    if not is_taiwan_trading_day(target_date, holidays):
        return {"market": market, "status": "skipped:non_trading_day", "target_date": target_iso}

    captured_at_utc = _captured_at_stamp(now_utc)
    resolved_sha = source_sha or _source_sha()

    # Write-once attempt marker BEFORE issuing HTTP request (#595 §2.2).
    attempt_path = f"{MOPSFIN_DIVIDEND_PREFIX}/attempts/{market}/{target_iso}.json"
    attempt_doc = {
        "schema_version": MOPSFIN_DIVIDEND_SCHEMA_VERSION,
        "market": market,
        "target_date": target_iso,
        "run_id": run_id,
        "captured_at_utc": captured_at_utc,
        "url": url,
    }
    try:
        store.write_once(attempt_path, _json_bytes(attempt_doc), content_type="application/json")
    except ObjectAlreadyExistsError:
        # Preserve once-per-day HTTP ceiling (0 HTTP calls), but do NOT mask a failed prior attempt as ok.
        if _has_successful_dividend_manifest(store, market, min_snapshot_date=target_iso):
            return {"market": market, "status": "skipped:already_attempted", "target_date": target_iso, "attempt_path": attempt_path}
        return {"market": market, "status": "error:prior_attempt_failed", "target_date": target_iso, "attempt_path": attempt_path}

    try:
        res = fetcher(url)
    except MopsArchiveUrlNotAllowed:
        raise
    except Exception as exc:
        logger.warning("mops_openapi_archive fetch_failed (market=%s)", market, exc_info=True)
        return {"market": market, "status": f"error:fetch_failed:{type(exc).__name__}", "url": url, "error": "fetch_failed", "attempt_path": attempt_path}

    if 300 <= res.status_code < 400:
        return {"market": market, "status": "error:redirect", "url": url, "http_status": res.status_code, "attempt_path": attempt_path}
    if res.status_code != 200:
        return {"market": market, "status": f"error:http_{res.status_code}", "url": url, "http_status": res.status_code, "attempt_path": attempt_path}
    if not res.content_type.lower().split(";")[0].strip().startswith("text/csv"):
        return {"market": market, "status": "error:content_type", "url": url, "content_type": res.content_type, "attempt_path": attempt_path}

    has_bom = res.body.startswith(b"\xef\xbb\xbf")
    encoding = "utf-8-sig" if has_bom else "utf-8"
    try:
        text = res.body.decode("utf-8-sig")
    except UnicodeDecodeError as exc:
        logger.warning("mops_openapi_archive invalid_utf8 (market=%s)", market, exc_info=True)
        return {"market": market, "status": "error:invalid_utf8", "url": url, "error": "invalid_utf8", "attempt_path": attempt_path}

    try:
        reader = csv.reader(io.StringIO(text))
        header = next(reader, None)
        if not header:
            return {"market": market, "status": "error:empty", "url": url, "attempt_path": attempt_path}
        columns = [col.strip() for col in header]
        data_rows = [row for row in reader if any(cell.strip() for cell in row)]
    except csv.Error as exc:
        logger.warning("mops_openapi_archive invalid_csv (market=%s)", market, exc_info=True)
        return {"market": market, "status": "error:invalid_csv", "url": url, "error": "invalid_csv", "attempt_path": attempt_path}

    if len(data_rows) == 0:
        return {"market": market, "status": "error:empty", "url": url, "attempt_path": attempt_path}

    missing_cols = [col for col in MOPSFIN_DIVIDEND_REQUIRED_COLUMNS if col not in columns]
    if missing_cols:
        return {"market": market, "status": "error:schema_missing:" + "|".join(missing_cols), "url": url, "columns": columns, "attempt_path": attempt_path}

    date_idx = columns.index("出表日期")
    snapshot_dates: dict[str, int] = {}
    for row in data_rows:
        raw_val = row[date_idx].strip() if date_idx < len(row) else ""
        iso = roc_to_iso(raw_val)
        if not iso:
            logger.warning("mopsfin_dividend invalid_snapshot_date (market=%s raw=%r)", market, raw_val)
            return {"market": market, "status": "error:invalid_snapshot_date", "url": url, "attempt_path": attempt_path}
        snapshot_dates[iso] = snapshot_dates.get(iso, 0) + 1

    if len(snapshot_dates) != 1:
        return {"market": market, "status": "error:multiple_snapshot_dates", "url": url, "snapshot_dates": snapshot_dates, "attempt_path": attempt_path}

    snap_iso = next(iter(snapshot_dates.keys()))
    if snap_iso < target_iso:
        return {"market": market, "status": "error:stale", "url": url, "snapshot_date": snap_iso, "target_date": target_iso, "attempt_path": attempt_path}

    expected_header = (
        TPEX_MOPSFIN_DIVIDEND_EXPECTED_HEADER
        if market == "tpex"
        else TWSE_MOPSFIN_DIVIDEND_EXPECTED_HEADER
    )
    header_pinned = expected_header is not None
    header_changed = header_pinned and tuple(columns) != expected_header

    raw_sha = _sha256(res.body)
    latest_sha = _latest_manifest_sha(store, f"{MOPSFIN_DIVIDEND_PREFIX}/raw/{market}/")
    unchanged = (not header_changed) and (latest_sha is not None and latest_sha == raw_sha)

    raw_path = f"{MOPSFIN_DIVIDEND_PREFIX}/raw/{market}/{snap_iso}/{captured_at_utc}.csv.gz"
    manifest_path = f"{MOPSFIN_DIVIDEND_PREFIX}/raw/{market}/{snap_iso}/{captured_at_utc}.manifest.json"
    status = "error:header_changed" if header_changed else ("unchanged" if unchanged else "ok")

    try:
        # Preserve raw bytes untouched even on header_changed (#595 §2.3).
        if not unchanged:
            store.write_once(raw_path, _gzip_bytes(res.body), content_type="application/gzip")
        manifest = {
            "schema_version": MOPSFIN_DIVIDEND_SCHEMA_VERSION,
            "market": market,
            "url": url,
            "http_status": res.status_code,
            "content_type": res.content_type,
            "last_modified": res.last_modified,
            "bytes": len(res.body),
            "sha256": raw_sha,
            "encoding": encoding,
            "bom": has_bom,
            "columns": columns,
            "header_pinned": header_pinned,
            "rows": len(data_rows),
            "snapshot_dates": snapshot_dates,
            "captured_at_utc": captured_at_utc,
            "capture_mode": capture_mode,
            "source_sha": resolved_sha,
            "attribution": MOPSFIN_DIVIDEND_ATTRIBUTION,
            "status": status,
            "error": "header_changed" if header_changed else None,
        }
        store.write_once(manifest_path, _json_bytes(manifest), content_type="application/json")
    except ObjectAlreadyExistsError as exc:
        logger.warning("mops_openapi_archive object_exists (market=%s)", market, exc_info=True)
        return {"market": market, "status": "error:object_exists", "url": url, "error": "object_exists", "attempt_path": attempt_path}

    return {
        "market": market,
        "status": status,
        "url": url,
        "snapshot_date": snap_iso,
        "rows": len(data_rows),
        "sha256": raw_sha,
        "header_pinned": header_pinned,
        "raw_path": None if unchanged else raw_path,
        "manifest_path": manifest_path,
        "attempt_path": attempt_path,
    }


def run_mops_openapi_daily_archive(
    *,
    run_id: str,
    run_date: str,
    holidays: list[str] | set[str] | frozenset[str] = (),
    capture_mode: str = "scheduled",
    store: ArchiveStore | None = None,
    fetcher: HttpFetcher = default_http_fetch,
    now_utc: datetime | None = None,
    source_sha: str | None = None,
    gap_window_days: int = DEFAULT_GAP_WINDOW_DAYS,
) -> dict[str, Any]:
    """Idempotent daily archive run for MOPS OpenAPI (TWSE/TPEx) + mopsfin dividend CSVs."""
    if not run_id or not run_id.strip():
        raise ValueError("mops_archive_run_id_required")
    parsed_run_date = date.fromisoformat(run_date)
    resolved_store = store if store is not None else GcsArchiveStore()
    resolved_now = now_utc or datetime.now(timezone.utc)
    resolved_sha = source_sha or _source_sha()
    holiday_set = frozenset(str(d).strip() for d in holidays if str(d).strip())

    # Idempotency by run_id (design D5): second call returns prior receipt with 0 HTTP requests.
    receipt_path = f"{MOPS_OPENAPI_PREFIX}/runs/{run_id}.json"
    if resolved_store.exists(receipt_path):
        cached = json.loads(resolved_store.read_bytes(receipt_path).decode("utf-8"))
        cached["idempotent_replay"] = True
        return cached

    mops_results: dict[str, dict[str, Any]] = {}
    for market in ("twse", "tpex"):
        mops_results[market] = archive_mops_openapi_market(
            market,
            store=resolved_store,
            fetcher=fetcher,
            now_utc=resolved_now,
            holidays=holiday_set,
            capture_mode=capture_mode,
            source_sha=resolved_sha,
            gap_window_days=gap_window_days,
            run_date=run_date,
        )

    parquet_result: dict[str, Any] = {"status": "skipped"}
    if any(r["status"] == "ok" for r in mops_results.values()):
        try:
            parquet_result = maybe_build_previous_month_parquet(
                resolved_store,
                run_date=parsed_run_date,
                captured_at_utc=_captured_at_stamp(resolved_now),
                source_sha=resolved_sha,
            )
        except Exception as exc:
            logger.warning("mops_openapi_archive parquet_failed", exc_info=True)
            parquet_result = {"status": "parquet_error", "error": "parquet_failed"}

    # #595: dividend CSVs run for previous Taiwan calendar day D-1.
    dividend_target_date = parsed_run_date - timedelta(days=1)
    dividend_results: dict[str, dict[str, Any]] = {}
    for market in ("twse", "tpex"):
        dividend_results[market] = archive_mopsfin_dividend_market(
            market,
            target_date=dividend_target_date,
            run_id=run_id,
            store=resolved_store,
            fetcher=fetcher,
            now_utc=resolved_now,
            holidays=holiday_set,
            capture_mode=capture_mode,
            source_sha=resolved_sha,
        )

    gap_tokens = [
        f"gap:{market}:{','.join(res['gaps'])}"
        for market, res in mops_results.items()
        if res.get("gaps")
    ]
    has_mops_error = any(str(res.get("status", "")).startswith("error:") for res in mops_results.values())
    has_dividend_error = any(str(res.get("status", "")).startswith("error:") for res in dividend_results.values())
    has_gap = bool(gap_tokens)
    overall_status = "error" if (has_mops_error or has_dividend_error or has_gap) else "ok"

    summary_parts = [
        f"twse={mops_results['twse']['status']}",
        f"tpex={mops_results['tpex']['status']}",
        f"dividend:twse={dividend_results['twse']['status']},tpex={dividend_results['tpex']['status']}",
    ]
    if gap_tokens:
        summary_parts.extend(gap_tokens)
    if parquet_result.get("status") == "parquet_error":
        summary_parts.append("parquet_error")
    elif parquet_result.get("status") == "written":
        summary_parts.append(f"parquet={parquet_result['month']}:{parquet_result['rows']}")

    receipt = {
        "schema_version": MOPS_OPENAPI_SCHEMA_VERSION,
        "run_id": run_id,
        "run_date": run_date,
        "status": overall_status,
        "summary": " ".join(summary_parts),
        "mops_openapi": mops_results,
        "mopsfin_dividend": dividend_results,
        "parquet": parquet_result,
        "gaps": gap_tokens,
        "captured_at_utc": _captured_at_stamp(resolved_now),
        "source_sha": resolved_sha,
        "idempotent_replay": False,
    }
    try:
        resolved_store.write_once(receipt_path, _json_bytes(receipt), content_type="application/json")
    except ObjectAlreadyExistsError:
        cached = json.loads(resolved_store.read_bytes(receipt_path).decode("utf-8"))
        cached["idempotent_replay"] = True
        return cached
    return receipt
