"""US high-yield credit proxy sidecar (X-DEC-HY): HYG / IEI dividend-adjusted closes, read with the us_quotes PIT rule.

ICE BofA OAS (FRED BAMLH0A0HYM2) cannot be used: no release vintage, and FRED keeps only three years of it
since April 2026, so 2020-05 history does not exist there. Exchange closes are final at the US close, so the
value for TW day d uses only US bars dated strictly before d (as us_quotes), at most seven calendar days stale.

The sidecar never fails a capture: a fetch or write error leaves no receipt, and only the arms that read the
us_credit block become unsupported. It is a full download on every capture (no daily_history baseline), so it
neither reads nor changes the sealed daily snapshot.
"""
from __future__ import annotations

import bisect
import hashlib
import json
import math
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

from services.training_us_capture import quote_series

SCHEMA = "training-us-credit-v1"
SYMBOLS = {"hyg": "HYG", "iei": "IEI"}
RECEIPT = "training_us_credit.json"
FOLDER = "us_credit"
# 20 US sessions before the first TW day plus holidays: 45 calendar days.
LOOKBACK_DAYS = 45
HORIZONS = {"us_hy_proxy_chg_5d": 5, "us_hy_proxy_chg_20d": 20}
MAX_STALE_DAYS = 7


def _network(symbol: str, start: date, end: date) -> dict:
    from urllib.parse import quote, urlencode
    from urllib.request import Request, urlopen
    params = urlencode({"period1": int(datetime.combine(start, datetime.min.time(), timezone.utc).timestamp()),
                        "period2": int(datetime.combine(end + timedelta(days=1), datetime.min.time(), timezone.utc).timestamp()),
                        "interval": "1d"})
    req = Request("https://query1.finance.yahoo.com/v8/finance/chart/" + quote(symbol, safe="") + "?" + params,
                  headers={"User-Agent": "Mozilla/5.0"})
    with urlopen(req, timeout=60) as response:
        payload = json.load(response)
    if payload["chart"].get("error"):
        raise ValueError("training_us_credit_provider_error")
    return payload["chart"]["result"][0]


def write_us_credit_capture(*, run_dir, start: str, end: str, fetch=None) -> dict:
    """Write us_credit/<field>.json and the receipt next to training_us_quotes.json."""
    download_start = date.fromisoformat(start) - timedelta(days=LOOKBACK_DAYS)
    root = Path(run_dir) / "raw/daily_price_full_vintage"
    folder = root / FOLDER
    folder.mkdir(parents=True, exist_ok=True)
    sources = {}
    for field, symbol in SYMBOLS.items():
        body = (fetch or _network)(symbol, download_start, date.fromisoformat(end))
        # Bars dated on/after end are not admissible for any TW day <= end; keep the file to what the rule reads.
        times = body.get("timestamp", [])
        # Dividend-adjusted closes: HYG and IEI go ex-dividend monthly, so the unadjusted close would put a
        # 0.2-0.3% step into the 5d/20d ratio change every month. No adjclose means no sidecar (never close).
        adjusted = body.get("indicators", {}).get("adjclose") or [{}]
        closes = adjusted[0].get("adjclose")
        if closes is None:
            raise ValueError("training_us_credit_adjclose_missing")
        if len(times) != len(closes):
            raise ValueError("training_us_credit_shape_invalid")
        kept = [(t, c) for t, c in zip(times, closes)
                if datetime.fromtimestamp(t, tz=timezone.utc).date().isoformat() < end]
        body = {"meta": {"symbol": body.get("meta", {}).get("symbol")},
                "timestamp": [t for t, _ in kept], "indicators": {"quote": [{"close": [c for _, c in kept]}]}}
        rows = quote_series(body, symbol)
        raw = json.dumps(body, sort_keys=True, allow_nan=False).encode()
        (folder / (field + ".json")).write_bytes(raw)
        sources[field] = {"symbol": symbol, "sha256": hashlib.sha256(raw).hexdigest(), "rows": len(rows)}
    receipt = {"schema_version": SCHEMA, "capture_id": Path(run_dir).name, "start": start, "end": end,
               "download_start": download_start.isoformat(), "sources": sources,
               "availability": "US observation date strictly before TW business date; maximum seven calendar days stale",
               "vendor_values": "retrospective vendor dividend-adjusted closes (Yahoo v8 chart adjclose), not original vintages"}
    (root / RECEIPT).write_text(json.dumps(receipt, sort_keys=True), encoding="utf8")
    return receipt


def write_us_credit_capture_soft(**kwargs) -> dict | None:
    """The capture tool's call: any error is logged and leaves no receipt (the capture itself proceeds)."""
    root = Path(kwargs["run_dir"]) / "raw/daily_price_full_vintage"
    try:
        return write_us_credit_capture(**kwargs)
    except Exception as exc:  # noqa: BLE001 - optional sidecar, reported as the us_credit block's absence.
        (root / RECEIPT).unlink(missing_ok=True)
        print(f"[training-us-credit] skipped {type(exc).__name__}: {str(exc)[:200]}")
        return None


def credit_values(series: dict[str, dict[str, float]], days: list[str]) -> tuple[dict, dict]:
    """{day: {column: value | None}}, {day: owner US date}. None before HORIZONS bars of history."""
    common = sorted(set(series["hyg"]) & set(series["iei"]))
    ratio = [math.log(series["hyg"][d] / series["iei"][d]) for d in common]
    values, owners = {}, {}
    for day in days:
        i = bisect.bisect_left(common, day) - 1
        if i < 0 or (date.fromisoformat(day) - date.fromisoformat(common[i])).days > MAX_STALE_DAYS:
            raise ValueError("training_us_credit_date_gap:" + day)
        owners[day] = common[i]
        # Spread widening = HY underperforming duration-matched Treasuries: the sign makes it rise with OAS.
        values[day] = {name: (-(ratio[i] - ratio[i - k]) if i >= k else None) for name, k in HORIZONS.items()}
    return values, owners


def read_us_credit_history(bucket, *, root: str, capture_id: str, days: list[str]) -> tuple[dict, dict]:
    raw = bucket.blob(root + "/" + RECEIPT).download_as_bytes()
    meta = json.loads(raw)
    if (meta.get("schema_version") != SCHEMA or meta.get("capture_id") != capture_id
            or not days or meta.get("end") != days[-1]):
        raise ValueError("training_us_credit_identity_mismatch")
    series = {}
    for field, symbol in SYMBOLS.items():
        source = meta.get("sources", {}).get(field, {})
        body = bucket.blob(root + "/" + FOLDER + "/" + field + ".json").download_as_bytes()
        if hashlib.sha256(body).hexdigest() != source.get("sha256") or source.get("symbol") != symbol:
            raise ValueError("training_us_credit_checksum_mismatch")
        rows = quote_series(json.loads(body), symbol)
        if len(rows) != source.get("rows"):
            raise ValueError("training_us_credit_rows_mismatch")
        series[field] = rows
    values, owners = credit_values(series, days)
    return values, {"receipt_sha256": hashlib.sha256(raw).hexdigest(), "capture_id": capture_id,
                    "sources": meta["sources"], "owner_dates": owners,
                    "retrospective_vendor_values_not_original_vintage": True}
