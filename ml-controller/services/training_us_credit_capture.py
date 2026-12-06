"""US high-yield credit proxy sidecar (X-DEC-HY): HYG / IEI dividend-adjusted closes, read with the us_quotes PIT rule.

ICE BofA OAS (FRED BAMLH0A0HYM2) cannot be used: no release vintage, and FRED keeps only three years of it
since April 2026, so 2020-05 history does not exist there. Exchange closes are final at the US close, so the
value for TW day d uses only US bars dated strictly before d (as us_quotes), at most seven calendar days stale.

Providers (Wei 2026-12-06): Yahoo v8 chart adjclose is primary; when Yahoo fails for a symbol (error, no
adjclose, no bars, or a bar gap the PIT rule cannot bridge) that symbol comes from FinMind USStockPrice Adj_Close
(no token). Both are retrospective dividend-adjusted closes; the receipt's sources[field].provider names which one.

The sidecar never fails a capture: when both providers fail, a fetch or write error leaves no receipt, and only the
arms that read the us_credit block become unsupported. It is a full download on every capture (no daily_history baseline), so it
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


def _finmind_network(symbol: str, start: date, end: date) -> list[dict]:
    """FinMind v4 USStockPrice rows (date, stock_id, Adj_Close, Close, ...); public, no token."""
    from urllib.parse import urlencode
    from urllib.request import Request, urlopen
    params = urlencode({"dataset": "USStockPrice", "data_id": symbol,
                        "start_date": start.isoformat(), "end_date": end.isoformat()})
    req = Request("https://api.finmindtrade.com/api/v4/data?" + params, headers={"User-Agent": "Mozilla/5.0"})
    with urlopen(req, timeout=60) as response:
        payload = json.load(response)
    if payload.get("status") != 200:
        raise ValueError("training_us_credit_finmind_error")
    return payload.get("data") or []


def _stamp(day: str) -> int:
    return int(datetime.combine(date.fromisoformat(day), datetime.min.time(), timezone.utc).timestamp())


def _yahoo_bars(body: dict, symbol: str, end: str) -> list[tuple[int, float]]:
    times = body.get("timestamp", [])
    # Dividend-adjusted closes: HYG and IEI go ex-dividend monthly, so the unadjusted close would put a
    # 0.2-0.3% step into the 5d/20d ratio change every month. No adjclose means no sidecar (never close).
    adjusted = body.get("indicators", {}).get("adjclose") or [{}]
    closes = adjusted[0].get("adjclose")
    if closes is None:
        raise ValueError("training_us_credit_adjclose_missing")
    if len(times) != len(closes):
        raise ValueError("training_us_credit_shape_invalid")
    if body.get("meta", {}).get("symbol") != symbol:
        raise ValueError("training_us_quote_owner_mismatch")
    # Bars dated on/after end are not admissible for any TW day <= end; keep the file to what the rule reads.
    return [(t, c) for t, c in zip(times, closes) if datetime.fromtimestamp(t, tz=timezone.utc).date().isoformat() < end]


def _finmind_bars(rows: list[dict], symbol: str, end: str) -> list[tuple[int, float]]:
    """Adj_Close (dividend-adjusted, equal to Yahoo adjclose), never Close; same strictly-before-end cut."""
    bars = []
    for row in sorted(rows, key=lambda r: str(r.get("date"))):
        day = str(row.get("date"))[:10]
        if row.get("stock_id") != symbol:
            raise ValueError("training_us_quote_owner_mismatch")
        if day >= end:
            continue
        if row.get("Adj_Close") is None:
            raise ValueError("training_us_credit_adjclose_missing")
        bars.append((_stamp(day), float(row["Adj_Close"])))
    return bars


def _checked_body(bars, symbol: str, start: str, end: str) -> tuple[dict, dict]:
    """The stored body (Yahoo chart shape, adjusted close as close) and its rows; raises on a gap the PIT rule
    (US date strictly before the TW day, at most MAX_STALE_DAYS stale) cannot bridge on start..end."""
    body = {"meta": {"symbol": symbol}, "timestamp": [t for t, _ in bars],
            "indicators": {"quote": [{"close": [c for _, c in bars]}]}}
    rows = quote_series(body, symbol)
    days = sorted(rows)
    if days[0] >= start:
        raise ValueError("training_us_credit_date_gap:" + start)
    edges = list(zip(days, days[1:])) + [(days[-1], end)]
    for left, right in edges:
        if right > start and (date.fromisoformat(right) - date.fromisoformat(left)).days > MAX_STALE_DAYS:
            raise ValueError("training_us_credit_date_gap:" + right)
    return body, rows


def _fetch_symbol(symbol: str, download_start: date, start: str, end: str, fetch, fallback_fetch):
    """(body, rows, provider, primary error): Yahoo first; FinMind for this symbol when Yahoo fails."""
    try:
        body, rows = _checked_body(_yahoo_bars(fetch(symbol, download_start, date.fromisoformat(end)), symbol, end),
                                   symbol, start, end)
        return body, rows, "yahoo", None
    except Exception as exc:  # noqa: BLE001 - any Yahoo failure tries the fallback; none means today's error.
        if fallback_fetch is None:
            raise
        primary = exc
    try:
        body, rows = _checked_body(_finmind_bars(fallback_fetch(symbol, download_start, date.fromisoformat(end)),
                                                 symbol, end), symbol, start, end)
    except Exception as exc:  # noqa: BLE001 - both failed: the primary's error, as before the fallback.
        print(f"[training-us-credit] {symbol} FinMind fallback failed {type(exc).__name__}: {str(exc)[:200]}")
        raise primary
    return body, rows, "finmind", f"{type(primary).__name__}:{str(primary)[:200]}"


def write_us_credit_capture(*, run_dir, start: str, end: str, fetch=None, fallback_fetch=None) -> dict:
    """Write us_credit/<field>.json and the receipt next to training_us_quotes.json."""
    download_start = date.fromisoformat(start) - timedelta(days=LOOKBACK_DAYS)
    root = Path(run_dir) / "raw/daily_price_full_vintage"
    folder = root / FOLDER
    folder.mkdir(parents=True, exist_ok=True)
    # The production call injects nothing: Yahoo, then FinMind. An injected Yahoo fetch has no fallback unless
    # one is injected too (tests never reach the network).
    if fetch is None:
        fetch, fallback_fetch = _network, (fallback_fetch or _finmind_network)
    sources = {}
    for field, symbol in SYMBOLS.items():
        body, rows, provider, primary_error = _fetch_symbol(symbol, download_start, start, end, fetch, fallback_fetch)
        raw = json.dumps(body, sort_keys=True, allow_nan=False).encode()
        (folder / (field + ".json")).write_bytes(raw)
        sources[field] = {"symbol": symbol, "sha256": hashlib.sha256(raw).hexdigest(), "rows": len(rows),
                          "provider": provider}
        if primary_error:
            sources[field]["primary_error"] = primary_error
    receipt = {"schema_version": SCHEMA, "capture_id": Path(run_dir).name, "start": start, "end": end,
               "download_start": download_start.isoformat(), "sources": sources,
               "availability": "US observation date strictly before TW business date; maximum seven calendar days stale",
               "vendor_values": "retrospective vendor dividend-adjusted closes (sources[*].provider: yahoo = Yahoo v8 "
                                "chart adjclose, finmind = FinMind USStockPrice Adj_Close), not original vintages"}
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
