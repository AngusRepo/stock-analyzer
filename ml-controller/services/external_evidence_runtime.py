from __future__ import annotations

import concurrent.futures
import html
import io
import json
import math
import re
import time
import urllib.error
import xml.etree.ElementTree as ET
import zipfile
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from typing import Any, Callable, Iterable
from urllib.parse import urlencode, urlsplit, urlunsplit
from urllib.request import Request, urlopen

from services.external_evidence_contract import build_external_evidence_packet


SCHEMA_VERSION = "external-evidence-runtime-v1"
GDELT_GKG_BASE_URL = "https://data.gdeltproject.org/gdeltv2"
GDELT_RAW_MAX_FILES = 96
GDELT_MIN_SUCCESS_RATIO = 0.5
GDELT_REASON_MAX_LEN = 200
GDELT_MAX_COMPRESSED_BYTES = 25_000_000
GDELT_MAX_UNCOMPRESSED_BYTES = 200_000_000
GDELT_MAX_LINE_BYTES = 1_048_576
GDELT_MAX_TOTAL_SECONDS = 75.0
GDELT_TAIPEI_TZ = timezone(timedelta(hours=8))

JsonFetcher = Callable[[str, dict[str, str] | None], Any]
TextFetcher = Callable[[str, dict[str, str] | None], str]
BytesFetcher = Callable[[str, dict[str, str] | None], bytes]

_PAGE_TITLE_RE = re.compile(r"<PAGE_TITLE>(.*?)</PAGE_TITLE>", re.S | re.I)
_TITLE_FINGERPRINT_RE = re.compile(r"[^a-z0-9\u4e00-\u9fff]+")
_GDELT_HIGH_QUALITY_DOMAINS = frozenset({
    "reuters.com", "bloomberg.com", "wsj.com", "ft.com", "cnbc.com", "apnews.com",
    "nikkei.com", "asia.nikkei.com", "focustaiwan.tw", "taipeitimes.com", "cna.com.tw",
    "money.udn.com", "udn.com", "ctee.com.tw", "anue.com", "cnyes.com", "scmp.com",
    "marketwatch.com", "barrons.com", "finance.yahoo.com", "investing.com", "digitimes.com",
})
_GDELT_SEMI_RE = re.compile(
    r"(?:\b(?:semiconductor|semiconductors|tsmc|nvidia|wafer|foundry|chipmaker|chipmakers|ai\s+chip|chips|asml|micron|broadcom|mediatek|foxconn|hon\s+hai|taiex)\b|台積電|半導體|晶片|晶圓|台股|加權指數)",
    re.I,
)
_GDELT_MACRO_THEMES = frozenset({
    "ECON_CENTRALBANK",
    "ECON_INTEREST_RATE",
    "ECON_CURRENCY_EXCHANGE_RATE",
    "ECON_INFLATION",
    "ECON_STOCKMARKET",
    "ECON_TARIFFS",
    "ECON_TRADE_DISPUTE",
})
_GDELT_GEO_THEMES = frozenset({
    "MILITARY",
    "ARMEDCONFLICT",
    "SANCTIONS",
    "EPU_POLICY_NATIONAL_SECURITY",
    "MARITIME",
})
_GDELT_MACRO_TITLE_RE = re.compile(
    r"(?:\b(?:fed|federal\s+reserve|interest\s+rate|rate\s+cut|rate\s+hike|u\.?s\.?\s*dollar|usd|treasury\s+yield|tariff|tariffs|inflation|cpi|taiwan\s+strait|south\s+china\s+sea|sanctions|export\s+controls|taiwan|china|stock\s+market|equities|nasdaq|s&p\s+500|sox|military)\b|聯準會|利率|美元|匯率|關稅|通膨|台海|南海|制裁|出口管制|台灣|臺灣|中國|地緣)",
    re.I,
)
_GDELT_TW_TITLE_RE = re.compile(r"(?:\b(?:taiwan|taipei|taiex|tsmc|mediatek|foxconn)\b|台灣|臺灣|台北|台股|台積電)", re.I)


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def default_json_fetcher(url: str, headers: dict[str, str] | None = None) -> Any:
    request = Request(url, headers=headers or {"User-Agent": "StockVision/4.1"})
    with urlopen(request, timeout=20) as response:  # noqa: S310 - backend-only allowlisted market-data fetcher
        return json.loads(response.read().decode("utf-8"))


def default_text_fetcher(url: str, headers: dict[str, str] | None = None) -> str:
    request = Request(url, headers=headers or {"User-Agent": "StockVision/4.1"})
    with urlopen(request, timeout=20) as response:  # noqa: S310 - backend-only allowlisted evidence fetcher
        return response.read().decode("utf-8", errors="replace")


def default_bytes_fetcher(
    url: str,
    headers: dict[str, str] | None = None,
    *,
    timeout: int = 20,
    max_bytes: int = GDELT_MAX_COMPRESSED_BYTES,
) -> bytes:
    file_deadline = time.monotonic() + max(1.0, float(timeout))
    request = Request(url, headers=headers or {"User-Agent": "StockVision/4.1 GDELTRawEvidence"})
    with urlopen(request, timeout=timeout) as response:  # noqa: S310 - backend-only public GDELT archive fetcher
        chunks: list[bytes] = []
        total = 0
        while total < max_bytes:
            remaining = file_deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError(f"per-file read exceeded {timeout}s")
            raw_sock = getattr(getattr(response, "fp", None), "raw", None)
            sock = getattr(raw_sock, "_sock", None)
            if sock is not None and hasattr(sock, "settimeout"):
                try:
                    sock.settimeout(max(0.1, remaining))
                except OSError:
                    pass
            chunk = response.read(min(65536, max_bytes - total))
            if not chunk:
                break
            chunks.append(chunk)
            total += len(chunk)
        return b"".join(chunks)


def format_gdelt_failure_reason(
    exc: BaseException,
    *,
    filename: str | None = None,
    max_len: int = GDELT_REASON_MAX_LEN,
) -> str:
    """Format a compact failure diagnostic (exception type, HTTP status, filename) capped to max_len."""
    parts = [type(exc).__name__]
    if isinstance(exc, urllib.error.HTTPError):
        parts.append(f"HTTP {exc.code}")
    if filename:
        parts.append(filename)
    detail = " ".join(str(exc).split()).strip()
    if detail:
        parts.append(detail)
    text = ": ".join(parts[:2]) + (f" ({parts[2]})" if len(parts) > 2 else "")
    if len(parts) > 3:
        text = f"{text}: {parts[3]}"
    if len(text) > max_len:
        return text[: max(0, max_len - 3)] + "..."
    return text


def gdelt_gkg_window_timestamps(
    as_of_date: str,
    *,
    max_files: int = GDELT_RAW_MAX_FILES,
    now_utc: datetime | None = None,
) -> list[str]:
    """Return 15-minute UTC GDELT 2.0 timestamps covering the 24h TW post-close window.

    Window: [AS_OF_DATE - 1d 14:00 +08:00, AS_OF_DATE 14:00 +08:00), i.e. 06:00 UTC to 06:00 UTC
    (at most 96 slices). If AS_OF_DATE 06:00 UTC is still in the future relative to now_utc, the
    window ends at the latest completed 15-minute slice before now_utc.
    """
    day = datetime.fromisoformat(as_of_date[:10]).replace(tzinfo=GDELT_TAIPEI_TZ)
    end_utc = (day + timedelta(hours=14)).astimezone(timezone.utc)
    if now_utc is not None:
        ref = now_utc.astimezone(timezone.utc)
        floored = ref.replace(minute=(ref.minute // 15) * 15, second=0, microsecond=0) - timedelta(minutes=15)
        if end_utc > floored:
            end_utc = floored
    limit = max(1, min(GDELT_RAW_MAX_FILES, int(max_files)))
    start_utc = end_utc - timedelta(minutes=15 * limit)
    return [(start_utc + timedelta(minutes=15 * i)).strftime("%Y%m%d%H%M%S") for i in range(limit)]


def _canonicalize_gdelt_url(url: str) -> str:
    raw = url.strip()
    if not raw:
        return ""
    try:
        parts = urlsplit(raw)
        if not parts.scheme or not parts.netloc:
            return raw
        return urlunsplit((parts.scheme.lower(), parts.netloc.lower(), parts.path, parts.query, ""))
    except Exception:
        return raw


def _gdelt_published_iso(raw_ts: str, fallback_date: str) -> str:
    digits = "".join(ch for ch in raw_ts if ch.isdigit())
    if len(digits) >= 14:
        return (
            f"{digits[0:4]}-{digits[4:6]}-{digits[6:8]}"
            f"T{digits[8:10]}:{digits[10:12]}:{digits[12:14]}Z"
        )
    if len(digits) >= 8:
        return f"{digits[0:4]}-{digits[4:6]}-{digits[6:8]}T00:00:00Z"
    return fallback_date


def _extract_gkg_page_title(extras: str) -> str:
    match = _PAGE_TITLE_RE.search(extras)
    if not match:
        return ""
    decoded = html.unescape(match.group(1))
    return " ".join(decoded.split()).strip()


def _title_fingerprint(title: str) -> str:
    return _TITLE_FINGERPRINT_RE.sub("", title.lower())[:64]


def _iter_bounded_lines(
    stream: Any,
    *,
    max_line_bytes: int = GDELT_MAX_LINE_BYTES,
    max_total_bytes: int | None = GDELT_MAX_UNCOMPRESSED_BYTES,
) -> Iterable[bytes]:
    total_read = 0
    if hasattr(stream, "readline"):
        while True:
            bline = stream.readline(max_line_bytes + 1)
            if not bline:
                break
            total_read += len(bline)
            if max_total_bytes is not None and total_read > max_total_bytes:
                raise ValueError(f"GDELT stream exceeds max uncompressed size ({total_read} > {max_total_bytes})")
            if len(bline) > max_line_bytes:
                while not bline.endswith(b"\n"):
                    tail = stream.readline(max_line_bytes + 1)
                    if not tail:
                        break
                    total_read += len(tail)
                    if max_total_bytes is not None and total_read > max_total_bytes:
                        raise ValueError(
                            f"GDELT stream exceeds max uncompressed size ({total_read} > {max_total_bytes})"
                        )
                    bline = tail
                continue
            yield bline
        return

    for bline in stream:
        if not bline:
            continue
        total_read += len(bline)
        if max_total_bytes is not None and total_read > max_total_bytes:
            raise ValueError(f"GDELT stream exceeds max uncompressed size ({total_read} > {max_total_bytes})")
        if len(bline) > max_line_bytes:
            continue
        yield bline


def parse_gdelt_gkg_stream(
    stream: Any,
    *,
    fallback_date: str = "",
    recommendations: list[dict[str, Any]] | None = None,
    tags_by_symbol: dict[str, list[str]] | None = None,
    max_symbols: int = 6,
    max_line_bytes: int = GDELT_MAX_LINE_BYTES,
    max_total_bytes: int | None = GDELT_MAX_UNCOMPRESSED_BYTES,
) -> list[dict[str, Any]]:
    """Stream-parse a decompressed GDELT 2.0 GKG TSV byte stream into scored candidate dicts."""
    symbol_matchers: list[tuple[str, str, list[str]]] = []
    tags_map = tags_by_symbol or {}
    for row in (recommendations or [])[: max(0, max_symbols)]:
        symbol = str(row.get("symbol") or "").strip()
        name = str(row.get("name") or "").strip()
        if symbol and len(name) >= 2:
            symbol_matchers.append((symbol, name.lower(), list(tags_map.get(symbol) or [])[:3]))

    candidates: list[dict[str, Any]] = []
    for bline in _iter_bounded_lines(stream, max_line_bytes=max_line_bytes, max_total_bytes=max_total_bytes):
        if not bline:
            continue
        cols = bline.decode("utf-8", "replace").rstrip("\r\n").split("\t")
        if len(cols) < 27:
            continue
        doc_url = _canonicalize_gdelt_url(cols[4])
        if not doc_url or not (doc_url.startswith("http://") or doc_url.startswith("https://")):
            continue
        title = _extract_gkg_page_title(cols[26])
        if len(title) < 15 or len(title) > 260:
            continue

        domain = cols[3].strip().lower()
        v2_themes = cols[8] or cols[7]
        v2_locs = cols[10] or cols[9]
        v2_orgs = (cols[14] or cols[13]).lower()
        title_lower = title.lower()

        has_tw = "#TW#" in v2_locs or bool(_GDELT_TW_TITLE_RE.search(title))
        has_us = "#US#" in v2_locs
        has_cn = "#CH#" in v2_locs
        if not (has_tw or has_us or has_cn):
            continue

        matched_symbols: list[str] = []
        matched_tags: list[str] = []
        for symbol, name_lower, sym_tags in symbol_matchers:
            if name_lower in title_lower or name_lower in v2_orgs:
                matched_symbols.append(symbol)
                matched_tags.extend(sym_tags)

        semi_hit = bool(_GDELT_SEMI_RE.search(title)) or bool(_GDELT_SEMI_RE.search(v2_orgs))
        theme_tokens = {token.split(",")[0] for token in v2_themes.split(";") if token}
        macro_themes = sorted(theme_tokens & _GDELT_MACRO_THEMES)
        geo_themes = sorted(theme_tokens & _GDELT_GEO_THEMES)
        macro_hit = bool(macro_themes) and bool(_GDELT_MACRO_TITLE_RE.search(title))
        geo_hit = bool(geo_themes) and (has_tw or (has_us and has_cn)) and bool(_GDELT_MACRO_TITLE_RE.search(title))
        if not (matched_symbols or semi_hit or macro_hit or geo_hit):
            continue

        tone_first = cols[15].split(",")[0] if cols[15] else "0"
        tone = round(_safe_float(tone_first, 0.0), 4)
        high_quality = domain in _GDELT_HIGH_QUALITY_DOMAINS
        relevance = (
            (3 if matched_symbols else 0)
            + (3 if has_tw else 0)
            + (3 if semi_hit else 0)
            + (2 if high_quality else 0)
            + (2 if geo_hit else 0)
            + (1 if macro_hit else 0)
        )
        themes = ["global_event_pressure", "market_risk_context"]
        if semi_hit:
            themes.append("semiconductor_supply_chain")
        if macro_hit:
            themes.append("usd_rates_macro")
        if geo_hit:
            themes.append("geopolitical_risk")
        themes.extend(matched_tags)
        regions = [code for code, hit in (("TW", has_tw), ("US", has_us), ("CN", has_cn)) if hit]
        published_at = _gdelt_published_iso(cols[1], fallback_date)
        candidates.append(
            {
                "relevance": relevance,
                "gkg_record_id": cols[0],
                "published_at": published_at,
                "title": title,
                "url": doc_url,
                "domain": domain,
                "sourcecountry": ",".join(regions) or "GLOBAL",
                "language": "zh" if re.search(r"[\u4e00-\u9fff]", title) else "en",
                "tone": tone,
                "symbols": sorted(set(matched_symbols)),
                "themes": list(dict.fromkeys(themes))[:6],
                "gkg_themes": (macro_themes + geo_themes)[:5],
                "source_quality_score": 0.72 if high_quality else (0.56 if has_tw or semi_hit else 0.48),
                "entity_linking_confidence": 0.62 if matched_symbols else (0.52 if has_tw or semi_hit else 0.42),
            }
        )
    return candidates


def parse_gdelt_gkg_zip_bytes(
    data: bytes,
    *,
    fallback_date: str = "",
    recommendations: list[dict[str, Any]] | None = None,
    tags_by_symbol: dict[str, list[str]] | None = None,
    max_symbols: int = 6,
    max_uncompressed_bytes: int = GDELT_MAX_UNCOMPRESSED_BYTES,
    max_line_bytes: int = GDELT_MAX_LINE_BYTES,
) -> list[dict[str, Any]]:
    """Decompress a GDELT 2.0 GKG zip payload in memory and stream-parse rows without disk I/O."""
    with zipfile.ZipFile(io.BytesIO(data)) as archive:
        infos = archive.infolist()
        if not infos:
            return []
        info = infos[0]
        if info.file_size > max_uncompressed_bytes:
            raise ValueError(f"GDELT zip entry exceeds max uncompressed size ({info.file_size} > {max_uncompressed_bytes})")
        with archive.open(info) as stream:
            return parse_gdelt_gkg_stream(
                stream,
                fallback_date=fallback_date,
                recommendations=recommendations,
                tags_by_symbol=tags_by_symbol,
                max_symbols=max_symbols,
                max_line_bytes=max_line_bytes,
                max_total_bytes=max_uncompressed_bytes,
            )


def _published_sort_key(published_at: Any, *, missing_high: bool = False) -> int:
    digits = "".join(ch for ch in str(published_at or "") if ch.isdigit())[:14]
    if not digits:
        return 99999999999999 if missing_high else 0
    return int(digits.ljust(14, "0"))


def fetch_gdelt_raw_gkg_events(
    *,
    as_of_date: str,
    recommendations: list[dict[str, Any]] | None = None,
    tags_by_symbol: dict[str, list[str]] | None = None,
    max_symbols: int = 6,
    max_files: int = GDELT_RAW_MAX_FILES,
    max_total_items: int = 48,
    min_success_ratio: float = GDELT_MIN_SUCCESS_RATIO,
    timeout_seconds: int = 20,
    max_total_seconds: float = GDELT_MAX_TOTAL_SECONDS,
    max_workers: int = 6,
    base_url: str = GDELT_GKG_BASE_URL,
    now_utc: datetime | None = None,
    bytes_fetcher: BytesFetcher | None = None,
) -> tuple[list[dict[str, Any]], str, dict[str, Any]]:
    """Download and stream-filter 24h of GDELT 2.0 GKG raw files without persisting raw files to disk."""
    timestamps = gdelt_gkg_window_timestamps(as_of_date, max_files=max_files, now_utc=now_utc)
    attempted = len(timestamps)
    if attempted == 0:
        return [], "fetch_failed", {
            "files_attempted": 0,
            "files_ok": 0,
            "files_failed": 0,
            "files_skipped": 0,
            "aborted_by": None,
            "reason": "ValueError: empty GDELT raw window",
        }

    fetcher = bytes_fetcher or (lambda url, headers: default_bytes_fetcher(url, headers, timeout=timeout_seconds))
    headers = {"User-Agent": "StockVision/4.1 GDELTRawEvidence"}
    clean_base = base_url.rstrip("/")

    def fetch_one(ts: str) -> tuple[str, list[dict[str, Any]] | None, str | None]:
        filename = f"{ts}.gkg.csv.zip"
        url = f"{clean_base}/{filename}"
        try:
            payload = fetcher(url, headers)
            rows = parse_gdelt_gkg_zip_bytes(
                payload,
                fallback_date=as_of_date,
                recommendations=recommendations,
                tags_by_symbol=tags_by_symbol,
                max_symbols=max_symbols,
            )
            return filename, rows, None
        except Exception as exc:
            return filename, None, format_gdelt_failure_reason(exc, filename=filename)

    ok_files = 0
    failed_files = 0
    first_reason = ""
    candidates: list[dict[str, Any]] = []
    worker_count = max(1, min(int(max_workers), attempted))
    required_ok = max(1, int(math.ceil(attempted * min_success_ratio - 1e-12))) if min_success_ratio > 0 else 0
    max_allowed_failures = attempted - required_ok
    budget_seconds = max(0.01, float(max_total_seconds))
    deadline = time.monotonic() + budget_seconds
    aborted_by: str | None = None

    pool = concurrent.futures.ThreadPoolExecutor(max_workers=worker_count)
    in_flight: dict[concurrent.futures.Future[tuple[str, list[dict[str, Any]] | None, str | None]], str] = {}
    ts_iter = iter(timestamps)
    try:
        while len(in_flight) < worker_count:
            next_ts = next(ts_iter, None)
            if next_ts is None:
                break
            in_flight[pool.submit(fetch_one, next_ts)] = next_ts

        while in_flight:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                aborted_by = "deadline_exceeded"
                break
            done, _pending = concurrent.futures.wait(
                in_flight.keys(),
                timeout=remaining,
                return_when=concurrent.futures.FIRST_COMPLETED,
            )
            if not done:
                aborted_by = "deadline_exceeded"
                break
            for fut in done:
                in_flight.pop(fut, None)
                _filename, rows, err = fut.result()
                if err is not None or rows is None:
                    failed_files += 1
                    if not first_reason and err:
                        first_reason = err
                else:
                    ok_files += 1
                    candidates.extend(rows)

            if failed_files > max_allowed_failures:
                aborted_by = "circuit_breaker"
                break

            if time.monotonic() >= deadline:
                if in_flight or next(ts_iter, None) is not None:
                    aborted_by = "deadline_exceeded"
                break

            while len(in_flight) < worker_count:
                next_ts = next(ts_iter, None)
                if next_ts is None:
                    break
                in_flight[pool.submit(fetch_one, next_ts)] = next_ts
    finally:
        if aborted_by is not None:
            for fut in list(in_flight):
                fut.cancel()
            pool.shutdown(wait=False, cancel_futures=True)
        else:
            pool.shutdown(wait=True)

    files_skipped = max(0, attempted - ok_files - failed_files)
    if aborted_by == "deadline_exceeded" and not first_reason:
        first_reason = f"TimeoutError: overall deadline {budget_seconds:.1f}s exceeded"

    diagnostics = {
        "files_attempted": attempted,
        "files_ok": ok_files,
        "files_failed": failed_files,
        "files_skipped": files_skipped,
        "aborted_by": aborted_by,
        "window_start_ts": timestamps[0],
        "window_end_ts": timestamps[-1],
        "reason": first_reason[:GDELT_REASON_MAX_LEN],
    }

    if ok_files < attempted * min_success_ratio:
        if aborted_by == "deadline_exceeded":
            summary = f"only {ok_files}/{attempted} GKG files succeeded (deadline {budget_seconds:.1f}s)"
        elif aborted_by == "circuit_breaker":
            summary = f"only {ok_files}/{attempted} GKG files succeeded (aborted early after {failed_files} failures)"
        else:
            summary = f"only {ok_files}/{attempted} GKG files succeeded"
        if first_reason:
            reason = f"{summary}; {first_reason}"
        else:
            reason = summary
        if len(reason) > GDELT_REASON_MAX_LEN:
            reason = reason[: GDELT_REASON_MAX_LEN - 3] + "..."
        diagnostics["reason"] = reason
        return [], "fetch_failed", diagnostics

    # Collapse same canonical URL across multiple 15-min slices to the earliest slice's published_at
    # so reruns stay idempotent under (source_id, source_url, published_at) even if later slices fail/recover.
    by_url: dict[str, dict[str, Any]] = {}
    for cand in candidates:
        url = str(cand["url"])
        prev = by_url.get(url)
        if prev is None:
            by_url[url] = cand
            continue
        cand_key = (_published_sort_key(cand["published_at"], missing_high=True), -int(cand["relevance"]), str(cand["gkg_record_id"]))
        prev_key = (_published_sort_key(prev["published_at"], missing_high=True), -int(prev["relevance"]), str(prev["gkg_record_id"]))
        if cand_key < prev_key:
            by_url[url] = cand

    deduped_candidates = list(by_url.values())
    # Sort descending by relevance, then descending by published_at, then ascending by url for determinism.
    deduped_candidates.sort(
        key=lambda item: (
            -int(item["relevance"]),
            -_published_sort_key(item["published_at"]),
            str(item["url"]),
        )
    )

    items: list[dict[str, Any]] = []
    seen_urls: set[str] = set()
    seen_titles: set[str] = set()
    cap = max(1, int(max_total_items))
    for cand in deduped_candidates:
        url = str(cand["url"])
        title_fp = _title_fingerprint(str(cand["title"]))
        if url in seen_urls or (title_fp and title_fp in seen_titles):
            continue
        seen_urls.add(url)
        if title_fp:
            seen_titles.add(title_fp)
        item = normalize_gdelt_article(
            {
                "id": cand["gkg_record_id"],
                "title": cand["title"],
                "url": url,
                "published_at": cand["published_at"],
                "language": cand["language"],
                "sourcecountry": cand["sourcecountry"],
                "domain": cand["domain"],
                "tone": cand["tone"],
                "gkg_themes": cand["gkg_themes"],
                "relevance": cand["relevance"],
            },
            symbols=cand["symbols"],
            themes=cand["themes"],
            source_quality_score=float(cand["source_quality_score"]),
            entity_linking_confidence=float(cand["entity_linking_confidence"]),
        )
        item["source_kind"] = "gdelt_gkg_article"
        item["allowed_use"] = "formal_shadow"
        item["decision_effect"] = "risk_context_only"
        items.append(item)
        if len(items) >= cap:
            break

    return items, ("ok" if items else "no_rows"), diagnostics


def fetch_gdelt_doc_events(
    *,
    query: str,
    start_datetime: str,
    end_datetime: str,
    max_records: int = 75,
    fetcher: JsonFetcher = default_json_fetcher,
) -> list[dict[str, Any]]:
    params = {
        "query": query,
        "mode": "artlist",
        "format": "json",
        "startdatetime": start_datetime,
        "enddatetime": end_datetime,
        "maxrecords": str(max_records),
        "sort": "hybridrel",
    }
    url = f"https://api.gdeltproject.org/api/v2/doc/doc?{urlencode(params)}"
    payload = fetcher(url, {"User-Agent": "StockVision/4.1 GDELTEvidence"})
    articles = payload.get("articles") if isinstance(payload, dict) else None
    return articles if isinstance(articles, list) else []


def fetch_rss_items(
    *,
    url: str,
    source_id: str,
    provider: str,
    domain_allowlist_match: bool = True,
    source_quality_score: float = 0.9,
    entity_linking_confidence: float = 0.75,
    fetcher: TextFetcher = default_text_fetcher,
) -> list[dict[str, Any]]:
    text = fetcher(url, {"User-Agent": "StockVision/4.1 OfficialEvidence"})
    root = ET.fromstring(text)
    items = root.findall(".//item")
    if not items:
        items = root.findall(".//{http://www.w3.org/2005/Atom}entry")
    rows: list[dict[str, Any]] = []
    for item in items:
        title = _xml_text(item, "title")
        link = _xml_text(item, "link")
        if not link:
            link_node = item.find("{http://www.w3.org/2005/Atom}link")
            link = link_node.attrib.get("href", "") if link_node is not None else ""
        published_at = _xml_text(item, "pubDate") or _xml_text(item, "published") or _xml_text(item, "updated")
        guid = _xml_text(item, "guid") or link
        rows.append({
            "source_id": source_id,
            "provider": provider,
            "title": title,
            "url": link,
            "published_at": published_at,
            "symbols": [],
            "themes": [],
            "language": "zh",
            "region": "tw",
            "source_quality_score": source_quality_score,
            "entity_linking_confidence": entity_linking_confidence,
            "spam_filter_status": "clean",
            "domain_allowlist_match": domain_allowlist_match,
            "raw": {"guid": guid, "feed_url": url},
        })
    return rows


def _xml_text(item: ET.Element, tag: str) -> str:
    node = item.find(tag)
    if node is None:
        node = item.find(f"{{http://www.w3.org/2005/Atom}}{tag}")
    return (node.text or "").strip() if node is not None else ""


def normalize_gdelt_article(
    raw: dict[str, Any],
    *,
    symbols: list[str] | None = None,
    themes: list[str] | None = None,
    source_quality_score: float = 0.55,
    entity_linking_confidence: float = 0.55,
) -> dict[str, Any]:
    return {
        "source_id": "gdelt_events",
        "title": raw.get("title") or "",
        "url": raw.get("url") or raw.get("source_url") or "",
        "published_at": raw.get("seendate") or raw.get("published_at") or "",
        "symbols": symbols or [],
        "themes": themes or raw.get("themes") or [],
        "language": raw.get("language"),
        "region": raw.get("sourcecountry") or raw.get("domain"),
        "tone": raw.get("tone"),
        "source_quality_score": source_quality_score,
        "entity_linking_confidence": entity_linking_confidence,
        "spam_filter_status": "clean",
        "raw": raw,
    }


def _source_weight(source_id: str) -> float:
    return {
        "official_rss": 1.2,
        "company_ir_rss": 1.1,
        "gdelt_events": 0.35,
    }.get(source_id, 0.5)


def _safe_float(value: Any, default: float = 0.0) -> float:
    try:
        return float(value)
    except (TypeError, ValueError):
        return default


def build_theme_signals_from_external_packet(
    packet: dict[str, Any],
    *,
    generated_at: str | None = None,
) -> list[dict[str, Any]]:
    buckets: dict[tuple[str, str], dict[str, Any]] = {}
    for item in packet.get("items") or []:
        if not isinstance(item, dict):
            continue
        source_id = str(item.get("source_id") or "")
        features = item.get("features") if isinstance(item.get("features"), dict) else {}
        trace = item.get("trace") if isinstance(item.get("trace"), dict) else {}
        cleaning = item.get("cleaning") if isinstance(item.get("cleaning"), dict) else {}
        symbols = [str(symbol) for symbol in trace.get("symbols") or [] if str(symbol).strip()]
        concepts = [str(theme) for theme in features.get("themes") or [] if str(theme).strip()]
        if not concepts:
            concepts = symbols or [source_id]
        quality = _safe_float(cleaning.get("source_quality_score"), 0.0)
        confidence = _safe_float(cleaning.get("entity_linking_confidence"), 0.0)
        tone = _safe_float(features.get("tone"), 0.0)
        weighted_score = round(max(0.0, quality) * max(0.0, confidence) * _source_weight(source_id), 6)

        for concept in concepts:
            key = (source_id, concept)
            bucket = buckets.setdefault(
                key,
                {
                    "schema_version": SCHEMA_VERSION,
                    "date": str(item.get("published_at") or "")[:10],
                    "concept": concept,
                    "source": source_id,
                    "allowed_use": item.get("allowed_use"),
                    "decision_effect": item.get("decision_effect"),
                    "score": 0.0,
                    "evidence_count": 0,
                    "sentiment_sum": 0.0,
                    "symbols": set(),
                    "top_titles": [],
                    "generated_at": generated_at or utc_now(),
                },
            )
            bucket["score"] += weighted_score
            bucket["evidence_count"] += 1
            bucket["sentiment_sum"] += tone
            bucket["symbols"].update(symbols)
            if item.get("title") and len(bucket["top_titles"]) < 3:
                bucket["top_titles"].append(item.get("title"))

    signals: list[dict[str, Any]] = []
    for bucket in buckets.values():
        evidence_count = int(bucket["evidence_count"] or 1)
        signals.append(
            {
                **bucket,
                "score": round(float(bucket["score"]), 6),
                "sentiment_avg": round(float(bucket["sentiment_sum"]) / evidence_count, 6),
                "symbols": sorted(bucket["symbols"]),
            }
        )
    return sorted(signals, key=lambda item: (item["source"], -float(item["score"]), item["concept"]))


def merge_theme_signals(signals: list[dict[str, Any]]) -> list[dict[str, Any]]:
    merged: dict[str, dict[str, Any]] = {}
    source_breakdown: dict[str, defaultdict[str, float]] = defaultdict(lambda: defaultdict(float))
    for signal in signals:
        concept = str(signal.get("concept") or "").strip()
        if not concept:
            continue
        bucket = merged.setdefault(
            concept,
            {
                "schema_version": SCHEMA_VERSION,
                "concept": concept,
                "score": 0.0,
                "evidence_count": 0,
                "sentiment_sum": 0.0,
                "sources": set(),
                "symbols": set(),
                "top_titles": [],
            },
        )
        source = str(signal.get("source") or "unknown")
        score = _safe_float(signal.get("score"), 0.0)
        evidence_count = int(_safe_float(signal.get("evidence_count"), 0.0))
        bucket["score"] += score
        bucket["evidence_count"] += evidence_count
        bucket["sentiment_sum"] += _safe_float(signal.get("sentiment_avg"), 0.0) * max(1, evidence_count)
        bucket["sources"].add(source)
        bucket["symbols"].update(signal.get("symbols") or [])
        bucket["top_titles"].extend((signal.get("top_titles") or [])[:2])
        source_breakdown[concept][source] += score

    out: list[dict[str, Any]] = []
    for concept, bucket in merged.items():
        evidence_count = max(1, int(bucket["evidence_count"] or 0))
        out.append(
            {
                "schema_version": SCHEMA_VERSION,
                "concept": concept,
                "score": round(float(bucket["score"]), 6),
                "evidence_count": evidence_count,
                "sentiment_avg": round(float(bucket["sentiment_sum"]) / evidence_count, 6),
                "sources": sorted(bucket["sources"]),
                "source_breakdown": dict(sorted(source_breakdown[concept].items())),
                "symbols": sorted(bucket["symbols"]),
                "top_titles": bucket["top_titles"][:5],
            }
        )
    return sorted(out, key=lambda item: -float(item["score"]))


def theme_signal_d1_rows(signals: list[dict[str, Any]]) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    for signal in signals:
        rows.append(
            {
                "date": signal.get("date") or str(signal.get("generated_at") or "")[:10],
                "concept": signal.get("concept"),
                "source": signal.get("source"),
                "score": signal.get("score"),
                "sentiment_avg": signal.get("sentiment_avg", 0),
                "evidence_count": signal.get("evidence_count", 1),
                "symbols_json": json.dumps(signal.get("symbols") or [], ensure_ascii=False, sort_keys=True),
                "top_titles": json.dumps(signal.get("top_titles") or [], ensure_ascii=False, sort_keys=True),
                "allowed_use": signal.get("allowed_use"),
                "decision_effect": signal.get("decision_effect"),
                "generated_at": signal.get("generated_at") or utc_now(),
            }
        )
    return rows


def external_evidence_item_d1_rows(packet: dict[str, Any]) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    packet_checksum = packet.get("checksum") or packet.get("generated_at")
    for item in packet.get("items") or []:
        if not isinstance(item, dict):
            continue
        trace = item.get("trace") if isinstance(item.get("trace"), dict) else {}
        features = item.get("features") if isinstance(item.get("features"), dict) else {}
        cleaning = item.get("cleaning") if isinstance(item.get("cleaning"), dict) else {}
        rows.append(
            {
                "source_id": item.get("source_id"),
                "source_kind": item.get("source_kind"),
                "title": item.get("title"),
                "published_at": item.get("published_at"),
                "source_url": trace.get("source_url"),
                "symbols_json": json.dumps(trace.get("symbols") or [], ensure_ascii=False, sort_keys=True),
                "themes_json": json.dumps(features.get("themes") or [], ensure_ascii=False, sort_keys=True),
                "allowed_use": item.get("allowed_use"),
                "decision_effect": item.get("decision_effect"),
                "source_quality_score": cleaning.get("source_quality_score"),
                "entity_linking_confidence": cleaning.get("entity_linking_confidence"),
                "spam_filter_status": cleaning.get("spam_filter_status") or "clean",
                "accepted": 1,
                "packet_checksum": packet_checksum,
                "raw_json": json.dumps(item, ensure_ascii=False, sort_keys=True, default=str),
            }
        )
    for rejected in packet.get("rejected_items") or []:
        if not isinstance(rejected, dict):
            continue
        trace = rejected.get("trace") if isinstance(rejected.get("trace"), dict) else {}
        rows.append(
            {
                "source_id": rejected.get("source_id") or "unknown",
                "source_kind": "rejected",
                "title": rejected.get("title") or "",
                "published_at": packet.get("generated_at"),
                "source_url": trace.get("source_url") or "",
                "symbols_json": json.dumps(trace.get("symbols") or [], ensure_ascii=False, sort_keys=True),
                "themes_json": "[]",
                "allowed_use": "quarantine",
                "decision_effect": "none",
                "source_quality_score": 0,
                "entity_linking_confidence": 0,
                "spam_filter_status": "rejected",
                "accepted": 0,
                "packet_checksum": packet_checksum,
                "raw_json": json.dumps(rejected, ensure_ascii=False, sort_keys=True, default=str),
            }
        )
    return rows


def build_external_evidence_runtime_packet(
    *,
    gdelt_items: list[dict[str, Any]] | None = None,
    official_items: list[dict[str, Any]] | None = None,
    company_ir_items: list[dict[str, Any]] | None = None,
    generated_at: str | None = None,
) -> dict[str, Any]:
    raw_items = []
    raw_items.extend(gdelt_items or [])
    raw_items.extend(official_items or [])
    raw_items.extend(company_ir_items or [])
    packet = build_external_evidence_packet(raw_items, generated_at=generated_at or utc_now())
    signals = build_theme_signals_from_external_packet(packet, generated_at=generated_at)
    packet["runtime"] = {
        "schema_version": SCHEMA_VERSION,
        "theme_signals": signals,
        "merged_theme_signals": merge_theme_signals(signals),
    }
    return packet
