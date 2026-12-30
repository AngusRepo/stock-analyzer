from __future__ import annotations

import json
import os
import re
import ssl
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any


ROOT = Path(__file__).resolve().parents[1]
for candidate in (ROOT / "ml-controller", ROOT, Path("/app"), Path("/root")):
    if candidate.exists():
        candidate_text = str(candidate)
        if candidate_text not in sys.path:
            sys.path.insert(0, candidate_text)

from services.external_evidence_runtime import (  # noqa: E402
    GDELT_GKG_BASE_URL,
    GDELT_MAX_COMPRESSED_BYTES,
    GDELT_MAX_TOTAL_SECONDS,
    GDELT_MIN_SUCCESS_RATIO,
    GDELT_RAW_MAX_FILES,
    GDELT_REASON_MAX_LEN,
    build_external_evidence_runtime_packet,
    external_evidence_item_d1_rows,
    fetch_gdelt_raw_gkg_events,
    format_gdelt_failure_reason,
    normalize_gdelt_article,
    theme_signal_d1_rows,
)


ACCOUNT = os.environ["CF_ACCOUNT_ID"]
DB_ID = os.environ["CF_D1_DB_ID"]
CF_TOKEN = os.environ["CF_API_TOKEN"]
TARGET_DATE = os.environ.get("TARGET_DATE", "").strip()
AS_OF_DATE = os.environ.get("AS_OF_DATE", "").strip()
GENERATED_AT = datetime.now(timezone.utc).isoformat()
SSL_CTX = ssl._create_unverified_context()
UA = "Mozilla/5.0 StockVision/4.1 ExternalEvidenceMaterializer"

D1_MAX_BOUND_PARAMS = 90
D1_MAX_ATTEMPTS = 4
D1_RETRYABLE_HTTP_CODES = {429, 500, 502, 503, 504}
D1_STATS: dict[str, int] = {
    "logical_queries": 0,
    "http_attempts": 0,
    "retries": 0,
    "write_batches": 0,
    "rows_submitted": 0,
}


def reset_d1_stats() -> None:
    for key in D1_STATS:
        D1_STATS[key] = 0


def active_d1_domains() -> set[str]:
    return {
        value.strip().lower()
        for value in os.environ.get("MULTI_D1_ACTIVE_DOMAINS", "").split(",")
        if value.strip()
    }


def database_id_for_owner(domain: str | None) -> str:
    normalized = str(domain or "").strip().lower()
    if normalized and normalized in active_d1_domains():
        database_id = os.environ.get(f"CF_D1_{normalized.upper()}_DB_ID", "").strip()
        if not database_id:
            raise RuntimeError(f"D1 domain database id missing: {normalized}")
        return database_id
    return DB_ID


def d1(sql: str, params: list[Any] | None = None, *, domain: str | None = None) -> list[dict[str, Any]]:
    D1_STATS["logical_queries"] += 1
    request_body = json.dumps({"sql": sql, "params": params or []}).encode("utf-8")
    database_id = database_id_for_owner(domain)
    endpoint = f"https://api.cloudflare.com/client/v4/accounts/{ACCOUNT}/d1/database/{database_id}/query"
    last_error: Exception | None = None
    for attempt in range(D1_MAX_ATTEMPTS):
        D1_STATS["http_attempts"] += 1
        req = urllib.request.Request(
            endpoint,
            data=request_body,
            headers={"Authorization": f"Bearer {CF_TOKEN}", "Content-Type": "application/json"},
            method="POST",
        )
        try:
            with urllib.request.urlopen(req, timeout=30) as resp:
                body = json.loads(resp.read().decode("utf-8"))
            if not body.get("success"):
                message = json.dumps(body, ensure_ascii=False)[:1200]
                retryable_body = any(
                    marker in message.lower()
                    for marker in ("overloaded", "rate limit", "temporarily unavailable", '"code": 7429')
                )
                if retryable_body and attempt + 1 < D1_MAX_ATTEMPTS:
                    raise urllib.error.URLError(message)
                raise RuntimeError(message)
            result = body.get("result") or []
            if not result:
                return []
            first = result[0]
            if not first.get("success", True):
                raise RuntimeError(json.dumps(first, ensure_ascii=False)[:1000])
            return first.get("results") or []
        except urllib.error.HTTPError as exc:
            detail = exc.read().decode("utf-8", "replace")
            last_error = RuntimeError(f"D1 HTTP {exc.code}: {detail[:1200]}")
            retryable = exc.code in D1_RETRYABLE_HTTP_CODES
        except urllib.error.URLError as exc:
            last_error = RuntimeError(f"D1 transport error: {exc.reason}")
            retryable = True
        if not retryable or attempt + 1 >= D1_MAX_ATTEMPTS:
            raise last_error
        D1_STATS["retries"] += 1
        time.sleep(2**attempt)
    raise last_error or RuntimeError("D1 request failed")


def chunks(rows: list[dict[str, Any]], columns_per_row: int) -> list[list[dict[str, Any]]]:
    batch_size = max(1, D1_MAX_BOUND_PARAMS // columns_per_row)
    return [rows[index:index + batch_size] for index in range(0, len(rows), batch_size)]


def dedupe_rows(rows: list[dict[str, Any]], keys: tuple[str, ...]) -> list[dict[str, Any]]:
    unique: dict[tuple[Any, ...], dict[str, Any]] = {}
    for row in rows:
        unique[tuple(row.get(key) for key in keys)] = row
    return list(unique.values())


def resolve_run_dates() -> None:
    global TARGET_DATE, AS_OF_DATE
    if not TARGET_DATE:
        rows = d1(
            """
            SELECT MAX(date) AS date
            FROM daily_recommendations
            WHERE signal IS NOT NULL
              AND confidence IS NOT NULL
              AND score_components LIKE '%score_v2%'
            """,
            domain="core",
        )
        TARGET_DATE = str((rows[0] if rows else {}).get("date") or "").strip()
    if not TARGET_DATE:
        raise RuntimeError("TARGET_DATE not provided and no daily_recommendations date found")
    if not AS_OF_DATE:
        AS_OF_DATE = TARGET_DATE


def fetch_text(url: str, timeout: int = 20, limit: int = 1_500_000) -> tuple[str, str]:
    req = urllib.request.Request(
        url,
        headers={
            "User-Agent": UA,
            "Accept": "application/json,application/rss+xml,application/atom+xml,text/html,*/*",
        },
    )
    with urllib.request.urlopen(req, timeout=timeout, context=SSL_CTX) as resp:
        raw = resp.read(limit)
        ctype = resp.headers.get("content-type") or ""
    return raw.decode("utf-8-sig", "replace"), ctype


def fetch_json(url: str) -> Any:
    return json.loads(fetch_text(url)[0])


def roc_to_iso(value: Any) -> str:
    s = str(value or "").strip()
    m = re.match(r"^(\d{3})[/-]?(\d{2})[/-]?(\d{2})", s)
    if not m:
        return AS_OF_DATE
    return f"{int(m.group(1)) + 1911:04d}-{int(m.group(2)):02d}-{int(m.group(3)):02d}"


def clean_symbol(value: Any) -> str:
    m = re.search(r"\b(\d{4})\b", str(value or ""))
    return m.group(1) if m else ""


def source_url_for(base: str, symbol: str) -> str:
    return f"{base}#stockNo={urllib.parse.quote(symbol)}" if symbol else base


def normalize_base_url(url: str) -> str:
    value = str(url or "").strip().strip("\u3000")
    if not value:
        return ""
    if not re.match(r"^https?://", value, re.I):
        value = "https://" + value
    parsed = urllib.parse.urlparse(value)
    if not parsed.netloc:
        return ""
    return urllib.parse.urlunparse((parsed.scheme or "https", parsed.netloc, parsed.path or "/", "", "", ""))


def host(url: str) -> str:
    return urllib.parse.urlparse(url).netloc.lower().lstrip("www.")


def same_domain(url: str, base: str) -> bool:
    h = host(url)
    b = host(base)
    return bool(h and b and (h == b or h.endswith("." + b) or b.endswith("." + h)))


def parse_feed_items(feed_url: str, text: str, base_url: str, symbol: str, name: str) -> list[dict[str, Any]]:
    try:
        root = ET.fromstring(text)
    except ET.ParseError:
        return []
    items = root.findall(".//item") or root.findall(".//{http://www.w3.org/2005/Atom}entry")
    out: list[dict[str, Any]] = []
    for item in items[:2]:
        def xtag(tag: str) -> str:
            node = item.find(tag) or item.find(f"{{http://www.w3.org/2005/Atom}}{tag}")
            return (node.text or "").strip() if node is not None else ""

        title = xtag("title")
        link = xtag("link")
        if not link:
            link_node = item.find("{http://www.w3.org/2005/Atom}link")
            link = link_node.attrib.get("href", "") if link_node is not None else ""
        link = urllib.parse.urljoin(feed_url, link or feed_url)
        if not title or not same_domain(link, base_url):
            continue
        published = xtag("pubDate") or xtag("published") or xtag("updated") or AS_OF_DATE
        out.append(
            {
                "source_id": "company_ir_rss",
                "provider": name,
                "title": f"{symbol} {name}: {title}"[:240],
                "url": link,
                "published_at": published,
                "symbols": [symbol],
                "themes": ["company_ir_update"],
                "language": "zh",
                "region": "tw",
                "source_quality_score": 0.88,
                "entity_linking_confidence": 0.82,
                "spam_filter_status": "clean",
                "domain_allowlist_match": True,
                "raw": {"feed_url": feed_url, "company_url": base_url},
            }
        )
    return out


def tags_query(symbols: list[str]) -> dict[str, list[str]]:
    if not symbols:
        return {}
    placeholders = ",".join(["?"] * len(symbols))
    rows = []
    rows.extend(
        d1(
            f"SELECT symbol, tag, tag_type, weight FROM finlab_taxonomy_tags "
            f"WHERE symbol IN ({placeholders}) "
            "AND ((tag_type='industry' AND source='finlab.security_categories') "
            "OR (tag_type IN ('industry_theme','subindustry') "
            "AND source='finlab.security_industry_themes'))",
            symbols,
            domain="market",
        )
    )
    out: dict[str, list[str]] = defaultdict(list)
    seen: set[tuple[str, str]] = set()
    for row in rows:
        symbol = str(row.get("symbol") or "")
        tag = str(row.get("tag") or "").strip()
        key = (symbol, tag)
        if symbol and tag and key not in seen:
            seen.add(key)
            out[symbol].append(tag)
    return out


def finlab_taxonomy_tags_query(symbols: list[str]) -> dict[str, list[dict[str, Any]]]:
    if not symbols:
        return {}
    placeholders = ",".join(["?"] * len(symbols))
    rows = d1(
        f"""
        SELECT symbol, tag, tag_type, weight
          FROM finlab_taxonomy_tags
         WHERE symbol IN ({placeholders})
           AND ((tag_type='industry' AND source='finlab.security_categories')
             OR (tag_type IN ('industry_theme','subindustry')
                 AND source='finlab.security_industry_themes'))
        """,
        symbols,
        domain="market",
    )
    out: dict[str, list[dict[str, Any]]] = defaultdict(list)
    seen: set[tuple[str, str, str]] = set()
    for row in rows:
        symbol = str(row.get("symbol") or "").strip()
        tag = str(row.get("tag") or "").strip()
        tag_type = str(row.get("tag_type") or "tag").strip()
        if not symbol or not tag:
            continue
        key = (symbol, tag, tag_type)
        if key in seen:
            continue
        seen.add(key)
        try:
            weight = float(row.get("weight") or 1)
        except (TypeError, ValueError):
            weight = 1.0
        out[symbol].append({"tag": tag, "tag_type": tag_type, "weight": weight})
    return out


def build_finlab_taxonomy_theme_rows(
    tags_by_symbol: dict[str, list[dict[str, Any]]],
    *,
    date: str,
    generated_at: str,
) -> list[dict[str, Any]]:
    buckets: dict[str, dict[str, Any]] = {}
    for symbol, tags in tags_by_symbol.items():
        for tag in tags:
            concept = str(tag.get("tag") or "").strip()
            if not concept:
                continue
            bucket = buckets.setdefault(
                concept,
                {"symbols": set(), "tag_types": set(), "score_sum": 0.0},
            )
            bucket["symbols"].add(symbol)
            bucket["tag_types"].add(str(tag.get("tag_type") or "tag"))
            try:
                bucket["score_sum"] += max(0.0, float(tag.get("weight") or 1))
            except (TypeError, ValueError):
                bucket["score_sum"] += 1.0

    rows: list[dict[str, Any]] = []
    for concept, bucket in buckets.items():
        symbols = sorted(bucket["symbols"])
        tag_types = sorted(bucket["tag_types"])
        if not symbols:
            continue
        rows.append(
            {
                "date": date,
                "concept": concept,
                "source": "finlab_taxonomy",
                "score": round(float(bucket["score_sum"]) / max(1, len(symbols)), 6),
                "sentiment_avg": 0,
                "evidence_count": len(symbols),
                "symbols_json": json.dumps(symbols, ensure_ascii=False, sort_keys=True),
                "top_titles": json.dumps(
                    [f"finlab_taxonomy:{','.join(tag_types) or 'tag'}:{len(symbols)} symbols"],
                    ensure_ascii=False,
                ),
                "allowed_use": "taxonomy_context",
                "decision_effect": "context_only",
                "generated_at": generated_at,
            }
        )
    return sorted(rows, key=lambda row: (-int(row["evidence_count"]), str(row["concept"])))


def build_official_items(tags_by_symbol: dict[str, list[str]]) -> list[dict[str, Any]]:
    items: list[dict[str, Any]] = []
    endpoints = [
        ("TWSE", "https://www.twse.com.tw/rwd/zh/announcement/punish?response=json", "twse_disposition"),
        ("TWSE", "https://www.twse.com.tw/rwd/zh/announcement/notice?response=json", "twse_attention"),
    ]
    for provider, url, theme in endpoints:
        try:
            payload = fetch_json(url)
            data = payload.get("data") if isinstance(payload, dict) else []
            if not isinstance(data, list):
                continue
            for row in data:
                if not isinstance(row, list):
                    continue
                symbol = ""
                for value in row:
                    symbol = clean_symbol(value)
                    if symbol:
                        break
                if not symbol:
                    continue
                name = str(row[3] if len(row) > 3 else "").strip()
                pub = roc_to_iso(row[1] if len(row) > 1 else AS_OF_DATE)
                detail = str(row[7] if len(row) > 7 else row[5] if len(row) > 5 else "").strip()
                period = str(row[6] if len(row) > 6 else "").strip()
                items.append(
                    {
                        "source_id": "official_rss",
                        "provider": provider,
                        "title": f"{provider} official {theme}: {symbol} {name} {detail} {period}"[:240],
                        "url": source_url_for(url, symbol),
                        "published_at": pub,
                        "symbols": [symbol],
                        "themes": [theme, *tags_by_symbol.get(symbol, [])[:3]],
                        "language": "zh",
                        "region": "tw",
                        "source_quality_score": 0.95,
                        "entity_linking_confidence": 0.96,
                        "spam_filter_status": "clean",
                        "domain_allowlist_match": True,
                        "raw": {"endpoint": url, "row": row},
                    }
                )
        except Exception as exc:
            print(f"official_fetch_failed {provider} {theme}: {exc}")
    return items


LAST_GDELT_DIAGNOSTICS: dict[str, Any] = {}


def build_gdelt_items(
    recommendations: list[dict[str, Any]],
    tags_by_symbol: dict[str, list[str]],
    *,
    max_symbols: int = 6,
    max_total_items: int = 48,
    now_utc: datetime | None = None,
) -> tuple[list[dict[str, Any]], str]:
    global LAST_GDELT_DIAGNOSTICS
    LAST_GDELT_DIAGNOSTICS = {}
    if os.environ.get("GDELT_FORMAL_SHADOW_ENABLED", "1").lower() in {"0", "false", "no"}:
        return [], "disabled"

    max_symbols = max(0, int(os.environ.get("GDELT_MAX_SYMBOLS", str(max_symbols))))
    max_total_items = max(1, int(os.environ.get("GDELT_MAX_TOTAL_ITEMS", str(max_total_items))))
    max_files = max(1, min(GDELT_RAW_MAX_FILES, int(os.environ.get("GDELT_RAW_MAX_FILES", str(GDELT_RAW_MAX_FILES)))))
    max_workers = max(1, min(12, int(os.environ.get("GDELT_RAW_MAX_WORKERS", "6"))))
    timeout_seconds = max(2, int(os.environ.get("GDELT_FETCH_TIMEOUT_SECONDS", "20")))
    max_total_seconds = max(1.0, float(os.environ.get("GDELT_RAW_MAX_TOTAL_SECONDS", str(GDELT_MAX_TOTAL_SECONDS))))
    effective_now_utc = now_utc if now_utc is not None else datetime.now(timezone.utc)
    if max_symbols <= 0:
        return [], "disabled_max_symbols_0"

    def bounded_bytes_fetcher(url: str, headers: dict[str, str] | None = None) -> bytes:
        file_deadline = time.monotonic() + float(timeout_seconds)
        req = urllib.request.Request(url, headers=headers or {"User-Agent": UA})
        with urllib.request.urlopen(req, timeout=timeout_seconds) as resp:
            chunks_buf: list[bytes] = []
            total_bytes = 0
            while total_bytes < GDELT_MAX_COMPRESSED_BYTES:
                remaining = file_deadline - time.monotonic()
                if remaining <= 0:
                    raise TimeoutError(f"per-file read exceeded {timeout_seconds}s")
                raw_sock = getattr(getattr(resp, "fp", None), "raw", None)
                sock = getattr(raw_sock, "_sock", None)
                if sock is not None and hasattr(sock, "settimeout"):
                    try:
                        sock.settimeout(max(0.1, remaining))
                    except OSError:
                        pass
                chunk = resp.read(min(65536, GDELT_MAX_COMPRESSED_BYTES - total_bytes))
                if not chunk:
                    break
                chunks_buf.append(chunk)
                total_bytes += len(chunk)
            return b"".join(chunks_buf)

    try:
        items, status, diagnostics = fetch_gdelt_raw_gkg_events(
            as_of_date=AS_OF_DATE,
            recommendations=recommendations,
            tags_by_symbol=tags_by_symbol,
            max_symbols=max_symbols,
            max_files=max_files,
            max_total_items=max_total_items,
            min_success_ratio=GDELT_MIN_SUCCESS_RATIO,
            timeout_seconds=timeout_seconds,
            max_total_seconds=max_total_seconds,
            max_workers=max_workers,
            now_utc=effective_now_utc,
            bytes_fetcher=bounded_bytes_fetcher,
        )
    except Exception as exc:
        reason = format_gdelt_failure_reason(exc, max_len=GDELT_REASON_MAX_LEN)
        LAST_GDELT_DIAGNOSTICS = {
            "files_attempted": 0,
            "files_ok": 0,
            "files_failed": 0,
            "files_skipped": 0,
            "aborted_by": None,
            "reason": reason,
        }
        return [], "fetch_failed"

    LAST_GDELT_DIAGNOSTICS = diagnostics
    return items, status


def build_gdelt_status_d1_row(status: str, reason: str = "") -> dict[str, Any]:
    """Record GDELT fetch failure/status as a non-accepted (accepted=0) audit row, never an event."""
    clipped_reason = str(reason or "").strip()[:GDELT_REASON_MAX_LEN]
    payload = {
        "source_id": "gdelt_events",
        "source_kind": "global_event_graph_status",
        "status": status,
        "reason": clipped_reason,
        "formal_shadow": True,
        "decision_effect": "risk_context_only",
        "generated_at": GENERATED_AT,
        "diagnostics": dict(LAST_GDELT_DIAGNOSTICS),
    }
    return {
        "source_id": "gdelt_events",
        "source_kind": "global_event_graph_status",
        "title": f"GDELT formal shadow status: {status}",
        "published_at": AS_OF_DATE,
        "source_url": f"{GDELT_GKG_BASE_URL}/#status={status}&date={AS_OF_DATE}",
        "symbols_json": "[]",
        "themes_json": json.dumps(["global_event_pressure"], ensure_ascii=False),
        "allowed_use": "shadow_global_event_context",
        "decision_effect": "risk_context_only",
        "source_quality_score": 0.0,
        "entity_linking_confidence": 0.0,
        "spam_filter_status": "fetch_failed" if status == "fetch_failed" else "status_only",
        "accepted": 0,
        "packet_checksum": GENERATED_AT,
        "raw_json": json.dumps(payload, ensure_ascii=False, sort_keys=True, default=str),
    }


def load_company_ir_allowlist(
    tags_by_symbol: dict[str, list[str]],
    target_symbols: set[str],
) -> tuple[list[dict[str, Any]], str]:
    """Load first-party IR feeds only from an explicit curated allowlist.

    The previous automatic company-site feed guessing produced stale 2021 rows.
    Keeping this allowlist-only prevents noisy first-party evidence from entering
    production theme features.
    """
    allowlist_path = os.environ.get("COMPANY_IR_ALLOWLIST_JSON")
    if not allowlist_path:
        return [], "disabled_pending_allowlist"
    path = Path(allowlist_path)
    if not path.exists():
        return [], "allowlist_file_missing"
    payload = json.loads(path.read_text(encoding="utf-8-sig"))
    entries = payload.get("feeds") if isinstance(payload, dict) else payload
    if not isinstance(entries, list):
        return [], "allowlist_invalid"

    items: list[dict[str, Any]] = []
    for entry in entries:
        if not isinstance(entry, dict):
            continue
        symbol = str(entry.get("symbol") or "").strip()
        feed_url = str(entry.get("feed_url") or "").strip()
        if not symbol or symbol not in target_symbols or not feed_url:
            continue
        base_url = normalize_base_url(str(entry.get("base_url") or feed_url))
        if not same_domain(feed_url, base_url):
            continue
        try:
            text, _ = fetch_text(feed_url, timeout=8, limit=500_000)
            rows = parse_feed_items(feed_url, text, base_url, symbol, str(entry.get("name") or symbol))
            for row in rows:
                row["themes"] = ["company_ir_update", *tags_by_symbol.get(symbol, [])[:3]]
            items.extend(rows)
        except Exception:
            continue
    return items, "ok" if items else "no_rows_from_allowlist"


def build_stock_features(
    theme_rows: list[dict[str, Any]],
    tags_by_symbol: dict[str, list[str]],
    target_symbols: set[str],
) -> list[dict[str, Any]]:
    tag_to_symbols: dict[str, set[str]] = defaultdict(set)
    for symbol, tags in tags_by_symbol.items():
        if symbol in target_symbols:
            for tag in tags:
                tag_to_symbols[tag].add(symbol)
    for row in theme_rows:
        concept = str(row.get("concept") or "")
        try:
            symbols = json.loads(row.get("symbols_json") or "[]")
        except Exception:
            symbols = []
        for symbol in symbols:
            if symbol in target_symbols:
                tag_to_symbols[concept].add(symbol)

    features: dict[tuple[str, str, str], dict[str, Any]] = {}
    for row in theme_rows:
        concept = str(row.get("concept") or "").strip()
        for symbol in tag_to_symbols.get(concept, set()):
            key = (str(row["date"]), symbol, concept)
            source = str(row.get("source") or "unknown")
            contribution = float(row.get("score") or 0)
            titles = json.loads(row.get("top_titles") or "[]")
            if key in features:
                existing = features[key]
                breakdown = json.loads(existing["source_breakdown_json"])
                breakdown[source] = round(float(breakdown.get(source, 0)) + contribution, 6)
                existing["score"] = round(float(existing["score"]) + contribution, 6)
                existing["evidence_count"] = int(existing["evidence_count"]) + int(row.get("evidence_count") or 1)
                existing["source_breakdown_json"] = json.dumps(breakdown, ensure_ascii=False, sort_keys=True)
                existing["top_titles"] = json.dumps((json.loads(existing["top_titles"]) + titles)[:5], ensure_ascii=False)
            else:
                features[key] = {
                    "date": row["date"],
                    "symbol": symbol,
                    "concept": concept,
                    "score": round(contribution, 6),
                    "evidence_count": int(row.get("evidence_count") or 1),
                    "source_breakdown_json": json.dumps({source: contribution}, ensure_ascii=False, sort_keys=True),
                    "top_titles": json.dumps(titles[:5], ensure_ascii=False),
                    "generated_at": row["generated_at"],
                }
    return list(features.values())


def upsert_external(rows: list[dict[str, Any]]) -> None:
    columns = (
        "source_id", "source_kind", "title", "published_at", "source_url", "symbols_json", "themes_json",
        "allowed_use", "decision_effect", "source_quality_score", "entity_linking_confidence",
        "spam_filter_status", "accepted", "packet_checksum", "raw_json",
    )
    unique_rows = dedupe_rows(rows, ("source_id", "source_url", "published_at"))
    for batch in chunks(unique_rows, len(columns)):
        values = ", ".join(["(" + ", ".join(["?"] * len(columns)) + ")"] * len(batch))
        params = [row.get(column) for row in batch for column in columns]
        d1(
            f"""
            WITH incoming ({", ".join(columns)}) AS (
              VALUES {values}
            )
            INSERT INTO external_evidence_items (
              source_id, source_kind, title, published_at, source_url, symbols_json, themes_json,
              allowed_use, decision_effect, source_quality_score, entity_linking_confidence,
              spam_filter_status, accepted, packet_checksum, raw_json
            )
            SELECT i.source_id, i.source_kind, i.title, i.published_at, i.source_url,
                   i.symbols_json, i.themes_json, i.allowed_use, i.decision_effect,
                   i.source_quality_score, i.entity_linking_confidence, i.spam_filter_status,
                   i.accepted, i.packet_checksum, i.raw_json
              FROM incoming i
             WHERE NOT EXISTS (
               SELECT 1
                 FROM external_evidence_items existing
                WHERE existing.source_id = i.source_id
                  AND existing.source_url = i.source_url
                  AND existing.published_at = i.published_at
                LIMIT 1
             )
            """,
            params,
            domain="market",
        )
        D1_STATS["write_batches"] += 1
        D1_STATS["rows_submitted"] += len(batch)


def upsert_theme(rows: list[dict[str, Any]]) -> None:
    columns = (
        "date", "concept", "source", "score", "sentiment_avg", "evidence_count", "symbols_json",
        "top_titles", "allowed_use", "decision_effect", "generated_at",
    )
    unique_rows = dedupe_rows(rows, ("date", "concept", "source"))
    for batch in chunks(unique_rows, len(columns)):
        values = ", ".join(["(" + ", ".join(["?"] * len(columns)) + ")"] * len(batch))
        params = [row.get(column) for row in batch for column in columns]
        d1(
            f"""
            INSERT INTO theme_signals (
              date, concept, source, score, sentiment_avg, evidence_count, symbols_json,
              top_titles, allowed_use, decision_effect, generated_at
            )
            VALUES {values}
            ON CONFLICT(date, concept, source) DO UPDATE SET
              score=excluded.score,
              sentiment_avg=excluded.sentiment_avg,
              evidence_count=excluded.evidence_count,
              symbols_json=excluded.symbols_json,
              top_titles=excluded.top_titles,
              allowed_use=excluded.allowed_use,
              decision_effect=excluded.decision_effect,
              generated_at=excluded.generated_at
            """,
            params,
            domain="market",
        )
        D1_STATS["write_batches"] += 1
        D1_STATS["rows_submitted"] += len(batch)


def upsert_features(rows: list[dict[str, Any]]) -> None:
    columns = (
        "date", "symbol", "concept", "score", "evidence_count", "source_breakdown_json",
        "top_titles", "generated_at",
    )
    unique_rows = dedupe_rows(rows, ("date", "symbol", "concept"))
    for batch in chunks(unique_rows, len(columns)):
        values = ", ".join(["(" + ", ".join(["?"] * len(columns)) + ")"] * len(batch))
        params = [row.get(column) for row in batch for column in columns]
        d1(
            f"""
            INSERT INTO stock_theme_features (
              date, symbol, concept, score, evidence_count, source_breakdown_json,
              top_titles, generated_at
            )
            VALUES {values}
            ON CONFLICT(date, symbol, concept) DO UPDATE SET
              score=excluded.score,
              evidence_count=excluded.evidence_count,
              source_breakdown_json=excluded.source_breakdown_json,
              top_titles=excluded.top_titles,
              generated_at=excluded.generated_at
            """,
            params,
            domain="market",
        )
        D1_STATS["write_batches"] += 1
        D1_STATS["rows_submitted"] += len(batch)


def upsert_quality(
    source: str,
    dataset: str,
    rows: int,
    latest: str | None,
    confidence: float | None,
    root_cause: str = "ok",
    extra_metrics: dict[str, Any] | None = None,
) -> None:
    freshness_status = "present" if rows > 0 else "missing"
    missing_rate = 0 if rows > 0 else 1
    if source == "company_ir_rss" and root_cause == "disabled_pending_allowlist":
        freshness_status = "disabled_pending_allowlist"
    if source == "gdelt_events" and root_cause != "ok":
        if rows > 0:
            freshness_status = "degraded_context_only"
            missing_rate = 0.5
        elif "fetch_failed" in root_cause:
            freshness_status = "fetch_failed"
            missing_rate = 1
    if rows > 0 and latest:
        parsed_date = str(latest)[:10]
        if re.match(r"^\d{4}-\d{2}-\d{2}$", parsed_date):
            try:
                latest_day = datetime.fromisoformat(parsed_date).date()
                as_of_day = datetime.fromisoformat(AS_OF_DATE[:10]).date()
                if latest_day < as_of_day - timedelta(days=4):
                    freshness_status = "stale"
            except ValueError:
                freshness_status = "invalid_date"
    metrics_payload: dict[str, Any] = {
        "rows": rows,
        "root_cause": root_cause,
        "generated_at": GENERATED_AT,
    }
    if extra_metrics:
        metrics_payload.update(extra_metrics)
    d1(
        """
        INSERT INTO source_quality_metrics (
          source, dataset, as_of_date, freshness_status, missing_rate, duplicate_rate,
          schema_drift_status, entity_link_confidence, latest_materialization, metrics_json
        )
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(source, dataset, as_of_date) DO UPDATE SET
          freshness_status=excluded.freshness_status,
          missing_rate=excluded.missing_rate,
          duplicate_rate=excluded.duplicate_rate,
          schema_drift_status=excluded.schema_drift_status,
          entity_link_confidence=excluded.entity_link_confidence,
          latest_materialization=excluded.latest_materialization,
          metrics_json=excluded.metrics_json
        """,
        [
            source,
            dataset,
            AS_OF_DATE,
            freshness_status,
            missing_rate,
            0,
            "ok",
            confidence,
            latest or GENERATED_AT,
            json.dumps(metrics_payload, ensure_ascii=False, sort_keys=True),
        ],
        domain="market",
    )


def count_generated_rows(table: str, dates: list[str]) -> int:
    """Rows this run wrote, via the date index: generated_at is unique to the run
    and every row it wrote has one of these dates (generated_at alone is unindexed
    and scanned ~1.09M rows per run)."""
    total = 0
    batch = D1_MAX_BOUND_PARAMS - 1
    for index in range(0, len(dates), batch):
        chunk = dates[index:index + batch]
        rows = d1(
            f"SELECT COUNT(*) AS n FROM {table} WHERE date IN ({', '.join(['?'] * len(chunk))}) AND generated_at=?",
            [*chunk, GENERATED_AT],
            domain="market",
        )
        total += int((rows[0] if rows else {}).get("n") or 0)
    return total


def build_materialization_receipt(
    expected_theme_rows: int,
    expected_feature_rows: int,
    *,
    theme_dates: list[str],
    feature_dates: list[str],
    recommendation_symbols: int | None = None,
) -> dict[str, Any]:
    rows = d1(
        """
        SELECT COUNT(*) AS quality_rows FROM source_quality_metrics
         WHERE as_of_date=?
           AND source IN ('official_rss','company_ir_rss','gdelt_events')
        """,
        [AS_OF_DATE],
        domain="market",
    )
    actual = rows[0] if rows else {}
    actual_theme = count_generated_rows("theme_signals", theme_dates)
    actual_features = count_generated_rows("stock_theme_features", feature_dates)
    quality_rows = int(actual.get("quality_rows") or 0)
    written = (
        actual_theme == expected_theme_rows
        and actual_features == expected_feature_rows
        and quality_rows == 3
    )
    # 0 recommendations means 0 expected stock_theme_features: every write matched, yet nothing was
    # materialized for the target date (it read before the evening chain wrote daily_recommendations).
    awaiting = written and recommendation_symbols == 0
    return {
        "status": "awaiting_recommendations" if awaiting else "ready" if written else "incomplete",
        "recommendation_symbols": recommendation_symbols,
        "target_date": TARGET_DATE,
        "as_of_date": AS_OF_DATE,
        "generated_at": GENERATED_AT,
        "expected_theme_rows": expected_theme_rows,
        "actual_theme_rows": actual_theme,
        "expected_feature_rows": expected_feature_rows,
        "actual_feature_rows": actual_features,
        "source_quality_rows": quality_rows,
    }


def main() -> dict[str, Any]:
    started = time.perf_counter()
    reset_d1_stats()
    d1("SELECT 1 AS ok", domain="core")
    resolve_run_dates()
    recommendations = d1(
        "SELECT symbol, name, market_segment, score FROM daily_recommendations WHERE date=? ORDER BY rank ASC LIMIT 80",
        [TARGET_DATE],
        domain="core",
    )
    symbols = [str(row.get("symbol")) for row in recommendations if row.get("symbol")]
    target_symbols = set(symbols)
    tags_by_symbol = tags_query(symbols)
    finlab_tags_by_symbol = finlab_taxonomy_tags_query(symbols)

    official_items = build_official_items(tags_by_symbol)

    company_ir_items, company_ir_status = load_company_ir_allowlist(tags_by_symbol, target_symbols)
    gdelt_items, gdelt_status = build_gdelt_items(recommendations, tags_by_symbol)
    gdelt_reason = str(LAST_GDELT_DIAGNOSTICS.get("reason") or "")[:GDELT_REASON_MAX_LEN]

    packet = build_external_evidence_runtime_packet(
        gdelt_items=gdelt_items,
        official_items=official_items,
        company_ir_items=company_ir_items,
        generated_at=GENERATED_AT,
    )
    evidence_rows = external_evidence_item_d1_rows(packet)
    if not gdelt_items and gdelt_status not in {"disabled", "disabled_max_symbols_0"}:
        evidence_rows.append(build_gdelt_status_d1_row(gdelt_status, gdelt_reason))
    external_theme_rows = theme_signal_d1_rows(packet["runtime"]["theme_signals"])
    taxonomy_theme_rows = build_finlab_taxonomy_theme_rows(
        finlab_tags_by_symbol,
        date=TARGET_DATE,
        generated_at=GENERATED_AT,
    )
    theme_rows = [*external_theme_rows, *taxonomy_theme_rows]
    feature_rows = build_stock_features(theme_rows, tags_by_symbol, target_symbols)

    upsert_external(evidence_rows)
    upsert_theme(theme_rows)
    upsert_features(feature_rows)

    by_source: dict[str, int] = defaultdict(int)
    latest_by_source: dict[str, str] = {}
    confidence_by_source: dict[str, list[float]] = defaultdict(list)
    for row in evidence_rows:
        source = str(row.get("source_id") or "unknown")
        if int(row.get("accepted") or 0) != 1:
            continue
        by_source[source] += 1
        published_at = str(row.get("published_at") or "")
        if published_at and published_at > latest_by_source.get(source, ""):
            latest_by_source[source] = published_at
        try:
            confidence_by_source[source].append(float(row.get("entity_linking_confidence") or 0))
        except Exception:
            pass

    for source, dataset in [
        ("official_rss", "official_event_evidence"),
        ("company_ir_rss", "company_first_party_feed"),
        ("gdelt_events", "global_event_pressure"),
    ]:
        confidences = confidence_by_source.get(source) or []
        avg_confidence = round(sum(confidences) / len(confidences), 4) if confidences else None
        root = "ok"
        if source == "company_ir_rss" and company_ir_status != "ok":
            root = company_ir_status
        elif source == "gdelt_events" and gdelt_status != "ok":
            root = f"formal_shadow_{gdelt_status}"
        elif by_source.get(source, 0) == 0:
            root = "no_accepted_rows"
        extra_metrics: dict[str, Any] | None = None
        if source == "gdelt_events":
            extra_metrics = {
                "files_attempted": LAST_GDELT_DIAGNOSTICS.get("files_attempted"),
                "files_ok": LAST_GDELT_DIAGNOSTICS.get("files_ok"),
                "files_failed": LAST_GDELT_DIAGNOSTICS.get("files_failed"),
            }
            if gdelt_reason:
                extra_metrics["reason"] = gdelt_reason
        upsert_quality(
            source,
            dataset,
            by_source.get(source, 0),
            latest_by_source.get(source),
            avg_confidence,
            root,
            extra_metrics=extra_metrics,
        )

    expected_theme_rows = len(dedupe_rows(theme_rows, ("date", "concept", "source")))
    expected_feature_rows = len(dedupe_rows(feature_rows, ("date", "symbol", "concept")))
    materialization_receipt = build_materialization_receipt(
        expected_theme_rows,
        expected_feature_rows,
        theme_dates=sorted({str(row.get("date")) for row in theme_rows}),
        feature_dates=sorted({str(row.get("date")) for row in feature_rows}),
        recommendation_symbols=len(symbols),
    )
    if materialization_receipt["status"] == "incomplete":
        raise RuntimeError(
            "external evidence materialization incomplete: "
            + json.dumps(materialization_receipt, ensure_ascii=False, sort_keys=True)
        )

    post = d1(
        """
        SELECT source_id, COUNT(*) AS rows,
               SUM(CASE WHEN accepted=1 THEN 1 ELSE 0 END) AS accepted,
               MAX(published_at) AS latest
        FROM external_evidence_items
        GROUP BY source_id
        ORDER BY source_id
        """,
        domain="market",
    )
    quality = d1(
        """
        SELECT source, dataset, freshness_status, missing_rate, entity_link_confidence,
               latest_materialization, metrics_json
        FROM source_quality_metrics
        WHERE source IN ('official_rss','company_ir_rss','gdelt_events')
        ORDER BY source, dataset
        """,
        domain="market",
    )
    result = {
        "status": "ok" if materialization_receipt["status"] == "ready" else materialization_receipt["status"],
        "target_date": TARGET_DATE,
        "as_of_date": AS_OF_DATE,
        "recommendation_symbols": len(symbols),
        "official_items_built": len(official_items),
        "company_ir_items_built": len(company_ir_items),
        "company_ir_status": company_ir_status,
        "gdelt_items_built": len(gdelt_items),
        "gdelt_status": gdelt_status,
        "gdelt_reason": gdelt_reason or None,
        "gdelt_diagnostics": dict(LAST_GDELT_DIAGNOSTICS),
        "packet_quality": packet.get("quality_summary"),
        "evidence_rows_written_or_existing": len(evidence_rows),
        "external_theme_rows_upserted": len(external_theme_rows),
        "finlab_taxonomy_theme_rows_upserted": len(taxonomy_theme_rows),
        "theme_rows_upserted": len(theme_rows),
        "stock_theme_features_upserted": len(feature_rows),
        "post_external_evidence_by_source": post,
        "source_quality_metrics": quality,
        "materialization_receipt": materialization_receipt,
        "d1_stats": dict(D1_STATS),
        "duration_ms": int((time.perf_counter() - started) * 1000),
    }
    print(json.dumps(result, ensure_ascii=False, indent=2, sort_keys=True))
    return result


if __name__ == "__main__":
    main()


# PG-native SQL constants (Card #955 P2 Phase 1 — not wired into live execution)

RESOLVE_RUN_DATES_LATEST_PG_SQL = (
    "SELECT MAX(date) AS date "
    "FROM core.daily_recommendations "
    "WHERE signal IS NOT NULL "
    "AND confidence IS NOT NULL "
    "AND score_components LIKE '%score_v2%'"
)

# Deterministic tie-breakers `, score DESC, id ASC` match SQLite's `idx_rec_date_rank_score`
# index order (CR r1 F3) because `daily_recommendations` has UNIQUE(date, stock_id), not UNIQUE(date, rank).
MAIN_RECOMMENDATIONS_BY_DATE_PG_SQL = (
    "SELECT symbol, name, market_segment, score "
    "FROM core.daily_recommendations "
    "WHERE date = $1 ORDER BY rank ASC, score DESC, id ASC LIMIT 80"
)

# SPEC concurrency rule #2/#4: `market.external_evidence_items` has no UNIQUE(source_id, source_url, published_at);
# Phase 2 callers MUST run `SET LOCAL lock_timeout = '5s'` + `UPSERT_EXTERNAL_LOCK_PG_SQL` as the
# first statement in the transaction before `build_upsert_external_pg_sql(...)` to prevent concurrent
# NOT EXISTS duplicate inserts under PG READ COMMITTED.
UPSERT_EXTERNAL_LOCK_KEY = "market:external_evidence_items:upsert"
UPSERT_EXTERNAL_LOCK_TIMEOUT_PG_SQL = "SET LOCAL lock_timeout = '5s'"
UPSERT_EXTERNAL_LOCK_PG_SQL = "SELECT pg_advisory_xact_lock(hashtext($1::text))"


def build_tags_query_pg_sql(symbol_count: int) -> str:
    if symbol_count <= 0:
        raise ValueError("symbol_count must be positive")
    placeholders = ",".join(f"${idx}" for idx in range(1, symbol_count + 1))
    return (
        "SELECT symbol, tag, tag_type, weight FROM market.finlab_taxonomy_tags "
        f"WHERE symbol IN ({placeholders}) "
        "AND ((tag_type = 'industry' AND source = 'finlab.security_categories') "
        "OR (tag_type IN ('industry_theme', 'subindustry') "
        "AND source = 'finlab.security_industry_themes'))"
    )


def build_finlab_taxonomy_tags_query_pg_sql(symbol_count: int) -> str:
    if symbol_count <= 0:
        raise ValueError("symbol_count must be positive")
    placeholders = ",".join(f"${idx}" for idx in range(1, symbol_count + 1))
    return (
        "SELECT symbol, tag, tag_type, weight "
        "FROM market.finlab_taxonomy_tags "
        f"WHERE symbol IN ({placeholders}) "
        "AND ((tag_type = 'industry' AND source = 'finlab.security_categories') "
        "OR (tag_type IN ('industry_theme', 'subindustry') "
        "AND source = 'finlab.security_industry_themes'))"
    )


def build_upsert_external_pg_sql(row_count: int) -> str:
    if row_count <= 0:
        raise ValueError("row_count must be positive")
    casts = (
        "text", "text", "text", "text", "text", "text", "text",
        "text", "text", "double precision", "double precision",
        "text", "bigint", "text", "text",
    )
    width = len(casts)
    row_tuples = []
    for row_idx in range(row_count):
        base = row_idx * width
        cols_expr = ", ".join(f"${base + col_idx + 1}::{ctype}" for col_idx, ctype in enumerate(casts))
        row_tuples.append(f"({cols_expr})")
    values_sql = ", ".join(row_tuples)
    return (
        "WITH incoming ("
        "source_id, source_kind, title, published_at, source_url, symbols_json, themes_json, "
        "allowed_use, decision_effect, source_quality_score, entity_linking_confidence, "
        "spam_filter_status, accepted, packet_checksum, raw_json"
        f") AS (VALUES {values_sql}) "
        "INSERT INTO market.external_evidence_items ("
        "source_id, source_kind, title, published_at, source_url, symbols_json, themes_json, "
        "allowed_use, decision_effect, source_quality_score, entity_linking_confidence, "
        "spam_filter_status, accepted, packet_checksum, raw_json"
        ") "
        "SELECT i.source_id, i.source_kind, i.title, i.published_at, i.source_url, "
        "i.symbols_json, i.themes_json, i.allowed_use, i.decision_effect, "
        "i.source_quality_score, i.entity_linking_confidence, i.spam_filter_status, "
        "i.accepted, i.packet_checksum, i.raw_json "
        "FROM incoming AS i "
        "WHERE NOT EXISTS ("
        "SELECT 1 FROM market.external_evidence_items AS existing "
        "WHERE existing.source_id = i.source_id "
        "AND existing.source_url = i.source_url "
        "AND existing.published_at = i.published_at "
        "LIMIT 1"
        ")"
    )


def build_upsert_theme_pg_sql(row_count: int) -> str:
    if row_count <= 0:
        raise ValueError("row_count must be positive")
    width = 11
    row_tuples = [
        "(" + ", ".join(f"${row_idx * width + col_idx + 1}" for col_idx in range(width)) + ")"
        for row_idx in range(row_count)
    ]
    values_sql = ", ".join(row_tuples)
    return (
        "INSERT INTO market.theme_signals ("
        "date, concept, source, score, sentiment_avg, evidence_count, symbols_json, "
        "top_titles, allowed_use, decision_effect, generated_at"
        f") VALUES {values_sql} "
        "ON CONFLICT (date, concept, source) DO UPDATE SET "
        "score = EXCLUDED.score, "
        "sentiment_avg = EXCLUDED.sentiment_avg, "
        "evidence_count = EXCLUDED.evidence_count, "
        "symbols_json = EXCLUDED.symbols_json, "
        "top_titles = EXCLUDED.top_titles, "
        "allowed_use = EXCLUDED.allowed_use, "
        "decision_effect = EXCLUDED.decision_effect, "
        "generated_at = EXCLUDED.generated_at"
    )


def build_upsert_features_pg_sql(row_count: int) -> str:
    if row_count <= 0:
        raise ValueError("row_count must be positive")
    width = 8
    row_tuples = [
        "(" + ", ".join(f"${row_idx * width + col_idx + 1}" for col_idx in range(width)) + ")"
        for row_idx in range(row_count)
    ]
    values_sql = ", ".join(row_tuples)
    return (
        "INSERT INTO market.stock_theme_features ("
        "date, symbol, concept, score, evidence_count, source_breakdown_json, "
        "top_titles, generated_at"
        f") VALUES {values_sql} "
        "ON CONFLICT (date, symbol, concept) DO UPDATE SET "
        "score = EXCLUDED.score, "
        "evidence_count = EXCLUDED.evidence_count, "
        "source_breakdown_json = EXCLUDED.source_breakdown_json, "
        "top_titles = EXCLUDED.top_titles, "
        "generated_at = EXCLUDED.generated_at"
    )


UPSERT_QUALITY_PG_SQL = (
    "INSERT INTO market.source_quality_metrics (\n"
    "  source, dataset, as_of_date, freshness_status, missing_rate, duplicate_rate,\n"
    "  schema_drift_status, entity_link_confidence, latest_materialization, metrics_json\n"
    ") VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)\n"
    "ON CONFLICT (source, dataset, as_of_date) DO UPDATE SET\n"
    "  freshness_status = EXCLUDED.freshness_status,\n"
    "  missing_rate = EXCLUDED.missing_rate,\n"
    "  duplicate_rate = EXCLUDED.duplicate_rate,\n"
    "  schema_drift_status = EXCLUDED.schema_drift_status,\n"
    "  entity_link_confidence = EXCLUDED.entity_link_confidence,\n"
    "  latest_materialization = EXCLUDED.latest_materialization,\n"
    "  metrics_json = EXCLUDED.metrics_json"
)


def build_count_generated_theme_signals_pg_sql(date_count: int) -> str:
    if date_count <= 0:
        raise ValueError("date_count must be positive")
    placeholders = ", ".join(f"${idx}" for idx in range(1, date_count + 1))
    return (
        f"SELECT COUNT(*) AS n FROM market.theme_signals "
        f"WHERE date IN ({placeholders}) AND generated_at = ${date_count + 1}"
    )


def build_count_generated_stock_theme_features_pg_sql(date_count: int) -> str:
    if date_count <= 0:
        raise ValueError("date_count must be positive")
    placeholders = ", ".join(f"${idx}" for idx in range(1, date_count + 1))
    return (
        f"SELECT COUNT(*) AS n FROM market.stock_theme_features "
        f"WHERE date IN ({placeholders}) AND generated_at = ${date_count + 1}"
    )


RECEIPT_SOURCE_QUALITY_COUNT_PG_SQL = (
    "SELECT COUNT(*) AS quality_rows FROM market.source_quality_metrics "
    "WHERE as_of_date = $1 "
    "AND source IN ('official_rss', 'company_ir_rss', 'gdelt_events')"
)

POST_EXTERNAL_EVIDENCE_SUMMARY_PG_SQL = (
    "SELECT source_id, COUNT(*) AS rows, "
    "SUM(CASE WHEN accepted = 1 THEN 1 ELSE 0 END) AS accepted, "
    "MAX(published_at) AS latest "
    "FROM market.external_evidence_items "
    "GROUP BY source_id "
    "ORDER BY source_id ASC"
)

# `, as_of_date DESC` matches SQLite, which reads idx_source_quality_metrics_source for this query.
POST_SOURCE_QUALITY_METRICS_PG_SQL = (
    "SELECT source, dataset, freshness_status, missing_rate, entity_link_confidence, "
    "latest_materialization, metrics_json "
    "FROM market.source_quality_metrics "
    "WHERE source IN ('official_rss', 'company_ir_rss', 'gdelt_events') "
    "ORDER BY source ASC, dataset ASC, as_of_date DESC"
)
