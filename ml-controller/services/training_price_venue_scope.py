"""Evidence-bound ROTC-to-listed scope for prior price eligibility comparison."""
from __future__ import annotations

import hashlib
import html
import json
import math
import re
from datetime import date, datetime
from pathlib import Path
from urllib.parse import urlparse


FINLAB_EVIDENCE_SCHEMA = "finlab-listing-evidence-v1"
FINLAB_RAW_EVIDENCE_SCHEMA = "finlab-listing-evidence-raw-v1"
FINLAB_MARKET_MAP = {"sii": ("TWSE", "上市日期"), "otc": ("OTC", "上櫃日期")}
FINLAB_EVIDENCE_KEYS = frozenset({
    "schema",
    "symbol",
    "security_categories_market",
    "first_price_date",
    "listing_date_field",
    "listing_date",
    "sha256",
})


def digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, ensure_ascii=False,
                                     separators=(",", ":"), allow_nan=False).encode()).hexdigest()


def _date(value):
    if not isinstance(value, str) or date.fromisoformat(value).isoformat() != value:
        raise ValueError("price_venue_date_invalid")
    return value


def _sha256_hex(value):
    if not isinstance(value, str) or not re.fullmatch(r"[0-9a-f]{64}", value) or value == "0" * 64:
        raise ValueError("price_venue_finlab_sha256_invalid")
    return value


def _canonical_raw_value(value):
    if value is None or isinstance(value, bool):
        return value
    if isinstance(value, datetime):
        return value.isoformat()
    if isinstance(value, date):
        return value.isoformat()
    if hasattr(value, "item") and callable(value.item):
        try:
            value = value.item()
        except Exception:
            pass
    if isinstance(value, float):
        if math.isnan(value) or math.isinf(value):
            return None
        return value
    if isinstance(value, (int, str)):
        return value
    if isinstance(value, dict):
        return {str(k): _canonical_raw_value(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_canonical_raw_value(v) for v in value]
    # pandas.NaT / pd.NA / similar sentinel values
    if str(value) in ("NaT", "<NA>", "nan", "NaN"):
        return None
    return str(value)


def finlab_listing_evidence_sha256(
    *,
    symbol: str,
    security_categories_row: dict,
    company_basic_info_row: dict,
    first_price_date: str,
) -> str:
    """Deterministic sha256 over the raw FinLab rows without storing raw rows in git."""
    if not isinstance(symbol, str) or not re.fullmatch(r"[0-9]{4,6}", symbol):
        raise ValueError("price_venue_owner_duplicate_or_invalid")
    if not isinstance(security_categories_row, dict) or not isinstance(company_basic_info_row, dict):
        raise ValueError("price_venue_finlab_raw_rows_invalid")
    return digest({
        "schema": FINLAB_RAW_EVIDENCE_SCHEMA,
        "symbol": symbol,
        "security_categories_row": _canonical_raw_value(security_categories_row),
        "company_basic_info_row": _canonical_raw_value(company_basic_info_row),
        "first_price_date": _date(first_price_date),
    })


def build_finlab_listing_evidence(
    *,
    symbol: str,
    security_categories_row: dict,
    company_basic_info_row: dict,
    first_price_date: str,
) -> dict:
    """Construct a verified finlab-listing-evidence-v1 registry entry from raw FinLab rows."""
    if not isinstance(symbol, str) or not re.fullmatch(r"[0-9]{4,6}", symbol):
        raise ValueError("price_venue_owner_duplicate_or_invalid")
    if not isinstance(security_categories_row, dict) or not isinstance(company_basic_info_row, dict):
        raise ValueError("price_venue_finlab_raw_rows_invalid")
    sec_sym = str(security_categories_row.get("stock_id") or security_categories_row.get("symbol") or "").strip()
    cbi_sym = str(company_basic_info_row.get("stock_id") or company_basic_info_row.get("symbol") or "").strip()
    if (sec_sym and sec_sym != symbol) or (cbi_sym and cbi_sym != symbol):
        raise ValueError("price_venue_finlab_owner_mismatch")
    sec_market = str(security_categories_row.get("market") or "").strip()
    mapped = FINLAB_MARKET_MAP.get(sec_market)
    if mapped is None:
        raise ValueError("price_venue_finlab_market_mismatch")
    market, date_field = mapped
    raw_listing = _canonical_raw_value(company_basic_info_row.get(date_field))
    listing_date = _date(str(raw_listing).strip()[:10] if raw_listing is not None else None)
    first_day = _date(first_price_date)
    if first_day != listing_date:
        raise ValueError("price_venue_finlab_first_price_date_mismatch")
    sha = finlab_listing_evidence_sha256(
        symbol=symbol,
        security_categories_row=security_categories_row,
        company_basic_info_row=company_basic_info_row,
        first_price_date=first_day,
    )
    entry = {
        "symbol": symbol,
        "market": market,
        "listed_from": listing_date,
        "evidence": {
            "schema": FINLAB_EVIDENCE_SCHEMA,
            "symbol": symbol,
            "security_categories_market": sec_market,
            "first_price_date": first_day,
            "listing_date_field": date_field,
            "listing_date": listing_date,
            "sha256": sha,
        },
    }
    _verify_entry(entry)
    return entry


def verify_finlab_listing_evidence_raw(
    entry: dict,
    *,
    security_categories_row: dict,
    company_basic_info_row: dict,
    first_price_date: str,
) -> None:
    """Re-verify a stored finlab-listing-evidence-v1 entry against raw FinLab rows."""
    _verify_entry(entry)
    expected = build_finlab_listing_evidence(
        symbol=entry["symbol"],
        security_categories_row=security_categories_row,
        company_basic_info_row=company_basic_info_row,
        first_price_date=first_price_date,
    )
    if entry["evidence"]["sha256"] != expected["evidence"]["sha256"]:
        raise ValueError("price_venue_finlab_raw_sha256_mismatch")
    if entry != expected:
        raise ValueError("price_venue_finlab_raw_evidence_mismatch")


def _verify_finlab_evidence(entry: dict, symbol: str, effective: str) -> None:
    evidence = entry["evidence"]
    if set(evidence.keys()) != FINLAB_EVIDENCE_KEYS:
        raise ValueError("price_venue_finlab_evidence_keys_invalid")
    if evidence.get("symbol") != symbol:
        raise ValueError("price_venue_finlab_owner_mismatch")
    sec_market = evidence.get("security_categories_market")
    mapped = FINLAB_MARKET_MAP.get(sec_market) if isinstance(sec_market, str) else None
    if mapped is None or mapped[0] != entry.get("market"):
        raise ValueError("price_venue_finlab_market_mismatch")
    expected_field = mapped[1]
    if evidence.get("listing_date_field") != expected_field:
        raise ValueError("price_venue_finlab_listing_date_mismatch")
    if _date(evidence.get("listing_date")) != effective:
        raise ValueError("price_venue_finlab_listing_date_mismatch")
    if _date(evidence.get("first_price_date")) != effective:
        raise ValueError("price_venue_finlab_first_price_date_mismatch")
    _sha256_hex(evidence.get("sha256"))


def _verify_tpex_evidence(entry: dict, symbol: str, effective: str) -> None:
    evidence = entry["evidence"]
    raw = evidence["raw_utf8"].encode("utf8")
    url = urlparse(evidence["url"])
    if (url.scheme != "https" or url.hostname != "www.tpex.org.tw"
            or url.path != "/www/bulletin/annDetail"
            or hashlib.sha256(raw).hexdigest() != evidence["sha256"]):
        raise ValueError("price_venue_official_evidence_mismatch")
    doc = json.loads(raw)
    if doc.get("stat") != "ok":
        raise ValueError("price_venue_official_status_invalid")
    body = doc["data"]
    subject = html.unescape(re.sub("<[^>]*>", "", body["subject"]))
    content = html.unescape(re.sub("<[^>]*>", "", body["content"]))
    y, m, d = map(int, effective.split("-"))
    native_date = f"{y - 1911}年{m}月{d}日"
    if entry["market"] == "TWSE":
        valid = (f"股票代號：{symbol}" in subject
                 and f"公告自{native_date}起終止" in subject
                 and "興櫃" in subject
                 and re.search(r"因於臺灣證券交易所(?:創新板)?上市而申請終止興櫃", content)
                 and f"自{native_date}起終止" in content)
    else:
        valid = ("初次申請上櫃" in subject and "自同日起終止該興櫃" in subject
                 and re.search("上櫃股票開始買賣日期[：:]" + native_date + "。", content)
                 and re.search(r"原興櫃股票代號及簡稱：.*?代號：" + re.escape(symbol) + r"。", content)
                 and f"今訂於{native_date}起開始以一般類股" in content
                 and "自同日起終止該興櫃股票" in content)
    if not valid:
        raise ValueError("price_venue_official_owner_or_transition_mismatch")


def _verify_entry(entry: dict, *, end_date: str | None = None) -> tuple[str, str]:
    if not isinstance(entry, dict):
        raise ValueError("price_venue_scope_invalid")
    symbol = entry.get("symbol")
    if not isinstance(symbol, str) or not re.fullmatch(r"[0-9]{4,6}", symbol):
        raise ValueError("price_venue_owner_duplicate_or_invalid")
    effective = _date(entry.get("listed_from"))
    if (end_date is not None and effective > end_date) or entry.get("market") not in ("TWSE", "OTC"):
        raise ValueError("price_venue_scope_invalid")
    evidence = entry.get("evidence")
    if not isinstance(evidence, dict):
        raise ValueError("price_venue_official_evidence_mismatch")
    schema = evidence.get("schema")
    if schema is None:
        _verify_tpex_evidence(entry, symbol, effective)
    elif schema == FINLAB_EVIDENCE_SCHEMA:
        _verify_finlab_evidence(entry, symbol, effective)
    else:
        raise ValueError("price_venue_evidence_schema_invalid")
    return symbol, effective


def verify_scope(scope, manifest):
    if scope is None:
        return {}
    if (scope.get("schema") != "price-prior-venue-scope-v1"
            or scope.get("capture_id") != manifest.get("capture_id")
            or scope.get("end_date") != manifest.get("end_date")
            or scope.get("price_checksums") != manifest.get("checksums")):
        raise ValueError("price_venue_capture_binding_mismatch")
    entries = scope.get("entries")
    if not isinstance(entries, list) or not entries:
        raise ValueError("price_venue_entries_missing")
    result = {}
    for entry in entries:
        symbol, _ = _verify_entry(entry, end_date=scope["end_date"])
        if symbol in result:
            raise ValueError("price_venue_owner_duplicate_or_invalid")
        result[symbol] = entry
    return result


def compare_prior_scope(entry, *, symbol, market, previous, rows, sessions=None):
    """Only remove pre-listing rows from the eligibility comparison, not the raw data.

    `sessions` is the capture's market calendar: an official start that falls on a
    market holiday (6898/6938, 2026-10-23) opens on the next session. FinLab
    evidence binds directly to the first listed price date, so no holiday slide."""
    start = entry["listed_from"]
    if entry["symbol"] != symbol or entry["market"] != market:
        raise ValueError("price_venue_requested_owner_mismatch")
    current_dates = [_date(str(row["date"])) for row in rows]
    prior_dates = [_date(str(row["date"])) for row in previous]
    is_finlab_evidence = isinstance(entry.get("evidence"), dict) and entry["evidence"].get("schema") == FINLAB_EVIDENCE_SCHEMA
    first_session = (
        start
        if is_finlab_evidence or sessions is None
        else min((day for day in sessions if day >= start), default=None)
    )
    if (not current_dates or min(current_dates) != first_session
            or len(set(current_dates)) != len(current_dates)
            or len(set(prior_dates)) != len(prior_dates)):
        raise ValueError("price_venue_bar_dates_invalid")
    comparable = [day for day in prior_dates if day >= start]
    if not set(comparable).issubset(current_dates):
        raise ValueError("price_venue_lost_post_listing_dates")
    return len(comparable), {"symbol": symbol, "listed_from": start, "market": market,
        "prior_rows": len(previous), "comparable_prior_rows": len(comparable),
        "pre_listing_rows_excluded_from_comparison": len(previous) - len(comparable),
        "new_rows": len(rows), "prior_dates_sha256": digest(prior_dates),
        "new_dates_sha256": digest(current_dates), "official_evidence_sha256": entry["evidence"]["sha256"],
        "policy": "listed-only prices retained; original minimum 60 rows unchanged; no old bars copied"}


def write_scope_manifest(run_dir, path, expected_sha):
    """Producer-only sealing step before uploading a newly materialized capture."""
    raw = Path(path).read_bytes()
    if hashlib.sha256(raw).hexdigest() != expected_sha:
        raise ValueError("price_venue_scope_checksum_mismatch")
    target = Path(run_dir) / "raw/daily_price_full_vintage/manifest.json"
    manifest = json.loads(target.read_bytes())
    if "prior_venue_scope" in manifest:
        raise ValueError("price_venue_scope_already_sealed")
    scope = json.loads(raw)
    verify_scope(scope, manifest)
    manifest["prior_venue_scope"] = scope
    manifest["prior_venue_scope_sha256"] = digest(scope)
    target.write_text(json.dumps(manifest, ensure_ascii=False, sort_keys=True, indent=2), encoding="utf8")
    return digest(scope)


def scope_from_manifest(manifest):
    scope = manifest.get("prior_venue_scope")
    expected = manifest.get("prior_venue_scope_sha256")
    if scope is None and expected is None:
        return {}, None
    if scope is None or digest(scope) != expected:
        raise ValueError("price_venue_scope_manifest_mismatch")
    return verify_scope(scope, manifest), expected


# Reviewed official announcements are shared by daily captures; they contain
# no prices and never certify pre-listing bars as current-market history.
REGISTRY_SHA256 = "e69968992909b7e2abe0350e0b579cd251cb1365ccb3143c36756a9c75c17bcc"


def _registry():
    raw = Path(__file__).with_name("price_venue_registry.json").read_bytes()
    if hashlib.sha256(raw).hexdigest() != REGISTRY_SHA256:
        raise ValueError("price_venue_registry_checksum_mismatch")
    registry = json.loads(raw)
    if registry.get("schema") != "official-price-venue-registry-v1":
        raise ValueError("price_venue_registry_schema_invalid")
    return registry


def _supplement_entries(registry, end):
    """Entries reviewed after captures were already sealed. They bind only captures
    ending on or after their effective_from, so older captures keep their scope sha."""
    return [e for s in registry.get("supplements", []) if _date(s["effective_from"]) <= end
            for e in s["entries"] if _date(e["listed_from"]) <= end]


def registered_venue_entries() -> dict[str, dict]:
    """All verified entries across base registry + supplements (for D1 write-gate checks)."""
    registry = _registry()
    entries: dict[str, dict] = {}
    for entry in registry.get("entries", []):
        symbol, _ = _verify_entry(entry)
        if symbol in entries:
            raise ValueError("price_venue_owner_duplicate_or_invalid")
        entries[symbol] = entry
    for supplement in registry.get("supplements", []):
        _date(supplement.get("effective_from"))
        for entry in supplement.get("entries", []):
            symbol, _ = _verify_entry(entry)
            if symbol in entries:
                raise ValueError("price_venue_owner_duplicate_or_invalid")
            entries[symbol] = entry
    return entries


def resolve_scope(manifest):
    """Prefer capture-sealed scope, otherwise bind reviewed evidence to its bytes."""
    entries, scope_sha = scope_from_manifest(manifest)
    if scope_sha is not None:
        registry = _registry()
        sealed = manifest["prior_venue_scope"]
        added = []
        for entry in _supplement_entries(registry, _date(manifest["end_date"])):
            if entry["symbol"] not in entries:
                added.append(entry)
            elif entries[entry["symbol"]] != entry:
                raise ValueError("price_venue_supplement_conflicts_sealed_scope")
        if not added:
            return entries, scope_sha
        scope = {**sealed, "entries": [*sealed["entries"], *added]}
        return verify_scope(scope, manifest), digest(scope)
    registry = _registry()
    end = _date(manifest["end_date"])
    if end < _date(registry["effective_from"]):
        return {}, None
    selected = [e for e in registry["entries"] if _date(e["listed_from"]) <= end]
    selected += [e for e in _supplement_entries(registry, end) if e["symbol"] not in {x["symbol"] for x in selected}]
    if not selected:
        return {}, None
    scope = {"schema": "price-prior-venue-scope-v1",
             "capture_id": manifest["capture_id"], "end_date": end,
             "price_checksums": manifest["checksums"], "entries": selected}
    return verify_scope(scope, manifest), digest(scope)


def seal_daily_scope(run_dir):
    """Attach reviewed evidence only while producing a new daily capture."""
    target = Path(run_dir) / "raw/daily_price_full_vintage/manifest.json"
    if not target.exists():
        return
    manifest = json.loads(target.read_bytes())
    if "prior_venue_scope" in manifest or "prior_venue_scope_sha256" in manifest:
        scope_from_manifest(manifest)
        return
    entries, scope_sha = resolve_scope(manifest)
    if scope_sha is None:
        return
    scope = {"schema": "price-prior-venue-scope-v1",
             "capture_id": manifest["capture_id"], "end_date": manifest["end_date"],
             "price_checksums": manifest["checksums"], "entries": list(entries.values())}
    assert digest(scope) == scope_sha
    manifest.update(prior_venue_scope=scope, prior_venue_scope_sha256=scope_sha)
    target.write_text(json.dumps(manifest, ensure_ascii=False, sort_keys=True, indent=2), encoding="utf8")
