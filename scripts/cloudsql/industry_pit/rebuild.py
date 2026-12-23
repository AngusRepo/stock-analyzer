#!/usr/bin/env python3
"""Card #895 (PR-A, #773 follow-up): Point-in-Time Historical Industry Rebuilder.

Reconstructs per-symbol point-in-time industry intervals `[effective_from, effective_to)`
strictly from FinLab `security_categories_history` (snapshot + official_change records)
and recent close prices for active-trading detection.

Zero external HTTP requests are performed by this module.
Spec: output/industry-pit-history-773-20261222/SPEC.md §3
"""
from __future__ import annotations

import argparse
from collections import Counter
import csv
from dataclasses import dataclass
import datetime as dt
import hashlib
import io
import json
import math
from pathlib import Path
from typing import Any, Iterable, Mapping, Sequence

# SPEC §3-1: Allowed markets in strict priority order (SPEC §3-3).
MARKET_PRIORITY: tuple[str, ...] = ("sii", "otc", "rotc", "pub")
ALLOWED_MARKETS: frozenset[str] = frozenset(MARKET_PRIORITY)

# SPEC §2 & §3-5: Earliest date with FinLab official reclassification coverage.
BASE_START_DATE: dt.date = dt.date(2017, 7, 1)

# SPEC §3-7: Trading-day lookback window used to determine whether a stock is still trading.
ALIVE_LOOKBACK_TRADING_DAYS: int = 20

# SPEC §3-7: The only catch-all category marked unknown when a stock is no longer trading
# and has no official reclassification history.
CATCHALL_OTHER_CATEGORY: str = "其他"

# SPEC §4: Valid basis values.
VALID_BASES: frozenset[str] = frozenset({"snapshot_inferred", "official_change", "unknown"})

# SPEC §3: Standard audit dates for receipt verification.
AUDIT_DATES: tuple[str, ...] = (
    "2022-01-03",
    "2024-07-01",
    "2025-01-02",
    "2026-12-21",
)

# SPEC §3-2: Single canonical category normalization map.
CATEGORY_NORMALIZATION_MAP: dict[str, str] = {
    "其他業": "其他",
    "半導體": "半導體業",
    "文化創意": "文化創意業",
    "生技醫療": "生技醫療業",
    "觀光事業": "觀光餐旅",
    "電子商務": "電子商務業",
    "金融業": "金融保險業",
}

# SPEC §3-2a: Complete allowlist of normalized industry categories present in the
# baseline FinLab security_categories_history file (sha256 1dadaa7058cb...).
# Any normalized name outside this set MUST fail closed.
ALLOWED_INDUSTRIES: frozenset[str] = frozenset(
    {
        "光電業",
        "其他",
        "其他電子業",
        "化學工業",
        "化學生技醫療",
        "半導體業",
        "塑膠工業",
        "存託憑證",
        "居家生活",
        "建材營造",
        "數位雲端",
        "文化創意業",
        "橡膠工業",
        "水泥工業",
        "汽車工業",
        "油電燃氣業",
        "玻璃陶瓷",
        "生技醫療業",
        "紡織纖維",
        "綠能環保",
        "航運業",
        "觀光餐旅",
        "貿易百貨",
        "資訊服務業",
        "農業科技",
        "通信網路業",
        "造紙工業",
        "運動休閒",
        "金融保險業",
        "鋼鐵工業",
        "電器電纜",
        "電子商務業",
        "電子工業",
        "電子通路業",
        "電子零組件業",
        "電機機械",
        "電腦及週邊設備業",
        "食品工業",
    }
)


class IndustryPitError(ValueError):
    """Base fail-closed error for PIT industry reconstruction and validation."""


class UnknownIndustryError(IndustryPitError):
    """Raised when a raw or normalized industry name is outside the SPEC §3-2/2a allowlist."""


class IndustryPitValidationError(IndustryPitError):
    """Raised when input records or rebuilt intervals violate SPEC §3/§4 invariants."""


@dataclass(frozen=True)
class IndustryInterval:
    """One row of `market.industry_pit_history_v1` (excluding `run_id`)."""

    symbol: str
    effective_from: dt.date
    effective_to: dt.date | None
    industry: str | None
    basis: str
    is_delisted_inferred: bool
    announced_on: dt.date | None
    source_url: str | None


@dataclass(frozen=True)
class RebuildResult:
    """Complete deterministic output of `rebuild_industry_pit`."""

    intervals: tuple[IndustryInterval, ...]
    source_sha256: str
    result_sha256: str
    ref_csv_sha256: str
    total_rows: int
    symbol_count: int
    basis_counts: dict[str, int]


def normalize_industry(raw: Any) -> str:
    """Normalize a raw category name per SPEC §3-2 and enforce SPEC §3-2a allowlist."""
    if not isinstance(raw, str):
        raise UnknownIndustryError(f"Industry category must be a non-empty string, got {type(raw).__name__}")
    cleaned = raw.strip()
    if not cleaned:
        raise UnknownIndustryError("Industry category must not be empty")
    normalized = CATEGORY_NORMALIZATION_MAP.get(cleaned, cleaned)
    if normalized not in ALLOWED_INDUSTRIES:
        raise UnknownIndustryError(
            f"Unrecognized industry category {raw!r} (normalized={normalized!r}); "
            "update CATEGORY_NORMALIZATION_MAP / ALLOWED_INDUSTRIES after SA review"
        )
    return normalized


def parse_date(value: Any, *, field_name: str, allow_none: bool = False) -> dt.date | None:
    """Parse a date/datetime/ISO-string value into `datetime.date`, failing closed on invalid input."""
    if value is None:
        if allow_none:
            return None
        raise IndustryPitValidationError(f"Missing required date field {field_name!r}")
    if isinstance(value, dt.datetime):
        return value.date()
    if isinstance(value, dt.date):
        return value
    if isinstance(value, str):
        text = value.strip()
        if not text or text.lower() in {"nat", "none", "nan"}:
            if allow_none:
                return None
            raise IndustryPitValidationError(f"Empty/NaT date in field {field_name!r}")
        iso_part = text[:10]
        try:
            return dt.date.fromisoformat(iso_part)
        except ValueError as exc:
            raise IndustryPitValidationError(f"Invalid ISO date {value!r} in field {field_name!r}") from exc
    # Handle pandas/numpy Timestamp-like objects without importing pandas.
    if hasattr(value, "date") and callable(value.date):
        try:
            converted = value.date()
            if isinstance(converted, dt.date):
                return converted
        except Exception as exc:
            raise IndustryPitValidationError(f"Unconvertible date object in field {field_name!r}") from exc
    raise IndustryPitValidationError(
        f"Unsupported date type {type(value).__name__} in field {field_name!r}"
    )


def is_common_stock_symbol(symbol: str) -> bool:
    """Match SPEC §3 / ref773.py common-stock universe filter: 4 digits, not starting with '0'."""
    return len(symbol) == 4 and symbol.isdigit() and not symbol.startswith("0")


def sha256_file(path: str | Path) -> str:
    """Compute hex SHA-256 of a local file."""
    h = hashlib.sha256()
    with Path(path).open("rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def render_ref_csv_bytes(intervals: Sequence[IndustryInterval]) -> bytes:
    """Render the 5-column CSV matching `m1c/ref_intervals.csv` byte-for-byte."""
    buf = io.StringIO()
    writer = csv.writer(buf, lineterminator="\n")
    writer.writerow(["symbol", "from", "to", "industry", "basis"])
    for row in sorted(intervals, key=lambda r: (r.symbol, r.effective_from)):
        writer.writerow(
            [
                row.symbol,
                row.effective_from.isoformat(),
                "" if row.effective_to is None else row.effective_to.isoformat(),
                "" if row.industry is None else row.industry,
                row.basis,
            ]
        )
    return buf.getvalue().encode("utf-8")


def compute_result_sha256(intervals: Sequence[IndustryInterval]) -> str:
    """Compute canonical SHA-256 over all semantic columns of `industry_pit_history_v1` (excluding `run_id`)."""
    h = hashlib.sha256()
    for row in sorted(intervals, key=lambda r: (r.symbol, r.effective_from)):
        payload = [
            row.symbol,
            row.effective_from.isoformat(),
            None if row.effective_to is None else row.effective_to.isoformat(),
            row.industry,
            row.basis,
            row.is_delisted_inferred,
            None if row.announced_on is None else row.announced_on.isoformat(),
            row.source_url,
        ]
        line = json.dumps(payload, ensure_ascii=False, separators=(",", ":")) + "\n"
        h.update(line.encode("utf-8"))
    return h.hexdigest()


def validate_intervals(intervals: Sequence[IndustryInterval]) -> None:
    """Validate all SPEC §3/§4 structural, temporal, and basis invariants (fail-closed)."""
    seen_pks: set[tuple[str, dt.date]] = set()
    by_symbol: dict[str, list[IndustryInterval]] = {}

    for row in intervals:
        if not isinstance(row.symbol, str) or not row.symbol.strip():
            raise IndustryPitValidationError(f"Invalid symbol: {row.symbol!r}")
        if not isinstance(row.effective_from, dt.date):
            raise IndustryPitValidationError(f"{row.symbol}: effective_from must be datetime.date")
        if row.effective_to is not None:
            if not isinstance(row.effective_to, dt.date):
                raise IndustryPitValidationError(f"{row.symbol}: effective_to must be datetime.date or None")
            if row.effective_to <= row.effective_from:
                raise IndustryPitValidationError(
                    f"{row.symbol}: effective_to ({row.effective_to}) must be > effective_from ({row.effective_from})"
                )
        if row.basis not in VALID_BASES:
            raise IndustryPitValidationError(f"{row.symbol}: invalid basis {row.basis!r}")
        if (row.basis == "unknown") != (row.industry is None):
            raise IndustryPitValidationError(
                f"{row.symbol}@{row.effective_from}: (basis=='unknown') must equal (industry is None); "
                f"got basis={row.basis!r}, industry={row.industry!r}"
            )
        if row.industry is not None and row.industry not in ALLOWED_INDUSTRIES:
            raise UnknownIndustryError(
                f"{row.symbol}@{row.effective_from}: industry {row.industry!r} not in ALLOWED_INDUSTRIES"
            )
        if row.is_delisted_inferred and row.basis != "snapshot_inferred":
            raise IndustryPitValidationError(
                f"{row.symbol}@{row.effective_from}: is_delisted_inferred=True only allowed for snapshot_inferred"
            )
        if row.announced_on is not None:
            if not isinstance(row.announced_on, dt.date):
                raise IndustryPitValidationError(f"{row.symbol}: announced_on must be datetime.date or None")
            if row.announced_on > row.effective_from:
                raise IndustryPitValidationError(
                    f"{row.symbol}@{row.effective_from}: announced_on ({row.announced_on}) > "
                    f"effective_from ({row.effective_from})"
                )

        pk = (row.symbol, row.effective_from)
        if pk in seen_pks:
            raise IndustryPitValidationError(f"Duplicate PK (symbol, effective_from): {pk}")
        seen_pks.add(pk)
        by_symbol.setdefault(row.symbol, []).append(row)

    # SPEC §6: Per-symbol intervals MUST be contiguous (no overlaps, no gaps) and open-ended at the tail.
    for symbol, sym_rows in by_symbol.items():
        ordered = sorted(sym_rows, key=lambda r: r.effective_from)
        for idx, cur in enumerate(ordered):
            is_last = idx == len(ordered) - 1
            if is_last:
                if cur.effective_to is not None:
                    raise IndustryPitValidationError(
                        f"{symbol}: final interval must have effective_to=None, got {cur.effective_to}"
                    )
            else:
                nxt = ordered[idx + 1]
                if cur.effective_to is None:
                    raise IndustryPitValidationError(
                        f"{symbol}: non-final interval starting {cur.effective_from} has effective_to=None"
                    )
                if cur.effective_to > nxt.effective_from:
                    raise IndustryPitValidationError(
                        f"{symbol}: overlapping intervals [{cur.effective_from}, {cur.effective_to}) "
                        f"and [{nxt.effective_from}, {nxt.effective_to})"
                    )
                if cur.effective_to < nxt.effective_from:
                    raise IndustryPitValidationError(
                        f"{symbol}: gap between [{cur.effective_from}, {cur.effective_to}) "
                        f"and [{nxt.effective_from}, {nxt.effective_to})"
                    )


def rebuild_industry_pit(
    records: Iterable[Mapping[str, Any]],
    alive_symbols: set[str] | frozenset[str],
    *,
    source_sha256: str = "",
) -> RebuildResult:
    """Reconstruct PIT industry intervals strictly per SPEC §3 Rules 1–9."""
    # Group filtered snapshots and official changes by symbol.
    snap_by_symbol_market: dict[str, dict[str, set[str]]] = {}
    changes_by_symbol: dict[str, list[tuple[dt.date, str, str, dt.date, str | None]]] = {}

    for rec in records:
        source_kind = str(rec.get("source_kind", "")).strip()
        if source_kind not in ("snapshot", "official_change"):
            raise IndustryPitValidationError(f"Unsupported source_kind: {source_kind!r}")

        market = str(rec.get("market", "")).strip()
        # SPEC §3-1: Keep ONLY sii, otc, rotc, pub (exclude etf, other_securities, etc.).
        if market not in ALLOWED_MARKETS:
            continue

        raw_sym = rec.get("stock_id")
        if raw_sym is None or not str(raw_sym).strip():
            raise IndustryPitValidationError("Missing stock_id in record")
        symbol = str(raw_sym).strip()

        if source_kind == "snapshot":
            norm_cat = normalize_industry(rec.get("category"))
            snap_by_symbol_market.setdefault(symbol, {}).setdefault(market, set()).add(norm_cat)
        else:
            raw_old = rec.get("old_category")
            # SPEC §3-4: Skip official_change rows whose old_category is blank (e.g. 6951 2024-06-18).
            if raw_old is None or (isinstance(raw_old, str) and not raw_old.strip()):
                continue

            old_cat = normalize_industry(raw_old)
            new_cat = normalize_industry(rec.get("category"))
            eff_date = parse_date(rec.get("effective_on"), field_name="effective_on")
            ann_date = parse_date(rec.get("announced_on"), field_name="announced_on")
            assert eff_date is not None and ann_date is not None

            # SPEC §3-9: announced_on MUST be <= effective_on.
            if ann_date > eff_date:
                raise IndustryPitValidationError(
                    f"{symbol}: announced_on ({ann_date}) > effective_on ({eff_date})"
                )

            raw_url = rec.get("source_url")
            source_url = str(raw_url).strip() if raw_url is not None and str(raw_url).strip() else None
            changes_by_symbol.setdefault(symbol, []).append(
                (eff_date, old_cat, new_cat, ann_date, source_url)
            )

    # SPEC §3-3: Resolve one snapshot category per symbol using MARKET_PRIORITY.
    resolved_snap: dict[str, tuple[str, str | None]] = {}
    for symbol in sorted(snap_by_symbol_market):
        market_map = snap_by_symbol_market[symbol]
        for market in MARKET_PRIORITY:
            cats = market_map.get(market)
            if cats:
                resolved_snap[symbol] = (market, next(iter(cats)) if len(cats) == 1 else None)
                break

    intervals: list[IndustryInterval] = []
    for symbol in sorted(resolved_snap):
        _market, cur_cat = resolved_snap[symbol]
        raw_changes = changes_by_symbol.get(symbol, [])

        if not raw_changes:
            # SPEC §3-7: No official_change records.
            is_alive = symbol in alive_symbols
            if cur_cat is None or (not is_alive and cur_cat == CATCHALL_OTHER_CATEGORY):
                basis = "unknown"
                industry: str | None = None
                is_delisted_inferred = False
            else:
                basis = "snapshot_inferred"
                industry = cur_cat
                is_delisted_inferred = not is_alive

            intervals.append(
                IndustryInterval(
                    symbol=symbol,
                    effective_from=BASE_START_DATE,
                    effective_to=None,
                    industry=industry,
                    basis=basis,
                    is_delisted_inferred=is_delisted_inferred,
                    announced_on=None,
                    source_url=None,
                )
            )
            continue

        # Sort changes chronologically and reject duplicate effective dates for the same symbol.
        ch = sorted(raw_changes, key=lambda item: item[0])
        for idx in range(len(ch) - 1):
            if ch[idx][0] == ch[idx + 1][0]:
                raise IndustryPitValidationError(
                    f"{symbol}: duplicate official_change effective_on={ch[idx][0]}"
                )

        # SPEC §3-5: Prefix interval [2017-07-01, first_effective) when first_effective > 2017-07-01.
        first_eff, first_old, _first_new, _first_ann, first_url = ch[0]
        if first_eff > BASE_START_DATE:
            intervals.append(
                IndustryInterval(
                    symbol=symbol,
                    effective_from=BASE_START_DATE,
                    effective_to=first_eff,
                    industry=first_old,
                    basis="official_change",
                    is_delisted_inferred=False,
                    announced_on=None,
                    source_url=first_url,
                )
            )

        # SPEC §3-5 & §3-6: Chain each official change; mark unknown on chain break or snapshot mismatch.
        for idx, (eff_date, _old_cat, new_cat, ann_date, source_url) in enumerate(ch):
            next_eff = ch[idx + 1][0] if idx + 1 < len(ch) else None
            if next_eff is not None:
                chain_ok = ch[idx + 1][1] == new_cat
            else:
                chain_ok = new_cat == cur_cat

            if chain_ok:
                intervals.append(
                    IndustryInterval(
                        symbol=symbol,
                        effective_from=eff_date,
                        effective_to=next_eff,
                        industry=new_cat,
                        basis="official_change",
                        is_delisted_inferred=False,
                        announced_on=ann_date,
                        source_url=source_url,
                    )
                )
            else:
                intervals.append(
                    IndustryInterval(
                        symbol=symbol,
                        effective_from=eff_date,
                        effective_to=next_eff,
                        industry=None,
                        basis="unknown",
                        is_delisted_inferred=False,
                        announced_on=ann_date,
                        source_url=source_url,
                    )
                )

    intervals.sort(key=lambda r: (r.symbol, r.effective_from))
    validate_intervals(intervals)

    counts = Counter(row.basis for row in intervals)
    basis_counts = {
        "snapshot_inferred": counts.get("snapshot_inferred", 0),
        "official_change": counts.get("official_change", 0),
        "unknown": counts.get("unknown", 0),
    }
    ref_bytes = render_ref_csv_bytes(intervals)
    ref_csv_sha256 = hashlib.sha256(ref_bytes).hexdigest()
    result_sha256 = compute_result_sha256(intervals)
    symbol_count = len({row.symbol for row in intervals})

    return RebuildResult(
        intervals=tuple(intervals),
        source_sha256=source_sha256,
        result_sha256=result_sha256,
        ref_csv_sha256=ref_csv_sha256,
        total_rows=len(intervals),
        symbol_count=symbol_count,
        basis_counts=basis_counts,
    )


def industry_as_of(
    intervals: Sequence[IndustryInterval],
    as_of_date: dt.date | str,
) -> dict[str, tuple[str | None, str]]:
    """Return `{symbol: (industry|None, basis)}` active on `as_of_date` using `effective_from` (SPEC §3-9).

    Interval semantics are half-open `[effective_from, effective_to)`.
    """
    target = parse_date(as_of_date, field_name="as_of_date")
    assert target is not None
    result: dict[str, tuple[str | None, str]] = {}
    for row in intervals:
        if row.effective_from <= target and (row.effective_to is None or target < row.effective_to):
            if row.symbol in result:
                raise IndustryPitValidationError(
                    f"Overlapping intervals for {row.symbol} on {target.isoformat()}"
                )
            result[row.symbol] = (row.industry, row.basis)
    return result


def read_history_feather(feather_path: str | Path) -> list[dict[str, Any]]:
    """Read FinLab `security_categories_history.feather` using pyarrow (zero pandas required)."""
    import pyarrow.feather as pf

    table = pf.read_table(Path(feather_path))
    required_cols = {
        "stock_id",
        "category",
        "old_category",
        "market",
        "announced_on",
        "effective_on",
        "source_kind",
    }
    missing = required_cols - set(table.column_names)
    if missing:
        raise IndustryPitValidationError(
            f"Missing required columns in {feather_path}: {sorted(missing)}"
        )
    return table.to_pylist()


def _is_valid_price(val: Any) -> bool:
    if val is None:
        return False
    if isinstance(val, float):
        return not math.isnan(val)
    return True


def read_close_price_info(
    close_feather_path: str | Path,
    *,
    lookback_days: int = ALIVE_LOOKBACK_TRADING_DAYS,
    audit_dates: Sequence[str] = AUDIT_DATES,
) -> tuple[frozenset[str], dict[str, frozenset[str]]]:
    """Read `price#收盤價.feather` via pyarrow and return `(alive_symbols, traded_by_audit_date)`.

    Only 4-digit common stocks not starting with '0' are included (matching SPEC §3 / ref773.py).
    """
    import pyarrow.feather as pf

    table = pf.read_table(Path(close_feather_path))
    if "date" not in table.column_names:
        raise IndustryPitValidationError(f"Missing 'date' column in {close_feather_path}")

    raw_dates = table.column("date").to_pylist()
    parsed_dates = [parse_date(d, field_name="date") for d in raw_dates]
    n_rows = len(parsed_dates)
    if n_rows == 0:
        raise IndustryPitValidationError(f"Empty close price table: {close_feather_path}")

    # Preserve chronological order if input rows are unsorted.
    order = sorted(range(n_rows), key=lambda i: parsed_dates[i])  # type: ignore[arg-type,return-value]
    tail_indices = order[max(0, n_rows - lookback_days) :]
    date_to_orig_idx: dict[str, int] = {}
    for i in order:
        d = parsed_dates[i]
        assert d is not None
        date_to_orig_idx[d.isoformat()] = i

    needed_orig_indices = sorted(
        set(tail_indices)
        | {date_to_orig_idx[d] for d in audit_dates if d in date_to_orig_idx}
    )
    orig_to_sub = {orig_i: sub_i for sub_i, orig_i in enumerate(needed_orig_indices)}
    sub_table = table.take(needed_orig_indices)
    sub_tail_indices = [orig_to_sub[i] for i in tail_indices]
    date_to_sub_idx = {
        d: orig_to_sub[date_to_orig_idx[d]]
        for d in audit_dates
        if d in date_to_orig_idx
    }

    stock_cols = [c for c in sub_table.column_names if c != "date" and is_common_stock_symbol(c)]
    alive: set[str] = set()
    traded_by_date: dict[str, set[str]] = {d: set() for d in date_to_sub_idx}

    for col_name in stock_cols:
        col_vals = sub_table.column(col_name).to_pylist()
        if any(_is_valid_price(col_vals[idx]) for idx in sub_tail_indices):
            alive.add(col_name)
        for audit_day, sym_set in traded_by_date.items():
            if _is_valid_price(col_vals[date_to_sub_idx[audit_day]]):
                sym_set.add(col_name)

    return frozenset(alive), {d: frozenset(syms) for d, syms in traded_by_date.items()}


def compute_audit_date_metrics(
    intervals: Sequence[IndustryInterval],
    traded_by_date: Mapping[str, frozenset[str] | set[str]],
) -> dict[str, dict[str, int]]:
    """Compute SPEC §3 audit-date coverage metrics for each requested trading date."""
    metrics: dict[str, dict[str, int]] = {}
    for day in sorted(traded_by_date):
        target = parse_date(day, field_name="audit_date")
        assert target is not None
        active: dict[str, IndustryInterval] = {}
        for row in intervals:
            if row.effective_from <= target and (row.effective_to is None or target < row.effective_to):
                if row.symbol in active:
                    raise IndustryPitValidationError(
                        f"Overlapping intervals for {row.symbol} on {day}"
                    )
                active[row.symbol] = row

        universe = traded_by_date[day]
        missing = 0
        unknown = 0
        known = 0
        delisted_inferred = 0
        industries: set[str] = set()

        for sym in universe:
            row = active.get(sym)
            if row is None:
                missing += 1
                continue
            if row.basis == "unknown":
                unknown += 1
            else:
                known += 1
                assert row.industry is not None
                industries.add(row.industry)
            if row.is_delisted_inferred:
                delisted_inferred += 1

        metrics[day] = {
            "universe": len(universe),
            "missing": missing,
            "unknown": unknown,
            "known": known,
            "industries": len(industries),
            "delisted_inferred": delisted_inferred,
        }
    return metrics


def rebuild_from_feathers(
    history_feather: str | Path,
    close_feather: str | Path,
    *,
    audit_dates: Sequence[str] = AUDIT_DATES,
) -> tuple[RebuildResult, dict[str, dict[str, int]]]:
    """Convenience entry point: rebuild from local FinLab feather files and compute audit metrics."""
    src_sha = sha256_file(history_feather)
    records = read_history_feather(history_feather)
    alive_symbols, traded_by_date = read_close_price_info(
        close_feather, audit_dates=audit_dates
    )
    result = rebuild_industry_pit(records, alive_symbols, source_sha256=src_sha)
    audit_metrics = compute_audit_date_metrics(result.intervals, traded_by_date)
    return result, audit_metrics


def _build_cli() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        description="Rebuild PIT industry intervals from local FinLab feather cache (no network calls)."
    )
    p.add_argument("--history-feather", required=True, help="Path to security_categories_history.feather")
    p.add_argument("--close-feather", required=True, help="Path to price#收盤價.feather")
    p.add_argument(
        "--write-ref-csv",
        default=None,
        help="Optional path to write 5-column ref CSV (requires --apply).",
    )
    p.add_argument(
        "--apply",
        action="store_true",
        help="Allow writing output files; default is --dry-run (no files written).",
    )
    return p


def main(argv: Sequence[str] | None = None) -> int:
    args = _build_cli().parse_args(argv)
    result, audit_metrics = rebuild_from_feathers(args.history_feather, args.close_feather)
    mode = "apply" if args.apply else "dry-run"
    if args.apply and args.write_ref_csv:
        out_path = Path(args.write_ref_csv)
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_bytes(render_ref_csv_bytes(result.intervals))

    summary = {
        "mode": mode,
        "source_sha256": result.source_sha256,
        "result_sha256": result.result_sha256,
        "ref_csv_sha256": result.ref_csv_sha256,
        "total_rows": result.total_rows,
        "symbol_count": result.symbol_count,
        "basis_counts": result.basis_counts,
        "audit_dates": audit_metrics,
    }
    print(json.dumps(summary, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
