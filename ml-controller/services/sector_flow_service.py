"""
sector_flow_service.py — Compute + write FinLab taxonomy sector-flow (Phase 6.2+6.3)

Replaces:
- V1 dailyRecommendation.ts:170-204 theme RRG (correct formula, wrong in_current_watchlist=1 filter)
- V1 marketScreener.ts:calcIndustryRRG (wrong Z-score formula)

Drops B8 bug: `in_current_watchlist=1` filter (only 33 stocks) — now reads ALL stocks.
FinLab canonical taxonomy is the sole classification owner. Formal industry,
industry_theme, and subindustry are aggregated as separate layers.

Mapping: finlab_taxonomy_tags industry/industry_theme/subindustry → matching classifications
"""
from __future__ import annotations
import json
import hashlib
import logging
import math
from bisect import bisect_right
from datetime import datetime, timezone
from typing import Any, Literal, Optional, TypedDict

from services.d1_domain_client import D1DataDomain, client_proxy_for_domain
from services._rrg_calculator import build_rotation_model, build_rrg_point, RrgHistoryPoint, RrgPoint

logger = logging.getLogger(__name__)
CORE_D1_CLIENT = client_proxy_for_domain(D1DataDomain.CORE)
MARKET_D1_CLIENT = client_proxy_for_domain(D1DataDomain.MARKET)
OPS_D1_CLIENT = client_proxy_for_domain(D1DataDomain.OPS)

TagType = Literal["industry", "industry_theme", "subindustry"]
Classification = Literal["industry", "industry_theme", "subindustry"]

FINLAB_TAXONOMY_SOURCES = {
    "industry": "finlab.security_categories",
    "industry_theme": "finlab.security_industry_themes",
    "subindustry": "finlab.security_industry_themes",
}
SECTOR_FLOW_PIT_LINEAGE_VERSION = "sector-flow-pit-v1"


class CashFlow(TypedDict):
    foreign_net: float | None
    trust_net: float | None
    dealer_net: float | None
    total_net: float | None


class SymbolSessionState(TypedDict):
    current_close: float
    previous_close: float
    current_turnover: float
    previous_turnover: float


class SectorSessionStats(TypedDict):
    stock_count: int
    up_count: int
    turnover_value: float
    turnover_share: float
    turnover_share_delta: float


def _tag_type_to_classification(tag_type: TagType) -> Classification:
    if tag_type == "industry_theme":
        return "industry_theme"
    if tag_type == "subindustry":
        return "subindustry"
    return "industry"


def _load_stock_identities() -> tuple[dict[str, str], dict[str, object]]:
    rows = CORE_D1_CLIENT.query("SELECT id, symbol FROM stocks")
    id_to_symbol: dict[str, str] = {}
    symbol_to_id: dict[str, object] = {}
    for row in rows:
        symbol = str(row.get("symbol") or "").strip()
        stock_id = row.get("id")
        if symbol and stock_id is not None:
            id_to_symbol[str(stock_id)] = symbol
            symbol_to_id[symbol] = stock_id
    return id_to_symbol, symbol_to_id


def _load_member_returns_5d(as_of_date: str) -> dict[str, float]:
    """Load five-session returns from Market D1 and join Core identities in memory."""
    id_to_symbol, _ = _load_stock_identities()
    rows = MARKET_D1_CLIENT.query(
        """
        SELECT stock_id, date, close
          FROM stock_prices
         WHERE date <= ?
           AND date >= date(?, '-20 days')
         ORDER BY stock_id ASC, date DESC
        """,
        [as_of_date, as_of_date],
    )
    # Use one market-session pair for every member; a missing issuer quote
    # must not shift either endpoint to a different day.
    sessions = sorted({str(row["date"]) for row in rows})
    if len(sessions) < 6 or sessions[-1] != as_of_date:
        return {}
    anchor_date = sessions[-6]
    endpoints: dict[str, dict[str, float]] = {}
    for row in rows:
        session = str(row["date"])
        if session not in (as_of_date, anchor_date):
            continue
        symbol = id_to_symbol.get(str(row.get("stock_id")))
        close = row.get("close")
        if not symbol or close is None:
            continue
        close = float(close)
        if math.isfinite(close) and close > 0:
            endpoints.setdefault(symbol, {})[session] = close

    returns: dict[str, float] = {}
    for symbol, quotes in endpoints.items():
        if as_of_date in quotes and anchor_date in quotes:
            latest, ago5 = quotes[as_of_date], quotes[anchor_date]
            returns[symbol] = (latest - ago5) / ago5
    return returns


def _load_symbol_session_state(as_of_date: str) -> dict[str, SymbolSessionState]:
    id_to_symbol, _ = _load_stock_identities()
    rows = MARKET_D1_CLIENT.query(
        """
        WITH sessions AS (
          SELECT DISTINCT date
            FROM stock_prices
           WHERE date <= ?
           ORDER BY date DESC
           LIMIT 2
        ),
        bounds AS (
          SELECT MAX(date) current_date, MIN(date) previous_date FROM sessions
        )
        SELECT cur.stock_id,
               cur.close current_close, cur.volume current_volume,
               prev.close previous_close, prev.volume previous_volume
          FROM bounds b
          JOIN stock_prices cur ON cur.date=b.current_date
          JOIN stock_prices prev ON prev.stock_id=cur.stock_id AND prev.date=b.previous_date
         WHERE b.current_date=? AND b.current_date<>b.previous_date
           AND cur.close>0 AND prev.close>0
           AND cur.volume IS NOT NULL AND cur.volume>=0
           AND prev.volume IS NOT NULL AND prev.volume>=0
        """,
        [as_of_date, as_of_date],
    )
    output: dict[str, SymbolSessionState] = {}
    for row in rows:
        symbol = id_to_symbol.get(str(row.get("stock_id")), "")
        current_close = float(row.get("current_close") or 0)
        previous_close = float(row.get("previous_close") or 0)
        current_turnover = current_close * float(row.get("current_volume") or 0)
        previous_turnover = previous_close * float(row.get("previous_volume") or 0)
        if symbol and current_close > 0 and previous_close > 0:
            output[symbol] = {
                "current_close": current_close,
                "previous_close": previous_close,
                "current_turnover": current_turnover,
                "previous_turnover": previous_turnover,
            }
    return output


def _aggregate_tag_session_stats(
    tag_members: dict[str, list[str]],
    symbol_state: dict[str, SymbolSessionState],
) -> dict[str, SectorSessionStats]:
    market_current = sum(row["current_turnover"] for row in symbol_state.values())
    market_previous = sum(row["previous_turnover"] for row in symbol_state.values())
    output: dict[str, SectorSessionStats] = {}
    for tag, members in tag_members.items():
        rows = [symbol_state[symbol] for symbol in members if symbol in symbol_state]
        if not rows:
            continue
        turnover_value = sum(row["current_turnover"] for row in rows)
        previous_turnover = sum(row["previous_turnover"] for row in rows)
        turnover_share = turnover_value / market_current if market_current > 0 else 0.0
        previous_share = previous_turnover / market_previous if market_previous > 0 else 0.0
        output[tag] = {
            "stock_count": len(rows),
            "up_count": sum(1 for row in rows if row["current_close"] > row["previous_close"]),
            "turnover_value": turnover_value,
            "turnover_share": turnover_share,
            "turnover_share_delta": turnover_share - previous_share,
        }
    return output


def _load_twii_return_5d(as_of_date: str) -> float:
    """Use the same market-session endpoints as member five-session returns."""
    sessions = MARKET_D1_CLIENT.query(
        """
        SELECT DISTINCT date FROM stock_prices
         WHERE date <= ? AND date >= date(?, '-20 days')
         ORDER BY date DESC LIMIT 6
        """,
        [as_of_date, as_of_date],
    )
    if len(sessions) != 6 or str(sessions[0]["date"]) != as_of_date:
        raise RuntimeError(f"sector_benchmark_sessions_incomplete:{as_of_date}")
    anchor_date = str(sessions[-1]["date"])
    rows = CORE_D1_CLIENT.query(
        "SELECT date, twii_close FROM market_risk WHERE date IN (?, ?)",
        [as_of_date, anchor_date],
    )
    quotes: dict[str, float] = {}
    for row in rows:
        session = str(row["date"])
        value = row.get("twii_close")
        if session not in (as_of_date, anchor_date) or session in quotes:
            raise RuntimeError(f"sector_benchmark_endpoint_ambiguous:{as_of_date}")
        if value is None or not math.isfinite(float(value)) or float(value) <= 0:
            raise RuntimeError(f"sector_benchmark_endpoint_invalid:{session}")
        quotes[session] = float(value)
    if set(quotes) != {as_of_date, anchor_date}:
        raise RuntimeError(f"sector_benchmark_endpoint_missing:{as_of_date}:{anchor_date}")
    return (quotes[as_of_date] - quotes[anchor_date]) / quotes[anchor_date]


def _taxonomy_snapshot_identity(
    tag_type: TagType,
    as_of_date: str,
    tag_members: dict[str, list[str]],
) -> tuple[str, str]:
    payload = [
        (tag, symbol)
        for tag, symbols in sorted(tag_members.items())
        for symbol in sorted(set(symbols))
    ]
    checksum = hashlib.sha256(
        json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    ).hexdigest()
    return f"sector-taxonomy-{as_of_date}-{tag_type}-{checksum[:16]}", checksum


# Membership rows are stored only when a tag_type's content changes (MK-2). Every decision date
# still gets a ready run; a run whose membership equals the previous ready run's is a receipt
# without rows, and its rows are the latest earlier ready run with the same membership checksum
# that has rows. sector_flow rows and PIT generations reference that stored snapshot_id, so
# sector_flow_pit_history.load_frozen_memberships reads it by id unchanged.
TAXONOMY_STORAGE_SQL = """
    SELECT storage.snapshot_date, storage.snapshot_id
      FROM sector_taxonomy_snapshot_runs_v1 storage
     WHERE storage.tag_type=? AND storage.membership_checksum=?
       AND storage.status='ready' AND storage.snapshot_date<=?
       AND EXISTS (
         SELECT 1 FROM sector_taxonomy_membership_snapshots_v1 probe
          WHERE probe.snapshot_id=storage.snapshot_id
            AND probe.snapshot_date=storage.snapshot_date
            AND probe.tag_type=storage.tag_type)
     ORDER BY storage.snapshot_date DESC
     LIMIT 1
"""


def resolve_taxonomy_storage(query, *, tag_type: str, run_date: str,
                             membership_checksum: str) -> tuple[str, str] | None:
    """Return (snapshot_date, snapshot_id) holding a run's rows, or None when none are stored."""
    rows = query(TAXONOMY_STORAGE_SQL, [tag_type, membership_checksum, run_date])
    if not rows or not rows[0].get("snapshot_date") or not rows[0].get("snapshot_id"):
        return None
    return str(rows[0]["snapshot_date"]), str(rows[0]["snapshot_id"])


def _stored_taxonomy_snapshot_identity(
    tag_type: TagType,
    as_of_date: str,
    tag_members: dict[str, list[str]],
) -> tuple[str, str]:
    """The snapshot_id whose rows hold this date's membership (the date's own id unless a receipt)."""
    snapshot_id, checksum = _taxonomy_snapshot_identity(tag_type, as_of_date, tag_members)
    if not tag_members:
        return snapshot_id, checksum
    storage = resolve_taxonomy_storage(
        MARKET_D1_CLIENT.query, tag_type=tag_type, run_date=as_of_date, membership_checksum=checksum,
    )
    return (storage[1] if storage is not None else snapshot_id), checksum


def _load_persisted_taxonomy_snapshot(
    tag_type: TagType,
    as_of_date: str,
) -> dict[str, list[str]] | None:
    manifests = MARKET_D1_CLIENT.query(
        """
        SELECT snapshot_id, membership_checksum, expected_row_count, persisted_row_count, status
          FROM sector_taxonomy_snapshot_runs_v1
         WHERE snapshot_date=? AND tag_type=?
         LIMIT 1
        """,
        [as_of_date, tag_type],
    )
    if not manifests or str(manifests[0].get("status") or "") != "ready":
        return None
    manifest = manifests[0]
    snapshot_id = str(manifest.get("snapshot_id") or "").strip()
    expected_checksum = str(manifest.get("membership_checksum") or "").strip()
    expected_count = int(manifest.get("expected_row_count") or 0)
    rows_sql = """
        SELECT tag, symbol, source
          FROM sector_taxonomy_membership_snapshots_v1
         WHERE snapshot_date=? AND tag_type=? AND snapshot_id=?
         ORDER BY tag, symbol
        """
    storage_date, storage_id = as_of_date, snapshot_id
    rows = MARKET_D1_CLIENT.query(rows_sql, [as_of_date, tag_type, snapshot_id])
    if not rows and expected_count > 0:
        # A run receipt: the unchanged membership is stored once, under an earlier date.
        storage = resolve_taxonomy_storage(
            MARKET_D1_CLIENT.query, tag_type=tag_type, run_date=as_of_date,
            membership_checksum=expected_checksum,
        )
        if storage is not None and storage != (as_of_date, snapshot_id):
            storage_date, storage_id = storage
            rows = MARKET_D1_CLIENT.query(rows_sql, [storage_date, tag_type, storage_id])
    by_tag: dict[str, list[str]] = {}
    industry_by_symbol: dict[str, str] = {}
    for row in rows:
        source = str(row.get("source") or "").strip()
        expected_source = FINLAB_TAXONOMY_SOURCES.get(tag_type)
        if expected_source and source != expected_source:
            raise RuntimeError(
                f"sector_taxonomy_snapshot_owner_violation:{as_of_date}:{tag_type}:{source or 'missing'}"
            )
        tag = str(row.get("tag") or "").strip()
        symbol = str(row.get("symbol") or "").strip()
        if tag and symbol:
            if tag_type == "industry" and symbol in industry_by_symbol and industry_by_symbol[symbol] != tag:
                raise RuntimeError(
                    f"sector_taxonomy_snapshot_industry_cardinality_failed:{as_of_date}:{symbol}"
                )
            if tag_type == "industry":
                industry_by_symbol[symbol] = tag
            by_tag.setdefault(tag, []).append(symbol)
    actual_snapshot_id, actual_checksum = _taxonomy_snapshot_identity(tag_type, as_of_date, by_tag)
    stored_snapshot_id, _ = _taxonomy_snapshot_identity(tag_type, storage_date, by_tag)
    if (
        not snapshot_id
        or len(rows) != expected_count
        or int(manifest.get("persisted_row_count") or 0) != expected_count
        or actual_snapshot_id != snapshot_id
        or stored_snapshot_id != storage_id
        or actual_checksum != expected_checksum
    ):
        raise RuntimeError(f"sector_taxonomy_snapshot_integrity_failed:{as_of_date}:{tag_type}")
    return by_tag


def _taxonomy_owner_tx() -> Any:
    """One PG transaction holding the shared taxonomy lock; a no-op in D1 mode."""
    from services.pg_d1_adapter import advisory_lock, with_domain_transaction

    return with_domain_transaction(
        "market",
        [advisory_lock("market", "market:finlab_taxonomy_owner:repair", hash_fn="hashtext")],
    )


def _write_unchanged_taxonomy_receipt(
    tag_type: TagType,
    as_of_date: str,
    snapshot_id: str,
    checksum: str,
    payload: list[tuple],
) -> bool:
    """Record a ready run without rows when the membership equals the previous ready run's (MK-2).

    The rows stay under the earlier date; readers resolve them by checksum
    (resolve_taxonomy_storage). Any difference, including source_as_of_date or
    lineage, or rows already present for this date, falls back to a full write.
    """
    previous = MARKET_D1_CLIENT.query(
        """
        SELECT snapshot_date, membership_checksum
          FROM sector_taxonomy_snapshot_runs_v1
         WHERE tag_type=? AND status='ready' AND snapshot_date<?
         ORDER BY snapshot_date DESC
         LIMIT 1
        """,
        [tag_type, as_of_date],
    )
    if not previous or str(previous[0].get("membership_checksum") or "") != checksum:
        return False
    storage = resolve_taxonomy_storage(
        MARKET_D1_CLIENT.query, tag_type=tag_type,
        run_date=str(previous[0].get("snapshot_date") or ""), membership_checksum=checksum,
    )
    if storage is None:
        return False
    own_rows = MARKET_D1_CLIENT.query(
        """
        SELECT 1 AS present
          FROM sector_taxonomy_membership_snapshots_v1
         WHERE snapshot_date=? AND tag_type=?
         LIMIT 1
        """,
        [as_of_date, tag_type],
    )
    if own_rows:
        return False
    stored = MARKET_D1_CLIENT.query(
        """
        SELECT tag, symbol, source, source_as_of_date, source_lineage_json, membership_checksum
          FROM sector_taxonomy_membership_snapshots_v1
         WHERE snapshot_date=? AND tag_type=? AND snapshot_id=?
        """,
        [storage[0], tag_type, storage[1]],
    )
    if any(str(row.get("membership_checksum") or "") != checksum for row in stored):
        return False
    stored_payload = sorted(
        (
            str(row.get("tag") or ""), str(row.get("symbol") or ""), str(row.get("source") or ""),
            str(row.get("source_as_of_date") or ""), row.get("source_lineage_json"),
        )
        for row in stored
    )
    if stored_payload != sorted(payload):
        return False
    MARKET_D1_CLIENT.execute(
        """
        INSERT INTO sector_taxonomy_snapshot_runs_v1 (
          snapshot_date, tag_type, snapshot_id, membership_checksum,
          expected_row_count, persisted_row_count, status, completed_at
        ) VALUES (?, ?, ?, ?, ?, ?, 'ready', CURRENT_TIMESTAMP)
        ON CONFLICT(snapshot_date, tag_type) DO UPDATE SET
          snapshot_id=excluded.snapshot_id,
          membership_checksum=excluded.membership_checksum,
          expected_row_count=excluded.expected_row_count,
          persisted_row_count=excluded.persisted_row_count,
          status='ready',
          error_code=NULL,
          completed_at=CURRENT_TIMESTAMP,
          updated_at=CURRENT_TIMESTAMP
        """,
        [as_of_date, tag_type, snapshot_id, checksum, len(payload), len(stored)],
    )
    return True


def _persist_taxonomy_snapshot(
    tag_type: TagType,
    as_of_date: str,
    rows: list[dict],
    tag_members: dict[str, list[str]],
) -> tuple[str, str]:
    snapshot_id, checksum = _taxonomy_snapshot_identity(tag_type, as_of_date, tag_members)
    expected_count = sum(len(set(symbols)) for symbols in tag_members.values())
    # PG: check + "writing" marker commit together; rows follow in short transactions of <= 100 rows.
    with _taxonomy_owner_tx():
        existing = MARKET_D1_CLIENT.query(
            """
        SELECT snapshot_id, membership_checksum, status
          FROM sector_taxonomy_snapshot_runs_v1
         WHERE snapshot_date=? AND tag_type=?
         LIMIT 1
        """,
            [as_of_date, tag_type],
        )
        if existing:
            existing_id = str(existing[0].get("snapshot_id") or "").strip()
            existing_checksum = str(existing[0].get("membership_checksum") or "").strip()
            if existing_id != snapshot_id or existing_checksum != checksum:
                raise RuntimeError(f"sector_taxonomy_snapshot_immutable_conflict:{as_of_date}:{tag_type}")
            if str(existing[0].get("status") or "") == "ready":
                return snapshot_id, checksum

        canonical_rows: dict[tuple[str, str], dict] = {}
        for row in rows:
            tag = str(row.get("tag") or "").strip()
            symbol = str(row.get("symbol") or "").strip()
            if tag and symbol:
                canonical_rows.setdefault((tag, symbol), row)
        payload: list[tuple] = []
        for (tag, symbol), row in sorted(canonical_rows.items()):
            source = str(row.get("source") or "").strip()
            if source != FINLAB_TAXONOMY_SOURCES[tag_type]:
                raise RuntimeError(f"sector_taxonomy_snapshot_source_invalid:{tag_type}:{source or 'missing'}")
            source_as_of = str(row.get("source_as_of_date") or as_of_date).strip() or as_of_date
            payload.append((tag, symbol, source, source_as_of, row.get("lineage_json")))

        if _write_unchanged_taxonomy_receipt(tag_type, as_of_date, snapshot_id, checksum, payload):
            return snapshot_id, checksum

        MARKET_D1_CLIENT.execute(
            """
        INSERT INTO sector_taxonomy_snapshot_runs_v1 (
          snapshot_date, tag_type, snapshot_id, membership_checksum,
          expected_row_count, persisted_row_count, status
        ) VALUES (?, ?, ?, ?, ?, 0, 'writing')
        ON CONFLICT(snapshot_date, tag_type) DO UPDATE SET
          snapshot_id=excluded.snapshot_id,
          membership_checksum=excluded.membership_checksum,
          expected_row_count=excluded.expected_row_count,
          persisted_row_count=0,
          status='writing',
          error_code=NULL,
          updated_at=CURRENT_TIMESTAMP
        """,
            [as_of_date, tag_type, snapshot_id, checksum, expected_count],
        )

    statements: list[tuple[str, list]] = []
    for tag, symbol, source, source_as_of, lineage_json in payload:
        statements.append((
            """
            INSERT OR IGNORE INTO sector_taxonomy_membership_snapshots_v1 (
              snapshot_date, snapshot_id, tag_type, tag, symbol, source,
              source_as_of_date, source_lineage_json, membership_checksum
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            """.strip(),
            [
                as_of_date, snapshot_id, tag_type, tag, symbol, source,
                source_as_of, lineage_json, checksum,
            ],
        ))
    try:
        for offset in range(0, len(statements), 100):
            with _taxonomy_owner_tx():
                MARKET_D1_CLIENT.batch_execute(statements[offset:offset + 100], chunk_size=100)
        counts = MARKET_D1_CLIENT.query(
            """
            SELECT COUNT(*) row_count,
                   MIN(membership_checksum) min_checksum,
                   MAX(membership_checksum) max_checksum
              FROM sector_taxonomy_membership_snapshots_v1
             WHERE snapshot_date=? AND tag_type=? AND snapshot_id=?
            """,
            [as_of_date, tag_type, snapshot_id],
        )
        persisted_count = int((counts[0] if counts else {}).get("row_count") or 0)
        min_checksum = str((counts[0] if counts else {}).get("min_checksum") or "")
        max_checksum = str((counts[0] if counts else {}).get("max_checksum") or "")
        if (
            persisted_count != expected_count
            or (expected_count > 0 and min_checksum != checksum)
            or (expected_count > 0 and max_checksum != checksum)
        ):
            raise RuntimeError(
                f"sector_taxonomy_snapshot_write_incomplete:{as_of_date}:{tag_type}:"
                f"{persisted_count}/{expected_count}"
            )
        with _taxonomy_owner_tx():
            MARKET_D1_CLIENT.execute(
                """
            UPDATE sector_taxonomy_snapshot_runs_v1
               SET persisted_row_count=?, status='ready', error_code=NULL,
                   completed_at=CURRENT_TIMESTAMP, updated_at=CURRENT_TIMESTAMP
             WHERE snapshot_date=? AND tag_type=? AND snapshot_id=?
            """,
                [persisted_count, as_of_date, tag_type, snapshot_id],
            )
    except Exception as exc:
        with _taxonomy_owner_tx():
            MARKET_D1_CLIENT.execute(
                """
            UPDATE sector_taxonomy_snapshot_runs_v1
               SET status='failed', error_code=?, updated_at=CURRENT_TIMESTAMP
             WHERE snapshot_date=? AND tag_type=? AND snapshot_id=?
            """,
                [str(exc)[:500], as_of_date, tag_type, snapshot_id],
            )
        raise
    return snapshot_id, checksum


def _load_taxonomy_memberships(
    tag_type: TagType,
    as_of_date: str | None = None,
    *,
    reconstruction_mode: str = "native",
) -> dict[str, list[str]]:
    """Load the exact taxonomy membership available for this decision date."""
    if as_of_date:
        persisted = _load_persisted_taxonomy_snapshot(tag_type, as_of_date)
        if persisted is not None:
            return persisted
        if reconstruction_mode == "historical_reconstruction":
            raise RuntimeError(f"historical_taxonomy_snapshot_missing:{as_of_date}:{tag_type}")

    rows: list[dict] = []
    try:
        expected_source = FINLAB_TAXONOMY_SOURCES[tag_type]
        sql = """
            SELECT tag, symbol, source, as_of_date source_as_of_date, lineage_json
              FROM finlab_taxonomy_tags
             WHERE tag_type = ? AND source = ?
        """
        params: list = [tag_type, expected_source]
        if as_of_date:
            sql += " AND date(as_of_date) <= date(?)"
            params.append(as_of_date)
        if tag_type == "industry":
            sql = f"""
                SELECT tag, symbol, source, as_of_date source_as_of_date, lineage_json
                  FROM (
                    SELECT tag, symbol, source, as_of_date, lineage_json,
                           ROW_NUMBER() OVER (
                             PARTITION BY symbol
                             ORDER BY date(as_of_date) DESC, tag ASC
                           ) AS rn
                      FROM finlab_taxonomy_tags
                     WHERE tag_type = ? AND source = ?
                     {"AND date(as_of_date) <= date(?)" if as_of_date else ""}
                  )
                 WHERE rn=1
            """
        rows.extend(MARKET_D1_CLIENT.query(sql, params))
    except Exception as exc:
        raise RuntimeError(f"finlab_taxonomy_load_failed:{tag_type}:{exc}") from exc

    by_tag: dict[str, list[str]] = {}
    seen: set[tuple[str, str]] = set()
    for row in rows:
        tag = str(row.get("tag") or "").strip()
        symbol = str(row.get("symbol") or "").strip()
        key = (tag, symbol)
        if tag and symbol and key not in seen:
            seen.add(key)
            by_tag.setdefault(tag, []).append(symbol)
    if as_of_date and by_tag:
        _persist_taxonomy_snapshot(tag_type, as_of_date, rows, by_tag)
    return by_tag


def _accumulate_cash_flow(
    flows: dict[str, CashFlow],
    row: dict,
    *,
    seen_symbol_dates: set[tuple[str, str]],
) -> None:
    symbol = str(row.get("symbol") or "").strip()
    date = str(row.get("date") or "").strip()
    key = (symbol, date)
    if not symbol or not date or key in seen_symbol_dates:
        return
    # Canonical owns the entire row, including unknown fields; legacy fills absent rows only.
    seen_symbol_dates.add(key)
    entry = flows.setdefault(
        symbol,
        {"foreign_net": 0.0, "trust_net": 0.0, "dealer_net": 0.0, "total_net": 0.0},
    )
    close = row.get("close")
    price_valid = isinstance(close, (int, float)) and not isinstance(close, bool) and math.isfinite(close) and close > 0
    daily = []
    for field in ("foreign_net", "trust_net", "dealer_net"):
        value = row.get(field)
        valid = price_valid and isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(value)
        cash = float(value) * close / 1e8 if valid else None
        daily.append(cash)
        entry[field] = entry[field] + cash if entry[field] is not None and cash is not None else None
    entry["total_net"] = entry["total_net"] + sum(daily) if entry["total_net"] is not None and all(v is not None for v in daily) else None


def _attach_market_closes(rows: list[dict]) -> None:
    """Attach the exact row-date Market close without a cross-D1 join."""
    if not rows:
        return
    id_to_symbol, symbol_to_id = _load_stock_identities()
    dated_rows = [row for row in rows if str(row.get("date") or "").strip()]
    required_ids = sorted({
        symbol_to_id[str(row.get("symbol") or "").strip()]
        for row in dated_rows
        if str(row.get("symbol") or "").strip() in symbol_to_id
    }, key=str)
    if not required_ids:
        return
    min_date = min(str(row["date"]) for row in dated_rows)
    max_date = max(str(row["date"]) for row in dated_rows)
    prices_by_symbol: dict[str, list[tuple[str, float]]] = {}
    for offset in range(0, len(required_ids), 80):
        chunk = required_ids[offset:offset + 80]
        placeholders = ",".join("?" for _ in chunk)
        price_rows = MARKET_D1_CLIENT.query(
            f"""
            SELECT stock_id, date, close
              FROM stock_prices
             WHERE stock_id IN ({placeholders})
               AND date <= ?
               AND date >= date(?, '-20 days')
               AND close IS NOT NULL
             ORDER BY stock_id, date
            """,
            [*chunk, max_date, min_date],
        )
        for price_row in price_rows:
            symbol = id_to_symbol.get(str(price_row.get("stock_id")))
            if symbol:
                prices_by_symbol.setdefault(symbol, []).append(
                    (str(price_row.get("date") or ""), float(price_row.get("close") or 0))
                )
    for row in rows:
        symbol = str(row.get("symbol") or "").strip()
        target_date = str(row.get("date") or "").strip()
        history = prices_by_symbol.get(symbol) or []
        dates = [date for date, _ in history]
        index = bisect_right(dates, target_date) - 1
        row["close"] = history[index][1] if index >= 0 and history[index][0] == target_date else None


def _load_canonical_symbol_cash_flows_5d(
    dates: list[str],
    flows: dict[str, CashFlow],
    seen_symbol_dates: set[tuple[str, str]],
) -> None:
    if not dates:
        return
    placeholders = ",".join("?" for _ in dates)
    rows = MARKET_D1_CLIENT.query(
        f"""
        SELECT c.stock_id AS symbol, c.date,
               c.foreign_net AS foreign_net,
               c.trust_net AS trust_net,
               c.dealer_net AS dealer_net
          FROM canonical_chip_daily c
         WHERE c.date IN ({placeholders})
        """,
        dates,
    )
    _attach_market_closes(rows)
    for row in rows:
        _accumulate_cash_flow(flows, row, seen_symbol_dates=seen_symbol_dates)


def _load_legacy_symbol_cash_flows_5d(
    dates: list[str],
    flows: dict[str, CashFlow],
    seen_symbol_dates: set[tuple[str, str]],
) -> None:
    if not dates:
        return
    placeholders = ",".join("?" for _ in dates)
    rows = MARKET_D1_CLIENT.query(
        f"""
        SELECT c.symbol, c.date,
               c.foreign_net AS foreign_net,
               c.trust_net AS trust_net,
               c.dealer_net AS dealer_net
          FROM chip_data c
         WHERE c.date IN ({placeholders})
        """,
        dates,
    )
    _attach_market_closes(rows)
    for row in rows:
        _accumulate_cash_flow(flows, row, seen_symbol_dates=seen_symbol_dates)


def _load_symbol_cash_flows_5d(as_of_date: str, lookback_days: int = 5) -> dict[str, CashFlow]:
    """Load per-symbol 5-day institutional cash flow in TWD billions.

    FinLab canonical rows are primary. Legacy TWSE/TPEX chip_data only fills
    symbol-date gaps that canonical data has not materialized yet. Both sources
    use the same observed Market session window ending on as_of_date.
    """
    if isinstance(lookback_days, bool) or not isinstance(lookback_days, int) or lookback_days <= 0:
        raise ValueError("cash_flow_lookback_must_be_positive_integer")
    date_rows = MARKET_D1_CLIENT.query(
        """
        SELECT DISTINCT date
          FROM stock_prices
         WHERE date <= ?
         ORDER BY date DESC
         LIMIT ?
        """,
        [as_of_date, lookback_days],
    )
    dates = [str(row["date"]) for row in date_rows if row.get("date")]
    if len(dates) != lookback_days or dates[0] != as_of_date:
        raise RuntimeError("cash_flow_market_window_unavailable")
    flows: dict[str, CashFlow] = {}
    seen_symbol_dates: set[tuple[str, str]] = set()
    _load_canonical_symbol_cash_flows_5d(dates, flows, seen_symbol_dates)
    _load_legacy_symbol_cash_flows_5d(dates, flows, seen_symbol_dates)
    observed_counts: dict[str, int] = {}
    for symbol, _ in seen_symbol_dates:
        observed_counts[symbol] = observed_counts.get(symbol, 0) + 1
    for symbol, flow in flows.items():
        if observed_counts[symbol] != len(dates):
            for field in flow:
                flow[field] = None
    return flows


def _aggregate_tag_cash_flows(
    tag_members: dict[str, list[str]],
    symbol_flows: dict[str, CashFlow],
) -> dict[str, CashFlow]:
    tag_flows: dict[str, CashFlow] = {}
    for tag, members in tag_members.items():
        flow: CashFlow = {"foreign_net": 0.0, "trust_net": 0.0, "dealer_net": 0.0, "total_net": 0.0}
        for field in flow:
            if not members:
                flow[field] = None
            for symbol in members:
                value = symbol_flows.get(symbol, {}).get(field)
                if value is None:
                    flow[field] = None
                    break
                flow[field] += value
        tag_flows[tag] = flow
    return tag_flows


def _load_stock_names() -> dict[str, str]:
    rows = CORE_D1_CLIENT.query("SELECT symbol, name FROM stocks")
    return {
        str(r.get("symbol")): str(r.get("name") or r.get("symbol"))
        for r in rows
        if r.get("symbol")
    }


def write_sector_flow_stock_details(
    *,
    as_of_date: str,
    tag_members: dict[str, list[str]],
    symbol_flows: dict[str, CashFlow],
    top_per_theme: int = 10,
) -> int:
    """Refresh sector_flow_stocks so UI detail rows do not fall back to stale dates."""
    stock_names = _load_stock_names()
    statements: list[tuple[str, list]] = [
        ("DELETE FROM sector_flow_stocks WHERE date = ?", [as_of_date])
    ]
    for tag, members in tag_members.items():
        ranked = sorted(
            (
                (symbol, symbol_flows.get(symbol))
                for symbol in members
                if symbol_flows.get(symbol) and float(symbol_flows[symbol].get("total_net") or 0.0) > 0
            ),
            key=lambda item: float((item[1] or {}).get("total_net") or 0.0),
            reverse=True,
        )[: max(1, int(top_per_theme))]
        for symbol, flow in ranked:
            if not flow:
                continue
            statements.append((
                """
                INSERT INTO sector_flow_stocks
                  (date, theme, symbol, name, net_amount, foreign_net, trust_net, volume_ratio, classification)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                """.strip(),
                [
                    as_of_date,
                    tag,
                    symbol,
                    stock_names.get(symbol, symbol),
                    round(flow["total_net"], 4) if flow.get("total_net") is not None else None,
                    round(flow["foreign_net"], 4) if flow.get("foreign_net") is not None else None,
                    round(flow["trust_net"], 4) if flow.get("trust_net") is not None else None,
                    None,
                    "top",
                ],
            ))

    with _taxonomy_owner_tx():
        if len(statements) == 1:
            MARKET_D1_CLIENT.execute(statements[0][0], statements[0][1])
            return 0
        result = MARKET_D1_CLIENT.batch_execute(statements, chunk_size=100)
    written = max(0, int(result.get("success_count") or result.get("total") or 0) - 1)
    logger.info(f"[sector_flow] Wrote {written} sector_flow_stocks rows for {as_of_date}")
    return written


def _load_prev_rs_ratios(
    classification: Classification,
    as_of_date: str,
) -> dict[str, float]:
    """
    Load prev rs_ratio (5 trading days ago) for momentum computation.

    V1 dailyRecommendation.ts:183-188 logic:
      pick the 5th-most-recent date strictly before as_of_date that has rs_ratio data.
    """
    sql = """
    SELECT sector, rs_ratio FROM sector_flow
    WHERE classification = ?
      AND pit_lineage_version = ?
      AND rs_ratio IS NOT NULL
      AND date = (
        SELECT date FROM sector_flow
        WHERE classification = ?
          AND pit_lineage_version = ?
          AND rs_ratio IS NOT NULL AND date < ?
        GROUP BY date
        ORDER BY date DESC LIMIT 1 OFFSET 4
      )
    ORDER BY sector
    """
    rows = MARKET_D1_CLIENT.query(sql, [
        classification, SECTOR_FLOW_PIT_LINEAGE_VERSION,
        classification, SECTOR_FLOW_PIT_LINEAGE_VERSION, as_of_date,
    ])
    return {
        r["sector"]: float(r["rs_ratio"])
        for r in rows
        if r.get("sector") and r.get("rs_ratio") is not None
    }


def _as_quadrant(value: object):
    text = str(value or "").strip()
    return text if text in {"Leading", "Weakening", "Lagging", "Improving"} else None


def _load_rrg_history(
    classification: Classification,
    as_of_date: str,
    *,
    tail_window: int = 60,
) -> dict[str, list[RrgHistoryPoint]]:
    """Load per-sector RRG tail history before the current date."""
    sql = """
    SELECT sector, date, rs_ratio, rs_momentum, quadrant
    FROM sector_flow
    WHERE classification = ?
      AND pit_lineage_version = ?
      AND rs_ratio IS NOT NULL
      AND date IN (
        SELECT date
        FROM sector_flow
        WHERE classification = ?
          AND pit_lineage_version = ?
          AND rs_ratio IS NOT NULL AND date < ?
        GROUP BY date
        ORDER BY date DESC
        LIMIT ?
      )
    ORDER BY sector ASC, date ASC
    """
    rows = MARKET_D1_CLIENT.query(sql, [
        classification, SECTOR_FLOW_PIT_LINEAGE_VERSION,
        classification, SECTOR_FLOW_PIT_LINEAGE_VERSION, as_of_date, int(tail_window),
    ])
    out: dict[str, list[RrgHistoryPoint]] = {}
    for row in rows:
        sector = str(row.get("sector") or "").strip()
        date = str(row.get("date") or "").strip()
        if not sector or not date:
            continue
        out.setdefault(sector, []).append(
            RrgHistoryPoint(
                date=date,
                rs_ratio=row.get("rs_ratio"),
                rs_momentum=row.get("rs_momentum"),
                quadrant=_as_quadrant(row.get("quadrant")),
            )
        )
    return out


def compute_sector_flow_for_tag_type(
    tag_type: TagType,
    as_of_date: str,
    *,
    tag_members: Optional[dict[str, list[str]]] = None,
) -> list[RrgPoint]:
    """
    Compute RrgPoints for all tags of a given tag_type as of a date.
    Pure computation — does NOT write to D1 (call write_sector_flow to persist).
    """
    if tag_members is None:
        tag_members = _load_taxonomy_memberships(tag_type)
    returns = _load_member_returns_5d(as_of_date)
    twii_ret = _load_twii_return_5d(as_of_date)
    classification = _tag_type_to_classification(tag_type)
    prev_rs = _load_prev_rs_ratios(classification, as_of_date)
    rrg_history = _load_rrg_history(classification, as_of_date)

    points: list[RrgPoint] = []
    for tag, members in tag_members.items():
        member_returns = [returns[s] for s in members if s in returns]
        pt = build_rrg_point(
            sector=tag,
            member_returns=member_returns,
            benchmark_return_5d=twii_ret,
            prev_rs_ratio=prev_rs.get(tag),
        )
        pt = build_rotation_model(
            pt,
            rrg_history.get(tag, []),
            as_of_date=as_of_date,
            tail_window=20,
        )
        points.append(pt)

    logger.info(
        f"[sector_flow] tag_type={tag_type} as_of={as_of_date} "
        f"twii_5d={twii_ret*100:.2f}% "
        f"total_tags={len(points)} "
        f"with_rs={sum(1 for p in points if p.rs_ratio is not None)}"
    )
    return points


def write_sector_flow(
    points: list[RrgPoint],
    classification: Classification,
    as_of_date: str,
    cash_flows: Optional[dict[str, CashFlow]] = None,
    session_stats: Optional[dict[str, SectorSessionStats]] = None,
    *,
    taxonomy_snapshot_id: str,
    taxonomy_membership_checksum: str,
    knowledge_cutoff_date: str,
    reconstruction_mode: str,
) -> int:
    """
    Upsert sector_flow rows.

    UNIQUE constraint: (date, sector, classification) — use INSERT OR REPLACE.
    Cash-flow fields preserve unknown values as NULL; observed zero remains zero.
    """
    # Replace the complete derived classification slice. Upsert-only semantics
    # leave sectors that disappeared from the active FinLab snapshot behind.
    statements: list[tuple[str, list]] = [
        ("DELETE FROM sector_flow WHERE date=? AND classification=?", [as_of_date, classification])
    ]
    available_at = datetime.now(timezone.utc).isoformat()
    for pt in points:
        if pt.rs_ratio is None:
            continue  # skip tags without enough members
        flow = (cash_flows or {}).get(pt.sector) or {}
        stats = (session_stats or {}).get(pt.sector)
        if not stats or int(stats.get("stock_count") or 0) <= 0:
            logger.warning(
                "[sector_flow] skip incomplete PIT breadth sector=%s classification=%s date=%s",
                pt.sector,
                classification,
                as_of_date,
            )
            continue
        statements.append((
            """
            INSERT INTO sector_flow (
              date, sector, classification, rs_ratio, rs_momentum, quadrant,
              rotation_velocity, rotation_acceleration, quadrant_age, transition_path,
              rotation_score, rotation_regime, rotation_hysteresis, rotation_window, rrg_tail_json,
              stock_count, up_count, turnover_value, turnover_share, turnover_share_delta,
              foreign_net, trust_net, total_net, updated_at, pit_lineage_version,
              taxonomy_snapshot_id, taxonomy_membership_checksum, knowledge_cutoff_date, reconstruction_mode
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(date, sector, classification) DO UPDATE SET
              rs_ratio = excluded.rs_ratio,
              rs_momentum = excluded.rs_momentum,
              quadrant = excluded.quadrant,
              rotation_velocity = excluded.rotation_velocity,
              rotation_acceleration = excluded.rotation_acceleration,
              quadrant_age = excluded.quadrant_age,
              transition_path = excluded.transition_path,
              rotation_score = excluded.rotation_score,
              rotation_regime = excluded.rotation_regime,
              rotation_hysteresis = excluded.rotation_hysteresis,
              rotation_window = excluded.rotation_window,
              rrg_tail_json = excluded.rrg_tail_json,
              stock_count = excluded.stock_count,
              up_count = excluded.up_count,
              turnover_value = excluded.turnover_value,
              turnover_share = excluded.turnover_share,
              turnover_share_delta = excluded.turnover_share_delta,
              foreign_net = excluded.foreign_net,
              trust_net = excluded.trust_net,
              total_net = excluded.total_net,
              updated_at = excluded.updated_at,
              pit_lineage_version = excluded.pit_lineage_version,
              taxonomy_snapshot_id = excluded.taxonomy_snapshot_id,
              taxonomy_membership_checksum = excluded.taxonomy_membership_checksum,
              knowledge_cutoff_date = excluded.knowledge_cutoff_date,
              reconstruction_mode = excluded.reconstruction_mode
            """.strip(),
            [
                as_of_date,
                pt.sector,
                classification,
                pt.rs_ratio,
                pt.rs_momentum,
                pt.quadrant,
                pt.rotation_velocity,
                pt.rotation_acceleration,
                pt.quadrant_age,
                pt.transition_path,
                pt.rotation_score,
                pt.rotation_regime,
                pt.rotation_hysteresis,
                pt.rotation_window,
                json.dumps(pt.rrg_tail, ensure_ascii=False, sort_keys=True),
                int(stats["stock_count"]),
                int(stats["up_count"]),
                round(float(stats["turnover_value"]), 4),
                round(float(stats["turnover_share"]), 8),
                round(float(stats["turnover_share_delta"]), 8),
                round(flow["foreign_net"], 4) if flow.get("foreign_net") is not None else None,
                round(flow["trust_net"], 4) if flow.get("trust_net") is not None else None,
                round(flow["total_net"], 4) if flow.get("total_net") is not None else None,
                available_at,
                SECTOR_FLOW_PIT_LINEAGE_VERSION,
                taxonomy_snapshot_id,
                taxonomy_membership_checksum,
                knowledge_cutoff_date,
                reconstruction_mode,
            ],
        ))

    from services.pg_d1_adapter import advisory_lock, with_domain_transaction

    # Bounded slice replacement (~30-150 tags per classification, max <= 250 rows/tx, <= 5s lock_timeout).
    with with_domain_transaction(
        "market",
        [advisory_lock("market", "market:finlab_taxonomy_owner:repair", hash_fn="hashtext")],
    ):
        if len(statements) == 1:
            # An empty canonical membership is still a complete replacement: clear
            # any rows left by the prior owner for this date/classification.
            MARKET_D1_CLIENT.batch_execute(statements)
            return 0
        result = MARKET_D1_CLIENT.batch_execute(statements)
    written = max(0, int(result.get("success_count") or result.get("total") or 0) - 1)
    logger.info(f"[sector_flow] Wrote {written} {classification} rows for {as_of_date}")
    return written


def _persist_sector_flow_rebuild_run(
    *,
    run_id: str,
    signal_date: str,
    status: Literal["pass", "blocked", "failed"],
    reconstruction_mode: str,
    taxonomy_snapshot_ids: dict[str, str],
    membership_checksums: dict[str, str],
    rows_written: int,
    blockers: list[str],
) -> None:
    OPS_D1_CLIENT.execute(
        """
        INSERT INTO sector_flow_pit_rebuild_runs_v1 (
          run_id, signal_date, status, reconstruction_mode,
          taxonomy_snapshot_ids_json, membership_checksums_json,
          rows_written, blocker_json, completed_at
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, CURRENT_TIMESTAMP)
        """,
        [
            run_id,
            signal_date,
            status,
            reconstruction_mode,
            json.dumps(taxonomy_snapshot_ids, ensure_ascii=False, sort_keys=True),
            json.dumps(membership_checksums, ensure_ascii=False, sort_keys=True),
            rows_written,
            json.dumps(blockers, ensure_ascii=False, sort_keys=True),
        ],
    )


def run_sector_flow_pipeline(
    as_of_date: str,
    *,
    reconstruction_mode: Literal["native", "historical_reconstruction"] = "native",
    producer_position: str = "post_recommendation_for_next_decision_session",
) -> dict:
    """
    Full pipeline: compute industry_theme + subindustry + industry,
    write all to sector_flow.

    Called by:
    - daily_pipeline_v2.py node_compute_sector_flow
    - backfill scripts (with explicit date)

    Each tag_type runs independently — failure in one does not block others.
    Subindustry is optional: if no rows exist for that tag_type the path
    silently writes 0 rows.
    """
    run_id = (
        f"sector-flow:{as_of_date}:{reconstruction_mode}:"
        f"{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S%fZ')}"
    )
    summary: dict = {
        "as_of_date": as_of_date,
        "pit_lineage_version": SECTOR_FLOW_PIT_LINEAGE_VERSION,
        "producer_position": producer_position,
        "reconstruction_mode": reconstruction_mode,
        "same_signal_date_consumption_allowed": False,
        "rebuild_run_id": run_id,
    }

    paths: list[tuple[TagType, Classification]] = [
        ("industry_theme", "industry_theme"),
        ("subindustry", "subindustry"),
        ("industry", "industry"),
    ]

    symbol_flows = _load_symbol_cash_flows_5d(as_of_date)
    symbol_session_state = _load_symbol_session_state(as_of_date)
    failures: list[str] = []
    taxonomy_snapshot_ids: dict[str, str] = {}
    membership_checksums: dict[str, str] = {}
    rows_written = 0
    for tag_type, classification in paths:
        try:
            tag_members = _load_taxonomy_memberships(
                tag_type,
                as_of_date,
                reconstruction_mode=reconstruction_mode,
            )
            taxonomy_snapshot_id, taxonomy_checksum = _stored_taxonomy_snapshot_identity(
                tag_type, as_of_date, tag_members,
            )
            taxonomy_snapshot_ids[tag_type] = taxonomy_snapshot_id
            membership_checksums[tag_type] = taxonomy_checksum
            pts = compute_sector_flow_for_tag_type(tag_type, as_of_date, tag_members=tag_members)
            tag_flows = _aggregate_tag_cash_flows(tag_members, symbol_flows)
            tag_session_stats = _aggregate_tag_session_stats(tag_members, symbol_session_state)
            written = write_sector_flow(
                pts,
                classification,
                as_of_date,
                tag_flows,
                tag_session_stats,
                taxonomy_snapshot_id=taxonomy_snapshot_id,
                taxonomy_membership_checksum=taxonomy_checksum,
                knowledge_cutoff_date=as_of_date,
                reconstruction_mode=reconstruction_mode,
            )
            counts = {"Leading": 0, "Weakening": 0, "Lagging": 0, "Improving": 0}
            rows_written += int(written)
            regimes: dict[str, int] = {}
            for p in pts:
                if p.quadrant:
                    counts[p.quadrant] = counts.get(p.quadrant, 0) + 1
                if p.rotation_regime:
                    regimes[p.rotation_regime] = regimes.get(p.rotation_regime, 0) + 1
            summary[tag_type] = {
                "total_tags": len(pts),
                "with_rs": sum(1 for p in pts if p.rs_ratio is not None),
                "with_rotation": sum(1 for p in pts if p.rotation_score is not None),
                "written": written,
                "breadth_ready": sum(1 for row in tag_session_stats.values() if row["stock_count"] > 0),
                "taxonomy_snapshot_id": taxonomy_snapshot_id,
                "taxonomy_membership_checksum": taxonomy_checksum,
                "knowledge_cutoff_date": as_of_date,
                "participation_ready": sum(1 for row in tag_session_stats.values() if row["turnover_value"] >= 0),
                "quadrants": counts,
                "rotation_regimes": regimes,
            }
            if tag_type == "industry_theme":
                summary[tag_type]["stock_details_written"] = write_sector_flow_stock_details(
                    as_of_date=as_of_date,
                    tag_members=tag_members,
                    symbol_flows=symbol_flows,
                )
        except Exception as e:
            logger.error(f"[sector_flow] {tag_type} path failed: {e}")
            summary[tag_type] = {"error": str(e)}

        path_summary = summary[tag_type]
        if path_summary.get("error"):
            failures.append(f"{tag_type}:error:{path_summary['error']}")
            continue
        total_tags = int(path_summary.get("total_tags") or 0)
        written = int(path_summary.get("written") or 0)
        breadth_ready = int(path_summary.get("breadth_ready") or 0)
        participation_ready = int(path_summary.get("participation_ready") or 0)
        if total_tags <= 0:
            failures.append(f"{tag_type}:tag_pool_empty")
        elif written <= 0:
            failures.append(f"{tag_type}:no_rows_written")
        elif breadth_ready < written:
            failures.append(f"{tag_type}:breadth_incomplete:{breadth_ready}/{written}")
        elif participation_ready < written:
            failures.append(
                f"{tag_type}:participation_incomplete:{participation_ready}/{written}"
            )

    if not failures:
        try:
            from services.sector_flow_pit_history import publish_sector_generation

            summary["pit_generation"] = publish_sector_generation(
                MARKET_D1_CLIENT, generation_id=run_id, signal_date=as_of_date,
                snapshot_ids=taxonomy_snapshot_ids, expected_rows=rows_written,
            )
        except Exception as exc:
            failures.append(f"pit_generation_publication_failed:{exc}")

    summary["closure"] = {
        "status": "failed" if failures else "complete",
        "required_paths": [tag_type for tag_type, _ in paths],
        "failures": failures,
    }
    if failures:
        status: Literal["blocked", "failed"] = (
            "blocked"
            if any("historical_taxonomy_snapshot_missing" in failure for failure in failures)
            else "failed"
        )
        _persist_sector_flow_rebuild_run(
            run_id=run_id,
            signal_date=as_of_date,
            status=status,
            reconstruction_mode=reconstruction_mode,
            taxonomy_snapshot_ids=taxonomy_snapshot_ids,
            membership_checksums=membership_checksums,
            rows_written=rows_written,
            blockers=failures,
        )
        raise RuntimeError(
            "sector_flow_pit_incomplete:"
            + json.dumps(summary["closure"], ensure_ascii=False, sort_keys=True)
        )

    _persist_sector_flow_rebuild_run(
        run_id=run_id,
        signal_date=as_of_date,
        status="pass",
        reconstruction_mode=reconstruction_mode,
        taxonomy_snapshot_ids=taxonomy_snapshot_ids,
        membership_checksums=membership_checksums,
        rows_written=rows_written,
        blockers=[],
    )

    logger.info(f"[sector_flow] Pipeline complete: {summary}")
    return summary


def completed_sector_flow_closure(as_of_date: str) -> dict | None:
    """Return the date's latest rebuild when it passed and its PIT generation is published."""
    runs = OPS_D1_CLIENT.query(
        """
        SELECT run_id, status, reconstruction_mode, rows_written, completed_at
          FROM sector_flow_pit_rebuild_runs_v1
         WHERE signal_date = ? AND status <> 'running'
         ORDER BY started_at DESC, completed_at DESC, run_id DESC
         LIMIT 1
        """,
        [as_of_date],
    )
    latest = runs[0] if runs else None
    # A later failed rebuild has already replaced rows, so an older pass no longer closes the date.
    if not latest or latest.get("status") != "pass":
        return None
    generations = MARKET_D1_CLIENT.query(
        """
        SELECT generation_id, available_at, row_count
          FROM sector_flow_pit_generations_v1
         WHERE generation_id = ? AND signal_date = ?
        """,
        [latest["run_id"], as_of_date],
    )
    if not generations:
        return None
    return {
        "rebuild_run_id": latest["run_id"],
        "reconstruction_mode": latest.get("reconstruction_mode"),
        "rows_written": latest.get("rows_written"),
        "completed_at": latest.get("completed_at"),
        "pit_generation_available_at": generations[0].get("available_at"),
    }


class SectorFlowClosureInProgress(RuntimeError):
    pass


# Longer than a measured run (about 70 s), so a killed run cannot block the date for long.
SECTOR_FLOW_CLAIM_MINUTES = 15


def _claim_sector_flow_closure(as_of_date: str) -> str | None:
    """Claim the date in one statement; None while another fresh run holds it."""
    from services.pg_d1_adapter import advisory_lock, with_domain_transaction

    claim_id = (
        f"sector-flow-claim:{as_of_date}:"
        f"{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S%fZ')}"
    )
    with with_domain_transaction(
        "ops",
        [advisory_lock("ops", f"ops:sector_flow_closure:{as_of_date}")],
    ):
        result = OPS_D1_CLIENT.execute(
            """
        INSERT INTO sector_flow_pit_rebuild_runs_v1 (
          run_id, signal_date, status, reconstruction_mode,
          taxonomy_snapshot_ids_json, membership_checksums_json
        )
        SELECT ?, ?, 'running', 'native', '{}', '{}'
         WHERE NOT EXISTS (
           SELECT 1 FROM sector_flow_pit_rebuild_runs_v1
            WHERE signal_date = ? AND status = 'running'
              AND started_at > datetime('now', ?)
         )
        """,
            [claim_id, as_of_date, as_of_date, f"-{SECTOR_FLOW_CLAIM_MINUTES} minutes"],
        )
    return claim_id if int((result.get("meta") or {}).get("changes") or 0) > 0 else None


def _closed_summary(as_of_date: str, completed: dict) -> dict:
    return {
        "as_of_date": as_of_date,
        "status": "already_complete",
        "pit_lineage_version": SECTOR_FLOW_PIT_LINEAGE_VERSION,
        **completed,
        "closure": {"status": "complete", "failures": []},
    }


def ensure_sector_flow_daily_closure(
    as_of_date: str,
    *,
    producer_position: str = "post_recommendation_for_next_decision_session",
) -> dict:
    """Compute sector_flow(D) once.

    The evening chain closes the date before the screener reads it as
    same-session L1 evidence; the pipeline tail only fills a date that step
    missed, so one published generation serves both readers.
    """
    completed = completed_sector_flow_closure(as_of_date)
    if completed is not None:
        return _closed_summary(as_of_date, completed)
    claim_id = _claim_sector_flow_closure(as_of_date)
    if claim_id is None:
        raise SectorFlowClosureInProgress(f"sector_flow_closure_in_progress:{as_of_date}")
    try:
        # A run that finished between the first check and the claim already closed the date.
        completed = completed_sector_flow_closure(as_of_date)
        if completed is not None:
            return _closed_summary(as_of_date, completed)
        summary = run_sector_flow_pipeline(as_of_date, producer_position=producer_position)
        return {**summary, "status": "computed"}
    finally:
        OPS_D1_CLIENT.execute(
            "DELETE FROM sector_flow_pit_rebuild_runs_v1 WHERE run_id = ? AND status = 'running'",
            [claim_id],
        )


# ---------------------------------------------------------------------------
# PG-native SQL constants & builders (Card #955 Batch `955-b4`, Phase 1 —
# additive only; NOT wired into live execution).
#
# Shared writers across batches (Phase 2 cutover preconditions):
#   - `market.sector_flow`, `market.sector_flow_stocks`,
#     `market.sector_taxonomy_snapshot_runs_v1`,
#     `market.sector_taxonomy_membership_snapshots_v1`:
#     shared with `tools/repair_finlab_taxonomy_owner.py` (PR #902),
#     `ml-controller/services/finlab_canonical_materializer.py` (Batch `955-b4`),
#     `worker/src/lib/marketScreener.ts` (PR #936),
#     `ml-controller/services/retention_archive.py`, and
#     `worker/src/lib/retentionExactRows.ts`.
#     Taxonomy snapshot + sector_flow replace writes acquire the shared
#     `SECTOR_FLOW_TAXONOMY_LOCK_KEY = "market:finlab_taxonomy_owner:repair"`
#     via `pg_advisory_xact_lock(hashtext($1::text))` under `SET LOCAL lock_timeout = '5s'`,
#     plus standalone `ORDER BY ... FOR UPDATE` row locks before DELETE/UPDATE.
#   - `ops.sector_flow_pit_rebuild_runs_v1` (`_claim_sector_flow_closure`):
#     serialized per `signal_date` via `pg_advisory_xact_lock(hashtextextended('ops:sector_flow_closure:' || $1::text, 0))`
#     + `FOR SHARE` guard on active running claims under `SET LOCAL lock_timeout = '5s'`.
# ---------------------------------------------------------------------------

SECTOR_FLOW_LOCK_TIMEOUT_PG_SQL = "SET LOCAL lock_timeout = '5s'"
SECTOR_FLOW_CLOSURE_ADVISORY_LOCK_PG_SQL = (
    "SELECT pg_advisory_xact_lock(hashtextextended('ops:sector_flow_closure:' || $1::text, 0))"
)
SECTOR_FLOW_CLOSURE_ACTIVE_CLAIM_SHARE_PG_SQL = (
    "SELECT run_id FROM ops.sector_flow_pit_rebuild_runs_v1 "
    "WHERE signal_date = $1 AND status = 'running' "
    "AND started_at > sv_compat.sqlite_datetime(to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'), $2) "
    "ORDER BY run_id ASC FOR SHARE"
)

SECTOR_FLOW_TAXONOMY_LOCK_KEY = "market:finlab_taxonomy_owner:repair"
SECTOR_FLOW_TAXONOMY_ADVISORY_LOCK_PG_SQL = "SELECT pg_advisory_xact_lock(hashtext($1::text))"
SECTOR_FLOW_DELETE_ROW_LOCK_PG_SQL = (
    "SELECT id FROM market.sector_flow "
    "WHERE date = $1 AND classification = $2 ORDER BY id ASC FOR UPDATE"
)
SECTOR_FLOW_STOCKS_DELETE_ROW_LOCK_PG_SQL = (
    "SELECT id FROM market.sector_flow_stocks WHERE date = $1 ORDER BY id ASC FOR UPDATE"
)
TAXONOMY_SNAPSHOT_RUN_ROW_LOCK_PG_SQL = (
    "SELECT legacy_rowid FROM market.sector_taxonomy_snapshot_runs_v1 "
    "WHERE snapshot_date = $1 AND tag_type = $2 ORDER BY legacy_rowid ASC FOR UPDATE"
)

STOCK_IDENTITIES_PG_SQL = "SELECT id, symbol FROM core.stocks ORDER BY id ASC"
STOCK_NAMES_PG_SQL = "SELECT symbol, name FROM core.stocks ORDER BY id ASC"

MEMBER_RETURNS_5D_PG_SQL = (
    "SELECT stock_id, date, close "
    "FROM market.stock_prices "
    "WHERE date <= $1 AND date >= left(sv_compat.sqlite_datetime($2, '-20 days'), 10) "
    "ORDER BY stock_id ASC, date DESC"
)

# Note: `"current_date"` MUST be double-quoted in PG because `CURRENT_DATE` is a reserved keyword.
SYMBOL_SESSION_STATE_PG_SQL = (
    "WITH sessions AS ("
    "SELECT DISTINCT date FROM market.stock_prices WHERE date <= $1 ORDER BY date DESC LIMIT 2"
    "), "
    "bounds AS ("
    'SELECT MAX(date) AS "current_date", MIN(date) AS previous_date FROM sessions'
    ") "
    "SELECT cur.stock_id, cur.close AS current_close, cur.volume AS current_volume, "
    "prev.close AS previous_close, prev.volume AS previous_volume "
    "FROM bounds AS b "
    'JOIN market.stock_prices AS cur ON cur.date = b."current_date" '
    "JOIN market.stock_prices AS prev ON prev.stock_id = cur.stock_id AND prev.date = b.previous_date "
    'WHERE b."current_date" = $2 AND b."current_date" <> b.previous_date '
    "AND cur.close > 0 AND prev.close > 0 "
    "AND cur.volume IS NOT NULL AND cur.volume >= 0 "
    "AND prev.volume IS NOT NULL AND prev.volume >= 0 "
    "ORDER BY cur.stock_id ASC"
)

TWII_RETURN_SESSIONS_5D_PG_SQL = (
    "SELECT DISTINCT date FROM market.stock_prices "
    "WHERE date <= $1 AND date >= left(sv_compat.sqlite_datetime($2, '-20 days'), 10) "
    "ORDER BY date DESC LIMIT 6"
)

TWII_CLOSE_ENDPOINTS_PG_SQL = (
    "SELECT date, twii_close FROM core.market_risk WHERE date IN ($1, $2) ORDER BY date ASC"
)

TAXONOMY_STORAGE_PG_SQL = (
    "SELECT storage.snapshot_date, storage.snapshot_id "
    "FROM market.sector_taxonomy_snapshot_runs_v1 AS storage "
    "WHERE storage.tag_type = $1 AND storage.membership_checksum = $2 "
    "AND storage.status = 'ready' AND storage.snapshot_date <= $3 "
    "AND EXISTS ("
    "SELECT 1 FROM market.sector_taxonomy_membership_snapshots_v1 AS probe "
    "WHERE probe.snapshot_id = storage.snapshot_id "
    "AND probe.snapshot_date = storage.snapshot_date "
    "AND probe.tag_type = storage.tag_type"
    ") "
    "ORDER BY storage.snapshot_date DESC LIMIT 1"
)

PERSISTED_TAXONOMY_MANIFEST_PG_SQL = (
    "SELECT snapshot_id, membership_checksum, expected_row_count, persisted_row_count, status "
    "FROM market.sector_taxonomy_snapshot_runs_v1 "
    "WHERE snapshot_date = $1 AND tag_type = $2 LIMIT 1"
)

PERSISTED_TAXONOMY_MEMBERSHIP_ROWS_PG_SQL = (
    "SELECT tag, symbol, source "
    "FROM market.sector_taxonomy_membership_snapshots_v1 "
    "WHERE snapshot_date = $1 AND tag_type = $2 AND snapshot_id = $3 "
    "ORDER BY tag ASC, symbol ASC"
)

PREVIOUS_READY_TAXONOMY_RUN_PG_SQL = (
    "SELECT snapshot_date, membership_checksum "
    "FROM market.sector_taxonomy_snapshot_runs_v1 "
    "WHERE tag_type = $1 AND status = 'ready' AND snapshot_date < $2 "
    "ORDER BY snapshot_date DESC LIMIT 1"
)

TAXONOMY_OWN_ROWS_PRESENT_PG_SQL = (
    "SELECT 1 AS present "
    "FROM market.sector_taxonomy_membership_snapshots_v1 "
    "WHERE snapshot_date = $1 AND tag_type = $2 LIMIT 1"
)

TAXONOMY_STORED_PAYLOAD_PG_SQL = (
    "SELECT tag, symbol, source, source_as_of_date, source_lineage_json, membership_checksum "
    "FROM market.sector_taxonomy_membership_snapshots_v1 "
    "WHERE snapshot_date = $1 AND tag_type = $2 AND snapshot_id = $3 "
    "ORDER BY tag ASC, symbol ASC"
)

UPSERT_UNCHANGED_TAXONOMY_RECEIPT_PG_SQL = (
    "INSERT INTO market.sector_taxonomy_snapshot_runs_v1 ("
    "snapshot_date, tag_type, snapshot_id, membership_checksum, "
    "expected_row_count, persisted_row_count, status, completed_at"
    ") VALUES ($1, $2, $3, $4, $5, $6, 'ready', to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')) "
    "ON CONFLICT (snapshot_date, tag_type) DO UPDATE SET "
    "snapshot_id = EXCLUDED.snapshot_id, "
    "membership_checksum = EXCLUDED.membership_checksum, "
    "expected_row_count = EXCLUDED.expected_row_count, "
    "persisted_row_count = EXCLUDED.persisted_row_count, "
    "status = 'ready', "
    "error_code = NULL, "
    "completed_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'), "
    "updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')"
)

EXISTING_TAXONOMY_RUN_PG_SQL = (
    "SELECT snapshot_id, membership_checksum, status "
    "FROM market.sector_taxonomy_snapshot_runs_v1 "
    "WHERE snapshot_date = $1 AND tag_type = $2 LIMIT 1"
)

UPSERT_TAXONOMY_RUN_WRITING_PG_SQL = (
    "INSERT INTO market.sector_taxonomy_snapshot_runs_v1 ("
    "snapshot_date, tag_type, snapshot_id, membership_checksum, "
    "expected_row_count, persisted_row_count, status"
    ") VALUES ($1, $2, $3, $4, $5, 0, 'writing') "
    "ON CONFLICT (snapshot_date, tag_type) DO UPDATE SET "
    "snapshot_id = EXCLUDED.snapshot_id, "
    "membership_checksum = EXCLUDED.membership_checksum, "
    "expected_row_count = EXCLUDED.expected_row_count, "
    "persisted_row_count = 0, "
    "status = 'writing', "
    "error_code = NULL, "
    "updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')"
)

INSERT_TAXONOMY_MEMBERSHIP_SNAPSHOT_PG_SQL = (
    "INSERT INTO market.sector_taxonomy_membership_snapshots_v1 ("
    "snapshot_date, snapshot_id, tag_type, tag, symbol, source, "
    "source_as_of_date, source_lineage_json, membership_checksum"
    ") VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9) "
    "ON CONFLICT (snapshot_date, tag_type, tag, symbol) DO NOTHING"
)

TAXONOMY_SNAPSHOT_VERIFY_COUNTS_PG_SQL = (
    "SELECT COUNT(*) AS row_count, "
    "MIN(membership_checksum) AS min_checksum, "
    "MAX(membership_checksum) AS max_checksum "
    "FROM market.sector_taxonomy_membership_snapshots_v1 "
    "WHERE snapshot_date = $1 AND tag_type = $2 AND snapshot_id = $3"
)

UPDATE_TAXONOMY_RUN_READY_PG_SQL = (
    "UPDATE market.sector_taxonomy_snapshot_runs_v1 "
    "SET persisted_row_count = $1, status = 'ready', error_code = NULL, "
    "completed_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'), "
    "updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS') "
    "WHERE snapshot_date = $2 AND tag_type = $3 AND snapshot_id = $4"
)

UPDATE_TAXONOMY_RUN_FAILED_PG_SQL = (
    "UPDATE market.sector_taxonomy_snapshot_runs_v1 "
    "SET status = 'failed', error_code = $1, "
    "updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS') "
    "WHERE snapshot_date = $2 AND tag_type = $3 AND snapshot_id = $4"
)


def build_taxonomy_memberships_pg_sql(*, industry: bool, has_as_of_date: bool) -> str:
    asof_filter = " AND sv_compat.sqlite_date(as_of_date) <= sv_compat.sqlite_date($3)" if has_as_of_date else ""
    if industry:
        return (
            "SELECT tag, symbol, source, as_of_date AS source_as_of_date, lineage_json "
            "FROM ("
            "SELECT tag, symbol, source, as_of_date, lineage_json, "
            "ROW_NUMBER() OVER ("
            "PARTITION BY symbol ORDER BY sv_compat.sqlite_date(as_of_date) DESC NULLS LAST, tag ASC"
            ") AS rn "
            "FROM market.finlab_taxonomy_tags "
            f"WHERE tag_type = $1 AND source = $2{asof_filter}"
            ") AS ranked "
            "WHERE rn = 1 "
            "ORDER BY symbol ASC, tag ASC"
        )
    return (
        "SELECT tag, symbol, source, as_of_date AS source_as_of_date, lineage_json "
        "FROM market.finlab_taxonomy_tags "
        f"WHERE tag_type = $1 AND source = $2{asof_filter} "
        "ORDER BY symbol ASC, tag ASC"
    )


def build_attach_market_closes_pg_sql(stock_count: int) -> str:
    if stock_count <= 0:
        raise ValueError("stock_count must be positive")
    placeholders = ",".join(f"${i}" for i in range(1, stock_count + 1))
    max_p = stock_count + 1
    min_p = stock_count + 2
    return (
        "SELECT stock_id, date, close FROM market.stock_prices "
        f"WHERE stock_id IN ({placeholders}) "
        f"AND date <= ${max_p} AND date >= left(sv_compat.sqlite_datetime(${min_p}, '-20 days'), 10) "
        "AND close IS NOT NULL "
        "ORDER BY stock_id ASC, date ASC"
    )


def build_canonical_symbol_cash_flows_5d_pg_sql(date_count: int) -> str:
    """Empirically matches SQLite `idx_canonical_chip_date_segment_stock(date DESC, market_segment, stock_id)`
    + `legacy_rowid ASC` so first-row-wins deduplication in `_accumulate_cash_flow` is 100% deterministic.
    """
    if date_count <= 0:
        raise ValueError("date_count must be positive")
    placeholders = ",".join(f"${i}" for i in range(1, date_count + 1))
    return (
        "SELECT c.stock_id AS symbol, c.date, "
        "c.foreign_net AS foreign_net, c.trust_net AS trust_net, c.dealer_net AS dealer_net "
        "FROM market.canonical_chip_daily AS c "
        f"WHERE c.date IN ({placeholders}) "
        "ORDER BY c.date DESC, c.market_segment ASC NULLS FIRST, c.stock_id ASC, c.legacy_rowid ASC"
    )


def build_legacy_symbol_cash_flows_5d_pg_sql(date_count: int) -> str:
    if date_count <= 0:
        raise ValueError("date_count must be positive")
    placeholders = ",".join(f"${i}" for i in range(1, date_count + 1))
    return (
        "SELECT c.symbol, c.date, "
        "c.foreign_net AS foreign_net, c.trust_net AS trust_net, c.dealer_net AS dealer_net "
        "FROM market.chip_data AS c "
        f"WHERE c.date IN ({placeholders}) "
        "ORDER BY c.date ASC, c.symbol ASC"
    )


CASH_FLOW_SESSIONS_PG_SQL = (
    "SELECT DISTINCT date FROM market.stock_prices "
    "WHERE date <= $1 ORDER BY date DESC LIMIT $2"
)

DELETE_SECTOR_FLOW_STOCKS_BY_DATE_PG_SQL = (
    "DELETE FROM market.sector_flow_stocks WHERE date = $1"
)

INSERT_SECTOR_FLOW_STOCK_DETAIL_PG_SQL = (
    "INSERT INTO market.sector_flow_stocks "
    "(date, theme, symbol, name, net_amount, foreign_net, trust_net, volume_ratio, classification) "
    "VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)"
)

PREV_RS_RATIOS_PG_SQL = (
    "SELECT sector, rs_ratio FROM market.sector_flow "
    "WHERE classification = $1 AND pit_lineage_version = $2 AND rs_ratio IS NOT NULL "
    "AND date = ("
    "SELECT date FROM market.sector_flow "
    "WHERE classification = $3 AND pit_lineage_version = $4 "
    "AND rs_ratio IS NOT NULL AND date < $5 "
    "GROUP BY date ORDER BY date DESC LIMIT 1 OFFSET 4"
    ") "
    "ORDER BY sector ASC"
)

RRG_HISTORY_PG_SQL = (
    "SELECT sector, date, rs_ratio, rs_momentum, quadrant "
    "FROM market.sector_flow "
    "WHERE classification = $1 AND pit_lineage_version = $2 AND rs_ratio IS NOT NULL "
    "AND date IN ("
    "SELECT date FROM market.sector_flow "
    "WHERE classification = $3 AND pit_lineage_version = $4 "
    "AND rs_ratio IS NOT NULL AND date < $5 "
    "GROUP BY date ORDER BY date DESC LIMIT $6"
    ") "
    "ORDER BY sector ASC, date ASC"
)

DELETE_SECTOR_FLOW_SLICE_PG_SQL = (
    "DELETE FROM market.sector_flow WHERE date = $1 AND classification = $2"
)

UPSERT_SECTOR_FLOW_PG_SQL = (
    "INSERT INTO market.sector_flow ("
    "date, sector, classification, rs_ratio, rs_momentum, quadrant, "
    "rotation_velocity, rotation_acceleration, quadrant_age, transition_path, "
    "rotation_score, rotation_regime, rotation_hysteresis, rotation_window, rrg_tail_json, "
    "stock_count, up_count, turnover_value, turnover_share, turnover_share_delta, "
    "foreign_net, trust_net, total_net, updated_at, pit_lineage_version, "
    "taxonomy_snapshot_id, taxonomy_membership_checksum, knowledge_cutoff_date, reconstruction_mode"
    ") VALUES ("
    "$1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, "
    "$16, $17, $18, $19, $20, $21, $22, $23, $24, $25, $26, $27, $28, $29"
    ") "
    "ON CONFLICT (date, sector, classification) DO UPDATE SET "
    "rs_ratio = EXCLUDED.rs_ratio, "
    "rs_momentum = EXCLUDED.rs_momentum, "
    "quadrant = EXCLUDED.quadrant, "
    "rotation_velocity = EXCLUDED.rotation_velocity, "
    "rotation_acceleration = EXCLUDED.rotation_acceleration, "
    "quadrant_age = EXCLUDED.quadrant_age, "
    "transition_path = EXCLUDED.transition_path, "
    "rotation_score = EXCLUDED.rotation_score, "
    "rotation_regime = EXCLUDED.rotation_regime, "
    "rotation_hysteresis = EXCLUDED.rotation_hysteresis, "
    "rotation_window = EXCLUDED.rotation_window, "
    "rrg_tail_json = EXCLUDED.rrg_tail_json, "
    "stock_count = EXCLUDED.stock_count, "
    "up_count = EXCLUDED.up_count, "
    "turnover_value = EXCLUDED.turnover_value, "
    "turnover_share = EXCLUDED.turnover_share, "
    "turnover_share_delta = EXCLUDED.turnover_share_delta, "
    "foreign_net = EXCLUDED.foreign_net, "
    "trust_net = EXCLUDED.trust_net, "
    "total_net = EXCLUDED.total_net, "
    "updated_at = EXCLUDED.updated_at, "
    "pit_lineage_version = EXCLUDED.pit_lineage_version, "
    "taxonomy_snapshot_id = EXCLUDED.taxonomy_snapshot_id, "
    "taxonomy_membership_checksum = EXCLUDED.taxonomy_membership_checksum, "
    "knowledge_cutoff_date = EXCLUDED.knowledge_cutoff_date, "
    "reconstruction_mode = EXCLUDED.reconstruction_mode"
)

INSERT_SECTOR_FLOW_REBUILD_RUN_PG_SQL = (
    "INSERT INTO ops.sector_flow_pit_rebuild_runs_v1 ("
    "run_id, signal_date, status, reconstruction_mode, "
    "taxonomy_snapshot_ids_json, membership_checksums_json, "
    "rows_written, blocker_json, completed_at"
    ") VALUES ($1, $2, $3, $4, $5, $6, $7, $8, to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'))"
)

COMPLETED_SECTOR_FLOW_RUN_PG_SQL = (
    "SELECT run_id, status, reconstruction_mode, rows_written, completed_at "
    "FROM ops.sector_flow_pit_rebuild_runs_v1 "
    "WHERE signal_date = $1 AND status <> 'running' "
    "ORDER BY started_at DESC NULLS LAST, completed_at DESC NULLS LAST, run_id DESC "
    "LIMIT 1"
)

SECTOR_FLOW_PIT_GENERATION_PG_SQL = (
    "SELECT generation_id, available_at, row_count "
    "FROM market.sector_flow_pit_generations_v1 "
    "WHERE generation_id = $1 AND signal_date = $2"
)

CLAIM_SECTOR_FLOW_CLOSURE_PG_SQL = (
    "INSERT INTO ops.sector_flow_pit_rebuild_runs_v1 ("
    "run_id, signal_date, status, reconstruction_mode, "
    "taxonomy_snapshot_ids_json, membership_checksums_json"
    ") "
    "SELECT $1, $2, 'running', 'native', '{}', '{}' "
    "WHERE NOT EXISTS ("
    "SELECT 1 FROM ops.sector_flow_pit_rebuild_runs_v1 "
    "WHERE signal_date = $3 AND status = 'running' "
    "AND started_at > sv_compat.sqlite_datetime(to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'), $4)"
    ")"
)

RELEASE_SECTOR_FLOW_CLOSURE_CLAIM_PG_SQL = (
    "DELETE FROM ops.sector_flow_pit_rebuild_runs_v1 "
    "WHERE run_id = $1 AND status = 'running'"
)
