"""Reusable cross-D1 stock read models.

Core owns stock identity, Market owns OHLCV, and Learning owns predictions.
Every bridge is read-only and joins by ``stock_id`` in memory; no caller may
fall back to the legacy monolithic D1 join.
"""

from __future__ import annotations

from typing import Any, Iterable

from services.d1_domain_client import D1DataDomain, client_proxy_for_domain


CORE_D1_CLIENT = client_proxy_for_domain(D1DataDomain.CORE)
MARKET_D1_CLIENT = client_proxy_for_domain(D1DataDomain.MARKET)
LEARNING_D1_CLIENT = client_proxy_for_domain(D1DataDomain.LEARNING)


def load_core_stock_identities(*, tradable_only: bool = False) -> dict[int, dict[str, Any]]:
    where = "WHERE delisted_date IS NULL" if tradable_only else ""
    rows = CORE_D1_CLIENT.query(
        f"SELECT id, symbol, sector, market, delisted_date FROM stocks {where}",
        timeout=30.0,
    )
    return {
        int(row["id"]): dict(row)
        for row in rows
        if row.get("id") is not None and str(row.get("symbol") or "").strip()
    }


def load_market_price_rows_with_identity(
    *,
    start_date: str,
    end_date: str,
    fields: Iterable[str] = ("date", "close"),
    require_sector: bool = False,
) -> list[dict[str, Any]]:
    # Raw OHLCV only: legacy stock_prices.adj_close mixes canonical copies with raw-close
    # substitutes and is scheduled for drop; adjusted prices come from canonical_market_daily.
    allowed = {"date", "open", "high", "low", "close", "volume"}
    fields = tuple(fields)
    if "adj_close" in fields:
        raise ValueError("market_price_adj_close_retired: read canonical_market_daily adj_close")
    selected = [field for field in fields if field in allowed]
    if not selected:
        raise ValueError("market_price_fields_missing")
    identities = load_core_stock_identities(tradable_only=True)
    from services.retention_market_history import archived_market_projection
    from itertools import chain
    read_fields = list(dict.fromkeys([*selected, "date"]))
    sql = (f"SELECT stock_id, {', '.join(read_fields)} FROM stock_prices "
           "WHERE date BETWEEN ? AND ? ORDER BY stock_id, date")
    hot_rows = MARKET_D1_CLIENT.query(sql, [start_date, end_date], timeout=60.0)
    rows = chain(hot_rows, archived_market_projection('stock_prices', sql, [start_date, end_date],
                 start_date, end_date, query_hot=MARKET_D1_CLIENT.query))
    out: list[dict[str, Any]] = []
    for row in rows:
        stock_id = row.get("stock_id")
        identity = identities.get(int(stock_id)) if stock_id is not None else None
        if not identity or (require_sector and not str(identity.get("sector") or "").strip()):
            continue
        out.append({
            **row,
            "symbol": identity["symbol"],
            "sector": identity.get("sector"),
            "market": identity.get("market"),
        })
    out.sort(key=lambda row: (int(row['stock_id']), row['date']))
    if 'date' not in selected:
        for row in out:
            row.pop('date')
    return out


def load_learning_rows_with_symbol(
    sql: str,
    params: list[Any] | None = None,
    *,
    timeout: float = 60.0,
    include_cold_predictions: bool = False,
) -> list[dict[str, Any]]:
    if include_cold_predictions:
        from services.retention_prediction_projection import read_latest_prediction_projection
        rows = read_latest_prediction_projection(sql, params,
            query_hot=lambda statement, bindings: LEARNING_D1_CLIENT.query(statement, bindings, timeout=timeout))
    else:
        rows = LEARNING_D1_CLIENT.query(sql, params, timeout=timeout)
    identities = load_core_stock_identities()
    return [
        {**row, "symbol": identities[int(row["stock_id"])]["symbol"]}
        for row in rows
        if row.get("stock_id") is not None and int(row["stock_id"]) in identities
    ]


def load_top_active_stocks_with_prices(
    *,
    min_rows: int,
    top_n: int,
    limit_per_stock: int | None = None,
) -> list[dict[str, Any]]:
    identities = load_core_stock_identities(tradable_only=True)
    counts = MARKET_D1_CLIENT.query(
        "SELECT stock_id, COUNT(*) cnt FROM stock_prices "
        "GROUP BY stock_id HAVING COUNT(*) >= ? ORDER BY cnt DESC",
        [max(1, int(min_rows))],
        timeout=60.0,
    )
    selected = [
        (int(row["stock_id"]), identities[int(row["stock_id"])], int(row.get("cnt") or 0))
        for row in counts
        if row.get("stock_id") is not None and int(row["stock_id"]) in identities
    ][: max(1, int(top_n))]
    out: list[dict[str, Any]] = []
    for stock_id, identity, count in selected:
        limit_sql = " LIMIT ?" if limit_per_stock is not None else ""
        params: list[Any] = [stock_id]
        if limit_per_stock is not None:
            params.append(max(1, int(limit_per_stock)))
        rows = MARKET_D1_CLIENT.query(
            "SELECT date, open, high, low, close, volume FROM stock_prices "
            "WHERE stock_id=? ORDER BY date ASC" + limit_sql,
            params,
            timeout=60.0,
        )
        if len(rows) >= min_rows:
            out.append({"id": stock_id, "symbol": identity["symbol"], "cnt": count, "rows": rows})
    return out


# PG-native SQL constants (Card #955 P2 Phase 1 — not wired into live execution)

_ALLOWED_MARKET_PRICE_FIELDS = ("date", "open", "high", "low", "close", "volume")

LOAD_CORE_STOCK_IDENTITIES_ALL_PG_SQL = (
    "SELECT id, symbol, sector, market, delisted_date FROM core.stocks"
)

LOAD_CORE_STOCK_IDENTITIES_TRADABLE_PG_SQL = (
    "SELECT id, symbol, sector, market, delisted_date "
    "FROM core.stocks WHERE delisted_date IS NULL"
)


def build_market_price_rows_pg_sql(fields: Iterable[str] = ("date", "close")) -> str:
    allowed = set(_ALLOWED_MARKET_PRICE_FIELDS)
    field_tuple = tuple(fields)
    if "adj_close" in field_tuple:
        raise ValueError("market_price_adj_close_retired: read canonical_market_daily adj_close")
    selected = [field for field in field_tuple if field in allowed]
    if not selected:
        raise ValueError("market_price_fields_missing")
    read_fields = list(dict.fromkeys([*selected, "date"]))
    return (
        f"SELECT stock_id, {', '.join(read_fields)} FROM market.stock_prices "
        "WHERE date BETWEEN $1 AND $2 ORDER BY stock_id ASC, date ASC"
    )


# Deterministic tie-breaker `, stock_id ASC` matches SQLite B-tree tie order (CR r1 F3)
# so `routers/optuna.py` top-N selection remains reproducible when stocks share identical row counts.
LOAD_TOP_ACTIVE_STOCK_COUNTS_PG_SQL = (
    "SELECT stock_id, COUNT(*) AS cnt FROM market.stock_prices "
    "GROUP BY stock_id HAVING COUNT(*) >= $1 ORDER BY cnt DESC, stock_id ASC"
)

LOAD_STOCK_PRICES_BY_STOCK_ID_PG_SQL = (
    "SELECT date, open, high, low, close, volume FROM market.stock_prices "
    "WHERE stock_id = $1 ORDER BY date ASC"
)

LOAD_STOCK_PRICES_BY_STOCK_ID_LIMITED_PG_SQL = (
    "SELECT date, open, high, low, close, volume FROM market.stock_prices "
    "WHERE stock_id = $1 ORDER BY date ASC LIMIT $2"
)
