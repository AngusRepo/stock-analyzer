from __future__ import annotations

import hashlib
import json
import os
import re
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, replace
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import polars as pl

from services.d1_domain_client import D1DataDomain, client_for_domain, client_proxy_for_domain
from services.pg_native_routing import bind_flow_routing
from services.dataset_snapshots import build_dataset_snapshot_manifest, upsert_dataset_snapshot_manifest
from services.news_sentiment_buckets import (
    NEWS_BACKFILL_LIKE, cutoff_tw_time, fold_read_start, fold_sentiment_groups, sentiment_cutoff_utc, sentiment_group_sql,
)

CORE_D1_CLIENT = client_proxy_for_domain(D1DataDomain.CORE)
MARKET_D1_CLIENT = client_proxy_for_domain(D1DataDomain.MARKET)
LEARNING_D1_CLIENT = client_proxy_for_domain(D1DataDomain.LEARNING)


def _date_add(date_s: str, days: int) -> str:
    return (datetime.strptime(date_s, "%Y-%m-%d") + timedelta(days=days)).strftime("%Y-%m-%d")


def _date_chunks(start_date: str, end_date: str, chunk_days: int) -> list[tuple[str, str]]:
    chunks: list[tuple[str, str]] = []
    current = start_date
    while current <= end_date:
        chunk_end = min(_date_add(current, max(1, chunk_days) - 1), end_date)
        chunks.append((current, chunk_end))
        if chunk_end == end_date:
            break
        current = _date_add(chunk_end, 1)
    return chunks


def _frame(rows: list[dict]) -> pl.DataFrame:
    return pl.DataFrame(rows, infer_schema_length=None) if rows else pl.DataFrame()


def _empty_frame(columns: list[str]) -> pl.DataFrame:
    return pl.DataFrame(schema={column: pl.Utf8 for column in columns})


FUNDAMENTALS_CHUNK_DAYS = 30


def _snapshot_query_workers() -> int:
    return int(os.environ.get("DATASET_SNAPSHOT_QUERY_WORKERS", "4"))


def _snapshot_learning_query_workers() -> int:
    """Threads for the Learning ensemble read: 7-13 MB a day of forecast_data per response.

    Four of those in flight met D1 overload (7429) on Learning while the hot days were read.
    The default lives here and the job may override it by env; _query_date_range never lets it
    exceed the export's general worker count, so a sequential export (=1) stays sequential.
    """
    return max(1, int(os.environ.get("DATASET_SNAPSHOT_LEARNING_QUERY_WORKERS", "2")))


def _first_date_sql(table: str, date_column: str) -> str:
    # Every table passed here has an index led by date_column, so MIN is one index seek.
    return f"SELECT MIN({date_column}) AS d FROM {table}"


# Narrow market tables: one D1 read covers this many export chunks. A trading day of the
# widest one (technical_indicators) is ~0.6 MB of values on 2026-11-17, so five days stay far
# below D1's 50 MB response limit, while the export issues a fifth of the reads. Ensemble
# signals (~13 MB a day of forecast_data) keep one read per chunk.
MARKET_READ_CHUNK_DAYS = 5


def _read_chunk_days(chunk_days: int, read_chunk_days: int | None) -> int:
    if not read_chunk_days or read_chunk_days <= chunk_days:
        return chunk_days
    return chunk_days * -(-read_chunk_days // chunk_days)


def _in_export_chunk_order(frame: pl.DataFrame, chunk_starts: list[str]) -> pl.DataFrame:
    """Reorder a multi-chunk read to the row order the per-chunk reads concatenate to.

    Each read returns its rows in the SQL ORDER BY; a stable sort on the export chunk that
    holds each row's date keeps that order inside every chunk.
    """
    if frame.is_empty() or "date" not in frame.columns or len(chunk_starts) < 2:
        return frame
    starts = pl.Series(chunk_starts, dtype=pl.Utf8)
    position = starts.search_sorted(frame.get_column("date").cast(pl.Utf8), side="right")
    return (frame.with_columns((position.cast(pl.Int64) - 1).alias("__export_chunk"))
            .sort("__export_chunk", maintain_order=True)
            .drop("__export_chunk"))


def _query_date_range(
    sql: str,
    start_date: str,
    end_date: str,
    chunk_days: int,
    *,
    query_client: Any,
    read_chunk_days: int | None = None,
    bind_shape: tuple[str, ...] = ("start", "end"),
    first_date_sql: str | None = None,
    query_workers: int | None = None,
    bind_values: dict[str, Any] | None = None,
) -> tuple[pl.DataFrame, int]:
    """Read [start_date, end_date] in date chunks; returns the rows and the D1 query count.

    The result rows equal the concatenation of one read per `chunk_days` chunk, in order.
    `read_chunk_days` lets one D1 read cover several of those chunks (fewer queries);
    `bind_shape` lists the chunk bound each SQL placeholder takes; `bind_values` names extra
    constant binds `bind_shape` can list besides "start" and "end".
    `first_date_sql` returns the table's smallest date as `d`: a chunk that ends before it
    holds no D1 row, so it is not read. The chunk grid and the archive read are unchanged.
    `query_workers` caps the threads below the export's general worker count.
    """
    from services.verified_read_observation import observation_active
    export_chunks = _date_chunks(start_date, end_date, chunk_days)
    read_days = _read_chunk_days(chunk_days, read_chunk_days)
    chunks = export_chunks if read_days == chunk_days else _date_chunks(start_date, end_date, read_days)
    chunk_starts = [chunk[0] for chunk in export_chunks]
    first_date_queries = 0
    if first_date_sql:
        first = query_client.query(first_date_sql, [], timeout=120.0)
        first_date = first[0].get("d") if first else None
        first_date_queries = 1
        # Text order, as in the chunk predicate: no row is <= a chunk end below MIN.
        chunks = [] if first_date is None else [chunk for chunk in chunks if chunk[1] >= str(first_date)]

    def read(chunk: tuple[str, str]) -> pl.DataFrame | None:
        bounds = {**(bind_values or {}), "start": chunk[0], "end": chunk[1]}
        rows = query_client.query(sql, [bounds[name] for name in bind_shape], timeout=120.0)
        if not rows:
            return None
        frame = _frame(rows)
        return frame if read_days == chunk_days else _in_export_chunk_order(frame, chunk_starts)

    # Chunks are independent reads; map keeps date order so the concat is unchanged.
    # d1_client already backs off on 429/overload. UI observation scopes (a ContextVar
    # pool threads do not inherit) stay sequential.
    limit = _snapshot_query_workers() if query_workers is None else min(query_workers, _snapshot_query_workers())
    workers = 1 if observation_active() else max(1, min(limit, len(chunks)))
    if workers > 1:
        with ThreadPoolExecutor(max_workers=workers) as pool:
            frames = [frame for frame in pool.map(bind_flow_routing(read), chunks) if frame is not None]
    else:
        frames = [frame for frame in map(read, chunks) if frame is not None]
    query_count = len(chunks) + first_date_queries
    from services.retention_market_history import TABLES, archived_market_projection
    match = re.search(r'\bFROM\s+([a-z_]+)\b', sql, re.I)
    if match and match.group(1) in TABLES:
        cold = list(archived_market_projection(match.group(1), sql, [start_date, end_date],
            start_date, end_date, query_hot=query_client.query))
        if cold:frames.append(_frame(cold))
    if not frames:
        return pl.DataFrame(), query_count
    return pl.concat(frames, how="diagonal_relaxed"), query_count


def _gcs_bucket_name() -> str:
    name = os.environ.get("GCS_BUCKET_NAME", "").strip()
    if not name:
        raise RuntimeError("GCS_BUCKET_NAME not configured")
    return name


def _gcs_client_bucket():
    from google.cloud import storage

    bucket_name = _gcs_bucket_name()
    return storage.Client().bucket(bucket_name), bucket_name


def _temporary_directory(prefix: str):
    base_dir = os.environ.get("STOCKVISION_TMP_DIR", "").strip()
    if base_dir:
        Path(base_dir).mkdir(parents=True, exist_ok=True)
        return tempfile.TemporaryDirectory(prefix=prefix, dir=base_dir, ignore_cleanup_errors=True)
    return tempfile.TemporaryDirectory(prefix=prefix, ignore_cleanup_errors=True)


def _write_component_to_gcs(bucket, prefix: str, name: str, df: pl.DataFrame, tmp_dir: Path) -> dict[str, Any]:
    local_path = tmp_dir / f"{name}.parquet"
    df.write_parquet(local_path)
    digest = hashlib.sha256()
    with local_path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    object_name = f"{prefix.rstrip('/')}/{name}.parquet"
    blob = bucket.blob(object_name)
    blob.upload_from_filename(str(local_path), content_type="application/octet-stream")
    size_bytes = int(local_path.stat().st_size)
    local_path.unlink()
    return {
        "name": name,
        "row_count": int(len(df)),
        "gcs_uri": f"gs://{bucket.name}/{object_name}",
        "columns": list(df.columns),
        "bytes": size_bytes,
        "content_checksum": f"sha256:{digest.hexdigest()}",
    }


def _checksum_payload(payload: dict[str, Any]) -> str:
    raw = json.dumps(payload, sort_keys=True, ensure_ascii=False).encode("utf-8")
    return f"sha256:{hashlib.sha256(raw).hexdigest()}"


@dataclass(frozen=True)
class D1ColdArchiveExportRequest:
    business_date: str
    start_date: str
    end_date: str
    tables: tuple[str, ...] = (
        "stock_prices",
        "technical_indicators",
        "chip_data",
        "margin_data",
        "predictions",
        "canonical_fundamental_features",
    )
    gcs_prefix: str | None = None
    producer_run_id: str | None = None
    chunk_days: int = 1
    hot_window_days: int = 504


@dataclass(frozen=True)
class FinLabRawArchiveMetadataRequest:
    manifest_path: str
    business_date: str
    producer_run_id: str
    gcs_uri: str | None = None


D1_COLD_ARCHIVE_TABLE_SPECS: dict[str, dict[str, str]] = {
    "stock_prices": {"domain": "market", "date_column": "date", "order_by": "date, stock_id"},
    "technical_indicators": {"domain": "market", "date_column": "date", "order_by": "date, stock_id"},
    "chip_data": {"domain": "market", "date_column": "date", "order_by": "date, symbol"},
    "margin_data": {"domain": "market", "date_column": "date", "order_by": "date, stock_id"},
    "predictions": {"domain": "learning", "date_column": "prediction_date", "order_by": "prediction_date, stock_id"},
    "canonical_fundamental_features": {
        "domain": "market", "date_column": "available_date",
        "order_by": "available_date, stock_id, period, source",
    },
}

# Card #955 Batch 955-b3 (Phase 1 PG-native SQL — additive, not wired into live execution).
# All statements in this module are read-only snapshot exports across core/market/learning/paper.
_PG_FIRST_DATE_SQL_ALLOWLIST: dict[tuple[str, str], str] = {
    ("stock_prices", "date"): "SELECT MIN(date) AS d FROM market.stock_prices",
    ("technical_indicators", "date"): "SELECT MIN(date) AS d FROM market.technical_indicators",
    ("chip_data", "date"): "SELECT MIN(date) AS d FROM market.chip_data",
    ("margin_data", "date"): "SELECT MIN(date) AS d FROM market.margin_data",
    ("canonical_broker_flow_daily", "date"): "SELECT MIN(date) AS d FROM market.canonical_broker_flow_daily",
    ("predictions", "prediction_date"): "SELECT MIN(prediction_date) AS d FROM learning.predictions",
}

_CANONICAL_FUNDAMENTAL_FEATURES_EXPLICIT_COLS = (
    "stock_id, period, market_segment, report_date, available_date, revenue_growth_yoy, "
    "gross_margin, operating_margin, roe, eps, pe, pb, dividend_yield, debt_ratio, "
    "current_ratio, operating_cash_flow, industry_quality_percentile, source, lineage_json, "
    "as_of_date, created_at, roa, free_cash_flow, capital_amount, common_stock_capital, "
    "preferred_stock_capital, total_assets, total_liabilities, equity_parent, ebitda, "
    "financial_cost, operating_expenses, cash_flow_per_share, pretax_income_per_share, "
    "property_plant_equipment, working_capital, current_liabilities, "
    "operating_cash_flow_statement, non_current_assets, "
    "cash_and_cash_equivalents_increase_decrease, other_payables, roa_comprehensive, "
    "roe_comprehensive, ebitda_margin, pretax_margin, net_margin, "
    "non_operating_income_revenue_ratio, berry_ratio, operating_expense_ratio, "
    "sales_expense_ratio, admin_expense_ratio, rd_expense_ratio, cash_flow_ratio, tax_rate, "
    "sales_per_share, operating_income_per_share, comprehensive_income_per_share, "
    "liabilities_to_equity, equity_to_assets, gross_margin_growth, operating_income_growth, "
    "pretax_income_growth, net_income_growth, recurring_income_growth, total_assets_growth, "
    "equity_growth, quick_ratio, interest_expense_ratio, total_asset_turnover, "
    "receivables_turnover, inventory_turnover, fixed_asset_turnover, equity_turnover, "
    "revenue, operating_income, net_income, lineage_id"
)

_PG_COLD_ARCHIVE_SPECS: dict[str, tuple[str, str, str, str]] = {
    "stock_prices": ("market.stock_prices", "*", "date", "date ASC, stock_id ASC"),
    "technical_indicators": ("market.technical_indicators", "*", "date", "date ASC, stock_id ASC"),
    "chip_data": ("market.chip_data", "*", "date", "date ASC, symbol ASC"),
    "margin_data": ("market.margin_data", "*", "date", "date ASC, stock_id ASC"),
    "predictions": (
        "learning.predictions",
        "*",
        "prediction_date",
        "prediction_date ASC NULLS FIRST, stock_id ASC, id ASC",
    ),
    # canonical_fundamental_features carries A10 legacy_rowid in PG; project explicit D1 columns.
    "canonical_fundamental_features": (
        "market.canonical_fundamental_features",
        _CANONICAL_FUNDAMENTAL_FEATURES_EXPLICIT_COLS,
        "available_date",
        "available_date ASC, stock_id ASC, period ASC, source ASC",
    ),
}

_PG_SMALL_STATE_TABLE_ALLOWLIST: dict[str, str] = {
    "market_breadth": "market.market_breadth",
}


def build_first_date_pg_sql(table: str, date_column: str) -> str:
    """PG-native SQL for _first_date_sql(table, date_column)."""
    sql = _PG_FIRST_DATE_SQL_ALLOWLIST.get((table, date_column))
    if not sql:
        raise ValueError(f"dataset_snapshot_first_date_table_not_allowed:{table}:{date_column}")
    return sql


def build_cold_archive_table_pg_sql(table: str) -> str:
    """PG-native SQL for _query_cold_archive_table(table, ...)."""
    spec = _PG_COLD_ARCHIVE_SPECS.get(table)
    if not spec:
        raise ValueError(f"d1_cold_archive_table_not_allowed:{table}")
    qualified, select_cols, date_column, order_by = spec
    return (
        f"SELECT {select_cols} "
        f"FROM {qualified} "
        f"WHERE {date_column} >= $1 AND {date_column} <= $2 "
        f"ORDER BY {order_by}"
    )


def build_small_state_table_pg_sql(name: str) -> str:
    """PG-native SQL for export_backtest_dataset_snapshot small dated state table export."""
    qualified = _PG_SMALL_STATE_TABLE_ALLOWLIST.get(name)
    if not qualified:
        raise ValueError(f"dataset_snapshot_small_state_table_not_allowed:{name}")
    return f"SELECT * FROM {qualified} WHERE date BETWEEN $1 AND $2 ORDER BY date ASC"


ACTIVE_STOCKS_PG_SQL = """
SELECT id, symbol, name, COALESCE(listing_market, market) AS market, sector, in_current_watchlist,
       listed_date, delisted_date, listed_date_source, listing_observed_at, listing_checksum
FROM core.stocks
WHERE (delisted_date IS NULL OR delisted_date >= $1)
  AND (listed_date IS NULL OR listed_date <= $2)
""".strip()

SNAPSHOT_PRICES_PG_SQL = """
SELECT stock_id, date, open, high, low, close, adj_close, volume, avg_price
FROM market.stock_prices
WHERE date >= $1 AND date <= $2
ORDER BY stock_id ASC, date ASC
""".strip()

SNAPSHOT_MARKET_RISK_PG_SQL = """
SELECT *
FROM core.market_risk
WHERE date >= $1 AND date <= $2
ORDER BY date ASC
""".strip()

SNAPSHOT_MONTHLY_REVENUE_PG_SQL = """
SELECT stock_id, date, revenue, revenue_yoy, revenue_mom
FROM market.monthly_revenue
WHERE date <= $1
ORDER BY stock_id ASC, date ASC
""".strip()

CANONICAL_FUNDAMENTALS_FIRST_DATE_PG_SQL = (
    "SELECT MIN(available_date) AS d FROM market.canonical_fundamental_features"
)

CANONICAL_FUNDAMENTALS_PG_SQL = """
SELECT stock_id, period, available_date, eps, roe, pe, pb,
       dividend_yield, revenue_growth_yoy, source
FROM market.canonical_fundamental_features
WHERE available_date <= $1
  AND as_of_date <= $2
  AND source IN ('finlab.fundamental_factor_diversity', 'finlab.daily_valuation')
ORDER BY stock_id ASC, available_date ASC, period ASC, source ASC
""".strip()

CANONICAL_FUNDAMENTALS_WINDOW_PG_SQL = """
SELECT stock_id, period, available_date, eps, roe, pe, pb,
       dividend_yield, revenue_growth_yoy, source
FROM market.canonical_fundamental_features
WHERE available_date >= $1 AND available_date <= $2
  AND as_of_date <= $3
  AND source IN ('finlab.fundamental_factor_diversity', 'finlab.daily_valuation')
ORDER BY stock_id ASC, available_date ASC, period ASC, source ASC
""".strip()

SNAPSHOT_MARGIN_DATA_PG_SQL = """
SELECT stock_id, date, margin_buy, margin_sell, margin_balance,
       short_buy, short_sell, short_balance, short_ratio
FROM market.margin_data
WHERE date >= $1 AND date <= $2
ORDER BY stock_id ASC, date ASC
""".strip()

SHAREHOLDING_PG_SQL = """
SELECT stock_id,
       CASE WHEN char_length(date) = 8 THEN substr(date, 1, 4) || '-' || substr(date, 5, 2) || '-' || substr(date, 7, 2) ELSE date END AS date,
       total_shares, holder_count, retail_shares,
       retail_pct, large_holder_shares, large_holder_pct, created_at
FROM market.shareholding
WHERE ((date >= $1 AND date <= $2) OR (date >= replace($3, '-', '') AND date <= replace($4, '-', '')))
  AND replace(date, '-', '') >= replace($5, '-', '')
  AND replace(date, '-', '') <= replace($6, '-', '')
ORDER BY stock_id ASC, date ASC
""".strip()

ENSEMBLE_SIGNALS_PG_SQL = """
SELECT id, stock_id, generated_at, prediction_date, trade_signal,
       direction_accuracy, entry_price, stop_loss, target1, target2,
       forecast_data
FROM learning.predictions
WHERE model_name = 'ensemble'
  AND prediction_date >= $1
  AND prediction_date <= $2
ORDER BY stock_id ASC, generated_at ASC, id ASC
""".strip()

ENSEMBLE_SIGNALS_DAY_PG_SQL = """
SELECT id, stock_id, generated_at, prediction_date, trade_signal,
       direction_accuracy, entry_price, stop_loss, target1, target2,
       forecast_data
FROM learning.predictions
WHERE model_name = 'ensemble'
  AND prediction_date = $1
ORDER BY stock_id ASC, generated_at ASC, id ASC
""".strip()

SNAPSHOT_INDICATORS_PG_SQL = """
SELECT stock_id, date, ma5, ma10, ma20, ma60, rsi14, macd, macd_signal,
       macd_hist, atr14, bb_upper, bb_mid, bb_lower,
       plus_di14, minus_di14, adx14, parabolic_sar, cci20,
       volume_weighted_rsi14, volume_momentum_divergence_13_27_10
FROM market.technical_indicators
WHERE date >= $1 AND date <= $2
ORDER BY stock_id ASC, date ASC
""".strip()

SNAPSHOT_CHIPS_PG_SQL = """
SELECT symbol, date, foreign_buy, foreign_sell, foreign_net,
       trust_buy, trust_sell, trust_net, dealer_buy, dealer_sell,
       dealer_net, margin_balance, short_balance
FROM market.chip_data
WHERE date >= $1 AND date <= $2
ORDER BY symbol ASC, date ASC
""".strip()

SNAPSHOT_BROKER_FLOWS_PG_SQL = """
SELECT stock_id AS symbol, date, market_segment, net_shares,
       estimated_amount, broker_count, concentration, as_of_date
FROM market.canonical_broker_flow_daily
WHERE date >= $1 AND date <= $2
  AND sv_compat.sqlite_date(as_of_date) <= date
ORDER BY stock_id ASC, date ASC, source ASC
""".strip()

SNAPSHOT_US_MARKET_SIGNALS_PG_SQL = (
    "SELECT * FROM market.us_market_signals WHERE date BETWEEN $1 AND $2 ORDER BY date ASC"
)

SNAPSHOT_PAPER_CORPORATE_SESSIONS_PG_SQL = (
    "SELECT DISTINCT session_date FROM paper.paper_corporate_sessions_v1 "
    "WHERE account_id = 1 AND session_date BETWEEN $1 AND $2 "
    "ORDER BY session_date ASC"
)


def _query_cold_archive_table(table: str, start_date: str, end_date: str, chunk_days: int) -> tuple[pl.DataFrame, int]:
    spec = D1_COLD_ARCHIVE_TABLE_SPECS.get(table)
    if not spec:
        raise ValueError(f"d1_cold_archive_table_not_allowed:{table}")
    date_column = spec["date_column"]
    query_client = client_for_domain(spec["domain"])
    return _query_date_range(
        f"""
        SELECT *
        FROM {table}
        WHERE {date_column} >= ? AND {date_column} <= ?
        ORDER BY {spec["order_by"]}
        """,
        start_date,
        end_date,
        chunk_days,
        query_client=query_client,
    )


def export_d1_cold_archive_snapshot(req: D1ColdArchiveExportRequest) -> dict[str, Any]:
    """Export exact D1 cold rows to a GCS archive snapshot before any D1 deletion."""
    started = time.perf_counter()
    chunk_days = max(1, min(int(req.chunk_days or 1), 30))
    allowed_tables = tuple(dict.fromkeys(req.tables))

    bucket, bucket_name = _gcs_client_bucket()
    run_id = req.producer_run_id or f"d1-cold-archive-{req.business_date}-{int(time.time())}"
    prefix = (
        req.gcs_prefix
        or f"archives/d1_cold_archive/business_date={req.business_date}/run_id={run_id}"
    ).strip("/")

    # Input-only snapshots also own the complete dated US feature history.
    components: dict[str, pl.DataFrame] = {}
    table_query_counts: dict[str, int] = {}
    for table in allowed_tables:
        df, query_count = _query_cold_archive_table(table, req.start_date, req.end_date, chunk_days)
        table_query_counts[table] = query_count
        if not df.is_empty():
            components[table] = df

    if not components:
        raise RuntimeError("d1_cold_archive_no_rows")

    component_meta: dict[str, dict[str, Any]] = {}
    with _temporary_directory(prefix="stockvision-d1-cold-archive-") as tmp:
        tmp_dir = Path(tmp)
        for table, df in components.items():
            component_meta[table] = _write_component_to_gcs(bucket, prefix, f"d1_{table}", df, tmp_dir)

    table_coverage = []
    for table, meta in component_meta.items():
        spec = D1_COLD_ARCHIVE_TABLE_SPECS[table]
        table_coverage.append({
            "table": table,
            "date_column": spec["date_column"],
            "coverage_start": req.start_date,
            "coverage_end": req.end_date,
            "source": "stockvision_d1_exact",
            "component_gcs_uri": meta["gcs_uri"],
            "row_count": meta["row_count"],
            "content_checksum": meta["content_checksum"],
        })

    row_count = sum(int(meta["row_count"]) for meta in component_meta.values())
    metadata = {
        "role": "d1_cold_archive",
        "source": "stockvision_d1_exact",
        "business_date": req.business_date,
        "start_date": req.start_date,
        "end_date": req.end_date,
        "hot_window_days": int(req.hot_window_days),
        "delete_requires_manual_approval": True,
        "table_coverage": table_coverage,
        "component_meta": component_meta,
        "d1_query_counts": table_query_counts,
        "exported_at": datetime.now(timezone.utc).isoformat(),
    }
    manifest_payload = {
        "kind": "d1_cold_archive",
        "business_date": req.business_date,
        "start_date": req.start_date,
        "end_date": req.end_date,
        "row_count": row_count,
        "table_coverage": table_coverage,
    }
    manifest = build_dataset_snapshot_manifest(
        snapshot_id=f"d1_cold_archive:{req.business_date}:{run_id}",
        kind="d1_cold_archive",
        business_date=req.business_date,
        schema_version="d1-cold-archive-parquet-v1",
        row_count=row_count,
        checksum=_checksum_payload(manifest_payload),
        access_tier="archive",
        producer_run_id=run_id,
        gcs_uri=f"gs://{bucket_name}/{prefix}",
        metadata_json=json.dumps(metadata, ensure_ascii=False),
    )
    upsert_dataset_snapshot_manifest(manifest)
    return {
        "status": "ready",
        "snapshot": manifest,
        "component_meta": component_meta,
        "table_coverage": table_coverage,
        "d1_query_counts": table_query_counts,
        "elapsed_s": round(time.perf_counter() - started, 3),
    }


def build_finlab_5y_raw_archive_metadata(req: FinLabRawArchiveMetadataRequest) -> dict[str, Any]:
    """Normalize an existing local FinLab 5Y raw manifest without calling FinLab API."""
    manifest_path = Path(req.manifest_path)
    payload = json.loads(manifest_path.read_text(encoding="utf-8"))
    datasets = payload.get("datasets") or {}
    dataset_coverage = []
    for name, info in sorted(datasets.items()):
        if not isinstance(info, dict):
            continue
        dataset_coverage.append({
            "dataset": name,
            "row_count": int(info.get("rows") or info.get("row_count") or 0),
            "min_date": info.get("min_date") or info.get("start_date"),
            "max_date": info.get("max_date") or info.get("end_date"),
            "artifact_count": len(info.get("artifacts") or []),
        })
    return {
        "role": "finlab_5y_raw_archive_metadata",
        "source": "finlab_5y_raw",
        "business_date": req.business_date,
        "producer_run_id": req.producer_run_id,
        "local_manifest_path": str(manifest_path),
        "gcs_uri": req.gcs_uri,
        "run_id": payload.get("run_id"),
        "lookback_years": payload.get("lookback_years"),
        "dataset_count": int(payload.get("dataset_count") or len(dataset_coverage)),
        "finlab_rows": int(payload.get("finlab_rows") or 0),
        "missing_in_stockvision": int(payload.get("missing_in_stockvision") or 0),
        "value_conflicts": int(payload.get("value_conflicts") or 0),
        "dataset_coverage": dataset_coverage,
        "normalized_at": datetime.now(timezone.utc).isoformat(),
    }


def _query_active_stocks(start_date: str, end_date: str) -> pl.DataFrame:
    return _frame(CORE_D1_CLIENT.query(
        """
        SELECT id, symbol, name, COALESCE(listing_market,market) AS market, sector, in_current_watchlist,
               listed_date, delisted_date, listed_date_source, listing_observed_at, listing_checksum
        FROM stocks
        WHERE (delisted_date IS NULL OR delisted_date >= ?)
          AND (listed_date IS NULL OR listed_date <= ?)
        """,
        [start_date, end_date],
        timeout=120.0,
    ))


def _query_prices(start_date: str, end_date: str, chunk_days: int) -> tuple[pl.DataFrame, int]:
    return _query_date_range(
        """
        SELECT stock_id, date, open, high, low, close, adj_close, volume, avg_price
        FROM stock_prices
        WHERE date >= ? AND date <= ?
        ORDER BY stock_id, date
        """,
        start_date,
        end_date,
        chunk_days,
        query_client=MARKET_D1_CLIENT,
        read_chunk_days=MARKET_READ_CHUNK_DAYS,
        first_date_sql=_first_date_sql("stock_prices", "date"),
    )


def _query_market_risk(start_date: str, end_date: str) -> pl.DataFrame:
    return _frame(CORE_D1_CLIENT.query(
        """
        SELECT *
        FROM market_risk
        WHERE date >= ? AND date <= ?
        ORDER BY date
        """,
        [start_date, end_date],
        timeout=120.0,
    ))


# Same trading-day buckets and visibility as serving (payload_builder._bulk_load_sentiment): see
# services/news_sentiment_buckets.py. Chunks split the known TW date, so every (stock, date, side of
# the cutoff) group lands in exactly one read; the published_at text range seeks idx_news_published_id.
SENTIMENT_SCORES_SQL = sentiment_group_sql()
SENTIMENT_SCORES_BIND_SHAPE = ("cutoff_time", "start", "end", "cutoff", "cutoff", "start", "end", "backfill")


def _query_sentiment_scores(start_date: str, end_date: str, chunk_days: int,
                            read_holiday=None) -> tuple[pl.DataFrame, int]:
    """Columns stock_id, date (TW trading day), score; nothing ingested after end_date's cutoff."""
    groups, queries = _query_date_range(
        SENTIMENT_SCORES_SQL,
        fold_read_start(start_date),
        end_date,
        chunk_days,
        query_client=MARKET_D1_CLIENT,
        read_chunk_days=MARKET_READ_CHUNK_DAYS,
        bind_shape=SENTIMENT_SCORES_BIND_SHAPE,
        bind_values={"cutoff_time": cutoff_tw_time(), "cutoff": sentiment_cutoff_utc(end_date),
                     "backfill": NEWS_BACKFILL_LIKE},
    )
    folded = fold_sentiment_groups(groups.to_dicts() if not groups.is_empty() else [],
                                   start=start_date, end=end_date, read_holiday=read_holiday)
    rows = [{"stock_id": sid, "date": item["date"], "score": item["score"]}
            for sid in sorted(folded) for item in folded[sid]]
    return (pl.DataFrame(rows) if rows else pl.DataFrame()), queries


def _query_monthly_revenue(start_date: str, end_date: str) -> pl.DataFrame:
    return _frame(MARKET_D1_CLIENT.query(
        """
        SELECT stock_id, date, revenue, revenue_yoy, revenue_mom
        FROM monthly_revenue
        WHERE date <= ?
        ORDER BY stock_id, date
        """,
        [end_date],
        timeout=120.0,
    ))


def _query_canonical_fundamentals_hot(sql: str, end_date: str) -> list[dict]:
    # The whole hot history in one response passes D1's 50 MB limit (7500) as daily_valuation
    # grows ~2k rows a day; read the same predicate in available_date windows instead.
    first = MARKET_D1_CLIENT.query(
        "SELECT MIN(available_date) AS d FROM canonical_fundamental_features", [], timeout=120.0)
    start = first[0].get('d') if first else None
    if not start or start > end_date:
        return []
    window_sql = sql.replace("WHERE available_date <= ?", "WHERE available_date >= ? AND available_date <= ?", 1)
    if window_sql == sql:
        raise ValueError('canonical_fundamentals_window_sql_invalid')
    chunks = _date_chunks(start, end_date, FUNDAMENTALS_CHUNK_DAYS)

    def read(chunk: tuple[str, str]) -> list[dict]:
        return MARKET_D1_CLIENT.query(window_sql, [chunk[0], chunk[1], end_date], timeout=120.0)

    from services.verified_read_observation import observation_active
    workers = 1 if observation_active() else max(1, min(_snapshot_query_workers(), len(chunks)))
    if workers == 1:
        return [row for part in map(read, chunks) for row in part]
    with ThreadPoolExecutor(max_workers=workers) as pool:
        return [row for part in pool.map(bind_flow_routing(read), chunks) for row in part]


def _query_canonical_fundamentals(end_date: str) -> pl.DataFrame:
    from services.retention_market_history import archived_market_projection
    sql = """
        SELECT stock_id, period, available_date, eps, roe, pe, pb,
               dividend_yield, revenue_growth_yoy, source
        FROM canonical_fundamental_features
        WHERE available_date <= ?
          AND as_of_date <= ?
          AND source IN ('finlab.fundamental_factor_diversity', 'finlab.daily_valuation')
        ORDER BY stock_id, available_date, period
        """
    rows = _query_canonical_fundamentals_hot(sql, end_date)
    rows.extend(archived_market_projection('canonical_fundamental_features', sql, [end_date, end_date],
        '0001-01-01', end_date, query_hot=MARKET_D1_CLIENT.query))
    rows.sort(key=lambda r: (str(r['stock_id']), r['available_date'], r['period']))
    return _frame(rows)


def _query_margin_data(start_date: str, end_date: str, chunk_days: int) -> tuple[pl.DataFrame, int]:
    return _query_date_range(
        """
        SELECT stock_id, date, margin_buy, margin_sell, margin_balance,
               short_buy, short_sell, short_balance, short_ratio
        FROM margin_data
        WHERE date >= ? AND date <= ?
        ORDER BY stock_id, date
        """,
        start_date,
        end_date,
        chunk_days,
        query_client=MARKET_D1_CLIENT,
        read_chunk_days=MARKET_READ_CHUNK_DAYS,
        first_date_sql=_first_date_sql("margin_data", "date"),
    )


# shareholding.date holds both YYYY-MM-DD and TDCC's YYYYMMDD. replace() made every chunk scan the
# table; the two raw ranges (dashed, compact) can seek idx_shareholding_date (market 0011) and the
# replace() comparison stays as the exact filter.
SHAREHOLDING_SQL = """
        SELECT stock_id, CASE WHEN length(date)=8 THEN substr(date,1,4)||'-'||substr(date,5,2)||'-'||substr(date,7,2) ELSE date END AS date, total_shares, holder_count, retail_shares,
               retail_pct, large_holder_shares, large_holder_pct, created_at
        FROM shareholding
        WHERE ((date >= ? AND date <= ?) OR (date >= replace(?, '-', '') AND date <= replace(?, '-', '')))
          AND replace(date, '-', '') >= replace(?, '-', '') AND replace(date, '-', '') <= replace(?, '-', '')
        ORDER BY stock_id, date
        """


def _query_shareholding(start_date: str, end_date: str, chunk_days: int) -> tuple[pl.DataFrame, int]:
    return _query_date_range(
        SHAREHOLDING_SQL,
        start_date,
        end_date,
        chunk_days,
        query_client=MARKET_D1_CLIENT,
        read_chunk_days=MARKET_READ_CHUNK_DAYS,
        bind_shape=("start", "end", "start", "end", "start", "end"),
    )


import logging

from services import runtime_phase_metrics

logger = logging.getLogger(__name__)

_BACKTEST_COMPONENT_ORDER: tuple[str, ...] = (
    "stocks",
    "us_market_signals",
    "prices",
    "indicators",
    "chips",
    "broker_flows",
    "market_risk",
    "sentiment",
    "monthly_revenue",
    "canonical_fundamentals",
    "margin_data",
    "shareholding",
    "corporate_history_records",
    "corporate_source_records",
    "market_breadth",
    "market_regime_state",
    "verified_predictions",
    "signals",
)


def _task_attempt_suffix() -> str:
    raw = os.environ.get("CLOUD_RUN_TASK_ATTEMPT", "").strip()
    if not raw or not raw.isascii() or not raw.isdigit():
        return ""
    attempt = int(raw)
    return f"/attempt={attempt}" if attempt > 0 else ""


def _resolve_compute_snapshot_target(req: DatasetSnapshotExportRequest) -> tuple[Any, str, str, str]:
    bucket, bucket_name = _gcs_client_bucket()
    run_id = req.producer_run_id or f"dataset-export-{req.business_date}-{int(time.time())}"
    prefix = (
        req.gcs_prefix
        or f"datasets/{req.kind}/business_date={req.business_date}/run_id={run_id}"
    ).strip("/")
    suffix = _task_attempt_suffix()
    if suffix:
        prefix = f"{prefix.rstrip('/')}{suffix}"
    return bucket, bucket_name, run_id, prefix


class _ComponentStreamWriter:
    """Stream dataset snapshot components to GCS one table at a time, registering manifest last."""

    def __init__(self, req: DatasetSnapshotExportRequest) -> None:
        self._req = req
        self._bucket: Any = None
        self._bucket_name: str = ""
        self._run_id: str = ""
        self._prefix: str = ""
        self._tmp_ctx: Any = None
        self._tmp_dir: Path | None = None
        self._component_meta: dict[str, dict[str, Any]] = {}
        self._finished = False

    def __enter__(self) -> _ComponentStreamWriter:
        self._bucket, self._bucket_name, self._run_id, self._prefix = _resolve_compute_snapshot_target(self._req)
        self._tmp_ctx = _temporary_directory(prefix="stockvision-dataset-export-")
        self._tmp_dir = Path(self._tmp_ctx.__enter__())
        return self

    def __exit__(self, exc_type, exc, tb) -> bool:
        try:
            if exc_type is not None:
                logger.warning(
                    "[DatasetSnapshotExport] aborted prefix=%s uploaded=%d components=%s",
                    self._prefix,
                    len(self._component_meta),
                    ",".join(self._component_meta.keys()),
                )
        finally:
            if self._tmp_ctx is not None:
                self._tmp_ctx.__exit__(exc_type, exc, tb)
        return False

    def write(self, name: str, df: pl.DataFrame) -> dict[str, Any]:
        if name in self._component_meta:
            raise ValueError(f"dataset_export_component_duplicate:{name}")
        assert self._tmp_dir is not None
        meta = _write_component_to_gcs(self._bucket, self._prefix, name, df, self._tmp_dir)
        self._component_meta[name] = meta
        logger.info(
            "[DatasetSnapshotExport] component=%s rows=%d estimated_bytes=%d parquet_bytes=%d memory=%s",
            name,
            meta["row_count"],
            int(df.estimated_size()),
            meta["bytes"],
            runtime_phase_metrics.memory_bytes(),
        )
        return meta

    def finish(
        self,
        *,
        schema_version: str,
        d1_query_counts: dict[str, Any],
        started: float,
    ) -> dict[str, Any]:
        allowed = set(_BACKTEST_COMPONENT_ORDER)
        for name in self._component_meta:
            if name not in allowed:
                raise ValueError(f"dataset_export_component_unknown:{name}")
        ordered_meta = {
            name: self._component_meta[name]
            for name in _BACKTEST_COMPONENT_ORDER
            if name in self._component_meta
        }
        result = _register_compute_manifest(
            req=self._req,
            schema_version=schema_version,
            component_meta=ordered_meta,
            d1_query_counts=d1_query_counts,
            gcs_uri=f"gs://{self._bucket_name}/{self._prefix}",
            started=started,
            run_id=self._run_id,
        )
        self._finished = True
        return result


def _open_compute_writer(req: DatasetSnapshotExportRequest) -> _ComponentStreamWriter:
    return _ComponentStreamWriter(req)


def _write_compute_snapshot(
    *,
    req: DatasetSnapshotExportRequest,
    schema_version: str,
    components: dict[str, pl.DataFrame],
    d1_query_counts: dict[str, Any],
    started: float,
) -> dict[str, Any]:
    bucket, bucket_name, run_id, prefix = _resolve_compute_snapshot_target(req)

    component_meta: dict[str, dict[str, Any]] = {}
    with _temporary_directory(prefix="stockvision-dataset-export-") as tmp:
        tmp_dir = Path(tmp)
        for name, df in components.items():
            component_meta[name] = _write_component_to_gcs(bucket, prefix, name, df, tmp_dir)

    return _register_compute_manifest(
        req=req,
        schema_version=schema_version,
        component_meta=component_meta,
        d1_query_counts=d1_query_counts,
        gcs_uri=f"gs://{bucket_name}/{prefix}",
        started=started,
        run_id=run_id,
    )


def _register_compute_manifest(
    *,
    req: DatasetSnapshotExportRequest,
    schema_version: str,
    component_meta: dict[str, dict[str, Any]],
    d1_query_counts: dict[str, Any],
    gcs_uri: str,
    started: float,
    run_id: str | None = None,
) -> dict[str, Any]:
    run_id = run_id or req.producer_run_id or f"dataset-export-{req.business_date}-{int(time.time())}"
    row_count = sum(int(meta["row_count"]) for meta in component_meta.values())
    metadata = {
        "role": "compute_snapshot",
        "kind": req.kind,
        "business_date": req.business_date,
        "start_date": req.start_date,
        "end_date": req.end_date,
        "components": {name: meta["gcs_uri"] for name, meta in component_meta.items()},
        "component_meta": component_meta,
        "corporate_history_coverage_policy": (
            "declared_scope_checked_against_opening_entitlements" if "corporate_history_records" in component_meta else None),
        "d1_query_counts": d1_query_counts,
        "exported_at": datetime.now(timezone.utc).isoformat(),
    }
    manifest_payload = {
        "kind": req.kind,
        "business_date": req.business_date,
        "start_date": req.start_date,
        "end_date": req.end_date,
        "row_count": row_count,
        "component_meta": component_meta,
    }
    manifest = build_dataset_snapshot_manifest(
        snapshot_id=f"{req.kind}:{req.business_date}:{run_id}",
        kind=req.kind,
        business_date=req.business_date,
        schema_version=schema_version,
        row_count=row_count,
        checksum=_checksum_payload(manifest_payload),
        access_tier="compute",
        producer_run_id=run_id,
        gcs_uri=gcs_uri,
        metadata_json=json.dumps(metadata, ensure_ascii=False),
    )
    upsert_dataset_snapshot_manifest(manifest)
    return {
        "status": "ready",
        "snapshot": manifest,
        "component_meta": component_meta,
        "d1_query_counts": metadata["d1_query_counts"],
        "elapsed_s": round(time.perf_counter() - started, 3),
    }


@dataclass(frozen=True)
class DatasetSnapshotExportRequest:
    business_date: str
    start_date: str
    end_date: str
    kind: str = "backtest_dataset"
    gcs_prefix: str | None = None
    producer_run_id: str | None = None
    chunk_days: int = 1
    include_signals: bool = True
    corporate_history_path: str | None = None
    corporate_history_checksum: str | None = None


# One read per date chunk. Unpinned, the planner took idx_pred_model_verified_date
# (model_name=?) and walked every ensemble row (~30k) on each chunk; the date index
# reads only the chunk's rows, so a whole export reads the table about once.
ENSEMBLE_SIGNALS_SQL = """
            SELECT id, stock_id, generated_at, prediction_date, trade_signal,
                   direction_accuracy, entry_price, stop_loss, target1, target2,
                   forecast_data
            FROM predictions INDEXED BY idx_pred_date_model_stock
            WHERE model_name = 'ensemble'
              AND prediction_date >= ?
              AND prediction_date <= ?
            ORDER BY stock_id, generated_at
            """
# A one-day chunk (the job default): equality on the date lets the index seek
# (prediction_date, model_name) instead of walking every model's entries of that day.
# start = end there, and text `x >= d AND x <= d` is `x = d`, so the rows are the same.
# Multi-day chunks keep the range: an IN list of every day would change the SQL per
# chunk length for a chunk size the nightly export does not use.
ENSEMBLE_SIGNALS_DAY_SQL = """
            SELECT id, stock_id, generated_at, prediction_date, trade_signal,
                   direction_accuracy, entry_price, stop_loss, target1, target2,
                   forecast_data
            FROM predictions INDEXED BY idx_pred_date_model_stock
            WHERE model_name = 'ensemble'
              AND prediction_date = ?
            ORDER BY stock_id, generated_at
            """
PREDICTIONS_FIRST_DATE_SQL = _first_date_sql("predictions", "prediction_date")


def _ensemble_signal_read(chunk_days: int) -> tuple[str, tuple[str, ...]]:
    if chunk_days == 1:
        return ENSEMBLE_SIGNALS_DAY_SQL, ("start",)
    return ENSEMBLE_SIGNALS_SQL, ("start", "end")


_ENSEMBLE_SIGNAL_COLUMNS: tuple[str, ...] = (
    "stock_id",
    "generated_at",
    "prediction_date",
    "trade_signal",
    "direction_accuracy",
    "entry_price",
    "stop_loss",
    "target1",
    "target2",
    "forecast_data",
)
_ENSEMBLE_SIGNAL_ALL_COLUMNS: tuple[str, ...] = ("id", *_ENSEMBLE_SIGNAL_COLUMNS)

# Explicit Polars schema aligned with `predictions` DDL (worker/domain-schemas/learning.sql)
# for the 11 columns selected by ENSEMBLE_SIGNALS_SQL / ENSEMBLE_SIGNALS_DAY_SQL.
_ENSEMBLE_SIGNAL_DEFAULT_SCHEMA: dict[str, pl.DataType] = {
    "id": pl.Int64,
    "stock_id": pl.Int64,
    "generated_at": pl.Utf8,
    "prediction_date": pl.Utf8,
    "trade_signal": pl.Utf8,
    "direction_accuracy": pl.Float64,
    "entry_price": pl.Float64,
    "stop_loss": pl.Float64,
    "target1": pl.Float64,
    "target2": pl.Float64,
    "forecast_data": pl.Utf8,
}

# Batch size for streaming archived ensemble prediction rows into Polars frames
# without materializing a full Python list[dict] in memory (Card #823 S-1).
_ENSEMBLE_SIGNAL_COLD_BATCH_ROWS = 10_000


def _resolve_ensemble_signals_schema(hot_signals: pl.DataFrame) -> dict[str, pl.DataType]:
    """Resolve the explicit Polars schema for batched cold ensemble signal frames.

    Preserves each non-Null dtype from hot_signals (widening Int64 to Float64 on REAL
    columns so fractional cold values are never truncated), and falls back to
    _ENSEMBLE_SIGNAL_DEFAULT_SCHEMA when hot_signals is empty or a hot column is Null/missing.
    """
    if hot_signals.is_empty():
        return dict(_ENSEMBLE_SIGNAL_DEFAULT_SCHEMA)
    resolved: dict[str, pl.DataType] = {}
    hot_schema = hot_signals.schema
    for col in _ENSEMBLE_SIGNAL_ALL_COLUMNS:
        default_dtype = _ENSEMBLE_SIGNAL_DEFAULT_SCHEMA[col]
        hot_dtype = hot_schema.get(col)
        if hot_dtype is None or hot_dtype == pl.Null:
            resolved[col] = default_dtype
        elif default_dtype == pl.Float64 and hot_dtype == pl.Int64:
            resolved[col] = pl.Float64
        else:
            resolved[col] = hot_dtype
    return resolved


def _align_signals_frame_to_schema(
    frame: pl.DataFrame,
    schema: dict[str, pl.DataType],
) -> pl.DataFrame:
    """Align a signals DataFrame's column order and dtypes to the resolved explicit schema."""
    if list(frame.columns) == list(schema.keys()) and all(
        frame.schema[col] == dtype for col, dtype in schema.items()
    ):
        return frame
    exprs = []
    for col, dtype in schema.items():
        if col in frame.columns:
            exprs.append(pl.col(col).cast(dtype) if frame.schema[col] != dtype else pl.col(col))
        else:
            exprs.append(pl.lit(None, dtype=dtype).alias(col))
    return frame.select(exprs)


def _build_signals_cold_batch_frame(
    batch_columns: dict[str, list[Any]],
    schema: dict[str, pl.DataType] | None,
) -> pl.DataFrame:
    """Build one cold-archive ensemble signal Polars frame using an explicit schema."""
    return pl.DataFrame(batch_columns, schema=schema)


def _merge_archived_ensemble_signals(
    hot_signals: pl.DataFrame,
    cold_rows: Any,
    *,
    batch_rows: int | None = None,
) -> pl.DataFrame:
    """Stream archived ensemble rows in batches with an explicit schema; never retain list[dict]."""
    limit = max(1, int(_ENSEMBLE_SIGNAL_COLD_BATCH_ROWS if batch_rows is None else batch_rows))
    schema = _resolve_ensemble_signals_schema(hot_signals)
    frames: list[pl.DataFrame] = []
    buf: dict[str, list[Any]] = {col: [] for col in _ENSEMBLE_SIGNAL_ALL_COLUMNS}
    buffered = 0
    has_cold = False

    for row in cold_rows:
        has_cold = True
        for col in _ENSEMBLE_SIGNAL_ALL_COLUMNS:
            buf[col].append(row.get(col))
        buffered += 1
        if buffered >= limit:
            frames.append(_build_signals_cold_batch_frame(buf, schema))
            buf = {col: [] for col in _ENSEMBLE_SIGNAL_ALL_COLUMNS}
            buffered = 0

    if buffered > 0:
        frames.append(_build_signals_cold_batch_frame(buf, schema))
    del buf

    if not has_cold:
        return hot_signals
    if not hot_signals.is_empty():
        frames.append(_align_signals_frame_to_schema(hot_signals, schema))
    if len(frames) == 1:
        return frames[0]
    merged = pl.concat(frames, how="vertical", rechunk=False)
    del frames
    return merged


def export_backtest_dataset_snapshot(req: DatasetSnapshotExportRequest) -> dict[str, Any]:
    """Export D1 research data into a GCS compute snapshot and D1 manifest."""
    history_frame = None
    if req.corporate_history_path or req.corporate_history_checksum:
        if not req.include_signals or not (req.corporate_history_path and req.corporate_history_checksum):
            raise ValueError('corporate_history_export_request_incomplete')
        from services.research_corporate_history import load_history_artifact
        history_frame = load_history_artifact(req.corporate_history_path, req.corporate_history_checksum)
        req = replace(req, kind="ga_research_dataset")
    started = time.perf_counter()
    chunk_days = max(1, min(int(req.chunk_days or 1), 30))

    stocks = _query_active_stocks(req.start_date, req.end_date)
    prices, price_queries = _query_prices(req.start_date, req.end_date, chunk_days)
    if history_frame is not None:
        from services.research_corporate_history import validate_history_coverage
        tradable = stocks.filter(pl.col('market').is_in(['TWSE', 'OTC']))
        symbol_set = set(tradable.get_column('symbol'))
        if 'symbol' in prices.columns:
            calendar = prices.filter(pl.col('symbol').is_in(sorted(symbol_set)))
        else:
            calendar = prices.filter(pl.col('stock_id').is_in(tradable.get_column('id').to_list()))
        days = sorted(calendar.get_column('date').cast(pl.String).unique().to_list())
        if not days:
            raise ValueError('corporate_history_export_calendar_empty')
        # Every market session is required, but an unheld issuer's missing terms
        # must not prevent research. Exact opening holdings/receivables are checked
        # by account_history_snapshot on every replay session, before accounting.
        validate_history_coverage(history_frame, days=days, symbols=())
        del tradable, symbol_set, calendar, days
    if stocks.is_empty():
        raise RuntimeError("dataset_export_no_stocks")
    if prices.is_empty():
        raise RuntimeError("dataset_export_no_prices")

    with _open_compute_writer(req) as writer:
        writer.write("stocks", stocks)
        del stocks
        writer.write("prices", prices)
        del prices
        if history_frame is not None:
            writer.write("corporate_history_records", history_frame)
            del history_frame

        indicators, indicator_queries = _query_date_range(
            """
            SELECT stock_id, date, ma5, ma10, ma20, ma60, rsi14, macd, macd_signal,
                   macd_hist, atr14, bb_upper, bb_mid, bb_lower,
                   plus_di14, minus_di14, adx14, parabolic_sar, cci20,
                   volume_weighted_rsi14, volume_momentum_divergence_13_27_10
            FROM technical_indicators
            WHERE date >= ? AND date <= ?
            ORDER BY stock_id, date
            """,
            req.start_date,
            req.end_date,
            chunk_days,
            query_client=MARKET_D1_CLIENT,
            read_chunk_days=MARKET_READ_CHUNK_DAYS,
            first_date_sql=_first_date_sql("technical_indicators", "date"),
        )
        if indicators.is_empty():
            indicators = _empty_frame(["stock_id", "date"])
        writer.write("indicators", indicators)
        del indicators

        chips, chip_queries = _query_date_range(
            """
            SELECT symbol, date, foreign_buy, foreign_sell, foreign_net,
                   trust_buy, trust_sell, trust_net, dealer_buy, dealer_sell,
                   dealer_net, margin_balance, short_balance
            FROM chip_data
            WHERE date >= ? AND date <= ?
            ORDER BY symbol, date
            """,
            req.start_date,
            req.end_date,
            chunk_days,
            query_client=MARKET_D1_CLIENT,
            read_chunk_days=MARKET_READ_CHUNK_DAYS,
            first_date_sql=_first_date_sql("chip_data", "date"),
        )
        if chips.is_empty():
            chips = _empty_frame(["symbol", "date"])
        writer.write("chips", chips)
        del chips

        broker_flows, broker_queries = _query_date_range(
            """
            SELECT stock_id AS symbol, date, market_segment, net_shares,
                   estimated_amount, broker_count, concentration, as_of_date
              FROM canonical_broker_flow_daily
             WHERE date >= ? AND date <= ? AND date(as_of_date) <= date
             ORDER BY stock_id, date
            """, req.start_date, req.end_date, chunk_days,
            query_client=MARKET_D1_CLIENT,
            read_chunk_days=MARKET_READ_CHUNK_DAYS,
            first_date_sql=_first_date_sql("canonical_broker_flow_daily", "date"),
        )
        if broker_flows.is_empty():
            broker_flows = _empty_frame(["symbol", "date", "net_shares", "estimated_amount", "concentration", "as_of_date"])
        writer.write("broker_flows", broker_flows)
        del broker_flows

        market_risk = _query_market_risk(req.start_date, req.end_date)
        if market_risk.is_empty():
            market_risk = _empty_frame(["date"])
        writer.write("market_risk", market_risk)
        del market_risk

        sentiment, sentiment_queries = _query_sentiment_scores(req.start_date, req.end_date, chunk_days)
        if sentiment.is_empty():
            sentiment = _empty_frame(["stock_id", "date", "score"])
        writer.write("sentiment", sentiment)
        del sentiment

        monthly_revenue = _query_monthly_revenue(req.start_date, req.end_date)
        if monthly_revenue.is_empty():
            monthly_revenue = _empty_frame(["stock_id", "date", "revenue_yoy"])
        writer.write("monthly_revenue", monthly_revenue)
        del monthly_revenue

        canonical_fundamentals = _query_canonical_fundamentals(req.end_date)
        if canonical_fundamentals.is_empty():
            canonical_fundamentals = _empty_frame(["stock_id", "available_date", "eps", "roe", "pe", "pb", "dividend_yield"])
        writer.write("canonical_fundamentals", canonical_fundamentals)
        del canonical_fundamentals

        margin_data, margin_queries = _query_margin_data(req.start_date, req.end_date, chunk_days)
        if margin_data.is_empty():
            margin_data = _empty_frame(["stock_id", "date", "margin_balance", "short_ratio"])
        writer.write("margin_data", margin_data)
        del margin_data

        shareholding, shareholding_queries = _query_shareholding(req.start_date, req.end_date, chunk_days)
        if shareholding.is_empty():
            shareholding = _empty_frame(["stock_id", "date", "retail_pct"])
        writer.write("shareholding", shareholding)
        del shareholding

        us_rows=MARKET_D1_CLIENT.query("SELECT * FROM us_market_signals WHERE date BETWEEN ? AND ? ORDER BY date",[req.start_date,req.end_date])
        us_market_signals=_frame(us_rows) if us_rows else _empty_frame(["date"])
        del us_rows
        writer.write("us_market_signals", us_market_signals)
        del us_market_signals

        if req.include_signals:
            from services.backtest_corporate_export import export_original_corporate_records
            # Applied session index bounds object reads; never probe 504 historical
            # days of absent hashed delivery keys on every nightly export.
            paper = client_for_domain(D1DataDomain.PAPER)
            indexed = paper.query('SELECT DISTINCT session_date FROM paper_corporate_sessions_v1 '
                'WHERE account_id=1 AND session_date BETWEEN ? AND ? ORDER BY session_date', [req.start_date, req.end_date])
            corporate_source_records = export_original_corporate_records(
                [row['session_date'] for row in indexed])
            del indexed
            writer.write('corporate_source_records', corporate_source_records)
            del corporate_source_records
            # Small dated state tables and outcome known-at times belong to the same
            # immutable research snapshot; replay must never re-read mutable live D1.
            for name in ('market_breadth',):
                rows = MARKET_D1_CLIENT.query(f'SELECT * FROM {name} WHERE date BETWEEN ? AND ? ORDER BY date',
                    [req.start_date, req.end_date])
                frame = _frame(rows) if rows else _empty_frame(['date'])
                del rows
                writer.write(name, frame)
                del frame
            from services.backtest_state import (
                REGIME_OBSERVATION_COLUMNS, load_regime_observations, load_verified_predictions,
            )
            # Every HMM observation up to end_date, with its recorded time: replay
            # finds when the HMM era began and the point-in-time state, never from live D1.
            regime_rows = load_regime_observations(req.end_date, MARKET_D1_CLIENT)
            market_regime_state = (_frame(regime_rows) if regime_rows
                                   else _empty_frame(list(REGIME_OBSERVATION_COLUMNS)))
            del regime_rows
            writer.write('market_regime_state', market_regime_state)
            del market_regime_state
            verified = load_verified_predictions(req.start_date, req.end_date)
            verified_predictions = _frame(verified) if verified else _empty_frame(
                ['generated_at', 'verified_at', 'direction_correct'])
            del verified
            writer.write('verified_predictions', verified_predictions)
            del verified_predictions
        signal_queries = 0
        if req.include_signals:
            # Days before the oldest hot prediction are not read from D1 (they come from the archive
            # below, which still covers the whole request range).
            signal_sql, signal_binds = _ensemble_signal_read(chunk_days)
            signals, signal_queries = _query_date_range(
                signal_sql,
                req.start_date,
                req.end_date,
                chunk_days,
                query_client=LEARNING_D1_CLIENT,
                bind_shape=signal_binds,
                first_date_sql=PREDICTIONS_FIRST_DATE_SQL,
                query_workers=_snapshot_learning_query_workers(),
            )
            from services.retention_history import archived_predictions
            columns = list(_ENSEMBLE_SIGNAL_COLUMNS)
            hot_ids = signals.get_column("id").to_list() if "id" in signals.columns else []
            cold_rows = archived_predictions(
                req.start_date, req.end_date, model_name="ensemble", hot_ids=hot_ids
            )
            del hot_ids
            signals = _merge_archived_ensemble_signals(signals, cold_rows)
            del cold_rows
            if signals.is_empty():
                raise RuntimeError("dataset_export_no_ensemble_signals")
            signals = signals.sort(["stock_id", "generated_at", "id"]).select(columns)
            writer.write("signals", signals)
            del signals

        return writer.finish(
            schema_version="backtest-dataset-parquet-v2",
            d1_query_counts={
                "stocks": 1,
                "prices": price_queries,
                "indicators": indicator_queries,
                "chips": chip_queries,
                "broker_flows": broker_queries,
                "market_risk": 1,
                "sentiment": sentiment_queries,
                "monthly_revenue": 1,
                "us_market_signals": 1,
                "canonical_fundamentals": 1,
                "margin_data": margin_queries,
                "shareholding": shareholding_queries,
                "signals": signal_queries,
                **({"market_regime_state": 1} if req.include_signals else {}),
            },
            started=started,
        )


def export_price_history_snapshot(req: DatasetSnapshotExportRequest) -> dict[str, Any]:
    """Export price-history data used by Optuna barrier/RRG into a GCS compute snapshot."""
    started = time.perf_counter()
    chunk_days = max(1, min(int(req.chunk_days or 10), 30))
    request = DatasetSnapshotExportRequest(
        business_date=req.business_date,
        start_date=req.start_date,
        end_date=req.end_date,
        kind="price_history",
        gcs_prefix=req.gcs_prefix,
        producer_run_id=req.producer_run_id,
        chunk_days=req.chunk_days,
        include_signals=False,
    )
    stocks = _query_active_stocks(req.start_date, req.end_date)
    prices, price_queries = _query_prices(req.start_date, req.end_date, chunk_days)
    market_risk = _query_market_risk(req.start_date, req.end_date)

    if stocks.is_empty():
        raise RuntimeError("dataset_export_no_stocks")
    if prices.is_empty():
        raise RuntimeError("dataset_export_no_prices")
    if market_risk.is_empty():
        market_risk = _empty_frame(["date"])

    return _write_compute_snapshot(
        req=request,
        schema_version="price-history-parquet-v1",
        components={
            "stocks": stocks,
            "prices": prices,
            "market_risk": market_risk,
        },
        d1_query_counts={
            "stocks": 1,
            "prices": price_queries,
            "market_risk": 1,
        },
        started=started,
    )


def export_daily_research_snapshots(req: DatasetSnapshotExportRequest) -> dict[str, Any]:
    """Export daily research data once, then register both full and price-history manifests."""
    backtest_req = DatasetSnapshotExportRequest(
        business_date=req.business_date,
        start_date=req.start_date,
        end_date=req.end_date,
        kind="backtest_dataset",
        gcs_prefix=req.gcs_prefix,
        producer_run_id=req.producer_run_id,
        chunk_days=req.chunk_days,
        include_signals=True,
        corporate_history_path=req.corporate_history_path,
        corporate_history_checksum=req.corporate_history_checksum,
    )
    backtest_summary = export_backtest_dataset_snapshot(backtest_req)
    backtest_snapshot = backtest_summary.get("snapshot") or {}
    component_meta = backtest_summary.get("component_meta") or {}
    price_components = {
        name: meta
        for name, meta in component_meta.items()
        if name in {"stocks", "prices", "market_risk"}
    }
    missing = {"stocks", "prices", "market_risk"} - set(price_components)
    if missing:
        raise RuntimeError(f"price_history_manifest_missing_components:{','.join(sorted(missing))}")

    started = time.perf_counter()
    price_req = DatasetSnapshotExportRequest(
        business_date=req.business_date,
        start_date=req.start_date,
        end_date=req.end_date,
        kind="price_history",
        gcs_prefix=req.gcs_prefix,
        producer_run_id=req.producer_run_id,
        chunk_days=req.chunk_days,
        include_signals=False,
    )
    d1_counts = backtest_summary.get("d1_query_counts") or {}
    price_summary = _register_compute_manifest(
        req=price_req,
        schema_version="price-history-parquet-v1",
        component_meta=price_components,
        d1_query_counts={
            "stocks": int(d1_counts.get("stocks", 0) or 0),
            "prices": int(d1_counts.get("prices", 0) or 0),
            "market_risk": int(d1_counts.get("market_risk", 0) or 0),
            "shared_with": "backtest_dataset",
        },
        gcs_uri=backtest_snapshot.get("gcs_uri"),
        started=started,
        run_id=req.producer_run_id,
    )
    return {
        "status": "ready",
        "snapshots": {
            "backtest_dataset": backtest_summary,
            "price_history": price_summary,
        },
    }
