from __future__ import annotations

import ast
import hashlib
import json
import logging
import math
import os
import re
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Iterable

import polars as pl

logger = logging.getLogger(__name__)


SCHEMA_VERSION = "finlab-canonical-materializer-v1"
_SOURCE_CONTRACT = "finlab_source_contract.json"
CANONICAL_STOCK_ID_RE = re.compile(r"^[0-9]{4,6}(?:[A-Z][A-Z0-9]?)?$")
# Name token after whitespace must be non-empty and contain at least one non-digit/non-decimal char
# (accepts e.g. "6741 91APP*-KY", "00400A 主動國泰動能高息", full-width space / NBSP; rejects "2330 2317", "2330 123.45").
CANONICAL_STOCK_ID_WITH_NAME_RE = re.compile(r"^([0-9]{4,6}(?:[A-Z][A-Z0-9]?)?)\s+(?=\S*[^\d\s.,])\S.*$")
MARGIN_BALANCE_TOTAL_FIELDS = frozenset((
    "margin_balance_total_buy",
    "margin_balance_total_sell",
    "margin_balance_total_repayment",
    "margin_balance_total_balance",
))
MARGIN_BALANCE_TOTAL_MARKET_KEYS = frozenset((
    "上市融券交易張數",
    "上市融資交易張數",
    "上市融資交易金額",
    "上櫃融券交易張數",
    "上櫃融資交易張數",
    "上櫃融資交易金額",
))


class CanonicalStockIdError(ValueError):
    """Fail-closed error raised when a canonical wide/chip stock_id fails format validation or conflicts."""

    def __init__(
        self,
        message: str,
        *,
        field: str = "",
        invalid_samples: list[str] | None = None,
        invalid_count: int = 0,
        non_empty_col_count: int = 0,
        isolated_ratio: float | None = None,
        max_isolated_ratio: float | None = None,
        reason: str = "invalid_stock_id_format",
    ) -> None:
        super().__init__(message)
        self.field = field
        self.invalid_samples = list(invalid_samples or [])
        self.invalid_count = int(invalid_count)
        self.non_empty_col_count = int(non_empty_col_count)
        self.isolated_ratio = isolated_ratio
        self.max_isolated_ratio = max_isolated_ratio
        self.reason = reason


def stock_id_max_isolated_ratio() -> float:
    """Resolve max allowed isolated-to-non-empty column ratio from env override or data/finlab_source_contract.json.

    Wei 2026-12-17 AQ: threshold must NOT be hardcoded; single production owner is
    `data/finlab_source_contract.json` (`stock_id_validation.max_isolated_non_empty_col_ratio`, default 0.05),
    with optional local env override `FINLAB_STOCK_ID_MAX_ISOLATED_RATIO` (not forwarded to Modal containers
    and not read by Worker). Fails closed if missing or outside (0, 1].
    """
    env_override = str(os.environ.get("FINLAB_STOCK_ID_MAX_ISOLATED_RATIO") or "").strip()
    if env_override:
        try:
            ratio = float(env_override)
        except ValueError as exc:
            raise ValueError(f"invalid_finlab_stock_id_max_isolated_ratio_env:{env_override!r}") from exc
        if not math.isfinite(ratio) or ratio <= 0.0 or ratio > 1.0:
            raise ValueError(f"out_of_range_finlab_stock_id_max_isolated_ratio_env:{ratio}")
        return ratio
    here = Path(__file__).resolve()
    for path in (here.parents[1] / "data" / _SOURCE_CONTRACT, here.parents[2] / "data" / _SOURCE_CONTRACT):
        if path.is_file():
            contract = json.loads(path.read_text(encoding="utf-8"))
            raw = (contract.get("stock_id_validation") or {}).get("max_isolated_non_empty_col_ratio")
            if raw is None:
                raise RuntimeError("finlab_source_contract_missing_stock_id_max_isolated_ratio")
            ratio = float(raw)
            if not math.isfinite(ratio) or ratio <= 0.0 or ratio > 1.0:
                raise ValueError(f"out_of_range_finlab_stock_id_max_isolated_ratio:{ratio}")
            return ratio
    raise RuntimeError("finlab_source_contract_missing")


def is_valid_canonical_stock_id(value: Any) -> bool:
    """True iff `value` is a strict Taiwan security code (4-6 digits with optional 1-2 alnum suffix, total len <= 6)."""
    if value is None:
        return False
    text = str(value).strip()
    return len(text) <= 6 and bool(CANONICAL_STOCK_ID_RE.fullmatch(text))


def parse_canonical_wide_stock_id(
    value: Any,
    *,
    field: str,
    allow_margin_total_market_keys: bool = False,
) -> tuple[str, bool]:
    """Parse one wide-frame column header into a canonical stock_id.

    Returns `(clean_stock_id, stripped_name)`:
    - Exact valid security codes (e.g. `2330`, `00400A`, `2887Z1`) pass unchanged (`stripped_name=False`).
    - Code + whitespace + non-digit name (e.g. `00400A 主動國泰動能高息` from FinLab 12/11 SBL) extracts the
      leading security code (`stripped_name=True`).
    - The 6 known Chinese market-total keys are allowed ONLY on `margin_balance_total_*` fields when
      `allow_margin_total_market_keys=True`.
    - Everything else fails closed with `CanonicalStockIdError`.
    """
    text = str(value or "").strip()
    if not text:
        raise CanonicalStockIdError(
            f"finlab_canonical_invalid_stock_id:field={field}:empty",
            field=field,
            invalid_samples=[""],
            invalid_count=1,
        )
    if (
        allow_margin_total_market_keys
        and field in MARGIN_BALANCE_TOTAL_FIELDS
        and text in MARGIN_BALANCE_TOTAL_MARKET_KEYS
    ):
        return text, False
    if is_valid_canonical_stock_id(text):
        return text, False
    match = CANONICAL_STOCK_ID_WITH_NAME_RE.fullmatch(text)
    if match and len(match.group(1)) <= 6:
        return match.group(1), True
    raise CanonicalStockIdError(
        f"finlab_canonical_invalid_stock_id:field={field}:raw={text!r}",
        field=field,
        invalid_samples=[text],
        invalid_count=1,
    )


def _alert_invalid_stock_id(context: str, detail: str) -> None:
    """Emit structured log error + best-effort Discord alert on stock_id validation failure (never suppresses raise)."""
    logger.error("[finlab-canonical] ALERT %s: %s", context, detail)
    try:
        from services import discord_alert
        discord_alert.alert_error(context, detail)
    except Exception:
        logger.debug("[finlab-canonical] discord alert skipped for %s", context, exc_info=True)


def validate_canonical_chip_rows(rows: Iterable[dict[str, Any]], *, context: str = "canonical_chip_daily") -> None:
    """Final fail-closed format gate before writing `canonical_chip_daily` rows to D1."""
    invalid: list[str] = []
    for row in rows:
        sid = row.get("stock_id")
        if is_valid_canonical_stock_id(sid):
            continue
        text = str(sid or "").strip()
        if text in MARGIN_BALANCE_TOTAL_MARKET_KEYS:
            has_security_field = any(
                row.get(k) is not None
                for k in (
                    "foreign_net", "foreign_buy", "foreign_sell", "trust_net", "trust_buy", "trust_sell",
                    "dealer_buy", "dealer_sell", "dealer_self_buy", "dealer_self_sell",
                    "dealer_hedge_buy", "dealer_hedge_sell", "margin_balance", "short_balance",
                    "security_lending_prev_balance", "security_lending_borrow", "security_lending_return",
                    "security_lending_delta", "security_lending_balance", "security_lending_sell",
                    "security_lending_sell_return", "security_lending_sell_balance", "security_lending_sell_limit",
                    "broker_top15_buy", "broker_top15_sell",
                )
            ) or (row.get("dealer_net") not in (None, 0, 0.0))
            if not has_security_field:
                continue
        invalid.append(text)
    if invalid:
        samples = sorted(set(invalid))[:10]
        detail = f"finlab_canonical_invalid_stock_id:{context}:count={len(invalid)}:samples={samples}"
        _alert_invalid_stock_id("finlab_canonical_invalid_stock_id", detail)
        raise CanonicalStockIdError(detail, field=context, invalid_samples=samples, invalid_count=len(invalid))


def regime_context_d1_category_scope() -> dict[str, tuple[str, ...]]:
    """lanes.regime_context.d1_category_scope of data/finlab_source_contract.json: for each listed dataset,
    D1 keeps only rows whose category contains one of the substrings (the categories its readers select).
    The full FinLab capture stays in the run's GCS raw artifact (raw/regime_context/<dataset>.parquet)."""
    here = Path(__file__).resolve()
    # /app/services and /root/services (images) ship data/ beside services/; the repo has it one level up.
    for path in (here.parents[1] / "data" / _SOURCE_CONTRACT, here.parents[2] / "data" / _SOURCE_CONTRACT):
        if path.is_file():
            scope = json.loads(path.read_text(encoding="utf-8"))["lanes"]["regime_context"]["d1_category_scope"]
            return {dataset: tuple(parts) for dataset, parts in scope.items()}
    raise RuntimeError("finlab_source_contract_missing")


@dataclass(frozen=True)
class FinLabCanonicalOutputs:
    run_id: str
    generated_at: str
    artifact_root: str
    canonical_market_daily: list[dict[str, Any]]
    canonical_chip_daily: list[dict[str, Any]]
    canonical_institutional_amount_daily: list[dict[str, Any]]
    canonical_market_index_daily: list[dict[str, Any]]
    canonical_futures_daily: list[dict[str, Any]]
    canonical_market_summary_daily: list[dict[str, Any]]
    canonical_regime_context_daily: list[dict[str, Any]]
    canonical_revenue_monthly: list[dict[str, Any]]
    canonical_fundamental_features: list[dict[str, Any]]
    canonical_broker_flow_daily: list[dict[str, Any]]
    canonical_broker_rank_daily: list[dict[str, Any]]
    finlab_taxonomy_tags: list[dict[str, Any]]
    data_source_inventory: list[dict[str, Any]]
    source_quality_metrics: list[dict[str, Any]]
    manifest: dict[str, Any]
    source_sessions: list[dict[str, Any]] = field(default_factory=list)
    security_master: list[dict[str, Any]] = field(default_factory=list)


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def sha256_json(payload: Any) -> str:
    encoded = json.dumps(payload, ensure_ascii=False, sort_keys=True, default=str).encode("utf-8")
    return "sha256:" + hashlib.sha256(encoded).hexdigest()


def _json(payload: Any) -> str:
    return json.dumps(payload, ensure_ascii=False, sort_keys=True, default=str)


def _date_expr(name: str = "date") -> pl.Expr:
    return pl.col(name).cast(pl.Utf8).str.slice(0, 10)


def normalize_symbol(value: Any) -> str:
    raw = str(value or "").strip()
    if not raw:
        return ""
    # FinLab ROTC broker rows use values like "1260 撖??.
    first = raw.split()[0].strip()
    return first or raw


def _read_parquet(path: Path) -> pl.DataFrame:
    if not path.exists():
        return pl.DataFrame()
    frame = pl.read_parquet(path)
    if "date" not in frame.columns and "__index_level_0__" in frame.columns:
        frame = frame.rename({"__index_level_0__": "date"})
    return frame


def _filter_dates(df: pl.DataFrame, *, start_date: str | None, end_date: str | None, date_col: str = "date") -> pl.DataFrame:
    if df.is_empty() or date_col not in df.columns:
        return df
    out = df.with_columns(_date_expr(date_col).alias(date_col))
    if start_date:
        out = out.filter(pl.col(date_col) >= start_date)
    if end_date:
        out = out.filter(pl.col(date_col) <= end_date)
    return out


def _shift_start_date(start_date: str | None, lookback_days: int | None) -> str | None:
    if not start_date or not lookback_days or lookback_days <= 0:
        return start_date
    try:
        parsed = datetime.fromisoformat(start_date[:10]).date()
    except ValueError:
        return start_date
    return (parsed - timedelta(days=lookback_days)).isoformat()


def source_session_counts(frame: pl.DataFrame) -> pl.DataFrame:
    """Source-only calendar facts, computed before any daily projection slice."""
    if frame.is_empty() or "date" not in frame.columns:
        return pl.DataFrame(schema={"session_date": pl.String, "positive_close_count": pl.Int64})
    columns = [c for c in frame.columns if c != "date"]
    if not columns:
        return pl.DataFrame(schema={"session_date": pl.String, "positive_close_count": pl.Int64})
    return frame.select(
        _date_expr().alias("session_date"),
        pl.sum_horizontal([(pl.col(c).cast(pl.Float64, strict=False).is_finite()
                            & (pl.col(c).cast(pl.Float64, strict=False) > 0)).fill_null(False).cast(pl.Int32)
                           for c in columns]).alias("positive_close_count"),
    ).filter(pl.col("positive_close_count") >= 100).group_by("session_date").agg(
        pl.col("positive_close_count").max(),
    ).sort("session_date")


def build_source_sessions(root: Path, *, run_id: str, observed_at: str, end_date: str | None) -> list[dict[str, Any]]:
    """Read dates from the raw source, independently of canonical filters/limits.

    Missing projected sessions must not silently shorten a 5-session horizon.
    This is calendar evidence only, not a backdated feature-availability claim.
    """
    calendar_path = root / "raw" / "source_calendar" / "sessions.parquet"
    if calendar_path.exists():
        frame = pl.read_parquet(calendar_path).select("session_date", "positive_close_count")
        if frame.is_empty() or frame["session_date"].n_unique() != frame.height or frame["positive_close_count"].min() < 100:
            raise ValueError("finlab_source_calendar_artifact_invalid")
    else:
        # Original archived artifacts predate the independent calendar file.
        frame = source_session_counts(_read_parquet(root / "raw" / "daily_price" / "close.parquet"))
    if end_date:
        frame = frame.filter(pl.col("session_date") <= end_date)
    return [{**row, "source_run_id": run_id, "observed_at": observed_at,
             "source_checksum": sha256_json({"run_id": run_id, **row})}
            for row in frame.sort("session_date").to_dicts()]


def _wide_field_to_long(
    path: Path,
    field: str,
    *,
    start_date: str | None,
    end_date: str | None,
    validate_stock_ids: bool = False,
    allow_margin_total_market_keys: bool = False,
) -> pl.DataFrame:
    df = _read_parquet(path)
    if df.is_empty() or "date" not in df.columns:
        return pl.DataFrame({"date": [], "stock_id": [], field: []})
    df = _filter_dates(df, start_date=start_date, end_date=end_date)
    value_columns = [col for col in df.columns if col != "date"]
    if not value_columns:
        return pl.DataFrame({"date": [], "stock_id": [], field: []})
    long_df = (
        df.unpivot(index="date", on=value_columns, variable_name="stock_id", value_name=field)
        .filter(pl.col(field).is_not_null())
        .with_columns(
            _date_expr("date").alias("date"),
            pl.col("stock_id").cast(pl.Utf8),
            pl.col(field).cast(pl.Float64, strict=False),
        )
    )
    if long_df.is_empty() or not validate_stock_ids:
        return long_df
    raw_ids = [str(v) for v in long_df["stock_id"].unique().to_list()]
    mapping: dict[str, str] = {}
    invalid_samples: list[str] = []
    stripped_samples: list[str] = []
    for raw_id in raw_ids:
        try:
            clean_id, stripped = parse_canonical_wide_stock_id(
                raw_id,
                field=field,
                allow_margin_total_market_keys=allow_margin_total_market_keys,
            )
        except CanonicalStockIdError:
            invalid_samples.append(raw_id)
            continue
        if clean_id != raw_id:
            mapping[raw_id] = clean_id
        if stripped:
            stripped_samples.append(raw_id)
    if invalid_samples:
        samples = sorted(invalid_samples)[:10]
        non_empty_count = len(raw_ids)
        isolated_count = len(invalid_samples)
        ratio = isolated_count / non_empty_count if non_empty_count > 0 else 1.0
        max_ratio = stock_id_max_isolated_ratio()
        if ratio > max_ratio:
            detail = (
                f"finlab_canonical_invalid_stock_id_ratio_exceeded:field={field}:"
                f"isolated={isolated_count}/{non_empty_count} ({ratio:.4f} > {max_ratio:.4f}):samples={samples}"
            )
            _alert_invalid_stock_id("finlab_canonical_invalid_stock_id_ratio_exceeded", detail)
            raise CanonicalStockIdError(
                detail,
                field=field,
                invalid_samples=samples,
                invalid_count=isolated_count,
                non_empty_col_count=non_empty_count,
                isolated_ratio=ratio,
                max_isolated_ratio=max_ratio,
                reason="invalid_stock_id_isolation_ratio_exceeded",
            )
        detail = (
            f"finlab_canonical_invalid_stock_id_isolated:field={field}:"
            f"count={isolated_count}/{non_empty_count} ({ratio:.4f} <= {max_ratio:.4f}):samples={samples}"
        )
        _alert_invalid_stock_id("finlab_canonical_invalid_stock_id_isolated", detail)
        # Wei 2026-12-17 AQ: isolate invalid columns when ratio <= threshold without blocking the lane;
        # ratio > threshold or duplicate value conflicts on the same stock_id fail closed.
        long_df = long_df.filter(~pl.col("stock_id").is_in(invalid_samples))
        if long_df.is_empty():
            return long_df
    if not mapping:
        return long_df
    if stripped_samples:
        logger.warning(
            "[finlab-canonical] normalized %d stock_id headers containing names in field=%s samples=%s",
            len(stripped_samples),
            field,
            sorted(stripped_samples)[:5],
        )
    normalized = long_df.with_columns(pl.col("stock_id").replace(mapping).alias("stock_id"))
    if normalized.height == normalized.select(["date", "stock_id"]).unique().height:
        return normalized
    grouped = normalized.group_by(["date", "stock_id"], maintain_order=True).agg(
        pl.col(field).min().alias("_min"),
        pl.col(field).max().alias("_max"),
        pl.col(field).first().alias(field),
    )
    conflicts = grouped.filter((pl.col("_max") - pl.col("_min")).abs() > 1e-9)
    if not conflicts.is_empty():
        sample_pairs = [f"{r['date']}:{r['stock_id']}" for r in conflicts.head(10).to_dicts()]
        detail = f"finlab_canonical_duplicate_stock_id_conflict:field={field}:count={conflicts.height}:samples={sample_pairs}"
        _alert_invalid_stock_id("finlab_canonical_duplicate_stock_id_conflict", detail)
        raise CanonicalStockIdError(detail, field=field, invalid_samples=sample_pairs, invalid_count=conflicts.height)
    return grouped.select(["date", "stock_id", field])


def _join_wide_fields(
    lane_dir: Path,
    fields: Iterable[str],
    *,
    start_date: str | None,
    end_date: str | None,
    validate_stock_ids: bool = False,
    allow_margin_total_market_keys: bool = False,
) -> pl.DataFrame:
    joined: pl.DataFrame | None = None
    for field in fields:
        frame = _wide_field_to_long(
            lane_dir / f"{field}.parquet",
            field,
            start_date=start_date,
            end_date=end_date,
            validate_stock_ids=validate_stock_ids,
            allow_margin_total_market_keys=allow_margin_total_market_keys,
        )
        if frame.is_empty():
            continue
        joined = frame if joined is None else joined.join(frame, on=["date", "stock_id"], how="full", coalesce=True)
    return joined if joined is not None else pl.DataFrame()


def _join_wide_fields_asof_snapshot(
    lane_dir: Path,
    fields: Iterable[str],
    *,
    end_date: str,
) -> pl.DataFrame:
    joined: pl.DataFrame | None = None
    for field in fields:
        frame = _wide_field_to_long(lane_dir / f"{field}.parquet", field, start_date=None, end_date=end_date)
        if frame.is_empty():
            continue
        latest = (
            frame
            .sort(["stock_id", "date"])
            .group_by("stock_id", maintain_order=True)
            .agg([
                pl.col(field).last().alias(field),
                pl.col("date").last().alias(f"{field}__date"),
            ])
        )
        joined = latest if joined is None else joined.join(latest, on="stock_id", how="full", coalesce=True)
    return joined if joined is not None else pl.DataFrame()


def _wide_market_field_to_long(path: Path, field: str, *, start_date: str | None, end_date: str | None) -> pl.DataFrame:
    df = _read_parquet(path)
    if df.is_empty() or "date" not in df.columns:
        return pl.DataFrame({"date": [], "category": [], field: []})
    df = _filter_dates(df, start_date=start_date, end_date=end_date)
    value_columns = [col for col in df.columns if col != "date"]
    if not value_columns:
        return pl.DataFrame({"date": [], "category": [], field: []})
    return (
        df.unpivot(index="date", on=value_columns, variable_name="category", value_name=field)
        .filter(pl.col(field).is_not_null())
        .with_columns(
            _date_expr("date").alias("date"),
            pl.col("category").cast(pl.Utf8),
            pl.col(field).cast(pl.Float64, strict=False),
        )
    )


def _join_market_fields(
    lane_dir: Path,
    fields: Iterable[str],
    *,
    start_date: str | None,
    end_date: str | None,
) -> pl.DataFrame:
    joined: pl.DataFrame | None = None
    for field in fields:
        frame = _wide_market_field_to_long(lane_dir / f"{field}.parquet", field, start_date=start_date, end_date=end_date)
        if frame.is_empty():
            continue
        joined = frame if joined is None else joined.join(frame, on=["date", "category"], how="full", coalesce=True)
    return joined if joined is not None else pl.DataFrame()


def _rows(df: pl.DataFrame, limit: int | None = None) -> list[dict[str, Any]]:
    if df.is_empty():
        return []
    if limit and limit > 0:
        df = df.head(limit)
    return df.to_dicts()


def _coerce_number(value: Any) -> float | None:
    if value is None:
        return None
    try:
        parsed = float(str(value).replace(",", "").replace("%", "").strip())
    except Exception:
        return None
    return parsed if parsed == parsed else None


def _clean_text(value: Any) -> str | None:
    text = str(value or "").strip()
    return text or None


def _first_row_value(row: dict[str, Any], names: Iterable[str]) -> Any:
    match = _first_row_match(row, names)
    return match[1] if match else None


def _first_row_match(row: dict[str, Any], names: Iterable[str]) -> tuple[str, Any] | None:
    lowered = {str(key).strip().lower(): value for key, value in row.items()}
    for name in names:
        key = name.strip().lower()
        if key in lowered:
            return key, lowered[key]
    return None


def _date_value(row: dict[str, Any]) -> str:
    raw = _first_row_value(row, ["date", "trading_date", "data_date", "__index_level_0__", "撟湔?", "?遢", "?交?"])
    return str(raw or "")[:10]


def _table_has_any(df: pl.DataFrame, names: Iterable[str]) -> bool:
    lowered = {col.lower() for col in df.columns}
    return any(name.lower() in lowered for name in names)


def _lineage(
    run_id: str,
    lane: str,
    fields: list[str],
    artifact_root: Path,
    *,
    extra: dict[str, Any] | None = None,
) -> str:
    payload = {
        "schema_version": SCHEMA_VERSION,
        "run_id": run_id,
        "dataset_lane": lane,
        "fields": fields,
        "artifact_root": str(artifact_root),
        "source": "finlab",
    }
    payload.update(extra or {})
    return _json(payload)


def build_market_rows(
    artifact_root: Path,
    *,
    run_id: str,
    generated_at: str,
    lane: str,
    market_segment: str,
    source: str,
    start_date: str | None,
    end_date: str | None,
    limit: int | None = None,
) -> list[dict[str, Any]]:
    fields = [
        "open",
        "high",
        "low",
        "close",
        "adj_open",
        "adj_high",
        "adj_low",
        "adj_close",
        "volume",
        "trade_count",
        "value",
        "avg_price",
        "last_bid_price",
        "last_ask_price",
        "last_bid_volume",
        "last_ask_volume",
        "market_value",
    ]
    df = _join_wide_fields(artifact_root / "raw" / lane, fields, start_date=start_date, end_date=end_date)
    if df.is_empty():
        return []
    missing_fields = [field for field in fields if field not in df.columns]
    if missing_fields:
        df = df.with_columns([pl.lit(None, dtype=pl.Float64).alias(field) for field in missing_fields])
    lineage = _lineage(run_id, lane, fields, artifact_root)
    df = df.with_columns(
        pl.lit(market_segment).alias("market_segment"),
        pl.lit(source).alias("source"),
        pl.lit(lineage).alias("lineage_json"),
        pl.lit(generated_at[:10]).alias("as_of_date"),
    ).select([
        "stock_id",
        "date",
        "market_segment",
        "open",
        "high",
        "low",
        "close",
        "adj_open",
        "adj_high",
        "adj_low",
        "adj_close",
        "volume",
        "trade_count",
        "value",
        "avg_price",
        "last_bid_price",
        "last_ask_price",
        "last_bid_volume",
        "last_ask_volume",
        "market_value",
        "source",
        "lineage_json",
        "as_of_date",
    ])
    return _rows(df, limit)


def build_chip_rows(
    artifact_root: Path,
    *,
    run_id: str,
    generated_at: str,
    start_date: str | None,
    end_date: str | None,
    limit: int | None = None,
) -> list[dict[str, Any]]:
    fields = [
        "foreign_net",
        "foreign_buy",
        "foreign_sell",
        "foreign_dealer_buy",
        "foreign_dealer_sell",
        "foreign_dealer_net",
        "trust_buy",
        "trust_sell",
        "trust_net",
        "dealer_self_buy",
        "dealer_self_sell",
        "dealer_self_net",
        "dealer_hedge_buy",
        "dealer_hedge_sell",
        "dealer_hedge_net",
        "margin_buy",
        "margin_sell",
        "margin_cash_repayment",
        "margin_prev_balance",
        "margin_balance",
        "margin_limit",
        "short_buy",
        "short_sell",
        "short_stock_repayment",
        "short_prev_balance",
        "short_balance",
        "short_limit",
        "margin_short_offset",
        "margin_usage_ratio",
        "short_usage_ratio",
        "margin_balance_total_buy",
        "margin_balance_total_sell",
        "margin_balance_total_repayment",
        "margin_balance_total_balance",
        "security_lending_prev_balance",
        "security_lending_borrow",
        "security_lending_return",
        "security_lending_delta",
        "security_lending_balance",
        "security_lending_sell",
        "security_lending_sell_return",
        "security_lending_sell_balance",
        "security_lending_sell_limit",
        "broker_top15_buy",
        "broker_top15_sell",
        "broker_buy_sell_ratio",
        "broker_balance_index",
    ]
    df = _join_wide_fields(
        artifact_root / "raw" / "chip_diversity",
        fields,
        start_date=start_date,
        end_date=end_date,
        validate_stock_ids=True,
        allow_margin_total_market_keys=True,
    )
    if df.is_empty():
        return []
    missing_fields = [field for field in fields if field not in df.columns]
    if missing_fields:
        df = df.with_columns([pl.lit(None, dtype=pl.Float64).alias(field) for field in missing_fields])
    lineage = _lineage(run_id, "chip_diversity", fields, artifact_root)
    df = df.with_columns(
        (pl.col("dealer_self_net").fill_null(0) + pl.col("dealer_hedge_net").fill_null(0)).alias("dealer_net"),
        pl.when(pl.any_horizontal([pl.col("dealer_self_buy").is_not_null(), pl.col("dealer_hedge_buy").is_not_null()]))
        .then(pl.col("dealer_self_buy").fill_null(0) + pl.col("dealer_hedge_buy").fill_null(0))
        .otherwise(None)
        .alias("dealer_buy"),
        pl.when(pl.any_horizontal([pl.col("dealer_self_sell").is_not_null(), pl.col("dealer_hedge_sell").is_not_null()]))
        .then(pl.col("dealer_self_sell").fill_null(0) + pl.col("dealer_hedge_sell").fill_null(0))
        .otherwise(None)
        .alias("dealer_sell"),
        pl.lit("LISTED_OTC").alias("market_segment"),
        pl.lit("finlab.institutional_investors_trading_summary").alias("source"),
        pl.lit(lineage).alias("lineage_json"),
        pl.lit(generated_at[:10]).alias("as_of_date"),
    ).select([
        "stock_id",
        "date",
        "market_segment",
        "foreign_buy",
        "foreign_sell",
        "foreign_net",
        "foreign_dealer_buy",
        "foreign_dealer_sell",
        "foreign_dealer_net",
        "trust_buy",
        "trust_sell",
        "trust_net",
        "dealer_buy",
        "dealer_sell",
        "dealer_net",
        "dealer_self_buy",
        "dealer_self_sell",
        "dealer_hedge_buy",
        "dealer_hedge_sell",
        "margin_buy",
        "margin_sell",
        "margin_cash_repayment",
        "margin_prev_balance",
        "margin_balance",
        "margin_limit",
        "short_buy",
        "short_sell",
        "short_stock_repayment",
        "short_prev_balance",
        "short_balance",
        "short_limit",
        "margin_short_offset",
        "margin_usage_ratio",
        "short_usage_ratio",
        "margin_balance_total_buy",
        "margin_balance_total_sell",
        "margin_balance_total_repayment",
        "margin_balance_total_balance",
        "security_lending_prev_balance",
        "security_lending_borrow",
        "security_lending_return",
        "security_lending_delta",
        "security_lending_balance",
        "security_lending_sell",
        "security_lending_sell_return",
        "security_lending_sell_balance",
        "security_lending_sell_limit",
        "broker_top15_buy",
        "broker_top15_sell",
        "broker_buy_sell_ratio",
        "broker_balance_index",
        "source",
        "lineage_json",
        "as_of_date",
    ])
    rows = _rows(df, limit)
    validate_canonical_chip_rows(rows, context="build_chip_rows")
    return rows


def _institutional_market_segment(category: Any) -> str:
    text = str(category or "")
    if "\u4e0a\u6ac3" in text:
        return "OTC"
    if "\u4e0a\u5e02" in text:
        return "LISTED"
    return "LISTED_OTC"


def _institutional_investor(category: Any) -> str:
    text = str(category or "")
    has_foreign = "\u5916\u8cc7" in text or "\u9678\u8cc7" in text
    has_dealer = "\u81ea\u71df\u5546" in text
    if has_foreign and "\u4e0d\u542b" in text:
        return "foreign"
    if has_foreign and has_dealer:
        return "foreign_dealer"
    # The OTC subtotal includes foreign dealers; it is not the ex-dealer
    # foreign row. Mapping both to 'foreign' silently overwrites one D1 key.
    if has_foreign and ("\u5408\u8a08" in text or "\u7e3d\u8a08" in text):
        return "foreign_total"
    if has_foreign:
        return "foreign"
    if "\u6295\u4fe1" in text:
        return "trust"
    if "\u81ea\u884c\u8cb7\u8ce3" in text:
        return "dealer_self"
    if "\u907f\u96aa" in text:
        return "dealer_hedge"
    if has_dealer:
        return "dealer_total"
    if "\u5408\u8a08" in text or "\u7e3d\u8a08" in text:
        return "total"
    return normalize_symbol(text).lower() or "unknown"


def build_institutional_amount_rows(
    artifact_root: Path,
    *,
    run_id: str,
    generated_at: str,
    start_date: str | None,
    end_date: str | None,
    limit: int | None = None,
) -> list[dict[str, Any]]:
    fields = ["buy_amount", "sell_amount", "net_amount"]
    df = _join_market_fields(artifact_root / "raw" / "institutional_amount_summary", fields, start_date=start_date, end_date=end_date)
    if df.is_empty():
        return []
    missing_fields = [field for field in fields if field not in df.columns]
    if missing_fields:
        raise RuntimeError(
            "canonical_institutional_amount_missing_fields: "
            + ",".join(missing_fields)
            + "; source lane must be refetched as an atomic FinLab artifact"
        )
    lineage = _lineage(run_id, "institutional_amount_summary", fields, artifact_root)
    df = df.with_columns(
        pl.col("category").map_elements(_institutional_market_segment, return_dtype=pl.Utf8).alias("market_segment"),
        pl.col("category").map_elements(_institutional_investor, return_dtype=pl.Utf8).alias("investor"),
        pl.col("buy_amount").cast(pl.Float64, strict=False),
        pl.col("sell_amount").cast(pl.Float64, strict=False),
        pl.col("net_amount").cast(pl.Float64, strict=False),
    ).with_columns(
        pl.when(pl.col("net_amount").is_null())
        .then(pl.col("buy_amount").fill_null(0) - pl.col("sell_amount").fill_null(0))
        .otherwise(pl.col("net_amount"))
        .alias("net_amount"),
        pl.lit("finlab.institutional_investors_trading_all_market_summary").alias("source"),
        pl.lit(lineage).alias("lineage_json"),
        pl.lit(generated_at[:10]).alias("as_of_date"),
    ).select([
        "date",
        "market_segment",
        "investor",
        "category",
        "buy_amount",
        "sell_amount",
        "net_amount",
        "source",
        "lineage_json",
        "as_of_date",
    ])
    if df.select(["date", "market_segment", "investor", "source"]).is_duplicated().any():
        raise RuntimeError("canonical_institutional_amount_duplicate_identity")
    return _rows(df, limit)


def _market_index_symbol(value: Any, *, fallback: str = "") -> str:
    text = str(value or "").strip()
    upper = text.upper()
    if "TWOII" in upper or "TPEX" in upper or "OTC" in upper or "\u4e0a\u6ac3" in text or "\u6ac3\u8cb7" in text:
        return "TWOII"
    if "TWII" in upper or "TAIEX" in upper or "\u52a0\u6b0a" in text or "\u767c\u884c\u91cf\u52a0\u6b0a" in text:
        return "TWII"
    return fallback or normalize_symbol(text) or upper


def _market_index_symbol_from_wide_column(column: Any, *, default_symbol: str = "") -> str:
    text = str(column or "").strip()
    upper = text.upper()
    symbol = _market_index_symbol(text, fallback="")
    if symbol in {"TWII", "TWOII"}:
        return symbol
    if upper in {"CLOSE", "PRICE", "VALUE"} and default_symbol:
        return default_symbol
    return ""


def _market_index_rows_from_frame(
    frame: pl.DataFrame,
    *,
    run_id: str,
    generated_at: str,
    artifact_root: Path,
    lane: str,
    source: str,
    default_symbol: str = "",
    default_name: str = "",
    start_date: str | None,
    end_date: str | None,
) -> list[dict[str, Any]]:
    frame = _filter_dates(frame, start_date=start_date, end_date=end_date) if "date" in frame.columns else frame
    if frame.is_empty():
        return []
    lineage = _lineage(run_id, lane, list(frame.columns), artifact_root)
    rows: list[dict[str, Any]] = []
    close_candidates = ["close", "value", "price", "\u6536\u76e4", "\u6307\u6578", "\u767c\u884c\u91cf\u52a0\u6b0a\u80a1\u50f9\u6307\u6578"]
    table_like = _table_has_any(frame, close_candidates) and (
        _table_has_any(frame, ["symbol", "stock_id", "index_code", "code", "name", "\u6307\u6578\u540d\u7a31"]) or len(frame.columns) > 3
    )

    if table_like:
        for row in _rows(frame):
            date = _date_value(row)
            if not date:
                continue
            raw_symbol = _first_row_value(row, ["symbol", "stock_id", "index_code", "code", "name", "\u6307\u6578\u540d\u7a31"])
            close = _coerce_number(_first_row_value(row, close_candidates))
            if close is None:
                continue
            symbol = _market_index_symbol(raw_symbol, fallback=default_symbol)
            rows.append({
                "symbol": symbol,
                "date": date,
                "name": _clean_text(_first_row_value(row, ["name", "\u6307\u6578\u540d\u7a31"])) or default_name or symbol,
                "market_segment": "OTC" if symbol == "TWOII" else "LISTED",
                "open": _coerce_number(_first_row_value(row, ["open", "\u958b\u76e4"])),
                "high": _coerce_number(_first_row_value(row, ["high", "\u6700\u9ad8"])),
                "low": _coerce_number(_first_row_value(row, ["low", "\u6700\u4f4e"])),
                "close": close,
                "change": _coerce_number(_first_row_value(row, ["change", "\u6f32\u8dcc", "\u6f32\u8dcc\u9ede\u6578"])),
                "change_pct": _coerce_number(_first_row_value(row, ["change_pct", "\u6f32\u8dcc\u5e45"])),
                "volume": _coerce_number(_first_row_value(row, ["volume", "\u6210\u4ea4\u91cf"])),
                "value": _coerce_number(_first_row_value(row, ["value", "\u6210\u4ea4\u503c", "\u6210\u4ea4\u91d1\u984d"])),
                "source": source,
                "lineage_json": lineage,
                "as_of_date": generated_at[:10],
            })
        return rows

    date_columns = {"date", "trading_date", "data_date", "__index_level_0__"}
    for row in _rows(frame):
        date = _date_value(row)
        if not date:
            continue
        for column, value in row.items():
            if str(column).strip() in date_columns:
                continue
            close = _coerce_number(value)
            if close is None:
                continue
            symbol = _market_index_symbol_from_wide_column(column, default_symbol=default_symbol)
            if not symbol:
                continue
            rows.append({
                "symbol": symbol,
                "date": date,
                "name": default_name or str(column),
                "market_segment": "OTC" if symbol == "TWOII" else "LISTED",
                "open": None,
                "high": None,
                "low": None,
                "close": close,
                "change": None,
                "change_pct": None,
                "volume": None,
                "value": None,
                "source": source,
                "lineage_json": lineage,
                "as_of_date": generated_at[:10],
            })
    return rows


def _taiex_total_index_field(
    regime_dir: Path,
    filename: str,
    field: str,
    *,
    start_date: str | None,
    end_date: str | None,
) -> pl.DataFrame:
    frame = _read_parquet(regime_dir / f"{filename}.parquet")
    if frame.is_empty():
        return pl.DataFrame({"date": [], field: []})
    if "date" not in frame.columns:
        if "__index_level_0__" in frame.columns:
            frame = frame.rename({"__index_level_0__": "date"})
        else:
            return pl.DataFrame({"date": [], field: []})
    frame = _filter_dates(frame, start_date=start_date, end_date=end_date)
    value_columns = [col for col in frame.columns if col not in {"date", "__index_level_0__"}]
    if not value_columns:
        return pl.DataFrame({"date": [], field: []})
    value_column = "TAIEX" if "TAIEX" in value_columns else value_columns[0]
    return (
        frame
        .select([
            _date_expr("date").alias("date"),
            pl.col(value_column).cast(pl.Float64, strict=False).alias(field),
        ])
        .filter(pl.col(field).is_not_null())
    )


def _taiex_total_index_rows(
    artifact_root: Path,
    *,
    run_id: str,
    generated_at: str,
    start_date: str | None,
    end_date: str | None,
) -> list[dict[str, Any]]:
    regime_dir = artifact_root / "raw" / "regime_context"
    field_files = {
        "open": "taiex_open",
        "high": "taiex_high",
        "low": "taiex_low",
        "close": "taiex_close",
    }
    joined: pl.DataFrame | None = None
    lineage_fields: list[str] = []
    for field, filename in field_files.items():
        frame = _taiex_total_index_field(
            regime_dir,
            filename,
            field,
            start_date=start_date,
            end_date=end_date,
        )
        if frame.is_empty():
            continue
        lineage_fields.append(filename)
        joined = frame if joined is None else joined.join(frame, on="date", how="full", coalesce=True)
    if joined is None or joined.is_empty() or "close" not in joined.columns:
        return []

    lineage = _lineage(run_id, "regime_context", lineage_fields, artifact_root)
    rows: list[dict[str, Any]] = []
    for row in _rows(joined.sort("date")):
        close = _coerce_number(row.get("close"))
        if close is None:
            continue
        rows.append({
            "symbol": "TWII",
            "date": row["date"],
            "name": "\u767c\u884c\u91cf\u52a0\u6b0a\u80a1\u50f9\u6307\u6578",
            "market_segment": "LISTED",
            "open": _coerce_number(row.get("open")),
            "high": _coerce_number(row.get("high")),
            "low": _coerce_number(row.get("low")),
            "close": close,
            "change": None,
            "change_pct": None,
            "volume": None,
            "value": None,
            "source": "finlab.taiex_total_index",
            "lineage_json": lineage,
            "as_of_date": generated_at[:10],
        })
    return rows


def build_market_index_rows(
    artifact_root: Path,
    *,
    run_id: str,
    generated_at: str,
    start_date: str | None,
    end_date: str | None,
    limit: int | None = None,
) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    regime_dir = artifact_root / "raw" / "regime_context"
    rows.extend(_taiex_total_index_rows(
        artifact_root,
        run_id=run_id,
        generated_at=generated_at,
        start_date=start_date,
        end_date=end_date,
    ))

    official_twse = _read_parquet(regime_dir / "official_twse_index.parquet")
    if not official_twse.is_empty():
        rows.extend(_market_index_rows_from_frame(
            official_twse,
            run_id=run_id,
            generated_at=generated_at,
            artifact_root=artifact_root,
            lane="regime_context",
            source="twse.mi_5mins_hist.official",
            default_symbol="TWII",
            default_name="\u767c\u884c\u91cf\u52a0\u6b0a\u80a1\u50f9\u6307\u6578",
            start_date=start_date,
            end_date=end_date,
        ))

    market_ind = _read_parquet(regime_dir / "tw_stock_market_ind.parquet")
    if not market_ind.is_empty():
        rows.extend(_market_index_rows_from_frame(
            market_ind,
            run_id=run_id,
            generated_at=generated_at,
            artifact_root=artifact_root,
            lane="regime_context",
            source="finlab.etl.finlab_tw_stock_market_ind",
            default_symbol="TWII",
            start_date=start_date,
            end_date=end_date,
        ))

    official_tpex = _read_parquet(regime_dir / "official_tpex_index.parquet")
    if not official_tpex.is_empty():
        rows.extend(_market_index_rows_from_frame(
            official_tpex,
            run_id=run_id,
            generated_at=generated_at,
            artifact_root=artifact_root,
            lane="regime_context",
            source="tpex.openapi.tpex_index",
            default_symbol="TWOII",
            default_name="\u4e0a\u6ac3\u6307\u6578",
            start_date=start_date,
            end_date=end_date,
        ))

    benchmark = _read_parquet(regime_dir / "benchmark_twii_return_index.parquet")
    if not benchmark.is_empty():
        benchmark_rows = _market_index_rows_from_frame(
            benchmark,
            run_id=run_id,
            generated_at=generated_at,
            artifact_root=artifact_root,
            lane="regime_context",
            source="finlab.benchmark_return",
            default_symbol="TWII_RETURN",
            default_name="\u767c\u884c\u91cf\u52a0\u6b0a\u5831\u916c\u6307\u6578",
            start_date=start_date,
            end_date=end_date,
        )
        for row in benchmark_rows:
            if row["symbol"] == "TWII":
                row["symbol"] = "TWII_RETURN"
            rows.append(row)

    def source_priority(row: dict[str, Any]) -> int:
        source = str(row.get("source") or "")
        if source == "finlab.taiex_total_index":
            return 0
        if source.startswith("finlab."):
            return 1
        return 2

    deduped: dict[tuple[str, str], dict[str, Any]] = {}
    for row in rows:
        key = (row["symbol"], row["date"])
        existing = deduped.get(key)
        if existing is None or source_priority(row) < source_priority(existing):
            deduped[key] = row
    output = list(deduped.values())
    return output[:limit] if limit and limit > 0 else output


def _wide_or_table_values(
    frame: pl.DataFrame,
    *,
    value_field: str,
    start_date: str | None,
    end_date: str | None,
) -> list[dict[str, Any]]:
    frame = _filter_dates(frame, start_date=start_date, end_date=end_date) if "date" in frame.columns else frame
    if frame.is_empty():
        return []
    rows: list[dict[str, Any]] = []
    value_candidates = [value_field, "value", "close", "ratio", "\u6536\u76e4", "\u6307\u6578"]
    table_like = _table_has_any(frame, value_candidates) and len(frame.columns) > 2
    if table_like:
        for row in _rows(frame):
            date = _date_value(row)
            if not date:
                continue
            category = _clean_text(_first_row_value(row, ["symbol", "stock_id", "contract", "code", "name", "category"])) or "market"
            rows.append({
                "date": date,
                "category": category,
                value_field: _first_row_value(row, value_candidates),
                "raw": row,
            })
        return rows

    date_columns = {"date", "trading_date", "data_date", "__index_level_0__"}
    for row in _rows(frame):
        date = _date_value(row)
        if not date:
            continue
        for column, value in row.items():
            if str(column).strip() in date_columns:
                continue
            rows.append({
                "date": date,
                "category": str(column),
                value_field: value,
                "raw": row,
            })
    return rows


def _futures_symbol(category: Any, contract_month: Any = None) -> str:
    text = f"{category or ''} {contract_month or ''}".strip()
    upper = text.upper()
    if "MTX" in upper or "撠?" in text:
        return "MTX"
    if upper.startswith("TX") or "TXF" in upper or "?箄" in text or "?啗" in text:
        return "TXF"
    return ""


def build_futures_rows(
    artifact_root: Path,
    *,
    run_id: str,
    generated_at: str,
    start_date: str | None,
    end_date: str | None,
    limit: int | None = None,
) -> list[dict[str, Any]]:
    lane = "regime_context"
    lane_dir = artifact_root / "raw" / lane
    field_map = {
        "contract_month": "futures_contract_month",
        "open": "futures_open",
        "high": "futures_high",
        "low": "futures_low",
        "close": "futures_close",
        "change": "futures_change",
        "change_pct": "futures_change_pct",
        "volume": "futures_volume",
        "open_interest": "futures_open_interest",
    }
    keyed: dict[tuple[str, str], dict[str, Any]] = {}
    for output_field, filename in field_map.items():
        frame = _read_parquet(lane_dir / f"{filename}.parquet")
        if frame.is_empty():
            continue
        for item in _wide_or_table_values(frame, value_field=output_field, start_date=start_date, end_date=end_date):
            key = (item["date"], item["category"])
            bucket = keyed.setdefault(key, {"date": item["date"], "category": item["category"]})
            bucket[output_field] = item.get(output_field)

    lineage = _lineage(run_id, lane, list(field_map.values()), artifact_root)
    rows: list[dict[str, Any]] = []
    for item in keyed.values():
        symbol = _futures_symbol(item.get("category"), item.get("contract_month"))
        if not symbol:
            continue
        category = str(item.get("category") or "")
        session = "night" if ("\u76e4\u5f8c" in category or "NIGHT" in category.upper()) else "day"
        rows.append({
            "symbol": symbol,
            "date": item["date"],
            "contract_month": _clean_text(item.get("contract_month")) or _clean_text(item.get("category")),
            "session": session,
            "open": _coerce_number(item.get("open")),
            "high": _coerce_number(item.get("high")),
            "low": _coerce_number(item.get("low")),
            "close": _coerce_number(item.get("close")),
            "change": _coerce_number(item.get("change")),
            "change_pct": _coerce_number(item.get("change_pct")),
            "volume": _coerce_number(item.get("volume")),
            "open_interest": _coerce_number(item.get("open_interest")),
            "source": "finlab.futures_price",
            "lineage_json": lineage,
            "as_of_date": generated_at[:10],
        })

    rows = [row for row in rows if row["close"] is not None]
    rows.sort(key=lambda row: (row["date"], row["symbol"], str(row.get("contract_month") or "")))
    deduped: dict[tuple[str, str, str, str], dict[str, Any]] = {}
    for row in rows:
        deduped[(row["date"], row["symbol"], row["session"], row["source"])] = row
    output = list(deduped.values())
    return output[:limit] if limit and limit > 0 else output


def _context_rows_from_frame(
    frame: pl.DataFrame,
    *,
    run_id: str,
    generated_at: str,
    artifact_root: Path,
    lane: str,
    dataset: str,
    source: str,
    field_alias: str | None,
    start_date: str | None,
    end_date: str | None,
) -> list[dict[str, Any]]:
    frame = _filter_dates(frame, start_date=start_date, end_date=end_date) if "date" in frame.columns else frame
    if frame.is_empty():
        return []
    lineage = _lineage(run_id, lane, list(frame.columns), artifact_root)
    rows: list[dict[str, Any]] = []
    date_columns = {"date", "trading_date", "data_date", "__index_level_0__"}
    category_columns = {"symbol", "stock_id", "contract", "category", "name", "code", "\u5951\u7d04"}
    category_column_order = ["symbol", "stock_id", "contract", "category", "name"]
    expiry_columns = {"expiry", "contract_month", "month", "settlement_month", "\u5951\u7d04\u6708\u4efd", "\u5230\u671f\u6708\u4efd(\u9031\u5225)"}
    option_type_columns = {"option_type", "call_put", "cp", "\u9078\u64c7\u6b0a\u985e\u578b", "\u8cb7\u8ce3\u6b0a"}
    large_trader_datasets = {"tw_taifex_futures_large_trader", "tw_taifex_option_large_trader"}
    table_like = len([col for col in frame.columns if col not in date_columns]) > 2 and _table_has_any(frame, category_columns | {"value", "ratio", "close"})

    for raw in _rows(frame):
        date = _date_value(raw)
        if not date:
            continue
        if table_like:
            category = _clean_text(_first_row_value(raw, category_column_order)) or "market"
            metadata_columns = {name.lower() for name in category_columns} | {name.lower() for name in date_columns}
            if dataset in large_trader_datasets:
                if dataset == "tw_taifex_option_large_trader":
                    option_type = _clean_text(_first_row_value(raw, option_type_columns))
                    if option_type:
                        category = f"{category} / {option_type}"
                    metadata_columns.update(name.lower() for name in option_type_columns)
                expiry = _clean_text(_first_row_value(raw, expiry_columns))
                if expiry:
                    category = f"{category} / {expiry}"
                metadata_columns.update(name.lower() for name in expiry_columns)
                metadata_columns.add("key_date")
            for column, value in raw.items():
                col = str(column).strip()
                if col.lower() in metadata_columns:
                    continue
                num = _coerce_number(value)
                text_value = None if num is not None else _clean_text(value)
                if num is None and text_value is None:
                    continue
                rows.append({
                    "date": date,
                    "dataset": dataset,
                    "field": field_alias or col,
                    "category": category,
                    "value": num,
                    "text_value": text_value,
                    "source": source,
                    "lineage_json": lineage,
                    "as_of_date": generated_at[:10],
                })
            continue

        value_columns = [col for col in raw.keys() if str(col).strip() not in date_columns]
        single_value = len(value_columns) == 1
        for column in value_columns:
            value = raw.get(column)
            num = _coerce_number(value)
            text_value = None if num is not None else _clean_text(value)
            if num is None and text_value is None:
                continue
            rows.append({
                "date": date,
                "dataset": dataset,
                "field": field_alias or str(column),
                "category": "market" if single_value else str(column),
                "value": num,
                "text_value": text_value,
                "source": source,
                "lineage_json": lineage,
                "as_of_date": generated_at[:10],
            })
    return rows


REGIME_CONTEXT_DEFAULT_FLOOR_DATASET = "canonical_regime_context_daily:released_floor"
REGIME_CONTEXT_BI_FLOOR_DATASET = "canonical_regime_context_tw_business_indicators:released_floor"


def filter_regime_context_rows_by_released_floors(
    rows: list[dict[str, Any]],
    *,
    default_floor: str | None = None,
    tw_business_indicators_floor: str | None = None,
) -> list[dict[str, Any]]:
    """F1 (Card #631 PR-1): clamp canonical_regime_context_daily rows to their MK-6a
    released-date floors before D1 upsert so 370d tw_business_indicators lookbacks never
    hit market/0019 BEFORE INSERT floor triggers (W-2 250-session floor preserved)."""
    default_cutoff = str(default_floor or "").strip()
    bi_cutoff = str(tw_business_indicators_floor or "").strip()
    if len(default_cutoff) != 10:
        default_cutoff = ""
    if len(bi_cutoff) != 10:
        bi_cutoff = ""
    if not default_cutoff and not bi_cutoff:
        return rows
    kept: list[dict[str, Any]] = []
    for row in rows:
        row_date = str(row.get("date") or "").strip()
        if row.get("dataset") == "tw_business_indicators":
            if bi_cutoff and row_date < bi_cutoff:
                continue
        else:
            if default_cutoff and row_date < default_cutoff:
                continue
        kept.append(row)
    return kept


def build_regime_context_rows(
    artifact_root: Path,
    *,
    run_id: str,
    generated_at: str,
    start_date: str | None,
    end_date: str | None,
    limit: int | None = None,
    regime_context_floors: dict[str, str | None] | None = None,
) -> list[dict[str, Any]]:
    specs = [
        ("regime_context", "tw_business_indicators", "business_signal_score", "finlab.tw_business_indicators", "business_signal_score", 370),
        ("regime_context", "tw_option_put_call_ratio", None, "finlab.tw_option_put_call_ratio", "tw_option_put_call_ratio", None),
        ("regime_context", "tw_taifex_futures_large_trader", None, "finlab.tw_taifex_futures_large_trader", "tw_taifex_futures_large_trader", None),
        ("regime_context", "tw_taifex_option_large_trader", None, "finlab.tw_taifex_option_large_trader", "tw_taifex_option_large_trader", None),
        ("regime_context", "futures_institutional_investors_trading_summary", "futures_inst_long_trade_lots", "finlab.futures_institutional_investors_trading_summary", "futures_inst_long_trade_lots", None),
        ("regime_context", "futures_institutional_investors_trading_summary", "futures_inst_short_trade_lots", "finlab.futures_institutional_investors_trading_summary", "futures_inst_short_trade_lots", None),
        ("regime_context", "futures_institutional_investors_trading_summary", "futures_inst_net_trade_lots", "finlab.futures_institutional_investors_trading_summary", "futures_inst_net_trade_lots", None),
        ("regime_context", "futures_institutional_investors_trading_summary", "futures_inst_long_oi_lots", "finlab.futures_institutional_investors_trading_summary", "futures_inst_long_oi_lots", None),
        ("regime_context", "futures_institutional_investors_trading_summary", "futures_inst_short_oi_lots", "finlab.futures_institutional_investors_trading_summary", "futures_inst_short_oi_lots", None),
        ("regime_context", "futures_institutional_investors_trading_summary", "futures_inst_net_oi_lots", "finlab.futures_institutional_investors_trading_summary", "futures_inst_net_oi_lots", None),
        ("regime_context", "futures_institutional_investors_trading_summary", "futures_inst_long_trade_amount_k", "finlab.futures_institutional_investors_trading_summary", "futures_inst_long_trade_amount_k", None),
        ("regime_context", "futures_institutional_investors_trading_summary", "futures_inst_short_trade_amount_k", "finlab.futures_institutional_investors_trading_summary", "futures_inst_short_trade_amount_k", None),
        ("regime_context", "futures_institutional_investors_trading_summary", "futures_inst_net_trade_amount_k", "finlab.futures_institutional_investors_trading_summary", "futures_inst_net_trade_amount_k", None),
        ("regime_context", "futures_institutional_investors_trading_summary", "futures_inst_long_oi_amount_k", "finlab.futures_institutional_investors_trading_summary", "futures_inst_long_oi_amount_k", None),
        ("regime_context", "futures_institutional_investors_trading_summary", "futures_inst_short_oi_amount_k", "finlab.futures_institutional_investors_trading_summary", "futures_inst_short_oi_amount_k", None),
        ("regime_context", "futures_institutional_investors_trading_summary", "futures_inst_net_oi_amount_k", "finlab.futures_institutional_investors_trading_summary", "futures_inst_net_oi_amount_k", None),
        ("global_context", "world_index", "world_close", "finlab.world_index", "world_close", None),
        ("global_context", "world_index", "world_adj_close", "finlab.world_index", "world_adj_close", None),
    ]
    rows: list[dict[str, Any]] = []
    for lane, dataset, field_alias, source, filename, lookback_days in specs:
        frame = _read_parquet(artifact_root / "raw" / lane / f"{filename}.parquet")
        if frame.is_empty():
            continue
        context_start_date = _shift_start_date(start_date, lookback_days)
        rows.extend(_context_rows_from_frame(
            frame,
            run_id=run_id,
            generated_at=generated_at,
            artifact_root=artifact_root,
            lane=lane,
            dataset=dataset,
            source=source,
            field_alias=field_alias,
            start_date=context_start_date,
            end_date=end_date,
        ))

    scope = {dataset: [part.casefold() for part in parts] for dataset, parts in regime_context_d1_category_scope().items()}
    rows = [
        row for row in rows
        if row["dataset"] not in scope or any(part in row["category"].casefold() for part in scope[row["dataset"]])
    ]
    deduped: dict[tuple[str, str, str, str, str], dict[str, Any]] = {}
    for row in rows:
        deduped[(row["date"], row["dataset"], row["field"], row["category"], row["source"])] = row
    output = list(deduped.values())
    if regime_context_floors:
        output = filter_regime_context_rows_by_released_floors(
            output,
            default_floor=(
                regime_context_floors.get(REGIME_CONTEXT_DEFAULT_FLOOR_DATASET)
                or regime_context_floors.get("canonical_regime_context_daily")
            ),
            tw_business_indicators_floor=(
                regime_context_floors.get(REGIME_CONTEXT_BI_FLOOR_DATASET)
                or regime_context_floors.get("canonical_regime_context_tw_business_indicators")
            ),
        )
    return output[:limit] if limit and limit > 0 else output


def _market_summary_number(row: dict[str, Any], names: Iterable[str]) -> float | None:
    match = _first_row_match(row, names)
    if not match:
        return None
    key, value = match
    parsed = _coerce_number(value)
    if parsed is None:
        return None
    if "\u5f35" in key or "\u53e3" in key:
        return parsed * 1000
    return parsed


def _market_summary_segment(value: Any) -> str:
    text = str(value or "").strip().upper()
    if not text:
        return "ALL"
    if text in {"ALL", "MARKET", "TOTAL"} or "\u5168\u9ad4" in text or "\u5408\u8a08" in text:
        return "ALL"
    if text in {"TWSE", "LISTED"} or "\u4e0a\u5e02" in text:
        return "LISTED"
    if text in {"TPEX", "OTC"} or "\u4e0a\u6ac3" in text:
        return "OTC"
    if "\u8208\u6ac3" in text or "EMERGING" in text:
        return "EMERGING"
    return text


def _market_summary_field(value: Any, *, kind: str) -> str | None:
    text = str(value or "").strip()
    if not text:
        return None
    if "\u878d\u8cc7" in text and ("\u91d1\u984d" in text or "\u9918\u984d" in text):
        return "margin_value"
    if "\u878d\u8cc7" in text:
        return "margin_units"
    if "\u878d\u5238" in text:
        return "short_units"
    if kind == "breadth" and ("\u6f32\u8dcc" in text or "\u5bb6\u6578" in text):
        return "breadth"
    return None


def _market_summary_amount_row(
    raw: dict[str, Any],
    *,
    generated_at: str,
    source: str,
    lineage: str,
) -> dict[str, Any] | None:
    date = _date_value(raw)
    if not date:
        return None
    segment = _market_summary_segment(_first_row_value(raw, ["market_segment", "segment", "market", "\u5e02\u5834"]))
    row = {
        "date": date,
        "market_segment": segment,
        "advance_count": _market_summary_number(raw, ["advance_count", "advance", "rising", "up", "\u4e0a\u6f32"]),
        "unchanged_count": _market_summary_number(raw, ["unchanged_count", "unchanged", "flat", "\u5e73\u76e4"]),
        "decline_count": _market_summary_number(raw, ["decline_count", "decline", "falling", "down", "\u4e0b\u8dcc"]),
        "total_volume": _market_summary_number(raw, ["total_volume", "market_volume", "volume", "\u6210\u4ea4\u91cf"]),
        "total_value": _market_summary_number(raw, ["total_value", "market_value", "amount", "value", "\u6210\u4ea4\u503c", "\u6210\u4ea4\u91d1\u984d"]),
        "margin_buy_units": _market_summary_number(raw, ["margin_buy_units", "margin_buy"]),
        "margin_sell_units": _market_summary_number(raw, ["margin_sell_units", "margin_sell"]),
        "margin_return_units": _market_summary_number(raw, ["margin_return_units", "margin_return", "cash_redemption"]),
        "margin_balance_units": _market_summary_number(raw, ["margin_balance_units", "margin_balance", "margin_today_balance_units"]),
        "margin_buy_value": _market_summary_number(raw, ["margin_buy_value", "margin_buy_amount"]),
        "margin_sell_value": _market_summary_number(raw, ["margin_sell_value", "margin_sell_amount"]),
        "margin_return_value": _market_summary_number(raw, ["margin_return_value", "margin_return_amount"]),
        "margin_balance_value": _market_summary_number(raw, ["margin_balance_value", "margin_balance_amount", "margin_today_balance_value"]),
        "margin_balance_change_pct": _market_summary_number(raw, ["margin_balance_change_pct", "margin_change_pct"]),
        "short_buy_units": _market_summary_number(raw, ["short_buy_units", "short_buy"]),
        "short_sell_units": _market_summary_number(raw, ["short_sell_units", "short_sell"]),
        "short_return_units": _market_summary_number(raw, ["short_return_units", "short_return", "short_cover"]),
        "short_balance_units": _market_summary_number(raw, ["short_balance_units", "short_balance", "short_today_balance_units"]),
        "short_balance_change_pct": _market_summary_number(raw, ["short_balance_change_pct", "short_change_pct"]),
        "source": source,
        "lineage_json": lineage,
        "as_of_date": generated_at[:10],
    }
    if all(row.get(key) is None for key in row.keys() - {"date", "market_segment", "source", "lineage_json", "as_of_date"}):
        return None
    return row


def _market_summary_rows_from_item_table(
    frame: pl.DataFrame,
    *,
    generated_at: str,
    source: str,
    lineage: str,
    start_date: str | None,
    end_date: str | None,
) -> list[dict[str, Any]]:
    frame = _filter_dates(frame, start_date=start_date, end_date=end_date) if "date" in frame.columns else frame
    if frame.is_empty():
        return []
    buckets: dict[tuple[str, str], dict[str, Any]] = {}
    for raw in _rows(frame):
        date = _date_value(raw)
        if not date:
            continue
        segment = _market_summary_segment(_first_row_value(raw, ["market_segment", "segment", "market", "\u5e02\u5834"]))
        field = _market_summary_field(_first_row_value(raw, ["item", "name", "category"]), kind="credit")
        if not field:
            continue
        bucket = buckets.setdefault((date, segment), {
            "date": date,
            "market_segment": segment,
            "advance_count": None,
            "unchanged_count": None,
            "decline_count": None,
            "total_volume": None,
            "total_value": None,
            "margin_buy_units": None,
            "margin_sell_units": None,
            "margin_return_units": None,
            "margin_balance_units": None,
            "margin_buy_value": None,
            "margin_sell_value": None,
            "margin_return_value": None,
            "margin_balance_value": None,
            "margin_balance_change_pct": None,
            "short_buy_units": None,
            "short_sell_units": None,
            "short_return_units": None,
            "short_balance_units": None,
            "short_balance_change_pct": None,
            "source": source,
            "lineage_json": lineage,
            "as_of_date": generated_at[:10],
        })
        multiplier = 1000 if field == "margin_value" else 1
        buy = _market_summary_number(raw, ["buy", "buy_amount", "\u8cb7\u9032"])
        sell = _market_summary_number(raw, ["sell", "sell_amount", "\u8ce3\u51fa"])
        returned = _market_summary_number(raw, ["return", "return_amount", "\u73fe\u91d1(\u5238)\u511f\u9084", "\u511f\u9084"])
        today = _market_summary_number(raw, ["today_balance", "balance", "\u4eca\u65e5\u9918\u984d"])
        if field == "margin_value":
            bucket["margin_buy_value"] = None if buy is None else buy * multiplier
            bucket["margin_sell_value"] = None if sell is None else sell * multiplier
            bucket["margin_return_value"] = None if returned is None else returned * multiplier
            bucket["margin_balance_value"] = None if today is None else today * multiplier
        elif field == "margin_units":
            bucket["margin_buy_units"] = buy
            bucket["margin_sell_units"] = sell
            bucket["margin_return_units"] = returned
            bucket["margin_balance_units"] = today
        elif field == "short_units":
            bucket["short_buy_units"] = buy
            bucket["short_sell_units"] = sell
            bucket["short_return_units"] = returned
            bucket["short_balance_units"] = today
    return list(buckets.values())


def build_market_summary_rows(
    artifact_root: Path,
    *,
    run_id: str,
    generated_at: str,
    start_date: str | None,
    end_date: str | None,
    limit: int | None = None,
) -> list[dict[str, Any]]:
    specs = [
        ("market_summary", "market_summary_daily", "finlab.market_summary"),
        ("market_summary", "market_breadth_summary", "finlab.market_breadth"),
        ("market_summary", "twse_margin_trading_summary", "twse.mi_margn.official"),
        ("market_summary", "tpex_margin_trading_summary", "tpex.margin_balance.official"),
    ]
    rows: list[dict[str, Any]] = []
    for lane, filename, source in specs:
        frame = _read_parquet(artifact_root / "raw" / lane / f"{filename}.parquet")
        if frame.is_empty():
            continue
        frame = _filter_dates(frame, start_date=start_date, end_date=end_date) if "date" in frame.columns else frame
        lineage = _lineage(run_id, lane, list(frame.columns), artifact_root)
        direct_rows = [
            row
            for raw in _rows(frame)
            if (row := _market_summary_amount_row(raw, generated_at=generated_at, source=source, lineage=lineage)) is not None
        ]
        rows.extend(direct_rows)
        if not direct_rows:
            rows.extend(_market_summary_rows_from_item_table(
                frame,
                generated_at=generated_at,
                source=source,
                lineage=lineage,
                start_date=start_date,
                end_date=end_date,
            ))

    merged: dict[tuple[str, str], dict[str, Any]] = {}
    for row in rows:
        key = (row["date"], row["market_segment"])
        existing = merged.setdefault(key, {**row})
        if existing is row:
            continue
        for field, value in row.items():
            if field in {"date", "market_segment"}:
                continue
            if value is None:
                continue
            if field == "source":
                current = str(existing.get("source") or "")
                incoming = str(value)
                if incoming and incoming not in current.split(";"):
                    existing["source"] = ";".join(part for part in [current, incoming] if part)
                continue
            if field == "lineage_json":
                current = str(existing.get("lineage_json") or "")
                incoming = str(value)
                if incoming and incoming != current:
                    existing["lineage_json"] = _json({
                        "schema_version": SCHEMA_VERSION,
                        "dataset_lane": "market_summary",
                        "sources": [part for part in [current, incoming] if part],
                    })
                continue
            if existing.get(field) is None or (field in {"source", "lineage_json"} and row["source"].startswith("finlab.")):
                existing[field] = value
    output = list(merged.values())
    output.sort(key=lambda row: (row["date"], row["market_segment"]))
    return output[:limit] if limit and limit > 0 else output


def build_emerging_broker_rows(
    artifact_root: Path,
    *,
    run_id: str,
    generated_at: str,
    start_date: str | None,
    end_date: str | None,
    limit: int | None = None,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    lane = "emerging_chip_diversity"
    broker = _read_parquet(artifact_root / "raw" / lane / "rotc_broker_daily.parquet")
    if broker.is_empty():
        return [], []
    broker = _filter_dates(broker, start_date=start_date, end_date=end_date)
    if broker.is_empty():
        return [], []

    close = _wide_field_to_long(
        artifact_root / "raw" / "emerging_price_diversity" / "close.parquet",
        "close",
        start_date=start_date,
        end_date=end_date,
    )
    net_source = "dominant_net_shares" if "dominant_net_shares" in broker.columns else "buy_sell_net"
    gross_source = "gross_imbalance_shares" if "gross_imbalance_shares" in broker.columns else None
    broker = broker.with_columns(
        pl.col("stock_id").map_elements(normalize_symbol, return_dtype=pl.Utf8).alias("stock_id"),
        _date_expr("date").alias("date"),
        pl.col("buy_shares").cast(pl.Float64, strict=False),
        pl.col("sell_shares").cast(pl.Float64, strict=False),
        pl.col(net_source).cast(pl.Float64, strict=False).alias("net_shares"),
        pl.col(net_source).cast(pl.Float64, strict=False).alias("dominant_net_shares"),
        (
            pl.col(gross_source).cast(pl.Float64, strict=False)
            if gross_source
            else (pl.col("buy_shares").cast(pl.Float64, strict=False).fill_null(0) + pl.col("sell_shares").cast(pl.Float64, strict=False).fill_null(0))
        ).alias("gross_imbalance_shares"),
        pl.col("broker_count").cast(pl.Int64, strict=False),
    )
    if not close.is_empty():
        broker = broker.join(close.select(["stock_id", "date", "close"]), on=["stock_id", "date"], how="left")
    else:
        broker = broker.with_columns(pl.lit(None).cast(pl.Float64).alias("close"))
    lineage = _lineage(
        run_id,
        lane,
        ["buy_shares", "sell_shares", "net_shares", "dominant_net_shares", "gross_imbalance_shares", "broker_count"],
        artifact_root,
    )
    broker = broker.with_columns(
        (pl.col("net_shares") * pl.col("close")).alias("estimated_amount"),
        (
            pl.col("net_shares").abs()
            / (pl.col("buy_shares").fill_null(0).abs() + pl.col("sell_shares").fill_null(0).abs()).clip(1, None)
        ).alias("concentration"),
        pl.lit("EMERGING").alias("market_segment"),
        pl.lit("finlab.rotc_broker_transactions").alias("source"),
        pl.lit(lineage).alias("lineage_json"),
        pl.lit(generated_at[:10]).alias("as_of_date"),
    )

    broker_flow = broker.select([
        "stock_id",
        "date",
        "market_segment",
        "buy_shares",
        "sell_shares",
        "net_shares",
        "dominant_net_shares",
        "gross_imbalance_shares",
        "estimated_amount",
        "broker_count",
        "concentration",
        "source",
        "lineage_json",
        "as_of_date",
    ])
    chip = broker.with_columns(
        pl.lit(None).cast(pl.Float64).alias("foreign_net"),
        pl.lit(None).cast(pl.Float64).alias("trust_net"),
        pl.col("net_shares").alias("dealer_net"),
        pl.lit(None).cast(pl.Float64).alias("margin_balance"),
        pl.lit(None).cast(pl.Float64).alias("short_balance"),
    ).select([
        "stock_id",
        "date",
        "market_segment",
        "foreign_net",
        "trust_net",
        "dealer_net",
        "margin_balance",
        "short_balance",
        "source",
        "lineage_json",
        "as_of_date",
    ])
    return _rows(chip, limit), _rows(broker_flow, limit)


def build_listed_broker_flow_rows(
    artifact_root: Path,
    *,
    run_id: str,
    generated_at: str,
    start_date: str | None,
    end_date: str | None,
    limit: int | None = None,
) -> list[dict[str, Any]]:
    lane = "broker_flow_diversity"
    broker = _read_parquet(artifact_root / "raw" / lane / "broker_daily.parquet")
    if broker.is_empty():
        return []
    broker = _filter_dates(broker, start_date=start_date, end_date=end_date)
    if broker.is_empty():
        return []

    close = _wide_field_to_long(
        artifact_root / "raw" / "daily_price" / "close.parquet",
        "close",
        start_date=start_date,
        end_date=end_date,
    )
    net_source = "dominant_net_shares" if "dominant_net_shares" in broker.columns else "buy_sell_net"
    gross_source = "gross_imbalance_shares" if "gross_imbalance_shares" in broker.columns else None
    broker = broker.with_columns(
        pl.col("stock_id").map_elements(normalize_symbol, return_dtype=pl.Utf8).alias("stock_id"),
        _date_expr("date").alias("date"),
        pl.col("buy_shares").cast(pl.Float64, strict=False),
        pl.col("sell_shares").cast(pl.Float64, strict=False),
        pl.col(net_source).cast(pl.Float64, strict=False).alias("net_shares"),
        pl.col(net_source).cast(pl.Float64, strict=False).alias("dominant_net_shares"),
        (
            pl.col(gross_source).cast(pl.Float64, strict=False)
            if gross_source
            else (pl.col("buy_shares").cast(pl.Float64, strict=False).fill_null(0) + pl.col("sell_shares").cast(pl.Float64, strict=False).fill_null(0))
        ).alias("gross_imbalance_shares"),
        pl.col("broker_count").cast(pl.Int64, strict=False),
    )
    if not close.is_empty():
        broker = broker.join(close.select(["stock_id", "date", "close"]), on=["stock_id", "date"], how="left")
    else:
        broker = broker.with_columns(pl.lit(None).cast(pl.Float64).alias("close"))
    lineage = _lineage(
        run_id,
        lane,
        ["buy_shares", "sell_shares", "net_shares", "dominant_net_shares", "gross_imbalance_shares", "broker_count"],
        artifact_root,
    )
    broker = broker.with_columns(
        (pl.col("net_shares") * pl.col("close") * pl.lit(1000.0)).alias("estimated_amount"),
        (
            pl.col("net_shares").abs()
            / (pl.col("buy_shares").fill_null(0).abs() + pl.col("sell_shares").fill_null(0).abs()).clip(1, None)
        ).alias("concentration"),
        pl.lit("LISTED_OTC").alias("market_segment"),
        pl.lit("finlab.broker_transactions").alias("source"),
        pl.lit(lineage).alias("lineage_json"),
        pl.lit(generated_at[:10]).alias("as_of_date"),
    ).select([
        "stock_id",
        "date",
        "market_segment",
        "buy_shares",
        "sell_shares",
        "net_shares",
        "dominant_net_shares",
        "gross_imbalance_shares",
        "estimated_amount",
        "broker_count",
        "concentration",
        "source",
        "lineage_json",
        "as_of_date",
    ])
    return _rows(broker, limit)


def build_broker_rank_rows(
    artifact_root: Path,
    *,
    run_id: str,
    generated_at: str,
    lane: str,
    filename: str,
    market_segment: str,
    source: str,
    start_date: str | None,
    end_date: str | None,
    limit: int | None = None,
) -> list[dict[str, Any]]:
    rank = _read_parquet(artifact_root / "raw" / lane / filename)
    if rank.is_empty():
        return []
    rank = _filter_dates(rank, start_date=start_date, end_date=end_date)
    if rank.is_empty():
        return []

    broker_name_expr = (
        pl.col("broker_name").cast(pl.Utf8, strict=False)
        if "broker_name" in rank.columns
        else pl.lit(None).cast(pl.Utf8)
    )
    lineage = _lineage(
        run_id,
        lane,
        ["rank_side", "rank_no", "broker_code", "broker_name", "buy_lots", "sell_lots", "net_lots"],
        artifact_root,
    )
    rank = rank.with_columns(
        pl.col("stock_id").map_elements(normalize_symbol, return_dtype=pl.Utf8).alias("stock_id"),
        _date_expr("date").alias("date"),
        pl.col("rank_side").cast(pl.Utf8).str.to_lowercase(),
        pl.col("rank_no").cast(pl.Int64, strict=False),
        pl.col("broker_code").cast(pl.Utf8, strict=False),
        broker_name_expr.alias("broker_name"),
        pl.col("buy_lots").cast(pl.Float64, strict=False),
        pl.col("sell_lots").cast(pl.Float64, strict=False),
        pl.col("net_lots").cast(pl.Float64, strict=False),
        pl.lit(market_segment).alias("market_segment"),
        pl.lit(source).alias("source"),
        pl.lit(lineage).alias("lineage_json"),
        pl.lit(generated_at[:10]).alias("as_of_date"),
    ).filter(
        pl.col("stock_id").is_not_null()
        & (pl.col("stock_id") != "")
        & pl.col("rank_side").is_in(["buy", "sell"])
        & pl.col("rank_no").is_between(1, 3)
    ).select([
        "stock_id",
        "date",
        "market_segment",
        "rank_side",
        "rank_no",
        "broker_code",
        "broker_name",
        "buy_lots",
        "sell_lots",
        "net_lots",
        "source",
        "lineage_json",
        "as_of_date",
    ])
    return _rows(rank, limit)


def build_revenue_rows(
    artifact_root: Path,
    *,
    run_id: str,
    generated_at: str,
    lane: str,
    market_segment: str,
    source: str,
    start_date: str | None,
    end_date: str | None,
    limit: int | None = None,
) -> list[dict[str, Any]]:
    fields = [
        "revenue",
        "previous_month_revenue",
        "last_year_month_revenue",
        "mom",
        "yoy",
        "cumulative_revenue",
        "last_year_cumulative_revenue",
        "previous_comparison_pct",
    ]
    df = _join_wide_fields(artifact_root / "raw" / lane, fields, start_date=start_date, end_date=end_date)
    if df.is_empty():
        return []
    missing_fields = [field for field in fields if field not in df.columns]
    if missing_fields:
        df = df.with_columns([pl.lit(None, dtype=pl.Float64).alias(field) for field in missing_fields])
    lineage = _lineage(run_id, lane, fields, artifact_root)
    df = df.with_columns(
        pl.col("date").alias("revenue_month"),
        pl.lit(market_segment).alias("market_segment"),
        pl.lit(source).alias("source"),
        pl.lit(lineage).alias("lineage_json"),
        pl.lit(generated_at[:10]).alias("as_of_date"),
    ).select([
        "stock_id",
        "revenue_month",
        "market_segment",
        "revenue",
        "previous_month_revenue",
        "last_year_month_revenue",
        "mom",
        "yoy",
        "cumulative_revenue",
        "last_year_cumulative_revenue",
        "previous_comparison_pct",
        "source",
        "lineage_json",
        "as_of_date",
    ])
    rows = _rows(df, limit)
    for row in rows:
        revision_payload = {
            field: row.get(field)
            for field in fields
        }
        row["source_as_of_date"] = row.get("as_of_date")
        row["knowledge_time"] = generated_at
        row["observation_run_id"] = run_id
        row["payload_checksum"] = sha256_json(revision_payload)
    return rows


def build_fundamental_rows(
    artifact_root: Path,
    *,
    run_id: str,
    generated_at: str,
    start_date: str | None,
    end_date: str | None,
    limit: int | None = None,
) -> list[dict[str, Any]]:
    fields = [
        "revenue_growth_yoy",
        "gross_margin",
        "operating_margin",
        "roe",
        "eps",
        "debt_ratio",
        "current_ratio",
        "operating_cash_flow",
        "roa",
        "roa_comprehensive",
        "roe_comprehensive",
        "ebitda",
        "free_cash_flow",
        "ebitda_margin",
        "pretax_margin",
        "net_margin",
        "non_operating_income_revenue_ratio",
        "berry_ratio",
        "operating_expense_ratio",
        "sales_expense_ratio",
        "admin_expense_ratio",
        "rd_expense_ratio",
        "cash_flow_ratio",
        "tax_rate",
        "sales_per_share",
        "operating_income_per_share",
        "comprehensive_income_per_share",
        "liabilities_to_equity",
        "equity_to_assets",
        "gross_margin_growth",
        "operating_income_growth",
        "pretax_income_growth",
        "net_income_growth",
        "recurring_income_growth",
        "total_assets_growth",
        "equity_growth",
        "quick_ratio",
        "interest_expense_ratio",
        "total_asset_turnover",
        "receivables_turnover",
        "inventory_turnover",
        "fixed_asset_turnover",
        "equity_turnover",
        "revenue",
        "operating_income",
        "net_income",
        "financial_cost",
        "operating_expenses",
        "cash_flow_per_share",
        "pretax_income_per_share",
        "property_plant_equipment",
        "working_capital",
        "current_liabilities",
        "operating_cash_flow_statement",
        "non_current_assets",
        "cash_and_cash_equivalents_increase_decrease",
        "other_payables",
        "capital_amount",
        "common_stock_capital",
        "preferred_stock_capital",
        "total_assets",
        "total_liabilities",
        "equity_parent",
    ]
    df = _join_wide_fields(
        artifact_root / "raw" / "fundamental_factor_diversity",
        fields,
        start_date=start_date,
        end_date=end_date,
    )
    if df.is_empty():
        return []
    missing_fields = [field for field in fields if field not in df.columns]
    if missing_fields:
        df = df.with_columns([pl.lit(None, dtype=pl.Float64).alias(field) for field in missing_fields])
    df = df.filter(pl.any_horizontal([
        pl.col(field).is_not_null() & ~pl.col(field).is_nan()
        for field in fields
    ]))
    if df.is_empty():
        return []

    financial_statement_amount_fields = [
        "capital_amount",
        "common_stock_capital",
        "preferred_stock_capital",
        "total_assets",
        "total_liabilities",
        "equity_parent",
        "financial_cost",
        "operating_expenses",
        "revenue",
        "operating_income",
        "net_income",
        "property_plant_equipment",
        "non_current_assets",
        "cash_and_cash_equivalents_increase_decrease",
        "other_payables",
        "current_liabilities",
        "operating_cash_flow_statement",
    ]
    df = df.with_columns([
        (pl.col(field) * 1000).alias(field)
        for field in financial_statement_amount_fields
        if field in df.columns
    ])

    lineage = _lineage(
        run_id,
        "fundamental_factor_diversity",
        fields,
        artifact_root,
        extra={"date_alignment": "finlab_deadline", "row_owner": "financial_statement"},
    )
    df = df.with_columns(
        pl.col("date").alias("period"),
        pl.col("date").alias("report_date"),
        pl.col("date").alias("available_date"),
        pl.lit(None, dtype=pl.Float64).alias("pe"),
        pl.lit(None, dtype=pl.Float64).alias("pb"),
        pl.lit(None, dtype=pl.Float64).alias("dividend_yield"),
    )
    df = df.with_columns(
        pl.lit("LISTED_OTC").alias("market_segment"),
        pl.lit("finlab.fundamental_factor_diversity").alias("source"),
        pl.lit(lineage).alias("lineage_json"),
        pl.lit(generated_at[:10]).alias("as_of_date"),
    ).select([
        "stock_id",
        "period",
        "market_segment",
        "report_date",
        "available_date",
        "revenue_growth_yoy",
        "gross_margin",
        "operating_margin",
        "roe",
        "eps",
        "pe",
        "pb",
        "dividend_yield",
        "revenue",
        "debt_ratio",
        "current_ratio",
        "operating_cash_flow",
        pl.lit(None, dtype=pl.Float64).alias("industry_quality_percentile"),
        "roa",
        "roa_comprehensive",
        "roe_comprehensive",
        "ebitda",
        "free_cash_flow",
        "ebitda_margin",
        "pretax_margin",
        "net_margin",
        "non_operating_income_revenue_ratio",
        "berry_ratio",
        "operating_expense_ratio",
        "sales_expense_ratio",
        "admin_expense_ratio",
        "rd_expense_ratio",
        "cash_flow_ratio",
        "tax_rate",
        "sales_per_share",
        "operating_income_per_share",
        "comprehensive_income_per_share",
        "liabilities_to_equity",
        "equity_to_assets",
        "gross_margin_growth",
        "operating_income_growth",
        "pretax_income_growth",
        "net_income_growth",
        "recurring_income_growth",
        "total_assets_growth",
        "equity_growth",
        "quick_ratio",
        "interest_expense_ratio",
        "total_asset_turnover",
        "receivables_turnover",
        "inventory_turnover",
        "fixed_asset_turnover",
        "equity_turnover",
        "operating_income",
        "net_income",
        "financial_cost",
        "operating_expenses",
        "cash_flow_per_share",
        "pretax_income_per_share",
        "property_plant_equipment",
        "working_capital",
        "current_liabilities",
        "operating_cash_flow_statement",
        "non_current_assets",
        "cash_and_cash_equivalents_increase_decrease",
        "other_payables",
        "capital_amount",
        "common_stock_capital",
        "preferred_stock_capital",
        "total_assets",
        "total_liabilities",
        "equity_parent",
        "source",
        "lineage_json",
        "as_of_date",
    ])
    return _rows(df, limit)


def build_valuation_rows(
    artifact_root: Path,
    *,
    run_id: str,
    generated_at: str,
    end_date: str | None,
    limit: int | None = None,
) -> list[dict[str, Any]]:
    fields = ["pe", "pb", "dividend_yield"]
    valuation_date = end_date or generated_at[:10]
    df = _join_wide_fields(
        artifact_root / "raw" / "fundamental_factor_diversity",
        fields,
        start_date=valuation_date,
        end_date=valuation_date,
    )
    if df.is_empty():
        return []
    missing_fields = [field for field in fields if field not in df.columns]
    if missing_fields:
        df = df.with_columns([pl.lit(None, dtype=pl.Float64).alias(field) for field in missing_fields])
    df = df.filter(pl.any_horizontal([
        pl.col(field).is_not_null() & ~pl.col(field).is_nan()
        for field in fields
    ]))
    if df.is_empty():
        return []
    lineage = _lineage(
        run_id,
        "fundamental_factor_diversity",
        fields,
        artifact_root,
        extra={"date_alignment": "source_observation_date", "row_owner": "daily_valuation"},
    )
    df = df.with_columns(
        pl.col("date").alias("period"),
        pl.lit("LISTED_OTC").alias("market_segment"),
        pl.col("date").alias("report_date"),
        pl.col("date").alias("available_date"),
        pl.lit("finlab.daily_valuation").alias("source"),
        pl.lit(lineage).alias("lineage_json"),
        pl.col("date").alias("as_of_date"),
    ).select([
        "stock_id",
        "period",
        "market_segment",
        "report_date",
        "available_date",
        "pe",
        "pb",
        "dividend_yield",
        "source",
        "lineage_json",
        "as_of_date",
    ])
    return _rows(df, limit)


def _parse_category_list(value: Any) -> list[str]:
    raw = str(value or "").strip()
    if not raw:
        return []
    try:
        parsed = ast.literal_eval(raw)
        if isinstance(parsed, list):
            return [str(item).strip() for item in parsed if str(item).strip()]
    except Exception:
        pass
    return [raw]


def _clean_taxonomy_tag(value: Any) -> str:
    """Normalize FinLab display bullets without changing the taxonomy meaning."""
    raw = str(value or "").replace("\ufeff", "").replace("\u200b", "").strip()
    if raw.lower() in {"nan", "none", "null", "na", "n/a"}:
        return ""
    while raw and raw[0] in {"\u25ba", "\u25b6", "\u25b8", "\u25b9", "\u2022", "\u00b7"}:
        raw = raw[1:].lstrip()
    return " ".join(raw.split())


def build_taxonomy_rows(
    artifact_root: Path,
    *,
    generated_at: str,
    limit: int | None = None,
) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    security_master = _read_parquet(artifact_root / "raw" / "security_master" / "table.parquet")
    if not security_master.is_empty():
        for row in _rows(security_master):
            symbol = normalize_symbol(row.get("stock_id") or row.get("symbol"))
            raw_category = str(row.get("category") or "").strip()
            category = _clean_taxonomy_tag(raw_category)
            if symbol and category:
                rows.append({
                    "symbol": symbol,
                    "tag": category,
                    "tag_type": "industry",
                    "source": "finlab.security_categories",
                    "weight": 1,
                    "lineage_json": _json({
                        "dataset_lane": "security_master",
                        "market": row.get("market"),
                        "raw_tag": raw_category,
                        "raw_emitted_tag": raw_category,
                        "normalized_tag": category,
                        "materialization_id": generated_at,
                    }),
                    "as_of_date": generated_at[:10],
                })

    taxonomy = _read_parquet(artifact_root / "raw" / "taxonomy_expansion" / "table.parquet")
    if not taxonomy.is_empty():
        for row in _rows(taxonomy):
            symbol = normalize_symbol(row.get("stock_id") or row.get("symbol"))
            if not symbol:
                continue
            for raw_tag in _parse_category_list(row.get("category")):
                tag = _clean_taxonomy_tag(raw_tag)
                if not tag:
                    continue
                if ":" in tag:
                    raw_parent, raw_child = [part.strip() for part in raw_tag.split(":", 1)]
                    parent, child = [_clean_taxonomy_tag(part) for part in tag.split(":", 1)]
                    if parent:
                        rows.append({
                            "symbol": symbol,
                            "tag": parent,
                            "tag_type": "industry_theme",
                            "source": "finlab.security_industry_themes",
                            "weight": 0.9,
                            "lineage_json": _json({
                                "dataset_lane": "taxonomy_expansion",
                                "raw_tag": raw_tag,
                                "raw_emitted_tag": raw_parent,
                                "normalized_tag": tag,
                                "materialization_id": generated_at,
                            }),
                            "as_of_date": generated_at[:10],
                        })
                    if child:
                        rows.append({
                            "symbol": symbol,
                            "tag": child,
                            "tag_type": "subindustry",
                            "source": "finlab.security_industry_themes",
                            "weight": 0.8,
                            "lineage_json": _json({
                                "dataset_lane": "taxonomy_expansion",
                                "raw_tag": raw_tag,
                                "raw_emitted_tag": raw_child,
                                "normalized_tag": tag,
                                "parent": parent,
                                "materialization_id": generated_at,
                            }),
                            "as_of_date": generated_at[:10],
                        })
                else:
                    rows.append({
                        "symbol": symbol,
                        "tag": tag,
                        "tag_type": "industry_theme",
                        "source": "finlab.security_industry_themes",
                        "weight": 0.85,
                        "lineage_json": _json({
                            "dataset_lane": "taxonomy_expansion",
                            "raw_tag": raw_tag,
                            "raw_emitted_tag": raw_tag,
                            "normalized_tag": tag,
                            "materialization_id": generated_at,
                        }),
                        "as_of_date": generated_at[:10],
                    })

    deduped: dict[tuple[str, str, str, str], dict[str, Any]] = {}
    for row in rows:
        key = (row["symbol"], row["tag"], row["tag_type"], row["source"])
        deduped[key] = row
    output = list(deduped.values())
    return output[:limit] if limit and limit > 0 else output


def build_inventory_rows(outputs: dict[str, list[dict[str, Any]]], *, generated_at: str) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    for dataset, data_rows in outputs.items():
        if not data_rows:
            rows.append({
                "source": "finlab",
                "dataset": dataset,
                "field": "__dataset__",
                "stock_id": None,
                "market_segment": None,
                "date": None,
                "as_of_date": generated_at[:10],
                "coverage_status": "empty",
                "freshness_status": "missing",
                "lineage_json": _json({"row_count": 0}),
            })
            continue
        sample = data_rows[0]
        for field in sample.keys():
            if field in {"lineage_json"}:
                continue
            rows.append({
                "source": "finlab",
                "dataset": dataset,
                "field": field,
                "stock_id": None,
                "market_segment": None,
                "date": None,
                "as_of_date": generated_at[:10],
                "coverage_status": "materialized",
                "freshness_status": "ok",
                "lineage_json": _json({"row_count": len(data_rows), "field": field}),
            })
    return rows


def build_quality_rows(outputs: dict[str, list[dict[str, Any]]], *, generated_at: str) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    for dataset, data_rows in outputs.items():
        rows.append({
            "source": "finlab",
            "dataset": dataset,
            "as_of_date": generated_at[:10],
            "freshness_status": "ok" if data_rows else "missing",
            "missing_rate": 0 if data_rows else 1,
            "duplicate_rate": 0,
            "schema_drift_status": "ok",
            "entity_link_confidence": 0.95,
            "latest_materialization": generated_at,
            "metrics_json": _json({"row_count": len(data_rows), "schema_version": SCHEMA_VERSION}),
        })
    return rows


def materialize_finlab_canonical_outputs(
    artifact_root: str | Path,
    *,
    run_id: str | None = None,
    start_date: str | None = None,
    end_date: str | None = None,
    limit_per_dataset: int | None = None,
    generated_at: str | None = None,
    datasets: Iterable[str] | None = None,
    include_emerging: bool = True,
    symbols: Iterable[str] | None = None,
    regime_context_floors: dict[str, str | None] | None = None,
) -> FinLabCanonicalOutputs:
    root = Path(artifact_root)
    timestamp = generated_at or utc_now()
    rid = run_id or root.name
    dataset_filter = {str(name).strip() for name in datasets or [] if str(name).strip()}
    # A symbol allowlist scopes only the stocks upsert; other datasets ignore it.
    symbol_filter = None if symbols is None else {str(s).strip() for s in symbols if str(s).strip()}
    if symbol_filter is not None:
        if not symbol_filter:
            raise ValueError("finlab_security_master_symbols_empty")
        if dataset_filter != {"stocks"}:
            raise ValueError("finlab_security_master_symbols_require_stocks_only")
        if limit_per_dataset:
            raise ValueError("finlab_security_master_symbols_conflict_with_limit")

    def wants(name: str) -> bool:
        return not dataset_filter or name in dataset_filter

    listed_market = build_market_rows(
        root,
        run_id=rid,
        generated_at=timestamp,
        lane="daily_price",
        market_segment="LISTED_OTC",
        source="finlab.price",
        start_date=start_date,
        end_date=end_date,
        limit=limit_per_dataset,
    ) if wants("canonical_market_daily") else []
    emerging_market = build_market_rows(
        root,
        run_id=rid,
        generated_at=timestamp,
        lane="emerging_price_diversity",
        market_segment="EMERGING",
        source="finlab.rotc_price",
        start_date=start_date,
        end_date=end_date,
        limit=limit_per_dataset,
    ) if include_emerging and wants("canonical_market_daily") else []
    listed_chip = build_chip_rows(
        root,
        run_id=rid,
        generated_at=timestamp,
        start_date=start_date,
        end_date=end_date,
        limit=limit_per_dataset,
    ) if wants("canonical_chip_daily") else []
    institutional_amount = build_institutional_amount_rows(
        root,
        run_id=rid,
        generated_at=timestamp,
        start_date=start_date,
        end_date=end_date,
        limit=limit_per_dataset,
    ) if wants("canonical_institutional_amount_daily") else []
    market_index = build_market_index_rows(
        root,
        run_id=rid,
        generated_at=timestamp,
        start_date=start_date,
        end_date=end_date,
        limit=limit_per_dataset,
    ) if wants("canonical_market_index_daily") else []
    futures = build_futures_rows(
        root,
        run_id=rid,
        generated_at=timestamp,
        start_date=start_date,
        end_date=end_date,
        limit=limit_per_dataset,
    ) if wants("canonical_futures_daily") else []
    market_summary = build_market_summary_rows(
        root,
        run_id=rid,
        generated_at=timestamp,
        start_date=start_date,
        end_date=end_date,
        limit=limit_per_dataset,
    ) if wants("canonical_market_summary_daily") else []
    regime_context = build_regime_context_rows(
        root,
        run_id=rid,
        generated_at=timestamp,
        start_date=start_date,
        end_date=end_date,
        limit=limit_per_dataset,
        regime_context_floors=regime_context_floors,
    ) if wants("canonical_regime_context_daily") else []
    listed_broker_flow = build_listed_broker_flow_rows(
        root,
        run_id=rid,
        generated_at=timestamp,
        start_date=start_date,
        end_date=end_date,
        limit=limit_per_dataset,
    ) if wants("canonical_broker_flow_daily") else []
    listed_broker_rank = build_broker_rank_rows(
        root,
        run_id=rid,
        generated_at=timestamp,
        lane="broker_flow_diversity",
        filename="broker_rank_daily.parquet",
        market_segment="LISTED_OTC",
        source="finlab.broker_transactions",
        start_date=start_date,
        end_date=end_date,
        limit=limit_per_dataset,
    ) if wants("canonical_broker_rank_daily") else []
    if include_emerging and (wants("canonical_chip_daily") or wants("canonical_broker_flow_daily")):
        emerging_chip, emerging_broker_flow = build_emerging_broker_rows(
            root,
            run_id=rid,
            generated_at=timestamp,
            start_date=start_date,
            end_date=end_date,
            limit=limit_per_dataset,
        )
        if not wants("canonical_chip_daily"):
            emerging_chip = []
        if not wants("canonical_broker_flow_daily"):
            emerging_broker_flow = []
    else:
        emerging_chip, emerging_broker_flow = [], []
    emerging_broker_rank = build_broker_rank_rows(
        root,
        run_id=rid,
        generated_at=timestamp,
        lane="emerging_chip_diversity",
        filename="rotc_broker_rank_daily.parquet",
        market_segment="EMERGING",
        source="finlab.rotc_broker_transactions",
        start_date=start_date,
        end_date=end_date,
        limit=limit_per_dataset,
    ) if include_emerging and wants("canonical_broker_rank_daily") else []
    broker_flow = listed_broker_flow + emerging_broker_flow
    broker_rank = listed_broker_rank + emerging_broker_rank
    listed_revenue = build_revenue_rows(
        root,
        run_id=rid,
        generated_at=timestamp,
        lane="revenue",
        market_segment="LISTED_OTC",
        source="finlab.monthly_revenue",
        start_date=start_date,
        end_date=end_date,
        limit=limit_per_dataset,
    ) if wants("canonical_revenue_monthly") else []
    emerging_revenue = build_revenue_rows(
        root,
        run_id=rid,
        generated_at=timestamp,
        lane="emerging_revenue_diversity",
        market_segment="EMERGING",
        source="finlab.rotc_monthly_revenue",
        start_date=start_date,
        end_date=end_date,
        limit=limit_per_dataset,
    ) if include_emerging and wants("canonical_revenue_monthly") else []
    fundamentals = build_fundamental_rows(
        root,
        run_id=rid,
        generated_at=timestamp,
        start_date=start_date,
        end_date=end_date,
        limit=limit_per_dataset,
    ) if wants("canonical_fundamental_features") else []
    valuations = build_valuation_rows(
        root,
        run_id=rid,
        generated_at=timestamp,
        end_date=end_date,
        limit=limit_per_dataset,
    ) if wants("canonical_fundamental_features") else []
    taxonomy = build_taxonomy_rows(root, generated_at=timestamp, limit=limit_per_dataset) if wants("finlab_taxonomy_tags") else []
    security_master = []
    venue_arbitration: dict[str, Any] | None = None
    symbol_scope: dict[str, int] | None = None
    if wants("stocks"):
        from services.finlab_security_master import (normalize_security_master, normalize_etf_master,
            merge_security_masters, official_board_index)
        master_frame = _read_parquet(root / "raw" / "security_master" / "company_basic_info.parquet")
        if '__observed_at' not in master_frame.columns or master_frame['__observed_at'].n_unique() != 1:
            raise ValueError('finlab_security_master_raw_capture_missing')
        # Runs captured before official_boards.parquet existed keep FinLab's venue.
        official_boards = official_board_index(_read_parquet(root / "raw" / "security_master" / "official_boards.parquet"))
        overrides: list[dict[str, Any]] = []
        security_master = normalize_security_master(master_frame, master_frame['__observed_at'][0],
            official_boards=official_boards, conflicts=overrides)
        venue_arbitration = {"official_snapshot": official_boards is not None, "overrides": overrides}
        etf_frame = _read_parquet(root / 'raw' / 'security_master' / 'tw_etf_basic_info.parquet')
        if '__observed_at' not in etf_frame.columns or etf_frame['__observed_at'].n_unique() != 1:
            raise ValueError('finlab_etf_master_raw_capture_missing')
        security_master = merge_security_masters(security_master,
            normalize_etf_master(etf_frame, etf_frame['__observed_at'][0]))
        if limit_per_dataset:
            security_master = security_master[:limit_per_dataset]
        if symbol_filter is not None:
            # Fail closed: every requested symbol must be in this capture.
            missing = sorted(symbol_filter - {row["symbol"] for row in security_master})
            if missing:
                raise ValueError("finlab_security_master_symbols_missing:" + ",".join(missing))
            source_rows = len(security_master)
            security_master = [row for row in security_master if row["symbol"] in symbol_filter]
            symbol_scope = {
                "requested": len(symbol_filter), "written": len(security_master),
                "skipped": source_rows - len(security_master), "source_rows": source_rows}

    output_rows: dict[str, list[dict[str, Any]]] = {}
    if wants("stocks"):
        output_rows["stocks"] = security_master
    if wants("canonical_market_daily"):
        output_rows["canonical_market_daily"] = listed_market + emerging_market
    if wants("canonical_chip_daily"):
        output_rows["canonical_chip_daily"] = listed_chip + emerging_chip
    if wants("canonical_institutional_amount_daily"):
        output_rows["canonical_institutional_amount_daily"] = institutional_amount
    if wants("canonical_market_index_daily"):
        output_rows["canonical_market_index_daily"] = market_index
    if wants("canonical_futures_daily"):
        output_rows["canonical_futures_daily"] = futures
    if wants("canonical_market_summary_daily"):
        output_rows["canonical_market_summary_daily"] = market_summary
    if wants("canonical_regime_context_daily"):
        output_rows["canonical_regime_context_daily"] = regime_context
    if wants("canonical_revenue_monthly"):
        output_rows["canonical_revenue_monthly"] = listed_revenue + emerging_revenue
    if wants("canonical_fundamental_features"):
        output_rows["canonical_fundamental_features"] = fundamentals + valuations
    if wants("canonical_broker_flow_daily"):
        output_rows["canonical_broker_flow_daily"] = broker_flow
    if wants("canonical_broker_rank_daily"):
        output_rows["canonical_broker_rank_daily"] = broker_rank
    if wants("finlab_taxonomy_tags"):
        output_rows["finlab_taxonomy_tags"] = taxonomy
    inventory = build_inventory_rows(output_rows, generated_at=timestamp)
    quality = build_quality_rows(output_rows, generated_at=timestamp)
    row_counts = {name: len(rows) for name, rows in output_rows.items()}
    manifest = {
        "schema_version": SCHEMA_VERSION,
        "run_id": rid,
        "generated_at": timestamp,
        "artifact_root": str(root),
        "filters": {
            "start_date": start_date,
            "end_date": end_date,
            "limit_per_dataset": limit_per_dataset,
            "datasets": sorted(dataset_filter) if dataset_filter else None,
            "include_emerging": include_emerging,
            # Only when set: default filters (and receipt identities hashed from them) stay unchanged.
            **({"symbols": sorted(symbol_filter)} if symbol_filter is not None else {}),
        },
        "row_counts": row_counts,
    }
    if venue_arbitration is not None:
        manifest["venue_arbitration"] = venue_arbitration
    if symbol_scope is not None:
        manifest["symbol_filter"] = symbol_scope
    manifest["checksum"] = sha256_json(manifest)
    return FinLabCanonicalOutputs(
        run_id=rid,
        generated_at=timestamp,
        artifact_root=str(root),
        canonical_market_daily=output_rows.get("canonical_market_daily", []),
        canonical_chip_daily=output_rows.get("canonical_chip_daily", []),
        canonical_institutional_amount_daily=output_rows.get("canonical_institutional_amount_daily", []),
        canonical_market_index_daily=output_rows.get("canonical_market_index_daily", []),
        canonical_futures_daily=output_rows.get("canonical_futures_daily", []),
        canonical_market_summary_daily=output_rows.get("canonical_market_summary_daily", []),
        canonical_regime_context_daily=output_rows.get("canonical_regime_context_daily", []),
        canonical_revenue_monthly=output_rows.get("canonical_revenue_monthly", []),
        canonical_fundamental_features=output_rows.get("canonical_fundamental_features", []),
        canonical_broker_flow_daily=output_rows.get("canonical_broker_flow_daily", []),
        canonical_broker_rank_daily=output_rows.get("canonical_broker_rank_daily", []),
        finlab_taxonomy_tags=output_rows.get("finlab_taxonomy_tags", []),
        data_source_inventory=inventory,
        source_quality_metrics=quality,
        manifest=manifest,
        source_sessions=build_source_sessions(root, run_id=rid, observed_at=timestamp, end_date=end_date)
            if wants("canonical_market_daily") else [],
        security_master=security_master,
    )


def _upsert_statement(
    table: str,
    columns: list[str],
    conflict_columns: list[str],
    update_columns: list[str],
    rows_per_statement: int = 1,
    json_rows: bool = False,
    keep_when_null: tuple[str, ...] = (),
) -> str:
    column_sql = ", ".join(columns)
    conflict_sql = ", ".join(conflict_columns)
    update_sql = ", ".join(
        f"{column}=COALESCE(excluded.{column}, {table}.{column})" if column in keep_when_null
        else f"{column}=excluded.{column}"
        for column in update_columns
    )
    if json_rows:
        select_sql = ", ".join(
            f"json_extract(value, '$[{index}]')"
            for index in range(len(columns))
        )
        values_clause = f"SELECT {select_sql} FROM json_each(?) WHERE 1"
    else:
        placeholders = "(" + ", ".join("?" for _ in columns) + ")"
        values_clause = "VALUES " + ", ".join(
            placeholders for _ in range(max(1, rows_per_statement))
        )
    conflict_action = (
        f"DO UPDATE SET {update_sql}" if update_columns else "DO NOTHING"
    )
    return (
        f"INSERT INTO {table} ({column_sql}) {values_clause} "
        f"ON CONFLICT({conflict_sql}) {conflict_action}"
    )


def _row_statements(
    table: str,
    rows: list[dict[str, Any]],
    columns: list[str],
    conflict_columns: list[str],
    update_columns: list[str],
    required_columns: list[str] | None = None,
    rows_per_statement: int = 1,
    keep_when_null: tuple[str, ...] = (),
) -> list[tuple[str, list[Any]]]:
    for index, row in enumerate(rows):
        missing = [
            column
            for column in (required_columns or [])
            if row.get(column) is None or row.get(column) == ""
        ]
        if missing:
            raise ValueError(
                f"{table} row {index} missing required D1 columns: {', '.join(missing)}"
            )
    batch_size = max(1, int(rows_per_statement or 1))
    statements: list[tuple[str, list[Any]]] = []
    for start in range(0, len(rows), batch_size):
        batch = rows[start:start + batch_size]
        use_json_rows = batch_size > 1
        sql = _upsert_statement(
            table,
            columns,
            conflict_columns,
            update_columns,
            rows_per_statement=len(batch),
            json_rows=use_json_rows,
            keep_when_null=keep_when_null,
        )
        matrix = [
            [_d1_param(row.get(column)) for column in columns]
            for row in batch
        ]
        params = (
            [json.dumps(matrix, ensure_ascii=False, separators=(",", ":"))]
            if use_json_rows
            else matrix[0]
        )
        statements.append((sql, params))
    return statements


def _d1_param(value: Any) -> Any:
    if isinstance(value, float) and not math.isfinite(value):
        return None
    return value


def _taxonomy_stale_row_cleanup_statements(
    rows: list[dict[str, Any]],
) -> list[tuple[str, list[Any]]]:
    """Delete only the exact pre-normalization PK that this run replaces."""
    statements: list[tuple[str, list[Any]]] = []
    seen: set[tuple[str, str, str, str]] = set()
    sql = (
        "DELETE FROM finlab_taxonomy_tags "
        "WHERE symbol=? AND tag=? AND tag_type=? AND source=?"
    )
    for row in rows:
        try:
            lineage = json.loads(str(row.get("lineage_json") or "{}"))
        except (TypeError, ValueError, json.JSONDecodeError):
            lineage = {}
        raw_tag = str(lineage.get("raw_emitted_tag") or "")
        normalized_tag = str(row.get("tag") or "")
        identity = (
            str(row.get("symbol") or ""),
            raw_tag,
            str(row.get("tag_type") or ""),
            str(row.get("source") or ""),
        )
        if not all(identity) or raw_tag == normalized_tag or identity in seen:
            continue
        seen.add(identity)
        statements.append((sql, list(identity)))
    return statements


TAXONOMY_PRUNE_MIN_RETAINED_ENV = "FINLAB_TAXONOMY_PRUNE_MIN_RETAINED_RATIO"
DEFAULT_TAXONOMY_PRUNE_MIN_RETAINED_RATIO = 0.95
TAXONOMY_PRUNE_SKIP_ESCALATE_ENV = "FINLAB_TAXONOMY_PRUNE_SKIP_ESCALATE_AFTER"
DEFAULT_TAXONOMY_PRUNE_SKIP_ESCALATE_AFTER = 3
TAXONOMY_PRUNE_GUARD_DATASET = "finlab_taxonomy_tags.prune_guard:"
# Bounded PG transaction chunk limits (Card #1010):
# Never wrap an entire multi-thousand-row canonical batch in one PG transaction;
# chunk into <= 250 statements per transaction (max_tx_duration <= 5s lock_timeout)
# and serialize taxonomy prune-guard writes under shared hashtext advisory lock.
FINLAB_TAXONOMY_OWNER_LOCK_KEY = "market:finlab_taxonomy_owner:repair"
FINLAB_CANONICAL_TX_MAX_ROWS = 250
FINLAB_CANONICAL_TX_MAX_DURATION_MS = 5_000


def execute_taxonomy_guarded_statements(
    statements: list[tuple[str, list[Any]]],
    *,
    executor: Any,
    chunk_size: int = FINLAB_CANONICAL_TX_MAX_ROWS,
) -> dict[str, Any]:
    """Execute market statements in bounded <= 250-statement PG transactions.

    Taxonomy prune-guard baseline/cleanup batches run under the shared
    `market:finlab_taxonomy_owner:repair` (`hashtext`) advisory lock (aligned with
    `sector_flow_service.py`, `sector_flow_pit_history.py`, and
    `repair_finlab_taxonomy_owner.py`). In D1 mode `with_domain_transaction` is a
    zero-overhead no-op, delegating verbatim to `executor(chunk)`.
    """
    from services.pg_d1_adapter import advisory_lock, with_domain_transaction

    if not statements:
        return {"total": 0, "success_count": 0, "error_count": 0, "changes_total": 0}
    bounded_chunk = max(1, min(int(chunk_size or FINLAB_CANONICAL_TX_MAX_ROWS), FINLAB_CANONICAL_TX_MAX_ROWS))
    totals = {"total": 0, "success_count": 0, "error_count": 0, "changes_total": 0}
    lock = advisory_lock("market", FINLAB_TAXONOMY_OWNER_LOCK_KEY, hash_fn="hashtext")
    for offset in range(0, len(statements), bounded_chunk):
        chunk = statements[offset : offset + bounded_chunk]
        needs_taxonomy_lock = any(
            "finlab_taxonomy_tags" in sql or "prune_pending" in sql or "prune_applied" in sql
            for sql, _ in chunk
        )
        if needs_taxonomy_lock:
            with with_domain_transaction("market", [lock]):
                res = executor(chunk)
        else:
            res = executor(chunk)
        for key in ("total", "success_count", "error_count", "changes_total"):
            totals[key] += int((res or {}).get(key) or 0)
    return totals


def taxonomy_prune_min_retained_ratio() -> float:
    try:
        value = float(os.environ.get(TAXONOMY_PRUNE_MIN_RETAINED_ENV, ""))
    except ValueError:
        return DEFAULT_TAXONOMY_PRUNE_MIN_RETAINED_RATIO
    return value if 0 <= value <= 1 else DEFAULT_TAXONOMY_PRUNE_MIN_RETAINED_RATIO


def taxonomy_prune_skip_escalate_after() -> int:
    try:
        value = int(os.environ.get(TAXONOMY_PRUNE_SKIP_ESCALATE_ENV, ""))
    except ValueError:
        return DEFAULT_TAXONOMY_PRUNE_SKIP_ESCALATE_AFTER
    return value if value >= 1 else DEFAULT_TAXONOMY_PRUNE_SKIP_ESCALATE_AFTER


def _taxonomy_prune_groups(rows: list[dict[str, Any]]) -> list[tuple[str, str]]:
    return sorted({
        (str(row.get("source") or ""), str(row.get("tag_type") or ""))
        for row in rows
        if row.get("source") and row.get("tag_type")
    })


_TAXONOMY_RECEIPT_KEY = "WHERE source=? AND dataset=? AND as_of_date=?"


def _taxonomy_receipt_key(source: str, tag_type: str, materialization_id: str) -> list[Any]:
    return [source, f"{TAXONOMY_PRUNE_GUARD_DATASET}{tag_type}", materialization_id[:10]]


def _taxonomy_prune_guard_baseline_statements(
    rows: list[dict[str, Any]],
    *,
    materialization_id: str,
    full_snapshot: bool,
    min_retained_ratio: float,
) -> list[tuple[str, list[Any]]]:
    """Q02: open this run's prune receipt before the taxonomy upserts.

    The comparison baseline is carried on the group's latest receipt
    (next_baseline_rows), so stale rows left by skipped runs never raise it.
    With no receipt yet (first run) it falls back to the group's current row
    count, the conservative original rule. The baseline is fixed: an applied
    run only raises it (a larger snapshot), never lowers it, so a slow decline
    is skipped once it adds up past the ratio. Only an explicitly accepted run
    (min_retained_ratio 0) resets it to that run's rows. The receipt lives in
    source_quality_metrics (no new table).
    """
    if not full_snapshot or not rows or not materialization_id:
        return []
    prior = "json_extract(p.m,'$.{}')".format
    return [(
        "INSERT INTO source_quality_metrics (source, dataset, as_of_date, freshness_status, "
        "latest_materialization, metrics_json) "
        "SELECT ?, ?, ?, 'prune_pending', ?, json_object('materialization_id', ?, 'min_retained_ratio', ?, "
        "'group_rows_before', g.n, "
        f"'baseline_rows', COALESCE({prior('next_baseline_rows')}, {prior('baseline_rows')}, g.n), "
        f"'baseline_source', COALESCE({prior('next_baseline_source')}, {prior('baseline_source')}, 'group_rows_before'), "
        # Skips count nights: a same-day rerun or retry keeps the earlier nights' count.
        f"'prior_consecutive_skips', CASE WHEN p.d=? THEN COALESCE({prior('prior_consecutive_skips')}, 0) "
        f"ELSE COALESCE({prior('consecutive_skips')}, {prior('prior_consecutive_skips')}, 0) END) "
        "FROM (SELECT COUNT(*) AS n FROM finlab_taxonomy_tags WHERE source=? AND tag_type=?) AS g "
        "LEFT JOIN (SELECT metrics_json AS m, as_of_date AS d FROM source_quality_metrics WHERE source=? AND dataset=? "
        "ORDER BY as_of_date DESC LIMIT 1) AS p ON 1 "
        "WHERE 1 ON CONFLICT(source, dataset, as_of_date) DO UPDATE SET "
        "freshness_status=excluded.freshness_status, latest_materialization=excluded.latest_materialization, "
        "metrics_json=excluded.metrics_json",
        [*_taxonomy_receipt_key(source, tag_type, materialization_id), materialization_id,
         materialization_id, float(min_retained_ratio), materialization_id[:10], source, tag_type,
         *_taxonomy_receipt_key(source, tag_type, materialization_id)[:2]],
    ) for source, tag_type in _taxonomy_prune_groups(rows)]


def _taxonomy_owner_snapshot_cleanup_statements(
    rows: list[dict[str, Any]],
    *,
    materialization_id: str,
    full_snapshot: bool,
) -> list[tuple[str, list[Any]]]:
    """Retire rows absent from a completed FinLab owner snapshot.

    Upserts are emitted before these statements, so a failed or interrupted
    write cannot erase the prior canonical snapshot. Limited research runs are
    never allowed to prune production membership.

    Q02 prune guard: a group is pruned only when this snapshot keeps at least
    the receipt's min_retained_ratio x baseline_rows (see
    _taxonomy_prune_guard_baseline_statements); otherwise the run is upsert
    only. The decision is taken in SQL at apply time and kept on the receipt
    as prune_applied / prune_skipped with consecutive_skips; an applied run
    only raises the next baseline, and only an accepted run (ratio 0) lowers
    it. A missing receipt never prunes.
    """
    if not full_snapshot or not rows or not materialization_id:
        return []
    current = "COALESCE(json_extract(lineage_json,'$.materialization_id'),'')"
    retained = f"(SELECT COUNT(*) FROM finlab_taxonomy_tags WHERE source=? AND tag_type=? AND {current}=?)"
    total = "(SELECT COUNT(*) FROM finlab_taxonomy_tags WHERE source=? AND tag_type=?)"
    metric = "json_extract(metrics_json,'$.{}')".format
    applied = f"{metric('retained_rows')} >= {metric('min_retained_ratio')} * {metric('baseline_rows')}"
    # Ratio 0 is the operator's explicit acceptance of this run's snapshot as the new baseline.
    accepted = f"{metric('min_retained_ratio')} = 0"
    statements: list[tuple[str, list[Any]]] = []
    for source, tag_type in _taxonomy_prune_groups(rows):
        key = [*_taxonomy_receipt_key(source, tag_type, materialization_id), materialization_id]
        pending = f"{_TAXONOMY_RECEIPT_KEY} AND latest_materialization=? AND freshness_status='prune_pending'"
        statements.append((
            f"UPDATE source_quality_metrics SET metrics_json=json_set(metrics_json, '$.retained_rows', {retained}, "
            f"'$.group_rows_after_upsert', {total}) {pending}",
            [source, tag_type, materialization_id, source, tag_type, *key],
        ))
        # SET expressions read the pre-update row, so every CASE sees the same retained_rows.
        statements.append((
            f"UPDATE source_quality_metrics SET freshness_status=CASE WHEN {applied} "
            "THEN 'prune_applied' ELSE 'prune_skipped' END, metrics_json=json_set(metrics_json, "
            f"'$.consecutive_skips', CASE WHEN {applied} THEN 0 ELSE {metric('prior_consecutive_skips')} + 1 END, "
            f"'$.next_baseline_rows', CASE WHEN {accepted} THEN {metric('retained_rows')} "
            f"WHEN {applied} THEN MAX({metric('retained_rows')}, {metric('baseline_rows')}) "
            f"ELSE {metric('baseline_rows')} END, "
            f"'$.next_baseline_source', CASE WHEN {accepted} THEN 'accepted_snapshot' "
            f"WHEN {applied} AND {metric('retained_rows')} > {metric('baseline_rows')} THEN 'last_applied_snapshot' "
            f"ELSE {metric('baseline_source')} END) {pending}",
            key,
        ))
        statements.append((
            "DELETE FROM finlab_taxonomy_tags "
            f"WHERE source=? AND tag_type=? AND {current}<>? AND EXISTS (SELECT 1 FROM source_quality_metrics "
            f"{_TAXONOMY_RECEIPT_KEY} AND latest_materialization=? AND freshness_status='prune_applied')",
            [source, tag_type, materialization_id, *key],
        ))
    statements.append((
        "DELETE FROM finlab_taxonomy_tags "
        "WHERE tag_type IN ('industry','industry_theme','subindustry') "
        "AND NOT ((tag_type='industry' AND source='finlab.security_categories') "
        "OR (tag_type IN ('industry_theme','subindustry') "
        "AND source='finlab.security_industry_themes'))",
        [],
    ))
    return statements


def taxonomy_prune_guard_receipt_query(materialization_id: str) -> tuple[str, list[Any]]:
    """Q02: this run's prune receipts, read back after the data writes."""
    return (
        "SELECT source, dataset, freshness_status, metrics_json FROM source_quality_metrics "
        "WHERE dataset LIKE ? AND as_of_date=? AND latest_materialization=? LIMIT 50",
        [f"{TAXONOMY_PRUNE_GUARD_DATASET}%", materialization_id[:10], materialization_id],
    )


def taxonomy_prune_skip_log_statements(
    receipts: list[dict[str, Any]],
    *,
    escalate_after: int,
) -> list[tuple[str, list[Any]]]:
    """Q02: one ops system_logs row per skipped prune, since no notify channel exists.

    Level is error once consecutive_skips reaches ``escalate_after``: stale tags
    are then accumulating night after night.
    """
    statements: list[tuple[str, list[Any]]] = []
    for receipt in receipts:
        if receipt.get("freshness_status") != "prune_skipped":
            continue
        metrics = json.loads(receipt.get("metrics_json") or "{}")
        source = str(receipt.get("source") or "")
        tag_type = str(receipt.get("dataset") or "").removeprefix(TAXONOMY_PRUNE_GUARD_DATASET)
        skips = int(metrics.get("consecutive_skips") or 1)
        escalated = skips >= escalate_after
        message = (
            f"finlab taxonomy prune skipped for {source}/{tag_type}: {metrics.get('retained_rows')} rows "
            f"< {metrics.get('min_retained_ratio')} x baseline {metrics.get('baseline_rows')}; "
            f"consecutive_skips={skips}" + (f" >= {escalate_after}, stale tags are accumulating" if escalated else "")
        )
        meta = {**metrics, "source": source, "tag_type": tag_type, "escalate_after": escalate_after,
                "escalated": escalated, "blocking": False}
        statements.append((
            "INSERT INTO system_logs (level, cron_name, message, meta, created_at) VALUES (?, ?, ?, ?, datetime('now'))",
            ["error" if escalated else "warn", "finlab-taxonomy-prune-guard", message, json.dumps(meta, sort_keys=True)],
        ))
    return statements


LINEAGE_REF_TABLES = frozenset({
    "canonical_regime_context_daily",
    "canonical_broker_rank_daily",
    "canonical_chip_daily",
    "canonical_broker_flow_daily",
    "canonical_fundamental_features",
})
"""Market migration 0016 (MK-3): these tables store lineage_id plus LINEAGE_REF_PLACEHOLDER.

canonical_market_daily stays inline: priceHorizonProjection.ts reads its lineage_json as a
native identity input.
"""
LINEAGE_REF_PLACEHOLDER = "{}"


def canonical_lineage_id(lineage_json: str) -> str:
    """Content address of one lineage; a replay of the same run reuses its row."""
    return hashlib.sha256(lineage_json.encode("utf-8")).hexdigest()[:24]


def canonical_lineage_select_sql(alias: str) -> str:
    """Row lineage for a reader that joins canonical_lineage_runs l ON l.lineage_id=<alias>.lineage_id.

    A writer that sets lineage_json itself (twseApi.ts, finlab_macro_context_snapshot.py) leaves a
    stale lineage_id behind, so only the placeholder defers to the shared copy.
    """
    return (
        f"CASE WHEN {alias}.lineage_id IS NOT NULL AND {alias}.lineage_json='{LINEAGE_REF_PLACEHOLDER}' "
        f"THEN l.lineage_json ELSE {alias}.lineage_json END"
    )


def _with_lineage_refs(rows: list[dict[str, Any]], runs: dict[str, str]) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    for row in rows:
        lineage = row.get("lineage_json")
        if not isinstance(lineage, str) or lineage in ("", LINEAGE_REF_PLACEHOLDER):
            out.append({**row, "lineage_id": None})
            continue
        lineage_id = canonical_lineage_id(lineage)
        runs.setdefault(lineage_id, lineage)
        out.append({**row, "lineage_json": LINEAGE_REF_PLACEHOLDER, "lineage_id": lineage_id})
    return out


def build_d1_upsert_statements(
    outputs: FinLabCanonicalOutputs,
    *,
    lineage_refs: bool = False,
    keep_when_null_tables: set[str] | frozenset[str] | None = None,
) -> list[tuple[str, list[Any]]]:
    """Build D1 upsert statements for row-level FinLab canonical materialization.

    This is intentionally separate from materialization so local smoke tests can
    validate output without remote writes. Production CPD should call it only
    through an explicit apply step.

    lineage_refs (market migration 0016 applied): LINEAGE_REF_TABLES rows carry lineage_id and
    the placeholder, and one canonical_lineage_runs row per distinct lineage is inserted ahead of
    them. Receipt checksums still hash the full output rows, so they do not change.
    """
    statements: list[tuple[str, list[Any]]] = []
    lineage_runs: dict[str, str] = {}

    def _canonical_row_statements(
        table: str,
        rows: list[dict[str, Any]],
        columns: list[str],
        conflict_columns: list[str],
        update_columns: list[str],
        **kwargs: Any,
    ) -> list[tuple[str, list[Any]]]:
        if lineage_refs and table in LINEAGE_REF_TABLES:
            rows = _with_lineage_refs(rows, lineage_runs)
            columns = [*columns, "lineage_id"]
            update_columns = [*update_columns, "lineage_id"]
        return _row_statements(table, rows, columns, conflict_columns, update_columns, **kwargs)

    # Preserve IDs, pinning, watchlists, taxonomy and delisting history.
    listing_statements = _row_statements(
        "stocks", outputs.security_master,
        ["symbol", "name", "market", "listing_market", "listed_date", "listed_date_source", "listing_observed_at",
         "listing_checksum", "in_current_watchlist", "source"],
        ["symbol"], ["name", "market", "listing_market", "listed_date", "listed_date_source", "listing_observed_at", "listing_checksum"],
        required_columns=["symbol", "listing_market", "listed_date", "listed_date_source", "listing_observed_at", "listing_checksum"],
    )
    # Capture clocks are normalized UTC. Replaying an old raw run cannot roll
    # listing facts backward or overwrite an equally timed conflicting receipt.
    statements.extend((sql + ' WHERE stocks.listing_observed_at IS NULL OR '
        'excluded.listing_observed_at >= stocks.listing_observed_at', params)
        for sql, params in listing_statements)
    statements.extend(_row_statements(
        "canonical_market_daily",
        outputs.canonical_market_daily,
        [
            "stock_id",
            "date",
            "market_segment",
            "open",
            "high",
            "low",
            "close",
            "adj_open",
            "adj_high",
            "adj_low",
            "adj_close",
            "volume",
            "trade_count",
            "value",
            "avg_price",
            "last_bid_price",
            "last_ask_price",
            "last_bid_volume",
            "last_ask_volume",
            "market_value",
            "source",
            "lineage_json",
            "as_of_date",
        ],
        ["stock_id", "date", "source"],
        [
            "market_segment",
            "open",
            "high",
            "low",
            "close",
            "adj_open",
            "adj_high",
            "adj_low",
            "adj_close",
            "volume",
            "trade_count",
            "value",
            "avg_price",
            "last_bid_price",
            "last_ask_price",
            "last_bid_volume",
            "last_ask_volume",
            "market_value",
            "lineage_json",
            "as_of_date",
        ],
        # A run that could not build adjusted prices (e.g. the rights source failed) leaves them NULL:
        # keep the stored values rather than erase correct history inside the upsert window.
        keep_when_null=("adj_open", "adj_high", "adj_low", "adj_close"),
    ))
    validate_canonical_chip_rows(outputs.canonical_chip_daily, context="build_d1_upsert_statements:canonical_chip_daily")
    _chip_update_columns = [
        "market_segment",
        "foreign_buy",
        "foreign_sell",
        "foreign_net",
        "foreign_dealer_buy",
        "foreign_dealer_sell",
        "foreign_dealer_net",
        "trust_buy",
        "trust_sell",
        "trust_net",
        "dealer_buy",
        "dealer_sell",
        "dealer_net",
        "dealer_self_buy",
        "dealer_self_sell",
        "dealer_hedge_buy",
        "dealer_hedge_sell",
        "margin_buy",
        "margin_sell",
        "margin_cash_repayment",
        "margin_prev_balance",
        "margin_balance",
        "margin_limit",
        "short_buy",
        "short_sell",
        "short_stock_repayment",
        "short_prev_balance",
        "short_balance",
        "short_limit",
        "margin_short_offset",
        "margin_usage_ratio",
        "short_usage_ratio",
        "margin_balance_total_buy",
        "margin_balance_total_sell",
        "margin_balance_total_repayment",
        "margin_balance_total_balance",
        "security_lending_prev_balance",
        "security_lending_borrow",
        "security_lending_return",
        "security_lending_delta",
        "security_lending_balance",
        "security_lending_sell",
        "security_lending_sell_return",
        "security_lending_sell_balance",
        "security_lending_sell_limit",
        "broker_top15_buy",
        "broker_top15_sell",
        "broker_buy_sell_ratio",
        "broker_balance_index",
        "lineage_json",
        "as_of_date",
    ]
    _chip_keep_when_null = (
        tuple(c for c in _chip_update_columns if c not in ("lineage_json", "as_of_date"))
        if keep_when_null_tables and "canonical_chip_daily" in keep_when_null_tables
        else ()
    )
    statements.extend(_canonical_row_statements(
        "canonical_chip_daily",
        outputs.canonical_chip_daily,
        [
            "stock_id",
            "date",
            "market_segment",
            "foreign_buy",
            "foreign_sell",
            "foreign_net",
            "foreign_dealer_buy",
            "foreign_dealer_sell",
            "foreign_dealer_net",
            "trust_buy",
            "trust_sell",
            "trust_net",
            "dealer_buy",
            "dealer_sell",
            "dealer_net",
            "dealer_self_buy",
            "dealer_self_sell",
            "dealer_hedge_buy",
            "dealer_hedge_sell",
            "margin_buy",
            "margin_sell",
            "margin_cash_repayment",
            "margin_prev_balance",
            "margin_balance",
            "margin_limit",
            "short_buy",
            "short_sell",
            "short_stock_repayment",
            "short_prev_balance",
            "short_balance",
            "short_limit",
            "margin_short_offset",
            "margin_usage_ratio",
            "short_usage_ratio",
            "margin_balance_total_buy",
            "margin_balance_total_sell",
            "margin_balance_total_repayment",
            "margin_balance_total_balance",
            "security_lending_prev_balance",
            "security_lending_borrow",
            "security_lending_return",
            "security_lending_delta",
            "security_lending_balance",
            "security_lending_sell",
            "security_lending_sell_return",
            "security_lending_sell_balance",
            "security_lending_sell_limit",
            "broker_top15_buy",
            "broker_top15_sell",
            "broker_buy_sell_ratio",
            "broker_balance_index",
            "source",
            "lineage_json",
            "as_of_date",
        ],
        ["stock_id", "date", "source"],
        _chip_update_columns,
        keep_when_null=_chip_keep_when_null,
    ))
    statements.extend(_row_statements(
        "canonical_institutional_amount_daily",
        outputs.canonical_institutional_amount_daily,
        ["date", "market_segment", "investor", "category", "buy_amount", "sell_amount", "net_amount", "source", "lineage_json", "as_of_date"],
        ["date", "market_segment", "investor", "source"],
        ["category", "buy_amount", "sell_amount", "net_amount", "lineage_json", "as_of_date"],
    ))
    statements.extend(_row_statements(
        "canonical_market_index_daily",
        outputs.canonical_market_index_daily,
        ["symbol", "date", "name", "market_segment", "open", "high", "low", "close", "change", "change_pct", "volume", "value", "source", "lineage_json", "as_of_date"],
        ["symbol", "date", "source"],
        ["name", "market_segment", "open", "high", "low", "close", "change", "change_pct", "volume", "value", "lineage_json", "as_of_date"],
    ))
    statements.extend(_row_statements(
        "canonical_futures_daily",
        outputs.canonical_futures_daily,
        ["symbol", "date", "contract_month", "session", "open", "high", "low", "close", "change", "change_pct", "volume", "open_interest", "source", "lineage_json", "as_of_date"],
        ["symbol", "date", "contract_month", "session", "source"],
        ["open", "high", "low", "close", "change", "change_pct", "volume", "open_interest", "lineage_json", "as_of_date"],
    ))
    statements.extend(_row_statements(
        "canonical_market_summary_daily",
        outputs.canonical_market_summary_daily,
        [
            "date",
            "market_segment",
            "advance_count",
            "unchanged_count",
            "decline_count",
            "total_volume",
            "total_value",
            "margin_buy_units",
            "margin_sell_units",
            "margin_return_units",
            "margin_balance_units",
            "margin_buy_value",
            "margin_sell_value",
            "margin_return_value",
            "margin_balance_value",
            "margin_balance_change_pct",
            "short_buy_units",
            "short_sell_units",
            "short_return_units",
            "short_balance_units",
            "short_balance_change_pct",
            "source",
            "lineage_json",
            "as_of_date",
        ],
        ["date", "market_segment"],
        [
            "advance_count",
            "unchanged_count",
            "decline_count",
            "total_volume",
            "total_value",
            "margin_buy_units",
            "margin_sell_units",
            "margin_return_units",
            "margin_balance_units",
            "margin_buy_value",
            "margin_sell_value",
            "margin_return_value",
            "margin_balance_value",
            "margin_balance_change_pct",
            "short_buy_units",
            "short_sell_units",
            "short_return_units",
            "short_balance_units",
            "short_balance_change_pct",
            "source",
            "lineage_json",
            "as_of_date",
        ],
    ))
    statements.extend(_canonical_row_statements(
        "canonical_regime_context_daily",
        outputs.canonical_regime_context_daily,
        ["date", "dataset", "field", "category", "value", "text_value", "source", "lineage_json", "as_of_date"],
        ["date", "dataset", "field", "category", "source"],
        ["value", "text_value", "lineage_json", "as_of_date"],
    ))
    statements.extend(_row_statements(
        "canonical_revenue_monthly",
        outputs.canonical_revenue_monthly,
        [
            "stock_id",
            "revenue_month",
            "market_segment",
            "revenue",
            "previous_month_revenue",
            "last_year_month_revenue",
            "mom",
            "yoy",
            "cumulative_revenue",
            "last_year_cumulative_revenue",
            "previous_comparison_pct",
            "source",
            "lineage_json",
            "as_of_date",
        ],
        ["stock_id", "revenue_month", "source"],
        [
            "market_segment",
            "revenue",
            "previous_month_revenue",
            "last_year_month_revenue",
            "mom",
            "yoy",
            "cumulative_revenue",
            "last_year_cumulative_revenue",
            "previous_comparison_pct",
            "lineage_json",
            "as_of_date",
        ],
    ))
    statements.extend(_canonical_row_statements(
        "canonical_fundamental_features",
        outputs.canonical_fundamental_features,
        [
            "stock_id",
            "period",
            "market_segment",
            "report_date",
            "available_date",
            "revenue_growth_yoy",
            "gross_margin",
            "operating_margin",
            "roe",
            "eps",
            "pe",
            "pb",
            "dividend_yield",
            "revenue",
            "debt_ratio",
            "current_ratio",
            "operating_cash_flow",
            "industry_quality_percentile",
            "roa",
            "roa_comprehensive",
            "roe_comprehensive",
            "ebitda",
            "free_cash_flow",
            "ebitda_margin",
            "pretax_margin",
            "net_margin",
            "non_operating_income_revenue_ratio",
            "berry_ratio",
            "operating_expense_ratio",
            "sales_expense_ratio",
            "admin_expense_ratio",
            "rd_expense_ratio",
            "cash_flow_ratio",
            "tax_rate",
            "sales_per_share",
            "operating_income_per_share",
            "comprehensive_income_per_share",
            "liabilities_to_equity",
            "equity_to_assets",
            "gross_margin_growth",
            "operating_income_growth",
            "pretax_income_growth",
            "net_income_growth",
            "recurring_income_growth",
            "total_assets_growth",
            "equity_growth",
            "quick_ratio",
            "interest_expense_ratio",
            "total_asset_turnover",
            "receivables_turnover",
            "inventory_turnover",
            "fixed_asset_turnover",
            "equity_turnover",
            "operating_income",
            "net_income",
            "financial_cost",
            "operating_expenses",
            "cash_flow_per_share",
            "pretax_income_per_share",
            "property_plant_equipment",
            "working_capital",
            "current_liabilities",
            "operating_cash_flow_statement",
            "non_current_assets",
            "cash_and_cash_equivalents_increase_decrease",
            "other_payables",
            "capital_amount",
            "common_stock_capital",
            "preferred_stock_capital",
            "total_assets",
            "total_liabilities",
            "equity_parent",
            "source",
            "lineage_json",
            "as_of_date",
        ],
        ["stock_id", "period", "source"],
        [
            "market_segment",
            "report_date",
            "available_date",
            "revenue_growth_yoy",
            "gross_margin",
            "operating_margin",
            "roe",
            "eps",
            "pe",
            "pb",
            "dividend_yield",
            "revenue",
            "debt_ratio",
            "current_ratio",
            "operating_cash_flow",
            "industry_quality_percentile",
            "roa",
            "roa_comprehensive",
            "roe_comprehensive",
            "ebitda",
            "free_cash_flow",
            "ebitda_margin",
            "pretax_margin",
            "net_margin",
            "non_operating_income_revenue_ratio",
            "berry_ratio",
            "operating_expense_ratio",
            "sales_expense_ratio",
            "admin_expense_ratio",
            "rd_expense_ratio",
            "cash_flow_ratio",
            "tax_rate",
            "sales_per_share",
            "operating_income_per_share",
            "comprehensive_income_per_share",
            "liabilities_to_equity",
            "equity_to_assets",
            "gross_margin_growth",
            "operating_income_growth",
            "pretax_income_growth",
            "net_income_growth",
            "recurring_income_growth",
            "total_assets_growth",
            "equity_growth",
            "quick_ratio",
            "interest_expense_ratio",
            "total_asset_turnover",
            "receivables_turnover",
            "inventory_turnover",
            "fixed_asset_turnover",
            "equity_turnover",
            "operating_income",
            "net_income",
            "financial_cost",
            "operating_expenses",
            "cash_flow_per_share",
            "pretax_income_per_share",
            "property_plant_equipment",
            "working_capital",
            "current_liabilities",
            "operating_cash_flow_statement",
            "non_current_assets",
            "cash_and_cash_equivalents_increase_decrease",
            "other_payables",
            "capital_amount",
            "common_stock_capital",
            "preferred_stock_capital",
            "total_assets",
            "total_liabilities",
            "equity_parent",
            "lineage_json",
            "as_of_date",
        ],
        required_columns=["stock_id", "period", "source"],
        rows_per_statement=10,
    ))
    statements.extend(_canonical_row_statements(
        "canonical_broker_flow_daily",
        outputs.canonical_broker_flow_daily,
        ["stock_id", "date", "market_segment", "buy_shares", "sell_shares", "net_shares", "dominant_net_shares", "gross_imbalance_shares", "estimated_amount", "broker_count", "concentration", "source", "lineage_json", "as_of_date"],
        ["stock_id", "date", "source"],
        ["market_segment", "buy_shares", "sell_shares", "net_shares", "dominant_net_shares", "gross_imbalance_shares", "estimated_amount", "broker_count", "concentration", "lineage_json", "as_of_date"],
    ))
    statements.extend(_canonical_row_statements(
        "canonical_broker_rank_daily",
        outputs.canonical_broker_rank_daily,
        ["stock_id", "date", "market_segment", "rank_side", "rank_no", "broker_code", "broker_name", "buy_lots", "sell_lots", "net_lots", "source", "lineage_json", "as_of_date"],
        ["stock_id", "date", "source", "rank_side", "rank_no"],
        ["market_segment", "broker_code", "broker_name", "buy_lots", "sell_lots", "net_lots", "lineage_json", "as_of_date"],
    ))
    if lineage_runs:
        # Ahead of the data rows, so no applied chunk references a lineage_id still unwritten.
        statements[:0] = _row_statements(
            "canonical_lineage_runs",
            [{"lineage_id": key, "lineage_json": value} for key, value in sorted(lineage_runs.items())],
            ["lineage_id", "lineage_json"],
            ["lineage_id"],
            [],
        )
    statements.extend(_taxonomy_stale_row_cleanup_statements(outputs.finlab_taxonomy_tags))
    taxonomy_snapshot = {
        "materialization_id": outputs.generated_at,
        "full_snapshot": not bool(outputs.manifest.get("filters", {}).get("limit_per_dataset")),
    }
    statements.extend(_taxonomy_prune_guard_baseline_statements(
        outputs.finlab_taxonomy_tags, **taxonomy_snapshot, min_retained_ratio=taxonomy_prune_min_retained_ratio()))
    statements.extend(_row_statements(
        "finlab_taxonomy_tags",
        outputs.finlab_taxonomy_tags,
        ["symbol", "tag", "tag_type", "source", "weight", "lineage_json", "as_of_date"],
        ["symbol", "tag", "tag_type", "source"],
        ["weight", "lineage_json", "as_of_date"],
    ))
    statements.extend(_taxonomy_owner_snapshot_cleanup_statements(outputs.finlab_taxonomy_tags, **taxonomy_snapshot))
    statements.extend(_row_statements(
        "data_source_inventory",
        outputs.data_source_inventory,
        ["source", "dataset", "field", "stock_id", "market_segment", "date", "as_of_date", "coverage_status", "freshness_status", "lineage_json"],
        ["source", "dataset", "field", "stock_id", "market_segment", "as_of_date"],
        ["date", "coverage_status", "freshness_status", "lineage_json"],
    ))
    statements.extend(_row_statements(
        "source_quality_metrics",
        outputs.source_quality_metrics,
        ["source", "dataset", "as_of_date", "freshness_status", "missing_rate", "duplicate_rate", "schema_drift_status", "entity_link_confidence", "latest_materialization", "metrics_json"],
        ["source", "dataset", "as_of_date"],
        ["freshness_status", "missing_rate", "duplicate_rate", "schema_drift_status", "entity_link_confidence", "latest_materialization", "metrics_json"],
    ))
    # A run_id is shared by independent lanes, not a dataset/date receipt ID.
    for dataset in sorted(outputs.manifest.get("row_counts", {})):
        dated: dict[str, list[dict[str, Any]]] = {}
        for row in getattr(outputs, dataset, []):
            day = str(row.get("date") or row.get("revenue_month") or row.get("as_of_date") or "undated")[:10]
            dated.setdefault(day, []).append(row)
        for day, rows in sorted(dated.items()) or [("empty", [])]:
            checksum = sha256_json(sorted(rows, key=_json))
            identity = sha256_json([outputs.run_id, dataset, day, outputs.generated_at, checksum,
                                    outputs.manifest.get("filters", {})])
            statements.append(("""
                INSERT OR IGNORE INTO finlab_materialization_receipts_v1
                  (receipt_id,run_id,dataset,data_date,generated_at,row_count,payload_checksum,filters_json,status)
                VALUES (?,?,?,?,?,?,?,?,'write_acknowledged')
            """, [identity, outputs.run_id, dataset, day, outputs.generated_at, len(rows), checksum,
                  _json(outputs.manifest.get("filters", {}))]))

    manifest_sql = _upsert_statement(
        "finlab_materialization_manifest",
        ["run_id", "generated_at", "source_run_id", "artifact_root", "row_counts_json", "freshness_json", "checksum", "status"],
        ["run_id"],
        ["generated_at", "source_run_id", "artifact_root", "row_counts_json", "freshness_json", "checksum", "status"],
    )
    manifest_sql = manifest_sql.replace(
        "row_counts_json=excluded.row_counts_json",
        "row_counts_json=json_patch(finlab_materialization_manifest.row_counts_json, excluded.row_counts_json)",
    )
    statements.append((
        manifest_sql,
        [
            outputs.run_id,
            outputs.generated_at,
            outputs.run_id,
            outputs.artifact_root,
            _json(outputs.manifest.get("row_counts", {})),
            _json({"as_of_date": outputs.generated_at[:10], "filters": outputs.manifest.get("filters", {})}),
            outputs.manifest.get("checksum"),
            "ready",
        ],
    ))
    return statements


def build_market_domain_insert_statements(
    outputs: FinLabCanonicalOutputs,
) -> list[tuple[str, list[Any]]]:
    """Build writes owned by the Market target and forbidden in legacy D1."""
    return _row_statements(
        "finlab_source_sessions_v1", outputs.source_sessions,
        ["session_date", "source_run_id", "positive_close_count", "source_checksum", "observed_at"],
        ["session_date"], [],
    ) + _row_statements(
        "canonical_revenue_observations_v2",
        outputs.canonical_revenue_monthly,
        [
            "stock_id",
            "revenue_month",
            "market_segment",
            "revenue",
            "previous_month_revenue",
            "last_year_month_revenue",
            "mom",
            "yoy",
            "cumulative_revenue",
            "last_year_cumulative_revenue",
            "previous_comparison_pct",
            "source",
            "lineage_json",
            "source_as_of_date",
            "knowledge_time",
            "observation_run_id",
            "payload_checksum",
        ],
        ["stock_id", "revenue_month", "source", "payload_checksum"],
        [],
        required_columns=["knowledge_time", "observation_run_id", "payload_checksum"],
    )


ADJUSTED_REBASE_TOLERANCE = 1e-9
ADJUSTED_VINTAGE_FIELDS = ("adj_close", "adj_open", "open", "high", "low", "close")


def load_adjusted_price_vintage(artifact_root: Path, *, end_date: str | None) -> pl.DataFrame:
    """The run's single adjusted-price capture; empty when the run sealed none."""
    root = Path(artifact_root) / "raw" / "daily_price_full_vintage"
    if not (root / "manifest.json").exists():
        return pl.DataFrame()
    return _join_wide_fields(root, ADJUSTED_VINTAGE_FIELDS, start_date=None, end_date=end_date)


def adjusted_vintage_rows(vintage: pl.DataFrame) -> pl.DataFrame:
    """Vintage rows with all four adjusted prices. The capture has no adjusted
    high/low; one day's OHLC share one factor, so they take adj_close/close."""
    if vintage.is_empty():
        return pl.DataFrame({"stock_id": [], "date": [], "adj_open": [], "adj_high": [], "adj_low": [], "adj_close": []})
    return (
        vintage
        .filter(pl.col("adj_close").is_not_null() & pl.col("adj_open").is_not_null()
                & (pl.col("close") > 0) & pl.col("high").is_not_null() & pl.col("low").is_not_null())
        .with_columns((pl.col("adj_close") / pl.col("close")).alias("_factor"))
        .with_columns((pl.col("high") * pl.col("_factor")).alias("adj_high"),
                      (pl.col("low") * pl.col("_factor")).alias("adj_low"))
        .select("stock_id", "date", "adj_open", "adj_high", "adj_low", "adj_close")
    )


def compute_adjusted_rebase_kbreaks(
    vintage: pl.DataFrame,
    stored_rows: list[dict[str, Any]],
    *,
    symbols: Iterable[str] | None = None,
    tolerance: float = ADJUSTED_REBASE_TOLERANCE,
) -> list[str]:
    """Return sorted trading dates where k(d) = vintage_adj(d) / stored_adj(d) jumps for any symbol.

    A new-basis seam date (where stored_adj already equals vintage_adj -> k=1 while the previous
    trading date was on the old basis -> k!=1) automatically produces a k-break on the seam date.
    """
    rows = adjusted_vintage_rows(vintage)
    if rows.is_empty() or not stored_rows:
        return []
    target_symbols = {str(s) for s in symbols} if symbols is not None else None
    filtered_vintage = rows if target_symbols is None else rows.filter(pl.col("stock_id").is_in(sorted(target_symbols)))
    vintage_map = {
        (str(r["stock_id"]), str(r["date"])): float(r["adj_close"])
        for r in filtered_vintage.select("stock_id", "date", "adj_close").iter_rows(named=True)
    }
    by_symbol: dict[str, list[tuple[str, float]]] = {}
    for row in stored_rows:
        sym = str(row.get("stock_id") or "")
        if not sym or (target_symbols is not None and sym not in target_symbols):
            continue
        dt = str(row.get("date") or "")
        stored_val = row.get("adj_close")
        v_val = vintage_map.get((sym, dt))
        if v_val is None or stored_val is None:
            continue
        try:
            s_float = float(stored_val)
        except (TypeError, ValueError):
            continue
        if not math.isfinite(s_float) or s_float <= 0:
            continue
        k = v_val / s_float
        if not math.isfinite(k):
            continue
        by_symbol.setdefault(sym, []).append((dt, k))
    breaks: set[str] = set()
    for series in by_symbol.values():
        series.sort(key=lambda item: item[0])
        for idx in range(1, len(series)):
            _, prev_k = series[idx - 1]
            cur_date, cur_k = series[idx]
            if abs(cur_k - prev_k) > tolerance:
                breaks.add(cur_date)
    return sorted(breaks)


def build_adjusted_rebase_repair(
    vintage: pl.DataFrame,
    anchor_rows: list[dict[str, Any]],
    *,
    run_id: str,
    source: str = "finlab.price",
    canonical_before: str | None = None,
    symbols: Iterable[str] | None = None,
) -> dict[str, Any]:
    """Rewrite the stored adjusted prices of every stock whose anchor disagrees with this capture.

    FinLab adjusts backward from a fixed series start, so any retroactive vendor
    correction moves the stored rows on the old basis. A disagreeing anchor
    therefore means the stored history is on a stale basis. Each stock's rows in
    the capture are rewritten from it (no pure-ratio assumption; rows older than
    the capture are out of reach); as_of_date is left untouched. Rows on or after
    canonical_before are left to the run's own upsert window. Rows are ordered by
    date per stock, so a stock's latest anchor row is its last canonical write.
    When `symbols` is provided, `repair_rows` and `statements` are emitted only
    for the selected subset while `rebased` still reports all detected symbols.
    """
    rows = adjusted_vintage_rows(vintage)
    anchor_dates = sorted({str(r["date"]) for r in anchor_rows})
    by_key = {(r["stock_id"], r["date"]): r["adj_close"]
              for r in rows.filter(pl.col("date").is_in(anchor_dates)).select("stock_id", "date", "adj_close").iter_rows(named=True)}
    moved: dict[str, tuple[str, float | None]] = {}
    unmatched = 0
    for row in anchor_rows:
        current = by_key.get((str(row["stock_id"]), str(row["date"])))
        stored = row.get("adj_close")
        if current is None or stored is None:
            unmatched += 1
            continue
        stored = float(stored)
        # A zero, negative or non-finite stored price is no basis to compare with: rewrite it from the capture.
        ratio = float(current) / stored if math.isfinite(stored) and stored > 0 else None
        if ratio is None or not math.isfinite(ratio) or abs(ratio - 1.0) > ADJUSTED_REBASE_TOLERANCE:
            # Several anchor dates per stock: keep the latest disagreeing one's factor.
            stock_id = str(row["stock_id"])
            k = ratio if ratio is not None and math.isfinite(ratio) else None
            if stock_id not in moved or str(row["date"]) > moved[stock_id][0]:
                moved[stock_id] = (str(row["date"]), k)
    rebased = [{"stock_id": stock_id, "k": k} for stock_id, (_date, k) in moved.items()]
    all_symbols = sorted(moved)
    selected_symbols = sorted(set(all_symbols) & {str(s) for s in symbols}) if symbols is not None else all_symbols
    repair_rows = rows.filter(pl.col("stock_id").is_in(selected_symbols)).sort(["stock_id", "date"])
    canonical_rows = repair_rows if canonical_before is None else repair_rows.filter(pl.col("date") < canonical_before)
    lineage = _json({"run_id": run_id, "reason": "vendor_adjustment_rebase",
                     "anchor_first": anchor_dates[0] if anchor_dates else None,
                     "anchor_last": anchor_dates[-1] if anchor_dates else None, "anchor_count": len(anchor_dates)})
    statements = [(
        "UPDATE canonical_market_daily SET adj_open=?, adj_high=?, adj_low=?, adj_close=?, "
        "lineage_json=json_set(COALESCE(lineage_json,'{}'),'$.adjusted_rebase_repair',json(?)) "
        "WHERE stock_id=? AND date=? AND source=?",
        [r["adj_open"], r["adj_high"], r["adj_low"], r["adj_close"], lineage, r["stock_id"], r["date"], source],
    ) for r in canonical_rows.iter_rows(named=True)]
    return {
        "anchor_dates": anchor_dates,
        "capture_start": rows.get_column("date").min() if rows.height else None,
        "checked": len(anchor_rows) - unmatched,
        "unmatched": unmatched,
        "rebased": sorted(rebased, key=lambda r: r["stock_id"]),
        "statements": statements,
        "repair_rows": repair_rows,
    }


# ---------------------------------------------------------------------------
# PG-native SQL constants & builders (Card #955 Batch `955-b4`, Phase 1 —
# additive only; NOT wired into live execution).
#
# Shared writers across batches (Phase 2 cutover preconditions):
#   - `market.finlab_taxonomy_tags`: `tools/repair_finlab_taxonomy_owner.py` (PR #902)
#     — shares `FINLAB_TAXONOMY_OWNER_LOCK_KEY = "market:finlab_taxonomy_owner:repair"`
#     via `pg_advisory_xact_lock(hashtext($1::text))` under `SET LOCAL lock_timeout = '5s'`.
#   - `market.source_quality_metrics`: `tools/materialize_external_evidence_once.py` (PR #902),
#     `tools/finlab_macro_context_snapshot.py`, `tools/finlab_v4_remote_backfill.py`.
#   - `core.stocks`: `worker/src/lib/marketScreener.ts` (PR #936, `core:stocks:screener_watchlist`),
#     `worker/src/routes/stocks.ts` (Batch `955-b4`), `worker/src/lib/finlabTaxonomy.ts`,
#     `worker/src/lib/screenerSeedQuality.ts` (PR #902).
# ---------------------------------------------------------------------------

FINLAB_TAXONOMY_OWNER_LOCK_KEY = "market:finlab_taxonomy_owner:repair"
FINLAB_TAXONOMY_OWNER_LOCK_TIMEOUT_PG_SQL = "SET LOCAL lock_timeout = '5s'"
FINLAB_TAXONOMY_OWNER_ADVISORY_LOCK_PG_SQL = "SELECT pg_advisory_xact_lock(hashtext($1::text))"

# Every writer of this table takes the owner lock, the bulk upserts and the
# exact-PK stale-row cleanup included. The prune counts `retained_rows` and then
# deletes every row of another materialization: an upsert run still uncommitted
# at the count is invisible to the guard, but its rows match the DELETE once it
# commits. D1 runs the two batches one after the other, so the guard sees them.
FINLAB_TAXONOMY_OWNER_LOCKED_PG_TABLES: frozenset[str] = frozenset({"finlab_taxonomy_tags"})


def build_finlab_upsert_lock_pg_sql(table: str) -> list[tuple[str, list[Any]]]:
    """Statements to run first in the transaction that writes `table` (empty: no shared lock)."""
    if table not in FINLAB_TAXONOMY_OWNER_LOCKED_PG_TABLES:
        return []
    return [
        (FINLAB_TAXONOMY_OWNER_LOCK_TIMEOUT_PG_SQL, []),
        (FINLAB_TAXONOMY_OWNER_ADVISORY_LOCK_PG_SQL, [FINLAB_TAXONOMY_OWNER_LOCK_KEY]),
    ]

# Standalone row locks (`FOR UPDATE`) and guard `FOR SHARE` executed inside the
# same transaction after `FINLAB_TAXONOMY_OWNER_ADVISORY_LOCK_PG_SQL`:
TAXONOMY_PRUNE_GUARD_RECEIPT_ROW_LOCK_PG_SQL = (
    "SELECT id FROM market.source_quality_metrics "
    "WHERE source = $1 AND dataset = $2 AND as_of_date = $3 "
    "AND latest_materialization = $4 AND freshness_status = 'prune_pending' "
    "ORDER BY id ASC FOR UPDATE"
)

TAXONOMY_PRUNE_GUARD_RECEIPT_SHARE_PG_SQL = (
    "SELECT id FROM market.source_quality_metrics "
    "WHERE source = $1 AND dataset = $2 AND as_of_date = $3 "
    "AND latest_materialization = $4 AND freshness_status = 'prune_applied' "
    "ORDER BY id ASC FOR SHARE"
)

TAXONOMY_PRUNE_STALE_TAGS_ROW_LOCK_PG_SQL = (
    "SELECT legacy_rowid FROM market.finlab_taxonomy_tags "
    "WHERE source = $1 AND tag_type = $2 "
    "AND COALESCE(sv_compat.json_extract(lineage_json, '$.materialization_id'), '') <> $3 "
    "ORDER BY legacy_rowid ASC FOR UPDATE"
)

TAXONOMY_WRONG_OWNER_ROW_LOCK_PG_SQL = (
    "SELECT legacy_rowid FROM market.finlab_taxonomy_tags "
    "WHERE tag_type IN ('industry', 'industry_theme', 'subindustry') "
    "AND NOT ((tag_type = 'industry' AND source = 'finlab.security_categories') "
    "OR (tag_type IN ('industry_theme', 'subindustry') "
    "AND source = 'finlab.security_industry_themes')) "
    "ORDER BY legacy_rowid ASC FOR UPDATE"
)

_FINLAB_PG_TABLE_DOMAIN: dict[str, str] = {
    "stocks": "core",
    "canonical_market_daily": "market",
    "canonical_chip_daily": "market",
    "canonical_institutional_amount_daily": "market",
    "canonical_market_index_daily": "market",
    "canonical_futures_daily": "market",
    "canonical_market_summary_daily": "market",
    "canonical_regime_context_daily": "market",
    "canonical_revenue_monthly": "market",
    "canonical_fundamental_features": "market",
    "canonical_broker_flow_daily": "market",
    "canonical_broker_rank_daily": "market",
    "canonical_lineage_runs": "market",
    "finlab_taxonomy_tags": "market",
    "source_quality_metrics": "market",
    "finlab_source_sessions_v1": "market",
    "canonical_revenue_observations_v2": "market",
    "data_source_inventory": "ops",
    "finlab_materialization_manifest": "ops",
}

_FINLAB_PG_BIGINT_COLS: dict[str, frozenset[str]] = {
    "stocks": frozenset({"id", "in_current_watchlist", "pinned"}),
    "canonical_broker_flow_daily": frozenset({"broker_count"}),
    "canonical_broker_rank_daily": frozenset({"rank_no"}),
    "finlab_source_sessions_v1": frozenset({"positive_close_count"}),
}

_FINLAB_PG_TEXT_COLS: frozenset[str] = frozenset({
    "stock_id",
    "symbol",
    "name",
    "market",
    "listing_market",
    "listed_date",
    "listed_date_source",
    "listing_observed_at",
    "listing_checksum",
    "date",
    "period",
    "revenue_month",
    "report_date",
    "available_date",
    "market_segment",
    "investor",
    "category",
    "contract_month",
    "session",
    "dataset",
    "field",
    "text_value",
    "rank_side",
    "broker_code",
    "broker_name",
    "lineage_id",
    "lineage_json",
    "source",
    "as_of_date",
    "source_as_of_date",
    "knowledge_time",
    "observation_run_id",
    "payload_checksum",
    "tag",
    "tag_type",
    "coverage_status",
    "freshness_status",
    "schema_drift_status",
    "latest_materialization",
    "metrics_json",
    "run_id",
    "generated_at",
    "source_run_id",
    "artifact_root",
    "row_counts_json",
    "freshness_json",
    "checksum",
    "status",
    "session_date",
    "source_checksum",
    "observed_at",
})


def build_finlab_upsert_pg_sql(
    table: str,
    columns: list[str],
    conflict_columns: list[str],
    update_columns: list[str],
    *,
    rows_per_statement: int = 1,
    json_rows: bool = False,
    keep_when_null: tuple[str, ...] = (),
    conflict_where: str | None = None,
    json_patch_columns: tuple[str, ...] = (),
) -> str:
    """PG-native builder matching `_upsert_statement` across all 19 canonical tables.

    Uses RFC 7396 `sv_compat.json_patch(...)` for `json_patch_columns` (never `||`)
    and typed casts on `jsonb_array_elements($1::text::jsonb)` for `json_rows=True`.
    """
    schema = _FINLAB_PG_TABLE_DOMAIN.get(table)
    if schema is None:
        raise ValueError(f"finlab_pg_upsert_table_unknown:{table}")
    if not columns or not conflict_columns:
        raise ValueError("finlab_pg_upsert_columns_required")
    qualified = f"{schema}.{table}"
    column_sql = ", ".join(columns)
    conflict_sql = ", ".join(conflict_columns)
    bigint_cols = _FINLAB_PG_BIGINT_COLS.get(table, frozenset())

    if json_rows:
        select_parts: list[str] = []
        for idx, col in enumerate(columns):
            if col in bigint_cols:
                select_parts.append(f"(j.value->>{idx})::bigint")
            elif col in _FINLAB_PG_TEXT_COLS:
                select_parts.append(f"(j.value->>{idx})")
            else:
                select_parts.append(f"(j.value->>{idx})::double precision")
        values_clause = (
            f"SELECT {', '.join(select_parts)} "
            "FROM jsonb_array_elements($1::text::jsonb) AS j(value)"
        )
    else:
        n_rows = max(1, int(rows_per_statement))
        row_groups: list[str] = []
        p = 1
        for _ in range(n_rows):
            row_groups.append("(" + ", ".join(f"${p + i}" for i in range(len(columns))) + ")")
            p += len(columns)
        values_clause = "VALUES " + ", ".join(row_groups)

    if update_columns:
        update_parts: list[str] = []
        for col in update_columns:
            if col in json_patch_columns:
                update_parts.append(
                    f"{col} = sv_compat.json_patch({qualified}.{col}, EXCLUDED.{col})"
                )
            elif col in keep_when_null:
                update_parts.append(f"{col} = COALESCE(EXCLUDED.{col}, {qualified}.{col})")
            else:
                update_parts.append(f"{col} = EXCLUDED.{col}")
        conflict_action = f"DO UPDATE SET {', '.join(update_parts)}"
        if conflict_where:
            conflict_action += f" WHERE {conflict_where}"
    else:
        conflict_action = "DO NOTHING"

    return " ".join([
        "INSERT INTO",
        qualified,
        f"({column_sql})",
        values_clause,
        f"ON CONFLICT ({conflict_sql})",
        conflict_action,
    ])


TAXONOMY_STALE_ROW_CLEANUP_PG_SQL = (
    "DELETE FROM market.finlab_taxonomy_tags "
    "WHERE symbol = $1 AND tag = $2 AND tag_type = $3 AND source = $4"
)

# Single-parse LATERAL for prior `metrics_json` (`sv_compat.json_valid` guarded).
TAXONOMY_PRUNE_GUARD_BASELINE_PG_SQL = (
    "INSERT INTO market.source_quality_metrics ("
    "source, dataset, as_of_date, freshness_status, latest_materialization, metrics_json"
    ") "
    "SELECT $1, $2, $3, 'prune_pending', $4, "
    "jsonb_build_object("
    "'materialization_id', $5::text, "
    "'min_retained_ratio', $6::double precision, "
    "'group_rows_before', g.n, "
    "'baseline_rows', COALESCE((pj.doc->>'next_baseline_rows')::bigint, (pj.doc->>'baseline_rows')::bigint, g.n), "
    "'baseline_source', COALESCE(pj.doc->>'next_baseline_source', pj.doc->>'baseline_source', 'group_rows_before'), "
    "'prior_consecutive_skips', CASE WHEN p.d = $7 "
    "THEN COALESCE((pj.doc->>'prior_consecutive_skips')::bigint, 0) "
    "ELSE COALESCE((pj.doc->>'consecutive_skips')::bigint, (pj.doc->>'prior_consecutive_skips')::bigint, 0) END"
    ")::text "
    "FROM (SELECT COUNT(*) AS n FROM market.finlab_taxonomy_tags WHERE source = $8 AND tag_type = $9) AS g "
    "LEFT JOIN ("
    "SELECT metrics_json AS m, as_of_date AS d FROM market.source_quality_metrics "
    "WHERE source = $10 AND dataset = $11 ORDER BY as_of_date DESC LIMIT 1"
    ") AS p ON TRUE "
    "LEFT JOIN LATERAL ("
    "SELECT CASE WHEN sv_compat.json_valid(p.m) THEN p.m::jsonb ELSE NULL::jsonb END AS doc"
    ") AS pj ON TRUE "
    "ON CONFLICT (source, dataset, as_of_date) DO UPDATE SET "
    "freshness_status = EXCLUDED.freshness_status, "
    "latest_materialization = EXCLUDED.latest_materialization, "
    "metrics_json = EXCLUDED.metrics_json"
)

TAXONOMY_OWNER_SNAPSHOT_METRICS_UPDATE_PG_SQL = (
    "UPDATE market.source_quality_metrics "
    "SET metrics_json = ("
    "CASE WHEN sv_compat.json_valid(metrics_json) THEN metrics_json::jsonb ELSE '{}'::jsonb END || "
    "jsonb_build_object("
    "'retained_rows', ("
    "SELECT COUNT(*) FROM market.finlab_taxonomy_tags "
    "WHERE source = $1 AND tag_type = $2 "
    "AND COALESCE(sv_compat.json_extract(lineage_json, '$.materialization_id'), '') = $3"
    "), "
    "'group_rows_after_upsert', ("
    "SELECT COUNT(*) FROM market.finlab_taxonomy_tags WHERE source = $4 AND tag_type = $5"
    ")"
    ")"
    ")::text "
    "WHERE source = $6 AND dataset = $7 AND as_of_date = $8 "
    "AND latest_materialization = $9 AND freshness_status = 'prune_pending'"
)

# Single-parse MATERIALIZED CTE on `metrics_json` with explicit NULL-propagating
# 2-arg MAX(retained_rows, baseline_rows) matching SQLite semantics.
TAXONOMY_OWNER_SNAPSHOT_DECISION_UPDATE_PG_SQL = (
    "WITH parsed AS MATERIALIZED ("
    "SELECT id, doc, "
    "(doc->>'retained_rows')::double precision AS retained_rows, "
    "(doc->>'min_retained_ratio')::double precision AS min_retained_ratio, "
    "(doc->>'baseline_rows')::double precision AS baseline_rows, "
    "(doc->>'prior_consecutive_skips')::bigint AS prior_consecutive_skips "
    "FROM ("
    "SELECT id, CASE WHEN sv_compat.json_valid(metrics_json) THEN metrics_json::jsonb ELSE NULL::jsonb END AS doc "
    "FROM market.source_quality_metrics "
    "WHERE source = $1 AND dataset = $2 AND as_of_date = $3 "
    "AND latest_materialization = $4 AND freshness_status = 'prune_pending'"
    ") AS raw_rows"
    ") "
    "UPDATE market.source_quality_metrics AS m "
    "SET freshness_status = CASE "
    "WHEN p.retained_rows >= p.min_retained_ratio * p.baseline_rows THEN 'prune_applied' "
    "ELSE 'prune_skipped' END, "
    "metrics_json = ("
    "COALESCE(p.doc, '{}'::jsonb) || jsonb_build_object("
    "'consecutive_skips', CASE "
    "WHEN p.retained_rows >= p.min_retained_ratio * p.baseline_rows THEN 0 "
    "ELSE p.prior_consecutive_skips + 1 END, "
    "'next_baseline_rows', CASE "
    "WHEN p.min_retained_ratio = 0 THEN (p.doc->'retained_rows') "
    "WHEN p.retained_rows >= p.min_retained_ratio * p.baseline_rows THEN "
    "CASE WHEN p.retained_rows IS NULL OR p.baseline_rows IS NULL THEN 'null'::jsonb "
    "WHEN p.retained_rows >= p.baseline_rows THEN (p.doc->'retained_rows') "
    "ELSE (p.doc->'baseline_rows') END "
    "ELSE (p.doc->'baseline_rows') END, "
    "'next_baseline_source', CASE "
    "WHEN p.min_retained_ratio = 0 THEN to_jsonb('accepted_snapshot'::text) "
    "WHEN p.retained_rows >= p.min_retained_ratio * p.baseline_rows "
    "AND p.retained_rows > p.baseline_rows THEN to_jsonb('last_applied_snapshot'::text) "
    "ELSE COALESCE(p.doc->'baseline_source', 'null'::jsonb) END"
    ")"
    ")::text "
    "FROM parsed AS p "
    "WHERE m.id = p.id"
)

TAXONOMY_OWNER_SNAPSHOT_PRUNE_DELETE_PG_SQL = (
    "DELETE FROM market.finlab_taxonomy_tags "
    "WHERE source = $1 AND tag_type = $2 "
    "AND COALESCE(sv_compat.json_extract(lineage_json, '$.materialization_id'), '') <> $3 "
    "AND EXISTS ("
    "SELECT 1 FROM market.source_quality_metrics "
    "WHERE source = $4 AND dataset = $5 AND as_of_date = $6 "
    "AND latest_materialization = $7 AND freshness_status = 'prune_applied'"
    ")"
)

TAXONOMY_OWNER_WRONG_SOURCE_DELETE_PG_SQL = (
    "DELETE FROM market.finlab_taxonomy_tags "
    "WHERE tag_type IN ('industry', 'industry_theme', 'subindustry') "
    "AND NOT ((tag_type = 'industry' AND source = 'finlab.security_categories') "
    "OR (tag_type IN ('industry_theme', 'subindustry') "
    "AND source = 'finlab.security_industry_themes'))"
)

TAXONOMY_PRUNE_GUARD_RECEIPT_QUERY_PG_SQL = (
    "SELECT source, dataset, freshness_status, metrics_json "
    "FROM market.source_quality_metrics "
    "WHERE dataset ILIKE $1 AND as_of_date = $2 AND latest_materialization = $3 "
    "ORDER BY id ASC LIMIT 50"
)

TAXONOMY_PRUNE_SKIP_LOG_INSERT_PG_SQL = (
    "INSERT INTO ops.system_logs (level, cron_name, message, meta, created_at) "
    "VALUES ($1, $2, $3, $4, to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'))"
)

FINLAB_MATERIALIZATION_RECEIPT_INSERT_PG_SQL = (
    "INSERT INTO ops.finlab_materialization_receipts_v1 "
    "(receipt_id, run_id, dataset, data_date, generated_at, row_count, "
    "payload_checksum, filters_json, status) "
    "VALUES ($1, $2, $3, $4, $5, $6, $7, $8, 'write_acknowledged') "
    "ON CONFLICT (receipt_id) DO NOTHING"
)

ADJUSTED_REBASE_REPAIR_UPDATE_PG_SQL = (
    "UPDATE market.canonical_market_daily "
    "SET adj_open = $1, adj_high = $2, adj_low = $3, adj_close = $4, "
    "lineage_json = jsonb_set("
    "CASE WHEN sv_compat.json_valid(lineage_json) THEN lineage_json::jsonb ELSE '{}'::jsonb END, "
    "'{adjusted_rebase_repair}', $5::text::jsonb, true"
    ")::text "
    "WHERE stock_id = $6 AND date = $7 AND source = $8"
)
