"""Collect capture contract gaps before stock loading or indicator computation.

This checks manifests and object presence. Existing value, calendar, availability,
feature and model admission checks remain mandatory after this inventory passes.
"""
from __future__ import annotations

import hashlib
import json
from datetime import date

from services.training_auxiliary_capture import DAILY_FIELDS, FIELDS
from services.training_source_preflight import _sealed_manifest

# Same breadth threshold the official training calendar uses for a price session.
HISTORY_MIN_SYMBOLS = 100

# Market-level official foreign institutional amount contract (#747 / #753):
# Official TWSE BFI82U + TPEx summary amounts (excluding foreign dealers and
# excluding TPEx bond ETFs 00xxxB). Market-level foreign values MUST NOT be
# derived by summing per-stock shares (#38 owns per-stock shares in L3
# `chip_diversity_full_vintage`; #747/#753 owns official market amounts here).
INSTITUTIONAL_AMOUNT_SUMMARY_SCHEMA = "finlab-institutional-amount-summary-single-capture-v1"
INSTITUTIONAL_AMOUNT_SUMMARY_FIELDS = ("buy_amount", "sell_amount", "net_amount")
OFFICIAL_MARKET_FOREIGN_AMOUNT_COLUMNS = (
    "上市外資及陸資(不含外資自營商)",
    "上櫃外資及陸資(不含自營商)",
)


def first_market_amount_covered_date(raw: bytes) -> tuple[str | None, list[str]]:
    """Market-level official foreign amount parquet: first date where both TWSE & TPEx ex-dealer columns are finite.

    Returns (first_date, actual_non_date_columns) so callers fail closed if columns deviate
    from OFFICIAL_MARKET_FOREIGN_AMOUNT_COLUMNS (e.g. re-introducing foreign_dealer or OTC subtotal).
    """
    import io
    import polars as pl
    frame = pl.read_parquet(io.BytesIO(raw))
    if "date" not in frame.columns:
        return None, [c for c in frame.columns if c != "date"]
    value_cols = [c for c in frame.columns if c != "date"]
    if value_cols != list(OFFICIAL_MARKET_FOREIGN_AMOUNT_COLUMNS):
        return None, value_cols
    listed = pl.col(OFFICIAL_MARKET_FOREIGN_AMOUNT_COLUMNS[0]).cast(pl.Float64, strict=False)
    otc = pl.col(OFFICIAL_MARKET_FOREIGN_AMOUNT_COLUMNS[1]).cast(pl.Float64, strict=False)
    days = (frame.select(pl.col("date").cast(pl.String).str.slice(0, 10).alias("date"),
                         (listed.is_finite() & otc.is_finite()).fill_null(False).alias("ok"))
            .filter(pl.col("ok"))["date"])
    return (days.min() if len(days) else None), value_cols


def first_covered_date(raw: bytes, *, positive: bool) -> str | None:
    """First date on which at least HISTORY_MIN_SYMBOLS symbols carry a usable value."""
    import io
    import polars as pl
    frame = pl.read_parquet(io.BytesIO(raw))
    if "date" not in frame.columns:
        return None
    usable = []
    for column in (c for c in frame.columns if c != "date"):
        value = pl.col(column).cast(pl.Float64, strict=False)
        usable.append((value.is_finite() & (value > 0 if positive else pl.lit(True))).fill_null(False).cast(pl.Int32))
    if not usable:
        return None
    counts = frame.select(pl.col("date").cast(pl.String).str.slice(0, 10), pl.sum_horizontal(usable).alias("n"))
    days = counts.filter(pl.col("n") >= HISTORY_MIN_SYMBOLS)["date"]
    return days.min() if len(days) else None


def first_long_covered_date(raw: bytes) -> str | None:
    """Long (date, symbol) capture: first date with HISTORY_MIN_SYMBOLS distinct symbols."""
    import io
    import polars as pl
    frame = pl.read_parquet(io.BytesIO(raw), columns=["date", "symbol"])
    counts = (frame.with_columns(pl.col("date").cast(pl.String).str.slice(0, 10))
              .group_by("date").agg(pl.col("symbol").n_unique().alias("n")))
    days = counts.filter(pl.col("n") >= HISTORY_MIN_SYMBOLS)["date"]
    return days.min() if len(days) else None


def inspect_capture_inventory(bucket, *, sequence_gcs_prefix: str, run_date: str, inference_only: bool = False,
                              per_field_auxiliary: bool = False, require_aligned_history: bool = False) -> dict:
    sequence = _sealed_manifest(bucket, sequence_gcs_prefix, "sequence_manifest.json", compact=True)
    daily = [r for r in sequence.get("lane_reports", []) if r.get("lane") == "daily_price"]
    if len(daily) != 1 or not isinstance(daily[0].get("source_uri"), dict):
        raise ValueError("capture_inventory_single_price_source_required")
    source = daily[0]["source_uri"]
    uri = source.get("close", "")
    if (not uri.startswith(f"gs://{bucket.name}/")
            or not uri.endswith(("/daily_price_full_vintage/close.parquet", "/daily_price_full_vintage/adj_close.parquet"))):
        raise ValueError("capture_inventory_price_uri_invalid")
    price_root = uri.split("/", 3)[3].rsplit("/", 1)[0]
    raw_root = price_root.rsplit("/", 1)[0]
    # One bounded prefix listing, not one API request per missing file.
    present = {blob.name for blob in bucket.list_blobs(prefix=raw_root + "/")}
    issues, manifests = [], {}

    def issue(code, path, **extra):
        issues.append({"code": code, "path": path, **extra})

    def require_file(path):
        if path not in present:
            issue("object_missing", path)

    def manifest(folder, filename, schema, *, end_key="end_date"):
        path = f"{raw_root}/{folder}/{filename}"
        if path not in present:
            issue("manifest_missing", path)
            return {}
        raw = bucket.blob(path).download_as_bytes()
        manifests[path] = hashlib.sha256(raw).hexdigest()
        try:
            value = json.loads(raw)
        except (ValueError, UnicodeDecodeError):
            issue("manifest_invalid_json", path)
            return {}
        if not isinstance(value, dict):
            issue("manifest_invalid_shape", path)
            return {}
        if value.get("schema_version") != schema:
            issue("manifest_schema_mismatch", path)
        if value.get("capture_id") != source.get("capture_id") or not source.get("capture_id"):
            issue("capture_identity_mismatch", path)
        if value.get(end_key) != run_date:
            issue("capture_date_mismatch", path, expected=run_date, actual=value.get(end_key))
        return value

    def sha_required(value, path, field):
        if not isinstance(value, str) or len(value) != 64 or any(c not in "0123456789abcdef" for c in value):
            issue("field_checksum_missing_or_invalid", path, field=field)

    price = manifest("daily_price_full_vintage", "manifest.json", "finlab-adjusted-price-single-capture-v1")
    for field in ("open", "high", "low", "close", "volume", "value", "adj_close", "adj_open", "market_value"):
        path = f"{price_root}/{field}.parquet"
        require_file(path)
        sha_required(price.get("checksums", {}).get(field), path, field)
    for field in ("adj_close", "adj_open"):
        if price.get("checksums", {}).get(field) != source.get("checksums", {}).get(field):
            issue("sequence_price_checksum_mismatch", price_root + "/manifest.json", field=field)
    for filename in ("training_calendar.json", "training_breadth.json"):
        require_file(price_root + "/" + filename)
    # Legacy price manifests omit a history start. Verify and project only the
    # close date column; no indicators or per-stock Python panels are built.
    price_start = price.get("start_date")
    close_path = price_root + "/close.parquet"
    if not price_start and close_path in present:
        import io
        import polars as pl
        raw = bucket.blob(close_path).download_as_bytes()
        if hashlib.sha256(raw).hexdigest() != price.get("checksums", {}).get("close"):
            issue("price_calendar_content_checksum_mismatch", close_path)
        else:
            try:
                days = pl.read_parquet(io.BytesIO(raw), columns=["date"])["date"].cast(pl.String).str.slice(0, 10)
                if not len(days) or days.null_count() or days.is_duplicated().any():
                    raise ValueError("empty, duplicate or null dates")
                for day in days:
                    date.fromisoformat(day)
                price_start = days.min()
            except (ValueError, TypeError, pl.exceptions.PolarsError):
                issue("price_calendar_dates_invalid", close_path)

    folder = "chip_diversity_full_vintage"
    institutional = manifest(folder, "manifest.json", "finlab-institutional-single-capture-v1")
    for field in ("foreign_net", "trust_net", "dealer_self_net", "dealer_hedge_net"):
        path = f"{raw_root}/{folder}/{field}.parquet"
        require_file(path)
        sha_required(institutional.get("checksums", {}).get(field), path, field)

    aligned_price_start = None
    if require_aligned_history and not inference_only:
        # R33: a source that starts after the price vintage would leave early rows null
        # for imputation to fill. Block before stock loading instead.
        from services.training_session_calendar import price_session_dates

        def verified(path, expected):
            if path not in present or not isinstance(expected, str):
                return None
            raw = bucket.blob(path).download_as_bytes()
            if hashlib.sha256(raw).hexdigest() != expected:
                issue("field_content_checksum_mismatch", path)
                return None
            return raw

        close_raw = verified(close_path, price.get("checksums", {}).get("close"))
        try:
            vintage_start = min(price_session_dates(close_raw)) if close_raw is not None else None
        except ValueError:
            vintage_start = None
        aligned_price_start = vintage_start
        if vintage_start is None:
            issue("r33_price_vintage_start_unverified", close_path)
        else:
            sources = [("market_value", price_root, price.get("checksums", {}), True)]
            sources += [(field, f"{raw_root}/chip_diversity_full_vintage", institutional.get("checksums", {}), False)
                        for field in ("foreign_net", "trust_net", "dealer_self_net", "dealer_hedge_net")]
            for source_name, root, checksums, positive in sources:
                path = f"{root}/{source_name}.parquet"
                raw = verified(path, checksums.get(source_name))
                if raw is None:
                    continue  # absence and checksum gaps are already reported above
                source_start = first_covered_date(raw, positive=positive)
                if source_start is None or source_start > vintage_start:
                    issue("r33_source_history_starts_after_price:" + source_name, path, source=source_name,
                          source_start=source_start, price_start=vintage_start)

    def check_institutional_amount_summary(*, check_history: bool) -> None:
        amount_folder = "institutional_amount_summary_full_vintage"
        amount_manifest = manifest(amount_folder, "manifest.json", INSTITUTIONAL_AMOUNT_SUMMARY_SCHEMA)
        if amount_manifest and amount_manifest.get("columns") != list(OFFICIAL_MARKET_FOREIGN_AMOUNT_COLUMNS):
            issue("official_foreign_columns_mismatch", f"{raw_root}/{amount_folder}/manifest.json",
                  expected=list(OFFICIAL_MARKET_FOREIGN_AMOUNT_COLUMNS), actual=amount_manifest.get("columns"))
        for field in INSTITUTIONAL_AMOUNT_SUMMARY_FIELDS:
            path = f"{raw_root}/{amount_folder}/{field}.parquet"
            require_file(path)
            sha_required(amount_manifest.get("checksums", {}).get(field), path, field)
        if check_history and aligned_price_start:
            net_path = f"{raw_root}/{amount_folder}/net_amount.parquet"
            expected_sha = amount_manifest.get("checksums", {}).get("net_amount")
            if net_path in present and isinstance(expected_sha, str):
                raw = bucket.blob(net_path).download_as_bytes()
                if hashlib.sha256(raw).hexdigest() != expected_sha:
                    issue("field_content_checksum_mismatch", net_path)
                else:
                    source_start, actual_cols = first_market_amount_covered_date(raw)
                    if actual_cols != list(OFFICIAL_MARKET_FOREIGN_AMOUNT_COLUMNS):
                        issue("official_foreign_columns_mismatch", net_path,
                              expected=list(OFFICIAL_MARKET_FOREIGN_AMOUNT_COLUMNS), actual=actual_cols)
                    elif source_start is None or source_start > aligned_price_start:
                        issue("r33_source_history_starts_after_price:institutional_amount_summary", net_path,
                              source="institutional_amount_summary", source_start=source_start,
                              price_start=aligned_price_start)

    composition = None
    if inference_only:
        from services.daily_inference_composition import load_composition, read_frame
        composition = load_composition(bucket, price_capture={
            "capture_id":source["capture_id"],
            "capture_manifest_path":price_root+"/manifest.json",
            "capture_manifest_sha256":manifests.get(price_root+"/manifest.json")},run_date=run_date)
    if composition is not None:
        # When a post-PR-1 daily capture seals institutional_amount_summary_full_vintage,
        # validate its manifest, checksums, and official ex-dealer columns immediately;
        # pre-PR-2 inference remains unblocked on legacy captures that predate PR-1.
        if f"{raw_root}/institutional_amount_summary_full_vintage/manifest.json" in present:
            check_institutional_amount_summary(check_history=False)
        for group in ("auxiliary", "long"):
            for field, item in composition[group].items():
                try:
                    frame=read_frame(bucket,item,run_date=run_date)
                    if field in DAILY_FIELDS and price_start and frame["date"].min()>price_start:
                        issue("daily_history_starts_after_price_capture",item["path"],field=field)
                except Exception as exc:
                    issue("composition_field_invalid",item.get("path"),field=field,detail=str(exc))
        return {"schema_version":"capture-inventory-preflight-v1",
                "status":"blocked" if issues else "inventory_ready",
                "capture_id":source["capture_id"],"business_date":run_date,
                "sequence_manifest_checksum":sequence["manifest_checksum"],
                "manifest_sha256":manifests,"issues":issues,
                "inference_composition_sha256":composition["manifest_sha256"],
                "value_validation_complete":False,"model_admitted":False}

    check_institutional_amount_summary(check_history=require_aligned_history)

    folder = "training_auxiliary_full_vintage"
    field_captures = None
    if per_field_auxiliary:
        # R33: each field's own latest content-addressed capture, which may predate the price capture.
        from services.training_auxiliary_capture import select_field_captures
        try:
            field_captures = select_field_captures(bucket, price_capture={
                "capture_manifest_path": price_root + "/manifest.json"}, run_date=run_date)
        except ValueError as exc:
            issue("auxiliary_field_capture_unresolved", f"{raw_root}/{folder}", detail=str(exc))
            field_captures = {}
        auxiliary = {"fields": {k: v["meta"] for k, v in field_captures.items()}}
    else:
        auxiliary = manifest(folder, "manifest.json", "finlab-training-auxiliary-single-capture-v1")
    for field in FIELDS:
        if field_captures is None:
            path = f"{raw_root}/{folder}/{field}.parquet"
            require_file(path)
        elif field in field_captures:
            path = field_captures[field]["capture_manifest_path"].rsplit("/", 1)[0] + f"/{field}.parquet"
            if not bucket.blob(path).exists():
                issue("object_missing", path)
        else:
            continue
        spec = (auxiliary.get("fields") or {}).get(field) or {}
        sha_required(spec.get("sha256"), path, field)
        if field in DAILY_FIELDS and spec and price_start:
            try:
                if date.fromisoformat(spec["start_date"]) > date.fromisoformat(price_start):
                    issue("daily_history_starts_after_price_capture", path,
                          price_start=price_start, source_start=spec["start_date"])
            except (KeyError, TypeError, ValueError):
                issue("daily_history_start_invalid", path)

    folder = "training_long_full_vintage"
    for name in ("broker", "holding"):
        meta = manifest(folder, name + ".json", "training-long-source-capture-v1", end_key="end")
        path = f"{raw_root}/{folder}/{name}.parquet"
        require_file(path)
        sha_required(meta.get("sha256"), path, name)
        if meta and meta.get("source") != name:
            issue("long_source_owner_mismatch", path)
        if name == "broker" and aligned_price_start and path in present and isinstance(meta.get("sha256"), str):
            raw = bucket.blob(path).download_as_bytes()
            if hashlib.sha256(raw).hexdigest() != meta["sha256"]:
                issue("field_content_checksum_mismatch", path)
            else:
                source_start = first_long_covered_date(raw)
                if source_start is None or source_start > aligned_price_start:
                    issue("r33_source_history_starts_after_price:broker", path, source="broker",
                          source_start=source_start, price_start=aligned_price_start)

    result = {"schema_version": "capture-inventory-preflight-v1",
              "status": "blocked" if issues else "inventory_ready",
              "capture_id": source.get("capture_id"), "business_date": run_date,
              "sequence_manifest_checksum": sequence["manifest_checksum"],
              "manifest_sha256": manifests, "issues": issues,
              "value_validation_complete": False, "model_admitted": False}
    if field_captures is not None:
        result["auxiliary_field_captures"] = {k: {key: v[key] for key in ("capture_id", "capture_manifest_path", "capture_manifest_sha256")}
                                              for k, v in field_captures.items()}
    return result
