"""Build l3_monthly_nonregression paired OOF series, provenance, and diagnostics.

Default mode reads sealed GCS cohort artifacts and writes ONLY to local --out <dir>.
Passing --upload performs a write-once GCS upload (if_generation_match=0) to
r33/auto_promotion/<new_cohort>/nonregression_series.json.

Bucket name is read from --bucket or env GCS_BUCKET_NAME (never hardcoded).
Cost comes from the new cohort's sealed oof_checks.json gate_cost receipt.
Policy thresholds (min_paired_days, min_upper_bound, hac_level) come from --policy.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

_ML_CONTROLLER = Path(__file__).resolve().parents[1]
if str(_ML_CONTROLLER) not in sys.path:
    sys.path.insert(0, str(_ML_CONTROLLER))

from services.active8_oof_cohort_materializer import load_oof_prediction_rows, load_verified_oof_manifest
from services.r33_calibration_job import load_l2_pool
from services.r33_degradation_check import (
    MIN_RESIDUAL_IC_POOL_ROWS,
    MIN_RESIDUAL_STD,
    NEUTRALIZER_COLUMNS,
    PROVENANCE_SCHEMA,
    build_series,
    extract_gate_round_trip_cost,
    extract_serving_model_order,
    load_l3_policy_thresholds,
    load_prep_neutralizer_factors,
    load_pool_from_json,
    price_derived_neutralizers,
)
from services.r33_monthly_lifecycle import BUNDLE_PREFIX, load_raw_open_close, oof_frame
from services.r33_oof_checks import entry_limit_up_rows
from services.r33_roster_selection import candidate_oof

AUTO_PROMOTION_PREFIX = "r33/auto_promotion"


def _sha256(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def _read_gcs_json(bucket: Any, path: str) -> tuple[Any, str]:
    raw = bucket.blob(path).download_as_bytes()
    return json.loads(raw.decode("utf-8").lstrip("\ufeff")), _sha256(raw)


def _write_json(path: Path, payload: Any) -> str:
    text = json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True, allow_nan=False) + "\n"
    raw = text.encode("utf-8")
    path.write_bytes(raw)
    return _sha256(raw)


def _program_source_sha() -> str:
    env_sha = str(os.environ.get("STOCKVISION_SOURCE_SHA") or "").strip().lower()
    if len(env_sha) == 40 and all(c in "0123456789abcdef" for c in env_sha):
        return env_sha
    try:
        out = subprocess.check_output(
            ["git", "rev-parse", "HEAD"],
            cwd=str(_ML_CONTROLLER.parent),
            stderr=subprocess.DEVNULL,
            text=True,
        ).strip()
        if len(out) == 40:
            return out
    except Exception:
        pass
    return "unknown"


def _load_serving_model_order(
    source: str,
    *,
    bucket: Any,
    prev_cohort: str,
    storage_client: Any = None,
) -> tuple[tuple[str, ...], dict[str, Any]]:
    if source == "prev-bundle":
        blob_path = f"{BUNDLE_PREFIX}/{prev_cohort}/bundle.json"
        payload, sha = _read_gcs_json(bucket, blob_path)
        return extract_serving_model_order(payload), {"source": f"gcs:{blob_path}", "sha256": sha}

    if source.startswith("gs://"):
        without_scheme = source[len("gs://") :]
        parts = without_scheme.split("/", 1)
        if len(parts) != 2 or not parts[0] or not parts[1]:
            raise ValueError(f"invalid_gcs_uri:{source}")
        target_bucket_name, blob_path = parts
        if getattr(bucket, "name", None) == target_bucket_name:
            target_bucket = bucket
        elif storage_client is not None:
            target_bucket = storage_client.bucket(target_bucket_name)
        else:
            from google.cloud import storage

            target_bucket = storage.Client().bucket(target_bucket_name)
        payload, sha = _read_gcs_json(target_bucket, blob_path)
        return extract_serving_model_order(payload), {"source": source, "sha256": sha}

    local_path = Path(source)
    if local_path.is_file():
        raw = local_path.read_bytes()
        payload = json.loads(raw.decode("utf-8").lstrip("\ufeff"))
        return extract_serving_model_order(payload), {"source": f"file:{local_path}", "sha256": _sha256(raw)}

    payload, sha = _read_gcs_json(bucket, source.lstrip("/"))
    return extract_serving_model_order(payload), {"source": f"gcs:{source.lstrip('/')}", "sha256": sha}


def _load_cohort_oof(
    bucket: Any,
    bundle: dict[str, Any],
) -> tuple[dict[str, Any], Any, Any, dict[str, Any]]:
    manifest, _ = load_verified_oof_manifest(
        bundle["manifest_path"], bucket=bucket, require_formal_lineage=True
    )
    preds = load_oof_prediction_rows(manifest, bucket=bucket)
    dates = sorted({str(row["prediction_date"])[:10] for row in preds})
    if not dates:
        raise ValueError(f"cohort_oof_empty:{bundle.get('cohort_id')}")
    prices, price_receipt = load_raw_open_close(
        bucket, manifest["sequence_gcs_prefix"], start=dates[0]
    )
    family = oof_frame(preds, entry_limit_up_rows(prices))
    oof, _, _ = candidate_oof(manifest, bucket=bucket, family=family)
    return manifest, oof, prices, price_receipt


def run_build(
    *,
    bucket: Any,
    new_cohort: str,
    prev_cohort: str,
    serving_model_order_source: str,
    out_dir: Path,
    policy_path: Path | None = None,
    pool_json_path: Path | None = None,
    ops_query: Any = None,
    upload: bool = False,
    storage_client: Any = None,
) -> dict[str, Any]:
    """Execute end-to-end build against a GCS bucket handle (injectable for unit tests)."""
    new_prefix = f"{BUNDLE_PREFIX}/{new_cohort}"
    prev_prefix = f"{BUNDLE_PREFIX}/{prev_cohort}"

    new_bundle, new_bundle_sha = _read_gcs_json(bucket, f"{new_prefix}/bundle.json")
    prev_bundle, prev_bundle_sha = _read_gcs_json(bucket, f"{prev_prefix}/bundle.json")
    new_oof_checks, new_oof_checks_sha = _read_gcs_json(bucket, f"{new_prefix}/oof_checks.json")
    new_selection, new_selection_sha = _read_gcs_json(bucket, f"{new_prefix}/roster_selection.json")

    round_trip_cost, gate_cost_receipt = extract_gate_round_trip_cost(new_oof_checks)
    if (
        new_oof_checks.get("manifest_checksum")
        and new_bundle.get("manifest_checksum")
        and new_oof_checks["manifest_checksum"] != new_bundle["manifest_checksum"]
    ):
        raise ValueError("new_oof_checks_bundle_manifest_mismatch")
    new_models = extract_serving_model_order(new_selection)
    if (new_bundle.get("calibration") or {}).get("model_order"):
        bundle_models = extract_serving_model_order(new_bundle)
        if bundle_models != new_models:
            raise ValueError("new_bundle_roster_selection_mismatch")
    serving_models, serving_source_receipt = _load_serving_model_order(
        serving_model_order_source,
        bucket=bucket,
        prev_cohort=prev_cohort,
        storage_client=storage_client,
    )

    l3_policy, policy_sha = load_l3_policy_thresholds(policy_path)

    new_manifest, new_oof, new_prices, new_price_receipt = _load_cohort_oof(bucket, new_bundle)
    prev_manifest, prev_oof, prev_prices, prev_price_receipt = _load_cohort_oof(bucket, prev_bundle)

    new_dates = sorted(set(new_oof["prediction_date"].to_numpy().astype(str)))
    prev_dates = sorted(set(prev_oof["prediction_date"].to_numpy().astype(str)))
    all_dates = sorted(set(new_dates) | set(prev_dates))
    oof_end = new_dates[-1]

    sealed_pool_sha = ((new_oof_checks.get("pool") or {}).get("membership_sha256")) or (
        ((new_bundle.get("calibration") or {}).get("inputs") or {}).get("pool") or {}
    ).get("membership_sha256")

    if pool_json_path is not None:
        pool_by_date, pool_receipt = load_pool_from_json(pool_json_path)
    else:
        if ops_query is None:
            from services.d1_domain_client import D1DataDomain, client_proxy_for_domain

            ops_query = client_proxy_for_domain(D1DataDomain.OPS).query
        pool_by_date, pool_receipt = load_l2_pool(ops_query, start=all_dates[0], end=all_dates[-1])

    # Verify the new cohort's date slice matches its sealed pool membership sha256 when available.
    if sealed_pool_sha:
        from services.r33_isotonic_calibration import checksum as canonical_checksum

        new_slice = {d: sorted(pool_by_date[d]) for d in sorted(pool_by_date) if new_dates[0] <= d <= new_dates[-1]}
        actual_new_sha = canonical_checksum(new_slice)
        if actual_new_sha != sealed_pool_sha:
            raise ValueError(f"pool_membership_sha256_mismatch:{actual_new_sha}!={sealed_pool_sha}")

    new_factors, new_prep_receipt = load_prep_neutralizer_factors(
        bucket, new_manifest["prep_gcs_prefix"], dates=set(new_dates)
    )
    prev_factors, prev_prep_receipt = load_prep_neutralizer_factors(
        bucket, prev_manifest["prep_gcs_prefix"], dates=set(prev_dates)
    )

    arm_eval_new = price_derived_neutralizers(new_prices) if new_prices is not None and new_prices.height else None
    arm_eval_prev = price_derived_neutralizers(prev_prices) if prev_prices is not None and prev_prices.height else None

    series_payload, diag_payload = build_series(
        cohort_id=new_cohort,
        lifecycle_receipt_sha256=new_bundle_sha,
        new_oof=new_oof,
        prev_oof=prev_oof,
        new_models=new_models,
        serving_models=serving_models,
        pool_by_date=pool_by_date,
        new_factors=new_factors,
        prev_factors=prev_factors,
        round_trip_cost=round_trip_cost,
        new_manifest=new_manifest,
        prev_manifest=prev_manifest,
        arm_eval_new_factors=arm_eval_new,
        arm_eval_prev_factors=arm_eval_prev,
        hac_level=l3_policy["hac_level"] if l3_policy else None,
        min_paired_days=l3_policy["min_paired_days"] if l3_policy else None,
        min_upper_bound=l3_policy["min_upper_bound"] if l3_policy else None,
    )

    out_dir.mkdir(parents=True, exist_ok=True)
    series_path = out_dir / "series.json"
    diag_path = out_dir / "diagnostics.json"
    prov_path = out_dir / "provenance.json"

    series_sha = _write_json(series_path, series_payload)
    diag_sha = _write_json(diag_path, diag_payload)

    degradation_mod_path = _ML_CONTROLLER / "services" / "r33_degradation_check.py"
    cli_mod_path = Path(__file__).resolve()
    provenance_payload = {
        "schema_version": PROVENANCE_SCHEMA,
        "generated_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "new_cohort_id": new_cohort,
        "prev_cohort_id": prev_cohort,
        "lifecycle_receipt_sha256": new_bundle_sha,
        "new_bundle_sha256": new_bundle_sha,
        "prev_bundle_sha256": prev_bundle_sha,
        "oof_end": oof_end,
        "new_oof_date_range": [new_dates[0], new_dates[-1]],
        "prev_oof_date_range": [prev_dates[0], prev_dates[-1]],
        "new_models": list(new_models),
        "serving_models": list(serving_models),
        "serving_model_order_source": serving_source_receipt,
        "gate_cost_receipt": gate_cost_receipt,
        "neutralizer_definition": {
            "columns": list(NEUTRALIZER_COLUMNS),
            "transform": (
                "y = z(rank(score)); X = [1, z(return_5d), z(l1_return20d), z(BETA_60)] "
                "with NaN->0 after cross-sectional z-score; OLS residual; Spearman(resid, excess)"
            ),
            "min_pool_rows": MIN_RESIDUAL_IC_POOL_ROWS,
            "min_residual_std": MIN_RESIDUAL_STD,
            "source": "cohort canonical adjusted prep feature panel",
        },
        "inputs": {
            "new_bundle_path": f"{new_prefix}/bundle.json",
            "new_bundle_sha256": new_bundle_sha,
            "prev_bundle_path": f"{prev_prefix}/bundle.json",
            "prev_bundle_sha256": prev_bundle_sha,
            "new_oof_checks_path": f"{new_prefix}/oof_checks.json",
            "new_oof_checks_sha256": new_oof_checks_sha,
            "new_roster_selection_path": f"{new_prefix}/roster_selection.json",
            "new_roster_selection_sha256": new_selection_sha,
            "new_manifest_checksum": new_manifest.get("manifest_checksum"),
            "prev_manifest_checksum": prev_manifest.get("manifest_checksum"),
            "new_prep": new_prep_receipt,
            "prev_prep": prev_prep_receipt,
            "new_prices": new_price_receipt,
            "prev_prices": prev_price_receipt,
            "pool": pool_receipt,
            "policy_path": str(policy_path) if policy_path is not None else None,
            "policy_sha256": policy_sha,
        },
        "outputs": {
            "series_sha256": series_sha,
            "diagnostics_sha256": diag_sha,
        },
        "program": {
            "source_sha": _program_source_sha(),
            "r33_degradation_check_sha256": _sha256(degradation_mod_path.read_bytes()),
            "cli_sha256": _sha256(cli_mod_path.read_bytes()),
        },
    }
    prov_sha = _write_json(prov_path, provenance_payload)

    uploaded_path = None
    if upload:
        uploaded_path = f"{AUTO_PROMOTION_PREFIX}/{new_cohort}/nonregression_series.json"
        blob = bucket.blob(uploaded_path)
        blob.upload_from_string(
            series_path.read_bytes(),
            content_type="application/json",
            if_generation_match=0,
        )

    return {
        "series_path": str(series_path),
        "provenance_path": str(prov_path),
        "diagnostics_path": str(diag_path),
        "series_sha256": series_sha,
        "provenance_sha256": prov_sha,
        "diagnostics_sha256": diag_sha,
        "oof_end": oof_end,
        "uploaded_path": uploaded_path,
        "would_block_cutover": diag_payload.get("would_block_cutover"),
    }


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--new-cohort", required=True, help="New monthly cohort ID.")
    parser.add_argument("--prev-cohort", required=True, help="Previous live serving cohort ID.")
    parser.add_argument(
        "--serving-model-order-source",
        required=True,
        help="Read-only source of live serving model_order: local JSON path, gs:// URI, bucket object path, or 'prev-bundle'.",
    )
    parser.add_argument(
        "--policy",
        type=Path,
        default=None,
        help="Optional path to r4_gate_policy_v2.json for diagnostics threshold evaluation.",
    )
    parser.add_argument("--out", required=True, type=Path, help="Output directory for series.json, provenance.json, diagnostics.json.")
    parser.add_argument(
        "--upload",
        action="store_true",
        help="Write-once upload (if_generation_match=0) of series.json to r33/auto_promotion/<new_cohort>/nonregression_series.json.",
    )
    parser.add_argument(
        "--bucket",
        default=None,
        help="GCS bucket name (defaults to env GCS_BUCKET_NAME; never hardcoded).",
    )
    parser.add_argument(
        "--pool-json",
        type=Path,
        default=None,
        help="Optional local JSON ({date: [symbols...]}) for L2 pool (0 D1 reads; verified against sealed membership_sha256).",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    bucket_name = str(args.bucket or os.environ.get("GCS_BUCKET_NAME") or "").strip()
    if not bucket_name:
        parser.error("GCS bucket required via --bucket or GCS_BUCKET_NAME environment variable")
    from google.cloud import storage

    client = storage.Client()
    bucket = client.bucket(bucket_name)
    summary = run_build(
        bucket=bucket,
        new_cohort=args.new_cohort,
        prev_cohort=args.prev_cohort,
        serving_model_order_source=args.serving_model_order_source,
        out_dir=args.out,
        policy_path=args.policy,
        pool_json_path=args.pool_json,
        upload=bool(args.upload),
        storage_client=client,
    )
    print(json.dumps(summary, ensure_ascii=False, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
