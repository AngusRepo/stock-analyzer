"""Thin CLI wrapper to build l3_monthly_nonregression paired OOF series, provenance, and diagnostics.

Delegates all cohort reading and computation to services.r33_degradation_check.build_for_cohort.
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

from services.r33_degradation_check import (
    AUTO_PROMOTION_PREFIX,
    MIN_RESIDUAL_IC_POOL_ROWS,
    MIN_RESIDUAL_STD,
    NEUTRALIZER_COLUMNS,
    PROVENANCE_SCHEMA,
    _load_cohort_oof,
    _load_serving_model_order,
    _read_gcs_json,
    build_for_cohort,
)


def _sha256(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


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
    """Execute end-to-end build via services.r33_degradation_check.build_for_cohort."""
    result = build_for_cohort(
        new_cohort,
        prev_cohort,
        serving_model_order_source,
        gcs=bucket,
        policy=policy_path,
        pool_json_path=pool_json_path,
        ops_query=ops_query,
        storage_client=storage_client,
        cohort_loader=_load_cohort_oof,
        allow_unevaluated_policy=(policy_path is None),
    )

    series_payload = result["series"]
    diag_payload = result["diagnostics"]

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
        "new_cohort_id": result["new_cohort_id"],
        "prev_cohort_id": result["prev_cohort_id"],
        "lifecycle_receipt_sha256": result["lifecycle_receipt_sha256"],
        "new_bundle_sha256": result["new_bundle_sha256"],
        "prev_bundle_sha256": result["prev_bundle_sha256"],
        "oof_end": result["oof_end"],
        "new_oof_date_range": result["new_oof_date_range"],
        "prev_oof_date_range": result["prev_oof_date_range"],
        "new_models": result["new_models"],
        "serving_models": result["serving_models"],
        "serving_model_order_source": result["serving_model_order_source"],
        "gate_cost_receipt": result["gate_cost_receipt"],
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
        "inputs": result["inputs"],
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
        "oof_end": result["oof_end"],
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
        help="Optional path to policy JSON (r33_auto_promotion_policy.json or r4_gate_policy_v2.json) for diagnostics threshold evaluation.",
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
