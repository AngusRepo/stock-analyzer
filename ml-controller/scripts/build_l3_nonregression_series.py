"""Thin CLI wrapper to build l3_monthly_nonregression paired OOF series, provenance, and diagnostics.

Delegates all cohort reading and computation to services.r33_degradation_check.build_for_cohort.
Default mode reads sealed GCS cohort artifacts and writes ONLY to local --out <dir>.
Passing --upload (when exit code == 0) performs write-once GCS uploads (if_generation_match=0) of
r33/auto_promotion/<new_cohort>/nonregression_provenance.json first, then
r33/auto_promotion/<new_cohort>/nonregression_series.json.

Exit codes:
- 0: cutover permitted
- 3: blocked by non-regression rule (composition HAC90 upper < 0 or recipe BH q=0.10 rejection)
- 4: rejected due to insufficient paired days (composition or recipe residual_ic < min_paired_days)

Bucket name is read from --bucket or env GCS_BUCKET_NAME (never hardcoded).
Cost comes from the new cohort's sealed oof_checks.json gate_cost receipt.
Policy thresholds come from --policy (default ml-controller/services/r33_auto_promotion_policy.json).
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
    DEFAULT_AUTO_PROMOTION_POLICY_PATH,
    MARKET_BETA_COLUMN,
    MARKET_BETA_MIN_OBS,
    MARKET_BETA_WINDOW,
    MIN_RESIDUAL_IC_POOL_ROWS,
    MIN_RESIDUAL_STD,
    NEUTRALIZER_COLUMNS,
    PREP_NEUTRALIZER_COLUMNS,
    PROVENANCE_SCHEMA,
    _load_cohort_oof,
    _load_serving_model_order,
    _read_gcs_json,
    assert_provenance_sanitized,
    build_for_cohort,
)

EXIT_OK = 0
EXIT_BLOCKED = 3
EXIT_INSUFFICIENT_DAYS = 4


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


def _is_precondition_failed(exc: BaseException) -> bool:
    if isinstance(exc, FileExistsError):
        return True
    try:
        from google.api_core.exceptions import PreconditionFailed as _GcsPreconditionFailed
    except Exception:  # pragma: no cover
        _GcsPreconditionFailed = ()
    if _GcsPreconditionFailed and isinstance(exc, _GcsPreconditionFailed):
        return True
    if type(exc).__name__ == "PreconditionFailed":
        return True
    for attr in ("code", "status_code"):
        val = getattr(exc, attr, None)
        if val == 412 and not isinstance(val, bool):
            return True
    return False


def _provenance_content_equal(existing_raw: bytes, candidate_payload: dict[str, Any]) -> bool:
    """Compare provenance JSON payloads ignoring generated_at (allows idempotent retry if series upload failed)."""
    try:
        existing_doc = json.loads(existing_raw.decode("utf-8").lstrip("\ufeff"))
    except Exception:
        return False
    if not isinstance(existing_doc, dict):
        return False
    lhs = {k: v for k, v in existing_doc.items() if k != "generated_at"}
    rhs = {k: v for k, v in candidate_payload.items() if k != "generated_at"}
    return lhs == rhs


def _determine_exit_code(diag_payload: dict[str, Any]) -> int:
    if diag_payload.get("insufficient_days"):
        return EXIT_INSUFFICIENT_DAYS
    if diag_payload.get("would_block_cutover") is True:
        return EXIT_BLOCKED
    return EXIT_OK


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
                "y = z(rank(score)); X = [1, z(return_5d), z(l1_return20d), z(beta_mkt_60d)] "
                "with NaN->0 after cross-sectional z-score; OLS residual; Spearman(resid, excess)"
            ),
            "min_pool_rows": MIN_RESIDUAL_IC_POOL_ROWS,
            "min_residual_std": MIN_RESIDUAL_STD,
            "prep_columns": list(PREP_NEUTRALIZER_COLUMNS),
            "prep_source": "cohort canonical adjusted prep feature panel",
            "beta_mkt_60d": {
                "column": MARKET_BETA_COLUMN,
                "formula": "rolling cov(ret1d, mkt_ret1d, ddof=0) / var(mkt_ret1d, ddof=0)",
                "market_return": "equal-weighted cross-sectional mean of daily adj_close returns across all symbols",
                "window": MARKET_BETA_WINDOW,
                "min_obs": MARKET_BETA_MIN_OBS,
                "ddof": 0,
                "price_source": "cohort sealed daily_price capture adj_close.parquet",
                "missing_policy": "null when < 40 obs or var <= 1e-12; z-score maps non-finite to 0.0",
            },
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
    assert_provenance_sanitized(
        provenance_payload,
        bucket_name=getattr(bucket, "name", None),
        project_id=os.environ.get("GOOGLE_CLOUD_PROJECT"),
    )
    prov_sha = _write_json(prov_path, provenance_payload)

    exit_code = _determine_exit_code(diag_payload)
    uploaded_path = None
    uploaded_provenance_path = None
    provenance_upload_status = None
    upload_skipped_reason = None

    if upload:
        if exit_code != EXIT_OK:
            upload_skipped_reason = (
                "insufficient_days" if exit_code == EXIT_INSUFFICIENT_DAYS else "would_block_cutover"
            )
        else:
            # SPEC A4: upload provenance FIRST (write-once; identical existing content treated as ok,
            # differing existing content refused fail-closed), then series (write-once).
            prov_obj_path = f"{AUTO_PROMOTION_PREFIX}/{new_cohort}/nonregression_provenance.json"
            prov_blob = bucket.blob(prov_obj_path)
            prov_bytes = prov_path.read_bytes()
            try:
                prov_blob.upload_from_string(
                    prov_bytes,
                    content_type="application/json",
                    if_generation_match=0,
                )
                provenance_upload_status = "uploaded"
            except Exception as exc:
                if not _is_precondition_failed(exc):
                    raise
                existing_prov = prov_blob.download_as_bytes()
                if not _provenance_content_equal(existing_prov, provenance_payload):
                    raise ValueError(f"nonregression_provenance_conflict:{prov_obj_path}") from exc
                provenance_upload_status = "already_present_identical"
            uploaded_provenance_path = prov_obj_path

            series_obj_path = f"{AUTO_PROMOTION_PREFIX}/{new_cohort}/nonregression_series.json"
            series_blob = bucket.blob(series_obj_path)
            series_blob.upload_from_string(
                series_path.read_bytes(),
                content_type="application/json",
                if_generation_match=0,
            )
            uploaded_path = series_obj_path

    insufficient_list = [
        {"label": x["label"], "n": x["n"], "min_paired_days": x["min_paired_days"]}
        for x in (diag_payload.get("insufficient_days") or [])
    ]
    return {
        "exit_code": exit_code,
        "series_path": str(series_path),
        "provenance_path": str(prov_path),
        "diagnostics_path": str(diag_path),
        "series_sha256": series_sha,
        "provenance_sha256": prov_sha,
        "diagnostics_sha256": diag_sha,
        "oof_end": result["oof_end"],
        "uploaded_path": uploaded_path,
        "uploaded_provenance_path": uploaded_provenance_path,
        "provenance_upload_status": provenance_upload_status,
        "upload_skipped_reason": upload_skipped_reason,
        "would_block_cutover": diag_payload.get("would_block_cutover"),
        "blocking": list(diag_payload.get("blocking") or []),
        "undetermined": list(diag_payload.get("undetermined") or []),
        "insufficient_days": insufficient_list,
        "raw_upper_below_zero": list(diag_payload.get("raw_upper_below_zero") or []),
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
        default=DEFAULT_AUTO_PROMOTION_POLICY_PATH,
        help="Path to policy JSON (default ml-controller/services/r33_auto_promotion_policy.json).",
    )
    parser.add_argument("--out", required=True, type=Path, help="Output directory for series.json, provenance.json, diagnostics.json.")
    parser.add_argument(
        "--upload",
        action="store_true",
        help=(
            "When exit code == 0, write-once upload (if_generation_match=0) of provenance.json then "
            "series.json to r33/auto_promotion/<new_cohort>/nonregression_{provenance,series}.json."
        ),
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
    return int(summary["exit_code"])


if __name__ == "__main__":
    raise SystemExit(main())
