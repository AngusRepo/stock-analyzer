"""Build R33 research arm retention report (SPEC §5 P5).

Default mode is strictly read-only on GCS and writes ONLY to local --out <path>.
Passing --upload performs a write-once GCS upload (if_generation_match=0) ONLY to
research_ab/<cohort>/retention_report.json (for M1-c).

Never mutates prod pointers, D1, KV, or deletes any arm.
Bucket name comes from --bucket or env GCS_BUCKET_NAME (never hardcoded).
Thresholds (bh_q, hac_level, min_paired_days) come from --policy OR explicit CLI flags
(zero hardcoded defaults).
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import subprocess
import sys
from pathlib import Path
from typing import Any

_ML_CONTROLLER = Path(__file__).resolve().parents[1]
if str(_ML_CONTROLLER) not in sys.path:
    sys.path.insert(0, str(_ML_CONTROLLER))

from services.active8_oof_cohort_materializer import load_oof_prediction_rows, load_verified_oof_manifest
from services.r33_calibration_job import load_l2_pool
from services.r33_degradation_check import (
    extract_gate_round_trip_cost,
    extract_serving_model_order,
    load_pool_from_json,
)
from services.r33_isotonic_calibration import checksum as canonical_checksum
from services.r33_monthly_lifecycle import BUNDLE_PREFIX, load_raw_open_close, oof_frame
from services.r33_oof_checks import entry_limit_up_rows
from services.r33_research_retention import (
    build_retention_report_from_gcs,
    load_retention_policy,
    upload_retention_report_write_once,
)
from services.r33_roster_selection import candidate_oof


def _sha256(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def _read_gcs_json(bucket: Any, path: str) -> tuple[Any, str]:
    raw = bucket.blob(path).download_as_bytes()
    return json.loads(raw.decode("utf-8").lstrip("\ufeff")), _sha256(raw)


def _write_json(path: Path, payload: Any) -> str:
    text = json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True, allow_nan=False) + "\n"
    raw = text.encode("utf-8")
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(raw)
    return _sha256(raw)


def _program_source_sha() -> str:
    env_sha = str(os.environ.get("STOCKVISION_SOURCE_SHA") or "").strip().lower()
    if len(env_sha) == 40 and all(ch in "0123456789abcdef" for ch in env_sha):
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


def _resolve_thresholds(
    *,
    policy_path: Path | None,
    bh_q: float | None,
    hac_level: float | None,
    min_paired_days: int | None,
) -> tuple[dict[str, Any], dict[str, Any]]:
    cli_supplied = any(v is not None for v in (bh_q, hac_level, min_paired_days))
    if policy_path is not None:
        if cli_supplied:
            raise ValueError("cannot_combine_policy_and_cli_thresholds")
        thresholds, policy_sha = load_retention_policy(policy_path)
        meta = {
            "source": "policy_file",
            "policy_path": str(policy_path),
            "policy_sha256": policy_sha,
        }
        return thresholds, meta

    missing = [
        flag
        for flag, val in (
            ("--bh-q", bh_q),
            ("--hac-level", hac_level),
            ("--min-paired-days", min_paired_days),
        )
        if val is None
    ]
    if missing:
        raise ValueError("thresholds_required_without_policy:" + ",".join(missing))
    thresholds = {
        "bh_q": float(bh_q),
        "hac_level": float(hac_level),
        "min_paired_days": int(min_paired_days),
    }
    meta = {
        "source": "cli",
        "policy_path": None,
        "policy_sha256": None,
    }
    return thresholds, meta


def _load_prod_s(
    source: str,
    *,
    bucket: Any,
    cohort_id: str,
    storage_client: Any = None,
) -> tuple[tuple[str, ...], dict[str, Any]]:
    if source == "cohort-bundle":
        blob_path = f"{BUNDLE_PREFIX}/{cohort_id}/bundle.json"
        payload, sha = _read_gcs_json(bucket, blob_path)
        return extract_serving_model_order(payload), {"source": f"gcs:{blob_path}", "sha256": sha}

    if source == "roster-selection":
        blob_path = f"{BUNDLE_PREFIX}/{cohort_id}/roster_selection.json"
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

    rel = source.lstrip("/")
    payload, sha = _read_gcs_json(bucket, rel)
    return extract_serving_model_order(payload), {"source": f"gcs:{rel}", "sha256": sha}


def run_build(
    *,
    bucket: Any,
    cohort_id: str,
    prod_s_source: str,
    out_path: Path,
    policy_path: Path | None = None,
    bh_q: float | None = None,
    hac_level: float | None = None,
    min_paired_days: int | None = None,
    manifest_path: str | None = None,
    pool_json_path: Path | None = None,
    aliases: list[str] | None = None,
    round_trip_cost: float | None = None,
    ops_query: Any = None,
    upload: bool = False,
    storage_client: Any = None,
) -> dict[str, Any]:
    """Execute end-to-end research arm retention report build (injectable bucket for tests)."""
    thresholds, thresholds_meta = _resolve_thresholds(
        policy_path=policy_path,
        bh_q=bh_q,
        hac_level=hac_level,
        min_paired_days=min_paired_days,
    )

    bundle_prefix = f"{BUNDLE_PREFIX}/{cohort_id}"
    bundle_payload, bundle_sha = _read_gcs_json(bucket, f"{bundle_prefix}/bundle.json")
    oof_checks_payload, oof_checks_sha = _read_gcs_json(bucket, f"{bundle_prefix}/oof_checks.json")

    if round_trip_cost is not None:
        cost = float(round_trip_cost)
        gate_cost_receipt: dict[str, Any] = {"source": "cli", "round_trip_cost": cost}
    else:
        cost, gate_cost_receipt = extract_gate_round_trip_cost(oof_checks_payload)

    prod_s_models, baseline_source_receipt = _load_prod_s(
        prod_s_source,
        bucket=bucket,
        cohort_id=cohort_id,
        storage_client=storage_client,
    )

    resolved_manifest_path = manifest_path or str(bundle_payload.get("manifest_path") or "").strip()
    if not resolved_manifest_path:
        raise ValueError("manifest_path_missing")
    manifest, _ = load_verified_oof_manifest(
        resolved_manifest_path,
        bucket=bucket,
        require_formal_lineage=True,
    )
    if str(manifest.get("cohort_id") or "") != cohort_id:
        raise ValueError("cohort_id_manifest_mismatch")

    preds = load_oof_prediction_rows(manifest, bucket=bucket)
    dates = sorted({str(row["prediction_date"])[:10] for row in preds})
    if not dates:
        raise ValueError(f"cohort_oof_empty:{cohort_id}")
    prices, price_receipt = load_raw_open_close(
        bucket,
        manifest["sequence_gcs_prefix"],
        start=dates[0],
    )
    family = oof_frame(preds, entry_limit_up_rows(prices))
    cand_oof, _, _ = candidate_oof(manifest, bucket=bucket, family=family)

    sealed_pool_sha = ((oof_checks_payload.get("pool") or {}).get("membership_sha256")) or (
        ((bundle_payload.get("calibration") or {}).get("inputs") or {}).get("pool") or {}
    ).get("membership_sha256")

    if pool_json_path is not None:
        pool_by_date, pool_receipt = load_pool_from_json(pool_json_path)
    else:
        if ops_query is None:
            from services.d1_domain_client import D1DataDomain, client_proxy_for_domain

            ops_query = client_proxy_for_domain(D1DataDomain.OPS).query
        pool_by_date, pool_receipt = load_l2_pool(ops_query, start=dates[0], end=dates[-1])

    if sealed_pool_sha:
        cohort_slice = {
            d: sorted(pool_by_date[d])
            for d in sorted(pool_by_date)
            if dates[0] <= d <= dates[-1]
        }
        actual_sha = canonical_checksum(cohort_slice)
        if actual_sha != sealed_pool_sha:
            raise ValueError(f"pool_membership_sha256_mismatch:{actual_sha}!={sealed_pool_sha}")

    report = build_retention_report_from_gcs(
        bucket=bucket,
        manifest=manifest,
        candidate_oof=cand_oof,
        family_oof=family,
        prod_s=prod_s_models,
        pool_by_date=pool_by_date,
        round_trip_cost=cost,
        bh_q=thresholds["bh_q"],
        hac_level=thresholds["hac_level"],
        min_paired_days=thresholds["min_paired_days"],
        aliases=aliases,
        thresholds_meta=thresholds_meta,
        baseline_source=baseline_source_receipt,
    )

    stats_mod_path = _ML_CONTROLLER / "services" / "r33_paired_stats.py"
    retention_mod_path = _ML_CONTROLLER / "services" / "r33_research_retention.py"
    cli_mod_path = Path(__file__).resolve()
    report["provenance"] = {
        "inputs": {
            "bundle_path": f"{bundle_prefix}/bundle.json",
            "bundle_sha256": bundle_sha,
            "oof_checks_path": f"{bundle_prefix}/oof_checks.json",
            "oof_checks_sha256": oof_checks_sha,
            "manifest_path": resolved_manifest_path,
            "manifest_checksum": manifest.get("manifest_checksum"),
            "gate_cost_receipt": gate_cost_receipt,
            "prices": price_receipt,
            "pool": pool_receipt,
        },
        "program": {
            "source_sha": _program_source_sha(),
            "r33_paired_stats_sha256": _sha256(stats_mod_path.read_bytes()),
            "r33_research_retention_sha256": _sha256(retention_mod_path.read_bytes()),
            "cli_sha256": _sha256(cli_mod_path.read_bytes()),
        },
    }

    report_sha = _write_json(out_path, report)

    uploaded_path = None
    uploaded_sha = None
    if upload:
        uploaded_path, uploaded_sha = upload_retention_report_write_once(
            bucket,
            cohort_id=cohort_id,
            report=report,
        )

    return {
        "cohort_id": cohort_id,
        "report_path": str(out_path),
        "report_sha256": report_sha,
        "uploaded_path": uploaded_path,
        "uploaded_sha256": uploaded_sha,
        "summary": report["summary"],
        "drop_candidates_for_wei_count": len(report["drop_candidates_for_wei"]),
    }


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--cohort", required=True, help="Monthly cohort ID.")
    parser.add_argument(
        "--prod-s-source",
        required=True,
        help="Read-only source of current-month prod S: 'cohort-bundle', 'roster-selection', local JSON path, gs:// URI, or GCS blob path.",
    )
    parser.add_argument("--out", required=True, type=Path, help="Local output path for retention_report.json.")
    parser.add_argument(
        "--policy",
        type=Path,
        default=None,
        help="Path to r33_auto_promotion_policy.json (mutually exclusive with --bh-q/--hac-level/--min-paired-days).",
    )
    parser.add_argument("--bh-q", type=float, default=None, help="BH FDR level q (required when --policy is omitted).")
    parser.add_argument(
        "--hac-level",
        type=float,
        default=None,
        help="One-sided HAC confidence level (required when --policy is omitted).",
    )
    parser.add_argument(
        "--min-paired-days",
        type=int,
        default=None,
        help="Minimum paired common days (required when --policy is omitted).",
    )
    parser.add_argument(
        "--manifest-path",
        default=None,
        help="Optional GCS manifest path (defaults to bundle.json manifest_path).",
    )
    parser.add_argument(
        "--aliases",
        default="",
        help="Optional comma-separated arm aliases (defaults to research_ab/<cohort>/run.json arms).",
    )
    parser.add_argument(
        "--round-trip-cost",
        type=float,
        default=None,
        help="Optional round-trip cost override (defaults to sealed oof_checks.json gate_cost).",
    )
    parser.add_argument(
        "--pool-json",
        type=Path,
        default=None,
        help="Optional local JSON ({date: [symbols...]}) for L2 pool (0 D1 reads; verified against sealed membership_sha256).",
    )
    parser.add_argument(
        "--bucket",
        default=None,
        help="GCS bucket name (defaults to env GCS_BUCKET_NAME; never hardcoded).",
    )
    parser.add_argument(
        "--upload",
        action="store_true",
        help="Write-once upload (if_generation_match=0) to research_ab/<cohort>/retention_report.json.",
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
    aliases = [item.strip() for item in str(args.aliases or "").split(",") if item.strip()] or None
    summary = run_build(
        bucket=bucket,
        cohort_id=args.cohort,
        prod_s_source=args.prod_s_source,
        out_path=args.out,
        policy_path=args.policy,
        bh_q=args.bh_q,
        hac_level=args.hac_level,
        min_paired_days=args.min_paired_days,
        manifest_path=args.manifest_path,
        pool_json_path=args.pool_json,
        aliases=aliases,
        round_trip_cost=args.round_trip_cost,
        upload=bool(args.upload),
        storage_client=client,
    )
    print(json.dumps(summary, ensure_ascii=False, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
