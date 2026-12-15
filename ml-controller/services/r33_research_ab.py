"""C28-11 research A/B arms: the R33 OOF-check metrics of each arm against its formal family.

Report only. The arms (ml-service app.research_arms, trained by the Modal research_arm_orchestrator)
write fold OOF and receipts under research_ab/<cohort>/; nothing here reads them into the manifest,
selection S, the OOF checks, full-fit or the bundle. For every arm the formal family's OOF rows and
the arm's rows are restricted to their common (date, symbol) keys, both scored on the family label
(r33_roster_selection.challenger_frame) inside the same L2 pool with r33_oof_checks._score_checks
(daily IC, isotonic top block, cross-fitted above-cost picks, net of the round-trip cost), plus a
paired daily-IC difference with its 90% HAC bounds and each side's tie share.

CLI (read-only on the formal cohort; writes a local file and, with --write-gcs, only
research_ab/<cohort>/report_controller.json):
  python -m services.r33_research_ab --bucket B --manifest-path P --cohort-id C --out report.json [--pool]
"""
from __future__ import annotations

import hashlib
import io
import json
from typing import Any

import numpy as np
import polars as pl

RESEARCH_PREFIX = "research_ab"  # ml-service app.research_arms.RESEARCH_PREFIX
SCHEMA = "r33-research-ab-controller-report-v1"
TIE_FLAG_SHARE = 0.01
TIE_FLAG_ROWS = 20


def cohort_prefix(cohort_id: str) -> str:
    return f"{RESEARCH_PREFIX}/{cohort_id}"


def _json(bucket, name: str) -> dict | None:
    blob = bucket.blob(name)
    if hasattr(blob, "exists") and not blob.exists():
        return None
    try:
        return json.loads(blob.download_as_bytes())
    except Exception:
        return None


def arm_rows(bucket, cohort_id: str, alias: str, folds) -> tuple[list[dict], dict[str, dict]]:
    """The arm's fold OOF rows (model_name = alias) and per-fold status. A fold is read only when its
    receipt is ready, its artifact sits under research_ab/<cohort>/ and the checksum matches."""
    rows: list[dict] = []
    status: dict[str, dict] = {}
    prefix = cohort_prefix(cohort_id) + "/"
    for fold in folds:
        receipt = _json(bucket, f"{prefix}receipts/{alias.lower()}/{fold}.json")
        if not receipt or receipt.get("status") != "ready":
            status[fold] = {"status": (receipt or {}).get("status") or "missing", "error": (receipt or {}).get("error")}
            continue
        path = str(receipt.get("oof_artifact") or "")
        if not path.startswith(RESEARCH_PREFIX + "/"):
            status[fold] = {"status": "refused", "error": "oof_artifact_outside_research_prefix"}
            continue
        try:
            raw = bucket.blob(path).download_as_bytes()
        except Exception as exc:  # noqa: BLE001 - a ready receipt without its OOF object fails that fold
            status[fold] = {"status": "failed", "error": f"oof_artifact_missing:{type(exc).__name__}"}
            continue
        if receipt.get("artifact_checksum") and hashlib.sha256(raw).hexdigest() != receipt["artifact_checksum"]:
            status[fold] = {"status": "refused", "error": "artifact_checksum_mismatch"}
            continue
        try:
            from services.oof_npz_safe import load_oof_npz

            data = load_oof_npz(raw, legacy=True)
            meta = json.loads(str(data["metadata"].item())) if "metadata" in data else {}
            dates = [str(d)[:10] for d in np.asarray(data["dates"]).reshape(-1)]
            symbols = [str(s) for s in np.asarray(data["symbols"]).reshape(-1)]
            scores = np.asarray(data["raw_scores"], dtype=float).reshape(-1)
            targets = np.asarray(data["targets"], dtype=float).reshape(-1)
        except Exception as exc:  # noqa: BLE001 - an unreadable OOF object fails that fold, not the report
            status[fold] = {"status": "failed", "error": f"oof_artifact_unreadable:{type(exc).__name__}"}
            continue
        if meta.get("fold_id") not in (None, fold):
            status[fold] = {"status": "refused", "error": "artifact_fold_mismatch"}
            continue
        if not len(dates) == len(symbols) == len(scores) == len(targets):
            status[fold] = {"status": "refused", "error": "artifact_shape_invalid"}
            continue
        rows.extend(dict(prediction_date=d, symbol=s, model_name=alias, raw_score=float(v), target_return=float(y),
                         fold_id=fold) for d, s, v, y in zip(dates, symbols, scores, targets))
        status[fold] = {"status": "ready", "rows": len(dates), "oos_ic": receipt.get("oos_ic"),
                        "dead_zone_share": receipt.get("dead_zone_share"), "scale_fallback": receipt.get("scale_fallback")}
    return rows, status


def _tie_share(frame: pl.DataFrame) -> dict:
    """Per day, the largest block of identical scores as a share of the day's rows."""
    days = (frame.group_by(["prediction_date", "raw_score"]).agg(pl.len().alias("same"))
            .group_by("prediction_date").agg(pl.col("same").max())
            .join(frame.group_by("prediction_date").agg(pl.len().alias("rows")), on="prediction_date"))
    if not days.height:
        return {"days": 0, "max_share_mean": None, "max_share_max": None, "flagged_days": 0}
    share = (days["same"] / days["rows"]).to_numpy()
    flagged = int(((share > TIE_FLAG_SHARE) & (days["same"].to_numpy() >= TIE_FLAG_ROWS)).sum())
    return {"days": int(days.height), "max_share_mean": float(share.mean()), "max_share_max": float(share.max()),
            "flagged_days": flagged}


def score_pair(family_oof: pl.DataFrame, rows: list[dict], *, alias: str, base: str,
               pool_by_date: dict[str, set[str]] | None, round_trip_cost: float) -> dict:
    """Base family vs arm on their common keys, each scored alone as the one-model roster [base]."""
    from services.r33_calibration_job import pool_score_table
    from services.r33_oof_checks import _hac_bounds, _score_checks
    from services.r33_roster_selection import challenger_frame

    family = family_oof.filter(pl.col("model_name") == base)
    arm = challenger_frame(rows, family) if rows else None
    if arm is None or not arm.height:
        return {"status": "no_common_rows"}
    keys = ["prediction_date", "symbol"]
    common = family.select(keys).join(arm.select(keys).unique(), on=keys, how="semi").unique()
    family = family.join(common, on=keys, how="semi")
    # Scored under the family's name: pool_score_table takes R33 roster names only, and the arm is
    # the family's score with one change.
    arm = arm.join(common, on=keys, how="semi").with_columns(pl.lit(base).alias("model_name"))
    out: dict[str, Any] = {"status": "scored", "common_rows": int(common.height)}
    tables = {}
    for side, frame in (("base", family), ("arm", arm)):
        table = pool_score_table(frame, pool_by_date, models=(base,))
        tables[side] = table
        out[side] = {**_score_checks(table, set(table["day_rows"]), round_trip_cost),
                     "pool_days": len(table["day_rows"]), "ties": _tie_share(frame)}
    from scipy.stats import spearmanr
    diffs = []
    for day in sorted(set(tables["base"]["day_rows"]) & set(tables["arm"]["day_rows"])):
        ic = [float(spearmanr(t["score"][t["day_rows"][day]], t["excess"][t["day_rows"][day]])[0])
              for t in (tables["arm"], tables["base"])]
        if all(np.isfinite(ic)):
            diffs.append(ic[0] - ic[1])
    paired = {"days": len(diffs), "ic_diff_mean": float(np.mean(diffs)) if diffs else None}
    if len(diffs) > 2:
        lo, hi = _hac_bounds(diffs)
        paired["ic_diff_hac90"] = [float(lo), float(hi)]
    out["paired"] = paired
    return out


def build_report(*, manifest: dict, bucket, family_oof: pl.DataFrame, pool_by_date, round_trip_cost: float,
                 aliases=None) -> dict:
    cohort_id = str(manifest["cohort_id"])
    run = _json(bucket, f"{cohort_prefix(cohort_id)}/run.json") or {}
    names = list(aliases or run.get("arms") or [])
    folds = [f"w{w['window_id']}" for w in manifest.get("windows") or []]
    arms = {}
    for alias in names:
        rows, status = arm_rows(bucket, cohort_id, alias, folds)
        receipts = [_json(bucket, f"{cohort_prefix(cohort_id)}/receipts/{alias.lower()}/{f}.json") or {} for f in folds]
        base = next((r.get("compare_to") or r.get("base_model") for r in receipts if r.get("compare_to") or r.get("base_model")), None)
        if base is None:
            arms[alias] = {"status": "failed", "error": "no_receipt", "folds": status}
            continue
        entry = {"compare_to": base, "folds": status,
                 "ready_folds": sum(s["status"] == "ready" for s in status.values()),
                 **score_pair(family_oof, rows, alias=alias, base=base, pool_by_date=pool_by_date,
                              round_trip_cost=round_trip_cost)}
        # An arm counts only with every fold's OOF read: a missing, refused or failed fold fails the arm
        # (the scores of the folds that were read stay in the entry as partial evidence).
        not_ready = sorted(fold for fold, s in status.items() if s["status"] != "ready")
        if not_ready or entry.get("status") != "scored":
            entry.update(status="failed", score_status=entry.get("status"), failed_folds=not_ready)
        arms[alias] = entry
    failed = sorted(alias for alias, entry in arms.items() if entry.get("status") != "scored")
    return {"schema_version": SCHEMA, "cohort_id": cohort_id, "manifest_checksum": manifest.get("manifest_checksum"),
            "status": "failed" if failed or not arms else "complete", "failed_arms": failed,
            **({} if arms else {"error": "no_research_arms"}),
            "round_trip_cost": round_trip_cost, "pool": pool_by_date is not None, "report_only": True, "arms": arms}


def _find_cost(value):
    if isinstance(value, dict):
        if isinstance(value.get("round_trip_cost"), (int, float)):
            return float(value["round_trip_cost"])
        for item in value.values():
            found = _find_cost(item)
            if found is not None:
                return found
    return None


def main(argv=None) -> int:
    import argparse
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--bucket", required=True)
    parser.add_argument("--manifest-path", required=True)
    parser.add_argument("--cohort-id", required=True)
    parser.add_argument("--out", required=True)
    parser.add_argument("--aliases", default="")
    parser.add_argument("--round-trip-cost", type=float, default=None)
    parser.add_argument("--pool", action="store_true", help="read the L2 pool from ops D1 (one read query)")
    parser.add_argument("--write-gcs", action="store_true")
    args = parser.parse_args(argv)

    from google.cloud import storage
    from services import r33_oof_checks
    from services.active8_oof_cohort_materializer import load_oof_prediction_rows, load_verified_oof_manifest
    from services.r33_monthly_lifecycle import BUNDLE_PREFIX, load_raw_open_close, oof_frame

    bucket = storage.Client().bucket(args.bucket)
    manifest, _ = load_verified_oof_manifest(args.manifest_path, bucket=bucket, require_formal_lineage=True)
    if manifest["cohort_id"] != args.cohort_id:
        raise SystemExit("cohort_id does not match the manifest")
    cost = args.round_trip_cost
    if cost is None:
        cost = _find_cost(_json(bucket, f"{BUNDLE_PREFIX}/{args.cohort_id}/roster_selection.json") or {})
    if cost is None:
        raise SystemExit("round-trip cost unknown: pass --round-trip-cost")
    predictions = load_oof_prediction_rows(manifest, bucket=bucket)
    dates = sorted({row["prediction_date"] for row in predictions})
    prices, _ = load_raw_open_close(bucket, manifest["sequence_gcs_prefix"], start=dates[0])
    family = oof_frame(predictions, r33_oof_checks.entry_limit_up_rows(prices))
    pool = None
    if args.pool:
        from services.d1_domain_client import D1DataDomain, client_proxy_for_domain
        from services.r33_calibration_job import load_l2_pool
        pool, _ = load_l2_pool(client_proxy_for_domain(D1DataDomain.OPS).query, start=dates[0], end=dates[-1])
    report = build_report(manifest=manifest, bucket=bucket, family_oof=family, pool_by_date=pool, round_trip_cost=cost,
                          aliases=[a.strip() for a in args.aliases.split(",") if a.strip()] or None)
    body = json.dumps(report, indent=2, sort_keys=True, default=str)
    with open(args.out, "w") as handle:
        handle.write(body)
    if args.write_gcs:
        bucket.blob(f"{cohort_prefix(args.cohort_id)}/report_controller.json").upload_from_string(
            body, content_type="application/json")
    return 0 if report["status"] == "complete" else 1


if __name__ == "__main__":
    raise SystemExit(main())
