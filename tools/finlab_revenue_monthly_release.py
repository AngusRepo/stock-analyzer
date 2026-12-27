"""HL1-1#B2: monthly revenue release with as-of semantics (Wei 11/23, D1-D7).

FinLab indexes monthly revenue by its publication date (the first TWSE session from the 10th on, typhoon
closures included), so a run dated on any other day used to fail with ``missing_target_date``. This entry
resolves that index date from the fetched data: the latest date in ``[1st of the run month, run date]``
that carries revenue, for the listed and the ROTC lane alike. Canonical rows are written for that one
date only, so earlier months keep their ``as_of_date``.

It is its own entry, selected by the Modal payload field ``monthly_release_asof``, and reuses the remote
backfill tool's fetch and canonical apply unchanged. ``finlab_v4_remote_backfill.main`` (the daily chain,
the archive backfill and the K15 training capture) is not modified.

Gates before any write (each one a blocker, the run exits 2 and writes nothing):
- ``monthly_release_not_published``: a lane has no revenue in the window yet.
- ``monthly_release_index_mismatch``: the two lanes resolve to different dates.
- ``monthly_release_previous_index_missing``: no previous-month index in the fetch, so coverage is unknown.
- ``monthly_release_coverage_low``: a lane has fewer than 97% of its previous index rows (D4).
- ``monthly_release_already_materialized``: D1 already holds the month at full coverage; a rerun would move
  ``as_of_date`` forward and hide the rows from historical replays (only a warning in a canonical dry run).
- ``monthly_release_d1_gate_unavailable``: the idempotency read failed.
- ``monthly_release_as_of_before_index``: the UTC ``as_of_date`` would precede the index date.
"""
from __future__ import annotations

import argparse
import json
import os
import sys
from datetime import date, datetime
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
for _candidate in (ROOT, ROOT / "ml-controller"):
    if str(_candidate) not in sys.path:
        sys.path.insert(0, str(_candidate))

from tools import finlab_v4_remote_backfill as rb  # noqa: E402

DATASET = "canonical_revenue_monthly"
# lane -> (materializer market_segment, canonical source); finlab_canonical_materializer.py build_revenue_rows callers.
LANE_SOURCES: dict[str, tuple[str, str]] = {
    "revenue": ("LISTED_OTC", "finlab.monthly_revenue"),
    "emerging_revenue_diversity": ("EMERGING", "finlab.rotc_monthly_revenue"),
}
LANES = tuple(LANE_SOURCES)
# D4: 25 months of canonical counts moved at most -1.2% month on month; 97% leaves about 2.5x margin.
COVERAGE_MIN_PERCENT = 97

BLOCKER_NOT_PUBLISHED = "monthly_release_not_published"
BLOCKER_INDEX_MISMATCH = "monthly_release_index_mismatch"
BLOCKER_PREVIOUS_MISSING = "monthly_release_previous_index_missing"
BLOCKER_COVERAGE_LOW = "monthly_release_coverage_low"
BLOCKER_ALREADY_MATERIALIZED = "monthly_release_already_materialized"
BLOCKER_D1_GATE_UNAVAILABLE = "monthly_release_d1_gate_unavailable"
BLOCKER_AS_OF_BEFORE_INDEX = "monthly_release_as_of_before_index"

# One indexed read: SEARCH canonical_revenue_monthly USING INDEX idx_canonical_revenue_month_stock
# (revenue_month=?), two index dates of about 2.4k rows each.
D1_GATE_SQL = (
    "SELECT revenue_month, source, COUNT(*) AS n FROM canonical_revenue_monthly "
    "WHERE revenue_month IN (?, ?) GROUP BY revenue_month, source"
)


def _iso_date(value: str, name: str) -> date:
    try:
        parsed = datetime.strptime(str(value or ""), "%Y-%m-%d").date()
    except ValueError as exc:
        raise ValueError(f"monthly_release_{name}_invalid") from exc
    if parsed.isoformat() != value:
        raise ValueError(f"monthly_release_{name}_invalid")
    return parsed


def month_window(end_date: str) -> tuple[str, str]:
    """(1st of the previous month, 1st of the run month) for a run dated end_date."""
    end = _iso_date(end_date, "source_end_date")
    month_start = end.replace(day=1)
    previous = month_start.replace(year=month_start.year - 1, month=12) if month_start.month == 1 \
        else month_start.replace(month=month_start.month - 1)
    return previous.isoformat(), month_start.isoformat()


def meets_coverage(rows: int, previous_rows: int) -> bool:
    """rows >= 97% of previous_rows, in integers so the boundary is exact."""
    return int(rows) * 100 >= int(previous_rows) * COVERAGE_MIN_PERCENT


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="FinLab monthly revenue release (as-of index date).")
    parser.add_argument("--years", type=int, choices=[3, 5], default=3)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--output-dir", default=str(ROOT / "data" / "finlab_remote_backfill"))
    parser.add_argument("--gcs-bucket", default=os.environ.get("GCS_BUCKET_NAME", ""))
    parser.add_argument("--gcs-prefix", default="finlab/v4/backfill")
    parser.add_argument("--apply-canonical-d1", action="store_true")
    parser.add_argument("--canonical-dry-run", action="store_true")
    parser.add_argument("--canonical-d1-chunk-size", type=int, default=250)
    parser.add_argument("--canonical-window-days", type=int, default=7, help="Accepted for argv parity; unused.")
    parser.add_argument("--canonical-datasets", default=DATASET)
    parser.add_argument("--lanes", default=",".join(LANES))
    parser.add_argument("--source-start-date", required=True, help="1st of the month before --source-end-date.")
    parser.add_argument("--source-end-date", required=True, help="Run date (TW); the index is resolved up to it.")
    # Options of the shared Modal argv this entry refuses (fail closed rather than ignore them).
    for flag in ("--write-d1", "--daily-refresh", "--require-official-market-summary", "--reuse-successful-artifacts"):
        parser.add_argument(flag, action="store_true")
    for flag in ("--canonical-start-date", "--canonical-end-date", "--canonical-limit-per-dataset", "--key-scope-json",
                 "--canonical-keep-existing-when-null"):
        parser.add_argument(flag, default="")
    return parser


def validate_args(args: argparse.Namespace) -> dict[str, str]:
    refused = [name for name in ("write_d1", "daily_refresh", "require_official_market_summary",
                                 "reuse_successful_artifacts", "canonical_start_date", "canonical_end_date",
                                 "canonical_limit_per_dataset", "key_scope_json",
                                 "canonical_keep_existing_when_null") if getattr(args, name)]
    if refused:
        # D5: canonical only (no macro, external evidence or runtime tables); the index date is resolved here.
        raise ValueError("monthly_release_refused_options:" + ",".join(refused))
    if not args.apply_canonical_d1:
        raise ValueError("monthly_release_requires_apply_canonical_d1")
    if sorted(rb.parse_lanes(args.lanes)) != sorted(LANES):
        raise ValueError("monthly_release_lanes_must_be:" + ",".join(LANES))
    if rb.parse_canonical_datasets(args.canonical_datasets) != [DATASET]:
        raise ValueError("monthly_release_datasets_must_be:" + DATASET)
    previous_month_start, month_start = month_window(args.source_end_date)
    _iso_date(args.source_start_date, "source_start_date")
    if args.source_start_date != previous_month_start:
        raise ValueError(f"monthly_release_source_start_must_be:{previous_month_start}")
    return {"previous_month_start": previous_month_start, "month_start": month_start, "end_date": args.source_end_date}


def lane_release_counts(run_dir: Path, *, run_id: str, generated_at: str, lane: str,
                        start_date: str, end_date: str) -> dict[str, dict[str, int]]:
    """revenue_month -> {rows, revenue_rows} for the canonical rows this run would materialize."""
    from services.finlab_canonical_materializer import build_revenue_rows

    segment, source = LANE_SOURCES[lane]
    counts: dict[str, dict[str, int]] = {}
    for row in build_revenue_rows(run_dir, run_id=run_id, generated_at=generated_at, lane=lane,
                                  market_segment=segment, source=source, start_date=start_date, end_date=end_date):
        month = str(row.get("revenue_month") or "")[:10]
        bucket = counts.setdefault(month, {"rows": 0, "revenue_rows": 0})
        bucket["rows"] += 1
        if row.get("revenue") is not None:
            bucket["revenue_rows"] += 1
    return counts


def resolve_release(counts_by_lane: dict[str, dict[str, dict[str, int]]], window: dict[str, str]) -> dict[str, Any]:
    """Latest index with revenue in [month_start, end_date] per lane, and the previous month's index."""
    lanes: dict[str, Any] = {}
    for lane in LANES:
        published = sorted(month for month, value in counts_by_lane.get(lane, {}).items() if value["revenue_rows"] > 0)
        current = [m for m in published if window["month_start"] <= m <= window["end_date"]]
        previous = [m for m in published if window["previous_month_start"] <= m < window["month_start"]]
        index = current[-1] if current else None
        previous_index = previous[-1] if previous else None
        lane_counts = counts_by_lane.get(lane, {})
        lanes[lane] = {
            "source": LANE_SOURCES[lane][1],
            "index": index,
            "rows": lane_counts.get(index, {}).get("rows", 0) if index else 0,
            "previous_index": previous_index,
            "previous_rows": lane_counts.get(previous_index, {}).get("rows", 0) if previous_index else 0,
        }
    release: dict[str, Any] = {"window": dict(window), "lanes": lanes, "resolved_index": None,
                               "previous_index": None, "blocker": None, "warnings": []}
    indexes = {lane: value["index"] for lane, value in lanes.items()}
    if not all(indexes.values()):
        release["blocker"] = BLOCKER_NOT_PUBLISHED
        release["unpublished_lanes"] = sorted(lane for lane, index in indexes.items() if not index)
        return release
    if len(set(indexes.values())) != 1:
        release["blocker"] = BLOCKER_INDEX_MISMATCH
        return release
    release["resolved_index"] = next(iter(indexes.values()))
    previous = {value["previous_index"] for value in lanes.values()}
    if None in previous:
        release["blocker"] = BLOCKER_PREVIOUS_MISSING
        return release
    release["previous_index"] = max(previous)
    low = {lane: value for lane, value in lanes.items() if not meets_coverage(value["rows"], value["previous_rows"])}
    for lane, value in lanes.items():
        value["coverage"] = round(value["rows"] / value["previous_rows"], 4) if value["previous_rows"] else None
    if low:
        release["blocker"] = BLOCKER_COVERAGE_LOW
        release["low_coverage_lanes"] = sorted(low)
    return release


def apply_d1_gate(release: dict[str, Any], *, dry_run: bool, generated_at: str) -> None:
    """Idempotency and as_of checks against market D1 (read only); sets release['blocker'] or a warning."""
    resolved = release["resolved_index"]
    if generated_at[:10] < resolved:
        # build_revenue_rows stamps as_of_date = generated_at[:10] (UTC); a TW 00:00-08:00 run lands a day early.
        if dry_run:
            release["warnings"].append(BLOCKER_AS_OF_BEFORE_INDEX)
        else:
            release["blocker"] = BLOCKER_AS_OF_BEFORE_INDEX
            return
    try:
        rows = rb.market_d1_query(D1_GATE_SQL, [release["previous_index"], resolved])
    except Exception as exc:
        release["blocker"] = BLOCKER_D1_GATE_UNAVAILABLE
        release["d1_error"] = f"{type(exc).__name__}: {exc}"[:300]
        return
    d1: dict[str, dict[str, int]] = {}
    for row in rows:
        d1.setdefault(str(row.get("source") or ""), {})[str(row.get("revenue_month") or "")[:10]] = int(row.get("n") or 0)
    materialized = True
    for lane, value in release["lanes"].items():
        by_month = d1.get(value["source"], {})
        value["d1_rows"] = by_month.get(resolved, 0)
        value["d1_previous_rows"] = by_month.get(release["previous_index"], 0)
        # Complete means every row FinLab has for the index date is in D1 (the Worker readback uses the
        # same rule). A partial write that still clears 97% of the previous month is rewritten, not kept.
        if not (value["d1_rows"] > 0 and value["d1_rows"] >= value["rows"]):
            materialized = False
    if materialized:
        if dry_run:
            release["warnings"].append(BLOCKER_ALREADY_MATERIALIZED)
        else:
            release["blocker"] = BLOCKER_ALREADY_MATERIALIZED


def drop_target_date_blockers(blockers: list[dict[str, Any]], end_date: str) -> list[dict[str, Any]]:
    """The tool checks revenue on the run date; here only the resolved index date matters. Keep every
    other error (missing field frames, fetch failures, quota)."""
    stale = f"revenue=missing_target_date:{end_date}"
    kept: list[dict[str, Any]] = []
    for blocker in blockers:
        if blocker.get("lane") in LANE_SOURCES and blocker.get("reason") == "required_wide_field_incomplete":
            errors = [error for error in blocker.get("errors") or [] if error != stale]
            if not errors:
                continue
            blocker = {**blocker, "errors": errors}
        kept.append(blocker)
    return kept


def blocked_canonical_apply(manifest: dict[str, Any], release: dict[str, Any],
                            blockers: list[dict[str, Any]]) -> dict[str, Any]:
    reason = release["blocker"] or "source_key_blockers"
    return {
        "schema_version": "finlab-canonical-d1-apply-plan-v1",
        "run_id": manifest["run_id"],
        "generated_at": manifest["generated_at"],
        "artifact_root": manifest["artifact_root"],
        "start_date": release["resolved_index"],
        "end_date": release["resolved_index"],
        "status": "materializer_blocked",
        "requested_datasets": [DATASET],
        "ready_datasets": [],
        "blocked_datasets": [DATASET],
        "failed_datasets": [],
        "materialized_datasets": [],
        "per_dataset": {DATASET: {"status": "materializer_blocked", "reason": reason,
                                  "blockers": [{"lane": lane, "kind": "monthly_release", "reason": reason}
                                               for lane in LANES] if release["blocker"] else blockers}},
        "row_counts": {},
        "statement_count": 0,
        "apply_result": {"total": 0, "success_count": 0, "error_count": 0, "changes_total": 0,
                         "dry_run": bool(manifest.get("canonical_dry_run"))},
    }


def main(argv: list[str] | None = None) -> int:
    rb.D1_PROXY_RETRIES.clear()  # Modal reuses the container, and with it the tool module, across runs.
    args = build_parser().parse_args(argv)
    window = validate_args(args)
    required_env = ["FINLAB_API_KEY"]
    if not rb.controller_d1_proxy_configured():
        required_env.extend(rb.CF_D1_ENV)
    missing = [key for key in required_env if not os.environ.get(key)]
    if missing:
        raise SystemExit(f"missing env vars: {','.join(missing)}")

    run_id = args.run_id
    run_dir = Path(args.output_dir) / run_id
    run_dir.mkdir(parents=True, exist_ok=True)
    generated_at = rb.utc_now()
    dataset_summaries, diff_reports, source_key_reports, source_key_blockers = rb.materialize_specs(
        years=args.years,
        run_dir=run_dir,
        lanes=list(LANES),
        # From the previous month so its locked index row is the coverage baseline (D4).
        source_start_date=window["previous_month_start"],
        source_end_date=window["end_date"],
        count_stockvision=False,
        generated_at=generated_at,
        gcs_bucket=args.gcs_bucket or None,
        gcs_prefix=args.gcs_prefix.rstrip("/"),
    )
    source_key_blockers = drop_target_date_blockers(source_key_blockers, window["end_date"])
    counts = {lane: lane_release_counts(run_dir, run_id=run_id, generated_at=generated_at, lane=lane,
                                        start_date=window["previous_month_start"], end_date=window["end_date"])
              for lane in LANES}
    release = resolve_release(counts, window)
    if not release["blocker"] and not source_key_blockers:
        apply_d1_gate(release, dry_run=args.canonical_dry_run, generated_at=generated_at)

    summary = {
        "dataset_count": len(dataset_summaries),
        "finlab_rows": sum(int(item["finlab_rows"]) for item in dataset_summaries),
        "gap_fill_rows": 0,
        "value_conflicts": sum(int(item["summary"]["value_conflicts"]) for item in diff_reports),
        "missing_in_stockvision": 0,
    }
    ready = not release["blocker"] and not source_key_blockers
    manifest: dict[str, Any] = {
        "schema_version": "finlab-v4-remote-backfill-v1",
        "run_id": run_id,
        "generated_at": generated_at,
        "lookback_years": args.years,
        "mode": "monthly_revenue_release_asof",
        "artifact_root": str(run_dir),
        "requested_lanes": list(LANES),
        "key_scope": None,
        "reuse_successful_artifacts": False,
        "source_start_date": window["previous_month_start"],
        "source_end_date": window["end_date"],
        "canonical_dry_run": bool(args.canonical_dry_run),
        "summary": summary,
        "datasets": dataset_summaries,
        "diff_reports": diff_reports,
        "source_key_reports": source_key_reports,
        "lane_first_seen": rb.lane_first_seen(source_key_reports),
        "source_key_blockers": source_key_blockers,
        "monthly_release": release,
        "backfill_status": "ready" if ready else "partial_failed",
    }
    manifest["checksum"] = rb.checksum_manifest({"run_id": run_id, "summary": summary, "datasets": dataset_summaries})
    rb.write_json(run_dir / "manifest.json", manifest)

    uploaded_files: dict = {}
    if args.gcs_bucket:
        manifest["gcs_upload_raw"] = rb.upload_dir_to_gcs(
            run_dir, bucket_name=args.gcs_bucket, prefix=f"{args.gcs_prefix.rstrip('/')}/{run_id}",
            uploaded_files=uploaded_files)
        rb.write_json(run_dir / "manifest.json", manifest)

    if ready:
        print("[finlab-revenue-monthly] canonical_d1_apply start", file=sys.stderr, flush=True)
        canonical = rb.materialize_canonical_plan_to_d1(
            manifest,
            start_date=release["resolved_index"],
            end_date=release["resolved_index"],
            datasets=[DATASET],
            source_key_blockers=source_key_blockers,
            chunk_size=args.canonical_d1_chunk_size,
            dry_run=args.canonical_dry_run,
        )
        if canonical.get("status") == "ready":
            rb.validate_canonical_apply_result(canonical, dry_run=args.canonical_dry_run)
        else:
            manifest["backfill_status"] = "partial_failed"
    else:
        canonical = blocked_canonical_apply(manifest, release, source_key_blockers)
    release["status"] = ("blocked" if not ready
                         else "apply_failed" if canonical.get("status") != "ready"
                         else "dry_run_ready" if args.canonical_dry_run
                         else "materialized")
    canonical["monthly_release"] = release
    manifest["canonical_d1_apply"] = canonical
    manifest["materialized_datasets"] = canonical.get("materialized_datasets") or []
    manifest["blocked_datasets"] = canonical.get("blocked_datasets") or []
    manifest["failed_datasets"] = canonical.get("failed_datasets") or []
    if rb.D1_PROXY_RETRIES:
        manifest["d1_proxy_retries"] = list(rb.D1_PROXY_RETRIES)
    rb.write_json(run_dir / "manifest.json", manifest)

    if args.gcs_bucket:
        manifest["gcs_upload"] = rb.upload_dir_to_gcs(
            run_dir, bucket_name=args.gcs_bucket, prefix=f"{args.gcs_prefix.rstrip('/')}/{run_id}",
            uploaded_files=uploaded_files)
        rb.write_json(run_dir / "manifest.json", manifest)

    print(json.dumps({
        "run_id": run_id,
        "years": args.years,
        "mode": manifest["mode"],
        "source_start_date": manifest["source_start_date"],
        "source_end_date": manifest["source_end_date"],
        "summary": summary,
        "backfill_status": manifest["backfill_status"],
        "source_key_blockers": source_key_blockers,
        "materialized_datasets": manifest["materialized_datasets"],
        "blocked_datasets": manifest["blocked_datasets"],
        "failed_datasets": manifest["failed_datasets"],
        "artifact_root": str(run_dir),
        "gcs_upload": manifest.get("gcs_upload"),
        "canonical_d1_apply": canonical,
        "monthly_release": release,
    }, ensure_ascii=False, sort_keys=True, default=str))
    return 0 if manifest["backfill_status"] == "ready" else 2


if __name__ == "__main__":
    sys.exit(main())


# ============================================================================
# Card #955 Item B (955-tool active prod) — Additive PG-Native SQL Constants
# ============================================================================

D1_GATE_PG_SQL = (
    "SELECT revenue_month, source, COUNT(*) AS n FROM market.canonical_revenue_monthly "
    "WHERE revenue_month IN ($1, $2) GROUP BY revenue_month, source"
)
