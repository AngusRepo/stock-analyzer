"""Gate G-B2 checker: controller dry_run read of shadow manifest with FakeD1Client (0 D1 writes).

Implements SPEC §5.2 G-B2 (board#888) and CR r1 fix S2:
- Invokes the real controller `run_r33_monthly_lifecycle(..., dry_run=True)` against the shadow
  manifest and a `FakeD1Client` reused from `ml-controller/tests/test_external_producer_c4.py`.
- Verifies `status == "dry_run"`, `index_rows == manifest_rows`, `fold_artifact_rows == windows x families`,
  `declared_end_matches_physical is True`, and `D1 writes == 0`.
- S2: Default mode is `strict` (`evidence_level=verified` / 【已證實】). When `manifest-only` is used
  (skipping sequence manifest preflight), `evidence_level` is explicitly downgraded to `inferred`
  (【推論】) with an explicit `inferred_notes` disclosure.
- Never mutates disk, never writes D1, never calls Modal.
"""
from __future__ import annotations

import argparse
import asyncio
from contextlib import contextmanager
import hashlib
import json
from pathlib import Path
import sys
from typing import Any, Iterator, Sequence

from scripts.r33_colab.verify_publish.common import (
    ensure_controller_on_sys_path,
    normalize_rel_path,
    scoped_source_sha,
)

from .common import (
    EVIDENCE_INFERRED,
    EVIDENCE_VERIFIED,
    GateRow,
    build_gate_report,
    hydrate_fake_bucket_from_dir,
    load_c4_fakes,
    load_json_strict,
    parse_candidate_list,
    write_gate_report,
)


def _compute_manifest_declared_rows(manifest: dict[str, Any], bucket: Any) -> tuple[int, int]:
    """Independently compute total family OOF rows and fold-artifact count from manifest + npz."""
    from scripts.r33_colab.verify_publish.artifact_gate import load_oof_npz

    model_set = list(manifest.get("model_set") or ())
    windows = list(manifest.get("windows") or ())
    total_rows = 0
    for window in windows:
        model_metrics = window.get("model_metrics") or {}
        for model_name in model_set:
            metric = model_metrics.get(model_name) or {}
            art_path = str(metric.get("oof_artifact") or "").strip()
            if not art_path:
                raise ValueError(f"manifest_artifact_path_missing:w{window.get('window_id')}:{model_name}")
            blob = bucket.blob(art_path)
            if not blob.exists():
                raise ValueError(f"shadow_artifact_missing:{art_path}")
            data = load_oof_npz(blob.download_as_bytes(), legacy=False)
            n_rows = int(len(data["dates"]))
            if metric.get("rows") is not None and int(metric["rows"]) != n_rows:
                raise ValueError(
                    f"manifest_rows_mismatch_npz:w{window.get('window_id')}:{model_name}:"
                    f"declared={metric['rows']}:physical={n_rows}"
                )
            total_rows += n_rows
    return total_rows, len(windows) * len(model_set)


def _verify_prep_manifest_only(bucket: Any, manifest: dict[str, Any]) -> dict[str, Any]:
    """Verify prep/manifest.json checksum binding when FinLab auxiliary captures are not mirrored locally."""
    prep_prefix = str(manifest.get("prep_gcs_prefix") or "").strip().rstrip("/")
    expected_checksum = str((manifest.get("prep_manifest") or {}).get("manifest_checksum") or "").strip()
    if not prep_prefix or not expected_checksum:
        raise ValueError("training_source_oof_input_identity_missing")
    blob = bucket.blob(f"{prep_prefix}/prep/manifest.json")
    if not blob.exists():
        raise ValueError("training_source_manifest_missing:manifest.json")
    doc = json.loads(blob.download_as_text().lstrip("\ufeff"))
    unsigned = {k: v for k, v in doc.items() if k != "manifest_checksum"}
    digest = hashlib.sha256(json.dumps(unsigned, sort_keys=True).encode("utf-8")).hexdigest()
    if doc.get("manifest_checksum") != digest or digest != expected_checksum:
        raise ValueError("training_source_oof_prep_checksum_mismatch")
    return {"status": "manifest_only_verified", "prep_manifest_checksum": digest}


@contextmanager
def _scoped_preflight_mode(mode: str) -> Iterator[None]:
    """Use strict controller preflight by default; optional manifest-only mode restores cleanly."""
    if mode == "strict":
        yield
        return
    if mode != "manifest-only":
        raise ValueError(f"invalid_source_preflight_mode:{mode}")
    from services import training_source_preflight

    orig = training_source_preflight.require_oof_training_sources
    training_source_preflight.require_oof_training_sources = _verify_prep_manifest_only
    try:
        yield
    finally:
        training_source_preflight.require_oof_training_sources = orig


def _discover_manifest_path(bucket: Any, cohort_id: str | None = None) -> str:
    if cohort_id:
        candidate = f"walk_forward/oof_cohorts/{cohort_id}/manifest.json"
        if bucket.blob(candidate).exists():
            return candidate
        raise ValueError(f"missing_shadow_manifest:{candidate}")

    manifests = [
        b.name
        for b in bucket.list_blobs(prefix="walk_forward/oof_cohorts/")
        if b.name.endswith("/manifest.json") and b.name.count("/") == 3
    ]
    if not manifests:
        raise ValueError("missing_shadow_manifest:none_found")
    if len(manifests) > 1:
        raise ValueError(f"ambiguous_shadow_manifests:{','.join(manifests)}")
    return manifests[0]


def check_gb2(
    input_dir: Path,
    *,
    shadow_prefix: str | None = None,
    cohort_id: str | None = None,
    as_of: str | None = None,
    candidates: Sequence[str] | None = None,
    source_preflight_mode: str = "strict",
    live_sha: str | None = None,
    run_key: str | None = None,
    repo_root: Path | None = None,
) -> dict[str, Any]:
    """Run Gate G-B2 using real controller dry_run code against local shadow files + FakeD1Client."""
    base = Path(input_dir)
    # S2: manifest-only skips sequence preflight -> strictly marked 【推論】 (inferred), NEVER 【已證實】.
    ev_level = EVIDENCE_VERIFIED if source_preflight_mode == "strict" else EVIDENCE_INFERRED
    inferred_notes: list[str] = []
    if source_preflight_mode == "manifest-only":
        inferred_notes.append(
            "G-B2 使用 manifest-only 模式跳過 sequence manifest 檢查，結果標記為【推論】；正式演練應以 strict 模式執行。"
        )

    resolved_cohort_id: str | None = cohort_id
    resolved_live_sha: str | None = live_sha
    resolved_run_key: str | None = run_key

    try:
        if not base.is_dir():
            raise ValueError(f"missing_input_dir:{base}")

        ensure_controller_on_sys_path(repo_root)
        from services.alpha_model_roster import R33_CHALLENGER_SLOTS, R33_RETIRED_CHALLENGER_SLOTS
        from services.r33_monthly_lifecycle import run_r33_monthly_lifecycle

        cfg_path = base / "gb2_config.json"
        cfg = load_json_strict(cfg_path, label="gb2_config") if cfg_path.is_file() else {}
        eff_shadow_prefix = shadow_prefix if shadow_prefix is not None else cfg.get("shadow_prefix")
        eff_cohort_id = cohort_id or (str(cfg.get("cohort_id")).strip() if cfg.get("cohort_id") else None)
        eff_as_of = as_of or (str(cfg.get("as_of")).strip() if cfg.get("as_of") else None)
        resolved_run_key = run_key or (str(cfg.get("run_key")).strip() if cfg.get("run_key") else None)

        shadow_root = base / "shadow" if (base / "shadow").is_dir() else base
        bucket = hydrate_fake_bucket_from_dir(
            shadow_root,
            strip_prefix=eff_shadow_prefix,
            repo_root=repo_root,
        )

        manifest_path = _discover_manifest_path(bucket, eff_cohort_id)
        raw_manifest = json.loads(bucket.blob(manifest_path).download_as_text())
        if not isinstance(raw_manifest, dict):
            raise ValueError("shadow_manifest_not_object")

        resolved_cohort_id = eff_cohort_id or str(raw_manifest.get("cohort_id") or "").strip()
        if not resolved_cohort_id:
            raise ValueError("shadow_manifest_cohort_id_missing")
        resolved_as_of = eff_as_of or str(raw_manifest.get("end_date") or "").strip()
        if not resolved_as_of:
            raise ValueError("shadow_manifest_as_of_missing")

        producer_sha = str(
            live_sha
            or cfg.get("producer_source_sha")
            or (raw_manifest.get("prep_manifest") or {}).get("producer_source_sha")
            or ""
        ).strip().lower()
        resolved_live_sha = producer_sha or resolved_live_sha

        manifest_rows, expected_fold_artifact_rows = _compute_manifest_declared_rows(raw_manifest, bucket)
        FakeD1Client, _ = load_c4_fakes(repo_root)
        fake_d1 = FakeD1Client()

        def _invoke() -> dict[str, Any]:
            with _scoped_preflight_mode(source_preflight_mode):
                return asyncio.run(
                    run_r33_monthly_lifecycle(
                        manifest_path=manifest_path,
                        cohort_id=resolved_cohort_id,
                        as_of=resolved_as_of,
                        cadence="monthly",
                        calendar={"cutoff": resolved_as_of, "mature_max_date": resolved_as_of},
                        dry_run=True,
                        poll_only=False,
                        bucket=bucket,
                        client=fake_d1,
                        oof_producer="colab",
                        full_fit_producer="colab",
                    )
                )

        if producer_sha:
            with scoped_source_sha(producer_sha):
                result = _invoke()
        else:
            result = _invoke()

        persistence = result.get("persistence") if isinstance(result.get("persistence"), dict) else {}
        coverage = (
            result.get("physical_prediction_coverage")
            if isinstance(result.get("physical_prediction_coverage"), dict)
            else {}
        )
        index_rows = int(persistence.get("prediction_rows") or 0)
        fold_artifact_rows = int(persistence.get("fold_artifact_rows") or 0)
        d1_write_count = len(fake_d1.executed)
        d1_query_count = len(fake_d1.queried)

        failures: list[str] = []
        if result.get("status") != "dry_run":
            failures.append(f"unexpected_status:{result.get('status')}")
        if persistence.get("status") != "dry_run":
            failures.append(f"unexpected_persistence_status:{persistence.get('status')}")
        if index_rows <= 0 or index_rows != manifest_rows:
            failures.append(f"index_rows_mismatch:index={index_rows}:manifest={manifest_rows}")
        if fold_artifact_rows != expected_fold_artifact_rows:
            failures.append(
                f"fold_artifact_rows_mismatch:actual={fold_artifact_rows}:expected={expected_fold_artifact_rows}"
            )
        if coverage.get("declared_end_matches_physical") is not True:
            failures.append("physical_coverage_end_mismatch")
        if d1_write_count != 0:
            failures.append(f"d1_writes_nonzero:{d1_write_count}")

        missing_candidates: list[str] = []
        if candidates is not None:
            present_models = set(str(m) for m in (raw_manifest.get("model_set") or ()))
            for window in raw_manifest.get("windows") or ():
                for slot, metric in (window.get("challenger_metrics") or {}).items():
                    if slot in R33_RETIRED_CHALLENGER_SLOTS:
                        continue
                    name = str((metric or {}).get("model") or R33_CHALLENGER_SLOTS.get(slot) or "").strip()
                    if name and (metric or {}).get("status") == "ready":
                        present_models.add(name)
            missing_candidates = sorted(set(candidates) - present_models)
            if missing_candidates:
                failures.append(f"missing_requested_candidates:{','.join(missing_candidates)}")

        passed = not failures
        reason = "controller_dry_run_index_matches_manifest_zero_d1_writes" if passed else ";".join(failures)
        row = GateRow(
            gate="G-B2",
            passed=passed,
            reason=reason,
            metrics={
                "index_rows": index_rows,
                "manifest_rows": manifest_rows,
                "fold_artifact_rows": fold_artifact_rows,
                "expected_fold_artifact_rows": expected_fold_artifact_rows,
                "d1_write_count": d1_write_count,
                "d1_query_count": d1_query_count,
                "declared_end_matches_physical": bool(coverage.get("declared_end_matches_physical")),
                "source_preflight_mode": source_preflight_mode,
            },
            details={
                "cohort_id": resolved_cohort_id,
                "manifest_path": normalize_rel_path(manifest_path),
                "source_preflight_mode": source_preflight_mode,
                "shadow_prefix": eff_shadow_prefix,
                "missing_candidates": missing_candidates,
            },
            evidence_level=ev_level,
        )
        return build_gate_report(
            script="check_gb2",
            input_dir=base,
            gates=[row],
            inferred_notes=inferred_notes,
            live_sha=resolved_live_sha,
            cohort_id=resolved_cohort_id,
            run_key=resolved_run_key,
        )

    except Exception as exc:  # noqa: BLE001 - fail-closed
        row = GateRow(
            gate="G-B2",
            passed=False,
            reason=f"gb2_check_failed:{type(exc).__name__}:{exc}",
            metrics={"d1_write_count": None},
            details={"error": str(exc), "source_preflight_mode": source_preflight_mode},
            evidence_level=ev_level,
        )
        return build_gate_report(
            script="check_gb2",
            input_dir=base,
            gates=[row],
            inferred_notes=inferred_notes,
            live_sha=resolved_live_sha,
            cohort_id=resolved_cohort_id,
            run_key=resolved_run_key,
        )


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="check_gb2",
        description="G-B2 rehearsal checker: controller dry_run read of shadow manifest with FakeD1Client",
    )
    parser.add_argument("--input-dir", required=True, type=Path, help="Local directory holding shadow manifest & artifacts")
    parser.add_argument("--output", type=Path, default=None, help="Output JSON path (stdout if omitted)")
    parser.add_argument("--shadow-prefix", default=None, help="Optional outer shadow prefix to strip before canonical read")
    parser.add_argument("--cohort-id", default=None, help="Optional explicit cohort_id")
    parser.add_argument("--as-of", default=None, help="Optional explicit knowledge_cutoff_date (YYYY-MM-DD)")
    parser.add_argument("--candidates", default=None, help="Optional comma-separated candidate list to assert present")
    parser.add_argument("--candidates-file", type=Path, default=None, help="Optional file containing candidate list")
    parser.add_argument("--live-sha", default=None, help="Optional live SHA provenance tag")
    parser.add_argument("--run-key", default=None, help="Optional rehearsal run_key provenance tag")
    parser.add_argument(
        "--source-preflight-mode",
        choices=("strict", "manifest-only"),
        default="strict",
        help="strict runs full controller require_oof_training_sources (【已證實】); manifest-only skips sequence check (【推論】)",
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(list(argv) if argv is not None else None)
    try:
        candidates = parse_candidate_list(
            candidates_csv=args.candidates,
            candidates_file=args.candidates_file,
        )
    except ValueError as exc:
        report = build_gate_report(
            script="check_gb2",
            input_dir=args.input_dir,
            gates=[GateRow(gate="G-B2", passed=False, reason=str(exc))],
            live_sha=args.live_sha,
            cohort_id=args.cohort_id,
            run_key=args.run_key,
        )
        text = write_gate_report(report, args.output)
        if args.output is None:
            sys.stdout.write(text)
        return 1

    report = check_gb2(
        args.input_dir,
        shadow_prefix=args.shadow_prefix,
        cohort_id=args.cohort_id,
        as_of=args.as_of,
        candidates=candidates,
        source_preflight_mode=args.source_preflight_mode,
        live_sha=args.live_sha,
        run_key=args.run_key,
    )
    text = write_gate_report(report, args.output)
    if args.output is None:
        sys.stdout.write(text)
    return 0 if report["overall_passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
