"""Unit, boundary, and mutation tests for R33 research arm retention report (SPEC §5 P5 / Card #845)."""
from __future__ import annotations

import hashlib
import io
import json
from pathlib import Path

import numpy as np
import polars as pl
import pytest

from scripts import build_r33_research_retention as cli
from services import alpha_model_roster as roster
from services.r33_calibration_job import pool_score_table
from services.r33_isotonic_calibration import PAVA_TIE_RULE, checksum as canonical_checksum
from services.r33_research_retention import (
    SCHEMA,
    _arbitrary_pool_score_table,
    _day_ic_and_net,
    _read_gcs_json_optional,
    build_retention_report_from_gcs,
    classify_arm_retention,
    evaluate_arms_retention,
    load_research_arms_for_cohort,
    load_retention_policy,
    retention_report_gcs_path,
    upload_retention_report_write_once,
)
from test_r33_roster_selection import _cohort


# --------------------------------------------------------------------------- parity with pool_score_table
@pytest.mark.parametrize("variant", ["mean_z", "mean_z_restandardized"])
def test_arbitrary_pool_score_table_matches_r33_calibration_job_bit_for_bit(variant: str):
    oof, _, pool = _cohort()
    models = ("LightGBM", "ExtraTrees", "TabM")
    ref = pool_score_table(oof, pool, models=models, variant=variant)
    got = _arbitrary_pool_score_table(oof, pool, models=models, variant=variant)

    assert got["models"] == ref["models"]
    assert got["horizon"] == ref["horizon"]
    assert got["entry_limit_up_rows"] == ref["entry_limit_up_rows"]
    assert got["uninformative_model_days"] == ref["uninformative_model_days"]
    assert list(got["day_rows"].keys()) == list(ref["day_rows"].keys())
    np.testing.assert_allclose(got["score"], ref["score"], rtol=0.0, atol=0.0, equal_nan=True)
    np.testing.assert_allclose(got["excess"], ref["excess"], rtol=0.0, atol=0.0, equal_nan=True)
    np.testing.assert_allclose(got["weight"], ref["weight"], rtol=0.0, atol=0.0, equal_nan=True)

    ic_ref, net_ref = _day_ic_and_net(ref, 0.00585)
    ic_got, net_got = _day_ic_and_net(got, 0.00585)
    assert ic_got == ic_ref and net_got == net_ref


# --------------------------------------------------------------------------- three-state boundary cases
def _block(
    *,
    status: str = "scored",
    ic_lb: float | None = 0.01,
    ic_ub: float | None = 0.03,
    net_status: str = "ok",
    net_ub: float | None = 0.001,
) -> dict:
    return {
        "status": status,
        "ic_diff": {
            "status": "ok" if status == "scored" else "insufficient_days",
            "hac_lower": ic_lb,
            "hac_upper": ic_ub,
        },
        "net_diff": {
            "status": net_status,
            "hac_upper": net_ub,
        },
    }


def _bh(*, rejected: bool, tested: bool = True) -> dict:
    return {"tested": tested, "rejected": rejected, "p_adj": 0.01 if rejected else 0.50}


def test_classify_three_state_boundary_matrix():
    # 1. keep_replace only (LB > 0, BH better, net UB == 0.0 exact boundary >= 0) -> keep.
    v1 = classify_arm_retention(
        complete=True,
        replace_block=_block(ic_lb=1e-6, ic_ub=0.02, net_ub=0.0),
        add_block=_block(ic_lb=-0.01, ic_ub=0.01, net_ub=-0.002),
        bh_better_replace=_bh(rejected=True),
        bh_better_add=_bh(rejected=False),
        bh_worse_replace=_bh(rejected=False),
        bh_worse_add=_bh(rejected=False),
    )
    assert v1["decision"] == "keep" and v1["keep_reasons"] == ["keep_replace"]

    # 2. keep_replace blocked when net UB < 0 (even tiny -1e-9) -> unclear.
    v2 = classify_arm_retention(
        complete=True,
        replace_block=_block(ic_lb=0.02, ic_ub=0.04, net_ub=-1e-9),
        add_block=_block(ic_lb=-0.01, ic_ub=0.01, net_ub=0.001),
        bh_better_replace=_bh(rejected=True),
        bh_better_add=_bh(rejected=False),
        bh_worse_replace=_bh(rejected=False),
        bh_worse_add=_bh(rejected=False),
    )
    assert v2["decision"] == "unclear" and "replace_ic_better_blocked_by_net_upper" in v2["reasons"]

    # 3. keep_replace blocked when ic LB == 0.0 (strict > 0 required) -> unclear.
    v3 = classify_arm_retention(
        complete=True,
        replace_block=_block(ic_lb=0.0, ic_ub=0.02, net_ub=0.005),
        add_block=_block(ic_lb=-0.01, ic_ub=0.01, net_ub=0.005),
        bh_better_replace=_bh(rejected=True),
        bh_better_add=_bh(rejected=False),
        bh_worse_replace=_bh(rejected=False),
        bh_worse_add=_bh(rejected=False),
    )
    assert v3["decision"] == "unclear"

    # 4. keep_replace blocked when net_diff has insufficient_days -> unclear (fail-closed).
    v4 = classify_arm_retention(
        complete=True,
        replace_block=_block(ic_lb=0.02, ic_ub=0.04, net_status="insufficient_days", net_ub=None),
        add_block=_block(ic_lb=-0.01, ic_ub=0.01, net_ub=0.005),
        bh_better_replace=_bh(rejected=True),
        bh_better_add=_bh(rejected=False),
        bh_worse_replace=_bh(rejected=False),
        bh_worse_add=_bh(rejected=False),
    )
    assert v4["decision"] == "unclear" and "replace_ic_better_blocked_by_net_upper" in v4["reasons"]

    # 5. keep_add only -> keep.
    v5 = classify_arm_retention(
        complete=True,
        replace_block=_block(ic_lb=-0.01, ic_ub=0.01, net_ub=-0.001),
        add_block=_block(ic_lb=0.005, ic_ub=0.02, net_ub=0.0),
        bh_better_replace=_bh(rejected=False),
        bh_better_add=_bh(rejected=True),
        bh_worse_replace=_bh(rejected=False),
        bh_worse_add=_bh(rejected=False),
    )
    assert v5["decision"] == "keep" and v5["keep_reasons"] == ["keep_add"]

    # 6. Both keep_replace and keep_add -> keep with both reasons.
    v6 = classify_arm_retention(
        complete=True,
        replace_block=_block(ic_lb=0.01, ic_ub=0.03, net_ub=0.001),
        add_block=_block(ic_lb=0.01, ic_ub=0.03, net_ub=0.001),
        bh_better_replace=_bh(rejected=True),
        bh_better_add=_bh(rejected=True),
        bh_worse_replace=_bh(rejected=False),
        bh_worse_add=_bh(rejected=False),
    )
    assert v6["decision"] == "keep" and v6["keep_reasons"] == ["keep_replace", "keep_add"]

    # 7. drop: BOTH replace and add BH worse with IC UB < 0.
    v7 = classify_arm_retention(
        complete=True,
        replace_block=_block(ic_lb=-0.04, ic_ub=-0.005, net_ub=-0.001),
        add_block=_block(ic_lb=-0.03, ic_ub=-1e-6, net_ub=-0.001),
        bh_better_replace=_bh(rejected=False),
        bh_better_add=_bh(rejected=False),
        bh_worse_replace=_bh(rejected=True),
        bh_worse_add=_bh(rejected=True),
    )
    assert v7["decision"] == "drop" and v7["reasons"] == ["drop_both_replace_and_add_bh_worse"]

    # 8. Only ONE side BH worse -> unclear (never drop).
    v8a = classify_arm_retention(
        complete=True,
        replace_block=_block(ic_lb=-0.04, ic_ub=-0.005),
        add_block=_block(ic_lb=-0.01, ic_ub=0.01),
        bh_better_replace=_bh(rejected=False),
        bh_better_add=_bh(rejected=False),
        bh_worse_replace=_bh(rejected=True),
        bh_worse_add=_bh(rejected=False),
    )
    assert v8a["decision"] == "unclear" and "only_one_side_bh_worse" in v8a["reasons"]

    v8b = classify_arm_retention(
        complete=True,
        replace_block=_block(ic_lb=-0.01, ic_ub=0.01),
        add_block=_block(ic_lb=-0.04, ic_ub=-0.005),
        bh_better_replace=_bh(rejected=False),
        bh_better_add=_bh(rejected=False),
        bh_worse_replace=_bh(rejected=False),
        bh_worse_add=_bh(rejected=True),
    )
    assert v8b["decision"] == "unclear" and "only_one_side_bh_worse" in v8b["reasons"]

    # 9. Drop boundary: BH worse rejected but IC UB == 0.0 (strict < 0 required) -> unclear.
    v9 = classify_arm_retention(
        complete=True,
        replace_block=_block(ic_lb=-0.04, ic_ub=0.0),
        add_block=_block(ic_lb=-0.04, ic_ub=-0.005),
        bh_better_replace=_bh(rejected=False),
        bh_better_add=_bh(rejected=False),
        bh_worse_replace=_bh(rejected=True),
        bh_worse_add=_bh(rejected=True),
    )
    assert v9["decision"] == "unclear"

    # 10. Incomplete folds -> unclear regardless of any stats (never drop, never keep).
    v10 = classify_arm_retention(
        complete=False,
        replace_block=_block(ic_lb=-0.04, ic_ub=-0.01),
        add_block=_block(ic_lb=-0.04, ic_ub=-0.01),
        bh_better_replace=_bh(rejected=True),
        bh_better_add=_bh(rejected=True),
        bh_worse_replace=_bh(rejected=True),
        bh_worse_add=_bh(rejected=True),
    )
    assert v10["decision"] == "unclear" and v10["reasons"] == ["incomplete_folds"]


# --------------------------------------------------------------------------- synthetic cohort end-to-end
def _make_arm_frame(base_oof: pl.DataFrame, *, alias: str, scores: np.ndarray) -> pl.DataFrame:
    return base_oof.with_columns(
        pl.lit(alias).alias("model_name"),
        pl.Series("raw_score", scores, dtype=pl.Float64),
    )


def test_evaluate_arms_retention_keep_drop_unclear_and_prod_s_baseline():
    oof, _, pool = _cohort()
    rng = np.random.default_rng(20261221)
    saved_slot_order = roster.R33_SLOT_ORDER

    # Use a 2-model current-month prod S (NOT 7 formal) to verify Option A prod_S baseline.
    prod_s = ("LightGBM", "ExtraTrees")
    tabm = oof.filter(pl.col("model_name") == "TabM")
    target = tabm["target_return"].to_numpy()
    tabm_raw = tabm["raw_score"].to_numpy()

    # 1. Strong positive arm: nearly tracks target_return -> beats TabM AND boosts prod_s -> keep.
    arm_keep = _make_arm_frame(tabm, alias="TabM_SUPER", scores=target + rng.normal(0.0, 0.002, len(target)))
    # 2. Strong negative arm: anti-correlated with target_return -> worse than TabM AND hurts prod_s -> drop.
    arm_drop = _make_arm_frame(tabm, alias="TabM_BAD", scores=-target + rng.normal(0.0, 0.002, len(target)))
    # 3. Neutral arm: identical to TabM + tiny noise -> unclear.
    arm_unclear = _make_arm_frame(tabm, alias="TabM_NOISE", scores=tabm_raw + rng.normal(0.0, 1e-4, len(target)))

    folds_ok = {f"w{i}": {"status": "ready"} for i in range(4)}
    folds_inc = {**folds_ok, "w3": {"status": "failed", "error": "cuda_median"}}

    arms_data = {
        "TabM_SUPER": {
            "base_model": "TabM",
            "frame": arm_keep,
            "folds": folds_ok,
            "failed_folds": [],
            "ready_folds": 4,
            "total_folds": 4,
        },
        "TabM_BAD": {
            "base_model": "TabM",
            "frame": arm_drop,
            "folds": folds_ok,
            "failed_folds": [],
            "ready_folds": 4,
            "total_folds": 4,
        },
        "TabM_NOISE": {
            "base_model": "TabM",
            "frame": arm_unclear,
            "folds": folds_ok,
            "failed_folds": [],
            "ready_folds": 4,
            "total_folds": 4,
        },
        "PatchTST_BROKEN": {
            "base_model": "PatchTST",
            "frame": None,
            "folds": folds_inc,
            "failed_folds": ["w3"],
            "ready_folds": 3,
            "total_folds": 4,
        },
    }

    report = evaluate_arms_retention(
        cohort_id="c-2026-12",
        candidate_oof=oof,
        prod_s=prod_s,
        arms_data=arms_data,
        pool_by_date=pool,
        round_trip_cost=0.00585,
        bh_q=0.10,
        hac_level=0.90,
        min_paired_days=10,
        manifest_checksum="a" * 64,
        generated_at="2026-12-21T18:00:00+00:00",
    )

    # Global roster untouched (no monkey-patching).
    assert roster.R33_SLOT_ORDER == saved_slot_order
    assert report["schema_version"] == SCHEMA
    assert report["report_only"] is True
    assert report["pava_tie_rule"] == PAVA_TIE_RULE
    assert report["keep_add_baseline"]["kind"] == "prod_s"
    assert report["keep_add_baseline"]["models"] == ["LightGBM", "ExtraTrees"]

    # BH ran across all 3 complete arms x 2 tests = 6 hypotheses; incomplete arm excluded from m!
    assert report["bh"]["better"]["m"] == 6
    assert report["bh"]["worse"]["m"] == 6
    assert "PatchTST_BROKEN:replace" not in report["bh"]["better"]["items"]

    assert report["arms"]["TabM_SUPER"]["decision"] == "keep"
    assert report["arms"]["TabM_SUPER"]["keep_reasons"]  # at least keep_replace or keep_add
    assert report["arms"]["TabM_BAD"]["decision"] == "drop"
    assert report["arms"]["TabM_NOISE"]["decision"] == "unclear"
    assert report["arms"]["PatchTST_BROKEN"]["decision"] == "unclear"
    assert report["arms"]["PatchTST_BROKEN"]["reasons"] == ["incomplete_folds"]

    assert report["summary"]["keep"] == ["TabM_SUPER"]
    assert report["summary"]["drop"] == ["TabM_BAD"]
    assert sorted(report["summary"]["unclear"]) == ["PatchTST_BROKEN", "TabM_NOISE"]
    assert report["summary"]["incomplete_arms"] == ["PatchTST_BROKEN"]

    # drop_candidates_for_wei lists only drop arms with review-before-deletion note.
    assert len(report["drop_candidates_for_wei"]) == 1
    drop_row = report["drop_candidates_for_wei"][0]
    assert drop_row["alias"] == "TabM_BAD"
    assert drop_row["note"] == "review_required_before_deletion_by_wei"
    assert drop_row["replace_ic_hac_upper"] < 0.0 and drop_row["add_ic_hac_upper"] < 0.0

    # Strict canonical JSON serialization with allow_nan=False succeeds.
    json.dumps(report, sort_keys=True, allow_nan=False)


def test_cross_candidate_bh_dilutes_borderline_arm():
    """Verify BH runs jointly across all candidates: a borderline arm classified `keep` at m=2
    (both p_replace and p_add ~ 0.033 <= 0.05/0.10) flips to `unclear` when 9 pure-noise arms
    enlarge m to 20 (rank-1/2 thresholds 0.005/0.010 < 0.033)."""
    oof, _, pool = _cohort()
    rng = np.random.default_rng(77)
    prod_s = ("TabM",)
    tabm = oof.filter(pl.col("model_name") == "TabM")
    target = tabm["target_return"].to_numpy()
    raw = tabm["raw_score"].to_numpy()
    days = sorted(tabm["prediction_date"].unique().to_list())
    folds_ok = {f"w{i}": {"status": "ready"} for i in range(4)}

    boost_days = set(days[:10])
    mild_frame = _make_arm_frame(
        tabm,
        alias="TabM_MILD",
        scores=np.where([d in boost_days for d in tabm["prediction_date"].to_list()], target, raw),
    )

    solo = evaluate_arms_retention(
        cohort_id="c-bh",
        candidate_oof=oof,
        prod_s=prod_s,
        arms_data={
            "TabM_MILD": {
                "base_model": "TabM",
                "frame": mild_frame,
                "folds": folds_ok,
                "failed_folds": [],
                "ready_folds": 4,
                "total_folds": 4,
            }
        },
        pool_by_date=pool,
        round_trip_cost=0.00585,
        bh_q=0.10,
        hac_level=0.90,
        min_paired_days=10,
    )
    p_rep = solo["arms"]["TabM_MILD"]["keep_replace"]["ic_diff"]["p_better"]
    p_add = solo["arms"]["TabM_MILD"]["keep_add"]["ic_diff"]["p_better"]
    assert 0.015 < p_rep < 0.05 and 0.015 < p_add < 0.05
    assert solo["bh"]["better"]["m"] == 2
    assert solo["arms"]["TabM_MILD"]["keep_replace"]["bh_better"]["rejected"] is True
    assert solo["arms"]["TabM_MILD"]["keep_add"]["bh_better"]["rejected"] is True
    assert solo["arms"]["TabM_MILD"]["decision"] == "keep"

    # Add 9 pure-noise arms (m=20): rank-1/2 thresholds drop to 0.005 / 0.010 < 0.033 -> unclear!
    crowded = {
        "TabM_MILD": {
            "base_model": "TabM",
            "frame": mild_frame,
            "folds": folds_ok,
            "failed_folds": [],
            "ready_folds": 4,
            "total_folds": 4,
        }
    }
    for i in range(9):
        alias = f"TabM_NULL_{i}"
        crowded[alias] = {
            "base_model": "TabM",
            "frame": _make_arm_frame(tabm, alias=alias, scores=rng.normal(0.0, 1.0, len(raw))),
            "folds": folds_ok,
            "failed_folds": [],
            "ready_folds": 4,
            "total_folds": 4,
        }
    multi = evaluate_arms_retention(
        cohort_id="c-bh",
        candidate_oof=oof,
        prod_s=prod_s,
        arms_data=crowded,
        pool_by_date=pool,
        round_trip_cost=0.00585,
        bh_q=0.10,
        hac_level=0.90,
        min_paired_days=10,
    )
    assert multi["bh"]["better"]["m"] == 20
    assert multi["arms"]["TabM_MILD"]["keep_replace"]["bh_better"]["rejected"] is False
    assert multi["arms"]["TabM_MILD"]["keep_add"]["bh_better"]["rejected"] is False
    assert multi["arms"]["TabM_MILD"]["decision"] == "unclear"


# --------------------------------------------------------------------------- policy loading & CLI fail-closed
def test_policy_loading_and_no_hardcoded_cli_defaults(tmp_path: Path):
    policy_file = tmp_path / "r33_auto_promotion_policy.json"
    policy_doc = {
        "schema_version": "r33-auto-promotion-policy-v1",
        "thresholds": {
            "bh_q": 0.10,
            "hac_level": 0.90,
            "min_paired_days": 20,
        },
    }
    policy_file.write_text(json.dumps(policy_doc), encoding="utf-8")
    loaded, sha = load_retention_policy(policy_file)
    assert loaded == {"bh_q": 0.10, "hac_level": 0.90, "min_paired_days": 20}
    assert len(sha) == 64

    # Nested thresholds.research_retention overrides top-level thresholds when present.
    nested_file = tmp_path / "nested_policy.json"
    nested_file.write_text(
        json.dumps(
            {
                "thresholds": {
                    "bh_q": 0.25,
                    "research_retention": {"bh_q": 0.05, "hac_level": 0.95, "min_paired_days": 15},
                }
            }
        ),
        encoding="utf-8",
    )
    nested_loaded, _ = load_retention_policy(nested_file)
    assert nested_loaded == {"bh_q": 0.05, "hac_level": 0.95, "min_paired_days": 15}

    # Missing policy keys fail closed.
    bad_file = tmp_path / "bad_policy.json"
    bad_file.write_text(json.dumps({"thresholds": {"hac_level": 0.90}}), encoding="utf-8")
    with pytest.raises(ValueError, match="retention_policy_missing_bh_q"):
        load_retention_policy(bad_file)

    # CLI refuses omitting --policy without all 3 explicit flags (no hardcoded defaults).
    with pytest.raises(ValueError, match="thresholds_required_without_policy"):
        cli._resolve_thresholds(policy_path=None, bh_q=0.10, hac_level=0.90, min_paired_days=None)
    with pytest.raises(ValueError, match="thresholds_required_without_policy"):
        cli._resolve_thresholds(policy_path=None, bh_q=None, hac_level=None, min_paired_days=None)

    # CLI refuses combining --policy with CLI overrides (single owner).
    with pytest.raises(ValueError, match="cannot_combine_policy_and_cli_thresholds"):
        cli._resolve_thresholds(policy_path=policy_file, bh_q=0.10, hac_level=None, min_paired_days=None)


# --------------------------------------------------------------------------- GCS read-only & write-once upload
class _FakeBucket:
    def __init__(self, store: dict[str, bytes], *, name: str = "test-bucket"):
        self.name = name
        self.store = dict(store)
        self.reads: list[str] = []
        self.writes: list[tuple[str, int | None]] = []

    def blob(self, path: str):
        bucket = self

        class _Blob:
            def exists(self) -> bool:
                return path in bucket.store

            def download_as_bytes(self) -> bytes:
                bucket.reads.append(path)
                if path not in bucket.store:
                    raise FileNotFoundError(path)
                return bucket.store[path]

            def upload_from_string(self, data, *, content_type=None, if_generation_match=None):
                bucket.writes.append((path, if_generation_match))
                if if_generation_match == 0 and path in bucket.store:
                    raise RuntimeError(f"PreconditionFailed:{path}")
                bucket.store[path] = data if isinstance(data, bytes) else str(data).encode("utf-8")

        return _Blob()


def _arm_gcs_objects(oof: pl.DataFrame, *, cohort_id: str, alias: str, base: str, scores_by_fold: dict[str, np.ndarray]):
    prefix = f"research_ab/{cohort_id}"
    out: dict[str, bytes] = {}
    family = oof.filter(pl.col("model_name") == base)
    for fold in sorted(family["fold_id"].unique().to_list()):
        part = family.filter(pl.col("fold_id") == fold)
        buf = io.BytesIO()
        np.savez(
            buf,
            metadata=np.array(json.dumps({"cohort_id": cohort_id, "fold_id": fold, "model_name": alias})),
            dates=part["prediction_date"].to_numpy().astype(str),
            symbols=part["symbol"].to_numpy().astype(str),
            raw_scores=scores_by_fold[fold],
            targets=part["target_return"].to_numpy(),
        )
        raw = buf.getvalue()
        oof_path = f"{prefix}/oof/{cohort_id}/{fold}/{alias.lower()}.npz"
        out[oof_path] = raw
        out[f"{prefix}/receipts/{alias.lower()}/{fold}.json"] = json.dumps(
            {
                "status": "ready",
                "oof_artifact": oof_path,
                "artifact_checksum": hashlib.sha256(raw).hexdigest(),
                "base_model": base,
                "compare_to": base,
            }
        ).encode("utf-8")
    return out


def test_gcs_build_is_read_only_and_upload_is_write_once():
    oof, _, pool = _cohort()
    rng = np.random.default_rng(11)
    cohort_id = "c-2026-12"
    manifest = {
        "cohort_id": cohort_id,
        "manifest_checksum": "b" * 64,
        "windows": [{"window_id": i} for i in range(4)],
    }
    tabm = oof.filter(pl.col("model_name") == "TabM")
    good_scores = {}
    bad_scores = {}
    for fold in sorted(tabm["fold_id"].unique().to_list()):
        part = tabm.filter(pl.col("fold_id") == fold)
        y = part["target_return"].to_numpy()
        good_scores[fold] = y + rng.normal(0.0, 0.002, len(y))
        bad_scores[fold] = -y + rng.normal(0.0, 0.002, len(y))

    store = {
        f"research_ab/{cohort_id}/run.json": json.dumps({"arms": ["TabM_GOOD", "TabM_WORSE"]}).encode("utf-8"),
        **_arm_gcs_objects(oof, cohort_id=cohort_id, alias="TabM_GOOD", base="TabM", scores_by_fold=good_scores),
        **_arm_gcs_objects(oof, cohort_id=cohort_id, alias="TabM_WORSE", base="TabM", scores_by_fold=bad_scores),
    }
    bucket = _FakeBucket(store)

    report = build_retention_report_from_gcs(
        bucket=bucket,
        manifest=manifest,
        candidate_oof=oof,
        family_oof=oof,
        prod_s=("LightGBM", "ExtraTrees"),
        pool_by_date=pool,
        round_trip_cost=0.00585,
        bh_q=0.10,
        hac_level=0.90,
        min_paired_days=10,
    )
    assert bucket.writes == []  # strictly read-only
    assert report["summary"]["keep"] == ["TabM_GOOD"]
    assert report["summary"]["drop"] == ["TabM_WORSE"]
    assert len(report["drop_candidates_for_wei"]) == 1

    # Write-once upload lands ONLY at research_ab/<cohort>/retention_report.json with if_generation_match=0.
    gcs_path, sha = upload_retention_report_write_once(bucket, cohort_id=cohort_id, report=report)
    assert gcs_path == retention_report_gcs_path(cohort_id) == f"research_ab/{cohort_id}/retention_report.json"
    assert len(sha) == 64
    assert bucket.writes == [(gcs_path, 0)]

    # Second upload fails closed (write-once precondition).
    with pytest.raises(RuntimeError, match="PreconditionFailed"):
        upload_retention_report_write_once(bucket, cohort_id=cohort_id, report=report)


def test_cli_run_build_end_to_end_and_pool_sha_guard(tmp_path: Path, monkeypatch):
    oof, _, pool = _cohort()
    rng = np.random.default_rng(19)
    cohort_id = "c-2026-12"
    manifest_path = f"walk_forward/oof_cohorts/{cohort_id}/manifest.json"
    dates = sorted(set(oof["prediction_date"].to_numpy().astype(str)))
    pool_slice = {d: sorted(pool[d]) for d in sorted(pool) if dates[0] <= d <= dates[-1]}
    pool_sha = canonical_checksum(pool_slice)

    pool_json = tmp_path / "pool.json"
    pool_json.write_text(json.dumps({d: sorted(s) for d, s in sorted(pool.items())}), encoding="utf-8")

    policy_json = tmp_path / "policy.json"
    policy_json.write_text(
        json.dumps({"thresholds": {"bh_q": 0.10, "hac_level": 0.90, "min_paired_days": 10}}),
        encoding="utf-8",
    )

    tabm = oof.filter(pl.col("model_name") == "TabM")
    bad_scores = {
        fold: -tabm.filter(pl.col("fold_id") == fold)["target_return"].to_numpy()
        + rng.normal(0.0, 0.002, tabm.filter(pl.col("fold_id") == fold).height)
        for fold in sorted(tabm["fold_id"].unique().to_list())
    }
    store = {
        f"r33/monthly_candidates/{cohort_id}/bundle.json": json.dumps(
            {
                "cohort_id": cohort_id,
                "manifest_path": manifest_path,
                "calibration": {"model_order": ["LightGBM", "ExtraTrees"]},
            }
        ).encode("utf-8"),
        f"r33/monthly_candidates/{cohort_id}/oof_checks.json": json.dumps(
            {
                "gate_cost": {"commission": 0.001425, "tax": 0.003, "round_trip_cost": 0.00585},
                "pool": {"membership_sha256": pool_sha},
            }
        ).encode("utf-8"),
        f"research_ab/{cohort_id}/run.json": json.dumps({"arms": ["TabM_BAD"]}).encode("utf-8"),
        **_arm_gcs_objects(oof, cohort_id=cohort_id, alias="TabM_BAD", base="TabM", scores_by_fold=bad_scores),
    }
    bucket = _FakeBucket(store)

    manifest_obj = {
        "cohort_id": cohort_id,
        "manifest_checksum": "c" * 64,
        "sequence_gcs_prefix": "seq/p",
        "windows": [{"window_id": i} for i in range(4)],
    }
    monkeypatch.setattr(cli, "load_verified_oof_manifest", lambda path, bucket, require_formal_lineage=True: (manifest_obj, "m"))
    monkeypatch.setattr(
        cli,
        "load_oof_prediction_rows",
        lambda manifest, bucket: [{"prediction_date": d} for d in dates],
    )
    monkeypatch.setattr(cli, "load_raw_open_close", lambda bucket, prefix, start: (pl.DataFrame(), {"source": "fake"}))
    monkeypatch.setattr(cli, "entry_limit_up_rows", lambda prices: pl.DataFrame())
    monkeypatch.setattr(cli, "oof_frame", lambda preds, lim: oof)
    monkeypatch.setattr(cli, "candidate_oof", lambda manifest, bucket, family: (oof, {}, (0, 0)))

    out_path = tmp_path / "retention_report.json"
    summary = cli.run_build(
        bucket=bucket,
        cohort_id=cohort_id,
        prod_s_source="cohort-bundle",
        out_path=out_path,
        policy_path=policy_json,
        pool_json_path=pool_json,
        upload=False,
    )
    assert out_path.is_file()
    assert summary["uploaded_path"] is None
    assert bucket.writes == []
    assert summary["summary"]["drop"] == ["TabM_BAD"]
    assert summary["drop_candidates_for_wei_count"] == 1

    written = json.loads(out_path.read_text(encoding="utf-8"))
    assert written["report_only"] is True
    assert written["pava_tie_rule"] == PAVA_TIE_RULE
    assert written["thresholds"]["source"] == "policy_file"
    assert written["thresholds"]["policy_sha256"] is not None
    assert written["provenance"]["inputs"]["pool"]["membership_sha256"] == pool_sha

    # Upload flag performs write-once upload ONLY to research_ab/<cohort>/retention_report.json.
    summary_up = cli.run_build(
        bucket=bucket,
        cohort_id=cohort_id,
        prod_s_source="cohort-bundle",
        out_path=tmp_path / "retention_report_up.json",
        policy_path=policy_json,
        pool_json_path=pool_json,
        upload=True,
    )
    assert summary_up["uploaded_path"] == f"research_ab/{cohort_id}/retention_report.json"
    assert bucket.writes == [(f"research_ab/{cohort_id}/retention_report.json", 0)]

    # Tampered pool JSON fails closed on sealed membership_sha256 mismatch.
    bad_pool_json = tmp_path / "bad_pool.json"
    tampered = {d: sorted(s) for d, s in sorted(pool.items())}
    first_day = next(iter(tampered))
    tampered[first_day] = tampered[first_day][:-1]
    bad_pool_json.write_text(json.dumps(tampered), encoding="utf-8")
    with pytest.raises(ValueError, match="pool_membership_sha256_mismatch"):
        cli.run_build(
            bucket=bucket,
            cohort_id=cohort_id,
            prod_s_source="cohort-bundle",
            out_path=tmp_path / "should_not_write.json",
            policy_path=policy_json,
            pool_json_path=bad_pool_json,
            upload=False,
        )


# --------------------------------------------------------------------------- F1 fail-closed GCS & empty-arm guards
class _FaultyBucket(_FakeBucket):
    def __init__(self, store: dict[str, bytes], *, errors: dict[str, Exception], name: str = "test-bucket"):
        super().__init__(store, name=name)
        self.errors = dict(errors)

    def blob(self, path: str):
        bucket = self
        base_blob = super().blob(path)

        class _Blob:
            def exists(self) -> bool:
                if path in bucket.errors:
                    from google.api_core.exceptions import NotFound

                    if isinstance(bucket.errors[path], NotFound):
                        return False
                    raise bucket.errors[path]
                return base_blob.exists()

            def download_as_bytes(self) -> bytes:
                bucket.reads.append(path)
                if path in bucket.errors:
                    raise bucket.errors[path]
                return base_blob.download_as_bytes()

            def upload_from_string(self, data, *, content_type=None, if_generation_match=None):
                return base_blob.upload_from_string(
                    data,
                    content_type=content_type,
                    if_generation_match=if_generation_match,
                )

        return _Blob()


def test_read_gcs_json_optional_only_swallows_not_found():
    from google.api_core.exceptions import NotFound, ServiceUnavailable

    # 1. FileNotFoundError and google.api_core.exceptions.NotFound return None.
    b_missing = _FaultyBucket(
        {},
        errors={"a/not_found.json": NotFound("404 No such object")},
    )
    assert _read_gcs_json_optional(b_missing, "a/absent.json") is None
    assert _read_gcs_json_optional(b_missing, "a/not_found.json") is None

    # 2. 503 ServiceUnavailable propagates.
    b_503 = _FaultyBucket(
        {},
        errors={"a/run.json": ServiceUnavailable("503 backend unavailable")},
    )
    with pytest.raises(ServiceUnavailable):
        _read_gcs_json_optional(b_503, "a/run.json")

    # 3. TimeoutError propagates.
    b_timeout = _FaultyBucket(
        {},
        errors={"a/run.json": TimeoutError("gcs read timed out")},
    )
    with pytest.raises(TimeoutError):
        _read_gcs_json_optional(b_timeout, "a/run.json")

    # 4. Corrupt JSON propagates JSONDecodeError.
    b_bad_json = _FakeBucket({"a/run.json": b"{corrupt json"})
    with pytest.raises(json.JSONDecodeError):
        _read_gcs_json_optional(b_bad_json, "a/run.json")

    # 5. Non-object JSON (list / null) fails closed.
    b_non_obj = _FakeBucket({"a/list.json": b'["not", "dict"]', "a/null.json": b"null"})
    with pytest.raises(ValueError, match="gcs_json_invalid_object"):
        _read_gcs_json_optional(b_non_obj, "a/list.json")
    with pytest.raises(ValueError, match="gcs_json_invalid_object"):
        _read_gcs_json_optional(b_non_obj, "a/null.json")


def test_empty_or_unreadable_research_arms_fail_closed_with_zero_uploads(tmp_path: Path, monkeypatch):
    from google.api_core.exceptions import NotFound, ServiceUnavailable

    oof, _, pool = _cohort()
    cohort_id = "c-2026-12-formal-no-research"
    manifest_path = f"walk_forward/oof_cohorts/{cohort_id}/manifest.json"
    dates = sorted(set(oof["prediction_date"].to_numpy().astype(str)))
    pool_slice = {d: sorted(pool[d]) for d in sorted(pool) if dates[0] <= d <= dates[-1]}
    pool_sha = canonical_checksum(pool_slice)

    pool_json = tmp_path / "pool.json"
    pool_json.write_text(json.dumps({d: sorted(s) for d, s in sorted(pool.items())}), encoding="utf-8")
    policy_json = tmp_path / "policy.json"
    policy_json.write_text(
        json.dumps({"thresholds": {"bh_q": 0.10, "hac_level": 0.90, "min_paired_days": 10}}),
        encoding="utf-8",
    )

    base_store = {
        f"r33/monthly_candidates/{cohort_id}/bundle.json": json.dumps(
            {
                "cohort_id": cohort_id,
                "manifest_path": manifest_path,
                "calibration": {"model_order": ["LightGBM", "ExtraTrees"]},
            }
        ).encode("utf-8"),
        f"r33/monthly_candidates/{cohort_id}/oof_checks.json": json.dumps(
            {
                "gate_cost": {"commission": 0.001425, "tax": 0.003, "round_trip_cost": 0.00585},
                "pool": {"membership_sha256": pool_sha},
            }
        ).encode("utf-8"),
    }
    manifest_obj = {
        "cohort_id": cohort_id,
        "manifest_checksum": "d" * 64,
        "sequence_gcs_prefix": "seq/p",
        "windows": [{"window_id": i} for i in range(4)],
    }
    monkeypatch.setattr(cli, "load_verified_oof_manifest", lambda path, bucket, require_formal_lineage=True: (manifest_obj, "m"))
    monkeypatch.setattr(cli, "load_oof_prediction_rows", lambda manifest, bucket: [{"prediction_date": d} for d in dates])
    monkeypatch.setattr(cli, "load_raw_open_close", lambda bucket, prefix, start: (pl.DataFrame(), {"source": "fake"}))
    monkeypatch.setattr(cli, "entry_limit_up_rows", lambda prices: pl.DataFrame())
    monkeypatch.setattr(cli, "oof_frame", lambda preds, lim: oof)
    monkeypatch.setattr(cli, "candidate_oof", lambda manifest, bucket, family: (oof, {}, (0, 0)))

    run_json_path = f"research_ab/{cohort_id}/run.json"
    cases = [
        ("missing_run_json", dict(base_store), {run_json_path: NotFound("404")}, ValueError, f"research_arms_empty:{cohort_id}"),
        ("empty_arms_list", {**base_store, run_json_path: json.dumps({"arms": []}).encode("utf-8")}, {}, ValueError, f"research_arms_empty:{cohort_id}"),
        ("run_json_503", dict(base_store), {run_json_path: ServiceUnavailable("503")}, ServiceUnavailable, "503"),
        ("run_json_timeout", dict(base_store), {run_json_path: TimeoutError("timed out")}, TimeoutError, "timed out"),
        ("run_json_corrupt", {**base_store, run_json_path: b"{not-json"}, {}, json.JSONDecodeError, None),
    ]

    for label, store, errors, exc_type, match in cases:
        bucket = _FaultyBucket(store, errors=errors)
        out_path = tmp_path / f"report_{label}.json"
        with pytest.raises(exc_type, match=match):
            cli.run_build(
                bucket=bucket,
                cohort_id=cohort_id,
                prod_s_source="cohort-bundle",
                out_path=out_path,
                policy_path=policy_json,
                pool_json_path=pool_json,
                upload=True,
            )
        assert not out_path.exists(), f"{label}: local output must not be written on failure"
        assert bucket.writes == [], f"{label}: write-once GCS path must not be uploaded on failure"

    # Direct load_research_arms_for_cohort, evaluate_arms_retention, and upload_retention_report_write_once fail closed.
    with pytest.raises(ValueError, match=f"research_arms_empty:{cohort_id}"):
        load_research_arms_for_cohort(
            bucket=_FaultyBucket({}, errors={run_json_path: NotFound("404")}),
            manifest=manifest_obj,
            family_oof=oof,
        )
    with pytest.raises(ValueError, match=f"research_arms_empty:{cohort_id}"):
        load_research_arms_for_cohort(
            bucket=_FakeBucket({run_json_path: json.dumps({"arms": []}).encode("utf-8")}),
            manifest=manifest_obj,
            family_oof=oof,
        )
    with pytest.raises(ValueError, match=f"research_run_arms_invalid:{cohort_id}"):
        load_research_arms_for_cohort(
            bucket=_FakeBucket({run_json_path: json.dumps({"arms": "not-a-list"}).encode("utf-8")}),
            manifest=manifest_obj,
            family_oof=oof,
        )
    with pytest.raises(ValueError, match=f"research_arms_empty:{cohort_id}"):
        evaluate_arms_retention(
            cohort_id=cohort_id,
            candidate_oof=oof,
            prod_s=("LightGBM", "ExtraTrees"),
            arms_data={},
            pool_by_date=pool,
            round_trip_cost=0.00585,
            bh_q=0.10,
            hac_level=0.90,
            min_paired_days=10,
        )
    empty_bucket = _FakeBucket({})
    with pytest.raises(ValueError, match=f"research_arms_empty:{cohort_id}"):
        upload_retention_report_write_once(
            empty_bucket,
            cohort_id=cohort_id,
            report={"summary": {"total_arms": 0}, "arms": {}},
        )
    assert empty_bucket.writes == []


def test_receipt_503_timeout_and_corrupt_json_fail_closed_even_on_later_fold():
    from google.api_core.exceptions import NotFound, ServiceUnavailable

    oof, _, _ = _cohort()
    cohort_id = "c-2026-12"
    manifest = {
        "cohort_id": cohort_id,
        "manifest_checksum": "e" * 64,
        "windows": [{"window_id": i} for i in range(4)],
    }
    tabm = oof.filter(pl.col("model_name") == "TabM")
    scores = {
        fold: tabm.filter(pl.col("fold_id") == fold)["target_return"].to_numpy()
        for fold in sorted(tabm["fold_id"].unique().to_list())
    }
    valid_store = {
        f"research_ab/{cohort_id}/run.json": json.dumps({"arms": ["TabM_GOOD"]}).encode("utf-8"),
        **_arm_gcs_objects(oof, cohort_id=cohort_id, alias="TabM_GOOD", base="TabM", scores_by_fold=scores),
    }

    # Fault on fold w2 (after w0 already provided base_model) must STILL propagate!
    w2_receipt = f"research_ab/{cohort_id}/receipts/tabm_good/w2.json"

    with pytest.raises(ServiceUnavailable):
        load_research_arms_for_cohort(
            bucket=_FaultyBucket(valid_store, errors={w2_receipt: ServiceUnavailable("503 on w2 receipt")}),
            manifest=manifest,
            family_oof=oof,
        )

    with pytest.raises(TimeoutError):
        load_research_arms_for_cohort(
            bucket=_FaultyBucket(valid_store, errors={w2_receipt: TimeoutError("timeout on w2 receipt")}),
            manifest=manifest,
            family_oof=oof,
        )

    corrupt_store = {**valid_store, w2_receipt: b"{broken receipt"}
    with pytest.raises(json.JSONDecodeError):
        load_research_arms_for_cohort(
            bucket=_FakeBucket(corrupt_store),
            manifest=manifest,
            family_oof=oof,
        )

    # Legitimate 404 NotFound on w2 receipt still yields an incomplete arm (not a crash).
    missing_w2_store = {k: v for k, v in valid_store.items() if k != w2_receipt}
    loaded = load_research_arms_for_cohort(
        bucket=_FaultyBucket(missing_w2_store, errors={w2_receipt: NotFound("404 w2 missing")}),
        manifest=manifest,
        family_oof=oof,
    )
    assert loaded["TabM_GOOD"]["base_model"] == "TabM"
    assert loaded["TabM_GOOD"]["ready_folds"] == 3
    assert loaded["TabM_GOOD"]["failed_folds"] == ["w2"]


def test_pava_tie_rule_recorded_and_validated():
    oof, _, pool = _cohort()
    tabm = oof.filter(pl.col("model_name") == "TabM")
    folds_ok = {f"w{i}": {"status": "ready"} for i in range(4)}
    arms_data = {
        "TabM_SAME": {
            "base_model": "TabM",
            "frame": _make_arm_frame(tabm, alias="TabM_SAME", scores=tabm["raw_score"].to_numpy()),
            "folds": folds_ok,
            "failed_folds": [],
            "ready_folds": 4,
            "total_folds": 4,
        }
    }

    rep_default = evaluate_arms_retention(
        cohort_id="c-pava",
        candidate_oof=oof,
        prod_s=("LightGBM", "ExtraTrees"),
        arms_data=arms_data,
        pool_by_date=pool,
        round_trip_cost=0.00585,
        bh_q=0.10,
        hac_level=0.90,
        min_paired_days=10,
    )
    assert rep_default["pava_tie_rule"] == PAVA_TIE_RULE

    rep_legacy = evaluate_arms_retention(
        cohort_id="c-pava",
        candidate_oof=oof,
        prod_s=("LightGBM", "ExtraTrees"),
        arms_data=arms_data,
        pool_by_date=pool,
        round_trip_cost=0.00585,
        bh_q=0.10,
        hac_level=0.90,
        min_paired_days=10,
        pava_tie_rule="sequential_v0",
    )
    assert rep_legacy["pava_tie_rule"] == "sequential_v0"

    with pytest.raises(ValueError, match="r33_calibration_pava_tie_rule_unknown"):
        evaluate_arms_retention(
            cohort_id="c-pava",
            candidate_oof=oof,
            prod_s=("LightGBM", "ExtraTrees"),
            arms_data=arms_data,
            pool_by_date=pool,
            round_trip_cost=0.00585,
            bh_q=0.10,
            hac_level=0.90,
            min_paired_days=10,
            pava_tie_rule="unknown_rule",
        )


def test_cli_main_exits_nonzero_and_skips_upload_when_run_json_missing_or_503(tmp_path: Path, monkeypatch):
    from google.api_core.exceptions import NotFound, ServiceUnavailable

    oof, _, pool = _cohort()
    cohort_id = "c-2026-12-cli"
    manifest_path = f"walk_forward/oof_cohorts/{cohort_id}/manifest.json"
    dates = sorted(set(oof["prediction_date"].to_numpy().astype(str)))
    pool_slice = {d: sorted(pool[d]) for d in sorted(pool) if dates[0] <= d <= dates[-1]}
    pool_sha = canonical_checksum(pool_slice)

    pool_json = tmp_path / "pool.json"
    pool_json.write_text(json.dumps({d: sorted(s) for d, s in sorted(pool.items())}), encoding="utf-8")
    policy_json = tmp_path / "policy.json"
    policy_json.write_text(
        json.dumps({"thresholds": {"bh_q": 0.10, "hac_level": 0.90, "min_paired_days": 10}}),
        encoding="utf-8",
    )
    base_store = {
        f"r33/monthly_candidates/{cohort_id}/bundle.json": json.dumps(
            {
                "cohort_id": cohort_id,
                "manifest_path": manifest_path,
                "calibration": {"model_order": ["LightGBM", "ExtraTrees"]},
            }
        ).encode("utf-8"),
        f"r33/monthly_candidates/{cohort_id}/oof_checks.json": json.dumps(
            {
                "gate_cost": {"commission": 0.001425, "tax": 0.003, "round_trip_cost": 0.00585},
                "pool": {"membership_sha256": pool_sha},
            }
        ).encode("utf-8"),
    }
    manifest_obj = {
        "cohort_id": cohort_id,
        "manifest_checksum": "f" * 64,
        "sequence_gcs_prefix": "seq/p",
        "windows": [{"window_id": i} for i in range(4)],
    }
    monkeypatch.setattr(cli, "load_verified_oof_manifest", lambda path, bucket, require_formal_lineage=True: (manifest_obj, "m"))
    monkeypatch.setattr(cli, "load_oof_prediction_rows", lambda manifest, bucket: [{"prediction_date": d} for d in dates])
    monkeypatch.setattr(cli, "load_raw_open_close", lambda bucket, prefix, start: (pl.DataFrame(), {"source": "fake"}))
    monkeypatch.setattr(cli, "entry_limit_up_rows", lambda prices: pl.DataFrame())
    monkeypatch.setattr(cli, "oof_frame", lambda preds, lim: oof)
    monkeypatch.setattr(cli, "candidate_oof", lambda manifest, bucket, family: (oof, {}, (0, 0)))

    run_json_path = f"research_ab/{cohort_id}/run.json"
    for label, err, exc_type in (
        ("not_found", NotFound("404"), ValueError),
        ("http_503", ServiceUnavailable("503"), ServiceUnavailable),
    ):
        fake_bucket = _FaultyBucket(base_store, errors={run_json_path: err})

        class _FakeClient:
            def bucket(self, _name: str):
                return fake_bucket

        import google.cloud.storage as gcs_storage

        monkeypatch.setattr(gcs_storage, "Client", lambda: _FakeClient())
        out_path = tmp_path / f"cli_{label}.json"
        with pytest.raises(exc_type):
            cli.main(
                [
                    "--cohort",
                    cohort_id,
                    "--prod-s-source",
                    "cohort-bundle",
                    "--out",
                    str(out_path),
                    "--policy",
                    str(policy_json),
                    "--pool-json",
                    str(pool_json),
                    "--bucket",
                    "test-bucket",
                    "--upload",
                ]
            )
        assert not out_path.exists()
        assert fake_bucket.writes == []
