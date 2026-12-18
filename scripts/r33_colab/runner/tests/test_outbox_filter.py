"""Unit tests for `outbox_filter.py` including 2026-12-15 SA mandatory exclusions (`board#663`)."""
from __future__ import annotations

import pytest

from scripts.r33_colab.runner.outbox_filter import (
    OutboxPathError,
    classify_outbox_path,
    filter_outbox_paths,
    filter_vm_sha256_manifest,
    normalize_outbox_rel_path,
    should_include_outbox_path,
)


class TestSaMandatoryExclusions:
    """Verify 2026-12-15 Claude SA supplement (`board#663`, from PR #670 r2 CR)."""

    @pytest.mark.parametrize(
        "path",
        [
            "walk_forward/oof_cohorts/r33-2026-12/w0/feature_pool.json",
            "walk_forward/oof_cohorts/r33-2026-12/w3/feature_pool.json",
            "walk_forward/oof_cohorts/r33-2026-12/w12/feature_pool.json",
            "oof_cohorts/r33-2026-12/w0/feature_pool.json",
        ],
    )
    def test_excludes_per_window_feature_pool_json(self, path: str) -> None:
        ok, reason = classify_outbox_path(path)
        assert ok is False
        assert reason == "excluded_window_feature_pool"
        assert should_include_outbox_path(path) is False

    @pytest.mark.parametrize(
        "path",
        [
            "walk_forward/w0/hmm_detector.joblib",
            "walk_forward/w3/hmm_detector.joblib",
            "walk_forward/w6/hmm_detector.pkl",
            "walk_forward/w2/hmm_detector.json",
            "walk_forward/w0/metadata.json",
            "walk_forward/w10/anything_under_global_window.npz",
        ],
    )
    def test_excludes_global_walk_forward_hmm_files(self, path: str) -> None:
        ok, reason = classify_outbox_path(path)
        assert ok is False
        assert reason == "excluded_global_wf_hmm"
        assert should_include_outbox_path(path) is False

    @pytest.mark.parametrize(
        "path",
        [
            "universal/serving/lightgbm_v1.txt",
            "universal/registry/active_models.json",
            "universal/feature_pool.json",
            "universal/shap_audit.json",
            "market_regime/hmm_detector.joblib",
        ],
    )
    def test_excludes_forbidden_production_paths(self, path: str) -> None:
        ok, reason = classify_outbox_path(path)
        assert ok is False
        assert reason == "excluded_forbidden_prod_path"

    @pytest.mark.parametrize(
        "path",
        [
            "walk_forward/oof_cohorts/r33-2026-12/manifest.json",
            "walk_forward/oof_cohorts/r33-2026-12/w0/lightgbm.npz",
            "walk_forward/oof_cohorts/r33-2026-12/w3/timexer.evidence.json",
            "universal/oof/r33-2026-12/w6/alstm.npz",
            "walk_forward/oof_cohorts/r33-2026-12/full_fit/2026-12-04.run1.terminal.json",
            "walk_forward/oof_cohorts/r33-2026-12/full_fit/lightgbm/model.txt",
        ],
    )
    def test_includes_valid_manifest_and_artifact_paths(self, path: str) -> None:
        ok, reason = classify_outbox_path(path)
        assert ok is True
        assert reason is None
        assert should_include_outbox_path(path) is True


class TestFilterHelpersAndSafety:
    def test_filter_outbox_paths_partitions_cleanly(self) -> None:
        candidates = [
            "walk_forward/oof_cohorts/c1/manifest.json",
            "walk_forward/oof_cohorts/c1/w0/lightgbm.npz",
            "walk_forward/oof_cohorts/c1/w0/feature_pool.json",
            "walk_forward/w0/hmm_detector.joblib",
            "walk_forward/w0/metadata.json",
            "universal/serving/leak.json",
        ]
        res = filter_outbox_paths(candidates)
        assert res.included == (
            "walk_forward/oof_cohorts/c1/manifest.json",
            "walk_forward/oof_cohorts/c1/w0/lightgbm.npz",
        )
        assert res.excluded == {
            "universal/serving/leak.json": "excluded_forbidden_prod_path",
            "walk_forward/oof_cohorts/c1/w0/feature_pool.json": "excluded_window_feature_pool",
            "walk_forward/w0/hmm_detector.joblib": "excluded_global_wf_hmm",
            "walk_forward/w0/metadata.json": "excluded_global_wf_hmm",
        }

    def test_filter_outbox_paths_enforces_allowed_prefixes(self) -> None:
        res = filter_outbox_paths(
            [
                "walk_forward/oof_cohorts/c1/manifest.json",
                "walk_forward/oof_cohorts/other/manifest.json",
                "walk_forward/oof_cohorts/c1/w0/feature_pool.json",
            ],
            allowed_prefixes=["walk_forward/oof_cohorts/c1/"],
        )
        assert res.included == ("walk_forward/oof_cohorts/c1/manifest.json",)
        assert res.excluded["walk_forward/oof_cohorts/other/manifest.json"] == "excluded_outside_allowed_prefix"
        assert res.excluded["walk_forward/oof_cohorts/c1/w0/feature_pool.json"] == "excluded_window_feature_pool"

    def test_filter_vm_sha256_manifest_removes_excluded_entries(self) -> None:
        sha = "a" * 64
        vm_manifest = {
            "producer_runtime": "colab-l4",
            "files": {
                "walk_forward/oof_cohorts/c1/manifest.json": {"sha256": sha, "producer_runtime": "colab-l4"},
                "walk_forward/oof_cohorts/c1/w1/feature_pool.json": {"sha256": sha, "producer_runtime": "colab-l4"},
                "walk_forward/w1/hmm_detector.joblib": {"sha256": sha, "producer_runtime": "colab-l4"},
            },
        }
        filtered, excluded = filter_vm_sha256_manifest(vm_manifest)
        assert filtered["producer_runtime"] == "colab-l4"
        assert list(filtered["files"].keys()) == ["walk_forward/oof_cohorts/c1/manifest.json"]
        assert set(excluded.keys()) == {
            "walk_forward/oof_cohorts/c1/w1/feature_pool.json",
            "walk_forward/w1/hmm_detector.joblib",
        }

    @pytest.mark.parametrize(
        "bad_path",
        [
            "",
            "/etc/passwd",
            "../escape.json",
            "walk_forward/../../etc/hosts",
            "walk_forward\\oof\\file.npz",
            "gs://bucket/walk_forward/file.npz",
        ],
    )
    def test_rejects_malformed_or_traversal_paths(self, bad_path: str) -> None:
        with pytest.raises(OutboxPathError):
            normalize_outbox_rel_path(bad_path)
