"""Unit tests for `outbox_filter.py` including 2026-12-15 SA mandatory exclusions (`board#663`)."""
from __future__ import annotations

import pytest

from scripts.r33_colab.runner.outbox_filter import (
    FORBIDDEN_PROD_EXACT_PATHS,
    FORBIDDEN_PROD_PREFIXES,
    OutboxPathError,
    UNIVERSAL_MODEL_ARTIFACT_SLUGS,
    classify_outbox_path,
    derive_allowed_outbox_prefixes_from_shim,
    filter_outbox_paths,
    filter_vm_sha256_manifest,
    normalize_outbox_rel_path,
    should_include_outbox_path,
)
from scripts.r33_colab.shim import run_job as shim_run_job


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


class TestShimAlignedAllowlistAndUniversalSlugs:
    """Verify board#781 Issue 2: `universal/<slug>/` support and C2<->C3 single-source alignment."""

    @pytest.mark.parametrize("prep_prefix", ["universal", "shadow_a_staging"])
    @pytest.mark.parametrize("run_mode", ["oof", "full_fit"])
    @pytest.mark.parametrize(
        "path",
        [
            "universal/tabm/v20261206.pt",
            "universal/alstm/v20261206.pt",
            "universal/timexer/v20261206.pt",
            "universal/timesfm/v20261206.pt",
            "universal/gnn/v20261206.pt",
            "universal/dlinear/v20261206.pt",
            "universal/patchtst/v20261206.pt",
            "universal/itransformer/v20261206.pt",
        ],
    )
    def test_universal_non_tree_artifacts_included_with_derived_prefixes(
        self, prep_prefix: str, run_mode: str, path: str
    ) -> None:
        derived = derive_allowed_outbox_prefixes_from_shim(
            run_mode=run_mode,
            cohort_id="r33-2026-12",
            prep_prefix=prep_prefix,
            window_ids=(0, 1, 2),
        )
        assert should_include_outbox_path(path, allowed_prefixes=derived) is True
        ok, reason = classify_outbox_path(path, allowed_prefixes=derived)
        assert ok is True
        assert reason is None

    @pytest.mark.parametrize(
        "forbidden_path",
        [
            "universal/serving/lightgbm_v1.txt",
            "universal/serving/tabm/v20261206.pt",
            "universal/registry/active_models.json",
            "universal/registry/v20261206.json",
            "market_regime/hmm_detector.joblib",
            "universal/feature_pool.json",
            "universal/shap_audit.json",
        ],
    )
    def test_forbidden_prod_paths_blocked_even_when_in_allowed_prefixes(
        self, forbidden_path: str
    ) -> None:
        # Even if a caller explicitly passes forbidden prefixes or malicious slugs, defense-in-depth blocks them.
        malicious_derived = derive_allowed_outbox_prefixes_from_shim(
            run_mode="full_fit",
            cohort_id="r33-2026-12",
            prep_prefix="universal",
            model_slugs=("serving", "registry"),
        )
        assert "universal/serving/" not in malicious_derived
        assert "universal/registry/" not in malicious_derived

        for prefixes in (
            malicious_derived,
            ("universal/serving/", "universal/registry/", "market_regime/", "universal/"),
        ):
            ok, reason = classify_outbox_path(forbidden_path, allowed_prefixes=prefixes)
            assert ok is False
            assert reason == "excluded_forbidden_prod_path"
            assert should_include_outbox_path(forbidden_path, allowed_prefixes=prefixes) is False

    @pytest.mark.parametrize("run_mode", ["oof", "full_fit"])
    @pytest.mark.parametrize("prep_prefix", ["universal", "shadow_a_prep"])
    def test_c3_derived_prefixes_cover_all_c2_shim_writable_prefixes(
        self, run_mode: str, prep_prefix: str
    ) -> None:
        cohort_id = "r33-2026-12"
        window_ids = (0, 1, 2, 3)
        shim_fn = getattr(shim_run_job, "default_writable_prefixes", None) or getattr(
            shim_run_job, "_default_writable_prefixes"
        )
        c2_prefixes = shim_fn(
            run_mode=run_mode,
            cohort_id=cohort_id,
            prep_prefix=prep_prefix,
            window_ids=window_ids,
        )
        c3_derived = derive_allowed_outbox_prefixes_from_shim(
            run_mode=run_mode,
            cohort_id=cohort_id,
            prep_prefix=prep_prefix,
            window_ids=window_ids,
        )

        # Every legal C2 writable prefix/exact file (excluding global walk_forward/w<id>/ HMM
        # snapshots and forbidden prod prefixes) MUST pass C3 `should_include_outbox_path`.
        checked = 0
        for raw_prefix in c2_prefixes:
            if raw_prefix.startswith("walk_forward/w") and raw_prefix.endswith("/"):
                continue
            norm = normalize_outbox_rel_path(raw_prefix.rstrip("/"))
            if norm in FORBIDDEN_PROD_EXACT_PATHS or any(
                (norm + "/").startswith(forb) for forb in FORBIDDEN_PROD_PREFIXES
            ):
                continue
            sample_path = f"{raw_prefix}artifact_v20261206.pt" if raw_prefix.endswith("/") else raw_prefix
            ok, reason = classify_outbox_path(sample_path, allowed_prefixes=c3_derived)
            assert ok is True, f"C2 writable path {sample_path!r} silently excluded by C3: {reason}"
            checked += 1
        assert checked >= len(UNIVERSAL_MODEL_ARTIFACT_SLUGS)

        # Verify exact files from C2 (`ic_tracking.json`, and `model_pool.json` for full_fit) pass cleanly.
        assert should_include_outbox_path(f"{prep_prefix}/ic_tracking.json", allowed_prefixes=c3_derived) is True
        if run_mode == "full_fit":
            assert should_include_outbox_path(f"{prep_prefix}/model_pool.json", allowed_prefixes=c3_derived) is True

        # Non-allowed sibling path MUST still be rejected.
        ok_bad, reason_bad = classify_outbox_path("unrelated_root/leak.pt", allowed_prefixes=c3_derived)
        assert ok_bad is False
        assert reason_bad == "excluded_outside_allowed_prefix"

    def test_derivation_prefers_public_default_writable_prefixes_from_shim(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        called: list[dict[str, object]] = []

        def fake_public_writable_prefixes(
            *,
            run_mode: str,
            cohort_id: str,
            prep_prefix: str = "universal",
            window_ids: tuple[int, ...] = (),
            model_slugs: tuple[str, ...] = (),
        ) -> tuple[str, ...]:
            called.append({"run_mode": run_mode, "cohort_id": cohort_id, "prep_prefix": prep_prefix})
            return (
                f"walk_forward/oof_cohorts/{cohort_id}/",
                f"{prep_prefix}/custom_from_c2/",
                "walk_forward/w0/",
                "universal/serving/",
            )

        monkeypatch.setattr(shim_run_job, "default_writable_prefixes", fake_public_writable_prefixes, raising=False)
        derived = derive_allowed_outbox_prefixes_from_shim(
            run_mode="full_fit",
            cohort_id="c-sync",
            prep_prefix="shadow_prep",
        )
        assert len(called) == 1
        assert "shadow_prep/custom_from_c2/" in derived
        assert "universal/timesfm/" in derived
        assert "universal/tabm/" in derived
        assert "walk_forward/w0/" not in derived
        assert "universal/serving/" not in derived
