"""Unit tests for `outbox_filter.py` including 2026-12-15 SA mandatory exclusions (`board#663`)."""
from __future__ import annotations

import pytest

from scripts.r33_colab.runner.outbox_filter import (
    DEFAULT_MODEL_SLUGS,
    FORBIDDEN_PROD_EXACT_PATHS,
    FORBIDDEN_PROD_PREFIXES,
    NON_TREE_UNIVERSAL_SLUGS,
    OutboxPathError,
    classify_outbox_path,
    compute_allowed_outbox_prefixes_sha256,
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
        ff_models = (
            ("TabM", "ALSTM", "TimeXer", "TimesFM", "GNN", "DLinear", "PatchTST", "iTransformer")
            if run_mode == "full_fit"
            else None
        )
        derived = derive_allowed_outbox_prefixes_from_shim(
            run_mode=run_mode,
            cohort_id="r33-2026-12",
            prep_prefix=prep_prefix,
            window_ids=(0, 1, 2),
            release_models=ff_models,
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
        # Must-Fix-2: C2 `default_writable_prefixes` fails closed on forbidden model slugs;
        # `derive_allowed_outbox_prefixes_from_shim` MUST propagate `ValueError` (never swallow).
        with pytest.raises(ValueError, match="forbidden_model_slug:serving"):
            derive_allowed_outbox_prefixes_from_shim(
                run_mode="full_fit",
                cohort_id="r33-2026-12",
                prep_prefix="universal",
                model_slugs=("serving", "registry"),
            )

        # Defense-in-depth: even if a caller manually injects forbidden prefixes into `allowed_prefixes`,
        # `classify_outbox_path` / `should_include_outbox_path` MUST still block them.
        manual_forbidden_prefixes = (
            "universal/serving/",
            "universal/registry/",
            "market_regime/",
            "universal/",
        )
        ok, reason = classify_outbox_path(forbidden_path, allowed_prefixes=manual_forbidden_prefixes)
        assert ok is False
        assert reason == "excluded_forbidden_prod_path"
        assert should_include_outbox_path(forbidden_path, allowed_prefixes=manual_forbidden_prefixes) is False

    @pytest.mark.parametrize("bad_slug", ["serving", "registry", "../serving", "tabm/nested"])
    def test_derive_propagates_forbidden_model_slug_value_error(self, bad_slug: str) -> None:
        with pytest.raises(ValueError, match="forbidden_model_slug:"):
            derive_allowed_outbox_prefixes_from_shim(
                run_mode="oof",
                cohort_id="r33-2026-12",
                prep_prefix="universal",
                model_slugs=(bad_slug,),
            )

    @pytest.mark.parametrize("bad_prep", ["universal/serving", "universal/registry", "market_regime"])
    def test_derive_propagates_forbidden_prep_prefix_value_error(self, bad_prep: str) -> None:
        with pytest.raises(ValueError, match="forbidden_prep_prefix"):
            derive_allowed_outbox_prefixes_from_shim(
                run_mode="oof",
                cohort_id="r33-2026-12",
                prep_prefix=bad_prep,
            )

    def test_single_source_slugs_and_nested_prep_restricts_universal_to_non_tree_models(self) -> None:
        """Should-3: C3 imports single-source slugs from C2; nested prep in OOF allows universal/<non-tree>/ only."""
        assert DEFAULT_MODEL_SLUGS is shim_run_job.DEFAULT_MODEL_SLUGS
        assert NON_TREE_UNIVERSAL_SLUGS is shim_run_job.NON_TREE_UNIVERSAL_SLUGS

        nested = "universal/canonical_adjusted_v6/2026-12-04-cohort"
        derived = derive_allowed_outbox_prefixes_from_shim(
            run_mode="oof",
            cohort_id="r33-2026-12",
            prep_prefix=nested,
            window_ids=(0, 1, 2),
        )
        # Non-tree models are allowed under `universal/<slug>/` AND `<nested>/<slug>/`.
        assert should_include_outbox_path("universal/tabm/v20261206.pt", allowed_prefixes=derived) is True
        assert should_include_outbox_path("universal/timesfm/v20261206.pt", allowed_prefixes=derived) is True
        assert should_include_outbox_path(f"{nested}/tabm/v20261206.pt", allowed_prefixes=derived) is True

        # Tree models under nested prep in OOF MUST stay under `<nested>/<slug>/`, NOT `universal/<slug>/`!
        for tree_slug in ("lightgbm", "extratrees", "xgboost", "lightgbm_mkt0", "lightgbm_noetf"):
            assert f"universal/{tree_slug}/" not in derived
            ok_univ, reason_univ = classify_outbox_path(
                f"universal/{tree_slug}/model.txt", allowed_prefixes=derived
            )
            assert ok_univ is False
            assert reason_univ == "excluded_outside_allowed_prefix"
            assert should_include_outbox_path(
                f"{nested}/{tree_slug}/model.txt", allowed_prefixes=derived
            ) is True

        # Nested prep artifacts (OOF, manifests, frozen_models) are included.
        assert should_include_outbox_path(
            f"{nested}/oof/r33-2026-12/w0/lightgbm.npz", allowed_prefixes=derived
        ) is True
        assert should_include_outbox_path(f"{nested}/manifests/m.json", allowed_prefixes=derived) is True
        assert should_include_outbox_path(
            f"{nested}/frozen_models/lightgbm/a.txt", allowed_prefixes=derived
        ) is True

    def test_exact_filename_allowed_entry_does_not_match_directory_prefix(self) -> None:
        """Nit-2 (kills K12): exact file entries (no trailing `/`) MUST NOT match `<entry>/...`."""
        derived = derive_allowed_outbox_prefixes_from_shim(
            run_mode="full_fit",
            cohort_id="r33-2026-12",
            prep_prefix="shadow_a_prep",
        )
        assert should_include_outbox_path("shadow_a_prep/model_pool.json", allowed_prefixes=derived) is True
        assert should_include_outbox_path("shadow_a_prep/ic_tracking.json", allowed_prefixes=derived) is True

        for rogue_nested in (
            "shadow_a_prep/model_pool.json/x",
            "shadow_a_prep/model_pool.json/nested/file.bin",
            "shadow_a_prep/ic_tracking.json/x",
        ):
            ok, reason = classify_outbox_path(rogue_nested, allowed_prefixes=derived)
            assert ok is False
            assert reason == "excluded_outside_allowed_prefix"
            assert should_include_outbox_path(rogue_nested, allowed_prefixes=derived) is False

        # Deterministic sha256 helper check
        digest = compute_allowed_outbox_prefixes_sha256(derived)
        assert len(digest) == 64
        assert digest == compute_allowed_outbox_prefixes_sha256(list(derived))

    @pytest.mark.parametrize("run_mode", ["oof", "full_fit"])
    @pytest.mark.parametrize("prep_prefix", ["universal", "shadow_a_prep"])
    def test_c3_derived_prefixes_cover_all_c2_shim_writable_prefixes(
        self, run_mode: str, prep_prefix: str
    ) -> None:
        cohort_id = "r33-2026-12"
        window_ids = (0, 1, 2, 3)
        ff_models = ("ExtraTrees", "ExtraTrees_MKT9", "LightGBM", "TabM", "MASTER") if run_mode == "full_fit" else None
        shim_fn = getattr(shim_run_job, "default_writable_prefixes", None) or getattr(
            shim_run_job, "_default_writable_prefixes"
        )
        c2_prefixes = shim_fn(
            run_mode=run_mode,
            cohort_id=cohort_id,
            prep_prefix=prep_prefix,
            window_ids=window_ids,
            release_models=ff_models,
        )
        c3_derived = derive_allowed_outbox_prefixes_from_shim(
            run_mode=run_mode,
            cohort_id=cohort_id,
            prep_prefix=prep_prefix,
            window_ids=window_ids,
            release_models=ff_models,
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
        min_expected = len(ff_models) if ff_models is not None else len(DEFAULT_MODEL_SLUGS)
        assert checked >= min_expected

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
                "universal/tabm/",
                "universal/timesfm/",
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
