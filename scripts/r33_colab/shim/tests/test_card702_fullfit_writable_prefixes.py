"""Card #702 regression & contract tests: full_fit release_models-scoped writable prefixes & fail-closed save verification.

Verifies Claude SA (2026-12-25) mandatory requirements:
1. `run_mode="oof"` writable prefix behavior is 100% unchanged (tree models still blocked from `universal/<slug>/`).
2. `run_mode="full_fit"` allows `universal/<slug>/` ONLY for models in THIS run's `release_models`
   (matching `full_fit_verifier.py`'s `release_training_contract.models` scope), including tree models
   and tree challengers (`ExtraTrees`, `ExtraTrees_MKT9`, `LightGBM`, `LightGBM_NOETF`, etc.).
3. Models NOT listed in `release_models` (BOTH tree and non-tree) CANNOT write `universal/<slug>/`
   in `run_mode="full_fit"`, and empty/missing `release_models` fails closed with ZERO `universal/<slug>/`
   prefixes (never silently falling back to opening the entire roster).
4. Forbidden prefixes (`universal/serving/`, `universal/registry/`, `market_regime/`, and
   `FORBIDDEN_WRITABLE_SLUGS`) remain strictly blocked in `run_mode="full_fit"`.
5. C3 runner (`derive_allowed_outbox_prefixes_from_shim` and `R33ColabRunner._freeze_allowed_outbox_prefixes_from_request`)
   derives the EXACT SAME prefix set (minus `walk_forward/w<id>/`) as C2 shim's `default_writable_prefixes`
   for both `full_fit` (with `release_models`) and `oof`.
6. Save failure / swallowed save exception / blocked GCS write / missing model artifact or metadata
   in `run_mode="full_fit"` causes `run_shim_job` (and CLI `main`) to FAIL closed with clear diagnostics
   listing missing models & blocked writes, while valid v1 + #715 zero-pickle artifact formats pass cleanly.
"""
from __future__ import annotations

import json
import types
from pathlib import Path
from typing import Any

import pytest

from scripts.r33_colab.runner.outbox_filter import (
    classify_outbox_path,
    derive_allowed_outbox_prefixes_from_shim,
)
from scripts.r33_colab.runner.runner import R33ColabRunner, RunnerConfig, StagingVerificationError
from scripts.r33_colab.runner.tests.test_runner import (
    FakeColabTransport,
    _make_config_and_inputs,
    _make_mini_git_repo,
)
from scripts.r33_colab.shim.exceptions import FullFitArtifactSaveError
from scripts.r33_colab.shim.gcs_shim.mirror import GcsShimConfig, LocalGcsStore
from scripts.r33_colab.shim.run_job import (
    NON_TREE_UNIVERSAL_SLUGS,
    default_writable_prefixes,
    main as run_job_main,
    run_shim_job,
)

REPO_ROOT = Path(__file__).resolve().parents[4]
TEST_PRODUCER_SHA = "b" * 40
NESTED_PREP = "universal/canonical_adjusted_v6/2026-12-25"


def _patch_modal_app(monkeypatch: pytest.MonkeyPatch, fake_retrain_local: Any) -> None:
    class _FakeRetrain:
        local = staticmethod(fake_retrain_local)

    fake_modal_app = types.ModuleType("modal_app")
    fake_modal_app.retrain_orchestrator = _FakeRetrain  # type: ignore[attr-defined]

    real_import_module = __import__("importlib").import_module

    def _patched_import(name: str, package: str | None = None):
        if name == "modal_app":
            return fake_modal_app
        return real_import_module(name, package)

    monkeypatch.setattr("scripts.r33_colab.shim.run_job.importlib.import_module", _patched_import)


def _full_fit_request(
    *,
    models: list[str],
    prep_prefix: str = NESTED_PREP,
    run_id: str = "ff-702-run-1",
    run_date: str = "2026-12-25",
) -> dict[str, Any]:
    return {
        "run_id": run_id,
        "run_date": run_date,
        "knowledge_cutoff_date": run_date,
        "gcs_prefix": prep_prefix,
        "prep_gcs_prefix": prep_prefix,
        "candidate_type": "oof_full_fit_release",
        "candidate_version": "v20261225test",
        "release_training_contract": {
            "models": list(models),
        },
    }


def test_tree_model_in_full_fit_release_models_can_write_universal_slug(tmp_path: Path) -> None:
    """Listed tree models & tree challengers CAN write `universal/<slug>/` in `run_mode='full_fit'`."""
    target_models = ("ExtraTrees", "ExtraTrees_MKT9", "LightGBM", "LightGBM_NOETF")
    prefixes = default_writable_prefixes(
        run_mode="full_fit",
        cohort_id="r33-2026-12",
        prep_prefix=NESTED_PREP,
        release_models=target_models,
    )

    for slug in ("extratrees", "extratrees_mkt9", "lightgbm", "lightgbm_noetf"):
        assert f"universal/{slug}/" in prefixes

    store = LocalGcsStore(
        GcsShimConfig(
            staged_dir=tmp_path / "staged",
            outbox_dir=tmp_path / "outbox",
            writable_prefixes=prefixes,
        )
    )
    for rel in (
        "universal/extratrees/v20261225.npz",
        "universal/extratrees/v20261225.joblib",
        "universal/extratrees/metadata_v20261225.json",
        "universal/extratrees_mkt9/v20261225.npz",
        "universal/extratrees_mkt9/metadata_v20261225.json",
        "universal/lightgbm/v20261225.txt",
        "universal/lightgbm/metadata_v20261225.json",
        "universal/lightgbm_noetf/v20261225.txt",
        "universal/lightgbm_noetf/metadata_v20261225.json",
    ):
        store.write_bytes(rel, b"valid-artifact")
        assert (tmp_path / "outbox" / rel).is_file()


def test_same_tree_model_in_oof_cannot_write_universal_slug(tmp_path: Path) -> None:
    """Same tree models in `run_mode='oof'` MUST remain blocked from `universal/<slug>/`."""
    oof_prefixes = default_writable_prefixes(
        run_mode="oof",
        cohort_id="r33-2026-12",
        prep_prefix=NESTED_PREP,
        window_ids=(0, 1),
    )

    for tree_slug in ("extratrees", "extratrees_mkt9", "lightgbm", "lightgbm_noetf", "xgboost"):
        assert f"universal/{tree_slug}/" not in oof_prefixes
        assert f"{NESTED_PREP}/{tree_slug}/" in oof_prefixes

    for non_tree_slug in NON_TREE_UNIVERSAL_SLUGS:
        assert f"universal/{non_tree_slug}/" in oof_prefixes

    store = LocalGcsStore(
        GcsShimConfig(
            staged_dir=tmp_path / "staged",
            outbox_dir=tmp_path / "outbox",
            writable_prefixes=oof_prefixes,
        )
    )
    for blocked in (
        "universal/extratrees/v1.npz",
        "universal/extratrees_mkt9/metadata_v1.json",
        "universal/lightgbm/v1.txt",
    ):
        with pytest.raises(PermissionError, match="gcs_write_outside_writable_prefixes"):
            store.write_bytes(blocked, b"blocked")


@pytest.mark.parametrize("prep_prefix", [NESTED_PREP, "universal"])
def test_unlisted_models_both_tree_and_nontree_blocked_in_full_fit(
    tmp_path: Path,
    prep_prefix: str,
) -> None:
    """Unlisted models (tree AND non-tree) MUST be blocked in `full_fit`, even when `prep_prefix='universal'`."""
    prefixes = default_writable_prefixes(
        run_mode="full_fit",
        cohort_id="r33-2026-12",
        prep_prefix=prep_prefix,
        release_models=("ExtraTrees_MKT9", "TabM"),
    )

    assert "universal/extratrees_mkt9/" in prefixes
    assert "universal/tabm/" in prefixes

    unlisted_slugs = (
        "extratrees",
        "lightgbm",
        "xgboost",
        "extratrees_mkt16",
        "lightgbm_noetf",
        "master",
        "master_resid3",
        "modernnca",
        "alstm",
        "gnn",
        "timexer",
        "timesfm",
    )
    for slug in unlisted_slugs:
        assert f"universal/{slug}/" not in prefixes, f"Unlisted slug {slug} leaked into full_fit prefixes"

    store = LocalGcsStore(
        GcsShimConfig(
            staged_dir=tmp_path / "staged",
            outbox_dir=tmp_path / "outbox",
            writable_prefixes=prefixes,
        )
    )
    store.write_bytes("universal/extratrees_mkt9/v1.npz", b"ok")
    store.write_bytes("universal/tabm/v1.pt", b"ok")

    for blocked in (
        "universal/lightgbm/v1.txt",
        "universal/extratrees/v1.npz",
        "universal/master/v1.pt",
        "universal/modernnca/v1.pt",
        "universal/alstm/v1.pt",
        "universal/timesfm/metadata_v1.json",
    ):
        with pytest.raises(PermissionError, match="gcs_write_outside_writable_prefixes"):
            store.write_bytes(blocked, b"blocked")


@pytest.mark.parametrize("empty_models", [None, ()])
def test_full_fit_empty_or_missing_release_models_fails_closed_zero_universal_slugs(
    tmp_path: Path,
    empty_models: Any,
) -> None:
    """Missing/empty `release_models` in `full_fit` emits ZERO `universal/<slug>/` prefixes (never opens roster)."""
    prefixes = default_writable_prefixes(
        run_mode="full_fit",
        cohort_id="r33-2026-12",
        prep_prefix=NESTED_PREP,
        release_models=empty_models,
    )
    store = LocalGcsStore(
        GcsShimConfig(
            staged_dir=tmp_path / "staged",
            outbox_dir=tmp_path / "outbox",
            writable_prefixes=prefixes,
        )
    )
    for blocked in (
        "universal/extratrees/v1.npz",
        "universal/lightgbm/v1.txt",
        "universal/tabm/v1.pt",
        "universal/master/v1.pt",
        "universal/timesfm/v1.json",
    ):
        with pytest.raises(PermissionError, match="gcs_write_outside_writable_prefixes"):
            store.write_bytes(blocked, b"blocked")


def test_forbidden_prefixes_remain_strictly_blocked_in_full_fit(tmp_path: Path) -> None:
    """`universal/serving/`, `universal/registry/`, `market_regime/` remain blocked even in `full_fit`."""
    prefixes = default_writable_prefixes(
        run_mode="full_fit",
        cohort_id="r33-2026-12",
        prep_prefix=NESTED_PREP,
        release_models=("ExtraTrees_MKT9", "TabM"),
    )
    store = LocalGcsStore(
        GcsShimConfig(
            staged_dir=tmp_path / "staged",
            outbox_dir=tmp_path / "outbox",
            writable_prefixes=prefixes,
        )
    )
    for forbidden in (
        "universal/serving/active.json",
        "universal/registry/model_registry.json",
        "market_regime/hmm_detector.joblib",
    ):
        with pytest.raises(PermissionError, match="gcs_write_outside_writable_prefixes"):
            store.write_bytes(forbidden, b"blocked")

    for bad_model in ("serving", "registry", "../serving", "extratrees/nested", ""):
        with pytest.raises(ValueError, match="forbidden_model_slug:"):
            default_writable_prefixes(
                run_mode="full_fit",
                cohort_id="r33-2026-12",
                prep_prefix=NESTED_PREP,
                release_models=(bad_model,),
            )

    with pytest.raises(ValueError, match="forbidden_prep_prefix"):
        default_writable_prefixes(
            run_mode="full_fit",
            cohort_id="r33-2026-12",
            prep_prefix="universal/serving",
            release_models=("ExtraTrees",),
        )


def test_runner_and_shim_prefixes_match_identically_for_full_fit_and_oof(tmp_path: Path) -> None:
    """Runner `derive_allowed_outbox_prefixes_from_shim` & `_freeze_allowed_outbox_prefixes_from_request` match shim."""
    target_models = ("ExtraTrees", "ExtraTrees_MKT9", "TabM", "MASTER")

    # 1. Direct shim vs runner helper parity for full_fit
    shim_ff = default_writable_prefixes(
        run_mode="full_fit",
        cohort_id="r33-2026-12",
        prep_prefix=NESTED_PREP,
        window_ids=(0, 1),
        release_models=target_models,
    )
    runner_ff = derive_allowed_outbox_prefixes_from_shim(
        run_mode="full_fit",
        cohort_id="r33-2026-12",
        prep_prefix=NESTED_PREP,
        window_ids=(0, 1),
        release_models=target_models,
    )
    expected_without_wf_hmm = tuple(p for p in shim_ff if not (p.startswith("walk_forward/w") and p.endswith("/")))
    assert runner_ff == expected_without_wf_hmm

    # Listed tree & non-tree models pass runner outbox filter; unlisted models fail.
    for allowed in (
        "universal/extratrees/v1.npz",
        "universal/extratrees_mkt9/v1.npz",
        "universal/tabm/v1.pt",
        "universal/master/v1.pt",
    ):
        ok, reason = classify_outbox_path(allowed, allowed_prefixes=runner_ff)
        assert ok is True and reason is None
    for excluded in (
        "universal/lightgbm/v1.txt",
        "universal/modernnca/v1.pt",
        "universal/alstm/v1.pt",
    ):
        ok, reason = classify_outbox_path(excluded, allowed_prefixes=runner_ff)
        assert ok is False and reason == "excluded_outside_allowed_prefix"

    # 2. Direct shim vs runner helper parity for OOF (unchanged)
    shim_oof = default_writable_prefixes(
        run_mode="oof",
        cohort_id="r33-2026-12",
        prep_prefix=NESTED_PREP,
        window_ids=(0, 1),
    )
    runner_oof = derive_allowed_outbox_prefixes_from_shim(
        run_mode="oof",
        cohort_id="r33-2026-12",
        prep_prefix=NESTED_PREP,
        window_ids=(0, 1),
    )
    expected_oof = tuple(p for p in shim_oof if not (p.startswith("walk_forward/w") and p.endswith("/")))
    assert runner_oof == expected_oof

    # 3. End-to-end R33ColabRunner._freeze_allowed_outbox_prefixes_from_request extracts release_models
    repo, sha = _make_mini_git_repo(tmp_path)
    base_cfg, _ = _make_config_and_inputs(
        tmp_path,
        repo=repo,
        producer_sha=sha,
        run_mode="full_fit",
        stage="monthly_full_fit",
        run_key="r33-702-parity",
        request_payload_override={
            "prep_gcs_prefix": NESTED_PREP,
            "gcs_prefix": NESTED_PREP,
            "release_training_contract": {"models": list(target_models)},
        },
    )
    cfg = RunnerConfig(**{**base_cfg.__dict__, "allowed_outbox_prefixes": None})
    runner = R33ColabRunner(cfg, FakeColabTransport(), sleep_fn=lambda _: None)
    _, frozen_prefixes, _ = runner._freeze_allowed_outbox_prefixes_from_request(
        {
            "prep_gcs_prefix": NESTED_PREP,
            "gcs_prefix": NESTED_PREP,
            "release_training_contract": {"models": list(target_models)},
        }
    )
    expected_runner_default_wids = derive_allowed_outbox_prefixes_from_shim(
        run_mode="full_fit",
        cohort_id=cfg.cohort_id,
        prep_prefix=NESTED_PREP,
        window_ids=(),
        release_models=target_models,
    )
    assert frozen_prefixes == expected_runner_default_wids
    assert "universal/extratrees_mkt9/" in frozen_prefixes
    assert "universal/lightgbm/" not in frozen_prefixes
    assert "universal/modernnca/" not in frozen_prefixes


def test_full_fit_swallowed_save_failure_or_missing_artifact_fails_shim_job(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Swallowed save failure / missing model artifact in `full_fit` MUST fail `run_shim_job`."""
    staged_dir = tmp_path / "staged"
    staged_dir.mkdir(parents=True, exist_ok=True)
    outbox_dir = tmp_path / "outbox_missing"
    receipt_path = tmp_path / "work" / "receipt_missing.json"

    # Case 1: Orchestrator catches/swallows save failure for ExtraTrees_MKT9 and falsely returns "completed".
    def _swallowed_save_orchestrator(payload: dict[str, Any]) -> dict[str, Any]:
        from google.cloud import storage

        bucket = storage.Client().bucket("r33-colab-local-mirror")
        # LightGBM saves properly
        bucket.blob("universal/lightgbm/v20261225test.txt").upload_from_string("tree\n")
        bucket.blob("universal/lightgbm/metadata_v20261225test.json").upload_from_string('{"ok": true}')
        # ExtraTrees_MKT9 save fails / is skipped and swallowed!
        print("[TrainUniversal] Failed to save ExtraTrees_MKT9: simulated_io_error")
        return {
            "stages": {"train": {"status": "ok"}},
            "durable_followup_payload": {
                "run_id": payload["run_id"],
                "status": "completed",
                "stages": {"train": {"status": "ok"}},
            },
        }

    _patch_modal_app(monkeypatch, _swallowed_save_orchestrator)

    with pytest.raises(RuntimeError, match="ExtraTrees_MKT9") as exc_info:
        run_shim_job(
            run_mode="full_fit",
            producer_sha=TEST_PRODUCER_SHA,
            staged_dir=staged_dir,
            outbox_dir=outbox_dir,
            request_payload=_full_fit_request(models=["LightGBM", "ExtraTrees_MKT9"]),
            repo_root=REPO_ROOT,
            cohort_id="r33-2026-12",
            receipt_output=receipt_path,
            execution_mode="thread",
        )
    assert "full_fit_artifact_verification_failed" in str(exc_info.value)
    # Must NOT write bogus terminal.json when verification fails
    assert not (outbox_dir / "walk_forward/oof_cohorts/r33-2026-12/full_fit/2026-12-25.ff-702-run-1.terminal.json").exists()

    # Case 2: Swallowed PermissionError (`gcs_write_outside_writable_prefixes`) recorded by LocalGcsStore fails job!
    outbox_blocked = tmp_path / "outbox_blocked"
    receipt_blocked = tmp_path / "work" / "receipt_blocked.json"

    def _blocked_write_swallowed_orchestrator(payload: dict[str, Any]) -> dict[str, Any]:
        from google.cloud import storage

        bucket = storage.Client().bucket("r33-colab-local-mirror")
        bucket.blob("universal/extratrees/v20261225test.npz").upload_from_string(b"npz-bytes")
        bucket.blob("universal/extratrees/metadata_v20261225test.json").upload_from_string('{"ok": true}')
        try:
            # Unlisted model attempts write and gets blocked, then orchestrator swallows the exception!
            bucket.blob("universal/lightgbm/v20261225test.txt").upload_from_string("tree\n")
        except PermissionError:
            pass
        return {
            "stages": {"train": {"status": "ok"}},
            "durable_followup_payload": {
                "run_id": payload["run_id"],
                "status": "completed",
                "stages": {"train": {"status": "ok"}},
            },
        }

    _patch_modal_app(monkeypatch, _blocked_write_swallowed_orchestrator)

    with pytest.raises(RuntimeError, match="universal/lightgbm/v20261225test.txt"):
        run_shim_job(
            run_mode="full_fit",
            producer_sha=TEST_PRODUCER_SHA,
            staged_dir=staged_dir,
            outbox_dir=outbox_blocked,
            request_payload=_full_fit_request(models=["ExtraTrees"]),
            repo_root=REPO_ROOT,
            cohort_id="r33-2026-12",
            receipt_output=receipt_blocked,
            execution_mode="thread",
        )


def test_full_fit_valid_artifacts_across_v1_and_no_pickle_formats_succeed(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """All valid v1 & #715 zero-pickle formats (`.npz`, `.txt`, `.pt`, `.zip`, `.joblib`, `.safetensors`, TimeXer subdir) pass."""
    staged_dir = tmp_path / "staged"
    staged_dir.mkdir(parents=True, exist_ok=True)
    outbox_dir = tmp_path / "outbox_ok"
    receipt_path = tmp_path / "work" / "receipt_ok.json"

    models = ["ExtraTrees", "ExtraTrees_MKT9", "LightGBM", "TabM", "PatchTST", "TimeXer", "XGBoost"]

    def _valid_orchestrator(payload: dict[str, Any]) -> dict[str, Any]:
        from google.cloud import storage

        bucket = storage.Client().bucket("r33-colab-local-mirror")
        ver = payload["candidate_version"]
        writes = {
            f"universal/extratrees/{ver}.npz": b"npz-ok",
            f"universal/extratrees/metadata_{ver}.json": b'{"model": "ExtraTrees"}',
            f"universal/extratrees_mkt9/{ver}.npz": b"npz-mkt9-ok",
            f"universal/extratrees_mkt9/metadata_{ver}.json": b'{"model": "ExtraTrees_MKT9"}',
            f"universal/lightgbm/{ver}.txt": b"tree\n",
            f"universal/lightgbm/metadata_{ver}.json": b'{"model": "LightGBM"}',
            f"universal/tabm/{ver}.pt": b"pt-ok",
            f"universal/tabm/metadata_{ver}.json": b'{"model": "TabM"}',
            f"universal/patchtst/{ver}.zip": b"zip-ok",
            f"universal/patchtst/metadata_{ver}.json": b'{"model": "PatchTST"}',
            f"universal/timexer/{ver}/model.pt": b"timexer-pt-ok",
            f"universal/timexer/{ver}/metadata.json": b'{"model": "TimeXer"}',
            f"universal/xgboost/{ver}.joblib": b"joblib-ok",
            f"universal/xgboost/metadata_{ver}.json": b'{"model": "XGBoost"}',
        }
        for rel, data in writes.items():
            bucket.blob(rel).upload_from_string(data)
        return {
            "stages": {"train": {"status": "ok"}},
            "durable_followup_payload": {
                "run_id": payload["run_id"],
                "status": "completed",
                "stages": {"train": {"status": "ok"}},
            },
        }

    _patch_modal_app(monkeypatch, _valid_orchestrator)

    summary = run_shim_job(
        run_mode="full_fit",
        producer_sha=TEST_PRODUCER_SHA,
        staged_dir=staged_dir,
        outbox_dir=outbox_dir,
        request_payload=_full_fit_request(models=models),
        repo_root=REPO_ROOT,
        cohort_id="r33-2026-12",
        receipt_output=receipt_path,
        execution_mode="thread",
    )
    term_rel = "walk_forward/oof_cohorts/r33-2026-12/full_fit/2026-12-25.ff-702-run-1.terminal.json"
    assert (outbox_dir / term_rel).is_file()
    assert term_rel in summary["execution_receipt"]["files"]
    assert json.loads(receipt_path.read_text(encoding="utf-8"))["outbox_file_count"] == 15


def test_full_fit_fail_fast_aborts_subsequent_scheduled_tasks_after_blocked_write(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Once a blocked GCS write is recorded in `full_fit`, subsequent scheduled tasks abort immediately (0 extra CU)."""
    staged_dir = tmp_path / "staged"
    staged_dir.mkdir(parents=True, exist_ok=True)
    outbox_dir = tmp_path / "outbox_failfast"
    receipt_path = tmp_path / "work" / "receipt_failfast.json"
    second_task_ran = False
    second_task_error: list[str] = []

    def _failfast_orchestrator(payload: dict[str, Any]) -> dict[str, Any]:
        nonlocal second_task_ran
        import modal
        from google.cloud import storage

        app = modal.App("card702-failfast-check")

        @app.function(cpu=1, memory=512, timeout=30)
        def _wave2_heavy_model() -> dict[str, Any]:
            nonlocal second_task_ran
            second_task_ran = True
            return {"status": "ok"}

        bucket = storage.Client().bucket("r33-colab-local-mirror")
        # Wave 1 hits a blocked write and swallows it (matching real `universal_training.py` + `modal_app.py`).
        try:
            bucket.blob("universal/lightgbm/v20261225test.txt").upload_from_string("tree\n")
        except PermissionError:
            pass

        # Wave 2 attempts to schedule another model -> MUST abort immediately without executing!
        try:
            _wave2_heavy_model.remote()
        except FullFitArtifactSaveError as exc:
            second_task_error.append(str(exc))

        return {
            "stages": {"train": {"status": "ok"}},
            "durable_followup_payload": {
                "run_id": payload["run_id"],
                "status": "completed",
                "stages": {"train": {"status": "ok"}},
            },
        }

    _patch_modal_app(monkeypatch, _failfast_orchestrator)

    with pytest.raises(FullFitArtifactSaveError, match="universal/lightgbm/v20261225test.txt"):
        run_shim_job(
            run_mode="full_fit",
            producer_sha=TEST_PRODUCER_SHA,
            staged_dir=staged_dir,
            outbox_dir=outbox_dir,
            request_payload=_full_fit_request(models=["ExtraTrees"]),
            repo_root=REPO_ROOT,
            cohort_id="r33-2026-12",
            receipt_output=receipt_path,
            execution_mode="thread",
        )

    assert second_task_ran is False, "Wave 2 task should have been aborted before executing!"
    assert len(second_task_error) == 1
    assert "full_fit_aborted_due_to_blocked_gcs_writes:universal/lightgbm/v20261225test.txt" in second_task_error[0]
    diag_receipt = json.loads(receipt_path.read_text(encoding="utf-8"))
    assert "universal/lightgbm/v20261225test.txt" in diag_receipt["blocked_writes"]
    assert "full_fit_verification_error" in diag_receipt["extra"]


@pytest.mark.parametrize(
    ("scenario", "writes", "durable_status", "expected_substr"),
    [
        (
            "missing_metadata_only",
            {"universal/extratrees/v20261225test.npz": b"npz-bytes"},
            "completed",
            "missing_metadata_json",
        ),
        (
            "missing_weights_only",
            {"universal/extratrees/metadata_v20261225test.json": b'{"ok": true}'},
            "completed",
            "missing_model_artifact",
        ),
        (
            "zero_byte_artifact",
            {
                "universal/extratrees/v20261225test.npz": b"",
                "universal/extratrees/metadata_v20261225test.json": b'{"ok": true}',
            },
            "completed",
            "missing_model_artifact",
        ),
        (
            "corrupt_metadata_json",
            {
                "universal/extratrees/v20261225test.npz": b"npz-bytes",
                "universal/extratrees/metadata_v20261225test.json": b"{not-json",
            },
            "completed",
            "missing_metadata_json",
        ),
        (
            "durable_status_error",
            {
                "universal/extratrees/v20261225test.npz": b"npz-bytes",
                "universal/extratrees/metadata_v20261225test.json": b'{"ok": true}',
            },
            "error",
            "durable_status=error",
        ),
    ],
)
def test_full_fit_edge_failure_modes_fail_closed(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    scenario: str,
    writes: dict[str, bytes],
    durable_status: str,
    expected_substr: str,
) -> None:
    """Missing weights, missing metadata, 0-byte artifacts, corrupt JSON, and error status all fail closed."""
    staged_dir = tmp_path / f"staged_{scenario}"
    staged_dir.mkdir(parents=True, exist_ok=True)
    outbox_dir = tmp_path / f"outbox_{scenario}"

    def _orchestrator(payload: dict[str, Any]) -> dict[str, Any]:
        from google.cloud import storage

        bucket = storage.Client().bucket("r33-colab-local-mirror")
        for rel, raw in writes.items():
            bucket.blob(rel).upload_from_string(raw)
        return {
            "stages": {"train": {"status": "ok" if durable_status == "completed" else "error"}},
            "durable_followup_payload": {
                "run_id": payload["run_id"],
                "status": durable_status,
                "stages": {"train": {"status": "ok" if durable_status == "completed" else "error"}},
            },
        }

    _patch_modal_app(monkeypatch, _orchestrator)

    with pytest.raises(FullFitArtifactSaveError, match=expected_substr):
        run_shim_job(
            run_mode="full_fit",
            producer_sha=TEST_PRODUCER_SHA,
            staged_dir=staged_dir,
            outbox_dir=outbox_dir,
            request_payload=_full_fit_request(models=["ExtraTrees"]),
            repo_root=REPO_ROOT,
            cohort_id="r33-2026-12",
            execution_mode="thread",
        )


def test_full_fit_missing_release_models_in_request_fails_before_orchestrator(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """`run_shim_job(run_mode='full_fit')` fails closed BEFORE running orchestrator if `release_models` is missing."""
    called = False

    def _should_not_run(payload: dict[str, Any]) -> dict[str, Any]:
        nonlocal called
        called = True
        return {}

    _patch_modal_app(monkeypatch, _should_not_run)

    with pytest.raises(ValueError, match="full_fit_release_models_missing"):
        run_shim_job(
            run_mode="full_fit",
            producer_sha=TEST_PRODUCER_SHA,
            staged_dir=tmp_path / "staged",
            outbox_dir=tmp_path / "outbox",
            request_payload={"run_id": "ff-empty", "run_date": "2026-12-25", "gcs_prefix": NESTED_PREP},
            repo_root=REPO_ROOT,
            cohort_id="r33-2026-12",
            execution_mode="thread",
        )
    assert called is False


def test_runner_freeze_rejects_conflicting_config_release_models(tmp_path: Path) -> None:
    """Runner `_freeze_allowed_outbox_prefixes_from_request` fails closed on config-vs-request `release_models` mismatch."""
    repo, sha = _make_mini_git_repo(tmp_path)
    base_cfg, _ = _make_config_and_inputs(
        tmp_path,
        repo=repo,
        producer_sha=sha,
        run_mode="full_fit",
        stage="monthly_full_fit",
        run_key="r33-702-mismatch",
    )
    cfg = RunnerConfig(**{**base_cfg.__dict__, "release_models": ("ExtraTrees",)})
    runner = R33ColabRunner(cfg, FakeColabTransport(), sleep_fn=lambda _: None)
    with pytest.raises(StagingVerificationError, match="stage_release_models_config_mismatch"):
        runner._freeze_allowed_outbox_prefixes_from_request(
            {
                "prep_gcs_prefix": "universal",
                "gcs_prefix": "universal",
                "release_training_contract": {"models": ["LightGBM"]},
            }
        )


def test_run_job_cli_propagates_full_fit_save_failure(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """`run_job.main` fails closed (raises `FullFitArtifactSaveError` -> non-zero exit) on full-fit save failure."""
    staged_dir = tmp_path / "staged"
    staged_dir.mkdir(parents=True, exist_ok=True)
    req_path = tmp_path / "ff_req.json"
    req_path.write_text(json.dumps(_full_fit_request(models=["ExtraTrees_MKT9"])), encoding="utf-8")

    _patch_modal_app(
        monkeypatch,
        lambda payload: {
            "stages": {"train": {"status": "ok"}},
            "durable_followup_payload": {"run_id": payload["run_id"], "status": "completed"},
        },
    )

    with pytest.raises(FullFitArtifactSaveError, match="ExtraTrees_MKT9"):
        run_job_main(
            [
                "--run-mode",
                "full_fit",
                "--producer-sha",
                TEST_PRODUCER_SHA,
                "--staged-dir",
                str(staged_dir),
                "--outbox-dir",
                str(tmp_path / "outbox"),
                "--cohort-id",
                "r33-2026-12",
                "--repo-root",
                str(REPO_ROOT),
                "--request-path",
                str(req_path),
                "--execution-mode",
                "thread",
                "--no-check-vm-credential-paths",
            ]
        )
