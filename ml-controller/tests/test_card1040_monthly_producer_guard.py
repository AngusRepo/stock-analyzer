"""Card #1040 Item 1(6): Walk-forward monthly cadence MUST fail closed when
`oof_producer` or `full_fit_producer` is omitted and no persisted value exists
in `dispatch.json` (never silently defaults to `"modal"`).
- Same-batch continuations adopting persisted `"colab"` values MUST pass and NEVER dispatch Modal.
- After `gpu_unavailable` / Colab failure, OOF/full-fit rerun/continuation MUST NOT dispatch Modal.
- Non-monthly cadences (`daily`, `weekly`) remain unchanged.
"""
from __future__ import annotations

import asyncio
from datetime import date, timedelta
import json
import types
from typing import Any


def _trading_days_260() -> list[str]:
    return [
        d.isoformat()
        for d in (date(2025, 1, 1) + timedelta(days=n) for n in range(420))
        if d.weekday() < 5
    ][:260]

import pytest

from routers import walk_forward as wf
from services import cloud_run_jobs_client, r33_monthly_lifecycle, trading_config_loader, walk_forward_retrain
from services.formal_feature_contract import R33_PROFILE


class _FakeBlob:
    def __init__(self, store: dict[str, bytes], name: str) -> None:
        self._store = store
        self._name = name

    def exists(self) -> bool:
        return self._name in self._store

    def download_as_text(self) -> str:
        return self._store[self._name].decode("utf-8")

    def download_as_bytes(self) -> bytes:
        return self._store[self._name]

    def upload_from_string(self, data: str | bytes, content_type: str | None = None, **kw: Any) -> None:
        self._store[self._name] = data.encode("utf-8") if isinstance(data, str) else bytes(data)


class _FakeBucket:
    name = "test-card1040-bucket"

    def __init__(self, initial: dict[str, bytes] | None = None) -> None:
        self.store: dict[str, bytes] = dict(initial or {})

    def blob(self, path: str) -> _FakeBlob:
        return _FakeBlob(self.store, path)


def _install_modal_poison_pill(monkeypatch: pytest.MonkeyPatch) -> None:
    from services import modal_client

    def _boom(*args: Any, **kwargs: Any) -> Any:
        raise AssertionError("MODAL_MUST_NEVER_BE_DISPATCHED_IN_CARD1040")

    for attr in ("trigger_walk_forward_oof", "trigger_full_fit", "trigger_universal_train"):
        if hasattr(modal_client, attr):
            monkeypatch.setattr(modal_client, attr, _boom)


@pytest.mark.parametrize(
    ("kwargs", "expected_missing"),
    [
        ({}, "oof_producer,full_fit_producer"),
        ({"oof_producer": "colab"}, "full_fit_producer"),
        ({"full_fit_producer": "colab"}, "oof_producer"),
    ],
)
def test_monthly_omitting_producer_without_persisted_dispatch_blocks_422_pre_dispatch(
    monkeypatch: pytest.MonkeyPatch,
    kwargs: dict[str, Any],
    expected_missing: str,
) -> None:
    _install_modal_poison_pill(monkeypatch)
    monkeypatch.delenv("OOF_MATERIALIZE_JOB_EXECUTION", raising=False)
    monkeypatch.setattr(
        trading_config_loader,
        "load_merged_trading_config_with_contract",
        lambda: types.SimpleNamespace(config={}),
    )
    monkeypatch.setattr(walk_forward_retrain, "_get_bucket", lambda: _FakeBucket())
    dispatched: list[dict[str, str]] = []

    class _FakeJobClient:
        def __init__(self, job_name: str) -> None:
            self.job_name = job_name

        def run_job(self, *, env_overrides: dict[str, str]) -> Any:
            dispatched.append(dict(env_overrides))
            return types.SimpleNamespace(execution_id="exec-1", execution_name="jobs/exec-1")

    monkeypatch.setattr(cloud_run_jobs_client, "CloudRunJobsClient", _FakeJobClient)

    req = wf.OofLifecycleRequest(
        cadence="monthly",
        model_profile_schema_version=R33_PROFILE,
        end_date="2027-01-03",
        dry_run=False,
        promote=False,
        dispatch_full_fit=True,
        **kwargs,
    )
    with pytest.raises(wf.HTTPException) as exc_info:
        asyncio.run(wf.run_walk_forward_oof_lifecycle(req))

    assert exc_info.value.status_code == 422
    assert f"monthly_oof_lifecycle_requires_explicit_producers:missing={expected_missing}" in str(exc_info.value.detail)
    assert dispatched == []


def test_monthly_in_job_execution_omitting_producers_without_persisted_dispatch_blocks_422(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _install_modal_poison_pill(monkeypatch)
    monkeypatch.setenv("OOF_MATERIALIZE_JOB_EXECUTION", "1")
    monkeypatch.setattr(
        trading_config_loader,
        "load_merged_trading_config_with_contract",
        lambda: types.SimpleNamespace(config={}),
    )
    days = _trading_days_260()
    cohort_id = f"active8-oof-v5-2027-01-r33-{days[0]}-{days[-1]}-tr60-te21"
    manifest_path = f"walk_forward/oof_cohorts/{cohort_id}/manifest.json"
    manifest = {
        "status": "ready",
        "cohort_id": cohort_id,
        "model_profile_schema_version": R33_PROFILE,
        "prep_gcs_prefix": "universal/canonical_adjusted_v6/p",
        "start_date": days[0],
        "end_date": days[-1],
    }
    bucket = _FakeBucket({manifest_path: json.dumps(manifest).encode("utf-8")})
    monkeypatch.setattr(walk_forward_retrain, "_get_bucket", lambda: bucket)
    monkeypatch.setattr(wf, "_exact_ready_oof_manifest", lambda b, cid: (manifest_path, manifest, "a" * 40))
    monkeypatch.setattr(wf, "_oof_lifecycle_calendar", lambda *a, **k: (days, {"cutoff": days[-1]}))

    req = wf.OofLifecycleRequest(
        cadence="monthly",
        model_profile_schema_version=R33_PROFILE,
        end_date=days[-1],
        dry_run=False,
        promote=False,
        dispatch_full_fit=True,
        expected_cohort_id=cohort_id,
        continuation_attempt=1,
        continuation_only=True,
    )
    with pytest.raises(wf.HTTPException) as exc_info:
        asyncio.run(wf.run_walk_forward_oof_lifecycle(req))

    assert exc_info.value.status_code == 422
    assert "monthly_oof_lifecycle_requires_explicit_producers" in str(exc_info.value.detail)


@pytest.mark.parametrize("prior_status", ["external_requested", "gpu_unavailable", "failed"])
def test_monthly_same_batch_continuation_after_gpu_unavailable_preserves_colab_and_never_dispatches_modal(
    monkeypatch: pytest.MonkeyPatch,
    prior_status: str,
) -> None:
    """Same-batch continuation (including after `gpu_unavailable`) omitting producer params adopts
    persisted `colab` producers from `dispatch.json`, passes the guard, and NEVER dispatches Modal."""
    _install_modal_poison_pill(monkeypatch)
    monkeypatch.setenv("OOF_MATERIALIZE_JOB_EXECUTION", "1")
    monkeypatch.setattr(
        trading_config_loader,
        "load_merged_trading_config_with_contract",
        lambda: types.SimpleNamespace(config={}),
    )
    days = _trading_days_260()
    cohort_id = f"active8-oof-v5-2027-01-r33-cont-{days[0]}-{days[-1]}-tr60-te21"
    manifest_path = f"walk_forward/oof_cohorts/{cohort_id}/manifest.json"
    dispatch_path = f"walk_forward/oof_cohorts/{cohort_id}/dispatch.json"
    manifest = {
        "status": "ready",
        "cohort_id": cohort_id,
        "model_profile_schema_version": R33_PROFILE,
        "prep_gcs_prefix": "universal/canonical_adjusted_v6/p",
        "start_date": days[0],
        "end_date": days[-1],
    }
    dispatch_doc = {
        "cohort_id": cohort_id,
        "status": prior_status,
        "oof_producer": "colab",
        "full_fit_producer": "colab",
    }
    bucket = _FakeBucket(
        {
            manifest_path: json.dumps(manifest).encode("utf-8"),
            dispatch_path: json.dumps(dispatch_doc).encode("utf-8"),
        }
    )
    monkeypatch.setattr(walk_forward_retrain, "_get_bucket", lambda: bucket)
    monkeypatch.setattr(wf, "_exact_ready_oof_manifest", lambda b, cid: (manifest_path, manifest, "a" * 40))
    monkeypatch.setattr(wf, "_oof_lifecycle_calendar", lambda *a, **k: (days, {"cutoff": days[-1]}))

    seen: dict[str, Any] = {}

    async def _fake_seal(**kwargs: Any) -> dict[str, Any]:
        seen.update(kwargs)
        return {"status": "waiting_external"}

    monkeypatch.setattr(r33_monthly_lifecycle, "run_r33_monthly_lifecycle", _fake_seal)

    # Pre-dispatch continuation omitting producers -> propagates persisted colab to Cloud Run Job
    monkeypatch.delenv("OOF_MATERIALIZE_JOB_EXECUTION", raising=False)
    captured_env: list[dict[str, str]] = []

    class _FakeJobClient:
        def __init__(self, job_name: str) -> None:
            self.job_name = job_name

        def run_job(self, *, env_overrides: dict[str, str]) -> Any:
            captured_env.append(dict(env_overrides))
            return types.SimpleNamespace(execution_id="exec-cont", execution_name="jobs/exec-cont")

    monkeypatch.setattr(cloud_run_jobs_client, "CloudRunJobsClient", _FakeJobClient)
    req_cont = wf.OofLifecycleRequest(
        cadence="monthly",
        model_profile_schema_version=R33_PROFILE,
        end_date=days[-1],
        dry_run=False,
        promote=False,
        dispatch_full_fit=True,
        expected_cohort_id=cohort_id,
        continuation_attempt=2,
        continuation_only=True,
    )
    res_pre = asyncio.run(wf.run_walk_forward_oof_lifecycle(req_cont))
    assert res_pre["status"] == "spawned"
    assert captured_env[-1]["OOF_MATERIALIZE_OOF_PRODUCER"] == "colab"
    assert captured_env[-1]["OOF_MATERIALIZE_FULL_FIT_PRODUCER"] == "colab"

    # In-job continuation omitting producers -> adopts persisted colab and passes to run_r33_monthly_lifecycle
    monkeypatch.setenv("OOF_MATERIALIZE_JOB_EXECUTION", "1")
    res_job = asyncio.run(wf.run_walk_forward_oof_lifecycle(req_cont))
    assert res_job["status"] == "waiting_external"
    assert seen["full_fit_producer"] == "colab"


@pytest.mark.parametrize("cadence", ["daily", "weekly"])
def test_non_monthly_cadences_unchanged_when_producers_omitted(
    monkeypatch: pytest.MonkeyPatch,
    cadence: str,
) -> None:
    monkeypatch.delenv("OOF_MATERIALIZE_JOB_EXECUTION", raising=False)
    monkeypatch.setattr(
        trading_config_loader,
        "load_merged_trading_config_with_contract",
        lambda: types.SimpleNamespace(config={}),
    )
    monkeypatch.setattr(walk_forward_retrain, "_get_bucket", lambda: _FakeBucket())
    monkeypatch.setattr(
        "services.active8_daily_dispatch_guard.dispatch_daily_guarded",
        lambda client, bucket, env_overrides, expected_source_sha=None: types.SimpleNamespace(
            execution_id="exec-d", execution_name="jobs/exec-d"
        ),
    )

    class _FakeJobClient:
        def __init__(self, job_name: str) -> None:
            self.job_name = job_name

        def run_job(self, *, env_overrides: dict[str, str]) -> Any:
            return types.SimpleNamespace(execution_id="exec-w", execution_name="jobs/exec-w")

    monkeypatch.setattr(cloud_run_jobs_client, "CloudRunJobsClient", _FakeJobClient)
    res = asyncio.run(
        wf.run_walk_forward_oof_lifecycle(
            wf.OofLifecycleRequest(
                cadence=cadence,
                model_profile_schema_version=R33_PROFILE,
                end_date="2027-01-03",
                dry_run=False,
                promote=False,
            )
        )
    )
    assert res["status"] == "spawned"


def test_monthly_in_job_new_cohort_without_ready_manifest_omitting_producers_blocks_422(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """SA Ruling #3 (建議 7 #1): Removing the new-cohort guard (`walk_forward.py:4848`,
    in-job execution when `selected is None` and `continuation_only=False`) MUST fail this test."""
    _install_modal_poison_pill(monkeypatch)
    monkeypatch.setenv("OOF_MATERIALIZE_JOB_EXECUTION", "1")
    monkeypatch.setattr(
        trading_config_loader,
        "load_merged_trading_config_with_contract",
        lambda: types.SimpleNamespace(config={}),
    )
    days = _trading_days_260()
    bucket = _FakeBucket()
    monkeypatch.setattr(walk_forward_retrain, "_get_bucket", lambda: bucket)
    monkeypatch.setattr(wf, "_latest_canonical_prep_prefix", lambda *a, **k: "universal/canonical_adjusted_v6/p")
    if hasattr(wf, "_latest_sequence_prep_prefix"):
        monkeypatch.setattr(wf, "_latest_sequence_prep_prefix", lambda *a, **k: "universal/sequence_v1/p")
    monkeypatch.setattr(wf, "_oof_lifecycle_calendar", lambda *a, **k: (days, {"cutoff": days[-1]}))
    monkeypatch.setattr(wf, "_exact_ready_oof_manifest", lambda *a, **k: None)
    monkeypatch.setattr(wf, "_latest_ready_oof_manifest", lambda *a, **k: None)

    dry_run_called: list[Any] = []

    async def _boom_dry_run(*args: Any, **kwargs: Any) -> dict[str, Any]:
        dry_run_called.append((args, kwargs))
        return {"status": "should_never_reach"}

    monkeypatch.setattr(wf, "walk_forward_dry_run", _boom_dry_run)

    req = wf.OofLifecycleRequest(
        cadence="monthly",
        model_profile_schema_version=R33_PROFILE,
        end_date=days[-1],
        dry_run=True,
        promote=False,
        dispatch_full_fit=True,
        continuation_only=False,
    )
    with pytest.raises(wf.HTTPException) as exc_info:
        asyncio.run(wf.run_walk_forward_oof_lifecycle(req))

    assert exc_info.value.status_code == 422
    assert "monthly_oof_lifecycle_requires_explicit_producers" in str(exc_info.value.detail)
    assert dry_run_called == []


def test_materialize_monthly_missing_producer_blocks_422_and_explicit_or_persisted_allowed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """SA Ruling #2b: Direct `/walk_forward/oof/materialize` with `lifecycle_cadence='monthly'`
    and omitted `full_fit_producer` MUST return HTTP 422 when no persisted producer exists,
    allow persisted/explicit producers, and leave daily/weekly unchanged."""
    _install_modal_poison_pill(monkeypatch)
    monkeypatch.setattr(
        trading_config_loader,
        "load_merged_trading_config_with_contract",
        lambda: types.SimpleNamespace(config={}),
    )
    cohort_id = "active8-oof-v5-2027-01-r33-mat-test"

    # (a) Monthly omitting full_fit_producer without persisted dispatch.json -> HTTP 422
    monkeypatch.setattr(walk_forward_retrain, "_get_bucket", lambda: _FakeBucket())
    req_missing = wf.OofMaterializeRequest(
        cohort_id=cohort_id,
        knowledge_cutoff_date="2027-01-15",
        dry_run=True,
        lifecycle_cadence="monthly",
    )
    with pytest.raises(wf.HTTPException) as exc_missing:
        asyncio.run(wf.materialize_walk_forward_oof(req_missing))
    assert exc_missing.value.status_code == 422
    assert "monthly_oof_lifecycle_requires_explicit_producers:missing=full_fit_producer" in str(
        exc_missing.value.detail
    )

    # (b) Native l4Distribution branch also enforces HTTP 422 on monthly missing producer
    monkeypatch.setattr(
        trading_config_loader,
        "load_merged_trading_config_with_contract",
        lambda: types.SimpleNamespace(config={"l4Distribution": {"mode": "native"}}),
    )
    monkeypatch.setattr("services.paper_strategy_mode.r33_native_refresh_skip", lambda *a, **k: None)
    with pytest.raises(wf.HTTPException) as exc_native:
        asyncio.run(wf.materialize_walk_forward_oof(req_missing))
    assert exc_native.value.status_code == 422
    assert "monthly_oof_lifecycle_requires_explicit_producers:missing=full_fit_producer" in str(
        exc_native.value.detail
    )

    # Restore non-native config for (c), (d), (e)
    monkeypatch.setattr(
        trading_config_loader,
        "load_merged_trading_config_with_contract",
        lambda: types.SimpleNamespace(config={}),
    )

    def _sentinel_load_manifest(*args: Any, **kwargs: Any) -> Any:
        raise RuntimeError("PASSED_MONTHLY_PRODUCER_GUARD")

    monkeypatch.setattr(
        "services.active8_oof_cohort_materializer.load_verified_oof_manifest",
        _sentinel_load_manifest,
    )

    # (c) Monthly with explicit full_fit_producer='colab' -> passes guard
    req_explicit = wf.OofMaterializeRequest(
        cohort_id=cohort_id,
        knowledge_cutoff_date="2027-01-15",
        dry_run=True,
        lifecycle_cadence="monthly",
        full_fit_producer="colab",
    )
    with pytest.raises(RuntimeError, match="PASSED_MONTHLY_PRODUCER_GUARD"):
        asyncio.run(wf.materialize_walk_forward_oof(req_explicit))

    # (d) Monthly omitting full_fit_producer WITH persisted dispatch.json='colab' -> passes guard
    dispatch_path = f"walk_forward/oof_cohorts/{cohort_id}/dispatch.json"
    bucket_with_dispatch = _FakeBucket(
        {
            dispatch_path: json.dumps(
                {"cohort_id": cohort_id, "oof_producer": "colab", "full_fit_producer": "colab"}
            ).encode("utf-8")
        }
    )
    monkeypatch.setattr(walk_forward_retrain, "_get_bucket", lambda: bucket_with_dispatch)
    with pytest.raises(RuntimeError, match="PASSED_MONTHLY_PRODUCER_GUARD"):
        asyncio.run(wf.materialize_walk_forward_oof(req_missing))

    # (e) Daily & weekly omitting full_fit_producer -> unchanged (passes guard without 422)
    monkeypatch.setattr(walk_forward_retrain, "_get_bucket", lambda: _FakeBucket())
    for non_monthly in ("daily", "weekly"):
        req_nm = wf.OofMaterializeRequest(
            cohort_id=cohort_id,
            knowledge_cutoff_date="2027-01-15",
            dry_run=True,
            lifecycle_cadence=non_monthly,
        )
        with pytest.raises(RuntimeError, match="PASSED_MONTHLY_PRODUCER_GUARD"):
            asyncio.run(wf.materialize_walk_forward_oof(req_nm))
