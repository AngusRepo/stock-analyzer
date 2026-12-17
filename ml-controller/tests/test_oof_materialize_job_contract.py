import asyncio
from pathlib import Path

import oof_materialize_job_main

ROOT = Path(__file__).resolve().parents[2]


def test_idempotent_summary_retains_verified_full_fit_receipt():
    summary = oof_materialize_job_main._summary('r', {
        'status': 'idempotent_complete', 'cohort_id': 'c',
        'receipt': {'full_fit_dispatch': {'status': 'completed'}},
    }, mode='oof_lifecycle')
    assert 'full_fit=completed' in summary


def test_oof_materialize_job_closes_scheduler_callback(monkeypatch):
    callbacks = []
    lifecycle_kwargs = {}

    async def fake_execute_lifecycle(**_kwargs):
        lifecycle_kwargs.update(_kwargs)
        return {
            "status": "materialized",
            "cohort_id": "cohort-1",
            "promoted": False,
            "promotion_reason": "quality_or_operational_parity_not_passed",
            "calendar": {"mature_max_date": "2026-07-17", "calendar_source": "immutable_canonical_adjusted_prep"},
            "physical_prediction_coverage": {"max_date": "2026-07-17"},
            "prep_lifecycle": {"business_date": "2026-07-16"},
        }

    async def fake_callback(payload):
        callbacks.append(payload)

    monkeypatch.setattr(oof_materialize_job_main, "_execute_lifecycle", fake_execute_lifecycle)
    monkeypatch.setattr(oof_materialize_job_main, "_callback_worker", fake_callback)
    monkeypatch.setenv("OOF_MATERIALIZE_CADENCE", "daily")
    monkeypatch.setenv("OOF_MATERIALIZE_END_DATE", "2026-07-17")
    monkeypatch.setenv("OOF_MATERIALIZE_RUN_ID", "run-1")
    monkeypatch.setenv("OOF_MATERIALIZE_SCHEDULER_TICKET_ID", "ticket-1")
    monkeypatch.setenv("OOF_MATERIALIZE_SCHEDULER_RUN_ID", "scheduler-run-1")
    monkeypatch.setenv("CLOUD_RUN_EXECUTION", "execution-1")

    assert asyncio.run(oof_materialize_job_main._run()) == 0
    assert len(callbacks) == 1
    callback = callbacks[0]
    assert callback["task"] == "active8-oof-daily"
    assert callback["status"] == "success"
    assert callback["run_id"] == "run-1"
    assert callback["attempt_id"] == "execution-1"
    assert callback["scheduler_ticket_id"] == "ticket-1"
    assert callback["scheduler_run_id"] == "scheduler-run-1"
    assert callback["run_date"] == "2026-07-17"
    assert "status=materialized" in callback["summary"]
    assert "cohort=cohort-1" in callback["summary"]
    assert lifecycle_kwargs["dispatch_full_fit"] is False
    assert callback["metadata"]["oof_freshness"]["status"] == "fresh"
    assert callback["metadata"]["oof_freshness"]["business_date"] == "2026-07-16"


def test_oof_materialize_job_rejects_partial_scheduler_ticket_identity(monkeypatch):
    callbacks = []

    async def fake_callback(payload):
        callbacks.append(payload)

    monkeypatch.setattr(oof_materialize_job_main, "_callback_worker", fake_callback)
    monkeypatch.setenv("OOF_MATERIALIZE_SCHEDULER_TICKET_ID", "ticket-only")

    assert asyncio.run(oof_materialize_job_main._run()) == 1
    assert callbacks[0]["status"] == "error"
    assert "OOF scheduler ticket identity is incomplete" in callbacks[0]["error"]
    assert "scheduler_ticket_id" not in callbacks[0]
    assert "scheduler_run_id" not in callbacks[0]


def test_semantic_reconcile_only_forbids_training_promotion_and_serving_change(monkeypatch):
    callbacks = []
    calls = []

    async def fake_reconcile(**kwargs):
        calls.append(kwargs)
        return {
            "status": "semantic_reconciled",
            "cohort_id": kwargs["expected_cohort_id"],
            "knowledge_cutoff_date": kwargs["knowledge_cutoff_date"],
            "training_dispatched": False,
            "promotion_attempted": False,
            "serving_pointer_changed": False,
            "semantic_reconciliation": {"status": "complete", "model": "TabM"},
        }

    async def fake_callback(payload):
        callbacks.append(payload)

    monkeypatch.setattr(oof_materialize_job_main, "_execute_semantic_reconciliation", fake_reconcile)
    monkeypatch.setattr(oof_materialize_job_main, "_callback_worker", fake_callback)
    monkeypatch.setenv("OOF_MATERIALIZE_MODE", "semantic_reconcile_only")
    monkeypatch.setenv("OOF_MATERIALIZE_CADENCE", "monthly")
    monkeypatch.setenv("OOF_MATERIALIZE_END_DATE", "2026-08-18")
    monkeypatch.setenv("OOF_MATERIALIZE_EXPECTED_COHORT_ID", "cohort-v9")
    monkeypatch.setenv("OOF_MATERIALIZE_PROMOTE", "0")
    monkeypatch.setenv("OOF_MATERIALIZE_DISPATCH_FULL_FIT", "0")
    monkeypatch.setenv("OOF_MATERIALIZE_CONTINUATION_ONLY", "0")
    monkeypatch.setenv("OOF_MATERIALIZE_RUN_ID", "semantic-only-run")

    assert asyncio.run(oof_materialize_job_main._run()) == 0
    assert calls == [{
        "expected_cohort_id": "cohort-v9",
        "knowledge_cutoff_date": "2026-08-18",
        "cadence": "monthly",
    }]
    assert callbacks[0]["status"] == "success"
    assert callbacks[0]["metadata"]["training_dispatched"] is False
    assert callbacks[0]["metadata"]["promotion_attempted"] is False
    assert callbacks[0]["metadata"]["serving_pointer_changed"] is False


def test_semantic_reconcile_only_rejects_any_mutating_control(monkeypatch):
    callbacks = []

    async def fake_callback(payload):
        callbacks.append(payload)

    monkeypatch.setattr(oof_materialize_job_main, "_callback_worker", fake_callback)
    monkeypatch.setenv("OOF_MATERIALIZE_MODE", "semantic_reconcile_only")
    monkeypatch.setenv("OOF_MATERIALIZE_END_DATE", "2026-08-18")
    monkeypatch.setenv("OOF_MATERIALIZE_EXPECTED_COHORT_ID", "cohort-v9")
    monkeypatch.setenv("OOF_MATERIALIZE_PROMOTE", "1")
    monkeypatch.setenv("OOF_MATERIALIZE_DISPATCH_FULL_FIT", "0")
    monkeypatch.setenv("OOF_MATERIALIZE_CONTINUATION_ONLY", "0")

    assert asyncio.run(oof_materialize_job_main._run()) == 1
    assert callbacks[0]["status"] == "error"
    assert "forbids promote, dispatch, and continuation" in callbacks[0]["error"]


def test_forward_extension_resume_consumes_exact_manifest_without_training_or_promotion(monkeypatch):
    callbacks = []
    calls = []

    async def fake_resume(**kwargs):
        calls.append(kwargs)
        return {
            "status": "shadow_evaluated",
            "cohort_id": kwargs["expected_cohort_id"],
            "durable_shadow_base_materialization": True,
            "training_dispatched": False,
            "promotion_attempted": False,
            "serving_pointer_changed": False,
            "promoted": False,
            "calendar": {
                "mature_max_date": "2026-08-21",
                "calendar_source": "immutable_forward_extension_manifest",
                "parent_physical_coverage": {"max_date": "2026-08-18"},
            },
            "physical_prediction_coverage": {
                "base_max_date": "2026-08-18",
                "max_date": "2026-08-21",
            },
            "prep_lifecycle": {
                "business_date": "2026-08-28",
                "training_dispatched": False,
            },
        }

    async def fake_callback(payload):
        callbacks.append(payload)

    monkeypatch.setattr(
        oof_materialize_job_main,
        "_execute_forward_extension_resume",
        fake_resume,
    )
    monkeypatch.setattr(oof_materialize_job_main, "_callback_worker", fake_callback)
    monkeypatch.setenv("OOF_MATERIALIZE_MODE", "forward_extension_resume")
    monkeypatch.setenv("OOF_MATERIALIZE_CADENCE", "daily")
    monkeypatch.setenv("OOF_MATERIALIZE_END_DATE", "2026-08-28")
    monkeypatch.setenv("OOF_MATERIALIZE_EXPECTED_COHORT_ID", "cohort-v9")
    monkeypatch.setenv(
        "OOF_MATERIALIZE_FORWARD_EXTENSION_MANIFEST_PATH",
        "walk_forward/oof_forward_extensions/extension-v1/manifest.json",
    )
    monkeypatch.setenv("OOF_MATERIALIZE_PROMOTE", "0")
    monkeypatch.setenv("OOF_MATERIALIZE_DISPATCH_FULL_FIT", "0")
    monkeypatch.setenv("OOF_MATERIALIZE_CONTINUATION_ONLY", "0")
    monkeypatch.setenv("OOF_MATERIALIZE_RUN_ID", "resume-forward-run")

    assert asyncio.run(oof_materialize_job_main._run()) == 0
    assert calls == [{
        "expected_cohort_id": "cohort-v9",
        "knowledge_cutoff_date": "2026-08-28",
        "forward_extension_manifest_path": (
            "walk_forward/oof_forward_extensions/extension-v1/manifest.json"
        ),
    }]
    assert callbacks[0]["status"] == "success"
    assert callbacks[0]["metadata"]["mode"] == "forward_extension_resume"
    assert callbacks[0]["metadata"]["oof_freshness"] == {
        "schema_version": "active8-oof-freshness-v1",
        "status": "fresh",
        "reason": "effective_oof_max_reached_immutable_prep",
        "business_date": "2026-08-28",
        "source": "immutable_forward_extension_manifest",
        "prep_manifest_checksum": None,
        "expected_max_date": "2026-08-21",
        "effective_max_date": "2026-08-21",
        "base_max_date": "2026-08-18",
        "coverage_mode": "frozen_forward_shadow",
        "cohort_id": "cohort-v9",
    }


def test_forward_extension_resume_persists_candidate_before_forward_evaluation(monkeypatch):
    from routers import walk_forward

    requests = []

    async def fake_materialize(request):
        requests.append(request)
        return {
            "forward_extension": {"dates": ["2026-08-19", "2026-08-21"]},
            "physical_prediction_coverage": {"base_max_date": "2026-08-18"},
            "candidate_artifacts": {
                "l4_alpha_ev": {"artifact_id": "l4:causal"},
                "allocator_ev_fusion": {"artifact_id": "fusion:causal"},
            },
            "training_dispatched": False,
            "promoted": False,
        }

    monkeypatch.setattr(walk_forward, "materialize_walk_forward_oof", fake_materialize)

    result = asyncio.run(oof_materialize_job_main._execute_forward_extension_resume(
        expected_cohort_id="cohort-v9",
        knowledge_cutoff_date="2026-08-30",
        forward_extension_manifest_path="forward/manifest.json",
    ))

    assert len(requests) == 1
    request = requests[0]
    assert request.dry_run is False
    assert request.confirm is True
    assert request.promote is False
    assert request.dispatch_full_fit is False
    assert result["status"] == "shadow_evaluated"
    assert result["serving_pointer_changed"] is False


def test_forward_extension_resume_rejects_mutating_controls(monkeypatch):
    callbacks = []

    async def fake_callback(payload):
        callbacks.append(payload)

    monkeypatch.setattr(oof_materialize_job_main, "_callback_worker", fake_callback)
    monkeypatch.setenv("OOF_MATERIALIZE_MODE", "forward_extension_resume")
    monkeypatch.setenv("OOF_MATERIALIZE_CADENCE", "daily")
    monkeypatch.setenv("OOF_MATERIALIZE_PROMOTE", "1")
    monkeypatch.setenv("OOF_MATERIALIZE_DISPATCH_FULL_FIT", "0")
    monkeypatch.setenv("OOF_MATERIALIZE_CONTINUATION_ONLY", "0")

    assert asyncio.run(oof_materialize_job_main._run()) == 1
    assert callbacks[0]["status"] == "error"
    assert "forbids promotion, training, and continuation" in callbacks[0]["error"]


def test_oof_materialize_job_treats_daily_shadow_evaluation_as_terminal_success(monkeypatch):
    callbacks = []

    async def fake_execute_lifecycle(**_kwargs):
        return {
            "status": "shadow_evaluated",
            "cohort_id": "cohort-1",
            "promoted": False,
            "promotion_reason": "frozen_forward_oos_shadow_evidence_not_promotion_eligible",
            "calendar": {
                "mature_max_date": "2026-07-30",
                "calendar_source": "immutable_canonical_adjusted_prep",
                "parent_physical_coverage": {"max_date": "2026-07-22"},
            },
            "physical_prediction_coverage": {
                "base_max_date": "2026-07-22",
                "max_date": "2026-07-30",
            },
        }

    async def fake_callback(payload):
        callbacks.append(payload)

    monkeypatch.setattr(oof_materialize_job_main, "_execute_lifecycle", fake_execute_lifecycle)
    monkeypatch.setattr(oof_materialize_job_main, "_callback_worker", fake_callback)
    monkeypatch.setenv("OOF_MATERIALIZE_CADENCE", "daily")
    monkeypatch.setenv("OOF_MATERIALIZE_END_DATE", "2026-07-30")
    monkeypatch.setenv("OOF_MATERIALIZE_RUN_ID", "run-shadow")
    monkeypatch.setenv("CLOUD_RUN_EXECUTION", "execution-shadow")

    assert asyncio.run(oof_materialize_job_main._run()) == 0
    assert callbacks[0]["status"] == "success"
    assert callbacks[0]["run_id"] == "run-shadow"
    assert "status=shadow_evaluated" in callbacks[0]["summary"]
    assert "promoted=False" in callbacks[0]["summary"]
    assert "oof_base_max=2026-07-22" in callbacks[0]["summary"]
    assert "effective_oof_max=2026-07-30" in callbacks[0]["summary"]
    assert "expected_oof_max=2026-07-30" in callbacks[0]["summary"]
    assert "coverage_mode=frozen_forward_shadow" in callbacks[0]["summary"]


def test_oof_materialize_job_fails_closed_when_effective_max_is_stale(monkeypatch):
    callbacks = []

    async def fake_execute_lifecycle(**_kwargs):
        return {
            "status": "shadow_evaluated",
            "cohort_id": "cohort-stale",
            "calendar": {
                "mature_max_date": "2026-07-30",
                "calendar_source": "immutable_canonical_adjusted_prep",
            },
            "physical_prediction_coverage": {"max_date": "2026-07-27"},
        }

    async def fake_callback(payload):
        callbacks.append(payload)

    monkeypatch.setattr(oof_materialize_job_main, "_execute_lifecycle", fake_execute_lifecycle)
    monkeypatch.setattr(oof_materialize_job_main, "_callback_worker", fake_callback)
    monkeypatch.setenv("OOF_MATERIALIZE_MODE", "oof_lifecycle")
    monkeypatch.setenv("OOF_MATERIALIZE_CADENCE", "daily")
    monkeypatch.setenv("OOF_MATERIALIZE_END_DATE", "2026-08-04")
    monkeypatch.setenv("OOF_MATERIALIZE_RUN_ID", "run-stale")

    assert asyncio.run(oof_materialize_job_main._run()) == 1
    assert callbacks[0]["status"] == "error"
    assert callbacks[0]["metadata"]["oof_freshness"]["status"] == "failed"
    assert callbacks[0]["metadata"]["oof_freshness"]["expected_max_date"] == "2026-07-30"
    assert callbacks[0]["metadata"]["oof_freshness"]["effective_max_date"] == "2026-07-27"
    assert "oof_freshness_closure_failed" in callbacks[0]["error"]


def test_oof_freshness_uses_v8_idempotent_receipt_coverage():
    evidence = oof_materialize_job_main._oof_freshness_evidence({
        "status": "idempotent_complete",
        "receipt": {
            "cohort_id": "cohort-receipt",
            "calendar": {
                "mature_max_date": "2026-07-30",
                "parent_physical_coverage": {"max_date": "2026-07-22"},
            },
            "physical_prediction_coverage": {"max_date": "2026-07-30"},
        },
    })

    assert evidence["status"] == "fresh"
    assert evidence["base_max_date"] == "2026-07-22"
    assert evidence["effective_max_date"] == "2026-07-30"
    assert evidence["coverage_mode"] == "frozen_forward_shadow"
    assert evidence["cohort_id"] == "cohort-receipt"


def test_allocator_snapshot_mode_closes_scheduler_callback(monkeypatch):
    callbacks = []
    execution_kwargs = {}

    async def fake_execute_allocator_snapshot(**_kwargs):
        execution_kwargs.update(_kwargs)
        return {
            "status": "ok",
            "snapshots_built": 135,
            "written": 135,
            "skipped_days": 0,
            "snapshots_without_l4": 3,
            "l4_materialization_blockers": {"expected_return_missing": 3},
        }

    async def fake_callback(payload):
        callbacks.append(payload)

    monkeypatch.setattr(
        oof_materialize_job_main,
        "_execute_allocator_snapshot",
        fake_execute_allocator_snapshot,
    )
    monkeypatch.setattr(oof_materialize_job_main, "_callback_worker", fake_callback)
    monkeypatch.setenv("OOF_MATERIALIZE_MODE", "allocator_snapshot")
    monkeypatch.setenv("OOF_MATERIALIZE_START_DATE", "2026-07-16")
    monkeypatch.setenv("OOF_MATERIALIZE_END_DATE", "2026-07-16")
    monkeypatch.setenv("OOF_MATERIALIZE_RUN_ID", "evening-chain-20260716")
    monkeypatch.setenv(
        "OOF_MATERIALIZE_CALLBACK_TASK",
        "allocator-ev-feature-snapshot-backfill",
    )

    assert asyncio.run(oof_materialize_job_main._run()) == 0
    assert len(callbacks) == 1
    callback = callbacks[0]
    assert callback["task"] == "allocator-ev-feature-snapshot-backfill"
    assert callback["status"] == "success"
    assert callback["run_id"] == "evening-chain-20260716"
    assert callback["run_date"] == "2026-07-16"
    assert execution_kwargs["lineage_cohort_id"] == "evening-chain-20260716"
    assert "built=135 written=135" in callback["summary"]
    assert "without_l4=3" in callback["summary"]
    assert 'l4_blockers={"expected_return_missing":3}' in callback["summary"]


def test_oof_materialize_job_contract_is_durable_and_deployed():
    router = (ROOT / "ml-controller" / "routers" / "walk_forward.py").read_text()
    worker = (ROOT / "worker" / "src" / "lib" / "controllerResearchWorkflows.ts").read_text()
    deploy = (ROOT / "deploy_ml_controller.sh").read_text(encoding="utf-8")

    assert "OOF_MATERIALIZE_JOB_EXECUTION" in router
    endpoint = router[
        router.index("async def materialize_walk_forward_oof"):
        router.index("class OofLifecycleRequest")
    ]
    assert "non-dry OOF materialization must run in the durable Cloud Run Job" in endpoint
    assert 'os.environ.get("OOF_MATERIALIZE_JOB_EXECUTION", "").strip() != "1"' in endpoint
    assert "job_client = CloudRunJobsClient(job_name=job_name)" in router
    assert "execution = dispatch_daily_guarded(" in router
    assert "execution = job_client.run_job(env_overrides=env_overrides)" in router
    assert '"status": "spawned"' in router
    assert "The controller only dispatches a durable Cloud Run Job" in worker
    assert "OOF_MATERIALIZE_JOB_NAME" in deploy
    assert "oof_materialize_job_main" in deploy


def test_oof_materialize_job_reports_full_fit_dispatch_as_triggered_continuation(monkeypatch):
    callbacks = []

    async def fake_execute_lifecycle(**kwargs):
        assert kwargs["expected_cohort_id"] == "cohort-1"
        assert kwargs["dispatch_full_fit"] is True
        return {
            "status": "materialized",
            "cohort_id": "cohort-1",
            "dependency_retry_required": True,
            "full_fit_dispatch": {
                "status": "dispatched",
                "reason": "eligible_models_ready",
                "retry_required": True,
            },
        }

    async def fake_callback(payload):
        callbacks.append(payload)

    monkeypatch.setattr(oof_materialize_job_main, "_execute_lifecycle", fake_execute_lifecycle)
    monkeypatch.setattr(oof_materialize_job_main, "_callback_worker", fake_callback)
    monkeypatch.setenv("OOF_MATERIALIZE_CADENCE", "weekly")
    monkeypatch.setenv("OOF_MATERIALIZE_END_DATE", "2026-07-17")
    monkeypatch.setenv("OOF_MATERIALIZE_EXPECTED_COHORT_ID", "cohort-1")
    monkeypatch.setenv("OOF_MATERIALIZE_DISPATCH_FULL_FIT", "1")
    monkeypatch.setenv("OOF_MATERIALIZE_RUN_ID", "run-pending")

    assert asyncio.run(oof_materialize_job_main._run()) == 0
    assert callbacks[0]["status"] == "triggered"
    assert "error" not in callbacks[0]
    assert "full_fit=dispatched" in callbacks[0]["summary"]

def test_oof_materialize_job_keeps_daily_prep_dependency_running_and_retriable(monkeypatch):
    callbacks = []

    async def fake_execute_lifecycle(**_kwargs):
        return {
            "status": "pending",
            "reason": "immutable_sequence_behind_compute_snapshot",
            "dependency_retry_required": True,
        }

    async def fake_callback(payload):
        callbacks.append(payload)

    monkeypatch.setattr(oof_materialize_job_main, "_execute_lifecycle", fake_execute_lifecycle)
    monkeypatch.setattr(oof_materialize_job_main, "_callback_worker", fake_callback)
    monkeypatch.setenv("OOF_MATERIALIZE_CADENCE", "daily")
    monkeypatch.setenv("OOF_MATERIALIZE_END_DATE", "2026-07-25")
    monkeypatch.setenv("OOF_MATERIALIZE_RUN_ID", "run-prep-pending")

    assert asyncio.run(oof_materialize_job_main._run()) == 0
    assert callbacks[0]["status"] == "triggered"
    assert "error" not in callbacks[0]
    assert "immutable_sequence_behind_compute_snapshot" in callbacks[0]["summary"]


def test_oof_materialize_job_exposes_prep_dependency_dates(monkeypatch):
    callbacks = []

    async def fake_execute_lifecycle(**_kwargs):
        return {
            "status": "pending",
            "reason": "compute_snapshot_behind_market_session",
            "dependency_retry_required": True,
            "prep_lifecycle": {
                "expected_business_date": "2026-08-19",
                "snapshot_business_date": "2026-08-18",
                "snapshot_id": "backtest_dataset:2026-08-18:test",
            },
        }

    async def fake_callback(payload):
        callbacks.append(payload)

    monkeypatch.setattr(oof_materialize_job_main, "_execute_lifecycle", fake_execute_lifecycle)
    monkeypatch.setattr(oof_materialize_job_main, "_callback_worker", fake_callback)
    monkeypatch.setenv("OOF_MATERIALIZE_CADENCE", "daily")
    monkeypatch.setenv("OOF_MATERIALIZE_RUN_ID", "run-prep-behind")

    assert asyncio.run(oof_materialize_job_main._run()) == 0
    callback = callbacks[0]
    assert callback["status"] == "triggered"
    assert callback["metadata"]["prep_lifecycle"]["expected_business_date"] == "2026-08-19"
    assert callback["metadata"]["prep_lifecycle"]["snapshot_business_date"] == "2026-08-18"
    assert "expected_snapshot_date=2026-08-19" in callback["summary"]
    assert "actual_snapshot_date=2026-08-18" in callback["summary"]


def test_oof_materialize_job_fails_closed_after_dependency_retry_budget(monkeypatch):
    callbacks = []

    async def fake_execute_lifecycle(**_kwargs):
        return {
            "status": "shadow_evaluated",
            "dependency_retry_required": True,
            "opb_refresh": {"status": "failed", "error": "opb_timeout"},
        }

    async def fake_callback(payload):
        callbacks.append(payload)

    monkeypatch.setattr(oof_materialize_job_main, "_execute_lifecycle", fake_execute_lifecycle)
    monkeypatch.setattr(oof_materialize_job_main, "_callback_worker", fake_callback)
    monkeypatch.setenv("OOF_MATERIALIZE_CADENCE", "daily")
    monkeypatch.setenv("OOF_MATERIALIZE_END_DATE", "2026-09-01")
    monkeypatch.setenv("OOF_MATERIALIZE_CONTINUATION_ATTEMPT", "12")

    assert asyncio.run(oof_materialize_job_main._run()) == 1
    assert callbacks[0]["status"] == "error"
    assert "oof_dependency_continuation_exhausted:opb_timeout:attempt=12" in callbacks[0]["error"]

def test_oof_materialize_summary_uses_verified_business_date_for_legacy_receipt():
    summary = oof_materialize_job_main._summary(
        "run-ready",
        {
            "status": "shadow_evaluated",
            "prep_lifecycle": {
                "expected_business_date": "2026-08-21",
                "business_date": "2026-08-21",
                "snapshot_id": "backtest_dataset:2026-08-21:test",
            },
        },
        mode="oof_lifecycle",
    )
    assert "actual_snapshot_date=2026-08-21" in summary

def test_weekly_spawned_cohort_requests_bounded_materialization_continuation(monkeypatch):
    callbacks = []
    lifecycle_kwargs = {}

    async def fake_execute_lifecycle(**kwargs):
        lifecycle_kwargs.update(kwargs)
        return {
            "status": "spawned",
            "reason": "cohort_generation_spawned",
            "cohort_id": "cohort-weekly-20260816",
        }

    async def fake_callback(payload):
        callbacks.append(payload)

    monkeypatch.setattr(oof_materialize_job_main, "_execute_lifecycle", fake_execute_lifecycle)
    monkeypatch.setattr(oof_materialize_job_main, "_callback_worker", fake_callback)
    monkeypatch.setenv("OOF_MATERIALIZE_CADENCE", "weekly")
    monkeypatch.setenv("OOF_MATERIALIZE_END_DATE", "2026-08-16")
    monkeypatch.setenv("OOF_MATERIALIZE_RUN_ID", "run-weekly-spawned")

    assert asyncio.run(oof_materialize_job_main._run()) == 0
    assert lifecycle_kwargs["continuation_attempt"] == 0
    assert lifecycle_kwargs["continuation_only"] is False
    assert callbacks[0]["status"] == "triggered"
    assert callbacks[0]["metadata"]["lifecycle_status"] == "spawned"
    assert callbacks[0]["metadata"]["cohort_id"] == "cohort-weekly-20260816"
    assert callbacks[0]["metadata"]["continuation_attempt"] == 0
    assert callbacks[0]["metadata"]["continuation_max_attempts"] == 12


def test_weekly_continuation_is_materialization_only_and_remains_retryable(monkeypatch):
    callbacks = []

    async def fake_execute_lifecycle(**kwargs):
        assert kwargs["expected_cohort_id"] == "cohort-weekly-20260816"
        assert kwargs["continuation_attempt"] == 3
        assert kwargs["continuation_only"] is True
        assert kwargs["promote"] is False
        assert kwargs["dispatch_full_fit"] is False
        return {
            "status": "pending",
            "reason": "cohort_manifest_not_ready_for_continuation",
            "cohort_id": "cohort-weekly-20260816",
            "training_dispatched": False,
            "promotion_attempted": False,
        }

    async def fake_callback(payload):
        callbacks.append(payload)

    monkeypatch.setattr(oof_materialize_job_main, "_execute_lifecycle", fake_execute_lifecycle)
    monkeypatch.setattr(oof_materialize_job_main, "_callback_worker", fake_callback)
    monkeypatch.setenv("OOF_MATERIALIZE_CADENCE", "weekly")
    monkeypatch.setenv("OOF_MATERIALIZE_END_DATE", "2026-08-16")
    monkeypatch.setenv("OOF_MATERIALIZE_EXPECTED_COHORT_ID", "cohort-weekly-20260816")
    monkeypatch.setenv("OOF_MATERIALIZE_CONTINUATION_ATTEMPT", "3")
    monkeypatch.setenv("OOF_MATERIALIZE_CONTINUATION_ONLY", "1")
    monkeypatch.setenv("OOF_MATERIALIZE_PROMOTE", "0")
    monkeypatch.setenv("OOF_MATERIALIZE_DISPATCH_FULL_FIT", "0")

    assert asyncio.run(oof_materialize_job_main._run()) == 0
    assert callbacks[0]["status"] == "triggered"
    assert callbacks[0]["metadata"]["continuation_only"] is True
    assert callbacks[0]["metadata"]["continuation_attempt"] == 3


def test_exact_continuation_skips_current_prep_rebuild(monkeypatch):
    from routers import walk_forward
    from services import active8_prep_lifecycle

    prep_calls = []
    lifecycle_requests = []

    async def fail_if_prep_called(**kwargs):
        prep_calls.append(kwargs)
        raise AssertionError("exact continuation must not rebuild prep")

    async def fake_lifecycle(request):
        lifecycle_requests.append(request)
        return {
            "status": "materialized",
            "cohort_id": request.expected_cohort_id,
            "dependency_retry_required": False,
        }

    monkeypatch.setattr(active8_prep_lifecycle, "ensure_active8_daily_prep", fail_if_prep_called)
    monkeypatch.setattr(walk_forward, "run_walk_forward_oof_lifecycle", fake_lifecycle)

    result = asyncio.run(oof_materialize_job_main._execute_lifecycle(
        cadence="monthly",
        end_date="2026-08-27",
        promote=False,
        dispatch_full_fit=True,
        expected_cohort_id="active8-oof-v9-exact",
        continuation_attempt=0,
        continuation_only=True,
    ))

    assert prep_calls == []
    assert lifecycle_requests[0].expected_cohort_id == "active8-oof-v9-exact"
    assert result["prep_lifecycle"]["status"] == "reused_immutable_cohort"
    assert result["prep_lifecycle"]["cohort_id"] == "active8-oof-v9-exact"
    assert result["prep_lifecycle"]["training_dispatched"] is False


def test_weekly_continuation_fails_closed_after_bounded_attempts(monkeypatch):
    callbacks = []

    async def fake_execute_lifecycle(**_kwargs):
        return {
            "status": "pending",
            "reason": "cohort_manifest_not_ready_for_continuation",
            "cohort_id": "cohort-weekly-20260816",
        }

    async def fake_callback(payload):
        callbacks.append(payload)

    monkeypatch.setattr(oof_materialize_job_main, "_execute_lifecycle", fake_execute_lifecycle)
    monkeypatch.setattr(oof_materialize_job_main, "_callback_worker", fake_callback)
    monkeypatch.setenv("OOF_MATERIALIZE_CADENCE", "weekly")
    monkeypatch.setenv("OOF_MATERIALIZE_END_DATE", "2026-08-16")
    monkeypatch.setenv("OOF_MATERIALIZE_CONTINUATION_ATTEMPT", "12")
    monkeypatch.setenv("OOF_MATERIALIZE_CONTINUATION_ONLY", "1")

    assert asyncio.run(oof_materialize_job_main._run()) == 1
    assert callbacks[0]["status"] == "error"
    assert "oof_cohort_continuation_exhausted" in callbacks[0]["error"]


def test_missing_plan_job_callback_is_terminal_even_at_first_attempt(monkeypatch):
    callbacks=[]
    async def execute(**kwargs):return {'status':'blocked','reason':'l4_daily_plan_pending_for_signal_date',
        'dependency_retry_required':False}
    async def callback(payload):callbacks.append(payload)
    monkeypatch.setattr(oof_materialize_job_main,'_execute_lifecycle',execute)
    monkeypatch.setattr(oof_materialize_job_main,'_callback_worker',callback)
    monkeypatch.setenv('OOF_MATERIALIZE_CADENCE','daily')
    monkeypatch.setenv('OOF_MATERIALIZE_END_DATE','2026-10-02')
    monkeypatch.setenv('OOF_MATERIALIZE_RUN_ID','run-blocked')
    monkeypatch.setenv('OOF_MATERIALIZE_CONTINUATION_ATTEMPT','0')
    assert asyncio.run(oof_materialize_job_main._run())==1
    assert callbacks[0]['status']=='error'
    assert 'awaiting=paper_plan_activation' in callbacks[0]['error']
    assert 'continuation_exhausted' not in callbacks[0]['error']


def test_743_t8_opb_arm_replay_summary_reports_warm_counts_dates_and_worker_parity_tokens():
    """#743 T8 + C1: opb_arm_replay summary never hides warm failures under failed=0 and emits
    identical opb_warm_* tokens as worker/src/lib/opbIndependentReplay.ts."""
    result = {
        'status': 'ok',
        'progress': 7,
        'failed_dates': [],
        'deferred_dates': [],
        'rejected_dates': [],
        'warm_start': {
            'status': 'ok',
            'failed_dates': ['2026-09-23', '2026-10-05', '2026-10-06', '2026-10-07'],
            'rejected_dates': ['2026-09-24', '2026-09-29', '2026-09-30', '2026-10-01', '2026-10-02'],
            'deferred_dates': ['2026-09-21', '2026-09-22'],
        },
    }
    summary = oof_materialize_job_main._summary('opb-arm-replay:2026-12-15', result, mode='opb_arm_replay')
    assert 'failed=4' in summary
    assert 'rejected=5' in summary
    assert 'deferred=2' in summary
    assert 'warm_failed=4 warm_rejected=5 warm_deferred=2' in summary
    assert 'failed_dates=2026-09-23,2026-10-05,2026-10-06,2026-10-07' in summary
    assert 'rejected_dates=2026-09-24,2026-09-29,2026-09-30,2026-10-01,2026-10-02' in summary
    assert 'attention=opb_warm_rejected:5,opb_warm_failed:4,opb_warm_deferred:2' in summary

    # Cross-language token parity against Worker opbIndependentReplay.ts
    worker_src = (ROOT / 'worker/src/lib/opbIndependentReplay.ts').read_text(encoding='utf-8')
    for token in ('opb_warm_rejected:', 'opb_warm_failed:', 'opb_warm_deferred:',
                  'opb_warm_run_failed', 'opb_warm_unfinished'):
        assert token in worker_src
    assert oof_materialize_job_main._opb_attention({'status': 'ok', 'warm_start': {'status': 'failed'}}) == 'attention=opb_warm_run_failed'
    assert oof_materialize_job_main._opb_attention({'status': 'ok', 'warm_start': {'status': 'running'}}) == 'attention=opb_warm_unfinished'
