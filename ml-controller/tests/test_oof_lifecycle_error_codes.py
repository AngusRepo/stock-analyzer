"""Card #178 (R33-REL Minor-1): Table-driven terminal error code coverage for oof_lifecycle mode.

Covers every terminal branch in `ml-controller/oof_materialize_job_main.py` (`design.md` §2):
- #0  : owner='r33_monthly_candidate' + status='failed' (with reason / without reason)
- #0b : owner='r33_monthly_candidate' + status='failed' + dependency_retry_required=True
- #1  : non-r33 status='failed' -> FU2 `oof_lifecycle_failed:<reason>`
- #3  : daily `native_l4_daily_accounted` missing closure / `nav_retry_required=True`
- #5  : r33 `materialized` missing bundle / sealed without checksum
- #5b : r33 `materialized` sealed + stale -> `oof_freshness_closure_failed:*`; sealed + fresh -> success
- #6  : monthly `native_l3_new_l4` missing closure -> `monthly_training_closure_incomplete`
- #7  : general `materialized` stale -> `oof_freshness_closure_failed:*`
- #9  : r33 weekly `skipped` -> skipped; r33 `pending` + dependency_retry_required -> triggered
- #10 : unknown status -> `unexpected OOF materialization status:*`

Branches already covered by existing tests (not duplicated here):
- #1b, #1c: `tests/test_oof_failed_lifecycle_exit.py::test_retry_flag_on_a_status_the_worker_does_not_continue_is_terminal` (:56-65)
- #2      : `tests/test_oof_materialize_job_contract.py` (:519-540, dependency continuation exhausted)
- #4      : `tests/test_oof_materialize_job_contract.py` (:688-, blocked without retry flag)
- #8      : `tests/test_oof_materialize_job_contract.py` (:663-685, cohort continuation exhausted)
"""
from __future__ import annotations

import asyncio

import pytest

import oof_materialize_job_main as job

FRESH = {
    "calendar": {"mature_max_date": "2026-10-23"},
    "physical_prediction_coverage": {"max_date": "2026-10-23"},
}
STALE = {
    "calendar": {"mature_max_date": "2026-10-23"},
    "physical_prediction_coverage": {"max_date": "2026-10-20"},
}


@pytest.fixture
def run_job(monkeypatch):
    callbacks = []

    async def callback(payload):
        callbacks.append(payload)

    monkeypatch.setattr(job, "_callback_worker", callback)

    def run(result, *, cadence="monthly", end_date="2026-10-23", attempt="0"):
        for key, value in {
            "MODE": "oof_lifecycle",
            "CADENCE": cadence,
            "END_DATE": end_date,
            "RUN_ID": "run-r33-codes",
            "CONTINUATION_ATTEMPT": str(attempt),
        }.items():
            monkeypatch.setenv("OOF_MATERIALIZE_" + key, value)

        async def lifecycle(**_kwargs):
            return dict(result)

        monkeypatch.setattr(job, "_execute_lifecycle", lifecycle)
        return asyncio.run(job._run()), callbacks[-1]

    return run


@pytest.mark.parametrize(
    "case_id,cadence,result,expected_code,expected_status,expected_error",
    [
        (
            "0_r33_oof_checks_failed",
            "monthly",
            {
                "materialization_owner": "r33_monthly_candidate",
                "status": "failed",
                "reason": "r33_oof_checks_failed",
            },
            1,
            "error",
            "r33_monthly_candidate_failed:r33_oof_checks_failed",
        ),
        (
            "0_r33_block_precheck_unavailable",
            "monthly",
            {
                "materialization_owner": "r33_monthly_candidate",
                "status": "failed",
                "reason": "r33_block_precheck_unavailable",
                "full_fit_dispatch": {"status": "not_dispatched", "reason": "r33_block_precheck_unavailable"},
            },
            1,
            "error",
            "r33_monthly_candidate_failed:r33_block_precheck_unavailable",
        ),
        (
            "0_r33_failed_no_reason",
            "monthly",
            {
                "materialization_owner": "r33_monthly_candidate",
                "status": "failed",
            },
            1,
            "error",
            "r33_monthly_candidate_failed:no_reason",
        ),
        (
            "0b_r33_failed_with_retry_flag",
            "monthly",
            {
                "materialization_owner": "r33_monthly_candidate",
                "status": "failed",
                "reason": "r33_oof_checks_failed",
                "dependency_retry_required": True,
                "dependency_retry_reason": "r33_retry_hint",
            },
            1,
            "error",
            "r33_monthly_candidate_failed:r33_oof_checks_failed",
        ),
        (
            "1_non_r33_failed_fu2",
            "daily",
            {
                "status": "failed",
                "reason": "l4_r2_pair_parent_changed",
            },
            1,
            "error",
            "oof_lifecycle_failed:l4_r2_pair_parent_changed",
        ),
        (
            "3_daily_accounted_closure_missing",
            "daily",
            {
                "status": "native_l4_daily_accounted",
            },
            1,
            "error",
            "l4_daily_closure_incomplete",
        ),
        (
            "3_daily_accounted_nav_retry_required",
            "daily",
            {
                "status": "native_l4_daily_accounted",
                "native_l4_daily_closure": {"status": "complete"},
                "nav_retry_required": True,
            },
            1,
            "error",
            "l4_daily_closure_incomplete",
        ),
        (
            "5_r33_materialized_no_bundle",
            "monthly",
            {
                "materialization_owner": "r33_monthly_candidate",
                "status": "materialized",
                **FRESH,
            },
            1,
            "error",
            "r33_monthly_candidate_failed:bundle_not_sealed",
        ),
        (
            "5_r33_materialized_sealed_no_checksum",
            "monthly",
            {
                "materialization_owner": "r33_monthly_candidate",
                "status": "materialized",
                "r33_candidate_bundle": {"status": "sealed"},
                **FRESH,
            },
            1,
            "error",
            "r33_monthly_candidate_failed:bundle_not_sealed",
        ),
        (
            "5b_r33_materialized_sealed_stale",
            "monthly",
            {
                "materialization_owner": "r33_monthly_candidate",
                "status": "materialized",
                "r33_candidate_bundle": {"status": "sealed", "checksum": "a" * 64},
                **STALE,
            },
            1,
            "error",
            "oof_freshness_closure_failed:effective_oof_max_behind_immutable_prep",
        ),
        (
            "5b_r33_materialized_sealed_fresh_success",
            "monthly",
            {
                "materialization_owner": "r33_monthly_candidate",
                "status": "materialized",
                "r33_candidate_bundle": {"status": "sealed", "checksum": "a" * 64},
                **FRESH,
            },
            0,
            "success",
            None,
        ),
        (
            "6_native_l3_new_l4_monthly_closure_missing",
            "monthly",
            {
                "materialization_owner": "native_l3_new_l4",
                "status": "materialized",
                **FRESH,
            },
            1,
            "error",
            "monthly_training_closure_incomplete",
        ),
        (
            "7_general_materialized_stale",
            "daily",
            {
                "status": "materialized",
                **STALE,
            },
            1,
            "error",
            "oof_freshness_closure_failed:effective_oof_max_behind_immutable_prep:expected=2026-10-23:effective=2026-10-20",
        ),
        (
            "9_r33_pending_with_retry_triggered",
            "monthly",
            {
                "materialization_owner": "r33_monthly_candidate",
                "status": "pending",
                "dependency_retry_required": True,
                "reason": "full_fit_pending",
            },
            0,
            "triggered",
            None,
        ),
        (
            "9_r33_weekly_skipped",
            "weekly",
            {
                "materialization_owner": "r33_monthly_candidate",
                "status": "skipped",
                "reason": "non_monthly_cadence",
            },
            0,
            "skipped",
            None,
        ),
        (
            "10_unknown_status",
            "daily",
            {
                "status": "weird",
            },
            1,
            "error",
            "unexpected OOF materialization status: weird:no_reason",
        ),
    ],
    ids=lambda x: x if isinstance(x, str) else None,
)
def test_oof_lifecycle_terminal_error_codes(
    run_job, case_id, cadence, result, expected_code, expected_status, expected_error
):
    code, callback = run_job(result, cadence=cadence)
    assert code == expected_code
    assert callback["status"] == expected_status
    if expected_error is not None:
        assert callback["error"] == f"RuntimeError: {expected_error}"
    else:
        assert callback.get("error") is None
    if result.get("materialization_owner") == "r33_monthly_candidate" and result.get("status") == "failed":
        assert callback["metadata"]["lifecycle_status"] == "failed"
        if result.get("reason"):
            assert f"reason={result['reason']}" in callback["summary"]
