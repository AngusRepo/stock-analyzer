import asyncio

import pandas as pd
import pytest

from services import active8_prep_lifecycle, capture_inventory, r33_readiness
from routers import retrain_trigger, walk_forward

SESSIONS = [d.date().isoformat() for d in pd.bdate_range("2026-01-02", "2026-10-23")]
PREFIX = "universal/sequence_long/r33"


class NoWriteBlob:
    def __init__(self, name):
        self.name = name

    def exists(self):
        return False

    def __getattr__(self, attr):
        if attr.startswith(("upload", "delete", "patch", "compose", "rewrite")):
            raise AssertionError(f"readiness_wrote_gcs:{attr}:{self.name}")
        raise AttributeError(attr)


class NoWriteBucket:
    name = "stockvision-models"

    def blob(self, name):
        return NoWriteBlob(name)

    def list_blobs(self, prefix=""):
        return []


def _select_only(rows):
    def query(sql, params=None):
        assert sql.lstrip().upper().startswith("SELECT"), sql
        return rows(sql)
    return query


def _market(sql):
    return [{"trading_date": d, "price_rows": 2000} for d in SESSIONS]


def _ops(skip=()):
    def rows(sql):
        return [{"date": d, "run_id": f"run-{d}", "symbol": s, "decision": "selected", "created_at": f"{d}T09:00"}
                for d in SESSIONS if d not in skip for s in ("2330", "2317")]
    return rows


def _plan():
    required = active8_prep_lifecycle._r33_required_price_sessions()
    return {"status": "dry_run", "business_date": "2026-10-23", "snapshot_id": "snap-1",
            "source_gcs_prefix": "universal/prep/src-r33", "output_gcs_prefix": "universal/prep/adj-r33",
            "sequence_gcs_prefix": PREFIX,
            "r33_sequence_selection": {"required_price_sessions": required, "selected_sequence_gcs_prefix": PREFIX,
                                       "selected_capture_id": "cap-1",
                                       "candidates": [{"sequence_gcs_prefix": PREFIX, "price_sessions": required}]}}


def _patch(monkeypatch, *, plan=None, pending=None, inventory="inventory_ready", sealed=None, certified=True):
    from services import pit_certification
    calls = {}
    monkeypatch.setattr(pit_certification, "verify_bound_receipt", lambda bucket, **kw: {
        "certified": certified, "reasons": [] if certified else ["contract_not_approved"], "receipt_sha256": "r" * 64,
        "binding_reasons": [], "attached": {"receipt_sha256": "r" * 64}})

    async def prep(**kwargs):
        calls["prep"] = kwargs
        if pending is not None:
            raise pending
        return plan or _plan()

    monkeypatch.setattr(active8_prep_lifecycle, "ensure_active8_daily_prep", prep)
    monkeypatch.setattr(retrain_trigger, "_verified_prep_only_receipt", lambda *a, **k: sealed)
    monkeypatch.setattr(walk_forward, "_latest_canonical_prep_prefix", lambda *a, **k: "universal/prep/adj-r33")

    def inspect_inventory(bucket, **kwargs):
        calls["inventory"] = kwargs
        return {"status": inventory, "issues": [] if inventory == "inventory_ready" else [{"code": "x"}]}

    monkeypatch.setattr(capture_inventory, "inspect_capture_inventory", inspect_inventory)
    monkeypatch.delenv("R33_FAMILY_DISABLED", raising=False)
    monkeypatch.delenv("R33_OOF_CHALLENGER_MODELS", raising=False)
    monkeypatch.delenv("R33_OOF_CHALLENGERS_DISABLED", raising=False)
    monkeypatch.delenv("R33_SELECTION_EXCLUDED", raising=False)
    return calls


def _learning(serving_models=("LightGBM", "ExtraTrees", "ALSTM")):
    import json

    def rows(sql):
        if serving_models is None:
            return []
        return [{
            "artifact_id": "ens-live",
            "cohort_id": "c-live",
            "training_run_id": "run-live",
            "state": "production",
            "model_order": json.dumps(list(serving_models)),
        }]
    return rows


def _run(ops_skip=(), serving_models=("LightGBM", "ExtraTrees", "ALSTM")):
    return asyncio.run(r33_readiness.run_r33_readiness(
        end_date="2026-10-23", bucket=NoWriteBucket(),
        market_query=_select_only(_market), ops_query=_select_only(_ops(ops_skip)),
        learning_query=_select_only(_learning(serving_models))))


def _by_name(report):
    return {check["name"]: check for check in report["checks"]}


def test_ready_verdict_uses_dry_run_owners_and_never_writes(monkeypatch):
    calls = _patch(monkeypatch)
    report = _run()
    checks = _by_name(report)
    assert report["verdict"] == "ready" and report["dispatched"] is False and report["writes"] == []
    assert calls["prep"]["dry_run"] is True
    assert calls["inventory"] == {"sequence_gcs_prefix": PREFIX, "run_date": "2026-10-23", "inference_only": False,
                                  "per_field_auxiliary": True, "require_aligned_history": True}
    assert set(checks) == {"profile_roster", "sequence_selection", "prep_plan", "capture_inventory", "l2_pool",
                           "tabpack_closure_skipped", "challenger_slots", "pit_certification",
                           "incumbent_training_coverage"}
    assert checks["pit_certification"]["status"] == "pass"
    assert checks["incumbent_training_coverage"]["status"] == "pass"
    assert checks["incumbent_training_coverage"]["missing_serving_models"] == []
    from services.alpha_model_roster import R33_MODELS
    assert checks["profile_roster"]["model_count"] == len(R33_MODELS) == 10  # eight families + ModernNCA + MASTER (#713-D4)
    assert checks["profile_roster"]["disabled_families"] == []
    assert checks["profile_roster"]["active_training_model_count"] == len(R33_MODELS) == 10
    assert checks["sequence_selection"]["required_price_sessions"] == 1532
    assert checks["prep_plan"]["source_prep"] == "build" and checks["prep_plan"]["adjusted_prep"] == "reuse_latest"
    assert checks["l2_pool"]["required_sessions"] == 21 * 7 and checks["l2_pool"]["missing_dates"] == []
    assert checks["tabpack_closure_skipped"]["r33_owner_forbidden_references"] == []
    assert checks["challenger_slots"]["resolution"] == "modal_lifecycle_slots"


def test_short_sequence_fails_with_selection_receipt(monkeypatch):
    receipt = {"required_price_sessions": 1532, "candidates": [{"price_sessions": 1200}]}
    _patch(monkeypatch, pending=active8_prep_lifecycle.Active8PrepDependencyPending(
        "r33_sequence_history_insufficient", receipt))
    report = _run()
    checks = _by_name(report)
    assert report["verdict"] == "not_ready"
    assert checks["sequence_selection"]["status"] == "fail" and checks["sequence_selection"]["receipt"] == receipt
    assert {"prep_plan", "capture_inventory"} <= set(report["blocking_checks"])


def test_inventory_blocks_new_prep_but_warns_when_sealed_prep_is_reused(monkeypatch):
    _patch(monkeypatch, inventory="blocked")
    assert "capture_inventory" in _run()["blocking_checks"]
    _patch(monkeypatch, inventory="blocked", sealed={"status": "ready"})
    report = _run()
    assert report["verdict"] == "ready" and report["warnings"] == ["capture_inventory"]


def test_missing_pool_days_warn_and_challenger_overlap_fails(monkeypatch):
    _patch(monkeypatch)
    skipped = SESSIONS[-10]
    report = _run(ops_skip={skipped})
    assert _by_name(report)["l2_pool"]["missing_dates"] == [skipped] and report["warnings"] == ["l2_pool"]
    monkeypatch.setenv("R33_OOF_CHALLENGER_MODELS", "TabM,linear_neutral")
    report = _run()
    assert _by_name(report)["challenger_slots"]["overlap_with_release"] == ["TabM"]
    assert "challenger_slots" in report["blocking_checks"]


def test_challenger_kill_switch_is_reported_and_reaches_the_orchestrator_payload(monkeypatch):
    import inspect
    from routers import walk_forward
    _patch(monkeypatch)
    monkeypatch.setenv("R33_OOF_CHALLENGERS_DISABLED", "1")
    check = _by_name(_run())["challenger_slots"]
    assert check["status"] == "pass" and check["resolution"] == "disabled" and check["disabled"] is True
    assert walk_forward._r33_challengers_disabled() is True
    monkeypatch.setenv("R33_OOF_CHALLENGERS_DISABLED", "0")
    assert walk_forward._r33_challengers_disabled() is False
    # [] falls back to the Modal slots, so the switch is its own payload flag (R33 plan only).
    assert walk_forward.WalkForwardRequest(start_date="a", end_date="b").challenger_models_disabled is False
    source = inspect.getsource(walk_forward)
    assert '**({"challenger_models_disabled": True} if req.challenger_models_disabled else {})' in source
    assert "challenger_models_disabled=(req.model_profile_schema_version == R33_PROFILE\n" in source


def test_uncertified_or_unreadable_pit_receipt_blocks(monkeypatch):
    _patch(monkeypatch, certified=False)
    report = _run()
    assert _by_name(report)["pit_certification"]["reasons"] == ["contract_not_approved"]
    assert "pit_certification" in report["blocking_checks"]
    # Real owners: no sealed sequence manifest in the bucket fails closed, without writes.
    monkeypatch.undo()
    check = r33_readiness.check_pit_certification(NoWriteBucket(), _plan())
    assert check["status"] == "fail" and check["reason"].startswith("pit_certification_unreadable:")


def test_readiness_route_is_registered():
    assert any(getattr(route, "path", "") == "/walk_forward/oof/r33-readiness" for route in walk_forward.router.routes)


def test_profile_roster_reports_disabled_families_and_blocks_invalid_env(monkeypatch):
    from services.alpha_model_roster import R33_MODELS

    _patch(monkeypatch)
    monkeypatch.setenv("R33_FAMILY_DISABLED", "TabM,GNN")
    report = _run()
    roster = _by_name(report)["profile_roster"]
    assert report["verdict"] == "ready"
    assert roster["status"] == "pass"
    assert roster["model_count"] == len(R33_MODELS) == 10
    assert roster["disabled_families"] == ["TabM", "GNN"]
    assert roster["active_training_models"] == [m for m in R33_MODELS if m not in ("TabM", "GNN")]
    assert roster["active_training_model_count"] == len(R33_MODELS) - 2

    # Invalid token or disabling all 10 families fails profile_roster and blocks readiness
    for bad_env in ("XGBoost", ",".join(R33_MODELS)):
        monkeypatch.setenv("R33_FAMILY_DISABLED", bad_env)
        bad_report = _run()
        bad_roster = _by_name(bad_report)["profile_roster"]
        assert bad_report["verdict"] == "not_ready"
        assert "profile_roster" in bad_report["blocking_checks"]
        assert bad_roster["status"] == "fail"
        assert "r33_family_disable_invalid" in bad_roster["reason"]
        assert bad_roster["disabled_families_raw"] == bad_env
