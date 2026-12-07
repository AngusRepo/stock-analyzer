"""Wei 11/29: the roster selection exam is the only performance gate. A full-fit row of a cohort that
sealed a roster selection is judged by that receipt (re-read, checksum-verified), not by its CPCV
decision; structure and anti-leakage checks stay; earlier cohorts (core4) keep the CPCV rule."""
import hashlib
import json

import pytest

from services import model_artifact_registry as registry
from services import r33_monthly_lifecycle as life
from services import r33_roster_selection as sel

S = ("LightGBM", "ExtraTrees", "LightGBM_MKT0")
COHORT, MANIFEST = "c-r33-dec", "m" * 64


def _row(model, *, decision="PASS", models=S, cohort=COHORT, failed=None, cpcv_failed=("cpcv_oos_ic",)):
    from test_model_artifact_registry import _oof_full_fit_release_row
    row = _oof_full_fit_release_row(model_name=model, decision=decision)
    offline = json.loads(row["offline_evidence_json"])
    registration = offline["registration"]
    if decision != "PASS":  # the outer evidence's own failure detail (a performance verdict by default)
        registration["oof_promotion_evidence"]["failed_gates"] = list(cpcv_failed)
    # As registered: model_cpcv is the outer-OOF evidence (model_artifact_registry registration payload).
    registration["model_cpcv"] = dict(registration["oof_promotion_evidence"])
    registration["release_training_contract"]["models"] = list(models)
    registration["release_model_completion"].update(models_completed=len(models), models_required=len(models))
    registration["oof_lifecycle_resume"].update(cohort_id=cohort, source_manifest_checksum=MANIFEST)
    gates = failed if failed is not None else ([] if decision == "PASS" else ["model_cpcv_failed"])
    return {**row, "offline_evidence_json": json.dumps(offline), "offline_gate_failed_gates": json.dumps(gates)}


def _receipt(*, selected=S, status="selected", cohort=COHORT, manifest=MANIFEST):
    return life._canonical({"schema_version": sel.SCHEMA, "cohort_id": cohort, "manifest_checksum": manifest,
                            "status": status, "selected": list(selected) if status == "selected" else []}).encode()


def _stamp(raw, cohort=COHORT):
    return sel.selection_stamp(cohort_id=cohort, manifest_checksum=MANIFEST,
                               receipt_checksum=hashlib.sha256(raw).hexdigest())


@pytest.fixture
def receipts(monkeypatch):
    store = {}
    monkeypatch.setattr(registry, "ROSTER_SELECTION_RECEIPT_LOADER", lambda cohort_id: store.get(cohort_id))
    return store


def _admitted(row):
    return (registry._offline_oof_full_fit_base_artifact(row),
            registry._offline_oof_full_fit_release_candidate(row),
            registry._active8_base_artifact_blocker(row["model_name"], row, {
                k: row[k] for k in ("artifact_id", "version", "checksum", "candidate_type")} | {
                "metadata_path": None}, require_individual_pass=True))


def _with_metadata_path(row):
    return {**row, "metadata_path": "m.json"}


def test_a_cpcv_fail_in_s_is_admitted_on_the_sealed_selection(receipts):
    raw = receipts[COHORT] = _receipt()
    row = _with_metadata_path(life._selected_row(_row("LightGBM_MKT0", decision="FAIL"), _stamp(raw)))
    assert row["state"] == "offline_passed" and row["offline_gate_decision"] == "PASS"
    assert row["offline_gate_failed_gates"] == "[]"
    kept = json.loads(row["offline_evidence_json"])["modal_offline_gate"]
    assert kept["state"] == "offline_failed" and kept["failed_gates"] == ["model_cpcv_failed"]
    assert _admitted(row) == (True, True, None)
    assert registry._offline_oof_full_fit_release_blockers(row, champion_artifact=None, blockers=[])[-1]["code"] \
        != "roster_selection_not_admitted"


def test_a_cpcv_pass_outside_s_is_blocked(receipts):
    raw = receipts[COHORT] = _receipt(selected=("LightGBM", "ExtraTrees"))
    # Stamped but not in S, and an unstamped row of a cohort with a receipt: both judged by the receipt.
    stamped = _with_metadata_path(life._selected_row(_row("GNN", models=("LightGBM", "ExtraTrees")), _stamp(raw)))
    unstamped = _with_metadata_path(_row("GNN", models=("LightGBM", "ExtraTrees")))
    for row in (stamped, unstamped):
        base, candidate, blocker = _admitted(row)
        assert base is False and candidate is False and blocker == "base_artifact_contract:GNN"
    assert registry._roster_selection_block_reason(stamped) == "roster_selection_model_not_selected"
    assert registry._roster_selection_block_reason(unstamped) == "roster_selection_stamp_invalid"
    code = registry._offline_oof_full_fit_release_blockers(unstamped, champion_artifact=None, blockers=[])[-1]
    assert code["code"] == "roster_selection_not_admitted" and code["reason"] == "roster_selection_stamp_invalid"


@pytest.mark.parametrize("change,reason", [
    ("missing", "roster_selection_receipt_missing"),
    ("tampered", "roster_selection_receipt_checksum_mismatch"),
    ("other_cohort", "roster_selection_receipt_cohort_mismatch"),
    ("fail_closed", "roster_selection_not_selected"),
    ("stamp_cohort", "roster_selection_stamp_cohort_mismatch"),
    ("release_roster", "roster_selection_release_roster_mismatch"),
])
def test_a_missing_or_tampered_receipt_blocks(receipts, change, reason):
    raw = _receipt()
    stamp = _stamp(raw)
    models = S
    if change == "tampered":
        raw = _receipt(selected=(*S, "GNN"))
    elif change == "other_cohort":
        raw = _receipt(manifest="z" * 64)
        stamp = _stamp(raw)
    elif change == "fail_closed":
        raw = _receipt(status="fail_closed")
        stamp = _stamp(raw)
    elif change == "stamp_cohort":
        stamp = _stamp(raw, cohort="c-other")
    elif change == "release_roster":
        models = S[:2]
    if change != "missing":
        receipts[COHORT] = raw
    row = _with_metadata_path(life._selected_row(_row("LightGBM", models=models), stamp))
    assert registry._roster_selection_block_reason(row) == reason
    assert _admitted(row)[0] is False and _admitted(row)[2] == "base_artifact_contract:LightGBM"


def test_the_structure_checks_still_block_a_selected_row(receipts):
    raw = receipts[COHORT] = _receipt()
    row = _row("LightGBM")
    offline = json.loads(row["offline_evidence_json"])
    offline["registration"]["oof_promotion_evidence"]["validation_design"]["purge_horizon_sessions"] = 0
    bad_purge = life._selected_row({**row, "offline_evidence_json": json.dumps(offline)}, _stamp(raw))
    assert registry._roster_selection_block_reason(bad_purge) is None
    assert registry._offline_oof_full_fit_base_artifact(bad_purge) is False
    # A structural registration failure is not a performance verdict: the row stays failed.
    broken = life._selected_row(_row("LightGBM", decision="FAIL", failed=["artifact_registration_failed",
                                                                         "model_cpcv_failed"]), _stamp(raw))
    assert broken["state"] == "offline_failed" and registry._offline_oof_full_fit_base_artifact(broken) is False


def test_earlier_cohorts_keep_the_cpcv_rule(receipts):
    """core4 and every cohort without a selection receipt: unchanged (CPCV decision + cohort CSCV)."""
    core4 = ("LightGBM", "ExtraTrees", "TabM", "GNN")
    passed = _row("LightGBM", models=core4, cohort="c-core4")
    failed = _row("LightGBM", decision="FAIL", models=core4, cohort="c-core4")
    assert registry._offline_oof_full_fit_base_artifact(passed) is True
    assert registry._offline_oof_full_fit_base_artifact(failed) is False
    # The CPCV evidence itself decides, not only the row state.
    assert registry._offline_oof_full_fit_base_artifact({**failed, "state": "offline_passed"}) is False
    assert registry._offline_oof_full_fit_release_candidate(passed) is True
    assert registry._roster_selected(passed) is False


def test_register_candidates_stamps_the_rows_of_s(receipts):
    raw = receipts[COHORT] = _receipt()
    rows = [{**_row(m, decision="FAIL" if m == "LightGBM_MKT0" else "PASS"), "training_run_id": "run",
             "artifact_path": "a", "checksum": "sha256:" + "c" * 64} for m in S]
    upserted = []
    out = life.register_candidates(rows, release_models=S, expected_run_id="run", upsert=upserted.append,
                                   selection_stamp=_stamp(raw))
    assert set(out["artifacts"]) == set(S) and len(upserted) == 3
    assert all(json.loads(r["offline_evidence_json"])[sel.STAMP_KEY] == _stamp(raw) for r in upserted)
    assert all(registry._roster_selection_block_reason(r) is None for r in upserted)
    assert {r["state"] for r in upserted} <= {"offline_passed", "offline_strong_pass"}
    # Without a stamp (every cohort before the roster selection) the rows are written as before.
    plain = []
    life.register_candidates(rows, release_models=S, expected_run_id="run", upsert=plain.append)
    assert [r["offline_evidence_json"] for r in plain] == [r["offline_evidence_json"] for r in rows]


def test_a_receipt_lookup_that_fails_blocks_instead_of_falling_back_to_cpcv(receipts):
    receipts[COHORT] = registry.ROSTER_SELECTION_UNREADABLE
    for row in (_with_metadata_path(_row("LightGBM")),
                _with_metadata_path(life._selected_row(_row("LightGBM"), _stamp(_receipt())))):
        assert registry._roster_selected(row) is True
        assert registry._roster_selection_block_reason(row) == "roster_selection_receipt_unavailable"
        assert _admitted(row) == (False, False, "base_artifact_contract:LightGBM")


def test_a_re_registration_keeps_the_first_modal_verdict(receipts):
    raw = receipts[COHORT] = _receipt()
    once = life._selected_row(_row("LightGBM_MKT0", decision="FAIL"), _stamp(raw))
    twice = life._selected_row(once, _stamp(raw))
    kept = json.loads(twice["offline_evidence_json"])["modal_offline_gate"]
    assert kept["state"] == "offline_failed" and kept["failed_gates"] == ["model_cpcv_failed"]
    assert twice["state"] == "offline_passed"


def test_an_offline_failed_row_without_listed_failures_stays_failed(receipts):
    raw = receipts[COHORT] = _receipt()
    row = life._selected_row(_row("LightGBM_MKT0", decision="FAIL", failed=[]), _stamp(raw))
    assert row["state"] == "offline_failed" and row["offline_gate_decision"] == "FAIL"
    assert registry._offline_oof_full_fit_base_artifact(_with_metadata_path(row)) is False


def test_the_gcs_loader_caches_per_cohort_and_reuses_one_client(monkeypatch):
    import sys
    import types
    calls = {"client": 0, "exists": 0}

    class Blob:
        def __init__(self, path):
            self.path = path

        def exists(self):
            calls["exists"] += 1
            if "boom" in self.path:
                raise OSError("transport")
            return "found" in self.path

        def download_as_bytes(self):
            return b"{}"

    class Client:
        def __init__(self):
            calls["client"] += 1

        def bucket(self, name):
            return types.SimpleNamespace(blob=Blob)

    google = types.ModuleType("google")
    cloud = types.ModuleType("google.cloud")
    cloud.storage = types.SimpleNamespace(Client=Client)
    google.cloud = cloud
    monkeypatch.setitem(sys.modules, "google", google)
    monkeypatch.setitem(sys.modules, "google.cloud", cloud)
    monkeypatch.delenv("GCS_BUCKET_NAME", raising=False)
    monkeypatch.setattr(registry, "ROSTER_SELECTION_RECEIPT_LOADER", None)
    monkeypatch.setattr(registry, "_ROSTER_SELECTION_RECEIPTS", {})
    # No receipt store configured: unreadable (fail-closed), not "no receipt".
    assert registry._load_roster_selection_receipt("found") is registry.ROSTER_SELECTION_UNREADABLE
    assert registry._load_roster_selection_receipt("") is None
    monkeypatch.setenv("GCS_BUCKET_NAME", "b")
    monkeypatch.setattr(registry, "ROSTER_SELECTION_RECEIPT_LOADER", None)
    monkeypatch.setattr(registry, "_ROSTER_SELECTION_RECEIPTS", {})
    monkeypatch.setattr(registry, "_ROSTER_SELECTION_CLIENT", [])
    for _ in range(3):
        assert registry._load_roster_selection_receipt("found") == b"{}"
        assert registry._load_roster_selection_receipt("absent") is None
        assert registry._load_roster_selection_receipt("boom") is registry.ROSTER_SELECTION_UNREADABLE
    assert calls == {"client": 1, "exists": 3}
    # Expired miss / error entries are looked up again; a found receipt is never re-read.
    for key in ("absent", "boom"):
        registry._ROSTER_SELECTION_RECEIPTS[key] = (0.0, registry._ROSTER_SELECTION_RECEIPTS[key][1])
    registry._ROSTER_SELECTION_RECEIPTS["found"] = (0.0, b"{}")
    registry._load_roster_selection_receipt("found")
    registry._load_roster_selection_receipt("absent")
    registry._load_roster_selection_receipt("boom")
    assert calls["exists"] == 5


@pytest.mark.parametrize("cpcv_failed", [("cpcv_coverage",), ("cpcv_oos_ic", "cpcv_test_rows"),
                                         ("oof_fold_artifact_contract",), ("cpcv_fold_count",), ()])
def test_a_cpcv_fail_with_a_structural_cause_stays_failed_in_s(receipts, cpcv_failed):
    raw = receipts[COHORT] = _receipt()
    row = _with_metadata_path(life._selected_row(_row("LightGBM_MKT0", decision="FAIL", cpcv_failed=cpcv_failed),
                                                 _stamp(raw)))
    assert row["state"] == "offline_failed" and "model_cpcv_failed" in json.loads(row["offline_gate_failed_gates"])
    assert _admitted(row)[0] is False


def test_rows_and_coverage_floors_still_hold_for_a_selected_row(receipts):
    raw = receipts[COHORT] = _receipt()
    for key, value in (("min_test_rows", 89), ("coverage_mean", 0.79)):
        row = _row("LightGBM")
        offline = json.loads(row["offline_evidence_json"])
        offline["registration"]["oof_promotion_evidence"][key] = value
        row = _with_metadata_path(life._selected_row({**row, "offline_evidence_json": json.dumps(offline)}, _stamp(raw)))
        assert _admitted(row)[0] is False


def test_an_unreadable_failure_list_is_never_re_read(receipts):
    raw = receipts[COHORT] = _receipt()
    row = {**_row("LightGBM_MKT0", decision="FAIL"), "offline_gate_failed_gates": "not json"}
    out = life._selected_row(row, _stamp(raw))
    assert out["state"] == "offline_failed" and out["offline_gate_failed_gates"] == "not json"
    kept = json.loads(out["offline_evidence_json"])["modal_offline_gate"]
    assert kept["offline_gate_failed_gates"] == "not json"


def test_the_registry_itself_refuses_a_structural_evidence_failure_whatever_the_row_state(receipts):
    raw = receipts[COHORT] = _receipt()
    row = life._selected_row(_row("LightGBM_MKT0", decision="FAIL", cpcv_failed=("cpcv_coverage",)), _stamp(raw))
    # A row whose state says passed (e.g. rewritten elsewhere) is still judged on its evidence.
    forced = _with_metadata_path({**row, "state": "offline_passed", "offline_gate_decision": "PASS",
                                  "offline_gate_status": "passed", "offline_gate_failed_gates": "[]"})
    assert registry._offline_oof_full_fit_structure(forced) is False
    assert _admitted(forced)[0] is False
    performance = life._selected_row(_row("LightGBM_MKT0", decision="FAIL"), _stamp(raw))
    assert registry._offline_oof_full_fit_structure(_with_metadata_path(performance)) is True


def test_a_cpcv_fail_without_the_evidence_it_came_from_stays_failed(receipts):
    raw = receipts[COHORT] = _receipt()
    row = _row("LightGBM_MKT0", decision="FAIL")
    offline = json.loads(row["offline_evidence_json"])
    offline["registration"].pop("model_cpcv")
    out = life._selected_row({**row, "offline_evidence_json": json.dumps(offline)}, _stamp(raw))
    assert out["state"] == "offline_failed" and json.loads(out["offline_gate_failed_gates"]) == ["model_cpcv_failed"]
