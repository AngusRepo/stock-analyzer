"""Unit & integration tests for full-fit outbox & terminal payload verification."""
from __future__ import annotations

import copy
import json
from pathlib import Path

import pytest

from scripts.r33_colab.verify_publish.common import (
    EXECUTION_RECEIPT_REQUIRED_FIELDS,
    EXECUTION_RECEIPT_SCHEMA,
    VerificationError,
    compute_request_sha256,
    serialize_execution_receipt,
    sha256_bytes,
)
from scripts.r33_colab.verify_publish.full_fit_verifier import verify_full_fit_outbox

from .conftest import (
    ALT_PRODUCER_SHA,
    PRODUCER_SHA,
    RUNTIME_COLAB,
    RUNTIME_MODAL,
    build_full_fit_outbox_fixture,
    make_exec_meta,
    make_valid_nf_zip_transitional_bytes,
    make_valid_pt_bytes,
    refresh_vm_sha_for_path,
)


def _run_verify(fx: dict, **overrides):
    kwargs = dict(
        outbox_dir=fx["outbox_dir"],
        terminal_rel_path=fx["terminal_rel_path"],
        full_fit_request=fx["full_fit_request"],
        expected_request_sha256=fx["full_fit_request_sha256"],
        vm_sha256_manifest=fx["vm_manifest"],
        execution_meta=make_exec_meta(fx["runtime"]),
        code_tar_commit_sha=fx["producer_sha"],
        expected_producer_runtime=fx["runtime"],
        release_models=fx["release_models"],
    )
    kwargs.update(overrides)
    return verify_full_fit_outbox(**kwargs)


def test_full_fit_verifier_happy_path_and_deterministic_execution_receipt(tmp_path: Path):
    fx = build_full_fit_outbox_fixture(tmp_path)
    receipt_path_1 = tmp_path / "out1" / "execution_receipt.json"
    receipt_path_2 = tmp_path / "out2" / "execution_receipt.json"

    verified_1 = _run_verify(fx, receipt_output_path=receipt_path_1)
    verified_2 = _run_verify(fx, receipt_output_path=receipt_path_2)

    assert verified_1.run_id == fx["full_fit_request"]["run_id"]
    assert verified_1.cohort_id == fx["full_fit_request"]["cohort_id"]
    assert verified_1.knowledge_cutoff_date == fx["cutoff_date"]
    assert verified_1.request_sha256 == fx["full_fit_request_sha256"]
    assert verified_1.execution_receipt_rel_path == (
        f"walk_forward/oof_cohorts/{fx['cohort_id']}/full_fit/"
        f"{fx['cutoff_date']}.{fx['run_id']}.execution_receipt.json"
    )
    assert verified_1.manifest_checksum == fx["full_fit_request"]["manifest_checksum"]
    assert verified_1.producer_runtime == RUNTIME_COLAB
    assert verified_1.producer_source_sha == PRODUCER_SHA
    assert verified_1.release_models == fx["release_models"]

    # B1: deterministic receipt bytes across independent verify runs.
    raw_1 = receipt_path_1.read_bytes()
    raw_2 = receipt_path_2.read_bytes()
    assert raw_1 == raw_2
    assert raw_1 == serialize_execution_receipt(verified_1.execution_receipt)

    receipt = json.loads(raw_1.decode("utf-8"))
    assert "verified_at" not in receipt
    assert receipt["schema_version"] == EXECUTION_RECEIPT_SCHEMA
    assert receipt["run_mode"] == "full_fit"
    assert receipt["request_sha256"] == fx["full_fit_request_sha256"]
    for req_field in EXECUTION_RECEIPT_REQUIRED_FIELDS:
        assert isinstance(receipt.get(req_field), str) and receipt[req_field].strip()
    assert receipt["verification_summary"]["artifacts_missing_pit_binding"] == []
    assert receipt["verification_summary"]["canonical_terminal_serialization"] is True


# B2: Strict upload path whitelist + unreferenced stray file rejection
def test_full_fit_rejects_stray_file_outside_allowed_prefix_even_with_valid_vm_sha(tmp_path: Path):
    fx = build_full_fit_outbox_fixture(tmp_path)
    stray_rel = "universal/serving/stray_pointer.json"
    stray_bytes = b'{"serving":"hijacked"}'
    stray_path = fx["outbox_dir"] / stray_rel
    stray_path.parent.mkdir(parents=True, exist_ok=True)
    stray_path.write_bytes(stray_bytes)
    fx["vm_manifest"]["files"][stray_rel] = {
        "sha256": sha256_bytes(stray_bytes),
        "producer_runtime": fx["runtime"],
    }

    with pytest.raises(VerificationError) as exc_info:
        _run_verify(fx)
    assert exc_info.value.code == "outbox_path_outside_allowed_prefix"


def test_full_fit_rejects_unreferenced_stray_file_inside_allowed_prefix(tmp_path: Path):
    fx = build_full_fit_outbox_fixture(tmp_path)
    stray_rel = f"walk_forward/oof_cohorts/{fx['cohort_id']}/full_fit/stray.json"
    stray_bytes = b'{"rogue": 1}'
    stray_path = fx["outbox_dir"] / stray_rel
    stray_path.parent.mkdir(parents=True, exist_ok=True)
    stray_path.write_bytes(stray_bytes)
    fx["vm_manifest"]["files"][stray_rel] = {
        "sha256": sha256_bytes(stray_bytes),
        "producer_runtime": fx["runtime"],
    }

    with pytest.raises(VerificationError) as exc_info:
        _run_verify(fx)
    assert exc_info.value.code == "outbox_unreferenced_file"


# B4: Authorized request & request_sha256 binding
def test_full_fit_rejects_missing_or_mismatched_request_sha256(tmp_path: Path):
    fx = build_full_fit_outbox_fixture(tmp_path)
    with pytest.raises(VerificationError) as exc_missing:
        _run_verify(fx, expected_request_sha256="")
    assert exc_missing.value.code == "expected_request_sha256_missing"

    with pytest.raises(VerificationError) as exc_wrong:
        _run_verify(fx, expected_request_sha256="0" * 64)
    assert exc_wrong.value.code == "request_sha256_mismatch"

    tampered_req = copy.deepcopy(fx["full_fit_request"])
    tampered_req["request_sha256"] = "0" * 64
    with pytest.raises(VerificationError) as exc_embedded:
        _run_verify(fx, full_fit_request=tampered_req)
    assert exc_embedded.value.code == "request_embedded_sha256_mismatch"


# M2: Canonical terminal path check
def test_full_fit_rejects_noncanonical_terminal_path(tmp_path: Path):
    fx = build_full_fit_outbox_fixture(tmp_path)
    with pytest.raises(VerificationError) as exc_info:
        _run_verify(
            fx,
            terminal_rel_path=f"walk_forward/oof_cohorts/{fx['cohort_id']}/full_fit/wrong.terminal.json",
        )
    assert exc_info.value.code == "full_fit_terminal_path_noncanonical"


# Negative case #1 (full-fit): tampered artifact sha
def test_full_fit_rejects_tampered_artifact_sha(tmp_path: Path):
    fx = build_full_fit_outbox_fixture(tmp_path)
    art_rel = fx["terminal_payload"]["stages"]["train"]["artifact_registrations"]["LightGBM"]["artifact_path"]
    (fx["outbox_dir"] / art_rel).write_bytes(b"corrupted-weights")

    with pytest.raises(VerificationError) as exc_info:
        _run_verify(fx)
    assert exc_info.value.code == "outbox_sha256_mismatch"


# Negative case #4 (full-fit): mixed producer_runtime
def test_full_fit_rejects_mixed_producer_runtime(tmp_path: Path):
    fx = build_full_fit_outbox_fixture(tmp_path)
    meta_rel = fx["terminal_payload"]["stages"]["train"]["artifact_registrations"]["LightGBM"]["metadata_path"]
    fx["vm_manifest"]["files"][meta_rel]["producer_runtime"] = RUNTIME_MODAL

    with pytest.raises(VerificationError) as exc_info:
        _run_verify(fx)
    assert exc_info.value.code == "mixed_producer_runtime"


# Negative case #7: missing PIT binding field (caught by REAL artifacts_missing_pit_binding)
@pytest.mark.parametrize(
    "mutation",
    ["drop_sha", "cert_false", "wrong_contract_version"],
)
def test_full_fit_rejects_missing_or_invalid_pit_binding(tmp_path: Path, mutation: str):
    fx = build_full_fit_outbox_fixture(tmp_path)
    payload = copy.deepcopy(fx["terminal_payload"])
    tabm_rec = payload["stages"]["artifact_lifecycle"]["results"]["TabM"]
    meta_rel = tabm_rec["metadata_path"]
    meta = copy.deepcopy(tabm_rec["metadata"])

    if mutation == "drop_sha":
        meta["deployment_fit"]["input_scope"].pop("pit_certification_sha256")
    elif mutation == "cert_false":
        meta["deployment_fit"]["input_scope"]["point_in_time_vintage_certified"] = False
    elif mutation == "wrong_contract_version":
        meta["deployment_fit"]["input_scope"]["pit_contract_version"] = "pit-vintage-contract-OLD"

    tabm_rec["metadata"] = meta
    (fx["outbox_dir"] / meta_rel).write_bytes(json.dumps(meta, sort_keys=True, indent=2).encode("utf-8"))
    refresh_vm_sha_for_path(fx["outbox_dir"], fx["vm_manifest"], meta_rel)

    term_rel = fx["terminal_rel_path"]
    (fx["outbox_dir"] / term_rel).write_bytes(json.dumps(payload, sort_keys=True).encode("utf-8"))
    refresh_vm_sha_for_path(fx["outbox_dir"], fx["vm_manifest"], term_rel)

    with pytest.raises(VerificationError) as exc_info:
        _run_verify(fx)
    assert exc_info.value.code == "full_fit_pit_binding_missing"
    assert exc_info.value.details["missing_models"] == ["TabM"]


# Negative case #8: non-canonical terminal serialization (NOT json.dumps(payload, sort_keys=True))
@pytest.mark.parametrize(
    "mode",
    ["pretty_indent", "compact_separators", "trailing_newline", "unsorted_keys"],
)
def test_full_fit_rejects_noncanonical_terminal_serialization(tmp_path: Path, mode: str):
    fx = build_full_fit_outbox_fixture(tmp_path)
    payload = fx["terminal_payload"]
    term_rel = fx["terminal_rel_path"]

    if mode == "pretty_indent":
        raw = json.dumps(payload, sort_keys=True, indent=2)
    elif mode == "compact_separators":
        raw = json.dumps(payload, sort_keys=True, separators=(",", ":"))
    elif mode == "trailing_newline":
        raw = json.dumps(payload, sort_keys=True) + "\n"
    elif mode == "unsorted_keys":
        unsorted = {"status": payload["status"], **{k: v for k, v in payload.items() if k != "status"}}
        raw = json.dumps(unsorted, sort_keys=False)
    else:
        raise AssertionError(mode)

    (fx["outbox_dir"] / term_rel).write_bytes(raw.encode("utf-8"))
    refresh_vm_sha_for_path(fx["outbox_dir"], fx["vm_manifest"], term_rel)

    with pytest.raises(VerificationError) as exc_info:
        _run_verify(fx)
    assert exc_info.value.code == "full_fit_terminal_serialization_noncanonical"


def test_full_fit_rejects_artifact_model_set_mismatch(tmp_path: Path):
    fx = build_full_fit_outbox_fixture(tmp_path)
    payload = copy.deepcopy(fx["terminal_payload"])
    payload["stages"]["train"]["artifact_registrations"].pop("ExtraTrees_MKT9")
    term_rel = fx["terminal_rel_path"]
    (fx["outbox_dir"] / term_rel).write_bytes(json.dumps(payload, sort_keys=True).encode("utf-8"))
    refresh_vm_sha_for_path(fx["outbox_dir"], fx["vm_manifest"], term_rel)

    with pytest.raises(VerificationError) as exc_info:
        _run_verify(fx)
    assert exc_info.value.code == "full_fit_artifact_model_set_mismatch"


@pytest.mark.parametrize("field", ["run_id", "cohort_id", "manifest_checksum", "cutoff"])
def test_full_fit_rejects_terminal_identity_mismatch(tmp_path: Path, field: str):
    fx = build_full_fit_outbox_fixture(tmp_path)
    payload = copy.deepcopy(fx["terminal_payload"])
    if field == "run_id":
        payload["run_id"] = "universal-wrong-run"
    elif field == "cohort_id":
        payload["oof_lifecycle_resume"]["cohort_id"] = "wrong-cohort"
    elif field == "manifest_checksum":
        payload["oof_lifecycle_resume"]["source_manifest_checksum"] = "0" * 64
    elif field == "cutoff":
        payload["oof_lifecycle_resume"]["knowledge_cutoff_date"] = "2026-12-01"

    term_rel = fx["terminal_rel_path"]
    (fx["outbox_dir"] / term_rel).write_bytes(json.dumps(payload, sort_keys=True).encode("utf-8"))
    refresh_vm_sha_for_path(fx["outbox_dir"], fx["vm_manifest"], term_rel)

    with pytest.raises(VerificationError) as exc_info:
        _run_verify(fx)
    assert field in exc_info.value.code


def test_full_fit_rejects_wrong_code_tar_producer_sha(tmp_path: Path):
    fx = build_full_fit_outbox_fixture(tmp_path)
    with pytest.raises(VerificationError) as exc_info:
        _run_verify(fx, code_tar_commit_sha=ALT_PRODUCER_SHA)
    assert exc_info.value.code == "full_fit_producer_sha_mismatch"


def test_full_fit_rejects_tampered_release_attestation_via_real_validator(tmp_path: Path):
    fx = build_full_fit_outbox_fixture(tmp_path)
    payload = copy.deepcopy(fx["terminal_payload"])
    lgbm_rec = payload["stages"]["train"]["artifact_registrations"]["LightGBM"]
    meta_rel = lgbm_rec["metadata_path"]
    meta = copy.deepcopy(lgbm_rec["metadata"])
    meta["model_training_config_attestation"]["attestation_checksum"] = "0" * 64
    lgbm_rec["metadata"] = meta

    (fx["outbox_dir"] / meta_rel).write_bytes(json.dumps(meta, sort_keys=True, indent=2).encode("utf-8"))
    refresh_vm_sha_for_path(fx["outbox_dir"], fx["vm_manifest"], meta_rel)
    term_rel = fx["terminal_rel_path"]
    (fx["outbox_dir"] / term_rel).write_bytes(json.dumps(payload, sort_keys=True).encode("utf-8"))
    refresh_vm_sha_for_path(fx["outbox_dir"], fx["vm_manifest"], term_rel)

    with pytest.raises(VerificationError) as exc_info:
        _run_verify(fx)
    assert exc_info.value.code == "full_fit_release_receipts_invalid"


# F2 (CR r2): `promotion_eligible_models` allows proper subset of S; rejects any model outside S!
def test_full_fit_f2_promotion_eligible_models_proper_subset_passes_and_superset_rejected(tmp_path: Path):
    fx = build_full_fit_outbox_fixture(tmp_path)

    # 1. Proper subset of S (e.g. only 2 of 5 models had decision == "PASS") -> PASSES!
    req_subset = copy.deepcopy(fx["full_fit_request"])
    req_subset["promotion_eligible_models"] = ["LightGBM", "TabM"]
    req_subset.pop("request_sha256", None)
    sha_subset = compute_request_sha256(req_subset)
    req_subset["request_sha256"] = sha_subset

    verified = _run_verify(fx, full_fit_request=req_subset, expected_request_sha256=sha_subset)
    assert verified.release_models == fx["release_models"]

    # 2. Empty `promotion_eligible_models: []` -> PASSES!
    req_empty = copy.deepcopy(fx["full_fit_request"])
    req_empty["promotion_eligible_models"] = []
    req_empty.pop("request_sha256", None)
    sha_empty = compute_request_sha256(req_empty)
    req_empty["request_sha256"] = sha_empty
    verified_empty = _run_verify(fx, full_fit_request=req_empty, expected_request_sha256=sha_empty)
    assert verified_empty.release_models == fx["release_models"]

    # 3. Contains a model outside S ("GNN" is not in default 5-model S) -> REJECTED!
    req_extra = copy.deepcopy(fx["full_fit_request"])
    req_extra["promotion_eligible_models"] = ["LightGBM", "GNN"]
    req_extra.pop("request_sha256", None)
    sha_extra = compute_request_sha256(req_extra)
    req_extra["request_sha256"] = sha_extra

    with pytest.raises(VerificationError) as exc_extra:
        _run_verify(fx, full_fit_request=req_extra, expected_request_sha256=sha_extra)
    assert exc_extra.value.code == "full_fit_release_models_mismatch"
    assert exc_extra.value.details["extra_models"] == ["GNN"]


# M7 end-to-end: full-fit verifier allows LightGBM .txt + ExtraTrees .npz + TabM .pt + PatchTST/iTransformer .zip
def test_full_fit_m7_accepts_all_c13_tier3_and_nf_formats(tmp_path: Path):
    fx = build_full_fit_outbox_fixture(
        tmp_path,
        release_models=("LightGBM", "ExtraTrees", "TabM", "PatchTST", "iTransformer", "ExtraTrees_MKT9"),
    )
    verified = _run_verify(fx)
    assert set(verified.release_models) == {
        "LightGBM", "ExtraTrees", "TabM", "PatchTST", "iTransformer", "ExtraTrees_MKT9",
    }
    exts = {Path(p).suffix for p in verified.file_sha256_map}
    assert {".txt", ".npz", ".pt", ".zip", ".json"}.issubset(exts)


# M7 end-to-end negative: .joblib / poisoned .pt / poisoned .zip rejected fail-closed!
def test_full_fit_m7_rejects_joblib_and_poisoned_pt_and_poisoned_nf_zip(tmp_path: Path):
    # 1. LightGBM .joblib -> rejected with artifact_forbidden_extension!
    fx_jb = build_full_fit_outbox_fixture(tmp_path / "joblib_case")
    payload = copy.deepcopy(fx_jb["terminal_payload"])
    lgbm_rec = payload["stages"]["train"]["artifact_registrations"]["LightGBM"]
    old_art_rel = lgbm_rec["artifact_path"]
    new_art_rel = old_art_rel.rsplit(".", 1)[0] + ".joblib"
    (fx_jb["outbox_dir"] / old_art_rel).unlink()
    fx_jb["vm_manifest"]["files"].pop(old_art_rel)
    jb_bytes = b"fake-joblib-pickle"
    (fx_jb["outbox_dir"] / new_art_rel).write_bytes(jb_bytes)
    jb_sha = sha256_bytes(jb_bytes)
    fx_jb["vm_manifest"]["files"][new_art_rel] = {"sha256": jb_sha, "producer_runtime": fx_jb["runtime"]}

    meta = copy.deepcopy(lgbm_rec["metadata"])
    meta["artifact_path"] = new_art_rel
    meta["checksum"] = jb_sha
    lgbm_rec["gcs_path"] = new_art_rel
    lgbm_rec["artifact_path"] = new_art_rel
    lgbm_rec["checksum"] = jb_sha
    lgbm_rec["metadata"] = meta
    (fx_jb["outbox_dir"] / lgbm_rec["metadata_path"]).write_bytes(json.dumps(meta, sort_keys=True, indent=2).encode("utf-8"))
    refresh_vm_sha_for_path(fx_jb["outbox_dir"], fx_jb["vm_manifest"], lgbm_rec["metadata_path"])
    (fx_jb["outbox_dir"] / fx_jb["terminal_rel_path"]).write_bytes(json.dumps(payload, sort_keys=True).encode("utf-8"))
    refresh_vm_sha_for_path(fx_jb["outbox_dir"], fx_jb["vm_manifest"], fx_jb["terminal_rel_path"])

    with pytest.raises(VerificationError) as exc_jb:
        _run_verify(fx_jb)
    assert exc_jb.value.code == "artifact_forbidden_extension"

    # 2. Poisoned TabM .pt containing os.system -> rejected!
    fx_pt = build_full_fit_outbox_fixture(tmp_path / "pt_poison_case")
    payload_pt = copy.deepcopy(fx_pt["terminal_payload"])
    tabm_rec = payload_pt["stages"]["artifact_lifecycle"]["results"]["TabM"]
    poison_pt_bytes = make_valid_pt_bytes(protocol=4, extra_globals=(("os", "system"),))
    (fx_pt["outbox_dir"] / tabm_rec["artifact_path"]).write_bytes(poison_pt_bytes)
    pt_sha = sha256_bytes(poison_pt_bytes)
    fx_pt["vm_manifest"]["files"][tabm_rec["artifact_path"]]["sha256"] = pt_sha
    tabm_rec["checksum"] = pt_sha
    tabm_rec["metadata"]["checksum"] = pt_sha
    (fx_pt["outbox_dir"] / tabm_rec["metadata_path"]).write_bytes(
        json.dumps(tabm_rec["metadata"], sort_keys=True, indent=2).encode("utf-8")
    )
    refresh_vm_sha_for_path(fx_pt["outbox_dir"], fx_pt["vm_manifest"], tabm_rec["metadata_path"])
    (fx_pt["outbox_dir"] / fx_pt["terminal_rel_path"]).write_bytes(json.dumps(payload_pt, sort_keys=True).encode("utf-8"))
    refresh_vm_sha_for_path(fx_pt["outbox_dir"], fx_pt["vm_manifest"], fx_pt["terminal_rel_path"])

    with pytest.raises(VerificationError) as exc_pt:
        _run_verify(fx_pt)
    assert exc_pt.value.code == "artifact_pt_forbidden_pickle_global"

    # 3. Legacy/transitional PatchTST .zip (.pkl + .ckpt) -> rejected by F1 nf-safetensors-v1 gate!
    fx_nf = build_full_fit_outbox_fixture(
        tmp_path / "nf_poison_case",
        release_models=("LightGBM", "PatchTST"),
    )
    payload_nf = copy.deepcopy(fx_nf["terminal_payload"])
    nf_rec = payload_nf["stages"]["train"]["artifact_registrations"]["PatchTST"]
    poison_nf_bytes = make_valid_nf_zip_transitional_bytes(
        "PatchTST",
        ckpt_extra_globals=(("builtins", "eval"),),
    )
    (fx_nf["outbox_dir"] / nf_rec["artifact_path"]).write_bytes(poison_nf_bytes)
    nf_sha = sha256_bytes(poison_nf_bytes)
    fx_nf["vm_manifest"]["files"][nf_rec["artifact_path"]]["sha256"] = nf_sha
    nf_rec["checksum"] = nf_sha
    nf_rec["metadata"]["checksum"] = nf_sha
    (fx_nf["outbox_dir"] / nf_rec["metadata_path"]).write_bytes(
        json.dumps(nf_rec["metadata"], sort_keys=True, indent=2).encode("utf-8")
    )
    refresh_vm_sha_for_path(fx_nf["outbox_dir"], fx_nf["vm_manifest"], nf_rec["metadata_path"])
    (fx_nf["outbox_dir"] / fx_nf["terminal_rel_path"]).write_bytes(json.dumps(payload_nf, sort_keys=True).encode("utf-8"))
    refresh_vm_sha_for_path(fx_nf["outbox_dir"], fx_nf["vm_manifest"], fx_nf["terminal_rel_path"])

    with pytest.raises(VerificationError) as exc_nf:
        _run_verify(fx_nf)
    assert exc_nf.value.code == "artifact_nf_zip_disallowed_member"


# S3 (CR r2): non-colab uniform producer_runtime is rejected in full-fit verifier too!
def test_full_fit_s3_rejects_non_colab_producer_runtime(tmp_path: Path):
    fx = build_full_fit_outbox_fixture(tmp_path, runtime=RUNTIME_MODAL)
    with pytest.raises(VerificationError) as exc_info:
        _run_verify(fx)
    assert exc_info.value.code == "non_colab_producer_runtime"
