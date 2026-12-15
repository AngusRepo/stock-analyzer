"""Unit & integration tests for full-fit outbox & terminal payload verification."""
from __future__ import annotations

import copy
import json
from pathlib import Path

import pytest

from scripts.r33_colab.verify_publish.common import EXECUTION_RECEIPT_SCHEMA, VerificationError
from scripts.r33_colab.verify_publish.full_fit_verifier import verify_full_fit_outbox

from .conftest import (
    ALT_PRODUCER_SHA,
    PRODUCER_SHA,
    RUNTIME_COLAB,
    RUNTIME_MODAL,
    build_full_fit_outbox_fixture,
    make_exec_meta,
    refresh_vm_sha_for_path,
)


def _run_verify(fx: dict, **overrides):
    kwargs = dict(
        outbox_dir=fx["outbox_dir"],
        terminal_rel_path=fx["terminal_rel_path"],
        full_fit_request=fx["full_fit_request"],
        vm_sha256_manifest=fx["vm_manifest"],
        execution_meta=make_exec_meta(fx["runtime"]),
        code_tar_commit_sha=fx["producer_sha"],
        expected_producer_runtime=fx["runtime"],
        release_models=fx["release_models"],
    )
    kwargs.update(overrides)
    return verify_full_fit_outbox(**kwargs)


def test_full_fit_verifier_happy_path_and_execution_receipt(tmp_path: Path):
    fx = build_full_fit_outbox_fixture(tmp_path)
    receipt_path = tmp_path / "out" / "execution_receipt.json"

    verified = _run_verify(fx, receipt_output_path=receipt_path)

    assert verified.run_id == fx["full_fit_request"]["run_id"]
    assert verified.cohort_id == fx["full_fit_request"]["cohort_id"]
    assert verified.manifest_checksum == fx["full_fit_request"]["manifest_checksum"]
    assert verified.producer_runtime == RUNTIME_COLAB
    assert verified.producer_source_sha == PRODUCER_SHA
    assert verified.release_models == fx["release_models"]

    receipt = json.loads(receipt_path.read_text(encoding="utf-8"))
    assert receipt["schema_version"] == EXECUTION_RECEIPT_SCHEMA
    assert receipt["run_mode"] == "full_fit"
    assert receipt["verification_summary"]["artifacts_missing_pit_binding"] == []
    assert receipt["verification_summary"]["canonical_terminal_serialization"] is True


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
        # Deliberately put 'status' before 'candidate_type' to violate sort_keys=True.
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


@pytest.mark.parametrize("field", ["run_id", "cohort_id", "manifest_checksum"])
def test_full_fit_rejects_terminal_identity_mismatch(tmp_path: Path, field: str):
    fx = build_full_fit_outbox_fixture(tmp_path)
    payload = copy.deepcopy(fx["terminal_payload"])
    if field == "run_id":
        payload["run_id"] = "universal-wrong-run"
    elif field == "cohort_id":
        payload["oof_lifecycle_resume"]["cohort_id"] = "wrong-cohort"
    elif field == "manifest_checksum":
        payload["oof_lifecycle_resume"]["source_manifest_checksum"] = "0" * 64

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
