"""Unit & integration tests for OOF outbox verification (real repo validators, 0 network)."""
from __future__ import annotations

import copy
import hashlib
import json
from pathlib import Path

import pytest

from scripts.r33_colab.verify_publish.common import (
    CANONICAL_COLAB_PRODUCER,
    EXECUTION_RECEIPT_REQUIRED_FIELDS,
    EXECUTION_RECEIPT_SCHEMA,
    LocalOutboxBucket,
    VerificationError,
    compute_oof_manifest_checksum,
    compute_request_sha256,
    serialize_execution_receipt,
    sha256_bytes,
)
from scripts.r33_colab.verify_publish.oof_verifier import verify_oof_outbox

from .conftest import (
    ALT_PRODUCER_SHA,
    PRODUCER_SHA,
    RUNTIME_COLAB,
    RUNTIME_MODAL,
    build_oof_outbox_fixture,
    make_exec_meta,
    make_npz_bytes,
    resign_oof_manifest,
)


def _run_verify(fx: dict, **overrides):
    kwargs = dict(
        outbox_dir=fx["outbox_dir"],
        oof_request=fx["oof_request"],
        expected_request_sha256=fx["oof_request_sha256"],
        manifest_rel_path=fx["manifest_rel_path"],
        vm_sha256_manifest=fx["vm_manifest"],
        code_tar_commit_sha=fx["producer_sha"],
        execution_meta=make_exec_meta(fx["runtime"]),
        expected_producer_source_sha=fx["producer_sha"],
        expected_producer_runtime=fx["runtime"],
        expected_fold_count=3,
        expected_rows_per_family=fx["rows_per_fold"] * 3,
        staged_inputs_dir=fx["staged_dir"],
    )
    kwargs.update(overrides)
    return verify_oof_outbox(**kwargs)


def test_oof_verifier_happy_path_and_deterministic_execution_receipt(tmp_path: Path):
    fx = build_oof_outbox_fixture(tmp_path)
    receipt_path_1 = tmp_path / "out1" / "execution_receipt.json"
    receipt_path_2 = tmp_path / "out2" / "execution_receipt.json"

    verified_1 = _run_verify(fx, receipt_output_path=receipt_path_1)
    verified_2 = _run_verify(fx, receipt_output_path=receipt_path_2)

    assert verified_1.cohort_id == fx["cohort_id"]
    assert verified_1.request_sha256 == fx["oof_request_sha256"]
    assert verified_1.execution_receipt_rel_path == f"walk_forward/oof_cohorts/{fx['cohort_id']}/execution_receipt.json"
    assert verified_1.producer_source_sha == PRODUCER_SHA
    assert verified_1.producer_runtime == RUNTIME_COLAB
    from services.alpha_model_roster import R33_MODELS

    assert verified_1.window_ids == (0, 1, 2)
    assert len(verified_1.family_models) == len(R33_MODELS)
    assert set(verified_1.challenger_models) == {"ExtraTrees_MKT9", "LightGBM_NOETF"}
    assert all(count == fx["rows_per_fold"] * 3 for count in verified_1.rows_per_family.values())
    # LightGBM_NOETF excludes ETF symbol 0050 (3 of 4 symbols per date * 2 dates * 3 folds = 18 rows).
    assert verified_1.rows_per_challenger["ExtraTrees_MKT9"] == fx["rows_per_fold"] * 3
    assert verified_1.rows_per_challenger["LightGBM_NOETF"] == 18

    # B1: Two fresh verifications MUST produce byte-identical deterministic execution_receipt.json (no wall-clock fields).
    assert receipt_path_1.is_file() and receipt_path_2.is_file()
    raw_1 = receipt_path_1.read_bytes()
    raw_2 = receipt_path_2.read_bytes()
    assert raw_1 == raw_2
    assert raw_1 == serialize_execution_receipt(verified_1.execution_receipt)

    receipt = json.loads(raw_1.decode("utf-8"))
    assert "verified_at" not in receipt
    assert receipt["schema_version"] == EXECUTION_RECEIPT_SCHEMA
    assert receipt["run_mode"] == "oof"
    assert receipt["request_sha256"] == fx["oof_request_sha256"]
    for req_field in EXECUTION_RECEIPT_REQUIRED_FIELDS:
        assert isinstance(receipt.get(req_field), str) and receipt[req_field].strip()
    assert receipt["producer_runtime"] == RUNTIME_COLAB
    assert receipt["lock_sha256"] == "1" * 64
    assert receipt["code_tar_sha256"] == "2" * 64
    assert receipt["shim_sha256"] == "3" * 64
    assert receipt["cu_delta"] == 12.25
    assert receipt["elapsed_s"] == 1234.5
    assert receipt["file_sha256_map"] == verified_1.file_sha256_map
    assert receipt["verification_summary"]["challengers_cancelled"] == 0
    assert receipt["verification_summary"]["four_way_sha_verified"] is True


# Negative case #1: tampered file sha
def test_oof_rejects_tampered_file_sha(tmp_path: Path):
    fx = build_oof_outbox_fixture(tmp_path)
    target_rel = fx["manifest"]["windows"][0]["model_metrics"]["LightGBM"]["oof_artifact"]
    target_file = fx["outbox_dir"] / target_rel
    target_file.write_bytes(target_file.read_bytes() + b"\x00")

    with pytest.raises(VerificationError) as exc_info:
        _run_verify(fx)
    assert exc_info.value.code == "outbox_sha256_mismatch"


def test_oof_rejects_extra_unattested_outbox_file(tmp_path: Path):
    fx = build_oof_outbox_fixture(tmp_path)
    (fx["outbox_dir"] / "rogue.bin").write_bytes(b"rogue")

    with pytest.raises(VerificationError) as exc_info:
        _run_verify(fx)
    assert exc_info.value.code == "outbox_unexpected_files"


# B2: Strict upload path whitelist + unreferenced stray file rejection
def test_oof_rejects_stray_file_outside_allowed_prefix_even_with_valid_vm_sha(tmp_path: Path):
    fx = build_oof_outbox_fixture(tmp_path)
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


def test_oof_rejects_unreferenced_stray_file_inside_cohort_prefix(tmp_path: Path):
    fx = build_oof_outbox_fixture(tmp_path)
    stray_rel = f"walk_forward/oof_cohorts/{fx['cohort_id']}/stray_unreferenced.json"
    stray_bytes = b'{"extra": true}'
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
def test_oof_request_sha256_matches_c4_canonical_rule(tmp_path: Path):
    fx = build_oof_outbox_fixture(tmp_path)
    req = fx["oof_request"]
    unsigned = {k: v for k, v in req.items() if k != "request_sha256"}
    c4_sha = hashlib.sha256(json.dumps(unsigned, sort_keys=True, allow_nan=False).encode("utf-8")).hexdigest()
    assert compute_request_sha256(req) == c4_sha
    assert req["request_sha256"] == c4_sha


def test_oof_rejects_missing_or_mismatched_expected_request_sha256(tmp_path: Path):
    fx = build_oof_outbox_fixture(tmp_path)
    with pytest.raises(VerificationError) as exc_missing:
        _run_verify(fx, expected_request_sha256="")
    assert exc_missing.value.code == "expected_request_sha256_missing"

    with pytest.raises(VerificationError) as exc_wrong:
        _run_verify(fx, expected_request_sha256="0" * 64)
    assert exc_wrong.value.code == "request_sha256_mismatch"

    tampered_req = copy.deepcopy(fx["oof_request"])
    tampered_req["request_sha256"] = "0" * 64
    with pytest.raises(VerificationError) as exc_embedded:
        _run_verify(fx, oof_request=tampered_req)
    assert exc_embedded.value.code == "request_embedded_sha256_mismatch"


@pytest.mark.parametrize("field", ["cohort_id", "models", "challenger_models", "window_bounds", "prep_gcs_prefix"])
def test_oof_rejects_manifest_mismatch_against_authorized_request(tmp_path: Path, field: str):
    fx = build_oof_outbox_fixture(tmp_path)
    req = copy.deepcopy(fx["oof_request"])
    if field == "cohort_id":
        req["cohort_id"] = "active8-oof-r33-other-cohort"
        # Pass manifest_rel_path=None so cohort mismatch or missing manifest fails closed.
    elif field == "models":
        req["models"] = list(req["models"][:-1])
    elif field == "challenger_models":
        req["challenger_models"] = ["ExtraTrees_MKT9"]
    elif field == "window_bounds":
        req["windows"][0]["test_end"] = "2026-07-09"
    elif field == "prep_gcs_prefix":
        manifest_m = copy.deepcopy(fx["manifest"])
        manifest_m["prep_gcs_prefix"] = "universal/prep/2099-01-01"
        resign_oof_manifest(fx, manifest_m)

    req.pop("request_sha256", None)
    new_sha = compute_request_sha256(req)
    req["request_sha256"] = new_sha

    with pytest.raises(VerificationError) as exc_info:
        _run_verify(fx, oof_request=req, expected_request_sha256=new_sha)
    if field == "cohort_id":
        assert exc_info.value.code == "oof_manifest_path_noncanonical"
    elif field == "models":
        assert exc_info.value.code == "oof_request_model_set_mismatch"
    elif field == "challenger_models":
        assert exc_info.value.code == "oof_request_challengers_mismatch"
    elif field == "window_bounds":
        assert exc_info.value.code == "oof_request_window_bounds_mismatch"
    elif field == "prep_gcs_prefix":
        assert exc_info.value.code == "oof_request_prep_prefix_mismatch"


# M1: Mandatory anchors — NO fail-open defaults!
def test_oof_rejects_missing_expected_producer_sha_anchor(tmp_path: Path):
    fx = build_oof_outbox_fixture(tmp_path)
    # No CLI arg, no request producer_source_sha, no staged_inputs_dir -> MUST fail-closed!
    with pytest.raises(VerificationError) as exc_info:
        _run_verify(fx, expected_producer_source_sha=None, staged_inputs_dir=None)
    assert exc_info.value.code == "oof_expected_producer_sha_missing"


def test_oof_derives_producer_sha_strictly_from_staged_prep_manifest(tmp_path: Path):
    fx = build_oof_outbox_fixture(tmp_path)
    # When staged_inputs_dir provides trusted prep/manifest.json, omitting explicit arg succeeds.
    verified = _run_verify(fx, expected_producer_source_sha=None)
    assert verified.producer_source_sha == fx["producer_sha"]

    # If explicit arg conflicts with staged prep/manifest.json -> fail-closed!
    with pytest.raises(VerificationError) as exc_info:
        _run_verify(fx, expected_producer_source_sha=ALT_PRODUCER_SHA)
    assert exc_info.value.code == "oof_expected_producer_sha_conflict"


def test_oof_rejects_missing_expected_rows_per_family_anchor(tmp_path: Path):
    fx = build_oof_outbox_fixture(tmp_path)
    with pytest.raises(VerificationError) as exc_info:
        _run_verify(fx, expected_rows_per_family=None)
    assert exc_info.value.code == "oof_expected_rows_per_family_missing"


# M2: Canonical manifest path check
def test_oof_rejects_noncanonical_manifest_path(tmp_path: Path):
    fx = build_oof_outbox_fixture(tmp_path)
    with pytest.raises(VerificationError) as exc_info:
        _run_verify(fx, manifest_rel_path=f"walk_forward/oof_cohorts/{fx['cohort_id']}/alt_manifest.json")
    assert exc_info.value.code == "oof_manifest_path_noncanonical"


# Negative case #2 (all 4 producer_source_sha sources!)
def test_oof_rejects_wrong_producer_sha_source1_prep(tmp_path: Path):
    fx = build_oof_outbox_fixture(tmp_path, producer_sha=PRODUCER_SHA)
    # Mutate staged prep manifest to match ALT_PRODUCER_SHA so conflict is between expected anchor and Colab's manifest prep_manifest.
    prep_rel = f"{fx['manifest']['prep_gcs_prefix']}/prep/manifest.json"
    staged_prep_path = fx["staged_dir"] / prep_rel
    staged_prep = json.loads(staged_prep_path.read_text(encoding="utf-8"))
    staged_prep["producer_source_sha"] = ALT_PRODUCER_SHA
    staged_prep_path.write_text(json.dumps(staged_prep, sort_keys=True), encoding="utf-8")

    with pytest.raises(VerificationError) as exc_info:
        _run_verify(fx, expected_producer_source_sha=ALT_PRODUCER_SHA)
    assert exc_info.value.code == "oof_prep_producer_sha_mismatch"


def test_oof_rejects_wrong_producer_sha_source2_window(tmp_path: Path):
    fx = build_oof_outbox_fixture(tmp_path)
    manifest = copy.deepcopy(fx["manifest"])
    manifest["windows"][1]["source_producer_source_sha"] = ALT_PRODUCER_SHA
    resign_oof_manifest(fx, manifest)

    with pytest.raises(VerificationError) as exc_info:
        _run_verify(fx)
    assert exc_info.value.code == "oof_window_producer_sha_mismatch"


def test_oof_rejects_missing_window_producer_sha(tmp_path: Path):
    fx = build_oof_outbox_fixture(tmp_path)
    manifest = copy.deepcopy(fx["manifest"])
    manifest["windows"][0].pop("source_producer_source_sha")
    resign_oof_manifest(fx, manifest)

    with pytest.raises(VerificationError) as exc_info:
        _run_verify(fx)
    assert exc_info.value.code == "oof_window_producer_sha_mismatch"


def test_oof_rejects_wrong_producer_sha_source3_family_npz(tmp_path: Path):
    from services.active8_oof_cohort_materializer import (
        FEATURE_IMPUTATION_SEMANTIC_VERSION,
        TARGET_SEMANTIC_VERSION,
    )
    from services.formal_feature_contract import FEATURE131_SEMANTIC

    fx = build_oof_outbox_fixture(tmp_path)
    manifest = copy.deepcopy(fx["manifest"])
    art_rel = manifest["windows"][0]["model_metrics"]["LightGBM"]["oof_artifact"]
    dates = ["2026-07-01"] * 4 + ["2026-07-02"] * 4
    syms = ["0050", "2330", "2317", "2454"] * 2
    bad_bytes = make_npz_bytes(
        cohort_id=fx["cohort_id"],
        fold_id="w0",
        model_name="LightGBM",
        dates=dates,
        symbols=syms,
        feature_semantic=FEATURE131_SEMANTIC,
        imputation_semantic=FEATURE_IMPUTATION_SEMANTIC_VERSION,
        target_semantic=TARGET_SEMANTIC_VERSION,
        producer_source_sha=ALT_PRODUCER_SHA,
        producer_runtime=fx["runtime"],
    )
    (fx["outbox_dir"] / art_rel).write_bytes(bad_bytes)
    bad_sha = sha256_bytes(bad_bytes)
    fx["vm_manifest"]["files"][art_rel]["sha256"] = bad_sha
    manifest["windows"][0]["model_metrics"]["LightGBM"]["artifact_checksum"] = bad_sha
    resign_oof_manifest(fx, manifest)

    with pytest.raises(VerificationError) as exc_info:
        _run_verify(fx)
    assert exc_info.value.code in {"oof_prediction_rows_failed", "oof_npz_producer_sha_mismatch"}


def test_oof_rejects_wrong_producer_sha_source3_challenger_npz(tmp_path: Path):
    from services.active8_oof_cohort_materializer import (
        FEATURE_IMPUTATION_SEMANTIC_VERSION,
        TARGET_SEMANTIC_VERSION,
    )
    from services.formal_feature_contract import FEATURE131_SEMANTIC

    fx = build_oof_outbox_fixture(tmp_path)
    manifest = copy.deepcopy(fx["manifest"])
    art_rel = manifest["windows"][0]["challenger_metrics"]["et_mkt9"]["oof_artifact"]
    dates = ["2026-07-01"] * 4 + ["2026-07-02"] * 4
    syms = ["0050", "2330", "2317", "2454"] * 2
    bad_bytes = make_npz_bytes(
        cohort_id=fx["cohort_id"],
        fold_id="w0",
        model_name="ExtraTrees_MKT9",
        dates=dates,
        symbols=syms,
        feature_semantic=FEATURE131_SEMANTIC,
        imputation_semantic=FEATURE_IMPUTATION_SEMANTIC_VERSION,
        target_semantic=TARGET_SEMANTIC_VERSION,
        producer_source_sha=ALT_PRODUCER_SHA,
        producer_runtime=fx["runtime"],
    )
    (fx["outbox_dir"] / art_rel).write_bytes(bad_bytes)
    bad_sha = sha256_bytes(bad_bytes)
    fx["vm_manifest"]["files"][art_rel]["sha256"] = bad_sha
    manifest["windows"][0]["challenger_metrics"]["et_mkt9"]["artifact_checksum"] = bad_sha
    resign_oof_manifest(fx, manifest)

    with pytest.raises(VerificationError) as exc_info:
        _run_verify(fx)
    assert exc_info.value.code == "oof_npz_producer_sha_mismatch"


def test_oof_rejects_wrong_producer_sha_source4_code_tar(tmp_path: Path):
    fx = build_oof_outbox_fixture(tmp_path)
    with pytest.raises(VerificationError) as exc_info:
        _run_verify(fx, code_tar_commit_sha=ALT_PRODUCER_SHA)
    assert exc_info.value.code == "oof_code_tar_producer_sha_mismatch"


# Negative case #3: missing fold
def test_oof_rejects_missing_fold(tmp_path: Path):
    fx = build_oof_outbox_fixture(tmp_path, window_ids=(0, 2))
    with pytest.raises(VerificationError) as exc_info:
        _run_verify(fx, expected_fold_count=3, expected_rows_per_family=fx["rows_per_fold"] * 2)
    assert exc_info.value.code == "oof_missing_fold"


def test_oof_rejects_non_contiguous_folds_even_without_expected_count(tmp_path: Path):
    fx = build_oof_outbox_fixture(tmp_path, window_ids=(0, 2))
    with pytest.raises(VerificationError) as exc_info:
        _run_verify(fx, expected_fold_count=None, expected_rows_per_family=fx["rows_per_fold"] * 2)
    assert exc_info.value.code == "oof_missing_fold"


# Negative case #4: mixed producer_runtime
def test_oof_rejects_mixed_producer_runtime_in_vm_manifest(tmp_path: Path):
    fx = build_oof_outbox_fixture(tmp_path)
    art_rel = fx["manifest"]["windows"][0]["model_metrics"]["TabM"]["oof_artifact"]
    fx["vm_manifest"]["files"][art_rel]["producer_runtime"] = RUNTIME_MODAL

    with pytest.raises(VerificationError) as exc_info:
        _run_verify(fx)
    assert exc_info.value.code == "mixed_producer_runtime"


def test_oof_rejects_mixed_producer_runtime_in_npz_metadata(tmp_path: Path):
    from services.active8_oof_cohort_materializer import (
        FEATURE_IMPUTATION_SEMANTIC_VERSION,
        TARGET_SEMANTIC_VERSION,
    )
    from services.formal_feature_contract import FEATURE131_SEMANTIC

    fx = build_oof_outbox_fixture(tmp_path)
    manifest = copy.deepcopy(fx["manifest"])
    art_rel = manifest["windows"][0]["model_metrics"]["GNN"]["oof_artifact"]
    dates = ["2026-07-01"] * 4 + ["2026-07-02"] * 4
    syms = ["0050", "2330", "2317", "2454"] * 2
    mixed_bytes = make_npz_bytes(
        cohort_id=fx["cohort_id"],
        fold_id="w0",
        model_name="GNN",
        dates=dates,
        symbols=syms,
        feature_semantic=FEATURE131_SEMANTIC,
        imputation_semantic=FEATURE_IMPUTATION_SEMANTIC_VERSION,
        target_semantic=TARGET_SEMANTIC_VERSION,
        producer_source_sha=fx["producer_sha"],
        producer_runtime=RUNTIME_MODAL,
    )
    (fx["outbox_dir"] / art_rel).write_bytes(mixed_bytes)
    sha = sha256_bytes(mixed_bytes)
    fx["vm_manifest"]["files"][art_rel]["sha256"] = sha
    manifest["windows"][0]["model_metrics"]["GNN"]["artifact_checksum"] = sha
    resign_oof_manifest(fx, manifest)

    with pytest.raises(VerificationError) as exc_info:
        _run_verify(fx)
    assert exc_info.value.code == "mixed_producer_runtime"


# Negative case #5: insufficient row coverage
def test_oof_rejects_insufficient_row_coverage_missing_row(tmp_path: Path):
    from services.active8_oof_cohort_materializer import (
        FEATURE_IMPUTATION_SEMANTIC_VERSION,
        TARGET_SEMANTIC_VERSION,
    )
    from services.formal_feature_contract import FEATURE131_SEMANTIC

    # Full-pool family (TabM) missing even 1 row MUST ALWAYS fail closed (Card #1066 Item 6).
    fx = build_oof_outbox_fixture(tmp_path)
    manifest = copy.deepcopy(fx["manifest"])
    art_rel = manifest["windows"][0]["model_metrics"]["TabM"]["oof_artifact"]
    dates = ["2026-07-01"] * 4 + ["2026-07-02"] * 3
    syms = ["0050", "2330", "2317", "2454", "0050", "2330", "2317"]
    short_bytes = make_npz_bytes(
        cohort_id=fx["cohort_id"],
        fold_id="w0",
        model_name="TabM",
        dates=dates,
        symbols=syms,
        feature_semantic=FEATURE131_SEMANTIC,
        imputation_semantic=FEATURE_IMPUTATION_SEMANTIC_VERSION,
        target_semantic=TARGET_SEMANTIC_VERSION,
        producer_source_sha=fx["producer_sha"],
        producer_runtime=fx["runtime"],
    )
    (fx["outbox_dir"] / art_rel).write_bytes(short_bytes)
    sha = sha256_bytes(short_bytes)
    fx["vm_manifest"]["files"][art_rel]["sha256"] = sha
    manifest["windows"][0]["model_metrics"]["TabM"]["artifact_checksum"] = sha
    resign_oof_manifest(fx, manifest)

    with pytest.raises(VerificationError) as exc_info:
        _run_verify(fx)
    assert exc_info.value.code == "oof_insufficient_row_coverage"


def test_oof_rejects_insufficient_declared_coverage(tmp_path: Path):
    # Full-pool family (TabM) declared coverage < 1.0 MUST fail closed.
    fx = build_oof_outbox_fixture(tmp_path / "full_pool")
    manifest = copy.deepcopy(fx["manifest"])
    manifest["windows"][0]["model_metrics"]["TabM"]["coverage"] = 0.98
    resign_oof_manifest(fx, manifest)

    with pytest.raises(VerificationError) as exc_info:
        _run_verify(fx)
    assert exc_info.value.code == "oof_insufficient_row_coverage"

    # Sequence family (PatchTST) below dynamic model_validation_policy min_coverage (0.80) MUST fail closed.
    fx_seq = build_oof_outbox_fixture(tmp_path / "seq_low")
    manifest_seq = copy.deepcopy(fx_seq["manifest"])
    manifest_seq["windows"][0]["model_metrics"]["PatchTST"]["coverage"] = 0.79
    resign_oof_manifest(fx_seq, manifest_seq)

    with pytest.raises(VerificationError) as exc_info_seq:
        _run_verify(fx_seq)
    assert exc_info_seq.value.code == "oof_insufficient_row_coverage"


# Negative case #6: cancelled challenger
@pytest.mark.parametrize(
    "status,reason",
    [
        ("skipped", "tail_cap"),
        ("unsupported", "market_challenger_budget_exceeded:running:tail_cap"),
    ],
)
def test_oof_rejects_cancelled_challenger(tmp_path: Path, status: str, reason: str):
    fx = build_oof_outbox_fixture(tmp_path)
    manifest = copy.deepcopy(fx["manifest"])
    manifest["windows"][2]["challenger_metrics"]["et_mkt9"] = {
        "status": status,
        "model": "ExtraTrees_MKT9",
        "reason": reason,
    }
    resign_oof_manifest(fx, manifest)

    with pytest.raises(VerificationError) as exc_info:
        _run_verify(fx)
    assert exc_info.value.code == "oof_challenger_cancelled"


def test_local_outbox_bucket_is_read_only_and_blocks_traversal(tmp_path: Path):
    bucket = LocalOutboxBucket(tmp_path)
    with pytest.raises(PermissionError):
        bucket.blob("a/b.json").upload_from_string("{}")
    with pytest.raises(VerificationError):
        bucket.blob("../escape.json")


def test_oof_rejects_train_label_known_max_leakage(tmp_path: Path):
    from services.active8_oof_cohort_materializer import (
        FEATURE_IMPUTATION_SEMANTIC_VERSION,
        TARGET_SEMANTIC_VERSION,
    )
    from services.formal_feature_contract import FEATURE131_SEMANTIC

    fx = build_oof_outbox_fixture(tmp_path)
    manifest = copy.deepcopy(fx["manifest"])
    art_rel = manifest["windows"][0]["model_metrics"]["ALSTM"]["oof_artifact"]
    dates = ["2026-07-01"] * 4 + ["2026-07-02"] * 4
    syms = ["0050", "2330", "2317", "2454"] * 2
    leak_bytes = make_npz_bytes(
        cohort_id=fx["cohort_id"],
        fold_id="w0",
        model_name="ALSTM",
        dates=dates,
        symbols=syms,
        feature_semantic=FEATURE131_SEMANTIC,
        imputation_semantic=FEATURE_IMPUTATION_SEMANTIC_VERSION,
        target_semantic=TARGET_SEMANTIC_VERSION,
        producer_source_sha=fx["producer_sha"],
        producer_runtime=fx["runtime"],
        train_label_known_max="2026-07-01",
    )
    (fx["outbox_dir"] / art_rel).write_bytes(leak_bytes)
    sha = sha256_bytes(leak_bytes)
    fx["vm_manifest"]["files"][art_rel]["sha256"] = sha
    manifest["windows"][0]["model_metrics"]["ALSTM"]["artifact_checksum"] = sha
    resign_oof_manifest(fx, manifest)

    with pytest.raises(VerificationError) as exc_info:
        _run_verify(fx)
    assert exc_info.value.code == "oof_family_attestation_leakage"


# F1 (CR r2): request omitting `challenger_models` under R33_PROFILE expects all active R33 challengers!
def test_oof_f1_omitted_challenger_models_defaults_to_all_active_r33_challengers(tmp_path: Path):
    from services.alpha_model_roster import R33_CHALLENGER_SLOTS, R33_RETIRED_CHALLENGER_SLOTS

    all_active_slots = {
        slot: name
        for slot, name in R33_CHALLENGER_SLOTS.items()
        if slot not in R33_RETIRED_CHALLENGER_SLOTS
    }
    expected_active = len(all_active_slots)
    assert expected_active >= 7

    # 1. Manifest with all active challengers + request omitting `challenger_models` -> PASSES!
    fx_full = build_oof_outbox_fixture(tmp_path / "full_active", challenger_slots=all_active_slots)
    req_full = copy.deepcopy(fx_full["oof_request"])
    req_full.pop("challenger_models")
    req_full.pop("request_sha256", None)
    sha_full = compute_request_sha256(req_full)
    req_full["request_sha256"] = sha_full

    verified = _run_verify(fx_full, oof_request=req_full, expected_request_sha256=sha_full)
    assert len(verified.challenger_models) == expected_active
    assert set(verified.challenger_models) == set(all_active_slots.values())

    # 2. Request with explicit empty `challenger_models: []` (not disabled) also expects all active (modal_app.py:3959).
    req_empty_list = copy.deepcopy(req_full)
    req_empty_list["challenger_models"] = []
    req_empty_list.pop("request_sha256", None)
    sha_empty_list = compute_request_sha256(req_empty_list)
    req_empty_list["request_sha256"] = sha_empty_list
    verified_empty_list = _run_verify(fx_full, oof_request=req_empty_list, expected_request_sha256=sha_empty_list)
    assert len(verified_empty_list.challenger_models) == expected_active

    # 3. Manifest missing 1 challenger when request omits `challenger_models` -> REJECTED!
    minus_one_slots = dict(list(sorted(all_active_slots.items()))[:-1])
    assert len(minus_one_slots) == expected_active - 1
    fx_minus_one = build_oof_outbox_fixture(tmp_path / "missing_one", challenger_slots=minus_one_slots)
    req_minus_one = copy.deepcopy(fx_minus_one["oof_request"])
    req_minus_one.pop("challenger_models")
    req_minus_one.pop("request_sha256", None)
    sha_minus_one = compute_request_sha256(req_minus_one)
    req_minus_one["request_sha256"] = sha_minus_one

    with pytest.raises(VerificationError) as exc_minus_one:
        _run_verify(fx_minus_one, oof_request=req_minus_one, expected_request_sha256=sha_minus_one)
    assert exc_minus_one.value.code == "oof_request_challengers_mismatch"
    assert len(exc_minus_one.value.details["actual"]) == expected_active - 1
    assert len(exc_minus_one.value.details["expected"]) == expected_active

    # 4. `challenger_models_disabled=True` + 0 challengers -> PASSES!
    fx_disabled = build_oof_outbox_fixture(tmp_path / "disabled", challenger_slots={})
    req_dis = copy.deepcopy(fx_disabled["oof_request"])
    req_dis.pop("challenger_models", None)
    req_dis["challenger_models_disabled"] = True
    req_dis.pop("request_sha256", None)
    sha_dis = compute_request_sha256(req_dis)
    req_dis["request_sha256"] = sha_dis

    verified_dis = _run_verify(fx_disabled, oof_request=req_dis, expected_request_sha256=sha_dis)
    assert verified_dis.challenger_models == ()


# S3 (CR r2): non-colab uniform producer_runtime is rejected (C6 _normalize_producer alignment).
def test_oof_s3_rejects_non_colab_producer_runtime(tmp_path: Path):
    fx = build_oof_outbox_fixture(tmp_path, runtime=RUNTIME_MODAL)
    with pytest.raises(VerificationError) as exc_info:
        _run_verify(fx)
    assert exc_info.value.code == "non_colab_producer_runtime"


# B3 + M6 + M7 end-to-end: poisoned `.npz` with dtype=object is rejected BEFORE ml-controller touches it (0 sentinel hits)!
def test_oof_b3_m6_rejects_poisoned_object_npz_before_controller_validators(tmp_path: Path):
    from .test_oof_npz_safe import _POISON_SENTINEL_HITS, _PoisonReducePayload, _build_npz_from_members, _write_numeric_npy_bytes, _write_object_npy_bytes
    import numpy as np

    _POISON_SENTINEL_HITS.clear()
    fx = build_oof_outbox_fixture(tmp_path)
    manifest = copy.deepcopy(fx["manifest"])
    art_rel = manifest["windows"][0]["model_metrics"]["LightGBM"]["oof_artifact"]

    poison_dates = np.empty(2, dtype=object)
    poison_dates[0] = "2026-07-01"
    poison_dates[1] = _PoisonReducePayload("oof_verifier_e2e")
    poison_raw = _build_npz_from_members([
        ("metadata.npy", _write_numeric_npy_bytes(np.array(json.dumps({"producer_source_sha": PRODUCER_SHA}), dtype=str))),
        ("dates.npy", _write_object_npy_bytes(poison_dates)),
        ("raw_scores.npy", _write_numeric_npy_bytes(np.array([0.1, 0.2], dtype=np.float64))),
    ])

    (fx["outbox_dir"] / art_rel).write_bytes(poison_raw)
    poison_sha = sha256_bytes(poison_raw)
    fx["vm_manifest"]["files"][art_rel]["sha256"] = poison_sha
    manifest["windows"][0]["model_metrics"]["LightGBM"]["artifact_checksum"] = poison_sha
    resign_oof_manifest(fx, manifest)

    with pytest.raises(VerificationError) as exc_info:
        _run_verify(fx)
    assert exc_info.value.code == "npz_object_dtype_forbidden"
    assert _POISON_SENTINEL_HITS == []


# R5d (12/16 SA ruling): verifier stamps & signs canonical `producer: "colab"`,
# accepts already-stamped `"colab"`, and rejects conflicting/invalid `producer` fail-closed.
def test_oof_r5d_stamps_producer_signs_checksum_and_rejects_conflicting_producer(tmp_path: Path):
    # 1. Raw VM manifest without `producer` -> stamped with `"colab"` and signed into manifest_checksum.
    fx = build_oof_outbox_fixture(tmp_path / "unstamped")
    assert "producer" not in fx["manifest"]
    verified = _run_verify(fx)
    assert verified.producer == CANONICAL_COLAB_PRODUCER
    stamped = json.loads(verified.published_manifest_bytes.decode("utf-8"))
    assert stamped["producer"] == CANONICAL_COLAB_PRODUCER
    assert stamped["manifest_checksum"] == compute_oof_manifest_checksum(stamped)
    assert verified.manifest_checksum == stamped["manifest_checksum"]
    assert verified.execution_receipt["manifest_checksum"] == stamped["manifest_checksum"]
    assert verified.execution_receipt["verification_summary"]["manifest_producer"] == CANONICAL_COLAB_PRODUCER

    # 2. Incoming VM manifest already carrying signed `producer: "colab"` -> accepted cleanly with same checksum.
    fx_prestamped = build_oof_outbox_fixture(tmp_path / "prestamped")
    pre_doc = copy.deepcopy(fx_prestamped["manifest"])
    pre_doc["producer"] = CANONICAL_COLAB_PRODUCER
    resign_oof_manifest(fx_prestamped, pre_doc)
    verified_pre = _run_verify(fx_prestamped)
    assert verified_pre.producer == CANONICAL_COLAB_PRODUCER
    assert verified_pre.manifest_checksum == pre_doc["manifest_checksum"]

    # 3. Incoming VM manifest carrying conflicting `producer: "modal"` -> rejected fail-closed.
    fx_conflict = build_oof_outbox_fixture(tmp_path / "conflict")
    conflict_doc = copy.deepcopy(fx_conflict["manifest"])
    conflict_doc["producer"] = "modal"
    resign_oof_manifest(fx_conflict, conflict_doc)
    with pytest.raises(VerificationError) as exc_conflict:
        _run_verify(fx_conflict)
    assert exc_conflict.value.code == "oof_manifest_producer_conflict"

    # 4. Incoming VM manifest carrying blank/non-string `producer` -> rejected fail-closed.
    for idx, bad_prod in enumerate(("", "   ", 123)):
        fx_bad = build_oof_outbox_fixture(tmp_path / f"bad_{idx}")
        bad_doc = copy.deepcopy(fx_bad["manifest"])
        bad_doc["producer"] = bad_prod
        resign_oof_manifest(fx_bad, bad_doc)
        with pytest.raises(VerificationError) as exc_bad:
            _run_verify(fx_bad)
        assert exc_bad.value.code == "oof_manifest_producer_invalid"


# Card #805 A8: LightGBM_NOETF_CRASH excludes ETF rows via transform-chain check; missing 1 row or extra ETF row fails.
def test_oof_a8_noetf_crash_accepts_non_etf_rows_and_rejects_missing_or_etf_rows(tmp_path: Path):
    import numpy as np
    from services.active8_oof_cohort_materializer import (
        FEATURE_IMPUTATION_SEMANTIC_VERSION,
        TARGET_SEMANTIC_VERSION,
    )
    from .conftest import make_npz_bytes

    slots = {"lgbm_noetf": "LightGBM_NOETF", "lgbm_noetf_crash": "LightGBM_NOETF_CRASH"}
    fx_ok = build_oof_outbox_fixture(tmp_path / "ok", challenger_slots=slots)
    verified = _run_verify(fx_ok)
    assert verified.rows_per_challenger["LightGBM_NOETF_CRASH"] == 18
    assert verified.rows_per_challenger["LightGBM_NOETF_CRASH"] == verified.rows_per_challenger["LightGBM_NOETF"]

    # Missing 1 non-ETF row in fold w0 -> MUST reject with oof_insufficient_row_coverage
    fx_miss = build_oof_outbox_fixture(tmp_path / "missing_one_row", challenger_slots=slots)
    manifest_m = copy.deepcopy(fx_miss["manifest"])
    art_rel_m = manifest_m["windows"][0]["challenger_metrics"]["lgbm_noetf_crash"]["oof_artifact"]
    with np.load(fx_miss["outbox_dir"] / art_rel_m, allow_pickle=False) as orig:
        dates_m = orig["dates"].tolist()[:-1]
        syms_m = orig["symbols"].tolist()[:-1]
    raw_m = make_npz_bytes(
        cohort_id=manifest_m["cohort_id"],
        fold_id="w0",
        model_name="LightGBM_NOETF_CRASH",
        dates=dates_m,
        symbols=syms_m,
        feature_semantic=manifest_m["prep_manifest"]["feature_semantic_version"],
        imputation_semantic=FEATURE_IMPUTATION_SEMANTIC_VERSION,
        target_semantic=TARGET_SEMANTIC_VERSION,
        producer_source_sha=PRODUCER_SHA,
        producer_runtime=fx_miss["vm_manifest"]["files"][art_rel_m]["producer_runtime"],
        train_label_known_max="2026-06-25",
        seed=901,
    )
    (fx_miss["outbox_dir"] / art_rel_m).write_bytes(raw_m)
    sha_m = sha256_bytes(raw_m)
    fx_miss["vm_manifest"]["files"][art_rel_m]["sha256"] = sha_m
    manifest_m["windows"][0]["challenger_metrics"]["lgbm_noetf_crash"]["artifact_checksum"] = sha_m
    resign_oof_manifest(fx_miss, manifest_m)
    with pytest.raises(VerificationError) as exc_miss:
        _run_verify(fx_miss)
    assert exc_miss.value.code == "oof_insufficient_row_coverage"
    assert exc_miss.value.details["model"] == "LightGBM_NOETF_CRASH"
    assert exc_miss.value.details["missing_count"] == 1

    # Extra ETF row ("0050") in fold w0 -> MUST reject with oof_insufficient_row_coverage
    fx_etf = build_oof_outbox_fixture(tmp_path / "extra_etf_row", challenger_slots=slots)
    manifest_e = copy.deepcopy(fx_etf["manifest"])
    art_rel_e = manifest_e["windows"][0]["challenger_metrics"]["lgbm_noetf_crash"]["oof_artifact"]
    with np.load(fx_etf["outbox_dir"] / art_rel_e, allow_pickle=False) as orig:
        dates_e = orig["dates"].tolist() + [orig["dates"].tolist()[0]]
        syms_e = orig["symbols"].tolist() + ["0050"]
    raw_e = make_npz_bytes(
        cohort_id=manifest_e["cohort_id"],
        fold_id="w0",
        model_name="LightGBM_NOETF_CRASH",
        dates=dates_e,
        symbols=syms_e,
        feature_semantic=manifest_e["prep_manifest"]["feature_semantic_version"],
        imputation_semantic=FEATURE_IMPUTATION_SEMANTIC_VERSION,
        target_semantic=TARGET_SEMANTIC_VERSION,
        producer_source_sha=PRODUCER_SHA,
        producer_runtime=fx_etf["vm_manifest"]["files"][art_rel_e]["producer_runtime"],
        train_label_known_max="2026-06-25",
        seed=902,
    )
    (fx_etf["outbox_dir"] / art_rel_e).write_bytes(raw_e)
    sha_e = sha256_bytes(raw_e)
    fx_etf["vm_manifest"]["files"][art_rel_e]["sha256"] = sha_e
    manifest_e["windows"][0]["challenger_metrics"]["lgbm_noetf_crash"]["artifact_checksum"] = sha_e
    resign_oof_manifest(fx_etf, manifest_e)
    with pytest.raises(VerificationError) as exc_etf:
        _run_verify(fx_etf)
    assert exc_etf.value.code == "oof_insufficient_row_coverage"
    assert exc_etf.value.details["model"] == "LightGBM_NOETF_CRASH"
    assert exc_etf.value.details["extra_count"] == 1


@pytest.mark.parametrize(
    "case_name,expected_fold,expected_model,expected_field",
    [
        ("missing_tree_result", "w2", "LightGBM", "tree_result"),
        ("missing_tree_gcs_path", "w2", "LightGBM", "tree_result.artifact_registrations.LightGBM.gcs_path"),
        ("missing_tree_metadata_path", "w2", "ExtraTrees", "tree_result.artifact_registrations.ExtraTrees.metadata_path"),
        ("missing_tabm_artifact_path", "w2", "TabM", "TabM_result.artifact_path"),
        ("missing_gnn_metadata_path", "w2", "GNN", "GNN_result.metadata_path"),
        ("missing_modernnca_w0_metadata", "w0", "ModernNCA", "model_metrics.ModernNCA.metadata_path|ModernNCA_result.metadata_path"),
        ("missing_master_w1_metadata", "w1", "MASTER", "model_metrics.MASTER.metadata_path|MASTER_result.metadata_path"),
        ("missing_master_resid3_w0_metadata", "w0", "MASTER_RESID3", "challenger_metrics.master_resid3.metadata_path"),
    ],
)
def test_cr_r4_oof_verifier_fails_closed_when_manifest_omits_downstream_required_path(
    tmp_path: Path,
    case_name: str,
    expected_fold: str,
    expected_model: str,
    expected_field: str,
) -> None:
    """PR #1042 CR r3 Suggestion -> Required on PR #1043: Pre-publish verifier MUST fail closed
    (never silently skip) when the manifest omits any downstream-required model path, reporting
    exact fold, model/alias, and missing field name."""
    fx = build_oof_outbox_fixture(
        tmp_path / case_name,
        challenger_slots={"et_mkt9": "ExtraTrees_MKT9", "master_resid3": "MASTER_RESID3"},
    )
    manifest = copy.deepcopy(fx["manifest"])
    latest = manifest["windows"][2]  # w2
    if case_name == "missing_tree_result":
        latest.pop("tree_result")
    elif case_name == "missing_tree_gcs_path":
        latest["tree_result"]["artifact_registrations"]["LightGBM"].pop("gcs_path")
    elif case_name == "missing_tree_metadata_path":
        latest["tree_result"]["artifact_registrations"]["ExtraTrees"]["metadata_path"] = ""
    elif case_name == "missing_tabm_artifact_path":
        latest["TabM_result"].pop("artifact_path")
    elif case_name == "missing_gnn_metadata_path":
        latest["GNN_result"]["metadata_path"] = "   "
    elif case_name == "missing_modernnca_w0_metadata":
        manifest["windows"][0]["model_metrics"]["ModernNCA"].pop("metadata_path")
        manifest["windows"][0]["ModernNCA_result"].pop("metadata_path")
    elif case_name == "missing_master_w1_metadata":
        manifest["windows"][1]["model_metrics"]["MASTER"].pop("metadata_path")
        manifest["windows"][1]["MASTER_result"].pop("metadata_path")
    elif case_name == "missing_master_resid3_w0_metadata":
        manifest["windows"][0]["challenger_metrics"]["master_resid3"].pop("metadata_path")
    else:
        raise AssertionError(f"Unhandled case: {case_name}")

    resign_oof_manifest(fx, manifest)

    with pytest.raises(VerificationError) as exc_info:
        _run_verify(fx)
    assert exc_info.value.code == "oof_downstream_manifest_path_missing"
    assert exc_info.value.details["fold"] == expected_fold
    assert exc_info.value.details["model"] == expected_model
    assert exc_info.value.details["field"] == expected_field
    msg = str(exc_info.value)
    assert expected_fold in msg
    assert expected_model in msg
    assert expected_field in msg
