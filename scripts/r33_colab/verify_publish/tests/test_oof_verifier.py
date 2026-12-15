"""Unit & integration tests for OOF outbox verification (real repo validators, 0 network)."""
from __future__ import annotations

import copy
import json
from pathlib import Path

import pytest

from scripts.r33_colab.verify_publish.common import (
    EXECUTION_RECEIPT_SCHEMA,
    LocalOutboxBucket,
    VerificationError,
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


def test_oof_verifier_happy_path_and_execution_receipt(tmp_path: Path):
    fx = build_oof_outbox_fixture(tmp_path)
    receipt_path = tmp_path / "out" / "execution_receipt.json"

    verified = _run_verify(fx, receipt_output_path=receipt_path)

    assert verified.cohort_id == fx["cohort_id"]
    assert verified.producer_source_sha == PRODUCER_SHA
    assert verified.producer_runtime == RUNTIME_COLAB
    assert verified.window_ids == (0, 1, 2)
    assert len(verified.family_models) == 8
    assert set(verified.challenger_models) == {"ExtraTrees_MKT9", "LightGBM_NOETF"}
    assert all(count == fx["rows_per_fold"] * 3 for count in verified.rows_per_family.values())
    # LightGBM_NOETF excludes ETF symbol 0050 (3 of 4 symbols per date * 2 dates * 3 folds = 18 rows).
    assert verified.rows_per_challenger["ExtraTrees_MKT9"] == fx["rows_per_fold"] * 3
    assert verified.rows_per_challenger["LightGBM_NOETF"] == 18

    assert receipt_path.is_file()
    receipt = json.loads(receipt_path.read_text(encoding="utf-8"))
    assert receipt["schema_version"] == EXECUTION_RECEIPT_SCHEMA
    assert receipt["run_mode"] == "oof"
    assert receipt["producer_runtime"] == RUNTIME_COLAB
    assert receipt["lock_sha256"] == "1" * 64
    assert receipt["code_tar_sha256"] == "2" * 64
    assert receipt["shim_sha256"] == "3" * 64
    assert receipt["cu_delta"] == 12.25
    assert receipt["elapsed_s"] == 1234.5
    assert receipt["file_sha256_map"] == verified.file_sha256_map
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


# Negative case #2 (all 4 producer_source_sha sources!)
def test_oof_rejects_wrong_producer_sha_source1_prep(tmp_path: Path):
    fx = build_oof_outbox_fixture(tmp_path, producer_sha=PRODUCER_SHA)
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

    # Caught by REAL load_oof_prediction_rows (or npz 4-way check).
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
        _run_verify(fx, expected_fold_count=3, expected_rows_per_family=None)
    assert exc_info.value.code == "oof_missing_fold"


def test_oof_rejects_non_contiguous_folds_even_without_expected_count(tmp_path: Path):
    fx = build_oof_outbox_fixture(tmp_path, window_ids=(0, 2))
    with pytest.raises(VerificationError) as exc_info:
        _run_verify(fx, expected_fold_count=None, expected_rows_per_family=None)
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

    fx = build_oof_outbox_fixture(tmp_path)
    manifest = copy.deepcopy(fx["manifest"])
    art_rel = manifest["windows"][0]["model_metrics"]["TimeXer"]["oof_artifact"]
    # Drop 1 row (7 rows instead of 8).
    dates = ["2026-07-01"] * 4 + ["2026-07-02"] * 3
    syms = ["0050", "2330", "2317", "2454", "0050", "2330", "2317"]
    short_bytes = make_npz_bytes(
        cohort_id=fx["cohort_id"],
        fold_id="w0",
        model_name="TimeXer",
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
    manifest["windows"][0]["model_metrics"]["TimeXer"]["artifact_checksum"] = sha
    resign_oof_manifest(fx, manifest)

    with pytest.raises(VerificationError) as exc_info:
        _run_verify(fx)
    assert exc_info.value.code == "oof_insufficient_row_coverage"


def test_oof_rejects_insufficient_declared_coverage(tmp_path: Path):
    fx = build_oof_outbox_fixture(tmp_path)
    manifest = copy.deepcopy(fx["manifest"])
    manifest["windows"][0]["model_metrics"]["PatchTST"]["coverage"] = 0.98
    resign_oof_manifest(fx, manifest)

    with pytest.raises(VerificationError) as exc_info:
        _run_verify(fx)
    assert exc_info.value.code == "oof_insufficient_row_coverage"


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
    # train_label_known_max == test_start ("2026-07-01") -> leakage!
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
