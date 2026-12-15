"""Unit & integration tests for write-once publisher, ordering, resume, redaction, and CLI."""
from __future__ import annotations

import json
from pathlib import Path

import pytest

from scripts.r33_colab.verify_publish.cli import run_cli
from scripts.r33_colab.verify_publish.common import VerificationError
from scripts.r33_colab.verify_publish.full_fit_verifier import verify_full_fit_outbox
from scripts.r33_colab.verify_publish.oof_verifier import verify_oof_outbox
from scripts.r33_colab.verify_publish.publisher import (
    PublishConflictError,
    PublishTransportError,
    publish_verified_outbox,
)

from .conftest import (
    SENTINEL_BUCKET,
    FakeGcsBucket,
    build_full_fit_outbox_fixture,
    build_oof_outbox_fixture,
    make_exec_meta,
)


def _verify_oof(fx: dict):
    return verify_oof_outbox(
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


def _verify_ff(fx: dict):
    return verify_full_fit_outbox(
        outbox_dir=fx["outbox_dir"],
        terminal_rel_path=fx["terminal_rel_path"],
        full_fit_request=fx["full_fit_request"],
        vm_sha256_manifest=fx["vm_manifest"],
        execution_meta=make_exec_meta(fx["runtime"]),
        code_tar_commit_sha=fx["producer_sha"],
        expected_producer_runtime=fx["runtime"],
        release_models=fx["release_models"],
    )


def test_dry_mode_performs_zero_gcs_writes_even_with_bucket_handle(tmp_path: Path):
    fx = build_oof_outbox_fixture(tmp_path)
    verified = _verify_oof(fx)
    spy_bucket = FakeGcsBucket()

    # Default upload=False (DRY mode).
    res = publish_verified_outbox(verified, bucket=spy_bucket)

    assert res.dry_run is True
    assert res.uploaded_targets == ()
    assert res.skipped_identical_targets == ()
    assert len(res.planned_targets) == len(verified.file_sha256_map)
    assert res.planned_targets[-1] == fx["manifest_rel_path"]
    assert spy_bucket.write_calls == []
    assert spy_bucket.read_calls == []
    assert spy_bucket.store == {}


def test_oof_publish_uploads_manifest_strictly_last_with_write_once(tmp_path: Path):
    fx = build_oof_outbox_fixture(tmp_path)
    verified = _verify_oof(fx)
    bucket = FakeGcsBucket()
    receipt_rel = f"walk_forward/oof_cohorts/{fx['cohort_id']}/execution_receipt.json"

    res = publish_verified_outbox(
        verified,
        bucket=bucket,
        upload=True,
        execution_receipt_rel_path=receipt_rel,
    )

    assert res.dry_run is False
    assert bucket.upload_order[-1] == fx["manifest_rel_path"]
    assert receipt_rel in bucket.upload_order[:-1]
    assert all(call["if_generation_match"] == 0 for call in bucket.write_calls)


def test_full_fit_publish_uploads_terminal_strictly_last_with_shadow_prefix(tmp_path: Path):
    fx = build_full_fit_outbox_fixture(tmp_path)
    verified = _verify_ff(fx)
    bucket = FakeGcsBucket()
    shadow = "shadow/r33-colab-20261224"

    res = publish_verified_outbox(
        verified,
        bucket=bucket,
        upload=True,
        shadow_prefix=shadow,
        execution_receipt_rel_path="walk_forward/oof_cohorts/c/full_fit/execution_receipt.json",
    )

    expected_final = f"{shadow}/{fx['terminal_rel_path']}"
    assert res.final_commit_target == expected_final
    assert bucket.upload_order[-1] == expected_final
    assert all(path.startswith(f"{shadow}/") for path in bucket.upload_order)
    assert all(call["if_generation_match"] == 0 for call in bucket.write_calls)


def test_publish_idempotent_resume_after_mid_upload_interruption(tmp_path: Path):
    fx = build_oof_outbox_fixture(tmp_path)
    verified = _verify_oof(fx)

    # First attempt: interrupt after 5 writes (manifest not uploaded yet).
    bucket = FakeGcsBucket(fail_after_n_writes=5)
    with pytest.raises(PublishTransportError) as exc_info:
        publish_verified_outbox(verified, bucket=bucket, upload=True)
    # Confirm sentinel bucket name was redacted from the transport error!
    assert SENTINEL_BUCKET not in str(exc_info.value)
    assert fx["manifest_rel_path"] not in bucket.store
    assert len(bucket.store) == 5

    # Second attempt (resume): clear fault and re-run; first 5 skipped as identical, rest uploaded, manifest last.
    bucket.fail_after_n_writes = None
    res2 = publish_verified_outbox(verified, bucket=bucket, upload=True)
    assert len(res2.skipped_identical_targets) == 5
    assert len(res2.uploaded_targets) == len(verified.file_sha256_map) - 5
    assert res2.uploaded_targets[-1] == fx["manifest_rel_path"]
    assert bucket.upload_order[-1] == fx["manifest_rel_path"]

    # Third attempt (fully idempotent re-run): 0 new uploads, all skipped as identical.
    res3 = publish_verified_outbox(verified, bucket=bucket, upload=True)
    assert res3.uploaded_targets == ()
    assert len(res3.skipped_identical_targets) == len(verified.file_sha256_map)


def test_publish_stops_fail_closed_on_remote_sha256_conflict(tmp_path: Path):
    fx = build_full_fit_outbox_fixture(tmp_path)
    verified = _verify_ff(fx)
    conflict_target = sorted(p for p in verified.file_sha256_map if p != fx["terminal_rel_path"])[0]
    bucket = FakeGcsBucket(store={conflict_target: b"preexisting-different-content"})

    with pytest.raises(PublishConflictError) as exc_info:
        publish_verified_outbox(verified, bucket=bucket, upload=True)

    assert exc_info.value.code == "gcs_write_once_sha256_conflict"
    assert SENTINEL_BUCKET not in str(exc_info.value)
    # Existing remote object MUST NOT be overwritten, and terminal.json MUST NOT be uploaded.
    assert bucket.store[conflict_target] == b"preexisting-different-content"
    assert fx["terminal_rel_path"] not in bucket.store


def test_publish_rejects_invalid_shadow_prefix(tmp_path: Path):
    fx = build_full_fit_outbox_fixture(tmp_path)
    verified = _verify_ff(fx)
    with pytest.raises(VerificationError):
        publish_verified_outbox(verified, upload=False, shadow_prefix="gs://forbidden/prefix")


def test_cli_dry_and_upload_never_leak_bucket_name(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys):
    fx = build_full_fit_outbox_fixture(tmp_path)
    vm_manifest_path = tmp_path / "vm_sha256.json"
    vm_manifest_path.write_text(json.dumps(fx["vm_manifest"]), encoding="utf-8")
    req_path = tmp_path / "full_fit_request.json"
    req_path.write_text(json.dumps(fx["full_fit_request"]), encoding="utf-8")
    receipt_out = tmp_path / "execution_receipt.json"

    monkeypatch.setenv("STOCKVISION_GCS_BUCKET", SENTINEL_BUCKET)

    common_argv = [
        "verify-full-fit",
        "--outbox", str(fx["outbox_dir"]),
        "--terminal-path", fx["terminal_rel_path"],
        "--request-json", str(req_path),
        "--vm-sha-manifest", str(vm_manifest_path),
        "--lock-sha256", "1" * 64,
        "--code-tar-sha256", "2" * 64,
        "--shim-sha256", "3" * 64,
        "--elapsed-s", "42.5",
        "--cu-delta", "1.5",
        "--code-tar-commit-sha", fx["producer_sha"],
        "--expected-runtime", fx["runtime"],
        "--receipt-out", str(receipt_out),
    ]

    # 1. Dry mode (no --upload): 0 GCS writes, no bucket name in stdout/stderr/receipt.
    spy = FakeGcsBucket(name=SENTINEL_BUCKET)
    rc_dry = run_cli(common_argv, injected_bucket=spy)
    captured_dry = capsys.readouterr()
    assert rc_dry == 0
    assert spy.write_calls == []
    assert SENTINEL_BUCKET not in captured_dry.out
    assert SENTINEL_BUCKET not in captured_dry.err
    assert SENTINEL_BUCKET not in receipt_out.read_text(encoding="utf-8")
    dry_json = json.loads(captured_dry.out)
    assert dry_json["publish"]["dry_run"] is True
    assert dry_json["publish"]["uploaded_count"] == 0

    # 2. Upload mode with simulated transport error mentioning bucket name -> redacted in stderr!
    fault_bucket = FakeGcsBucket(name=SENTINEL_BUCKET, fail_after_n_writes=1)
    rc_err = run_cli([*common_argv, "--upload"], injected_bucket=fault_bucket)
    captured_err = capsys.readouterr()
    assert rc_err == 1
    assert SENTINEL_BUCKET not in captured_err.out
    assert SENTINEL_BUCKET not in captured_err.err

    # 3. Clean upload mode -> succeeds, terminal uploaded last, no bucket name anywhere.
    clean_bucket = FakeGcsBucket(name=SENTINEL_BUCKET)
    rc_up = run_cli([*common_argv, "--upload", "--shadow-prefix", "shadow/run1"], injected_bucket=clean_bucket)
    captured_up = capsys.readouterr()
    assert rc_up == 0
    assert SENTINEL_BUCKET not in captured_up.out
    assert SENTINEL_BUCKET not in captured_up.err
    assert clean_bucket.upload_order[-1] == f"shadow/run1/{fx['terminal_rel_path']}"


def test_cli_verify_oof_dry_upload_and_negative_blocks_upload(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys
):
    fx = build_oof_outbox_fixture(tmp_path)
    vm_manifest_path = tmp_path / "vm_oof_sha256.json"
    vm_manifest_path.write_text(json.dumps(fx["vm_manifest"]), encoding="utf-8")
    receipt_out = tmp_path / "oof_execution_receipt.json"
    monkeypatch.setenv("STOCKVISION_GCS_BUCKET", SENTINEL_BUCKET)

    argv = [
        "verify-oof",
        "--outbox", str(fx["outbox_dir"]),
        "--manifest-path", fx["manifest_rel_path"],
        "--vm-sha-manifest", str(vm_manifest_path),
        "--code-tar-commit-sha", fx["producer_sha"],
        "--expected-producer-sha", fx["producer_sha"],
        "--expected-runtime", fx["runtime"],
        "--expected-fold-count", "3",
        "--expected-rows-per-family", str(fx["rows_per_fold"] * 3),
        "--staged-inputs", str(fx["staged_dir"]),
        "--lock-sha256", "1" * 64,
        "--code-tar-sha256", "2" * 64,
        "--shim-sha256", "3" * 64,
        "--elapsed-s", "999.0",
        "--cu-before", "200.0",
        "--cu-after", "235.5",
        "--receipt-out", str(receipt_out),
    ]

    # Dry run: 0 GCS writes.
    dry_bucket = FakeGcsBucket(name=SENTINEL_BUCKET)
    assert run_cli(argv, injected_bucket=dry_bucket) == 0
    out_dry = capsys.readouterr()
    assert dry_bucket.write_calls == []
    assert SENTINEL_BUCKET not in out_dry.out
    assert SENTINEL_BUCKET not in out_dry.err

    # Upload run: manifest strictly last, 0 bucket name leakage.
    up_bucket = FakeGcsBucket(name=SENTINEL_BUCKET)
    assert run_cli([*argv, "--upload"], injected_bucket=up_bucket) == 0
    out_up = capsys.readouterr()
    assert up_bucket.upload_order[-1] == fx["manifest_rel_path"]
    assert SENTINEL_BUCKET not in out_up.out
    assert SENTINEL_BUCKET not in out_up.err

    # Negative case with --upload: tamper one file -> verification fails & 0 GCS writes occur!
    art_rel = fx["manifest"]["windows"][0]["model_metrics"]["LightGBM"]["oof_artifact"]
    (fx["outbox_dir"] / art_rel).write_bytes(b"tampered")
    blocked_bucket = FakeGcsBucket(name=SENTINEL_BUCKET)
    assert run_cli([*argv, "--upload"], injected_bucket=blocked_bucket) == 1
    out_blk = capsys.readouterr()
    assert blocked_bucket.write_calls == []
    assert blocked_bucket.store == {}
    assert SENTINEL_BUCKET not in out_blk.err
    assert "outbox_sha256_mismatch" in out_blk.err
