"""Unit & integration tests for write-once publisher, ordering, resume, redaction, and CLI."""
from __future__ import annotations

import copy
import dataclasses
import json
import logging
from pathlib import Path

import pytest

from scripts.r33_colab.verify_publish.cli import run_cli
from scripts.r33_colab.verify_publish.common import (
    CANONICAL_COLAB_PRODUCER,
    EXECUTION_RECEIPT_REQUIRED_FIELDS,
    VerificationError,
    compute_oof_manifest_checksum,
    normalize_producer_runtime,
    scoped_source_sha,
    sha256_bytes,
)
from scripts.r33_colab.verify_publish.full_fit_verifier import verify_full_fit_outbox
from scripts.r33_colab.verify_publish.oof_verifier import verify_oof_outbox
from scripts.r33_colab.verify_publish.publisher import (
    PublishConflictError,
    PublishTransportError,
    apply_shadow_prefix,
    build_publish_plan,
    publish_verified_outbox,
)

from .conftest import (
    RUNTIME_MODAL,
    SENTINEL_BUCKET,
    FakeGcsBucket,
    build_full_fit_outbox_fixture,
    build_oof_outbox_fixture,
    make_exec_meta,
    make_valid_extratrees_npz_bytes,
    make_valid_pt_bytes,
)


def _verify_oof(fx: dict):
    return verify_oof_outbox(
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


def _verify_ff(fx: dict):
    return verify_full_fit_outbox(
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


def test_dry_mode_performs_zero_gcs_writes_even_with_bucket_handle(tmp_path: Path):
    fx = build_oof_outbox_fixture(tmp_path)
    verified = _verify_oof(fx)
    spy_bucket = FakeGcsBucket()

    # Default upload=False (DRY mode).
    res = publish_verified_outbox(verified, bucket=spy_bucket)

    assert res.dry_run is True
    assert res.uploaded_targets == ()
    assert res.skipped_identical_targets == ()
    # Planned targets = all outbox files + canonical execution_receipt.json.
    assert len(res.planned_targets) == len(verified.file_sha256_map) + 1
    assert res.execution_receipt_target == fx["execution_receipt_rel_path"]
    assert res.planned_targets[-2] == fx["execution_receipt_rel_path"]
    assert res.planned_targets[-1] == fx["manifest_rel_path"]
    assert spy_bucket.write_calls == []
    assert spy_bucket.read_calls == []
    assert spy_bucket.store == {}


def test_oof_publish_always_uploads_canonical_receipt_before_manifest(tmp_path: Path):
    fx = build_oof_outbox_fixture(tmp_path)
    verified = _verify_oof(fx)
    bucket = FakeGcsBucket()
    expected_receipt_rel = f"walk_forward/oof_cohorts/{fx['cohort_id']}/execution_receipt.json"

    # Even without passing execution_receipt_rel_path, canonical receipt MUST be uploaded before manifest!
    res = publish_verified_outbox(verified, bucket=bucket, upload=True)

    assert res.dry_run is False
    assert res.execution_receipt_target == expected_receipt_rel
    assert bucket.upload_order[-2] == expected_receipt_rel
    assert bucket.upload_order[-1] == fx["manifest_rel_path"]
    assert all(call["if_generation_match"] == 0 for call in bucket.write_calls)

    uploaded_receipt = json.loads(bucket.store[expected_receipt_rel].decode("utf-8"))
    for field in EXECUTION_RECEIPT_REQUIRED_FIELDS:
        assert isinstance(uploaded_receipt.get(field), str) and uploaded_receipt[field].strip()


def test_full_fit_publish_always_uploads_canonical_receipt_before_terminal_with_shadow_prefix(tmp_path: Path):
    fx = build_full_fit_outbox_fixture(tmp_path)
    verified = _verify_ff(fx)
    bucket = FakeGcsBucket()
    shadow = "shadow/r33-colab-20261224"
    expected_receipt = (
        f"{shadow}/walk_forward/oof_cohorts/{fx['cohort_id']}/full_fit/"
        f"{fx['cutoff_date']}.{fx['run_id']}.execution_receipt.json"
    )
    expected_final = f"{shadow}/{fx['terminal_rel_path']}"

    res = publish_verified_outbox(
        verified,
        bucket=bucket,
        upload=True,
        shadow_prefix=shadow,
    )

    assert res.execution_receipt_target == expected_receipt
    assert res.final_commit_target == expected_final
    assert bucket.upload_order[-2] == expected_receipt
    assert bucket.upload_order[-1] == expected_final
    assert all(path.startswith(f"{shadow}/") for path in bucket.upload_order)
    assert all(call["if_generation_match"] == 0 for call in bucket.write_calls)


def test_publish_rejects_noncanonical_execution_receipt_override(tmp_path: Path):
    fx = build_full_fit_outbox_fixture(tmp_path)
    verified = _verify_ff(fx)
    with pytest.raises(VerificationError) as exc_info:
        publish_verified_outbox(
            verified,
            upload=False,
            execution_receipt_rel_path="walk_forward/oof_cohorts/c/full_fit/custom_receipt.json",
        )
    assert exc_info.value.code == "execution_receipt_path_noncanonical"


# B1 dedicated test: re-verify from scratch AFTER receipt uploaded and BEFORE manifest uploaded -> idempotent resume succeeds!
def test_reverify_from_scratch_after_receipt_uploaded_resumes_idempotently_oof(tmp_path: Path):
    fx = build_oof_outbox_fixture(tmp_path)
    verified_run1 = _verify_oof(fx)
    _, plan1 = build_publish_plan(verified_run1)

    # Interrupt right AFTER execution_receipt.json is uploaded and strictly BEFORE manifest.json!
    fail_before_manifest = len(plan1) - 1
    bucket = FakeGcsBucket(fail_after_n_writes=fail_before_manifest)

    with pytest.raises(PublishTransportError) as exc_info:
        publish_verified_outbox(verified_run1, bucket=bucket, upload=True)
    assert SENTINEL_BUCKET not in str(exc_info.value)
    assert fx["execution_receipt_rel_path"] in bucket.store
    assert fx["manifest_rel_path"] not in bucket.store
    first_receipt_bytes = bucket.store[fx["execution_receipt_rel_path"]]

    # Fresh verification from scratch (brand-new VerifiedOofOutbox, NOT reusing verified_run1!).
    verified_run2 = _verify_oof(fx)
    bucket.fail_after_n_writes = None
    res2 = publish_verified_outbox(verified_run2, bucket=bucket, upload=True)

    # Receipt bytes are byte-identical -> skipped via idempotent sha256 match, manifest uploads strictly last!
    assert bucket.store[fx["execution_receipt_rel_path"]] == first_receipt_bytes
    assert fx["execution_receipt_rel_path"] in res2.skipped_identical_targets
    assert len(res2.skipped_identical_targets) == fail_before_manifest
    assert res2.uploaded_targets == (fx["manifest_rel_path"],)
    assert bucket.upload_order[-1] == fx["manifest_rel_path"]

    # Third independent verify + publish: 0 new uploads, all skipped as identical.
    verified_run3 = _verify_oof(fx)
    res3 = publish_verified_outbox(verified_run3, bucket=bucket, upload=True)
    assert res3.uploaded_targets == ()
    assert len(res3.skipped_identical_targets) == len(plan1)


def test_reverify_from_scratch_after_receipt_uploaded_resumes_idempotently_full_fit(tmp_path: Path):
    fx = build_full_fit_outbox_fixture(tmp_path)
    verified_run1 = _verify_ff(fx)
    _, plan1 = build_publish_plan(verified_run1)

    fail_before_terminal = len(plan1) - 1
    bucket = FakeGcsBucket(fail_after_n_writes=fail_before_terminal)

    with pytest.raises(PublishTransportError):
        publish_verified_outbox(verified_run1, bucket=bucket, upload=True)
    assert fx["execution_receipt_rel_path"] in bucket.store
    assert fx["terminal_rel_path"] not in bucket.store

    verified_run2 = _verify_ff(fx)
    bucket.fail_after_n_writes = None
    res2 = publish_verified_outbox(verified_run2, bucket=bucket, upload=True)

    assert fx["execution_receipt_rel_path"] in res2.skipped_identical_targets
    assert res2.uploaded_targets == (fx["terminal_rel_path"],)
    assert bucket.upload_order[-1] == fx["terminal_rel_path"]


# B2 defense-in-depth inside publisher.build_publish_plan
def test_publisher_defense_in_depth_rejects_out_of_scope_and_unreferenced_paths(tmp_path: Path):
    fx = build_oof_outbox_fixture(tmp_path)
    verified = _verify_oof(fx)

    # Inject a stray serving path directly into file_sha256_map -> publisher MUST fail closed before upload!
    hijacked_map = dict(verified.file_sha256_map)
    hijacked_map["universal/serving/stray_pointer.json"] = "a" * 64
    mutated_scope = dataclasses.replace(verified, file_sha256_map=hijacked_map)
    bucket = FakeGcsBucket()
    with pytest.raises(VerificationError) as exc_scope:
        publish_verified_outbox(mutated_scope, bucket=bucket, upload=True)
    assert exc_scope.value.code == "outbox_path_outside_allowed_prefix"
    assert bucket.write_calls == []

    # Inject an unreferenced path inside cohort prefix -> publisher MUST fail closed!
    unreferenced_map = dict(verified.file_sha256_map)
    unreferenced_map[f"walk_forward/oof_cohorts/{fx['cohort_id']}/unreferenced.json"] = "b" * 64
    mutated_unref = dataclasses.replace(verified, file_sha256_map=unreferenced_map)
    with pytest.raises(VerificationError) as exc_unref:
        publish_verified_outbox(mutated_unref, bucket=bucket, upload=True)
    assert exc_unref.value.code == "outbox_unreferenced_file"
    assert bucket.write_calls == []


def test_publish_stops_fail_closed_on_remote_sha256_conflict(tmp_path: Path):
    fx = build_full_fit_outbox_fixture(tmp_path)
    verified = _verify_ff(fx)
    conflict_target = sorted(p for p in verified.file_sha256_map if p != fx["terminal_rel_path"])[0]
    bucket = FakeGcsBucket(store={conflict_target: b"preexisting-different-content"})

    with pytest.raises(PublishConflictError) as exc_info:
        publish_verified_outbox(verified, bucket=bucket, upload=True)

    assert exc_info.value.code == "gcs_write_once_sha256_conflict"
    assert SENTINEL_BUCKET not in str(exc_info.value)
    assert bucket.store[conflict_target] == b"preexisting-different-content"
    assert fx["terminal_rel_path"] not in bucket.store


def test_publish_rejects_invalid_shadow_prefix(tmp_path: Path):
    fx = build_full_fit_outbox_fixture(tmp_path)
    verified = _verify_ff(fx)
    with pytest.raises(VerificationError):
        publish_verified_outbox(verified, upload=False, shadow_prefix="gs://forbidden/prefix")


def test_cli_full_fit_dry_upload_resume_and_never_leak_bucket_name(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys
):
    fx = build_full_fit_outbox_fixture(tmp_path)
    vm_manifest_path = tmp_path / "vm_sha256.json"
    vm_manifest_path.write_text(json.dumps(fx["vm_manifest"]), encoding="utf-8")
    req_path = tmp_path / "full_fit_request.json"
    req_path.write_text(json.dumps(fx["full_fit_request"]), encoding="utf-8")
    run_meta_path = tmp_path / "run.json"
    run_meta_path.write_text(
        json.dumps(
            {
                "lock_sha256": "1" * 64,
                "code_tar_sha256": "2" * 64,
                "shim_sha256": "3" * 64,
                "elapsed_s": 42.5,
                "cu_delta": 1.5,
            }
        ),
        encoding="utf-8",
    )
    receipt_out = tmp_path / "execution_receipt.json"

    monkeypatch.setenv("STOCKVISION_GCS_BUCKET", SENTINEL_BUCKET)

    common_argv = [
        "verify-full-fit",
        "--outbox", str(fx["outbox_dir"]),
        "--terminal-path", fx["terminal_rel_path"],
        "--request-json", str(req_path),
        "--expected-request-sha256", fx["full_fit_request_sha256"],
        "--vm-sha-manifest", str(vm_manifest_path),
        "--run-meta-json", str(run_meta_path),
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
    assert dry_json["publish"]["execution_receipt_target"] == fx["execution_receipt_rel_path"]

    # 2. Upload interrupted AFTER receipt uploaded, BEFORE terminal uploaded -> fresh CLI resume succeeds!
    planned_count = dry_json["publish"]["planned_count"]
    resume_bucket = FakeGcsBucket(name=SENTINEL_BUCKET, fail_after_n_writes=planned_count - 1)
    rc_err = run_cli([*common_argv, "--upload"], injected_bucket=resume_bucket)
    captured_err = capsys.readouterr()
    assert rc_err == 1
    assert SENTINEL_BUCKET not in captured_err.out
    assert SENTINEL_BUCKET not in captured_err.err
    assert fx["execution_receipt_rel_path"] in resume_bucket.store
    assert fx["terminal_rel_path"] not in resume_bucket.store

    resume_bucket.fail_after_n_writes = None
    rc_resume = run_cli([*common_argv, "--upload"], injected_bucket=resume_bucket)
    captured_resume = capsys.readouterr()
    assert rc_resume == 0
    assert SENTINEL_BUCKET not in captured_resume.out
    assert SENTINEL_BUCKET not in captured_resume.err
    resume_json = json.loads(captured_resume.out)
    assert fx["execution_receipt_rel_path"] in resume_json["publish"]["skipped_identical_targets"]
    assert resume_json["publish"]["uploaded_targets"] == [fx["terminal_rel_path"]]
    assert resume_bucket.upload_order[-1] == fx["terminal_rel_path"]

    # 3. Clean upload mode with shadow prefix -> receipt before terminal, no bucket name anywhere.
    clean_bucket = FakeGcsBucket(name=SENTINEL_BUCKET)
    rc_up = run_cli([*common_argv, "--upload", "--shadow-prefix", "shadow/run1"], injected_bucket=clean_bucket)
    captured_up = capsys.readouterr()
    assert rc_up == 0
    assert SENTINEL_BUCKET not in captured_up.out
    assert SENTINEL_BUCKET not in captured_up.err
    assert clean_bucket.upload_order[-2] == f"shadow/run1/{fx['execution_receipt_rel_path']}"
    assert clean_bucket.upload_order[-1] == f"shadow/run1/{fx['terminal_rel_path']}"


def test_cli_verify_oof_dry_upload_and_negative_blocks_upload(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys
):
    fx = build_oof_outbox_fixture(tmp_path)
    vm_manifest_path = tmp_path / "vm_oof_sha256.json"
    vm_manifest_path.write_text(json.dumps(fx["vm_manifest"]), encoding="utf-8")
    req_path = tmp_path / "oof_request.json"
    req_path.write_text(json.dumps(fx["oof_request"]), encoding="utf-8")
    receipt_out = tmp_path / "oof_execution_receipt.json"
    monkeypatch.setenv("STOCKVISION_GCS_BUCKET", SENTINEL_BUCKET)

    argv = [
        "verify-oof",
        "--outbox", str(fx["outbox_dir"]),
        "--request-json", str(req_path),
        "--expected-request-sha256", fx["oof_request_sha256"],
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

    # Upload run: canonical execution_receipt before manifest, 0 bucket name leakage,
    # and published cohort manifest carries signed R5d producer="colab".
    up_bucket = FakeGcsBucket(name=SENTINEL_BUCKET)
    assert run_cli([*argv, "--upload"], injected_bucket=up_bucket) == 0
    out_up = capsys.readouterr()
    assert up_bucket.upload_order[-2] == fx["execution_receipt_rel_path"]
    assert up_bucket.upload_order[-1] == fx["manifest_rel_path"]
    assert SENTINEL_BUCKET not in out_up.out
    assert SENTINEL_BUCKET not in out_up.err
    cli_published_manifest = json.loads(up_bucket.store[fx["manifest_rel_path"]].decode("utf-8"))
    assert cli_published_manifest["producer"] == CANONICAL_COLAB_PRODUCER
    assert cli_published_manifest["manifest_checksum"] == compute_oof_manifest_checksum(cli_published_manifest)

    # B2 negative case via CLI --upload: stray universal/serving/stray_pointer.json with valid VM sha -> 0 GCS writes!
    stray_rel = "universal/serving/stray_pointer.json"
    stray_bytes = b'{"serving":"hijacked"}'
    stray_file = fx["outbox_dir"] / stray_rel
    stray_file.parent.mkdir(parents=True, exist_ok=True)
    stray_file.write_bytes(stray_bytes)
    vm_with_stray = json.loads(vm_manifest_path.read_text(encoding="utf-8"))
    vm_with_stray["files"][stray_rel] = {
        "sha256": sha256_bytes(stray_bytes),
        "producer_runtime": fx["runtime"],
    }
    vm_stray_path = tmp_path / "vm_oof_stray.json"
    vm_stray_path.write_text(json.dumps(vm_with_stray), encoding="utf-8")
    stray_argv = [str(vm_stray_path) if x == str(vm_manifest_path) else x for x in argv]
    stray_bucket = FakeGcsBucket(name=SENTINEL_BUCKET)
    assert run_cli([*stray_argv, "--upload"], injected_bucket=stray_bucket) == 1
    out_stray = capsys.readouterr()
    assert stray_bucket.write_calls == []
    assert stray_bucket.store == {}
    assert "outbox_path_outside_allowed_prefix" in out_stray.err

    # Clean up stray file, then test tampered artifact -> 0 GCS writes.
    stray_file.unlink()
    art_rel = fx["manifest"]["windows"][0]["model_metrics"]["LightGBM"]["oof_artifact"]
    (fx["outbox_dir"] / art_rel).write_bytes(b"tampered")
    blocked_bucket = FakeGcsBucket(name=SENTINEL_BUCKET)
    assert run_cli([*argv, "--upload"], injected_bucket=blocked_bucket) == 1
    out_blk = capsys.readouterr()
    assert blocked_bucket.write_calls == []
    assert blocked_bucket.store == {}
    assert SENTINEL_BUCKET not in out_blk.err
    assert "outbox_sha256_mismatch" in out_blk.err


def test_cli_requires_request_json_and_expected_request_sha256_for_both_subcommands():
    # Missing --request-json / --expected-request-sha256 MUST fail argparse (SystemExit code 2).
    with pytest.raises(SystemExit) as exc_oof:
        run_cli(["verify-oof", "--outbox", "/tmp/x", "--vm-sha-manifest", "/tmp/m.json", "--code-tar-commit-sha", "a" * 40])
    assert exc_oof.value.code == 2

    with pytest.raises(SystemExit) as exc_ff:
        run_cli(["verify-full-fit", "--outbox", "/tmp/x", "--vm-sha-manifest", "/tmp/m.json", "--code-tar-commit-sha", "a" * 40])
    assert exc_ff.value.code == 2


# S2 (CR r2): apply_shadow_prefix rejects final targets hitting FORBIDDEN_UPLOAD_PREFIXES!
@pytest.mark.parametrize(
    "rel_path,shadow_prefix",
    [
        ("walk_forward/oof_cohorts/c1/manifest.json", "universal/serving"),
        ("walk_forward/oof_cohorts/c1/manifest.json", "universal/serving/shadow"),
        ("walk_forward/oof_cohorts/c1/manifest.json", "universal/registry"),
        ("serving/pointer.json", "universal"),
    ],
)
def test_s2_apply_shadow_prefix_rejects_forbidden_upload_prefixes(rel_path: str, shadow_prefix: str):
    with pytest.raises(VerificationError) as exc_info:
        apply_shadow_prefix(rel_path, shadow_prefix)
    assert exc_info.value.code == "forbidden_upload_prefix"


def test_s2_publish_rejects_forbidden_shadow_prefix_with_zero_gcs_writes(tmp_path: Path):
    fx = build_full_fit_outbox_fixture(tmp_path)
    verified = _verify_ff(fx)
    bucket = FakeGcsBucket()

    with pytest.raises(VerificationError) as exc_info:
        publish_verified_outbox(verified, bucket=bucket, upload=True, shadow_prefix="universal/serving")
    assert exc_info.value.code == "forbidden_upload_prefix"
    assert bucket.write_calls == []


# S3 (CR r2): run.json producer_runtime validation + C6 _normalize_producer alignment!
def test_s3_normalize_producer_runtime_matches_c6_contract():
    assert normalize_producer_runtime("colab") == "colab"
    assert normalize_producer_runtime("colab-l4-py311") == "colab"
    assert normalize_producer_runtime("colab_a100") == "colab"
    assert normalize_producer_runtime("colab:t4") == "colab"
    assert normalize_producer_runtime("COLAB-L4") == "colab"
    assert normalize_producer_runtime("modal-l4-py311") == "modal"
    assert normalize_producer_runtime("local") == "local"
    assert normalize_producer_runtime(None) is None
    assert normalize_producer_runtime("   ") == ""


def test_s3_cli_validates_run_json_producer_runtime(tmp_path: Path, capsys):
    fx = build_full_fit_outbox_fixture(tmp_path)
    vm_manifest_path = tmp_path / "vm_sha256.json"
    vm_manifest_path.write_text(json.dumps(fx["vm_manifest"]), encoding="utf-8")
    req_path = tmp_path / "full_fit_request.json"
    req_path.write_text(json.dumps(fx["full_fit_request"]), encoding="utf-8")

    def _write_run_meta(name: str, rt: str) -> Path:
        p = tmp_path / name
        p.write_text(
            json.dumps({
                "lock_sha256": "1" * 64,
                "code_tar_sha256": "2" * 64,
                "shim_sha256": "3" * 64,
                "elapsed_s": 55.0,
                "cu_delta": 2.0,
                "producer_runtime": rt,
            }),
            encoding="utf-8",
        )
        return p

    base_argv = [
        "verify-full-fit",
        "--outbox", str(fx["outbox_dir"]),
        "--terminal-path", fx["terminal_rel_path"],
        "--request-json", str(req_path),
        "--expected-request-sha256", fx["full_fit_request_sha256"],
        "--vm-sha-manifest", str(vm_manifest_path),
        "--code-tar-commit-sha", fx["producer_sha"],
    ]

    # 1. Matching colab runtime in run.json (without --expected-runtime) -> PASSES!
    meta_ok = _write_run_meta("run_ok.json", fx["runtime"])
    assert run_cli([*base_argv, "--run-meta-json", str(meta_ok)]) == 0
    capsys.readouterr()

    # 2. run.json producer_runtime disagrees with outbox (without --expected-runtime) -> REJECTED!
    meta_other = _write_run_meta("run_other.json", "colab-a100-py311")
    assert run_cli([*base_argv, "--run-meta-json", str(meta_other)]) == 1
    err_other = json.loads(capsys.readouterr().err)
    assert err_other["code"] in {"mixed_producer_runtime", "unexpected_producer_runtime"}

    # 3. run.json producer_runtime conflicts with --expected-runtime -> REJECTED!
    assert run_cli([*base_argv, "--run-meta-json", str(meta_other), "--expected-runtime", fx["runtime"]]) == 1
    err_conflict = json.loads(capsys.readouterr().err)
    assert err_conflict["code"] == "run_meta_producer_runtime_mismatch"

    # 4. Non-colab runtime in run.json -> REJECTED!
    meta_modal = _write_run_meta("run_modal.json", RUNTIME_MODAL)
    assert run_cli([*base_argv, "--run-meta-json", str(meta_modal)]) == 1
    capsys.readouterr()


# M7 defense-in-depth inside publisher.build_publish_plan
def test_m7_publisher_defense_in_depth_blocks_mutated_poisoned_pt(tmp_path: Path):
    fx = build_full_fit_outbox_fixture(tmp_path)
    verified = _verify_ff(fx)

    # Mutate TabM .pt on disk AFTER verification to inject os.system -> publisher MUST fail closed before upload!
    tabm_rel = fx["terminal_payload"]["stages"]["artifact_lifecycle"]["results"]["TabM"]["artifact_path"]
    (fx["outbox_dir"] / tabm_rel).write_bytes(make_valid_pt_bytes(protocol=2, extra_globals=(("os", "system"),)))

    bucket = FakeGcsBucket()
    with pytest.raises(VerificationError) as exc_info:
        publish_verified_outbox(verified, bucket=bucket, upload=True)
    assert exc_info.value.code == "artifact_pt_forbidden_pickle_global"
    assert bucket.write_calls == []


def test_m7_r1_r2_publisher_blocks_load_from_bytes_and_missing_outbox_dir(tmp_path: Path):
    fx = build_full_fit_outbox_fixture(tmp_path)
    verified = _verify_ff(fx)

    # R1: Mutate TabM .pt on disk to inject torch.storage._load_from_bytes -> publisher MUST fail closed!
    tabm_rel = fx["terminal_payload"]["stages"]["artifact_lifecycle"]["results"]["TabM"]["artifact_path"]
    (fx["outbox_dir"] / tabm_rel).write_bytes(
        make_valid_pt_bytes(protocol=2, extra_globals=(("torch.storage", "_load_from_bytes"),))
    )
    bucket = FakeGcsBucket()
    with pytest.raises(VerificationError) as exc_r1:
        publish_verified_outbox(verified, bucket=bucket, upload=True)
    assert exc_r1.value.code == "artifact_pt_forbidden_pickle_global"
    assert "torch.storage._load_from_bytes" in exc_r1.value.details["forbidden_globals"]
    assert bucket.write_calls == []

    # R2: Forged verified object with outbox_dir=None MUST fail closed (cannot skip M7 bytes gate)!
    forged = dataclasses.replace(verified, outbox_dir=None)  # type: ignore[arg-type]
    with pytest.raises(VerificationError) as exc_r2:
        publish_verified_outbox(forged, bucket=bucket, upload=True)
    assert exc_r2.value.code == "outbox_dir_required"
    assert bucket.write_calls == []


def _import_oof_legacy_resolver():
    """Import canonical R5d resolver directly from `ml-controller/services/oof_npz_safe.py`."""
    from services.oof_npz_safe import is_colab_cohort_manifest, resolve_oof_legacy_mode

    return is_colab_cohort_manifest, resolve_oof_legacy_mode


# R5d (12/16 SA ruling): publisher writes signed `producer: "colab"` into cohort manifest.json;
# controller resolver reads ONLY manifest and resolves strict (`legacy=False`) with zero warnings.
def test_r5d_publisher_writes_signed_producer_to_manifest_and_resolver_treats_as_strict(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
):
    from services.active8_oof_cohort_materializer import load_verified_oof_manifest

    is_colab_cohort_manifest, resolve_oof_legacy_mode = _import_oof_legacy_resolver()

    fx = build_oof_outbox_fixture(tmp_path)
    # Prove VM outbox manifest starts WITHOUT `producer` (real modal_app.py behavior).
    raw_disk_before = json.loads((fx["outbox_dir"] / fx["manifest_rel_path"]).read_text(encoding="utf-8"))
    assert "producer" not in raw_disk_before

    verified = _verify_oof(fx)
    bucket = FakeGcsBucket()
    res = publish_verified_outbox(verified, bucket=bucket, upload=True)

    assert res.dry_run is False
    assert bucket.upload_order[-2] == fx["execution_receipt_rel_path"]
    assert bucket.upload_order[-1] == fx["manifest_rel_path"]

    published_bytes = bucket.store[fx["manifest_rel_path"]]
    published_manifest = json.loads(published_bytes.decode("utf-8"))
    uploaded_receipt = json.loads(bucket.store[fx["execution_receipt_rel_path"]].decode("utf-8"))

    # 1. Published manifest has canonical `producer: "colab"` signed inside `manifest_checksum`.
    assert published_manifest["producer"] == CANONICAL_COLAB_PRODUCER
    assert published_manifest["manifest_checksum"] == compute_oof_manifest_checksum(published_manifest)
    assert published_manifest["manifest_checksum"] == verified.manifest_checksum
    assert published_manifest["manifest_checksum"] == uploaded_receipt["manifest_checksum"]
    assert published_manifest["manifest_checksum"] != raw_disk_before["manifest_checksum"]
    assert uploaded_receipt["file_sha256_map"][fx["manifest_rel_path"]] == sha256_bytes(published_bytes)
    assert uploaded_receipt["verification_summary"]["manifest_producer"] == CANONICAL_COLAB_PRODUCER

    # 2. REAL controller `load_verified_oof_manifest` accepts the published GCS manifest.
    with scoped_source_sha(fx["producer_sha"]):
        loaded, _ = load_verified_oof_manifest(
            fx["manifest_rel_path"],
            bucket=bucket,
            require_formal_lineage=True,
            expected_producer_source_sha=fx["producer_sha"],
        )
    assert loaded["producer"] == CANONICAL_COLAB_PRODUCER
    assert loaded["manifest_checksum"] == published_manifest["manifest_checksum"]

    # 3. Controller resolver reads ONLY manifest -> resolves Colab cohort as strict (`legacy=False`), 0 warning!
    with caplog.at_level(logging.WARNING):
        caplog.clear()
        assert is_colab_cohort_manifest(published_manifest) is True
        assert resolve_oof_legacy_mode(published_manifest, context="r5d_published_colab") is False
    assert not any("oof_npz_producer_unknown_fallback_legacy" in rec.message for rec in caplog.records)

    # 4. Historical pre-Dec Modal manifest without `producer` -> falls back to `legacy=True` + warning.
    legacy_modal_manifest = copy.deepcopy(raw_disk_before)
    legacy_modal_manifest.pop("producer", None)
    legacy_modal_manifest.pop("producer_runtime", None)
    with caplog.at_level(logging.WARNING):
        caplog.clear()
        assert is_colab_cohort_manifest(legacy_modal_manifest) is None
        assert resolve_oof_legacy_mode(legacy_modal_manifest, context="r5d_legacy_modal") is True
    assert any("oof_npz_producer_unknown_fallback_legacy" in rec.message for rec in caplog.records)

    # 5. Local outbox manifest on disk was NOT mutated (keeps idempotent re-verify against VM sha intact).
    raw_disk_after = json.loads((fx["outbox_dir"] / fx["manifest_rel_path"]).read_text(encoding="utf-8"))
    assert "producer" not in raw_disk_after
    assert raw_disk_after == raw_disk_before


# R5d fail-closed publisher gate: missing/invalid/unsigned `producer` MUST block publish with 0 GCS writes.
def test_r5d_publisher_fails_closed_when_manifest_missing_or_invalid_producer(tmp_path: Path):
    fx = build_oof_outbox_fixture(tmp_path)
    verified = _verify_oof(fx)
    base_manifest = json.loads(verified.published_manifest_bytes.decode("utf-8"))

    def _forged_with_manifest(doc: dict, *, resign: bool = True):
        mutated = copy.deepcopy(doc)
        if resign:
            mutated["manifest_checksum"] = compute_oof_manifest_checksum(mutated)
        raw = (json.dumps(mutated, sort_keys=True, indent=2) + "\n").encode("utf-8")
        new_sha_map = dict(verified.file_sha256_map)
        new_sha_map[fx["manifest_rel_path"]] = sha256_bytes(raw)
        new_receipt = copy.deepcopy(verified.execution_receipt)
        new_receipt["manifest_checksum"] = mutated["manifest_checksum"]
        new_receipt["file_sha256_map"] = new_sha_map
        return dataclasses.replace(
            verified,
            manifest_checksum=mutated["manifest_checksum"],
            file_sha256_map=new_sha_map,
            execution_receipt=new_receipt,
            published_manifest_bytes=raw,
        )

    # 1. Missing `producer` key (even if re-signed) -> fail-closed with 0 GCS writes!
    no_producer_doc = copy.deepcopy(base_manifest)
    no_producer_doc.pop("producer")
    bucket = FakeGcsBucket()
    with pytest.raises(VerificationError) as exc_missing:
        publish_verified_outbox(_forged_with_manifest(no_producer_doc), bucket=bucket, upload=True)
    assert exc_missing.value.code == "oof_manifest_producer_missing"
    assert bucket.write_calls == []

    # 2. Blank / None `producer` -> fail-closed with 0 GCS writes!
    for bad_empty in ("", "   ", None):
        empty_doc = copy.deepcopy(base_manifest)
        empty_doc["producer"] = bad_empty
        with pytest.raises(VerificationError) as exc_empty:
            publish_verified_outbox(_forged_with_manifest(empty_doc), bucket=bucket, upload=True)
        assert exc_empty.value.code == "oof_manifest_producer_missing"
    assert bucket.write_calls == []

    # 3. Non-canonical `producer` ("modal", "colab-l4-py311") -> fail-closed with 0 GCS writes!
    for bad_val in ("modal", "colab-l4-py311", 123):
        bad_doc = copy.deepcopy(base_manifest)
        bad_doc["producer"] = bad_val
        with pytest.raises(VerificationError) as exc_bad:
            publish_verified_outbox(_forged_with_manifest(bad_doc), bucket=bucket, upload=True)
        assert exc_bad.value.code == "oof_manifest_producer_invalid"
    assert bucket.write_calls == []

    # 4. `producer: "colab"` added WITHOUT re-signing `manifest_checksum` -> fail-closed!
    unsigned_doc = copy.deepcopy(base_manifest)
    unsigned_doc["manifest_checksum"] = fx["manifest"]["manifest_checksum"]
    with pytest.raises(VerificationError) as exc_unsigned:
        publish_verified_outbox(_forged_with_manifest(unsigned_doc, resign=False), bucket=bucket, upload=True)
    assert exc_unsigned.value.code == "oof_manifest_checksum_mismatch"
    assert bucket.write_calls == []

    # 5. Forged VerifiedOofOutbox with published_manifest_bytes=None -> fail-closed!
    forged_none = dataclasses.replace(verified, published_manifest_bytes=None)  # type: ignore[arg-type]
    with pytest.raises(VerificationError) as exc_none:
        publish_verified_outbox(forged_none, bucket=bucket, upload=True)
    assert exc_none.value.code == "oof_manifest_producer_missing"
    assert bucket.write_calls == []

    # 6. Forged VerifiedOofOutbox with missing/non-colab `verified.producer` -> fail-closed!
    with pytest.raises(VerificationError) as exc_prod_missing:
        publish_verified_outbox(dataclasses.replace(verified, producer=""), bucket=bucket, upload=True)
    assert exc_prod_missing.value.code == "oof_manifest_producer_missing"
    with pytest.raises(VerificationError) as exc_prod_bad:
        publish_verified_outbox(dataclasses.replace(verified, producer="modal"), bucket=bucket, upload=True)
    assert exc_prod_bad.value.code == "oof_manifest_producer_invalid"
    assert bucket.write_calls == []

    # 7. Receipt manifest_checksum disagrees with stamped manifest_checksum -> fail-closed!
    stale_receipt = copy.deepcopy(verified.execution_receipt)
    stale_receipt["manifest_checksum"] = fx["manifest"]["manifest_checksum"]
    with pytest.raises(VerificationError) as exc_rcpt:
        publish_verified_outbox(dataclasses.replace(verified, execution_receipt=stale_receipt), bucket=bucket, upload=True)
    assert exc_rcpt.value.code == "execution_receipt_manifest_checksum_mismatch"
    assert bucket.write_calls == []


# N2 (CR r5) / M15: upload-time TOCTOU sha256 check rejects format-valid replacement after verification!
def test_n2_publisher_rejects_upload_time_toctou_valid_npz_replacement_m15(tmp_path: Path):
    fx = build_oof_outbox_fixture(tmp_path)
    verified = _verify_oof(fx)

    # Locate the very first file-backed item in upload order so failure occurs before ANY GCS write.
    _, plan = build_publish_plan(verified)
    first_file_item = next(item for item in plan if item.inline_bytes is None and item.local_path is not None)
    assert first_file_item.local_path is not None

    # Swap disk file AFTER verification with completely format-valid bytes (passes M7 gate, different sha256).
    if first_file_item.rel_path.endswith(".npz"):
        swapped_bytes = make_valid_extratrees_npz_bytes("TOCTOU_Swapped", "v2")
    elif first_file_item.rel_path.endswith(".json"):
        swapped_bytes = json.dumps({"model_name": "TOCTOU_Swapped", "version": "v2"}, sort_keys=True).encode("utf-8")
    else:
        swapped_bytes = make_valid_pt_bytes()
    assert sha256_bytes(swapped_bytes) != first_file_item.sha256
    first_file_item.local_path.write_bytes(swapped_bytes)

    bucket = FakeGcsBucket()
    with pytest.raises(VerificationError) as exc_info:
        publish_verified_outbox(verified, bucket=bucket, upload=True)
    assert exc_info.value.code == "publish_local_file_mutated"
    assert exc_info.value.details["rel_path"] == first_file_item.rel_path
    assert bucket.write_calls == []
    assert bucket.store == {}

    # Also prove format-valid .npz TOCTOU replacement is rejected at upload time.
    npz_item = next(
        item for item in plan if item.inline_bytes is None and item.local_path is not None and item.rel_path.endswith(".npz")
    )
    assert npz_item.local_path is not None
    # Restore first_file_item first by re-building a fresh fixture.
    fx2 = build_oof_outbox_fixture(tmp_path / "npz_toctou")
    verified2 = _verify_oof(fx2)
    _, plan2 = build_publish_plan(verified2)
    npz_item2 = next(
        item for item in plan2 if item.inline_bytes is None and item.local_path is not None and item.rel_path.endswith(".npz")
    )
    assert npz_item2.local_path is not None
    swapped_npz = make_valid_extratrees_npz_bytes("TOCTOU_Swapped", "v2")
    assert sha256_bytes(swapped_npz) != npz_item2.sha256
    npz_item2.local_path.write_bytes(swapped_npz)
    bucket2 = FakeGcsBucket()
    with pytest.raises(VerificationError) as exc_info2:
        publish_verified_outbox(verified2, bucket=bucket2, upload=True)
    assert exc_info2.value.code == "publish_local_file_mutated"
    assert exc_info2.value.details["rel_path"] == npz_item2.rel_path
    assert npz_item2.rel_path not in bucket2.store


# S8 (CR r5): contract test ensuring common.normalize_producer_runtime agrees with C6 _normalize_producer.
def test_s8_normalize_producer_runtime_agrees_with_c6_monthly_lifecycle():
    from services.r33_monthly_lifecycle import _normalize_producer

    representative_tokens = [
        None,
        "",
        "   ",
        "colab",
        "COLAB",
        "colab-l4-py311",
        "colab_a100",
        "colab:t4",
        "  CoLaB-T4  ",
        "modal",
        "MODAL",
        "modal-l4-py311",
        "modal_h100",
        "modal:cpu",
        "local",
        "colab2",
        "modal2",
        "custom-runtime",
        123,
        ["colab"],
    ]
    for token in representative_tokens:
        assert normalize_producer_runtime(token) == _normalize_producer(token), f"Mismatch on token={token!r}"
