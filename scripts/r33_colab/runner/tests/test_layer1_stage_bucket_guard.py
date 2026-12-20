"""Integration tests for Card #781 Must-Fix-1: Mac-side Layer-1 single-source bucket guard.

Verifies `R33ColabRunner.run()` enforces `verify_staged_manifests_single_source_bucket`
BEFORE `create_session` (0 sessions created, 0 VMs launched) and writes zero-leak
`STAGE_RECEIPT.json` + `run.json["stage_bucket_receipt"]`:
1. Single-source staged manifests pass, write `STAGE_RECEIPT.json` + `run.json` summary, and leak 0 bucket names.
2. Multi-bucket staged manifest (e.g. `us_component` on bucket A + second field on bucket B, or second manifest
   file on bucket B) is blocked BEFORE `create_session`, leaves grant unconsumed, writes no `STAGE_RECEIPT.json`,
   and leaks neither bucket name.
3. Missing expected bucket (`gcs_bucket_name=None` and `gcs_bucket=None`) fails closed BEFORE `create_session`
   (never silently skipped).
4. Missing required `<prep_prefix>/prep/manifest.json` fails closed BEFORE `create_session`.
5. C7 `poller/c3_worker.py` passes resolved bucket name into `RunnerConfig.gcs_bucket_name` so poller runs
   walk the exact same Layer-1 guard.
"""
from __future__ import annotations

import json
import os
from pathlib import Path
import types
from typing import Any

import pytest

from scripts.r33_colab.poller.c3_worker import execute_job_spec
from scripts.r33_colab.runner.runner import (
    R33ColabRunner,
    RunnerConfig,
    STAGE_BUCKET_RECEIPT_FILENAME,
    STAGE_BUCKET_RECEIPT_SCHEMA_VERSION,
    StageItem,
    StagingVerificationError,
    compute_canonical_request_sha256,
)
from scripts.r33_colab.runner.tests.test_runner import (
    FakeBucket,
    FakeClock,
    FakeColabTransport,
    _make_config_and_inputs,
    _make_grant,
    _make_mini_git_repo,
)
from scripts.r33_colab.runner.transport import sha256_file

BUCKET_A = "stub-primary-models-bucket-781a"
BUCKET_B = "stub-rogue-second-bucket-781b"


def _write_json(path: Path, payload: Any) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload, sort_keys=True), encoding="utf-8")
    return path


def _write_private_json(path: Path, payload: Any) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    os.chmod(path.parent, 0o700)
    path.write_text(json.dumps(payload, sort_keys=True), encoding="utf-8")
    os.chmod(path, 0o600)
    return path


def _build_stage_items_with_manifests(
    tmp_path: Path,
    *,
    cfg: RunnerConfig,
    req_item: StageItem,
    prep_item: StageItem,
    prep_prefix: str,
    prep_manifest_doc: dict[str, Any] | None,
    extra_manifests: list[tuple[str, dict[str, Any]]] | None = None,
) -> list[StageItem]:
    items: list[StageItem] = [prep_item, req_item]
    if prep_manifest_doc is not None:
        man_path = _write_json(tmp_path / "inputs" / "custom_prep_manifest.json", prep_manifest_doc)
        items.append(
            StageItem(
                rel_path=f"{prep_prefix}/prep/manifest.json",
                local_path=man_path,
                sha256=sha256_file(man_path),
                category="prep",
            )
        )
    for idx, (rel_path, doc) in enumerate(extra_manifests or ()):
        extra_path = _write_json(tmp_path / "inputs" / f"extra_manifest_{idx}.json", doc)
        items.append(
            StageItem(
                rel_path=rel_path,
                local_path=extra_path,
                sha256=sha256_file(extra_path),
                category="sequence",
            )
        )
    return items


class TestLayer1MacStagerSingleSourceBucketGuard:
    def test_single_source_manifests_write_stage_receipt_and_run_json_zero_leak(
        self, tmp_path: Path
    ) -> None:
        """Valid single-source manifests write `STAGE_RECEIPT.json` + `run.json` summary with 0 bucket names."""
        repo, sha = _make_mini_git_repo(tmp_path)
        prep_prefix = "universal/canonical_adjusted_v6/2026-12-19"
        seq_prefix = "universal/sequence_long/2026-12-19"
        cfg, base_items = _make_config_and_inputs(
            tmp_path,
            repo=repo,
            producer_sha=sha,
            run_key="r33-781-layer1-ok",
            gcs_bucket_name=BUCKET_A,
            request_payload_override={
                "prep_gcs_prefix": prep_prefix,
                "sequence_gcs_prefix": seq_prefix,
            },
        )
        prep_item = StageItem(
            rel_path=f"{prep_prefix}/prep/batch_0.npz",
            local_path=base_items[0].local_path,
            sha256=base_items[0].sha256,
            category="prep",
        )
        req_item = base_items[1]
        stage_items = _build_stage_items_with_manifests(
            tmp_path,
            cfg=cfg,
            req_item=req_item,
            prep_item=prep_item,
            prep_prefix=prep_prefix,
            prep_manifest_doc={
                "schema_version": "active8-canonical-adjusted-prep-v3",
                "global_capture": {
                    "us_component": {"gcs_uri": f"gs://{BUCKET_A}/global/us_daily.parquet"},
                    "tw_calendar": {"gcs_uri": f"gs://{BUCKET_A}/global/twse_calendar.json"},
                },
            },
            extra_manifests=[
                (
                    f"{seq_prefix}/prep/sequence_manifest.json",
                    {"source_uri": f"gs://{BUCKET_A}/{seq_prefix}/prep/batch_0.npz"},
                )
            ],
        )

        clock = FakeClock()
        transport = FakeColabTransport(
            status_seq=[{"state": "completed", "completed_tasks": ["ok"], "outbox_files": []}],
            default_shim_sha256=cfg.shim_sha256,
            default_producer_sha=sha,
            clock=clock,
        )
        runner = R33ColabRunner(
            cfg,
            transport,
            gcs_bucket=FakeBucket(name=BUCKET_A),
            sleep_fn=clock.sleep,
            monotonic_fn=clock.monotonic,
            now_fn=clock.now_utc,
        )
        res = runner.run(auth_grant=_make_grant(cfg, "g-l1-ok"), stage_items=stage_items, session_name="sv-l1-ok")
        assert res.status == "completed"
        assert len(transport.new_calls) == 1

        expected_receipt = {
            "schema_version": STAGE_BUCKET_RECEIPT_SCHEMA_VERSION,
            "manifest_count": 2,
            "gs_uri_count": 3,
            "single_source_bucket": True,
        }
        receipt_path = cfg.run_dir / STAGE_BUCKET_RECEIPT_FILENAME
        assert receipt_path.is_file()
        receipt_text = receipt_path.read_text(encoding="utf-8")
        assert BUCKET_A not in receipt_text
        assert json.loads(receipt_text) == expected_receipt

        run_json_path = cfg.run_dir / "run.json"
        run_json_text = run_json_path.read_text(encoding="utf-8")
        assert BUCKET_A not in run_json_text
        run_doc = json.loads(run_json_text)
        assert run_doc["stage_bucket_receipt"] == expected_receipt

    def test_multi_bucket_manifest_blocked_before_create_session_with_zero_leak(
        self, tmp_path: Path
    ) -> None:
        """Second bucket inside staged manifest MUST block `run()` BEFORE `create_session` (0 sessions, 0 leaks)."""
        repo, sha = _make_mini_git_repo(tmp_path)
        prep_prefix = "universal/canonical_adjusted_v6/2026-12-19"
        cfg, base_items = _make_config_and_inputs(
            tmp_path,
            repo=repo,
            producer_sha=sha,
            run_key="r33-781-layer1-multi",
            gcs_bucket_name=BUCKET_A,
            request_payload_override={"prep_gcs_prefix": prep_prefix},
        )
        prep_item = StageItem(
            rel_path=f"{prep_prefix}/prep/batch_0.npz",
            local_path=base_items[0].local_path,
            sha256=base_items[0].sha256,
            category="prep",
        )
        req_item = base_items[1]
        stage_items = _build_stage_items_with_manifests(
            tmp_path,
            cfg=cfg,
            req_item=req_item,
            prep_item=prep_item,
            prep_prefix=prep_prefix,
            prep_manifest_doc={
                "global_capture": {
                    "us_component": {"gcs_uri": f"gs://{BUCKET_A}/global/us_daily.parquet"},
                },
                "rogue_secondary": {
                    "gcs_uri": f"gs://{BUCKET_B}/rogue/other.parquet",
                },
            },
        )

        transport = FakeColabTransport(
            status_seq=[{"state": "completed", "completed_tasks": [], "outbox_files": []}],
            default_shim_sha256=cfg.shim_sha256,
            default_producer_sha=sha,
        )
        runner = R33ColabRunner(cfg, transport, sleep_fn=lambda _: None)
        grant = _make_grant(cfg, "g-l1-multi")

        with pytest.raises(
            StagingVerificationError,
            match="stage_bucket_validation_failed:staged_manifest_bucket_mismatch",
        ) as exc_info:
            runner.run(auth_grant=grant, stage_items=stage_items, session_name="sv-l1-multi")

        # 0 sessions created, 0 VMs launched, AuthGrant unconsumed, no STAGE_RECEIPT.json or run.json written.
        assert transport.new_calls == []
        assert grant.consumed is False
        assert not (cfg.run_dir / STAGE_BUCKET_RECEIPT_FILENAME).exists()
        assert not (cfg.run_dir / "run.json").exists()
        err_msg = str(exc_info.value)
        assert BUCKET_A not in err_msg
        assert BUCKET_B not in err_msg

    def test_second_manifest_file_with_different_bucket_blocked_before_create_session(
        self, tmp_path: Path
    ) -> None:
        """Primary prep manifest on bucket A + secondary sequence manifest on bucket B -> blocked before VM."""
        repo, sha = _make_mini_git_repo(tmp_path)
        prep_prefix = "universal/canonical_adjusted_v6/2026-12-19"
        seq_prefix = "universal/sequence_long/2026-12-19"
        cfg, base_items = _make_config_and_inputs(
            tmp_path,
            repo=repo,
            producer_sha=sha,
            run_key="r33-781-layer1-second-file",
            gcs_bucket_name=BUCKET_A,
            request_payload_override={
                "prep_gcs_prefix": prep_prefix,
                "sequence_gcs_prefix": seq_prefix,
            },
        )
        prep_item = StageItem(
            rel_path=f"{prep_prefix}/prep/batch_0.npz",
            local_path=base_items[0].local_path,
            sha256=base_items[0].sha256,
            category="prep",
        )
        stage_items = _build_stage_items_with_manifests(
            tmp_path,
            cfg=cfg,
            req_item=base_items[1],
            prep_item=prep_item,
            prep_prefix=prep_prefix,
            prep_manifest_doc={
                "global_capture": {"us_component": {"gcs_uri": f"gs://{BUCKET_A}/global/us.parquet"}},
            },
            extra_manifests=[
                (
                    f"{seq_prefix}/prep/sequence_manifest.json",
                    {"source_uri": f"gs://{BUCKET_B}/{seq_prefix}/prep/batch_0.npz"},
                )
            ],
        )

        transport = FakeColabTransport(
            status_seq=[{"state": "completed", "completed_tasks": [], "outbox_files": []}],
            default_shim_sha256=cfg.shim_sha256,
            default_producer_sha=sha,
        )
        runner = R33ColabRunner(cfg, transport, sleep_fn=lambda _: None)
        with pytest.raises(StagingVerificationError, match="staged_manifest_bucket_mismatch") as exc_info:
            runner.run(auth_grant=_make_grant(cfg, "g-l1-2nd"), stage_items=stage_items, session_name="sv-l1-2nd")

        assert transport.new_calls == []
        assert BUCKET_A not in str(exc_info.value)
        assert BUCKET_B not in str(exc_info.value)

    def test_missing_expected_bucket_fails_closed_before_create_session(self, tmp_path: Path) -> None:
        """Fail-closed: when Mac has `gcs_bucket_name=None` (and no `gcs_bucket.name`), MUST raise, NEVER skip."""
        repo, sha = _make_mini_git_repo(tmp_path)
        cfg, stage_items = _make_config_and_inputs(
            tmp_path,
            repo=repo,
            producer_sha=sha,
            run_key="r33-781-layer1-nobucket",
            gcs_bucket_name=None,
        )
        assert cfg.gcs_bucket_name is None

        transport = FakeColabTransport(
            status_seq=[{"state": "completed", "completed_tasks": [], "outbox_files": []}],
            default_shim_sha256=cfg.shim_sha256,
            default_producer_sha=sha,
        )
        runner = R33ColabRunner(cfg, transport, gcs_bucket=None, sleep_fn=lambda _: None)
        grant = _make_grant(cfg, "g-l1-nobucket")

        with pytest.raises(StagingVerificationError, match="^staged_bucket_expected_bucket_missing$"):
            runner.run(auth_grant=grant, stage_items=stage_items, session_name="sv-l1-nobucket")

        assert transport.new_calls == []
        assert grant.consumed is False
        assert not (cfg.run_dir / STAGE_BUCKET_RECEIPT_FILENAME).exists()

    def test_missing_required_prep_manifest_fails_closed_before_create_session(self, tmp_path: Path) -> None:
        """Fail-closed: missing `<prep_prefix>/prep/manifest.json` MUST raise `staged_manifests_missing` before VM."""
        repo, sha = _make_mini_git_repo(tmp_path)
        prep_prefix = "universal/canonical_adjusted_v6/2026-12-19"
        cfg, base_items = _make_config_and_inputs(
            tmp_path,
            repo=repo,
            producer_sha=sha,
            run_key="r33-781-layer1-missing-manifest",
            gcs_bucket_name=BUCKET_A,
            request_payload_override={"prep_gcs_prefix": prep_prefix},
        )
        prep_item = StageItem(
            rel_path=f"{prep_prefix}/prep/batch_0.npz",
            local_path=base_items[0].local_path,
            sha256=base_items[0].sha256,
            category="prep",
        )
        stage_items = _build_stage_items_with_manifests(
            tmp_path,
            cfg=cfg,
            req_item=base_items[1],
            prep_item=prep_item,
            prep_prefix=prep_prefix,
            prep_manifest_doc=None,
        )

        transport = FakeColabTransport(
            status_seq=[{"state": "completed", "completed_tasks": [], "outbox_files": []}],
            default_shim_sha256=cfg.shim_sha256,
            default_producer_sha=sha,
        )
        runner = R33ColabRunner(cfg, transport, sleep_fn=lambda _: None)

        with pytest.raises(
            StagingVerificationError,
            match="stage_bucket_validation_failed:staged_manifests_missing",
        ):
            runner.run(auth_grant=_make_grant(cfg, "g-l1-noman"), stage_items=stage_items, session_name="sv-l1-noman")

        assert transport.new_calls == []
        assert not (cfg.run_dir / STAGE_BUCKET_RECEIPT_FILENAME).exists()

    def test_c3_worker_passes_gcs_bucket_name_into_runner_config_for_layer1(self, tmp_path: Path) -> None:
        """C7 `poller/c3_worker.py` forwards secrets bucket name into `RunnerConfig.gcs_bucket_name`."""
        cohort_id = "r33-2026-12"
        run_key = "r33-781-c3w-bucket"
        req_unsigned = {
            "cohort_id": cohort_id,
            "prep_gcs_prefix": "universal",
        }
        req_sha = compute_canonical_request_sha256(req_unsigned)
        req_doc = {**req_unsigned, "request_sha256": req_sha}
        req_rel = f"walk_forward/oof_cohorts/{cohort_id}/oof_request.json"
        req_file = _write_private_json(tmp_path / "staged" / "oof_request.json", req_doc)

        private_dir = tmp_path / "private_poller"
        secrets_path = private_dir / "secrets.json"
        _write_private_json(
            secrets_path,
            {
                "gcs_models_bucket": BUCKET_A,
                "discord_webhook_url": "https://discord.com/api/webhooks/111111111111111111/stub-token-781",
            },
        )
        manifest_path = private_dir / "stage_items_manifest.json"
        _write_private_json(
            manifest_path,
            {
                "run_key": run_key,
                "cohort_id": cohort_id,
                "request_sha256": req_sha,
                "request_path": req_rel,
                "items": [
                    {
                        "rel_path": req_rel,
                        "local_path": str(req_file),
                        "sha256": sha256_file(req_file),
                        "category": "config",
                    }
                ],
            },
        )
        lock_receipt = _write_json(tmp_path / "lock_receipt.json", {"image_id": "im-test"})
        status_path = private_dir / "worker_status.json"
        job_spec_path = private_dir / "job_spec.json"
        _write_private_json(
            job_spec_path,
            {
                "mode": "run",
                "run_key": run_key,
                "cohort_id": cohort_id,
                "request_kind": "oof",
                "request_path": req_rel,
                "stage": "monthly_oof",
                "producer_source_sha": "a" * 40,
                "request_sha256": req_sha,
                "lock_sha256": "b" * 64,
                "shim_sha256": "c" * 64,
                "lock_receipt_path": str(lock_receipt),
                "repo_root": str(tmp_path),
                "runs_root": str(tmp_path / "runs"),
                "session_id": "sv-c3w-781",
                "secrets_config_path": str(secrets_path),
                "stage_items_manifest": str(manifest_path),
                "c3_grant": {
                    "grant_id": "grant-c3w-781",
                    "run_key": run_key,
                    "request_sha256": req_sha,
                    "authorized_by": "AngusRepo",
                    "authorized_at": "2026-12-20T00:00:00+00:00",
                    "grant_kind": "initial",
                },
                "status_path": str(status_path),
            },
        )

        captured: list[RunnerConfig] = []

        class _FakeRunner:
            def __init__(self, *, config: RunnerConfig, transport: Any, heartbeat_writer: Any = None, on_alert: Any = None) -> None:
                captured.append(config)

            def run(self, **kwargs: Any) -> Any:
                return type(
                    "_Res",
                    (),
                    {
                        "status": "completed",
                        "cu_summary": {"total_effective_cu": 1.0},
                        "alerts": [],
                        "detail": "ok",
                    },
                )()

        fake_mod = types.SimpleNamespace(
            RunnerConfig=RunnerConfig,
            R33ColabRunner=_FakeRunner,
            ColabTransport=lambda **kw: kw,
            GcsHeartbeatWriter=lambda bucket, **kw: {"bucket": bucket, **kw},
            AuthGrant=lambda **kw: kw,
            StageItem=StageItem,
        )

        rc = execute_job_spec(
            job_spec_path,
            runner_module_loader=lambda: fake_mod,
            gcs_bucket_loader=lambda name: FakeBucket(name=name),
        )
        assert rc == 0
        assert len(captured) == 1
        assert captured[0].gcs_bucket_name == BUCKET_A
        assert BUCKET_A in captured[0].extra_secrets_to_redact
        assert BUCKET_A not in status_path.read_text(encoding="utf-8")
