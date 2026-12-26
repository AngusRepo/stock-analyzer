"""Contract tests aligning full-fit request paths between C3 runner and C2 shim (`Card #702 §5`)."""
from __future__ import annotations

import json
from pathlib import Path
import re

import pytest

from scripts.r33_colab.runner.runner import (
    R33ColabRunner,
    RunnerConfig,
    StageItem,
    StagingVerificationError,
    compute_canonical_request_sha256,
)
from scripts.r33_colab.runner.tests.test_runner import (
    FakeColabTransport,
    _make_config_and_inputs,
    _make_grant,
    _make_mini_git_repo,
)
from scripts.r33_colab.runner.transport import sha256_file
from scripts.r33_colab.shim import run_job


def _extract_launcher_entrypoint(launcher_source: str) -> list[str]:
    match = re.search(r"^ENTRYPOINT = (.+)$", launcher_source, re.MULTILINE)
    assert match is not None, "ENTRYPOINT assignment not found in launcher script"
    parsed = json.loads(match.group(1))
    assert isinstance(parsed, list)
    return [str(tok) for tok in parsed]


class TestFullFitRequestPathAlignment:
    """Verify runner and shim agree on full-fit request paths end-to-end (with backward compatibility)."""

    def test_runner_and_shim_agree_on_canonical_full_fit_request_path_end_to_end(self, tmp_path: Path) -> None:
        repo, sha = _make_mini_git_repo(tmp_path)
        cfg, stage_items = _make_config_and_inputs(
            tmp_path,
            repo=repo,
            producer_sha=sha,
            run_mode="full_fit",
            stage="monthly_full_fit",
            run_key="r33-ff-align-canon",
        )
        canonical_req_item = stage_items[1]
        assert canonical_req_item.rel_path == (
            f"walk_forward/oof_cohorts/{cfg.cohort_id}/full_fit/2026-12-16.{cfg.run_key}.request.json"
        )

        transport = FakeColabTransport(
            status_seq=[{"state": "completed", "completed_tasks": ["full_fit"], "outbox_files": []}],
            default_shim_sha256=cfg.shim_sha256,
            default_producer_sha=sha,
        )
        runner = R33ColabRunner(cfg, transport, sleep_fn=lambda _: None)
        res = runner.run(auth_grant=_make_grant(cfg, "g-ff-align"), stage_items=stage_items, session_name="sv-ff-align")
        assert res.status == "completed"

        # 1. Runner injects `--request-path` pointing at the exact bound canonical full-fit request.
        launcher_src = transport.exec_script_contents[f"launch_{cfg.run_key}.py"]
        entrypoint = _extract_launcher_entrypoint(launcher_src)
        assert "--request-path" in entrypoint
        req_flag_idx = entrypoint.index("--request-path")
        expected_remote_req = f"{cfg.remote_root.rstrip('/')}/staged/{canonical_req_item.rel_path}"
        assert entrypoint[req_flag_idx + 1] == expected_remote_req

        # 2. Shim `_resolve_request_path` independently resolves the exact same canonical path
        #    even when `--request-path` is NOT passed.
        staged_dir = tmp_path / "vm_staged"
        staged_req = staged_dir / canonical_req_item.rel_path
        staged_req.parent.mkdir(parents=True, exist_ok=True)
        staged_req.write_bytes(Path(canonical_req_item.local_path).read_bytes())

        resolved_by_shim = run_job._resolve_request_path(staged_dir, "full_fit", cfg.cohort_id)
        assert resolved_by_shim == staged_req
        assert resolved_by_shim.relative_to(staged_dir).as_posix() == canonical_req_item.rel_path

    def test_backward_compat_legacy_full_fit_request_json_in_runner_and_shim(self, tmp_path: Path) -> None:
        repo, sha = _make_mini_git_repo(tmp_path)
        cfg, base_items = _make_config_and_inputs(
            tmp_path,
            repo=repo,
            producer_sha=sha,
            run_mode="full_fit",
            stage="monthly_full_fit",
            run_key="r33-ff-legacy",
        )
        legacy_rel = f"walk_forward/oof_cohorts/{cfg.cohort_id}/full_fit_request.json"
        legacy_items = [
            base_items[0],
            StageItem(
                rel_path=legacy_rel,
                local_path=base_items[1].local_path,
                sha256=base_items[1].sha256,
                category="config",
            ),
            *base_items[2:],
        ]

        transport = FakeColabTransport(
            status_seq=[{"state": "completed", "completed_tasks": ["full_fit"], "outbox_files": []}],
            default_shim_sha256=cfg.shim_sha256,
            default_producer_sha=sha,
        )
        runner = R33ColabRunner(cfg, transport, sleep_fn=lambda _: None)
        res = runner.run(auth_grant=_make_grant(cfg, "g-ff-leg"), stage_items=legacy_items, session_name="sv-ff-leg")
        assert res.status == "completed"

        entrypoint = _extract_launcher_entrypoint(transport.exec_script_contents[f"launch_{cfg.run_key}.py"])
        req_flag_idx = entrypoint.index("--request-path")
        assert entrypoint[req_flag_idx + 1] == f"{cfg.remote_root.rstrip('/')}/staged/{legacy_rel}"

        # Shim fallback also resolves both cohort-scoped and root-level legacy `full_fit_request.json`.
        staged_cohort = tmp_path / "vm_staged_legacy_cohort"
        target_cohort = staged_cohort / legacy_rel
        target_cohort.parent.mkdir(parents=True, exist_ok=True)
        target_cohort.write_bytes(Path(base_items[1].local_path).read_bytes())
        assert run_job._resolve_request_path(staged_cohort, "full_fit", cfg.cohort_id) == target_cohort

        staged_root = tmp_path / "vm_staged_legacy_root"
        target_root = staged_root / "full_fit_request.json"
        target_root.parent.mkdir(parents=True, exist_ok=True)
        target_root.write_bytes(Path(base_items[1].local_path).read_bytes())
        assert run_job._resolve_request_path(staged_root, "full_fit", cfg.cohort_id) == target_root

    def test_dual_staged_canonical_plus_identical_alias_allowed_but_conflicting_alias_rejected(
        self, tmp_path: Path
    ) -> None:
        """Poller `c3_adapter` stages both `full_fit/*.request.json` and identical `full_fit_request.json` alias."""
        repo, sha = _make_mini_git_repo(tmp_path)
        cfg, base_items = _make_config_and_inputs(
            tmp_path,
            repo=repo,
            producer_sha=sha,
            run_mode="full_fit",
            stage="monthly_full_fit",
            run_key="r33-ff-alias",
        )
        alias_rel = f"walk_forward/oof_cohorts/{cfg.cohort_id}/full_fit_request.json"
        identical_alias = StageItem(
            rel_path=alias_rel,
            local_path=base_items[1].local_path,
            sha256=base_items[1].sha256,
            category="config",
        )
        runner = R33ColabRunner(cfg, FakeColabTransport(), sleep_fn=lambda _: None)
        bound_rel, _ = runner._validate_stage_binding([*base_items, identical_alias])
        assert bound_rel == base_items[1].rel_path

        # Conflicting/tampered alias MUST fail closed before opening any VM.
        bad_alias_file = tmp_path / "inputs" / "tampered_full_fit_request.json"
        tampered_doc = {
            "cohort_id": cfg.cohort_id,
            "run_mode": "full_fit",
            "tampered": True,
        }
        tampered_doc["request_sha256"] = compute_canonical_request_sha256(tampered_doc)
        bad_alias_file.write_text(json.dumps(tampered_doc), encoding="utf-8")
        conflicting_alias = StageItem(
            rel_path=alias_rel,
            local_path=bad_alias_file,
            sha256=sha256_file(bad_alias_file),
            category="config",
        )
        with pytest.raises(StagingVerificationError, match="stage_request_ambiguous:conflicting_alias"):
            runner._validate_stage_binding([*base_items, conflicting_alias])

    def test_explicit_request_path_and_custom_non_shim_entrypoint_not_duplicated(self, tmp_path: Path) -> None:
        repo, sha = _make_mini_git_repo(tmp_path)
        base_cfg, stage_items = _make_config_and_inputs(
            tmp_path,
            repo=repo,
            producer_sha=sha,
            run_mode="full_fit",
            stage="monthly_full_fit",
            run_key="r33-ff-explicit",
        )
        explicit_req = f"{base_cfg.remote_root}/staged/{stage_items[1].rel_path}"
        explicit_ep = (
            base_cfg.resolved_venv_python,
            "-m",
            "scripts.r33_colab.shim.run_job",
            "--receipt-output",
            f"{base_cfg.remote_root}/work/execution_receipt.json",
            "--request-path",
            explicit_req,
        )
        cfg_explicit = RunnerConfig(**{**base_cfg.__dict__, "vm_entrypoint": explicit_ep})
        t1 = FakeColabTransport(
            status_seq=[{"state": "completed", "completed_tasks": ["full_fit"], "outbox_files": []}],
            default_shim_sha256=cfg_explicit.shim_sha256,
            default_producer_sha=sha,
        )
        res1 = R33ColabRunner(cfg_explicit, t1, sleep_fn=lambda _: None).run(
            auth_grant=_make_grant(cfg_explicit, "g-exp"),
            stage_items=stage_items,
            session_name="sv-exp",
        )
        assert res1.status == "completed"
        ep1 = _extract_launcher_entrypoint(t1.exec_script_contents[f"launch_{cfg_explicit.run_key}.py"])
        assert ep1.count("--request-path") == 1
        assert ep1[ep1.index("--request-path") + 1] == explicit_req

        # Custom non-shim entrypoint does not receive `--request-path`
        custom_ep = (base_cfg.resolved_venv_python, "-c", "print('ok')")
        custom_ledger = tmp_path / "_test_boot_attempts_custom.jsonl"
        custom_ledger.write_text("", encoding="utf-8")
        cfg_custom = RunnerConfig(
            **{
                **base_cfg.__dict__,
                "run_key": "r33-ff-custom",
                "vm_entrypoint": custom_ep,
                "boot_attempts_ledger": custom_ledger,
            }
        )
        t2 = FakeColabTransport(
            status_seq=[{"state": "completed", "completed_tasks": ["full_fit"], "outbox_files": []}],
            default_shim_sha256=cfg_custom.shim_sha256,
            default_producer_sha=sha,
        )
        res2 = R33ColabRunner(cfg_custom, t2, sleep_fn=lambda _: None).run(
            auth_grant=_make_grant(cfg_custom, "g-cust"),
            stage_items=stage_items,
            session_name="sv-cust",
        )
        assert res2.status == "completed"
        ep2 = _extract_launcher_entrypoint(t2.exec_script_contents[f"launch_{cfg_custom.run_key}.py"])
        assert "--request-path" not in ep2

    def test_negative_missing_or_ambiguous_full_fit_request_fails_closed(self, tmp_path: Path) -> None:
        cohort_id = "r33-2026-12"
        empty_staged = tmp_path / "empty_staged"
        empty_staged.mkdir()

        # 1. Missing request fails closed in shim `_resolve_request_path`
        with pytest.raises(FileNotFoundError, match="r33_request_json_missing:mode=full_fit"):
            run_job._resolve_request_path(empty_staged, "full_fit", cohort_id)

        # 2. Ambiguous `full_fit/*.request.json` fails closed in shim `_resolve_request_path`
        ff_dir = empty_staged / f"walk_forward/oof_cohorts/{cohort_id}/full_fit"
        ff_dir.mkdir(parents=True)
        (ff_dir / "2026-12-04.run1.request.json").write_text("{}", encoding="utf-8")
        (ff_dir / "2026-12-04.run2.request.json").write_text("{}", encoding="utf-8")
        with pytest.raises(ValueError, match="r33_request_json_ambiguous:mode=full_fit"):
            run_job._resolve_request_path(empty_staged, "full_fit", cohort_id)

        # 3. Missing explicit `--request-path` fails closed in `run_job.main`
        missing_path = tmp_path / "does_not_exist.request.json"
        with pytest.raises(FileNotFoundError):
            run_job.main(
                [
                    "--run-mode",
                    "full_fit",
                    "--staged-dir",
                    str(empty_staged),
                    "--outbox-dir",
                    str(tmp_path / "outbox"),
                    "--cohort-id",
                    cohort_id,
                    "--request-path",
                    str(missing_path),
                ]
            )
