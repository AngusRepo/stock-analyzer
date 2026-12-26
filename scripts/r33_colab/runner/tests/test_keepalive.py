"""Unit tests for C3 runner Jupyter kernel keepalive and default shim-aligned outbox allowlist (`board#781`)."""
from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

from scripts.r33_colab.runner.outbox_filter import (
    compute_allowed_outbox_prefixes_sha256,
    derive_allowed_outbox_prefixes_from_shim,
)
from scripts.r33_colab.runner.runner import (
    DEFAULT_KEEPALIVE_TIMEOUT_S,
    KEEPALIVE_SCRIPT_FILENAME,
    R33ColabRunner,
    RunnerConfig,
    StageItem,
    StagingVerificationError,
)
from scripts.r33_colab.runner.tests.test_runner import (
    FakeBucket,
    FakeClock,
    FakeColabTransport,
    _make_config_and_inputs,
    _make_grant,
    _make_mini_git_repo,
)
from scripts.r33_colab.runner.transport import TransportError, sha256_bytes


def _read_ledger_events(run_dir: Path, event_name: str | None = None) -> list[dict[str, Any]]:
    ledger_path = run_dir / "cu_ledger.jsonl"
    assert ledger_path.is_file()
    rows = [
        json.loads(line)
        for line in ledger_path.read_text(encoding="utf-8").splitlines()
        if line.strip()
    ]
    if event_name is None:
        return rows
    return [row for row in rows if row.get("event") == event_name]


class KeepaliveScriptTransport(FakeColabTransport):
    """Fake transport allowing deterministic per-poll keepalive outcomes and call inspection."""

    def __init__(
        self,
        *,
        keepalive_outcomes: list[tuple[int | None, bool, str, str] | Exception] | None = None,
        vanish_on_keepalive_fail_index: int | None = None,
        keepalive_advance_s: float = 0.25,
        **kwargs: Any,
    ) -> None:
        super().__init__(**kwargs)
        self.keepalive_outcomes = list(keepalive_outcomes or [])
        self.vanish_on_keepalive_fail_index = vanish_on_keepalive_fail_index
        self.keepalive_advance_s = keepalive_advance_s
        self.keepalive_calls: list[dict[str, Any]] = []
        self._keepalive_idx = 0
        self._keepalive_fail_count = 0

    def exec_script(
        self, session_name: str, script_path: Path, *, timeout: float
    ) -> tuple[int | None, bool, str, str]:
        p = Path(script_path)
        if p.name != KEEPALIVE_SCRIPT_FILENAME:
            return super().exec_script(session_name, script_path, timeout=timeout)

        self.exec_scripts.append(p.name)
        src = p.read_text(encoding="utf-8")
        self.exec_script_contents[p.name] = src
        self.keepalive_calls.append(
            {
                "session_name": session_name,
                "script_path": str(p),
                "timeout": timeout,
                "content": src,
            }
        )
        if self.clock is not None:
            self.clock.advance(self.keepalive_advance_s)

        if self.keepalive_outcomes:
            idx = min(self._keepalive_idx, len(self.keepalive_outcomes) - 1)
            self._keepalive_idx += 1
            outcome = self.keepalive_outcomes[idx]
        else:
            outcome = (0, False, "r33_keepalive_ok\n", "")

        if isinstance(outcome, Exception):
            self._keepalive_fail_count += 1
            if (
                self.vanish_on_keepalive_fail_index is not None
                and self._keepalive_fail_count >= self.vanish_on_keepalive_fail_index
                and session_name in self.active_sessions
            ):
                self.active_sessions.remove(session_name)
            raise outcome

        rc, timed_out, out, err = outcome
        if timed_out or rc != 0:
            self._keepalive_fail_count += 1
            if (
                self.vanish_on_keepalive_fail_index is not None
                and self._keepalive_fail_count >= self.vanish_on_keepalive_fail_index
                and session_name in self.active_sessions
            ):
                self.active_sessions.remove(session_name)
        return rc, timed_out, out, err


class TestKernelKeepalive:
    """Verify board#781 Issue 3: poll-loop Jupyter kernel keepalive, ledger & shared session_lost path."""

    def test_config_defaults_enable_keepalive_with_30s_timeout(self, tmp_path: Path) -> None:
        repo, sha = _make_mini_git_repo(tmp_path)
        cfg, _ = _make_config_and_inputs(tmp_path, repo=repo, producer_sha=sha, run_key="r33-ka-defaults")
        assert cfg.keepalive_enabled is True
        assert cfg.keepalive_timeout_s == DEFAULT_KEEPALIVE_TIMEOUT_S == 30

    def test_normal_multi_poll_executes_keepalive_and_records_ledger(self, tmp_path: Path) -> None:
        repo, sha = _make_mini_git_repo(tmp_path)
        base_cfg, stage_items = _make_config_and_inputs(tmp_path, repo=repo, producer_sha=sha, run_key="r33-ka-ok")
        cfg = RunnerConfig(**{**base_cfg.__dict__, "keepalive_timeout_s": 25})
        clock = FakeClock()
        transport = KeepaliveScriptTransport(
            status_seq=[
                {"state": "running", "completed_tasks": ["w0"], "outbox_files": []},
                {"state": "running", "completed_tasks": ["w0", "w1"], "outbox_files": []},
                {"state": "completed", "completed_tasks": ["w0", "w1", "w2"], "outbox_files": []},
            ],
            default_shim_sha256=cfg.shim_sha256,
            default_producer_sha=sha,
            clock=clock,
            keepalive_advance_s=0.4,
        )
        runner = R33ColabRunner(
            cfg,
            transport,
            sleep_fn=clock.sleep,
            monotonic_fn=clock.monotonic,
            now_fn=clock.now_utc,
        )
        res = runner.run(auth_grant=_make_grant(cfg, "g-ka-ok"), stage_items=stage_items, session_name="sv-ka-ok")
        assert res.status == "completed"
        assert len(transport.keepalive_calls) == 2
        assert all(call["timeout"] == 25 for call in transport.keepalive_calls)
        assert all("r33_keepalive_ok" in call["content"] for call in transport.keepalive_calls)

        ka_events = _read_ledger_events(cfg.run_dir, "poll_keepalive")
        assert len(ka_events) == 2
        for expected_poll, ev in enumerate(ka_events, start=1):
            assert ev["poll"] == expected_poll
            assert ev["session_name"] == "sv-ka-ok"
            assert ev["ok"] is True
            assert ev["rc"] == 0
            assert ev["timed_out"] is False
            assert ev["elapsed_s"] == 0.4
            assert ev["error"] is None
            assert isinstance(ev["ts"], str) and ev["ts"]

    def test_keepalive_consecutive_transport_errors_trigger_session_lost_and_cleanup(
        self, tmp_path: Path
    ) -> None:
        repo, sha = _make_mini_git_repo(tmp_path)
        cfg, stage_items = _make_config_and_inputs(tmp_path, repo=repo, producer_sha=sha, run_key="r33-ka-lost-exc")
        clock = FakeClock()
        bucket = FakeBucket()
        alerts = []
        transport = KeepaliveScriptTransport(
            status_seq=[
                {"state": "running", "completed_tasks": ["w0"], "outbox_files": []},
                {"state": "running", "completed_tasks": ["w0"], "outbox_files": []},
            ],
            keepalive_outcomes=[
                TransportError("ws closed gs://secret-bucket-leak/x Bearer tok_1234567890"),
                TransportError("kernel gone"),
            ],
            vanish_on_keepalive_fail_index=2,
            default_shim_sha256=cfg.shim_sha256,
            default_producer_sha=sha,
            clock=clock,
        )
        runner = R33ColabRunner(
            cfg,
            transport,
            gcs_bucket=bucket,
            on_alert=alerts.append,
            sleep_fn=clock.sleep,
            monotonic_fn=clock.monotonic,
            now_fn=clock.now_utc,
        )
        res = runner.run(auth_grant=_make_grant(cfg, "g-ka-lost"), stage_items=stage_items, session_name="sv-ka-lost")
        assert res.status == "session_lost"
        assert len(transport.keepalive_calls) == 2
        assert ("sv-ka-lost", True) in transport.stop_calls

        lost_alerts = [a for a in alerts if a.code == "session_lost"]
        assert len(lost_alerts) == 1
        assert lost_alerts[0].details["error_source"] == "kernel_keepalive"
        assert lost_alerts[0].details["consecutive_errors"] == 2

        hb_doc = json.loads(next(iter(bucket.objects.values())).decode("utf-8"))
        assert hb_doc["stage"] == "session_lost"

        ka_events = _read_ledger_events(cfg.run_dir, "poll_keepalive")
        assert len(ka_events) == 2
        assert ka_events[0]["ok"] is False
        assert ka_events[0]["rc"] is None
        assert ka_events[0]["timed_out"] is False
        assert "secret-bucket-leak" not in str(ka_events[0]["error"])
        assert "tok_1234567890" not in str(ka_events[0]["error"])
        assert ka_events[1]["ok"] is False

    def test_keepalive_rc_nonzero_and_timeout_trigger_session_lost(self, tmp_path: Path) -> None:
        repo, sha = _make_mini_git_repo(tmp_path)
        cfg, stage_items = _make_config_and_inputs(tmp_path, repo=repo, producer_sha=sha, run_key="r33-ka-rc-to")
        clock = FakeClock()
        alerts = []
        transport = KeepaliveScriptTransport(
            status_seq=[
                {"state": "running", "completed_tasks": ["w0"], "outbox_files": []},
                {"state": "running", "completed_tasks": ["w0"], "outbox_files": []},
            ],
            keepalive_outcomes=[
                (1, False, "", "kernel died"),
                (None, True, "", ""),
            ],
            vanish_on_keepalive_fail_index=2,
            default_shim_sha256=cfg.shim_sha256,
            default_producer_sha=sha,
            clock=clock,
        )
        runner = R33ColabRunner(
            cfg,
            transport,
            on_alert=alerts.append,
            sleep_fn=clock.sleep,
            monotonic_fn=clock.monotonic,
            now_fn=clock.now_utc,
        )
        res = runner.run(auth_grant=_make_grant(cfg, "g-ka-rcto"), stage_items=stage_items, session_name="sv-ka-rcto")
        assert res.status == "session_lost"
        assert any(a.code == "session_lost" and a.details["error_source"] == "kernel_keepalive" for a in alerts)

        ka_events = _read_ledger_events(cfg.run_dir, "poll_keepalive")
        assert len(ka_events) == 2
        assert ka_events[0]["ok"] is False
        assert ka_events[0]["rc"] == 1
        assert ka_events[0]["timed_out"] is False
        assert "keepalive_rc_nonzero:rc=1" in str(ka_events[0]["error"])
        assert ka_events[1]["ok"] is False
        assert ka_events[1]["rc"] is None
        assert ka_events[1]["timed_out"] is True
        assert "keepalive_timeout" in str(ka_events[1]["error"])

    def test_keepalive_shares_consecutive_errors_counter_with_status_download(
        self, tmp_path: Path
    ) -> None:
        """Poll 1 `status_download` error + Poll 2 `keepalive` error MUST reach threshold=2 together."""
        repo, sha = _make_mini_git_repo(tmp_path)
        cfg, stage_items = _make_config_and_inputs(tmp_path, repo=repo, producer_sha=sha, run_key="r33-ka-shared")
        clock = FakeClock()
        alerts = []
        transport = KeepaliveScriptTransport(
            status_seq=[
                TransportError("transient status download 502"),
                {"state": "running", "completed_tasks": ["w0"], "outbox_files": []},
            ],
            keepalive_outcomes=[
                (None, True, "", ""),
            ],
            vanish_on_keepalive_fail_index=1,
            default_shim_sha256=cfg.shim_sha256,
            default_producer_sha=sha,
            clock=clock,
        )
        runner = R33ColabRunner(
            cfg,
            transport,
            on_alert=alerts.append,
            sleep_fn=clock.sleep,
            monotonic_fn=clock.monotonic,
            now_fn=clock.now_utc,
        )
        res = runner.run(auth_grant=_make_grant(cfg, "g-ka-shared"), stage_items=stage_items, session_name="sv-ka-shared")
        assert res.status == "session_lost"
        assert len(transport.keepalive_calls) == 1
        lost_alerts = [a for a in alerts if a.code == "session_lost"]
        assert len(lost_alerts) == 1
        assert lost_alerts[0].details["error_source"] == "kernel_keepalive"
        assert lost_alerts[0].details["consecutive_errors"] == 2

        # Reverse order: Poll 1 keepalive failure (streak=1) + Poll 2 status_download failure (streak=2 -> session_lost).
        cfg2, items2 = _make_config_and_inputs(tmp_path, repo=repo, producer_sha=sha, run_key="r33-ka-shared-rev")
        clock2 = FakeClock(start_epoch=clock.epoch + 1800.0)
        alerts2 = []
        transport2 = KeepaliveScriptTransport(
            status_seq=[
                {"state": "running", "completed_tasks": ["w0"], "outbox_files": []},
                TransportError("status download failed after keepalive err"),
            ],
            keepalive_outcomes=[(1, False, "", "temporary hiccup")],
            vanish_session_on_status_error=True,
            default_shim_sha256=cfg2.shim_sha256,
            default_producer_sha=sha,
            clock=clock2,
        )
        runner2 = R33ColabRunner(
            cfg2,
            transport2,
            on_alert=alerts2.append,
            sleep_fn=clock2.sleep,
            monotonic_fn=clock2.monotonic,
            now_fn=clock2.now_utc,
        )
        res2 = runner2.run(auth_grant=_make_grant(cfg2, "g-ka-rev"), stage_items=items2, session_name="sv-ka-rev")
        assert res2.status == "session_lost"
        lost_alerts2 = [a for a in alerts2 if a.code == "session_lost"]
        assert len(lost_alerts2) == 1
        assert lost_alerts2[0].details["error_source"] == "status_download"
        assert lost_alerts2[0].details["consecutive_errors"] == 2

    def test_keepalive_single_failure_then_success_resets_counter_no_false_session_lost(
        self, tmp_path: Path
    ) -> None:
        repo, sha = _make_mini_git_repo(tmp_path)
        cfg, stage_items = _make_config_and_inputs(tmp_path, repo=repo, producer_sha=sha, run_key="r33-ka-recover")
        clock = FakeClock()
        alerts = []
        transport = KeepaliveScriptTransport(
            status_seq=[
                {"state": "running", "completed_tasks": ["w0"], "outbox_files": []},
                {"state": "running", "completed_tasks": ["w0", "w1"], "outbox_files": []},
                {"state": "running", "completed_tasks": ["w0", "w1"], "outbox_files": []},
                {"state": "completed", "completed_tasks": ["w0", "w1", "w2"], "outbox_files": []},
            ],
            keepalive_outcomes=[
                TransportError("transient ws hiccup #1"),
                (0, False, "r33_keepalive_ok\n", ""),
                (1, False, "", "transient rc=1 #2 after reset"),
            ],
            default_shim_sha256=cfg.shim_sha256,
            default_producer_sha=sha,
            clock=clock,
        )
        runner = R33ColabRunner(
            cfg,
            transport,
            on_alert=alerts.append,
            sleep_fn=clock.sleep,
            monotonic_fn=clock.monotonic,
            now_fn=clock.now_utc,
        )
        res = runner.run(auth_grant=_make_grant(cfg, "g-ka-rec"), stage_items=stage_items, session_name="sv-ka-rec")
        assert res.status == "completed"
        assert not any(a.code == "session_lost" for a in alerts)
        assert len(transport.keepalive_calls) == 3
        # Poll 1 fail -> Poll 2 ok (resets streak to 0) -> Poll 3 fail (streak=1 < 2):
        # Liveness-streak `list_sessions()` MUST NOT be triggered; only pre-create (1) +
        # 4 per-poll foreign-VM checks (Card #921) + post-stop verify (1) = 6.
        assert transport.sessions_checks == 6

        ka_events = _read_ledger_events(cfg.run_dir, "poll_keepalive")
        assert [ev["ok"] for ev in ka_events] == [False, True, False]

    def test_keepalive_disabled_skips_exec_script_and_ledger(self, tmp_path: Path) -> None:
        repo, sha = _make_mini_git_repo(tmp_path)
        base_cfg, stage_items = _make_config_and_inputs(tmp_path, repo=repo, producer_sha=sha, run_key="r33-ka-off")
        cfg = RunnerConfig(**{**base_cfg.__dict__, "keepalive_enabled": False})
        clock = FakeClock()
        transport = KeepaliveScriptTransport(
            status_seq=[
                {"state": "running", "completed_tasks": ["w0"], "outbox_files": []},
                {"state": "completed", "completed_tasks": ["w0"], "outbox_files": []},
            ],
            default_shim_sha256=cfg.shim_sha256,
            default_producer_sha=sha,
            clock=clock,
        )
        runner = R33ColabRunner(
            cfg,
            transport,
            sleep_fn=clock.sleep,
            monotonic_fn=clock.monotonic,
            now_fn=clock.now_utc,
        )
        res = runner.run(auth_grant=_make_grant(cfg, "g-ka-off"), stage_items=stage_items, session_name="sv-ka-off")
        assert res.status == "completed"
        assert transport.keepalive_calls == []
        assert _read_ledger_events(cfg.run_dir, "poll_keepalive") == []

    def test_keepalive_failing_emits_alert_once_when_session_alive_and_resets_after_recovery(
        self, tmp_path: Path
    ) -> None:
        """Should-2: emit `keepalive_failing` once per failure streak while session is alive, reset on ok."""
        repo, sha = _make_mini_git_repo(tmp_path)
        cfg, stage_items = _make_config_and_inputs(tmp_path, repo=repo, producer_sha=sha, run_key="r33-ka-alert")
        clock = FakeClock()
        alerts = []
        # threshold = 2:
        # Poll 1: fail (streak=1) -> no alert
        # Poll 2: fail (streak=2, session alive) -> emit `keepalive_failing` (#1)
        # Poll 3: fail (streak=3, session alive) -> suppressed (already alerted)
        # Poll 4: ok -> reset streak & alert flag
        # Poll 5: fail (streak=1) -> no alert
        # Poll 6: fail (streak=2, session alive) -> emit `keepalive_failing` (#2)
        # Poll 7: completed
        transport = KeepaliveScriptTransport(
            status_seq=[
                {"state": "running", "completed_tasks": ["w0"], "outbox_files": []},
                {"state": "running", "completed_tasks": ["w0"], "outbox_files": []},
                {"state": "running", "completed_tasks": ["w0"], "outbox_files": []},
                {"state": "running", "completed_tasks": ["w0", "w1"], "outbox_files": []},
                {"state": "running", "completed_tasks": ["w0", "w1"], "outbox_files": []},
                {"state": "running", "completed_tasks": ["w0", "w1"], "outbox_files": []},
                {"state": "completed", "completed_tasks": ["w0", "w1", "w2"], "outbox_files": []},
            ],
            keepalive_outcomes=[
                (1, False, "", "ka err 1"),
                (1, False, "", "ka err 2"),
                (None, True, "", ""),
                (0, False, "r33_keepalive_ok\n", ""),
                (1, False, "", "ka err 4"),
                (1, False, "", "ka err 5"),
            ],
            vanish_on_keepalive_fail_index=None,
            default_shim_sha256=cfg.shim_sha256,
            default_producer_sha=sha,
            clock=clock,
        )
        runner = R33ColabRunner(
            cfg,
            transport,
            on_alert=alerts.append,
            sleep_fn=clock.sleep,
            monotonic_fn=clock.monotonic,
            now_fn=clock.now_utc,
        )
        res = runner.run(auth_grant=_make_grant(cfg, "g-ka-alert"), stage_items=stage_items, session_name="sv-ka-alert")
        assert res.status == "completed"
        ka_alerts = [a for a in alerts if a.code == "keepalive_failing"]
        assert len(ka_alerts) == 2
        assert ka_alerts[0].details["error_source"] == "kernel_keepalive"
        assert ka_alerts[0].details["consecutive_errors"] == 2
        assert ka_alerts[0].details["poll"] == 2
        assert ka_alerts[1].details["poll"] == 6
        assert not any(a.code == "session_lost" for a in alerts)

    def test_keepalive_always_overwrites_stale_contaminated_script(self, tmp_path: Path) -> None:
        """Nit-1: `_run_poll_keepalive` MUST overwrite pre-existing `keepalive.py` on every run."""
        repo, sha = _make_mini_git_repo(tmp_path)
        cfg, stage_items = _make_config_and_inputs(tmp_path, repo=repo, producer_sha=sha, run_key="r33-ka-overwrite")
        cfg.stage_dir.mkdir(parents=True, exist_ok=True)
        stale_script = cfg.stage_dir / KEEPALIVE_SCRIPT_FILENAME
        stale_script.write_text('raise RuntimeError("stale_contaminated_keepalive")\n', encoding="utf-8")

        clock = FakeClock()
        transport = KeepaliveScriptTransport(
            status_seq=[
                {"state": "running", "completed_tasks": ["w0"], "outbox_files": []},
                {"state": "completed", "completed_tasks": ["w0"], "outbox_files": []},
            ],
            default_shim_sha256=cfg.shim_sha256,
            default_producer_sha=sha,
            clock=clock,
        )
        runner = R33ColabRunner(
            cfg,
            transport,
            sleep_fn=clock.sleep,
            monotonic_fn=clock.monotonic,
            now_fn=clock.now_utc,
        )
        res = runner.run(auth_grant=_make_grant(cfg, "g-ka-ow"), stage_items=stage_items, session_name="sv-ka-ow")
        assert res.status == "completed"
        assert len(transport.keepalive_calls) == 1
        assert transport.keepalive_calls[0]["content"] == 'print("r33_keepalive_ok")\n'
        assert stale_script.read_text(encoding="utf-8") == 'print("r33_keepalive_ok")\n'


class TestRunnerDefaultOutboxAllowlistIntegration:
    """End-to-end runner check that default C3 allowlist accepts `universal/<slug>/` and blocks prod serving/registry."""

    def test_runner_syncs_universal_non_tree_artifacts_and_blocks_serving_registry(
        self, tmp_path: Path
    ) -> None:
        repo, sha = _make_mini_git_repo(tmp_path)
        prep_prefix = "shadow_a_prep"
        target_models = ("TabM", "ALSTM", "TimeXer", "TimesFM")
        base_cfg, base_items = _make_config_and_inputs(
            tmp_path,
            repo=repo,
            producer_sha=sha,
            run_key="r33-outbox-univ",
            run_mode="full_fit",
            request_payload_override={
                "prep_gcs_prefix": prep_prefix,
                "gcs_prefix": prep_prefix,
                "release_training_contract": {"models": list(target_models)},
            },
        )
        stage_items = [
            StageItem(
                rel_path=f"{prep_prefix}/prep/batch_0.npz",
                local_path=base_items[0].local_path,
                sha256=base_items[0].sha256,
                category="prep",
            ),
            *base_items[1:],
        ]
        cfg = RunnerConfig(
            **{
                **base_cfg.__dict__,
                "prep_prefix": prep_prefix,
                "allowed_outbox_prefixes": None,
                "release_models": target_models,
            }
        )
        assert "universal/tabm/" in cfg.resolved_allowed_outbox_prefixes
        assert "universal/timesfm/" in cfg.resolved_allowed_outbox_prefixes
        assert "universal/lightgbm/" not in cfg.resolved_allowed_outbox_prefixes
        assert "universal/serving/" not in cfg.resolved_allowed_outbox_prefixes
        assert "universal/registry/" not in cfg.resolved_allowed_outbox_prefixes

        payloads = {
            "universal/tabm/v20261206.pt": b"tabm-weights",
            "universal/alstm/v20261206.pt": b"alstm-weights",
            "universal/timexer/v20261206.pt": b"timexer-weights",
            "universal/timesfm/v20261206.pt": b"timesfm-weights",
            "universal/serving/forbidden_model.txt": b"must-not-download",
            "universal/registry/active_models.json": b'{"leak": true}',
        }
        remote_outbox = "/content/r33_colab/outbox"
        outbox_files = [{"path": rel, "sha256": sha256_bytes(raw)} for rel, raw in payloads.items()]
        remote_files = {f"{remote_outbox}/{rel}": raw for rel, raw in payloads.items()}

        clock = FakeClock()
        transport = KeepaliveScriptTransport(
            status_seq=[{"state": "completed", "completed_tasks": ["full_fit"], "outbox_files": outbox_files}],
            remote_files=remote_files,
            default_shim_sha256=cfg.shim_sha256,
            default_producer_sha=sha,
            clock=clock,
        )
        runner = R33ColabRunner(
            cfg,
            transport,
            sleep_fn=clock.sleep,
            monotonic_fn=clock.monotonic,
            now_fn=clock.now_utc,
        )
        res = runner.run(auth_grant=_make_grant(cfg, "g-univ"), stage_items=stage_items, session_name="sv-univ")
        assert res.status == "completed"
        for expected in (
            "universal/tabm/v20261206.pt",
            "universal/alstm/v20261206.pt",
            "universal/timexer/v20261206.pt",
            "universal/timesfm/v20261206.pt",
        ):
            assert expected in res.downloaded_files
            assert (cfg.outbox_dir / expected).read_bytes() == payloads[expected]

        for blocked in (
            "universal/serving/forbidden_model.txt",
            "universal/registry/active_models.json",
        ):
            assert blocked not in res.downloaded_files
            assert res.excluded_outbox_paths[blocked] == "excluded_forbidden_prod_path"
            assert not (cfg.outbox_dir / blocked).exists()

        assert res.vm_sha256_manifest_path is not None
        manifest = json.loads(res.vm_sha256_manifest_path.read_text(encoding="utf-8"))
        assert set(manifest["files"].keys()) == {
            "universal/tabm/v20261206.pt",
            "universal/alstm/v20261206.pt",
            "universal/timexer/v20261206.pt",
            "universal/timesfm/v20261206.pt",
        }

    def test_default_config_prep_prefix_derives_and_freezes_from_nested_request_payload(
        self, tmp_path: Path
    ) -> None:
        """Must-Fix-1 + Should-1: C7 poller default `prep_prefix='universal'` derives from nested `req_payload`."""
        repo, sha = _make_mini_git_repo(tmp_path)
        nested_prep = "universal/canonical_adjusted_v6/2026-12-04-monthly"
        cfg, base_items = _make_config_and_inputs(
            tmp_path,
            repo=repo,
            producer_sha=sha,
            run_key="r33-nested-req",
            run_mode="oof",
            request_payload_override={
                "prep_gcs_prefix": nested_prep,
                "windows": [{"window_id": 0}, {"window_id": 1}, {"window_id": 2}],
            },
        )
        assert cfg.prep_prefix == "universal"
        assert cfg.allowed_outbox_prefixes is None
        stage_items = [
            StageItem(
                rel_path=f"{nested_prep}/prep/batch_0.npz",
                local_path=base_items[0].local_path,
                sha256=base_items[0].sha256,
                category="prep",
            ),
            *base_items[1:],
        ]

        payloads = {
            f"{nested_prep}/oof/{cfg.cohort_id}/w0/lightgbm.npz": b"nested-oof-bytes",
            f"{nested_prep}/manifests/m.json": b'{"manifest": 1}',
            f"{nested_prep}/frozen_models/lightgbm/a.txt": b"nested-frozen-tree",
            "universal/tabm/v20261206.pt": b"univ-tabm",
            "universal/lightgbm/stray_tree.txt": b"tree-must-not-use-universal-root",
        }
        remote_outbox = "/content/r33_colab/outbox"
        outbox_files = [{"path": rel, "sha256": sha256_bytes(raw)} for rel, raw in payloads.items()]
        remote_files = {f"{remote_outbox}/{rel}": raw for rel, raw in payloads.items()}

        clock = FakeClock()
        transport = KeepaliveScriptTransport(
            status_seq=[{"state": "completed", "completed_tasks": ["w0"], "outbox_files": outbox_files}],
            remote_files=remote_files,
            default_shim_sha256=cfg.shim_sha256,
            default_producer_sha=sha,
            clock=clock,
        )
        runner = R33ColabRunner(
            cfg,
            transport,
            sleep_fn=clock.sleep,
            monotonic_fn=clock.monotonic,
            now_fn=clock.now_utc,
        )
        res = runner.run(auth_grant=_make_grant(cfg, "g-nested"), stage_items=stage_items, session_name="sv-nested")
        assert res.status == "completed"

        for expected in (
            f"{nested_prep}/oof/{cfg.cohort_id}/w0/lightgbm.npz",
            f"{nested_prep}/manifests/m.json",
            f"{nested_prep}/frozen_models/lightgbm/a.txt",
            "universal/tabm/v20261206.pt",
        ):
            assert expected in res.downloaded_files
            assert (cfg.outbox_dir / expected).read_bytes() == payloads[expected]

        # Tree artifact under `universal/lightgbm/` MUST be excluded when prep_prefix is nested!
        assert "universal/lightgbm/stray_tree.txt" not in res.downloaded_files
        assert res.excluded_outbox_paths["universal/lightgbm/stray_tree.txt"] == "excluded_outside_allowed_prefix"

        # Verify frozen allowlist SHA-256 is written into `run.json`.
        expected_derived = derive_allowed_outbox_prefixes_from_shim(
            run_mode="oof",
            cohort_id=cfg.cohort_id,
            prep_prefix=nested_prep,
            window_ids=(0, 1, 2),
        )
        expected_sha = compute_allowed_outbox_prefixes_sha256(expected_derived)
        run_doc = json.loads((cfg.run_dir / "run.json").read_text(encoding="utf-8"))
        assert run_doc["allowed_outbox_prefixes_sha256"] == expected_sha
        assert run_doc["frozen_versions"]["allowed_outbox_prefixes_sha256"] == expected_sha

        assert res.vm_sha256_manifest_path is not None
        manifest = json.loads(res.vm_sha256_manifest_path.read_text(encoding="utf-8"))
        assert set(manifest["files"].keys()) == {
            f"{nested_prep}/oof/{cfg.cohort_id}/w0/lightgbm.npz",
            f"{nested_prep}/manifests/m.json",
            f"{nested_prep}/frozen_models/lightgbm/a.txt",
            "universal/tabm/v20261206.pt",
        }

    def test_explicit_config_prep_prefix_mismatch_fails_closed_before_create_session(
        self, tmp_path: Path
    ) -> None:
        """Must-Fix-1: explicit non-default `config.prep_prefix != req_payload` fails BEFORE VM (0 CU)."""
        repo, sha = _make_mini_git_repo(tmp_path)
        nested_prep = "universal/canonical_adjusted_v6/2026-12-04-monthly"
        base_cfg, base_items = _make_config_and_inputs(
            tmp_path,
            repo=repo,
            producer_sha=sha,
            run_key="r33-prep-mismatch",
            request_payload_override={"prep_gcs_prefix": nested_prep},
        )
        cfg = RunnerConfig(**{**base_cfg.__dict__, "prep_prefix": "shadow_other_prep"})
        stage_items = [
            StageItem(
                rel_path=f"{nested_prep}/prep/batch_0.npz",
                local_path=base_items[0].local_path,
                sha256=base_items[0].sha256,
                category="prep",
            ),
            *base_items[1:],
        ]
        transport = KeepaliveScriptTransport(
            status_seq=[{"state": "completed", "completed_tasks": [], "outbox_files": []}],
            default_shim_sha256=cfg.shim_sha256,
            default_producer_sha=sha,
        )
        runner = R33ColabRunner(cfg, transport, sleep_fn=lambda _: None)
        grant = _make_grant(cfg, "g-mismatch")

        with pytest.raises(StagingVerificationError, match="stage_prep_prefix_config_mismatch"):
            runner.run(auth_grant=grant, stage_items=stage_items, session_name="sv-mismatch")

        assert transport.new_calls == []
        assert grant.consumed is False
        assert not (cfg.run_dir / "run.json").exists()

    def test_forbidden_prep_prefix_fails_closed_before_create_session(
        self, tmp_path: Path
    ) -> None:
        """Should-1: allowlist derivation runs & fails BEFORE `create_session` (0 sessions, 0 CU)."""
        repo, sha = _make_mini_git_repo(tmp_path)
        forbidden_prep = "universal/serving"
        cfg, base_items = _make_config_and_inputs(
            tmp_path,
            repo=repo,
            producer_sha=sha,
            run_key="r33-forbidden-prep",
            request_payload_override={"prep_gcs_prefix": forbidden_prep},
        )
        stage_items = [
            StageItem(
                rel_path=f"{forbidden_prep}/prep/batch_0.npz",
                local_path=base_items[0].local_path,
                sha256=base_items[0].sha256,
                category="prep",
            ),
            *base_items[1:],
        ]
        transport = KeepaliveScriptTransport(
            status_seq=[{"state": "completed", "completed_tasks": [], "outbox_files": []}],
            default_shim_sha256=cfg.shim_sha256,
            default_producer_sha=sha,
        )
        runner = R33ColabRunner(cfg, transport, sleep_fn=lambda _: None)
        grant = _make_grant(cfg, "g-forb-prep")

        with pytest.raises(ValueError, match="forbidden_prep_prefix"):
            runner.run(auth_grant=grant, stage_items=stage_items, session_name="sv-forb-prep")

        assert transport.new_calls == []
        assert grant.consumed is False
        assert not (cfg.run_dir / "run.json").exists()
