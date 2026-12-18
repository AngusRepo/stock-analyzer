"""Redaction, F3 exception scrubbing, F4 GhCliBoardClient, S1 flock, and launchd plist tests."""
from __future__ import annotations

import json
import logging
import os
from pathlib import Path
import plistlib
import re
import subprocess
import sys
import types

import pytest

from scripts.r33_colab.poller.auth_store import ProcessFileLock
from scripts.r33_colab.poller.poller import (
    GhCliBoardClient,
    KeychainDiscordNotifier,
    main as poller_main,
)
from scripts.r33_colab.poller.redact import (
    REDACTED_BUCKET,
    REDACTED_SA,
    REDACTED_SECRET,
    REDACTED_TOKEN,
    REDACTED_TOTP,
    REDACTED_WEBHOOK,
    RedactingLogFilter,
    redact_sensitive_text,
)

POLLER_DIR = Path(__file__).resolve().parent.parent
PLIST_TEMPLATE_PATH = POLLER_DIR / "com.stockvision.r33-colab-poller.plist.template"
RUNBOOK_PATH = POLLER_DIR / "INSTALL_RUNBOOK.md"


def test_redact_sensitive_text_scrubs_totp_tokens_webhooks_buckets_and_sa() -> None:
    fake_bucket = "stockvision-private-models-bucket-xyz"
    fake_sa = "r33-colab-poller@stockvision-demo-proj.iam.gserviceaccount.com"
    fake_secret = "JBSWY3DPEHPK3PXP" + "999999"
    fake_gh_token = "ghp_" + ("a1b2c3d4e5" * 3) + "f67890"
    fake_gcp_token = "ya29." + "fakeOAuthTokenSampleValue123456789"
    fake_webhook = "https://discord.com/api/" + "webhooks/111222333444/" + "syntheticHookToken_ABC"
    fake_totp = "739204"

    raw = (
        f"cmd=go r33-oof-20261127-abcdef123456 {fake_totp} "
        f"totp={fake_totp} secret={fake_secret} "
        f"gh={fake_gh_token} gcp={fake_gcp_token} "
        f"hook={fake_webhook} uri=gs://{fake_bucket}/walk_forward/oof.json "
        f"url=https://storage.googleapis.com/storage/v1/b/{fake_bucket}/o "
        f"sa={fake_sa} bucket_plain={fake_bucket}"
    )

    scrubbed = redact_sensitive_text(
        raw,
        extra_secrets=(fake_secret, fake_totp),
        bucket_names=(fake_bucket,),
    )

    for forbidden in (
        fake_bucket,
        fake_sa,
        fake_secret,
        fake_gh_token,
        fake_gcp_token,
        fake_webhook,
        fake_totp,
    ):
        assert forbidden not in scrubbed

    assert REDACTED_BUCKET in scrubbed
    assert REDACTED_SA in scrubbed
    assert REDACTED_TOKEN in scrubbed
    assert REDACTED_WEBHOOK in scrubbed
    assert REDACTED_SECRET in scrubbed


def test_redact_gcs_api_url_and_sa_even_without_bucket_names_arg() -> None:
    fake_bucket = "unregistered-prod-models-bucket-42"
    fake_sa = "colab-uploader@example-gcp-proj.iam.gserviceaccount.com"
    msg = (
        f"403 GET https://storage.googleapis.com/storage/v1/b/{fake_bucket}/o?prefix=walk_forward: "
        f"{fake_sa} does not have storage.objects.list access"
    )
    scrubbed = redact_sensitive_text(msg)
    assert fake_bucket not in scrubbed
    assert fake_sa not in scrubbed
    assert REDACTED_BUCKET in scrubbed
    assert REDACTED_SA in scrubbed


def test_redact_command_totp_without_extra_secrets() -> None:
    scrubbed = redact_sensitive_text("received comment: resume r33-oof-2026-abc123def456 819273")
    assert "819273" not in scrubbed
    assert REDACTED_TOTP in scrubbed


def test_redacting_log_filter_scrubs_formatted_args_bucket_and_exc_info() -> None:
    fake_bucket = "my-secret-gcs-bucket-99"
    fake_sa = "poller-sa@demo-proj.iam.gserviceaccount.com"
    fake_totp = "604918"
    logger = logging.getLogger("test.r33.poller.redact.exc")
    logger.handlers.clear()
    logger.filters.clear()
    logger.propagate = False
    logger.setLevel(logging.INFO)

    formatted_lines: list[str] = []
    formatter = logging.Formatter("%(levelname)s %(message)s")

    class _ListHandler(logging.Handler):
        def emit(self, record: logging.LogRecord) -> None:
            formatted_lines.append(formatter.format(record))

    logger.addHandler(_ListHandler())
    logger.addFilter(RedactingLogFilter(bucket_names=(fake_bucket,)))

    logger.info("Attempt on gs://%s/path with go r33-oof-demo-1234567890ab %s", fake_bucket, fake_totp)
    try:
        raise RuntimeError(
            f"403 GET https://storage.googleapis.com/storage/v1/b/{fake_bucket}/o "
            f"denied for {fake_sa}"
        )
    except RuntimeError:
        logger.exception("GCS call failed")

    assert len(formatted_lines) == 2
    for line in formatted_lines:
        assert fake_bucket not in line
        assert fake_sa not in line
        assert fake_totp not in line


def test_f3_main_catches_gcs_exception_and_scrubs_bucket_and_sa_from_stderr_and_logs(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    caplog: pytest.LogCaptureFixture,
) -> None:
    fake_bucket = "super-secret-models-bucket-f3"
    fake_sa = "r33-poller@secret-proj.iam.gserviceaccount.com"

    class _FakeKeychain:
        def read_secret(self, service: str, account: str) -> str:
            return fake_bucket

    class _ExplodingBucket:
        def list_blobs(self, prefix: str):
            raise RuntimeError(
                f"403 GET https://storage.googleapis.com/storage/v1/b/{fake_bucket}/o?prefix={prefix}: "
                f"{fake_sa} does not have storage.objects.list access to {fake_bucket}"
            )

    class _FakeStorageClient:
        def bucket(self, name: str):
            assert name == fake_bucket
            return _ExplodingBucket()

    fake_google = types.ModuleType("google")
    fake_cloud = types.ModuleType("google.cloud")
    fake_storage = types.ModuleType("google.cloud.storage")
    fake_storage.Client = _FakeStorageClient  # type: ignore[attr-defined]
    fake_cloud.storage = fake_storage  # type: ignore[attr-defined]
    fake_google.cloud = fake_cloud  # type: ignore[attr-defined]

    monkeypatch.setitem(sys.modules, "google", fake_google)
    monkeypatch.setitem(sys.modules, "google.cloud", fake_cloud)
    monkeypatch.setitem(sys.modules, "google.cloud.storage", fake_storage)
    monkeypatch.setattr("scripts.r33_colab.poller.poller.MacOSKeychainReader", lambda: _FakeKeychain())

    caplog.set_level(logging.INFO)
    state_path = tmp_path / "poller_state.json"
    rc = poller_main(["--once", "--state-path", str(state_path)])
    captured = capsys.readouterr()

    assert rc == 1
    combined_output = "\n".join([captured.out, captured.err, caplog.text])
    assert fake_bucket not in combined_output
    assert fake_sa not in combined_output
    assert REDACTED_BUCKET in combined_output
    assert REDACTED_SA in combined_output


def test_f4_gh_cli_board_client_command_assembly_and_project_status(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    invocations: list[list[str]] = []

    def fake_subprocess_run(cmd, capture_output=True, text=True, check=False, timeout=20.0):
        invocations.append(list(cmd))
        if cmd[:3] == ["gh", "issue", "create"]:
            return subprocess.CompletedProcess(
                cmd, 0, stdout="https://github.com/AngusRepo/stockvision-board/issues/912\n", stderr=""
            )
        if cmd[:3] == ["gh", "project", "item-add"]:
            return subprocess.CompletedProcess(
                cmd, 0, stdout=json.dumps({"id": "PVTI_test_912"}), stderr=""
            )
        if cmd[:3] == ["gh", "project", "item-edit"]:
            return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")
        if cmd[:2] == ["gh", "api"]:
            rows = [
                {
                    "id": 55501,
                    "user": {"login": "AngusRepo"},
                    "body": "hello",
                    "created_at": "2026-12-16T10:00:00Z",
                    "updated_at": "2026-12-16T10:00:00Z",
                }
            ]
            return subprocess.CompletedProcess(cmd, 0, stdout=json.dumps(rows), stderr="")
        if cmd[:3] == ["gh", "issue", "close"]:
            return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")
        raise AssertionError(f"unexpected gh command: {cmd}")

    monkeypatch.setattr("scripts.r33_colab.poller.poller.subprocess.run", fake_subprocess_run)

    client = GhCliBoardClient(
        board_repo="AngusRepo/stockvision-board",
        project_owner="AngusRepo",
        project_number=1,
        project_id="PVT_proj_1",
        status_field_id="PVTSSF_status_1",
        todo_status_option_id="opt_todo",
        done_status_option_id="opt_done",
    )

    ref = client.create_confirmation_issue(
        title="R33 Confirm",
        body="card body",
        labels=("r33-colab-confirm",),
    )
    assert ref.issue_number == 912
    assert ref.project_item_id == "PVTI_test_912"

    comments = client.list_issue_comments(912)
    assert len(comments) == 1
    assert comments[0].created_at == "2026-12-16T10:00:00Z"
    assert comments[0].updated_at == "2026-12-16T10:00:00Z"

    client.mark_issue_done(912, project_item_id=ref.project_item_id, close_issue=True)

    assert invocations == [
        [
            "gh", "issue", "create", "-R", "AngusRepo/stockvision-board",
            "--title", "R33 Confirm", "--body", "card body", "--label", "r33-colab-confirm",
        ],
        [
            "gh", "project", "item-add", "1", "--owner", "AngusRepo",
            "--url", "https://github.com/AngusRepo/stockvision-board/issues/912",
            "--format", "json",
        ],
        [
            "gh", "project", "item-edit", "--id", "PVTI_test_912",
            "--project-id", "PVT_proj_1", "--field-id", "PVTSSF_status_1",
            "--single-select-option-id", "opt_todo",
        ],
        [
            "gh", "api", "repos/AngusRepo/stockvision-board/issues/912/comments", "--paginate",
        ],
        [
            "gh", "project", "item-edit", "--id", "PVTI_test_912",
            "--project-id", "PVT_proj_1", "--field-id", "PVTSSF_status_1",
            "--single-select-option-id", "opt_done",
        ],
        [
            "gh", "issue", "close", "912", "-R", "AngusRepo/stockvision-board",
        ],
    ]


def test_f4_and_s1_main_wires_config_project_params_c3_adapter_and_respects_flock(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fake_bucket = "bucket-main-wiring-test"
    cfg_path = tmp_path / "poller_config.json"
    cfg_path.write_text(
        json.dumps(
            {
                "board_repo": "AngusRepo/stockvision-board",
                "project_owner": "AngusRepo",
                "project_number": 1,
                "project_id": "PVT_cfg_1",
                "status_field_id": "PVTSSF_cfg_1",
                "todo_status_option_id": "opt_todo_cfg",
                "done_status_option_id": "opt_done_cfg",
                "runs_root": str(tmp_path / "runs"),
                "repo_root": str(tmp_path),
            }
        ),
        encoding="utf-8",
    )

    state_path = tmp_path / "poller_state.json"
    lock_path = state_path.with_suffix(state_path.suffix + ".lock")

    # S1: While lock is held by another holder, main() exits 0 immediately without touching Keychain/GCS.
    keychain_calls: list[tuple[str, str]] = []

    class _TrackingKeychain:
        def read_secret(self, service: str, account: str) -> str:
            keychain_calls.append((service, account))
            return fake_bucket

    monkeypatch.setattr("scripts.r33_colab.poller.poller.MacOSKeychainReader", lambda: _TrackingKeychain())
    holder = ProcessFileLock(lock_path)
    assert holder.acquire() is True
    try:
        rc_locked = poller_main(["--once", "--config-file", str(cfg_path), "--state-path", str(state_path)])
        assert rc_locked == 0
        assert keychain_calls == []
    finally:
        holder.release()

    # After lock is released, main() wires GhCliBoardClient with project params and DetachedC3RunnerAdapter.
    captured_board_kwargs: dict[str, object] = {}
    captured_runner_cls_name: list[str] = []

    class _EmptyBucket:
        def list_blobs(self, prefix: str):
            return []

    class _FakeStorageClient:
        def bucket(self, name: str):
            return _EmptyBucket()

    fake_google = types.ModuleType("google")
    fake_cloud = types.ModuleType("google.cloud")
    fake_storage = types.ModuleType("google.cloud.storage")
    fake_storage.Client = _FakeStorageClient  # type: ignore[attr-defined]
    fake_cloud.storage = fake_storage  # type: ignore[attr-defined]
    fake_google.cloud = fake_cloud  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "google", fake_google)
    monkeypatch.setitem(sys.modules, "google.cloud", fake_cloud)
    monkeypatch.setitem(sys.modules, "google.cloud.storage", fake_storage)

    orig_board_cls = GhCliBoardClient

    def _capture_board(**kwargs):
        captured_board_kwargs.update(kwargs)
        return orig_board_cls(**kwargs)

    from scripts.r33_colab.poller import poller as poller_mod

    orig_poller_cls = poller_mod.ColabPoller

    def _capture_poller(**kwargs):
        captured_runner_cls_name.append(type(kwargs["runner_client"]).__name__)
        return orig_poller_cls(**kwargs)

    monkeypatch.setattr(poller_mod, "GhCliBoardClient", _capture_board)
    monkeypatch.setattr(poller_mod, "ColabPoller", _capture_poller)

    rc = poller_main(
        [
            "--once",
            "--config-file",
            str(cfg_path),
            "--state-path",
            str(state_path),
            "--done-status-option-id",
            "opt_done_cli_override",
        ]
    )
    assert rc == 0
    assert captured_board_kwargs["project_owner"] == "AngusRepo"
    assert captured_board_kwargs["project_number"] == 1
    assert captured_board_kwargs["project_id"] == "PVT_cfg_1"
    assert captured_board_kwargs["status_field_id"] == "PVTSSF_cfg_1"
    assert captured_board_kwargs["todo_status_option_id"] == "opt_todo_cfg"
    assert captured_board_kwargs["done_status_option_id"] == "opt_done_cli_override"
    assert captured_runner_cls_name == ["DetachedC3RunnerAdapter"]


def test_s1_s3_f1_main_warns_on_missing_runs_root_project_params_and_wires_colab_bin(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    fake_bucket = "bucket-warn-test"

    class _FakeKeychain:
        def read_secret(self, service: str, account: str) -> str:
            return fake_bucket

    class _EmptyBucket:
        def list_blobs(self, prefix: str):
            return []

    class _FakeStorageClient:
        def bucket(self, name: str):
            return _EmptyBucket()

    fake_google = types.ModuleType("google")
    fake_cloud = types.ModuleType("google.cloud")
    fake_storage = types.ModuleType("google.cloud.storage")
    fake_storage.Client = _FakeStorageClient  # type: ignore[attr-defined]
    fake_cloud.storage = fake_storage  # type: ignore[attr-defined]
    fake_google.cloud = fake_cloud  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "google", fake_google)
    monkeypatch.setitem(sys.modules, "google.cloud", fake_cloud)
    monkeypatch.setitem(sys.modules, "google.cloud.storage", fake_storage)
    monkeypatch.setattr("scripts.r33_colab.poller.poller.MacOSKeychainReader", lambda: _FakeKeychain())

    captured_colab_bins: list[str] = []
    from scripts.r33_colab.poller import poller as poller_mod

    orig_poller_cls = poller_mod.ColabPoller

    def _capture_poller(**kwargs):
        captured_colab_bins.append(kwargs["runner_client"]._config.colab_bin)
        captured_colab_bins.append(kwargs["cu_provider"]._colab_bin)
        return orig_poller_cls(**kwargs)

    monkeypatch.setattr(poller_mod, "ColabPoller", _capture_poller)

    caplog.set_level(logging.WARNING)
    state_path = tmp_path / "poller_state.json"
    rc = poller_main(
        [
            "--once",
            "--state-path",
            str(state_path),
            "--colab-bin",
            "/Users/test/.local/bin/colab",
        ]
    )
    assert rc == 0
    assert captured_colab_bins == ["/Users/test/.local/bin/colab", "/Users/test/.local/bin/colab"]
    assert "GitHub Projects parameters incomplete" in caplog.text
    assert "runs_root not explicitly configured" in caplog.text
    assert "C3 adapter preflight incomplete" in caplog.text


def test_keychain_discord_notifier_redacts_payload_and_errors() -> None:
    fake_webhook = "https://discord.com/api/" + "webhooks/999888777/" + "syntheticHookPart_999"
    fake_bucket = "secret-models-bucket-demo"
    sent_payloads: list[tuple[str, dict[str, str]]] = []

    class _FakeKeychain:
        def read_secret(self, service: str, account: str) -> str:
            return fake_webhook

    def fake_post(url: str, body: bytes, headers: dict[str, str], timeout_s: float) -> int:
        sent_payloads.append((url, json.loads(body.decode("utf-8"))))
        return 204

    notifier = KeychainDiscordNotifier(
        _FakeKeychain(),
        bucket_names=(fake_bucket,),
        http_post=fake_post,
    )
    notifier.send_message(
        f"Run update for gs://{fake_bucket}/oof_request.json go r33-oof-test-abcdef123456 445566"
    )
    assert len(sent_payloads) == 1
    url_called, payload = sent_payloads[0]
    assert url_called == fake_webhook
    assert fake_bucket not in payload["content"]
    assert "445566" not in payload["content"]
    assert fake_webhook not in payload["content"]

    # Error path must also redact the webhook URL.
    def failing_post(url: str, body: bytes, headers: dict[str, str], timeout_s: float) -> int:
        raise OSError(f"connection failed to {url}")

    failing_notifier = KeychainDiscordNotifier(
        _FakeKeychain(),
        bucket_names=(fake_bucket,),
        http_post=failing_post,
    )
    with pytest.raises(RuntimeError) as exc_info:
        failing_notifier.send_message("hello")
    assert fake_webhook not in str(exc_info.value)


def test_launchd_plist_template_is_valid_xml_with_300s_interval_and_zero_secrets() -> None:
    """F1 + F4: LaunchDaemon plist template has UserName/GroupName/Umask=0077, valid XML, 0 secrets."""
    assert PLIST_TEMPLATE_PATH.exists()
    raw_bytes = PLIST_TEMPLATE_PATH.read_bytes()
    raw_text = raw_bytes.decode("utf-8")

    parsed = plistlib.loads(raw_bytes)
    assert parsed["Label"] == "com.stockvision.r33-colab-poller"
    assert parsed["UserName"] == "__POLLER_USER__"
    assert parsed["GroupName"] == "__POLLER_GROUP__"
    assert parsed["Umask"] == 0o077
    assert parsed["StartInterval"] == 300
    assert parsed["WorkingDirectory"] == "__REPO_ROOT__"
    argv = parsed["ProgramArguments"]
    assert "__PYTHON_BIN__" in argv
    assert "__CONFIG_PATH__" in argv
    assert "--secrets-file" in argv
    assert "__SECRETS_PATH__" in argv
    assert "__STATE_PATH__" in argv
    assert "--keychain-path" in argv
    assert "__KEYCHAIN_PATH__" in argv
    assert "--expected-user" in argv
    assert "__POLLER_USER__" in argv
    assert "--enforce-isolation" in argv
    assert "--discord-account" not in argv
    assert "--bucket-keychain-account" not in argv
    assert "__LOG_DIR__" in parsed["StandardOutPath"]
    assert "__LOG_DIR__" in parsed["StandardErrorPath"]

    # F1 + F3(a) + F4: launchd HOME & PATH MUST point ONLY to dedicated poller user's .local/bin and system dirs (NO /opt/homebrew/bin).
    env_vars = parsed.get("EnvironmentVariables", {})
    assert env_vars.get("HOME") == "__POLLER_HOME__"
    path_parts = env_vars.get("PATH", "").split(":")
    assert path_parts == ["__POLLER_HOME__/.local/bin", "/usr/bin", "/bin"]
    assert "/opt/homebrew/bin" not in path_parts

    # Ensure zero secrets, tokens, webhooks, bucket URIs, or secret env vars in plist.
    for key in env_vars:
        upper = key.upper()
        assert not any(tok in upper for tok in ("SECRET", "TOKEN", "TOTP", "WEBHOOK", "BUCKET", "PASSWORD", "KEY"))

    for forbidden_pattern in (
        r"gh[pousr]_",
        r"github_pat_",
        r"discord(?:app)?\.com/api/webhooks",
        r"gs://",
        r"ya29\.",
        r"AIza",
        r"PRIVATE KEY",
        r"\b\d{6}\b",
    ):
        assert re.search(forbidden_pattern, raw_text) is None, f"Forbidden pattern matched: {forbidden_pattern}"


def test_r4_f4_main_fails_closed_on_isolation_violation_and_s2_stage_config_wired(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """F4 + S2: main() blocks startup (rc=2) before touching Keychain on isolation violation; stage_oof configurable."""
    keychain_touched = {"flag": False}

    class _ExplodingKeychain:
        def read_secret(self, service: str, account: str) -> str:
            keychain_touched["flag"] = True
            return "bucket-demo"

    monkeypatch.setattr("scripts.r33_colab.poller.poller.MacOSKeychainReader", lambda **kw: _ExplodingKeychain())
    caplog.set_level(logging.ERROR)
    state_path = tmp_path / "iso_state" / "poller_state.json"

    rc = poller_main(
        [
            "--once",
            "--state-path",
            str(state_path),
            "--expected-user",
            "definitely_not_the_current_user_xyz",
            "--enforce-isolation",
        ]
    )
    assert rc == 2
    assert keychain_touched["flag"] is False
    assert "poller_user_mismatch" in caplog.text

    # S2: stage_oof and stage_full_fit from config file wire cleanly into C3AdapterConfig.
    cfg_path = tmp_path / "s2_cfg.json"
    cfg_path.write_text(
        json.dumps(
            {
                "runs_root": str(tmp_path / "runs_s2"),
                "repo_root": str(tmp_path),
                "stage_oof": "shadow_b",
                "stage_full_fit": "monthly_full_fit",
            }
        ),
        encoding="utf-8",
    )

    class _EmptyBucket:
        def list_blobs(self, prefix: str):
            return []

    class _FakeStorageClient:
        def bucket(self, name: str):
            return _EmptyBucket()

    fake_google = types.ModuleType("google")
    fake_cloud = types.ModuleType("google.cloud")
    fake_storage = types.ModuleType("google.cloud.storage")
    fake_storage.Client = _FakeStorageClient  # type: ignore[attr-defined]
    fake_cloud.storage = fake_storage  # type: ignore[attr-defined]
    fake_google.cloud = fake_cloud  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "google", fake_google)
    monkeypatch.setitem(sys.modules, "google.cloud", fake_cloud)
    monkeypatch.setitem(sys.modules, "google.cloud.storage", fake_storage)

    captured_stages: list[tuple[str, str]] = []
    from scripts.r33_colab.poller import poller as poller_mod

    orig_poller_cls = poller_mod.ColabPoller

    def _capture_poller(**kwargs):
        cfg_obj = kwargs["runner_client"]._config
        captured_stages.append((cfg_obj.stage_oof, cfg_obj.stage_full_fit))
        return orig_poller_cls(**kwargs)

    monkeypatch.setattr(poller_mod, "ColabPoller", _capture_poller)
    rc_s2 = poller_main(
        ["--once", "--config-file", str(cfg_path), "--state-path", str(tmp_path / "s2_state.json")]
    )
    assert rc_s2 == 0
    assert captured_stages == [("shadow_b", "monthly_full_fit")]


def test_r4_f4_install_runbook_covers_isolation_and_readback_with_zero_secrets() -> None:
    """F3 + F4 + Wei 12/17 AQ: INSTALL_RUNBOOK.md documents Wei sudo boundary, plistlib renderer, 0600 secrets file, and 3.5 kickstart readback."""
    assert RUNBOOK_PATH.is_file()
    text = RUNBOOK_PATH.read_text(encoding="utf-8")
    assert "LaunchDaemons" in text
    assert "root:wheel" in text
    assert "0644" in text
    assert "render_launchd_plist.py" in text
    assert "plutil -lint" in text
    assert "r33_colab_poller_secrets.json" in text
    assert "blocked_keychain_locked" in text
    assert "sudo -n true" in text
    assert "launchctl kickstart" in text
    assert "security find-generic-password" in text
    assert "check_a_exit=44" in text
    assert "dseditgroup -o checkmember" in text
    assert "Wei" in text
    assert '-w "$VAL"' not in text
    # CR r5 F1 + Wei 12/18 AQ: runs_root under r33poller home (not FireCuda), cleanup stage/inputs, ancestor stat readback.
    assert "/Users/r33poller/.local/state/stockvision/runs" in text
    assert "/Volumes/FireCuda/r33-colab-poller/runs" not in text
    assert "stage/inputs" in text
    assert "dirname" in text and "stat -f" in text
    # CR r5 F2(a)-(c): plist rendered directly by r33poller (no /tmp), hardcoded HTTPS repo + /usr/bin/git + ls-remote, python.org chmod go-w.
    assert "/tmp/com.stockvision.r33-colab-poller.plist" not in text
    assert "https://github.com/AngusRepo/stock-analyzer.git" in text
    assert "/usr/bin/git" in text
    assert "ls-remote" in text
    assert "sudo chgrp -R wheel" in text
    assert "sudo chmod -R go-w" in text
    # CR r5 S2 + S4: clean PATH at Phase 1, do not log out r33poller after Fast User Switching, poll launchctl runs/state.
    assert "export PATH=/usr/bin:/bin:/usr/sbin:/sbin" in text
    assert "不要登出" in text
    assert "state = not running" in text
    assert "BEFORE_RUNS" in text
    for forbidden_pattern in (
        r"gh[pousr]_",
        r"github_pat_",
        r"discord(?:app)?\.com/api/webhooks/\d+",
        r"gs://[a-z0-9][a-z0-9._-]+",
        r"ya29\.",
        r"AIza",
        r"PRIVATE KEY",
    ):
        assert re.search(forbidden_pattern, text) is None, f"Forbidden pattern in runbook: {forbidden_pattern}"


def test_r5_f3_render_launchd_plist_produces_exact_argv_and_rejects_leftover_placeholders(
    tmp_path: Path,
) -> None:
    """CR r4 F3(b): render_launchd_plist.py uses plistlib + plutil -lint and produces exact expected ProgramArguments."""
    from scripts.r33_colab.poller.render_launchd_plist import (
        build_default_replacements,
        render_launchd_plist_file,
        render_plist_dict,
    )

    out_plist = tmp_path / "com.stockvision.r33-colab-poller.plist"
    replacements = build_default_replacements(
        poller_user="r33poller",
        poller_group="staff",
        poller_home="/Users/r33poller",
        python_bin="/Users/r33poller/.venv-r33-poller/bin/python",
        repo_root="/Users/r33poller/stockvision-poller-wt",
        config_path="/Users/r33poller/.config/stockvision/r33_colab_poller.json",
        secrets_path="/Users/r33poller/.config/stockvision/r33_colab_poller_secrets.json",
        state_path="/Users/r33poller/.local/state/stockvision/r33_colab_poller_state.json",
        log_dir="/Users/r33poller/.local/state/stockvision/logs",
        keychain_path="/Users/r33poller/Library/Keychains/login.keychain-db",
    )
    run_lint = Path("/usr/bin/plutil").exists()
    rendered = render_launchd_plist_file(
        PLIST_TEMPLATE_PATH,
        out_plist,
        replacements,
        run_plutil_lint=run_lint,
    )
    reloaded = plistlib.loads(out_plist.read_bytes())
    expected_argv = [
        "/Users/r33poller/.venv-r33-poller/bin/python",
        "-m",
        "scripts.r33_colab.poller",
        "--once",
        "--config-file",
        "/Users/r33poller/.config/stockvision/r33_colab_poller.json",
        "--secrets-file",
        "/Users/r33poller/.config/stockvision/r33_colab_poller_secrets.json",
        "--state-path",
        "/Users/r33poller/.local/state/stockvision/r33_colab_poller_state.json",
        "--keychain-service",
        "com.stockvision.r33-colab-poller",
        "--totp-account",
        "totp-secret",
        "--keychain-path",
        "/Users/r33poller/Library/Keychains/login.keychain-db",
        "--expected-user",
        "r33poller",
        "--enforce-isolation",
    ]
    assert rendered["ProgramArguments"] == expected_argv
    assert reloaded["ProgramArguments"] == expected_argv
    assert reloaded["UserName"] == "r33poller"
    assert reloaded["GroupName"] == "staff"
    assert reloaded["EnvironmentVariables"]["PATH"] == "/Users/r33poller/.local/bin:/usr/bin:/bin"
    assert "__" not in out_plist.read_text(encoding="utf-8")

    # Missing placeholder MUST fail-closed with unresolved_plist_placeholders.
    incomplete = dict(replacements)
    del incomplete["__SECRETS_PATH__"]
    with pytest.raises(ValueError, match="unresolved_plist_placeholders:.*__SECRETS_PATH__"):
        render_plist_dict(plistlib.loads(PLIST_TEMPLATE_PATH.read_bytes()), incomplete)

    # XML special characters (&, <) safely escaped by plistlib and pass plutil -lint.
    special_out = tmp_path / "special.plist"
    special_repl = {**replacements, "__REPO_ROOT__": "/Users/r33poller/repo&test<1>"}
    special_rendered = render_launchd_plist_file(
        PLIST_TEMPLATE_PATH,
        special_out,
        special_repl,
        run_plutil_lint=run_lint,
    )
    assert special_rendered["WorkingDirectory"] == "/Users/r33poller/repo&test<1>"


def test_r5_wei_aq_file_discord_notifier_and_main_secrets_file_fail_closed_and_redact_webhook(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Wei 12/17 AQ: FileDiscordNotifier + poller_main enforce 0600, alert once on locked keychain, and never leak webhook."""
    import os
    from scripts.r33_colab.poller.keychain import KeychainError, PollerSecretsConfigError
    from scripts.r33_colab.poller.poller import FileDiscordNotifier

    sec_dir = tmp_path / "sec_cfg"
    sec_dir.mkdir(mode=0o700)
    os.chmod(sec_dir, 0o700)
    sec_file = sec_dir / "r33_colab_poller_secrets.json"
    fake_webhook = "https://discord.com/api/" + "webhooks/777888999/" + "syntheticAqHook_SECRET99"
    fake_bucket = "secret-aq-models-bucket-99"
    sec_file.write_text(
        json.dumps({"discord_webhook_url": fake_webhook, "gcs_models_bucket": fake_bucket}),
        encoding="utf-8",
    )
    os.chmod(sec_file, 0o600)

    # 1. FileDiscordNotifier posts cleanly and redacts webhook in payload AND OSError exceptions.
    sent: list[tuple[str, dict[str, str]]] = []
    notifier = FileDiscordNotifier(
        secrets_config_path=sec_file,
        http_post=lambda url, body, headers, timeout_s: (sent.append((url, json.loads(body.decode("utf-8")))) or 204),
    )
    notifier.send_message(f"Alert with {fake_webhook} and gs://{fake_bucket}/x")
    assert len(sent) == 1
    assert sent[0][0] == fake_webhook
    assert fake_webhook not in sent[0][1]["content"]
    assert fake_bucket not in sent[0][1]["content"]

    failing_notifier = FileDiscordNotifier(
        secrets_config_path=sec_file,
        http_post=lambda url, body, headers, timeout_s: (_ for _ in ()).throw(OSError(f"boom {url} {fake_bucket}")),
    )
    with pytest.raises(RuntimeError) as exc_info:
        failing_notifier.send_message("hi")
    assert fake_webhook not in str(exc_info.value)
    assert fake_bucket not in str(exc_info.value)

    # 2. If permissions drift from 0600 -> FileDiscordNotifier AND poller_main fail-closed (exit 2) without leaking webhook.
    os.chmod(sec_file, 0o644)
    with pytest.raises(PollerSecretsConfigError, match="secrets_config_permissions_not_0600"):
        notifier.send_message("hi")

    caplog.set_level(logging.INFO)
    rc_bad_perm = poller_main(
        ["--once", "--secrets-file", str(sec_file), "--state-path", str(tmp_path / "st_bad.json")]
    )
    assert rc_bad_perm == 2
    out_bad = "\n".join([capsys.readouterr().out, caplog.text])
    assert "secrets_config_permissions_not_0600" in out_bad
    assert fake_webhook not in out_bad
    assert fake_bucket not in out_bad

    # 3. Valid 0600 secrets file + locked Keychain -> poller_main pushes Discord alert once, exits 3, 0 webhook leaks!
    os.chmod(sec_file, 0o600)
    posted_alerts: list[str] = []

    class _LockedKeychain:
        def read_secret(self, service: str, account: str) -> str:
            raise KeychainError(f"keychain_lookup_failed:service={service}:account={account}:rc=36")

    class _EmptyBucket:
        def list_blobs(self, prefix: str):
            return []

    class _FakeStorageClient:
        def bucket(self, name: str):
            assert name == fake_bucket
            return _EmptyBucket()

    fake_google = types.ModuleType("google")
    fake_cloud = types.ModuleType("google.cloud")
    fake_storage = types.ModuleType("google.cloud.storage")
    fake_storage.Client = _FakeStorageClient  # type: ignore[attr-defined]
    fake_cloud.storage = fake_storage  # type: ignore[attr-defined]
    fake_google.cloud = fake_cloud  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "google", fake_google)
    monkeypatch.setitem(sys.modules, "google.cloud", fake_cloud)
    monkeypatch.setitem(sys.modules, "google.cloud.storage", fake_storage)
    monkeypatch.setattr("scripts.r33_colab.poller.poller.MacOSKeychainReader", lambda **kw: _LockedKeychain())
    monkeypatch.setattr(
        "scripts.r33_colab.poller.poller._default_http_post",
        lambda url, body, headers, timeout_s: (posted_alerts.append(json.loads(body.decode("utf-8"))["content"]) or 204),
    )

    state_locked = tmp_path / "st_locked.json"
    rc_locked_1 = poller_main(["--once", "--secrets-file", str(sec_file), "--state-path", str(state_locked)])
    assert rc_locked_1 == 3
    assert len(posted_alerts) == 1
    assert "blocked_keychain_locked" in posted_alerts[0]
    assert fake_webhook not in posted_alerts[0]

    # Second tick in same boot: still rc=3, does NOT push Discord again!
    rc_locked_2 = poller_main(["--once", "--secrets-file", str(sec_file), "--state-path", str(state_locked)])
    assert rc_locked_2 == 3
    assert len(posted_alerts) == 1
    combined_locked = "\n".join([capsys.readouterr().err, caplog.text])
    assert fake_webhook not in combined_locked
    assert fake_bucket not in combined_locked


def test_r6_f3_main_enforce_isolation_checks_executables_and_requires_secrets_file(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """CR r5 F3: Kills R3h (check_executables=False) and R3j (dropping secrets_config_path_required) via main()."""
    from scripts.r33_colab.poller import keychain as keychain_mod

    state_dir = tmp_path / "state"
    state_dir.mkdir(mode=0o700)
    os.chmod(state_dir, 0o700)
    state_path = state_dir / "poller_state.json"

    runs_root = tmp_path / "runs"
    runs_root.mkdir(mode=0o700)
    os.chmod(runs_root, 0o700)

    repo_root = tmp_path / "repo"
    repo_root.mkdir(mode=0o700)
    os.chmod(repo_root, 0o700)

    kc_dir = tmp_path / "Keychains"
    kc_dir.mkdir(mode=0o700)
    os.chmod(kc_dir, 0o700)
    kc_file = kc_dir / "login.keychain-db"
    kc_file.write_text("kc", encoding="utf-8")
    os.chmod(kc_file, 0o600)

    sec_dir = tmp_path / "cfg"
    sec_dir.mkdir(mode=0o700)
    os.chmod(sec_dir, 0o700)
    sec_file = sec_dir / "secrets.json"
    sec_file.write_text(
        json.dumps(
            {
                "discord_webhook_url": "https://discord.com/api/" + "webhooks/777/" + "synthetic-f3-token",
                "gcs_models_bucket": "stockvision-r33-f3-bucket",
            }
        ),
        encoding="utf-8",
    )
    os.chmod(sec_file, 0o600)

    # Plant a group-writable directory (0775) hosting gh binary -> MUST trigger exec_path_not_isolated:gh_bin!
    bad_bin_dir = tmp_path / "writable_bin"
    bad_bin_dir.mkdir(mode=0o775)
    os.chmod(bad_bin_dir, 0o775)
    bad_gh = bad_bin_dir / "gh"
    bad_gh.write_text("#!/bin/sh\n", encoding="utf-8")
    os.chmod(bad_gh, 0o755)

    cfg_with_bad_gh = sec_dir / "poller_cfg.json"
    cfg_with_bad_gh.write_text(json.dumps({"gh_bin": str(bad_gh)}), encoding="utf-8")
    os.chmod(cfg_with_bad_gh, 0o600)

    monkeypatch.setattr(
        keychain_mod.pwd,
        "getpwuid",
        lambda _u: types.SimpleNamespace(pw_name="r33poller", pw_gid=20),
    )
    monkeypatch.setattr(keychain_mod, "_default_user_groups", lambda _u, _g: {"staff"})

    # 1. R3h killer: --enforce-isolation with g/o-writable gh_bin -> exit 2 AND log exec_path_not_isolated!
    caplog.clear()
    with caplog.at_level(logging.ERROR):
        rc_exec = poller_main(
            [
                "--once",
                "--dry-run",
                "--config-file",
                str(cfg_with_bad_gh),
                "--secrets-file",
                str(sec_file),
                "--state-path",
                str(state_path),
                "--runs-root",
                str(runs_root),
                "--repo-root",
                str(repo_root),
                "--keychain-path",
                str(kc_file),
                "--expected-user",
                "r33poller",
                "--enforce-isolation",
            ]
        )
    assert rc_exec == 2
    assert "exec_path_not_isolated:gh_bin" in caplog.text

    # 2. R3j killer: --enforce-isolation WITHOUT --secrets-file -> exit 2 AND log secrets_config_path_required!
    cfg_no_sec = sec_dir / "poller_cfg_nosec.json"
    cfg_no_sec.write_text(json.dumps({}), encoding="utf-8")
    os.chmod(cfg_no_sec, 0o600)

    caplog.clear()
    with caplog.at_level(logging.ERROR):
        rc_nosec = poller_main(
            [
                "--once",
                "--dry-run",
                "--config-file",
                str(cfg_no_sec),
                "--state-path",
                str(state_path),
                "--runs-root",
                str(runs_root),
                "--repo-root",
                str(repo_root),
                "--keychain-path",
                str(kc_file),
                "--expected-user",
                "r33poller",
                "--enforce-isolation",
            ]
        )
    assert rc_nosec == 2
    assert "secrets_config_path_required" in caplog.text


def test_r6_s3_main_registers_webhook_secret_in_log_filter(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """CR r5 S3: Kills R3d — after main() loads 0600 secrets, ANY logger emission containing webhook is redacted."""
    from scripts.r33_colab.poller import poller as poller_mod
    from scripts.r33_colab.poller.redact import REDACTED_SECRET

    # Use a non-Discord HTTPS URL so regex fallback does NOT mask it; ONLY register_secret() masks it!
    canary_webhook = "https://hooks.internal.example/notify/canary-r3d-secret-998877"
    canary_bucket = "stockvision-r33-s3-bucket"

    sec_dir = tmp_path / "sec_s3"
    sec_dir.mkdir(mode=0o700)
    os.chmod(sec_dir, 0o700)
    sec_file = sec_dir / "secrets.json"
    sec_file.write_text(
        json.dumps(
            {
                "discord_webhook_url": canary_webhook,
                "gcs_models_bucket": canary_bucket,
            }
        ),
        encoding="utf-8",
    )
    os.chmod(sec_file, 0o600)

    class _FakeKeychain:
        def read_secret(self, service: str, account: str) -> str:
            return "GEZDGNBVGY3TQOJQGEZDGNBVGY3TQOJQ"

    class _EmptyBucket:
        def list_blobs(self, prefix: str):
            return []

    class _FakeStorageClient:
        def bucket(self, name: str):
            return _EmptyBucket()

    fake_google = types.ModuleType("google")
    fake_cloud = types.ModuleType("google.cloud")
    fake_storage = types.ModuleType("google.cloud.storage")
    fake_storage.Client = _FakeStorageClient  # type: ignore[attr-defined]
    fake_cloud.storage = fake_storage  # type: ignore[attr-defined]
    fake_google.cloud = fake_cloud  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "google", fake_google)
    monkeypatch.setitem(sys.modules, "google.cloud", fake_cloud)
    monkeypatch.setitem(sys.modules, "google.cloud.storage", fake_storage)
    monkeypatch.setattr(poller_mod, "MacOSKeychainReader", lambda **kw: _FakeKeychain())

    poller_logger = logging.getLogger("scripts.r33_colab.poller")
    captured_messages: list[str] = []

    class _ListHandler(logging.Handler):
        def emit(self, record: logging.LogRecord) -> None:
            captured_messages.append(record.getMessage())

    handler = _ListHandler()
    poller_logger.addHandler(handler)
    orig_poll_once = poller_mod.ColabPoller.poll_once

    def _emit_leaky_log_then_poll(self):
        logging.getLogger("scripts.r33_colab.poller").warning("canary diagnostic hook=%s", canary_webhook)
        return orig_poll_once(self)

    monkeypatch.setattr(poller_mod.ColabPoller, "poll_once", _emit_leaky_log_then_poll)
    try:
        rc = poller_main(
            [
                "--once",
                "--dry-run",
                "--secrets-file",
                str(sec_file),
                "--state-path",
                str(tmp_path / "st_s3.json"),
            ]
        )
    finally:
        poller_logger.removeHandler(handler)

    assert rc == 0
    joined = "\n".join(captured_messages)
    assert "canary diagnostic hook=" in joined
    assert canary_webhook not in joined
    assert REDACTED_SECRET in joined
