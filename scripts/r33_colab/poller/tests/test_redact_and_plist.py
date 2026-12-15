"""Redaction, Discord Keychain notifier, launchd plist template, and WORKFLOW proposal tests."""
from __future__ import annotations

import json
import logging
from pathlib import Path
import plistlib
import re

import pytest

from scripts.r33_colab.poller.poller import KeychainDiscordNotifier
from scripts.r33_colab.poller.redact import (
    REDACTED_BUCKET,
    REDACTED_SECRET,
    REDACTED_TOKEN,
    REDACTED_TOTP,
    REDACTED_WEBHOOK,
    RedactingLogFilter,
    redact_sensitive_text,
)

POLLER_DIR = Path(__file__).resolve().parent.parent
PLIST_TEMPLATE_PATH = POLLER_DIR / "com.stockvision.r33-colab-poller.plist.template"
WORKFLOW_PROPOSAL_PATH = POLLER_DIR / "WORKFLOW_PROPOSAL.md"


def test_redact_sensitive_text_scrubs_totp_tokens_webhooks_and_buckets() -> None:
    fake_bucket = "stockvision-private-models-bucket-xyz"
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
        f"bucket_plain={fake_bucket}"
    )

    scrubbed = redact_sensitive_text(
        raw,
        extra_secrets=(fake_secret, fake_totp),
        bucket_names=(fake_bucket,),
    )

    for forbidden in (
        fake_bucket,
        fake_secret,
        fake_gh_token,
        fake_gcp_token,
        fake_webhook,
        fake_totp,
    ):
        assert forbidden not in scrubbed

    assert REDACTED_BUCKET in scrubbed
    assert REDACTED_TOKEN in scrubbed
    assert REDACTED_WEBHOOK in scrubbed
    assert REDACTED_SECRET in scrubbed


def test_redact_command_totp_without_extra_secrets() -> None:
    scrubbed = redact_sensitive_text("received comment: resume r33-oof-2026-abc123def456 819273")
    assert "819273" not in scrubbed
    assert REDACTED_TOTP in scrubbed


def test_redacting_log_filter_scrubs_formatted_args_and_bucket() -> None:
    fake_bucket = "my-secret-gcs-bucket-99"
    fake_totp = "604918"
    logger = logging.getLogger("test.r33.poller.redact")
    logger.handlers.clear()
    logger.filters.clear()
    logger.propagate = False
    logger.setLevel(logging.INFO)

    records: list[str] = []

    class _ListHandler(logging.Handler):
        def emit(self, record: logging.LogRecord) -> None:
            records.append(record.getMessage())

    logger.addHandler(_ListHandler())
    logger.addFilter(RedactingLogFilter(bucket_names=(fake_bucket,)))

    logger.info("Attempt on gs://%s/path with go r33-oof-demo-1234567890ab %s", fake_bucket, fake_totp)
    assert len(records) == 1
    assert fake_bucket not in records[0]
    assert fake_totp not in records[0]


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
    assert PLIST_TEMPLATE_PATH.exists()
    raw_bytes = PLIST_TEMPLATE_PATH.read_bytes()
    raw_text = raw_bytes.decode("utf-8")

    parsed = plistlib.loads(raw_bytes)
    assert parsed["Label"] == "com.stockvision.r33-colab-poller"
    assert parsed["StartInterval"] == 300
    assert parsed["WorkingDirectory"] == "__REPO_ROOT__"
    assert "__PYTHON_BIN__" in parsed["ProgramArguments"]
    assert "__STATE_PATH__" in parsed["ProgramArguments"]
    assert "__LOG_DIR__" in parsed["StandardOutPath"]
    assert "__LOG_DIR__" in parsed["StandardErrorPath"]

    # Ensure zero secrets, tokens, webhooks, bucket URIs, or secret env vars in plist.
    env_vars = parsed.get("EnvironmentVariables", {})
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


def test_workflow_proposal_exists_and_has_no_six_digit_examples() -> None:
    assert WORKFLOW_PROPOSAL_PATH.exists()
    text = WORKFLOW_PROPOSAL_PATH.read_text(encoding="utf-8")
    assert "AngusRepo" in text
    assert "WORKFLOW.md" in text
    assert "go <run_key>" in text
    assert "resume <run_key>" in text
    # Must never include a literal 6-digit TOTP example alongside go/resume.
    assert re.search(r"\b(go|resume)\s+\S+\s+\d{6}\b", text) is None
