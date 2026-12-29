"""Sensitive information redaction for R33 Colab Mac poller.

All logs, GitHub confirmation card bodies/comments, and Discord webhook payloads
MUST pass through ``redact_sensitive_text`` before leaving the process.
"""
from __future__ import annotations

import logging
import re
import traceback
from typing import Iterable

REDACTED_TOTP = "<REDACTED_TOTP>"
REDACTED_SECRET = "<REDACTED_SECRET>"
REDACTED_TOKEN = "<REDACTED_TOKEN>"
REDACTED_WEBHOOK = "<REDACTED_DISCORD_WEBHOOK>"
REDACTED_BUCKET = "<REDACTED_BUCKET>"
REDACTED_SA = "<REDACTED_SERVICE_ACCOUNT>"
REDACTED_COLAB_URL = "<REDACTED_COLAB_URL>"
REDACTED_PROJECT = "<REDACTED_PROJECT>"

# Order matters: more specific patterns run before broader key=value patterns.
_AUTH_COMMAND_RE = re.compile(
    r"(?i)\b(go|resume)([ \t]+)([A-Za-z0-9][A-Za-z0-9._:-]{2,80})([ \t]+)(\d{6})\b"
)
_LABELED_TOTP_RE = re.compile(
    r"(?i)\b(totp|otp|auth_code|verification_code)(\s*[:=]\s*)(['\"]?)(\d{6})\3\b"
)
_DISCORD_WEBHOOK_RE = re.compile(
    r"https://(?:(?:ptb|canary)\.)?discord(?:app)?\.com/api(?:/v\d+)?/webhooks/\d+/[A-Za-z0-9._-]+"
)
_GITHUB_TOKEN_RE = re.compile(
    r"\b(?:gh[pousr]_[A-Za-z0-9_]{20,}|github_pat_[A-Za-z0-9_]{20,})\b"
)
_GCP_OAUTH_RE = re.compile(r"\bya29\.[A-Za-z0-9._-]{20,}\b")
_GCP_API_KEY_RE = re.compile(r"\bAIza[0-9A-Za-z_-]{20,}\b")
_GCP_SA_EMAIL_RE = re.compile(
    r"(?i)\b[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.iam\.gserviceaccount\.com\b"
)
_BEARER_RE = re.compile(r"(?i)\b(Bearer\s+)([A-Za-z0-9._~+/=-]{12,})")
_PEM_BLOCK_RE = re.compile(
    r"-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----[\s\S]*?-----END [A-Z0-9 ]*PRIVATE KEY-----"
)
_GCS_URI_RE = re.compile(r"\bgs://([a-z0-9][a-z0-9._-]{1,220})(?=/|\b)")
_GCS_API_BUCKET_RE = re.compile(r"(/b/)([a-z0-9][a-z0-9._-]{1,220})(?=/|\?|\s|$)")
_COLAB_DEV_URL_RE = re.compile(r"https?://[^\s'\"<>)\]}]*\.colab\.dev[^\s'\"<>)\]}]*", re.IGNORECASE)
_QUOTA_PROJECT_KV_RE = re.compile(
    r"(?i)\b(x-goog-user-project|colab_public_api_quota_project|google_cloud_quota_project|"
    r"google_cloud_project|gcloud_project|quota_project_id|quota_project)"
    r"(\s*[:=]\s*)(['\"]?)([^\s'\",;}{]{3,})\3"
)
_KV_SECRET_RE = re.compile(
    r"(?i)\b(totp_secret|secret_key|api_key|access_token|refresh_token|auth_token|"
    r"service_token|webhook_url|private_key|password|passwd|token|secret)"
    r"(\s*[:=]\s*)(['\"]?)([^\s'\",;}{]{6,})\3"
)


def _replace_literals(text: str, literals: Iterable[str], replacement: str) -> str:
    cleaned = [lit for lit in literals if isinstance(lit, str) and len(lit.strip()) >= 3]
    # Replace longest literals first so substrings cannot leave partial fragments.
    for literal in sorted(set(cleaned), key=len, reverse=True):
        if literal in text:
            text = text.replace(literal, replacement)
    return text


def redact_sensitive_text(
    text: str,
    *,
    extra_secrets: Iterable[str] = (),
    bucket_names: Iterable[str] = (),
) -> str:
    """Scrub TOTP codes, tokens, Discord webhooks, secrets, SA emails, and GCS bucket names."""
    if not text:
        return ""

    out = str(text)
    out = _replace_literals(out, extra_secrets, REDACTED_SECRET)
    out = _replace_literals(out, bucket_names, REDACTED_BUCKET)

    out = _PEM_BLOCK_RE.sub(REDACTED_SECRET, out)
    out = _DISCORD_WEBHOOK_RE.sub(REDACTED_WEBHOOK, out)
    out = _GITHUB_TOKEN_RE.sub(REDACTED_TOKEN, out)
    out = _GCP_OAUTH_RE.sub(REDACTED_TOKEN, out)
    out = _GCP_API_KEY_RE.sub(REDACTED_TOKEN, out)
    out = _GCP_SA_EMAIL_RE.sub(REDACTED_SA, out)
    out = _BEARER_RE.sub(rf"\1{REDACTED_TOKEN}", out)
    out = _GCS_URI_RE.sub(f"gs://{REDACTED_BUCKET}", out)
    out = _GCS_API_BUCKET_RE.sub(rf"\1{REDACTED_BUCKET}", out)
    out = _COLAB_DEV_URL_RE.sub(REDACTED_COLAB_URL, out)
    out = _QUOTA_PROJECT_KV_RE.sub(rf"\1\2\3{REDACTED_PROJECT}\3", out)
    out = _AUTH_COMMAND_RE.sub(rf"\1\2\3\4{REDACTED_TOTP}", out)
    out = _LABELED_TOTP_RE.sub(rf"\1\2\3{REDACTED_TOTP}\3", out)
    out = _KV_SECRET_RE.sub(rf"\1\2\3{REDACTED_SECRET}\3", out)
    return out


class RedactingLogFilter(logging.Filter):
    """Logging filter that redacts formatted messages, arguments, and exc_info before emission."""

    def __init__(
        self,
        *,
        extra_secrets: Iterable[str] = (),
        bucket_names: Iterable[str] = (),
    ) -> None:
        super().__init__()
        self._extra_secrets: set[str] = {s for s in extra_secrets if s}
        self._bucket_names: set[str] = {b for b in bucket_names if b}

    def register_secret(self, value: str) -> None:
        if value and len(value.strip()) >= 3:
            self._extra_secrets.add(value)

    def register_bucket(self, bucket_name: str) -> None:
        if bucket_name and len(bucket_name.strip()) >= 3:
            self._bucket_names.add(bucket_name)

    def filter(self, record: logging.LogRecord) -> bool:
        try:
            rendered = record.getMessage()
        except Exception:
            rendered = str(record.msg)
        redacted = redact_sensitive_text(
            rendered,
            extra_secrets=self._extra_secrets,
            bucket_names=self._bucket_names,
        )
        record.msg = redacted
        record.args = ()
        if record.exc_info:
            try:
                formatted_exc = "".join(traceback.format_exception(*record.exc_info)).rstrip("\n")
            except Exception:
                formatted_exc = str(record.exc_info)
            record.exc_text = redact_sensitive_text(
                formatted_exc,
                extra_secrets=self._extra_secrets,
                bucket_names=self._bucket_names,
            )
            record.exc_info = None
        elif record.exc_text:
            record.exc_text = redact_sensitive_text(
                record.exc_text,
                extra_secrets=self._extra_secrets,
                bucket_names=self._bucket_names,
            )
        return True
