"""Mac Studio launchd poller for R33 monthly Colab training authorization and lifecycle.

Implements SPEC §2.1, §2.2, §4, §5.2 (G-B5), §9, and Wei decisions D4 / D5:
- Scans GCS for ``external_requested`` OOF (``oof_request.json``) and full-fit
  (``<cutoff>.<run_id>.request.json`` / ``full_fit_request.json``) requests.
- Opens a monthly confirmation card (added to GitHub Projects with Status=Todo) with
  cohort, candidate list, CU balance, estimated CU/time, ``request_sha256``, and
  deterministic ``run_key``.
- Enforces Wei's 2026-12-16 invariant: EVERY request (both OOF and full-fit) requires
  its own single-line ``go <run_key> <TOTP>`` / ``resume <run_key> <TOTP>`` comment
  authored strictly by ``AngusRepo``.
- Validates TOTP against GitHub's server ``comment.created_at`` (±1 step, one-time use,
  freshness <= 15 min, unedited ``updated_at == created_at``), keeping ``authorized_at``
  anchored to poller verification time and refreshing it on every re-authorization.
- Enforces D5 single-session limit via ``SingleSessionRunnerGuard`` + ``AuthStateStore``,
  protected by a non-blocking cross-process ``fcntl.flock`` and per-card failed-TOTP lockout.
- Delegates execution to C3 ``R33ColabRunner`` via ``DetachedC3RunnerAdapter``.
- Redacts all logs, GitHub cards/comments, Discord payloads, and uncaught exceptions.
"""
from __future__ import annotations

import argparse
from dataclasses import dataclass, field
from datetime import datetime, timezone
import hashlib
import json
import logging
from pathlib import Path
import re
import subprocess
import sys
from typing import Any, Callable, Iterable, Literal, Protocol, Sequence
import urllib.error
import urllib.request

from .auth_store import (
    AuthAction,
    AuthStateStore,
    AuthorizationAlreadyConsumedError,
    AuthorizationError,
    AuthorizationGrant,
    CardLockedError,
    DEFAULT_MAX_COMMENT_AGE_SECONDS,
    DEFAULT_MAX_FAILED_TOTP_ATTEMPTS,
    PollerRunRecord,
    ProcessFileLock,
    RequestDigestMismatchError,
    RequestKind,
    StaleCommentError,
    UnauthorizedAuthorError,
    derive_run_key,
    looks_like_authorization_attempt,
    validate_sha256_hex,
)
from .keychain import (
    DEFAULT_BUCKET_NAME_ACCOUNT,
    DEFAULT_DISCORD_WEBHOOK_ACCOUNT,
    DEFAULT_KEYCHAIN_SERVICE,
    DEFAULT_TOTP_ACCOUNT,
    KeychainError,
    KeychainReader,
    MacOSKeychainReader,
    PollerSecretsConfig,
    PollerSecretsConfigError,
    get_system_boot_id,
    load_poller_secrets_config,
    read_discord_webhook_url,
    read_totp_secret,
    resolve_public_api_quota_project,
    validate_runtime_user_isolation,
)
from .redact import RedactingLogFilter, redact_sensitive_text

EXTERNAL_HEARTBEAT_SCHEMA_VERSION = "r33-external-heartbeat-v1"
FORBIDDEN_NON_SECRET_CONFIG_KEYS: tuple[str, ...] = (
    "colab_public_api_quota_project",
    "quota_project",
    "quota_project_id",
    "google_cloud_project",
    "oauth_token",
    "refresh_token",
    "proxy_token",
)
DEFAULT_COHORTS_PREFIX = "walk_forward/oof_cohorts/"
DEFAULT_STATE_PATH = Path.home() / ".local" / "state" / "stockvision" / "r33_colab_poller_state.json"

from scripts.r33_colab.runner.ledger import (
    GPU_WAIT_MAX_ATTEMPTS,
    GPU_WAIT_POLL_INTERVAL_MAX_S,
    GPU_WAIT_POLL_INTERVAL_MIN_S,
    MONTHLY_TOTAL_CU_CAP,
    STAGE_CU_CAPS,
)

# SPEC §5.4 monthly estimates and single-source per-stage CU caps (Card #1040: read from ledger.py).
OOF_ESTIMATED_CU_RANGE = "27-46 CU"
OOF_ESTIMATED_WALL_HOURS = "10-17 h"
OOF_STAGE_CU_CAP = int(STAGE_CU_CAPS["monthly_oof"])

FULL_FIT_ESTIMATED_CU_RANGE = "3-10 CU"
FULL_FIT_ESTIMATED_WALL_HOURS = "1-2.5 h"
FULL_FIT_STAGE_CU_CAP = int(STAGE_CU_CAPS["monthly_full_fit"])

RunnerState = Literal["running", "completed", "interrupted", "failed"]

_OOF_DISPATCH_RE = re.compile(r"^(?P<base>.+)/(?P<cohort>[^/]+)/dispatch\.json$")
_FF_RECEIPT_RE = re.compile(
    r"^(?P<base>.+)/(?P<cohort>[^/]+)/full_fit/(?P<cutoff>\d{4}-\d{2}-\d{2})\.json$"
)
_FF_DIRECT_RE = re.compile(
    r"^(?P<base>.+)/(?P<cohort>[^/]+)(?:/full_fit)?/full_fit_request\.json$"
)


def compute_request_sha256(payload: dict[str, Any]) -> str:
    """Canonical SHA-256 aligned with C4 ``external_producer.compute_request_sha256``."""
    unsigned = {key: value for key, value in payload.items() if key != "request_sha256"}
    canonical = json.dumps(unsigned, sort_keys=True, allow_nan=False)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


@dataclass(frozen=True)
class ExternalRequest:
    cohort_id: str
    request_kind: RequestKind
    request_path: str
    request_sha256: str
    run_key: str
    candidate_models: tuple[str, ...]
    payload: dict[str, Any] = field(repr=False)
    knowledge_cutoff_date: str | None = None
    run_id: str | None = None
    estimated_cu_range: str = OOF_ESTIMATED_CU_RANGE
    estimated_wall_hours: str = OOF_ESTIMATED_WALL_HOURS
    stage_cu_cap: int = OOF_STAGE_CU_CAP


@dataclass(frozen=True)
class CuBalanceSnapshot:
    remaining_cu: float | None
    summary: str


@dataclass(frozen=True)
class ConfirmationCardRef:
    issue_number: int
    issue_url: str
    project_item_id: str | None = None


@dataclass(frozen=True)
class IssueComment:
    comment_id: str
    author_login: str
    body: str
    created_at: str = ""
    updated_at: str = ""


@dataclass(frozen=True)
class RunnerAlert:
    seq: int
    code: str
    message: str
    session_name: str = ""
    created_at: str = ""


@dataclass(frozen=True)
class RunnerSessionResult:
    session_id: str
    status: RunnerState = "running"
    detail: str = ""
    cu_used: float | None = None
    alerts: tuple[RunnerAlert, ...] = ()


@dataclass(frozen=True)
class RunnerStatus:
    session_id: str
    status: RunnerState
    detail: str = ""
    cu_used: float | None = None
    alerts: tuple[RunnerAlert, ...] = ()


@dataclass
class PollCycleReport:
    status: str = "ok"
    blocked_reason: str | None = None
    keychain_locked_alert_sent: bool = False
    scanned_requests: int = 0
    cards_opened: list[str] = field(default_factory=list)
    sessions_started: list[str] = field(default_factory=list)
    runs_completed: list[str] = field(default_factory=list)
    runs_interrupted: list[str] = field(default_factory=list)
    runs_failed: list[str] = field(default_factory=list)
    cards_locked: list[str] = field(default_factory=list)
    cards_abandoned_closed: list[str] = field(default_factory=list)
    alerts_forwarded: list[dict[str, str]] = field(default_factory=list)
    preflight_blocked: list[dict[str, Any]] = field(default_factory=list)
    record_errors: list[dict[str, str]] = field(default_factory=list)
    rejected_authorizations: list[dict[str, str]] = field(default_factory=list)
    skipped_invalid_requests: list[dict[str, str]] = field(default_factory=list)


# ---------------------------------------------------------------------------
# Injectable Adapter Protocols
# ---------------------------------------------------------------------------


class GcsRequestStore(Protocol):
    def list_paths(self, prefix: str) -> list[str]: ...
    def read_json(self, path: str) -> dict[str, Any] | None: ...
    def read_bytes(self, path: str) -> bytes | None: ...
    def exists(self, path: str) -> bool: ...
    def write_json(self, path: str, payload: dict[str, Any]) -> None: ...


class GitHubBoardClient(Protocol):
    def create_confirmation_issue(
        self,
        *,
        title: str,
        body: str,
        labels: Sequence[str] = (),
    ) -> ConfirmationCardRef: ...

    def list_issue_comments(self, issue_number: int) -> list[IssueComment]: ...
    def post_issue_comment(self, issue_number: int, body: str) -> None: ...

    def mark_issue_done(
        self,
        issue_number: int,
        *,
        project_item_id: str | None = None,
        close_issue: bool = True,
    ) -> None: ...


class DiscordNotifier(Protocol):
    def send_message(self, content: str) -> None: ...


class CuBalanceProvider(Protocol):
    def get_cu_balance(self) -> CuBalanceSnapshot: ...


class RunnerClient(Protocol):
    """Decoupled non-blocking interface to C3 Colab runner (start / poll)."""

    def start_session(
        self,
        request: ExternalRequest,
        grant: AuthorizationGrant,
    ) -> RunnerSessionResult: ...

    def poll_session(
        self,
        session_id: str,
        request: ExternalRequest,
    ) -> RunnerStatus: ...


# ---------------------------------------------------------------------------
# D5 Single-Session Runner Boundary Guard
# ---------------------------------------------------------------------------


class SingleSessionRunnerGuard:
    """Enforces D5 at the C3 boundary: each ``AuthorizationGrant`` creates at most 1 session."""

    def __init__(self, runner: RunnerClient, auth_store: AuthStateStore) -> None:
        self._runner = runner
        self._auth_store = auth_store

    def start_session(
        self,
        request: ExternalRequest,
        grant: AuthorizationGrant,
        *,
        now: datetime | None = None,
    ) -> RunnerSessionResult:
        # Consume BEFORE invoking runner so even a partial/failed launch cannot be retried.
        consumed_grant = self._auth_store.consume_grant_for_session(
            grant.grant_id,
            now=now,
        )
        result = self._runner.start_session(request, consumed_grant)
        self._auth_store.attach_session_id(
            grant.grant_id,
            result.session_id,
            active=(result.status == "running"),
        )
        return result

    def poll_session(self, session_id: str, request: ExternalRequest) -> RunnerStatus:
        return self._runner.poll_session(session_id, request)

    def preflight_errors(self, request: ExternalRequest | None = None) -> list[str]:
        fn = getattr(self._runner, "preflight_errors", None)
        if callable(fn):
            return list(fn(request))
        return []

    def stop_session(self, session_id: str, request: ExternalRequest) -> None:
        fn = getattr(self._runner, "stop_session", None)
        if callable(fn):
            fn(session_id, request)


# ---------------------------------------------------------------------------
# Concrete Mac Adapters (Discord via Keychain, GCS, gh CLI, CU balance)
# ---------------------------------------------------------------------------


HttpPostFn = Callable[[str, bytes, dict[str, str], float], int]


def _default_http_post(url: str, body: bytes, headers: dict[str, str], timeout_s: float) -> int:
    req = urllib.request.Request(url, data=body, headers=headers, method="POST")
    with urllib.request.urlopen(req, timeout=timeout_s) as resp:
        return int(getattr(resp, "status", 200))


class KeychainDiscordNotifier:
    """Posts redacted notifications to a Discord webhook URL fetched from macOS Keychain."""

    def __init__(
        self,
        keychain: KeychainReader,
        *,
        service: str = DEFAULT_KEYCHAIN_SERVICE,
        account: str = DEFAULT_DISCORD_WEBHOOK_ACCOUNT,
        bucket_names: Iterable[str] = (),
        http_post: HttpPostFn = _default_http_post,
        timeout_seconds: float = 10.0,
    ) -> None:
        self._keychain = keychain
        self._service = service
        self._account = account
        self._bucket_names = tuple(bucket_names)
        self._http_post = http_post
        self._timeout_seconds = timeout_seconds

    def send_message(self, content: str) -> None:
        webhook_url = read_discord_webhook_url(
            self._keychain,
            service=self._service,
            account=self._account,
        )
        safe_content = redact_sensitive_text(
            content,
            extra_secrets=(webhook_url,),
            bucket_names=self._bucket_names,
        )
        payload = json.dumps({"content": safe_content[:1950]}).encode("utf-8")
        headers = {
            "Content-Type": "application/json",
            "User-Agent": "stockvision-r33-colab-poller/1.0",
        }
        try:
            status = self._http_post(webhook_url, payload, headers, self._timeout_seconds)
        except Exception as exc:
            safe_err = redact_sensitive_text(
                str(exc),
                extra_secrets=(webhook_url,),
                bucket_names=self._bucket_names,
            )
            raise RuntimeError(f"discord_webhook_post_failed:{safe_err}") from None
        if status < 200 or status >= 300:
            raise RuntimeError(f"discord_webhook_http_error:status={status}")


class FileDiscordNotifier:
    """Posts redacted notifications to a Discord webhook URL stored in a strict 0600 config file (Wei 12/17 AQ)."""

    def __init__(
        self,
        *,
        secrets_config_path: Path | None = None,
        webhook_url: str | None = None,
        bucket_names: Iterable[str] = (),
        http_post: HttpPostFn | None = None,
        timeout_seconds: float = 10.0,
    ) -> None:
        if secrets_config_path is None and not str(webhook_url or "").strip():
            raise PollerSecretsConfigError("secrets_config_discord_webhook_missing")
        self._secrets_config_path = Path(secrets_config_path) if secrets_config_path is not None else None
        self._webhook_url = str(webhook_url or "").strip() or None
        self._bucket_names = tuple(bucket_names)
        self._http_post = http_post
        self._timeout_seconds = timeout_seconds

    def _resolve_webhook_and_buckets(self) -> tuple[str, tuple[str, ...]]:
        if self._secrets_config_path is not None:
            cfg = load_poller_secrets_config(self._secrets_config_path)
            buckets = tuple(dict.fromkeys((*self._bucket_names, cfg.gcs_models_bucket)))
            return cfg.discord_webhook_url, buckets
        url = str(self._webhook_url or "").strip()
        if not url.startswith("https://"):
            raise PollerSecretsConfigError("secrets_config_discord_webhook_invalid_scheme")
        return url, self._bucket_names

    def send_message(self, content: str) -> None:
        webhook_url, bucket_names = self._resolve_webhook_and_buckets()
        safe_content = redact_sensitive_text(
            content,
            extra_secrets=(webhook_url,),
            bucket_names=bucket_names,
        )
        payload = json.dumps({"content": safe_content[:1950]}).encode("utf-8")
        headers = {
            "Content-Type": "application/json",
            "User-Agent": "stockvision-r33-colab-poller/1.0",
        }
        post_fn = self._http_post or _default_http_post
        try:
            status = post_fn(webhook_url, payload, headers, self._timeout_seconds)
        except Exception as exc:
            safe_err = redact_sensitive_text(
                str(exc),
                extra_secrets=(webhook_url,),
                bucket_names=bucket_names,
            )
            raise RuntimeError(f"discord_webhook_post_failed:{safe_err}") from None
        if status < 200 or status >= 300:
            raise RuntimeError(f"discord_webhook_http_error:status={status}")


class GcsClientRequestStore:
    """Thin GCS adapter backed by ``google.cloud.storage`` (no bucket name logged)."""

    def __init__(self, bucket: Any) -> None:
        self._bucket = bucket

    def list_paths(self, prefix: str) -> list[str]:
        return sorted(blob.name for blob in self._bucket.list_blobs(prefix=prefix))

    def read_json(self, path: str) -> dict[str, Any] | None:
        blob = self._bucket.blob(path)
        if not blob.exists():
            return None
        data = json.loads(blob.download_as_text())
        if not isinstance(data, dict):
            raise ValueError(f"gcs_json_not_object:{path}")
        return data

    def read_bytes(self, path: str) -> bytes | None:
        blob = self._bucket.blob(path)
        if not blob.exists():
            return None
        return bytes(blob.download_as_bytes())

    def download_to_path(self, path: str, dest: Path) -> bool:
        """Stream-download object directly to ``dest`` to avoid buffering GB-scale shards in RAM (S1)."""
        blob = self._bucket.blob(path)
        if not blob.exists():
            return False
        blob.download_to_filename(str(dest))
        return True

    def exists(self, path: str) -> bool:
        return bool(self._bucket.blob(path).exists())

    def write_json(self, path: str, payload: dict[str, Any]) -> None:
        blob = self._bucket.blob(path)
        blob.upload_from_string(
            json.dumps(payload, sort_keys=True),
            content_type="application/json",
        )


class GhCliBoardClient:
    """GitHub confirmation card adapter backed by ``gh`` CLI."""

    def __init__(
        self,
        *,
        board_repo: str = "AngusRepo/stockvision-board",
        project_owner: str | None = None,
        project_number: int | None = None,
        todo_status_option_id: str | None = None,
        done_status_option_id: str | None = None,
        project_id: str | None = None,
        status_field_id: str | None = None,
        timeout_seconds: float = 20.0,
    ) -> None:
        self._board_repo = board_repo
        self._project_owner = project_owner
        self._project_number = project_number
        self._todo_status_option_id = todo_status_option_id
        self._done_status_option_id = done_status_option_id
        self._project_id = project_id
        self._status_field_id = status_field_id
        self._timeout_seconds = timeout_seconds

    def _run_gh(self, args: Sequence[str]) -> str:
        proc = subprocess.run(
            ["gh", *args],
            capture_output=True,
            text=True,
            check=False,
            timeout=self._timeout_seconds,
        )
        if proc.returncode != 0:
            raise RuntimeError(f"gh_command_failed:rc={proc.returncode}")
        return proc.stdout

    def _set_project_status(self, project_item_id: str, option_id: str) -> None:
        if not (project_item_id and self._project_id and self._status_field_id and option_id):
            return
        self._run_gh(
            [
                "project",
                "item-edit",
                "--id",
                project_item_id,
                "--project-id",
                self._project_id,
                "--field-id",
                self._status_field_id,
                "--single-select-option-id",
                option_id,
            ]
        )

    def create_confirmation_issue(
        self,
        *,
        title: str,
        body: str,
        labels: Sequence[str] = (),
    ) -> ConfirmationCardRef:
        cmd = [
            "issue",
            "create",
            "-R",
            self._board_repo,
            "--title",
            title,
            "--body",
            body,
        ]
        for label in labels:
            clean_label = str(label or "").strip()
            if clean_label:
                cmd.extend(["--label", clean_label])
        url = self._run_gh(cmd).strip().splitlines()[-1].strip()
        issue_number = int(url.rstrip("/").split("/")[-1])
        project_item_id: str | None = None
        if self._project_owner and self._project_number is not None:
            raw_item = self._run_gh(
                [
                    "project",
                    "item-add",
                    str(self._project_number),
                    "--owner",
                    self._project_owner,
                    "--url",
                    url,
                    "--format",
                    "json",
                ]
            )
            parsed = json.loads(raw_item)
            project_item_id = parsed.get("id")
            if project_item_id and self._todo_status_option_id:
                self._set_project_status(project_item_id, self._todo_status_option_id)
        return ConfirmationCardRef(
            issue_number=issue_number,
            issue_url=url,
            project_item_id=project_item_id,
        )

    def list_issue_comments(self, issue_number: int) -> list[IssueComment]:
        out = self._run_gh(
            [
                "api",
                f"repos/{self._board_repo}/issues/{int(issue_number)}/comments",
                "--paginate",
            ]
        )
        rows = json.loads(out or "[]")
        comments: list[IssueComment] = []
        for row in rows:
            if not isinstance(row, dict):
                continue
            user = row.get("user") if isinstance(row.get("user"), dict) else {}
            comments.append(
                IssueComment(
                    comment_id=str(row.get("id", "")),
                    author_login=str(user.get("login", "")),
                    body=str(row.get("body", "")),
                    created_at=str(row.get("created_at", "")),
                    updated_at=str(row.get("updated_at", "")),
                )
            )
        return comments

    def post_issue_comment(self, issue_number: int, body: str) -> None:
        self._run_gh(
            [
                "issue",
                "comment",
                str(int(issue_number)),
                "-R",
                self._board_repo,
                "--body",
                body,
            ]
        )

    def mark_issue_done(
        self,
        issue_number: int,
        *,
        project_item_id: str | None = None,
        close_issue: bool = True,
    ) -> None:
        if project_item_id and self._done_status_option_id:
            self._set_project_status(project_item_id, self._done_status_option_id)
        if close_issue:
            self._run_gh(
                [
                    "issue",
                    "close",
                    str(int(issue_number)),
                    "-R",
                    self._board_repo,
                ]
            )


class StaticCuBalanceProvider:
    """Fallback/test CU balance provider."""

    def __init__(self, remaining_cu: float | None = None, summary: str = "unknown") -> None:
        self._snapshot = CuBalanceSnapshot(remaining_cu=remaining_cu, summary=summary)

    def get_cu_balance(self) -> CuBalanceSnapshot:
        return self._snapshot


# ---------------------------------------------------------------------------
# Confirmation Card Formatting (Zero Leakage)
# ---------------------------------------------------------------------------


def _dedupe_models(items: Iterable[Any]) -> tuple[str, ...]:
    seen: set[str] = set()
    ordered: list[str] = []
    for item in items:
        name = str(item or "").strip()
        if name and name not in seen:
            seen.add(name)
            ordered.append(name)
    return tuple(ordered)


def build_confirmation_card_title(request: ExternalRequest) -> str:
    kind_label = "OOF" if request.request_kind == "oof" else "Full-Fit"
    return f"[ml/colab] R33 月訓確認卡（{kind_label}）{request.cohort_id}"


def build_confirmation_card_body(
    request: ExternalRequest,
    cu_balance: CuBalanceSnapshot,
    *,
    requires_resume: bool = False,
    bucket_names: Iterable[str] = (),
    boot_backend: str = "cli",
    gpu_type: str = "A100",
    max_runtime_s: int | None = None,
    extra_secrets: Iterable[str] = (),
) -> str:
    """Render confirmation card body with all SPEC §2.1 / C7 / Card #992 fields and zero secrets."""
    kind_label = "Part 1 (OOF)" if request.request_kind == "oof" else "Part 2 (Full-Fit)"
    eff_backend = str(boot_backend or "cli").strip().lower() or "cli"
    eff_gpu = str(gpu_type or "A100").strip().upper() or "A100"
    cu_text = (
        f"{cu_balance.remaining_cu:.2f} CU ({cu_balance.summary})"
        if cu_balance.remaining_cu is not None
        else cu_balance.summary
    )
    models_lines = (
        "\n".join(f"- `{model}`" for model in request.candidate_models)
        if request.candidate_models
        else "- (未於 request 載明)"
    )
    expected_action = "resume" if requires_resume else "go"

    min_wait_m = int(round(GPU_WAIT_POLL_INTERVAL_MIN_S / 60))
    max_wait_m = int(round(GPU_WAIT_POLL_INTERVAL_MAX_S / 60))
    meta_lines = [
        "Parent: #663",
        "",
        "## R33 Colab 月訓授權確認卡",
        "",
        f"- **Cohort**: `{request.cohort_id}`",
        f"- **Stage**: `{kind_label}`",
        f"- **Boot Backend**: `{eff_backend}`",
        f"- **GPU 機型**: `{eff_gpu}`（等不到時每 {min_wait_m}–{max_wait_m} 分鐘隨機間隔重試、最多 {GPU_WAIT_MAX_ATTEMPTS} 次後回報 `gpu_unavailable` 並立即通知 Wei 決定，不自動改換其他機型或改用 Modal）",
    ]
    if max_runtime_s is not None:
        hours_str = f"{float(max_runtime_s) / 3600.0:.2f}".rstrip("0").rstrip(".")
        meta_lines.append(
            f"- **單次時間上限**: `{int(max_runtime_s)}s`（約 `{hours_str}h`，看守強制關機同步）"
        )
    meta_lines.extend(
        [
            f"- **候選模型數**: `{len(request.candidate_models)}`",
            f"- **目前 CU 餘額**: `{cu_text}`",
            f"- **預估 CU / 時間**: `{request.estimated_cu_range}` / `{request.estimated_wall_hours}`（stage cap: `{request.stage_cu_cap} CU`）",
            f"- **request_sha256**: `{request.request_sha256}`",
            f"- **run_key**: `{request.run_key}`",
            "",
            "## 候選名單",
            models_lines,
            "",
            "## 授權方式（限 Wei 本人以 AngusRepo 帳號＋一次性 TOTP）",
            f"- 請單行留言格式：`<{expected_action}> <run_key> <TOTP>`（不得夾雜額外文字或換行）。",
            "- 每次授權僅允許建立 **1 個** Colab session，不自動重試（D5）；若中斷需另給新 TOTP。",
            "- 本卡為一次性工作項目，run 完成或終止後將自動移至 Done。",
        ]
    )
    raw_body = "\n".join(meta_lines)
    return redact_sensitive_text(
        raw_body,
        extra_secrets=extra_secrets,
        bucket_names=bucket_names,
    )


# ---------------------------------------------------------------------------
# Main Poller Orchestrator
# ---------------------------------------------------------------------------


class ColabPoller:
    """Stateful Mac poller coordinating GCS request scan, TOTP auth, C3 runner, and notifications."""

    def __init__(
        self,
        *,
        gcs_store: GcsRequestStore,
        board_client: GitHubBoardClient,
        discord_notifier: DiscordNotifier,
        runner_client: RunnerClient,
        auth_store: AuthStateStore,
        keychain: KeychainReader,
        cu_provider: CuBalanceProvider | None = None,
        cohorts_prefix: str = DEFAULT_COHORTS_PREFIX,
        keychain_service: str = DEFAULT_KEYCHAIN_SERVICE,
        totp_account: str = DEFAULT_TOTP_ACCOUNT,
        bucket_names: Iterable[str] = (),
        extra_secrets: Iterable[str] = (),
        boot_backend: str = "cli",
        gpu_type: str = "A100",
        max_runtime_s: int | None = None,
        card_labels: Sequence[str] = ("r33-colab-confirm",),
        max_comment_age_seconds: int = DEFAULT_MAX_COMMENT_AGE_SECONDS,
        max_failed_totp_attempts: int = DEFAULT_MAX_FAILED_TOTP_ATTEMPTS,
        dry_run: bool = False,
        expected_user: str | None = None,
        boot_id_fn: Callable[[], str] | None = None,
        now_fn: Callable[[], datetime] | None = None,
        logger: logging.Logger | None = None,
    ) -> None:
        self._gcs = gcs_store
        self._board = board_client
        self._discord = discord_notifier
        self._auth_store = auth_store
        self._runner_guard = SingleSessionRunnerGuard(runner_client, auth_store)
        self._keychain = keychain
        self._cu_provider = cu_provider or StaticCuBalanceProvider()
        self._cohorts_prefix = cohorts_prefix.rstrip("/") + "/"
        self._keychain_service = keychain_service
        self._totp_account = totp_account
        self._bucket_names = tuple(b for b in bucket_names if b)
        self._extra_secrets = tuple(s for s in extra_secrets if isinstance(s, str) and s.strip())
        self._boot_backend = str(boot_backend or "cli").strip().lower() or "cli"
        self._gpu_type = str(gpu_type or "A100").strip().upper() or "A100"
        self._max_runtime_s = int(max_runtime_s) if max_runtime_s is not None else None
        self._card_labels = tuple(
            lbl.strip() for lbl in card_labels if isinstance(lbl, str) and lbl.strip()
        )
        self._max_comment_age_seconds = int(max_comment_age_seconds)
        self._max_failed_totp_attempts = max(1, int(max_failed_totp_attempts))
        self._dry_run = bool(dry_run)
        self._expected_user = str(expected_user or "").strip() or "r33poller"
        self._boot_id_fn = boot_id_fn or get_system_boot_id
        self._now_fn = now_fn or (lambda: datetime.now(timezone.utc))

        self._logger = logger or logging.getLogger("scripts.r33_colab.poller")
        self._log_filter = RedactingLogFilter(
            extra_secrets=self._extra_secrets,
            bucket_names=self._bucket_names,
        )
        if not any(isinstance(f, RedactingLogFilter) for f in self._logger.filters):
            self._logger.addFilter(self._log_filter)

    def _redact(self, text: str, *, extra_secrets: Iterable[str] = ()) -> str:
        merged_secrets = (*self._extra_secrets, *extra_secrets)
        return redact_sensitive_text(
            text,
            extra_secrets=merged_secrets,
            bucket_names=self._bucket_names,
        )

    def _now(self) -> datetime:
        return self._now_fn().astimezone(timezone.utc)

    def _notify_discord(self, message: str) -> None:
        safe_msg = self._redact(message)
        if self._dry_run:
            self._logger.info("[dry-run] skip Discord notification (chars=%d)", len(safe_msg))
            return
        self._discord.send_message(safe_msg)

    def _safe_notify_discord(self, message: str) -> None:
        try:
            self._notify_discord(message)
        except Exception as exc:
            self._logger.warning(
                "Best-effort Discord notification failed (%s): %s",
                type(exc).__name__,
                self._redact(str(exc)),
            )

    def _post_card_comment(self, issue_number: int, message: str) -> None:
        safe_msg = self._redact(message)
        if self._dry_run:
            self._logger.info("[dry-run] skip issue #%d comment (chars=%d)", issue_number, len(safe_msg))
            return
        self._board.post_issue_comment(issue_number, safe_msg)

    def _safe_post_card_comment(self, issue_number: int, message: str) -> None:
        if issue_number <= 0:
            return
        try:
            self._post_card_comment(issue_number, message)
        except Exception as exc:
            self._logger.warning(
                "Best-effort confirmation card #%d comment failed (%s): %s",
                issue_number,
                type(exc).__name__,
                self._redact(str(exc)),
            )

    def _safe_mark_issue_done(
        self,
        issue_number: int,
        *,
        project_item_id: str | None = None,
        close_issue: bool = True,
    ) -> None:
        if issue_number <= 0 or self._dry_run:
            return
        try:
            self._board.mark_issue_done(
                issue_number,
                project_item_id=project_item_id,
                close_issue=close_issue,
            )
        except Exception as exc:
            self._logger.warning(
                "Best-effort mark_issue_done #%d failed (%s): %s",
                issue_number,
                type(exc).__name__,
                self._redact(str(exc)),
            )

    def _write_heartbeat(
        self,
        *,
        cohort_id: str,
        stage: str,
        run_key: str,
        authorized_at: str | None = None,
        session_id: str | None = None,
        cu_used: float | None = None,
        detail: str | None = None,
    ) -> None:
        if self._dry_run:
            return
        path = f"{self._cohorts_prefix}{cohort_id}/external_heartbeat.json"
        payload: dict[str, Any] = {
            "schema_version": EXTERNAL_HEARTBEAT_SCHEMA_VERSION,
            "cohort_id": cohort_id,
            "producer": "colab",
            "boot_backend": self._boot_backend,
            "gpu_type": self._gpu_type,
            "updated_at": self._now().isoformat(),
            "stage": stage,
            "run_key": run_key,
        }
        if self._max_runtime_s is not None:
            payload["max_runtime_s"] = self._max_runtime_s
        if authorized_at:
            payload["authorized_at"] = authorized_at
        if session_id:
            payload["session_id"] = session_id
        if cu_used is not None:
            payload["cu_used"] = cu_used
        if detail:
            payload["detail"] = self._redact(detail)
        self._gcs.write_json(path, payload)

    def _safe_write_heartbeat(
        self,
        *,
        cohort_id: str,
        stage: str,
        run_key: str,
        authorized_at: str | None = None,
        session_id: str | None = None,
        cu_used: float | None = None,
        detail: str | None = None,
    ) -> None:
        try:
            self._write_heartbeat(
                cohort_id=cohort_id,
                stage=stage,
                run_key=run_key,
                authorized_at=authorized_at,
                session_id=session_id,
                cu_used=cu_used,
                detail=detail,
            )
        except Exception as exc:
            self._logger.warning(
                "Best-effort heartbeat write failed cohort=%s stage=%s (%s): %s",
                cohort_id,
                stage,
                type(exc).__name__,
                self._redact(str(exc)),
            )

    def _verify_request_document(
        self,
        request_path: str,
        *,
        expected_dispatch_sha256: str | None = None,
    ) -> tuple[dict[str, Any], str]:
        doc = self._gcs.read_json(request_path)
        if not isinstance(doc, dict):
            raise RequestDigestMismatchError(f"request_missing_or_corrupt:{request_path}")
        recorded_sha = validate_sha256_hex(
            str(doc.get("request_sha256") or ""),
            field_name="request_doc_sha256",
        )
        computed_sha = compute_request_sha256(doc)
        if recorded_sha != computed_sha:
            raise RequestDigestMismatchError(f"request_sha256_tampered:{request_path}")
        if expected_dispatch_sha256 is not None:
            dispatch_sha = validate_sha256_hex(
                expected_dispatch_sha256,
                field_name="dispatch_request_sha256",
            )
            if dispatch_sha != computed_sha:
                raise RequestDigestMismatchError(f"dispatch_request_sha256_mismatch:{request_path}")
        return doc, computed_sha

    def scan_pending_requests(
        self,
        report: PollCycleReport | None = None,
    ) -> list[ExternalRequest]:
        """Discover pending ``external_requested`` OOF and full-fit requests on GCS."""
        paths = self._gcs.list_paths(self._cohorts_prefix)
        discovered: list[ExternalRequest] = []
        seen_full_fit_cohorts: set[str] = set()

        for path in paths:
            # 1. OOF dispatch.json
            oof_match = _OOF_DISPATCH_RE.match(path)
            if oof_match:
                cohort_id = oof_match.group("cohort")
                base = oof_match.group("base")
                dispatch = self._gcs.read_json(path)
                if not isinstance(dispatch, dict):
                    continue
                if (
                    str(dispatch.get("status") or "").strip() != "external_requested"
                    or str(dispatch.get("producer") or "").strip().lower() != "colab"
                ):
                    continue
                manifest_path = f"{base}/{cohort_id}/manifest.json"
                if self._gcs.exists(manifest_path):
                    manifest = self._gcs.read_json(manifest_path)
                    if isinstance(manifest, dict) and manifest.get("status") == "ready":
                        continue
                request_path = str(dispatch.get("request_path") or f"{base}/{cohort_id}/oof_request.json")
                try:
                    req_doc, req_sha = self._verify_request_document(
                        request_path,
                        expected_dispatch_sha256=dispatch.get("request_sha256"),
                    )
                except AuthorizationError as exc:
                    self._logger.warning(
                        "Skipping invalid OOF request cohort=%s reason=%s",
                        cohort_id,
                        str(exc),
                    )
                    if report is not None:
                        report.skipped_invalid_requests.append(
                            {"cohort_id": cohort_id, "kind": "oof", "reason": str(exc)}
                        )
                    continue
                models = _dedupe_models(
                    list(req_doc.get("models") or [])
                    + list(req_doc.get("challenger_models") or [])
                )
                run_key = derive_run_key(cohort_id, "oof", req_sha)
                discovered.append(
                    ExternalRequest(
                        cohort_id=cohort_id,
                        request_kind="oof",
                        request_path=request_path,
                        request_sha256=req_sha,
                        run_key=run_key,
                        candidate_models=models,
                        payload=req_doc,
                        knowledge_cutoff_date=req_doc.get("knowledge_cutoff_date"),
                        estimated_cu_range=OOF_ESTIMATED_CU_RANGE,
                        estimated_wall_hours=OOF_ESTIMATED_WALL_HOURS,
                        stage_cu_cap=OOF_STAGE_CU_CAP,
                    )
                )
                continue

            # 2. C4 canonical full-fit receipt: full_fit/<cutoff>.json
            ff_match = _FF_RECEIPT_RE.match(path)
            if ff_match:
                cohort_id = ff_match.group("cohort")
                base = ff_match.group("base")
                cutoff = ff_match.group("cutoff")
                receipt = self._gcs.read_json(path)
                if not isinstance(receipt, dict):
                    continue
                status = str(receipt.get("status") or "").strip()
                if status not in {"dispatched", "pending", "external_requested"}:
                    continue
                if receipt.get("terminal_payload_path"):
                    continue
                dispatch_obj = receipt.get("dispatch") if isinstance(receipt.get("dispatch"), dict) else {}
                orch = (
                    dispatch_obj.get("orchestrator_result")
                    if isinstance(dispatch_obj.get("orchestrator_result"), dict)
                    else {}
                )
                if str(orch.get("producer") or "").strip().lower() != "colab":
                    continue
                run_id = str(receipt.get("run_id") or "").strip()
                if run_id:
                    terminal_path = f"{base}/{cohort_id}/full_fit/{cutoff}.{run_id}.terminal.json"
                    if self._gcs.exists(terminal_path):
                        continue
                request_path = str(
                    orch.get("request_path")
                    or (
                        f"{base}/{cohort_id}/full_fit/{cutoff}.{run_id}.request.json"
                        if run_id
                        else f"{base}/{cohort_id}/full_fit/full_fit_request.json"
                    )
                )
                try:
                    req_doc, req_sha = self._verify_request_document(
                        request_path,
                        expected_dispatch_sha256=orch.get("request_sha256"),
                    )
                except AuthorizationError as exc:
                    self._logger.warning(
                        "Skipping invalid full-fit request cohort=%s reason=%s",
                        cohort_id,
                        str(exc),
                    )
                    if report is not None:
                        report.skipped_invalid_requests.append(
                            {"cohort_id": cohort_id, "kind": "full_fit", "reason": str(exc)}
                        )
                    continue
                models = _dedupe_models(
                    req_doc.get("release_models")
                    or req_doc.get("models")
                    or []
                )
                run_key = derive_run_key(cohort_id, "full_fit", req_sha)
                seen_full_fit_cohorts.add(cohort_id)
                discovered.append(
                    ExternalRequest(
                        cohort_id=cohort_id,
                        request_kind="full_fit",
                        request_path=request_path,
                        request_sha256=req_sha,
                        run_key=run_key,
                        candidate_models=models,
                        payload=req_doc,
                        knowledge_cutoff_date=cutoff,
                        run_id=run_id or None,
                        estimated_cu_range=FULL_FIT_ESTIMATED_CU_RANGE,
                        estimated_wall_hours=FULL_FIT_ESTIMATED_WALL_HOURS,
                        stage_cu_cap=FULL_FIT_STAGE_CU_CAP,
                    )
                )
                continue

        # 3. Direct full_fit_request.json (standalone / SPEC literal path)
        for path in paths:
            direct_match = _FF_DIRECT_RE.match(path)
            if not direct_match:
                continue
            cohort_id = direct_match.group("cohort")
            if cohort_id in seen_full_fit_cohorts:
                continue
            raw_doc = self._gcs.read_json(path)
            if not isinstance(raw_doc, dict):
                continue
            if (
                str(raw_doc.get("status") or "").strip() != "external_requested"
                or str(raw_doc.get("producer") or "").strip().lower() != "colab"
            ):
                continue
            try:
                req_doc, req_sha = self._verify_request_document(path)
            except AuthorizationError as exc:
                self._logger.warning(
                    "Skipping invalid direct full-fit request cohort=%s reason=%s",
                    cohort_id,
                    str(exc),
                )
                if report is not None:
                    report.skipped_invalid_requests.append(
                        {"cohort_id": cohort_id, "kind": "full_fit", "reason": str(exc)}
                    )
                continue
            models = _dedupe_models(
                req_doc.get("release_models")
                or req_doc.get("models")
                or []
            )
            run_key = derive_run_key(cohort_id, "full_fit", req_sha)
            discovered.append(
                ExternalRequest(
                    cohort_id=cohort_id,
                    request_kind="full_fit",
                    request_path=path,
                    request_sha256=req_sha,
                    run_key=run_key,
                    candidate_models=models,
                    payload=req_doc,
                    knowledge_cutoff_date=req_doc.get("knowledge_cutoff_date"),
                    run_id=req_doc.get("run_id"),
                    estimated_cu_range=FULL_FIT_ESTIMATED_CU_RANGE,
                    estimated_wall_hours=FULL_FIT_ESTIMATED_WALL_HOURS,
                    stage_cu_cap=FULL_FIT_STAGE_CU_CAP,
                )
            )

        return discovered

    def _register_or_attach_request(
        self,
        request: ExternalRequest,
        report: PollCycleReport,
    ) -> PollerRunRecord | None:
        existing = self._auth_store.get_run(request.run_key)
        if existing is not None:
            return existing

        # Wei 2026-12-16 AQ (SPEC §9): EVERY request (both OOF and full-fit) requires its own
        # confirmation card and explicit Wei TOTP authorization. Full-fit NEVER reuses an OOF
        # session without TOTP.
        prior_oof = (
            self._auth_store.find_run_by_cohort_and_kind(request.cohort_id, "oof")
            if request.request_kind == "full_fit"
            else None
        )
        cu_balance = self._cu_provider.get_cu_balance()
        title = self._redact(build_confirmation_card_title(request))
        body = build_confirmation_card_body(
            request,
            cu_balance,
            requires_resume=False,
            bucket_names=self._bucket_names,
            boot_backend=self._boot_backend,
            gpu_type=self._gpu_type,
            max_runtime_s=self._max_runtime_s,
            extra_secrets=self._extra_secrets,
        )
        if self._dry_run:
            self._logger.info(
                "[dry-run] would open confirmation card for run_key=%s cohort=%s kind=%s",
                request.run_key,
                request.cohort_id,
                request.request_kind,
            )
            return None

        card = self._board.create_confirmation_issue(
            title=title,
            body=body,
            labels=self._card_labels,
        )
        record = PollerRunRecord(
            run_key=request.run_key,
            cohort_id=request.cohort_id,
            request_kind=request.request_kind,
            request_path=request.request_path,
            request_sha256=request.request_sha256,
            issue_number=card.issue_number,
            issue_url=card.issue_url,
            project_item_id=card.project_item_id,
            status="awaiting_auth",
            session_count=0,
            requires_resume=False,
            parent_oof_run_key=prior_oof.run_key if prior_oof else None,
            boot_backend=self._boot_backend,
            gpu_type=self._gpu_type,
            max_runtime_s=self._max_runtime_s,
        )
        self._auth_store.upsert_run(record, now=self._now())
        report.cards_opened.append(request.run_key)
        self._logger.info(
            "Opened confirmation card #%d for cohort=%s kind=%s run_key=%s",
            card.issue_number,
            request.cohort_id,
            request.request_kind,
            request.run_key,
        )
        self._safe_notify_discord(
            f"[R33 Colab] 已開立確認卡 #{card.issue_number}（{request.request_kind} / "
            f"cohort=`{request.cohort_id}` / run_key=`{request.run_key}`），等待 Wei TOTP 授權。"
        )
        return record

    def _process_authorization_comments(
        self,
        record: PollerRunRecord,
        request: ExternalRequest,
        report: PollCycleReport,
        *,
        prefetched_comments: Sequence[IssueComment] | None = None,
    ) -> None:
        if record.status not in {"awaiting_auth", "interrupted"}:
            return
        if record.issue_number <= 0:
            return

        # F1: Verify adapter preflight BEFORE validating/consuming Wei's TOTP so misconfigured
        # adapter settings or missing `colab` CLI never burn Wei's grant or close the card.
        if not self._dry_run:
            preflight_errs = self._runner_guard.preflight_errors(request)
            if preflight_errs:
                self._logger.error(
                    "Preflight blocked authorization for run_key=%s errors=%s (TOTP not consumed)",
                    record.run_key,
                    ",".join(preflight_errs),
                )
                report.preflight_blocked.append(
                    {"run_key": record.run_key, "errors": list(preflight_errs)}
                )
                comments_check = (
                    list(prefetched_comments)
                    if prefetched_comments is not None
                    else self._board.list_issue_comments(record.issue_number)
                )
                unnotified_attempts = [
                    c.comment_id
                    for c in comments_check
                    if not self._auth_store.is_comment_processed(record.issue_number, c.comment_id)
                    and looks_like_authorization_attempt(c.body)
                    and str(c.comment_id) not in record.preflight_notified_comment_ids
                ]
                if unnotified_attempts:
                    err_summary = ", ".join(preflight_errs)
                    block_msg = (
                        f"[R33 Colab] 授權暫停（run_key=`{record.run_key}`）：本機 C3 adapter "
                        f"設定或 stage 清單未就緒（`{err_summary}`），本次授權尚未消耗且確認卡保持開啟，"
                        f"請補齊設定後重新發送授權留言（原留言逾 15 分鐘將失效）。"
                    )
                    self._safe_post_card_comment(record.issue_number, block_msg)
                    self._safe_notify_discord(block_msg)
                    record.preflight_notified_comment_ids.extend(
                        str(cid) for cid in unnotified_attempts
                    )
                    self._auth_store.upsert_run(record, now=self._now())
                return

        # Re-verify GCS request sha256 live before accepting any authorization.
        try:
            _live_doc, live_sha256 = self._verify_request_document(request.request_path)
        except AuthorizationError as exc:
            self._logger.warning(
                "Fail-closed: GCS request integrity check failed for run_key=%s reason=%s",
                record.run_key,
                str(exc),
            )
            report.rejected_authorizations.append(
                {"run_key": record.run_key, "comment_id": "", "reason": str(exc)}
            )
            return

        allowed_actions: tuple[AuthAction, ...] = (
            ("resume",)
            if (record.status == "interrupted" or record.requires_resume or record.session_count >= 1)
            else ("go",)
        )
        expected_action_label = allowed_actions[0]

        comments = (
            list(prefetched_comments)
            if prefetched_comments is not None
            else self._board.list_issue_comments(record.issue_number)
        )
        for comment in comments:
            if self._auth_store.is_comment_processed(record.issue_number, comment.comment_id):
                continue

            if not looks_like_authorization_attempt(comment.body):
                self._auth_store.mark_comment_processed(record.issue_number, comment.comment_id)
                continue

            # S2: If card is already locked due to excessive failed attempts, reject fail-closed.
            if record.locked:
                self._auth_store.mark_comment_processed(record.issue_number, comment.comment_id)
                lock_exc = CardLockedError("card_locked_too_many_failed_totp")
                reason = str(lock_exc)
                self._logger.warning(
                    "Rejected authorization on locked card comment_id=%s author=%s run_key=%s reason=%s",
                    comment.comment_id,
                    comment.author_login,
                    record.run_key,
                    reason,
                )
                report.rejected_authorizations.append(
                    {
                        "run_key": record.run_key,
                        "comment_id": comment.comment_id,
                        "reason": reason,
                    }
                )
                locked_msg = (
                    f"[R33 Colab] 授權遭拒（run_key=`{record.run_key}` / reason=`{reason}`）。"
                    f"此確認卡已因連續錯誤次數達上限而鎖定，請確認後於 Mac 執行 "
                    f"`python -m scripts.r33_colab.poller --unlock-card {record.run_key}` 解鎖。"
                )
                self._safe_post_card_comment(record.issue_number, locked_msg)
                self._safe_notify_discord(locked_msg)
                continue

            try:
                grant = self._auth_store.authorize_comment(
                    author_login=comment.author_login,
                    comment_body=comment.body,
                    comment_id=comment.comment_id,
                    cohort_id=record.cohort_id,
                    request_kind=record.request_kind,
                    expected_run_key=record.run_key,
                    expected_request_sha256=record.request_sha256,
                    actual_request_sha256=live_sha256,
                    allowed_actions=allowed_actions,
                    keychain=self._keychain,
                    keychain_service=self._keychain_service,
                    totp_account=self._totp_account,
                    now=self._now(),
                    comment_created_at=comment.created_at,
                    comment_updated_at=comment.updated_at,
                    require_comment_timestamp=True,
                    max_comment_age_seconds=self._max_comment_age_seconds,
                )
            except AuthorizationError as exc:
                self._auth_store.mark_comment_processed(record.issue_number, comment.comment_id)
                reason = str(exc)
                self._logger.warning(
                    "Rejected authorization comment_id=%s author=%s run_key=%s reason=%s",
                    comment.comment_id,
                    comment.author_login,
                    record.run_key,
                    reason,
                )
                report.rejected_authorizations.append(
                    {
                        "run_key": record.run_key,
                        "comment_id": comment.comment_id,
                        "reason": reason,
                    }
                )

                # S2 / S4: Only count attempts that passed exact author check (prevents third-party DoS),
                # and do not lock card due to Mac offline >15m staleness (`comment_expired_gt_15m`).
                newly_locked = False
                is_offline_expired = (
                    isinstance(exc, StaleCommentError) and reason == "comment_expired_gt_15m"
                )
                if not isinstance(exc, UnauthorizedAuthorError) and not is_offline_expired:
                    updated_rec = self._auth_store.record_failed_auth_attempt(
                        record.run_key,
                        max_attempts=self._max_failed_totp_attempts,
                        now=self._now(),
                    )
                    if updated_rec is not None:
                        newly_locked = updated_rec.locked and not record.locked
                        record.failed_totp_attempts = updated_rec.failed_totp_attempts
                        record.locked = updated_rec.locked
                        record.locked_at = updated_rec.locked_at
                        record.lock_reason = updated_rec.lock_reason

                if newly_locked:
                    report.cards_locked.append(record.run_key)
                    lock_alert = (
                        f"[R33 Colab] 安全鎖卡告警：確認卡 #{record.issue_number}（run_key=`{record.run_key}`）"
                        f"連續授權失敗達上限（`{record.failed_totp_attempts}/{self._max_failed_totp_attempts}`，"
                        f"最後原因=`{reason}`），已鎖定此卡不再接受 TOTP。確認無誤後可於 Mac 執行 "
                        f"`python -m scripts.r33_colab.poller --unlock-card {record.run_key}` 解鎖。"
                    )
                    self._logger.error(lock_alert)
                    self._safe_post_card_comment(record.issue_number, lock_alert)
                    self._safe_notify_discord(lock_alert)
                    continue

                # F2: Always reply on confirmation card + Discord with reason code only (NEVER TOTP).
                reject_msg = (
                    f"[R33 Colab] 授權遭拒（run_key=`{record.run_key}` / reason=`{reason}`）。"
                    f"請由 Wei 本人以 AngusRepo 單行重發 `<{expected_action_label}> <run_key> <TOTP>`。"
                )
                self._safe_post_card_comment(record.issue_number, reject_msg)
                self._safe_notify_discord(reject_msg)
                continue

            self._auth_store.mark_comment_processed(record.issue_number, comment.comment_id)
            self._auth_store.reset_failed_auth_attempts(record.run_key, now=self._now())
            record.failed_totp_attempts = 0
            if self._dry_run:
                self._logger.info(
                    "[dry-run] authorized grant=%s for run_key=%s; skipping runner start",
                    grant.grant_id,
                    record.run_key,
                )
                return

            try:
                result = self._runner_guard.start_session(request, grant, now=self._now())
            except Exception as exc:
                self._auth_store.mark_session_stopped(grant.grant_id)
                safe_err = self._redact(f"{type(exc).__name__}:{exc}")
                self._logger.error(
                    "Runner start_session failed for run_key=%s grant=%s err=%s",
                    record.run_key,
                    grant.grant_id,
                    safe_err,
                )
                report.record_errors.append(
                    {"run_key": record.run_key, "stage": "start_session", "error": safe_err}
                )
                spawn_err_msg = (
                    f"[R33 Colab] 啟動本機 worker 失敗（run_key=`{record.run_key}` / "
                    f"grant=`{grant.grant_id}` / err=`{safe_err}`）。"
                    f"依 D5 該次授權已作廢但確認卡保持開啟，排除問題後請重新授權。"
                )
                self._safe_post_card_comment(record.issue_number, spawn_err_msg)
                self._safe_notify_discord(spawn_err_msg)
                return

            record.session_count += 1
            record.active_grant_id = grant.grant_id
            record.active_session_id = result.session_id
            # F1 (Wei AQ / SPEC §9): Always refresh authorized_at on every authorization/resume
            # so Worker's 36h post-auth timeout restarts from this re-authorization.
            record.authorized_at = grant.authorized_at
            record.status = result.status
            record.requires_resume = False
            self._auth_store.upsert_run(record, now=self._now())
            report.sessions_started.append(record.run_key)

            self._safe_write_heartbeat(
                cohort_id=record.cohort_id,
                stage=f"{record.request_kind}_started",
                run_key=record.run_key,
                authorized_at=record.authorized_at,
                session_id=result.session_id,
                cu_used=result.cu_used,
                detail=f"action={grant.action}",
            )
            start_msg = (
                f"[R33 Colab] 授權驗證通過（action=`{grant.action}` / grant=`{grant.grant_id}`），"
                f"已建立單次 session=`{result.session_id}`（run_key=`{record.run_key}`）。"
            )
            self._logger.info(start_msg)
            self._safe_post_card_comment(record.issue_number, start_msg)
            self._safe_notify_discord(start_msg)

            if result.status in {"completed", "failed", "interrupted"}:
                self._handle_runner_status(record, request, result, report)
            return

    def _forward_runner_alerts(
        self,
        record: PollerRunRecord,
        status_obj: RunnerSessionResult | RunnerStatus,
        report: PollCycleReport,
    ) -> None:
        """Forward newly observed C3 alerts to confirmation card + Discord with seq dedupe (F3)."""
        alerts = tuple(getattr(status_obj, "alerts", ()) or ())
        if not alerts:
            return
        sid = status_obj.session_id
        last_seq = int(record.delivered_alert_seqs.get(sid, 0))
        pending = sorted((a for a in alerts if int(a.seq) > last_seq), key=lambda a: int(a.seq))
        if not pending:
            return
        max_delivered = last_seq
        for alert in pending:
            safe_code = self._redact(alert.code)
            safe_msg = self._redact(alert.message)
            alert_text = (
                f"[R33 Colab] 執行告警（code=`{safe_code}` / run_key=`{record.run_key}` / "
                f"session=`{sid}` / seq=`{alert.seq}`）：{safe_msg}"
            )
            self._logger.warning(alert_text)
            self._safe_post_card_comment(record.issue_number, alert_text)
            self._safe_notify_discord(alert_text)
            report.alerts_forwarded.append(
                {
                    "run_key": record.run_key,
                    "session_id": sid,
                    "seq": str(alert.seq),
                    "code": safe_code,
                }
            )
            max_delivered = max(max_delivered, int(alert.seq))
        record.delivered_alert_seqs[sid] = max_delivered
        self._auth_store.upsert_run(record, now=self._now())

    def _handle_runner_status(
        self,
        record: PollerRunRecord,
        request: ExternalRequest,
        status_obj: RunnerSessionResult | RunnerStatus,
        report: PollCycleReport,
    ) -> None:
        self._forward_runner_alerts(record, status_obj, report)
        state = status_obj.status
        cu_fragment = f"，CU=`{status_obj.cu_used:.2f}`" if status_obj.cu_used is not None else ""
        detail_fragment = f"（{self._redact(status_obj.detail)}）" if status_obj.detail else ""

        if state == "running":
            self._safe_write_heartbeat(
                cohort_id=record.cohort_id,
                stage=f"{record.request_kind}_running",
                run_key=record.run_key,
                authorized_at=record.authorized_at,
                session_id=status_obj.session_id,
                cu_used=status_obj.cu_used,
                detail=status_obj.detail or None,
            )
            return

        # Terminal or interrupted session -> always mark session stopped (every next request needs TOTP).
        if record.active_grant_id:
            self._auth_store.mark_session_stopped(record.active_grant_id)

        if state == "interrupted":
            record.status = "interrupted"
            record.requires_resume = True
            self._auth_store.upsert_run(record, now=self._now())
            report.runs_interrupted.append(record.run_key)
            self._safe_write_heartbeat(
                cohort_id=record.cohort_id,
                stage=f"{record.request_kind}_interrupted",
                run_key=record.run_key,
                authorized_at=record.authorized_at,
                session_id=status_obj.session_id,
                cu_used=status_obj.cu_used,
                detail=status_obj.detail or "session_interrupted",
            )
            if "runner_busy_no_session_created" in str(status_obj.detail or ""):
                msg = (
                    f"[R33 Colab] 前一個 R33 Colab 執行尚持有鎖，本次尚未建立 VM"
                    f"（run_key=`{record.run_key}` / detail=`runner_busy_no_session_created`）。"
                    f"確認卡維持開啟，請待前一個 run 結束後以新 TOTP 單行回覆 "
                    f"`resume {record.run_key} <TOTP>` 續跑。"
                )
            else:
                msg = (
                    f"[R33 Colab] Session 中斷（run_key=`{record.run_key}` / session=`{status_obj.session_id}`"
                    f"{cu_fragment}）{detail_fragment}。依 D5 不自動重試，請以新 TOTP 單行回覆 "
                    f"`<resume> <run_key> <TOTP>` 續跑。"
                )
            self._safe_post_card_comment(record.issue_number, msg)
            self._safe_notify_discord(msg)
            return

        if state == "completed":
            record.status = "completed"
            self._auth_store.upsert_run(record, now=self._now())
            report.runs_completed.append(record.run_key)
            self._safe_write_heartbeat(
                cohort_id=record.cohort_id,
                stage=f"{record.request_kind}_completed",
                run_key=record.run_key,
                authorized_at=record.authorized_at,
                session_id=status_obj.session_id,
                cu_used=status_obj.cu_used,
                detail=status_obj.detail or "completed",
            )
            msg = (
                f"[R33 Colab] 執行完成（{record.request_kind} / cohort=`{record.cohort_id}` / "
                f"run_key=`{record.run_key}` / session=`{status_obj.session_id}`{cu_fragment}）"
                f"{detail_fragment}。確認卡將移至 Done。"
            )
            self._safe_post_card_comment(record.issue_number, msg)
            self._safe_mark_issue_done(
                record.issue_number,
                project_item_id=record.project_item_id,
                close_issue=True,
            )
            self._safe_notify_discord(msg)
            return

        if state == "failed":
            record.status = "failed"
            self._auth_store.upsert_run(record, now=self._now())
            report.runs_failed.append(record.run_key)
            self._safe_write_heartbeat(
                cohort_id=record.cohort_id,
                stage=f"{record.request_kind}_failed",
                run_key=record.run_key,
                authorized_at=record.authorized_at,
                session_id=status_obj.session_id,
                cu_used=status_obj.cu_used,
                detail=status_obj.detail or "failed",
            )
            no_auto_modal_note = (
                "不會自動改用 Modal，請 Wei 決定後續處理。"
                if "gpu_unavailable" in str(status_obj.detail or "").lower()
                else ""
            )
            msg = (
                f"[R33 Colab] 執行失敗（{record.request_kind} / cohort=`{record.cohort_id}` / "
                f"run_key=`{record.run_key}` / session=`{status_obj.session_id}`{cu_fragment}）"
                f"{detail_fragment}。{no_auto_modal_note}確認卡將移至 Done。"
            )
            self._safe_post_card_comment(record.issue_number, msg)
            self._safe_mark_issue_done(
                record.issue_number,
                project_item_id=record.project_item_id,
                close_issue=True,
            )
            self._safe_notify_discord(msg)

    def _is_request_abandoned_or_closed_externally(self, record: PollerRunRecord) -> str | None:
        """Check whether an awaiting/interrupted run's GCS dispatch/receipt was abandoned or finished."""
        cohort_dir = f"{self._cohorts_prefix}{record.cohort_id}"
        if record.request_kind == "oof":
            manifest = self._gcs.read_json(f"{cohort_dir}/manifest.json")
            if isinstance(manifest, dict) and str(manifest.get("status") or "").strip() == "ready":
                return "manifest_ready_externally"
            dispatch = self._gcs.read_json(f"{cohort_dir}/dispatch.json")
            if isinstance(dispatch, dict):
                status = str(dispatch.get("status") or "").strip()
                if status in {"external_abandoned", "abandoned", "cancelled", "failed", "terminal_failed"}:
                    return f"dispatch_{status}"
            return None

        # full_fit: inspect direct request doc or receipt matching cohort
        req_doc = self._gcs.read_json(record.request_path)
        if isinstance(req_doc, dict):
            req_status = str(req_doc.get("status") or "").strip()
            if req_status in {"external_abandoned", "abandoned", "cancelled"}:
                return f"request_{req_status}"
        paths = self._gcs.list_paths(f"{cohort_dir}/full_fit/")
        for path in paths:
            if _FF_RECEIPT_RE.match(path):
                receipt = self._gcs.read_json(path)
                if not isinstance(receipt, dict):
                    continue
                rec_status = str(receipt.get("status") or "").strip()
                if rec_status in {"external_abandoned", "abandoned", "cancelled", "failed"}:
                    return f"receipt_{rec_status}"
                if receipt.get("terminal_payload_path"):
                    return "full_fit_terminal_exists"
        return None

    def _close_abandoned_record(
        self,
        record: PollerRunRecord,
        close_reason: str,
        report: PollCycleReport,
        *,
        request: ExternalRequest | None = None,
    ) -> None:
        """Stop active session if running (S6), mark abandoned, and move confirmation card to Done."""
        stop_warning = ""
        if record.status == "running" and record.active_session_id:
            req_obj = request or ExternalRequest(
                cohort_id=record.cohort_id,
                request_kind=record.request_kind,
                request_path=record.request_path,
                request_sha256=record.request_sha256,
                run_key=record.run_key,
                candidate_models=(),
                payload={},
            )
            try:
                self._runner_guard.stop_session(record.active_session_id, req_obj)
            except Exception as exc:
                self._logger.warning(
                    "Best-effort stop_session failed on abandoned run_key=%s: %s",
                    record.run_key,
                    self._redact(f"{type(exc).__name__}:{exc}"),
                )
                stop_warning = (
                    f"\n⚠️ 機器沒有確認關掉，可能還在扣 CU，請到 Colab 手動關機"
                    f"（run_key=`{record.run_key}`，{type(exc).__name__}:{exc}）。"
                )
            if record.active_grant_id:
                self._auth_store.mark_session_stopped(record.active_grant_id)

        record.status = "abandoned"
        self._auth_store.upsert_run(record, now=self._now())
        report.cards_abandoned_closed.append(record.run_key)
        msg = (
            f"[R33 Colab] 請求已由外部終止或放棄（run_key=`{record.run_key}` / "
            f"reason=`{close_reason}`），確認卡將移至 Done。{stop_warning}"
        )
        self._safe_post_card_comment(record.issue_number, msg)
        self._safe_mark_issue_done(
            record.issue_number,
            project_item_id=record.project_item_id,
            close_issue=True,
        )
        self._safe_notify_discord(msg)

    def _earliest_pending_auth_sort_key(
        self,
        record: PollerRunRecord,
        comments: Sequence[IssueComment],
    ) -> tuple[int, str, str]:
        earliest: str | None = None
        for comment in comments:
            if self._auth_store.is_comment_processed(record.issue_number, comment.comment_id):
                continue
            if not looks_like_authorization_attempt(comment.body):
                continue
            ts = str(comment.created_at or "").strip()
            if ts and (earliest is None or ts < earliest):
                earliest = ts
        if earliest is not None:
            return (0, earliest, record.run_key)
        return (1, "", record.run_key)

    def _probe_totp_keychain_for_tick(self, report: PollCycleReport) -> bool:
        """Probe TOTP Keychain on every tick (Wei 2026-12-17 AQ).

        If Keychain is locked or unreadable, marks the tick ``blocked_keychain_locked`` and
        sends a Discord alert AT MOST ONCE per OS boot so Wei is notified immediately to decide
        (never auto-falls back to Modal).
        """
        try:
            secret = read_totp_secret(
                self._keychain,
                service=self._keychain_service,
                account=self._totp_account,
            )
            # Immediately discard secret reference; never log or persist.
            del secret
        except Exception as exc:
            safe_err = self._redact(f"{type(exc).__name__}:{exc}")
            report.status = "blocked_keychain_locked"
            report.blocked_reason = "blocked_keychain_locked"
            self._logger.error(
                "Keychain TOTP read failed on tick (%s); marking tick blocked_keychain_locked.",
                safe_err,
            )
            boot_id = str(self._boot_id_fn() or "boot-unknown").strip() or "boot-unknown"
            already_notified_boot = self._auth_store.get_keychain_locked_notified_boot_id()
            if already_notified_boot != boot_id:
                alert_msg = (
                    f"[R33 Colab] ⚠️ Keychain 已鎖定或無法讀取 TOTP（`blocked_keychain_locked`）："
                    f"本次巡檢已中止，請以獨立使用者 `{self._expected_user}` 登入 Mac 一次"
                    f"（Fast User Switching）以解鎖 `login.keychain-db`；未解鎖前無法驗證授權，"
                    f"不會自動改用 Modal，請 Wei 決定後續處理。"
                )
                if not self._dry_run:
                    try:
                        self._notify_discord(alert_msg)
                        self._auth_store.set_keychain_locked_notified_boot_id(boot_id)
                        report.keychain_locked_alert_sent = True
                    except Exception as notify_exc:
                        self._logger.warning(
                            "Keychain locked Discord alert failed (%s): %s",
                            type(notify_exc).__name__,
                            self._redact(str(notify_exc)),
                        )
                else:
                    self._logger.info("[dry-run] would alert Discord for blocked_keychain_locked")
            return False

        if self._auth_store.get_keychain_locked_notified_boot_id() is not None:
            self._auth_store.set_keychain_locked_notified_boot_id(None)
        return True

    def poll_once(self) -> PollCycleReport:
        """Execute a single 5-minute launchd polling cycle."""
        self._auth_store.reload()
        report = PollCycleReport()
        if not self._probe_totp_keychain_for_tick(report):
            return report
        pending_requests = self.scan_pending_requests(report=report)
        report.scanned_requests = len(pending_requests)
        requests_by_key = {req.run_key: req for req in pending_requests}

        awaiting_items: list[tuple[PollerRunRecord, ExternalRequest]] = []
        running_items: list[tuple[PollerRunRecord, ExternalRequest]] = []

        for req in pending_requests:
            try:
                record = self._register_or_attach_request(req, report)
            except Exception as exc:
                safe_err = self._redact(f"{type(exc).__name__}:{exc}")
                self._logger.warning("Record attach failed run_key=%s err=%s", req.run_key, safe_err)
                report.record_errors.append({"run_key": req.run_key, "stage": "attach", "error": safe_err})
                continue
            if record is None:
                continue
            if record.status in {"awaiting_auth", "interrupted"}:
                awaiting_items.append((record, req))
            elif record.status == "running" and record.active_session_id:
                running_items.append((record, req))

        # S5: Isolate exceptions per record so one card's transient gh/GCS error never aborts other runs.
        # Poll existing running sessions before processing new authorizations so freshly started
        # runs update cohort heartbeat last and completed/abandoned runs settle first.
        for record, req in running_items:
            try:
                # S6: Check if dispatch/receipt was externally abandoned (e.g. D11 fallback to Modal).
                close_reason = self._is_request_abandoned_or_closed_externally(record)
                if close_reason:
                    self._close_abandoned_record(record, close_reason, report, request=req)
                    continue
                status_obj = self._runner_guard.poll_session(record.active_session_id or "", req)
                self._handle_runner_status(record, req, status_obj, report)
            except Exception as exc:
                safe_err = self._redact(f"{type(exc).__name__}:{exc}")
                self._logger.warning("Poll running session failed run_key=%s err=%s", record.run_key, safe_err)
                report.record_errors.append({"run_key": record.run_key, "stage": "poll_running", "error": safe_err})

        # S7: When multiple cards await authorization in the same cycle, sort by earliest
        # unprocessed authorization comment `created_at` so monotonic TOTP step checks
        # never falsely reject an earlier legitimate comment.
        prefetched_by_key: dict[str, list[IssueComment]] = {}
        if len(awaiting_items) > 1:
            sortable: list[tuple[tuple[int, str, str], PollerRunRecord, ExternalRequest]] = []
            for record, req in awaiting_items:
                try:
                    comments = self._board.list_issue_comments(record.issue_number)
                    prefetched_by_key[record.run_key] = comments
                    sort_key = self._earliest_pending_auth_sort_key(record, comments)
                except Exception as exc:
                    safe_err = self._redact(f"{type(exc).__name__}:{exc}")
                    self._logger.warning("List comments failed run_key=%s err=%s", record.run_key, safe_err)
                    report.record_errors.append(
                        {"run_key": record.run_key, "stage": "list_comments", "error": safe_err}
                    )
                    continue
                sortable.append((sort_key, record, req))
            sortable.sort(key=lambda item: item[0])
            ordered_awaiting = [(rec, req) for _k, rec, req in sortable]
        else:
            ordered_awaiting = awaiting_items

        for record, req in ordered_awaiting:
            try:
                self._process_authorization_comments(
                    record,
                    req,
                    report,
                    prefetched_comments=prefetched_by_key.get(record.run_key),
                )
            except Exception as exc:
                safe_err = self._redact(f"{type(exc).__name__}:{exc}")
                self._logger.warning("Authorization check failed run_key=%s err=%s", record.run_key, safe_err)
                report.record_errors.append({"run_key": record.run_key, "stage": "authorize", "error": safe_err})

        # Also poll active runs or close cards whose dispatch was abandoned/completed externally (S5/S6).
        for record in self._auth_store.list_runs():
            if record.run_key in requests_by_key:
                continue
            try:
                if record.status == "running" and record.active_session_id:
                    synthetic_req = ExternalRequest(
                        cohort_id=record.cohort_id,
                        request_kind=record.request_kind,
                        request_path=record.request_path,
                        request_sha256=record.request_sha256,
                        run_key=record.run_key,
                        candidate_models=(),
                        payload={},
                    )
                    # S6: D11 rollback while Colab session is running -> stop worker & Colab session, close card.
                    close_reason = self._is_request_abandoned_or_closed_externally(record)
                    if close_reason:
                        self._close_abandoned_record(
                            record, close_reason, report, request=synthetic_req
                        )
                        continue
                    status_obj = self._runner_guard.poll_session(record.active_session_id, synthetic_req)
                    self._handle_runner_status(record, synthetic_req, status_obj, report)
                elif record.status in {"awaiting_auth", "interrupted"}:
                    close_reason = self._is_request_abandoned_or_closed_externally(record)
                    if close_reason:
                        self._close_abandoned_record(record, close_reason, report)
            except Exception as exc:
                safe_err = self._redact(f"{type(exc).__name__}:{exc}")
                self._logger.warning("Background record poll failed run_key=%s err=%s", record.run_key, safe_err)
                report.record_errors.append(
                    {"run_key": record.run_key, "stage": "background_poll", "error": safe_err}
                )

        return report


def _load_non_secret_config(config_path: Path | None) -> dict[str, Any]:
    if config_path is None:
        return {}
    raw = json.loads(Path(config_path).read_text(encoding="utf-8"))
    if not isinstance(raw, dict):
        raise ValueError("poller_config_file_must_be_json_object")
    return raw


def _resolve_opt(cli_value: Any, cfg: dict[str, Any], key: str, default: Any = None) -> Any:
    if cli_value is not None:
        return cli_value
    if key in cfg and cfg[key] is not None:
        return cfg[key]
    return default


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="StockVision R33 Colab Mac launchd poller (TOTP Keychain + confirmation cards)."
    )
    parser.add_argument("--once", action="store_true", help="Run one polling cycle and exit.")
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Scan and evaluate without creating issues, sending Discord, or starting Colab sessions.",
    )
    parser.add_argument(
        "--config-file",
        type=Path,
        default=None,
        help="Optional path to non-secret JSON config file (GitHub Project IDs, C3 runner paths).",
    )
    parser.add_argument(
        "--secrets-file",
        type=Path,
        default=None,
        help="Path to dedicated r33poller 0600 JSON secrets config storing discord_webhook_url and gcs_models_bucket (Wei 12/17 AQ).",
    )
    parser.add_argument(
        "--state-path",
        type=Path,
        default=DEFAULT_STATE_PATH,
        help="Path to local 0600 authorization state JSON.",
    )
    parser.add_argument(
        "--cohorts-prefix",
        default=DEFAULT_COHORTS_PREFIX,
        help="GCS object prefix containing cohort requests.",
    )
    parser.add_argument(
        "--keychain-service",
        default=DEFAULT_KEYCHAIN_SERVICE,
        help="macOS Keychain service name.",
    )
    parser.add_argument(
        "--totp-account",
        default=DEFAULT_TOTP_ACCOUNT,
        help="macOS Keychain account name for TOTP secret.",
    )
    parser.add_argument(
        "--discord-account",
        default=DEFAULT_DISCORD_WEBHOOK_ACCOUNT,
        help="macOS Keychain account name for Discord webhook URL.",
    )
    parser.add_argument(
        "--bucket-keychain-account",
        default=DEFAULT_BUCKET_NAME_ACCOUNT,
        help="macOS Keychain account name storing the GCS models bucket name.",
    )
    parser.add_argument(
        "--keychain-path",
        type=Path,
        default=None,
        help="Explicit macOS Keychain file path for the dedicated poller user (F4 isolation).",
    )
    parser.add_argument(
        "--expected-user",
        default=None,
        help="Required non-admin macOS username for running the poller (F4 isolation).",
    )
    parser.add_argument(
        "--forbidden-user",
        action="append",
        default=None,
        help="macOS username forbidden from running the poller (e.g. main/agent user; repeatable).",
    )
    parser.add_argument(
        "--enforce-isolation",
        action="store_true",
        help="Fail closed on startup if F4 user/directory/keychain isolation checks fail.",
    )
    parser.add_argument(
        "--board-repo",
        default=None,
        help="GitHub repository hosting confirmation cards (default AngusRepo/stockvision-board).",
    )
    parser.add_argument("--project-owner", default=None, help="GitHub Projects owner login.")
    parser.add_argument("--project-number", type=int, default=None, help="GitHub Projects number.")
    parser.add_argument("--project-id", default=None, help="GitHub Projects V2 node ID.")
    parser.add_argument("--status-field-id", default=None, help="GitHub Projects Status field ID.")
    parser.add_argument(
        "--todo-status-option-id",
        default=None,
        help="GitHub Projects Status option ID for Todo on card creation.",
    )
    parser.add_argument(
        "--done-status-option-id",
        default=None,
        help="GitHub Projects Status option ID for Done/terminal state on card close.",
    )
    parser.add_argument(
        "--card-label",
        default=None,
        help="GitHub issue label for confirmation cards (default r33-colab-confirm; empty string disables).",
    )
    parser.add_argument(
        "--runs-root",
        type=Path,
        default=None,
        help="Dedicated poller-owned directory root for C3 runner state and temporary stage inputs (default under state dir; Wei 12/18 AQ).",
    )
    parser.add_argument(
        "--repo-root",
        type=Path,
        default=None,
        help="Local repository checkout root used by C3 runner.",
    )
    parser.add_argument("--lock-receipt-path", type=Path, default=None, help="Pinned Modal lock receipt JSON path.")
    parser.add_argument("--lock-sha256", default=None, help="Frozen dependency lock sha256.")
    parser.add_argument("--shim-sha256", default=None, help="Frozen shim tree sha256.")
    parser.add_argument("--producer-source-sha", default=None, help="Frozen producer source git SHA.")
    parser.add_argument("--stage-oof", default=None, help="C3 CU budget stage name for OOF (e.g. monthly_oof or shadow_b).")
    parser.add_argument("--stage-full-fit", default=None, help="C3 CU budget stage name for full-fit (default monthly_full_fit).")
    parser.add_argument(
        "--colab-bin",
        default=None,
        help="Path or executable name for official `colab` CLI (default: colab; auto-checks ~/.local/bin/colab).",
    )
    parser.add_argument(
        "--boot-backend",
        choices=("cli", "public_api"),
        default=None,
        help="VM boot backend passed to C3 runner ('cli' default legacy flow, or 'public_api' official Colab Public API).",
    )
    parser.add_argument(
        "--gpu-type",
        choices=("A100", "L4"),
        default=None,
        help="Target GPU type recorded in confirmation card/receipt and forwarded to runner (default: A100).",
    )
    parser.add_argument(
        "--boot-attempts-ledger",
        type=Path,
        default=None,
        help="Shared cross-user JSONL boot attempts ledger path (e.g. /Users/Shared/stockvision-r33-boot/boot_attempts.jsonl).",
    )
    parser.add_argument(
        "--shared-boot-group",
        default=None,
        help="Optional macOS group name enforced on shared boot ledger & directory (e.g. r33boot).",
    )
    parser.add_argument(
        "--public-api-max-runtime-s",
        type=int,
        default=None,
        help="Configurable Public API wall-time cap in seconds synced to watchdog force-delete deadline (e.g. 86400 for 24h; max 108000 = 30h).",
    )
    parser.add_argument(
        "--public-api-session-cu-cap",
        type=float,
        default=None,
        help="Optional single-session CU cap override for public_api mode.",
    )
    parser.add_argument(
        "--unlock-card",
        default=None,
        help="Manually unlock a locked confirmation card by run_key in local state JSON and exit (S4).",
    )
    parser.add_argument(
        "--max-comment-age-seconds",
        type=int,
        default=None,
        help=f"Maximum age of an authorization comment in seconds (default {DEFAULT_MAX_COMMENT_AGE_SECONDS}).",
    )
    parser.add_argument(
        "--max-failed-totp-attempts",
        type=int,
        default=None,
        help=f"Consecutive failed attempts before locking a card (default {DEFAULT_MAX_FAILED_TOTP_ATTEMPTS}).",
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = build_arg_parser().parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    logger = logging.getLogger("scripts.r33_colab.poller")

    existing_filter = next(
        (f for f in logger.filters if isinstance(f, RedactingLogFilter)),
        None,
    )
    if existing_filter is None:
        redacting_filter = RedactingLogFilter()
        logger.addFilter(redacting_filter)
    else:
        redacting_filter = existing_filter
    for handler in logging.getLogger().handlers:
        if not any(isinstance(f, RedactingLogFilter) for f in handler.filters):
            handler.addFilter(redacting_filter)

    bucket_names: list[str] = []
    extra_secret_values: list[str] = []

    try:
        cfg = _load_non_secret_config(args.config_file)
        leaked_cfg_keys = [
            k for k in FORBIDDEN_NON_SECRET_CONFIG_KEYS
            if k in cfg and str(cfg.get(k) or "").strip()
        ]
        if leaked_cfg_keys:
            logger.error(
                "Non-secret poller config MUST NOT store credentials or quota project keys (%s); "
                "move them to r33poller 0600 secrets file or r33poller env.",
                ",".join(leaked_cfg_keys),
            )
            return 2

        # S1: Cross-process non-blocking flock so overlapping launchd / manual runs never race.
        lock_path = Path(args.state_path).with_suffix(Path(args.state_path).suffix + ".lock")
        process_lock = ProcessFileLock(lock_path)
        if not process_lock.acquire():
            logger.info("Another poller instance holds the lock; skipping cycle.")
            return 0

        try:
            # S4: Operator manual card unlock subcommand (requires only local state lock, 0 CU).
            if args.unlock_card:
                auth_store = AuthStateStore(args.state_path)
                unlocked = auth_store.unlock_card(str(args.unlock_card).strip())
                logger.info(
                    "Unlocked confirmation card #%d for run_key=%s",
                    unlocked.issue_number,
                    unlocked.run_key,
                )
                return 0

            # F4 / Wei 12/17 AQ: Resolve dedicated-user isolation & 0600 secrets config path BEFORE Keychain/GCS.
            keychain_path_raw = _resolve_opt(args.keychain_path, cfg, "keychain_path")
            keychain_path = Path(keychain_path_raw) if keychain_path_raw else None
            expected_user_raw = _resolve_opt(args.expected_user, cfg, "expected_user")
            expected_user = str(expected_user_raw).strip() if expected_user_raw else None
            cfg_forbidden = cfg.get("forbidden_users") if isinstance(cfg.get("forbidden_users"), list) else []
            cli_forbidden = list(args.forbidden_user or ())
            forbidden_users = tuple(
                dict.fromkeys(
                    str(u).strip()
                    for u in (*cfg_forbidden, *cli_forbidden)
                    if str(u or "").strip()
                )
            )
            enforce_isolation = bool(
                args.enforce_isolation
                or cfg.get("enforce_isolation", False)
                or expected_user
                or forbidden_users
                or keychain_path is not None
            )

            secrets_file_raw = _resolve_opt(
                args.secrets_file,
                cfg,
                "secrets_file",
                cfg.get("secrets_config_path"),
            )
            if secrets_file_raw is not None:
                secrets_config_path: Path | None = Path(secrets_file_raw)
            elif (
                args.config_file is not None
                and ("discord_webhook_url" in cfg or "gcs_models_bucket" in cfg)
            ):
                secrets_config_path = Path(args.config_file)
            else:
                secrets_config_path = None

            explicit_runs_root = _resolve_opt(args.runs_root, cfg, "runs_root", None)
            if explicit_runs_root is None:
                runs_root_raw = Path(args.state_path).parent / "r33_colab_runs"
            else:
                runs_root_raw = explicit_runs_root
            repo_root_raw = _resolve_opt(args.repo_root, cfg, "repo_root", Path.cwd())
            colab_bin_raw = str(_resolve_opt(args.colab_bin, cfg, "colab_bin", "colab")).strip() or "colab"
            gh_bin_raw = str(_resolve_opt(None, cfg, "gh_bin", "gh")).strip() or "gh"

            if enforce_isolation:
                isolation_errors = validate_runtime_user_isolation(
                    expected_user=expected_user,
                    forbidden_users=forbidden_users,
                    reject_admin_user=True,
                    keychain_path=keychain_path,
                    state_path=Path(args.state_path),
                    runs_root=Path(runs_root_raw),
                    repo_root=Path(repo_root_raw),
                    config_path=Path(args.config_file) if args.config_file is not None else None,
                    secrets_config_path=secrets_config_path,
                    check_executables=True,
                    python_executable=sys.executable,
                    gh_bin=gh_bin_raw,
                    colab_bin=colab_bin_raw,
                )
                if secrets_config_path is None:
                    isolation_errors.append("secrets_config_path_required")
                if isolation_errors:
                    logger.error(
                        "F3/F4 runtime user/executable/permission isolation check failed (%s); refusing to start.",
                        ",".join(dict.fromkeys(isolation_errors)),
                    )
                    return 2

            keychain = (
                MacOSKeychainReader(keychain_path=keychain_path)
                if keychain_path is not None
                else MacOSKeychainReader()
            )
            discord: DiscordNotifier
            secrets_cfg = None
            if secrets_config_path is not None:
                try:
                    secrets_cfg = load_poller_secrets_config(secrets_config_path)
                except PollerSecretsConfigError as sec_exc:
                    logger.error(
                        "Poller 0600 secrets config validation failed (%s); refusing to start.",
                        str(sec_exc),
                    )
                    return 2
                bucket_name = secrets_cfg.gcs_models_bucket
                bucket_names.append(bucket_name)
                extra_secret_values.append(secrets_cfg.discord_webhook_url)
                redacting_filter.register_bucket(bucket_name)
                redacting_filter.register_secret(secrets_cfg.discord_webhook_url)
                discord = FileDiscordNotifier(
                    secrets_config_path=secrets_config_path,
                    bucket_names=(bucket_name,),
                )
            else:
                bucket_name = keychain.read_secret(
                    service=args.keychain_service,
                    account=args.bucket_keychain_account,
                )
                bucket_names.append(bucket_name)
                redacting_filter.register_bucket(bucket_name)
                discord = KeychainDiscordNotifier(
                    keychain,
                    service=args.keychain_service,
                    account=args.discord_account,
                    bucket_names=(bucket_name,),
                )

            quota_project_val = resolve_public_api_quota_project(secrets_cfg)
            if quota_project_val:
                extra_secret_values.append(quota_project_val)
                redacting_filter.register_secret(quota_project_val)

            try:
                from google.cloud import storage  # type: ignore[import-not-found]
            except ImportError as exc:
                logger.error("google-cloud-storage is required for live GCS polling: %s", exc)
                return 2

            from .c3_adapter import (
                C3AdapterConfig,
                ColabCliCuBalanceProvider,
                DetachedC3RunnerAdapter,
                DEFAULT_BOOT_BACKEND,
                DEFAULT_GPU_TYPE,
                normalize_boot_backend,
                normalize_gpu_type,
            )

            client = storage.Client()
            gcs_store = GcsClientRequestStore(client.bucket(bucket_name))

            board_repo = str(_resolve_opt(args.board_repo, cfg, "board_repo", "AngusRepo/stockvision-board"))
            project_owner = _resolve_opt(args.project_owner, cfg, "project_owner")
            project_number_raw = _resolve_opt(args.project_number, cfg, "project_number")
            project_number = int(project_number_raw) if project_number_raw is not None else None
            project_id = _resolve_opt(args.project_id, cfg, "project_id")
            status_field_id = _resolve_opt(args.status_field_id, cfg, "status_field_id")
            todo_opt = _resolve_opt(args.todo_status_option_id, cfg, "todo_status_option_id")
            done_opt = _resolve_opt(args.done_status_option_id, cfg, "done_status_option_id")

            # S3: Warn explicitly when GitHub Projects parameters are incomplete.
            missing_project_fields = [
                name
                for name, val in (
                    ("project_owner", project_owner),
                    ("project_number", project_number),
                    ("project_id", project_id),
                    ("status_field_id", status_field_id),
                    ("todo_status_option_id", todo_opt),
                    ("done_status_option_id", done_opt),
                )
                if not val
            ]
            if missing_project_fields:
                logger.warning(
                    "GitHub Projects parameters incomplete (%s); confirmation cards will not be synced to Projects board.",
                    ",".join(missing_project_fields),
                )

            card_label_raw = _resolve_opt(args.card_label, cfg, "card_label", "r33-colab-confirm")
            card_labels: tuple[str, ...] = (
                (str(card_label_raw).strip(),)
                if isinstance(card_label_raw, str) and card_label_raw.strip()
                else ()
            )

            board = GhCliBoardClient(
                board_repo=board_repo,
                project_owner=project_owner,
                project_number=project_number,
                project_id=project_id,
                status_field_id=status_field_id,
                todo_status_option_id=todo_opt,
                done_status_option_id=done_opt,
            )
            auth_store = AuthStateStore(args.state_path)

            if explicit_runs_root is None:
                logger.warning(
                    "runs_root not explicitly configured; falling back to %s (configure dedicated poller-owned runs_root in config file).",
                    runs_root_raw,
                )

            lock_receipt_raw = _resolve_opt(args.lock_receipt_path, cfg, "lock_receipt_path")
            stage_oof_raw = str(_resolve_opt(args.stage_oof, cfg, "stage_oof", "monthly_oof")).strip() or "monthly_oof"
            stage_full_fit_raw = str(_resolve_opt(args.stage_full_fit, cfg, "stage_full_fit", "monthly_full_fit")).strip() or "monthly_full_fit"
            extra_runner_cfg = cfg.get("extra_runner_config") if isinstance(cfg.get("extra_runner_config"), dict) else {}
            boot_backend_val = normalize_boot_backend(
                _resolve_opt(args.boot_backend, cfg, "boot_backend", DEFAULT_BOOT_BACKEND)
            )
            gpu_type_val = normalize_gpu_type(
                _resolve_opt(args.gpu_type, cfg, "gpu_type", DEFAULT_GPU_TYPE)
            )
            boot_ledger_raw = _resolve_opt(args.boot_attempts_ledger, cfg, "boot_attempts_ledger")
            shared_boot_group_raw = _resolve_opt(args.shared_boot_group, cfg, "shared_boot_group")
            max_runtime_raw = _resolve_opt(args.public_api_max_runtime_s, cfg, "public_api_max_runtime_s")
            max_runtime_val = int(max_runtime_raw) if max_runtime_raw is not None else None
            session_cu_cap_raw = _resolve_opt(args.public_api_session_cu_cap, cfg, "public_api_session_cu_cap")
            session_cu_cap_val = float(session_cu_cap_raw) if session_cu_cap_raw is not None else None

            adapter_cfg = C3AdapterConfig(
                runs_root=Path(runs_root_raw),
                repo_root=Path(repo_root_raw),
                lock_receipt_path=Path(lock_receipt_raw) if lock_receipt_raw else None,
                lock_sha256=str(_resolve_opt(args.lock_sha256, cfg, "lock_sha256", "")),
                shim_sha256=str(_resolve_opt(args.shim_sha256, cfg, "shim_sha256", "")),
                producer_source_sha=str(_resolve_opt(args.producer_source_sha, cfg, "producer_source_sha", "")),
                stage_oof=stage_oof_raw,
                stage_full_fit=stage_full_fit_raw,
                keychain_service=args.keychain_service,
                bucket_keychain_account=args.bucket_keychain_account,
                keychain_path=keychain_path,
                secrets_config_path=secrets_config_path,
                expected_user=expected_user,
                forbidden_users=forbidden_users,
                enforce_isolation=enforce_isolation,
                state_path=Path(args.state_path),
                config_path=Path(args.config_file) if args.config_file is not None else None,
                gh_bin=gh_bin_raw,
                board_repo=board_repo,
                colab_bin=colab_bin_raw,
                boot_backend=boot_backend_val,
                gpu_type=gpu_type_val,
                boot_attempts_ledger=Path(boot_ledger_raw) if boot_ledger_raw else None,
                shared_boot_group=str(shared_boot_group_raw).strip() if shared_boot_group_raw else None,
                public_api_max_runtime_s=max_runtime_val,
                public_api_session_cu_cap=session_cu_cap_val,
                extra_runner_config=extra_runner_cfg,
            )
            preflight_issues = adapter_cfg.validate_preflight(require_producer_source_sha=False)
            if preflight_issues:
                logger.warning(
                    "C3 adapter preflight incomplete (%s); authorizations will be held without consuming TOTP until configured.",
                    ",".join(preflight_issues),
                )

            runner_adapter = DetachedC3RunnerAdapter(
                adapter_cfg,
                gcs_store=gcs_store,
                bucket_names=(bucket_name,),
            )
            cu_provider = ColabCliCuBalanceProvider(colab_bin=colab_bin_raw)

            max_age_s = int(
                _resolve_opt(
                    args.max_comment_age_seconds,
                    cfg,
                    "max_comment_age_seconds",
                    DEFAULT_MAX_COMMENT_AGE_SECONDS,
                )
            )
            max_failed = int(
                _resolve_opt(
                    args.max_failed_totp_attempts,
                    cfg,
                    "max_failed_totp_attempts",
                    DEFAULT_MAX_FAILED_TOTP_ATTEMPTS,
                )
            )

            poller = ColabPoller(
                gcs_store=gcs_store,
                board_client=board,
                discord_notifier=discord,
                runner_client=runner_adapter,
                auth_store=auth_store,
                keychain=keychain,
                cu_provider=cu_provider,
                cohorts_prefix=args.cohorts_prefix,
                keychain_service=args.keychain_service,
                totp_account=args.totp_account,
                bucket_names=(bucket_name,),
                extra_secrets=tuple(extra_secret_values),
                boot_backend=boot_backend_val,
                gpu_type=gpu_type_val,
                max_runtime_s=max_runtime_val,
                card_labels=card_labels,
                max_comment_age_seconds=max_age_s,
                max_failed_totp_attempts=max_failed,
                dry_run=args.dry_run,
                expected_user=expected_user,
                logger=logger,
            )
            report = poller.poll_once()
            logger.info(
                "Poll complete: status=%s scanned=%d opened=%d started=%d completed=%d interrupted=%d failed=%d locked=%d rejected=%d",
                report.status,
                report.scanned_requests,
                len(report.cards_opened),
                len(report.sessions_started),
                len(report.runs_completed),
                len(report.runs_interrupted),
                len(report.runs_failed),
                len(report.cards_locked),
                len(report.rejected_authorizations),
            )
            if report.status == "blocked_keychain_locked":
                return 3
            return 0
        finally:
            process_lock.release()
    except Exception as exc:
        # F3: Never let uncaught exceptions emit raw tracebacks (containing bucket names, webhook URLs, or SA emails)
        # to launchd stderr logs.
        safe_err = redact_sensitive_text(
            str(exc),
            extra_secrets=extra_secret_values,
            bucket_names=bucket_names,
        )
        logger.error("Poller failed (%s): %s", type(exc).__name__, safe_err)
        return 1


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
