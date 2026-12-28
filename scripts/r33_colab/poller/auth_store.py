"""Persistent authorization gate, TOTP replay store, and D5 single-session ledger.

Security invariants:
- Never persists plaintext TOTP codes or shared secrets to disk.
- Atomic JSON writes via temp file + ``os.fsync`` + ``os.replace`` with ``0600`` mode.
- Strict author match: ``author_login == "AngusRepo"`` (exact case).
- Strict single-line command format: ``^(go|resume)\\s+(<run_key>)\\s+(\\d{6})$``.
- Deterministic ``run_key`` cryptographically bound to ``(cohort_id, request_kind, request_sha256)``.
- D5 single-session limit: each ``AuthorizationGrant`` can create at most one Colab session;
  a second attempt raises ``AuthorizationAlreadyConsumedError`` (even after restart).
"""
from __future__ import annotations

from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
import errno
import fcntl
import hashlib
import hmac
import json
import os
from pathlib import Path
import re
import secrets
import tempfile
from typing import Any, Collection, Literal

from .keychain import (
    DEFAULT_KEYCHAIN_SERVICE,
    DEFAULT_TOTP_ACCOUNT,
    KeychainReader,
    read_totp_secret,
)
from .totp import (
    DEFAULT_TOTP_DIGITS,
    DEFAULT_TOTP_PERIOD_SECONDS,
    DEFAULT_TOTP_WINDOW_STEPS,
    hash_totp_usage,
    verify_totp,
)

AUTH_STATE_SCHEMA_VERSION = "r33-colab-poller-auth-state-v1"
AUTHORIZED_AUTHOR_LOGIN = "AngusRepo"
VALID_REQUEST_KINDS: tuple[str, ...] = ("oof", "full_fit")
VALID_AUTH_ACTIONS: tuple[str, ...] = ("go", "resume")
DEFAULT_MAX_COMMENT_AGE_SECONDS = 900  # 15 minutes
DEFAULT_MAX_COMMENT_FUTURE_SKEW_SECONDS = 60
DEFAULT_MAX_FAILED_TOTP_ATTEMPTS = 5

RequestKind = Literal["oof", "full_fit"]
AuthAction = Literal["go", "resume"]

_SHA256_HEX_RE = re.compile(r"^[0-9a-f]{64}$")
_RUN_KEY_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{3,80}$")
_COMMAND_LINE_RE = re.compile(
    r"^(go|resume)[ \t]+([A-Za-z0-9][A-Za-z0-9._-]{3,80})[ \t]+(\d{6})$"
)
_COMMAND_PREFIX_RE = re.compile(r"^(?:go|resume)(?:\s|$)", re.IGNORECASE)


class AuthorizationError(ValueError):
    """Fail-closed authorization rejection (never embeds TOTP codes or secrets)."""


class InvalidCommandFormatError(AuthorizationError):
    """Comment does not strictly match ``^(go|resume) <run_key> <6-digit TOTP>$``."""


class UnauthorizedAuthorError(AuthorizationError):
    """Comment author login is not exact ``AngusRepo``."""


class InvalidActionError(AuthorizationError):
    """Action (``go`` vs ``resume``) is not permitted in the current run state."""


class RunKeyMismatchError(AuthorizationError):
    """Supplied ``run_key`` does not match the deterministic request-bound ``run_key``."""


class RequestDigestMismatchError(AuthorizationError):
    """Request ``request_sha256`` does not match card or recomputed GCS payload."""


class InvalidTotpError(AuthorizationError):
    """TOTP code is invalid or outside the allowed ``±1 step`` window."""


class TotpReplayError(AuthorizationError):
    """TOTP code or time step was already consumed (replay or cross-step replay)."""


class AuthorizationAlreadyConsumedError(AuthorizationError):
    """D5 violation: grant was already consumed to start a Colab session."""


class StaleCommentError(AuthorizationError):
    """Comment timestamp is missing, invalid, older than the allowed window, or skewed into the future."""


class CommentEditedError(AuthorizationError):
    """Comment was edited after creation (``updated_at != created_at``)."""


class CardLockedError(AuthorizationError):
    """Confirmation card is locked after too many consecutive failed authorization attempts."""


@dataclass(frozen=True)
class ParsedAuthorizationCommand:
    action: AuthAction
    run_key: str
    code: str = field(repr=False)

    def __str__(self) -> str:
        return f"ParsedAuthorizationCommand(action={self.action!r}, run_key={self.run_key!r}, code='<REDACTED_TOTP>')"


@dataclass
class AuthorizationGrant:
    grant_id: str
    action: AuthAction
    run_key: str
    cohort_id: str
    request_kind: RequestKind
    request_sha256: str
    comment_id: str
    author_login: str
    authorized_at: str
    time_step: int
    consumed: bool = False
    consumed_at: str | None = None
    session_id: str | None = None
    session_active: bool = False

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> AuthorizationGrant:
        return cls(
            grant_id=str(data["grant_id"]),
            action=data["action"],
            run_key=str(data["run_key"]),
            cohort_id=str(data["cohort_id"]),
            request_kind=data["request_kind"],
            request_sha256=str(data["request_sha256"]),
            comment_id=str(data["comment_id"]),
            author_login=str(data["author_login"]),
            authorized_at=str(data["authorized_at"]),
            time_step=int(data["time_step"]),
            consumed=bool(data.get("consumed", False)),
            consumed_at=data.get("consumed_at"),
            session_id=data.get("session_id"),
            session_active=bool(data.get("session_active", False)),
        )


@dataclass
class PollerRunRecord:
    run_key: str
    cohort_id: str
    request_kind: RequestKind
    request_path: str
    request_sha256: str
    issue_number: int
    issue_url: str
    project_item_id: str | None = None
    status: str = "awaiting_auth"
    session_count: int = 0
    requires_resume: bool = False
    active_grant_id: str | None = None
    active_session_id: str | None = None
    authorized_at: str | None = None
    parent_oof_run_key: str | None = None
    failed_totp_attempts: int = 0
    locked: bool = False
    locked_at: str | None = None
    lock_reason: str | None = None
    delivered_alert_seqs: dict[str, int] = field(default_factory=dict)
    preflight_notified_comment_ids: list[str] = field(default_factory=list)
    boot_backend: str = "cli"
    gpu_type: str = "A100"
    max_runtime_s: int | None = None
    created_at: str = ""
    updated_at: str = ""

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> PollerRunRecord:
        return cls(
            run_key=str(data["run_key"]),
            cohort_id=str(data["cohort_id"]),
            request_kind=data["request_kind"],
            request_path=str(data["request_path"]),
            request_sha256=str(data["request_sha256"]),
            issue_number=int(data["issue_number"]),
            issue_url=str(data["issue_url"]),
            project_item_id=data.get("project_item_id"),
            status=str(data.get("status", "awaiting_auth")),
            session_count=int(data.get("session_count", 0)),
            requires_resume=bool(data.get("requires_resume", False)),
            active_grant_id=data.get("active_grant_id"),
            active_session_id=data.get("active_session_id"),
            authorized_at=data.get("authorized_at"),
            parent_oof_run_key=data.get("parent_oof_run_key"),
            failed_totp_attempts=int(data.get("failed_totp_attempts", 0)),
            locked=bool(data.get("locked", False)),
            locked_at=data.get("locked_at"),
            lock_reason=data.get("lock_reason"),
            delivered_alert_seqs={
                str(k): int(v)
                for k, v in (data.get("delivered_alert_seqs") or {}).items()
            }
            if isinstance(data.get("delivered_alert_seqs"), dict)
            else {},
            preflight_notified_comment_ids=[
                str(cid)
                for cid in (data.get("preflight_notified_comment_ids") or ())
                if str(cid or "").strip()
            ]
            if isinstance(data.get("preflight_notified_comment_ids"), list)
            else [],
            boot_backend=str(data.get("boot_backend") or "cli").strip().lower() or "cli",
            gpu_type=str(data.get("gpu_type") or "A100").strip().upper() or "A100",
            max_runtime_s=(
                int(data["max_runtime_s"])
                if data.get("max_runtime_s") is not None
                else None
            ),
            created_at=str(data.get("created_at", "")),
            updated_at=str(data.get("updated_at", "")),
        )


def validate_sha256_hex(value: str, *, field_name: str = "request_sha256") -> str:
    normalized = str(value or "").strip().lower()
    if not _SHA256_HEX_RE.fullmatch(normalized):
        raise RequestDigestMismatchError(f"{field_name}_invalid")
    return normalized


def derive_run_key(
    cohort_id: str,
    request_kind: RequestKind,
    request_sha256: str,
) -> str:
    """Deterministically bind ``run_key`` to ``(cohort_id, request_kind, request_sha256)``."""
    cid = str(cohort_id or "").strip()
    if not cid or any(ch in cid for ch in ("/", "\\", "..")):
        raise ValueError("cohort_id_invalid")
    if request_kind not in VALID_REQUEST_KINDS:
        raise ValueError(f"request_kind_invalid:{request_kind!r}")
    digest = validate_sha256_hex(request_sha256)

    kind_slug = "oof" if request_kind == "oof" else "ff"
    sanitized_cohort = re.sub(r"[^A-Za-z0-9]+", "-", cid).strip("-").lower()
    cohort_tail = sanitized_cohort[-24:].strip("-") or "cohort"
    binding_hash = hashlib.sha256(
        f"r33-run-key-v1:{cid}:{request_kind}:{digest}".encode("utf-8")
    ).hexdigest()[:12]
    run_key = f"r33-{kind_slug}-{cohort_tail}-{binding_hash}"
    if not _RUN_KEY_RE.fullmatch(run_key):
        raise ValueError("derived_run_key_invalid")
    return run_key


def looks_like_authorization_attempt(body: str) -> bool:
    """Return True if a comment begins with ``go`` or ``resume`` (case-insensitive)."""
    stripped = str(body or "").strip()
    if not stripped:
        return False
    first_line = stripped.splitlines()[0].strip()
    return bool(_COMMAND_PREFIX_RE.match(first_line))


def parse_authorization_comment(body: str) -> ParsedAuthorizationCommand:
    """Strictly parse a single-line authorization comment.

    Accepts ONLY ``^(go|resume)[ \\t]+(<run_key>)[ \\t]+(\\d{6})$`` after stripping
    outer whitespace/newlines. Any extra lines, leading/trailing prose, missing TOTP,
    or trailing tokens are rejected fail-closed with ``InvalidCommandFormatError``.
    """
    if not isinstance(body, str):
        raise InvalidCommandFormatError("comment_body_not_string")
    stripped = body.strip()
    if not stripped or "\n" in stripped or "\r" in stripped:
        raise InvalidCommandFormatError("comment_must_be_single_line")
    match = _COMMAND_LINE_RE.fullmatch(stripped)
    if match is None:
        raise InvalidCommandFormatError("comment_format_invalid")
    action_raw, run_key, code = match.group(1), match.group(2), match.group(3)
    action: AuthAction = "go" if action_raw == "go" else "resume"
    return ParsedAuthorizationCommand(action=action, run_key=run_key, code=code)


def _utc_now_iso(now: datetime | None = None) -> str:
    dt = (now or datetime.now(timezone.utc)).astimezone(timezone.utc)
    return dt.isoformat()


def _parse_utc_timestamp(value: datetime | str | None, *, error_cls: type[AuthorizationError], code: str) -> datetime:
    if isinstance(value, datetime):
        if value.tzinfo is None:
            raise error_cls(code)
        return value.astimezone(timezone.utc)
    if not isinstance(value, str):
        raise error_cls(code)
    text = value.strip()
    if not text:
        raise error_cls(code)
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    try:
        dt = datetime.fromisoformat(text)
    except ValueError:
        raise error_cls(code) from None
    if dt.tzinfo is None:
        raise error_cls(code)
    return dt.astimezone(timezone.utc)


class ProcessFileLock:
    """Non-blocking cross-process ``fcntl.flock`` lock protecting a poller cycle."""

    def __init__(self, lock_path: str | Path) -> None:
        self.lock_path = Path(lock_path)
        self._fd: int | None = None

    def acquire(self) -> bool:
        if self._fd is not None:
            return True
        self.lock_path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        try:
            if self.lock_path.parent.stat().st_uid == os.geteuid():
                os.chmod(self.lock_path.parent, 0o700)
        except OSError:
            pass
        fd = os.open(str(self.lock_path), os.O_CREAT | os.O_RDWR, 0o600)
        try:
            os.fchmod(fd, 0o600)
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as exc:
            os.close(fd)
            if exc.errno in (errno.EACCES, errno.EAGAIN, errno.EWOULDBLOCK):
                return False
            raise
        self._fd = fd
        return True

    def release(self) -> None:
        if self._fd is None:
            return
        fd = self._fd
        self._fd = None
        try:
            fcntl.flock(fd, fcntl.LOCK_UN)
        finally:
            os.close(fd)

    def __enter__(self) -> bool:
        return self.acquire()

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.release()


def _empty_state() -> dict[str, Any]:
    return {
        "schema_version": AUTH_STATE_SCHEMA_VERSION,
        "used_totp_steps": {},
        "used_totp_hashes": [],
        "last_accepted_step": {},
        "grants": {},
        "runs": {},
        "processed_comments": {},
        "keychain_locked_notified_boot_id": None,
    }


class AuthStateStore:
    """Atomic 0600 JSON state store for TOTP replay protection and D5 session grants."""

    def __init__(self, state_path: str | Path) -> None:
        self.state_path = Path(state_path)
        self._state: dict[str, Any] = _empty_state()
        if self.state_path.exists():
            self.reload()

    def reload(self) -> None:
        if not self.state_path.exists():
            self._state = _empty_state()
            return
        raw = self.state_path.read_text(encoding="utf-8")
        data = json.loads(raw)
        if not isinstance(data, dict) or data.get("schema_version") != AUTH_STATE_SCHEMA_VERSION:
            raise ValueError("auth_state_corrupt_or_incompatible")
        merged = _empty_state()
        merged.update(data)
        self._state = merged

    def _persist(self) -> None:
        self.state_path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        try:
            if self.state_path.parent.stat().st_uid == os.geteuid():
                os.chmod(self.state_path.parent, 0o700)
        except OSError:
            pass
        serialized = json.dumps(self._state, sort_keys=True, indent=2) + "\n"
        fd, tmp_name = tempfile.mkstemp(
            prefix=".r33_poller_state_",
            suffix=".tmp",
            dir=str(self.state_path.parent),
        )
        tmp_path = Path(tmp_name)
        try:
            os.fchmod(fd, 0o600)
            with os.fdopen(fd, "w", encoding="utf-8") as handle:
                handle.write(serialized)
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(tmp_path, self.state_path)
            os.chmod(self.state_path, 0o600)
        except Exception:
            if tmp_path.exists():
                tmp_path.unlink(missing_ok=True)
            raise

    def is_comment_processed(self, issue_number: int, comment_id: str) -> bool:
        key = str(int(issue_number))
        seen = self._state.get("processed_comments", {}).get(key, [])
        return str(comment_id) in seen

    def get_keychain_locked_notified_boot_id(self) -> str | None:
        val = self._state.get("keychain_locked_notified_boot_id")
        if val is None:
            return None
        cleaned = str(val).strip()
        return cleaned or None

    def set_keychain_locked_notified_boot_id(self, boot_id: str | None) -> None:
        cleaned = str(boot_id).strip() if boot_id is not None else None
        if not cleaned:
            cleaned = None
        if self._state.get("keychain_locked_notified_boot_id") == cleaned:
            return
        self._state["keychain_locked_notified_boot_id"] = cleaned
        self._persist()

    def mark_comment_processed(self, issue_number: int, comment_id: str) -> None:
        key = str(int(issue_number))
        bucket = self._state.setdefault("processed_comments", {}).setdefault(key, [])
        cid = str(comment_id)
        if cid not in bucket:
            bucket.append(cid)
            self._persist()

    def get_run(self, run_key: str) -> PollerRunRecord | None:
        raw = self._state.get("runs", {}).get(run_key)
        if not isinstance(raw, dict):
            return None
        return PollerRunRecord.from_dict(raw)

    def list_runs(self) -> list[PollerRunRecord]:
        runs_map = self._state.get("runs", {})
        return [
            PollerRunRecord.from_dict(raw)
            for raw in runs_map.values()
            if isinstance(raw, dict)
        ]

    def find_run_by_cohort_and_kind(
        self,
        cohort_id: str,
        request_kind: RequestKind,
    ) -> PollerRunRecord | None:
        for run in self.list_runs():
            if run.cohort_id == cohort_id and run.request_kind == request_kind:
                return run
        return None

    def upsert_run(self, record: PollerRunRecord, *, now: datetime | None = None) -> PollerRunRecord:
        now_iso = _utc_now_iso(now)
        if not record.created_at:
            record.created_at = now_iso
        record.updated_at = now_iso
        self._state.setdefault("runs", {})[record.run_key] = record.to_dict()
        self._persist()
        return record

    def get_grant(self, grant_id: str) -> AuthorizationGrant | None:
        raw = self._state.get("grants", {}).get(grant_id)
        if not isinstance(raw, dict):
            return None
        return AuthorizationGrant.from_dict(raw)

    def list_grants_for_cohort(self, cohort_id: str) -> list[AuthorizationGrant]:
        grants_map = self._state.get("grants", {})
        return [
            AuthorizationGrant.from_dict(raw)
            for raw in grants_map.values()
            if isinstance(raw, dict) and raw.get("cohort_id") == cohort_id
        ]

    def record_failed_auth_attempt(
        self,
        run_key: str,
        *,
        max_attempts: int = DEFAULT_MAX_FAILED_TOTP_ATTEMPTS,
        now: datetime | None = None,
    ) -> PollerRunRecord | None:
        """Increment failed authorization counter and lock card once ``max_attempts`` is reached."""
        self.reload()
        record = self.get_run(run_key)
        if record is None:
            return None
        limit = max(1, int(max_attempts))
        record.failed_totp_attempts += 1
        if record.failed_totp_attempts >= limit and not record.locked:
            record.locked = True
            record.locked_at = _utc_now_iso(now)
            record.lock_reason = f"failed_totp_attempts_reached_{limit}"
        return self.upsert_run(record, now=now)

    def reset_failed_auth_attempts(
        self,
        run_key: str,
        *,
        now: datetime | None = None,
    ) -> PollerRunRecord | None:
        """Reset consecutive failed authorization attempts after a successful authorization."""
        self.reload()
        record = self.get_run(run_key)
        if record is None:
            return None
        if record.failed_totp_attempts != 0:
            record.failed_totp_attempts = 0
            return self.upsert_run(record, now=now)
        return record

    def unlock_card(
        self,
        run_key: str,
        *,
        now: datetime | None = None,
    ) -> PollerRunRecord:
        """Manually unlock a locked confirmation card and reset failed TOTP attempts (S4)."""
        self.reload()
        record = self.get_run(run_key)
        if record is None:
            raise KeyError(f"run_key_not_found:{run_key}")
        record.locked = False
        record.locked_at = None
        record.lock_reason = None
        record.failed_totp_attempts = 0
        return self.upsert_run(record, now=now)

    def authorize_comment(
        self,
        *,
        author_login: str,
        comment_body: str,
        comment_id: str,
        cohort_id: str,
        request_kind: RequestKind,
        expected_run_key: str,
        expected_request_sha256: str,
        actual_request_sha256: str,
        allowed_actions: Collection[AuthAction],
        keychain: KeychainReader,
        keychain_service: str = DEFAULT_KEYCHAIN_SERVICE,
        totp_account: str = DEFAULT_TOTP_ACCOUNT,
        now: datetime | None = None,
        comment_created_at: datetime | str | None = None,
        comment_updated_at: datetime | str | None = None,
        require_comment_timestamp: bool = False,
        max_comment_age_seconds: int = DEFAULT_MAX_COMMENT_AGE_SECONDS,
        max_comment_future_skew_seconds: int = DEFAULT_MAX_COMMENT_FUTURE_SKEW_SECONDS,
        period: int = DEFAULT_TOTP_PERIOD_SECONDS,
        digits: int = DEFAULT_TOTP_DIGITS,
        window: int = DEFAULT_TOTP_WINDOW_STEPS,
    ) -> AuthorizationGrant:
        """Validate all G-B5 / D4 / D5 invariants and issue an unconsumed single-session grant.

        Verifies the TOTP against the GitHub server ``comment_created_at`` timestamp (±1 step)
        so 5-minute launchd polling accepts comments posted between polls, while enforcing:
        - freshness cap (``now - comment_created_at <= max_comment_age_seconds``, default 15 min)
        - immutability (rejects edited comments where ``comment_updated_at != comment_created_at``)
        - ``grant.authorized_at`` remains the poller verification time ``now`` (aligning with #677)
        - atomic persistence of consumed TOTP time-step and SHA-256 hash (never plaintext code).
        """
        self.reload()

        # 1. Exact case-sensitive author verification.
        if not isinstance(author_login, str) or author_login != AUTHORIZED_AUTHOR_LOGIN:
            raise UnauthorizedAuthorError("author_not_authorized")

        # 2. Strict command grammar check (rejects missing TOTP, extra text, multiline).
        parsed = parse_authorization_comment(comment_body)

        # 3. Action allowed in current state (go vs resume).
        if parsed.action not in set(allowed_actions):
            raise InvalidActionError(f"action_not_allowed:{parsed.action}")

        # 4. Request integrity and deterministic run_key binding.
        expected_sha = validate_sha256_hex(expected_request_sha256, field_name="expected_request_sha256")
        actual_sha = validate_sha256_hex(actual_request_sha256, field_name="actual_request_sha256")
        if not hmac.compare_digest(expected_sha, actual_sha):
            raise RequestDigestMismatchError("request_sha256_mismatch")

        derived = derive_run_key(cohort_id, request_kind, expected_sha)
        if not hmac.compare_digest(expected_run_key, derived):
            raise RunKeyMismatchError("card_run_key_binding_mismatch")
        if not hmac.compare_digest(parsed.run_key, derived):
            raise RunKeyMismatchError("comment_run_key_mismatch")

        # 5. Comment timestamp freshness & anti-edit verification (GitHub server clock).
        now_dt = (now or datetime.now(timezone.utc)).astimezone(timezone.utc)
        has_created_at = comment_created_at is not None and (
            not isinstance(comment_created_at, str) or bool(comment_created_at.strip())
        )
        if has_created_at:
            created_dt = _parse_utc_timestamp(
                comment_created_at,
                error_cls=StaleCommentError,
                code="comment_created_at_invalid",
            )
        elif require_comment_timestamp:
            raise StaleCommentError("comment_created_at_missing")
        else:
            created_dt = now_dt

        has_updated_at = comment_updated_at is not None and (
            not isinstance(comment_updated_at, str) or bool(comment_updated_at.strip())
        )
        if has_updated_at:
            updated_dt = _parse_utc_timestamp(
                comment_updated_at,
                error_cls=CommentEditedError,
                code="comment_updated_at_invalid",
            )
            if updated_dt != created_dt:
                raise CommentEditedError("comment_edited_rejected")

        age_seconds = (now_dt - created_dt).total_seconds()
        if age_seconds > float(max_comment_age_seconds):
            raise StaleCommentError("comment_expired_gt_15m")
        if age_seconds < -float(max_comment_future_skew_seconds):
            raise StaleCommentError("comment_timestamp_in_future")

        # 6. Read TOTP secret ONLY from macOS Keychain (never env/file/plist).
        secret = read_totp_secret(
            keychain,
            service=keychain_service,
            account=totp_account,
        )

        # 7. Constant-time RFC 6238 verification (±1 step) against comment creation time.
        matched_step = verify_totp(
            secret,
            parsed.code,
            now=created_dt.timestamp(),
            period=period,
            digits=digits,
            window=window,
        )
        if matched_step is None:
            raise InvalidTotpError("totp_invalid_or_expired")

        # 8. One-time-use & cross-step replay protection (RFC 6238 §5.2).
        code_digest = hash_totp_usage(totp_account, matched_step, parsed.code)
        used_steps = self._state.setdefault("used_totp_steps", {}).setdefault(totp_account, [])
        used_hashes = self._state.setdefault("used_totp_hashes", [])
        last_step_map = self._state.setdefault("last_accepted_step", {})
        last_step = last_step_map.get(totp_account)

        if matched_step in used_steps:
            raise TotpReplayError("totp_step_already_used")
        if code_digest in used_hashes:
            raise TotpReplayError("totp_code_already_used")
        if last_step is not None and matched_step <= int(last_step):
            raise TotpReplayError("totp_cross_step_replay_rejected")

        # 9. Persist consumption (hash + step only — NEVER plaintext TOTP) and issue grant.
        #    `authorized_at` uses poller verification time `now_dt` so Worker's 36h window
        #    starts when execution is actually authorized/launched (aligned with #677).
        used_steps.append(int(matched_step))
        used_hashes.append(code_digest)
        last_step_map[totp_account] = int(matched_step)

        grant_id = f"grant-{secrets.token_hex(12)}"
        grant = AuthorizationGrant(
            grant_id=grant_id,
            action=parsed.action,
            run_key=derived,
            cohort_id=cohort_id,
            request_kind=request_kind,
            request_sha256=expected_sha,
            comment_id=str(comment_id),
            author_login=author_login,
            authorized_at=now_dt.isoformat(),
            time_step=int(matched_step),
            consumed=False,
            consumed_at=None,
            session_id=None,
            session_active=False,
        )
        self._state.setdefault("grants", {})[grant_id] = grant.to_dict()
        self._persist()
        return grant

    def consume_grant_for_session(
        self,
        grant_id: str,
        *,
        session_id: str | None = None,
        now: datetime | None = None,
    ) -> AuthorizationGrant:
        """Consume a grant BEFORE creating at most ONE Colab session (D5).

        Reloads persisted state first so double-consumption across restarts fails closed
        with ``AuthorizationAlreadyConsumedError`` (cross-process mutual exclusion is
        enforced by ``ProcessFileLock`` around each polling cycle). Marking
        ``consumed=True`` before calling the runner ensures even a failed/crashed
        ``colab new`` can never be retried with the same grant.
        """
        self.reload()
        raw = self._state.get("grants", {}).get(grant_id)
        if not isinstance(raw, dict):
            raise AuthorizationError(f"authorization_grant_not_found:{grant_id}")
        grant = AuthorizationGrant.from_dict(raw)
        if grant.consumed:
            raise AuthorizationAlreadyConsumedError(
                f"authorization_grant_already_consumed:{grant_id}"
            )

        sid = str(session_id).strip() if session_id is not None else None
        if session_id is not None and not sid:
            raise ValueError("session_id_invalid")

        grant.consumed = True
        grant.consumed_at = _utc_now_iso(now)
        grant.session_id = sid
        grant.session_active = bool(sid)
        self._state["grants"][grant_id] = grant.to_dict()
        self._persist()
        return grant

    def attach_session_id(
        self,
        grant_id: str,
        session_id: str,
        *,
        active: bool = True,
    ) -> AuthorizationGrant:
        """Record the concrete ``session_id`` returned by C3 for an already-consumed grant."""
        self.reload()
        raw = self._state.get("grants", {}).get(grant_id)
        if not isinstance(raw, dict):
            raise AuthorizationError(f"authorization_grant_not_found:{grant_id}")
        grant = AuthorizationGrant.from_dict(raw)
        if not grant.consumed:
            raise AuthorizationError(f"authorization_grant_not_consumed:{grant_id}")
        sid = str(session_id or "").strip()
        if not sid:
            raise ValueError("session_id_required")
        if grant.session_id and grant.session_id != sid:
            raise AuthorizationAlreadyConsumedError(
                f"authorization_grant_session_already_bound:{grant_id}"
            )
        grant.session_id = sid
        grant.session_active = bool(active)
        self._state["grants"][grant_id] = grant.to_dict()
        self._persist()
        return grant

    def mark_session_stopped(self, grant_id: str) -> AuthorizationGrant | None:
        """Mark the Colab session associated with ``grant_id`` as stopped."""
        self.reload()
        raw = self._state.get("grants", {}).get(grant_id)
        if not isinstance(raw, dict):
            return None
        grant = AuthorizationGrant.from_dict(raw)
        grant.session_active = False
        self._state["grants"][grant_id] = grant.to_dict()
        self._persist()
        return grant
