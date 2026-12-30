"""Authorization file validation and global O_EXCL one-time consumed-grant lock (SPEC + REVIEW E2).

Binding rules:
- Required fields: request_sha256, run_key, kind, mode, target, cohort_id, cu_cap,
  max_boot_attempts, grant_id, question, answer, answered_at, recorded_by.
- recorded_by MUST equal "M1-c".
- answered_at MUST be timezone-aware ISO-8601, NOT in the future, NOT earlier than request
  creation time, and NOT older than 24 hours.
- grant_id last 10 alphanumeric characters MUST be non-empty and globally unique (c3_adapter
  session names use the last 10 alphanumeric chars).
- Consumed grant lock is stored globally using O_CREAT | O_EXCL (0600) keyed by grant_id,
  content_sha256, AND grant_tail10 so renaming/copying the auth file CANNOT reuse it.
"""
from __future__ import annotations

from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
import errno
import hashlib
import json
import math
import os
from pathlib import Path
import re
import secrets
import signal
import tempfile
import threading
from typing import Any, Callable, Iterator, Mapping

from scripts.r33_colab.poller.auth_store import AuthorizationGrant, derive_run_key
from scripts.r33_colab.poller.c3_adapter import _default_pid_alive, default_pid_start_time
from scripts.r33_colab.poller.poller import ExternalRequest
from scripts.r33_colab.runner.ledger import GPU_WAIT_MAX_ATTEMPTS

from .config import (
    AUTHORIZATION_SOURCE,
    DEFAULT_AUTH_MAX_AGE_SECONDS,
    REQUIRED_RECORDED_BY,
    AuthMode,
    MonthlyDirectError,
    RequestKind,
    TargetKind,
    validate_target_and_cohort,
)

REQUIRED_AUTH_FIELDS: tuple[str, ...] = (
    "request_sha256",
    "run_key",
    "kind",
    "mode",
    "target",
    "cohort_id",
    "cu_cap",
    "max_boot_attempts",
    "grant_id",
    "question",
    "answer",
    "answered_at",
    "recorded_by",
)

_HEX64_RE = re.compile(r"^[0-9a-f]{64}$")
_NON_ALNUM_RE = re.compile(r"[^a-z0-9]+")


class AuthorizationValidationError(MonthlyDirectError):
    """Raised when an authorization file fails any validation or replay check (0 boots)."""


class GrantAlreadyConsumedError(AuthorizationValidationError):
    """Raised when a grant_id, content_sha256, or grant_tail10 was already consumed."""


def parse_strict_tz_iso(raw: Any, *, field_name: str = "answered_at") -> datetime:
    """Parse an ISO-8601 timestamp requiring an explicit timezone offset (UTC or +/-HH:MM)."""
    if not isinstance(raw, str) or not raw.strip():
        raise AuthorizationValidationError(
            f"{field_name}_missing",
            f"{field_name} must be a non-empty timezone-aware ISO-8601 string",
        )
    text = raw.strip()
    if text.endswith("Z") or text.endswith("z"):
        text = text[:-1] + "+00:00"
    try:
        dt = datetime.fromisoformat(text)
    except ValueError as exc:
        raise AuthorizationValidationError(
            f"{field_name}_invalid",
            f"{field_name} is not valid ISO-8601: {exc}",
        ) from None
    if dt.tzinfo is None or dt.utcoffset() is None:
        raise AuthorizationValidationError(
            f"{field_name}_missing_timezone",
            f"{field_name} must include an explicit timezone offset (e.g. Z or +08:00)",
        )
    return dt.astimezone(timezone.utc)


def extract_request_created_at(
    request_payload: Mapping[str, Any],
    *,
    dispatch_doc: Mapping[str, Any] | None = None,
    storage_created_at: datetime | str | None = None,
) -> datetime:
    """Fail-closed extraction of request creation timestamp (必修 5).

    Order of precedence:
    1. `dispatch.json` (`requested_at`, `created_at`, `dispatched_at`, `generated_at`, `timestamp`)
    2. Request payload (`created_at`, `requested_at`, `dispatched_at`, `generated_at`, `timestamp`)
    3. Storage object creation timestamp (e.g. GCS blob `time_created` / prepare metadata)
    If none is available or valid timezone-aware ISO-8601 -> FAIL CLOSED!
    """
    candidates: list[tuple[str, Any]] = []
    if isinstance(dispatch_doc, Mapping):
        for key in ("requested_at", "created_at", "dispatched_at", "generated_at", "timestamp"):
            if key in dispatch_doc:
                candidates.append((f"dispatch.{key}", dispatch_doc.get(key)))
        nested_dispatch = dispatch_doc.get("dispatch")
        if isinstance(nested_dispatch, Mapping):
            for key in ("requested_at", "created_at", "dispatched_at", "generated_at", "timestamp"):
                if key in nested_dispatch:
                    candidates.append((f"dispatch.dispatch.{key}", nested_dispatch.get(key)))
            orch = nested_dispatch.get("orchestrator_result")
            if isinstance(orch, Mapping):
                for key in ("requested_at", "created_at", "dispatched_at"):
                    if key in orch:
                        candidates.append((f"dispatch.orchestrator_result.{key}", orch.get(key)))

    for key in ("created_at", "requested_at", "dispatched_at", "generated_at", "timestamp"):
        if key in request_payload:
            candidates.append((f"request.{key}", request_payload.get(key)))

    for field_label, raw in candidates:
        if isinstance(raw, datetime):
            if raw.tzinfo is not None and raw.utcoffset() is not None:
                return raw.astimezone(timezone.utc)
        elif isinstance(raw, str) and raw.strip():
            try:
                return parse_strict_tz_iso(raw, field_name=field_label)
            except AuthorizationValidationError:
                continue

    if isinstance(storage_created_at, datetime):
        if storage_created_at.tzinfo is not None and storage_created_at.utcoffset() is not None:
            return storage_created_at.astimezone(timezone.utc)
    elif isinstance(storage_created_at, str) and storage_created_at.strip():
        try:
            return parse_strict_tz_iso(storage_created_at, field_name="storage_created_at")
        except AuthorizationValidationError:
            pass

    raise AuthorizationValidationError(
        "request_created_at_missing",
        "Request creation timestamp missing from dispatch.json, request payload, and storage metadata (fail-closed)",
    )


def compute_answer_fingerprint(answered_at_dt: datetime, answer: str) -> str:
    """SA #2: Canonical single-use fingerprint over (UTC answered_at, normalized answer text)."""
    canonical_ts = answered_at_dt.astimezone(timezone.utc).isoformat()
    norm_answer = " ".join(str(answer or "").strip().lower().split())
    return hashlib.sha256(f"{canonical_ts}\n{norm_answer}".encode("utf-8")).hexdigest()


def compute_grant_tail10(grant_id: str) -> str:
    """Return normalized last-10 alphanumeric suffix used in C3 session naming (REVIEW E2)."""
    alnum = _NON_ALNUM_RE.sub("", str(grant_id or "").strip().lower())
    tail = alnum[-10:]
    if len(tail) < 6:
        raise AuthorizationValidationError(
            "grant_id_tail10_too_short",
            "grant_id must contain at least 6 alphanumeric characters (recommended >=10 unique tail)",
        )
    return tail


def compute_auth_content_sha256(doc: Mapping[str, Any]) -> str:
    """Compute canonical SHA-256 of the authorization document independent of filename."""
    canonical = json.dumps(dict(doc), sort_keys=True, ensure_ascii=False, allow_nan=False)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


@dataclass(frozen=True)
class MonthlyAuthorization:
    """Validated one-time authorization record created by M1-c from Wei's chat confirmation."""

    request_sha256: str
    run_key: str
    kind: RequestKind
    mode: AuthMode
    target: TargetKind
    cohort_id: str
    cu_cap: float
    max_boot_attempts: int
    grant_id: str
    grant_tail10: str
    question: str
    answer: str
    answered_at: str
    answered_at_dt: datetime
    recorded_by: str
    content_sha256: str
    answer_fingerprint: str = ""
    shadow_prefix: str | None = None
    authorization_source: str = AUTHORIZATION_SOURCE

    def to_poller_grant(self, *, authorized_at_utc: datetime) -> AuthorizationGrant:
        """Convert to poller AuthorizationGrant compatible with DetachedC3RunnerAdapter."""
        action = "go" if self.mode == "start" else "resume"
        auth_iso = authorized_at_utc.astimezone(timezone.utc).isoformat()
        return AuthorizationGrant(
            grant_id=self.grant_id,
            action=action,
            run_key=self.run_key,
            cohort_id=self.cohort_id,
            request_kind=self.kind,
            request_sha256=self.request_sha256,
            comment_id=f"monthly_direct:{self.grant_id}",
            author_login=self.authorization_source,
            authorized_at=auth_iso,
            time_step=int(authorized_at_utc.timestamp() // 30),
        )


def load_and_validate_authorization(
    auth_file_path: Path | None,
    *,
    request: ExternalRequest,
    now_utc: datetime | None = None,
    max_age_seconds: float = float(DEFAULT_AUTH_MAX_AGE_SECONDS),
    expected_target: str | None = None,
    dispatch_doc: Mapping[str, Any] | None = None,
    storage_created_at: datetime | str | None = None,
) -> MonthlyAuthorization:
    """Strictly validate authorization JSON file against verified GCS ExternalRequest (0 boots on any error)."""
    if auth_file_path is None or not str(auth_file_path).strip():
        raise AuthorizationValidationError(
            "authorization_file_missing",
            "--authorization-file is required",
        )
    path = Path(auth_file_path)
    if path.is_symlink():
        raise AuthorizationValidationError(
            "authorization_file_is_symlink",
            "Authorization file must not be a symlink",
        )
    if not path.is_file():
        raise AuthorizationValidationError(
            "authorization_file_not_found",
            f"Authorization file not found: {path.name}",
        )
    try:
        raw_text = path.read_text(encoding="utf-8")
        doc = json.loads(raw_text)
    except Exception as exc:
        raise AuthorizationValidationError(
            "authorization_file_invalid_json",
            f"Failed to parse authorization JSON: {type(exc).__name__}",
        ) from None
    if not isinstance(doc, dict):
        raise AuthorizationValidationError(
            "authorization_file_not_object",
            "Authorization file must contain a JSON object",
        )

    missing_fields: list[str] = []
    for field_name in REQUIRED_AUTH_FIELDS:
        val = doc.get(field_name)
        if val is None or (isinstance(val, str) and not val.strip()):
            missing_fields.append(field_name)
    if missing_fields:
        raise AuthorizationValidationError(
            "authorization_missing_fields",
            f"Authorization file missing required field(s): {missing_fields}",
            details={"missing_fields": missing_fields},
        )

    recorded_by = str(doc["recorded_by"]).strip()
    if recorded_by != REQUIRED_RECORDED_BY:
        raise AuthorizationValidationError(
            "authorization_recorded_by_invalid",
            f"recorded_by must equal {REQUIRED_RECORDED_BY!r}, got {recorded_by!r}",
        )

    kind_raw = str(doc["kind"]).strip().lower()
    if kind_raw not in {"oof", "full_fit"}:
        raise AuthorizationValidationError(
            "authorization_kind_invalid",
            f"kind must be 'oof' or 'full_fit', got {kind_raw!r}",
        )
    if kind_raw != request.request_kind:
        raise AuthorizationValidationError(
            "authorization_kind_mismatch",
            f"Authorization kind ({kind_raw!r}) != request kind ({request.request_kind!r})",
        )

    mode_raw = str(doc["mode"]).strip().lower()
    if mode_raw not in {"start", "resume"}:
        raise AuthorizationValidationError(
            "authorization_mode_invalid",
            f"mode must be 'start' or 'resume', got {mode_raw!r}",
        )

    cohort_id = str(doc["cohort_id"]).strip()
    if cohort_id != request.cohort_id:
        raise AuthorizationValidationError(
            "authorization_cohort_mismatch",
            f"Authorization cohort_id ({cohort_id!r}) != request cohort_id ({request.cohort_id!r})",
        )

    target_raw = str(doc["target"]).strip().lower()
    if expected_target is not None and target_raw != str(expected_target).strip().lower():
        raise AuthorizationValidationError(
            "authorization_target_mismatch",
            f"Authorization target ({target_raw!r}) != expected target ({expected_target!r})",
        )
    try:
        target, shadow_prefix = validate_target_and_cohort(target=target_raw, cohort_id=cohort_id)
    except MonthlyDirectError as exc:
        raise AuthorizationValidationError(exc.code, str(exc), details=exc.details) from None

    req_sha = str(doc["request_sha256"]).strip().lower()
    if not _HEX64_RE.fullmatch(req_sha):
        raise AuthorizationValidationError(
            "authorization_request_sha256_invalid",
            "Authorization request_sha256 must be a 64-char lowercase hex string",
        )
    if req_sha != request.request_sha256.lower():
        raise AuthorizationValidationError(
            "authorization_request_sha256_mismatch",
            "Authorization request_sha256 does not match verified GCS request",
        )

    run_key = str(doc["run_key"]).strip()
    expected_run_key = derive_run_key(request.cohort_id, request.request_kind, request.request_sha256)
    if run_key != request.run_key or run_key != expected_run_key:
        raise AuthorizationValidationError(
            "authorization_run_key_mismatch",
            f"Authorization run_key ({run_key!r}) != verified run_key ({expected_run_key!r})",
        )

    raw_cu_cap = doc["cu_cap"]
    if isinstance(raw_cu_cap, bool):
        raise AuthorizationValidationError("authorization_cu_cap_invalid", "cu_cap must be a positive number")
    try:
        cu_cap = float(raw_cu_cap)
    except (TypeError, ValueError):
        raise AuthorizationValidationError("authorization_cu_cap_invalid", "cu_cap must be numeric") from None
    if not math.isfinite(cu_cap) or cu_cap <= 0.0:
        raise AuthorizationValidationError("authorization_cu_cap_invalid", "cu_cap must be positive and finite")

    raw_max_boots = doc["max_boot_attempts"]
    if isinstance(raw_max_boots, bool):
        raise AuthorizationValidationError(
            "authorization_max_boot_attempts_invalid",
            "max_boot_attempts must be an integer",
        )
    try:
        max_boot_attempts = int(raw_max_boots)
    except (TypeError, ValueError):
        raise AuthorizationValidationError(
            "authorization_max_boot_attempts_invalid",
            "max_boot_attempts must be an integer",
        ) from None
    if max_boot_attempts < 1 or max_boot_attempts > int(GPU_WAIT_MAX_ATTEMPTS):
        raise AuthorizationValidationError(
            "authorization_max_boot_attempts_out_of_range",
            f"max_boot_attempts must be in [1, {GPU_WAIT_MAX_ATTEMPTS}], got {max_boot_attempts}",
        )

    grant_id = str(doc["grant_id"]).strip()
    grant_tail10 = compute_grant_tail10(grant_id)

    question = str(doc["question"]).strip()
    answer = str(doc["answer"]).strip()

    answered_at_raw = str(doc["answered_at"]).strip()
    answered_dt = parse_strict_tz_iso(answered_at_raw, field_name="answered_at")
    eff_now = (now_utc or datetime.now(timezone.utc)).astimezone(timezone.utc)

    if answered_dt > eff_now:
        raise AuthorizationValidationError(
            "authorization_answered_at_in_future",
            "answered_at cannot be in the future",
        )
    age_s = (eff_now - answered_dt).total_seconds()
    if age_s > float(max_age_seconds):
        raise AuthorizationValidationError(
            "authorization_expired",
            f"Authorization expired: age {round(age_s, 1)}s > max {int(max_age_seconds)}s (24h)",
            details={"age_seconds": round(age_s, 1), "max_age_seconds": int(max_age_seconds)},
        )

    request_created_dt = extract_request_created_at(
        request.payload,
        dispatch_doc=dispatch_doc,
        storage_created_at=storage_created_at,
    )
    if answered_dt < request_created_dt:
        raise AuthorizationValidationError(
            "authorization_answered_before_request",
            "answered_at cannot be earlier than request creation time",
        )

    content_sha256 = compute_auth_content_sha256(doc)
    answer_fp = compute_answer_fingerprint(answered_dt, answer)
    return MonthlyAuthorization(
        request_sha256=req_sha,
        run_key=run_key,
        kind=kind_raw,  # type: ignore[arg-type]
        mode=mode_raw,  # type: ignore[arg-type]
        target=target,
        cohort_id=cohort_id,
        cu_cap=cu_cap,
        max_boot_attempts=max_boot_attempts,
        grant_id=grant_id,
        grant_tail10=grant_tail10,
        question=question,
        answer=answer,
        answered_at=answered_dt.isoformat(),
        answered_at_dt=answered_dt,
        recorded_by=recorded_by,
        content_sha256=content_sha256,
        answer_fingerprint=answer_fp,
        shadow_prefix=shadow_prefix,
        authorization_source=AUTHORIZATION_SOURCE,
    )


def _fsync_dir(dir_path: Path) -> None:
    """Fsync a directory fd so atomic renames/creates are durable before proceeding (SA Ruling #4)."""
    fd = os.open(str(dir_path), os.O_RDONLY)
    try:
        os.fsync(fd)
    except OSError as exc:
        if exc.errno not in (errno.EINVAL, errno.EBADF, errno.EROFS):
            raise
    finally:
        os.close(fd)


@contextmanager
def _ignore_termination_signals() -> Iterator[None]:
    """Temporarily ignore SIGHUP/SIGTERM/SIGINT on the main thread during critical cleanup/rename."""
    if threading.current_thread() is not threading.main_thread():
        yield
        return
    prev_handlers: dict[int, Any] = {}
    for sig_name in ("SIGHUP", "SIGTERM", "SIGINT"):
        sig_num = getattr(signal, sig_name, None)
        if sig_num is not None:
            try:
                prev_handlers[sig_num] = signal.getsignal(sig_num)
                signal.signal(sig_num, signal.SIG_IGN)
            except (OSError, ValueError):
                pass
    try:
        yield
    finally:
        for sig_num, handler in prev_handlers.items():
            try:
                signal.signal(sig_num, handler)
            except (OSError, ValueError):
                pass


class ConsumedGrantStore:
    """Global atomic O_EXCL two-phase (`reserved` -> `consumed`) grant ledger.

    Keyed by (grant_id, content_sha256, grant_tail10, answer_fingerprint):
    - Phase 1 (`reserve_once`): atomically creates all 4 markers via `O_CREAT | O_EXCL` (0600)
      with `state="reserved"`, unique `reservation_token`, reserving process `reserving_pid` +
      `reserving_pid_started_at`, `run_id`, `session_id`, `grant_created_at`, and `expires_at`.
      Blocks concurrent callers; cleans up partial files on any `BaseException` (incl. signals).
    - Pre-launch rollback (`release_reservation`): removes ONLY markers matching `reservation_token`
      and `state="reserved"`. NEVER removes `consumed`, unknown, or foreign markers.
    - Phase 2 (`commit_consumed`): stages ALL 4 temp files first (disk-full / ENOSPC safe: reverts
      temp files so all 4 markers remain `"reserved"`), atomically renames all 4 to `"consumed"`,
      and `fsync`s parent directory BEFORE returning to spawn the worker process (SA Ruling #4).
    - Confirmed-not-spawned rollback (`release_confirmed_unstarted_grant`): removes markers ONLY
      when `reservation_token` matches AND caller positively confirmed no worker process was started.
    - Fail-closed rule (SA Ruling #2): any marker in `consumed`, unreadable, corrupt, symlink, or
      unknown state permanently blocks reuse; stuck `"reserved"` grants are NEVER auto-reclaimed
      during `start` (require manual M1-c `release-reservation`).
    """

    def __init__(self, store_dir: Path) -> None:
        self.store_dir = Path(store_dir)

    def marker_paths_from_keys(
        self,
        *,
        grant_id: str,
        content_sha256: str,
        grant_tail10: str,
        answer_fingerprint: str,
    ) -> dict[str, Path]:
        grant_hash = hashlib.sha256(str(grant_id).encode("utf-8")).hexdigest()
        return {
            "grant_id": self.store_dir / f"grant_{grant_hash}.json",
            "content_sha256": self.store_dir / f"content_{content_sha256}.json",
            "grant_tail10": self.store_dir / f"tail10_{grant_tail10}.json",
            "answer_fingerprint": self.store_dir / f"answer_{answer_fingerprint}.json",
        }

    def _marker_paths(self, auth: MonthlyAuthorization) -> dict[str, Path]:
        answer_fp = auth.answer_fingerprint or compute_answer_fingerprint(auth.answered_at_dt, auth.answer)
        return self.marker_paths_from_keys(
            grant_id=auth.grant_id,
            content_sha256=auth.content_sha256,
            grant_tail10=auth.grant_tail10,
            answer_fingerprint=answer_fp,
        )

    @staticmethod
    def _stage_temp_0600(path: Path, payload_bytes: bytes) -> Path:
        fd, tmp_name = tempfile.mkstemp(
            prefix=".r33_grant_",
            suffix=".tmp",
            dir=str(path.parent),
        )
        tmp_path = Path(tmp_name)
        fd_closed = False
        try:
            os.fchmod(fd, 0o600)
            fd_closed = True
            with os.fdopen(fd, "wb") as handle:
                handle.write(payload_bytes)
                handle.flush()
                os.fsync(handle.fileno())
            return tmp_path
        except BaseException:
            if not fd_closed:
                try:
                    os.close(fd)
                except OSError:
                    pass
            try:
                tmp_path.unlink(missing_ok=True)
            except OSError:
                pass
            raise

    @classmethod
    def _atomic_replace_0600(cls, path: Path, payload_bytes: bytes) -> None:
        tmp_path = cls._stage_temp_0600(path, payload_bytes)
        try:
            os.replace(tmp_path, path)
            os.chmod(path, 0o600)
        except BaseException:
            try:
                tmp_path.unlink(missing_ok=True)
            except OSError:
                pass
            raise

    @staticmethod
    def _read_marker_doc(path: Path) -> dict[str, Any] | None:
        if path.is_symlink() or not path.is_file():
            return None
        try:
            doc = json.loads(path.read_text(encoding="utf-8"))
        except Exception:
            return None
        return doc if isinstance(doc, dict) else None

    def _build_marker_payload(
        self,
        auth: MonthlyAuthorization,
        *,
        state: str,
        now_iso: str,
        reservation_token: str | None = None,
        reserved_at: str | None = None,
        reserving_pid: int | None = None,
        reserving_pid_started_at: str | None = None,
        run_id: str | None = None,
        session_id: str | None = None,
        grant_created_at: str | None = None,
        expires_at: str | None = None,
    ) -> bytes:
        eff_created_at = grant_created_at or auth.answered_at
        eff_expires_at = expires_at or (
            auth.answered_at_dt + timedelta(seconds=DEFAULT_AUTH_MAX_AGE_SECONDS)
        ).astimezone(timezone.utc).isoformat()
        doc: dict[str, Any] = {
            "state": state,
            "grant_id": auth.grant_id,
            "grant_tail10": auth.grant_tail10,
            "content_sha256": auth.content_sha256,
            "answer_fingerprint": auth.answer_fingerprint or compute_answer_fingerprint(auth.answered_at_dt, auth.answer),
            "request_sha256": auth.request_sha256,
            "run_key": auth.run_key,
            "run_id": str(run_id or auth.run_key),
            "cohort_id": auth.cohort_id,
            "kind": auth.kind,
            "mode": auth.mode,
            "target": auth.target,
            "recorded_by": auth.recorded_by,
            "authorization_source": auth.authorization_source,
            "grant_created_at": eff_created_at,
            "expires_at": eff_expires_at,
        }
        if session_id is not None and str(session_id).strip():
            doc["session_id"] = str(session_id).strip()
        if reserving_pid is not None:
            doc["reserving_pid"] = int(reserving_pid)
        if reserving_pid_started_at is not None:
            doc["reserving_pid_started_at"] = str(reserving_pid_started_at)
        if reservation_token is not None:
            doc["reservation_token"] = reservation_token
        if state == "reserved":
            doc["reserved_at"] = reserved_at or now_iso
        else:
            if reserved_at is not None:
                doc["reserved_at"] = reserved_at
            doc["consumed_at"] = now_iso
        return (json.dumps(doc, sort_keys=True, indent=2) + "\n").encode("utf-8")

    def inspect_grant_state(self, auth: MonthlyAuthorization) -> str:
        """Inspect current grant marker state: 'unused', 'reserved', 'consumed', or 'uncertain'."""
        markers = self._marker_paths(auth)
        existing = [p for p in markers.values() if p.exists() or p.is_symlink()]
        if not existing:
            return "unused"
        if len(existing) != len(markers):
            return "uncertain"
        states: set[str] = set()
        tokens: set[str] = set()
        for p in existing:
            doc = self._read_marker_doc(p)
            if doc is None:
                return "uncertain"
            st = str(doc.get("state") or "consumed").strip().lower()
            if st not in {"reserved", "consumed"}:
                return "uncertain"
            states.add(st)
            if st == "reserved":
                tok = str(doc.get("reservation_token") or "").strip()
                if not tok:
                    return "uncertain"
                tokens.add(tok)
        if states == {"reserved"}:
            return "reserved" if len(tokens) == 1 else "uncertain"
        if states == {"consumed"}:
            return "consumed"
        return "uncertain"

    def find_stuck_reservation_for_run_key(
        self,
        run_key: str,
        *,
        grant_id: str | None = None,
        pid_alive_fn: Callable[[int], bool] = _default_pid_alive,
        pid_start_time_fn: Callable[[int], str | None] | None = None,
    ) -> dict[str, Any] | None:
        """Strictly read-only scan for a `reserved` grant matching `run_key` (or `grant_id`)."""
        if not self.store_dir.is_dir():
            return None
        eff_start_fn = (
            pid_start_time_fn
            if pid_start_time_fn is not None
            else (default_pid_start_time if pid_alive_fn is _default_pid_alive else None)
        )
        candidates: list[Path] = []
        if grant_id and str(grant_id).strip():
            gh = hashlib.sha256(str(grant_id).strip().encode("utf-8")).hexdigest()
            gp = self.store_dir / f"grant_{gh}.json"
            if gp.is_file() and not gp.is_symlink():
                candidates.append(gp)
        if not candidates:
            try:
                for pat in ("grant_*.json", "content_*.json", "tail10_*.json", "answer_*.json"):
                    candidates.extend(sorted(self.store_dir.glob(pat)))
            except OSError:
                return None

        matches_by_grant: dict[str, dict[str, Any]] = {}
        for gpath in candidates:
            doc = self._read_marker_doc(gpath)
            if doc is None:
                continue
            if str(doc.get("state") or "").strip().lower() != "reserved":
                continue
            doc_rk = str(doc.get("run_key") or "").strip()
            doc_gid = str(doc.get("grant_id") or "").strip()
            if grant_id and str(grant_id).strip() and doc_gid != str(grant_id).strip():
                continue
            if run_key and doc_rk != str(run_key).strip():
                continue
            if doc_gid and doc_gid not in matches_by_grant:
                matches_by_grant[doc_gid] = doc

        matches = list(matches_by_grant.values())
        if not matches:
            return None
        # Pick most recently reserved matching entry.
        matches.sort(key=lambda d: str(d.get("reserved_at") or ""))
        doc = matches[-1]
        gid = str(doc.get("grant_id") or "").strip()
        csha = str(doc.get("content_sha256") or "").strip()
        t10 = str(doc.get("grant_tail10") or "").strip()
        afp = str(doc.get("answer_fingerprint") or "").strip()
        all_four_reserved = False
        present_marker_count = 0
        missing_markers: list[str] = []
        if gid and csha and t10 and afp:
            mpaths = self.marker_paths_from_keys(
                grant_id=gid,
                content_sha256=csha,
                grant_tail10=t10,
                answer_fingerprint=afp,
            )
            toks: set[str] = set()
            ok_all = True
            for mk, mp in mpaths.items():
                md = self._read_marker_doc(mp)
                if md is None:
                    missing_markers.append(mk)
                    ok_all = False
                    continue
                present_marker_count += 1
                if str(md.get("state") or "").strip().lower() != "reserved":
                    ok_all = False
                    continue
                tok = str(md.get("reservation_token") or "").strip()
                if not tok:
                    ok_all = False
                    continue
                toks.add(tok)
            all_four_reserved = ok_all and present_marker_count == 4 and len(toks) == 1

        rpid = doc.get("reserving_pid")
        rstart = str(doc.get("reserving_pid_started_at") or "").strip() or None
        pid_alive = False
        pid_reason = "reserving_pid_missing"
        if isinstance(rpid, int) and not isinstance(rpid, bool) and rpid > 0:
            if not pid_alive_fn(rpid):
                pid_alive = False
                pid_reason = "reserving_pid_not_alive"
            elif rstart and eff_start_fn is not None:
                cur = eff_start_fn(rpid)
                if not cur:
                    pid_alive = True
                    pid_reason = "reserving_pid_start_unverifiable"
                elif cur == rstart:
                    pid_alive = True
                    pid_reason = "reserving_pid_alive"
                else:
                    pid_alive = False
                    pid_reason = "reserving_pid_reused"
            else:
                pid_alive = True
                pid_reason = "reserving_pid_alive_no_start_check"

        return {
            "grant_id": gid,
            "run_key": str(doc.get("run_key") or "").strip(),
            "run_id": str(doc.get("run_id") or doc.get("run_key") or "").strip(),
            "session_id": str(doc.get("session_id") or "").strip() or None,
            "cohort_id": str(doc.get("cohort_id") or "").strip() or None,
            "kind": str(doc.get("kind") or "").strip() or None,
            "mode": str(doc.get("mode") or "").strip() or None,
            "target": str(doc.get("target") or "").strip().lower() or None,
            "reserved_at": doc.get("reserved_at"),
            "grant_created_at": doc.get("grant_created_at"),
            "expires_at": doc.get("expires_at"),
            "reserving_pid": rpid if isinstance(rpid, int) and not isinstance(rpid, bool) else None,
            "reserving_pid_started_at": rstart,
            "reserving_pid_alive": pid_alive,
            "reserving_pid_reason": pid_reason,
            "all_four_reserved": all_four_reserved,
            "present_marker_count": present_marker_count,
            "missing_markers": missing_markers,
        }

    def check_not_consumed(self, auth: MonthlyAuthorization) -> None:
        """Read-only check that grant_id, content_sha256, grant_tail10, and answer_fingerprint are unused."""
        markers = self._marker_paths(auth)
        for kind, marker_path in markers.items():
            if marker_path.exists() or marker_path.is_symlink():
                doc = self._read_marker_doc(marker_path)
                raw_state = str(doc.get("state") or "consumed").strip().lower() if isinstance(doc, dict) else "uncertain"
                if raw_state == "reserved":
                    raise GrantAlreadyConsumedError(
                        f"authorization_grant_already_reserved:{kind}",
                        (
                            f"Authorization grant is currently reserved ({kind}); "
                            "never auto-reclaimed — inspect with `status` or manually release via `release-reservation`"
                        ),
                        details={"collision_key": kind, "grant_id": auth.grant_id, "state": "reserved"},
                    )
                raise GrantAlreadyConsumedError(
                    f"authorization_grant_already_consumed:{kind}",
                    f"Authorization grant already consumed ({kind}); obtain a new authorization file",
                    details={"collision_key": kind, "grant_id": auth.grant_id, "state": raw_state},
                )

    def _create_markers_excl(
        self,
        auth: MonthlyAuthorization,
        *,
        payload_bytes: bytes,
    ) -> dict[str, Path]:
        self.store_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
        try:
            if self.store_dir.stat().st_uid == os.geteuid():
                os.chmod(self.store_dir, 0o700)
        except OSError:
            pass

        markers = self._marker_paths(auth)
        created: list[Path] = []
        flags = os.O_CREAT | os.O_EXCL | os.O_WRONLY | getattr(os, "O_NOFOLLOW", 0)
        try:
            for kind, marker_path in markers.items():
                try:
                    fd = os.open(str(marker_path), flags, 0o600)
                except FileExistsError:
                    raise GrantAlreadyConsumedError(
                        f"authorization_grant_already_consumed:{kind}",
                        f"Authorization grant already consumed ({kind}); obtain a new authorization file",
                        details={"collision_key": kind, "grant_id": auth.grant_id},
                    ) from None
                except OSError as exc:
                    if exc.errno == errno.EEXIST:
                        raise GrantAlreadyConsumedError(
                            f"authorization_grant_already_consumed:{kind}",
                            f"Authorization grant already consumed ({kind}); obtain a new authorization file",
                            details={"collision_key": kind, "grant_id": auth.grant_id},
                        ) from None
                    raise AuthorizationValidationError(
                        "consumed_grant_lock_error",
                        f"Failed to create consumed grant marker ({kind}): errno={exc.errno}",
                    ) from None
                fd_closed = False
                try:
                    os.fchmod(fd, 0o600)
                    fd_closed = True
                    with os.fdopen(fd, "wb") as handle:
                        handle.write(payload_bytes)
                        handle.flush()
                        os.fsync(handle.fileno())
                except BaseException:
                    if not fd_closed:
                        try:
                            os.close(fd)
                        except OSError:
                            pass
                    with _ignore_termination_signals():
                        try:
                            marker_path.unlink(missing_ok=True)
                        except OSError:
                            pass
                    raise
                created.append(marker_path)
            _fsync_dir(self.store_dir)
        except BaseException:
            with _ignore_termination_signals():
                for path in created:
                    try:
                        path.unlink(missing_ok=True)
                    except OSError:
                        pass
                try:
                    _fsync_dir(self.store_dir)
                except OSError:
                    pass
            raise
        return markers

    def reserve_once(
        self,
        auth: MonthlyAuthorization,
        *,
        reserved_at_utc: datetime | None = None,
        reserving_pid: int | None = None,
        reserving_pid_started_at: str | None = None,
        pid_start_time_fn: Callable[[int], str | None] | None = None,
        run_id: str | None = None,
        session_id: str | None = None,
    ) -> str:
        """Phase 1 (SA Ruling #2): Atomically reserve grant via O_CREAT | O_EXCL (`state='reserved'`).

        Generates `reservation_token` BEFORE writing any marker file, records reserving PID +
        start time + run_id/session_id + grant_created_at/expires_at in EVERY reservation file,
        and cleans up partial files on any `BaseException` (including signals).
        """
        # Generate reservation_token BEFORE writing any files!
        token = secrets.token_hex(16)
        now_iso = (reserved_at_utc or datetime.now(timezone.utc)).astimezone(timezone.utc).isoformat()
        eff_pid = os.getpid() if reserving_pid is None else int(reserving_pid)
        if reserving_pid_started_at is not None:
            eff_pid_start: str | None = str(reserving_pid_started_at)
        else:
            start_fn = pid_start_time_fn if pid_start_time_fn is not None else default_pid_start_time
            eff_pid_start = start_fn(eff_pid)
        payload_bytes = self._build_marker_payload(
            auth,
            state="reserved",
            now_iso=now_iso,
            reservation_token=token,
            reserved_at=now_iso,
            reserving_pid=eff_pid,
            reserving_pid_started_at=eff_pid_start,
            run_id=run_id or auth.run_key,
            session_id=session_id,
        )
        self._create_markers_excl(auth, payload_bytes=payload_bytes)
        return token

    def commit_consumed(
        self,
        auth: MonthlyAuthorization,
        *,
        reservation_token: str,
        consumed_at_utc: datetime | None = None,
    ) -> dict[str, Path]:
        """Phase 2 (SA Ruling #2 & #4): Disk-full-safe transition `reserved` -> `consumed` + dir fsync.

        1. Verifies all 4 markers are `reserved` with matching `reservation_token`.
        2. Stages ALL 4 temp files (write + fsync) BEFORE renaming any marker. If any write/fsync
           fails (e.g. ENOSPC), unlinks all partial temp files so all 4 markers stay `reserved`.
        3. Atomically renames all 4 markers (reverts to original `reserved` bytes if an intermediate
           rename fails).
        4. `fsync`s each unique parent directory BEFORE returning (so worker spawn never runs before
           durable commit).
        """
        if not reservation_token or not str(reservation_token).strip():
            raise AuthorizationValidationError(
                "grant_reservation_token_missing",
                "Cannot commit grant consumption without a valid reservation_token",
            )
        markers = self._marker_paths(auth)
        reserved_at: str | None = None
        reserving_pid: int | None = None
        reserving_pid_started_at: str | None = None
        run_id: str | None = None
        session_id: str | None = None
        grant_created_at: str | None = None
        expires_at: str | None = None
        original_raw: dict[str, bytes] = {}
        for kind, marker_path in markers.items():
            doc = self._read_marker_doc(marker_path)
            if doc is None:
                raise AuthorizationValidationError(
                    f"grant_reservation_unreadable:{kind}",
                    f"Reserved grant marker missing or unreadable ({kind}); refusing launch (fail-closed)",
                )
            if str(doc.get("state") or "").strip().lower() != "reserved":
                raise GrantAlreadyConsumedError(
                    f"authorization_grant_already_consumed:{kind}",
                    f"Authorization grant is not in reserved state ({kind})",
                    details={"collision_key": kind, "grant_id": auth.grant_id},
                )
            if str(doc.get("reservation_token") or "") != reservation_token:
                raise GrantAlreadyConsumedError(
                    f"authorization_grant_reservation_mismatch:{kind}",
                    f"Authorization grant reservation token mismatch ({kind})",
                    details={"collision_key": kind, "grant_id": auth.grant_id},
                )
            try:
                original_raw[kind] = marker_path.read_bytes()
            except OSError as exc:
                raise AuthorizationValidationError(
                    f"grant_reservation_unreadable:{kind}",
                    f"Failed to read reserved marker bytes ({kind}): errno={exc.errno}",
                ) from None
            if reserved_at is None and isinstance(doc.get("reserved_at"), str):
                reserved_at = doc["reserved_at"]
            if reserving_pid is None and isinstance(doc.get("reserving_pid"), int) and not isinstance(doc.get("reserving_pid"), bool):
                reserving_pid = int(doc["reserving_pid"])
            if reserving_pid_started_at is None and isinstance(doc.get("reserving_pid_started_at"), str):
                reserving_pid_started_at = doc["reserving_pid_started_at"]
            if run_id is None and isinstance(doc.get("run_id"), str):
                run_id = doc["run_id"]
            if session_id is None and isinstance(doc.get("session_id"), str):
                session_id = doc["session_id"]
            if grant_created_at is None and isinstance(doc.get("grant_created_at"), str):
                grant_created_at = doc["grant_created_at"]
            if expires_at is None and isinstance(doc.get("expires_at"), str):
                expires_at = doc["expires_at"]

        now_iso = (consumed_at_utc or datetime.now(timezone.utc)).astimezone(timezone.utc).isoformat()
        payload_bytes = self._build_marker_payload(
            auth,
            state="consumed",
            now_iso=now_iso,
            reservation_token=reservation_token,
            reserved_at=reserved_at,
            reserving_pid=reserving_pid,
            reserving_pid_started_at=reserving_pid_started_at,
            run_id=run_id,
            session_id=session_id,
            grant_created_at=grant_created_at,
            expires_at=expires_at,
        )

        # Stage ALL 4 temp files BEFORE renaming ANY target marker (SA Ruling #4 disk-full safety).
        staged_temps: dict[str, Path] = {}
        try:
            for kind, marker_path in markers.items():
                staged_temps[kind] = self._stage_temp_0600(marker_path, payload_bytes)
        except Exception as exc:
            with _ignore_termination_signals():
                for tmp_p in staged_temps.values():
                    try:
                        tmp_p.unlink(missing_ok=True)
                    except OSError:
                        pass
            raise AuthorizationValidationError(
                f"grant_commit_consumed_failed:{kind}",
                f"Failed to stage consumed grant marker ({kind}): {type(exc).__name__}:{exc}",
                details={"still_reserved": True},
            ) from None
        except BaseException:
            with _ignore_termination_signals():
                for tmp_p in staged_temps.values():
                    try:
                        tmp_p.unlink(missing_ok=True)
                    except OSError:
                        pass
            raise

        # Atomically rename all 4 markers under signal protection, then fsync parent dirs.
        replaced_kinds: list[str] = []
        with _ignore_termination_signals():
            try:
                for kind, marker_path in markers.items():
                    tmp_p = staged_temps[kind]
                    os.replace(tmp_p, marker_path)
                    os.chmod(marker_path, 0o600)
                    replaced_kinds.append(kind)
                parent_dirs = {p.parent for p in markers.values()}
                for pdir in parent_dirs:
                    _fsync_dir(pdir)
            except Exception as exc:
                for kind_k, tmp_p in staged_temps.items():
                    if kind_k not in replaced_kinds:
                        try:
                            tmp_p.unlink(missing_ok=True)
                        except OSError:
                            pass
                # Best-effort revert any already-replaced markers back to original `reserved` bytes.
                for rev_kind in reversed(replaced_kinds):
                    rev_path = markers[rev_kind]
                    rev_bytes = original_raw[rev_kind]
                    try:
                        self._atomic_replace_0600(rev_path, rev_bytes)
                    except OSError:
                        try:
                            fd_rev = os.open(str(rev_path), os.O_WRONLY | os.O_TRUNC, 0o600)
                            with os.fdopen(fd_rev, "wb") as rev_h:
                                rev_h.write(rev_bytes)
                                rev_h.flush()
                                os.fsync(rev_h.fileno())
                            os.chmod(rev_path, 0o600)
                        except OSError:
                            pass
                for pdir in {p.parent for p in markers.values()}:
                    try:
                        _fsync_dir(pdir)
                    except OSError:
                        pass
                raise AuthorizationValidationError(
                    f"grant_commit_consumed_failed:{kind}",
                    f"Failed to commit grant marker to consumed ({kind}): {type(exc).__name__}:{exc}",
                ) from None
        return markers

    def release_reservation(
        self,
        auth: MonthlyAuthorization,
        *,
        reservation_token: str,
    ) -> bool:
        """Release a Phase-1 `reserved` grant on pre-launch failure. NEVER releases `consumed` or uncertain markers."""
        if not reservation_token or not str(reservation_token).strip():
            return False
        markers = self._marker_paths(auth)
        docs: dict[str, dict[str, Any]] = {}
        for kind, marker_path in markers.items():
            if not marker_path.exists() and not marker_path.is_symlink():
                continue
            doc = self._read_marker_doc(marker_path)
            if doc is None:
                return False
            if str(doc.get("state") or "").strip().lower() != "reserved":
                return False
            if str(doc.get("reservation_token") or "") != reservation_token:
                return False
            docs[kind] = doc
        if not docs:
            return False
        with _ignore_termination_signals():
            for marker_path in markers.values():
                try:
                    marker_path.unlink(missing_ok=True)
                except OSError:
                    return False
            try:
                _fsync_dir(self.store_dir)
            except OSError:
                pass
        return True

    def release_confirmed_unstarted_grant(
        self,
        auth: MonthlyAuthorization,
        *,
        reservation_token: str,
    ) -> bool:
        """Release grant ONLY when caller positively confirmed zero OS worker process was spawned (CR r3 Must-Fix 1).

        Requires exact `reservation_token` match across all existing markers; never removes
        foreign, unreadable, or corrupt markers.
        """
        if not reservation_token or not str(reservation_token).strip():
            return False
        markers = self._marker_paths(auth)
        matched = False
        for marker_path in markers.values():
            if not marker_path.exists() and not marker_path.is_symlink():
                continue
            doc = self._read_marker_doc(marker_path)
            if doc is None:
                return False
            if str(doc.get("reservation_token") or "") != reservation_token:
                return False
            matched = True
        if not matched:
            return False
        with _ignore_termination_signals():
            for marker_path in markers.values():
                try:
                    marker_path.unlink(missing_ok=True)
                except OSError:
                    return False
            try:
                _fsync_dir(self.store_dir)
            except OSError:
                pass
        return True

    def consume_once(
        self,
        auth: MonthlyAuthorization,
        *,
        consumed_at_utc: datetime | None = None,
    ) -> dict[str, Path]:
        """Atomically mark grant as consumed via O_CREAT | O_EXCL (0600) across all 4 keys."""
        now_iso = (consumed_at_utc or datetime.now(timezone.utc)).astimezone(timezone.utc).isoformat()
        payload_bytes = self._build_marker_payload(
            auth,
            state="consumed",
            now_iso=now_iso,
        )
        return self._create_markers_excl(auth, payload_bytes=payload_bytes)
