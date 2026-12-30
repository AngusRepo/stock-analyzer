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

from dataclasses import dataclass
from datetime import datetime, timezone
import errno
import hashlib
import json
import math
import os
from pathlib import Path
import re
import secrets
import tempfile
from typing import Any, Mapping

from scripts.r33_colab.poller.auth_store import AuthorizationGrant, derive_run_key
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


class ConsumedGrantStore:
    """Global atomic O_EXCL two-phase (`reserved` -> `consumed`) grant ledger.

    Keyed by (grant_id, content_sha256, grant_tail10, answer_fingerprint):
    - Phase 1 (`reserve_once`): atomically creates all 4 markers via `O_CREAT | O_EXCL` (0600)
      with `state="reserved"` and a unique `reservation_token`. Blocks concurrent callers.
    - Pre-launch rollback (`release_reservation`): removes ONLY markers matching `reservation_token`
      and `state="reserved"`. NEVER removes `consumed`, unknown, or foreign markers.
    - Phase 2 (`commit_consumed`): atomically transitions all 4 markers from `reserved` -> `consumed`
      immediately before spawning the worker process.
    - Confirmed-not-spawned rollback (`release_confirmed_unstarted_grant`): removes markers ONLY
      when `reservation_token` matches AND caller positively confirmed no worker process was started.
    - Fail-closed rule (SA Ruling #2): any marker in `consumed`, unreadable, corrupt, symlink, or
      unknown state permanently blocks reuse.
    """

    def __init__(self, store_dir: Path) -> None:
        self.store_dir = Path(store_dir)

    def _marker_paths(self, auth: MonthlyAuthorization) -> dict[str, Path]:
        grant_hash = hashlib.sha256(auth.grant_id.encode("utf-8")).hexdigest()
        answer_fp = auth.answer_fingerprint or compute_answer_fingerprint(auth.answered_at_dt, auth.answer)
        return {
            "grant_id": self.store_dir / f"grant_{grant_hash}.json",
            "content_sha256": self.store_dir / f"content_{auth.content_sha256}.json",
            "grant_tail10": self.store_dir / f"tail10_{auth.grant_tail10}.json",
            "answer_fingerprint": self.store_dir / f"answer_{answer_fp}.json",
        }

    @staticmethod
    def _atomic_replace_0600(path: Path, payload_bytes: bytes) -> None:
        fd, tmp_name = tempfile.mkstemp(
            prefix=".r33_grant_",
            suffix=".tmp",
            dir=str(path.parent),
        )
        tmp_path = Path(tmp_name)
        try:
            os.fchmod(fd, 0o600)
            with os.fdopen(fd, "wb") as handle:
                handle.write(payload_bytes)
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(tmp_path, path)
            os.chmod(path, 0o600)
        except Exception:
            if tmp_path.exists():
                tmp_path.unlink(missing_ok=True)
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
    ) -> bytes:
        doc: dict[str, Any] = {
            "state": state,
            "grant_id": auth.grant_id,
            "grant_tail10": auth.grant_tail10,
            "content_sha256": auth.content_sha256,
            "answer_fingerprint": auth.answer_fingerprint or compute_answer_fingerprint(auth.answered_at_dt, auth.answer),
            "request_sha256": auth.request_sha256,
            "run_key": auth.run_key,
            "cohort_id": auth.cohort_id,
            "kind": auth.kind,
            "mode": auth.mode,
            "target": auth.target,
            "recorded_by": auth.recorded_by,
            "authorization_source": auth.authorization_source,
        }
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
        for p in existing:
            doc = self._read_marker_doc(p)
            if doc is None:
                return "uncertain"
            st = str(doc.get("state") or "consumed").strip().lower()
            if st not in {"reserved", "consumed"}:
                return "uncertain"
            states.add(st)
        if states == {"reserved"}:
            return "reserved"
        if states == {"consumed"}:
            return "consumed"
        return "uncertain"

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
                        f"Authorization grant is currently reserved by an active launch ({kind})",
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
                try:
                    os.fchmod(fd, 0o600)
                    with os.fdopen(fd, "wb") as handle:
                        handle.write(payload_bytes)
                        handle.flush()
                        os.fsync(handle.fileno())
                except Exception:
                    try:
                        marker_path.unlink(missing_ok=True)
                    except OSError:
                        pass
                    raise
                created.append(marker_path)
        except Exception:
            for path in created:
                try:
                    path.unlink(missing_ok=True)
                except OSError:
                    pass
            raise
        return markers

    def reserve_once(
        self,
        auth: MonthlyAuthorization,
        *,
        reserved_at_utc: datetime | None = None,
    ) -> str:
        """Phase 1 (SA Ruling #2): Atomically reserve grant via O_CREAT | O_EXCL (`state='reserved'`).

        Serializes concurrent callers (8-thread race yields at most 1 winner) while allowing
        clean rollback if pre-launch preparation fails before `commit_consumed`.
        """
        now_iso = (reserved_at_utc or datetime.now(timezone.utc)).astimezone(timezone.utc).isoformat()
        token = secrets.token_hex(16)
        payload_bytes = self._build_marker_payload(
            auth,
            state="reserved",
            now_iso=now_iso,
            reservation_token=token,
            reserved_at=now_iso,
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
        """Phase 2 (SA Ruling #2): Atomically transition reserved markers to permanent `state='consumed'`."""
        if not reservation_token or not str(reservation_token).strip():
            raise AuthorizationValidationError(
                "grant_reservation_token_missing",
                "Cannot commit grant consumption without a valid reservation_token",
            )
        markers = self._marker_paths(auth)
        reserved_at: str | None = None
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
            if reserved_at is None and isinstance(doc.get("reserved_at"), str):
                reserved_at = doc["reserved_at"]

        now_iso = (consumed_at_utc or datetime.now(timezone.utc)).astimezone(timezone.utc).isoformat()
        payload_bytes = self._build_marker_payload(
            auth,
            state="consumed",
            now_iso=now_iso,
            reservation_token=reservation_token,
            reserved_at=reserved_at,
        )
        for kind, marker_path in markers.items():
            try:
                self._atomic_replace_0600(marker_path, payload_bytes)
            except Exception as exc:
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
        for marker_path in markers.values():
            try:
                marker_path.unlink(missing_ok=True)
            except OSError:
                return False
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
        for marker_path in markers.values():
            try:
                marker_path.unlink(missing_ok=True)
            except OSError:
                return False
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
