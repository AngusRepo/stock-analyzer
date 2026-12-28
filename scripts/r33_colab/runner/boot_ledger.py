"""Shared fail-closed Colab boot-attempt throttling & abuse-block ledger (SPEC.md:536-555).

Single canonical implementation shared byte-for-byte between:
- `stockvision-cloudflare-v12/scripts/r33_colab/runner/boot_ledger.py` (PR #915 / Card #702)
- `colab-mining/repo/research/colab_public_api/shared/boot_ledger.py` (Card #942 / #860 / #943)

Stdlib-only (ZERO third-party imports) so legacy `cli` mode in monthly training continues
to work on bare Python without extra dependencies.

Enforces ALL Wei 2026-12-26 AQ & SPEC.md:536-555 & Card #942 r2.1 (F1/F3) invariants fail-closed:
1. Shared JSONL ledger (`colab-mining/work/boot_attempts.jsonl`) with exclusive `fcntl.flock`
   on `<ledger_path>.lock` (NOT dot-prefixed). Check + append + `fsync` run inside the SAME lock.
2. Fail-closed on missing ledger file (NEVER auto-creates), corrupt JSON, trailing line missing
   `\\n`, unknown `event`, duplicate `boot_attempt` `attempt_id`, missing/naive `ts_utc`, or clock
   rollback exceeding 5.0 seconds (`CLOCK_SKEW_TOLERANCE_S`).
   - All write timestamps are acquired STRICTLY AFTER acquiring the lock.
   - Backward clock skew `<= 5.0s` is clamped to the previous line's timestamp on write and
     tolerated on read; backward skew `> 5.0s` is rejected fail-closed.
3. Exact unified schema (NO raw `runtime_id` or `detail: endpoint=...` stored in ledger):
   - Common fields: `event`, `ts_utc` (ISO 8601 with tz), `card_id`, `accelerator`,
     `transport` (`public_api` | `cli`), `attempt_id`.
   - Events:
     - `boot_attempt`: counts 1, written BEFORE sending boot request; carries `machine_key`
       (first 16 hex chars of `sha256(runtime_id)`) when known.
     - `boot_result`: same `attempt_id` + `outcome` + `machine_key` + `transport` + `card_id`;
       does NOT count as an extra attempt.
     - `machine_stopped`: carries `machine_key`, `reason` (`stopped` | `confirmed_absent`),
       `transport`, `card_id`, `accelerator`, `attempt_id`; closes active VM tracking.
     - `global_block`: with redacted `reason`, blocks all future boots.
     - `global_block_cleared`: ONLY unblocks when non-empty `approval_text` is present.
4. Daily cap: max 8 `boot_attempt` rows per Taipei day (`Asia/Taipei` 00:00-24:00) across ALL
   cards, ALL accelerators, and BOTH transports (`public_api` + `cli`).
5. Cooldown: >= 1800s (30 minutes) between ANY two `boot_attempt` rows (even across midnight).
6. Per-class concurrency cap (F3): max 1 active GPU + max 1 active CPU simultaneously, checked
   inside the SAME exclusive lock during `reserve_boot_attempt`.
7. 403 / abuse detection across HTTP 403, CLI 0.8.1 multiline/rich-box `ColabRequestError ...
   Forbidden` & `Failed to issue request ... Forbidden`, `outcome: 5` (single or double quotes),
   `suspected abusive activity`, and `INELIGIBLE_RUNTIME_SPEC`.
8. Never swallows `global_block` write failures: raises `BootBlockNotRecordedError` with explicit
   `"封鎖沒有記到"` (`block_not_recorded`) while preserving the original 403 block reason.
9. Tracks active un-terminated `public_api` runtimes by `machine_key` so:
   - Legacy `cli` transport refuses with 0 requests while any `public_api` VM is active (PR #915 F4).
   - GPU + CPU lines recognize each other's active VMs via `machine_key` without storing raw IDs.
"""
from __future__ import annotations

from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timezone
import fcntl
import hashlib
import json
import os
from pathlib import Path
import re
import sys
from typing import Any, Callable, Iterable, Iterator, Mapping
import uuid
from zoneinfo import ZoneInfo

BOOT_ATTEMPTS_LEDGER_ENV = "R33_COLAB_BOOT_ATTEMPTS_LEDGER"
BOOT_ATTEMPTS_LEDGER_ALT_ENV = "COLAB_BOOT_LEDGER_PATH"
COLAB_CLI_ASSIGN_RETRIES_ENV = "COLAB_CLI_ASSIGN_RETRIES"
FORCED_COLAB_CLI_ASSIGN_RETRIES = "0"

DEFAULT_DAILY_BOOT_CAP = 8
HARD_DAILY_BOOT_CAP = 8
DEFAULT_BOOT_COOLDOWN_S = 1800.0
MIN_BOOT_COOLDOWN_S = 1800.0
MAX_ACTIVE_PER_CLASS = 1
CLOCK_SKEW_TOLERANCE_S = 5.0
TAIPEI_TZ = ZoneInfo("Asia/Taipei")

EVENT_BOOT_ATTEMPT = "boot_attempt"
EVENT_BOOT_RESULT = "boot_result"
EVENT_MACHINE_STOPPED = "machine_stopped"
EVENT_GLOBAL_BLOCK = "global_block"
EVENT_GLOBAL_BLOCK_CLEARED = "global_block_cleared"

VALID_LEDGER_EVENTS: frozenset[str] = frozenset({
    EVENT_BOOT_ATTEMPT,
    EVENT_BOOT_RESULT,
    EVENT_MACHINE_STOPPED,
    EVENT_GLOBAL_BLOCK,
    EVENT_GLOBAL_BLOCK_CLEARED,
})
VALID_TRANSPORTS: frozenset[str] = frozenset({"public_api", "cli"})
VALID_MACHINE_STOPPED_REASONS: frozenset[str] = frozenset({"stopped", "confirmed_absent"})

_OWNER_ONLY_MODE = 0o600
_MACHINE_KEY_RE = re.compile(r"^[0-9a-f]{16}$")

# Legacy `boot_result` outcomes that indicate a runtime definitely ended or never booted.
# New code MUST emit `EVENT_MACHINE_STOPPED` (`reason="stopped"` or `"confirmed_absent"`) instead.
TERMINAL_ABSENT_OUTCOMES: frozenset[str] = frozenset({
    "stopped",
    "deleted",
    "teardown_verified",
    "watchdog_deleted",
    "post_rejected",
    "failed_absent",
    "aborted_absent",
    "cancelled_absent",
    "confirmed_absent",
    "completed",
})

_CPU_ACCELERATOR_TOKENS: frozenset[str] = frozenset({
    "v6e1",
    "tpu_v6e1",
    "tpu-v6e1",
    "tpu",
    "cpu",
})

_BOX_DRAWING_RE = re.compile(r"[│─╭╮╰╯┌┐└┘├┤┬┴┼┃━╔╗╚╝║═]")
_WHITESPACE_RUN_RE = re.compile(r"\s+")

_ABUSE_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = (
    ("suspected_abusive_activity", re.compile(r"suspected\s+abusive\s+activity", re.IGNORECASE)),
    ("INELIGIBLE_RUNTIME_SPEC", re.compile(r"INELIGIBLE_RUNTIME_SPEC", re.IGNORECASE)),
    ("outcome_5", re.compile(r"""["']?outcome["']?\s*[:=]\s*5\b""", re.IGNORECASE)),
    (
        "colab_cli_forbidden",
        re.compile(
            r"(?i)(?:ColabRequestError\b.*?\bForbidden\b|Failed\s+to\s+issue\s+request\b.*?\bForbidden\b)"
        ),
    ),
    (
        "http_403",
        re.compile(
            r"(?i)(?:\bpublic_api_http_403\b|\bhttp(?:_|\s+error\s+|\s+)403\b|"
            r"\bstatus(?:_?code)?\s*[:=]\s*403\b|\b403\s+forbidden\b|\bforbidden\s*\(?403\)?)"
        ),
    ),
)

# Stdlib-only secret redaction for ledger reason/detail fields (tokens, GCP project IDs/numbers,
# account emails, and runtime/colab proxy URLs).
_LEDGER_REDACT_PATTERNS: tuple[tuple[re.Pattern[str], str], ...] = (
    (re.compile(r"(?i)(\b(?:bearer|basic)\s+)[^\s\"',;}\]]+"), r"\1<REDACTED>"),
    (re.compile(r"ya29\.[A-Za-z0-9._-]{8,}"), "<REDACTED_TOKEN>"),
    (
        re.compile(
            r"(?i)(\b(?:authorization|x-goog-user-project|x-colab-runtime-proxy-token|"
            r"x-goog-colab-token)\s*[:=]\s*['\"]?)[^'\"\r\n,;}\]]+"
        ),
        r"\1<REDACTED>",
    ),
    (
        re.compile(
            r"(?i)(['\"]?(?:access_token|refresh_token|client_secret|id_token|"
            r"runtime_proxy_token|proxy_token|token)['\"]?\s*[:=]\s*['\"]?)[^'\"\r\n,;}\]]+"
        ),
        r"\1<REDACTED>",
    ),
    (re.compile(r"(?i)(\bprojects?[ =/:]+)[A-Za-z0-9][A-Za-z0-9_-]{4,}"), r"\1<REDACTED>"),
    (
        re.compile(
            r"(?i)(['\"]?(?:project_?number|project_?id|quota_project(?:_id)?|project)['\"]?\s*[:=]\s*['\"]?)"
            r"[^\s'\",;}\]]+"
        ),
        r"\1<REDACTED>",
    ),
    (re.compile(r"\b[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}\b"), "<REDACTED_ACCOUNT>"),
    (
        re.compile(
            r"https?://[^\s'\"<>)\]}]*(?:googleusercontent\.com|colab\.research\.google\.com/tun|"
            r"colab\.dev|runtime[-.]?proxy|proxy\.colab|proxy\.)[^\s'\"<>)\]}]*"
        ),
        "<REDACTED_URL>",
    ),
    (re.compile(r"https?://[^\s'\"<>)\]}]*[?&](?:token|key|auth)=[^\s'\"<>)\]}]*"), "<REDACTED_URL>"),
)


def compute_machine_key(runtime_id: str) -> str:
    """Return canonical non-reversible `machine_key` (first 16 hex chars of sha256(runtime_id))."""
    cleaned = str(runtime_id or "").strip().removeprefix("runtimes/").strip()
    if not cleaned:
        raise ValueError("runtime_id_must_be_non_empty_for_machine_key")
    return hashlib.sha256(cleaned.encode("utf-8")).hexdigest()[:16]


def _resolve_machine_key(
    *,
    machine_key: str | None = None,
    runtime_id: str | None = None,
) -> str | None:
    mk = str(machine_key or "").strip().lower()
    if mk:
        if not _MACHINE_KEY_RE.match(mk):
            # If caller passed a raw runtime_id by mistake in machine_key, hash it safely.
            return compute_machine_key(mk)
        return mk
    rt = str(runtime_id or "").strip()
    if rt:
        return compute_machine_key(rt)
    return None


def classify_accelerator_class(accelerator: str | None) -> str:
    """Classify accelerator into `'cpu'` (`v6e1`/`CPU`/`TPU`) vs `'gpu'` (`L4`/`G4`/`A100`/etc.)."""
    norm = str(accelerator or "").strip().lower()
    if norm in _CPU_ACCELERATOR_TOKENS or "v6e1" in norm or norm.startswith("cpu") or norm.startswith("tpu"):
        return "cpu"
    return "gpu"


def redact_ledger_text(text: Any, *, extra_secrets: Iterable[str] = (), max_chars: int = 300) -> str:
    """Scrub tokens, GCP project IDs/numbers, emails, and runtime URLs before ledger writes."""
    out = str(text or "")
    secrets_clean = sorted(
        {str(s).strip() for s in extra_secrets if s and str(s).strip()},
        key=len,
        reverse=True,
    )
    for secret in secrets_clean:
        out = out.replace(secret, "<REDACTED>")
    for pat, repl in _LEDGER_REDACT_PATTERNS:
        out = pat.sub(repl, out)
    out = out.strip()
    if max_chars > 0 and len(out) > max_chars:
        return out[:max_chars]
    return out


class BootLedgerError(RuntimeError):
    """Base fail-closed error when the shared boot-attempt gate refuses a boot."""


class BootLedgerCorruptError(BootLedgerError):
    """Raised when `boot_attempts.jsonl` is missing, unreadable, corrupt, or has clock rollback > 5s."""


class BootDailyCapExceededError(BootLedgerError):
    """Raised when Taipei-day boot attempts have reached the daily cap (8/day)."""


class BootCooldownActiveError(BootLedgerError):
    """Raised when fewer than 1800s (30 min) have elapsed since the latest boot attempt."""


class BootClockRollbackError(BootLedgerCorruptError, BootCooldownActiveError):
    """Raised when wall clock is behind the ledger's latest timestamp by > 5.0s."""


class BootConcurrencyCapExceededError(BootLedgerError):
    """Raised when max 1 active GPU or max 1 active CPU cap is already occupied in the ledger (F3)."""


class BootApiVmActiveBlocksCliError(BootLedgerError):
    """Raised fail-closed when legacy CLI transport is attempted while a Public API VM is active (F4)."""


class BootAbuseBlockedError(BootLedgerError):
    """Raised on 403 / `outcome: 5` / `suspected abusive activity` / `INELIGIBLE_RUNTIME_SPEC`."""

    is_boot_abuse_block: bool = True

    def __init__(self, message: str, *, abuse_signal: str | None = None) -> None:
        super().__init__(message)
        self.abuse_signal = abuse_signal


class BootBlockNotRecordedError(BootAbuseBlockedError):
    """Raised when a 403/abuse block occurred AND writing `global_block` to the ledger failed."""

    def __init__(
        self,
        message: str,
        *,
        abuse_signal: str | None = None,
        original_reason: str = "",
        write_error: str = "",
    ) -> None:
        super().__init__(message, abuse_signal=abuse_signal)
        self.original_reason = original_reason
        self.write_error = write_error


# Backwards-friendly aliases for callers across both repos.
BootGuardError = BootLedgerError
BootQuotaExceededError = BootDailyCapExceededError
BootCooldownError = BootCooldownActiveError
ColabAccountBlockedError = BootAbuseBlockedError


@dataclass(frozen=True)
class ReservedBootAttempt:
    """Handle returned by `reserve_boot_attempt` before issuing `POST` or `colab new`."""

    attempt_id: str
    ledger_path: Path
    ts_utc: str
    taipei_date: str
    card_id: str
    accelerator: str
    transport: str
    attempts_today_including_this: int
    machine_key: str | None = None
    runtime_id: str | None = None
    run_key: str = ""
    session_name: str = ""

    # Compatibility properties for PR #915 callers
    @property
    def timestamp_utc(self) -> str:
        return self.ts_utc

    @property
    def card(self) -> str:
        return self.card_id

    @property
    def machine_type(self) -> str:
        return self.accelerator

    @property
    def backend(self) -> str:
        return self.transport


@dataclass(frozen=True)
class BootLedgerSnapshot:
    """Validated summary of `boot_attempts.jsonl` for a given `now_utc`."""

    ledger_path: Path
    taipei_date: str
    attempts_today: int
    total_attempts: int
    last_attempt_utc: datetime | None
    unresolved_block: dict[str, Any] | None
    last_event_utc: datetime | None = None
    seen_attempt_ids: frozenset[str] = frozenset()
    active_public_api_runtimes: tuple[dict[str, Any], ...] = ()

    @property
    def active_public_api_machine_keys(self) -> frozenset[str]:
        return frozenset(
            str(item.get("machine_key") or "").strip().lower()
            for item in self.active_public_api_runtimes
            if str(item.get("machine_key") or "").strip()
        )

    @property
    def active_public_api_runtime_ids(self) -> frozenset[str]:
        """Legacy helper: returns raw runtime_ids if any legacy rows have them, else machine_keys."""
        raw_ids = frozenset(
            str(item.get("runtime_id") or "").strip()
            for item in self.active_public_api_runtimes
            if str(item.get("runtime_id") or "").strip()
        )
        return raw_ids | self.active_public_api_machine_keys


def boot_ledger_lock_path(ledger_path: Path | str) -> Path:
    """Return canonical SPEC lock file path: `<ledger_path>.lock` (SPEC.md:540, NOT dot-prefixed)."""
    p = Path(ledger_path)
    return p.parent / f"{p.name}.lock"


# Alias retained for existing callers.
ledger_lock_path = boot_ledger_lock_path


def default_shared_boot_ledger_path() -> Path:
    """Resolve `colab-mining/work/boot_attempts.jsonl` cleanly from either repo without hardcoded home paths."""
    here = Path(__file__).resolve()
    for parent in here.parents:
        if parent.name == "colab-mining" and (parent / "work").is_dir():
            return parent / "work" / "boot_attempts.jsonl"
        candidate = parent / "colab-mining" / "work"
        if candidate.is_dir():
            return candidate / "boot_attempts.jsonl"
    if len(here.parents) > 4:
        p4 = here.parents[4]
        if p4.name == "colab-mining":
            return p4 / "work" / "boot_attempts.jsonl"
        return p4 / "colab-mining" / "work" / "boot_attempts.jsonl"
    return here.parent / "boot_attempts.jsonl"


def resolve_boot_attempts_ledger_path(
    explicit_path: Path | str | None = None,
    *,
    env: Mapping[str, str] | None = None,
) -> Path:
    """Resolve active boot-attempts ledger path (explicit -> env -> shared colab-mining default)."""
    if explicit_path is not None and str(explicit_path).strip():
        return Path(explicit_path)
    src_env = os.environ if env is None else env
    for key in (BOOT_ATTEMPTS_LEDGER_ENV, BOOT_ATTEMPTS_LEDGER_ALT_ENV):
        raw_env = str(src_env.get(key) or "").strip()
        if raw_env:
            return Path(raw_env)
    return default_shared_boot_ledger_path()


def normalize_transport(transport: str) -> str:
    norm = str(transport or "").strip().lower()
    if norm not in VALID_TRANSPORTS:
        raise ValueError(f"invalid_boot_transport:{transport!r}:allowed={sorted(VALID_TRANSPORTS)}")
    return norm


def _normalize_text_for_abuse_match(text: str) -> str:
    """Strip rich/box-drawing borders and collapse multiline wrapping before regex matching."""
    cleaned = _BOX_DRAWING_RE.sub(" ", text)
    return _WHITESPACE_RUN_RE.sub(" ", cleaned).strip()


def detect_boot_abuse_signal(exc_or_text: Any) -> str | None:
    """Detect HTTP 403, CLI multiline Forbidden, `outcome: 5`, abusive activity, or INELIGIBLE_RUNTIME_SPEC."""
    if exc_or_text is None:
        return None
    if isinstance(exc_or_text, BootAbuseBlockedError):
        return exc_or_text.abuse_signal or "blocked"
    if isinstance(exc_or_text, BaseException):
        code = getattr(exc_or_text, "status_code", None)
        if isinstance(code, int) and code == 403:
            return "http_403"
        parts: list[str] = [str(exc_or_text)]
        for attr in ("error_code", "error_reason", "response_excerpt", "reason", "stdout", "stderr"):
            val = getattr(exc_or_text, attr, None)
            if val:
                parts.append(str(val))
        reasons = getattr(exc_or_text, "error_reasons", None)
        if isinstance(reasons, (list, tuple)):
            parts.extend(str(r) for r in reasons if r)
        raw_text = "\n".join(parts)
    else:
        raw_text = str(exc_or_text)

    normalized = _normalize_text_for_abuse_match(raw_text)
    for signal_name, pattern in _ABUSE_PATTERNS:
        if pattern.search(normalized):
            return signal_name
    return None


def _parse_record_ts_utc(record: Mapping[str, Any], *, line_no: int, path: Path) -> datetime:
    """Strictly parse SPEC `ts_utc` (ISO 8601 with explicit timezone; naive or missing fails closed)."""
    raw_ts = record.get("ts_utc")
    if raw_ts is None or (isinstance(raw_ts, str) and not raw_ts.strip()):
        raise BootLedgerCorruptError(f"boot_ledger_missing_ts_utc:{path}:line={line_no}")
    if not isinstance(raw_ts, str):
        raise BootLedgerCorruptError(
            f"boot_ledger_invalid_ts_utc_type:{path}:line={line_no}:{type(raw_ts).__name__}"
        )
    text = raw_ts.strip()
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    try:
        dt = datetime.fromisoformat(text)
    except ValueError as exc:
        raise BootLedgerCorruptError(
            f"boot_ledger_invalid_ts_utc:{path}:line={line_no}:{exc}"
        ) from exc
    if dt.tzinfo is None:
        raise BootLedgerCorruptError(
            f"boot_ledger_naive_ts_utc:{path}:line={line_no}:tz_required"
        )
    return dt.astimezone(timezone.utc)


def _parse_and_summarize_locked(
    ledger_path: Path,
    *,
    now_utc: datetime,
    clock_skew_tolerance_s: float = CLOCK_SKEW_TOLERANCE_S,
) -> BootLedgerSnapshot:
    now_dt = now_utc.astimezone(timezone.utc)
    today_tw = now_dt.astimezone(TAIPEI_TZ).date().isoformat()
    tol_s = max(0.0, float(clock_skew_tolerance_s))

    if not ledger_path.parent.is_dir():
        raise BootLedgerCorruptError(f"boot_ledger_parent_dir_missing:{ledger_path.parent}")
    if not ledger_path.exists():
        # SPEC.md:541: Missing file -> FAIL CLOSED (NEVER auto-create!).
        raise BootLedgerCorruptError(f"boot_ledger_missing:{ledger_path}")
    if not ledger_path.is_file():
        raise BootLedgerCorruptError(f"boot_ledger_not_regular_file:{ledger_path}")

    try:
        raw_bytes = ledger_path.read_bytes()
    except Exception as exc:
        raise BootLedgerCorruptError(
            f"boot_ledger_unreadable:{ledger_path}:{type(exc).__name__}:{exc}"
        ) from exc

    # SPEC.md:541: Trailing incomplete line (missing trailing `\n`) -> FAIL CLOSED!
    if raw_bytes and not raw_bytes.endswith(b"\n"):
        raise BootLedgerCorruptError(
            f"boot_ledger_incomplete_last_line:trailing_line_missing_newline:{ledger_path}"
        )

    try:
        text = raw_bytes.decode("utf-8")
    except Exception as exc:
        raise BootLedgerCorruptError(
            f"boot_ledger_invalid_utf8:{ledger_path}:{type(exc).__name__}:{exc}"
        ) from exc

    boot_attempt_ts: dict[str, datetime] = {}
    active_api_by_aid: dict[str, dict[str, Any]] = {}
    unresolved_block: dict[str, Any] | None = None
    max_seen_ts_utc: datetime | None = None

    for line_no, raw_line in enumerate(text.splitlines(), start=1):
        line = raw_line.strip()
        if not line:
            continue
        try:
            obj = json.loads(line)
        except json.JSONDecodeError as exc:
            raise BootLedgerCorruptError(
                f"boot_ledger_corrupt_json:{ledger_path}:line={line_no}:{exc.msg}"
            ) from exc
        if not isinstance(obj, Mapping):
            raise BootLedgerCorruptError(
                f"boot_ledger_non_object_record:{ledger_path}:line={line_no}"
            )

        event_kind = str(obj.get("event") or "").strip()
        if event_kind not in VALID_LEDGER_EVENTS:
            raise BootLedgerCorruptError(
                f"boot_ledger_unknown_event:{ledger_path}:line={line_no}:event={event_kind!r}"
            )

        ts_utc = _parse_record_ts_utc(obj, line_no=line_no, path=ledger_path)

        # F3: Tolerate <= 5.0s clock skew; reject > 5.0s rollback (line-to-line OR ahead of now_utc).
        if max_seen_ts_utc is not None and ts_utc < max_seen_ts_utc:
            back_s = (max_seen_ts_utc - ts_utc).total_seconds()
            if back_s > tol_s:
                raise BootLedgerCorruptError(
                    f"boot_ledger_backward_timestamp:clock_rollback_in_file:{ledger_path}:line={line_no}:"
                    f"back_s={back_s:.3f}:ts={ts_utc.isoformat()}<prev={max_seen_ts_utc.isoformat()}"
                )
        if ts_utc > now_dt:
            ahead_s = (ts_utc - now_dt).total_seconds()
            if ahead_s > tol_s:
                raise BootClockRollbackError(
                    f"boot_ledger_clock_backward:clock_rollback_future_ts:{ledger_path}:line={line_no}:"
                    f"ahead_s={ahead_s:.3f}:ts={ts_utc.isoformat()}>now={now_dt.isoformat()}"
                )
        if max_seen_ts_utc is None or ts_utc > max_seen_ts_utc:
            max_seen_ts_utc = ts_utc

        aid = str(obj.get("attempt_id") or "").strip()
        transport = str(obj.get("transport") or "").strip().lower()
        raw_rt_id = str(obj.get("runtime_id") or "").strip()
        mkey = _resolve_machine_key(
            machine_key=(str(obj.get("machine_key") or "").strip() or None),
            runtime_id=(raw_rt_id or None),
        )
        accel = str(obj.get("accelerator") or "").strip()
        vm_class = classify_accelerator_class(accel)

        if event_kind == EVENT_BOOT_ATTEMPT:
            if not aid:
                raise BootLedgerCorruptError(
                    f"boot_ledger_missing_attempt_id:{ledger_path}:line={line_no}"
                )
            if aid in boot_attempt_ts:
                raise BootLedgerCorruptError(
                    f"boot_ledger_duplicate_attempt_id:{ledger_path}:line={line_no}:attempt_id={aid}"
                )
            boot_attempt_ts[aid] = ts_utc
            if transport == "public_api":
                active_api_by_aid[aid] = {
                    "attempt_id": aid,
                    "machine_key": mkey,
                    "runtime_id": raw_rt_id or None,
                    "ts_utc": ts_utc.isoformat(),
                    "card_id": str(obj.get("card_id") or ""),
                    "accelerator": accel,
                    "vm_class": vm_class,
                    "transport": "public_api",
                }
            continue

        if event_kind == EVENT_BOOT_RESULT:
            outcome = str(obj.get("outcome") or "").strip().lower()
            if outcome in TERMINAL_ABSENT_OUTCOMES:
                if aid and aid in active_api_by_aid:
                    active_api_by_aid.pop(aid, None)
                if mkey:
                    for k in [
                        k for k, v in active_api_by_aid.items() if v.get("machine_key") == mkey
                    ]:
                        active_api_by_aid.pop(k, None)
                if raw_rt_id:
                    for k in [
                        k for k, v in active_api_by_aid.items() if v.get("runtime_id") == raw_rt_id
                    ]:
                        active_api_by_aid.pop(k, None)
            elif transport == "public_api" or aid in active_api_by_aid:
                if aid and aid in active_api_by_aid:
                    if mkey:
                        active_api_by_aid[aid]["machine_key"] = mkey
                    if raw_rt_id:
                        active_api_by_aid[aid]["runtime_id"] = raw_rt_id
                    if outcome:
                        active_api_by_aid[aid]["last_outcome"] = outcome
                elif transport == "public_api" and mkey:
                    key = aid or f"mk:{mkey}"
                    active_api_by_aid[key] = {
                        "attempt_id": aid or None,
                        "machine_key": mkey,
                        "runtime_id": raw_rt_id or None,
                        "ts_utc": ts_utc.isoformat(),
                        "card_id": str(obj.get("card_id") or ""),
                        "accelerator": accel,
                        "vm_class": vm_class,
                        "transport": "public_api",
                        "last_outcome": outcome,
                    }
            # Note: boot_result NEVER counts toward the 8/day cap or 30m cooldown.
            continue

        if event_kind == EVENT_MACHINE_STOPPED:
            reason = str(obj.get("reason") or "").strip().lower()
            if reason not in VALID_MACHINE_STOPPED_REASONS:
                raise BootLedgerCorruptError(
                    f"boot_ledger_invalid_machine_stopped_reason:{ledger_path}:line={line_no}:reason={reason!r}"
                )
            if aid and aid in active_api_by_aid:
                active_api_by_aid.pop(aid, None)
            if mkey:
                for k in [
                    k for k, v in active_api_by_aid.items() if v.get("machine_key") == mkey
                ]:
                    active_api_by_aid.pop(k, None)
            if raw_rt_id:
                for k in [
                    k for k, v in active_api_by_aid.items() if v.get("runtime_id") == raw_rt_id
                ]:
                    active_api_by_aid.pop(k, None)
            continue

        if event_kind == EVENT_GLOBAL_BLOCK:
            raw_reason = str(obj.get("reason") or "")
            sig = (
                str(obj.get("abuse_signal") or "").strip()
                or detect_boot_abuse_signal(raw_reason)
                or "blocked"
            )
            unresolved_block = {
                "ts_utc": ts_utc.isoformat(),
                "abuse_signal": sig,
                "reason": redact_ledger_text(raw_reason, max_chars=240),
                "card_id": str(obj.get("card_id") or ""),
                "accelerator": accel,
                "transport": transport,
                "attempt_id": aid or None,
            }
            continue

        if event_kind == EVENT_GLOBAL_BLOCK_CLEARED:
            # SPEC.md:549: ONLY unblocks if non-empty `approval_text` is present!
            approval = obj.get("approval_text")
            if isinstance(approval, str) and approval.strip():
                unresolved_block = None
            continue

    attempts_today = sum(
        1 for dt in boot_attempt_ts.values() if dt.astimezone(TAIPEI_TZ).date().isoformat() == today_tw
    )
    last_attempt_utc = max(boot_attempt_ts.values()) if boot_attempt_ts else None
    return BootLedgerSnapshot(
        ledger_path=ledger_path,
        taipei_date=today_tw,
        attempts_today=attempts_today,
        total_attempts=len(boot_attempt_ts),
        last_attempt_utc=last_attempt_utc,
        last_event_utc=max_seen_ts_utc,
        unresolved_block=unresolved_block,
        seen_attempt_ids=frozenset(boot_attempt_ts.keys()),
        active_public_api_runtimes=tuple(active_api_by_aid.values()),
    )


def _clamp_write_ts_locked(
    ledger_path: Path,
    now_dt: datetime,
    *,
    last_event_utc: datetime | None,
    clock_skew_tolerance_s: float = CLOCK_SKEW_TOLERANCE_S,
) -> datetime:
    """F3: Clamp backward clock skew <= 5.0s to previous line's ts; reject > 5.0s fail-closed."""
    if last_event_utc is not None and now_dt < last_event_utc:
        back_s = (last_event_utc - now_dt).total_seconds()
        if back_s <= max(0.0, float(clock_skew_tolerance_s)):
            return last_event_utc
        raise BootLedgerCorruptError(
            f"boot_ledger_backward_timestamp:clock_rollback_on_write:{ledger_path}:"
            f"back_s={back_s:.3f}:now={now_dt.isoformat()}<prev={last_event_utc.isoformat()}"
        )
    return now_dt


def _last_event_ts_locked_best_effort(ledger_path: Path) -> datetime | None:
    """Read the last valid timestamp from an existing ledger under lock (for clamping non-reservation appends)."""
    if not ledger_path.is_file():
        return None
    raw_bytes = ledger_path.read_bytes()
    if not raw_bytes:
        return None
    if not raw_bytes.endswith(b"\n"):
        raise BootLedgerCorruptError(
            f"boot_ledger_incomplete_last_line:trailing_line_missing_newline:{ledger_path}"
        )
    text = raw_bytes.decode("utf-8")
    max_ts: datetime | None = None
    for line_no, raw_line in enumerate(text.splitlines(), start=1):
        line = raw_line.strip()
        if not line:
            continue
        obj = json.loads(line)
        if not isinstance(obj, Mapping):
            continue
        ts = _parse_record_ts_utc(obj, line_no=line_no, path=ledger_path)
        if max_ts is None or ts > max_ts:
            max_ts = ts
    return max_ts


@contextmanager
def _exclusive_boot_ledger_lock(ledger_path: Path) -> Iterator[None]:
    if not ledger_path.parent.is_dir():
        raise BootLedgerCorruptError(f"boot_ledger_parent_dir_missing:{ledger_path.parent}")
    lpath = boot_ledger_lock_path(ledger_path)
    try:
        lock_fd = os.open(str(lpath), os.O_CREAT | os.O_RDWR, _OWNER_ONLY_MODE)
    except Exception as exc:
        raise BootLedgerCorruptError(
            f"boot_ledger_lock_unwritable:{lpath}:{type(exc).__name__}:{exc}"
        ) from exc
    try:
        fcntl.flock(lock_fd, fcntl.LOCK_EX)
        yield
    finally:
        try:
            fcntl.flock(lock_fd, fcntl.LOCK_UN)
        finally:
            os.close(lock_fd)


def _append_jsonl_locked(ledger_path: Path, record: Mapping[str, Any]) -> None:
    """Append ONE JSON line + fsync to an existing regular ledger file (NEVER auto-creates!)."""
    if not ledger_path.exists():
        raise BootLedgerCorruptError(f"boot_ledger_missing:{ledger_path}")
    if not ledger_path.is_file():
        raise BootLedgerCorruptError(f"boot_ledger_not_regular_file:{ledger_path}")
    line = json.dumps(dict(record), sort_keys=True, ensure_ascii=False) + "\n"
    try:
        fd = os.open(str(ledger_path), os.O_WRONLY | os.O_APPEND)
    except Exception as exc:
        raise BootLedgerCorruptError(
            f"boot_ledger_unwritable:{ledger_path}:{type(exc).__name__}:{exc}"
        ) from exc
    try:
        with os.fdopen(fd, "a", encoding="utf-8") as fh:
            fh.write(line)
            fh.flush()
            os.fsync(fh.fileno())
    except Exception as exc:
        raise BootLedgerCorruptError(
            f"boot_ledger_write_failed:{ledger_path}:{type(exc).__name__}:{exc}"
        ) from exc


def _validate_boot_allowed(
    snap: BootLedgerSnapshot,
    *,
    now_utc: datetime,
    transport: str = "public_api",
    accelerator: str | None = None,
    daily_cap: int = DEFAULT_DAILY_BOOT_CAP,
    cooldown_s: float = DEFAULT_BOOT_COOLDOWN_S,
) -> None:
    eff_cap = int(daily_cap)
    if eff_cap <= 0 or eff_cap > HARD_DAILY_BOOT_CAP:
        raise ValueError(f"invalid_boot_daily_cap:{daily_cap!r}:must_be_in_(0,{HARD_DAILY_BOOT_CAP}]")
    eff_cooldown = float(cooldown_s)
    if eff_cooldown < MIN_BOOT_COOLDOWN_S:
        raise ValueError(
            f"invalid_boot_cooldown_s:{cooldown_s!r}:must_be_ge_{MIN_BOOT_COOLDOWN_S}"
        )
    norm_transport = normalize_transport(transport)

    if snap.unresolved_block is not None:
        sig = str(snap.unresolved_block.get("abuse_signal") or "blocked")
        ts = str(snap.unresolved_block.get("ts_utc") or "")
        raise BootAbuseBlockedError(
            f"BLOCKED:boot_ledger_unresolved_global_block:signal={sig}:at={ts}"
            f":ledger={snap.ledger_path}:wait_for_wei",
            abuse_signal=sig,
        )

    # SPEC.md:554 / PR #915 F4: Legacy CLI transport MUST NOT send any request while an API VM is active.
    if norm_transport == "cli" and snap.active_public_api_runtimes:
        active_keys = sorted(snap.active_public_api_machine_keys) or [
            str(r.get("attempt_id") or "unknown") for r in snap.active_public_api_runtimes
        ]
        raise BootApiVmActiveBlocksCliError(
            f"cli_blocked_while_public_api_vm_active:active_machine_keys={active_keys}"
            f":ledger={snap.ledger_path}"
        )

    if snap.attempts_today >= eff_cap:
        raise BootDailyCapExceededError(
            f"boot_daily_cap_exceeded:taipei_date={snap.taipei_date}"
            f":attempts_today={snap.attempts_today}:cap={eff_cap}:ledger={snap.ledger_path}"
        )

    if snap.last_attempt_utc is not None:
        now_dt = now_utc.astimezone(timezone.utc)
        elapsed_s = (now_dt - snap.last_attempt_utc).total_seconds()
        if elapsed_s < eff_cooldown:
            remaining_s = max(0.0, eff_cooldown - elapsed_s)
            raise BootCooldownActiveError(
                f"boot_global_cooldown_active:elapsed_s={round(elapsed_s, 1)}"
                f":required_s={eff_cooldown}:remaining_s={round(remaining_s, 1)}"
                f":last_attempt_utc={snap.last_attempt_utc.isoformat()}:ledger={snap.ledger_path}"
            )

    # F3: Max 1 active GPU and max 1 active CPU simultaneously (checked inside same exclusive lock).
    if norm_transport == "public_api" and accelerator is not None and str(accelerator).strip():
        req_class = classify_accelerator_class(accelerator)
        active_same_class = [
            item
            for item in snap.active_public_api_runtimes
            if str(item.get("vm_class") or classify_accelerator_class(item.get("accelerator"))) == req_class
        ]
        if len(active_same_class) >= MAX_ACTIVE_PER_CLASS:
            active_keys = [
                str(item.get("machine_key") or item.get("attempt_id") or "unknown")
                for item in active_same_class
            ]
            raise BootConcurrencyCapExceededError(
                f"boot_concurrency_cap_exceeded:class={req_class}:max_active={MAX_ACTIVE_PER_CLASS}:"
                f"active_count={len(active_same_class)}:active_machine_keys={active_keys}"
                f":ledger={snap.ledger_path}"
            )


def _resolve_now_in_lock(
    now_utc: datetime | None,
    now_fn: Callable[[], datetime] | None = None,
) -> datetime:
    if now_utc is not None:
        return now_utc.astimezone(timezone.utc)
    if now_fn is not None:
        return now_fn().astimezone(timezone.utc)
    return datetime.now(timezone.utc)


def read_boot_ledger_snapshot(
    ledger_path: Path | str,
    *,
    now_utc: datetime | None = None,
    now_fn: Callable[[], datetime] | None = None,
) -> BootLedgerSnapshot:
    """Read and strictly validate the shared boot ledger under exclusive `flock` (0 writes)."""
    p = Path(ledger_path)
    with _exclusive_boot_ledger_lock(p):
        eff_now = _resolve_now_in_lock(now_utc, now_fn)
        return _parse_and_summarize_locked(p, now_utc=eff_now)


def get_active_public_api_machine_keys(
    ledger_path: Path | str,
    *,
    now_utc: datetime | None = None,
    now_fn: Callable[[], datetime] | None = None,
) -> frozenset[str]:
    """Return active (un-terminated) Public API `machine_key`s from the shared ledger (F3)."""
    snap = read_boot_ledger_snapshot(ledger_path, now_utc=now_utc, now_fn=now_fn)
    return snap.active_public_api_machine_keys


def get_active_public_api_runtime_ids(
    ledger_path: Path | str,
    *,
    now_utc: datetime | None = None,
    now_fn: Callable[[], datetime] | None = None,
) -> frozenset[str]:
    """Backwards-compat alias returning active `machine_key`s (and any legacy raw runtime_ids)."""
    snap = read_boot_ledger_snapshot(ledger_path, now_utc=now_utc, now_fn=now_fn)
    return snap.active_public_api_runtime_ids


def assert_no_active_public_api_runtime_for_cli(
    ledger_path: Path | str,
    *,
    now_utc: datetime | None = None,
    now_fn: Callable[[], datetime] | None = None,
) -> BootLedgerSnapshot:
    """PR #915 F4 / SPEC.md:554 / F3: Refuse legacy CLI calls (0 requests) if any Public API VM is active."""
    snap = read_boot_ledger_snapshot(ledger_path, now_utc=now_utc, now_fn=now_fn)
    if snap.active_public_api_runtimes:
        active_keys = sorted(snap.active_public_api_machine_keys) or [
            str(r.get("attempt_id") or "unknown") for r in snap.active_public_api_runtimes
        ]
        raise BootApiVmActiveBlocksCliError(
            f"cli_blocked_while_public_api_vm_active:active_machine_keys={active_keys}"
            f":ledger={snap.ledger_path}"
        )
    return snap


def check_boot_allowed(
    ledger_path: Path | str,
    *,
    now_utc: datetime | None = None,
    now_fn: Callable[[], datetime] | None = None,
    transport: str = "public_api",
    accelerator: str | None = None,
    daily_cap: int = DEFAULT_DAILY_BOOT_CAP,
    cooldown_s: float = DEFAULT_BOOT_COOLDOWN_S,
) -> BootLedgerSnapshot:
    """Fail-closed preflight read-only check under exclusive `flock` (0 writes)."""
    p = Path(ledger_path)
    with _exclusive_boot_ledger_lock(p):
        eff_now = _resolve_now_in_lock(now_utc, now_fn)
        snap = _parse_and_summarize_locked(p, now_utc=eff_now)
        _validate_boot_allowed(
            snap,
            now_utc=eff_now,
            transport=transport,
            accelerator=accelerator,
            daily_cap=daily_cap,
            cooldown_s=cooldown_s,
        )
        return snap


def reserve_boot_attempt(
    ledger_path: Path | str,
    *,
    now_utc: datetime | None = None,
    now_fn: Callable[[], datetime] | None = None,
    card: str = "",
    card_id: str | None = None,
    run_key: str = "",
    machine_type: str = "",
    accelerator: str | None = None,
    backend: str = "",
    transport: str | None = None,
    runtime_id: str | None = None,
    machine_key: str | None = None,
    session_name: str = "",
    daily_cap: int = DEFAULT_DAILY_BOOT_CAP,
    cooldown_s: float = DEFAULT_BOOT_COOLDOWN_S,
    attempt_id: str | None = None,
) -> ReservedBootAttempt:
    """Atomically verify ALL SPEC & F3 rules under `fcntl.flock` and append `boot_attempt` + `fsync` BEFORE boot.

    Timestamp is ALWAYS acquired AFTER acquiring the exclusive lock; backward skew <= 5.0s is
    clamped to the previous line's timestamp, and > 5.0s fails closed. Raw `runtime_id` is NEVER
    written to the ledger (only non-reversible 16-hex `machine_key`).
    """
    p = Path(ledger_path)
    eff_card = str(card_id if card_id is not None else card).strip()
    eff_accel = str(accelerator if accelerator is not None else (machine_type or "L4")).strip()
    eff_transport = normalize_transport(transport if transport is not None else (backend or "public_api"))
    aid = str(attempt_id or uuid.uuid4()).strip()
    if not aid:
        raise ValueError("attempt_id_must_be_non_empty")
    rt_clean = str(runtime_id or "").strip() or None
    eff_mkey = _resolve_machine_key(machine_key=machine_key, runtime_id=rt_clean)

    with _exclusive_boot_ledger_lock(p):
        raw_now = _resolve_now_in_lock(now_utc, now_fn)
        snap = _parse_and_summarize_locked(p, now_utc=raw_now)
        write_dt = _clamp_write_ts_locked(p, raw_now, last_event_utc=snap.last_event_utc)
        ts_iso = write_dt.isoformat()
        today_tw = write_dt.astimezone(TAIPEI_TZ).date().isoformat()

        if aid in snap.seen_attempt_ids:
            raise BootLedgerCorruptError(
                f"boot_ledger_duplicate_attempt_id:{p}:attempt_id={aid}"
            )
        _validate_boot_allowed(
            snap,
            now_utc=write_dt,
            transport=eff_transport,
            accelerator=eff_accel,
            daily_cap=daily_cap,
            cooldown_s=cooldown_s,
        )

        record: dict[str, Any] = {
            "event": EVENT_BOOT_ATTEMPT,
            "ts_utc": ts_iso,
            "card_id": eff_card,
            "accelerator": eff_accel,
            "transport": eff_transport,
            "attempt_id": aid,
        }
        if eff_mkey is not None:
            record["machine_key"] = eff_mkey
        if run_key:
            record["run_key"] = str(run_key)
        if session_name:
            record["session_name"] = str(session_name)

        _append_jsonl_locked(p, record)
        return ReservedBootAttempt(
            attempt_id=aid,
            ledger_path=p,
            ts_utc=ts_iso,
            taipei_date=today_tw,
            card_id=eff_card,
            accelerator=eff_accel,
            transport=eff_transport,
            attempts_today_including_this=snap.attempts_today + 1,
            machine_key=eff_mkey,
            runtime_id=rt_clean,
            run_key=str(run_key or ""),
            session_name=str(session_name or ""),
        )


def record_boot_attempt_outcome(
    reserved: ReservedBootAttempt,
    *,
    now_utc: datetime | None = None,
    now_fn: Callable[[], datetime] | None = None,
    outcome: str | None = None,
    status: str = "",
    result: str = "",
    runtime_id: str | None = None,
    machine_key: str | None = None,
    blocked: bool = False,
    abuse_signal: str | None = None,
    extra_secrets: Iterable[str] = (),
) -> None:
    """Append a `boot_result` line for an already-reserved `attempt_id` (NEVER double-counted, NO raw runtime_id)."""
    eff_outcome = str(outcome or status or "completed").strip()
    eff_rt = str(runtime_id or reserved.runtime_id or "").strip() or None
    eff_mkey = _resolve_machine_key(
        machine_key=(machine_key or reserved.machine_key),
        runtime_id=eff_rt,
    )
    eff_extra = tuple(extra_secrets) + ((eff_rt,) if eff_rt else ())
    scrubbed_detail = redact_ledger_text(result, extra_secrets=eff_extra, max_chars=300)
    # Never leave `endpoint=<...>` in ledger detail (F3).
    if scrubbed_detail.startswith("endpoint=") or scrubbed_detail == "<REDACTED>":
        scrubbed_detail = ""
    inferred_sig = abuse_signal or detect_boot_abuse_signal(result)
    eff_blocked = bool(blocked or inferred_sig)

    with _exclusive_boot_ledger_lock(reserved.ledger_path):
        raw_now = _resolve_now_in_lock(now_utc, now_fn)
        last_ts = _last_event_ts_locked_best_effort(reserved.ledger_path)
        write_dt = _clamp_write_ts_locked(reserved.ledger_path, raw_now, last_event_utc=last_ts)
        record: dict[str, Any] = {
            "event": EVENT_BOOT_RESULT,
            "ts_utc": write_dt.isoformat(),
            "card_id": reserved.card_id,
            "accelerator": reserved.accelerator,
            "transport": reserved.transport,
            "attempt_id": reserved.attempt_id,
            "outcome": eff_outcome,
        }
        if eff_mkey is not None:
            record["machine_key"] = eff_mkey
        if scrubbed_detail:
            record["detail"] = scrubbed_detail
        if reserved.run_key:
            record["run_key"] = reserved.run_key
        _append_jsonl_locked(reserved.ledger_path, record)

    if eff_blocked:
        record_boot_abuse_block(
            reserved.ledger_path,
            now_utc=now_utc,
            now_fn=now_fn,
            card_id=reserved.card_id,
            accelerator=reserved.accelerator,
            transport=reserved.transport,
            attempt_id=reserved.attempt_id,
            abuse_signal=str(inferred_sig or "blocked"),
            reason=scrubbed_detail or str(inferred_sig or "blocked"),
            extra_secrets=eff_extra,
        )


def record_machine_stopped(
    ledger_path: Path | str,
    *,
    attempt_id: str,
    runtime_id: str | None = None,
    machine_key: str | None = None,
    reason: str = "stopped",
    card_id: str = "",
    accelerator: str = "L4",
    transport: str = "public_api",
    now_utc: datetime | None = None,
    now_fn: Callable[[], datetime] | None = None,
) -> dict[str, Any]:
    """F3: Append canonical `machine_stopped` event (`reason`: `'stopped'` or `'confirmed_absent'`).

    Never writes raw `runtime_id`; carries `machine_key` (first 16 hex chars of sha256(runtime_id)).
    """
    p = Path(ledger_path)
    norm_transport = normalize_transport(transport)
    eff_reason = str(reason or "stopped").strip().lower()
    if eff_reason not in VALID_MACHINE_STOPPED_REASONS:
        raise ValueError(
            f"invalid_machine_stopped_reason:{reason!r}:allowed={sorted(VALID_MACHINE_STOPPED_REASONS)}"
        )
    eff_mkey = _resolve_machine_key(machine_key=machine_key, runtime_id=runtime_id)
    with _exclusive_boot_ledger_lock(p):
        raw_now = _resolve_now_in_lock(now_utc, now_fn)
        last_ts = _last_event_ts_locked_best_effort(p)
        write_dt = _clamp_write_ts_locked(p, raw_now, last_event_utc=last_ts)
        record: dict[str, Any] = {
            "event": EVENT_MACHINE_STOPPED,
            "ts_utc": write_dt.isoformat(),
            "card_id": str(card_id or ""),
            "accelerator": str(accelerator or ""),
            "transport": norm_transport,
            "attempt_id": str(attempt_id or "").strip(),
            "reason": eff_reason,
        }
        if eff_mkey is not None:
            record["machine_key"] = eff_mkey
        _append_jsonl_locked(p, record)
        return record


def record_boot_runtime_ended(
    ledger_path: Path | str,
    *,
    attempt_id: str,
    runtime_id: str | None = None,
    machine_key: str | None = None,
    outcome: str = "stopped",
    reason: str | None = None,
    card_id: str = "",
    accelerator: str = "L4",
    transport: str = "public_api",
    detail: str = "",
    now_utc: datetime | None = None,
    now_fn: Callable[[], datetime] | None = None,
    extra_secrets: Iterable[str] = (),
) -> dict[str, Any]:
    """F3 compatibility wrapper: emits `machine_stopped` (`stopped` or `confirmed_absent`), NEVER a second `boot_result`."""
    _ = detail, extra_secrets
    if reason is not None and str(reason).strip():
        eff_reason = str(reason).strip().lower()
    else:
        norm_out = str(outcome or "stopped").strip().lower()
        if norm_out in ("post_rejected", "failed_absent", "aborted_absent", "cancelled_absent", "confirmed_absent"):
            eff_reason = "confirmed_absent"
        elif norm_out in ("stopped", "deleted", "teardown_verified", "watchdog_deleted"):
            eff_reason = "stopped"
        else:
            raise ValueError(
                f"invalid_terminal_outcome:{outcome!r}:must_map_to_{sorted(VALID_MACHINE_STOPPED_REASONS)}"
            )
    return record_machine_stopped(
        ledger_path,
        attempt_id=attempt_id,
        runtime_id=runtime_id,
        machine_key=machine_key,
        reason=eff_reason,
        card_id=card_id,
        accelerator=accelerator,
        transport=transport,
        now_utc=now_utc,
        now_fn=now_fn,
    )


def record_boot_abuse_block(
    ledger_path: Path | str,
    *,
    now_utc: datetime | None = None,
    now_fn: Callable[[], datetime] | None = None,
    card: str = "",
    card_id: str | None = None,
    run_key: str = "",
    machine_type: str = "",
    accelerator: str | None = None,
    backend: str = "",
    transport: str | None = None,
    abuse_signal: str = "blocked",
    result: str = "",
    reason: str | None = None,
    attempt_id: str | None = None,
    extra_secrets: Iterable[str] = (),
) -> None:
    """Persist an immediate `global_block` into `boot_attempts.jsonl` under `fcntl.flock`.

    SPEC.md:553 / M4: NEVER swallows ledger write failure! On failure, prints a loud stderr alert
    stating `"封鎖沒有記到"` (`block_not_recorded`) and raises `BootBlockNotRecordedError`
    preserving BOTH the original 403 block reason AND the write error.
    """
    p = Path(ledger_path)
    eff_card = str(card_id if card_id is not None else card).strip()
    eff_accel = str(accelerator if accelerator is not None else machine_type).strip()
    raw_tr = transport if transport is not None else (backend or "public_api")
    eff_transport = str(raw_tr or "public_api").strip().lower()
    if eff_transport not in VALID_TRANSPORTS:
        eff_transport = "public_api"
    raw_reason = reason if reason is not None else result
    scrubbed_reason = redact_ledger_text(raw_reason, extra_secrets=extra_secrets, max_chars=300)
    eff_signal = str(abuse_signal or detect_boot_abuse_signal(raw_reason) or "blocked").strip()

    try:
        with _exclusive_boot_ledger_lock(p):
            raw_now = _resolve_now_in_lock(now_utc, now_fn)
            try:
                last_ts = _last_event_ts_locked_best_effort(p)
            except Exception:
                last_ts = None
            write_dt = _clamp_write_ts_locked(p, raw_now, last_event_utc=last_ts)
            record: dict[str, Any] = {
                "event": EVENT_GLOBAL_BLOCK,
                "ts_utc": write_dt.isoformat(),
                "card_id": eff_card,
                "accelerator": eff_accel,
                "transport": eff_transport,
                "attempt_id": str(attempt_id or uuid.uuid4()),
                "reason": scrubbed_reason or eff_signal,
                "abuse_signal": eff_signal,
            }
            if run_key:
                record["run_key"] = str(run_key)
            _append_jsonl_locked(p, record)
    except Exception as write_exc:
        write_err = redact_ledger_text(
            f"{type(write_exc).__name__}:{write_exc}", extra_secrets=extra_secrets, max_chars=240
        )
        alert = (
            f"BLOCKED: 封鎖沒有記到 (block_not_recorded)! "
            f"signal={eff_signal} original_reason={scrubbed_reason!r} "
            f"ledger={p} write_error={write_err}"
        )
        try:
            print(alert, file=sys.stderr, flush=True)
        except Exception:
            pass
        raise BootBlockNotRecordedError(
            alert,
            abuse_signal=eff_signal,
            original_reason=scrubbed_reason,
            write_error=write_err,
        ) from write_exc


def clear_global_block(
    ledger_path: Path | str,
    *,
    approval_text: str,
    now_utc: datetime | None = None,
    now_fn: Callable[[], datetime] | None = None,
    card_id: str = "",
    accelerator: str = "L4",
    transport: str = "public_api",
    attempt_id: str | None = None,
) -> dict[str, Any]:
    """F1 / SPEC.md:549: Append `global_block_cleared` requiring non-empty Wei `approval_text`."""
    clean_approval = str(approval_text or "").strip()
    if not clean_approval:
        raise ValueError("approval_text_must_be_non_empty")
    p = Path(ledger_path)
    norm_transport = normalize_transport(transport)
    with _exclusive_boot_ledger_lock(p):
        raw_now = _resolve_now_in_lock(now_utc, now_fn)
        snap = _parse_and_summarize_locked(p, now_utc=raw_now)
        write_dt = _clamp_write_ts_locked(p, raw_now, last_event_utc=snap.last_event_utc)
        record: dict[str, Any] = {
            "event": EVENT_GLOBAL_BLOCK_CLEARED,
            "ts_utc": write_dt.isoformat(),
            "card_id": str(card_id or "").strip(),
            "accelerator": str(accelerator or "L4").strip(),
            "transport": norm_transport,
            "attempt_id": str(attempt_id or uuid.uuid4()).strip(),
            "approval_text": clean_approval,
        }
        _append_jsonl_locked(p, record)
        return record


class SharedBootLedger:
    """Object-oriented convenience wrapper around the canonical SPEC boot ledger functions."""

    def __init__(
        self,
        ledger_path: Path | str | None = None,
        *,
        daily_cap: int = DEFAULT_DAILY_BOOT_CAP,
        min_spacing_s: float = DEFAULT_BOOT_COOLDOWN_S,
        utc_now_fn: Callable[[], datetime] | None = None,
    ) -> None:
        self.ledger_path = resolve_boot_attempts_ledger_path(ledger_path)
        self.lock_path = boot_ledger_lock_path(self.ledger_path)
        self.daily_cap = int(daily_cap)
        self.min_spacing_s = float(min_spacing_s)
        self._utc_now_fn = utc_now_fn

    def snapshot(self, *, now_utc: datetime | None = None) -> BootLedgerSnapshot:
        return read_boot_ledger_snapshot(
            self.ledger_path, now_utc=now_utc, now_fn=self._utc_now_fn
        )

    def load_entries(self, *, now_utc: datetime | None = None) -> list[dict[str, Any]]:
        """Validate ledger strictly and return parsed JSONL rows."""
        read_boot_ledger_snapshot(self.ledger_path, now_utc=now_utc, now_fn=self._utc_now_fn)
        text = self.ledger_path.read_text(encoding="utf-8")
        return [json.loads(line) for line in text.splitlines() if line.strip()]

    def active_public_api_machine_keys(self, *, now_utc: datetime | None = None) -> frozenset[str]:
        return get_active_public_api_machine_keys(
            self.ledger_path, now_utc=now_utc, now_fn=self._utc_now_fn
        )

    def active_public_api_runtime_ids(self, *, now_utc: datetime | None = None) -> frozenset[str]:
        return get_active_public_api_runtime_ids(
            self.ledger_path, now_utc=now_utc, now_fn=self._utc_now_fn
        )

    def check_allowed(
        self,
        *,
        transport: str = "public_api",
        accelerator: str | None = None,
        now_utc: datetime | None = None,
    ) -> BootLedgerSnapshot:
        return check_boot_allowed(
            self.ledger_path,
            now_utc=now_utc,
            now_fn=self._utc_now_fn,
            transport=transport,
            accelerator=accelerator,
            daily_cap=self.daily_cap,
            cooldown_s=self.min_spacing_s,
        )

    def reserve_boot_attempt(
        self,
        *,
        card: str = "",
        card_id: str | None = None,
        line: str = "",
        machine_type: str = "",
        accelerator: str | None = None,
        backend: str = "",
        transport: str | None = None,
        session_name: str = "",
        runtime_id: str | None = None,
        machine_key: str | None = None,
        run_key: str = "",
        attempt_id: str | None = None,
        now_utc: datetime | None = None,
    ) -> ReservedBootAttempt:
        return reserve_boot_attempt(
            self.ledger_path,
            now_utc=now_utc,
            now_fn=self._utc_now_fn,
            card=card,
            card_id=card_id,
            run_key=run_key or line,
            machine_type=machine_type,
            accelerator=accelerator,
            backend=backend,
            transport=transport,
            runtime_id=runtime_id,
            machine_key=machine_key,
            session_name=session_name,
            daily_cap=self.daily_cap,
            cooldown_s=self.min_spacing_s,
            attempt_id=attempt_id,
        )

    def record_boot_outcome(
        self,
        *,
        attempt_id: str,
        outcome: str | None = None,
        status: str = "completed",
        card: str = "",
        card_id: str | None = None,
        line: str = "",
        machine_type: str = "",
        accelerator: str | None = None,
        backend: str = "",
        transport: str | None = None,
        session_name: str = "",
        runtime_id: str | None = None,
        machine_key: str | None = None,
        detail: str = "",
        blocked: bool = False,
        abuse_signal: str | None = None,
        extra_secrets: Iterable[str] = (),
        now_utc: datetime | None = None,
    ) -> None:
        eff_card = str(card_id if card_id is not None else card).strip()
        eff_accel = str(accelerator if accelerator is not None else (machine_type or "L4")).strip()
        eff_transport = normalize_transport(transport if transport is not None else (backend or "public_api"))
        eff_mkey = _resolve_machine_key(machine_key=machine_key, runtime_id=runtime_id)
        reserved = ReservedBootAttempt(
            attempt_id=str(attempt_id),
            ledger_path=self.ledger_path,
            ts_utc="",
            taipei_date="",
            card_id=eff_card,
            accelerator=eff_accel,
            transport=eff_transport,
            attempts_today_including_this=0,
            machine_key=eff_mkey,
            runtime_id=runtime_id,
            run_key=line,
            session_name=session_name,
        )
        record_boot_attempt_outcome(
            reserved,
            now_utc=now_utc,
            now_fn=self._utc_now_fn,
            outcome=outcome,
            status=status,
            result=detail,
            runtime_id=runtime_id,
            machine_key=eff_mkey,
            blocked=blocked,
            abuse_signal=abuse_signal,
            extra_secrets=extra_secrets,
        )

    def record_machine_stopped(
        self,
        *,
        attempt_id: str,
        runtime_id: str | None = None,
        machine_key: str | None = None,
        reason: str = "stopped",
        card_id: str = "",
        accelerator: str = "L4",
        transport: str = "public_api",
        now_utc: datetime | None = None,
    ) -> dict[str, Any]:
        return record_machine_stopped(
            self.ledger_path,
            attempt_id=attempt_id,
            runtime_id=runtime_id,
            machine_key=machine_key,
            reason=reason,
            card_id=card_id,
            accelerator=accelerator,
            transport=transport,
            now_utc=now_utc,
            now_fn=self._utc_now_fn,
        )

    def record_runtime_ended(
        self,
        *,
        attempt_id: str,
        runtime_id: str | None = None,
        machine_key: str | None = None,
        outcome: str = "stopped",
        reason: str | None = None,
        card_id: str = "",
        accelerator: str = "L4",
        transport: str = "public_api",
        detail: str = "",
        extra_secrets: Iterable[str] = (),
        now_utc: datetime | None = None,
    ) -> dict[str, Any]:
        return record_boot_runtime_ended(
            self.ledger_path,
            attempt_id=attempt_id,
            runtime_id=runtime_id,
            machine_key=machine_key,
            outcome=outcome,
            reason=reason,
            card_id=card_id,
            accelerator=accelerator,
            transport=transport,
            detail=detail,
            now_utc=now_utc,
            now_fn=self._utc_now_fn,
            extra_secrets=extra_secrets,
        )

    def record_global_block(
        self,
        *,
        trigger: str = "blocked",
        reason: str = "",
        card: str = "",
        card_id: str | None = None,
        line: str = "",
        machine_type: str = "",
        accelerator: str | None = None,
        backend: str = "",
        transport: str | None = None,
        attempt_id: str | None = None,
        extra_secrets: Iterable[str] = (),
        now_utc: datetime | None = None,
    ) -> None:
        record_boot_abuse_block(
            self.ledger_path,
            now_utc=now_utc,
            now_fn=self._utc_now_fn,
            card=card,
            card_id=card_id,
            run_key=line,
            machine_type=machine_type,
            accelerator=accelerator,
            backend=backend,
            transport=transport,
            abuse_signal=trigger,
            reason=reason,
            attempt_id=attempt_id,
            extra_secrets=extra_secrets,
        )

    def clear_global_block(
        self,
        *,
        approval_text: str,
        card_id: str = "",
        accelerator: str = "L4",
        transport: str = "public_api",
        attempt_id: str | None = None,
        now_utc: datetime | None = None,
    ) -> dict[str, Any]:
        return clear_global_block(
            self.ledger_path,
            approval_text=approval_text,
            now_utc=now_utc,
            now_fn=self._utc_now_fn,
            card_id=card_id,
            accelerator=accelerator,
            transport=transport,
            attempt_id=attempt_id,
        )
