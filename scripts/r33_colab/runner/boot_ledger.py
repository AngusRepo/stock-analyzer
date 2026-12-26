"""Shared fail-closed Colab boot-attempt throttling & abuse-block ledger (Wei 2026-12-26 AQ).

Stdlib-only (ZERO third-party imports like `filelock` or `requests`) so legacy `cli` mode
continues to work on bare Homebrew Python (CR r1 F5).

Enforces all 5 Wei 2026-12-26 AQ boot rules across ALL cards, backends (`cli` + `public_api`),
GPUs, and CPUs via a shared JSONL ledger locked with `fcntl.flock`:
1. Daily cap (Taipei midnight `Asia/Taipei` UTC+8): max 8 boot attempts/day total (failures count).
2. Global cooldown: at least 30 minutes (1800s) between ANY two boot attempts.
3. Shared ledger with exclusive `fcntl.flock` (fail-closed if unreadable, corrupt JSON, missing
   valid timestamp, missing parent directory, or unwritable). Uses append-only JSONL with
   `attempt_id` deduplication so recording outcome NEVER double-counts the same attempt while
   remaining compatible with plain single-line JSONL records written by sibling tools.
4. Legacy CLI auto-retries disabled (`COLAB_CLI_ASSIGN_RETRIES="0"`, `assign_retries == 0`).
5. Immediate global stop on 403 / `outcome: 5` / `suspected abusive activity` /
   `INELIGIBLE_RUNTIME_SPEC`: marks `blocked=True` in the shared ledger and blocks all subsequent
   runs fail-closed until explicitly cleared by a human (`event="block_cleared"`).
"""
from __future__ import annotations

from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timezone
import fcntl
import json
import os
from pathlib import Path
import re
from typing import Any, Iterator, Mapping
import uuid
from zoneinfo import ZoneInfo

BOOT_ATTEMPTS_LEDGER_ENV = "R33_COLAB_BOOT_ATTEMPTS_LEDGER"
COLAB_CLI_ASSIGN_RETRIES_ENV = "COLAB_CLI_ASSIGN_RETRIES"
FORCED_COLAB_CLI_ASSIGN_RETRIES = "0"

DEFAULT_DAILY_BOOT_CAP = 8
HARD_DAILY_BOOT_CAP = 8
DEFAULT_BOOT_COOLDOWN_S = 1800.0
MIN_BOOT_COOLDOWN_S = 1800.0
TAIPEI_TZ = ZoneInfo("Asia/Taipei")

_OWNER_ONLY_MODE = 0o600
_TIMESTAMP_KEYS: tuple[str, ...] = ("timestamp", "ts", "time", "attempted_at", "created_at")

_ABUSE_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = (
    ("suspected_abusive_activity", re.compile(r"suspected\s+abusive\s+activity", re.IGNORECASE)),
    ("INELIGIBLE_RUNTIME_SPEC", re.compile(r"INELIGIBLE_RUNTIME_SPEC", re.IGNORECASE)),
    ("outcome_5", re.compile(r"""["']?outcome["']?\s*[:=]\s*5\b""", re.IGNORECASE)),
    (
        "http_403",
        re.compile(
            r"(?i)(?:\bpublic_api_http_403\b|\bhttp(?:_|\s+error\s+|\s+)403\b|"
            r"\bstatus(?:_?code)?\s*[:=]\s*403\b|\b403\s+forbidden\b|\bforbidden\s*\(?403\)?)"
        ),
    ),
)


class BootLedgerError(RuntimeError):
    """Base fail-closed error when the shared boot-attempt gate refuses a boot."""


class BootLedgerCorruptError(BootLedgerError):
    """Raised when `boot_attempts.jsonl` is unreadable, corrupt, missing timestamp, or unwritable."""


class BootDailyCapExceededError(BootLedgerError):
    """Raised when Taipei-day boot attempts have reached the daily cap (8/day)."""


class BootCooldownActiveError(BootLedgerError):
    """Raised when fewer than 1800s (30 min) have elapsed since the latest boot attempt."""


class BootAbuseBlockedError(BootLedgerError):
    """Raised on 403 / `outcome: 5` / `suspected abusive activity` / `INELIGIBLE_RUNTIME_SPEC`."""

    def __init__(self, message: str, *, abuse_signal: str | None = None) -> None:
        super().__init__(message)
        self.abuse_signal = abuse_signal


@dataclass(frozen=True)
class ReservedBootAttempt:
    """Handle returned by `reserve_boot_attempt` before issuing `POST` or `colab new`."""

    attempt_id: str
    ledger_path: Path
    timestamp_utc: str
    taipei_date: str
    card: str
    run_key: str
    machine_type: str
    backend: str
    attempts_today_including_this: int


@dataclass(frozen=True)
class BootLedgerSnapshot:
    """Validated summary of `boot_attempts.jsonl` for a given `now_utc`."""

    ledger_path: Path
    taipei_date: str
    attempts_today: int
    total_attempts: int
    last_attempt_utc: datetime | None
    unresolved_block: dict[str, Any] | None


def default_shared_boot_ledger_path() -> Path:
    """Resolve repo-sibling `colab-mining/work/boot_attempts.jsonl` without hardcoding home paths."""
    # .../scripts/r33_colab/runner/boot_ledger.py -> parents[3]=repo_root, parents[4]=workspace_root
    workspace_root = Path(__file__).resolve().parents[4]
    return workspace_root / "colab-mining" / "work" / "boot_attempts.jsonl"


def resolve_boot_attempts_ledger_path(
    explicit_path: Path | str | None = None,
    *,
    env: Mapping[str, str] | None = None,
) -> Path:
    """Resolve active boot-attempts ledger path (explicit -> env -> sibling colab-mining default)."""
    if explicit_path is not None and str(explicit_path).strip():
        return Path(explicit_path)
    src_env = os.environ if env is None else env
    raw_env = str(src_env.get(BOOT_ATTEMPTS_LEDGER_ENV) or "").strip()
    if raw_env:
        return Path(raw_env)
    return default_shared_boot_ledger_path()


def detect_boot_abuse_signal(exc_or_text: Any) -> str | None:
    """Detect HTTP 403 / `outcome: 5` / `suspected abusive activity` / `INELIGIBLE_RUNTIME_SPEC`."""
    if exc_or_text is None:
        return None
    if isinstance(exc_or_text, BaseException):
        code = getattr(exc_or_text, "status_code", None)
        if isinstance(code, int) and code == 403:
            return "http_403"
        parts: list[str] = [str(exc_or_text)]
        for attr in ("error_code", "error_reason", "response_excerpt", "reason"):
            val = getattr(exc_or_text, attr, None)
            if val:
                parts.append(str(val))
        reasons = getattr(exc_or_text, "error_reasons", None)
        if isinstance(reasons, (list, tuple)):
            parts.extend(str(r) for r in reasons if r)
        text = " ".join(parts)
    else:
        text = str(exc_or_text)
    for signal_name, pattern in _ABUSE_PATTERNS:
        if pattern.search(text):
            return signal_name
    return None


def _parse_record_timestamp_utc(record: Mapping[str, Any], *, line_no: int, path: Path) -> datetime:
    raw_ts: Any = None
    for key in _TIMESTAMP_KEYS:
        if key in record and record[key] is not None and str(record[key]).strip() != "":
            raw_ts = record[key]
            break
    if raw_ts is None:
        raise BootLedgerCorruptError(f"boot_ledger_missing_timestamp:{path}:line={line_no}")

    if isinstance(raw_ts, (int, float)) and not isinstance(raw_ts, bool):
        try:
            return datetime.fromtimestamp(float(raw_ts), tz=timezone.utc)
        except Exception as exc:
            raise BootLedgerCorruptError(
                f"boot_ledger_invalid_timestamp:{path}:line={line_no}:{exc}"
            ) from exc

    if isinstance(raw_ts, str):
        text = raw_ts.strip()
        if text.endswith("Z"):
            text = text[:-1] + "+00:00"
        try:
            dt = datetime.fromisoformat(text)
        except ValueError as exc:
            raise BootLedgerCorruptError(
                f"boot_ledger_invalid_timestamp:{path}:line={line_no}:{exc}"
            ) from exc
        if dt.tzinfo is None:
            raise BootLedgerCorruptError(
                f"boot_ledger_naive_timestamp:{path}:line={line_no}:tz_required"
            )
        return dt.astimezone(timezone.utc)

    raise BootLedgerCorruptError(
        f"boot_ledger_invalid_timestamp_type:{path}:line={line_no}:{type(raw_ts).__name__}"
    )


def _record_is_block_marker(record: Mapping[str, Any]) -> tuple[bool, str | None]:
    if record.get("event") == "block_cleared" or record.get("action") == "unblock":
        return False, None
    if record.get("blocked") is True:
        sig = str(record.get("abuse_signal") or "").strip() or detect_boot_abuse_signal(
            f"{record.get('result', '')} {record.get('error', '')}"
        ) or "blocked"
        return True, sig
    raw_sig = str(record.get("abuse_signal") or "").strip()
    if raw_sig:
        return True, raw_sig
    if str(record.get("status") or "").strip().lower() == "blocked":
        sig = detect_boot_abuse_signal(
            f"{record.get('result', '')} {record.get('error', '')}"
        ) or "blocked"
        return True, sig
    inferred = detect_boot_abuse_signal(
        f"{record.get('result', '')} {record.get('error', '')} {record.get('detail', '')}"
    )
    if inferred:
        return True, inferred
    return False, None


def _parse_and_summarize_locked(
    ledger_path: Path,
    *,
    now_utc: datetime,
) -> BootLedgerSnapshot:
    now_dt = now_utc.astimezone(timezone.utc)
    today_tw = now_dt.astimezone(TAIPEI_TZ).date().isoformat()

    if ledger_path.exists() and not ledger_path.is_file():
        raise BootLedgerCorruptError(f"boot_ledger_not_regular_file:{ledger_path}")
    if not ledger_path.parent.is_dir():
        raise BootLedgerCorruptError(f"boot_ledger_parent_dir_missing:{ledger_path.parent}")

    if not ledger_path.exists():
        return BootLedgerSnapshot(
            ledger_path=ledger_path,
            taipei_date=today_tw,
            attempts_today=0,
            total_attempts=0,
            last_attempt_utc=None,
            unresolved_block=None,
        )

    try:
        raw_bytes = ledger_path.read_bytes()
        text = raw_bytes.decode("utf-8")
    except Exception as exc:
        raise BootLedgerCorruptError(
            f"boot_ledger_unreadable:{ledger_path}:{type(exc).__name__}:{exc}"
        ) from exc

    # Deduplicate by attempt_id so outcome lines NEVER double-count the same attempt,
    # while plain single-line JSONL records without attempt_id each count as 1 attempt.
    attempt_first_ts: dict[str, datetime] = {}
    unresolved_block: dict[str, Any] | None = None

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
        ts_utc = _parse_record_timestamp_utc(obj, line_no=line_no, path=ledger_path)

        event_kind = str(obj.get("event") or "").strip().lower()
        action_kind = str(obj.get("action") or "").strip().lower()
        if event_kind == "block_cleared" or action_kind == "unblock":
            unresolved_block = None
            continue

        is_blocked, sig = _record_is_block_marker(obj)
        if is_blocked:
            unresolved_block = {
                "timestamp": ts_utc.isoformat(),
                "abuse_signal": sig,
                "card": str(obj.get("card") or ""),
                "run_key": str(obj.get("run_key") or ""),
                "backend": str(obj.get("backend") or ""),
                "result": str(obj.get("result") or "")[:240],
            }

        raw_aid = str(obj.get("attempt_id") or "").strip()
        if event_kind == "outcome" and raw_aid:
            # Outcome updates an existing attempt_id (or if orphaned, counts once by attempt_id).
            if raw_aid not in attempt_first_ts:
                attempt_first_ts[raw_aid] = ts_utc
            continue

        key = raw_aid if raw_aid else f"__line_{line_no}"
        if key not in attempt_first_ts or ts_utc < attempt_first_ts[key]:
            attempt_first_ts[key] = ts_utc

    attempts_today = sum(
        1 for dt in attempt_first_ts.values() if dt.astimezone(TAIPEI_TZ).date().isoformat() == today_tw
    )
    last_attempt_utc = max(attempt_first_ts.values()) if attempt_first_ts else None
    return BootLedgerSnapshot(
        ledger_path=ledger_path,
        taipei_date=today_tw,
        attempts_today=attempts_today,
        total_attempts=len(attempt_first_ts),
        last_attempt_utc=last_attempt_utc,
        unresolved_block=unresolved_block,
    )


@contextmanager
def _exclusive_boot_ledger_lock(ledger_path: Path) -> Iterator[None]:
    if not ledger_path.parent.is_dir():
        raise BootLedgerCorruptError(f"boot_ledger_parent_dir_missing:{ledger_path.parent}")
    lock_path = ledger_path.parent / f".{ledger_path.name}.lock"
    try:
        lock_fd = os.open(str(lock_path), os.O_CREAT | os.O_RDWR, _OWNER_ONLY_MODE)
    except Exception as exc:
        raise BootLedgerCorruptError(
            f"boot_ledger_lock_unwritable:{lock_path}:{type(exc).__name__}:{exc}"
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
    if ledger_path.exists() and not ledger_path.is_file():
        raise BootLedgerCorruptError(f"boot_ledger_not_regular_file:{ledger_path}")
    line = json.dumps(dict(record), sort_keys=True, ensure_ascii=False) + "\n"
    try:
        fd = os.open(str(ledger_path), os.O_CREAT | os.O_WRONLY | os.O_APPEND, _OWNER_ONLY_MODE)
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

    if snap.unresolved_block is not None:
        sig = str(snap.unresolved_block.get("abuse_signal") or "blocked")
        ts = str(snap.unresolved_block.get("timestamp") or "")
        raise BootAbuseBlockedError(
            f"BLOCKED:boot_ledger_unresolved_abuse_block:signal={sig}:at={ts}"
            f":ledger={snap.ledger_path}:wait_for_wei",
            abuse_signal=sig,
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


def check_boot_allowed(
    ledger_path: Path,
    *,
    now_utc: datetime,
    daily_cap: int = DEFAULT_DAILY_BOOT_CAP,
    cooldown_s: float = DEFAULT_BOOT_COOLDOWN_S,
) -> BootLedgerSnapshot:
    """Fail-closed preflight read-only check under exclusive flock (0 writes)."""
    p = Path(ledger_path)
    with _exclusive_boot_ledger_lock(p):
        snap = _parse_and_summarize_locked(p, now_utc=now_utc)
        _validate_boot_allowed(snap, now_utc=now_utc, daily_cap=daily_cap, cooldown_s=cooldown_s)
        return snap


def reserve_boot_attempt(
    ledger_path: Path,
    *,
    now_utc: datetime,
    card: str,
    run_key: str,
    machine_type: str,
    backend: str,
    daily_cap: int = DEFAULT_DAILY_BOOT_CAP,
    cooldown_s: float = DEFAULT_BOOT_COOLDOWN_S,
    attempt_id: str | None = None,
) -> ReservedBootAttempt:
    """Atomically verify all 5 Wei 12/26 AQ rules under `fcntl.flock` and append a boot attempt BEFORE sending `POST` / `colab new`."""
    p = Path(ledger_path)
    now_dt = now_utc.astimezone(timezone.utc)
    ts_iso = now_dt.isoformat()
    today_tw = now_dt.astimezone(TAIPEI_TZ).date().isoformat()
    aid = str(attempt_id or uuid.uuid4())

    with _exclusive_boot_ledger_lock(p):
        snap = _parse_and_summarize_locked(p, now_utc=now_dt)
        _validate_boot_allowed(snap, now_utc=now_dt, daily_cap=daily_cap, cooldown_s=cooldown_s)
        record = {
            "attempt_id": aid,
            "event": "attempt",
            "timestamp": ts_iso,
            "taipei_date": today_tw,
            "card": str(card or ""),
            "run_key": str(run_key or ""),
            "machine_type": str(machine_type or "L4"),
            "backend": str(backend or "cli"),
            "status": "requested",
            "result": "pending",
            "blocked": False,
            "abuse_signal": None,
        }
        _append_jsonl_locked(p, record)
        return ReservedBootAttempt(
            attempt_id=aid,
            ledger_path=p,
            timestamp_utc=ts_iso,
            taipei_date=today_tw,
            card=str(card or ""),
            run_key=str(run_key or ""),
            machine_type=str(machine_type or "L4"),
            backend=str(backend or "cli"),
            attempts_today_including_this=snap.attempts_today + 1,
        )


def record_boot_attempt_outcome(
    reserved: ReservedBootAttempt,
    *,
    now_utc: datetime,
    status: str,
    result: str,
    blocked: bool = False,
    abuse_signal: str | None = None,
) -> None:
    """Append an outcome line for an already-reserved `attempt_id` (NEVER double-counted toward 8/day cap)."""
    now_dt = now_utc.astimezone(timezone.utc)
    inferred_sig = abuse_signal or detect_boot_abuse_signal(result)
    eff_blocked = bool(blocked or inferred_sig)
    record = {
        "attempt_id": reserved.attempt_id,
        "event": "outcome",
        "timestamp": now_dt.isoformat(),
        "taipei_date": now_dt.astimezone(TAIPEI_TZ).date().isoformat(),
        "card": reserved.card,
        "run_key": reserved.run_key,
        "machine_type": reserved.machine_type,
        "backend": reserved.backend,
        "status": "blocked" if eff_blocked else str(status or "completed"),
        "result": str(result or "")[:300],
        "blocked": eff_blocked,
        "abuse_signal": inferred_sig,
    }
    with _exclusive_boot_ledger_lock(reserved.ledger_path):
        _append_jsonl_locked(reserved.ledger_path, record)


def record_boot_abuse_block(
    ledger_path: Path,
    *,
    now_utc: datetime,
    card: str,
    run_key: str,
    machine_type: str,
    backend: str,
    abuse_signal: str,
    result: str,
    attempt_id: str | None = None,
) -> None:
    """Persist an immediate global BLOCKED marker into `boot_attempts.jsonl` under `fcntl.flock`."""
    p = Path(ledger_path)
    now_dt = now_utc.astimezone(timezone.utc)
    record = {
        "attempt_id": str(attempt_id or uuid.uuid4()),
        "event": "outcome" if attempt_id else "block",
        "timestamp": now_dt.isoformat(),
        "taipei_date": now_dt.astimezone(TAIPEI_TZ).date().isoformat(),
        "card": str(card or ""),
        "run_key": str(run_key or ""),
        "machine_type": str(machine_type or "L4"),
        "backend": str(backend or "cli"),
        "status": "blocked",
        "result": str(result or "")[:300],
        "blocked": True,
        "abuse_signal": str(abuse_signal or "blocked"),
    }
    with _exclusive_boot_ledger_lock(p):
        _append_jsonl_locked(p, record)
