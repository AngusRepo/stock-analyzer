"""Shared fail-closed Colab boot-attempt throttling & abuse-block ledger (Wei 2026-12-26 AQ).

SINGLE SOURCE OF TRUTH shared verbatim with `colab-mining/repo/research/colab_public_api/shared/`
(Card #942 + PR #915 / Card #702).

Stdlib-only (ZERO third-party imports like `filelock` or `requests`, ZERO imports from `runner.py`
or `ledger.py`) so legacy `cli` mode and bare Homebrew Python work cleanly (CR r1 F5).

Unified Schema (`SPEC.md` lines 536-555, CR r3 F1/F2/F3):
- File: `colab-mining/work/boot_attempts.jsonl` (one JSON object per line).
- Lock file: `<ledger_filename>.lock` (i.e. `boot_attempts.jsonl.lock`, NEVER hidden `.boot_attempts...`),
  exclusive `fcntl.flock(LOCK_EX)` wrapping check + append + `fsync`.
- Missing file, missing parent dir, unreadable file, corrupt JSON, truncated last line, invalid/naive
  timestamp, duplicate `attempt_id` on `boot_attempt`, or clock going backwards -> FAIL-CLOSED
  (`BootLedgerError`), NEVER auto-creates or auto-repairs the ledger file!
- Common fields on EVERY row:
    `event`, `ts_utc` (ISO-8601 with tz), `card_id`, `accelerator`, `transport` (`public_api` | `cli`), `attempt_id`.
- Events:
    - `boot_attempt`: written BEFORE sending boot request; counts as 1 attempt (duplicate `attempt_id` fails closed).
    - `boot_result`: written after result with same `attempt_id` + `outcome`; does NOT count as an extra attempt.
    - `global_block`: written on 403 / abuse signal with `reason`; does NOT count as an attempt; blocks all future boots.
    - `global_block_cleared`: written ONLY after Wei explicit approval with non-empty `approval_text`; does NOT count as an attempt.
- Limits:
    - Max 8 `boot_attempt`s per Taipei calendar day (`Asia/Taipei` 00:00-24:00) across ALL cards,
      accelerators, and transports (`public_api` + `cli`).
    - At least 30 minutes (1800s) between ANY two `boot_attempt`s (including across Taipei midnight).
- 403 / Abuse detection:
    - HTTP 403, `ColabRequestError: Failed to issue request ... : Forbidden` (multiline / 80-col wrapped),
      `outcome: 5` / `'outcome': 5` / `"outcome": 5`, `suspected abusive activity`, `INELIGIBLE_RUNTIME_SPEC`.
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

EVENT_BOOT_ATTEMPT = "boot_attempt"
EVENT_BOOT_RESULT = "boot_result"
EVENT_GLOBAL_BLOCK = "global_block"
EVENT_GLOBAL_BLOCK_CLEARED = "global_block_cleared"
VALID_LEDGER_EVENTS: frozenset[str] = frozenset(
    {
        EVENT_BOOT_ATTEMPT,
        EVENT_BOOT_RESULT,
        EVENT_GLOBAL_BLOCK,
        EVENT_GLOBAL_BLOCK_CLEARED,
    }
)

_OWNER_ONLY_MODE = 0o600
_TIMESTAMP_KEYS: tuple[str, ...] = ("ts_utc", "timestamp", "ts", "time", "attempted_at", "created_at")

_ABUSE_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = (
    ("suspected_abusive_activity", re.compile(r"suspected\s+abusive\s+activity", re.IGNORECASE | re.DOTALL)),
    ("INELIGIBLE_RUNTIME_SPEC", re.compile(r"INELIGIBLE_RUNTIME_SPEC", re.IGNORECASE)),
    ("outcome_5", re.compile(r"""['"]?outcome['"]?\s*[:=]\s*5\b""", re.IGNORECASE)),
    (
        "colab_cli_forbidden",
        re.compile(
            r"(?:ColabRequestError\s*:.*?:\s*Forbidden\b|"
            r"Failed\s+to\s+issue\s+request\s+(?:GET|POST|PUT|DELETE|PATCH)\s+.*?:\s*Forbidden\b)",
            re.IGNORECASE | re.DOTALL,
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


class BootLedgerError(RuntimeError):
    """Base fail-closed error when the shared boot-attempt gate refuses a boot."""


class BootLedgerCorruptError(BootLedgerError):
    """Raised when `boot_attempts.jsonl` is missing, unreadable, corrupt, missing ts_utc, duplicate attempt_id, or unwritable."""


class BootDailyCapExceededError(BootLedgerError):
    """Raised when Taipei-day `boot_attempt` count has reached the daily cap (8/day)."""


class BootCooldownActiveError(BootLedgerError):
    """Raised when fewer than 1800s (30 min) have elapsed since the latest `boot_attempt` (or clock went backwards)."""


class BootAbuseBlockedError(BootLedgerError):
    """Raised on 403 / `ColabRequestError ... Forbidden` / `outcome: 5` / `suspected abusive activity` / `INELIGIBLE_RUNTIME_SPEC`."""

    def __init__(self, message: str, *, abuse_signal: str | None = None) -> None:
        super().__init__(message)
        self.abuse_signal = abuse_signal


@dataclass(frozen=True)
class ReservedBootAttempt:
    """Handle returned by `reserve_boot_attempt` before issuing `POST` or `colab new`."""

    attempt_id: str
    ledger_path: Path
    ts_utc: str
    taipei_date: str
    card_id: str
    run_key: str
    accelerator: str
    transport: str
    attempts_today_including_this: int

    # Backwards-compatible property aliases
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
    last_event_utc: datetime | None
    unresolved_block: dict[str, Any] | None
    seen_attempt_ids: frozenset[str] = frozenset()


def boot_ledger_lock_path(ledger_path: Path | str) -> Path:
    """Return canonical lock path `<ledger_path>.lock` (i.e. `boot_attempts.jsonl.lock`, CR r3 F1)."""
    p = Path(ledger_path)
    return p.parent / f"{p.name}.lock"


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
    """Detect HTTP 403 / CLI `ColabRequestError ... Forbidden` / `outcome: 5` / `suspected abusive activity` / `INELIGIBLE_RUNTIME_SPEC`."""
    if exc_or_text is None:
        return None
    if isinstance(exc_or_text, BaseException):
        code = getattr(exc_or_text, "status_code", None)
        if isinstance(code, int) and code == 403:
            return "http_403"
        parts: list[str] = [str(exc_or_text)]
        for attr in ("error_code", "error_reason", "response_excerpt", "reason", "detail"):
            val = getattr(exc_or_text, attr, None)
            if val:
                parts.append(str(val))
        reasons = getattr(exc_or_text, "error_reasons", None)
        if isinstance(reasons, (list, tuple)):
            parts.extend(str(r) for r in reasons if r)
        text = "\n".join(parts)
    else:
        text = str(exc_or_text)
    if not text:
        return None
    # Check both raw multiline text and whitespace-collapsed text (handles 80-col wrapped URLs/messages).
    collapsed = re.sub(r"\s+", " ", text)
    for signal_name, pattern in _ABUSE_PATTERNS:
        if pattern.search(text) or pattern.search(collapsed):
            return signal_name
    return None


def _parse_record_timestamp_utc(record: Mapping[str, Any], *, line_no: int, path: Path) -> datetime:
    raw_ts: Any = None
    for key in _TIMESTAMP_KEYS:
        if key in record and record[key] is not None and str(record[key]).strip() != "":
            raw_ts = record[key]
            break
    if raw_ts is None:
        raise BootLedgerCorruptError(f"boot_ledger_missing_ts_utc:{path}:line={line_no}")

    if isinstance(raw_ts, (int, float)) and not isinstance(raw_ts, bool):
        try:
            return datetime.fromtimestamp(float(raw_ts), tz=timezone.utc)
        except Exception as exc:
            raise BootLedgerCorruptError(
                f"boot_ledger_invalid_ts_utc:{path}:line={line_no}:{exc}"
            ) from exc

    if isinstance(raw_ts, str):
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

    raise BootLedgerCorruptError(
        f"boot_ledger_invalid_ts_utc_type:{path}:line={line_no}:{type(raw_ts).__name__}"
    )


def _normalize_transport(raw_transport: str) -> str:
    val = str(raw_transport or "").strip().lower()
    if val in ("public_api", "cli"):
        return val
    return val or "cli"


def _parse_and_summarize_locked(
    ledger_path: Path,
    *,
    now_utc: datetime,
) -> BootLedgerSnapshot:
    now_dt = now_utc.astimezone(timezone.utc)
    today_tw = now_dt.astimezone(TAIPEI_TZ).date().isoformat()

    if not ledger_path.parent.is_dir():
        raise BootLedgerCorruptError(f"boot_ledger_parent_dir_missing:{ledger_path.parent}")
    # CR r3 F3: Missing ledger file MUST fail-closed (NEVER auto-create an empty file!).
    if not ledger_path.exists():
        raise BootLedgerCorruptError(f"boot_ledger_missing:{ledger_path}")
    if not ledger_path.is_file():
        raise BootLedgerCorruptError(f"boot_ledger_not_regular_file:{ledger_path}")

    try:
        raw_bytes = ledger_path.read_bytes()
        text = raw_bytes.decode("utf-8")
    except Exception as exc:
        raise BootLedgerCorruptError(
            f"boot_ledger_unreadable:{ledger_path}:{type(exc).__name__}:{exc}"
        ) from exc

    # SPEC line 541: Non-empty ledger missing trailing newline indicates an incomplete/truncated
    # last line (and would glue the next append onto it) -> MUST fail-closed!
    if raw_bytes and not raw_bytes.endswith(b"\n"):
        raise BootLedgerCorruptError(
            f"boot_ledger_incomplete_last_line:{ledger_path}:missing_trailing_newline"
        )

    boot_attempt_ts: dict[str, datetime] = {}
    all_event_ts: list[datetime] = []
    prev_ts_utc: datetime | None = None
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
        # SPEC line 541: Intra-file backward timestamp (row earlier than previous row) -> fail-closed!
        if prev_ts_utc is not None and ts_utc < prev_ts_utc:
            raise BootLedgerCorruptError(
                f"boot_ledger_backward_timestamp:{ledger_path}:line={line_no}"
                f":ts={ts_utc.isoformat()}:prev={prev_ts_utc.isoformat()}"
            )
        prev_ts_utc = ts_utc
        all_event_ts.append(ts_utc)

        event_kind = str(obj.get("event") or "").strip().lower()
        if not event_kind:
            raise BootLedgerCorruptError(
                f"boot_ledger_missing_event:{ledger_path}:line={line_no}"
            )
        if event_kind not in VALID_LEDGER_EVENTS:
            raise BootLedgerCorruptError(
                f"boot_ledger_unknown_event:{event_kind!r}:{ledger_path}:line={line_no}"
            )

        raw_aid = str(obj.get("attempt_id") or "").strip()

        if event_kind == EVENT_BOOT_ATTEMPT:
            if not raw_aid:
                raise BootLedgerCorruptError(
                    f"boot_ledger_missing_attempt_id:{ledger_path}:line={line_no}"
                )
            # CR r3 F1 / SPEC line 551: Duplicate `attempt_id` on `boot_attempt` MUST fail-closed!
            if raw_aid in boot_attempt_ts:
                raise BootLedgerCorruptError(
                    f"boot_ledger_duplicate_attempt_id:{raw_aid}:{ledger_path}:line={line_no}"
                )
            boot_attempt_ts[raw_aid] = ts_utc
            # Defensive: if someone wrote a block flag on a boot_attempt row, honor it.
            if obj.get("blocked") is True:
                unresolved_block = {
                    "ts_utc": ts_utc.isoformat(),
                    "reason": str(obj.get("reason") or obj.get("abuse_signal") or "blocked")[:240],
                    "card_id": str(obj.get("card_id") or ""),
                    "transport": str(obj.get("transport") or ""),
                    "attempt_id": raw_aid,
                }
            continue

        if event_kind == EVENT_BOOT_RESULT:
            # Does NOT count as an extra boot attempt!
            outcome_text = str(obj.get("outcome") or obj.get("result") or "")
            sig = detect_boot_abuse_signal(outcome_text)
            if obj.get("blocked") is True or sig is not None:
                unresolved_block = {
                    "ts_utc": ts_utc.isoformat(),
                    "reason": str(obj.get("reason") or sig or outcome_text or "blocked")[:240],
                    "card_id": str(obj.get("card_id") or ""),
                    "transport": str(obj.get("transport") or ""),
                    "attempt_id": raw_aid,
                }
            continue

        if event_kind == EVENT_GLOBAL_BLOCK:
            # Does NOT count as a boot attempt; blocks ALL future boots!
            reason_val = str(obj.get("reason") or obj.get("abuse_signal") or "global_block").strip()
            unresolved_block = {
                "ts_utc": ts_utc.isoformat(),
                "reason": reason_val[:300] or "global_block",
                "card_id": str(obj.get("card_id") or ""),
                "transport": str(obj.get("transport") or ""),
                "attempt_id": raw_aid,
            }
            continue

        if event_kind == EVENT_GLOBAL_BLOCK_CLEARED:
            # Does NOT count as a boot attempt; clears prior global_block ONLY with non-empty approval_text!
            approval_text = str(obj.get("approval_text") or "").strip()
            if not approval_text:
                raise BootLedgerCorruptError(
                    f"boot_ledger_block_cleared_missing_approval_text:{ledger_path}:line={line_no}"
                )
            unresolved_block = None
            continue

    attempts_today = sum(
        1 for dt in boot_attempt_ts.values() if dt.astimezone(TAIPEI_TZ).date().isoformat() == today_tw
    )
    last_attempt_utc = max(boot_attempt_ts.values()) if boot_attempt_ts else None
    last_event_utc = max(all_event_ts) if all_event_ts else None
    return BootLedgerSnapshot(
        ledger_path=ledger_path,
        taipei_date=today_tw,
        attempts_today=attempts_today,
        total_attempts=len(boot_attempt_ts),
        last_attempt_utc=last_attempt_utc,
        last_event_utc=last_event_utc,
        unresolved_block=unresolved_block,
        seen_attempt_ids=frozenset(boot_attempt_ts.keys()),
    )


@contextmanager
def _exclusive_boot_ledger_lock(ledger_path: Path) -> Iterator[None]:
    if not ledger_path.parent.is_dir():
        raise BootLedgerCorruptError(f"boot_ledger_parent_dir_missing:{ledger_path.parent}")
    # CR r3 F1: Canonical shared lock filename `<ledger_filename>.lock` (`boot_attempts.jsonl.lock`)!
    lock_path = boot_ledger_lock_path(ledger_path)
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

    now_dt = now_utc.astimezone(timezone.utc)

    # Check unresolved global_block FIRST (wait for Wei!).
    if snap.unresolved_block is not None:
        reason = str(snap.unresolved_block.get("reason") or "global_block")
        ts = str(snap.unresolved_block.get("ts_utc") or "")
        raise BootAbuseBlockedError(
            f"BLOCKED:boot_ledger_unresolved_global_block:reason={reason}:at={ts}"
            f":ledger={snap.ledger_path}:wait_for_wei",
            abuse_signal=detect_boot_abuse_signal(reason) or reason,
        )

    # Clock-backward protection across ALL recorded events (fail-closed if now < any recorded ts_utc).
    if snap.last_event_utc is not None and (now_dt - snap.last_event_utc).total_seconds() < 0.0:
        skew_s = (now_dt - snap.last_event_utc).total_seconds()
        raise BootCooldownActiveError(
            f"boot_ledger_clock_backward:elapsed_s={round(skew_s, 3)}"
            f":last_event_utc={snap.last_event_utc.isoformat()}:ledger={snap.ledger_path}"
        )

    if snap.attempts_today >= eff_cap:
        raise BootDailyCapExceededError(
            f"boot_daily_cap_exceeded:taipei_date={snap.taipei_date}"
            f":attempts_today={snap.attempts_today}:cap={eff_cap}:ledger={snap.ledger_path}"
        )

    if snap.last_attempt_utc is not None:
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
    """Fail-closed preflight read-only check under exclusive `boot_attempts.jsonl.lock` (0 writes)."""
    p = Path(ledger_path)
    with _exclusive_boot_ledger_lock(p):
        snap = _parse_and_summarize_locked(p, now_utc=now_utc)
        _validate_boot_allowed(snap, now_utc=now_utc, daily_cap=daily_cap, cooldown_s=cooldown_s)
        return snap


def reserve_boot_attempt(
    ledger_path: Path,
    *,
    now_utc: datetime,
    card_id: str | None = None,
    card: str | None = None,
    run_key: str = "",
    accelerator: str | None = None,
    machine_type: str | None = None,
    transport: str | None = None,
    backend: str | None = None,
    daily_cap: int = DEFAULT_DAILY_BOOT_CAP,
    cooldown_s: float = DEFAULT_BOOT_COOLDOWN_S,
    attempt_id: str | None = None,
) -> ReservedBootAttempt:
    """Atomically verify all Wei 12/26 AQ rules under `boot_attempts.jsonl.lock` and append `boot_attempt` BEFORE sending `POST` / `colab new`."""
    p = Path(ledger_path)
    now_dt = now_utc.astimezone(timezone.utc)
    ts_iso = now_dt.isoformat()
    today_tw = now_dt.astimezone(TAIPEI_TZ).date().isoformat()
    aid = str(attempt_id or uuid.uuid4()).strip()
    if not aid:
        raise ValueError("attempt_id_must_be_non_empty")

    eff_card = str((card_id if card_id is not None else card) or run_key or "").strip()
    eff_accel = str((accelerator if accelerator is not None else machine_type) or "L4").strip()
    eff_transport = _normalize_transport((transport if transport is not None else backend) or "cli")

    with _exclusive_boot_ledger_lock(p):
        snap = _parse_and_summarize_locked(p, now_utc=now_dt)
        if aid in snap.seen_attempt_ids:
            raise BootLedgerCorruptError(f"boot_ledger_duplicate_attempt_id:{aid}:{p}")
        _validate_boot_allowed(snap, now_utc=now_dt, daily_cap=daily_cap, cooldown_s=cooldown_s)
        record = {
            "event": EVENT_BOOT_ATTEMPT,
            "ts_utc": ts_iso,
            "card_id": eff_card,
            "run_key": str(run_key or ""),
            "accelerator": eff_accel,
            "transport": eff_transport,
            "attempt_id": aid,
        }
        _append_jsonl_locked(p, record)
        return ReservedBootAttempt(
            attempt_id=aid,
            ledger_path=p,
            ts_utc=ts_iso,
            taipei_date=today_tw,
            card_id=eff_card,
            run_key=str(run_key or ""),
            accelerator=eff_accel,
            transport=eff_transport,
            attempts_today_including_this=snap.attempts_today + 1,
        )


def record_boot_attempt_outcome(
    reserved: ReservedBootAttempt,
    *,
    now_utc: datetime,
    status: str = "",
    result: str = "",
    outcome: str | None = None,
    blocked: bool = False,
    abuse_signal: str | None = None,
) -> None:
    """Append `boot_result` (and `global_block` if blocked/abuse) with same `attempt_id` (NEVER counts as an extra attempt)."""
    now_dt = now_utc.astimezone(timezone.utc)
    ts_iso = now_dt.isoformat()
    eff_outcome = str(outcome if outcome is not None else (result or status or "completed"))[:300]
    inferred_sig = abuse_signal or detect_boot_abuse_signal(eff_outcome)
    eff_blocked = bool(blocked or inferred_sig)

    result_rec = {
        "event": EVENT_BOOT_RESULT,
        "ts_utc": ts_iso,
        "card_id": reserved.card_id,
        "run_key": reserved.run_key,
        "accelerator": reserved.accelerator,
        "transport": reserved.transport,
        "attempt_id": reserved.attempt_id,
        "outcome": eff_outcome,
    }
    with _exclusive_boot_ledger_lock(reserved.ledger_path):
        _append_jsonl_locked(reserved.ledger_path, result_rec)
        if eff_blocked:
            block_rec = {
                "event": EVENT_GLOBAL_BLOCK,
                "ts_utc": ts_iso,
                "card_id": reserved.card_id,
                "run_key": reserved.run_key,
                "accelerator": reserved.accelerator,
                "transport": reserved.transport,
                "attempt_id": reserved.attempt_id,
                "reason": f"{inferred_sig or 'blocked'}:{eff_outcome}"[:300],
            }
            _append_jsonl_locked(reserved.ledger_path, block_rec)


def record_boot_abuse_block(
    ledger_path: Path,
    *,
    now_utc: datetime,
    card_id: str | None = None,
    card: str | None = None,
    run_key: str = "",
    accelerator: str | None = None,
    machine_type: str | None = None,
    transport: str | None = None,
    backend: str | None = None,
    abuse_signal: str = "http_403",
    reason: str | None = None,
    result: str = "",
    attempt_id: str | None = None,
) -> None:
    """Persist an immediate `global_block` marker into `boot_attempts.jsonl` under `boot_attempts.jsonl.lock`."""
    p = Path(ledger_path)
    now_dt = now_utc.astimezone(timezone.utc)
    eff_card = str((card_id if card_id is not None else card) or run_key or "").strip()
    eff_accel = str((accelerator if accelerator is not None else machine_type) or "L4").strip()
    eff_transport = _normalize_transport((transport if transport is not None else backend) or "cli")
    eff_reason = str(reason if reason is not None else f"{abuse_signal}:{result}".strip(":"))[:300] or "global_block"
    aid = str(attempt_id or uuid.uuid4()).strip()

    record = {
        "event": EVENT_GLOBAL_BLOCK,
        "ts_utc": now_dt.isoformat(),
        "card_id": eff_card,
        "run_key": str(run_key or ""),
        "accelerator": eff_accel,
        "transport": eff_transport,
        "attempt_id": aid,
        "reason": eff_reason,
    }
    with _exclusive_boot_ledger_lock(p):
        _append_jsonl_locked(p, record)


def clear_global_block(
    ledger_path: Path,
    *,
    now_utc: datetime,
    card_id: str,
    approval_text: str,
    accelerator: str = "L4",
    transport: str = "public_api",
    attempt_id: str | None = None,
) -> dict[str, Any]:
    """Append `global_block_cleared` with verbatim Wei `approval_text` (Suggestion #3)."""
    clean_approval = str(approval_text or "").strip()
    if not clean_approval:
        raise ValueError("approval_text_must_be_non_empty")
    p = Path(ledger_path)
    now_dt = now_utc.astimezone(timezone.utc)
    record = {
        "event": EVENT_GLOBAL_BLOCK_CLEARED,
        "ts_utc": now_dt.isoformat(),
        "card_id": str(card_id or "").strip(),
        "accelerator": str(accelerator or "L4").strip(),
        "transport": _normalize_transport(transport),
        "attempt_id": str(attempt_id or uuid.uuid4()).strip(),
        "approval_text": clean_approval,
    }
    with _exclusive_boot_ledger_lock(p):
        _parse_and_summarize_locked(p, now_utc=now_dt)
        _append_jsonl_locked(p, record)
    return record
