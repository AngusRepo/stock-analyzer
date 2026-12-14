#!/usr/bin/env python3
"""S0-1 (Card #680): Read-only prod D1 sqlite_master & sqlite_sequence schema capture.

Adapted from CR-approved Phase 2 exporter:
  source: eval-581-phase2/export_learning_d1_keyset.py
  source_sha256: f5dfb066a5b2296224acfb5a89e5f8ce261c6ea66ab326c492909927c841ad83

Hard safety gates (SPEC §3 #4, Guardrails A1, B6, D6, E1, E2, E3):
  1. Default mode is --plan (0 wrangler remote calls); --apply required for prod metadata reads.
  2. Parses D1 binding & database_name dynamically from worker/wrangler.toml (never prints D1 UUIDs or account IDs).
  3. Shared advisory file lock (.export_d1.lock) -> exit 5 on contention.
  4. Asia/Taipei weekend whitelist:
       - Saturday 09:30 <= HH:MM < 13:30 TW: allowed
       - Sunday 09:30 <= HH:MM < 13:30 TW: allowed ONLY with --allow-sunday AND --sunday-drain-paused-proof containing 'PAUSED'
       - All weekdays and all unwhitelisted/blocked weekend hours -> exit 3
  5. Named metadata allowlist ONLY (sqlite_master, sqlite_sequence):
       - Runs & persists EXPLAIN QUERY PLAN before reading -> exit 4 on unexpected plan
       - Estimates rows via SELECT COALESCE(MAX(rowid), 0) <= 1,000 before reading -> exit 4 if exceeded
  6. subprocess.TimeoutExpired or D1 overload/5xx (checked strictly on stderr / structured error JSON, NEVER on data rows) -> exit 2, ZERO retries.
  7. Cumulative rows_read > 2x budget circuit breaker -> exit 6.
  8. Strict redaction of Cloudflare account IDs, D1 UUIDs, 32-hex IDs, tokens, and DSNs on all logs and output JSON.
"""
from __future__ import annotations

import argparse
from contextlib import contextmanager
import datetime as dt
import fcntl
import json
import os
import re
import subprocess
import sys
import tomllib
from pathlib import Path
from typing import Any, Callable, Iterator
from zoneinfo import ZoneInfo

SOURCE_EXPORTER_SHA256 = "f5dfb066a5b2296224acfb5a89e5f8ce261c6ea66ab326c492909927c841ad83"
SCHEMA_VERSION = "stockvision-cloudsql-s0-1-prod-capture-v1"

TW_TZ = ZoneInfo("Asia/Taipei")
FIRECUDA_PREFIX = "/Volumes/FireCuda/"
DEFAULT_OUT_DIR = Path("/Volumes/FireCuda/CloudCode/.claude-scratch/cloudsql-s1/prod_schema")
DEFAULT_LOCK_PATH = Path("/Volumes/FireCuda/CloudCode/.claude-scratch/agy/eval-581-phase2/.export_d1.lock")

EXPECTED_DOMAINS: tuple[str, ...] = (
    "learning",
    "market",
    "ops",
    "core",
    "paper",
    "research",
    "execution",
)
ALLOWED_METADATA_TABLES: frozenset[str] = frozenset({"sqlite_master", "sqlite_sequence"})
MAX_METADATA_ROW_ESTIMATE = 1000
DEFAULT_ROWS_READ_BUDGET = 5000
DEFAULT_WRANGLER_TIMEOUT_SEC = 60

SQL_MASTER = (
    "SELECT type, name, tbl_name, sql FROM sqlite_master "
    "WHERE type IN ('table','index','trigger','view') ORDER BY type, name"
)
SQL_MASTER_ESTIMATE = "SELECT COALESCE(MAX(rowid), 0) AS max_rowid FROM sqlite_master"
SQL_SEQUENCE = "SELECT name, seq FROM sqlite_sequence ORDER BY name"
SQL_SEQUENCE_ESTIMATE = "SELECT COALESCE(MAX(rowid), 0) AS max_rowid FROM sqlite_sequence"

# Exit codes (SPEC §3 #4)
EXIT_OK = 0
EXIT_ERROR = 1
EXIT_TIMEOUT_OR_OVERLOAD = 2
EXIT_WINDOW_CLOSED = 3
EXIT_EXPLAIN_OR_ESTIMATE_FAILED = 4
EXIT_LOCK_CONTENTION = 5
EXIT_ROWS_READ_CIRCUIT_BREAKER = 6

# Blocked weekend windows (Asia/Taipei, defense-in-depth matching export_learning_d1_keyset.py)
BLOCKED_WEEKEND_WINDOWS: tuple[tuple[int, int, str], ...] = (
    (1 * 60, 7 * 60, "learning no-touch / weekly-backtest / weekly-optuna freeze (01:00-07:00 TW)"),
    (14 * 60, 15 * 60 + 40, "optuna/hmm maintenance & learning no-touch (14:00-15:40 TW)"),
    (16 * 60, 18 * 60 + 5, "daily learning retention drain (16:00-18:05 TW)"),
    (21 * 60 + 40, 23 * 60 + 30, "learning no-touch window (21:40-23:30 TW)"),
)
SAT_WINDOW = (9 * 60 + 30, 13 * 60 + 30)
SUN_WINDOW = (9 * 60 + 30, 13 * 60 + 30)

OVERLOAD_TOKENS: tuple[str, ...] = (
    "d1 db is overloaded",
    "overloaded",
    "too many resources",
    "code: 7500",
    '"code": 7500',
    '"code":7500',
    "currently processing a long-running export",
    "http 500",
    "http 502",
    "http 503",
    "http 504",
    "503 service unavailable",
)

REDACT_PATTERNS: tuple[tuple[re.Pattern[str], str], ...] = (
    (re.compile(r"(?i)(bearer\s+)[^\s'\"\\]+"), r"\1[REDACTED]"),
    (re.compile(r"(?i)((?:postgresql|postgres|mysql|https?)://)[^/\s:@]+:[^@\s]+@"), r"\1[REDACTED]@"),
    (
        re.compile(r"(?i)(\b(?:token|password|passwd|secret|api[_-]?key|authorization)\b\s*[:=]\s*['\"]?)[^\s'\",}]+"),
        r"\1[REDACTED]",
    ),
    (re.compile(r"(?i)(\bCLOUDFLARE_[A-Z0-9_]+\b\s*[:=]\s*['\"]?)[^\s'\",}]+"), r"\1[REDACTED]"),
    (re.compile(r"(/accounts/)[A-Za-z0-9]+"), r"\1<acct>"),
    (re.compile(r"(?i)[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}"), "<uuid>"),
    (re.compile(r"""(["'](?:accountTag|account_id|database_id)["']\s*:\s*["'])[^"']+(["'])"""), r"\1<redacted>\2"),
    (re.compile(r"(?i)\b[0-9a-f]{32}\b"), "<hex32>"),
)

FORBIDDEN_META_KEYS: frozenset[str] = frozenset({"accountTag", "account_id", "database_id"})


class CaptureTimeoutError(RuntimeError):
    """Raised on subprocess.TimeoutExpired -> exit 2, ZERO retries."""


class OverloadAbortError(RuntimeError):
    """Raised on D1 overload/5xx error -> exit 2, ZERO retries."""


class WindowClosedError(RuntimeError):
    """Raised outside allowed Asia/Taipei weekend window -> exit 3."""


class ExplainOrEstimateError(RuntimeError):
    """Raised on unexpected EXPLAIN QUERY PLAN or row estimate > 1000 -> exit 4."""


class LockContentionError(RuntimeError):
    """Raised when shared .export_d1.lock is already held -> exit 5."""


class RowsReadCircuitBreakerError(RuntimeError):
    """Raised when cumulative rows_read exceeds 2x budget -> exit 6."""


def sanitize_text(text: str) -> str:
    out = text or ""
    for pat, repl in REDACT_PATTERNS:
        out = pat.sub(repl, out)
    return out


def sanitize_obj(obj: Any) -> Any:
    if isinstance(obj, dict):
        return {
            k: "<redacted>" if k in FORBIDDEN_META_KEYS else sanitize_obj(v)
            for k, v in obj.items()
        }
    if isinstance(obj, list):
        return [sanitize_obj(v) for v in obj]
    if isinstance(obj, str):
        return sanitize_text(obj)
    return obj


def _coerce_text(val: Any) -> str:
    if val is None:
        return ""
    if isinstance(val, bytes):
        return val.decode("utf-8", errors="replace")
    return str(val)


def find_repo_root(start: Path | None = None) -> Path:
    cur = (start or Path(__file__).resolve()).parent
    for cand in (cur, *cur.parents):
        if (cand / "worker" / "wrangler.toml").is_file():
            return cand
    raise FileNotFoundError("Unable to locate repo root containing worker/wrangler.toml")


def parse_wrangler_d1_domains(wrangler_toml_path: Path) -> dict[str, dict[str, str]]:
    """Parse 7 prod D1 domains from worker/wrangler.toml without exposing database_id UUIDs."""
    data = tomllib.loads(wrangler_toml_path.read_text(encoding="utf-8"))
    d1_list = data.get("d1_databases") or []
    domains: dict[str, dict[str, str]] = {}
    for entry in d1_list:
        if not isinstance(entry, dict):
            continue
        binding = str(entry.get("binding") or "").strip()
        db_name = str(entry.get("database_name") or "").strip()
        mig_dir = str(entry.get("migrations_dir") or "").strip()
        domain: str | None = None
        if mig_dir.startswith("domain-migrations/"):
            cand = mig_dir.split("/", 1)[1].strip()
            if cand in EXPECTED_DOMAINS:
                domain = cand
        if domain is None and binding.endswith("_DB"):
            cand = binding[:-3].lower()
            if cand in EXPECTED_DOMAINS:
                domain = cand
        if domain is not None:
            # Deliberately omit database_id (UUID) from returned mapping (E1)
            domains[domain] = {
                "domain": domain,
                "binding": binding,
                "database_name": db_name,
                "migrations_dir": mig_dir,
            }
    missing = [d for d in EXPECTED_DOMAINS if d not in domains]
    if missing:
        raise ValueError(f"Missing expected D1 domains in {wrangler_toml_path.name}: {missing}")
    return {d: domains[d] for d in EXPECTED_DOMAINS}


def now_tw_clock() -> dt.datetime:
    return dt.datetime.now(TW_TZ)


def check_export_window(
    now_tw: dt.datetime | None = None,
    *,
    allow_sunday: bool = False,
    sunday_drain_paused_proof: str = "",
) -> tuple[bool, str]:
    """Enforce TW Saturday 09:30-13:30 whitelist; Sunday ONLY with --allow-sunday + drain PAUSED proof."""
    if now_tw is not None:
        if now_tw.tzinfo is None:
            raise ValueError("now_tw must be timezone-aware")
        now = now_tw.astimezone(TW_TZ)
    else:
        now = now_tw_clock()

    stamp = now.strftime("%Y-%m-%d %H:%M %Z")
    wd = now.weekday()  # Mon=0 .. Fri=4, Sat=5, Sun=6
    if wd < 5:
        return False, f"BLOCKED weekday ({stamp}); capture allowed ONLY Saturday 09:30-13:30 TW (or Sunday with --allow-sunday + drain PAUSED proof)"

    hhmm = now.hour * 60 + now.minute
    for blk_start, blk_end, blk_label in BLOCKED_WEEKEND_WINDOWS:
        if blk_start <= hhmm < blk_end:
            return False, f"BLOCKED weekend window: {blk_label}; now={stamp}"

    if wd == 5 and SAT_WINDOW[0] <= hhmm < SAT_WINDOW[1]:
        return True, f"ALLOWED Saturday whitelist 09:30-13:30 TW ({stamp})"

    if wd == 6 and SUN_WINDOW[0] <= hhmm < SUN_WINDOW[1]:
        if not allow_sunday:
            return False, f"BLOCKED Sunday ({stamp}); requires --allow-sunday AND --sunday-drain-paused-proof containing PAUSED"
        proof_text = sunday_drain_paused_proof.strip()
        if proof_text and Path(proof_text).is_file():
            proof_text = Path(proof_text).read_text(encoding="utf-8", errors="replace")
        if "paused" not in proof_text.lower():
            return False, f"BLOCKED Sunday ({stamp}); --sunday-drain-paused-proof missing 'PAUSED' confirmation"
        return True, f"ALLOWED Sunday 09:30-13:30 TW with drain PAUSED proof ({stamp})"

    return False, f"OUTSIDE weekend whitelist (09:30-13:30 TW); now={stamp}"


@contextmanager
def acquire_shared_d1_lock(lock_path: Path) -> Iterator[None]:
    """Acquire shared non-blocking advisory lock (.export_d1.lock); raise LockContentionError (exit 5) if busy."""
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    fh = lock_path.open("a+", encoding="utf-8")
    try:
        try:
            fcntl.flock(fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise LockContentionError(
                f"Another D1 export/capture holds {lock_path.name}; serial execution required"
            ) from exc
        fh.seek(0)
        fh.truncate()
        fh.write(f"pid={os.getpid()} tool=capture_prod_schema.py started_utc={dt.datetime.now(dt.timezone.utc).isoformat()}\n")
        fh.flush()
        try:
            yield
        finally:
            try:
                fcntl.flock(fh.fileno(), fcntl.LOCK_UN)
            except OSError:
                pass
    finally:
        fh.close()


def validate_out_dir(out_dir: Path, *, allow_non_firecuda: bool = False) -> Path:
    resolved = str(out_dir.resolve())
    if allow_non_firecuda:
        return out_dir
    if resolved.startswith("/tmp") or resolved.startswith("/private/tmp"):
        raise ValueError(f"Refusing to write capture output under /tmp: {resolved} (must use FireCuda)")
    if not resolved.startswith(FIRECUDA_PREFIX):
        raise ValueError(f"Refusing to write capture output outside FireCuda ({FIRECUDA_PREFIX}): {resolved}")
    return out_dir


def is_overload_text(text: str) -> bool:
    low = (text or "").lower()
    return any(tok in low for tok in OVERLOAD_TOKENS)


def _extract_error_payload_text(payload: Any) -> str:
    """Inspect ONLY structured error fields from wrangler JSON; NEVER inspect query result rows."""
    parts: list[str] = []
    if isinstance(payload, dict):
        if payload.get("success") is False:
            parts.append("success=false")
        for key in ("error", "errors", "message", "messages", "detail"):
            val = payload.get(key)
            if val:
                parts.append(json.dumps(val, ensure_ascii=False))
    elif isinstance(payload, list):
        for item in payload:
            if isinstance(item, dict):
                if item.get("success") is False:
                    parts.append("success=false")
                for key in ("error", "errors", "message", "messages", "detail"):
                    val = item.get(key)
                    if val:
                        parts.append(json.dumps(val, ensure_ascii=False))
    return " ".join(parts)


def run_wrangler_d1_sql(
    db_name: str,
    sql: str,
    *,
    wrangler_cwd: Path,
    timeout_sec: int = DEFAULT_WRANGLER_TIMEOUT_SEC,
    runner: Callable[..., subprocess.CompletedProcess[str]] = subprocess.run,
) -> tuple[list[dict[str, Any]], int, Any]:
    """Execute read-only SQL via wrangler d1 execute --remote --json; returns (rows, rows_read, sanitized_raw)."""
    cmd = ["npx", "wrangler", "d1", "execute", db_name, "--remote", "--json", "--command", sql]
    try:
        proc = runner(
            cmd,
            cwd=str(wrangler_cwd),
            capture_output=True,
            text=True,
            timeout=timeout_sec,
            check=False,
        )
    except subprocess.TimeoutExpired as exc:
        err_snip = sanitize_text(_coerce_text(getattr(exc, "stderr", "")))[:300]
        raise CaptureTimeoutError(
            f"wrangler d1 execute timed out after {timeout_sec}s on {db_name} (0 retries): {err_snip}"
        ) from exc

    stderr_clean = sanitize_text(_coerce_text(proc.stderr))
    stdout_raw = _coerce_text(proc.stdout)

    if is_overload_text(stderr_clean):
        raise OverloadAbortError(f"D1 overload/5xx on stderr for {db_name}: {stderr_clean[:300]}")

    payload: Any = None
    if stdout_raw.strip():
        try:
            payload = json.loads(stdout_raw)
        except json.JSONDecodeError:
            if proc.returncode != 0:
                if is_overload_text(stdout_raw):
                    raise OverloadAbortError(f"D1 overload/5xx (rc={proc.returncode}) on {db_name}")
                raise RuntimeError(
                    f"wrangler d1 execute failed (rc={proc.returncode}) on {db_name}: {stderr_clean[:300]}"
                )
            raise RuntimeError(f"wrangler d1 execute returned invalid JSON on {db_name}")

    err_payload_text = sanitize_text(_extract_error_payload_text(payload))
    if is_overload_text(err_payload_text):
        raise OverloadAbortError(f"D1 overload/5xx in error JSON for {db_name}: {err_payload_text[:300]}")

    if proc.returncode != 0:
        raise RuntimeError(
            f"wrangler d1 execute failed (rc={proc.returncode}) on {db_name}: {stderr_clean or err_payload_text}"
        )

    if isinstance(payload, list) and payload and isinstance(payload[0], dict):
        first = payload[0]
        if first.get("success") is False:
            raise RuntimeError(f"wrangler d1 execute returned success=false on {db_name}: {err_payload_text}")
        rows = first.get("results") or []
        meta = first.get("meta") or {}
        rows_read = int(meta.get("rows_read") or 0)
        return list(rows), rows_read, sanitize_obj(payload)

    raise RuntimeError(f"Unexpected wrangler JSON shape on {db_name}")


def validate_metadata_explain_plan(target_table: str, explain_rows: list[dict[str, Any]]) -> list[str]:
    """Validate EXPLAIN QUERY PLAN for named allowlisted metadata tables ONLY."""
    if target_table not in ALLOWED_METADATA_TABLES:
        raise ExplainOrEstimateError(f"Table {target_table!r} is NOT in metadata allowlist {sorted(ALLOWED_METADATA_TABLES)}")
    if not explain_rows:
        raise ExplainOrEstimateError(f"Empty EXPLAIN QUERY PLAN for {target_table}")

    details: list[str] = []
    saw_target = False
    for row in explain_rows:
        detail = str(row.get("detail") or row.get("DETAIL") or "").strip()
        if not detail:
            continue
        details.append(detail)
        # Reject any unexpected table reference in SCAN/SEARCH clauses
        m = re.match(r"^(?:SCAN|SEARCH)\s+(?:TABLE\s+)?([A-Za-z0-9_]+)\b", detail, re.IGNORECASE)
        if m:
            tbl = m.group(1)
            if tbl.lower() != target_table.lower():
                raise ExplainOrEstimateError(
                    f"Unexpected table {tbl!r} in EXPLAIN plan for allowlisted {target_table!r}: {detail}"
                )
            saw_target = True
        elif detail.upper().startswith("USE TEMP B-TREE"):
            continue
        else:
            raise ExplainOrEstimateError(f"Unexpected EXPLAIN plan step for {target_table!r}: {detail}")

    if not saw_target:
        raise ExplainOrEstimateError(f"EXPLAIN plan did not reference {target_table!r}: {details}")
    return details


def _check_budget(total_rows_read: int, budget: int) -> None:
    limit = 2 * budget
    if total_rows_read > limit:
        raise RowsReadCircuitBreakerError(
            f"Circuit breaker tripped: cumulative rows_read={total_rows_read} > 2x budget ({limit})"
        )


def capture_domain(
    domain_cfg: dict[str, str],
    *,
    out_dir: Path,
    wrangler_cwd: Path,
    now_fn: Callable[[], dt.datetime],
    allow_sunday: bool,
    sunday_drain_paused_proof: str,
    timeout_sec: int,
    rows_read_budget: int,
    cumulative_rows_read: int,
    runner: Callable[..., subprocess.CompletedProcess[str]] = subprocess.run,
) -> tuple[dict[str, Any], int]:
    domain = domain_cfg["domain"]
    db_name = domain_cfg["database_name"]
    explain_dir = out_dir / "explain"
    explain_dir.mkdir(parents=True, exist_ok=True)
    domain_rows_read = 0
    explain_files: list[str] = []

    def _guard_window() -> None:
        ok, msg = check_export_window(
            now_fn(),
            allow_sunday=allow_sunday,
            sunday_drain_paused_proof=sunday_drain_paused_proof,
        )
        if not ok:
            raise WindowClosedError(msg)

    # 1. EXPLAIN + row estimate + fetch for sqlite_master
    _guard_window()
    exp_rows, rr, exp_raw = run_wrangler_d1_sql(
        db_name, f"EXPLAIN QUERY PLAN {SQL_MASTER}",
        wrangler_cwd=wrangler_cwd, timeout_sec=timeout_sec, runner=runner,
    )
    domain_rows_read += rr
    _check_budget(cumulative_rows_read + domain_rows_read, rows_read_budget)
    exp_master_path = explain_dir / f"{domain}_sqlite_master.json"
    exp_master_path.write_text(json.dumps(exp_raw, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    explain_files.append(str(exp_master_path.relative_to(out_dir)))
    validate_metadata_explain_plan("sqlite_master", exp_rows)

    _guard_window()
    est_rows, rr, _ = run_wrangler_d1_sql(
        db_name, SQL_MASTER_ESTIMATE,
        wrangler_cwd=wrangler_cwd, timeout_sec=timeout_sec, runner=runner,
    )
    domain_rows_read += rr
    _check_budget(cumulative_rows_read + domain_rows_read, rows_read_budget)
    est_master = int((est_rows[0].get("max_rowid") or 0) if est_rows else 0)
    if est_master > MAX_METADATA_ROW_ESTIMATE:
        raise ExplainOrEstimateError(
            f"{domain}.sqlite_master row estimate {est_master} > {MAX_METADATA_ROW_ESTIMATE}"
        )

    _guard_window()
    master_rows, rr, _ = run_wrangler_d1_sql(
        db_name, SQL_MASTER,
        wrangler_cwd=wrangler_cwd, timeout_sec=timeout_sec, runner=runner,
    )
    domain_rows_read += rr
    _check_budget(cumulative_rows_read + domain_rows_read, rows_read_budget)

    # 2. Check if sqlite_sequence exists; if so, EXPLAIN + estimate + fetch
    has_seq = any(
        str(r.get("type") or "") == "table" and str(r.get("name") or "") == "sqlite_sequence"
        for r in master_rows
    )
    seq_rows: list[dict[str, Any]] = []
    est_seq = 0
    if has_seq:
        _guard_window()
        exp_seq_rows, rr, exp_seq_raw = run_wrangler_d1_sql(
            db_name, f"EXPLAIN QUERY PLAN {SQL_SEQUENCE}",
            wrangler_cwd=wrangler_cwd, timeout_sec=timeout_sec, runner=runner,
        )
        domain_rows_read += rr
        _check_budget(cumulative_rows_read + domain_rows_read, rows_read_budget)
        exp_seq_path = explain_dir / f"{domain}_sqlite_sequence.json"
        exp_seq_path.write_text(json.dumps(exp_seq_raw, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
        explain_files.append(str(exp_seq_path.relative_to(out_dir)))
        validate_metadata_explain_plan("sqlite_sequence", exp_seq_rows)

        _guard_window()
        est_seq_rows, rr, _ = run_wrangler_d1_sql(
            db_name, SQL_SEQUENCE_ESTIMATE,
            wrangler_cwd=wrangler_cwd, timeout_sec=timeout_sec, runner=runner,
        )
        domain_rows_read += rr
        _check_budget(cumulative_rows_read + domain_rows_read, rows_read_budget)
        est_seq = int((est_seq_rows[0].get("max_rowid") or 0) if est_seq_rows else 0)
        if est_seq > MAX_METADATA_ROW_ESTIMATE:
            raise ExplainOrEstimateError(
                f"{domain}.sqlite_sequence row estimate {est_seq} > {MAX_METADATA_ROW_ESTIMATE}"
            )

        _guard_window()
        seq_rows, rr, _ = run_wrangler_d1_sql(
            db_name, SQL_SEQUENCE,
            wrangler_cwd=wrangler_cwd, timeout_sec=timeout_sec, runner=runner,
        )
        domain_rows_read += rr
        _check_budget(cumulative_rows_read + domain_rows_read, rows_read_budget)

    captured_at = dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds")
    payload = sanitize_obj(
        {
            "schema_version": SCHEMA_VERSION,
            "source_exporter_sha256": SOURCE_EXPORTER_SHA256,
            "domain": domain,
            "binding": domain_cfg["binding"],
            "database_name": db_name,
            "captured_at": captured_at,
            "row_estimates": {"sqlite_master": est_master, "sqlite_sequence": est_seq},
            "rows_read": domain_rows_read,
            "explain_files": explain_files,
            "sqlite_master": master_rows,
            "sqlite_sequence": seq_rows,
        }
    )
    out_file = out_dir / f"{domain}_sqlite_master.json"
    out_file.write_text(json.dumps(payload, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    return payload, cumulative_rows_read + domain_rows_read


def build_plan_summary(
    domains_map: dict[str, dict[str, str]],
    selected: list[str],
    *,
    out_dir: Path,
    lock_path: Path,
    rows_read_budget: int,
    timeout_sec: int,
) -> dict[str, Any]:
    return sanitize_obj(
        {
            "mode": "plan",
            "wrangler_remote_calls": 0,
            "source_exporter_sha256": SOURCE_EXPORTER_SHA256,
            "domains": [domains_map[d] for d in selected],
            "queries": {
                "sqlite_master_explain": f"EXPLAIN QUERY PLAN {SQL_MASTER}",
                "sqlite_master_estimate": SQL_MASTER_ESTIMATE,
                "sqlite_master_fetch": SQL_MASTER,
                "sqlite_sequence_explain": f"EXPLAIN QUERY PLAN {SQL_SEQUENCE}",
                "sqlite_sequence_estimate": SQL_SEQUENCE_ESTIMATE,
                "sqlite_sequence_fetch": SQL_SEQUENCE,
            },
            "gates": {
                "lock_file": str(lock_path),
                "weekend_window_tw": "Saturday 09:30-13:30 TW (Sunday requires --allow-sunday + drain PAUSED proof)",
                "max_metadata_row_estimate": MAX_METADATA_ROW_ESTIMATE,
                "rows_read_budget": rows_read_budget,
                "rows_read_circuit_breaker": 2 * rows_read_budget,
                "timeout_sec": timeout_sec,
            },
            "out_dir": str(out_dir),
        }
    )


def build_arg_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        description="S0-1 read-only prod D1 sqlite_master & sqlite_sequence capture (default: --plan, 0 remote calls)."
    )
    mode = p.add_mutually_exclusive_group()
    mode.add_argument("--plan", action="store_true", help="Print capture plan without calling wrangler (default).")
    mode.add_argument("--apply", action="store_true", help="Execute read-only metadata capture against prod D1.")
    p.add_argument(
        "--domains",
        default=",".join(EXPECTED_DOMAINS),
        help="Comma-separated subset of domains (default: all 7 domains).",
    )
    p.add_argument("--wrangler-toml", type=Path, default=None, help="Path to worker/wrangler.toml.")
    p.add_argument("--out-dir", type=Path, default=DEFAULT_OUT_DIR, help="Output directory on FireCuda.")
    p.add_argument("--lock-file", type=Path, default=DEFAULT_LOCK_PATH, help="Shared advisory lock file path.")
    p.add_argument("--rows-read-budget", type=int, default=DEFAULT_ROWS_READ_BUDGET)
    p.add_argument("--timeout-sec", type=int, default=DEFAULT_WRANGLER_TIMEOUT_SEC)
    p.add_argument("--allow-sunday", action="store_true", help="Allow Sunday 09:30-13:30 TW with drain PAUSED proof.")
    p.add_argument("--sunday-drain-paused-proof", default="", help="String or file path proving drain=PAUSED on Sunday.")
    p.add_argument(
        "--allow-non-firecuda-for-test",
        action="store_true",
        help="Test-only override allowing temp out-dir outside /Volumes/FireCuda/.",
    )
    return p


def main(
    argv: list[str] | None = None,
    *,
    now_fn: Callable[[], dt.datetime] = now_tw_clock,
    runner: Callable[..., subprocess.CompletedProcess[str]] = subprocess.run,
) -> int:
    args = build_arg_parser().parse_args(argv)
    try:
        repo_root = find_repo_root()
        toml_path = args.wrangler_toml or (repo_root / "worker" / "wrangler.toml")
        domains_map = parse_wrangler_d1_domains(toml_path)
        selected = [d.strip() for d in args.domains.split(",") if d.strip()]
        invalid = [d for d in selected if d not in domains_map]
        if not selected or invalid:
            raise ValueError(f"Invalid --domains: {invalid} (valid: {list(domains_map)})")

        if not args.apply:
            plan = build_plan_summary(
                domains_map,
                selected,
                out_dir=args.out_dir,
                lock_path=args.lock_file,
                rows_read_budget=args.rows_read_budget,
                timeout_sec=args.timeout_sec,
            )
            print(sanitize_text(json.dumps(plan, indent=2, ensure_ascii=False)))
            return EXIT_OK

        validate_out_dir(args.out_dir, allow_non_firecuda=args.allow_non_firecuda_for_test)

        ok, msg = check_export_window(
            now_fn(),
            allow_sunday=args.allow_sunday,
            sunday_drain_paused_proof=args.sunday_drain_paused_proof,
        )
        if not ok:
            raise WindowClosedError(msg)

        wrangler_cwd = toml_path.resolve().parent
        args.out_dir.mkdir(parents=True, exist_ok=True)
        with acquire_shared_d1_lock(args.lock_file):
            cumulative_rr = 0
            results_meta: list[dict[str, Any]] = []
            for dom in selected:
                payload, cumulative_rr = capture_domain(
                    domains_map[dom],
                    out_dir=args.out_dir,
                    wrangler_cwd=wrangler_cwd,
                    now_fn=now_fn,
                    allow_sunday=args.allow_sunday,
                    sunday_drain_paused_proof=args.sunday_drain_paused_proof,
                    timeout_sec=args.timeout_sec,
                    rows_read_budget=args.rows_read_budget,
                    cumulative_rows_read=cumulative_rr,
                    runner=runner,
                )
                results_meta.append(
                    {
                        "domain": dom,
                        "binding": payload["binding"],
                        "database_name": payload["database_name"],
                        "objects": len(payload["sqlite_master"]),
                        "sequences": len(payload["sqlite_sequence"]),
                        "rows_read": payload["rows_read"],
                    }
                )

            summary = sanitize_obj(
                {
                    "schema_version": SCHEMA_VERSION,
                    "captured_at": dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds"),
                    "total_rows_read": cumulative_rr,
                    "rows_read_budget": args.rows_read_budget,
                    "domains": results_meta,
                }
            )
            (args.out_dir / "capture_summary.json").write_text(
                json.dumps(summary, indent=2, ensure_ascii=False) + "\n", encoding="utf-8"
            )
            print(sanitize_text(json.dumps(summary, indent=2, ensure_ascii=False)))
            return EXIT_OK

    except LockContentionError as exc:
        print(f"ERROR[lock]: {sanitize_text(str(exc))}", file=sys.stderr)
        return EXIT_LOCK_CONTENTION
    except WindowClosedError as exc:
        print(f"ERROR[window]: {sanitize_text(str(exc))}", file=sys.stderr)
        return EXIT_WINDOW_CLOSED
    except ExplainOrEstimateError as exc:
        print(f"ERROR[explain_or_estimate]: {sanitize_text(str(exc))}", file=sys.stderr)
        return EXIT_EXPLAIN_OR_ESTIMATE_FAILED
    except (CaptureTimeoutError, OverloadAbortError) as exc:
        print(f"ERROR[timeout_or_overload]: {sanitize_text(str(exc))}", file=sys.stderr)
        return EXIT_TIMEOUT_OR_OVERLOAD
    except RowsReadCircuitBreakerError as exc:
        print(f"ERROR[rows_read_circuit_breaker]: {sanitize_text(str(exc))}", file=sys.stderr)
        return EXIT_ROWS_READ_CIRCUIT_BREAKER
    except Exception as exc:
        print(f"ERROR: {sanitize_text(str(exc))}", file=sys.stderr)
        return EXIT_ERROR


if __name__ == "__main__":
    raise SystemExit(main())
