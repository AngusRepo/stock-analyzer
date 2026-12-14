#!/usr/bin/env python3
"""Card #684 (S0-5): Generic 7-Domain Read-Only Keyset D1 Exporter.

Adapted from CR-approved `eval-581-phase2/export_learning_d1_keyset.py`
(source SHA-256: f5dfb066a5b2296224acfb5a89e5f8ce261c6ea66ab326c492909927c841ad83;
read-only original untouched).

Generalized to ALL tables in any domain's SPEC §3 #3 logical schema JSON
(`learning`, `market`, `ops`, `core`, `paper`, `research`, `execution`), excluding
`s1_exclusions.json` tables and SQLite/Cloudflare system tables.

Strict Safety & Guardrail Guarantees (E2, B6, E3, A10, E1, D6):
  1. NEVER runs `wrangler d1 export` (blocks/locks D1 requests).
  2. Dual keyset pagination:
     - Rowid tables (`without_rowid == False`):
         SELECT rowid AS __d1_rowid, * FROM "<table>" WHERE rowid > <last_rowid>
         ORDER BY rowid ASC LIMIT <page_size>;
     - `WITHOUT ROWID` tables (`without_rowid == True`):
         Tuple PK keyset pagination (`(pk1, pk2, ...) > (v1, v2, ...) ORDER BY pk1 ASC, ... LIMIT N`),
         verifying `EXPLAIN QUERY PLAN` explicitly confirms `SEARCH ... USING PRIMARY KEY`.
  3. Persists raw `EXPLAIN QUERY PLAN` to `<out_dir>/explain/<db>_<table>.json` BEFORE
     exporting each table; fails closed (`exit 4`) on `SCAN` / missing indexed `SEARCH`.
  4. Page-size caps by average row width: wide JSON tables <= 1,000 rows/page;
     all other tables <= 5,000 rows/page.
  5. `--dry-run` estimates `rows_read` via `MIN(rowid)` / `MAX(rowid)` (NEVER `COUNT(*)`!).
  6. Hard gates:
     - Shared `.export_d1.lock` exclusive non-blocking lock (`exit 5` on contention).
     - Weekend whitelist: TW Saturday 09:30–13:30; Sunday 09:30–13:30 ONLY with
       `--allow-sunday` AND `--sunday-drain-proof <file>` proving `PAUSED` readback (`exit 3`).
     - `subprocess.TimeoutExpired` or overload/5xx on stderr/error payload (`exit 2`, 0 retries;
       NEVER scans successful `results` row contents so `"overloaded"` in cell data never false-aborts!).
     - `rows_read > 2 * budget` circuit breaker (`exit 6`).
     - Redacts account IDs, D1 UUIDs, 32-hex tokens, Bearer tokens, and DSNs on all logs/errors.
     - Remote mode refuses `/tmp` / `/var/tmp` / system temp dirs (and enforces `CLOUDSQL_EXPORT_VOLUME_PREFIX` if configured).
  7. Crash-safe atomic resume (`SIGINT` / `SIGKILL` = 0 duplicates, 0 omissions):
     - Flushes & `fsync`s JSONL bytes BEFORE atomically replacing `export_state.json`.
     - On resume, truncates `<table_name>.jsonl` to `state["jsonl_bytes"]` if a prior `SIGKILL`
       interrupted between JSONL append and state commit.
     - Persists per-table watermarks (`max_rowid` / `max_pk`, `rows`, `jsonl_bytes`, `done`).

Usage:
  python3 scripts/cloudsql/export_d1_domain.py --logical-schema <domain.json> --db <db_name> --dry-run
  python3 scripts/cloudsql/export_d1_domain.py --logical-schema <domain.json> --db <db_name> --out-dir <export_dir>/<domain>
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
import time
from pathlib import Path
from typing import Any, Callable, Iterator
from zoneinfo import ZoneInfo

SOURCE_REFERENCE_SHA256 = "f5dfb066a5b2296224acfb5a89e5f8ce261c6ea66ab326c492909927c841ad83"
TW_TZ = ZoneInfo("Asia/Taipei")
REPO_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_ALLOWED_VOLUME_PREFIX = os.environ.get("CLOUDSQL_EXPORT_VOLUME_PREFIX", "")
DEFAULT_OUT_ROOT = Path(os.environ.get("CLOUDSQL_EXPORT_OUT_ROOT", str(REPO_ROOT / ".cloudsql-export")))
DEFAULT_SERIAL_LOCK_PATH = Path(os.environ.get("CLOUDSQL_D1_LOCK_PATH", str(REPO_ROOT / ".export_d1.lock")))
DEFAULT_WRANGLER_CWD = REPO_ROOT / "worker"

MAX_GENERAL_PAGE_SIZE = 5000
MAX_WIDE_PAGE_SIZE = 1000
MIN_SLEEP_SECONDS = 0.5
DEFAULT_WRANGLER_TIMEOUT_SEC = 90

# Exit codes matching SPEC §3 #4
EXIT_OK = 0
EXIT_GENERAL_ERROR = 1
EXIT_TIMEOUT_OR_OVERLOAD = 2
EXIT_WINDOW_CLOSED = 3
EXIT_EXPLAIN_FAILED = 4
EXIT_LOCK_CONTENTION = 5
EXIT_ROWS_READ_BUDGET = 6

# Explicit Asia/Taipei weekend whitelist (Mon=0..Sat=5, Sun=6), half-open [start, end)
SAT_WHITELIST_START = 9 * 60 + 30   # 09:30 TW
SAT_WHITELIST_END = 13 * 60 + 30    # 13:30 TW
SUN_WHITELIST_START = 9 * 60 + 30   # 09:30 TW (requires --allow-sunday + PAUSED proof)
SUN_WHITELIST_END = 13 * 60 + 30    # 13:30 TW

BLOCKED_WEEKEND_WINDOWS: tuple[tuple[int, int, str], ...] = (
    (1 * 60, 7 * 60, "learning no-touch / weekly-backtest / weekly-optuna freeze (01:00-07:00 TW)"),
    (14 * 60, 15 * 60 + 40, "optuna/hmm maintenance & learning no-touch (14:00-15:40 TW)"),
    (16 * 60, 18 * 60 + 5, "daily learning retention drain (16:00-18:05 TW)"),
    (21 * 60 + 40, 23 * 60 + 30, "learning no-touch window (21:40-23:30 TW)"),
)

# Explicit dates blocked (scheduled backlog drain + SPEC §8 monthly retrain freeze)
BLOCKED_DATES: dict[str, str] = {
    "2026-12-20": "Reserved Sunday window for backlog drain (#496)",
    "2027-01-02": "SPEC §8: monthly strategy mining / monthly retrain freeze",
    "2027-01-03": "SPEC §8: monthly retrain freeze",
}

WIDE_JSON_COL_HINTS = (
    "forecast_data",
    "payload_json",
    "evidence_json",
    "validation_json",
    "feature_json",
    "detail_json",
    "raw_json",
    "snapshot_json",
    "metadata_json",
)

OVERLOAD_TOKENS = (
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

_SECRET_PATTERNS: tuple[tuple[re.Pattern[str], str], ...] = (
    (re.compile(r"(?i)(bearer\s+)[^\s'\"\\]+"), r"\1[REDACTED]"),
    (re.compile(r"(?i)((?:postgresql|postgres|mysql|https?)://)[^/\s:@]+:[^@\s]+@"), r"\1[REDACTED]@"),
    (
        re.compile(r"(?i)(\b(?:token|password|passwd|secret|api[_-]?key|authorization)\b\s*[:=]\s*['\"]?)[^\s'\",}]+"),
        r"\1[REDACTED]",
    ),
    (re.compile(r"(?i)(\bCLOUDFLARE_[A-Z0-9_]+\b\s*[:=]\s*['\"]?)[^\s'\",}]+"), r"\1[REDACTED]"),
    (re.compile(r"(/accounts/)[A-Za-z0-9]+"), r"\1<acct>"),
    (re.compile(r"(?i)[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}"), "<uuid>"),
    (re.compile(r"""(["']accountTag["']\s*:\s*["'])[^"']+(["'])"""), r"\1<redacted>\2"),
    (re.compile(r"(?i)\b[0-9a-f]{32}\b"), "<hex32>"),
)

SAFE_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


class OverloadAbortError(RuntimeError):
    """Exit 2: D1 overload/5xx error (0 retries)."""


class WranglerTimeoutError(RuntimeError):
    """Exit 2: wrangler subprocess timeout (0 retries)."""


class WindowClosedError(RuntimeError):
    """Exit 3: outside approved weekend whitelist or missing Sunday PAUSED proof."""


class ExplainVerificationError(RuntimeError):
    """Exit 4: EXPLAIN QUERY PLAN failed (SCAN or missing indexed SEARCH / PRIMARY KEY)."""


class ConcurrentExportError(RuntimeError):
    """Exit 5: shared .export_d1.lock held by another process."""


class RowsReadBudgetError(RuntimeError):
    """Exit 6: rows_read exceeded 2x configured budget."""


def _coerce_text(val: Any) -> str:
    if val is None:
        return ""
    if isinstance(val, bytes):
        return val.decode("utf-8", errors="replace")
    return str(val)


def sanitize_log_text(text: str) -> str:
    out = text or ""
    for pat, repl in _SECRET_PATTERNS:
        out = pat.sub(repl, out)
    return out


def _safe_ident(name: str) -> str:
    if not SAFE_IDENT_RE.fullmatch(name):
        raise ValueError(f"Unsafe SQL identifier: {name!r}")
    return f'"{name}"'


def _sanitize_filename_part(name: str) -> str:
    cleaned = re.sub(r"[^A-Za-z0-9._-]+", "_", name.strip())
    if not cleaned or cleaned in (".", ".."):
        raise ValueError(f"Unsafe filename component: {name!r}")
    return cleaned


def _sql_literal(val: Any) -> str:
    if val is None:
        return "NULL"
    if isinstance(val, bool):
        return "1" if val else "0"
    if isinstance(val, int):
        return str(val)
    if isinstance(val, float):
        return repr(val)
    s = str(val).replace("'", "''")
    return f"'{s}'"


def now_tw_clock() -> dt.datetime:
    return dt.datetime.now(TW_TZ)


def load_exclusions(exclusions_path: Path | None) -> dict[str, Any]:
    default_excl: dict[str, Any] = {
        "excluded_tables": [{"domain": "core", "table": "stock_analysis_reports"}],
        "allowed_system_tables": ["d1_migrations", "sqlite_sequence", "sqlite_stat1", "sqlite_stat4"],
        "allowed_system_table_prefixes": ["_cf_", "sqlite_"],
    }
    if exclusions_path is None or not exclusions_path.exists():
        return default_excl
    data = json.loads(exclusions_path.read_text(encoding="utf-8"))
    return {
        "excluded_tables": data.get("excluded_tables") or default_excl["excluded_tables"],
        "allowed_system_tables": data.get("allowed_system_tables") or default_excl["allowed_system_tables"],
        "allowed_system_table_prefixes": data.get("allowed_system_table_prefixes") or default_excl["allowed_system_table_prefixes"],
    }


def is_table_excluded(domain: str, table_name: str, exclusions: dict[str, Any]) -> bool:
    if table_name in set(exclusions.get("allowed_system_tables") or []):
        return True
    for pref in exclusions.get("allowed_system_table_prefixes") or []:
        if table_name.startswith(pref):
            return True
    for item in exclusions.get("excluded_tables") or []:
        if item.get("domain") == domain and item.get("table") == table_name:
            return True
    return False


def is_wide_json_table(table_meta: dict[str, Any]) -> bool:
    tname = str(table_meta.get("name") or "")
    if tname == "predictions":
        return True
    for chk in table_meta.get("checks") or []:
        if "json_valid" in str(chk).lower():
            return True
    for col in table_meta.get("columns") or []:
        cname = str(col.get("name") or "").lower()
        if any(hint in cname for hint in WIDE_JSON_COL_HINTS):
            return True
    return False


def default_page_size_for_table(table_meta: dict[str, Any]) -> int:
    return MAX_WIDE_PAGE_SIZE if is_wide_json_table(table_meta) else MAX_GENERAL_PAGE_SIZE


def validate_page_size(table_meta: dict[str, Any], page_size: int) -> int:
    cap = MAX_WIDE_PAGE_SIZE if is_wide_json_table(table_meta) else MAX_GENERAL_PAGE_SIZE
    if page_size <= 0 or page_size > cap:
        raise ValueError(
            f"Invalid page_size={page_size} for table {table_meta.get('name')!r}: must be 1..{cap}"
        )
    return page_size


def pk_columns_of(table_meta: dict[str, Any]) -> list[dict[str, Any]]:
    pks = [c for c in (table_meta.get("columns") or []) if c.get("pk_pos")]
    return sorted(pks, key=lambda c: int(c["pk_pos"]))


def _default_pk_sentinel(decl_type: str) -> Any:
    up = (decl_type or "").upper()
    if any(k in up for k in ("INT", "REAL", "FLOA", "DOUB", "NUM")):
        return -9_223_372_036_854_775_808
    return ""


def build_keyset_sql(
    table_meta: dict[str, Any],
    *,
    last_rowid: int = 0,
    last_pk: list[Any] | None = None,
    limit: int,
    for_explain: bool = False,
) -> str:
    """Build indexed keyset SQL for either rowid tables or WITHOUT ROWID tables."""
    validate_page_size(table_meta, limit)
    tname = str(table_meta["name"])
    qtbl = _safe_ident(tname)
    if table_meta.get("without_rowid"):
        pks = pk_columns_of(table_meta)
        if not pks:
            raise ValueError(f"WITHOUT ROWID table {tname!r} has no PRIMARY KEY columns in logical schema")
        pk_idents = [_safe_ident(str(c["name"])) for c in pks]
        order_by = ", ".join(f"{col} ASC" for col in pk_idents)
        cursor_vals = last_pk
        if cursor_vals is None and for_explain:
            cursor_vals = [_default_pk_sentinel(str(c.get("decl_type") or "")) for c in pks]
        if cursor_vals is None:
            return f"SELECT * FROM {qtbl} ORDER BY {order_by} LIMIT {int(limit)};"
        if len(cursor_vals) != len(pks):
            raise ValueError(f"PK cursor arity mismatch for {tname!r}: expected {len(pks)}, got {len(cursor_vals)}")
        lits = [_sql_literal(v) for v in cursor_vals]
        if len(pks) == 1:
            where = f"{pk_idents[0]} > {lits[0]}"
        else:
            lhs = "(" + ", ".join(pk_idents) + ")"
            rhs = "(" + ", ".join(lits) + ")"
            where = f"{lhs} > {rhs}"
        return f"SELECT * FROM {qtbl} WHERE {where} ORDER BY {order_by} LIMIT {int(limit)};"

    return (
        f"SELECT rowid AS __d1_rowid, * FROM {qtbl} "
        f"WHERE rowid > {int(last_rowid)} ORDER BY rowid ASC LIMIT {int(limit)};"
    )


def build_explain_sql(table_meta: dict[str, Any], limit: int) -> str:
    return "EXPLAIN QUERY PLAN " + build_keyset_sql(table_meta, last_rowid=0, last_pk=None, limit=limit, for_explain=True)


def verify_explain_plan(table_meta: dict[str, Any], rows: list[dict[str, Any]]) -> list[str]:
    """Fail-closed verification of EXPLAIN QUERY PLAN.

    - Rowid tables: must have indexed SEARCH and NO full SCAN / SCAN TABLE.
    - WITHOUT ROWID tables: must have `SEARCH ... USING PRIMARY KEY` and NO SCAN.
    """
    tname = str(table_meta["name"])
    without_rowid = bool(table_meta.get("without_rowid"))
    if not rows:
        raise ExplainVerificationError(f"Empty EXPLAIN QUERY PLAN for table {tname!r}")

    details: list[str] = []
    for row in rows:
        if isinstance(row, dict) and row.get("detail") is not None:
            details.append(str(row["detail"]))
        else:
            details.append(json.dumps(row, ensure_ascii=False))

    has_search = False
    has_primary_key_search = False
    for line in details:
        upper = line.strip().upper()
        if upper.startswith("SCAN ") or "SCAN TABLE" in upper:
            raise ExplainVerificationError(f"Full table SCAN detected for {tname!r}: {details}")
        if upper.startswith("SEARCH ") or "SEARCH " in upper:
            has_search = True
            if "USING PRIMARY KEY" in upper:
                has_primary_key_search = True

    if not has_search:
        raise ExplainVerificationError(f"EXPLAIN for {tname!r} did not confirm indexed SEARCH: {details}")
    if without_rowid and not has_primary_key_search:
        raise ExplainVerificationError(
            f"WITHOUT ROWID table {tname!r} MUST use `SEARCH ... USING PRIMARY KEY`: {details}"
        )
    return details


def verify_sunday_drain_paused_proof(proof_path: Path | None) -> tuple[bool, str]:
    """Verify Sunday export has explicit drain PAUSED proof (E2 / SPEC §8)."""
    if proof_path is None:
        return False, "Missing --sunday-drain-proof file proving retention/drain job is PAUSED"
    if not proof_path.exists():
        return False, f"Sunday drain proof file not found: {proof_path}"
    raw = proof_path.read_text(encoding="utf-8").strip()
    if not raw:
        return False, "Sunday drain proof file is empty"
    try:
        obj = json.loads(raw)
        if isinstance(obj, dict):
            state = str(obj.get("state") or obj.get("desiredState") or obj.get("drain_state") or "").upper()
            if state == "PAUSED":
                return True, f"drain PAUSED proof verified ({proof_path.name})"
            return False, f"Sunday drain proof JSON state={state!r} != 'PAUSED'"
    except json.JSONDecodeError:
        pass
    if re.search(r"\bPAUSED\b", raw):
        return True, f"drain PAUSED proof verified ({proof_path.name})"
    return False, "Sunday drain proof file does not contain 'PAUSED'"


def check_export_window(
    *,
    now_tw: dt.datetime | None = None,
    allow_sunday: bool = False,
    sunday_drain_proof: Path | None = None,
) -> tuple[bool, str]:
    """Enforce E2 weekend whitelist (Sat 09:30–13:30 TW; Sun 09:30–13:30 ONLY with --allow-sunday + PAUSED proof)."""
    if now_tw is not None:
        if now_tw.tzinfo is None:
            raise ValueError("now_tw must be timezone-aware")
        now = now_tw.astimezone(TW_TZ)
    else:
        now = now_tw_clock()

    date_iso = now.date().isoformat()
    stamp = now.strftime("%Y-%m-%d %H:%M %Z")
    if date_iso in BLOCKED_DATES:
        return False, f"BLOCKED date {date_iso}: {BLOCKED_DATES[date_iso]}"

    wd = now.weekday()  # Mon=0 .. Fri=4, Sat=5, Sun=6
    if wd < 5:
        return False, f"BLOCKED weekday ({stamp}); export allowed ONLY Sat 09:30-13:30 TW (or Sun with --allow-sunday + PAUSED proof)"

    hhmm = now.hour * 60 + now.minute
    for blk_start, blk_end, blk_label in BLOCKED_WEEKEND_WINDOWS:
        if blk_start <= hhmm < blk_end:
            return False, f"BLOCKED weekend window: {blk_label}; now={stamp}"

    if wd == 5 and SAT_WHITELIST_START <= hhmm < SAT_WHITELIST_END:
        return True, f"Sat 09:30-13:30 TW whitelist ({stamp})"

    if wd == 6 and SUN_WHITELIST_START <= hhmm < SUN_WHITELIST_END:
        if not allow_sunday:
            return False, f"BLOCKED Sunday ({stamp}): pass --allow-sunday with --sunday-drain-proof (drain PAUSED)"
        ok, detail = verify_sunday_drain_paused_proof(sunday_drain_proof)
        if not ok:
            return False, f"BLOCKED Sunday ({stamp}): {detail}"
        return True, f"Sun 09:30-13:30 TW whitelist + {detail} ({stamp})"

    return False, f"OUTSIDE weekend whitelist (09:30-13:30 TW); now={stamp}"


def validate_output_dir(out_dir: Path, *, local_mode: bool = False) -> Path:
    resolved = str(out_dir.resolve())
    if not local_mode:
        if resolved.startswith(("/tmp", "/private/tmp", "/var/tmp")):
            raise ValueError(f"Refusing to write remote export data under temp dir: {resolved}")
        vol_prefix = os.environ.get("CLOUDSQL_EXPORT_VOLUME_PREFIX", DEFAULT_ALLOWED_VOLUME_PREFIX)
        if vol_prefix and not resolved.startswith(vol_prefix):
            raise ValueError(f"Refusing to write remote export data outside {vol_prefix}: {resolved}")
    return out_dir


def is_overload_error(text: str) -> bool:
    low = (text or "").lower()
    return any(tok in low for tok in OVERLOAD_TOKENS)


def _extract_json_error_text(payload: Any) -> str:
    """Extract error fields from wrangler JSON payload; NEVER inspects query `results` rows."""
    parts: list[str] = []

    def _collect(obj: Any) -> None:
        if isinstance(obj, list):
            for item in obj:
                _collect(item)
        elif isinstance(obj, dict):
            for key in ("error", "errors", "messages", "cause", "name", "text", "message", "notes"):
                if key in obj and obj[key]:
                    val = obj[key]
                    parts.append(val if isinstance(val, str) else json.dumps(val, ensure_ascii=False))

    _collect(payload)
    return "\n".join(parts)


def run_wrangler_json(
    db_name: str,
    cwd: Path,
    sql: str,
    *,
    local_mode: bool = False,
    persist_to: Path | None = None,
    config_path: Path | None = None,
    wrangler_bin: str | None = None,
    timeout_sec: int = DEFAULT_WRANGLER_TIMEOUT_SEC,
) -> tuple[str, list[dict[str, Any]], int]:
    """Execute one D1 query via wrangler --json (remote or --local for E2E tests)."""
    cmd = [wrangler_bin] if wrangler_bin else ["npx", "wrangler"]
    cmd.extend(["d1", "execute", db_name, "--local" if local_mode else "--remote", "--json", "--command", sql])
    if local_mode and persist_to is not None:
        cmd.extend(["--persist-to", str(persist_to)])
    if config_path is not None:
        cmd.extend(["--config", str(config_path)])

    try:
        proc = subprocess.run(
            cmd,
            cwd=str(cwd),
            capture_output=True,
            text=True,
            timeout=timeout_sec,
        )
    except subprocess.TimeoutExpired as exc:
        err = {
            "event": "wrangler_timeout",
            "db_name": db_name,
            "timeout_sec": exc.timeout,
            "stderr_excerpt": sanitize_log_text(_coerce_text(exc.stderr))[:300],
        }
        raise WranglerTimeoutError(json.dumps(err, ensure_ascii=False)) from exc

    stderr_text = _coerce_text(proc.stderr)
    stdout_text = _coerce_text(proc.stdout)

    if is_overload_error(stderr_text):
        raise OverloadAbortError(
            f"D1 overload/5xx on stderr — aborting (0 retries): {sanitize_log_text(stderr_text)[:400]}"
        )

    parsed_payload: Any = None
    json_ok = False
    if stdout_text.strip():
        try:
            parsed_payload = json.loads(stdout_text)
            json_ok = True
        except json.JSONDecodeError:
            json_ok = False

    if proc.returncode != 0:
        err_text = _extract_json_error_text(parsed_payload) if json_ok else stdout_text
        bundle = f"{stderr_text}\n{err_text}".strip()
        if is_overload_error(bundle):
            raise OverloadAbortError(
                f"D1 overload/5xx (rc={proc.returncode}) — aborting (0 retries): {sanitize_log_text(bundle)[:400]}"
            )
        raise RuntimeError(f"wrangler d1 execute failed (rc={proc.returncode}): {sanitize_log_text(bundle)[:400]}")

    if not json_ok:
        if is_overload_error(stdout_text):
            raise OverloadAbortError(
                f"D1 overload/5xx non-JSON — aborting (0 retries): {sanitize_log_text(stdout_text)[:400]}"
            )
        raise RuntimeError(f"wrangler d1 execute returned invalid JSON: {sanitize_log_text(stdout_text)[:400]}")

    entry = parsed_payload[0] if isinstance(parsed_payload, list) and parsed_payload else parsed_payload
    if not isinstance(entry, dict):
        raise RuntimeError(f"Unexpected D1 JSON payload type: {type(entry).__name__}")

    err_fields = _extract_json_error_text(parsed_payload)
    if not entry.get("success", False) or err_fields:
        if is_overload_error(err_fields):
            raise OverloadAbortError(
                f"D1 overload/5xx payload — aborting (0 retries): {sanitize_log_text(err_fields)[:400]}"
            )
        if not entry.get("success", False):
            raise RuntimeError(f"D1 query unsuccessful: {sanitize_log_text(err_fields or str(entry))[:300]}")

    rows = entry.get("results") or []
    rows_read = int((entry.get("meta") or {}).get("rows_read") or len(rows))
    return stdout_text, rows, rows_read


@contextmanager
def acquire_serial_lock(lock_path: Path, *, local_mode: bool = False) -> Iterator[None]:
    """Non-blocking exclusive advisory lock preventing concurrent D1 exports (exit 5)."""
    validate_output_dir(lock_path.parent, local_mode=local_mode)
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    fh = lock_path.open("a+", encoding="utf-8")
    try:
        try:
            fcntl.flock(fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise ConcurrentExportError(f"Serial D1 export lock held: {lock_path}") from exc
        yield
    finally:
        try:
            fcntl.flock(fh.fileno(), fcntl.LOCK_UN)
        finally:
            fh.close()


def save_raw_explain(out_dir: Path, db_name: str, table_name: str, raw_payload: str, *, local_mode: bool = False) -> Path:
    validate_output_dir(out_dir, local_mode=local_mode)
    explain_dir = out_dir / "explain"
    explain_dir.mkdir(parents=True, exist_ok=True)
    target = explain_dir / f"{_sanitize_filename_part(db_name)}_{_sanitize_filename_part(table_name)}.json"
    tmp = target.with_suffix(".json.tmp")
    tmp.write_text(raw_payload, encoding="utf-8")
    tmp.replace(target)
    return target


def _write_json_atomic(path: Path, obj: dict[str, Any]) -> None:
    tmp = path.with_suffix(path.suffix + ".tmp")
    data = json.dumps(obj, indent=2, ensure_ascii=False) + "\n"
    with tmp.open("w", encoding="utf-8") as fh:
        fh.write(data)
        fh.flush()
        os.fsync(fh.fileno())
    tmp.replace(path)


def load_export_state(state_path: Path, domain: str, db_name: str) -> dict[str, Any]:
    if state_path.exists():
        data = json.loads(state_path.read_text(encoding="utf-8"))
        if isinstance(data, dict) and isinstance(data.get("tables"), dict):
            return data
    return {
        "schema": "stockvision-cloudsql-d1-export-state-v1",
        "domain": domain,
        "db_name": db_name,
        "started_at_utc": dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds"),
        "tables": {},
    }


def export_domain(
    *,
    logical_schema: dict[str, Any],
    db_name: str,
    out_dir: Path,
    exclusions: dict[str, Any],
    lock_path: Path = DEFAULT_SERIAL_LOCK_PATH,
    wrangler_cwd: Path = DEFAULT_WRANGLER_CWD,
    local_mode: bool = False,
    persist_to: Path | None = None,
    config_path: Path | None = None,
    wrangler_bin: str | None = None,
    dry_run: bool = False,
    allow_sunday: bool = False,
    sunday_drain_proof: Path | None = None,
    skip_window_for_local: bool = False,
    sleep_sec: float = 0.8,
    page_size_override: int | None = None,
    max_rows_read_budget: int | None = None,
    selected_tables: list[str] | None = None,
    timeout_sec: int = DEFAULT_WRANGLER_TIMEOUT_SEC,
    now_fn: Callable[[], dt.datetime] = now_tw_clock,
    query_fn: Callable[[str], tuple[str, list[dict[str, Any]], int]] | None = None,
    on_page_committed: Callable[[str, int], None] | None = None,
) -> dict[str, Any]:
    """Export all non-excluded tables in `logical_schema` with full E2/B6/E3/A10 safety gates."""
    validate_output_dir(out_dir, local_mode=local_mode)
    if not local_mode and sleep_sec < MIN_SLEEP_SECONDS:
        raise ValueError(f"sleep_sec={sleep_sec} < MIN_SLEEP_SECONDS ({MIN_SLEEP_SECONDS})")

    domain = str(logical_schema["domain"])
    all_tables = [t for t in (logical_schema.get("tables") or []) if not is_table_excluded(domain, str(t["name"]), exclusions)]
    if selected_tables:
        wanted = set(selected_tables)
        all_tables = [t for t in all_tables if str(t["name"]) in wanted]
        missing = wanted - {str(t["name"]) for t in all_tables}
        if missing:
            raise ValueError(f"Unknown or excluded tables requested: {sorted(missing)}")

    def _check_window() -> None:
        if local_mode and skip_window_for_local:
            return
        ok, msg = check_export_window(
            now_tw=now_fn(),
            allow_sunday=allow_sunday,
            sunday_drain_proof=sunday_drain_proof,
        )
        if not ok:
            raise WindowClosedError(msg)

    def _exec(sql: str) -> tuple[str, list[dict[str, Any]], int]:
        if query_fn is not None:
            return query_fn(sql)
        return run_wrangler_json(
            db_name,
            wrangler_cwd,
            sql,
            local_mode=local_mode,
            persist_to=persist_to,
            config_path=config_path,
            wrangler_bin=wrangler_bin,
            timeout_sec=timeout_sec,
        )

    out_dir.mkdir(parents=True, exist_ok=True)
    state_path = out_dir / "export_state.json"
    watermarks_path = out_dir / "watermarks.json"

    with acquire_serial_lock(lock_path, local_mode=local_mode):
        _check_window()
        state = load_export_state(state_path, domain, db_name)
        total_rows_read_run = 0
        budget_ceiling = (2 * int(max_rows_read_budget)) if max_rows_read_budget is not None else None

        if dry_run:
            estimates: list[dict[str, Any]] = []
            for tmeta in all_tables:
                _check_window()
                tname = str(tmeta["name"])
                limit = page_size_override if page_size_override is not None else default_page_size_for_table(tmeta)
                limit = min(limit, MAX_WIDE_PAGE_SIZE if is_wide_json_table(tmeta) else MAX_GENERAL_PAGE_SIZE)
                validate_page_size(tmeta, limit)
                # Verify EXPLAIN first
                ex_sql = build_explain_sql(tmeta, limit)
                raw_ex, ex_rows, ex_rr = _exec(ex_sql)
                save_raw_explain(out_dir, db_name, tname, raw_ex, local_mode=local_mode)
                ex_details = verify_explain_plan(tmeta, ex_rows)
                total_rows_read_run += ex_rr

                if tmeta.get("without_rowid"):
                    estimates.append(
                        {
                            "table": tname,
                            "without_rowid": True,
                            "page_size": limit,
                            "estimated_rows_span": None,
                            "estimate_method": "without_rowid_pk_keyset_explain_verified",
                            "explain": ex_details,
                        }
                    )
                else:
                    # Estimate span via MIN(rowid)/MAX(rowid) — NEVER COUNT(*)!
                    mm_sql = f"SELECT MIN(rowid) AS min_rowid, MAX(rowid) AS max_rowid FROM {_safe_ident(tname)};"
                    _raw_mm, mm_rows, mm_rr = _exec(mm_sql)
                    total_rows_read_run += mm_rr
                    row0 = mm_rows[0] if mm_rows else {}
                    min_r = row0.get("min_rowid")
                    max_r = row0.get("max_rowid")
                    span = (int(max_r) - int(min_r) + 1) if (min_r is not None and max_r is not None) else 0
                    estimates.append(
                        {
                            "table": tname,
                            "without_rowid": False,
                            "page_size": limit,
                            "min_rowid": min_r,
                            "max_rowid": max_r,
                            "estimated_rows_span": span,
                            "estimate_method": "min_max_rowid",
                            "explain": ex_details,
                        }
                    )
            return {
                "mode": "dry_run",
                "domain": domain,
                "db_name": db_name,
                "tables_count": len(estimates),
                "rows_read_used": total_rows_read_run,
                "estimates": estimates,
            }

        for tmeta in all_tables:
            tname = str(tmeta["name"])
            without_rowid = bool(tmeta.get("without_rowid"))
            pks = pk_columns_of(tmeta) if without_rowid else []
            limit = page_size_override if page_size_override is not None else default_page_size_for_table(tmeta)
            limit = min(limit, MAX_WIDE_PAGE_SIZE if is_wide_json_table(tmeta) else MAX_GENERAL_PAGE_SIZE)
            validate_page_size(tmeta, limit)

            tstate = state["tables"].setdefault(
                tname,
                {
                    "without_rowid": without_rowid,
                    "pk_cols": [c["name"] for c in pks] if without_rowid else [],
                    "page_size": limit,
                    "last_rowid": 0,
                    "last_pk": None,
                    "rows": 0,
                    "pages": 0,
                    "rows_read": 0,
                    "jsonl_bytes": 0,
                    "done": False,
                },
            )
            if tstate.get("done") is True:
                continue

            _check_window()
            ex_sql = build_explain_sql(tmeta, limit)
            raw_ex, ex_rows, ex_rr = _exec(ex_sql)
            save_raw_explain(out_dir, db_name, tname, raw_ex, local_mode=local_mode)
            verify_explain_plan(tmeta, ex_rows)
            total_rows_read_run += ex_rr
            tstate["rows_read"] += ex_rr

            jsonl_path = out_dir / f"{tname}.jsonl"
            committed_bytes = int(tstate.get("jsonl_bytes") or 0)
            # Crash-safe SIGKILL recovery: truncate any uncommitted trailing bytes beyond state["jsonl_bytes"]
            if jsonl_path.exists():
                actual_size = jsonl_path.stat().st_size
                if actual_size > committed_bytes:
                    with jsonl_path.open("r+b") as tfh:
                        tfh.truncate(committed_bytes)
                        tfh.flush()
                        os.fsync(tfh.fileno())
                elif actual_size < committed_bytes:
                    raise RuntimeError(
                        f"Corrupt resume state for {tname}: file size {actual_size} < committed_bytes {committed_bytes}"
                    )
            else:
                if committed_bytes != 0:
                    raise RuntimeError(f"Missing {jsonl_path.name} with committed_bytes={committed_bytes}")
                jsonl_path.touch()

            while True:
                _check_window()
                if without_rowid:
                    sql = build_keyset_sql(tmeta, last_pk=tstate.get("last_pk"), limit=limit)
                else:
                    sql = build_keyset_sql(tmeta, last_rowid=int(tstate.get("last_rowid") or 0), limit=limit)

                _raw, rows, rows_read = _exec(sql)
                total_rows_read_run += rows_read
                tstate["rows_read"] += rows_read
                if budget_ceiling is not None and total_rows_read_run > budget_ceiling:
                    raise RowsReadBudgetError(
                        f"rows_read circuit breaker tripped: {total_rows_read_run} > 2x budget ({budget_ceiling})"
                    )

                if not rows:
                    tstate["done"] = True
                    tstate["completed_at_utc"] = dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds")
                    _write_json_atomic(state_path, state)
                    break

                # Append page atomically relative to export_state.json: flush + fsync BEFORE updating state
                with jsonl_path.open("ab") as fh:
                    for row in rows:
                        fh.write((json.dumps(row, ensure_ascii=False, separators=(",", ":")) + "\n").encode("utf-8"))
                    fh.flush()
                    os.fsync(fh.fileno())
                    new_size = fh.tell()

                if without_rowid:
                    last_row = rows[-1]
                    tstate["last_pk"] = [last_row[c["name"]] for c in pks]
                else:
                    tstate["last_rowid"] = int(rows[-1]["__d1_rowid"])

                tstate["rows"] = int(tstate["rows"]) + len(rows)
                tstate["pages"] = int(tstate["pages"]) + 1
                tstate["jsonl_bytes"] = new_size
                if len(rows) < limit:
                    tstate["done"] = True
                    tstate["completed_at_utc"] = dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds")
                _write_json_atomic(state_path, state)

                if on_page_committed is not None:
                    on_page_committed(tname, int(tstate["pages"]))

                if tstate["done"]:
                    break
                if sleep_sec > 0:
                    time.sleep(sleep_sec)

        watermarks = {
            "schema": "stockvision-cloudsql-d1-watermarks-v1",
            "domain": domain,
            "db_name": db_name,
            "updated_at_utc": dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds"),
            "tables": {
                tn: {
                    "without_rowid": ts["without_rowid"],
                    "max_rowid": None if ts["without_rowid"] else ts["last_rowid"],
                    "max_pk": ts["last_pk"] if ts["without_rowid"] else None,
                    "rows": ts["rows"],
                    "jsonl_bytes": ts["jsonl_bytes"],
                    "done": ts["done"],
                }
                for tn, ts in sorted(state["tables"].items())
            },
        }
        _write_json_atomic(watermarks_path, watermarks)
        return {
            "mode": "export",
            "domain": domain,
            "db_name": db_name,
            "tables_count": len(all_tables),
            "total_rows_read": total_rows_read_run,
            "state_path": str(state_path),
            "watermarks_path": str(watermarks_path),
        }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Card #684 (S0-5) generic 7-domain D1 keyset exporter.")
    parser.add_argument("--logical-schema", type=Path, required=True, help="SPEC §3 #3 logical schema JSON.")
    parser.add_argument("--db", required=True, help="D1 database name.")
    parser.add_argument("--exclusions", type=Path, default=None, help="Path to s1_exclusions.json.")
    parser.add_argument("--out-dir", type=Path, default=None, help="Output directory (external data disk for remote).")
    parser.add_argument("--lock-path", type=Path, default=DEFAULT_SERIAL_LOCK_PATH)
    parser.add_argument("--wrangler-cwd", type=Path, default=DEFAULT_WRANGLER_CWD)
    parser.add_argument("--wrangler-bin", default=None)
    parser.add_argument("--config", type=Path, default=None)
    parser.add_argument("--persist-to", type=Path, default=None)
    parser.add_argument("--local", action="store_true", help="Use wrangler --local (dev/E2E testing only).")
    parser.add_argument("--skip-window-for-local", action="store_true", help="Skip TW weekend guard ONLY with --local.")
    parser.add_argument("--dry-run", action="store_true", help="Run EXPLAIN + MIN/MAX(rowid) span estimate only.")
    parser.add_argument("--allow-sunday", action="store_true")
    parser.add_argument("--sunday-drain-proof", type=Path, default=None)
    parser.add_argument("--sleep-sec", type=float, default=0.8)
    parser.add_argument("--page-size", type=int, default=None)
    parser.add_argument("--max-rows-read-budget", type=int, default=None)
    parser.add_argument("--tables", default=None, help="Optional comma-separated table subset.")
    parser.add_argument("--timeout-sec", type=int, default=DEFAULT_WRANGLER_TIMEOUT_SEC)
    args = parser.parse_args(argv)

    logical_schema = json.loads(args.logical_schema.read_text(encoding="utf-8"))
    domain = str(logical_schema["domain"])
    out_dir = args.out_dir or (DEFAULT_OUT_ROOT / domain)
    exclusions = load_exclusions(args.exclusions)
    selected = [s.strip() for s in args.tables.split(",") if s.strip()] if args.tables else None

    try:
        res = export_domain(
            logical_schema=logical_schema,
            db_name=args.db,
            out_dir=out_dir,
            exclusions=exclusions,
            lock_path=args.lock_path,
            wrangler_cwd=args.wrangler_cwd,
            local_mode=args.local,
            persist_to=args.persist_to,
            config_path=args.config,
            wrangler_bin=args.wrangler_bin,
            dry_run=args.dry_run,
            allow_sunday=args.allow_sunday,
            sunday_drain_proof=args.sunday_drain_proof,
            skip_window_for_local=args.skip_window_for_local,
            sleep_sec=args.sleep_sec,
            page_size_override=args.page_size,
            max_rows_read_budget=args.max_rows_read_budget,
            selected_tables=selected,
            timeout_sec=args.timeout_sec,
        )
    except (OverloadAbortError, WranglerTimeoutError) as exc:
        sys.stderr.write(f"ABORT [exit={EXIT_TIMEOUT_OR_OVERLOAD}]: {sanitize_log_text(str(exc))}\n")
        return EXIT_TIMEOUT_OR_OVERLOAD
    except WindowClosedError as exc:
        sys.stderr.write(f"ABORT [exit={EXIT_WINDOW_CLOSED}]: {sanitize_log_text(str(exc))}\n")
        return EXIT_WINDOW_CLOSED
    except ExplainVerificationError as exc:
        sys.stderr.write(f"ABORT [exit={EXIT_EXPLAIN_FAILED}]: {sanitize_log_text(str(exc))}\n")
        return EXIT_EXPLAIN_FAILED
    except ConcurrentExportError as exc:
        sys.stderr.write(f"ABORT [exit={EXIT_LOCK_CONTENTION}]: {sanitize_log_text(str(exc))}\n")
        return EXIT_LOCK_CONTENTION
    except RowsReadBudgetError as exc:
        sys.stderr.write(f"ABORT [exit={EXIT_ROWS_READ_BUDGET}]: {sanitize_log_text(str(exc))}\n")
        return EXIT_ROWS_READ_BUDGET
    except Exception as exc:
        sys.stderr.write(f"ABORT [exit={EXIT_GENERAL_ERROR}]: {sanitize_log_text(str(exc))}\n")
        return EXIT_GENERAL_ERROR

    print(json.dumps(res, indent=2, ensure_ascii=False))
    return EXIT_OK


if __name__ == "__main__":
    sys.exit(main())
