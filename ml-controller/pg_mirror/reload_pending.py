"""Shared `reload_pending` reader for Cloud SQL Stage 1 (SPEC §13-3, §14-5; CR r4 F4).

Single-source implementation matching `#751` `scripts/cloudsql/pg_mirror_activate.py`
(`_pg_query_active_reload_pending`) so S1-5 parity and S1-6 activation/gap-reload
evaluate the exact same `sv_mirror.parity_runs_v1` `__reload_pending__` / `__kill_switch__`
state plus any unresolved `needs_weekend_reload` entries in `sv_mirror.reconcile_queue_v1`.

Security & fail-closed invariants (SPEC §14-5, SECURITY_REVIEW S-F):
  - Returns strictly sanitized metadata (`run_id`, UTC ISO timestamp, sanitized table names,
    or short `read_error` class) — never raw SQL, DSNs, or raw PG exception messages.
  - Any query/parse error returns a non-null fail-closed state (`active: True`,
    `read_error: <class>`) so parity ALWAYS sets `acceptance = False`.
"""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
import json
import logging
import re
from typing import Any

logger = logging.getLogger("pg_mirror.reload_pending")

DEFAULT_MIRROR_SCHEMA = "sv_mirror"
MAX_PENDING_TABLES_IN_SUMMARY = 20

_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_TS_RE = re.compile(
    r"^(\d{4}-\d{2}-\d{2})[T ](\d{2}:\d{2}:\d{2})(?:\.(\d{1,6})\d*)?(Z|[+-]\d{2}(?::?\d{2})?)?$"
)


class ReloadPendingReadError(RuntimeError):
    """Fail-closed error when `reload_pending` marker cannot be read or validated."""

    def __init__(self, error_class: str) -> None:
        self.error_class = error_class
        super().__init__(error_class)


def _safe_ident(name: str) -> str:
    if not isinstance(name, str) or not _IDENT_RE.fullmatch(name):
        raise ValueError("pg_mirror_unsafe_identifier")
    return name


def _q(ident: str) -> str:
    return f'"{_safe_ident(ident)}"'


def _parse_utc_ts(raw: Any) -> datetime:
    if isinstance(raw, datetime):
        return raw.replace(tzinfo=timezone.utc) if raw.tzinfo is None else raw.astimezone(timezone.utc)
    if not isinstance(raw, str):
        raise ReloadPendingReadError("reload_pending_invalid_timestamp")
    m = _TS_RE.match(raw.strip())
    if not m:
        raise ReloadPendingReadError("reload_pending_invalid_timestamp")
    date_part, time_part, frac_part, tz_part = m.groups()
    micro = int(frac_part.ljust(6, "0")) if frac_part else 0
    base = datetime.strptime(f"{date_part} {time_part}", "%Y-%m-%d %H:%M:%S").replace(microsecond=micro)
    if not tz_part or tz_part == "Z":
        return base.replace(tzinfo=timezone.utc)
    sign = 1 if tz_part[0] == "+" else -1
    digits = tz_part[1:].replace(":", "")
    hours = int(digits[:2])
    minutes = int(digits[2:4]) if len(digits) >= 4 else 0
    offset = timezone(timedelta(minutes=sign * (hours * 60 + minutes)))
    return base.replace(tzinfo=offset).astimezone(timezone.utc)


def _fmt_iso_utc(dt_val: datetime) -> str:
    return dt_val.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def query_active_reload_pending_marker(
    pg_conn: Any,
    *,
    mirror_schema: str = DEFAULT_MIRROR_SCHEMA,
) -> dict[str, Any] | None:
    """Return active `__reload_pending__` marker from `<mirror_schema>.parity_runs_v1`, or None.

    Mirrors `#751` `pg_mirror_activate._pg_query_active_reload_pending`:
      - Tracks latest `reload_pending` (`enable_at` required; missing/invalid fails closed).
      - Cleared only by a `reload_pending_cleared` (`cleared_at >= enable_at`) or a newer
        `kill_switch` (`killed_at >= enable_at`).
    """
    tbl = f"{_q(mirror_schema)}.{_q('parity_runs_v1')}"
    latest_pending: dict[str, Any] | None = None
    latest_pending_ts: datetime | None = None
    latest_cleared_ts: datetime | None = None
    latest_kill_ts: datetime | None = None

    with pg_conn.cursor() as cur:
        cur.execute(
            f"SELECT run_id, metrics_json, status FROM {tbl} "
            "WHERE table_name IN ('__reload_pending__', '__kill_switch__') "
            "ORDER BY run_date DESC, run_id DESC"
        )
        rows = cur.fetchall()

    for run_id, metrics_raw, _status in rows:
        if isinstance(metrics_raw, str):
            try:
                metrics = json.loads(metrics_raw)
            except ValueError as exc:
                raise ReloadPendingReadError("reload_pending_invalid_json") from exc
        elif isinstance(metrics_raw, dict):
            metrics = metrics_raw
        else:
            continue
        if not isinstance(metrics, dict):
            continue

        ev = str(metrics.get("event") or "").strip().lower()
        if ev == "reload_pending":
            if not metrics.get("enable_at"):
                raise ReloadPendingReadError("reload_pending_missing_enable_at")
            ts = _parse_utc_ts(metrics["enable_at"])
            if latest_pending_ts is None or ts > latest_pending_ts:
                latest_pending_ts = ts
                latest_pending = {
                    "run_id": str(run_id)[:128],
                    "enable_at": _fmt_iso_utc(ts),
                }
        elif ev == "reload_pending_cleared" and metrics.get("cleared_at"):
            ts = _parse_utc_ts(metrics["cleared_at"])
            if latest_cleared_ts is None or ts > latest_cleared_ts:
                latest_cleared_ts = ts
        elif ev == "kill_switch" and metrics.get("killed_at"):
            ts = _parse_utc_ts(metrics["killed_at"])
            if latest_kill_ts is None or ts > latest_kill_ts:
                latest_kill_ts = ts

    if latest_pending is None or latest_pending_ts is None:
        return None
    if latest_cleared_ts is not None and latest_cleared_ts >= latest_pending_ts:
        return None
    if latest_kill_ts is not None and latest_kill_ts >= latest_pending_ts:
        return None
    return latest_pending


def query_needs_weekend_reload_tables(
    pg_conn: Any,
    *,
    mirror_schema: str = DEFAULT_MIRROR_SCHEMA,
) -> list[str]:
    """Return sorted table names with unresolved `needs_weekend_reload` in `<mirror_schema>.reconcile_queue_v1`."""
    tbl = f"{_q(mirror_schema)}.{_q('reconcile_queue_v1')}"
    with pg_conn.cursor() as cur:
        cur.execute(
            f"SELECT DISTINCT table_name FROM {tbl} WHERE state = 'needs_weekend_reload' ORDER BY table_name"
        )
        rows = cur.fetchall()
    out: list[str] = []
    for row in rows:
        if not row:
            continue
        tname = str(row[0] or "").strip()
        if _IDENT_RE.fullmatch(tname) and tname not in out:
            out.append(tname)
    return out


def query_reload_pending_state(
    pg_conn: Any,
    *,
    mirror_schema: str = DEFAULT_MIRROR_SCHEMA,
) -> dict[str, Any] | None:
    """Fail-closed consolidated `reload_pending` check for parity acceptance gating (SPEC §14-5).

    Returns:
      - `None` ONLY when both `__reload_pending__` is verified inactive AND zero tables have
        `needs_weekend_reload` in `reconcile_queue_v1`.
      - Non-null sanitized dict (`active: True`) whenever a reload marker is active, any table
        needs weekend reload, or the PG query/validation fails (`read_error` set).
    """
    try:
        marker = query_active_reload_pending_marker(pg_conn, mirror_schema=mirror_schema)
        weekend_tables = query_needs_weekend_reload_tables(pg_conn, mirror_schema=mirror_schema)
    except ReloadPendingReadError as exc:
        if hasattr(pg_conn, "rollback"):
            try:
                pg_conn.rollback()
            except Exception:
                pass
        logger.error("[pg_mirror.reload_pending] read_failed error_class=%s", exc.error_class)
        return {
            "active": True,
            "marker_run_id": None,
            "enable_at": None,
            "needs_weekend_reload_tables": [],
            "needs_weekend_reload_truncated": 0,
            "read_error": exc.error_class,
        }
    except Exception as exc:
        if hasattr(pg_conn, "rollback"):
            try:
                pg_conn.rollback()
            except Exception:
                pass
        sqlstate = getattr(exc, "sqlstate", None)
        err_cls = (
            f"pg_{sqlstate}"
            if isinstance(sqlstate, str) and re.fullmatch(r"[0-9A-Z]{5}", sqlstate)
            else "reload_pending_read_failed"
        )
        logger.error("[pg_mirror.reload_pending] read_failed error_class=%s", err_cls)
        return {
            "active": True,
            "marker_run_id": None,
            "enable_at": None,
            "needs_weekend_reload_tables": [],
            "needs_weekend_reload_truncated": 0,
            "read_error": err_cls,
        }

    if marker is None and not weekend_tables:
        return None

    capped = weekend_tables[:MAX_PENDING_TABLES_IN_SUMMARY]
    return {
        "active": True,
        "marker_run_id": marker["run_id"] if marker else None,
        "enable_at": marker["enable_at"] if marker else None,
        "needs_weekend_reload_tables": capped,
        "needs_weekend_reload_truncated": max(0, len(weekend_tables) - len(capped)),
        "read_error": None,
    }
