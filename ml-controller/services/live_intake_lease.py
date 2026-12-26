"""Card #964 (W1): Execution-DB distributed lease for POST /live/intake/run.

Coordinates concurrent intake passes across multiple Cloud Run controller instances
using the execution domain D1 table ``live_intake_lease_v1`` (never process memory).

Semantics (SPEC W1):
- Lease TTL is 90 seconds.
- When an active, unexpired lease exists, overlapping requests return ``already_running``
  without starting a second pass.
- When an active lease has expired (>90s, meaning the previous pass died mid-flight),
  the caller atomically takes over the lease with ``expired_takeover=True``; that
  takeover pass MUST run reconcile-only (0 new orders), and releasing the lease to
  ``idle`` allows the next pass to resume normal submission.
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any, Callable, Mapping

LEASE_KEY = "live_intake_runner"
DEFAULT_LEASE_TTL_SECONDS = 90.0


def _to_utc(dt: datetime) -> datetime:
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def _parse_iso(value: Any) -> datetime | None:
    if not isinstance(value, str) or not value.strip():
        return None
    text = value.strip()
    if text.endswith("Z"):
        text = f"{text[:-1]}+00:00"
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError:
        return None
    return _to_utc(parsed)


@dataclass(frozen=True)
class LeaseAcquisition:
    acquired: bool
    holder_id: str
    already_running: bool = False
    expired_takeover: bool = False
    reason: str | None = None


class D1IntakeLease:
    """Execution-DB backed distributed lease on ``live_intake_lease_v1``."""

    def __init__(
        self,
        *,
        query: Callable[..., list[Mapping[str, Any]]] | None = None,
        execute: Callable[..., Any] | None = None,
        now: Callable[[], datetime] | None = None,
        ttl_seconds: float = DEFAULT_LEASE_TTL_SECONDS,
    ) -> None:
        if (query is None) != (execute is None):
            raise ValueError("both_live_intake_lease_transports_required")
        if query is None:
            from services.d1_domain_client import D1DataDomain, DomainD1Client

            client = DomainD1Client(D1DataDomain.EXECUTION, require_specific=True)
            query, execute = client.query, client.execute
        self._query = query
        self._execute = execute
        self._now = now or (lambda: datetime.now(timezone.utc))
        self._ttl_seconds = float(ttl_seconds)

    def _read_row(self) -> dict[str, Any] | None:
        rows = self._query(
            "SELECT lease_key,holder_id,state,acquired_at,expires_at,expired_takeover,"
            "last_success_at,last_status,updated_at "
            "FROM live_intake_lease_v1 WHERE lease_key=?",
            [LEASE_KEY],
            5.0,
        )
        return dict(rows[0]) if rows else None

    def acquire(self, holder_id: str | None = None) -> LeaseAcquisition:
        """Atomically acquire the runner lease or report already_running / expired_takeover."""
        holder = (holder_id or f"intake-{uuid.uuid4().hex}").strip()[:128]
        current = _to_utc(self._now())
        now_iso = current.isoformat()
        expires_iso = (current + timedelta(seconds=self._ttl_seconds)).isoformat()

        # First-ever seed insert (atomic via PRIMARY KEY + ON CONFLICT DO NOTHING).
        self._execute(
            "INSERT INTO live_intake_lease_v1 "
            "(lease_key,holder_id,state,acquired_at,expires_at,expired_takeover,writer,updated_at) "
            "VALUES (?,?,?,?,?,?,?,?) ON CONFLICT(lease_key) DO NOTHING",
            [LEASE_KEY, holder, "active", now_iso, expires_iso, 0, "live_intake", now_iso],
            5.0,
        )
        row = self._read_row()
        if row is None:
            return LeaseAcquisition(acquired=False, holder_id=holder, reason="live_intake_lease_unreadable")
        if row["holder_id"] == holder and row["state"] == "active" and row["acquired_at"] == now_iso:
            return LeaseAcquisition(acquired=True, holder_id=holder, expired_takeover=False)

        row_state = str(row.get("state") or "")
        row_holder = str(row.get("holder_id") or "")
        row_expires = _parse_iso(row.get("expires_at"))

        if row_state == "active":
            if row_expires is not None and row_expires > current:
                return LeaseAcquisition(
                    acquired=False,
                    holder_id=holder,
                    already_running=True,
                    reason="already_running",
                )
            # Active lease expired (>90s): atomic CAS takeover into reconcile-only mode.
            self._execute(
                "UPDATE live_intake_lease_v1 "
                "SET holder_id=?, state='active', acquired_at=?, expires_at=?, "
                "    expired_takeover=1, updated_at=? "
                "WHERE lease_key=? AND holder_id=? AND state='active' AND expires_at=?",
                [holder, now_iso, expires_iso, now_iso, LEASE_KEY, row_holder, str(row.get("expires_at") or "")],
                5.0,
            )
            after = self._read_row()
            if after is not None and after.get("holder_id") == holder and after.get("state") == "active":
                return LeaseAcquisition(
                    acquired=True,
                    holder_id=holder,
                    expired_takeover=True,
                    reason="expired_lease_takeover_reconcile_only",
                )
            return LeaseAcquisition(
                acquired=False,
                holder_id=holder,
                already_running=True,
                reason="already_running",
            )

        if row_state == "idle":
            # Normal transition from idle -> active via CAS on prior holder + updated_at.
            self._execute(
                "UPDATE live_intake_lease_v1 "
                "SET holder_id=?, state='active', acquired_at=?, expires_at=?, "
                "    expired_takeover=0, updated_at=? "
                "WHERE lease_key=? AND holder_id=? AND state='idle' AND updated_at=?",
                [holder, now_iso, expires_iso, now_iso, LEASE_KEY, row_holder, str(row.get("updated_at") or "")],
                5.0,
            )
            after = self._read_row()
            if after is not None and after.get("holder_id") == holder and after.get("state") == "active":
                return LeaseAcquisition(acquired=True, holder_id=holder, expired_takeover=False)
            return LeaseAcquisition(
                acquired=False,
                holder_id=holder,
                already_running=True,
                reason="already_running",
            )

        return LeaseAcquisition(acquired=False, holder_id=holder, reason="live_intake_lease_state_invalid")

    def release(self, holder_id: str, *, status: str, succeeded: bool) -> None:
        """Release the lease back to idle (fenced by holder_id) and stamp last_success_at on success."""
        now_iso = _to_utc(self._now()).isoformat()
        success_stamp = now_iso if succeeded else None
        self._execute(
            "UPDATE live_intake_lease_v1 "
            "SET state='idle', expired_takeover=0, "
            "    last_success_at=COALESCE(?, last_success_at), "
            "    last_status=?, updated_at=? "
            "WHERE lease_key=? AND holder_id=?",
            [success_stamp, str(status or "unknown")[:64], now_iso, LEASE_KEY, holder_id],
            5.0,
        )
