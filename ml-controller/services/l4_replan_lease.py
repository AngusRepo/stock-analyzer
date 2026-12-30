"""Cross-instance L4 claim; independent of the caller's HTTP/Worker lifetime."""
from contextlib import contextmanager
import logging
from threading import Event, Thread
from uuid import uuid4

log = logging.getLogger(__name__)
GROUP = 'l4-replan-compute:1'


@contextmanager
def replan_claim(db, *, group=GROUP, task_name='l4-replan-compute'):
    owner = str(uuid4())
    claimed = db.query("""INSERT INTO maintenance_task_leases
        (lease_group,task_name,owner_id,lease_expires_at,acquired_at,heartbeat_at)
        VALUES (?,?,?,datetime('now','+600 seconds'),CURRENT_TIMESTAMP,CURRENT_TIMESTAMP)
        ON CONFLICT(lease_group) DO UPDATE SET owner_id=excluded.owner_id,
          lease_expires_at=excluded.lease_expires_at,acquired_at=CURRENT_TIMESTAMP,heartbeat_at=CURRENT_TIMESTAMP
        WHERE maintenance_task_leases.lease_expires_at < CURRENT_TIMESTAMP
          OR maintenance_task_leases.owner_id=excluded.owner_id
        RETURNING owner_id""", [group, task_name, owner])
    if not claimed or claimed[0]['owner_id'] != owner:
        yield None
        return
    stop = Event()
    lost = Event()

    def renew():
        rows = db.query("""UPDATE maintenance_task_leases
            SET lease_expires_at=datetime('now','+600 seconds'),heartbeat_at=CURRENT_TIMESTAMP
            WHERE lease_group=? AND owner_id=? AND lease_expires_at>=CURRENT_TIMESTAMP
            RETURNING owner_id""", [group, owner])
        if not rows:
            raise RuntimeError('l4_replan_lease_lost')

    def heartbeat():
        while not stop.wait(60):
            try:
                renew()
            except Exception:
                lost.set()
                return

    def fence():
        if lost.is_set():
            raise RuntimeError('l4_replan_lease_lost')
        renew()

    thread = Thread(target=heartbeat, daemon=True)
    thread.start()
    try:
        yield fence
    finally:
        stop.set()
        thread.join(timeout=65)
        try:
            db.query('DELETE FROM maintenance_task_leases WHERE lease_group=? AND owner_id=? RETURNING owner_id', [group, owner])
        except Exception:
            log.warning('L4 claim release failed; bounded lease expiry will recover it')


# Card #956 (P3 ops 956-b4): Additive PG-native SQL constants (D1 runtime untouched).
# All 3 writes are single-row atomic PK (`lease_group`) operations with RETURNING owner_id.
PG_L4_REPLAN_LEASE_SQL = {
    "acquire_replan_lease": {
        "statement_key": "ops:write:dab98d6207e2c85a",
        "pg_sql": (
            "INSERT INTO ops.maintenance_task_leases "
            "(lease_group, task_name, owner_id, lease_expires_at, acquired_at, heartbeat_at) "
            "VALUES ($1, $2, $3, "
            "to_char((statement_timestamp() AT TIME ZONE 'UTC') + INTERVAL '600 seconds', 'YYYY-MM-DD HH24:MI:SS'), "
            "to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'), "
            "to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')) "
            "ON CONFLICT (lease_group) DO UPDATE SET "
            "owner_id = EXCLUDED.owner_id, "
            "lease_expires_at = EXCLUDED.lease_expires_at, "
            "acquired_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'), "
            "heartbeat_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS') "
            "WHERE ops.maintenance_task_leases.lease_expires_at < "
            "to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS') "
            "OR ops.maintenance_task_leases.owner_id = EXCLUDED.owner_id "
            "RETURNING owner_id"
        ),
    },
    "renew_replan_lease": {
        "statement_key": "ops:write:50b51f094e7a6ff3",
        "pg_sql": (
            "UPDATE ops.maintenance_task_leases "
            "SET lease_expires_at = to_char((statement_timestamp() AT TIME ZONE 'UTC') + INTERVAL '600 seconds', 'YYYY-MM-DD HH24:MI:SS'), "
            "heartbeat_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS') "
            "WHERE lease_group = $1 AND owner_id = $2 "
            "AND lease_expires_at >= to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS') "
            "RETURNING owner_id"
        ),
    },
    "release_replan_lease": {
        "statement_key": "ops:write:af4a6e8414c8e018",
        "pg_sql": (
            "DELETE FROM ops.maintenance_task_leases "
            "WHERE lease_group = $1 AND owner_id = $2 "
            "RETURNING owner_id"
        ),
    },
}
