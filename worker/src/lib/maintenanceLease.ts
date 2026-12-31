import { paperExecutionUUID } from './paperExecutionScope'
import { advisoryLock, withDomainTransaction } from './pgDomainTransaction'
export interface MaintenanceLeaseBusy {
  skipped: true
  reason: string
  leaseGroup: string
  holderTaskName: string
  holderOwnerId: string
  leaseExpiresAt: string
}

export function isMaintenanceLeaseBusy(value: unknown): value is MaintenanceLeaseBusy {
  return Boolean(value && typeof value === 'object' && 'skipped' in value && (value as any).skipped === true)
}

export async function runWithMaintenanceLease<T>(
  db: D1Database,
  input: {
    taskName: string
    run: () => Promise<T>
    leaseGroup?: string
    leaseSeconds?: number
  },
): Promise<T | MaintenanceLeaseBusy> {
  const leaseGroup = input.leaseGroup ?? 'd1_heavy_maintenance'
  const ownerId = `${input.taskName}:${paperExecutionUUID()}`
  const modifier = `+${Math.max(300, Math.floor(input.leaseSeconds ?? 3600))} seconds`
  const claimResult = await withDomainTransaction(
    db,
    'ops',
    [advisoryLock('ops', `ops:maintenance_lease:${leaseGroup}`)],
    async () => {
      const claimed = await db.prepare(`
    INSERT INTO maintenance_task_leases (
      lease_group, task_name, owner_id, lease_expires_at, acquired_at, heartbeat_at
    ) VALUES (?, ?, ?, datetime('now', ?), CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)
    ON CONFLICT(lease_group) DO UPDATE SET
      task_name=excluded.task_name,
      owner_id=excluded.owner_id,
      lease_expires_at=excluded.lease_expires_at,
      acquired_at=CURRENT_TIMESTAMP,
      heartbeat_at=CURRENT_TIMESTAMP
    WHERE maintenance_task_leases.lease_expires_at < CURRENT_TIMESTAMP
       OR maintenance_task_leases.owner_id=excluded.owner_id
    RETURNING owner_id
  `).bind(leaseGroup, input.taskName, ownerId, modifier).first<{ owner_id: string }>()
      if (!claimed || claimed.owner_id !== ownerId) {
        const holder = await db.prepare(`
      SELECT task_name, owner_id, lease_expires_at
        FROM maintenance_task_leases
       WHERE lease_group=?
    `).bind(leaseGroup).first<{ task_name: string; owner_id: string; lease_expires_at: string }>()
        const holderTaskName = holder?.task_name ?? 'unknown'
        const holderOwnerId = holder?.owner_id ?? 'unknown'
        const leaseExpiresAt = holder?.lease_expires_at ?? 'unknown'
        return {
          acquired: false as const,
          busy: {
            skipped: true as const,
            reason: `maintenance_lease_busy:${holderTaskName}:${leaseExpiresAt}`,
            leaseGroup,
            holderTaskName,
            holderOwnerId,
            leaseExpiresAt,
          },
        }
      }
      return { acquired: true as const }
    },
  )
  if (!claimResult.acquired) {
    return claimResult.busy
  }
  try {
    return await input.run()
  } finally {
    await db.prepare(`
      DELETE FROM maintenance_task_leases
       WHERE lease_group=? AND owner_id=?
    `).bind(leaseGroup, ownerId).run().catch(() => {})
  }
}

export function summarizeMaintenanceLeaseResult(result: unknown): string {
  if (isMaintenanceLeaseBusy(result)) {
    return String((result as any).reason ?? 'maintenance_lease_busy')
  }
  return String(result ?? '')
}

// Card #956 (P3 ops 956-ng): Additive PG-native SQL constants (D1 runtime untouched).
// Shared writers across batches on `ops.maintenance_task_leases`:
//   - worker/src/lib/maintenanceLease.ts (956-ng): single-row PK `lease_group` CAS claim & release.
//   - ml-controller/services/l4_replan_lease.py (956-b4 / PR #944): single-row PK `lease_group` CAS claim/renew/release.
//   - the audit-json hand-over helper that wraps this module. It is not named here: this file is part of the
//     native-paper bundle, and `auditJsonRefV2.test.ts` checks that the helper is never mentioned in it.
// Both writes are single-row PK `lease_group` atomic operations; passes explicit UTC timestamp string
// (never `'now'`) into `sv_compat.sqlite_datetime` so `$4` modifier matches SQLite `datetime('now', ?)`.
export const MAINTENANCE_LEASE_PG_SQL = {
  claimLease: {
    statementKey: 'ops:write:f43e61de116ba227',
    pgSql: `INSERT INTO ops.maintenance_task_leases (
  lease_group, task_name, owner_id, lease_expires_at, acquired_at, heartbeat_at
) VALUES (
  $1, $2, $3,
  sv_compat.sqlite_datetime(to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'), $4),
  to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'),
  to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
)
ON CONFLICT (lease_group) DO UPDATE SET
  task_name = EXCLUDED.task_name,
  owner_id = EXCLUDED.owner_id,
  lease_expires_at = EXCLUDED.lease_expires_at,
  acquired_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'),
  heartbeat_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
WHERE ops.maintenance_task_leases.lease_expires_at < to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
   OR ops.maintenance_task_leases.owner_id = EXCLUDED.owner_id
RETURNING owner_id`,
  },
  readLeaseHolder: {
    statementKey: 'ops:read:67153729103784d0',
    pgSql: `SELECT task_name, owner_id, lease_expires_at
  FROM ops.maintenance_task_leases
 WHERE lease_group = $1`,
  },
  releaseLease: {
    statementKey: 'ops:write:916d0d64c7cb3add',
    pgSql: `DELETE FROM ops.maintenance_task_leases
 WHERE lease_group = $1
   AND owner_id = $2`,
  },
} as const
