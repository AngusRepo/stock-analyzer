import { advisoryLock, withDomainTransaction } from './pgDomainTransaction'
import { pgExecutorForDatabase } from './pgD1Adapter'

export type RetentionCursor = {
  policy_id: string
  dataset_id: string
  status: 'pending' | 'running' | 'cycle_complete' | 'error'
  cursor_date: string | null
  cursor_key: string | null
  cycle: number
  backlog_remaining: boolean
}

function nonNegativeInt(value: unknown): number {
  const number = Number(value)
  return Number.isFinite(number) ? Math.max(0, Math.floor(number)) : 0
}

export async function beginRetentionRun(
  db: D1Database,
  input: { runId: string; policyId: string; businessDate: string },
): Promise<void> {
  const pg = pgExecutorForDatabase(db)
  if (pg) {
    await pg.execute(RETENTION_RUN_LEDGER_PG_SQL.beginRun.pgSql, [input.runId, input.policyId, input.businessDate])
    return
  }
  await db.prepare(`
    INSERT INTO data_retention_runs(run_id, policy_id, business_date, status)
    VALUES (?, ?, ?, 'running')
    ON CONFLICT(run_id) DO UPDATE SET
      status='running', last_error=NULL, completed_at=NULL
  `).bind(input.runId, input.policyId, input.businessDate).run()
}

export async function loadRetentionCursor(
  db: D1Database,
  policyId: string,
  datasetId: string,
): Promise<RetentionCursor | null> {
  const pg = pgExecutorForDatabase(db)
  const row = pg
    ? ((await pg.query<Record<string, unknown>>(RETENTION_RUN_LEDGER_PG_SQL.loadCursor.pgSql, [policyId, datasetId])).rows[0] ?? null)
    : await db.prepare(`
    SELECT policy_id, dataset_id, status, cursor_date, cursor_key, cycle, backlog_remaining
      FROM data_retention_cursors
     WHERE policy_id=? AND dataset_id=?
  `).bind(policyId, datasetId).first<Record<string, unknown>>()
  if (!row) return null
  return {
    policy_id: String(row.policy_id),
    dataset_id: String(row.dataset_id),
    status: String(row.status) as RetentionCursor['status'],
    cursor_date: row.cursor_date == null ? null : String(row.cursor_date),
    cursor_key: row.cursor_key == null ? null : String(row.cursor_key),
    cycle: nonNegativeInt(row.cycle),
    backlog_remaining: Number(row.backlog_remaining ?? 0) === 1,
  }
}

export async function checkpointRetentionItem(
  db: D1Database,
  input: {
    runId: string
    policyId: string
    datasetId: string
    status: 'success' | 'error' | 'skipped'
    scannedRows?: number
    archivedRows?: number
    scrubbedRows?: number
    deletedRows?: number
    archivedBytes?: number
    cursorDate?: string | null
    cursorKey?: string | number | null
    backlogRemaining: boolean
    cycleComplete?: boolean
    /** Record the run item only; leave the dataset cursor (status, position, backlog) as it was. */
    preserveCursor?: boolean
    evidence?: Record<string, unknown>
    error?: string | null
  },
): Promise<void> {
  const scannedRows = nonNegativeInt(input.scannedRows)
  const archivedRows = nonNegativeInt(input.archivedRows)
  const scrubbedRows = nonNegativeInt(input.scrubbedRows)
  const deletedRows = nonNegativeInt(input.deletedRows)
  const archivedBytes = nonNegativeInt(input.archivedBytes)
  const cursorDate = input.cursorDate ?? null
  const cursorKey = input.cursorKey == null ? null : String(input.cursorKey)
  const cursorStatus = input.status === 'error'
    ? 'error'
    : input.cycleComplete
      ? 'cycle_complete'
      : 'running'

  const pg = pgExecutorForDatabase(db)
  if (pg) {
    const itemParams = [
      input.runId, input.datasetId, input.status, scannedRows, archivedRows, scrubbedRows,
      deletedRows, archivedBytes, cursorDate, cursorKey, input.backlogRemaining ? 1 : 0,
      JSON.stringify(input.evidence ?? {}), input.error?.slice(0, 1000) ?? null,
    ]
    const cursorParams = [
      input.policyId, input.datasetId, cursorStatus, cursorDate, cursorKey,
      input.cycleComplete ? 1 : 0, scannedRows, archivedRows, scrubbedRows, deletedRows,
      input.backlogRemaining ? 1 : 0, input.runId, input.error?.slice(0, 1000) ?? null,
    ]
    const stmts = [
      { sql: RETENTION_RUN_LEDGER_PG_SQL.checkpointRunItem.pgSql, params: itemParams },
      ...(input.preserveCursor ? [] : [{ sql: RETENTION_RUN_LEDGER_PG_SQL.checkpointCursor.pgSql, params: cursorParams }]),
    ]
    if (typeof pg.batch === 'function') {
      await pg.batch(stmts)
    } else if (typeof pg.transaction === 'function') {
      await pg.transaction(async (tx) => {
        for (const s of stmts) await tx.execute(s.sql, s.params)
      })
    } else {
      for (const s of stmts) await pg.execute(s.sql, s.params)
    }
    return
  }

  const statements = [
    db.prepare(`
      INSERT INTO data_retention_run_items(
        run_id, dataset_id, status, scanned_rows, archived_rows, scrubbed_rows,
        deleted_rows, archived_bytes, cursor_date, cursor_key, backlog_remaining,
        evidence_json, last_error
      ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
      ON CONFLICT(run_id,dataset_id) DO UPDATE SET
        status=excluded.status, scanned_rows=excluded.scanned_rows,
        archived_rows=excluded.archived_rows, scrubbed_rows=excluded.scrubbed_rows,
        deleted_rows=excluded.deleted_rows, archived_bytes=excluded.archived_bytes,
        cursor_date=excluded.cursor_date, cursor_key=excluded.cursor_key,
        backlog_remaining=excluded.backlog_remaining, evidence_json=excluded.evidence_json,
        last_error=excluded.last_error, completed_at=CURRENT_TIMESTAMP
    `).bind(
      input.runId, input.datasetId, input.status, scannedRows, archivedRows, scrubbedRows,
      deletedRows, archivedBytes, cursorDate, cursorKey, input.backlogRemaining ? 1 : 0,
      JSON.stringify(input.evidence ?? {}), input.error?.slice(0, 1000) ?? null,
    ),
    db.prepare(`
      INSERT INTO data_retention_cursors(
        policy_id, dataset_id, status, cursor_date, cursor_key, cycle,
        scanned_rows, archived_rows, scrubbed_rows, deleted_rows,
        backlog_remaining, last_run_id, last_error
      ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
      ON CONFLICT(policy_id,dataset_id) DO UPDATE SET
        status=excluded.status,
        cursor_date=CASE WHEN excluded.status='cycle_complete' THEN NULL ELSE excluded.cursor_date END,
        cursor_key=CASE WHEN excluded.status='cycle_complete' THEN NULL ELSE excluded.cursor_key END,
        cycle=data_retention_cursors.cycle + CASE WHEN excluded.status='cycle_complete' THEN 1 ELSE 0 END,
        scanned_rows=data_retention_cursors.scanned_rows+excluded.scanned_rows,
        archived_rows=data_retention_cursors.archived_rows+excluded.archived_rows,
        scrubbed_rows=data_retention_cursors.scrubbed_rows+excluded.scrubbed_rows,
        deleted_rows=data_retention_cursors.deleted_rows+excluded.deleted_rows,
        backlog_remaining=excluded.backlog_remaining,
        last_run_id=excluded.last_run_id, last_error=excluded.last_error,
        updated_at=CURRENT_TIMESTAMP
    `).bind(
      input.policyId, input.datasetId, cursorStatus, cursorDate, cursorKey,
      input.cycleComplete ? 1 : 0, scannedRows, archivedRows, scrubbedRows, deletedRows,
      input.backlogRemaining ? 1 : 0, input.runId, input.error?.slice(0, 1000) ?? null,
    ),
  ]
  await withDomainTransaction(
    db,
    'ops',
    [advisoryLock('ops', `ops:retention_cursor:${input.policyId}:${input.datasetId}`)],
    async () => {
      await db.batch(input.preserveCursor ? statements.slice(0, 1) : statements)
    },
  )
}

export async function finishRetentionRun(
  db: D1Database,
  input: {
    runId: string
    status: 'success' | 'error' | 'skipped'
    scannedRows?: number
    archivedRows?: number
    scrubbedRows?: number
    deletedRows?: number
    archivedBytes?: number
    error?: string | null
  },
): Promise<void> {
  const pg = pgExecutorForDatabase(db)
  if (pg) {
    await pg.execute(RETENTION_RUN_LEDGER_PG_SQL.finishRun.pgSql, [
      input.status,
      nonNegativeInt(input.scannedRows),
      nonNegativeInt(input.archivedRows),
      nonNegativeInt(input.scrubbedRows),
      nonNegativeInt(input.deletedRows),
      nonNegativeInt(input.archivedBytes),
      input.error?.slice(0, 1000) ?? null,
      input.runId,
    ])
    return
  }
  await db.prepare(`
    UPDATE data_retention_runs
       SET status=?, scanned_rows=?, archived_rows=?, scrubbed_rows=?, deleted_rows=?,
           archived_bytes=?, last_error=?, completed_at=CURRENT_TIMESTAMP
     WHERE run_id=?
  `).bind(
    input.status,
    nonNegativeInt(input.scannedRows),
    nonNegativeInt(input.archivedRows),
    nonNegativeInt(input.scrubbedRows),
    nonNegativeInt(input.deletedRows),
    nonNegativeInt(input.archivedBytes),
    input.error?.slice(0, 1000) ?? null,
    input.runId,
  ).run()
}

/**
 * Card #956 (P3 `ops` Phase 1 Batch 1): Named PostgreSQL-native SQL constants.
 * Phase 1 ONLY — NOT wired into live execution flow; D1 SQL above remains byte-for-byte unchanged.
 */
export const RETENTION_RUN_LEDGER_PG_SQL = {
  beginRun: {
    statementKey: 'ops:write:a14b48512ceee39f',
    pgSql: `INSERT INTO ops.data_retention_runs (run_id, policy_id, business_date, status)
VALUES ($1, $2, $3, 'running')
ON CONFLICT (run_id) DO UPDATE SET
  status = 'running', last_error = NULL, completed_at = NULL`,
  },
  loadCursor: {
    statementKey: 'ops:read:e2bcbc54502b8eaf',
    pgSql: `SELECT policy_id, dataset_id, status, cursor_date, cursor_key, cycle, backlog_remaining
  FROM ops.data_retention_cursors
 WHERE policy_id = $1 AND dataset_id = $2`,
  },
  checkpointRunItem: {
    statementKey: 'ops:write:c87f659b85e3c462',
    pgSql: `INSERT INTO ops.data_retention_run_items (
  run_id, dataset_id, status, scanned_rows, archived_rows, scrubbed_rows,
  deleted_rows, archived_bytes, cursor_date, cursor_key, backlog_remaining,
  evidence_json, last_error
) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)
ON CONFLICT (run_id, dataset_id) DO UPDATE SET
  status = EXCLUDED.status,
  scanned_rows = EXCLUDED.scanned_rows,
  archived_rows = EXCLUDED.archived_rows,
  scrubbed_rows = EXCLUDED.scrubbed_rows,
  deleted_rows = EXCLUDED.deleted_rows,
  archived_bytes = EXCLUDED.archived_bytes,
  cursor_date = EXCLUDED.cursor_date,
  cursor_key = EXCLUDED.cursor_key,
  backlog_remaining = EXCLUDED.backlog_remaining,
  evidence_json = EXCLUDED.evidence_json,
  last_error = EXCLUDED.last_error,
  completed_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')`,
  },
  checkpointCursor: {
    statementKey: 'ops:write:db20dd2e9c73c24f',
    pgSql: `INSERT INTO ops.data_retention_cursors (
  policy_id, dataset_id, status, cursor_date, cursor_key, cycle,
  scanned_rows, archived_rows, scrubbed_rows, deleted_rows,
  backlog_remaining, last_run_id, last_error
) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)
ON CONFLICT (policy_id, dataset_id) DO UPDATE SET
  status = EXCLUDED.status,
  cursor_date = CASE WHEN EXCLUDED.status = 'cycle_complete' THEN NULL ELSE EXCLUDED.cursor_date END,
  cursor_key = CASE WHEN EXCLUDED.status = 'cycle_complete' THEN NULL ELSE EXCLUDED.cursor_key END,
  cycle = data_retention_cursors.cycle + CASE WHEN EXCLUDED.status = 'cycle_complete' THEN 1 ELSE 0 END,
  scanned_rows = data_retention_cursors.scanned_rows + EXCLUDED.scanned_rows,
  archived_rows = data_retention_cursors.archived_rows + EXCLUDED.archived_rows,
  scrubbed_rows = data_retention_cursors.scrubbed_rows + EXCLUDED.scrubbed_rows,
  deleted_rows = data_retention_cursors.deleted_rows + EXCLUDED.deleted_rows,
  backlog_remaining = EXCLUDED.backlog_remaining,
  last_run_id = EXCLUDED.last_run_id,
  last_error = EXCLUDED.last_error,
  updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')`,
  },
  finishRun: {
    statementKey: 'ops:write:a2bc80e6c6f4dc3a',
    pgSql: `UPDATE ops.data_retention_runs
   SET status = $1, scanned_rows = $2, archived_rows = $3, scrubbed_rows = $4,
       deleted_rows = $5, archived_bytes = $6, last_error = $7,
       completed_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
 WHERE run_id = $8`,
  },
} as const
