import {
  evaluateBoundedLosses,
  loadP5Held,
  loadP5WindowRows,
  p5WindowSessions,
  type P5LossGuardPolicy,
} from './riskChecks/p5Losses'
import { paperAccountHeadLock, withDomainTransaction } from './pgDomainTransaction'

export { p5WindowSessions }

export interface P5RecoveryCircuit {
  positionScales?: unknown
  lossGuard?: P5LossGuardPolicy
}

export interface P5RecoveryWindow {
  sessions: string[]
}

export interface P5RecoveryRequest {
  request_id: string
  last_order_id: number
  cutoff_sell_id: number
  previous_rearm_id: number
  incident_ref: string
  repair_version: string
  validation_ref: string
  validation_sha256: string
  approved_by: string
}

const evidenceFields = ['request_id', 'incident_ref', 'repair_version', 'validation_ref', 'validation_sha256', 'approved_by'] as const

// Card #957 (P4 paper Phase 1 Batch 1): PG-native SQL constants (not wired into live flow).
// Concurrency Lock Contract (SPEC「同時寫入的規則」#2–#4): PG transactions executing
// `PAPER_P5_RECOVERY_INSERT_REARM_CAS_PG_SQL` MUST first run `PAPER_P5_RECOVERY_LOCK_TIMEOUT_PG_SQL`
// and `PAPER_P5_RECOVERY_HEAD_FOR_UPDATE_PG_SQL` as standalone first statements to serialize
// against concurrent orders/rearms (Phase 2 wiring must also handle PG 23505 UniqueViolation on
// `UNIQUE(account_id, cutoff_sell_id)` as a defense-in-depth safeguard).
export const PAPER_P5_RECOVERY_LOCK_TIMEOUT_PG_SQL = "SET LOCAL lock_timeout = '5s'"

export const PAPER_P5_RECOVERY_HEAD_FOR_UPDATE_PG_SQL =
  'SELECT plan_id FROM paper.l4_portfolio_head_v1 WHERE account_id = $1 FOR UPDATE'

export const PAPER_P5_RECOVERY_ANCHOR_PG_SQL = `SELECT
    COALESCE((SELECT MAX(id) FROM paper.paper_orders WHERE account_id = $1), 0) AS last_order_id,
    COALESCE((SELECT MAX(id) FROM paper.paper_orders WHERE account_id = $2 AND side = 'sell'), 0) AS cutoff_sell_id,
    COALESCE((SELECT MAX(id) FROM paper.paper_p5_rearms_v1 WHERE account_id = $3), 0) AS previous_rearm_id,
    COALESCE((SELECT MAX(cutoff_sell_id) FROM paper.paper_p5_rearms_v1 WHERE account_id = $4), 0) AS active_cutoff_sell_id`

export const PAPER_P5_RECOVERY_REARM_BY_REQUEST_PG_SQL =
  'SELECT id, request_id, account_id, cutoff_sell_id, last_order_id, previous_rearm_id, ' +
  'incident_ref, repair_version, validation_ref, validation_sha256, approved_by, created_at ' +
  'FROM paper.paper_p5_rearms_v1 WHERE request_id = $1'

export const PAPER_P5_RECOVERY_INSERT_REARM_CAS_PG_SQL = `INSERT INTO paper.paper_p5_rearms_v1
    (request_id, account_id, cutoff_sell_id, last_order_id, previous_rearm_id, incident_ref, repair_version, validation_ref, validation_sha256, approved_by)
    SELECT $1, $2, $3, $4, $5, $6, $7, $8, $9, $10 WHERE
    (SELECT COALESCE(MAX(id), 0) FROM paper.paper_orders WHERE account_id = $11) = $12 AND
    (SELECT COALESCE(MAX(id), 0) FROM paper.paper_p5_rearms_v1 WHERE account_id = $13) = $14
    ON CONFLICT (request_id) DO NOTHING`

export async function previewP5Recovery(
  db: D1Database,
  accountId: number,
  circuit: P5RecoveryCircuit,
  window?: P5RecoveryWindow,
) {
  const anchor = await db.prepare(`SELECT
    COALESCE((SELECT MAX(id) FROM paper_orders WHERE account_id=?),0) AS last_order_id,
    COALESCE((SELECT MAX(id) FROM paper_orders WHERE account_id=? AND side='sell'),0) AS cutoff_sell_id,
    COALESCE((SELECT MAX(id) FROM paper_p5_rearms_v1 WHERE account_id=?),0) AS previous_rearm_id,
    COALESCE((SELECT MAX(cutoff_sell_id) FROM paper_p5_rearms_v1 WHERE account_id=?),0) AS active_cutoff_sell_id`)
    .bind(accountId, accountId, accountId, accountId).first<{
      last_order_id: number; cutoff_sell_id: number; previous_rearm_id: number; active_cutoff_sell_id: number
    }>()
  if (!anchor) throw new Error('p5_recovery_anchor_unavailable')
  if (!circuit?.lossGuard) throw new Error('p5_recovery_loss_guard_missing')
  if (!window?.sessions?.length) throw new Error('p5_recovery_window_sessions_required')
  const rows = await loadP5WindowRows(db, accountId, window, { maxSellId: anchor.cutoff_sell_id })
  const held = await loadP5Held(db, accountId)
  const evidence = evaluateBoundedLosses(rows, held, window.sessions, circuit.lossGuard)
  if (rows.length === 1000) throw new Error('p5_window_coverage_limit')
  return {
    account_id: accountId, ...anchor,
    rule: 'loss_guard_window' as const,
    summary: {
      losses: evidence.losses,
      total: evidence.total,
      ageSessions: evidence.ageSessions,
      channel: evidence.channel,
      netPnl: evidence.netPnl,
    },
    policy: 'circuit.lossGuard',
    p5_halted: false,
    p5_triggered: evidence.triggered,
    position_scale: evidence.triggered ? circuit.lossGuard.scale : 1,
  }
}

/** Operator attests reviewed repair evidence; this is not an automated NAV/model approval. */
export async function applyP5Recovery(
  db: D1Database,
  accountId: number,
  request: P5RecoveryRequest,
  circuit: P5RecoveryCircuit,
  window?: P5RecoveryWindow,
) {
  for (const field of evidenceFields) {
    if (typeof request[field] !== 'string' || !request[field].trim() || request[field].length > 1000) {
      throw new Error('p5_recovery_missing_or_invalid_evidence:' + field)
    }
  }
  if (!/^[a-f0-9]{64}$/.test(request.validation_sha256)) throw new Error('p5_recovery_invalid_validation_sha256')
  for (const field of ['last_order_id', 'cutoff_sell_id', 'previous_rearm_id'] as const) {
    if (!Number.isSafeInteger(request[field]) || request[field] < 0) throw new Error('p5_recovery_invalid_anchor')
  }
  const values = [request.request_id, accountId, request.cutoff_sell_id, request.last_order_id,
    request.previous_rearm_id, request.incident_ref, request.repair_version, request.validation_ref,
    request.validation_sha256, request.approved_by]
  const columns = ['request_id', 'account_id', 'cutoff_sell_id', 'last_order_id', 'previous_rearm_id',
    'incident_ref', 'repair_version', 'validation_ref', 'validation_sha256', 'approved_by']
  return await withDomainTransaction(
    db,
    'paper',
    [paperAccountHeadLock(accountId)],
    async () => {
  const existing = await db.prepare('SELECT * FROM paper_p5_rearms_v1 WHERE request_id=?')
    .bind(request.request_id).first<Record<string, unknown>>()
  if (existing) {
    if (!columns.every((key, i) => existing[key] === values[i])) throw new Error('p5_recovery_request_id_conflict')
    return { written: false, receipt: existing }
  }
  const preview = await previewP5Recovery(db, accountId, circuit, window)
  // Optional operator acknowledgement can reset the sizing epoch, not a hard halt.
  if (!preview.p5_triggered) throw new Error('p5_recovery_not_triggered')
  if (preview.last_order_id !== request.last_order_id || preview.cutoff_sell_id !== request.cutoff_sell_id
    || preview.previous_rearm_id !== request.previous_rearm_id) throw new Error('p5_recovery_stale_preview')
  // Single atomic conditional INSERT: intervening orders or another re-arm invalidate this approval.
  const inserted = await db.prepare(`INSERT INTO paper_p5_rearms_v1 (${columns.join(',')})
    SELECT ?,?,?,?,?,?,?,?,?,? WHERE
    (SELECT COALESCE(MAX(id),0) FROM paper_orders WHERE account_id=?)=? AND
    (SELECT COALESCE(MAX(id),0) FROM paper_p5_rearms_v1 WHERE account_id=?)=?
    ON CONFLICT(request_id) DO NOTHING`)
    .bind(...values, accountId, request.last_order_id, accountId, request.previous_rearm_id).run()
  const receipt = await db.prepare('SELECT * FROM paper_p5_rearms_v1 WHERE request_id=?')
    .bind(request.request_id).first<Record<string, unknown>>()
  if (!receipt) throw new Error('p5_recovery_stale_preview')
  if (!columns.every((key, i) => receipt[key] === values[i])) throw new Error('p5_recovery_request_id_conflict')
  return { written: Number(inserted.meta.changes) === 1, receipt }
    },
    { onLockTimeout: 'fail_fast' },
  )
}
