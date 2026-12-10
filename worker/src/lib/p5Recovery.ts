import { type SellOrderRowForPnl } from './paperOrderAccounting'
import { getPrevTradingDay } from './paperMarketData'
import {
  evaluateBoundedLosses,
  P5_LOSS_POLICY,
  p5LossStreakScale,
  summarizeP5Stopouts,
  type P5LossGuardPolicy,
} from './riskChecks/p5Losses'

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

export async function p5WindowSessions(
  core: D1Database,
  kv: KVNamespace | undefined,
  policy: P5LossGuardPolicy,
  nowMs: number,
): Promise<string[]> {
  const count = policy.lookbackSessions
  if (!Number.isSafeInteger(count) || count < 1 || count > 60) throw new Error('p5_window_policy_invalid')
  const sessions = [new Date(nowMs + 8 * 3600000).toISOString().slice(0, 10)]
  while (sessions.length < count) sessions.push(await getPrevTradingDay(core, kv, sessions.at(-1)!))
  return sessions
}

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
  if (circuit?.lossGuard) {
    if (!window?.sessions?.length) throw new Error('p5_recovery_window_sessions_required')
    const { results: rows } = await db.prepare(`WITH bounds AS (
        SELECT ? AS account_id, ? AS start_at, ? AS cutoff, ? AS anchor_sell_id
      ), recent AS (
        SELECT DISTINCT o.symbol,json_extract(CASE WHEN json_valid(o.note) THEN o.note ELSE '{}' END,'$.entry_date') AS entry_date
        FROM paper_orders o,bounds b WHERE o.account_id=b.account_id AND o.side='sell'
          AND o.created_at>=b.start_at AND o.id>b.cutoff AND o.id<=b.anchor_sell_id
      ) SELECT o.id,o.symbol,o.price,o.shares,o.commission,o.tax,o.note,o.created_at
      FROM paper_orders o,bounds b JOIN recent r ON r.symbol=o.symbol
        AND r.entry_date=json_extract(CASE WHEN json_valid(o.note) THEN o.note ELSE '{}' END,'$.entry_date')
      WHERE o.account_id=b.account_id AND o.side='sell' AND o.id>b.cutoff AND o.id<=b.anchor_sell_id
      ORDER BY o.id DESC LIMIT 1000`)
      .bind(accountId, window.sessions.at(-1) + ' 00:00:00', anchor.active_cutoff_sell_id, anchor.cutoff_sell_id)
      .all<any>()
    const { results: held } = await db.prepare('SELECT symbol,entry_date FROM paper_positions WHERE account_id=? AND shares>0')
      .bind(accountId).all<{ symbol: string; entry_date: string }>()
    const evidence = evaluateBoundedLosses(rows ?? [], held ?? [], window.sessions, circuit.lossGuard)
    if (rows?.length === 1000) throw new Error('p5_window_coverage_limit')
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
  const rows = await db.prepare(`SELECT price, shares, commission, tax, note FROM paper_orders
    WHERE account_id=? AND side='sell' AND id>? AND id<=? ORDER BY id DESC LIMIT 5`)
    .bind(accountId, anchor.active_cutoff_sell_id, anchor.cutoff_sell_id).all<SellOrderRowForPnl>()
  const summary = summarizeP5Stopouts(rows.results ?? [])
  const p5Triggered = summary.total >= 3 && summary.losses >= 3
  return {
    account_id: accountId, ...anchor,
    rule: 'legacy_latest_five_sells' as const,
    summary,
    policy: P5_LOSS_POLICY,
    p5_halted: false,
    p5_triggered: p5Triggered,
    position_scale: p5Triggered ? p5LossStreakScale(circuit) : 1,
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
}
