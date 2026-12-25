/**
 * riskAudit.ts — #20/#26 R3 audit trail writer (2026-04-21) + Card #953 F8
 *
 * Wei 12/25 AQ「買停，賣照常」(`output/cloudsql-pg-native-cutover-20261225/SPEC.md`):
 * - Buy paths (`policy: 'halt_on_failure'`): halt if execution routing/PG or audit write fails.
 * - Exit paths (`policy: 'buffer_and_continue'`, stop-loss / EOD exit / de-risk):
 *   when ONLY audit write or execution routing/PG fails, buffer to independent KV
 *   (never falling back to old D1), emit an immediate alert, and allow the sell to
 *   proceed. On recovery, `flushPendingRiskAuditBackfill` writes back idempotently
 *   via deterministic `backfillId` so exactly 1 row is inserted.
 */
import type { Bindings } from '../types'
import type { CircuitBreakerState } from './riskTypes'
import type { OrderValidation } from './riskTypes'
import { sendDiscordNotification } from './notify'
import { paperAccountId, paperExecutionDate, scopedPaperAccountId } from './paperExecutionScope'
import {
  DomainRoutingConfigError,
  PgExecutionError,
  PgTransportUnavailableError,
  routedExecute,
  type DualSqlSpec,
  type FlowRoutingContext,
} from './pgNativeRouting'

export const RISK_AUDIT_BACKFILL_INDEX_KEY = 'risk:audit_pending_backfill:v1:index'
export const RISK_AUDIT_BACKFILL_ITEM_PREFIX = 'risk:audit_pending_backfill:v1:'
const RISK_AUDIT_BACKFILL_TTL_SECONDS = 7 * 86400

export const RISK_AUDIT_INSERT_SQL: DualSqlSpec = {
  id: 'exec.risk_audit.insert',
  d1Sql: `INSERT INTO risk_audit_log
        (trigger_event, account_id, symbol, side, decision, halt,
         triggered_count, severity, max_position_pct, buy_conf_threshold,
         sell_conf_threshold, risk_state_json, order_validation_json, config_version)
       VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
  pgSql:
    'INSERT INTO execution.risk_audit_log ' +
    '(trigger_event, account_id, symbol, side, decision, halt, ' +
    'triggered_count, severity, max_position_pct, buy_conf_threshold, ' +
    'sell_conf_threshold, risk_state_json, order_validation_json, config_version) ' +
    'VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14)',
}

/**
 * Idempotent backfill insert (Card #953 F8): uses `config_version = backfillId`
 * so repeated recovery drains never duplicate rows in either D1 or PostgreSQL.
 */
export const RISK_AUDIT_BACKFILL_INSERT_SQL: DualSqlSpec = {
  id: 'exec.risk_audit.backfill_insert_idempotent',
  d1Sql: `INSERT INTO risk_audit_log
        (trigger_event, account_id, symbol, side, decision, halt,
         triggered_count, severity, max_position_pct, buy_conf_threshold,
         sell_conf_threshold, risk_state_json, order_validation_json, config_version)
       SELECT ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?
       WHERE NOT EXISTS (SELECT 1 FROM risk_audit_log WHERE config_version = ?)`,
  pgSql:
    'INSERT INTO execution.risk_audit_log ' +
    '(trigger_event, account_id, symbol, side, decision, halt, ' +
    'triggered_count, severity, max_position_pct, buy_conf_threshold, ' +
    'sell_conf_threshold, risk_state_json, order_validation_json, config_version) ' +
    'SELECT $1::text, $2::bigint, $3::text, $4::text, $5::text, $6::bigint, ' +
    '$7::bigint, $8::text, $9::double precision, $10::double precision, ' +
    '$11::double precision, $12::text, $13::text, $14::text ' +
    'WHERE NOT EXISTS (SELECT 1 FROM execution.risk_audit_log WHERE config_version = $15::text)',
}

export const RISK_AUDIT_PRUNE_SQL: DualSqlSpec = {
  id: 'exec.risk_audit.prune_90d',
  d1Sql: "DELETE FROM risk_audit_log WHERE timestamp < datetime('now', '-90 days')",
  pgSql:
    'DELETE FROM execution.risk_audit_log WHERE timestamp < ' +
    "to_char((statement_timestamp() AT TIME ZONE 'UTC') + interval '-90 days', 'YYYY-MM-DD HH24:MI:SS')",
}

export type RiskTriggerEvent =
  | 'morning_setup'
  | 'intraday_buy'
  | 'intraday_exit'
  | 'eod_exit'
  | 'force_day_trade_close'
  | 'kill_switch'

export type RiskDecision = 'executed' | 'blocked' | 'adjusted' | 'deferred' | 'halt'

export interface RiskAuditEntry {
  triggerEvent: RiskTriggerEvent
  symbol?: string | null
  side?: 'buy' | 'sell' | null
  decision: RiskDecision
  riskState: CircuitBreakerState & { triggeredLayers?: string[]; haltReasons?: string[] }
  orderValidation?: OrderValidation | null
  configVersion?: string
  /** Optional caller-supplied deterministic idempotency key for F8 backfill deduplication. */
  idempotencyKey?: string
}

export type RiskAuditWritePolicy = 'legacy' | 'halt_on_failure' | 'buffer_and_continue'

export interface RiskAuditAlertEvent {
  readonly backfillId: string
  readonly triggerEvent: RiskTriggerEvent
  readonly accountId: number
  readonly symbol: string | null
  readonly side: 'buy' | 'sell' | null
  readonly decision: RiskDecision
  readonly severity: string
  readonly halt: boolean
  readonly triggeredCount: number
  readonly failureCode: string
  readonly bufferStatus: 'buffered_kv' | 'buffer_failed'
}

export interface RiskAuditWriteOptions {
  policy?: RiskAuditWritePolicy
  env?: Pick<Partial<Bindings>, 'KV'> & { DISCORD_WEBHOOK_URL?: string }
  routingError?: unknown
  onAlert?: (alert: RiskAuditAlertEvent) => void
}

export interface RiskAuditWriteResult {
  readonly status: 'written' | 'buffered_kv' | 'alert_only' | 'non_fatal_error'
  readonly backfillId?: string
  readonly failureCode?: string
}

interface BufferedRiskAuditRecord {
  readonly backfillId: string
  readonly triggerEvent: RiskTriggerEvent
  readonly accountId: number
  readonly symbol: string | null
  readonly side: 'buy' | 'sell' | null
  readonly decision: RiskDecision
  readonly halt: number
  readonly triggeredCount: number
  readonly severity: string
  readonly maxPositionPct: number | null
  readonly buyConfThreshold: number | null
  readonly sellConfThreshold: number | null
  readonly riskStateJson: string
  readonly orderValidationJson: string | null
  readonly originalConfigVersion: string | null
  readonly recordedAt: string
}

function severityFromState(s: RiskAuditEntry['riskState']): string {
  if (s.halt) return 'halted'
  const triggered = (s.triggeredLayers ?? []).length
  if (triggered >= 3) return 'critical'
  if (triggered === 2) return 'high'
  if (triggered === 1) return 'elevated'
  return 'normal'
}

function isRoutingOrPgError(error: unknown): boolean {
  return (
    error instanceof DomainRoutingConfigError ||
    error instanceof PgTransportUnavailableError ||
    error instanceof PgExecutionError
  )
}

function classifyAuditFailureCode(error: unknown): string {
  if (error instanceof DomainRoutingConfigError) return error.code
  if (error instanceof PgTransportUnavailableError) return error.code
  if (error instanceof PgExecutionError) return error.code
  return 'audit_store_write_failed'
}

function deterministicBackfillId(entry: RiskAuditEntry, accountId: number): string {
  if (entry.idempotencyKey && entry.idempotencyKey.trim()) {
    const clean = entry.idempotencyKey.trim().replace(/[^a-zA-Z0-9:_-]/g, '_').slice(0, 96)
    return `backfill:v1:${clean}`
  }
  const day = paperExecutionDate().toISOString().slice(0, 10)
  const sym = entry.symbol ?? 'all'
  const side = entry.side ?? 'none'
  const ver = entry.configVersion ?? 'default'
  return `backfill:v1:${day}:${entry.triggerEvent}:${accountId}:${sym}:${side}:${entry.decision}:${ver}`
}

async function bufferAuditRecordToKv(
  kv: KVNamespace | undefined,
  record: BufferedRiskAuditRecord,
): Promise<boolean> {
  if (!kv || typeof kv.put !== 'function' || typeof kv.get !== 'function') {
    return false
  }
  try {
    await kv.put(
      `${RISK_AUDIT_BACKFILL_ITEM_PREFIX}${record.backfillId}`,
      JSON.stringify(record),
      { expirationTtl: RISK_AUDIT_BACKFILL_TTL_SECONDS },
    )
    const rawIdx = await kv.get(RISK_AUDIT_BACKFILL_INDEX_KEY, 'text')
    let ids: string[] = []
    if (rawIdx) {
      try {
        const parsed = JSON.parse(rawIdx)
        if (Array.isArray(parsed)) ids = parsed.filter((x): x is string => typeof x === 'string')
      } catch {
        ids = []
      }
    }
    if (!ids.includes(record.backfillId)) {
      ids.push(record.backfillId)
      if (ids.length > 200) ids = ids.slice(-200)
      await kv.put(
        RISK_AUDIT_BACKFILL_INDEX_KEY,
        JSON.stringify(ids),
        { expirationTtl: RISK_AUDIT_BACKFILL_TTL_SECONDS },
      )
    }
    return true
  } catch {
    return false
  }
}

function buildAuditAlertMessage(alert: RiskAuditAlertEvent): string {
  return [
    `[RiskAudit/F8] Sell continued after audit/routing failure (${alert.failureCode})`,
    `backfill_id=${alert.backfillId}`,
    `buffer=${alert.bufferStatus}`,
    `trigger=${alert.triggerEvent} account=${alert.accountId} symbol=${alert.symbol ?? 'all'} side=${alert.side ?? 'none'}`,
    `decision=${alert.decision} severity=${alert.severity} halt=${alert.halt ? 1 : 0} layers=${alert.triggeredCount}`,
  ].join(' | ')
}

export async function flushPendingRiskAuditBackfill(
  env: Pick<Partial<Bindings>, 'KV'> | null | undefined,
  db: D1Database,
  routing: FlowRoutingContext,
): Promise<{ flushed: number; remaining: number }> {
  if (scopedPaperAccountId() !== null) {
    return { flushed: 0, remaining: 0 }
  }
  const kv = env?.KV
  if (!kv || typeof kv.get !== 'function' || typeof kv.put !== 'function') {
    return { flushed: 0, remaining: 0 }
  }
  const rawIdx = await kv.get(RISK_AUDIT_BACKFILL_INDEX_KEY, 'text').catch(() => null)
  if (!rawIdx) return { flushed: 0, remaining: 0 }
  let ids: string[] = []
  try {
    const parsed = JSON.parse(rawIdx)
    if (Array.isArray(parsed)) ids = parsed.filter((x): x is string => typeof x === 'string')
  } catch {
    return { flushed: 0, remaining: 0 }
  }
  if (ids.length === 0) return { flushed: 0, remaining: 0 }

  let flushed = 0
  const remaining: string[] = []
  for (const backfillId of ids) {
    const itemKey = `${RISK_AUDIT_BACKFILL_ITEM_PREFIX}${backfillId}`
    const rawItem = await kv.get(itemKey, 'text').catch(() => null)
    if (!rawItem) continue
    let record: BufferedRiskAuditRecord
    try {
      record = JSON.parse(rawItem) as BufferedRiskAuditRecord
    } catch {
      continue
    }
    try {
      await routedExecute({
        domain: 'execution',
        db,
        routing,
        sql: RISK_AUDIT_BACKFILL_INSERT_SQL,
        params: [
          record.triggerEvent,
          record.accountId,
          record.symbol,
          record.side,
          record.decision,
          record.halt,
          record.triggeredCount,
          record.severity,
          record.maxPositionPct,
          record.buyConfThreshold,
          record.sellConfThreshold,
          record.riskStateJson,
          record.orderValidationJson,
          record.backfillId,
          record.backfillId,
        ],
      })
      flushed += 1
      if (typeof kv.delete === 'function') {
        await kv.delete(itemKey).catch(() => {})
      }
    } catch {
      remaining.push(backfillId)
    }
  }
  if (remaining.length === 0 && typeof kv.delete === 'function') {
    await kv.delete(RISK_AUDIT_BACKFILL_INDEX_KEY).catch(() => {})
  } else {
    await kv.put(
      RISK_AUDIT_BACKFILL_INDEX_KEY,
      JSON.stringify(remaining),
      { expirationTtl: RISK_AUDIT_BACKFILL_TTL_SECONDS },
    ).catch(() => {})
  }
  return { flushed, remaining: remaining.length }
}

export async function writeAuditEntry(
  db: D1Database,
  entry: RiskAuditEntry,
  routing: FlowRoutingContext | null,
  options: RiskAuditWriteOptions = {},
): Promise<RiskAuditWriteResult> {
  const policy: RiskAuditWritePolicy = options.policy ?? 'legacy'
  const accountId = paperAccountId()
  const severity = severityFromState(entry.riskState)
  const triggeredCount = (entry.riskState.triggeredLayers ?? []).length
  const riskStateJson = JSON.stringify(entry.riskState)
  const orderValidationJson = entry.orderValidation ? JSON.stringify(entry.orderValidation) : null

  const handleExitResilientFailure = async (failureError: unknown): Promise<RiskAuditWriteResult> => {
    const failureCode = classifyAuditFailureCode(failureError)
    const backfillId = deterministicBackfillId(entry, accountId)
    const bufferedRecord: BufferedRiskAuditRecord = {
      backfillId,
      triggerEvent: entry.triggerEvent,
      accountId,
      symbol: entry.symbol ?? null,
      side: entry.side ?? null,
      decision: entry.decision,
      halt: entry.riskState.halt ? 1 : 0,
      triggeredCount,
      severity,
      maxPositionPct: entry.riskState.maxPositionPct ?? null,
      buyConfThreshold: entry.riskState.buyConfThreshold ?? null,
      sellConfThreshold: entry.riskState.sellConfThreshold ?? null,
      riskStateJson,
      orderValidationJson,
      originalConfigVersion: entry.configVersion ?? null,
      recordedAt: paperExecutionDate().toISOString(),
    }
    const buffered = await bufferAuditRecordToKv(options.env?.KV, bufferedRecord)
    const alert: RiskAuditAlertEvent = {
      backfillId,
      triggerEvent: entry.triggerEvent,
      accountId,
      symbol: entry.symbol ?? null,
      side: entry.side ?? null,
      decision: entry.decision,
      severity,
      halt: Boolean(entry.riskState.halt),
      triggeredCount,
      failureCode,
      bufferStatus: buffered ? 'buffered_kv' : 'buffer_failed',
    }
    const msg = buildAuditAlertMessage(alert)
    console.error(msg)
    options.onAlert?.(alert)
    await sendDiscordNotification(options.env?.DISCORD_WEBHOOK_URL, msg).catch(() => {})
    return {
      status: buffered ? 'buffered_kv' : 'alert_only',
      backfillId,
      failureCode,
    }
  }

  if (routing == null) {
    const missingErr = options.routingError ?? new DomainRoutingConfigError('routing_not_frozen', 'execution')
    if (policy === 'buffer_and_continue') {
      return await handleExitResilientFailure(missingErr)
    }
    throw missingErr
  }

  try {
    await routedExecute({
      domain: 'execution',
      db,
      routing,
      sql: RISK_AUDIT_INSERT_SQL,
      params: [
        entry.triggerEvent,
        accountId,
        entry.symbol ?? null,
        entry.side ?? null,
        entry.decision,
        entry.riskState.halt ? 1 : 0,
        triggeredCount,
        severity,
        entry.riskState.maxPositionPct ?? null,
        entry.riskState.buyConfThreshold ?? null,
        entry.riskState.sellConfThreshold ?? null,
        riskStateJson,
        orderValidationJson,
        entry.configVersion ?? null,
      ],
    })
    // Best-effort drain any previously buffered exit audit rows on healthy execution DB
    // (never touches KV inside the native Paper sandbox).
    if (options.env?.KV && scopedPaperAccountId() === null) {
      await flushPendingRiskAuditBackfill(options.env, db, routing).catch(() => {})
    }
    return { status: 'written' }
  } catch (e: any) {
    if (policy === 'buffer_and_continue') {
      return await handleExitResilientFailure(e)
    }
    if (isRoutingOrPgError(e)) {
      throw e
    }
    if (policy === 'halt_on_failure' && scopedPaperAccountId() === null) {
      throw e
    }
    console.warn(`[RiskAudit] insert failed (non-fatal): ${e?.message ?? e}`)
    return { status: 'non_fatal_error', failureCode: classifyAuditFailureCode(e) }
  }
}

/** Cron target: purge rows older than 90 days. */
export async function pruneOldAuditEntries(
  db: D1Database,
  routing: FlowRoutingContext,
): Promise<number> {
  try {
    const res = await routedExecute({
      domain: 'execution',
      db,
      routing,
      sql: RISK_AUDIT_PRUNE_SQL,
    })
    const changes = res.changes ?? 0
    console.log(`[RiskAudit] pruned ${changes} rows older than 90d`)
    return changes
  } catch (e: any) {
    if (isRoutingOrPgError(e)) {
      throw e
    }
    console.warn(`[RiskAudit] prune failed: ${e?.message ?? e}`)
    return 0
  }
}
