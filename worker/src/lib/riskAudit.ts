/**
 * riskAudit.ts — #20/#26 R3 audit trail writer (2026-04-21)
 *
 * Fire-and-forget D1 inserts into risk_audit_log. Never blocks production
 * path. Row retention 90d via weekly cron (R3b).
 */
import type { CircuitBreakerState } from './riskTypes'
import type { OrderValidation } from './riskTypes'
import { paperAccountId } from './paperExecutionScope'
import {
  DomainRoutingConfigError,
  PgExecutionError,
  PgTransportUnavailableError,
  routedExecute,
  type DualSqlSpec,
  type FlowRoutingContext,
} from './pgNativeRouting'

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

export const RISK_AUDIT_PRUNE_SQL: DualSqlSpec = {
  id: 'exec.risk_audit.prune_90d',
  d1Sql: "DELETE FROM risk_audit_log WHERE timestamp < datetime('now', '-90 days')",
  pgSql:
    "DELETE FROM execution.risk_audit_log WHERE timestamp < " +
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
}

function severityFromState(s: RiskAuditEntry['riskState']): string {
  if (s.halt) return 'halted'
  const triggered = (s.triggeredLayers ?? []).length
  if (triggered >= 3) return 'critical'
  if (triggered === 2) return 'high'
  if (triggered === 1) return 'elevated'
  return 'normal'
}

export async function writeAuditEntry(
  db: D1Database,
  entry: RiskAuditEntry,
  routing: FlowRoutingContext,
): Promise<void> {
  try {
    const severity = severityFromState(entry.riskState)
    const triggeredCount = (entry.riskState.triggeredLayers ?? []).length
    await routedExecute({
      domain: 'execution',
      db,
      routing,
      sql: RISK_AUDIT_INSERT_SQL,
      params: [
        entry.triggerEvent,
        paperAccountId(),
        entry.symbol ?? null,
        entry.side ?? null,
        entry.decision,
        entry.riskState.halt ? 1 : 0,
        triggeredCount,
        severity,
        entry.riskState.maxPositionPct ?? null,
        entry.riskState.buyConfThreshold ?? null,
        entry.riskState.sellConfThreshold ?? null,
        JSON.stringify(entry.riskState),
        entry.orderValidation ? JSON.stringify(entry.orderValidation) : null,
        entry.configVersion ?? null,
      ],
    })
  } catch (e: any) {
    if (
      e instanceof DomainRoutingConfigError ||
      e instanceof PgTransportUnavailableError ||
      e instanceof PgExecutionError
    ) {
      throw e
    }
    console.warn(`[RiskAudit] insert failed (non-fatal): ${e?.message ?? e}`)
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
    if (
      e instanceof DomainRoutingConfigError ||
      e instanceof PgTransportUnavailableError ||
      e instanceof PgExecutionError
    ) {
      throw e
    }
    console.warn(`[RiskAudit] prune failed: ${e?.message ?? e}`)
    return 0
  }
}
