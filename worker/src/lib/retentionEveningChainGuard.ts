import type { Bindings } from '../types'
import { databaseForDataDomain } from './dataDomainRegistry'
import { loadLatestSchedulerRootTicket, type SchedulerExecutionTicketRow } from './schedulerExecutionTickets'

/**
 * F6 (Card #631 PR-1, Claude SA decision):
 * New PR-1 retention jobs (P-1/C-1 audit-json targets, P-2/O-1/MK-6a hot-window policies,
 * and new PR-1 learning_lineage_v1 datasets) MUST check that the active evening-chain
 * physical_root ticket is closed before performing retention writes, avoiding D1 overload
 * and screener_core_replay sqlite_sequence races.
 */

export const EVENING_CHAIN_GUARDED_AUDIT_TARGETS = new Set<string>([
  'pending_buy_items',
  'pending_buy_filter_audit',
  'daily_recommendations',
])

export const EVENING_CHAIN_GUARDED_DRAIN_POLICIES = new Set<string>([
  'paper_process_hot_v1',
  'ops_funnel_hot_v1',
  'market_short_hot_v1',
])

export const EVENING_CHAIN_GUARDED_LEARNING_DATASETS = new Set<string>([
  'price_horizon_labels_v2',
  'pit_factor_shadow_daily_v1',
  'persona_opinions',
  'strategy_candidate_contexts',
  'meta_shadow_decisions',
])

const CLOSED_EVENING_CHAIN_STATUSES = new Set<string>(['success', 'skipped'])

export type EveningChainRetentionGuardResult = {
  allowed: boolean
  chainBusinessDate: string
  reason: string
  eveningChainTicketId: string | null
  eveningChainStatus: string | null
}

function shiftIsoDate(dateStr: string, days: number): string {
  const base = new Date(`${dateStr}T00:00:00.000Z`)
  return new Date(base.getTime() + days * 86_400_000).toISOString().slice(0, 10)
}

function isoWeekday(dateStr: string): number {
  return new Date(`${dateStr}T00:00:00.000Z`).getUTCDay() // 0=Sun, 6=Sat
}

/**
 * Resolve which evening-chain business_date governs a retention run at `nowMs` (Asia/Taipei).
 * Jobs running between 00:00 and 06:59 TW belong to the previous evening's chain (which started
 * at 21:45 TW the evening before).
 */
export function resolveEveningChainBusinessDate(nowMs: number, explicitBusinessDate?: string | null): {
  chainDate: string
  twHour: number
  inOvernightWindow: boolean
} {
  const tw = new Date(nowMs + 8 * 3600_000)
  const twDate = tw.toISOString().slice(0, 10)
  const twHour = tw.getUTCHours()
  const inOvernightWindow = twHour >= 21 || twHour < 7
  if (explicitBusinessDate && /^\d{4}-\d{2}-\d{2}$/.test(explicitBusinessDate)) {
    return { chainDate: explicitBusinessDate, twHour, inOvernightWindow }
  }
  const chainDate = twHour < 7 ? shiftIsoDate(twDate, -1) : twDate
  return { chainDate, twHour, inOvernightWindow }
}

export function auditTargetsRequireEveningChainGuard(targets: readonly string[] | null | undefined): boolean {
  if (!targets?.length) return false
  return targets.some((target) => EVENING_CHAIN_GUARDED_AUDIT_TARGETS.has(target))
}

export function drainRequestRequiresEveningChainGuard(
  policyIds: readonly string[] | undefined,
  datasetIds: readonly string[] | undefined,
): boolean {
  if (policyIds?.some((policy) => EVENING_CHAIN_GUARDED_DRAIN_POLICIES.has(policy))) return true
  if (datasetIds?.some((dataset) => EVENING_CHAIN_GUARDED_LEARNING_DATASETS.has(dataset))) return true
  return false
}

export async function checkEveningChainClosedForRetention(
  opsDb: D1Database,
  options: { nowMs?: number; chainBusinessDate?: string | null; requireInOvernightWindow?: boolean } = {},
): Promise<EveningChainRetentionGuardResult> {
  const nowMs = options.nowMs ?? Date.now()
  const resolved = resolveEveningChainBusinessDate(nowMs, options.chainBusinessDate)
  const weekday = isoWeekday(resolved.chainDate)
  const isWeekend = weekday === 0 || weekday === 6

  let ticket: SchedulerExecutionTicketRow | null = null
  try {
    ticket = await loadLatestSchedulerRootTicket(opsDb, {
      schedulerJobId: 'evening-chain',
      businessDate: resolved.chainDate,
    })
  } catch (error) {
    const message = error instanceof Error ? error.message : String(error)
    // Fail closed if ops ticket table cannot be read.
    return {
      allowed: false,
      chainBusinessDate: resolved.chainDate,
      reason: `evening_chain_ticket_read_failed:${message.slice(0, 120)}`,
      eveningChainTicketId: null,
      eveningChainStatus: null,
    }
  }

  if (ticket) {
    if (CLOSED_EVENING_CHAIN_STATUSES.has(ticket.status)) {
      return {
        allowed: true,
        chainBusinessDate: resolved.chainDate,
        reason: `evening_chain_closed:${ticket.status}`,
        eveningChainTicketId: ticket.ticket_id,
        eveningChainStatus: ticket.status,
      }
    }
    return {
      allowed: false,
      chainBusinessDate: resolved.chainDate,
      reason: `evening_chain_not_closed:${ticket.status}`,
      eveningChainTicketId: ticket.ticket_id,
      eveningChainStatus: ticket.status,
    }
  }

  if (isWeekend) {
    return {
      allowed: true,
      chainBusinessDate: resolved.chainDate,
      reason: 'weekend_no_evening_chain',
      eveningChainTicketId: null,
      eveningChainStatus: null,
    }
  }

  const requireClosed = options.requireInOvernightWindow ?? resolved.inOvernightWindow
  if (requireClosed) {
    return {
      allowed: false,
      chainBusinessDate: resolved.chainDate,
      reason: 'evening_chain_ticket_missing',
      eveningChainTicketId: null,
      eveningChainStatus: null,
    }
  }

  return {
    allowed: true,
    chainBusinessDate: resolved.chainDate,
    reason: 'outside_evening_chain_window_no_ticket',
    eveningChainTicketId: null,
    eveningChainStatus: null,
  }
}

export async function recordDeferredRetentionReceipt(
  opsDb: D1Database,
  input: {
    policyId: string
    datasetId: string
    businessDate: string
    guard: EveningChainRetentionGuardResult
  },
): Promise<{ runId: string }> {
  const runId = `retention-deferred:${input.policyId}:${input.businessDate}:${Date.now().toString(36)}`
  const evidence = JSON.stringify({
    deferred: true,
    reason: input.guard.reason,
    chain_business_date: input.guard.chainBusinessDate,
    evening_chain_ticket_id: input.guard.eveningChainTicketId,
    evening_chain_status: input.guard.eveningChainStatus,
  })
  const summary = `deferred:${input.guard.reason}`
  try {
    await opsDb.batch([
      opsDb.prepare(`
        INSERT OR IGNORE INTO data_retention_runs
          (run_id, policy_id, business_date, status, scanned_rows, archived_rows, scrubbed_rows, deleted_rows,
           archived_bytes, last_error, created_at, completed_at)
        VALUES (?, ?, ?, 'skipped', 0, 0, 0, 0, 0, ?, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)
      `).bind(runId, input.policyId, input.businessDate, summary),
      opsDb.prepare(`
        INSERT OR REPLACE INTO data_retention_run_items
          (run_id, dataset_id, status, scanned_rows, archived_rows, scrubbed_rows, deleted_rows,
           archived_bytes, evidence_json, completed_at)
        VALUES (?, ?, 'skipped', 0, 0, 0, 0, 0, ?, CURRENT_TIMESTAMP)
      `).bind(runId, input.datasetId, evidence),
    ])
  } catch (error) {
    // Best-effort receipt write: never convert a deferred skip into a hard failure.
    console.warn('[retention-evening-chain-guard] deferred receipt write skipped:', error)
  }
  return { runId }
}

export async function enforceEveningChainGuardForTask(
  env: Bindings,
  input: {
    policyId: string
    datasetId: string
    businessDate: string
    nowMs?: number
    chainBusinessDate?: string | null
    requireInOvernightWindow?: boolean
  },
): Promise<{ deferred: boolean; runId: string | null; guard: EveningChainRetentionGuardResult }> {
  const opsDb = databaseForDataDomain(env, 'ops')
  const guard = await checkEveningChainClosedForRetention(opsDb, {
    nowMs: input.nowMs,
    chainBusinessDate: input.chainBusinessDate,
    requireInOvernightWindow: input.requireInOvernightWindow,
  })
  if (guard.allowed) return { deferred: false, runId: null, guard }
  const { runId } = await recordDeferredRetentionReceipt(opsDb, {
    policyId: input.policyId,
    datasetId: input.datasetId,
    businessDate: input.businessDate,
    guard,
  })
  return { deferred: true, runId, guard }
}
