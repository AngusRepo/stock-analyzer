import type { Bindings } from '../types'
import { databaseForDataDomain } from './dataDomainRegistry'
import { EVENING_CHAIN_OVERNIGHT_REQUIRED_STAGES } from './pipelineL3SealAcceptance'
import { loadLatestSchedulerRootTicket, type SchedulerExecutionTicketRow } from './schedulerExecutionTickets'

/**
 * F6 (Card #631 PR-1) + Card #815 Defect 2 (Claude SA decision):
 * New PR-1 retention jobs (P-1/C-1 audit-json targets, P-2/O-1/MK-6a hot-window policies,
 * and new PR-1 learning_lineage_v1 datasets) MUST wait until the active evening-chain's
 * overnight required DAG stages (read dynamically from `pipelineL3SealAcceptance.ts`) have
 * reached evening-terminal state before performing retention writes, avoiding D1 overload
 * and screener_core_replay sqlite_sequence races.
 *
 * The evening-chain `physical_root` ticket intentionally remains `triggered` until D+1 afternoon
 * (~14:40–14:50 TW, after `postclose-research-dispatch` closes research stages), so the guard
 * checks `pipeline_stage_runs` stage completion rather than `physical_root` closure.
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

const TERMINAL_EVENING_STAGE_STATUSES = new Set<string>(['success', 'error', 'skipped', 'blocked'])

/**
 * Primary-key lookup on `pipeline_stage_runs(business_date, stage)` for the evening-chain
 * overnight required stages defined in `pipelineL3SealAcceptance.ts`.
 * Expected EXPLAIN: SEARCH pipeline_stage_runs USING INDEX sqlite_autoindex_pipeline_stage_runs_1 (business_date=? AND stage=?)
 */
export const EVENING_CHAIN_STAGE_GUARD_SQL = `SELECT stage, status, last_error, canonical_run_id
  FROM pipeline_stage_runs
 WHERE business_date = ?
   AND stage IN (${EVENING_CHAIN_OVERNIGHT_REQUIRED_STAGES.map(() => '?').join(', ')})`

type EveningStageRow = {
  stage: string
  status: string
  last_error: string | null
  canonical_run_id: string | null
}

export type EveningChainRetentionGuardResult = {
  allowed: boolean
  chainBusinessDate: string
  reason: string
  eveningChainTicketId: string | null
  eveningChainStatus: string | null
  requiredStages?: readonly string[]
  incompleteStages?: string[]
}

function shiftIsoDate(dateStr: string, days: number): string {
  const base = new Date(`${dateStr}T00:00:00.000Z`)
  return new Date(base.getTime() + days * 86_400_000).toISOString().slice(0, 10)
}

function isoWeekday(dateStr: string): number {
  return new Date(`${dateStr}T00:00:00.000Z`).getUTCDay() // 0=Sun, 6=Sat
}

function isStageEveningTerminal(stage: string, row: EveningStageRow | undefined): boolean {
  if (!row) return false
  if (TERMINAL_EVENING_STAGE_STATUSES.has(row.status)) return true
  // L3 seal parks `pipeline_execution` in `waiting` / `awaiting_premarket` once evening compute stops
  // (`l3_sealed=true cloud_compute_stopped=true`), waiting for next trading morning's premarket L4.
  if (stage === 'pipeline_execution' && row.status === 'waiting' && row.last_error === 'awaiting_premarket') {
    return true
  }
  return false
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

  let stageRows: EveningStageRow[] = []
  try {
    const query = await opsDb
      .prepare(EVENING_CHAIN_STAGE_GUARD_SQL)
      .bind(resolved.chainDate, ...EVENING_CHAIN_OVERNIGHT_REQUIRED_STAGES)
      .all<EveningStageRow>()
    stageRows = query.results ?? []
  } catch (error) {
    const message = error instanceof Error ? error.message : String(error)
    // Fail closed if ops stage table cannot be read.
    return {
      allowed: false,
      chainBusinessDate: resolved.chainDate,
      reason: `evening_chain_stage_read_failed:${message.slice(0, 120)}`,
      eveningChainTicketId: null,
      eveningChainStatus: null,
      requiredStages: EVENING_CHAIN_OVERNIGHT_REQUIRED_STAGES,
    }
  }

  if (stageRows.length > 0) {
    const stageByName = new Map(stageRows.map((row) => [row.stage, row]))
    const incompleteStages: string[] = []
    for (const stage of EVENING_CHAIN_OVERNIGHT_REQUIRED_STAGES) {
      const row = stageByName.get(stage)
      if (!isStageEveningTerminal(stage, row)) {
        incompleteStages.push(`${stage}:${row?.status ?? 'missing'}`)
      }
    }
    const pipelineRow = stageByName.get('pipeline_execution')
    const pipelineState = pipelineRow
      ? (pipelineRow.status === 'waiting' && pipelineRow.last_error === 'awaiting_premarket'
        ? 'awaiting_premarket'
        : pipelineRow.status)
      : null
    if (incompleteStages.length === 0) {
      return {
        allowed: true,
        chainBusinessDate: resolved.chainDate,
        reason: `evening_chain_stages_terminal:${pipelineState ?? 'terminal'}`,
        eveningChainTicketId: null,
        eveningChainStatus: pipelineState,
        requiredStages: EVENING_CHAIN_OVERNIGHT_REQUIRED_STAGES,
        incompleteStages: [],
      }
    }
    return {
      allowed: false,
      chainBusinessDate: resolved.chainDate,
      reason: `evening_chain_stages_incomplete:${incompleteStages.join(',')}`,
      eveningChainTicketId: null,
      eveningChainStatus: pipelineState,
      requiredStages: EVENING_CHAIN_OVERNIGHT_REQUIRED_STAGES,
      incompleteStages,
    }
  }

  if (isWeekend) {
    return {
      allowed: true,
      chainBusinessDate: resolved.chainDate,
      reason: 'weekend_no_evening_chain',
      eveningChainTicketId: null,
      eveningChainStatus: null,
      requiredStages: EVENING_CHAIN_OVERNIGHT_REQUIRED_STAGES,
      incompleteStages: [],
    }
  }

  // No evening stage rows exist for this weekday: check whether the evening-chain ticket was
  // explicitly skipped (e.g., TW market holiday). Read errors fail closed inside the overnight window.
  let ticket: SchedulerExecutionTicketRow | null = null
  try {
    ticket = await loadLatestSchedulerRootTicket(opsDb, {
      schedulerJobId: 'evening-chain',
      businessDate: resolved.chainDate,
    })
  } catch (error) {
    const message = error instanceof Error ? error.message : String(error)
    return {
      allowed: false,
      chainBusinessDate: resolved.chainDate,
      reason: `evening_chain_ticket_read_failed:${message.slice(0, 120)}`,
      eveningChainTicketId: null,
      eveningChainStatus: null,
      requiredStages: EVENING_CHAIN_OVERNIGHT_REQUIRED_STAGES,
    }
  }

  if (ticket?.status === 'skipped') {
    return {
      allowed: true,
      chainBusinessDate: resolved.chainDate,
      reason: 'evening_chain_skipped',
      eveningChainTicketId: ticket.ticket_id,
      eveningChainStatus: ticket.status,
      requiredStages: EVENING_CHAIN_OVERNIGHT_REQUIRED_STAGES,
      incompleteStages: [],
    }
  }

  const requireClosed = options.requireInOvernightWindow ?? resolved.inOvernightWindow
  if (requireClosed) {
    return {
      allowed: false,
      chainBusinessDate: resolved.chainDate,
      reason: 'evening_chain_stages_missing',
      eveningChainTicketId: ticket?.ticket_id ?? null,
      eveningChainStatus: ticket?.status ?? null,
      requiredStages: EVENING_CHAIN_OVERNIGHT_REQUIRED_STAGES,
      incompleteStages: EVENING_CHAIN_OVERNIGHT_REQUIRED_STAGES.map((stage) => `${stage}:missing`),
    }
  }

  return {
    allowed: true,
    chainBusinessDate: resolved.chainDate,
    reason: 'outside_evening_chain_window_no_stages',
    eveningChainTicketId: ticket?.ticket_id ?? null,
    eveningChainStatus: ticket?.status ?? null,
    requiredStages: EVENING_CHAIN_OVERNIGHT_REQUIRED_STAGES,
    incompleteStages: [],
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
    ...(input.guard.incompleteStages?.length ? { incomplete_stages: input.guard.incompleteStages } : {}),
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

// Card #956 (P3 ops 956-b2): Additive PG-native SQL constants & dynamic builder (D1 runtime untouched).
export function buildEveningChainStageGuardPgSql(
  stageCount = EVENING_CHAIN_OVERNIGHT_REQUIRED_STAGES.length,
): string {
  const count = Math.max(1, Math.floor(stageCount))
  const placeholders = Array.from({ length: count }, (_, idx) => `$${idx + 2}`).join(', ')
  return `SELECT stage, status, last_error, canonical_run_id
  FROM ops.pipeline_stage_runs
 WHERE business_date = $1
   AND stage IN (${placeholders})`
}

export const RETENTION_EVENING_CHAIN_GUARD_PG_SQL = {
  insertDeferredRetentionRun: {
    statementKey: 'ops:write:494a2018db7f8286',
    pgSql: `INSERT INTO ops.data_retention_runs
  (run_id, policy_id, business_date, status, scanned_rows, archived_rows, scrubbed_rows, deleted_rows,
   archived_bytes, last_error, created_at, completed_at)
VALUES ($1, $2, $3, 'skipped', 0, 0, 0, 0, 0, $4,
        to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'),
        to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'))
ON CONFLICT (run_id) DO NOTHING`,
  },
  upsertDeferredRetentionRunItem: {
    statementKey: 'ops:write:358fe38e602c7af3',
    pgSql: `INSERT INTO ops.data_retention_run_items
  (run_id, dataset_id, status, scanned_rows, archived_rows, scrubbed_rows, deleted_rows,
   archived_bytes, evidence_json, completed_at)
VALUES ($1, $2, 'skipped', 0, 0, 0, 0, 0, $3,
        to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'))
ON CONFLICT (run_id, dataset_id) DO UPDATE SET
  status = EXCLUDED.status,
  scanned_rows = EXCLUDED.scanned_rows,
  archived_rows = EXCLUDED.archived_rows,
  scrubbed_rows = EXCLUDED.scrubbed_rows,
  deleted_rows = EXCLUDED.deleted_rows,
  archived_bytes = EXCLUDED.archived_bytes,
  cursor_date = NULL,
  cursor_key = NULL,
  backlog_remaining = 0,
  evidence_json = EXCLUDED.evidence_json,
  last_error = NULL,
  completed_at = EXCLUDED.completed_at`,
  },
} as const
