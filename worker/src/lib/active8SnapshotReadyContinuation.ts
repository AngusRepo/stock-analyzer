import type { Bindings, UpdateQueueMsg } from '../types'
import { databaseForDataDomain } from './dataDomainRegistry'
import {
  admitSchedulerChildTicket,
  admitSchedulerExecutionTicket,
  claimSchedulerExecutionTicket,
  loadLatestSchedulerRootTicket,
  markSchedulerExecutionTicketQueued,
  schedulerTicketStatusForRunLog,
  updateSchedulerExecutionTicket,
  type SchedulerExecutionTicketRow,
} from './schedulerExecutionTickets'
import { classifySchedulerRunSummary, logSchedulerResult } from './schedulerRunLogger'

const SNAPSHOT_CONTINUATION_ORIGIN = 'dataset_snapshot_ready'
const PIPELINE_WAIT_DELAY_SECONDS = 300
const PIPELINE_WAIT_MAX_ATTEMPTS = 72
const STALE_SNAPSHOT_CHILD_MS = 90 * 60_000

type ReadySnapshotRow = {
  snapshot_id?: string | null
  business_date?: string | null
  kind?: string | null
  access_tier?: string | null
  status?: string | null
}

export function parseBacktestSnapshotId(summary: string): string | null {
  const value = summary.match(/(?:^|\s)backtest=([^\s]+)/i)?.[1]?.trim() ?? ''
  return value && !['none', 'null', 'undefined'].includes(value.toLowerCase()) ? value : null
}

async function requireReadyBacktestSnapshot(
  env: Bindings,
  businessDate: string,
  snapshotId: string,
): Promise<ReadySnapshotRow> {
  const row = await databaseForDataDomain(env, 'learning').prepare(`
    SELECT snapshot_id, business_date, kind, access_tier, status
      FROM dataset_snapshots
     WHERE snapshot_id=? AND business_date=?
       AND kind='backtest_dataset' AND access_tier='compute' AND status='ready'
     LIMIT 1
  `).bind(snapshotId, businessDate).first<ReadySnapshotRow>()
  if (!row) {
    throw new Error(`active8_snapshot_ready_receipt_missing:${businessDate}:${snapshotId}`)
  }
  return row
}

export async function enqueueActive8AfterDatasetSnapshot(
  env: Bindings,
  input: { businessDate: string; snapshotRunId: string; summary: string },
): Promise<{ queued: boolean; ticketId: string; reason: string; snapshotId: string }> {
  if (!/^\d{4}-\d{2}-\d{2}$/.test(input.businessDate)) {
    throw new Error(`active8_snapshot_continuation_date_invalid:${input.businessDate}`)
  }
  const snapshotId = parseBacktestSnapshotId(input.summary)
  if (!snapshotId) throw new Error('active8_snapshot_continuation_snapshot_id_missing')
  await requireReadyBacktestSnapshot(env, input.businessDate, snapshotId)

  const opsDb = databaseForDataDomain(env, 'ops')
  let root = await loadLatestSchedulerRootTicket(opsDb, {
    schedulerJobId: 'evening-chain',
    businessDate: input.businessDate,
  })
  let snapshotTicket = root
  if (!root) {
    const manualRoot = await admitSchedulerExecutionTicket(opsDb, {
      identity: { schedulerJobId: null, scheduledAt: null, ticketKind: 'manual' },
      task: 'dataset-snapshot-export',
      requestedRunDate: input.businessDate,
      proposedRunId: input.snapshotRunId,
      metadata: { origin: SNAPSHOT_CONTINUATION_ORIGIN, snapshot_id: snapshotId },
    })
    root = manualRoot.ticket
    snapshotTicket = root
    await updateSchedulerExecutionTicket(opsDb, {
      ticketId: root.ticket_id,
      runId: root.run_id,
      status: 'success',
      authority: 'logical_child',
      summary: `detached dataset snapshot ready snapshot_id=${snapshotId}`,
    })
  } else {
    snapshotTicket = await admitSchedulerChildTicket(opsDb, {
      rootTicketId: root.root_ticket_id,
      parentTicketId: root.ticket_id,
      childKey: `dataset-snapshot-export:${snapshotId}`,
      task: 'dataset-snapshot-export',
      businessDate: input.businessDate,
      runId: input.snapshotRunId,
      metadata: { origin: SNAPSHOT_CONTINUATION_ORIGIN, snapshot_id: snapshotId },
    })
    await updateSchedulerExecutionTicket(opsDb, {
      ticketId: snapshotTicket.ticket_id,
      runId: snapshotTicket.run_id,
      status: 'success',
      authority: 'logical_child',
      summary: `detached dataset snapshot ready snapshot_id=${snapshotId}`,
    })
  }

  const childRunId = `${input.snapshotRunId}:active8-oof-daily`
  const child = await admitSchedulerChildTicket(opsDb, {
    rootTicketId: root.root_ticket_id,
    parentTicketId: snapshotTicket.ticket_id,
    childKey: `dataset-snapshot-ready:active8-oof-daily:${snapshotId}`,
    task: 'active8-oof-daily',
    businessDate: input.businessDate,
    runId: childRunId,
    metadata: {
      origin: SNAPSHOT_CONTINUATION_ORIGIN,
      snapshot_id: snapshotId,
      snapshot_run_id: input.snapshotRunId,
      active8_callback_run_id: `active8-oof-daily:${input.businessDate}:resolve-after-prep`,
    },
  })
  if (['queued', 'running', 'triggered', 'success', 'skipped'].includes(child.status)) {
    return { queued: false, ticketId: child.ticket_id, reason: `duplicate_${child.status}`, snapshotId }
  }
  if ((child.status === 'error' || child.status === 'blocked') && child.attempt_count >= 3) {
    return { queued: false, ticketId: child.ticket_id, reason: 'attempt_limit', snapshotId }
  }

  const message: UpdateQueueMsg = {
    type: 'active8_oof_after_snapshot',
    cursor: 0,
    triggerTime: input.businessDate,
    runId: child.run_id,
    schedulerTicketId: child.ticket_id,
    active8SnapshotId: snapshotId,
  }
  await env.UPDATE_QUEUE.send(message)
  if (child.status === 'accepted') {
    await markSchedulerExecutionTicketQueued(opsDb, {
      ticketId: child.ticket_id,
      runId: child.run_id,
      summary: `snapshot-ready continuation queued snapshot_id=${snapshotId}`,
    })
  }
  return { queued: true, ticketId: child.ticket_id, reason: 'queued', snapshotId }
}

export async function processActive8AfterDatasetSnapshot(
  msg: UpdateQueueMsg,
  env: Bindings,
): Promise<void> {
  const businessDate = String(msg.triggerTime ?? '').slice(0, 10)
  const snapshotId = String(msg.active8SnapshotId ?? '').trim()
  const ticketId = String(msg.schedulerTicketId ?? '').trim()
  const runId = String(msg.runId ?? '').trim()
  if (!/^\d{4}-\d{2}-\d{2}$/.test(businessDate) || !snapshotId || !ticketId || !runId) {
    throw new Error('active8_snapshot_continuation_identity_incomplete')
  }
  const opsDb = databaseForDataDomain(env, 'ops')
  if (await deferActive8UntilPipelinePublished(msg, env)) return
  const claim = await claimSchedulerExecutionTicket(opsDb, { ticketId, runId })
  if (!claim.shouldExecute) return

  let reusedRootTicketId: string | null = null
  try {
    await requireReadyBacktestSnapshot(env, businessDate, snapshotId)
    const { runActive8OofLifecycle } = await import('./controllerResearchWorkflows')
    const summary = await runActive8OofLifecycle(env, businessDate, 'daily', {
      schedulerTicketId: ticketId,
      schedulerRunId: runId,
    })
    const status = classifySchedulerRunSummary(summary)
    const reusedVerifiedDailyClosure = status === 'success' && summary.includes('evidence=reused_verified_daily_closure')
    const settledChild = await updateSchedulerExecutionTicket(opsDb, {
      ticketId,
      runId,
      status: schedulerTicketStatusForRunLog(status),
      authority: reusedVerifiedDailyClosure ? 'logical_child' : 'durable_queue',
      summary,
    })
    await logSchedulerResult(env.KV, 'active8-oof-daily', {
      status,
      summary,
      duration_ms: 0,
      run_id: runId,
      run_date: businessDate,
    }, env)
    if (reusedVerifiedDailyClosure) {
      reusedRootTicketId = settledChild.root_ticket_id ?? null
    }
  } catch (error) {
    const message = error instanceof Error ? error.message : String(error)
    await updateSchedulerExecutionTicket(opsDb, {
      ticketId,
      runId,
      status: 'error',
      authority: 'durable_queue',
      summary: message,
      error: message,
    })
    throw error
  }
  if (reusedRootTicketId !== null) {
    const root = await loadLatestSchedulerRootTicket(opsDb, {
      schedulerJobId: 'evening-chain', businessDate,
    })
    if (!root || root.ticket_id === reusedRootTicketId) {
      const { closeEveningChainRootIfComplete } = await import('./eveningChainRootClosure')
      const closure = await closeEveningChainRootIfComplete(opsDb, { businessDate })
      if (closure.status === 'closed_success' || closure.status === 'closed_error') {
        await logSchedulerResult(env.KV, 'evening-chain', {
          status: closure.status === 'closed_success' ? 'success' : 'error',
          summary: closure.summary,
          error: closure.blockers.length ? closure.blockers.join(',') : undefined,
          duration_ms: 0,
          run_id: closure.canonical_run_id ?? runId,
          run_date: businessDate,
          strict: true,
        }, env)
      }
    }
  }
}

export async function deferActive8UntilPipelinePublished(
  msg: UpdateQueueMsg,
  env: Bindings,
): Promise<boolean> {
  const ticketId = String(msg.schedulerTicketId ?? '').trim()
  const runId = String(msg.runId ?? '').trim()
  const businessDate = String(msg.triggerTime ?? '').slice(0, 10)
  const db = databaseForDataDomain(env, 'ops')
  const row = await db.prepare(`
    SELECT root.scheduler_job_id, stage.status AS pipeline_status, stage.last_error AS pipeline_reason
      FROM scheduler_execution_tickets_v1 child
      JOIN scheduler_execution_tickets_v1 root ON root.ticket_id=child.root_ticket_id
      LEFT JOIN pipeline_stage_runs stage
        ON stage.business_date=child.business_date AND stage.stage='pipeline_execution'
     WHERE child.ticket_id=? AND child.run_id=? AND child.business_date=?
     LIMIT 1
  `).bind(ticketId, runId, businessDate).first<{
    scheduler_job_id: string | null
    pipeline_status: string | null
    pipeline_reason: string | null
  }>()
  if (!row) throw new Error('active8_snapshot_continuation_ticket_missing')
  if (!row.scheduler_job_id || row.pipeline_status === 'success') return false

  if (row.pipeline_status === 'waiting' && row.pipeline_reason === 'awaiting_premarket') {
    const { parkActive8PremarketTicket } = await import('./active8PremarketWait')
    await parkActive8PremarketTicket(env, { ...msg, active8PipelineWaitAttempt: 0 })
    return true
  }
  const attempt = Number(msg.active8PipelineWaitAttempt ?? 0)
  if (!Number.isInteger(attempt) || attempt < 0 || attempt >= PIPELINE_WAIT_MAX_ATTEMPTS) {
    await updateSchedulerExecutionTicket(db, {
      ticketId, runId, status: 'error', authority: 'durable_queue',
      summary: `active8_pipeline_publication_wait_exhausted:${businessDate}:${row.pipeline_status ?? 'missing'}`,
      error: 'active8_pipeline_publication_wait_exhausted',
    })
    throw new Error('active8_pipeline_publication_wait_exhausted')
  }
  await env.UPDATE_QUEUE.send({ ...msg, active8PipelineWaitAttempt: attempt + 1 }, {
    delaySeconds: PIPELINE_WAIT_DELAY_SECONDS,
  })
  return true
}

export async function settleActive8SnapshotContinuationTicket(
  env: Bindings,
  input: {
    businessDate: string
    callbackRunId: string
    status: 'success' | 'error' | 'skipped'
    summary: string
    error?: string
    schedulerTicketId?: string
    schedulerRunId?: string
    verifiedNativeL4Closure?: boolean
  },
): Promise<boolean> {
  const opsDb = databaseForDataDomain(env, 'ops')
  const ticketId = String(input.schedulerTicketId ?? '').trim()
  const runId = String(input.schedulerRunId ?? '').trim()
  if (Boolean(ticketId) !== Boolean(runId)) throw new Error('active8_snapshot_callback_ticket_identity_incomplete')
  const identityClause = ticketId ? ' AND ticket_id=? AND run_id=?' : ''
  const matches = await opsDb.prepare(`
    SELECT * FROM scheduler_execution_tickets_v1
     WHERE task='active8-oof-daily' AND business_date=? AND ticket_kind='logical_child'
       AND json_extract(metadata_json, '$.origin')=?
       AND json_extract(metadata_json, '$.active8_callback_run_id')=?${identityClause}
     LIMIT 2
  `).bind(input.businessDate, SNAPSHOT_CONTINUATION_ORIGIN, input.callbackRunId,
    ...(ticketId ? [ticketId, runId] : [])).all<SchedulerExecutionTicketRow>()
  // Old callbacks without ticket identity remain usable only when unambiguous.
  // A same-day callback run ID is shared by distinct snapshot deliveries.
  if ((matches.results ?? []).length > 1) throw new Error('active8_snapshot_callback_ticket_ambiguous')
  let ticket = matches.results?.[0]
  if (!ticket && input.status === 'success' && input.verifiedNativeL4Closure && ticketId) {
    const source = await opsDb.prepare(`
      SELECT * FROM scheduler_execution_tickets_v1
       WHERE ticket_id=? AND run_id=? AND business_date=?
         AND task='active8-oof-daily' AND ticket_kind='physical_root'
         AND status='success' AND status_authority='scheduler_http'
         AND last_summary LIKE '%status=native_l4_daily_accounted%'
         AND last_summary LIKE '%completion_scope=verified_formal_paper_plan%'
       LIMIT 1
    `).bind(ticketId, runId, input.businessDate).first<SchedulerExecutionTicketRow>()
    if (source?.last_summary?.startsWith(`run_id=${input.callbackRunId} status=native_l4_daily_accounted `)) {
      const children = await opsDb.prepare(`
        SELECT * FROM scheduler_execution_tickets_v1
         WHERE task='active8-oof-daily' AND business_date=? AND ticket_kind='logical_child'
           AND status='triggered'
           AND json_extract(metadata_json, '$.origin')=?
           AND json_extract(metadata_json, '$.active8_callback_run_id')=?
         LIMIT 2
      `).bind(input.businessDate, SNAPSHOT_CONTINUATION_ORIGIN, input.callbackRunId)
        .all<SchedulerExecutionTicketRow>()
      if ((children.results ?? []).length > 1) throw new Error('active8_snapshot_recovery_child_ambiguous')
      const child = children.results?.[0]
      const childUpdated = Date.parse(String(child?.updated_at ?? '').replace(' ', 'T') + 'Z')
      const sourceCompleted = Date.parse(String(source.completed_at ?? '').replace(' ', 'T') + 'Z')
      if (child && Number.isFinite(childUpdated)
        && Number.isFinite(sourceCompleted) && sourceCompleted > childUpdated
        && Date.now() - childUpdated >= STALE_SNAPSHOT_CHILD_MS) {
        const metadata = JSON.parse(child.metadata_json || '{}') as Record<string, unknown>
        const snapshot = await opsDb.prepare(`
          SELECT * FROM scheduler_execution_tickets_v1
           WHERE ticket_id=? AND root_ticket_id=? AND task='dataset-snapshot-export'
             AND status='success' AND run_id=?
           LIMIT 1
        `).bind(child.parent_ticket_id, child.root_ticket_id, metadata.snapshot_run_id)
          .first<SchedulerExecutionTicketRow>()
        const root = await loadLatestSchedulerRootTicket(opsDb, {
          schedulerJobId: 'evening-chain', businessDate: input.businessDate,
        })
        if (snapshot && root?.ticket_id === child.root_ticket_id
          && String(JSON.parse(snapshot.metadata_json || '{}').snapshot_id ?? '') === String(metadata.snapshot_id ?? '')
          && String(metadata.snapshot_id ?? '')) {
          await requireReadyBacktestSnapshot(env, input.businessDate, String(metadata.snapshot_id))
          ticket = await updateSchedulerExecutionTicket(opsDb, {
            ticketId: child.ticket_id, runId: child.run_id,
            status: 'success', authority: 'logical_child',
            summary: `active8 logical continuation reconciled from verified native L4 daily plan source_ticket=${source.ticket_id} source_run=${source.run_id} original_child=${child.ticket_id}`,
          })
        }
      }
    }
  }
  if (!ticket) return false
  const metadata = JSON.parse(ticket.metadata_json || '{}') as Record<string, unknown>
  if (String(metadata.active8_callback_run_id ?? '') !== input.callbackRunId) return false
  const terminal = ['success', 'error', 'skipped', 'blocked'].includes(ticket.status)
  if (terminal && ticket.status !== input.status) return false
  if (!terminal) {
    await updateSchedulerExecutionTicket(opsDb, {
      ticketId: ticket.ticket_id,
      runId: ticket.run_id,
      status: input.status,
      authority: 'logical_child',
      summary: input.summary,
      error: input.error,
    })
  }
  // The callback may have settled this exact child already, or a previous
  // delivery may have stopped after its commit. Child completion is not root
  // or KV closure; reconcile those again without rewriting the terminal child.
  const root = await loadLatestSchedulerRootTicket(opsDb, {
    schedulerJobId: 'evening-chain', businessDate: input.businessDate,
  })
  if (root && root.ticket_id !== ticket.root_ticket_id) return true
  const { closeEveningChainRootIfComplete } = await import('./eveningChainRootClosure')
  const closure = await closeEveningChainRootIfComplete(opsDb, {
    businessDate: input.businessDate,
  })
  if (closure.status === 'closed_success' || closure.status === 'closed_error') {
    await logSchedulerResult(env.KV, 'evening-chain', {
      status: closure.status === 'closed_success' ? 'success' : 'error',
      summary: closure.summary,
      error: closure.blockers.length ? closure.blockers.join(',') : undefined,
      duration_ms: 0,
      run_id: closure.canonical_run_id ?? input.callbackRunId,
      run_date: input.businessDate,
      strict: true,
    }, env)
  }
  return true
}

// Card #956 (P3 ops 956-b3): Additive PG-native SQL constants & builder (D1 runtime untouched).
// Explicit 24-column projection (zero SELECT *) + deterministic tie-breakers matching SQLite
// idx_scheduler_execution_tickets_business_date (legacy_rowid ASC) and
// idx_scheduler_execution_tickets_status (updated_at DESC NULLS LAST, legacy_rowid ASC).
const SCHEDULER_EXECUTION_TICKET_PG_COLUMNS =
  'ticket_id, dedupe_key, root_ticket_id, parent_ticket_id, scheduler_job_id, task, ' +
  'business_date, scheduled_at, run_id, attempt_id, ticket_kind, status, status_authority, ' +
  'attempt_count, payload_checksum, last_summary, last_error, metadata_json, accepted_at, ' +
  'started_at, completed_at, expires_at, created_at, updated_at'

export function buildFindActive8SnapshotChildTicketsPgSql(hasTicketIdentity: boolean): string {
  const identityClause = hasTicketIdentity ? '\n   AND ticket_id = $4\n   AND run_id = $5' : ''
  return `SELECT ${SCHEDULER_EXECUTION_TICKET_PG_COLUMNS}
  FROM ops.scheduler_execution_tickets_v1
 WHERE task = 'active8-oof-daily'
   AND business_date = $1
   AND ticket_kind = 'logical_child'
   AND CASE
         WHEN sv_compat.json_valid(metadata_json)
         THEN metadata_json::jsonb @> jsonb_build_object('origin', $2::text, 'active8_callback_run_id', $3::text)
         ELSE FALSE
       END${identityClause}
 ORDER BY legacy_rowid ASC
 LIMIT 2`
}

export const ACTIVE8_SNAPSHOT_READY_CONTINUATION_PG_SQL = {
  requireReadyBacktestSnapshot: {
    statementKey: 'learning:read:e24fc48a8903e75b',
    pgSql: `SELECT snapshot_id, business_date, kind, access_tier, status
  FROM learning.dataset_snapshots
 WHERE snapshot_id = $1
   AND business_date = $2
   AND kind = 'backtest_dataset'
   AND access_tier = 'compute'
   AND status = 'ready'
 LIMIT 1`,
  },
  readChildTicketPipelineStage: {
    statementKey: 'ops:read:9c731e4f42ad90c8',
    pgSql: `SELECT root.scheduler_job_id, stage.status AS pipeline_status, stage.last_error AS pipeline_reason
  FROM ops.scheduler_execution_tickets_v1 AS child
  JOIN ops.scheduler_execution_tickets_v1 AS root
    ON root.ticket_id = child.root_ticket_id
  LEFT JOIN ops.pipeline_stage_runs AS stage
    ON stage.business_date = child.business_date
   AND stage.stage = 'pipeline_execution'
 WHERE child.ticket_id = $1
   AND child.run_id = $2
   AND child.business_date = $3
 LIMIT 1`,
  },
  findVerifiedNativeL4PhysicalRoot: {
    statementKey: 'ops:read:03588f290e1d52f7',
    pgSql: `SELECT ${SCHEDULER_EXECUTION_TICKET_PG_COLUMNS}
  FROM ops.scheduler_execution_tickets_v1
 WHERE ticket_id = $1
   AND run_id = $2
   AND business_date = $3
   AND task = 'active8-oof-daily'
   AND ticket_kind = 'physical_root'
   AND status = 'success'
   AND status_authority = 'scheduler_http'
   AND last_summary ILIKE '%status=native_l4_daily_accounted%'
   AND last_summary ILIKE '%completion_scope=verified_formal_paper_plan%'
 LIMIT 1`,
  },
  findTriggeredSnapshotChildForRecovery: {
    statementKey: 'ops:read:683e32b75e4e7e75',
    pgSql: `SELECT ${SCHEDULER_EXECUTION_TICKET_PG_COLUMNS}
  FROM ops.scheduler_execution_tickets_v1
 WHERE task = 'active8-oof-daily'
   AND business_date = $1
   AND ticket_kind = 'logical_child'
   AND status = 'triggered'
   AND CASE
         WHEN sv_compat.json_valid(metadata_json)
         THEN metadata_json::jsonb @> jsonb_build_object('origin', $2::text, 'active8_callback_run_id', $3::text)
         ELSE FALSE
       END
 ORDER BY updated_at DESC NULLS LAST, legacy_rowid ASC
 LIMIT 2`,
  },
  findCompletedDatasetSnapshotParent: {
    statementKey: 'ops:read:9279d18fd1102d64',
    pgSql: `SELECT ${SCHEDULER_EXECUTION_TICKET_PG_COLUMNS}
  FROM ops.scheduler_execution_tickets_v1
 WHERE ticket_id = $1
   AND root_ticket_id = $2
   AND task = 'dataset-snapshot-export'
   AND status = 'success'
   AND run_id = $3
 LIMIT 1`,
  },
} as const
