import { Hono, type Context } from 'hono'
import { twToday } from '../lib/dateUtils'
import { resolveEveningWatchdogBusinessDate } from '../lib/eveningWatchdogBusinessDate'
import { resolveActive8DailyBusinessDate } from '../lib/active8DailyBusinessDate'
import { requireServiceToken } from '../lib/auth'
import type { Bindings, Variables } from '../types'
import type { SchedulerCallbackContext, TaskHandler } from '../lib/adminTriggerTaskMap'
import { resolveNextTwSessionClosure, shouldRunScheduledTask } from '../lib/schedulerPolicy'
import { databaseForDataDomain } from '../lib/dataDomainRegistry'
import { setOpsRuntimeTicket } from '../lib/opsRuntimeScope'
import { paperExecutionNow } from '../lib/paperExecutionScope'
import { parseActive8TriggerProducers } from '../lib/active8OofProducerPolicy'
import {
  admitSchedulerExecutionTicket,
  failAcceptedSchedulerTicket,
  failStartedSchedulerTicket,
  schedulerDeliveryIdentity,
  schedulerHttpResultTicketStatus,
  SYNC_EXECUTION_STARTED_SUMMARY,
  settleSchedulerHttpTicket,
  updateSchedulerExecutionTicket,
  type SchedulerExecutionTicketAuthority,
  type SchedulerTicketAdmission,
  type SchedulerExecutionTicketStatus,
} from '../lib/schedulerExecutionTickets'

interface TriggerRouteDeps {
  buildTaskMap: (c: any, schedulerContext?: SchedulerCallbackContext) => Record<string, TaskHandler>
}

const SCHEDULER_TASK_ALIASES: Record<string, string> = {
  'model-ic-tracker': 'model-ic-full-check',
}

export function resolveSchedulerTaskAlias(task: string): string {
  return SCHEDULER_TASK_ALIASES[task] ?? task
}

// S12 calibration, research recovery and replay were retired on 2026-12-02. A Cloud Scheduler job left
// behind (weekly-s12-smcvwap-calibration) or a manual call gets an explicit retired receipt: no ticket,
// lease, queue message or D1 write, and a 2xx so Scheduler does not retry it as a failure.
export const RETIRED_TRIGGER_TASKS: Readonly<Record<string, string>> = {
  's12-smcvwap-calibration': 's12_weekly_calibration_retired_2026_12_02',
  's12-research-recovery': 's12_research_recovery_retired_2026_12_02',
  's12-replay-backfill': 's12_replay_retired_2026_12_02',
}
const SYNC_REQUIRED_TASKS = new Set([
  'evening-chain',
  'market-close-refresh',
  'daily-execution-paper-lineage',
  'paired-native-execution',
  'update', 'pipeline', 'post-screener-pipeline',
  'intraday-rescore',
  'alpha-quality', 'sector-leaders', 'optuna-queue',
  'weekly-backtest',
  'corporate-history-weekly',
  'mops-openapi-archive',
  'pg-mirror-catchup',
  'pg-mirror-parity',
  'tw-news-ingest', 'tw-news-ingest-premarket', 'tw-news-official-daily',
  'regime-shadow-v4-daily',
  'weekly-drift-retrain',
  'weekly-readiness', 'monthly-readiness',
  'model-ic-full-check',
  'weekly-optuna',
  'l4-alpha-ev-refresh', 'allocator-ev-fusion-refresh', 'opb-arm-prior-refresh',
  'allocator-ev-feature-snapshot-backfill',
  'monthly-optuna', 'monthly-l4-alpha-ev-refresh', 'monthly-allocator-ev-fusion-refresh', 'monthly-opb-arm-prior-refresh', 'monthly-strategy-mining',
  'finlab-v4-backfill',
  'finlab-taxonomy-refresh',
  'finlab-revenue-monthly',
  'finlab-fundamental-quarterly',
  'finlab-backfill-watchdog',
  'indicator-queue-watchdog',
  'allocator-ev-readiness',
  'allocator-ev-lifecycle-watchdog',
  'active8-oof-lifecycle', 'active8-oof-daily', 'active8-oof-weekly', 'active8-oof-monthly',
  'strategy-learning', 'strategy-learning-finalize',
  'selection-reference-repair', 'selection-reference-identity-repair',
  'audit-json-retention',
  'retention-archive-only',
  'retention-hot-window-drain',
  'retention-cold-restamp-market-risk',
  'legacy-evidence-migration', 'legacy-strategy-evidence-migration', 'legacy-hot-data-retirement', 'artifact-reconcile', 'd1-evidence-scrub', 'r2-retention-sweep',
  'orphan-reachability-gc', 'storage-health-check', 'storage-health-gate',
  'storage-integrity-audit', 'storage-capacity-report',
  'learning-retention-readiness',
  'data-domain-shadow-backfill',
  'data-domain-shadow-backfill-next',
  'data-domain-control-revision-trigger-install',
  'data-domain-writer-epoch-trigger-install',
  'data-domain-cutover-probe',
  'strategy-evidence-metrics',
  'strategy-evidence-owner-calibration',
])

// Card #965 (CR r1 #1): Exit-capable tasks MUST NOT fail 500 at the HTTP admin trigger
// entry when Cloudflare KV is unreadable; rate-limit and scheduler:pause:global KV failures
// degrade explicitly (with operator alert) and delegate fail-closed verification to the
// Cloud SQL outage snapshot. All non-exit tasks preserve exact existing fail-closed behavior.
// Keep AFTER SYNC_REQUIRED_TASKS (governance tests inspect the first Set in this file).
const KV_OUTAGE_EXIT_CAPABLE_TASKS = new Set([
  'intraday-check',
  'eod-exit',
  'intraday-rescore',
])

function isDurableQueueTask(task: string): task is 'external-evidence' | 'weekly-cleanup' {
  return task === 'external-evidence' || task === 'weekly-cleanup'
}

function buildRunId(task: string): string {
  const suffix = Math.random().toString(36).slice(2, 10)
  return `${task}-${Date.now()}-${suffix}`
}

async function putRunLog(
  kv: KVNamespace,
  task: string,
  runId: string,
  payload: Record<string, unknown>,
): Promise<void> {
  await kv.put(
    `scheduler:manual:${task}:${runId}`,
    JSON.stringify({
      task,
      run_id: runId,
      timestamp: new Date().toISOString(),
      ...payload,
    }),
    { expirationTtl: 7 * 86400 },
  )
}

export function createAdminTriggerRoutes(deps: TriggerRouteDeps) {
  const routes = new Hono<{ Bindings: Bindings; Variables: Variables }>()

  routes.get('/api/admin/historical-lineage-boundary', async (c) => {
    const authError = await requireServiceToken(c)
    if (authError) return authError

    const task = c.req.query('task') || 'pipeline'
    const signalDate = c.req.query('date') || ''
    if (!/^\d{4}-\d{2}-\d{2}$/.test(signalDate)) {
      return c.json({ success: false, error: 'date must be YYYY-MM-DD' }, 400)
    }
    const {
      HISTORICAL_CANONICAL_LINEAGE_WRITER_TASKS,
      historicalLearningLineageDecision,
    } = await import('../lib/historicalLearningLineageGuard')
    if (!HISTORICAL_CANONICAL_LINEAGE_WRITER_TASKS.has(task)) {
      return c.json({ success: false, error: `unsupported historical lineage task: ${task}` }, 400)
    }
    const boundary = await historicalLearningLineageDecision(databaseForDataDomain(c.env, 'market'), c.env.KV, task, signalDate)
    return c.json({
      success: true,
      schema_version: 'historical-learning-lineage-boundary-v1',
      calendar_owner: 'worker.schedulerPolicy.nextTwTradingDate',
      boundary,
    })
  })

  type TriggerContext = Context<{ Bindings: Bindings; Variables: Variables }>
  type AdmittedTicket = { db?: D1Database; ticketId?: string; runId?: string }
  routes.post('/api/admin/trigger/:task', async (c) => {
    // FU1: a throw after admission and before execution (rate limit KV, lineage guard,
    // scheduler policy, storage admission, ticket writes) must not leave the ticket `accepted`,
    // where it shows as running and swallows Scheduler retries as duplicate_inflight. Only a
    // ticket that is still accepted and never started is settled; the response is unchanged.
    const admitted: AdmittedTicket = {}
    try {
      return await handleTrigger(c, admitted)
    } catch (error) {
      if (admitted.db && admitted.ticketId && admitted.runId) {
        // Same NEW-94 redaction as the inner execution catch: the ticket row is stored in ops D1.
        const { redactSchedulerRunText } = await import('../lib/schedulerRunLogger')
        const message = redactSchedulerRunText(error instanceof Error ? error.message : String(error), c.env)
        const input = { ticketId: admitted.ticketId, runId: admitted.runId, error: message }
        // A throw after the sync start (its own settle write failed) would otherwise leave it running.
        await failAcceptedSchedulerTicket(admitted.db, input)
          .then((settled) => settled || failStartedSchedulerTicket(admitted.db!, input))
          .catch((settleError) => console.warn('[admin-trigger] admitted ticket settlement failed:', settleError))
      }
      console.error('[admin-trigger] request failed:', error)
      throw error
    }
  })

  const handleTrigger = async (c: TriggerContext, admitted: AdmittedTicket): Promise<Response> => {
    const authError = await requireServiceToken(c)
    if (authError) return authError

    const requestedTask = c.req.param('task')
    const task = resolveSchedulerTaskAlias(requestedTask)
    const retiredReason = RETIRED_TRIGGER_TASKS[task]
    if (retiredReason) {
      console.warn(`[admin-trigger] retired task ${task} acknowledged without work scheduler_job=${c.req.header('X-CloudScheduler-JobName') ?? 'manual'}`)
      return c.json({ success: true, skipped: true, retired: true, task, reason: retiredReason }, 200)
    }
    const maintenanceBackfill = task === 'data-domain-shadow-backfill'
    const minuteTask = task === 'intraday-check' || task === 'paired-native-execution' || task === 'strategy-nav-execution'
    const rateLimitNamespace = maintenanceBackfill
      ? 'admin-maintenance:data-domain-shadow-backfill'
      : minuteTask ? `admin-minute:${task}` : 'admin'
    const rateLimit = maintenanceBackfill ? 500 : minuteTask ? 90 : 100
    const rlKey = `ratelimit:${rateLimitNamespace}:${new Date(Date.now() + 8 * 3600_000).toISOString().slice(0, 13)}`
    let requestedRunDate = c.req.query('date') || undefined
    const schedulerContext: SchedulerCallbackContext = {}
    const taskMap = deps.buildTaskMap(c, schedulerContext)
    const fn = taskMap[task]
    if (!fn) return c.json({ error: `Unknown task: ${task}`, available: Object.keys(taskMap) }, 400)

    if (['active8-oof-monthly', 'active8-oof-weekly', 'active8-oof-daily', 'active8-oof-lifecycle'].includes(task)) {
      const rawCadence = c.req.query('cadence')
      const active8Cadence: 'daily' | 'weekly' | 'monthly' = task === 'active8-oof-monthly'
        ? 'monthly'
        : task === 'active8-oof-weekly'
          ? 'weekly'
          : task === 'active8-oof-daily'
            ? 'daily'
            : rawCadence === 'monthly'
              ? 'monthly'
              : rawCadence === 'weekly'
                ? 'weekly'
                : 'daily'
      let triggerBody: Record<string, unknown> | null = null
      const rawBodyText = await c.req.text().catch(() => '')
      if (rawBodyText.trim().length > 0) {
        let parsed: unknown
        try {
          parsed = JSON.parse(rawBodyText)
        } catch {
          return c.json({ success: false, error: 'active8_oof_trigger_body_invalid:malformed_json' }, 400)
        }
        if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed)) {
          return c.json({ success: false, error: 'active8_oof_trigger_body_invalid:expected_object' }, 400)
        }
        triggerBody = parsed as Record<string, unknown>
      }
      try {
        const producers = parseActive8TriggerProducers({
          cadence: active8Cadence,
          query: {
            producer: c.req.query('producer'),
            oof_producer: c.req.query('oof_producer'),
            full_fit_producer: c.req.query('full_fit_producer'),
          },
          body: triggerBody,
        })
        if (producers.oofProducer) schedulerContext.oofProducer = producers.oofProducer
        if (producers.fullFitProducer) schedulerContext.fullFitProducer = producers.fullFitProducer
      } catch (error) {
        const message = error instanceof Error ? error.message : String(error)
        return c.json({ success: false, error: message }, 400)
      }
    }

    const ticketDb = databaseForDataDomain(c.env, 'ops')
    let ticketAdmission: SchedulerTicketAdmission
    try {
      requestedRunDate = await resolveEveningWatchdogBusinessDate(c.env, task, requestedRunDate)
      requestedRunDate = await resolveActive8DailyBusinessDate(c.env, task, requestedRunDate)
      schedulerContext.businessDate = requestedRunDate
      ticketAdmission = await admitSchedulerExecutionTicket(ticketDb, {
        identity: schedulerDeliveryIdentity(c.req.raw.headers),
        task,
        requestedRunDate,
        proposedRunId: buildRunId(task),
        metadata: {
          requested_task: requestedTask,
          ...(schedulerContext.oofProducer ? { oof_producer: schedulerContext.oofProducer } : {}),
          ...(schedulerContext.fullFitProducer ? { full_fit_producer: schedulerContext.fullFitProducer } : {}),
        },
      })
    } catch (error) {
      const message = error instanceof Error ? error.message : String(error)
      const identityConflict = message.includes('Cloud Scheduler') || message.includes('unmanaged Cloud Scheduler')
      return c.json(
        { success: false, error: `scheduler ticket admission failed: ${message}` },
        identityConflict ? 409 : 503,
      )
    }
    const executionRunId = ticketAdmission.ticket.run_id
    const schedulerTicketId = ticketAdmission.ticket.ticket_id
    schedulerContext.schedulerTicketId = schedulerTicketId
    schedulerContext.schedulerRunId = executionRunId
    schedulerContext.isManualTrigger = !c.req.header('X-CloudScheduler-JobName') && !ticketAdmission.ticket.scheduler_job_id
    // L1 correlation id for this request: Worker logs, chain stage state, ml-controller header.
    setOpsRuntimeTicket({ task, ticketId: schedulerTicketId, rootTicketId: ticketAdmission.ticket.root_ticket_id,
      attempt: ticketAdmission.ticket.attempt_count, businessDate: ticketAdmission.ticket.business_date })
    if (task === 'audit-json-retention') schedulerContext.businessDate = ticketAdmission.ticket.business_date
    const updateTicket = (
      status: SchedulerExecutionTicketStatus,
      authority: SchedulerExecutionTicketAuthority,
      summary?: string,
      error?: string,
    ) => updateSchedulerExecutionTicket(ticketDb, {
      ticketId: schedulerTicketId,
      runId: executionRunId,
      status,
      authority,
      summary,
      error,
    })
    // FU17: post-execution result. A blocked result keeps a ticket its owner already triggered; true
    // then means the owner keeps the ticket and its scheduler run log, so the caller skips that log.
    const settleTicket = async (status: SchedulerExecutionTicketStatus, summary: string): Promise<boolean> => {
      const settled = await settleSchedulerHttpTicket(ticketDb, { ticketId: schedulerTicketId, runId: executionRunId, status, summary })
      return status === 'blocked' && settled.status === 'triggered'
    }
    if (!ticketAdmission.shouldExecute) {
      const terminal = ['success', 'error', 'skipped', 'blocked'].includes(ticketAdmission.ticket.status)
      const response = {
        success: ticketAdmission.ticket.status === 'success' || ticketAdmission.ticket.status === 'skipped',
        duplicate: true,
        reason: ticketAdmission.reason,
        task,
        run_id: executionRunId,
        ticket_id: schedulerTicketId,
        ticket_status: ticketAdmission.ticket.status,
      }
      return terminal ? c.json(response, 200) : c.json(response, 202)
    }
    // From here this request owns the admitted ticket.
    Object.assign(admitted, { db: ticketDb, ticketId: schedulerTicketId, runId: executionRunId })

    const isExitCapableTask = KV_OUTAGE_EXIT_CAPABLE_TASKS.has(task)
    const degradedKvGateReasons: string[] = []
    let exitEntryKv: KVNamespace = c.env.KV
    let exitKvTrip: ((reason: string) => void) | null = null
    if (isExitCapableTask) {
      const { createRoundBoundedExitKv } = await import('../lib/paperKvOutageSnapshot')
      const bounded = createRoundBoundedExitKv(c.env.KV)
      exitEntryKv = bounded.kv
      exitKvTrip = bounded.trip
      schedulerContext.roundKvBudget = bounded.budget
      let rlCount = 0
      let rlReadOk = false
      try {
        rlCount = parseInt((await exitEntryKv.get(rlKey)) ?? '0', 10)
        rlReadOk = true
      } catch {
        degradedKvGateReasons.push('rate_limit_kv_read_unreadable_bypassed')
        schedulerContext.entryCheckKvDegraded = true
      }
      if (rlReadOk) {
        if (rlCount >= rateLimit) {
          const summary = `rate limit exceeded (${rateLimit}/hr)`
          await updateTicket('blocked', 'scheduler_http', summary, summary)
          return c.json({ success: false, error: summary, ticket_id: schedulerTicketId }, 429)
        }
        try {
          await exitEntryKv.put(rlKey, String(rlCount + 1), { expirationTtl: 3600 })
        } catch {
          degradedKvGateReasons.push('rate_limit_kv_write_unreadable_bypassed')
          schedulerContext.entryCheckKvDegraded = true
        }
      }
    } else {
      const rlCount = parseInt((await c.env.KV.get(rlKey)) ?? '0', 10)
      if (rlCount >= rateLimit) {
        const summary = `rate limit exceeded (${rateLimit}/hr)`
        await updateTicket('blocked', 'scheduler_http', summary, summary)
        return c.json({ success: false, error: summary, ticket_id: schedulerTicketId }, 429)
      }
      await c.env.KV.put(rlKey, String(rlCount + 1), { expirationTtl: 3600 })
    }

    if (requestedRunDate) {      const {
        historicalLearningLineageBlockedMessage,
        historicalLearningLineageDecision,
      } = await import('../lib/historicalLearningLineageGuard')
      const lineageBoundary = await historicalLearningLineageDecision(databaseForDataDomain(c.env, 'market'), c.env.KV, task, requestedRunDate)
      if (!lineageBoundary.allowed) {
        await updateTicket('blocked', 'scheduler_http', 'historical learning lineage boundary blocked')
        return c.json({
          success: false,
          error: historicalLearningLineageBlockedMessage(lineageBoundary),
          boundary: lineageBoundary,
        }, 409)
      }
    }

    const {
      classifySchedulerSummary, logSchedulerResult, redactSchedulerRunText, schedulerRunLogSummary,
    } = await import('../lib/schedulerRunLogger')
    const indicatorWatchdogFallbackDate = task === 'indicator-queue-watchdog' && !requestedRunDate
      ? (await import('../lib/indicatorQueueRecovery')).resolveIndicatorWatchdogDate(undefined)
      : requestedRunDate
    const receiptRunDate = () => (
      task === 'indicator-queue-watchdog'
        ? (schedulerContext.businessDate ?? indicatorWatchdogFallbackDate)
        : requestedRunDate
    )
    const nowTw = new Date(paperExecutionNow() + 8 * 3600_000)
    const twDateForEntry = nowTw.toISOString().slice(0, 10)
    let clearSnapshotPauseAfterRunDate: string | null = null
    if (!c.req.query('force')) {
      let decision: Awaited<ReturnType<typeof shouldRunScheduledTask>> | null = null
      try {
        decision = await shouldRunScheduledTask({ task, kv: isExitCapableTask ? exitEntryKv : c.env.KV, nowTw, checkAdHocClosure: true, alertEnv: c.env })
      } catch (policyErr) {
        if (!isExitCapableTask) throw policyErr
        // Weekend check needs zero KV and MUST still skip even during total KV outage.
        const dow = nowTw.getUTCDay()
        if (dow === 0 || dow === 6) {
          const summary = `skipped by scheduler policy: weekend:${twDateForEntry}; kv_outage_degraded`
          await updateTicket('skipped', 'scheduler_http', summary)
          return c.json({
            success: true,
            skipped: true,
            task,
            tw_date: twDateForEntry,
            policy: 'trading_day',
            reason: `weekend:${twDateForEntry}`,
            message: `${task} ${summary}`,
          })
        }
        // CR r4 Required #4: Distinguish "holiday key failed while pause switch IS readable & NOT paused"
        // from "pause switch itself is unreadable" (fail-closed if unreadable or paused!).
        const { kvGetTextWithRetry, recordPaperKvOutageSnapshotPause } = await import('../lib/paperKvOutageSnapshot')
        const pauseProbe = await kvGetTextWithRetry(exitEntryKv, 'scheduler:pause:global', { attempts: 1, delayMs: 0 })
        if (pauseProbe.ok && pauseProbe.value !== null) {
          const pauseReason = `global_pause:${String(pauseProbe.value || 'paused').slice(0, 120)}`
          await recordPaperKvOutageSnapshotPause(c.env, twDateForEntry, pauseReason)
          const summary = `skipped by scheduler policy: ${pauseReason}`
          await updateTicket('skipped', 'scheduler_http', summary)
          await logSchedulerResult(exitEntryKv, task, { status: 'skipped', summary, duration_ms: 0, run_date: receiptRunDate() }).catch(() => {})
          return c.json({
            success: true,
            skipped: true,
            task,
            tw_date: twDateForEntry,
            policy: 'trading_day',
            reason: pauseReason,
            message: `${task} ${summary}`,
          })
        }
        if (pauseProbe.ok && pauseProbe.value === null) {
          // Pause switch is explicitly readable and NOT paused; a non-pause key (e.g. holiday) failed.
          schedulerContext.entryConfirmedNotPaused = true
          clearSnapshotPauseAfterRunDate = twDateForEntry
          degradedKvGateReasons.push('scheduler_policy_holiday_kv_unreadable_not_paused')
        } else {
          // Pause switch itself is unreadable -> fail-closed against any recorded snapshot pause!
          degradedKvGateReasons.push('scheduler_policy_kv_unreadable_pause_switch_unknown')
          exitKvTrip?.('scheduler_policy_pause_unreadable')
        }
        schedulerContext.policyReason = 'kv_outage_degraded_exit_fallback'
        schedulerContext.tradingDayConfirmed = false
        schedulerContext.entryCheckKvDegraded = true
        schedulerContext.entryCheckKvDegradedReasons = [...degradedKvGateReasons]
      }
      if (decision) {
        schedulerContext.policyReason = decision.reason
        if (!decision.shouldRun) {
          // CR r3 Required #1: Record global pause onto today's Cloud SQL snapshot row (reversible columns)
          // so a subsequent KV outage or pause-key failure cannot forget the pause and execute sells.
          if (isExitCapableTask && decision.reason.startsWith('global_pause:')) {
            const { recordPaperKvOutageSnapshotPause } = await import('../lib/paperKvOutageSnapshot')
            await recordPaperKvOutageSnapshotPause(c.env, decision.twDate, decision.reason)
          }
          const summary = `skipped by scheduler policy: ${decision.reason}`
          await updateTicket('skipped', 'scheduler_http', summary)
          await logSchedulerResult(isExitCapableTask ? exitEntryKv : c.env.KV, task, { status: 'skipped', summary, duration_ms: 0, run_date: receiptRunDate() })
            .catch((logErr) => { if (!isExitCapableTask) throw logErr; console.warn('[admin-trigger] skipped log failed (non-fatal):', logErr) })
          return c.json({
            success: true,
            skipped: true,
            task,
            tw_date: decision.twDate,
            policy: decision.policy.kind,
            reason: decision.reason,
            message: `${task} ${summary}`,
          })
        }
        if (isExitCapableTask) {
          schedulerContext.entryConfirmedNotPaused = true
          clearSnapshotPauseAfterRunDate = decision.twDate
        }
        if (decision.policy.holidayGated) {
          schedulerContext.tradingDayConfirmed = true
        }
        if (task === 'evening-chain') {
          // A closure announced tonight for the next session must be on record
          // before the chain resolves its target trading date.
          await resolveNextTwSessionClosure(c.env.KV, decision.twDate, c.env)
            .catch((error) => console.error('[evening-chain] next-session closure check failed:', error))
        }
      }
    }
    if (degradedKvGateReasons.length > 0) {
      schedulerContext.entryCheckKvDegraded = true
      schedulerContext.entryCheckKvDegradedReasons = [...degradedKvGateReasons]
      console.warn(
        `[admin-trigger] ${task} KV gate degraded (${degradedKvGateReasons.join(',')}); delegating fail-closed verification and deduped alerting to Cloud SQL snapshot runtime.`,
      )
    }

    const { inspectStorageAdmission } = await import('../lib/storageAdmissionControl')
    const storageAdmission = await inspectStorageAdmission(c.env, task)
    if (!storageAdmission.allowed) {
      const summary = `blocked by storage admission: ${storageAdmission.reason} utilization=${storageAdmission.utilizationPct ?? 'unknown'}%`
      if (task === 'optuna-queue') {
        await updateTicket('skipped', 'scheduler_http', summary)
        await logSchedulerResult(c.env.KV, task, {
          status: 'skipped',
          summary,
          duration_ms: 0,
          run_date: receiptRunDate(),
        }, c.env as any)
        return c.json({
          success: true,
          skipped: true,
          task,
          reason: summary,
          storage_admission: storageAdmission,
        })
      }
      await updateTicket('blocked', 'scheduler_http', summary, summary)
      await logSchedulerResult(c.env.KV, task, {
        status: 'error',
        summary,
        duration_ms: 0,
        run_date: receiptRunDate(),
        strict: true,
      }, c.env as any)
      return c.json({
        success: false,
        error: summary,
        storage_admission: storageAdmission,
      }, 507)
    }

    const syncMode = c.req.query('sync') === '1'
    if (SYNC_REQUIRED_TASKS.has(task) && !syncMode) {
      await updateTicket('blocked', 'scheduler_http', `${task} requires sync=1`)
      return c.json({
        success: false,
        error: `${task} requires sync=1 so Scheduler can observe data-readiness failures`,
      }, 409)
    }

    const longRunning = new Set([
      'pipeline',
      'evening-chain',
      'market-close-refresh',
      'ml',
      'update',
      'ml-warmup',
      'recommendation',
      'screener',
      'intraday-rescore',
      'backtest',
      'weekly-backtest',
      'weekly-drift-retrain',
      'monte-carlo',
      'pbo',
      'alpha-quality',
      'finlab-v4-backfill',
      'finlab-backfill-watchdog',
      'indicator-queue-watchdog',
      'allocator-ev-lifecycle-watchdog',
  'active8-oof-lifecycle', 'active8-oof-daily', 'active8-oof-weekly', 'active8-oof-monthly',
      'strategy-learning',
      'audit-json-retention',
      'retention-archive-only',
      'retention-hot-window-drain',
      'artifact-reconcile',
      'legacy-evidence-migration',
      'legacy-strategy-evidence-migration',
      'legacy-hot-data-retirement',
      'd1-evidence-scrub',
      'r2-retention-sweep',
      'orphan-reachability-gc',
      'storage-health-check',
      'storage-health-gate',
      'storage-integrity-audit',
      'storage-capacity-report',
      'learning-retention-readiness',
      'data-domain-shadow-backfill',
      'data-domain-writer-epoch-trigger-install',
      'weekly-optuna',
      'l4-alpha-ev-refresh',
      'allocator-ev-fusion-refresh',
      'opb-arm-prior-refresh',
      'allocator-ev-feature-snapshot-backfill',
      'monthly-optuna',
      'monthly-l4-alpha-ev-refresh',
      'monthly-allocator-ev-fusion-refresh',
      'monthly-opb-arm-prior-refresh',
      'monthly-strategy-mining',
      'weekly-cleanup',
      'weekly-readiness',
      'monthly-readiness',
      'optuna-queue',
      'external-evidence',
      'strategy-learning-finalize',
      'selection-reference-repair',
      'selection-reference-identity-repair',
    ])

    if (longRunning.has(task) && !syncMode) {
      const t0 = Date.now()
      const runId = executionRunId
      const durableQueue = isDurableQueueTask(task)
      await updateTicket(
        durableQueue ? 'queued' : 'running',
        durableQueue ? 'durable_queue' : 'scheduler_http',
        'accepted by admin trigger',
      )
      await logSchedulerResult(c.env.KV, task, {
        status: 'running',
        summary: `started (background) run_id=${runId}`,
        duration_ms: 0,
        run_id: runId,
        run_date: receiptRunDate(),
        strict: true,
      })
      await putRunLog(c.env.KV, task, runId, {
        status: 'running',
        summary: 'started (background)',
        duration_ms: 0,
        run_date: receiptRunDate(),
      })
      // HTTP waitUntil is capped after response; these 100s+ tasks require the 15-minute Queue consumer owner.
      if (durableQueue) {
        const runDate = requestedRunDate ?? twToday()
        try {
          await c.env.UPDATE_QUEUE.send({
            type: 'scheduled_admin_task',
            scheduledTask: task,
            cursor: 0,
            triggerTime: runDate,
            runId,
            schedulerTicketId,
          })
        } catch (error) {
          const summary = error instanceof Error ? error.message : String(error)
          await updateTicket('error', 'durable_queue', `durable queue enqueue failed: ${summary}`, summary)
          await logSchedulerResult(c.env.KV, task, {
            status: 'error',
            summary: `durable queue enqueue failed: ${summary}`,
            duration_ms: Date.now() - t0,
            run_id: runId,
            run_date: runDate,
            strict: true,
          }, c.env as any)
          await putRunLog(c.env.KV, task, runId, {
            status: 'error',
            summary: `durable queue enqueue failed: ${summary}`,
            duration_ms: Date.now() - t0,
            run_date: runDate,
          })
          return c.json({
            success: false,
            error: `durable queue enqueue failed: ${summary}`,
            task,
            run_id: runId,
            ticket_id: schedulerTicketId,
          }, 503)
        }
        return c.json({
          success: true,
          message: `${task} queued for durable execution`,
          triggered_at: new Date().toISOString(),
          mode: 'durable_queue',
          run_id: runId,
          run_date: runDate,
          ticket_id: schedulerTicketId,
        }, 202)
      }

      c.executionCtx.waitUntil((async () => {
        try {
          const result = await fn()
          const summary = typeof result === 'string' ? result : JSON.stringify(result)?.slice(0, 200) ?? ''
          const logSummary = schedulerRunLogSummary(result, c.env)
          const status = classifySchedulerSummary(summary)
          // Maintenance's queue owns its ticket from admission through terminal receipt.
          const maintenanceOwned = task === 'audit-json-retention' && /\bmaintenance_owner=durable_queue\b/.test(summary)
          const ownerKept = !maintenanceOwned && await settleTicket(schedulerHttpResultTicketStatus(task, status), summary)
          if (!maintenanceOwned && !ownerKept && !await finLabOwnsRunLog(c.env, task, requestedRunDate, summary)) await logSchedulerResult(c.env.KV, task, {
            status,
            summary: logSummary,
            duration_ms: Date.now() - t0,
            run_id: finLabRunLogId(task, summary) ?? runId,
            run_date: receiptRunDate(),
          })
          if (!maintenanceOwned) await putRunLog(c.env.KV, task, runId, {
            status,
            summary: logSummary,
            duration_ms: Date.now() - t0,
            run_date: receiptRunDate(),
          })
        } catch (e: any) {
          await updateTicket('error', 'scheduler_http',
            redactSchedulerRunText(e?.message ?? 'Unknown error', c.env), redactSchedulerRunText(String(e), c.env))
          const alertDedupScope = task === 'pg-mirror-parity'
            ? (c.req.query('mode')?.trim().toLowerCase() === 'weekly' ? 'weekly' : 'daily')
            : undefined
          await logSchedulerResult(
            c.env.KV,
            task,
            {
              status: 'error',
              summary: e?.message ?? 'Unknown error',
              duration_ms: Date.now() - t0,
              run_id: runId,
              error: String(e),
              run_date: receiptRunDate(),
              ...(alertDedupScope ? { alert_dedup_scope: alertDedupScope } : {}),
            },
            c.env as any,
          )
          await putRunLog(c.env.KV, task, runId, {
            status: 'error',
            summary: redactSchedulerRunText(e?.message ?? 'Unknown error', c.env),
            duration_ms: Date.now() - t0,
            error: redactSchedulerRunText(String(e), c.env),
            run_date: receiptRunDate(),
          })
        }
      })())
      return c.json({
        success: true,
        message: `${task} 已改為背景執行，請查看 scheduler run log`,
        triggered_at: new Date().toISOString(),
        mode: 'async',
        run_id: runId,
        ticket_id: schedulerTicketId,
      }, 202)
    }

    const t0 = Date.now()
    const syncRunId = executionRunId
    await updateTicket('running', 'scheduler_http', SYNC_EXECUTION_STARTED_SUMMARY)
    try {
      const result = await fn()
      // CR r3 Required #1: After entry confirmed KV is healthy and NOT paused, clear any prior
      // paused_at/paused_reason on today's Cloud SQL snapshot row post-exit (zero foreground delay
      // when executionCtx.waitUntil is present; awaited in standalone/test contexts).
      if (clearSnapshotPauseAfterRunDate) {
        const { clearPaperKvOutageSnapshotPause } = await import('../lib/paperKvOutageSnapshot')
        let executionCtx: { waitUntil: (promise: Promise<unknown>) => void } | null = null
        try { executionCtx = c.executionCtx } catch { executionCtx = null }
        const clearTask = clearPaperKvOutageSnapshotPause(c.env, clearSnapshotPauseAfterRunDate)
        if (executionCtx && typeof executionCtx.waitUntil === 'function') {
          executionCtx.waitUntil(clearTask)
        } else {
          await clearTask
        }
      }
      const summary = typeof result === 'string' ? result : JSON.stringify(result)?.slice(0, 200) ?? ''
      const logSummary = schedulerRunLogSummary(result, c.env)
      const status = classifySchedulerSummary(summary)
      const maintenanceOwned = task === 'audit-json-retention' && /\bmaintenance_owner=durable_queue\b/.test(summary)
      const ownerKept = !maintenanceOwned && await settleTicket(schedulerHttpResultTicketStatus(task, status), summary)
      if (!maintenanceOwned && !ownerKept && !await finLabOwnsRunLog(c.env, task, requestedRunDate, summary)) {
        const logKv = isExitCapableTask ? exitEntryKv : c.env.KV
        await logSchedulerResult(logKv, task, {
          status,
          summary: logSummary,
          duration_ms: Date.now() - t0,
          run_id: finLabRunLogId(task, summary) ?? syncRunId,
          run_date: receiptRunDate(),
          strict: task === 'data-domain-shadow-backfill-next',
        }).catch((logErr) => {
          if (!isExitCapableTask) throw logErr
          console.warn(`[admin-trigger] ${task} post-run scheduler log failed (non-fatal):`, logErr)
        })
      }
      return c.json({
        success: task === 'audit-json-retention' ? status !== 'error' : true,
        message: maintenanceOwned ? `${task} queued; completion pending` : task === 'audit-json-retention' ? `${task} status=${status}` : `${task} 執行成功`,
        triggered_at: new Date().toISOString(),
        result,
        run_id: syncRunId,
        ticket_id: schedulerTicketId,
      }, maintenanceOwned ? 202 : 200)
    } catch (e: any) {
      console.error(`[admin-trigger] ${task} sync execution failed:`, e)
      // A failed settle write must not replace the execution error; the next delivery's
      // abandoned-running sweep closes a ticket left running here.
      await updateTicket('error', 'scheduler_http',
        redactSchedulerRunText(e?.message ?? 'Unknown error', c.env), redactSchedulerRunText(String(e), c.env))
        .catch((settleError) => console.error(`[admin-trigger] ${task} error settle failed:`, settleError))
      const alertDedupScope = task === 'pg-mirror-parity'
        ? (c.req.query('mode')?.trim().toLowerCase() === 'weekly' ? 'weekly' : 'daily')
        : undefined
      await logSchedulerResult(
        isExitCapableTask ? exitEntryKv : c.env.KV,
        task,
        {
          status: 'error',
          summary: e?.message ?? 'Unknown error',
          duration_ms: Date.now() - t0,
          run_id: syncRunId,
          error: String(e),
          run_date: receiptRunDate(),
          ...(alertDedupScope ? { alert_dedup_scope: alertDedupScope } : {}),
        },
        c.env as any,
      ).catch((logError) => console.error(`[admin-trigger] ${task} run log write failed:`, logError))
      return c.json({ success: false, message: `${task} 執行失敗`, error: e.message, run_id: syncRunId, ticket_id: schedulerTicketId }, 500)
    }
  }

  routes.get('/api/admin/trigger-health', async (c) => {
    const authError = await requireServiceToken(c)
    if (authError) return authError
    return c.json({ ok: true, date: twToday() })
  })

  return routes
}

/** R8-a: a manual FinLab dispatch left unconfirmed by an HTML 5xx never overwrites a start heartbeat that already arrived. */
/**
 * The FinLab flow keeps its own run log when (a) a start heartbeat already superseded an unconfirmed
 * dispatch, or (b) a root run was suppressed because the late-lane watchdog owns tonight's chain (C28-25).
 */
async function finLabOwnsRunLog(env: Bindings, task: string, runDate: string | undefined, summary: string): Promise<boolean> {
  const { FINLAB_LATE_LANE_WATCHDOG_OWNER, finLabDispatchSupersededByStart } = await import('../lib/updateOrchestrator')
  if (summary.includes(FINLAB_LATE_LANE_WATCHDOG_OWNER)) return true
  if (task !== 'finlab-v4-backfill') return false
  return finLabDispatchSupersededByStart(env, runDate, summary)
}

/** The FinLab scheduler log is keyed by the FinLab run_id (the watchdog resend and the callback fence read it), not the ticket id. */
function finLabRunLogId(task: string, summary: string): string | null {
  return task === 'finlab-v4-backfill'
    || task === 'finlab-taxonomy-refresh'
    || task === 'finlab-revenue-monthly'
    || task === 'finlab-fundamental-quarterly'
    ? summary.match(/(?:^|\s)run_id=([^\s;]+)/)?.[1] ?? null
    : null
}
