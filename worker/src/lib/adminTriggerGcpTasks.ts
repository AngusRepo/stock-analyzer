import { twToday } from './dateUtils'
import {
  runModelIcFullCheck,
  runWeeklyAudit,
  runActive8OofLifecycle,
  runPaperActivePostmarketPromotion,
  runFinLabV4Backfill,
  runFinLabTaxonomyRefresh,
  runRegimeCompute,
  runHmmMaintenance,
  runVerifyV2Repair,
  runMonthlyStrategyMining,
  runExternalEvidenceMaterialize,
  runWeeklyBacktestEvidenceReconciliation,
  runWeeklyValidationChain,
  runWeeklyDriftDetection,
  runWeeklyDriftRetrain,
} from './controllerWorkflows'
import type { SchedulerCallbackContext, TaskHandler, TriggerDeps } from './adminTriggerTaskMap'
import { isPostMidnightTailReason } from './schedulerPolicy'

function parseBoundedInt(raw: string | null | undefined, fallback: number, min: number, max: number): number {
  const parsed = Number.parseInt(raw ?? '', 10)
  if (!Number.isFinite(parsed)) return fallback
  return Math.max(min, Math.min(max, parsed))
}

export function buildAdminGcpTriggerTaskMap(
  c: any,
  deps: TriggerDeps,
  schedulerContext: SchedulerCallbackContext = {},
): Record<string, TaskHandler> {
  const requestedRunDate = () => c.req.query('date') || schedulerContext.businessDate || undefined

  return {
    'regime-compute': async () => runRegimeCompute(c.env, requestedRunDate()),
    'hmm-maintenance': async () => runHmmMaintenance(c.env),
    'model-ic-full-check': async () => runModelIcFullCheck(c.env, requestedRunDate(), schedulerContext),
    'finlab-v4-backfill': async () => {
      const continueEveningChain = c.req.query('continue_evening_chain') === '1'
      const summary = await runFinLabV4Backfill(c.env, requestedRunDate(), c.req.query('force') === '1', { continueEveningChain })
      // R8-a: only an evening-chain dispatch is handed to the FinLab watchdog when its outcome is unknown.
      // A manual archive dispatch keeps the pre-R8-a terminal outcome so the watchdog never resends it.
      return !continueEveningChain && /(?:^|\s)dispatch_unconfirmed(?:\s|$)/.test(summary)
        ? `failed (dispatch_unconfirmed): ${summary}; archive dispatch is not resent by the watchdog`
        : summary
    },
    'finlab-taxonomy-refresh': async () => runFinLabTaxonomyRefresh(c.env, requestedRunDate() ?? twToday()),
    'finlab-revenue-monthly': async () => {
      const { runFinLabRevenueMonthly } = await import('./finlabRevenueMonthly')
      return runFinLabRevenueMonthly(c.env, {
        runDate: c.req.query('date') || undefined,
        dryRun: c.req.query('dry_run') === '1',
        rehearsal: c.req.query('rehearsal') === '1',
        force: c.req.query('force') === '1',
        showBody: c.req.query('body') === '1',
      })
    },
    'finlab-fundamental-quarterly': async () => {
      const { runFinLabFundamentalQuarterly } = await import('./finlabFundamentalQuarterly')
      return runFinLabFundamentalQuarterly(c.env, {
        runDate: c.req.query('date') || undefined,
        dryRun: c.req.query('dry_run') === '1',
        rehearsal: c.req.query('rehearsal') === '1',
        force: c.req.query('force') === '1',
        showBody: c.req.query('body') === '1',
      })
    },
    'finlab-backfill-watchdog': async () => {
      const { runFinLabBackfillWatchdog } = await import('./updateOrchestrator')
      return runFinLabBackfillWatchdog(c.env, requestedRunDate())
    },
    'indicator-queue-watchdog': async () => {
      const { runIndicatorQueueRecoveryWatchdog, continueCompletedIndicatorFinalizer } = await import('./indicatorQueueRecovery')
      const runId = c.req.query('continue_run_id')
      if (runId) {
        if (c.req.header('X-Confirm-Indicator-Continuation') !== 'true') {
          throw Error('indicator_operator_confirmation_required')
        }
        return continueCompletedIndicatorFinalizer(c.env, requestedRunDate() || '', runId,
          Number(c.req.query('expected_recoveries')))
      }
      return runIndicatorQueueRecoveryWatchdog(c.env, requestedRunDate(), schedulerContext)
    },
    'active8-oof-lifecycle': async () => {
      const rawCadence = c.req.query('cadence')
      const cadence = rawCadence === 'monthly' ? 'monthly' : rawCadence === 'weekly' ? 'weekly' : 'daily'
      const force = cadence === 'daily' && schedulerContext.isManualTrigger === true && c.req.query('force') === '1'
      return runActive8OofLifecycle(c.env, requestedRunDate(), cadence, force ? { ...schedulerContext, force: true } : schedulerContext)
    },
    'active8-oof-daily': () => {
      const force = schedulerContext.isManualTrigger === true && c.req.query('force') === '1'
      return runActive8OofLifecycle(c.env, requestedRunDate(), 'daily', force ? { ...schedulerContext, force: true } : schedulerContext)
    },
    'active8-oof-weekly': () => runActive8OofLifecycle(c.env, requestedRunDate(), 'weekly', schedulerContext),
    'active8-oof-monthly': () => runActive8OofLifecycle(c.env, requestedRunDate(), 'monthly', schedulerContext),
    'meta-learning-shadow': async () => {
      const runDate = requestedRunDate() || twToday()
      const runId = `meta-learning-shadow-${runDate}-${Date.now()}`
      await c.env.UPDATE_QUEUE.send({
        type: 'meta_learning_shadow_closure',
        cursor: 0,
        triggerTime: runDate,
        runId,
        force: false,
      })
      return `triggered meta-learning-shadow queue run_date=${runDate} run_id=${runId}`
    },
    'allocator-ev-readiness': async () => {
      const { runDailyAllocatorEvReadiness } = await import('./updateOrchestrator')
      return runDailyAllocatorEvReadiness(c.env, requestedRunDate() || twToday())
    },
    'allocator-ev-lifecycle-watchdog': async () => {
      // The nightly first tick also closes evening-chain roots past their deadline and executions whose
      // premarket resume window has passed. Isolated: a sweep failure is logged and retried next tick,
      // never failing the lifecycle watchdog itself.
      // Option B-2: post-midnight tail ticks (TW 00:00-01:59 after a trading day) recover yesterday's
      // lifecycle only and must not run today's root deadline sweep.
      if (isPostMidnightTailReason(schedulerContext.policyReason)) {
        console.log(`[allocator-ev-lifecycle-watchdog] sweep skipped: post_midnight_tail (${schedulerContext.policyReason})`)
      } else {
        try {
          const { runEveningChainRootDeadlineSweepOnce } = await import('./eveningChainRootClosure')
          const { databaseForDataDomain } = await import('./dataDomainRegistry')
          const { controllerJson } = await import('./controllerClient')
          console.log(`[allocator-ev-lifecycle-watchdog] ${await runEveningChainRootDeadlineSweepOnce(
            c.env.KV, databaseForDataDomain(c.env, 'ops'), twToday(), {
              marketDb: databaseForDataDomain(c.env, 'market'),
              alertEnv: c.env,
              // A published L4 serving plan means the premarket resumed this run (only its callback is missing).
              premarketPublished: async ({ businessDate, canonicalRunId }) => Boolean((await controllerJson<{ publication?: unknown }>(
                c.env, '/pipeline/v2/premarket-state?' + new URLSearchParams({ date: businessDate, run_id: canonicalRunId }),
                { timeoutMs: 15_000 },
              )).publication),
            })}`)
        } catch (error) {
          console.warn('[allocator-ev-lifecycle-watchdog] evening-chain root deadline sweep failed:', error)
        }
      }
      const { runAllocatorEvLifecycleWatchdog } = await import('./allocatorEvDailyLifecycle')
      return runAllocatorEvLifecycleWatchdog(c.env, requestedRunDate())
    },
    'paper-active-postmarket': async () => runPaperActivePostmarketPromotion(c.env, requestedRunDate()),
    'weekly-audit': () => runWeeklyAudit(c.env, requestedRunDate(), schedulerContext),
    'verify-v2': async () => runVerifyV2Repair(c.env, requestedRunDate(), {
      resumeWaiting: c.req.query('retry') === '1',
    }),
    backtest: () => deps.runWeeklyBacktest(requestedRunDate()),
    'weekly-backtest': () => c.req.query('reconcile') === '1'
      ? runWeeklyBacktestEvidenceReconciliation(c.env, requestedRunDate())
      : runWeeklyValidationChain(c.env, requestedRunDate()),
    'corporate-history-weekly': async () => {
      const { runCorporateHistoryWeeklyExport } = await import('./corporateHistoryWeekly')
      return runCorporateHistoryWeeklyExport(c.env, requestedRunDate())
    },
    'mops-openapi-archive': async () => {
      const { runMopsOpenapiArchive } = await import('./mopsOpenapiArchive')
      return runMopsOpenapiArchive(c.env, requestedRunDate())
    },
    'pg-mirror-catchup': async () => {
      const { runPgMirrorCatchupTask } = await import('./pgMirrorTriggerTasks')
      const rawMaxBatch = c.req.query('max_batch')
      const maxBatch = rawMaxBatch ? parseBoundedInt(rawMaxBatch, 50, 1, 500) : undefined
      return runPgMirrorCatchupTask(c.env, { maxBatch })
    },
    'pg-mirror-parity': async () => {
      const { resolvePgMirrorParityMode, runPgMirrorParityTask } = await import('./pgMirrorTriggerTasks')
      const mode = resolvePgMirrorParityMode(c.req.query('mode'))
      return runPgMirrorParityTask(c.env, { mode, runDate: requestedRunDate(), resumeStopped: true })
    },
    'weekly-drift-retrain': async () => {
      const runDate = requestedRunDate() || twToday()
      const detection = await runWeeklyDriftDetection(c.env, runDate)
      if (c.req.query('confirm') !== 'weekly_drift') {
        return JSON.stringify({ mode: 'detection_only', production_effect: false, detection })
      }
      if (detection.status !== 'ready' || detection.needs_retrain !== true) {
        return `weekly_drift skipped: ${detection.reason ?? 'retrain_not_required'}`
      }
      return runWeeklyDriftRetrain(c.env, {
        runDate,
        driftTargetModels: detection.drift_target_models,
      })
    },
    'monte-carlo': () => deps.runWeeklyMonteCarlo(requestedRunDate()),
    pbo: () => deps.runWeeklyPBO(requestedRunDate()),
    'alpha-quality': () => deps.runWeeklyAlphaQuality(),
    'weekly-optuna': () => deps.runWeeklyOptunaResearch(requestedRunDate(), schedulerContext),
    'l4-alpha-ev-refresh': () => deps.runL4AlphaEvRefresh(requestedRunDate(), 'weekly'),
    'allocator-ev-fusion-refresh': () => deps.runAllocatorEvFusionRefresh(requestedRunDate(), 'weekly'),
    'opb-arm-prior-refresh': () => deps.runOpbArmPriorRefresh(
      requestedRunDate() || twToday(),
      c.req.query('expected_return_owner') === 'l4_alpha_ev'
        ? 'l4_alpha_ev'
        : c.req.query('expected_return_owner') === 'allocator_ev_fusion'
          ? 'allocator_ev_fusion'
          : 'auto',
    ),
    'allocator-ev-feature-snapshot-backfill': () => deps.runAllocatorEvFeatureSnapshotBackfill({
      startDate: c.req.query('start_date') || requestedRunDate() || twToday(),
      endDate: c.req.query('end_date') || requestedRunDate() || twToday(),
      dryRun: c.req.query('dry_run') !== '0',
      candidateLimit: parseBoundedInt(c.req.query('candidate_limit'), 1000, 1, 5000),
      l4MinSamples: parseBoundedInt(c.req.query('l4_min_samples'), 500, 50, 10000),
      l4MinDates: parseBoundedInt(c.req.query('l4_min_dates'), 20, 5, 252),
    }),
    'monthly-optuna': () => deps.runMonthlyOptunaResearch(requestedRunDate(), schedulerContext),
    'monthly-l4-alpha-ev-refresh': () => deps.runL4AlphaEvRefresh(requestedRunDate(), 'monthly'),
    'monthly-allocator-ev-fusion-refresh': () => deps.runAllocatorEvFusionRefresh(requestedRunDate(), 'monthly'),
    'monthly-opb-arm-prior-refresh': () => deps.runOpbArmPriorRefresh(
      requestedRunDate() || twToday(),
      c.req.query('expected_return_owner') === 'l4_alpha_ev'
        ? 'l4_alpha_ev'
        : c.req.query('expected_return_owner') === 'allocator_ev_fusion'
          ? 'allocator_ev_fusion'
          : 'auto',
    ),
    'monthly-strategy-mining': () => runMonthlyStrategyMining(c.env, requestedRunDate(), schedulerContext),
    'external-evidence': () => runExternalEvidenceMaterialize(c.env, requestedRunDate()),
    'live-daily-snapshot': async () => {
      const base = String(c.env.ML_CONTROLLER_URL ?? '').trim().replace(/\/$/, '')
      const token = String(c.env.ML_CONTROLLER_SECRET ?? '').trim()
      if (!base || !token) throw new Error('live_daily_snapshot_controller_config_incomplete')
      const businessDate = requestedRunDate() || undefined
      const forceAlert = c.req.query('force_alert') === '1'
      const response = await fetch(`${base}/finlab/execution/live-daily-snapshot`, {
        method: 'POST',
        headers: { 'X-Controller-Token': token, 'Content-Type': 'application/json' },
        body: JSON.stringify({ business_date: businessDate ?? null, force_alert: forceAlert }),
        signal: AbortSignal.timeout(25_000),
      })
      const payload = await response.json().catch(() => null) as Record<string, unknown> | null
      if (!response.ok || !payload) {
        throw new Error(`live_daily_snapshot_http_${response.status}`)
      }
      const st = String(payload.status ?? '')
      if (st === 'ok' || st === 'already_closed' || st === 'not_started' || st === 'skipped' || st === 'retry_pending') {
        return JSON.stringify(payload)
      }
      throw new Error(`live_daily_snapshot_${st || 'failed'}:${String(payload.reason ?? 'unknown')}`)
    },
    'optuna-queue': () => deps.runOptunaQueueProcessor(),
    'live-intake': async () => {
      const { runLiveIntakeTriggerTask } = await import('./liveIntakeTrigger')
      return runLiveIntakeTriggerTask(c.env, { mode: 'normal', force: c.req.query('force') === '1' })
    },
    'live-intake-close': async () => {
      const { runLiveIntakeTriggerTask } = await import('./liveIntakeTrigger')
      return runLiveIntakeTriggerTask(c.env, { mode: 'close', force: c.req.query('force') === '1' })
    },
  }
}
