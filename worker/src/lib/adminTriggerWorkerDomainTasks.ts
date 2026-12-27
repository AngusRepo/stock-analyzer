import type { SchedulerCallbackContext, TaskHandler, TriggerDeps } from './adminTriggerTaskMap'
import { readArchivedEnsembleStockDates } from './retentionPredictionsReader'
import { R33_MONTHLY_PROMOTION_DESIGN_DISABLED } from './designDisabledSteps'
import { DATA_DOMAINS, databaseForDataDomain, databaseForTable, shadowDatabaseForDataDomain } from './dataDomainRegistry'
import type { DataDomain } from './dataDomainRegistry'
import { runVerifyV2 } from './controllerWorkflows'
import { twToday } from './dateUtils'
import { eodExitSchedule, eodExitWindowLabel } from './schedulerManifestGovernance'
import { runPremarketProducerTask } from './premarketProducerStatus'
import { runMorningWarmup } from './localMaintenance'
import { runCadenceReadiness } from './cadenceReadiness'
import type { LegacyHotDataTarget } from './legacyHotDataRetirement'
import { isMaintenanceLeaseBusy, runWithMaintenanceLease, summarizeMaintenanceLeaseResult } from './maintenanceLease'
import { MAINTENANCE_LEASE_YIELD_WAIT_MS, runWithMaintenanceLeaseYielding } from './maintenanceLeaseYield'
import {
  resolveEveningChainClosureDurationMs,
  resolveEveningChainRunAuthority,
} from './eveningChainRunAuthority'
import { classifySchedulerSummary, logSchedulerResult } from './schedulerRunLogger'
import { activeDataDomainShadowBackfillRunId } from './dataDomainShadowSession'
import { runEodExitUnderIntradayLease } from './eodExitLease'
import { verifiedDataDomainControlPlaneDatabase, requireLegacyShadowSource } from './legacyDatabase'

const RESCORE_SLOT_TASK_BY_CRON: Record<string, string> = {
  '0 2 * * 1-5': 'rescore-10',
  '0 3 * * 1-5': 'rescore-11',
  '0 4 * * 1-5': 'rescore-12',
  '30 4 * * 1-5': 'rescore-1230',
}
const RESCORE_CRONS = new Set(Object.keys(RESCORE_SLOT_TASK_BY_CRON))
const D1_HEAVY_MAINTENANCE_TASKS = new Set([
  'audit-json-retention', 'retention-archive-only', 'retention-hot-window-drain', 'artifact-reconcile',
  'retention-cold-restamp-market-risk',
  'legacy-evidence-migration', 'legacy-strategy-evidence-migration',
  'legacy-hot-data-retirement', 'd1-evidence-scrub', 'r2-retention-sweep',
  'orphan-reachability-gc', 'weekly-cleanup',
  'price-horizon-projection',
  'canonical-selection-labels-rebuild',
  'strategy-evidence-owner-calibration',
  'strategy-learning-finalize',
  'selection-reference-repair', 'selection-reference-identity-repair',
  'data-domain-shadow-backfill',
  'data-domain-control-revision-trigger-install',
])
const D1_MAINTENANCE_REQUEST_BUDGET_MS = 45_000
const PAPER_SHADOW_BACKFILL_ACTIVE_KEY = 'data-domain-shadow-backfill:paper:active'
const AUDIT_JSON_NON_PAPER_TARGETS_DURING_PARITY_PROTECTION = [
  'strategy_decision_log', 'screener_funnel_items', 'canonical_screener_funnel_items',
]

const CUTOVER_PROBE_DOMAINS = new Set<DataDomain>(DATA_DOMAINS)

/** Market-wide TW official material announcements (TWSE + TPEx): evening, premarket, and the
 * calendar-daily official-file run. Any unhealthy source fails the run (twNewsIngest.twNewsFailures). */
async function runTwNewsTask(env: any, mode: 'evening' | 'premarket' | 'official_daily'): Promise<string> {
  const { runTwNewsIngest } = await import('./twNewsIngest')
  const result = await runTwNewsIngest(env, { mode })
  if (result.failures.length) throw new Error(`tw_news_ingest_failed ${result.failures.join(',')} | ${result.summary}`)
  return result.summary
}

function resolveCutoverProbeDomain(rawDomain: string): DataDomain {
  const domain = rawDomain.trim().toLowerCase() as DataDomain
  if (!CUTOVER_PROBE_DOMAINS.has(domain)) {
    throw new Error(`data_domain_cutover_probe_not_yet_closed:${domain || 'missing'}`)
  }
  return domain
}
export function normalizeAndValidateAuditJsonTargets(
  rawTargets: Array<string | null | undefined>,
  allowedTargets: readonly string[],
): string[] {
  const normalizedTargets = rawTargets
    .flatMap((target) => String(target ?? '').split(','))
    .map((target) => target.trim())
  if (normalizedTargets.some((target) => !target)) {
    throw new Error('audit_json_retention_empty_target')
  }
  const requestedTargets = [...new Set(normalizedTargets)]
  const allowlist = new Set(allowedTargets)
  const unknownTargets = requestedTargets.filter((target) => !allowlist.has(target))
  if (unknownTargets.length) {
    throw new Error(`audit_json_retention_unknown_target:${unknownTargets.join(',')}`)
  }
  return requestedTargets
}

type WarmupSummary = {
  ok: boolean
  summary: string
}

async function paperShadowSourceMutationProtected(env: any): Promise<boolean> {
  const [active, cutover] = await Promise.all([
    env.KV.get(PAPER_SHADOW_BACKFILL_ACTIVE_KEY),
    // Cutover authority lives in the control plane (DATA_DOMAIN_CONTROL_PLANE).
    (await verifiedDataDomainControlPlaneDatabase(env)).prepare('SELECT status FROM data_domain_cutovers WHERE domain=?')
      .bind('paper').first(),
  ])
  const cutoverStatus = String((cutover as { status?: string } | null)?.status ?? 'legacy')
  return Boolean(active) || ['shadow', 'read_cutover', 'write_cutover'].includes(cutoverStatus)
}

export function inferIntradayRescoreCron(rawCron?: string | null, scheduledAt?: string | null): string {
  if (rawCron && RESCORE_CRONS.has(rawCron)) return rawCron
  const now = scheduledAt ? new Date(scheduledAt) : new Date()
  if (!Number.isFinite(now.getTime())) throw new Error('rescore_schedule_time_invalid')
  const hour = now.getUTCHours()
  const minute = now.getUTCMinutes()
  if (hour === 2) return '0 2 * * 1-5'
  if (hour === 3) return '0 3 * * 1-5'
  if (hour === 4 && minute >= 25) return '30 4 * * 1-5'
  if (hour === 4) return '0 4 * * 1-5'
  return 'manual'
}

function warmupTargetStatus(name: string, value: unknown): string {
  const record = value && typeof value === 'object' && !Array.isArray(value)
    ? value as Record<string, unknown>
    : {}
  const status = typeof record.status === 'string' && record.status.trim()
    ? record.status.trim()
    : 'unknown'
  const details: string[] = []
  if (name === 'strategy_similarity_evidence') {
    const pam = typeof record.kmedoids_pam_preflight_status === 'string' && record.kmedoids_pam_preflight_status.trim()
      ? record.kmedoids_pam_preflight_status.trim()
      : ''
    const owner = typeof record.algorithm_owner === 'string' && record.algorithm_owner.trim()
      ? record.algorithm_owner.trim()
      : ''
    if (pam) details.push(`pam=${pam}`)
    if (owner) details.push(`owner=${owner}`)
  }
  return `${name}=${status}${details.length ? `(${details.join(',')})` : ''}`
}

export function summarizeMlControllerWarmupTargets(body: unknown): WarmupSummary {
  const targets = body && typeof body === 'object' && !Array.isArray(body)
    ? (body as Record<string, unknown>).targets
    : null
  if (!targets || typeof targets !== 'object' || Array.isArray(targets)) {
    return { ok: false, summary: 'targets=unknown' }
  }

  const entries = Object.entries(targets)
  if (!entries.length) return { ok: false, summary: 'targets=empty' }

  const summary = entries.map(([name, value]) => warmupTargetStatus(name, value)).join(' ')
  const ok = entries.every(([, value]) => {
    if (!value || typeof value !== 'object' || Array.isArray(value)) return false
    return (value as Record<string, unknown>).status === 'ok'
  })
  return { ok, summary }
}

async function runMlControllerWarmup(env: any): Promise<string> {
  if (!env.ML_CONTROLLER_URL) return 'SKIP: ML_CONTROLLER_URL not set'
  const headers: Record<string, string> = {}
  if (env.ML_CONTROLLER_SECRET) headers['X-Controller-Token'] = env.ML_CONTROLLER_SECRET
  const warmup = await fetch(`${env.ML_CONTROLLER_URL}/warmup`, {
    method: 'POST',
    headers,
    signal: AbortSignal.timeout(120_000),
  }).catch(() => null)
  if (warmup?.ok) {
    const body = await warmup.json().catch(() => ({})) as any
    const targets = summarizeMlControllerWarmupTargets(body)
    return `ML Controller warmup ${targets.ok ? 'ok' : 'degraded'} ${targets.summary}`
  }

  const res = await fetch(`${env.ML_CONTROLLER_URL}/health`, {
    headers,
    signal: AbortSignal.timeout(30_000),
  }).catch(() => null)
  if (!res?.ok) return `ML Controller warmup failed${warmup ? ` (${warmup.status})` : ''}; health failed${res ? ` (${res.status})` : ''}`
  const health = await res.json().catch(() => ({})) as any
  return [
    `ML Controller warmup degraded${warmup ? ` (${warmup.status})` : ''}; health ok`,
    `pipelineJob=${health.pipelineJobConfigured ? 'ok' : 'missing'}`,
    `verifyJob=${health.verifyJobConfigured ? 'ok' : 'missing'}`,
    `callback=${health.callbackConfigured ? 'ok' : 'missing'}`,
  ].join(' ')
}

function parseBoundedPositiveInt(raw: string | null | undefined, fallback: number, max: number): number {
  const parsed = Number.parseInt(raw ?? '', 10)
  if (!Number.isFinite(parsed) || parsed <= 0) return fallback
  return Math.min(parsed, max)
}

async function runNeuralShadowTask(
  c: any,
  policyId: 'NeuralUCB' | 'NeuralTS' | 'NeuCB',
  endDate?: string,
): Promise<string> {
  const persist = c.req.query('persist') === '1' || c.req.query('dry_run') === 'false'
  if (persist && c.req.header('X-Confirm-Meta-Learning') !== 'true') {
    throw new Error(`${policyId} shadow persistence requires X-Confirm-Meta-Learning:true`)
  }

  const { runNeuralMetaShadow } = await import('./metaLearningShadowRunner')
  const result = await runNeuralMetaShadow(c.env, {
    policyId,
    startDate: c.req.query('start_date') || undefined,
    endDate,
    limit: parseBoundedPositiveInt(c.req.query('limit'), 5000, 20000),
    dryRun: !persist,
  })

  const summary = [
    `policy=${policyId}`,
    `mode=${result.mode}`,
    `success=${result.success}`,
    `source_rows=${(result as any).source_rows ?? 0}`,
    `training_samples=${(result as any).training_samples ?? 0}`,
    `persisted_rows=${(result as any).persisted_rows ?? 0}`,
  ]
  if ((result as any).reason) summary.push(`reason=${(result as any).reason}`)
  return summary.join(' ')
}

async function runAdaptiveMetaPolicyReplayTask(c: any, endDate?: string): Promise<string> {
  const persist = c.req.query('persist') === '1' || c.req.query('dry_run') === 'false'
  if (persist && c.req.header('X-Confirm-Meta-Learning') !== 'true') {
    throw new Error('adaptive meta-policy replay evidence persistence requires X-Confirm-Meta-Learning:true')
  }

  const { runAdaptiveMetaPolicyReplay } = await import('./adaptiveMetaPolicyReplayRunner')
  const result = await runAdaptiveMetaPolicyReplay(c.env, {
    startDate: c.req.query('start_date') || undefined,
    endDate,
    limit: parseBoundedPositiveInt(c.req.query('limit'), 20000, 50000),
    minIcSamples: parseBoundedPositiveInt(c.req.query('min_ic_samples'), 5, 200),
    minWindows: parseBoundedPositiveInt(c.req.query('min_windows'), 8, 260),
    neuralEpochs: parseBoundedPositiveInt(c.req.query('neural_epochs'), 80, 1000),
    persist,
  })
  const summary = String(result.summary ?? `adaptive_meta_replay status=${result.status ?? 'unknown'}`)
  if (!persist) return summary
  const { reconcileAdaptiveMetaPolicy } = await import('./adaptiveMetaPolicyController')
  const runDate = String(result.source_query?.end_date ?? endDate ?? '').slice(0, 10)
  if (!/^\d{4}-\d{2}-\d{2}$/.test(runDate)) {
    throw new Error('adaptive meta-policy controller missing replay end date')
  }
  const transition = await reconcileAdaptiveMetaPolicy(c.env, result, runDate)
  return `${summary} meta_controller=${transition.decision} phase=${transition.next_state.phase} `
    + `streak=${transition.next_state.consecutive_passes} mutation=${transition.mutation} reason=${transition.reason}`
}

async function runLinUcbMultiplierReplayTask(c: any, endDate?: string): Promise<string> {
  const persist = c.req.query('persist') === '1' || c.req.query('dry_run') === 'false'
  if (persist && c.req.header('X-Confirm-Meta-Learning') !== 'true') {
    throw new Error('LinUCB multiplier replay evidence persistence requires X-Confirm-Meta-Learning:true')
  }

  const {
    LINUCB_MULTIPLIER_REPLAY_DEFAULT_LIMIT,
    LINUCB_MULTIPLIER_REPLAY_DEFAULT_MAX_GRID_EVALS,
    runLinUcbMultiplierReplay,
  } = await import('./linucbMultiplierReplayRunner')
  const result = await runLinUcbMultiplierReplay(c.env, {
    startDate: c.req.query('start_date') || undefined,
    endDate,
    limit: parseBoundedPositiveInt(c.req.query('limit'), LINUCB_MULTIPLIER_REPLAY_DEFAULT_LIMIT, 50000),
    minDecisions: parseBoundedPositiveInt(c.req.query('min_decisions'), 30, 10000),
    maxGridEvals: parseBoundedPositiveInt(c.req.query('max_grid_evals'), LINUCB_MULTIPLIER_REPLAY_DEFAULT_MAX_GRID_EVALS, 500),
    recentLossWindow: parseBoundedPositiveInt(c.req.query('recent_loss_window'), 5, 60),
    persist,
  })
  return String(result.summary ?? `linucb_multiplier_replay status=${result.status ?? 'unknown'}`)
}

function assertRunDate(value?: string): string {
  if (!value || !/^\d{4}-\d{2}-\d{2}$/.test(value)) {
    throw new Error('post-screener-pipeline requires date=YYYY-MM-DD')
  }
  return value
}

async function enqueuePostScreenerPipelineContinuation(c: any, runDate?: string): Promise<string> {
  const triggerTime = assertRunDate(runDate)
  const screener = await databaseForDataDomain(c.env, 'ops').prepare(`
    SELECT sfr.run_id, sfr.final_count, sfr.emerging_count
      FROM screener_funnel_runs sfr
     WHERE sfr.run_id = COALESCE(
       (
         SELECT h.run_id
           FROM canonical_run_heads h
           JOIN pipeline_runs p ON p.run_id = h.run_id AND p.status = 'canonical'
          WHERE h.logical_run_key = ?
          LIMIT 1
       ),
       (
         SELECT run_id
           FROM screener_funnel_runs
          WHERE date = ? AND status = 'success'
          ORDER BY created_at DESC
          LIMIT 1
       )
     )
     LIMIT 1
  `).bind(`screener:${triggerTime}:TW:production:market_screener`, triggerTime).first() as { run_id?: string; final_count?: number; emerging_count?: number } | null

  if (!screener?.run_id) {
    throw new Error(`No successful screener_funnel_run found for ${triggerTime}; refusing post-screener pipeline continuation`)
  }

  const runId = `manual-post-screener-${triggerTime}-${Date.now().toString(36)}`
  const { enqueuePostScreenerPipelineContinuation } = await import('./postScreenerContinuation')
  const continuation = await enqueuePostScreenerPipelineContinuation(c.env, {
    triggerTime,
    runId,
    shardCount: 1,
    source: 'manual-admin-trigger',
  })

  return [
    `${continuation.queued ? 'triggered' : 'locked'} post-screener pipeline continuation for ${triggerTime}`,
    `run_id=${continuation.canonicalRunId}`,
    `screener_run_id=${screener.run_id}`,
    `final=${Number(screener.final_count ?? 0)}`,
    `emerging=${Number(screener.emerging_count ?? 0)}`,
    'callback expected',
  ].join('; ')
}

async function enqueueStrategyLearningMaterialization(c: any, runDate?: string): Promise<string> {
  const triggerTime = assertRunDate(runDate)
  const runId = `manual-strategy-learning-${triggerTime}-${Date.now().toString(36)}`
  const forcePolicy = c.req.query('force_policy') === '1'
  const productionRecovery = c.req.query('production_recovery') === '1'
  await c.env.UPDATE_QUEUE.send({
    type: 'strategy_learning_materialize',
    cursor: 0,
    triggerTime,
    runId,
    force: forcePolicy || productionRecovery,
    policyMutationAllowed: forcePolicy,
  })

  return [
    `triggered strategy-learning materialization for ${triggerTime}`,
    `run_id=${runId}`,
    `production_recovery=${productionRecovery}`,
    `policy_mutation=${forcePolicy}`,
    'callback expected',
  ].join('; ')
}

// Production authority gates only runs marked production-eligible, as on the queue finalizer.
// A run with intent=0 resumes as historical_replay/evidence_only: no promotion, no live policy.
export async function resumeStrategyLearningRepairRetry(
  input: { runDate: string; retryAfterRepair: boolean; productionAuthorityIntent: boolean },
  deps: {
    resolveAuthority: () => Promise<{ allowed: boolean; reason: string }>
    assertGridParity: () => Promise<unknown>
    resume: () => Promise<boolean>
  },
): Promise<void> {
  if (!input.retryAfterRepair) {
    throw new Error(`strategy_learning_terminal_requires_explicit_repair_retry:${input.runDate}`)
  }
  if (input.productionAuthorityIntent) {
    const authority = await deps.resolveAuthority()
    if (!authority.allowed) throw new Error(`strategy_learning_repair_authority_denied:${authority.reason}`)
  }
  await deps.assertGridParity()
  if (!(await deps.resume())) throw new Error(`strategy_learning_repair_resume_fence_lost:${input.runDate}`)
}

export type ManualFinalizeFailureDecision =
  | {
      action: 'release_transient'
      retry: number
      maxRetries: number
      releaseError: string
      thrownMessage: string
    }
  | {
      action: 'terminal'
      failureMessage: string
      exhausted: boolean
    }

export function classifyManualFinalizeFailure(input: {
  runDate: string
  error: unknown
  materializationValidated: boolean
  terminalPolicyClosureFailure: boolean
  isTransientOverload: boolean
  retries: number
  maxRetries: number
  transientPrefix: string
  nowMs?: number
}): ManualFinalizeFailureDecision {
  const errorMessage = input.error instanceof Error ? input.error.message : String(input.error)
  if (!input.materializationValidated && !input.terminalPolicyClosureFailure && input.isTransientOverload) {
    if (input.retries < input.maxRetries) {
      const retry = input.retries + 1
      const nowMs = input.nowMs ?? Date.now()
      return {
        action: 'release_transient',
        retry,
        maxRetries: input.maxRetries,
        releaseError: `${input.transientPrefix}${retry}/${input.maxRetries}:at=${nowMs}:${errorMessage}`,
        thrownMessage: `strategy_learning_finalize_transient_released:${input.runDate}:retry=${retry}/${input.maxRetries}:${errorMessage}`,
      }
    }
    return {
      action: 'terminal',
      failureMessage: `strategy_learning_materialize_transient_exhausted:retries=${input.retries}:${errorMessage}`,
      exhausted: true,
    }
  }
  return {
    action: 'terminal',
    failureMessage: errorMessage,
    exhausted: false,
  }
}

export function buildAdminWorkerDomainTaskMap(
  c: any, deps: TriggerDeps, schedulerContext: SchedulerCallbackContext = {},
): Record<string, TaskHandler> {
  const requestedRunDate = () => c.req.query('date') || schedulerContext.businessDate || undefined

  const tasks: Record<string, TaskHandler> = {
    'market-close-refresh': () => deps.runMarketCloseRefresh(!!c.req.query('force'), requestedRunDate()),
    'evening-chain': () => deps.runDailyUpdate(!!c.req.query('force'), requestedRunDate()),
    screener: () => deps.runMarketScreener(requestedRunDate()),
    'screener-v2': () => {
      if (!deps.runScreenerV2) throw new Error('screener-v2 trigger dependency not configured')
      return deps.runScreenerV2(requestedRunDate())
    },
    'strategy-learning-watchdog': async () => {
      const { runStrategyLearningRecoveryWatchdog } = await import('./strategyLearningRecoveryWatchdog')
      return runStrategyLearningRecoveryWatchdog(c.env, requestedRunDate(), {
        overrideBackoff: c.req.query('override_backoff') === '1',
      })
    },
    'screener-v2-watchdog': async () => {
      if (!deps.runScreenerV2) throw new Error('screener-v2 trigger dependency not configured')
      const explicitDate = requestedRunDate()
      const screenerRunDate = assertRunDate(explicitDate || twToday())
      const [{ runScreenerRecoveryWatchdog }, { runStrategyLearningRecoveryWatchdog }] = await Promise.all([
        import('./screenerRecoveryWatchdog'),
        import('./strategyLearningRecoveryWatchdog'),
      ])
      const [screenerSummary, strategyLearningSummary] = await Promise.all([
        runScreenerRecoveryWatchdog(
          c.env,
          (_env, date, options) => deps.runScreenerV2!(date, options),
          screenerRunDate,
        ),
        // PV1105: after midnight explicitDate is the previous evening's root, whose learning run is only
        // created next afternoon; only an operator date pins the learning watchdog, otherwise it scans its window.
        // A blocked terminal run throws (it is reported red); keep the screener half of this tick's summary.
        runStrategyLearningRecoveryWatchdog(c.env, c.req.query('date') || undefined)
          .catch((error) => `error ${error instanceof Error ? error.message : String(error)}`),
      ])
      const compositeStatuses = [
        classifySchedulerSummary(screenerSummary),
        classifySchedulerSummary(strategyLearningSummary),
      ]
      const compositeStatus = compositeStatuses.includes('error')
        ? 'error'
        : compositeStatuses.includes('triggered')
        ? 'triggered'
        : compositeStatuses.includes('running')
          ? 'running'
          : compositeStatuses.every((status) => status === 'skipped') ? 'skipped' : 'success'
      return `status=${compositeStatus} screener={${screenerSummary}} strategy_learning={${strategyLearningSummary}}`
    },
    update: () => deps.runDailyUpdate(!!c.req.query('force'), requestedRunDate()),
    ml: () => deps.runMLAndRiskV2(requestedRunDate()),
    recommendation: () => deps.runDailyRecommendation(requestedRunDate()),
    'post-screener-pipeline': () => enqueuePostScreenerPipelineContinuation(c, requestedRunDate()),
    'strategy-learning': () => enqueueStrategyLearningMaterialization(c, requestedRunDate()),
    'strategy-learning-finalize': async () => {
      const runDate = assertRunDate(requestedRunDate())
      const {
        assertStrategyLearningLease,
        claimStrategyLearningPage,
        completeStrategyLearningRun,
        deferStrategyLearningFinalizer,
        failStrategyLearningRun,
        isStrategyLearningLeaseLost,
        loadStrategyLearningRun,
        markStrategyLearningRunFinalized,
        recordStrategyLearningPolicyClosure,
        startStrategyLearningLeaseHeartbeat,
        STRATEGY_LEARNING_LEASE_SECONDS,
      } = await import('./strategyLearningRunState')
      const { createLearningReadPacingSharedState } = await import('./learningReadPacing')
      const {
        reconcileAndReleaseStrategyLearningFinalizedTelemetry,
        reconcileStrategyLearningFinalizedRetryFastPath,
      } = await import('./strategyLearningFinalizedTelemetry')
      const learningDb = databaseForDataDomain(c.env, 'learning')
      const runStateDb = databaseForDataDomain(c.env, 'ops')
      let runState = await loadStrategyLearningRun(runStateDb, runDate)
      if (!runState) throw new Error(`strategy_learning_run_missing:${runDate}`)
      const finalizedRetry = await reconcileStrategyLearningFinalizedRetryFastPath(
        runStateDb,
        c.env.KV,
        runState,
        {
          attemptId: `${runState.canonical_run_id}:manual-telemetry-reconcile:${Date.now().toString(36)}`,
        },
      )
      if (finalizedRetry === 'reconciled') {
        return `strategy_learning_finalize date=${runDate} already_finalized run_id=${runState.canonical_run_id}`
      }
      if (finalizedRetry === 'no_live_telemetry_lease') {
        return `strategy_learning_finalize date=${runDate} already_finalized_without_live_telemetry_lease run_id=${runState.canonical_run_id}`
      }
      if (finalizedRetry === 'authority_changed') {
        return `strategy_learning_finalize date=${runDate} already_finalized_authority_changed run_id=${runState.canonical_run_id}`
      }

      const repairRetry = runState.status === 'error'
      if (repairRetry) {
        const repairedRun = runState
        const { listStrategySpecsForLearning, assertCanonicalStrategyDecisionGridParity }
          = await import('./strategyLearning')
        await resumeStrategyLearningRepairRetry({
          runDate,
          retryAfterRepair: c.req.query('retry_after_repair') === '1',
          productionAuthorityIntent: repairedRun.production_authority_intent === 1,
        }, {
          resolveAuthority: async () => {
            const { resolveStrategyLearningCompletionAuthority } = await import('./strategyLearningCompletionAuthority')
            return resolveStrategyLearningCompletionAuthority(c.env, {
              businessDate:runDate,canonicalRunId:repairedRun.canonical_run_id,
              producerRunId:String(repairedRun.producer_run_id ?? ''),
              specs:(await listStrategySpecsForLearning(learningDb)).specs,
            })
          },
          assertGridParity: () => assertCanonicalStrategyDecisionGridParity(learningDb,{
            date:runDate,canonicalProducerRunId:repairedRun.producer_run_id,
          }),
          resume: async () => {
            const { inspectCanonicalStrategyUniverse, resumeRepairedStrategyLearningRun }
              = await import('./strategyLearningRunState')
            // Same coverage sources as initializeStrategyLearningRun, against the run's own producer.
            if (!repairedRun.producer_run_id) throw new Error(`strategy_learning_repair_producer_missing:${runDate}`)
            const universe = await inspectCanonicalStrategyUniverse(learningDb, runDate, repairedRun.producer_run_id)
            if (universe.expected_candidates <= 0) {
              throw new Error(`strategy_learning_reference_universe_missing:${runDate}`)
            }
            return resumeRepairedStrategyLearningRun(runStateDb,{
              businessDate:runDate,canonicalRunId:repairedRun.canonical_run_id,
              producerRunId:String(repairedRun.producer_run_id ?? ''),
              expectedCoverage:{
                expectedCandidates:universe.expected_candidates,
                strategyCount:(await listStrategySpecsForLearning(learningDb)).specs.length,
              },
            })
          },
        })
        runState = (await loadStrategyLearningRun(runStateDb,runDate))!
      }

      const {
        finalizeStrategyLearningEvidenceV5,
        repairHistoricalStrategyDecisionGrid,
        verifyOrRepairCanonicalStrategyDecisionGrid,
      } = await import('./strategyLearning')
      const { logSchedulerResult } = await import('./schedulerRunLogger')
      const finalizerAttemptId = `${runState.canonical_run_id}:manual-finalize:${Date.now().toString(36)}`
      const leaseOwner = `${runState.canonical_run_id}:manual-finalize-lease:${crypto.randomUUID()}`
      const leaseIdentity = {
        businessDate: runDate,
        canonicalRunId: runState.canonical_run_id,
        leaseOwner,
      }
      const claimed = await claimStrategyLearningPage(runStateDb, {
        ...leaseIdentity,
        cursorSymbol: String(runState.cursor_symbol ?? ''),
        leaseSeconds: STRATEGY_LEARNING_LEASE_SECONDS,
      })
      if (!claimed) {
        throw new Error(`strategy_learning_finalizer_lease_busy:${runDate}:${runState.canonical_run_id}`)
      }
      let materializationValidated = false
      let durableFinalized = false
      let finalizerHeartbeat: ReturnType<typeof startStrategyLearningLeaseHeartbeat> | null = null
      try {
        const finalizerSharedPacingState = createLearningReadPacingSharedState()
        await verifyOrRepairCanonicalStrategyDecisionGrid(learningDb, {
          date: runDate,
          canonicalProducerRunId: runState.producer_run_id,
          assertLease: () => assertStrategyLearningLease(runStateDb, {
            ...leaseIdentity,
            leaseSeconds: STRATEGY_LEARNING_LEASE_SECONDS,
          }),
          pacing: { sharedState: finalizerSharedPacingState },
        })
        const coverage = await completeStrategyLearningRun(runStateDb, {
          ...leaseIdentity,
          evidenceDb: learningDb,
          leaseSeconds: STRATEGY_LEARNING_LEASE_SECONDS,
        })
        if (!coverage) {
          throw new Error(`strategy_learning_lease_lost:${runDate}:${runState.canonical_run_id}:${leaseOwner}`)
        }
        materializationValidated = true
        finalizerHeartbeat = startStrategyLearningLeaseHeartbeat(runStateDb, {
          ...leaseIdentity,
          leaseSeconds: STRATEGY_LEARNING_LEASE_SECONDS,
        })
        const assertFinalizerLease = async (_stage: string): Promise<void> => finalizerHeartbeat!.assertActive()
        const productionAuthorityIntent = runState.production_authority_intent === 1
        if (c.req.query('force_policy') === '1' && !productionAuthorityIntent) {
          throw new Error(`strategy_learning_durable_production_authority_intent_required:${runDate}`)
        }
        const productionAuthority = productionAuthorityIntent
          ? await (await import('./strategyLearningCompletionAuthority')).resolveStrategyLearningCompletionAuthority(c.env, {
              businessDate: runDate,
              canonicalRunId: runState.canonical_run_id,
              producerRunId: String(runState.producer_run_id ?? ''),
              specs: (await (await import('./strategyLearning')).listStrategySpecsForLearning(learningDb)).specs,
            })
          : null
        const currentBusinessDateRun = productionAuthority?.allowed === true
        const runScope = productionAuthority?.runScope ?? 'historical_replay'
        const authorityReason = productionAuthority?.reason ?? 'durable_run_not_marked_production_eligible'
        if (productionAuthorityIntent && !currentBusinessDateRun) {
          throw new Error(`strategy_learning_production_authority_denied:${runDate}:${authorityReason}`)
        }
        const chainDurationMs = await resolveEveningChainClosureDurationMs(databaseForDataDomain(c.env, 'ops'), runDate)
        const {
          auditEveningChainEvidenceClosure,
          resolveExpectedMatureSignalDate,
          summarizeEveningChainEvidenceClosure,
        } = await import('./eveningChainEvidenceClosure')
        const historicalPriorityDate = await resolveExpectedMatureSignalDate(c.env, runDate)
        const { drainMatureSelectionEvidence } = await import('./matureSelectionEvidenceRecovery')
        // Same stage checkpoint as the queue finalizer: a retry of either path resumes at the failed stage.
        // A retry after repair recomputes every stage, since cached results predate the repaired rows.
        const { openStrategyLearningFinalizerCache } = await import('./strategyLearningFinalizerCache')
        const finalizerCache = await openStrategyLearningFinalizerCache(c.env.KV, {
          runDate, canonicalRunId: runState.canonical_run_id, policyMutationAllowed: currentBusinessDateRun,
          fresh: repairRetry,
        })
        await assertFinalizerLease('mature_recovery')
        let matureRecovery: Awaited<ReturnType<typeof drainMatureSelectionEvidence>>
        if (Object.prototype.hasOwnProperty.call(finalizerCache.stages, 'mature_recovery')) {
          matureRecovery = finalizerCache.stages.mature_recovery as typeof matureRecovery
        } else {
          matureRecovery = await drainMatureSelectionEvidence(c.env, runDate, {
            maxRecoveryDates: 4,
            maxBatches: 3,
          })
          await assertFinalizerLease('mature_recovery')
          await finalizerCache.persist('mature_recovery', matureRecovery)
        }
        await assertFinalizerLease('mature_recovery')
        let closureSummary = ''
        const { decisionEvidence, historicalEvidence, labels, marginalEdge, routeBackfillEligibility, rewards, policy, productionPolicy }
          = await finalizeStrategyLearningEvidenceV5(learningDb, runDate, {
            allowPromotion: currentBusinessDateRun && !productionAuthority?.lateCompletion,
            persistPolicy: currentBusinessDateRun,
            historicalPriorityDate,
            identityDb: databaseForDataDomain(c.env, 'core'),
            cachedStageResults: finalizerCache.stages,
            assertLease: assertFinalizerLease,
            pacing: { sharedState: finalizerSharedPacingState },
            onStageComplete: finalizerCache.persist,
            resolveCanonicalScreenerRunIds: async (asOfDate) => {
              const { loadCanonicalScreenerRunIds } = await import('./historicalScreenerArtifactEvidence')
              return loadCanonicalScreenerRunIds(c.env, asOfDate)
            },
            resolveHistoricalRegime: async (signalDate) => {
              const { readHistoricalHmmRegimeFamily } = await import('./marketRegimeState')
              return readHistoricalHmmRegimeFamily(
                c.env.KV,
                signalDate,
                databaseForDataDomain(c.env, 'market'),
              )
            },
            resolveHistoricalArtifactEvidence: async (signalDate, producerRunId) => {
              const { loadHistoricalScreenerArtifactEvidence } = await import('./historicalScreenerArtifactEvidence')
              return loadHistoricalScreenerArtifactEvidence(c.env, signalDate, producerRunId)
            },
            repairHistoricalDecisionGrid: (signalDate, producerRunId, pacedDb) => repairHistoricalStrategyDecisionGrid(
              pacedDb ?? learningDb,
              {
                date: signalDate,
                canonicalProducerRunId: producerRunId,
              },
            ),
            beforePromotion: async ({ learningDb: pacedLearningDb }) => {
              const closureAudit = await auditEveningChainEvidenceClosure(
                c.env,
                runDate,
                String(runState.producer_run_id ?? ''),
                { requireSectorBreadth: currentBusinessDateRun, learningDb: pacedLearningDb },
              )
              closureSummary = summarizeEveningChainEvidenceClosure(closureAudit)
              return closureSummary
            },
          })
        if (!closureSummary && typeof finalizerCache.stages.before_promotion === 'string') {
          closureSummary = finalizerCache.stages.before_promotion
        }
        if (!closureSummary) throw new Error('evening_chain_evidence_closure_callback_missing')
        if (currentBusinessDateRun && (!policy || !productionPolicy)) {
          throw new Error(`strategy_learning_live_policy_closure_missing:${runDate}`)
        }
        const policyClosureStatus = currentBusinessDateRun ? 'materialized' : 'evidence_only'
        const policyClosureReason = currentBusinessDateRun
          ? `live_canonical:${authorityReason}`
          : `historical_replay:${authorityReason}`
        await assertFinalizerLease('policy_closure')
        const policyClosureRecorded = await recordStrategyLearningPolicyClosure(runStateDb, {
          ...leaseIdentity,
          status: policyClosureStatus,
          reason: `${policyClosureReason} ${closureSummary.match(/historical_excluded=\S+/)?.[0] ?? 'historical_excluded=none'}`,
        })
        if (!policyClosureRecorded) {
          throw new Error(`strategy_learning_policy_closure_fence_lost:${runDate}:${runState.canonical_run_id}`)
        }
        const summary = [
        `strategy_learning_finalize date=${runDate}`,
        `materialized_complete candidates=${coverage.candidateRows}/${coverage.expectedCandidates} rows=${coverage.decisionRows}/${coverage.expectedRows}`,
        `mature_recovery=${matureRecovery.summary}`,
        `selection_decisions=${decisionEvidence.finalSignalRows}/${decisionEvidence.referenceRows}`,
        `selection_ev_owner=${decisionEvidence.evOwnerRows}`,
        `strategy_pit_rebuild=${historicalEvidence.successfulDates}/${historicalEvidence.attemptedDates}`,
        `strategy_pit_blocked=${historicalEvidence.blockedDates}`,
        `strategy_pit_matrix_rows=${historicalEvidence.rebuiltMatrixRows}`,
        `selection_labels=${labels.persisted_rows}`,
        `selection_pending=${labels.pending_rows}`,
        `selection_unavailable=${labels.unavailable_rows}`,
        `strategy_edge=${marginalEdge.status}:eligible=${marginalEdge.eligibleStrategies}:dates=${marginalEdge.sampleDates}`,
        `route_backfill_eligible=${routeBackfillEligibility.filter((row) => row.status === 'eligible').length}`,
        `route_backfill_unavailable=${routeBackfillEligibility.filter((row) => row.status === 'unavailable').length}`,
        `route_backfill_pending=${routeBackfillEligibility.filter((row) => row.status === 'pending_maturity').length}`,
        `reward_source_rows=${rewards.source_rows}`,
        `reward_rows=${rewards.persisted_rows}`,
        `reward_stale_retired=${rewards.stale_rows_retired}`,
        `refresh_run_id=${rewards.refresh_run_id ?? 'none'}`,
        `policy=${policy ? policy.policy_state.status : R33_MONTHLY_PROMOTION_DESIGN_DISABLED}`,
        `production_policy=${productionPolicy ? productionPolicy.state.status : R33_MONTHLY_PROMOTION_DESIGN_DISABLED}`,
        `evidence_closure=${closureSummary}`,
        `run_scope=${runScope}`,
        `production_authority=${authorityReason}`,
        `production_authority_intent=${productionAuthorityIntent}`,
        `policy_closure=${policyClosureStatus}`,
        ].join(' ')
        await assertFinalizerLease('finalize')
        const finalized = await markStrategyLearningRunFinalized(runStateDb, leaseIdentity)
        if (!finalized) {
          const deferred = await deferStrategyLearningFinalizer(runStateDb, {
            ...leaseIdentity,
            error: `strategy_learning_finalize_authority_lost:${runDate}:${runState.canonical_run_id}`,
          })
          if (!deferred) {
            throw new Error(`strategy_learning_lease_lost:${runDate}:${runState.canonical_run_id}:${leaseOwner}`)
          }
          return `strategy_learning_finalize date=${runDate} authority_lost_deferred`
        }
        durableFinalized = true
        const telemetryFinalized = await reconcileAndReleaseStrategyLearningFinalizedTelemetry(
          runStateDb,
          c.env.KV,
          leaseIdentity,
          {
            runDate,
            canonicalRunId: runState.canonical_run_id,
            summary,
            durationMs: chainDurationMs,
            attemptId: finalizerAttemptId,
            runScope,
          },
        )
        if (!telemetryFinalized) {
          throw new Error(`strategy_learning_finalized_telemetry_authority_lost:${runDate}:${runState.canonical_run_id}`)
        }
        return summary
      } catch (error) {
        const errorMessage = error instanceof Error ? error.message : String(error)
        if (durableFinalized) throw error
        if (isStrategyLearningLeaseLost(error)) {
          console.warn(`[Admin] strategy-learning lease lost; explicit retry required date=${runDate} run_id=${runState.canonical_run_id}`)
          throw error
        }
        const {
          STRATEGY_LEARNING_MATERIALIZE_TRANSIENT_PREFIX,
          isStrategyLearningTerminalFailure,
          propagateStrategyLearningTerminalFailure,
          releaseStrategyLearningPageForRetry,
        } = await import('./strategyLearningRunState')
        const terminalPolicyClosureFailure = isStrategyLearningTerminalFailure(error)
        let failureMessage = errorMessage
        if (!materializationValidated && !terminalPolicyClosureFailure) {
          const {
            isTransientD1Overload,
            STRATEGY_LEARNING_MATERIALIZE_TRANSIENT_MAX_RETRIES: maxRetries,
          } = await import('./strategyLearningRecoveryWatchdog')
          const transientOverload = isTransientD1Overload(error)
          if (transientOverload) {
            const retryKey = `strategy-learning:materialize-transient-retries:${runDate}:${runState.canonical_run_id}`
            const retries = Number.parseInt((await c.env.KV.get(retryKey)) ?? '0', 10) || 0
            const decision = classifyManualFinalizeFailure({
              runDate,
              error,
              materializationValidated,
              terminalPolicyClosureFailure,
              isTransientOverload: transientOverload,
              retries,
              maxRetries,
              transientPrefix: STRATEGY_LEARNING_MATERIALIZE_TRANSIENT_PREFIX,
            })
            if (decision.action === 'release_transient') {
              const released = await releaseStrategyLearningPageForRetry(runStateDb, {
                ...leaseIdentity,
                error: decision.releaseError,
              })
              if (!released) {
                console.warn(`[Admin] strategy-learning transient release fence lost; explicit retry required date=${runDate} run_id=${runState.canonical_run_id}`)
                throw error
              }
              await c.env.KV.put(retryKey, String(decision.retry), { expirationTtl: 7 * 86_400 })
              await logSchedulerResult(c.env.KV, 'strategy-learning', {
                status: 'running',
                summary: `transient D1 error; manual finalize released cursor=${String(runState.cursor_symbol ?? '') || 'start'} retry=${decision.retry}/${decision.maxRetries}: ${errorMessage.slice(0, 300)}`,
                duration_ms: 0,
                run_id: runState.canonical_run_id,
                run_date: runDate,
              })
              throw new Error(decision.thrownMessage)
            }
            failureMessage = decision.failureMessage
          }
        }
        const transitioned = materializationValidated && !terminalPolicyClosureFailure
          ? await deferStrategyLearningFinalizer(runStateDb, {
              ...leaseIdentity,
              error: errorMessage,
            })
          : await failStrategyLearningRun(runStateDb, {
              ...leaseIdentity,
            error: failureMessage,
          })
        if (!transitioned) {
          console.warn(`[Admin] strategy-learning terminal fence lost; explicit retry required date=${runDate} run_id=${runState.canonical_run_id}`)
          throw error
        }
        if (terminalPolicyClosureFailure || !materializationValidated) {
          await propagateStrategyLearningTerminalFailure(runStateDb, {
            businessDate: runDate, canonicalRunId: runState.canonical_run_id,
          }, c.env.KV, { postVerifyEntryWrittenByCaller: true })
        }
        await Promise.allSettled([
          logSchedulerResult(c.env.KV, 'strategy-learning', {
            status: 'error', summary: errorMessage, error: errorMessage, duration_ms: 0,
            run_id: runState.canonical_run_id, attempt_id: finalizerAttemptId, run_date: runDate,
          }),
          logSchedulerResult(c.env.KV, 'post-verify-chain', {
            status: 'error', summary: `strategy-learning finalizer blocked: ${errorMessage}`,
            error: errorMessage, duration_ms: 0, run_id: runState.canonical_run_id,
            attempt_id: finalizerAttemptId, run_date: runDate,
          }),
          logSchedulerResult(c.env.KV, 'evening-chain', {
            status: 'error', summary: `root chain blocked by strategy-learning evidence audit: ${errorMessage}`,
            error: errorMessage, duration_ms: 0, run_id: runState.canonical_run_id,
            attempt_id: finalizerAttemptId, run_date: runDate,
          }),
        ])
        throw error
      } finally {
        await finalizerHeartbeat?.stop()
      }
    },
    'selection-reference-identity-repair': async () => {
      const endDate = assertRunDate(c.req.query('end_date') ?? requestedRunDate())
      const startDate = assertRunDate(c.req.query('start_date') ?? endDate)
      const { repairSelectionReferenceStockIdentities } = await import('./selectionReferenceRepair')
      const result = await repairSelectionReferenceStockIdentities(
        databaseForDataDomain(c.env, 'core'),
        databaseForDataDomain(c.env, 'learning'),
        { startDate, endDate, dryRun: c.req.query('dry_run') === '1' },
      )
      return [
        'selection_reference_identity_repair',
        `range=${result.start_date}..${result.end_date}`,
        `expected=${result.expected_rows}`,
        `missing_before=${result.missing_before}`,
        `repaired=${result.repaired_rows}`,
        `missing_after=${result.missing_after}`,
        `dry_run=${result.dry_run}`,
        `run_id=${result.run_id}`,
      ].join(' ')
    },
    'selection-reference-repair': async () => {
      const runDate = assertRunDate(requestedRunDate())
      const { repairHistoricalSelectionReferences } = await import('./selectionReferenceRepair')
      const result = await repairHistoricalSelectionReferences({
        opsDb: databaseForDataDomain(c.env, 'ops'),
        coreDb: databaseForDataDomain(c.env, 'core'),
        learningDb: databaseForDataDomain(c.env, 'learning'),
      }, runDate, {
        dryRun: c.req.query('dry_run') === '1',
        archiveEnv: c.env,
      })
      return [
        'selection_reference_repair date=' + result.signal_date,
        'run_id=' + result.producer_run_id,
        'expected=' + result.expected_rows,
        'persisted=' + result.persisted_rows,
        'strategy_matrix=' + result.strategy_matrix_status,
        'dry_run=' + result.dry_run,
        'artifact=' + result.source_artifact_id,
      ].join(' ')
    },
    'paper-trade': () => deps.runPaperAutoTrade(),
    'paired-native-execution': async () => {
      const { pairedNativeExecution } = await import('./pairedNativeExecution')
      return pairedNativeExecution(c.env)
    },
    'strategy-nav-execution': async () => {
      const { strategyNavExecution } = await import('./strategyNavExecution')
      return strategyNavExecution(c.env)
    },
    'morning-setup': async () => {
      const { ensurePremarketEventChain } = await import('./premarketEventChain')
      return ensurePremarketEventChain(c.env,twToday())
    },
    'intraday-check': () => {
      const h = (new Date().getUTCHours() + 8) % 24
      const m = new Date().getUTCMinutes()
      const open = h >= 9 && (h < 13 || (h === 13 && m <= 30))
      if (!open && !c.req.query('force')) return Promise.resolve('SKIPPED: 非台股盤中時段，請加 force=1')
      return deps.runIntradayCheck()
    },
    'eod-exit': () => {
      // AUD-4: the window starts at the manifest's scheduled minute (single owner) and spans 10 minutes.
      const schedule = eodExitSchedule()
      const twMinute = ((new Date().getUTCHours() + 8) % 24) * 60 + new Date().getUTCMinutes()
      const validEod = twMinute >= schedule.twMinute && twMinute < schedule.windowEndTwMinute
      if (!validEod && !c.req.query('force')) return Promise.resolve(`SKIPPED: 僅限 EOD ${eodExitWindowLabel(schedule)} TW，請加 force=1`)
      return runEodExitUnderIntradayLease(c.env, () => deps.runEODExit())
    },
    'post-close-price-refresh': async () => {
      const { refreshOpenPositionPostClosePriceCache } = await import('./paperIntradayPriceCache')
      const result = await refreshOpenPositionPostClosePriceCache(c.env, { tradeDate: requestedRunDate() })
      return result.summary
    },
    'postclose-research-dispatch': async () => {
      const { runPostcloseResearch } = await import('./postcloseResearch')
      // NEW-47: report pointer changes after the close; the alert never blocks the dispatch.
      await import('./pointerChangeAlert').then((m) => m.alertPointerChangesGuarded(c.env))
        .catch((error) => console.warn('[PointerChange] check failed: ' + String(error)))
      return runPostcloseResearch(c.env, requestedRunDate() || twToday())
    },
    'daily-snapshot': () => deps.runDailySnapshot(requestedRunDate()),
    'daily-execution-paper-lineage': async () => {
      const [{ ensureDailyExecutionPaperClosureArtifacts }, { freezeFlowRouting }] = await Promise.all([
        import('./dailyExecutionPaperLineage'),
        import('./pgNativeRouting'),
      ])
      const executionRouting = await freezeFlowRouting(c.env, ['execution'])
      const result = await ensureDailyExecutionPaperClosureArtifacts(c.env, requestedRunDate() || twToday(), executionRouting)
      return `daily_execution_paper_lineage ${JSON.stringify(result)}`
    },
    warmup: () => deps.runMorningWarmup(),
    'ml-warmup': () => runMlControllerWarmup(c.env),
    'pre-market-warmup': async () => {
      const { ensurePremarketEventChain } = await import('./premarketEventChain')
      return ensurePremarketEventChain(c.env,twToday())
    },
    'intraday-rescore': async () => {
      const { runIntradayRescore } = await import('./cronOrchestrator')
      const cron = inferIntradayRescoreCron(c.req.query('cron'), c.req.header('X-CloudScheduler-ScheduleTime'))
      const slotTask = RESCORE_SLOT_TASK_BY_CRON[cron]
      const runDate = twToday()
      const startedAt = Date.now()
      if (slotTask) {
        await logSchedulerResult(c.env.KV, slotTask, {
          status: 'running',
          summary: `started cron=${cron}`,
          duration_ms: 0,
          run_date: runDate,
          strict: true,
        })
      }
      try {
        const summary = await runIntradayRescore(c.env, cron, runDate)
        if (slotTask) {
          await logSchedulerResult(c.env.KV, slotTask, {
            status: classifySchedulerSummary(summary),
            summary,
            duration_ms: Date.now() - startedAt,
            run_date: runDate,
            strict: true,
          })
        }
        return summary
      } catch (error) {
        if (slotTask) {
          await logSchedulerResult(c.env.KV, slotTask, {
            status: 'error',
            summary: error instanceof Error ? error.message : String(error),
            duration_ms: Date.now() - startedAt,
            run_date: runDate,
            error: String(error),
            strict: true,
          })
        }
        throw error
      }
    },
    'premarket-evidence-watchdog': async () => {
      const { runPremarketEvidenceWatchdog } = await import('./premarketEvidenceWatchdog')
      return runPremarketEvidenceWatchdog(c.env)
    },
    'news-analyst': () => runPremarketProducerTask('news-analyst', async () => {
      const { newsAnalystRunSummary, runDailyNewsAnalysis } = await import('./newsAnalyst')
      const report = await runDailyNewsAnalysis(c.env as any)
      const { ensurePremarketEventChain } = await import('./premarketEventChain')
      await ensurePremarketEventChain(c.env,twToday())
      return newsAnalystRunSummary(report)
    }),
    'twse-holiday-sync': async () => {
      const { runTwseHolidaySyncBounded } = await import('./twseHolidayCalendar')
      return runTwseHolidaySyncBounded(c.env)
    },
    'audit-json-retention': async () => {
      const {
        AUDIT_JSON_ARCHIVE_CONFIRM_PHRASE,
        AUDIT_JSON_ARCHIVE_DEFAULT_LIMIT_PER_TABLE,
        AUDIT_JSON_ARCHIVE_MIN_BLOB_BYTES,
        AUDIT_JSON_ARCHIVE_TARGET_IDS,
        AUDIT_JSON_DEFAULT_TARGET_IDS,
        AUDIT_JSON_REF_V2_TARGET_ID,
        AUDIT_JSON_RETENTION_DEFAULT_DAYS,
        readAuditJsonRefV2Gate,
        runAuditJsonArchiveRetention,
        summarizeAuditJsonArchiveRun,
      } = await import('./auditJsonArchive')
      const confirmPhrase = c.req.query('confirm_archive') ?? c.req.query('confirm')
      const dryRun = confirmPhrase !== AUDIT_JSON_ARCHIVE_CONFIRM_PHRASE
      const durableRequested = c.req.query('durable') === '1'
      const groupedAuditTargets = c.req.query('targets')
      const requestedAuditTargets = normalizeAndValidateAuditJsonTargets([
        ...(c.req.queries('target') ?? []),
        ...(groupedAuditTargets === undefined ? [] : [groupedAuditTargets]),
      ], AUDIT_JSON_ARCHIVE_TARGET_IDS)
      if (durableRequested && dryRun) {
        throw new Error('audit_json_durable_requires_confirm_archive')
      }
      const retentionDays = Number.parseInt(
        c.req.query('retention_days') ?? `${AUDIT_JSON_RETENTION_DEFAULT_DAYS}`,
        10,
      )
      const limitPerTable = Number.parseInt(
        c.req.query('limit_per_table') ?? `${AUDIT_JSON_ARCHIVE_DEFAULT_LIMIT_PER_TABLE}`,
        10,
      )
      const minBlobBytes = Number.parseInt(
        c.req.query('min_blob_bytes') ?? `${AUDIT_JSON_ARCHIVE_MIN_BLOB_BYTES}`,
        10,
      )
      // Opt-in targets join an unnamed (scheduled) target list only when the
      // ref-v2 KV gate is in scheduled mode; manual mode requires naming them.
      const scheduledOptInTargets = !requestedAuditTargets.length
        && await readAuditJsonRefV2Gate(c.env.KV) === 'scheduled'
        ? [AUDIT_JSON_REF_V2_TARGET_ID]
        : []
      const paperShadowProtected = await paperShadowSourceMutationProtected(c.env)
      const auditTargets = paperShadowProtected
        ? (requestedAuditTargets?.length
          ? requestedAuditTargets.filter((target) => target !== 'paper_execution_events')
          : [...AUDIT_JSON_NON_PAPER_TARGETS_DURING_PARITY_PROTECTION, ...scheduledOptInTargets])
        : (requestedAuditTargets.length
          ? requestedAuditTargets
          : scheduledOptInTargets.length ? [...AUDIT_JSON_DEFAULT_TARGET_IDS, ...scheduledOptInTargets] : null)
      if (paperShadowProtected && auditTargets?.length === 0) {
        return 'audit_json_retention skipped=paper_execution_events reason=paper_shadow_parity_protected'
      }
      // F6 (Card #631 PR-1): new P-1/W-4/C-1 audit-json jobs must wait until evening-chain is closed
      // (avoids D1 overload and screener_core_replay sqlite_sequence contention).
      if (!dryRun && c.req.query('ignore_evening_chain') !== '1') {
        const { auditTargetsRequireEveningChainGuard, enforceEveningChainGuardForTask } = await import('./retentionEveningChainGuard')
        if (auditTargetsRequireEveningChainGuard(auditTargets)) {
          const runDate = requestedRunDate() || twToday()
          const check = await enforceEveningChainGuardForTask(c.env, {
            policyId: 'audit_json_r2_v1',
            datasetId: `audit-json:${(auditTargets ?? []).join(',')}`,
            businessDate: runDate,
          })
          if (check.deferred) {
            return `audit_json_retention deferred=true reason=${check.guard.reason} chain_date=${check.guard.chainBusinessDate} receipt=${check.runId}`
          }
        }
      }
      if (durableRequested) {
        const { enqueueMaintenanceBacklogDrain } = await import('./maintenanceBacklogDrain')
        const durableTargets = auditTargets?.length ? [...auditTargets] : [...AUDIT_JSON_DEFAULT_TARGET_IDS]
        const queued = await enqueueMaintenanceBacklogDrain(c.env, {
          task: 'audit-json-retention',
          runId: schedulerContext.schedulerRunId,
          schedulerTicketId: schedulerContext.schedulerTicketId,
          schedulerRunId: schedulerContext.schedulerRunId,
          runDate: requestedRunDate() || twToday(),
          maxAttempts: parseBoundedPositiveInt(c.req.query('max_attempts'), 240, 240),
          // One 240-attempt cycle drains ~100k rows; ref-v2 keeps cycling until
          // the 22:40Z window closes (skipped, not a failure cooldown).
          maxCycles: parseBoundedPositiveInt(
            c.req.query('max_cycles'), durableTargets.includes(AUDIT_JSON_REF_V2_TARGET_ID) ? 8 : 1, 8,
          ),
          auditJsonOptions: {
            targets: durableTargets,
            retentionDays,
            limitPerTable,
            minBlobBytes,
          },
        })
        const status = queued.queued ? 'running' : queued.reason === 'failure_cooldown' ? 'error' : 'skipped'
        return `audit_json_retention status=${status} durable=true queued=${queued.queued} reason=${queued.reason ?? 'admitted'} run_id=${queued.runId}${queued.queued ? ' maintenance_owner=durable_queue' : ''}`
      }
      const result = await runAuditJsonArchiveRetention(c.env, {
        businessDate: requestedRunDate(),
        retentionDays,
        limitPerTable,
        minBlobBytes,
        targets: auditTargets,
        dryRun,
        confirmPhrase,
      })
      const failed = result.tables.filter((table) => table.status === 'failed')
      if (failed.length) {
        throw new Error(`audit json retention failed ${JSON.stringify(failed)}`)
      }
      return summarizeAuditJsonArchiveRun(result)
    },
    'artifact-reconcile': async () => {
      const { runArtifactReconcile } = await import('./artifactLifecycle')
      const { reconcileAllocatorForecastReferenceTick } = await import('./allocatorEvFeatureArchive')
      const errors: string[] = []
      let result: Awaited<ReturnType<typeof runArtifactReconcile>> | undefined
      let forecastRefs: Awaited<ReturnType<typeof reconcileAllocatorForecastReferenceTick>> | undefined
      try {
        result = await runArtifactReconcile(c.env, { limit: parseBoundedPositiveInt(c.req.query('limit'), 250, 500) })
        if (result.missing || result.mismatched || result.errors.length) errors.push(`artifact reconcile failed ${JSON.stringify(result)}`)
      } catch (error) { errors.push(`artifact reconcile failed ${String(error)}`) }
      // Each owner makes independent bounded progress; any error still fails
      // the task after both have had their turn, preserving both diagnostics.
      try { forecastRefs = await reconcileAllocatorForecastReferenceTick(c.env) }
      catch (error) { errors.push(`allocator forecast references failed ${String(error)}`) }
      if (errors.length) throw new Error(errors.join('; '))
      return `artifact_reconcile checked=${result!.checked} verified=${result!.verified} allocator_refs_checked=${forecastRefs!.checked} allocator_refs_released=${forecastRefs!.released} allocator_refs_skipped=${forecastRefs!.skipped}`
    },
    'legacy-evidence-migration': async () => {
      const { runLegacyEvidenceMigration } = await import('./legacyEvidenceMigration')
      if (c.req.query('durable') === '1') {
        const { enqueueMaintenanceBacklogDrain } = await import('./maintenanceBacklogDrain')
        const queued = await enqueueMaintenanceBacklogDrain(c.env, {
          task: 'legacy-evidence-migration',
          runDate: requestedRunDate() || twToday(),
          maxAttempts: parseBoundedPositiveInt(c.req.query('max_attempts'), 240, 240),
        })
        return `legacy_evidence_migration durable=true queued=${queued.queued} run_id=${queued.runId}`
      }
      const chunkLimit = parseBoundedPositiveInt(c.req.query('limit'), 100, 500)
      const maxChunks = parseBoundedPositiveInt(c.req.query('max_chunks'), 1, 10)
      const deadline = Date.now() + D1_MAINTENANCE_REQUEST_BUDGET_MS
      let candidates = 0
      let artifacts = 0
      let queuedScrubs = 0
      let backlogRemaining = false
      for (let chunk = 0; chunk < maxChunks; chunk += 1) {
        const result = await runLegacyEvidenceMigration(c.env, { limit: chunkLimit })
        candidates += result.candidates
        artifacts += result.artifacts
        queuedScrubs += result.queued_scrubs
        backlogRemaining = result.backlog_remaining
        if (!backlogRemaining || result.candidates === 0) break
        if (Date.now() >= deadline) break
      }
      return `legacy_evidence_migration candidates=${candidates} artifacts=${artifacts} queued_scrubs=${queuedScrubs} backlog_remaining=${backlogRemaining}`
    },
    'legacy-strategy-evidence-migration': async () => {
      const { runLegacyStrategyEvidenceMigration } = await import('./legacyStrategyEvidenceMigration')
      if (c.req.query('durable') === '1') {
        const { enqueueMaintenanceBacklogDrain } = await import('./maintenanceBacklogDrain')
        const queued = await enqueueMaintenanceBacklogDrain(c.env, {
          task: 'legacy-strategy-evidence-migration',
          runDate: requestedRunDate() || twToday(),
          maxAttempts: parseBoundedPositiveInt(c.req.query('max_attempts'), 240, 240),
        })
        return `legacy_strategy_evidence_migration durable=true queued=${queued.queued} run_id=${queued.runId}`
      }
      const symbolLimit = parseBoundedPositiveInt(c.req.query('symbol_limit'), 10, 40)
      const maxChunks = parseBoundedPositiveInt(c.req.query('max_chunks'), 1, 10)
      const deadline = Date.now() + D1_MAINTENANCE_REQUEST_BUDGET_MS
      let contexts = 0
      let decisions = 0
      let artifacts = 0
      let originalBytes = 0
      let compactBytes = 0
      let backlogRemaining = false
      for (let chunk = 0; chunk < maxChunks; chunk += 1) {
        const result = await runLegacyStrategyEvidenceMigration(c.env, { symbolLimit })
        contexts += result.candidate_contexts
        decisions += result.migrated_decisions
        artifacts += result.artifacts
        originalBytes += result.original_blob_bytes
        compactBytes += result.compact_blob_bytes
        backlogRemaining = result.backlog_remaining
        if (!backlogRemaining || result.migrated_decisions === 0) break
        if (Date.now() >= deadline) break
      }
      return `legacy_strategy_evidence_migration contexts=${contexts} decisions=${decisions} artifacts=${artifacts} original_bytes=${originalBytes} compact_bytes=${compactBytes} backlog_remaining=${backlogRemaining}`
    },
    'legacy-hot-data-retirement': async () => {
      const {
        LEGACY_HOT_DATA_RETIREMENT_CONFIRM_PHRASE,
        runLegacyHotDataRetirement,
      } = await import('./legacyHotDataRetirement')
      const allowedTargets: LegacyHotDataTarget[] = [
        'obsolete_screener_items',
        'superseded_pending_items',
        'superseded_pending_events',
        'null_date_predictions',
        'intraday_report_manifests',
        'retired_state_space_shadow',
        'allocator_snapshot_staging_orphans',
      ]
      const requestedTargets = String(c.req.query('targets') ?? '')
        .split(',')
        .map((value) => value.trim())
        .filter((value): value is LegacyHotDataTarget => allowedTargets.includes(value as LegacyHotDataTarget))
      const targets = requestedTargets.length ? requestedTargets : allowedTargets
      const limit = parseBoundedPositiveInt(c.req.query('limit'), 100, 500)
      const obsoleteScreenerOnly = targets.length === 1 && targets[0] === 'obsolete_screener_items'
      const maxChunksCap = obsoleteScreenerOnly ? 20 : 5
      const maxChunks = parseBoundedPositiveInt(c.req.query('max_chunks'), 1, maxChunksCap)
      const dryRun = c.req.query('confirm_retirement') !== LEGACY_HOT_DATA_RETIREMENT_CONFIRM_PHRASE
      const summaries: string[] = []
      const paperShadowProtected = await paperShadowSourceMutationProtected(c.env)
      const opsShadowBackfillRunId = dryRun
        ? null
        : await activeDataDomainShadowBackfillRunId(c.env.KV, 'ops')
      const retentionRunId = `legacy-hot-data-retirement:legacy_hot_r2_v1:`
        + `${requestedRunDate() || twToday()}:${Date.now().toString(36)}`
      const totals = { scanned: 0, archived: 0, deleted: 0 }
      const retentionOpsDb = databaseForDataDomain(c.env, 'ops')
      const { beginRetentionRun, finishRetentionRun } = await import('./retentionRunLedger')
      if (!dryRun) {
        await beginRetentionRun(retentionOpsDb, {
          runId: retentionRunId,
          policyId: 'legacy_hot_r2_v1',
          businessDate: requestedRunDate() || twToday(),
        })
      }
      try {
        for (const target of targets) {
          if (opsShadowBackfillRunId) {
            summaries.push(`${target}:skipped=ops_shadow_backfill_active,run_id=${opsShadowBackfillRunId}`)
            continue
          }
          if (paperShadowProtected && target === 'superseded_pending_events') {
            summaries.push('superseded_pending_events:skipped=paper_shadow_parity_protected')
            continue
          }
          let archived = 0
          let deleted = 0
          let artifacts = 0
          let backlogRemaining = false
          for (let chunk = 0; chunk < (dryRun ? 1 : maxChunks); chunk += 1) {
            const result = await runLegacyHotDataRetirement(c.env, { target, limit, dryRun })
            totals.scanned += result.candidates
            archived += result.archived
            deleted += result.deleted
            artifacts += result.artifacts
            backlogRemaining = result.backlog_remaining
            if (!backlogRemaining || result.candidates === 0) break
          }
          totals.archived += archived
          totals.deleted += deleted
          summaries.push(`${target}:archived=${archived},deleted=${deleted},artifacts=${artifacts},backlog=${backlogRemaining}`)
        }
        if (!dryRun) {
          await finishRetentionRun(retentionOpsDb, {
            runId: retentionRunId,
            status: 'success',
            scannedRows: totals.scanned,
            archivedRows: totals.archived,
            deletedRows: totals.deleted,
          })
        }
      } catch (error) {
        if (!dryRun) {
          await finishRetentionRun(retentionOpsDb, {
            runId: retentionRunId,
            status: 'error',
            scannedRows: totals.scanned,
            archivedRows: totals.archived,
            deletedRows: totals.deleted,
            error: error instanceof Error ? error.message : String(error),
          })
        }
        throw error
      }
      return `legacy_hot_data_retirement dry_run=${dryRun} run_id=${dryRun ? 'none' : retentionRunId} ${summaries.join(' ')}`
    },
    'd1-evidence-scrub': async () => {
      if (c.req.query('durable') === '1') {
        const { enqueueMaintenanceBacklogDrain } = await import('./maintenanceBacklogDrain')
        const queued = await enqueueMaintenanceBacklogDrain(c.env, {
          task: 'd1-evidence-scrub',
          runDate: requestedRunDate() || twToday(),
          maxAttempts: parseBoundedPositiveInt(c.req.query('max_attempts'), 240, 240),
          maxCycles: parseBoundedPositiveInt(c.req.query('max_cycles'), 4, 8),
        })
        return `d1_evidence_scrub durable=true queued=${queued.queued} run_id=${queued.runId}`
      }
      const { runD1EvidenceScrub } = await import('./artifactLifecycle')
      const result = await runD1EvidenceScrub(c.env, {
        limit: parseBoundedPositiveInt(c.req.query('limit'), 100, 1000),
      })
      if (result.failed || result.blocked) throw new Error(`d1 evidence scrub failed ${JSON.stringify(result)}`)
      return `d1_evidence_scrub candidates=${result.candidates} scrubbed=${result.scrubbed}`
    },
    'r2-retention-sweep': async () => {
      const { runR2RetentionSweep } = await import('./artifactLifecycle')
      const result = await runR2RetentionSweep(c.env, {
        limit: parseBoundedPositiveInt(c.req.query('limit'), 100, 1000),
      })
      if (result.status === 'skipped') {
        return `r2_retention_sweep status=skipped reason=${result.skip_reason ?? 'pg_cutover_rollback_window_open'} pg_domains=${(result.pg_domains ?? []).join(',') || 'unknown'} deleted=0`
      }
      if (result.failed) throw new Error(`r2 retention sweep failed ${JSON.stringify(result)}`)
      return `r2_retention_sweep candidates=${result.candidates} deleted=${result.deleted} skipped=${result.skipped} backlog_remaining=${result.has_more} budget_exhausted=${result.budget_exhausted}`
    },
    'orphan-reachability-gc': async () => {
      const { runOrphanReachabilityGc } = await import('./artifactLifecycle')
      const result = await runOrphanReachabilityGc(c.env, {
        limit: parseBoundedPositiveInt(c.req.query('limit'), 500, 1000),
      })
      if (result.status === 'skipped') {
        return `orphan_reachability_gc status=skipped reason=${result.skip_reason ?? 'pg_cutover_rollback_window_open'} pg_domains=${(result.pg_domains ?? []).join(',') || 'unknown'} deleted=0`
      }
      return `orphan_reachability_gc scanned=${result.scanned} deleted=${result.deleted} referenced=${result.referenced}`
    },
    'price-horizon-projection': async () => {
      const {
        materializePriceHorizonLabels,
        materializeStrategyMultiHorizonPriceLabels,
      } = await import('./priceHorizonProjection')
      const { materializeStrategyMultiHorizonOutcomes } = await import('./strategyMultiHorizonOutcomes')
      const { materializeStrategyEvidenceMetrics } = await import('./strategyEvidenceMetrics')
      const endDate = c.req.query('end_date') || requestedRunDate() || twToday()
      const outcomeAsOfDate = c.req.query('outcome_as_of_date') || twToday()
      const requestedStartDate = c.req.query('start_date') || undefined
      // Card #631 PR-1 (L-5): clamp manual start_date to price_horizon_labels_v2 released-date floor.
      const { PRICE_HORIZON_V2_FLOOR_DATASET, loadReleasedDateFloor } = await import('./learningReleasedDateFloor')
      const v2ReleasedFloor = await loadReleasedDateFloor(
        databaseForDataDomain(c.env, 'learning'),
        PRICE_HORIZON_V2_FLOOR_DATASET,
      )
      const startDate = requestedStartDate && v2ReleasedFloor && requestedStartDate < v2ReleasedFloor
        ? v2ReleasedFloor
        : requestedStartDate
      const maxSignalDates = parseBoundedPositiveInt(c.req.query('max_signal_dates'), 60, 260)
      const maxProcessDates = parseBoundedPositiveInt(c.req.query('max_process_dates'), 8, 40)
      const force = c.req.query('force') === '1'
      const canonical = await materializePriceHorizonLabels(c.env, {
        archivedEnsemble: (start, end) => readArchivedEnsembleStockDates(c.env, start, end),
        startDate,
        endDate,
        outcomeAsOfDate,
        maxSignalDates,
        maxProcessDates,
        force,
      })
      const multiHorizon = await materializeStrategyMultiHorizonPriceLabels(c.env, {
        archivedEnsemble: (start, end) => readArchivedEnsembleStockDates(c.env, start, end),
        startDate,
        endDate,
        outcomeAsOfDate,
        maxSignalDates,
        maxProcessDates,
        force,
      })
      if (c.req.query('projection_only') === '1') {
        return `${canonical.summary} | ${multiHorizon.summary} | downstream=skipped_by_explicit_projection_only`
      }
      const outcomes = await materializeStrategyMultiHorizonOutcomes(c.env, {
        asOfDate: outcomeAsOfDate,
        startDate,
        endDate,
      })
      const metrics = await materializeStrategyEvidenceMetrics(c.env, { outcomeAsOfDate })
      return `${canonical.summary} | ${multiHorizon.summary} | ${outcomes.summary} | ${metrics.summary}`
    },
    'canonical-selection-labels-rebuild': async () => {
      const asOfDate = c.req.query('as_of_date') || requestedRunDate() || twToday()
      const { materializeCanonicalSelectionLabelsV4 } = await import('./canonicalSelectionLabels')
      const { loadCanonicalScreenerRunIds } = await import('./historicalScreenerArtifactEvidence')
      const canonicalRunIds = await loadCanonicalScreenerRunIds(c.env, asOfDate)
      const labels = await materializeCanonicalSelectionLabelsV4(
        databaseForDataDomain(c.env, 'learning'),
        { asOfDate, canonicalRunIds, startDate: c.req.query('start_date') || undefined,
          endDate: c.req.query('end_date') || undefined },
      )
      return `canonical_selection_labels_rebuild as_of_date=${asOfDate} persisted=${labels.persisted_rows} pending=${labels.pending_rows} unavailable=${labels.unavailable_rows} idempotent=${labels.persisted_rows === 0}`
    },
    'signal-strength-buckets': async () => {
      const { backfillSignalStrengthBuckets, runSignalStrengthBucketsRefresh } = await import('./signalStrengthBuckets')
      const startDate = c.req.query('start_date')?.trim() || ''
      const endDate = c.req.query('end_date')?.trim() || ''
      const dryRunParam = c.req.query('dry_run')?.trim().toLowerCase()
      const dryRun = dryRunParam === '1' || dryRunParam === 'true'
      if (startDate || endDate) {
        const effectiveStart = startDate || endDate
        const effectiveEnd = endDate || startDate
        const res = await backfillSignalStrengthBuckets(c.env, {
          startDate: effectiveStart,
          endDate: effectiveEnd,
          dryRun,
        })
        return res.summary
      }
      const runDate = requestedRunDate() || twToday()
      const res = await runSignalStrengthBucketsRefresh(c.env, runDate, { dryRun })
      return res.summary
    },
    'strategy-evidence-metrics': async () => {
      const { materializeStrategyEvidenceMetrics } = await import('./strategyEvidenceMetrics')
      const outcomeAsOfDate = c.req.query('outcome_as_of_date') || twToday()
      const sourceMode = c.req.query('source_mode') === 'learning_target'
        ? 'learning_target'
        : 'authority_bridge'
      const metrics = await materializeStrategyEvidenceMetrics(c.env, {
        outcomeAsOfDate,
        sourceMode,
      })
      if (metrics.observations <= 0 || metrics.metric_rows <= 0) {
        throw new Error('strategy_evidence_metrics_refresh_empty')
      }
      return metrics.summary
    },
    'strategy-evidence-owner-calibration': async () => {
      const { refreshStrategyEvidenceOwnerCalibration } = await import('./strategyEvidenceOwnerCalibration')
      const knowledgeCutoffDate = c.req.query('knowledge_cutoff_date') || requestedRunDate() || twToday()
      const allowPromotion = c.req.query('allow_promotion') === '1'
      if (allowPromotion && c.req.header('X-Confirm-Strategy-Evidence-Owner-Calibration') !== 'true') {
        throw new Error('strategy_evidence_owner_calibration_promotion_requires_confirmation')
      }
      const calibration = await refreshStrategyEvidenceOwnerCalibration(c.env, {
        knowledgeCutoffDate,
        allowPromotion,
      })
      return `strategy_evidence_owner_calibration status=${calibration.result.status} run_id=${calibration.runId} dates=${calibration.result.dateCount} oos=${calibration.result.oosDates.length} delta_lcb90=${calibration.result.challengerDeltaLcb90 ?? 'null'}`
    },
    'data-domain-shadow-backfill': async () => {
      const domain = String(c.req.query('domain') ?? '').trim().toLowerCase()
      const allowed = new Set(['core', 'market', 'learning', 'ops', 'execution', 'paper', 'research'])
      if (!allowed.has(domain)) throw new Error('invalid data domain')
      const table = String(c.req.query('table') ?? '').trim().toLowerCase()
      if (c.req.query('carry_forward') === '1') {
        if (c.req.header('X-Confirm-Data-Domain-Parity-Carry-Forward') !== 'true') {
          throw new Error('data-domain-shadow-backfill carry_forward requires explicit confirmation')
        }
        const parityNotBefore = String(c.req.query('parity_not_before') ?? '').trim()
        const { carryForwardStableDataDomainParityReceipts } = await import('./dataDomainShadowBackfillDrain')
        const result = await carryForwardStableDataDomainParityReceipts(
          c.env,
          domain as any,
          parityNotBefore,
        )
        return `data_domain_shadow_backfill carry_forward=true ${JSON.stringify(result)}`
      }
      if (c.req.query('durable') === '1') {
        if (c.req.query('direct_step') === '1') {
          const {
            inspectLatestEveningChainClosure,
            runDataDomainShadowBackfillHttpStep,
          } = await import('./dataDomainShadowBackfillDrain')
          const closure = await inspectLatestEveningChainClosure(c.env.KV, c.env)
          if (!closure.terminalSuccess || !closure.timestamp) {
            return `skipped: data_domain_shadow_backfill direct_step ${closure.reason}`
          }
          const step = await runDataDomainShadowBackfillHttpStep(c.env, {
            domain: domain as any,
            parityNotBefore: closure.timestamp,
            runDate: requestedRunDate() || twToday(),
            table: table || undefined,
            limit: parseBoundedPositiveInt(c.req.query('limit'), 50, 1000),
          })
          return `data_domain_shadow_backfill direct_step=true ${JSON.stringify(step)}`
        }
        const {
          enqueueDataDomainShadowBackfill,
          inspectLatestEveningChainClosure,
        } = await import('./dataDomainShadowBackfillDrain')
        const closure = await inspectLatestEveningChainClosure(c.env.KV, c.env)
        if (!closure.terminalSuccess || !closure.timestamp) {
          return `skipped: data_domain_shadow_backfill durable ${closure.reason}`
        }
        const queued = await enqueueDataDomainShadowBackfill(c.env, {
          domain: domain as any,
          parityNotBefore: closure.timestamp,
          table: table || undefined,
          runDate: requestedRunDate() || twToday(),
          maxAttempts: parseBoundedPositiveInt(c.req.query('max_attempts'), 5000, 20000),
        })
        return `data_domain_shadow_backfill durable=true domain=${domain} queued=${queued.queued} run_id=${queued.runId}`
      }
      if (!table) throw new Error('data-domain-shadow-backfill requires table unless durable=1')
      const { backfillDataDomainTableShadow } = await import('./dataDomainShadowBackfill')
      const result = await backfillDataDomainTableShadow(c.env, {
        domain: domain as any,
        table,
        limit: parseBoundedPositiveInt(c.req.query('limit'), 50, 50),
        reset: c.req.query('reset') === '1',
      })
      return `data_domain_shadow_backfill ${JSON.stringify(result)}`
    },
    'data-domain-shadow-backfill-next': async () => {
      const [
        {
          enqueueNextDataDomainShadowBackfill,
          inspectLatestEveningChainClosure,
        },
        { inspectDataDomainBackfillRetirementReadiness },
      ] = await Promise.all([
        import('./dataDomainShadowBackfillDrain'),
        import('./dataDomainBackfillRetirementReadiness'),
      ])
      const readiness = await inspectDataDomainBackfillRetirementReadiness(await verifiedDataDomainControlPlaneDatabase(c.env), c.env.KV, databaseForDataDomain(c.env, 'ops'))
      if (readiness.retirement_data_plane_ready) {
        return `data_domain_shadow_backfill_next all_domains_caught_up=true retirement_data_plane_ready=true observed_at=${readiness.observed_at}`
      }
      const closure = await inspectLatestEveningChainClosure(c.env.KV, c.env)
      if (!closure.terminalSuccess) {
        return `skipped: data_domain_shadow_backfill_next ${closure.reason} run_date=${closure.runDate ?? 'missing'}`
      }
      const next = await enqueueNextDataDomainShadowBackfill(c.env, {
        runDate: closure.runDate!,
        maxAttempts: parseBoundedPositiveInt(c.req.query('max_attempts'), 5000, 20000),
        parityNotBefore: closure.timestamp,
      })
      if (next.caughtUp) {
        const refreshedReadiness = await inspectDataDomainBackfillRetirementReadiness(await verifiedDataDomainControlPlaneDatabase(c.env), c.env.KV, databaseForDataDomain(c.env, 'ops'))
        if (refreshedReadiness.retirement_data_plane_ready) {
          return `data_domain_shadow_backfill_next all_domains_caught_up=true retirement_data_plane_ready=true observed_at=${refreshedReadiness.observed_at}`
        }
        const blockers = refreshedReadiness.blockers.slice(0, 8).join('|') || 'unknown'
        return `skipped: data_domain_shadow_backfill_next retirement_data_plane_not_ready blockers=${blockers}`
      }
      return `data_domain_shadow_backfill_next domain=${next.domain} queued=${next.queued} run_id=${next.runId}`
    },
    'data-domain-control-revision-trigger-install': async () => {
      if (c.req.header('X-Confirm-Data-Domain-Control-Revision') !== 'true') {
        throw new Error(
          'data-domain-control-revision-trigger-install requires '
          + 'X-Confirm-Data-Domain-Control-Revision:true',
        )
      }
      const learningDb = shadowDatabaseForDataDomain(c.env, 'learning')
      if (!learningDb) throw new Error('data_domain_shadow_binding_missing:learning')
      const { installDataDomainControlRevisionTriggers } = await import('./dataDomainControlRevision')
      const legacy = await installDataDomainControlRevisionTriggers(requireLegacyShadowSource(c.env, 'data_domain_control_revision_trigger_install'))
      const learning = await installDataDomainControlRevisionTriggers(learningDb)
      return `data_domain_control_revision_trigger_install legacy=${JSON.stringify(legacy)} learning=${JSON.stringify(learning)}`
    },
    'data-domain-writer-epoch-trigger-install': async () => {
      if (c.req.header('X-Confirm-Data-Domain-Writer-Epoch') !== 'true') {
        throw new Error(
          'data-domain-writer-epoch-trigger-install requires '
          + 'X-Confirm-Data-Domain-Writer-Epoch:true',
        )
      }
      const requestedDomain = resolveCutoverProbeDomain(String(c.req.query('domain') ?? 'ops'))
      const { installDataDomainWriterEpochTriggers } = await import('./dataDomainWriterEpoch')
      const installed = await installDataDomainWriterEpochTriggers(requireLegacyShadowSource(c.env, 'data_domain_writer_epoch_trigger_install'), requestedDomain)
      return `data_domain_writer_epoch_trigger_install ${JSON.stringify(installed)}`
    },
    'data-domain-cutover-probe': async () => {
      if (c.req.header('X-Confirm-Data-Domain-Cutover-Probe') !== 'true') {
        throw new Error(
          'data-domain-cutover-probe requires '
          + 'X-Confirm-Data-Domain-Cutover-Probe:true',
        )
      }
      const requestedDomain = resolveCutoverProbeDomain(String(c.req.query('domain') ?? 'ops'))
      const targetDb = shadowDatabaseForDataDomain(c.env, requestedDomain)
      if (!targetDb) throw new Error(`data_domain_shadow_binding_missing:${requestedDomain}`)
      // Migration-era probe: the canary binds the legacy source authority receipt.
      const legacySource = requireLegacyShadowSource(c.env, 'data_domain_cutover_probe')
      const cutover = await legacySource.prepare(`
        SELECT status, parity_checked_at
          FROM data_domain_cutovers
         WHERE domain=?
      `).bind(requestedDomain).first() as { status?: string; parity_checked_at?: string } | null
      if (cutover?.status !== 'shadow') {
        throw new Error(`data_domain_cutover_probe_shadow_required:${requestedDomain}:${cutover?.status ?? 'missing'}`)
      }
      const { runDataDomainCutoverProbe } = await import('./dataDomainWriterEpoch')
      const receipt = await runDataDomainCutoverProbe({
        sourceDb: legacySource,
        targetDb,
        domain: requestedDomain,
        parityCheckedAt: String(cutover.parity_checked_at ?? ''),
      })
      return `data_domain_cutover_probe ${JSON.stringify(receipt)}`
    },
    'storage-health-check': async () => {
      const { runStorageHealthCheck } = await import('./artifactLifecycle')
      const { applyTradingNightCapacityRunway } = await import('./storageCapacityTradingRunway')
      const { reportStorageHealthSeverity } = await import('./storageHealthSeverity')
      const result = await applyTradingNightCapacityRunway(c.env, await runStorageHealthCheck(c.env))
      // D7a A-2: a drain-band (75-90%) domain is a warning; everything else that fails `healthy` fails the run.
      const warning = await reportStorageHealthSeverity(c.env, 'storage-health-check', result)
      if (warning == null) throw new Error(`storage health check failed ${JSON.stringify(result)}`)
      return `storage_health_check ${warning}${JSON.stringify(result)}`
    },
    'storage-health-gate': async () => {
      const { runStorageHealthCheck } = await import('./artifactLifecycle')
      const { applyTradingNightCapacityRunway } = await import('./storageCapacityTradingRunway')
      const { reportStorageHealthSeverity } = await import('./storageHealthSeverity')
      const result = await applyTradingNightCapacityRunway(c.env, await runStorageHealthCheck(c.env))
      const warning = await reportStorageHealthSeverity(c.env, 'storage-health-gate', result)
      if (warning == null) throw new Error(`legacy storage health alias failed ${JSON.stringify(result)}`)
      return `storage_health_gate_legacy_alias ${warning}${JSON.stringify(result)}`
    },
    'kv-config-drift': async () => {
      const { runKvConfigDriftCheck } = await import('./kvConfigDigest')
      const { runStoredRiskV2DriftCheck } = await import('./marketRiskMaterialization')
      const { getRiskConfig, riskConfigOwnershipAudit } = await import('./riskConfig')
      const { twDaysAgo } = await import('./dateUtils')
      // All checks always run; any drift fails the task so the scheduler alerts. board#736 ③b: the risk_config
      // ownership audit fails when the daily packet's config_fields_from_default is non-empty or a KV-owned
      // field is missing / invalid (market risk then fails closed), so neither stays silent.
      const [kvResult, storedV2, ownership] = await Promise.allSettled([
        runKvConfigDriftCheck(c.env.KV),
        getRiskConfig(c.env.KV).then(config => runStoredRiskV2DriftCheck(
          databaseForDataDomain(c.env, 'core'), config.portfolio, twDaysAgo(45))),
        riskConfigOwnershipAudit(c.env.KV),
      ])
      const kvSummary = kvResult.status === 'fulfilled' ? kvResult.value : String((kvResult.reason as Error)?.message ?? kvResult.reason)
      const v2Summary = storedV2.status === 'fulfilled'
        ? storedV2.value.summary + (storedV2.value.ok ? '' : ' ' + JSON.stringify(storedV2.value.failures.slice(0, 10)))
        : 'stored_risk_v2_drift_error ' + String((storedV2.reason as Error)?.message ?? storedV2.reason)
      const ownershipSummary = ownership.status === 'fulfilled' ? ownership.value.summary
        : 'risk_config_ownership_error ' + String((ownership.reason as Error)?.message ?? ownership.reason)
      const summary = kvSummary + ' | ' + v2Summary + ' | ' + ownershipSummary
      const failed = [
        kvResult.status === 'rejected' && 'kv_config_drift',
        (storedV2.status === 'rejected' || !storedV2.value.ok) && 'stored_risk_v2_drift',
        (ownership.status === 'rejected' || !ownership.value.ok) && 'risk_config_ownership',
      ].filter(Boolean)
      if (failed.length) throw new Error(summary + ' | failed_checks=' + failed.join(','))
      return summary
    },
    'tw-news-ingest': () => runTwNewsTask(c.env, 'evening'),
    'tw-news-ingest-premarket': () => runTwNewsTask(c.env, 'premarket'),
    'tw-news-official-daily': () => runTwNewsTask(c.env, 'official_daily'),
    'paper-or-range-audit': async () => {
      // Read-only; any finding throws so the scheduler alerts.
      const { runPaperOrRangeAudit } = await import('./paperOrRangeAudit')
      return runPaperOrRangeAudit(c.env)
    },
    'storage-integrity-audit': async () => {
      const { runArtifactIntegrityAudit } = await import('./artifactLifecycle')
      const result = await runArtifactIntegrityAudit(c.env, {
        limit: parseBoundedPositiveInt(c.req.query('limit'), 100, 500),
        includeBlocked: true,
      })
      if (result.missing || result.mismatched || result.errors.length) {
        throw new Error(`storage integrity audit failed ${JSON.stringify(result)}`)
      }
      return `storage_integrity_audit checked=${result.checked} verified=${result.verified}`
    },
    'storage-capacity-report': async () => {
      // Capacity is wall-clock telemetry. Historical scheduler replays must not
      // write today's bytes into an earlier observation date.
      const observedDate = twToday()
      const lineageRunDate = requestedRunDate() || observedDate
      const { runStorageHealthCheck } = await import('./artifactLifecycle')
      const { applyTradingNightCapacityRunway } = await import('./storageCapacityTradingRunway')
      const {
        inspectStorageCapacityTelemetry,
        buildStorageCapacityGrowthEstimate,
        loadStorageCapacityBackfillBaselines,
      } = await import('./storageCapacityTelemetry')
      const health = await applyTradingNightCapacityRunway(c.env, await runStorageHealthCheck(c.env), observedDate)
      const opsDb = databaseForDataDomain(c.env, 'ops')
      const [{ results }, currentRows, capacityHistory, backfillBaselines, sessionRows] = await Promise.all([
        opsDb.prepare(`
          SELECT retention_class, status, COUNT(*) AS artifacts,
                 COALESCE(SUM(byte_size), 0) AS bytes
            FROM run_artifacts
           GROUP BY retention_class, status
           ORDER BY retention_class, status
        `).all(),
        inspectStorageCapacityTelemetry(c.env),
        opsDb.prepare(`
          SELECT domain, binding_name, used_bytes, max_bytes, observed_date, observed_at
            FROM storage_capacity_daily
           WHERE observed_date >= date(?, '-70 days')
             AND date(observed_at, '+8 hours') = observed_date
           ORDER BY observed_date ASC, observed_at ASC
        `).bind(observedDate).all<{
          domain: string
          binding_name: string
          used_bytes: number
          max_bytes: number
          observed_date: string
          observed_at: string
        }>(),
        loadStorageCapacityBackfillBaselines(c.env),
        databaseForDataDomain(c.env, 'market').prepare(`
          SELECT session_date
            FROM market_trading_sessions
           WHERE session_date >= date(?, '-70 days')
             AND session_date <= ?
        `).bind(observedDate, observedDate).all<{ session_date: string }>().catch(() => ({ results: [] })),
      ])
      const baselineByDomain = new Map(
        backfillBaselines.results.map((row) => [row.domain, row.baseline_after] as const),
      )
      const legacyBaseline = [...baselineByDomain.values()].sort().at(-1) ?? null
      const capacities = currentRows.map((row) => {
        const history = (capacityHistory.results ?? [])
          .filter((point) => point.binding_name === row.binding_name)
          .map((point) => ({ observed_date: point.observed_date, used_bytes: Number(point.used_bytes) }))
        history.push({ observed_date: observedDate, used_bytes: row.used_bytes })
        const estimate = buildStorageCapacityGrowthEstimate({
          currentUsedBytes: row.used_bytes,
          maxBytes: row.max_bytes,
          history,
          baselineAfter: row.domain === 'legacy'
            ? legacyBaseline
            : baselineByDomain.get(row.domain) ?? null,
        })
        const { status: forecastStatus, ...forecast } = estimate
        return {
          domain: row.domain,
          // The frozen legacy rollback source is reported, never judged with the live domains.
          role: row.domain === 'legacy' && health.legacy_capacity_role === 'frozen_rollback_source'
            ? 'frozen_rollback_source' : 'live',
          binding: row.binding_name,
          used: row.used_bytes,
          max: row.max_bytes,
          utilization_pct: row.utilization_pct,
          status: row.status,
          forecast_status: forecastStatus,
          ...forecast,
        }
      })
      // Card #631 PR-1 (M-1): 30-trading-night steady-state evaluation & operator alert channel.
      const {
        STEADY_STATE_PASS_STATUS_KV_KEY,
        detectSteadyStateAlerts,
        evaluateStorageSteadyState,
      } = await import('./storageSteadyState')
      const steadyStateHistory = [
        ...(capacityHistory.results ?? []).map((point) => ({
          binding_name: point.binding_name,
          observed_date: point.observed_date,
          observed_at: point.observed_at,
          used_bytes: Number(point.used_bytes),
          max_bytes: Number(point.max_bytes),
        })),
        ...currentRows.map((row) => ({
          binding_name: row.binding_name,
          observed_date: observedDate,
          observed_at: `${observedDate}T06:55:00+08:00`,
          used_bytes: Number(row.used_bytes),
          max_bytes: Number(row.max_bytes),
        })),
      ]
      const steadyState = evaluateStorageSteadyState({
        history: steadyStateHistory,
        sessions: (sessionRows.results ?? []).map((row) => String(row.session_date)),
        observedDate,
      })
      let prevPass: Record<string, boolean> = {}
      try {
        const stored = await c.env.KV?.get(STEADY_STATE_PASS_STATUS_KV_KEY, 'json') as Record<string, boolean> | null
        if (stored && typeof stored === 'object') prevPass = stored
      } catch {
        prevPass = {}
      }
      const {
        capacityRunwayWarningPrefix,
        reportStorageSteadyStateAlerts,
        summarizeStorageCapacityRunway,
      } = await import('./storageHealthSeverity')
      const steadyAlerts = detectSteadyStateAlerts(steadyState, prevPass)
      if (steadyAlerts.length) {
        await reportStorageSteadyStateAlerts(c.env, 'storage-capacity-report', observedDate, steadyAlerts)
      }
      try {
        const nextPass = Object.fromEntries(steadyState.map((r) => [r.binding_name, r.pass]))
        await c.env.KV?.put(STEADY_STATE_PASS_STATUS_KV_KEY, JSON.stringify(nextPass), { expirationTtl: 14 * 86_400 })
      } catch {
        // Non-blocking observational cache for pass->fail transition detection.
      }
      // M4: per-database days to 90%, labelled with the health check's own alert
      // decision (live domains under the alert days; frozen legacy never judged).
      // The runway rows leave the health echo so the summary carries them once;
      // the system-log warning stays with storage-health-check.
      const runway = summarizeStorageCapacityRunway(health)
      const {
        capacity_runway: _runwayRows,
        capacity_runway_alert_days: _runwayAlertDays,
        capacity_runway_alert_domains: _runwayAlertDomains,
        ...healthEcho
      } = health
      return `storage_capacity_report ${capacityRunwayWarningPrefix(runway)}observed_date=${observedDate} lineage_run_date=${lineageRunDate} runway=${JSON.stringify(runway)} steady_state=${JSON.stringify(steadyState)} health=${JSON.stringify(healthEcho)} d1=${JSON.stringify(capacities)} classes=${JSON.stringify(results ?? [])}`
    },
    'learning-retention-readiness': async () => {
      const { inspectLearningTenYearRetentionReadiness } = await import('./learningTenYearRetentionReadiness')
      const result = await inspectLearningTenYearRetentionReadiness(
        databaseForDataDomain(c.env, 'learning'),
        databaseForDataDomain(c.env, 'ops'),
        requestedRunDate() || twToday(),
      )
      return `learning_retention_readiness ${JSON.stringify(result)}`
    },
    'retention-archive-only': async () => {
      const {
        LEGACY_FINAL_ARCHIVE_CONFIRM_PHRASE,
        RETENTION_ARCHIVE_ONLY_POLICY_IDS,
        runRetentionArchiveOnly,
        summarizeRetentionArchiveOnly,
      } = await import('./retentionArchiveOnly')
      const legacyFinalArchiveQuery = c.req.query('legacy_final_archive')
      if (legacyFinalArchiveQuery != null && legacyFinalArchiveQuery !== LEGACY_FINAL_ARCHIVE_CONFIRM_PHRASE) {
        throw new Error('retention_archive_only_legacy_final_archive_confirm_mismatch')
      }
      const requestedPolicies = (c.req.query('policies') ?? '')
        .split(',')
        .map((value: string) => value.trim())
        .filter(Boolean)
      const allowed = new Set<string>(RETENTION_ARCHIVE_ONLY_POLICY_IDS)
      const unknown = requestedPolicies.filter((policy: string) => !allowed.has(policy))
      if (unknown.length) throw new Error(`retention_archive_only_unknown_policy:${unknown.join(',')}`)
      const result = await runRetentionArchiveOnly(c.env, {
        businessDate: requestedRunDate() || twToday(),
        policyIds: requestedPolicies.length ? requestedPolicies as any : undefined,
        limitPerDataset: parseBoundedPositiveInt(c.req.query('limit_per_dataset'), 100, 250),
        legacyFinalArchive: legacyFinalArchiveQuery === LEGACY_FINAL_ARCHIVE_CONFIRM_PHRASE,
      })
      if (result.status === 'error') {
        throw new Error(`retention archive only failed ${JSON.stringify(result)}`)
      }
      return summarizeRetentionArchiveOnly(result)
    },
    'retention-hot-window-drain': async () => {
      const {
        RETENTION_HOT_WINDOW_DRAIN_POLICY_IDS,
        parseRetentionHotDrainQuery,
        retentionHotDrainSettings,
        runRetentionHotWindowDrain,
        summarizeRetentionHotWindowDrain,
      } = await import('./retentionHotWindowDrain')
      // Unknown keys (a typo such as dataset=) and an empty datasets= fail closed.
      const datasetIds = parseRetentionHotDrainQuery(Object.keys(c.req.queries?.() ?? {}), c.req.query('datasets'))
      const requestedPolicies = (c.req.query('policies') ?? '')
        .split(',')
        .map((value: string) => value.trim())
        .filter(Boolean)
      const allowed = new Set<string>(RETENTION_HOT_WINDOW_DRAIN_POLICY_IDS)
      const unknown = requestedPolicies.filter((policy: string) => !allowed.has(policy))
      if (unknown.length) throw new Error(`retention_hot_drain_unknown_policy:${unknown.join(',')}`)
      const pilot = c.req.query('pilot')
      if (pilot != null && pilot !== 'one_day') throw new Error('retention_hot_drain_pilot_invalid')
      const businessDate = requestedRunDate() || twToday()
      const confirmDrain = c.req.query('confirm_drain')
      // F6 (Card #631 PR-1): new PR-1 hot-window drain jobs wait until evening-chain is closed
      // and write a deferred receipt (status='skipped', not failure) when evening-chain is still open.
      if (confirmDrain && c.req.query('ignore_evening_chain') !== '1') {
        const { drainRequestRequiresEveningChainGuard, enforceEveningChainGuardForTask } = await import('./retentionEveningChainGuard')
        if (drainRequestRequiresEveningChainGuard(requestedPolicies, datasetIds)) {
          const primaryPolicy = requestedPolicies[0] ?? 'learning_lineage_v1'
          const check = await enforceEveningChainGuardForTask(c.env, {
            policyId: primaryPolicy,
            datasetId: `hot-drain:${(datasetIds ?? requestedPolicies).join(',')}`,
            businessDate,
          })
          if (check.deferred) {
            return `retention_hot_window_drain deferred=true policy=${primaryPolicy} reason=${check.guard.reason} chain_date=${check.guard.chainBusinessDate} receipt=${check.runId}`
          }
        }
      }
      const settings = retentionHotDrainSettings(c.env)
      const result = await runRetentionHotWindowDrain(c.env, {
        businessDate,
        policyIds: requestedPolicies.length ? requestedPolicies as any : undefined,
        limitPerDataset: parseBoundedPositiveInt(c.req.query('limit_per_dataset'),
          settings.limitPerDataset.default, settings.limitPerDataset.max),
        confirmPhrase: confirmDrain,
        maxRounds: parseBoundedPositiveInt(c.req.query('max_rounds'), settings.maxRounds.default, settings.maxRounds.max),
        budgetMs: parseBoundedPositiveInt(c.req.query('budget_ms'), settings.budgetMs.default, settings.budgetMs.max),
        pilotOneDay: pilot === 'one_day',
        datasetIds,
      })
      if (result.status === 'error') throw new Error(`retention hot window drain failed ${JSON.stringify(result)}`)
      return summarizeRetentionHotWindowDrain(result)
    },
    // Manual, bounded rebuild of archived predictions chunks stamped with a later day's market risk.
    // Dry run unless execute= carries the confirm phrase; resume with cursor=<next_cursor>.
    'retention-cold-restamp-market-risk': async () => {
      const {
        RETENTION_COLD_RESTAMP_CONFIRM_PHRASE, runRetentionColdRestamp, summarizeRetentionColdRestamp,
      } = await import('./retentionColdRestamp')
      const execute = c.req.query('execute')
      if (execute != null && execute !== RETENTION_COLD_RESTAMP_CONFIRM_PHRASE)
        throw new Error('retention_cold_restamp_execute_confirm_mismatch')
      const result = await runRetentionColdRestamp(c.env, {
        execute: execute === RETENTION_COLD_RESTAMP_CONFIRM_PHRASE,
        limit: parseBoundedPositiveInt(c.req.query('limit'), 10, 25),
        cursor: c.req.query('cursor') || null,
      })
      if (result.status === 'error') throw new Error(`retention cold restamp failed ${summarizeRetentionColdRestamp(result)}`)
      return summarizeRetentionColdRestamp(result)
    },
    'us-leading': async () => {
      c.executionCtx.waitUntil((async () => {
        const { refreshUsdTwdRate } = await import('./usdTwdRate')
        const r = await refreshUsdTwdRate(c.env)
        if (r.status !== 'yahoo') console.warn('[usd-twd] refresh failed:', r.reasons.join(','))
      })().catch((e) => console.warn('[usd-twd] refresh failed:', e)))
      const creditFreePromise = (async () => {
        const { refreshCreditSpreadFree, summarizeCreditFreeResult } = await import('./creditSpreadFree')
        const r = await refreshCreditSpreadFree(c.env)
        const summary = summarizeCreditFreeResult(r)
        if (summary.oas !== 'ok' || summary.proxy !== 'ok') {
          console.warn('[credit-free] refresh:', summary.reasons.join(','))
        }
        return summary
      })().catch((e) => {
        console.warn('[credit-free] refresh failed:', e)
        return { oas: 'failed' as const, proxy: 'failed' as const, reasons: ['credit_free_unexpected_error'] }
      })
      const { fetchAndStoreUSLeading } = await import('./usLeading')
      const signal = await fetchAndStoreUSLeading(c.env)
      const { ensurePremarketEventChain } = await import('./premarketEventChain')
      await ensurePremarketEventChain(c.env, twToday())
      const creditFree = await creditFreePromise
      return signal ? { ...signal, credit_free: creditFree } : { credit_free: creditFree }
    },
    adapt: async () => {
      const { runAdaptiveUpdate } = await import('./adaptiveEngine')
      return runAdaptiveUpdate(c.env)
    },
    'linucb-reward-ledger': async () => {
      const { runLinUcbRewardLedgerRefresh } = await import('./adaptiveEngine')
      return runLinUcbRewardLedgerRefresh(c.env, requestedRunDate())
    },
    'adaptive-meta-policy-replay': () => runAdaptiveMetaPolicyReplayTask(c, requestedRunDate()),
    'linucb-multiplier-replay': () => runLinUcbMultiplierReplayTask(c, requestedRunDate()),
    verify: async () => {
      return runVerifyV2(c.env)
    },
    'sync-industries': async () => {
      const { syncFinLabIndustryProjection } = await import('./finlabTaxonomy')
      return syncFinLabIndustryProjection(c.env)
    },
    'taxonomy-owner-audit': async () => {
      const { auditFinLabTaxonomyOwner } = await import('./finlabTaxonomy')
      return auditFinLabTaxonomyOwner(c.env)
    },
    'factor-ic': async () => {
      const { calcFactorIC } = await import('./marketScreener')
      return calcFactorIC(c.env)
    },
    pipeline: () => deps.runMLAndRiskV2(requestedRunDate()),
    'weekly-readiness': () => runCadenceReadiness(c.env, 'weekly', requestedRunDate()),
    'monthly-readiness': () => runCadenceReadiness(c.env, 'monthly', requestedRunDate()),
    'weekly-cleanup': async () => {
      const { runWeeklyCleanupClosure } = await import('./durableSchedulerTask')
      return runWeeklyCleanupClosure(c.env, deps.runWeeklyModelRegistryCheck)
    },
    'sector-leaders': async () => {
      const { computeSectorLeaders } = await import('./sectorCorrelation')
      const r = await computeSectorLeaders(c.env)
      return `sectors=${r.sectorCount} leaders=${r.leaderCount}`
    },
    'neural-ucb-shadow': () => runNeuralShadowTask(c, 'NeuralUCB', requestedRunDate()),
    'neural-ts-shadow': () => runNeuralShadowTask(c, 'NeuralTS', requestedRunDate()),
    'neucb-shadow': () => runNeuralShadowTask(c, 'NeuCB', requestedRunDate()),
  }
  for (const taskName of D1_HEAVY_MAINTENANCE_TASKS) {
    const handler = tasks[taskName]
    if (!handler) continue
    tasks[taskName] = async () => {
      const lease = { taskName, leaseGroup: 'd1_heavy_maintenance', leaseSeconds: 300, run: handler }
      // The wait fits the 60s weekly-cleanup deadline; audit-json's own trigger never asks its drain to yield.
      const result = taskName === 'audit-json-retention'
        ? await runWithMaintenanceLease(databaseForDataDomain(c.env, 'ops'), lease)
        : await runWithMaintenanceLeaseYielding(databaseForDataDomain(c.env, 'ops'), lease, MAINTENANCE_LEASE_YIELD_WAIT_MS)
      // This job is the only daily cold-archive writer. A busy tick closes as skipped (not a 5xx
      // that makes Scheduler redispatch into the same busy lease); the next tick retries, and the
      // window's final tick fails when its business date archived nothing.
      if (taskName === 'retention-archive-only' && isMaintenanceLeaseBusy(result)) {
        const { retentionArchiveDayStarved } = await import('./retentionArchiveDailyGuarantee')
        if (await retentionArchiveDayStarved(databaseForDataDomain(c.env, 'ops'), schedulerContext.schedulerTicketId)) {
          throw new Error(`retention_archive_only_no_success_for_business_date:${result.reason}`)
        }
      }
      return summarizeMaintenanceLeaseResult(result)
    }
  }
  return tasks
}
