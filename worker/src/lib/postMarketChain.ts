import { inspectL4DistributionClosure } from './l4DistributionClosure'
import { readArchivedEnsembleStockDates } from './retentionPredictionsReader'
import { inspectPostPipelineActionAuthority } from './postPipelineActionAuthority'
import { readL1NoNewEntriesDay } from './l1NoNewEntriesDay'
import type { Bindings } from '../types'
import { databaseForDataDomain } from './dataDomainRegistry'
import { runAdaptiveUpdate } from './adaptiveEngine'
import { expectedVerifyProducerRunId, runModelIcRollingRefresh, runPaperActivePostmarketPromotion, runVerifyV2 } from './controllerWorkflows'
import { ensureMetaLearningResearchRegistry } from './metaLearningResearchTrack'
import { runNeuralMetaShadow } from './metaLearningShadowRunner'
import { hydrateMatureMetaShadowDecisionRewards } from './metaLearningShadowDecisions'
import { listLinUcbRewardSourceRowsAcrossDomains } from './metaLearningRewardLedger'
import { clearOpenPositionIntradayPriceCache } from './paperIntradayPriceCache'
import { classifySchedulerSummary, logSchedulerResult, type SchedulerRunStatus } from './schedulerRunLogger'
import {
  DAILY_REPORT_RETIRED_DESIGN_DISABLED,
  LINUCB_RETIRED_DESIGN_DISABLED,
  META_LEARNING_RETIRED_DESIGN_DISABLED,
  OBSIDIAN_RETIRED_DESIGN_DISABLED,
  R33_AUTO_PROMOTION_DESIGN_DISABLED,
  R33_MONTHLY_PROMOTION_DESIGN_DISABLED,
} from './designDisabledSteps'
import { recordWorkerTaskComputeProfile } from './computeProfileEvents'
import { runAllocatorEvFeatureSnapshotBackfill } from './controllerResearchWorkflows'
import {
  evidenceOnlySnapshotNotApplicable,
  inspectAllocatorSnapshotClosure,
  recordAllocatorEvLifecycle,
  FUSION_REPLAY_RETIRED_REASON,
  fusionReplayRetiredUnderNewL4,
} from './allocatorEvDailyLifecycle'
import {
  claimPipelineStage,
  enqueuePipelineStageAuthorized,
  markPipelineStageFenced,
  setPipelineStageCursorFenced,
} from './pipelineStageLease'
import {
  REBASE_STALE_V1_MAX_DATES,
  REBASE_STALE_V2_MAX_DATES_PER_HORIZON,
  loadPendingRebaseRepairLedgers,
  markCompletedRebaseRepairLedgers,
  materializePriceHorizonLabels,
  materializeStrategyMultiHorizonPriceLabels,
} from './priceHorizonProjection'
import { materializeStrategyMultiHorizonOutcomes } from './strategyMultiHorizonOutcomes'
import {
  backfillMissingStrategyEvidenceMetricSnapshots,
  materializeStrategyEvidenceMetrics,
} from './strategyEvidenceMetrics'
import { refreshStrategyEvidenceOwnerCalibration } from './strategyEvidenceOwnerCalibration'
import { assertAutomaticPromotionAllowed } from './shadowPromotionGovernance'
import { resolveEveningChainRunAuthority } from './eveningChainRunAuthority'
import { POST_VERIFY_RETRY_SAFE_TASKS, createPostVerifyTaskCheckpoints, postVerifyControllerResponse, type PostVerifyTaskResult } from './postVerifyTaskCheckpoint'
import { capturePostVerifyLabelEvidence, verifyPostVerifyLabelEvidence, verifyPostVerifyLabelEvidencePointer } from './postVerifyLabelEvidence'
import { capturePostVerifyMetricEvidence, verifyPostVerifyMetricEvidence } from './postVerifyMetricEvidence'
import { enablePostVerifyAdaptiveEvidence, capturePostVerifyAdaptiveEvidence, verifyPostVerifyAdaptiveEvidence } from './postVerifyAdaptiveEvidence'
import { capturePostVerifyOwnerEvidence, verifyPostVerifyOwnerEvidence } from './postVerifyOwnerEvidence'
import { capturePostVerifyControllerEvidence, verifyPostVerifyControllerEvidence } from './postVerifyControllerEvidence'
import { getTradingConfig } from './tradingConfig'
import type { P7PrecomputeResult } from './riskChecks/p7Streak'
import {
  P7_PRECOMPUTE_TIMEOUT_MS,
  POST_VERIFY_QUEUE_WALL_BUDGET_MS,
  runPacedP7CachePrecompute,
} from './p7PrecomputePacing'
import {
  SIGNAL_STRENGTH_BUCKETS_TIMEOUT_MS,
  runSignalStrengthBucketsRefresh,
} from './signalStrengthBuckets'

export type ChainContext = {
  runDate?: string
  upstreamRunId?: string
  stageLeaseOwner?: string
  recoveryAttempt?: number
  runScope?: 'live_canonical' | 'historical_replay' | 'derived'
  assertStageLease?: (boundary?: string) => Promise<void>
}

async function assertChainStageAuthority(ctx: ChainContext, boundary: string): Promise<void> {
  if (ctx.assertStageLease) await ctx.assertStageLease(boundary)
}

export function resolveChainAttemptId(ctx: ChainContext): string | undefined {
  if (!ctx.upstreamRunId && ctx.recoveryAttempt == null) return undefined
  const owner = ctx.upstreamRunId || ctx.runDate || 'post-market-callback'
  const attempt = Math.max(0, Math.floor(Number(ctx.recoveryAttempt ?? 0)))
  return `${owner}:attempt-${attempt}`
}

type ChainedTask = {
  task: string
  summary: string
  status: SchedulerRunStatus
  critical?: boolean
  /** Shown in the chain summary in place of `skipped` for a step that is off by design. */
  designDisabled?: true
}

const TASK_OBSERVABILITY_TIMEOUT_MS = 5_000
const TASK_EXECUTION_TIMEOUT_MS = 25_000
const META_SHADOW_POLICY_TIMEOUT_MS = 180_000

function twDateToday(): string {
  return new Date(Date.now() + 8 * 3600_000).toISOString().slice(0, 10)
}

function normalizeSummary(value: unknown): string {
  if (typeof value === 'string') return value
  try {
    return JSON.stringify(value)
  } catch {
    return String(value)
  }
}

async function withObservabilityTimeout<T>(label: string, promise: Promise<T>): Promise<T> {
  let timer: ReturnType<typeof setTimeout> | undefined
  try {
    return await Promise.race([
      promise,
      new Promise<T>((_, reject) => {
        timer = setTimeout(
          () => reject(new Error(`${label} timed out after ${TASK_OBSERVABILITY_TIMEOUT_MS}ms`)),
          TASK_OBSERVABILITY_TIMEOUT_MS,
        )
      }),
    ])
  } finally {
    if (timer) clearTimeout(timer)
  }
}

async function withTaskExecutionTimeout<T>(label: string, promise: Promise<T>, timeoutMs: number): Promise<T> {
  let timer: ReturnType<typeof setTimeout> | undefined
  try {
    return await Promise.race([
      promise,
      new Promise<T>((_, reject) => {
        timer = setTimeout(
          () => reject(new Error(`${label} timed out after ${timeoutMs}ms`)),
          timeoutMs,
        )
      }),
    ])
  } finally {
    if (timer) clearTimeout(timer)
  }
}

async function emitChainedTaskObservability(
  env: Bindings,
  ctx: ChainContext,
  task: string,
  status: SchedulerRunStatus,
  summary: string,
  durationMs: number,
  error?: string,
  options: { supersedePrevious?: boolean } = {},
): Promise<void> {
  await assertChainStageAuthority(ctx, `${task}:observability`)
  const results = await Promise.allSettled([
    withObservabilityTimeout(`${task} scheduler log`, logSchedulerResult(env.KV, task, {
      status,
      summary,
      duration_ms: durationMs,
      error,
      run_id: ctx.upstreamRunId,
      attempt_id: resolveChainAttemptId(ctx),
      run_date: ctx.runDate,
      run_scope: ctx.runScope,
      supersedePrevious: options.supersedePrevious,
    }, env)),
    withObservabilityTimeout(`${task} compute profile`, recordWorkerTaskComputeProfile(env, {
      task,
      status,
      durationMs,
      runDate: ctx.runDate,
      runId: ctx.upstreamRunId,
      chain: 'post_market_callback',
    })),
  ])
  for (const result of results) {
    if (result.status === 'rejected') {
      console.warn(`[postMarketChain] ${task} observability write failed:`, result.reason)
    }
  }
}

export async function logChainedTask(
  env: Bindings,
  ctx: ChainContext,
  task: string,
  fn: () => Promise<unknown>,
  options: { critical?: boolean; timeoutMs?: number } = {},
): Promise<ChainedTask> {
  const t0 = Date.now()
  const critical = options.critical !== false
  try {
    await assertChainStageAuthority(ctx, `${task}:before_task`)
    const rawSummary = options.timeoutMs
      ? await withTaskExecutionTimeout(task, fn(), options.timeoutMs)
      : await fn()
    await assertChainStageAuthority(ctx, `${task}:after_task`)
    const summary = normalizeSummary(rawSummary)
    const status = classifySchedulerSummary(summary)
    const durationMs = Date.now() - t0
    await emitChainedTaskObservability(env, ctx, task, status, summary, durationMs)
    return { task, summary, status, critical }
  } catch (e: any) {
    await assertChainStageAuthority(ctx, `${task}:error_observability`)
    const summary = e?.message ?? `${task} failed`
    const durationMs = Date.now() - t0
    await emitChainedTaskObservability(env, ctx, task, 'error', summary, durationMs, String(e))
    return { task, summary, status: 'error', critical }
  }
}

const RETIRED_DESIGN_DISABLED_TOKEN = {
  design_disabled_r33_auto_promotion: R33_AUTO_PROMOTION_DESIGN_DISABLED,
  linucb_retired: LINUCB_RETIRED_DESIGN_DISABLED,
  obsidian_retired: OBSIDIAN_RETIRED_DESIGN_DISABLED,
  daily_report_retired: DAILY_REPORT_RETIRED_DESIGN_DISABLED,
  meta_learning_retired: META_LEARNING_RETIRED_DESIGN_DISABLED,
} as const

async function logSkippedHistoricalTask(env: Bindings, ctx: ChainContext, task: string,
  designDisabled: false | 'r33_monthly_promotion' | keyof typeof RETIRED_DESIGN_DISABLED_TOKEN = false): Promise<ChainedTask> {
  await assertChainStageAuthority(ctx, `${task}:before_skipped_log`)
  // Same skip either way; a design-disabled step must not match the live-canonical attention summary.
  const summary = designDisabled === 'r33_monthly_promotion'
    ? `${R33_MONTHLY_PROMOTION_DESIGN_DISABLED}; ${task} does not run in the post-close chain`
      + ` (no serving pointer write); run_date=${ctx.runDate ?? 'unknown'} run_scope=${ctx.runScope ?? 'unknown'}`
    : designDisabled
    ? `${RETIRED_DESIGN_DISABLED_TOKEN[designDisabled]}; ${task} does not run in the post-close chain`
      + `; run_date=${ctx.runDate ?? 'unknown'} run_scope=${ctx.runScope ?? 'unknown'}`
    : `skipped non-production-authoritative callback run_date=${ctx.runDate ?? 'unknown'}; ${task} is live-canonical only`
  await logSchedulerResult(env.KV, task, {
    status: 'skipped',
    summary,
    duration_ms: 0,
    run_id: ctx.upstreamRunId,
    attempt_id: resolveChainAttemptId(ctx),
    run_date: ctx.runDate,
    run_scope: ctx.runScope,
  }, env)
  return designDisabled ? { task, summary, status: 'skipped', designDisabled: true } : { task, summary, status: 'skipped' }
}

export async function runMetaLearningShadowClosure(env: Bindings, ctx: ChainContext): Promise<string> {
  const runDate = ctx.runDate ?? new Date(Date.now() + 8 * 3600_000).toISOString().slice(0, 10)
  const registry = await ensureMetaLearningResearchRegistry(env.KV)
  const hydration = await hydrateMatureMetaShadowDecisionRewards(databaseForDataDomain(env, 'learning'), {
    endDate: runDate,
    limit: 50000,
    coldEnv: env,
  })
  const predictionDb = databaseForDataDomain(env, 'learning')
  const recommendationDb = databaseForDataDomain(env, 'core')
  const sourceRows = await listLinUcbRewardSourceRowsAcrossDomains(predictionDb, recommendationDb, {
    endDate: runDate,
    limit: 5000,
    coldEnv: env,
  })
  const decisionRows = await listLinUcbRewardSourceRowsAcrossDomains(predictionDb, recommendationDb, {
    startDate: runDate,
    endDate: runDate,
    limit: 5000,
    requireOutcome: false,
    coldEnv: env,
  })
  if (decisionRows.length === 0) {
    return [
      `reward_hydrated=${hydration.hydrated_decisions}`,
      `reward_unseekable_pending=${hydration.unseekable_pending_decisions}`,
      `reward_cold_unavailable=${hydration.cold_unavailable_decisions}`,
      'decision_contexts=0',
      `registry_created=${registry.created.length}`,
      `registry_total=${registry.total}`,
      'neural_ucb=not_run_no_current_decision_context',
      'neural_ts=not_run_no_current_decision_context',
      'neucb=not_run_no_current_decision_context',
    ].join(' ')
  }

  const [neuralUcb, neuralTs, neuCb] = await Promise.all([
    runNeuralMetaShadow(env, {
      policyId: 'NeuralUCB',
      endDate: ctx.runDate,
      dryRun: false,
      timeoutMs: META_SHADOW_POLICY_TIMEOUT_MS,
      sourceRows,
      decisionRows,
    }),
    runNeuralMetaShadow(env, {
      policyId: 'NeuralTS',
      endDate: ctx.runDate,
      dryRun: false,
      timeoutMs: META_SHADOW_POLICY_TIMEOUT_MS,
      sourceRows,
      decisionRows,
    }),
    runNeuralMetaShadow(env, {
      policyId: 'NeuCB',
      endDate: ctx.runDate,
      dryRun: false,
      timeoutMs: META_SHADOW_POLICY_TIMEOUT_MS,
      sourceRows,
      decisionRows,
    }),
  ])
  return [
    `reward_hydrated=${hydration.hydrated_decisions}`,
    `reward_unseekable_pending=${hydration.unseekable_pending_decisions}`,
    `reward_cold_unavailable=${hydration.cold_unavailable_decisions}`,
    `decision_contexts=${decisionRows.length}`,
    `registry_created=${registry.created.length}`,
    `registry_total=${registry.total}`,
    `neural_ucb=${normalizeSummary(neuralUcb)}`,
    `neural_ts=${normalizeSummary(neuralTs)}`,
    `neucb=${normalizeSummary(neuCb)}`,
  ].join(' ')
}

async function enqueueMetaLearningShadowClosureTask(
  env: Bindings,
  ctx: ChainContext,
  productionEligible: boolean,
): Promise<string> {
  const runDate = ctx.runDate ?? new Date(Date.now() + 8 * 3600_000).toISOString().slice(0, 10)
  const runId = ctx.upstreamRunId || `meta-learning-shadow-${runDate}-${Date.now()}`
  await assertChainStageAuthority(ctx, 'meta-learning-shadow:before_queue')
  await env.UPDATE_QUEUE.send({
    type: 'meta_learning_shadow_closure',
    cursor: 0,
    triggerTime: runDate,
    runId,
    force: productionEligible,
    productionAuthorityIntent: productionEligible,
  })
  return `triggered meta-learning-shadow queue run_date=${runDate} run_id=${runId}`
}

async function enqueueGaOptimizerShadowClosureTask(
  env: Bindings,
  ctx: ChainContext,
  productionEligible: boolean,
): Promise<string> {
  const runDate = ctx.runDate ?? new Date(Date.now() + 8 * 3600_000).toISOString().slice(0, 10)
  const canonicalRunId = ctx.upstreamRunId || `evening-chain-${runDate}-${Date.now()}`
  const runId = canonicalRunId
  await assertChainStageAuthority(ctx, 'ga-optimizer-shadow:before_queue')
  await env.UPDATE_QUEUE.send({
    type: 'ga_optimizer_shadow_closure',
    cursor: 0,
    triggerTime: runDate,
    runId,
    force: productionEligible,
    productionAuthorityIntent: productionEligible,
  })
  return `triggered GA frozen shadow queue run_date=${runDate} run_id=${runId} production_effect=false`
}

async function enqueueStrategyLearningClosureTask(
  env: Bindings,
  ctx: ChainContext,
  productionEligible: boolean,
): Promise<string> {
  const runDate = ctx.runDate ?? new Date(Date.now() + 8 * 3600_000).toISOString().slice(0, 10)
  const runId = ctx.upstreamRunId || `strategy-learning-${runDate}-${Date.now()}`
  await assertChainStageAuthority(ctx, 'strategy-learning:before_queue')
  await env.UPDATE_QUEUE.send({
    type: 'strategy_learning_materialize',
    cursor: 0,
    cursorKey: '',
    triggerTime: runDate,
    runId,
    force: productionEligible,
  })
  return `triggered strategy-learning queue run_date=${runDate} run_id=${runId}`
}

/**
 * Closes the allocator EV lifecycle of a post-verify business date. Under the new L4 no S12 fusion replay
 * exists, so the date goes straight to replay_complete. The chain stage keeps its persisted task key
 * 's12-replay-backfill' (scheduler run log, post-verify owner evidence and chain catalogs read it).
 */
export async function closeAllocatorEvLifecycleTask(env: Bindings, ctx: ChainContext): Promise<string> {
  const retired = await fusionReplayRetiredUnderNewL4(env.KV)
  const runDate = ctx.runDate ?? new Date(Date.now() + 8 * 3600_000).toISOString().slice(0, 10)
  const canonicalRunId = String(ctx.upstreamRunId ?? '').trim()
  const leaseOwner = String(ctx.stageLeaseOwner ?? '').trim()
  if (retired && (!canonicalRunId || !leaseOwner)) return `skipped ${FUSION_REPLAY_RETIRED_REASON}`
  if (!canonicalRunId || !leaseOwner) throw new Error('post_verify_stage_authority_missing')
  // Without the new L4 (rollback) there is still no replay owner: S12 replay was removed on 2026-12-02,
  // so both paths close the lifecycle here instead of leaving the date at verify_triggered.
  const reason = retired ? FUSION_REPLAY_RETIRED_REASON : 'retired_fusion_maturity_backfill_s12_replay_removed'
  // PV1105: no replay will ever mature this date, so close its lifecycle here; left at verify_triggered
  // the allocator watchdog re-queued post-verify every tick (staleVerifyTrigger never cleared).
  // A failed write (D1 overload) must not fail this critical task: the allocator watchdog closes a
  // successful post-verify's lifecycle later. Only a lost stage fence stops the chain.
  const closed = await recordAllocatorEvLifecycle(databaseForDataDomain(env, 'learning'), {
    businessDate: runDate,
    state: 'replay_complete',
    replayMaturityAsOfDate: runDate,
    upstreamRunId: canonicalRunId,
    stageAuthority: { businessDate: runDate, stage: 'post_verify_chain', canonicalRunId, leaseOwner },
  }, databaseForDataDomain(env, 'ops')).catch((error) => {
    console.warn(`[postVerify] allocator EV lifecycle close deferred date=${runDate}:`, error)
    return null
  })
  if (closed === false) throw new Error(`stale_post_verify_lifecycle:${runDate}:${canonicalRunId}`)
  return `skipped ${reason} lifecycle=${closed ? 'replay_complete' : 'deferred'}`
}
async function logChainSummary(
  env: Bindings,
  ctx: ChainContext,
  task: string,
  startedAt: number,
  results: ChainedTask[],
): Promise<void> {
  await assertChainStageAuthority(ctx, `${task}:before_summary`)
  const hasError = results.some((row) => row.critical !== false && row.status === 'error')
  const waitingForQueuedStrategyLearning = task === 'post-verify-chain'
    && results.some((row) => row.task === 'strategy-learning' && row.status === 'triggered')
  const summary = results.map((row) => `${row.task}:${row.designDisabled ? 'disabled_by_design' : row.status}`).join(' ')
  const status = hasError ? 'error' : waitingForQueuedStrategyLearning ? 'running' : 'success'
  await logSchedulerResult(env.KV, task, {
    status,
    summary: waitingForQueuedStrategyLearning
      ? `waiting for queued strategy-learning: ${summary || 'success'}`
      : summary || 'success',
    duration_ms: Date.now() - startedAt,
    run_id: ctx.upstreamRunId,
    attempt_id: resolveChainAttemptId(ctx),
    run_date: ctx.runDate,
    run_scope: ctx.runScope,
  }, env)
}

async function recordPostPipelineLifecycle(
  env: Bindings,
  ctx: ChainContext,
  input: Parameters<typeof recordAllocatorEvLifecycle>[1],
): Promise<void> {
  await assertChainStageAuthority(ctx, `allocator-lifecycle:${input.state}:before_write`)
  const canonicalRunId = String(ctx.upstreamRunId ?? '').trim()
  const leaseOwner = String(ctx.stageLeaseOwner ?? '').trim()
  if (!canonicalRunId || !leaseOwner) {
    throw new Error('post_pipeline_stage_authority_missing')
  }
  const recorded = await recordAllocatorEvLifecycle(databaseForDataDomain(env, 'learning'), {
    ...input,
    upstreamRunId: canonicalRunId,
    stageAuthority: {
      stage: 'post_pipeline_chain',
      canonicalRunId,
      leaseOwner,
    },
  }, databaseForDataDomain(env, 'ops'))
  await assertChainStageAuthority(ctx, `allocator-lifecycle:${input.state}:after_write`)
  if (!recorded) {
    throw new Error(`post_pipeline_stage_authority_lost:${input.businessDate}:${canonicalRunId}`)
  }
}

export async function runPostPipelineCallbackChain(
  env: Bindings,
  ctx: ChainContext,
): Promise<'waiting' | 'success' | 'error'> {
  const startedAt = Date.now()
  const results: ChainedTask[] = []

  await assertChainStageAuthority(ctx, 'post-pipeline:entry')
  if (ctx.runDate) {
    await env.KV.delete(`lock:ml-predict:${ctx.runDate}`).catch(() => {})
  }

  if (!ctx.runDate) {
    results.push({
      task: 'allocator-ev-feature-snapshot-backfill',
      summary: 'pipeline callback missing run date',
      status: 'error',
      critical: true,
    })
    await logChainSummary(env, ctx, 'post-pipeline-chain', startedAt, results)
    return 'error'
  }
  // IPO collection is retired; immutable research history remains available.
  await assertChainStageAuthority(ctx, 'post-pipeline:before_snapshot_inspection')
  const distributionConfig=await env.KV.get('trading:config','json') as {l4Distribution?:unknown}|null
  const newDistribution=distributionConfig?.l4Distribution != null
  let snapshotClosure = newDistribution ? await inspectL4DistributionClosure(env,ctx.runDate) : await inspectAllocatorSnapshotClosure(databaseForDataDomain(env, 'learning'), ctx.runDate, {
    // This stage owns the explicit PIT backfill. Reconstruction may close the
    // operational evidence chain, while Fusion promotion remains native-only.
    learningDb: databaseForDataDomain(env, 'learning'),
    opsDb: databaseForDataDomain(env, 'ops'),
    coreDb: databaseForDataDomain(env, 'core'),
    marketDb: databaseForDataDomain(env, 'market'),
    allowPointInTimeReconstruction: true,
    kv: env.KV,
  })
  // board#519 A: an explicit empty-L1 session has no plan and no recommendation rows by design; it skips the
  // plan closure and action authority (nothing to act on) and still runs verify for earlier predictions.
  const noEntryDay = newDistribution && !snapshotClosure.ready && snapshotClosure.recommendationRows === 0
    ? await readL1NoNewEntriesDay(env, ctx.runDate) : null
  if (newDistribution && !snapshotClosure.ready && !noEntryDay) throw new Error('l4_distribution_original_plan_closure_incomplete')
  await assertChainStageAuthority(ctx, 'post-pipeline:after_snapshot_inspection')
  const actionAuthority = noEntryDay
    ? { pointerRows: 0, validServingRows: 0, recommendationRows: 0, actionableRows: 0 }
    : await inspectPostPipelineActionAuthority(env, ctx.runDate)
  if (actionAuthority.pointerRows !== actionAuthority.validServingRows) {
    throw new Error(
      `active8_serving_pointer_integrity_invalid:pointer=${actionAuthority.pointerRows}:valid=${actionAuthority.validServingRows}`,
    )
  }
  const snapshotUnavailableInEvidenceOnlyMode = noEntryDay !== null || evidenceOnlySnapshotNotApplicable(
    snapshotClosure,
    actionAuthority,
  )
  if (actionAuthority.pointerRows === 0 && actionAuthority.actionableRows > 0) {
    throw new Error(`active8_evidence_only_action_leak:rows=${actionAuthority.actionableRows}`)
  }
  results.push({
    task: 'active8-action-authority',
    summary: noEntryDay
      ? `not applicable: entry_decision=no_new_entries l1_empty_reason=${noEntryDay.l1_empty_reason} recommendations=0 actionable=0 production_effect=0`
      : `pointer=${actionAuthority.pointerRows} valid=${actionAuthority.validServingRows} recommendations=${actionAuthority.recommendationRows} actionable=${actionAuthority.actionableRows} production_effect=${actionAuthority.pointerRows === 1 ? 1 : 0}`,
    status: 'success',
    critical: true,
  })
  await recordPostPipelineLifecycle(env, ctx, {
    businessDate: ctx.runDate,
    state: 'lineage_ready',
    nativeLineageRows: snapshotClosure.nativeLineageRows,
    upstreamRunId: ctx.upstreamRunId,
    incrementAttempt: true,
  })
  const snapshotAttempt = Math.max(0, Number(ctx.recoveryAttempt ?? 0))
  if (!snapshotClosure.ready && !snapshotUnavailableInEvidenceOnlyMode && snapshotAttempt >= 3) {
    const error = `allocator snapshot retry budget exhausted attempt=${snapshotAttempt} `
      + `native=${snapshotClosure.runNativeLineageRows} reconstructed=${snapshotClosure.reconstructedLineageRows} `
      + `rejected=${snapshotClosure.rejectedLineageRows} expected=${snapshotClosure.expectedRows} `
      + `published=${snapshotClosure.publishedRows} actual=${snapshotClosure.actualRows}`
    results.push({
      task: 'allocator-ev-feature-snapshot-backfill',
      summary: error,
      status: 'error',
      critical: true,
    })
    await recordPostPipelineLifecycle(env, ctx, {
      businessDate: ctx.runDate,
      state: 'error',
      nativeLineageRows: snapshotClosure.nativeLineageRows,
      snapshotRunId: snapshotClosure.snapshotRunId,
      snapshotRows: snapshotClosure.actualRows,
      upstreamRunId: ctx.upstreamRunId,
      lastError: error,
    })
    await logChainSummary(env, ctx, 'post-pipeline-chain', startedAt, results)
    return 'error'
  }
  let snapshotTask: ChainedTask
  if (snapshotUnavailableInEvidenceOnlyMode) {
    const summary = noEntryDay
      ? `not applicable: L1 empty pool entry_decision=no_new_entries date=${ctx.runDate} l1_empty_reason=${noEntryDay.l1_empty_reason} screener_run_id=${noEntryDay.screener_run_id} l4_plan=none`
      : `not applicable: Active8 evidence-only authority attested date=${ctx.runDate} recommendations=${actionAuthority.recommendationRows} actionable=0 production_effect=0`
    await emitChainedTaskObservability(
      env,
      ctx,
      'allocator-ev-feature-snapshot-backfill',
      'skipped',
      summary,
      0,
      undefined,
      { supersedePrevious: true },
    )
    snapshotTask = {
      task: 'allocator-ev-feature-snapshot-backfill',
      summary,
      status: 'skipped',
      critical: false,
    }
  } else {
    snapshotTask = await logChainedTask(
      env,
      ctx,
      'allocator-ev-feature-snapshot-backfill',
      () => snapshotClosure.ready
        ? Promise.resolve(`allocator snapshot already ready date=${ctx.runDate} rows=${snapshotClosure.actualRows}`)
        : runAllocatorEvFeatureSnapshotBackfill(env, {
          startDate: ctx.runDate!,
          endDate: ctx.runDate!,
          dryRun: false,
          candidateLimit: 1000,
          l4MinSamples: 500,
          l4MinDates: 20,
          runId: ctx.upstreamRunId,
        }),
      { timeoutMs: 330_000 },
    )
  }
  results.push(snapshotTask)
  const snapshotPending = snapshotTask.status !== 'error'
    && /\bstatus=(?:spawned|pending)\b/i.test(snapshotTask.summary)
  if (snapshotPending) {
    await recordPostPipelineLifecycle(env, ctx, {
      businessDate: ctx.runDate,
      state: 'lineage_ready',
      nativeLineageRows: snapshotClosure.nativeLineageRows,
      upstreamRunId: ctx.upstreamRunId,
    })
    await logChainSummary(env, ctx, 'post-pipeline-chain', startedAt, results)
    return 'waiting'
  }
  if (!snapshotUnavailableInEvidenceOnlyMode) {
    await assertChainStageAuthority(ctx, 'post-pipeline:before_snapshot_readback')
    snapshotClosure = newDistribution ? await inspectL4DistributionClosure(env,ctx.runDate) : await inspectAllocatorSnapshotClosure(databaseForDataDomain(env, 'learning'), ctx.runDate, {
      allowPointInTimeReconstruction: true,
      learningDb: databaseForDataDomain(env, 'learning'),
      opsDb: databaseForDataDomain(env, 'ops'),
      coreDb: databaseForDataDomain(env, 'core'),
      marketDb: databaseForDataDomain(env, 'market'),
      kv: env.KV,
    })
    await assertChainStageAuthority(ctx, 'post-pipeline:after_snapshot_readback')
  }
  if (snapshotTask.status === 'error' || (!snapshotUnavailableInEvidenceOnlyMode && !snapshotClosure.ready)) {
    const error = snapshotTask.status === 'error'
      ? snapshotTask.summary
      : `snapshot readback incomplete native=${snapshotClosure.runNativeLineageRows} `
        + `reconstructed=${snapshotClosure.reconstructedLineageRows} rejected=${snapshotClosure.rejectedLineageRows} `
        + `expected=${snapshotClosure.expectedRows} published=${snapshotClosure.publishedRows} actual=${snapshotClosure.actualRows}`
    await recordPostPipelineLifecycle(env, ctx, {
      businessDate: ctx.runDate,
      state: 'error',
      nativeLineageRows: snapshotClosure.nativeLineageRows,
      snapshotRunId: snapshotClosure.snapshotRunId,
      snapshotRows: snapshotClosure.actualRows,
      upstreamRunId: ctx.upstreamRunId,
      lastError: error,
    })
    const attempt = snapshotAttempt
    const retryScheduled = attempt < 3
    if (attempt < 3) {
      await assertChainStageAuthority(ctx, 'allocator-snapshot-recovery:before_queue')
      await (env.UPDATE_QUEUE as any).send({
        type: 'allocator_ev_lifecycle_recovery',
        cursor: 0,
        triggerTime: ctx.runDate,
        runId: ctx.upstreamRunId,
        attempt: attempt + 1,
      }, { delaySeconds: Math.min(900, 60 * (2 ** attempt)) })
    }
    await logChainSummary(env, ctx, 'post-pipeline-chain', startedAt, results)
    return retryScheduled ? 'waiting' : 'error'
  }
  if (!snapshotUnavailableInEvidenceOnlyMode) {
    await recordPostPipelineLifecycle(env, ctx, {
      businessDate: ctx.runDate,
      state: 'snapshot_ready',
      nativeLineageRows: snapshotClosure.nativeLineageRows,
      snapshotRunId: snapshotClosure.snapshotRunId,
      snapshotRows: snapshotClosure.actualRows,
      upstreamRunId: ctx.upstreamRunId,
    })
  }
  results.push(await logChainedTask(env, ctx, 'pit-residual-funnel-enrichment', async () => {
    const { enrichPitResidualFunnelForChain } = await import('./pitResidualFunnelEnrichment')
    return enrichPitResidualFunnelForChain(env, {
      businessDate: ctx.runDate!,
      pipelineCanonicalRunId: String(ctx.upstreamRunId ?? ''),
    })
  }, { critical: false, timeoutMs: TASK_EXECUTION_TIMEOUT_MS }))
  results.push(await logChainedTask(env, ctx, 'pit-residual-funnel-recovery', async () => {
    const { recoverMissingPitResidualFunnels, settleStalePitResidualWaits } = await import('./pitResidualFunnelEnrichment')
    const window = { throughDate: ctx.runDate!, excludeBusinessDate: ctx.runDate! }
    let result: Awaited<ReturnType<typeof recoverMissingPitResidualFunnels>> | null = null
    let recoveryError: unknown = null
    try {
      // Evidence-only backfill batch; three dates drain a missed-day backlog.
      result = await recoverMissingPitResidualFunnels(env, { ...window, maxDates: 3 })
    } catch (error) {
      recoveryError = error
    }
    // Earlier 14:20 waits end as success or error even when recovery itself fails.
    const settled = await settleStalePitResidualWaits(env, { ...window, recovery: result })
      .catch((error) => `stale_waiting_settlement_error:${error instanceof Error ? error.message : String(error)}`)
    if (recoveryError || !result) {
      const message = recoveryError instanceof Error ? recoveryError.message : String(recoveryError)
      throw new Error(`${message} ${settled}`)
    }
    return `${result.summary} ${settled}`
  }, { critical: false, timeoutMs: TASK_EXECUTION_TIMEOUT_MS }))
  const snapshotEvidenceKey = noEntryDay
    ? 'l1-no-new-entries-v1'
    : snapshotUnavailableInEvidenceOnlyMode
    ? 'active8-evidence-only-authority-v1'
    : String(snapshotClosure.snapshotRunId ?? '')
  const pipelineRunId = String(ctx.upstreamRunId ?? '').trim()
  const pipelineLeaseOwner = String(ctx.stageLeaseOwner ?? '').trim()
  await assertChainStageAuthority(ctx, 'verify-v2:before_stage_enqueue')
  const verifyStage = await enqueuePipelineStageAuthorized(databaseForDataDomain(env, 'ops'), {
    businessDate: ctx.runDate,
    stage: 'verify_v2',
    runId: pipelineRunId,
    authority: {
      stage: 'post_pipeline_chain',
      canonicalRunId: pipelineRunId,
      status: 'running',
      leaseOwner: pipelineLeaseOwner,
    },
  })
  if (verifyStage.row.canonical_run_id !== pipelineRunId) {
    throw new Error(
      `verify_stage_owner_conflict:incoming=${pipelineRunId}:canonical=${verifyStage.row.canonical_run_id}`,
    )
  }
  let verifyTask: ChainedTask
  if (!verifyStage.shouldEnqueue) {
    verifyTask = {
      task: 'verify-v2',
      status: verifyStage.row.status === 'success' ? 'success' : 'triggered',
      critical: true,
      summary: `verify stage already status=${verifyStage.row.status} run_id=${verifyStage.row.canonical_run_id}`,
    }
  } else {
    const verifyLeaseOwner = `${pipelineRunId}:verify:${crypto.randomUUID()}`
    const claimed = await claimPipelineStage(databaseForDataDomain(env, 'ops'), {
      businessDate: ctx.runDate,
      stage: 'verify_v2',
      ownerId: verifyLeaseOwner,
      canonicalRunId: pipelineRunId,
      leaseSeconds: 120,
    })
    if (!claimed) {
      verifyTask = {
        task: 'verify-v2',
        status: 'triggered',
        critical: true,
        summary: 'verify stage was claimed by another worker',
      }
    } else {
      const verifyIdempotencyKey = `verify_v2:${ctx.runDate}:${snapshotEvidenceKey}`
      const expectedProducerRunId = await expectedVerifyProducerRunId(ctx.runDate, verifyIdempotencyKey)
      const cursorStored = await setPipelineStageCursorFenced(databaseForDataDomain(env, 'ops'), {
        businessDate: ctx.runDate,
        stage: 'verify_v2',
        canonicalRunId: pipelineRunId,
        leaseOwner: verifyLeaseOwner,
        cursorKey: expectedProducerRunId,
      })
      if (!cursorStored) throw new Error('verify_stage_cursor_fence_lost')
      verifyTask = await logChainedTask(
        env,
        ctx,
        'verify-v2',
        () => runVerifyV2(env, ctx.runDate, verifyIdempotencyKey),
      )
      const finalized = await markPipelineStageFenced(databaseForDataDomain(env, 'ops'), {
        businessDate: ctx.runDate,
        stage: 'verify_v2',
        canonicalRunId: pipelineRunId,
        cursorKey: expectedProducerRunId,
        leaseOwner: verifyLeaseOwner,
        status: verifyTask.status === 'error' ? 'error' : 'waiting',
        error: verifyTask.status === 'error' ? verifyTask.summary : null,
      })
      if (!finalized) {
        const callbackWonRace = await databaseForDataDomain(env, 'ops').prepare(`
          SELECT 1 AS ok FROM pipeline_stage_runs
           WHERE business_date=? AND stage='verify_v2'
             AND canonical_run_id=? AND cursor_key=? AND status='success'
        `).bind(ctx.runDate, pipelineRunId, expectedProducerRunId).first<{ ok: number }>()
        if (!callbackWonRace) throw new Error('verify_stage_finalize_fence_lost')
      }
    }
  }
  results.push(verifyTask)
  if (verifyTask.status !== 'error') {
    await recordPostPipelineLifecycle(env, ctx, {
      businessDate: ctx.runDate,
      state: 'verify_triggered',
      nativeLineageRows: snapshotClosure.nativeLineageRows,
      snapshotRunId: snapshotClosure.snapshotRunId,
      snapshotRows: snapshotClosure.actualRows,
      upstreamRunId: ctx.upstreamRunId,
    })
  }
  await logChainSummary(env, ctx, 'post-pipeline-chain', startedAt, results)
  return verifyTask.status === 'error' ? 'error' : 'success'
}

/** Producers that each may need most of one invocation's CPU/wall budget. After one actually runs, the chain
 * returns 'continue' so the queue consumer requeues the stage and the next delivery resumes from the receipts
 * (EC-F: all four plus the tail shared one invocation, and 11/2 died inside strategy-evidence-current). */
export const POST_VERIFY_HEAVY_TASKS: readonly string[] = ['price-horizon-projection', 'strategy-multi-horizon-outcomes',
  'strategy-evidence-current', 'strategy-evidence-metric-backfill']
/** One hop per heavy task normally; a receipt that keeps failing its readback (each rerun yields again) is bounded
 * here, after which the chain finishes in one invocation as it did before continuations. A later hop skips the
 * readback of a receipt settled within POST_VERIFY_FRESH_RECEIPT_SECONDS, so that loop needs an older receipt. */
export const POST_VERIFY_MAX_HOPS = POST_VERIFY_HEAVY_TASKS.length * 2
/** LIVE-AUTH-B (Wei 11/16, plan B): tasks also run in the post-close live-effects window. adapt stays out (Wei
 * chose C: retire; it would write ml:adaptive_params and may trip frozen_policy_identity), and so does
 * ga-shadow-daily (its active challenger fails every day on the 9/10 corporate gap). No later task reads their
 * effects, so an unknown remote outcome never leaves an UNCERTAIN receipt blocking strategy-learning. */
export const POST_CLOSE_LIVE_EFFECT_TASKS: readonly string[] = ['paper-intraday-cache-clear',
  'paper-active-postmarket']

export const ADAPT_RETRY_DELAY_MS = 30_000

export function isRetryableAdaptiveError(error: unknown): boolean {
  if (!error) return false
  const name = error instanceof Error ? error.name : ''
  const message = error instanceof Error ? error.message : String(error)
  if (name === 'TimeoutError' || name === 'AbortError') return true
  if (/\bHTTP 5\d\d\b/i.test(message)) return true
  if (/\b(?:timed?\s*out|timeout|aborted|network|fetch failed|ECONNRESET|ETIMEDOUT)\b/i.test(message)) return true
  return false
}

/** B8-3 Option A (Wei 12/13): retry adaptive update once after 30s on controller 5xx/timeout within task budget. */
export async function runAdaptiveUpdateWithRetry(
  env: Bindings,
  options: {
    deadlineAt?: number
    retryDelayMs?: number
    runner?: typeof runAdaptiveUpdate
    sleep?: (ms: number) => Promise<void>
  } = {},
): Promise<string> {
  const runner = options.runner ?? runAdaptiveUpdate
  const retryDelayMs = Math.max(0, options.retryDelayMs ?? ADAPT_RETRY_DELAY_MS)
  const sleep = options.sleep ?? ((ms: number) => new Promise<void>((resolve) => setTimeout(resolve, ms)))
  try {
    return await runner(env, { refreshLedger: false })
  } catch (error) {
    if (!isRetryableAdaptiveError(error)) throw error
    const remainingMs = options.deadlineAt != null ? options.deadlineAt - Date.now() : Number.POSITIVE_INFINITY
    if (remainingMs <= retryDelayMs) throw error
    if (retryDelayMs > 0) await sleep(retryDelayMs)
    return await runner(env, { refreshLedger: false })
  }
}

export async function runPostVerifyCallbackChain(
  env: Bindings,
  ctx: ChainContext,
  dependencies: {
    productionAuthority?: typeof resolveEveningChainRunAuthority
    taskRunner?: (task: string, scoped: Bindings) => Promise<PostVerifyTaskResult>
    taskTimeoutMs?: number
    yieldAfterHeavyTask?: boolean
    hop?: number
    p7Precompute?: (
      env: Bindings,
      options: { deadlineAt: number; assertLease: () => Promise<void> },
    ) => Promise<P7PrecomputeResult>
    p7TimeoutMs?: number
    queueWallBudgetMs?: number
    now?: () => number
  } = {},
): Promise<'continue' | 'waiting' | 'success' | 'error'> {
  const now = dependencies.now ?? (() => Date.now())
  const startedAt = now()
  const results: ChainedTask[] = []
  const hop = Math.max(0, Math.floor(Number(dependencies.hop ?? 0)))
  const yieldAfterHeavyTask = (dependencies.yieldAfterHeavyTask ?? !dependencies.taskRunner) && hop < POST_VERIFY_MAX_HOPS
  let heavyTaskRan: string | null = null
  const yieldToContinuation = () => {
    if (!yieldAfterHeavyTask || !heavyTaskRan) return false
    console.log(`[post-verify] ${ctx.runDate} hop=${hop} yielding to a queue continuation after ${heavyTaskRan}`)
    return true
  }
  await assertChainStageAuthority(ctx, 'post-verify:entry')
  const productionAuthority = await (dependencies.productionAuthority ?? resolveEveningChainRunAuthority)(env, {
    businessDate: String(ctx.runDate ?? ''),
    canonicalRunId: String(ctx.upstreamRunId ?? ''),
  })
  const productionEligible = productionAuthority.allowed
  // LIVE-AUTH-B: only POST_CLOSE_LIVE_EFFECT_TASKS may also run in the post-close window; productionEligible
  // keeps gating promotion, strategy-learning policy, adapt and GA.
  const liveEffectsEligible = productionEligible || productionAuthority.liveEffectsAllowed === true
  ctx = { ...ctx, runScope: productionAuthority.runScope }
  if (!ctx.assertStageLease) throw new Error('post_verify_checkpoint_stage_guard_missing')
  const checkpoints = await createPostVerifyTaskCheckpoints(env, {
    businessDate: String(ctx.runDate ?? ''), canonicalRunId: String(ctx.upstreamRunId ?? ''),
    leaseOwner: String(ctx.stageLeaseOwner ?? ''), productionEligible,
    assertStageLease: ctx.assertStageLease, hop,
  })
  const runTask = async (task: string, fn: (scoped: Bindings, budget: { deadlineAt: number }) => Promise<unknown>,
    options: { critical?: boolean; timeoutMs?: number; independentEffect?: boolean } = {}) => {
    const taskStarted = Date.now()
    const taskTimeoutMs = dependencies.taskTimeoutMs ?? options.timeoutMs ?? 180_000
    let producerRan = false
    const result = await checkpoints.run(task, async scoped => {
      producerRan = true
      // The checkpoint observer starts its timer as the producer starts; callees size their fetches to fit inside it.
      const budget = { deadlineAt: Date.now() + taskTimeoutMs }
      if (dependencies.taskRunner) return { ...await dependencies.taskRunner(task, scoped), critical: options.critical !== false }
      // Capture the original producer terminal return before observability or
      // a later lease check. A timeout is not cancellation; a late original
      // return must remain available to the next canonical attempt.
      try {
        const adaptiveTask=task==='adapt'
        if(adaptiveTask)enablePostVerifyAdaptiveEvidence(scoped,task)
        const raw=await fn(scoped,budget)
        const structured=raw&&typeof raw==='object'&&'summary' in raw&&'evidence' in raw?raw as {summary:string;evidence:Record<string,unknown>}:null
        const summary = structured?.summary??normalizeSummary(raw)
        const result:PostVerifyTaskResult={ task, summary, status: classifySchedulerSummary(summary), critical: options.critical !== false }
        const registryTask=task==='model-ic-rolling'||(task==='artifact-auto-promotion'&&result.status!=='skipped')
        if(result.status!=='error')result.evidence=structured?.evidence??(registryTask
          ? await capturePostVerifyControllerEvidence(scoped,task,String(ctx.runDate),postVerifyControllerResponse(scoped,
            task==='model-ic-rolling'?'/model_pool/compute_weekly_ic':'/model_pool/artifact_registry/auto_promote')) as unknown as Record<string,unknown>
          : adaptiveTask
          ? await capturePostVerifyAdaptiveEvidence(scoped,task,String(ctx.runDate)) as unknown as Record<string,unknown>
          : await capturePostVerifyOwnerEvidence(scoped,task,String(ctx.runDate),result))
        return result
      } catch (error) {
        return { task, summary: error instanceof Error ? error.message : String(error),
          status: 'error', critical: options.critical !== false }
      }
    }, { timeoutMs: taskTimeoutMs,
      critical:options.critical,
      retrySafe: POST_VERIFY_RETRY_SAFE_TASKS.includes(task),
      independentEffect: options.independentEffect ?? POST_CLOSE_LIVE_EFFECT_TASKS.includes(task),
      verifyResult:dependencies.taskRunner?undefined:async result=>{
        // Projection receipts are re-read from their status/run pointer rows first; outcomes always take the full capture
        // (a later hop skips both for a receipt settled within POST_VERIFY_FRESH_RECEIPT_SECONDS).
        if(task==='price-horizon-projection')return verifyPostVerifyLabelEvidencePointer(env,result.evidence as any)
        if(task==='strategy-multi-horizon-outcomes')return verifyPostVerifyLabelEvidence(env,result.evidence as any)
        if(['strategy-evidence-current','strategy-evidence-metric-backfill'].includes(task))return verifyPostVerifyMetricEvidence(env,result.evidence as any)
        if(task==='adapt')return verifyPostVerifyAdaptiveEvidence(env,task,String(ctx.runDate),result.evidence as any)
        if(task==='model-ic-rolling'||(task==='artifact-auto-promotion'&&result.status!=='skipped'&&(result.evidence as any)?.schema!=='post-verify-no-effect-decision-v1'))return verifyPostVerifyControllerEvidence(env,result.evidence as any)
        return verifyPostVerifyOwnerEvidence(env,task,String(ctx.runDate),result)
      } })
    await assertChainStageAuthority(ctx, `${task}:after_checkpoint`)
    // A failed retry-safe producer reruns on every delivery; yielding after it would never reach the tail.
    if (producerRan && result.status !== 'error' && POST_VERIFY_HEAVY_TASKS.includes(task)) heavyTaskRan = task
    if (!dependencies.taskRunner) await emitChainedTaskObservability(env, ctx, task, result.status,
      result.summary, Date.now() - taskStarted, result.status === 'error' ? result.summary : undefined)
    return result
  }

  const outcomeAsOfDate = String(ctx.runDate ?? '')
  if (!/^\d{4}-\d{2}-\d{2}$/.test(outcomeAsOfDate)) throw new Error('post_verify_business_date_missing')
  const projectionTask = await runTask('price-horizon-projection', async env => {
    const stageMs: Record<string, number> = {}
    const opsDb = databaseForDataDomain(env, 'ops')
    const pendingRebaseLedgers = await loadPendingRebaseRepairLedgers(opsDb, outcomeAsOfDate)
    let stageStartedAt = Date.now()
    const canonical = await materializePriceHorizonLabels(env, {
      archivedEnsemble: (start, end) => readArchivedEnsembleStockDates(env, start, end),
      endDate: ctx.runDate,
      outcomeAsOfDate,
      maxSignalDates: 60,
      maxProcessDates: 8,
      rebaseStale: {
        ledgers: pendingRebaseLedgers,
        maxStaleDates: REBASE_STALE_V1_MAX_DATES,
      },
    })
    stageMs.canonical_labels = Date.now() - stageStartedAt
    stageStartedAt = Date.now()
    const multiHorizon = await materializeStrategyMultiHorizonPriceLabels(env, {
      archivedEnsemble: (start, end) => readArchivedEnsembleStockDates(env, start, end),
      endDate: ctx.runDate,
      outcomeAsOfDate,
      maxSignalDates: 60,
      maxProcessDates: 3,
      rebaseStale: {
        ledgers: pendingRebaseLedgers,
        maxStaleDates: REBASE_STALE_V2_MAX_DATES_PER_HORIZON,
      },
    })
    stageMs.multi_horizon_labels = Date.now() - stageStartedAt
    const ledgerDoneCount = await markCompletedRebaseRepairLedgers(opsDb, pendingRebaseLedgers, [
      canonical.rebaseStaleByLedger,
      multiHorizon.rebaseStaleByLedger,
    ])
    const rebaseStaleSummary = `rebase_stale=v1:${canonical.rebaseStaleProcessed ?? 0}/v2:${multiHorizon.rebaseStaleProcessed ?? 0} ledger_done=${ledgerDoneCount}`
    const evidence=await capturePostVerifyLabelEvidence(env,{task:'price-horizon-projection',businessDate:ctx.runDate!,
      canonicalRunId:ctx.upstreamRunId!,projectionRunId:canonical.runId,producerResult:{canonical,multiHorizon}})
    return {summary:`${canonical.summary} | ${multiHorizon.summary} | ${rebaseStaleSummary} | stage_ms=${JSON.stringify(stageMs)}`,evidence}
  }, { timeoutMs: 240_000 })
  results.push(projectionTask)
  if (projectionTask.status === 'error') {
    await logChainSummary(env, ctx, 'post-verify-chain', startedAt, results)
    throw new Error(`post_verify_chain_failed:price-horizon-projection:${projectionTask.summary}`)
  }
  if (yieldToContinuation()) return 'continue'

  const outcomesTask = await runTask('strategy-multi-horizon-outcomes', async env => {
    const startedAt = Date.now()
    const outcomes = await materializeStrategyMultiHorizonOutcomes(env, {
      asOfDate: outcomeAsOfDate,
      endDate: ctx.runDate,
    })
    const evidence=await capturePostVerifyLabelEvidence(env,{task:'strategy-multi-horizon-outcomes',businessDate:ctx.runDate!,
      canonicalRunId:ctx.upstreamRunId!,producerResult:{outcomes}})
    return {summary:`${outcomes.summary} | stage_ms=${JSON.stringify({ multi_horizon_outcomes: Date.now() - startedAt })}`,evidence}
  }, { timeoutMs: 240_000 })
  results.push(outcomesTask)
  if (outcomesTask.status === 'error') {
    await logChainSummary(env, ctx, 'post-verify-chain', startedAt, results)
    throw new Error(`post_verify_chain_failed:strategy-multi-horizon-outcomes:${outcomesTask.summary}`)
  }
  if (yieldToContinuation()) return 'continue'

  const currentEvidenceTask = await runTask('strategy-evidence-current', async env => {
    const stageMs: Record<string, number> = {}
    let stageStartedAt = Date.now()
    const metrics = await materializeStrategyEvidenceMetrics(env, { outcomeAsOfDate, publicationScope: `canonical:${ctx.upstreamRunId}` })
    stageMs.strategy_evidence_metrics = Date.now() - stageStartedAt
    stageStartedAt = Date.now()
    if (productionEligible) assertAutomaticPromotionAllowed('multi_horizon_evidence', 'decision_artifact')
    const calibration = await refreshStrategyEvidenceOwnerCalibration(env, {
      knowledgeCutoffDate: ctx.runDate!,
      allowPromotion: productionEligible,
      assertLease: () => assertChainStageAuthority(ctx, 'strategy-evidence-owner-calibration:read-pacing'),
    })
    stageMs.strategy_evidence_owner_calibration = Date.now() - stageStartedAt
    const evidence=await capturePostVerifyMetricEvidence(env,{task:'strategy-evidence-current',businessDate:ctx.runDate!,
      canonicalRunId:ctx.upstreamRunId!,metrics,calibration})
    return {summary:`${metrics.summary} | strategy_evidence_owner_calibration=${calibration.result.status}:${calibration.runId} | stage_ms=${JSON.stringify(stageMs)}`,evidence}
  }, { timeoutMs: 240_000 })
  results.push(currentEvidenceTask)
  if (currentEvidenceTask.status === 'error') {
    await logChainSummary(env, ctx, 'post-verify-chain', startedAt, results)
    throw new Error(`post_verify_chain_failed:strategy-evidence-current:${currentEvidenceTask.summary}`)
  }
  if (yieldToContinuation()) return 'continue'

  results.push(await runTask('strategy-evidence-metric-backfill', async env => {
    const metricBackfill = await backfillMissingStrategyEvidenceMetricSnapshots(env, {
      knowledgeCutoffDate: ctx.runDate!,
      maxDates: 1,
    })
    const evidence=await capturePostVerifyMetricEvidence(env,{task:'strategy-evidence-metric-backfill',businessDate:ctx.runDate!,
      canonicalRunId:ctx.upstreamRunId!,metrics:metricBackfill})
    return {summary:metricBackfill.summary,evidence}
  }, { critical: false, timeoutMs: 180_000 }))
  if (yieldToContinuation()) return 'continue'

  results.push(await runTask('model-ic-rolling', (env, budget) => runModelIcRollingRefresh(env, ctx.runDate, budget)))
  results.push(await runTask('signal-strength-buckets', async (env, budget) => {
    const bucketRes = await runSignalStrengthBucketsRefresh(env, ctx.runDate!, {
      assertLease: () => assertChainStageAuthority(ctx, 'signal-strength-buckets:read-pacing'),
      pacing: { deadlineAt: budget.deadlineAt },
    })
    return bucketRes.summary
  }, { critical: false, timeoutMs: SIGNAL_STRENGTH_BUCKETS_TIMEOUT_MS }))
  // Legacy nightly artifact-auto-promotion disabled by design (Wei 12/05 #8, board#842): R33 monthly
  // auto-promotion owns serving-pointer promotion; always record a skip receipt without calling controller.
  results.push(await logSkippedHistoricalTask(env, ctx, 'artifact-auto-promotion', 'design_disabled_r33_auto_promotion'))
  results.push(await runTask('s12-replay-backfill', env => closeAllocatorEvLifecycleTask(env, ctx), {
    timeoutMs: TASK_EXECUTION_TIMEOUT_MS,
  }))

  // Same order in every scope; each task runs only under its own authority.
  const liveTask = async (task: string, fn: (scoped: Bindings, budget: { deadlineAt: number }) => Promise<unknown>,
    options: { critical?: boolean; timeoutMs?: number; independentEffect?: boolean } = {}) =>
    (POST_CLOSE_LIVE_EFFECT_TASKS.includes(task) ? liveEffectsEligible : productionEligible)
      ? runTask(task, fn, options)
      : logSkippedHistoricalTask(env, ctx, task)
  results.push(await liveTask('paper-intraday-cache-clear', env => clearOpenPositionIntradayPriceCache(env), { critical: false }))
  // LinUCB retired (Wei 12/1, option C): no ledger refresh; the skip receipt settles the stage in every scope.
  results.push(await logSkippedHistoricalTask(env, ctx, 'linucb-reward-ledger', 'linucb_retired'))
  // B8-3 Option A (Wei 12/13): /risk-assess is pure compute and no later post-verify task reads ml:adaptive_params,
  // so a 5xx/timeout after 1 retry settles as a bounded non-critical ERROR instead of UNCERTAIN blocking downstream tasks.
  results.push(await liveTask(
    'adapt',
    (env, budget) => runAdaptiveUpdateWithRetry(env, { deadlineAt: budget.deadlineAt }),
    { critical: false, independentEffect: true },
  ))
  // Daily report retired (Wei 12/3, DAILYREPORT-PAPER-COLS): no report write or channel send; the skip receipt settles the optional stage in every scope.
  results.push(await logSkippedHistoricalTask(env, ctx, 'daily-report', 'daily_report_retired'))
  results.push(await liveTask('paper-active-postmarket', env => runPaperActivePostmarketPromotion(env, ctx.runDate), { critical: false }))
  // Obsidian sync retired (Wei 12/2, FG-11g): no controller call; the skip receipt settles the optional stage in every scope.
  results.push(await logSkippedHistoricalTask(env, ctx, 'obsidian-sync', 'obsidian_retired'))
  // Meta-learning shadow retired (Wei 12/13, board#656): stop daily enqueue, retain code & history; skip receipt settles the optional stage in every scope.
  results.push(await logSkippedHistoricalTask(env, ctx, 'meta-learning-shadow', 'meta_learning_retired'))
  results.push(await liveTask('ga-shadow-daily', env => enqueueGaOptimizerShadowClosureTask(env, ctx, productionEligible), {
    critical: false,
    timeoutMs: TASK_EXECUTION_TIMEOUT_MS,
  }))

  // board#580 Part A + board#930: precompute P7 cohort evaluation BEFORE enqueueing strategy-learning
  // so P7 and strategy-learning never contend on learning-db at the same time. Uses paced D1 reads
  // with 12s per-query overload retry (premarket checkP7Streak keeps its 2/5/10s backoff untouched).
  // Best-effort: failure or timeout never blocks strategy-learning enqueue.
  if ((!dependencies.taskRunner || dependencies.p7Precompute) && liveEffectsEligible) {
    const p7TimeoutMs = dependencies.p7TimeoutMs ?? P7_PRECOMPUTE_TIMEOUT_MS
    const queueWallBudgetMs = dependencies.queueWallBudgetMs ?? POST_VERIFY_QUEUE_WALL_BUDGET_MS
    const elapsedMs = Math.max(0, now() - startedAt)
    if (yieldAfterHeavyTask && elapsedMs + p7TimeoutMs + TASK_EXECUTION_TIMEOUT_MS > queueWallBudgetMs) {
      console.log(
        `[post-verify] ${ctx.runDate} hop=${hop} yielding before p7 cache precompute `
        + `elapsed_ms=${elapsedMs} needed_ms=${p7TimeoutMs + TASK_EXECUTION_TIMEOUT_MS} budget_ms=${queueWallBudgetMs}`,
      )
      return 'continue'
    }
    try {
      const p7AssertLease = () => assertChainStageAuthority(ctx, 'p7-cache-precompute:read-pacing')
      const deadlineAt = now() + p7TimeoutMs
      const p7Promise = dependencies.p7Precompute
        ? dependencies.p7Precompute(env, { deadlineAt, assertLease: p7AssertLease })
        : (async () => {
            const cfg = await getTradingConfig(env.KV)
            return runPacedP7CachePrecompute(databaseForDataDomain(env, 'learning'), cfg, env.KV, {
              assertLease: p7AssertLease,
              deadlineAt,
            })
          })()
      const p7 = await withTaskExecutionTimeout('p7-cache-precompute', p7Promise, p7TimeoutMs)
      console.log(`[post-verify] p7 cache precompute status=${p7.status} newest=${p7.newest ?? 'none'}`)
    } catch (error) {
      console.warn('[post-verify] p7 cache precompute failed (premarket will fall back to live compute):', error)
    }
  }

  // Strategy learning is evidence materialization, not a live trading mutation.
  // Historical reruns need it so strategy_decision_log can explain family/variant
  // ownership for the replayed business date.
  results.push(await runTask('strategy-learning', env => enqueueStrategyLearningClosureTask(env, ctx, productionEligible), {
    critical: true,
    timeoutMs: TASK_EXECUTION_TIMEOUT_MS,
  }))

  await logChainSummary(env, ctx, 'post-verify-chain', startedAt, results)
  const criticalFailure = results.find((row) => row.critical !== false && row.status === 'error')
  if (criticalFailure) {
    throw new Error(`post_verify_chain_failed:${criticalFailure.task}:${criticalFailure.summary}`)
  }
  return results.some((row) => row.task === 'strategy-learning' && row.status === 'triggered')
    ? 'waiting'
    : 'success'
}
