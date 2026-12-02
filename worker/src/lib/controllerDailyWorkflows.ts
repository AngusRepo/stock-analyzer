import type { Bindings } from '../types'
import { paperExecutionNow } from './paperExecutionScope'
import { nextTwTradingDate } from './schedulerPolicy'
import { reusableHmmState } from './hmmLifecycle'
import { controllerFetch, controllerJson } from './controllerClient'
import { opsCorrelationHeaders } from './opsRuntimeScope'
import { classifySchedulerSummary, SCHEDULER_RUN_SUMMARY_MAX_CHARS } from './schedulerRunLogger'
import { databaseForDataDomain } from './dataDomainRegistry'
import {
  readCurrentLegacyRegimeLabel,
  readMarketRegimeState,
  restoreMarketRegimeStateFromHistory,
} from './marketRegimeState'
import { recordPaperActivePostmarketReport } from './paperActiveChallenger'
import {
  claimPipelineStage,
  enqueuePipelineStage,
  markPipelineStageFenced,
  setPipelineStageCursorFenced,
} from './pipelineStageLease'

function requireController(env: Bindings): void {
  if (!env.ML_CONTROLLER_URL) {
    throw new Error('ML_CONTROLLER_URL not set')
  }
}

export async function runObsidianDaily(env: Bindings, date: string) {
  requireController(env)

  const res = await controllerFetch(env, '/obsidian/daily', {
    method: 'POST',
    jsonBody: { date },
    timeoutMs: 60_000,
  })
  if (!res.ok) {
    throw new Error(`Controller /obsidian/daily HTTP ${res.status}: ${(await res.text()).slice(0, 200)}`)
  }
  const result = await res.json() as any
  if (result?.status !== 'ok' || result?.vault_pushed !== true || result?.progress_synced !== true) {
    throw new Error('Controller /obsidian/daily did not complete GitHub sync')
  }
  return result
}

const REGIME_SURFACE_LABELS = ['bull_market', 'volatile', 'sideways', 'bear_market'] as const
const REGIME_KV_READBACK_DELAYS_MS = [250, 500, 1_000, 2_000, 4_000, 8_000, 12_000, 15_000, 15_000] as const

export function assertRegimeComputeClosure(data: any, runDate?: string): void {
  if (data?.kv_push_ok !== true) {
    throw new Error('Controller /regime/compute did not persist market_regime_state')
  }
  if (runDate && data?.run_date !== runDate) {
    throw new Error(`Regime run_date mismatch: expected=${runDate} actual=${String(data?.run_date ?? 'missing')}`)
  }
  const surface = data?.regime_surface
  if (!surface || typeof surface !== 'object') {
    throw new Error('Regime posterior surface missing')
  }
  const keys = Object.keys(surface).sort()
  const expectedKeys = [...REGIME_SURFACE_LABELS].sort()
  if (keys.length !== expectedKeys.length || keys.some((key, index) => key !== expectedKeys[index])) {
    throw new Error(`Regime posterior keys invalid: ${keys.join(',')}`)
  }
  const total = REGIME_SURFACE_LABELS.reduce((sum, label) => {
    const probability = Number(surface[label])
    if (!Number.isFinite(probability) || probability < 0 || probability > 1) {
      throw new Error(`Regime posterior probability invalid: ${label}=${String(surface[label])}`)
    }
    return sum + probability
  }, 0)
  if (Math.abs(total - 1) > 0.001) {
    throw new Error(`Regime posterior total invalid: ${total}`)
  }
}

export async function runRegimeCompute(env: Bindings, runDate?: string, options: { mode?: 'live' | 'historical' } = {}) {
  const live = options.mode !== 'historical'
  if (!live && runDate) {
    const restored = await restoreMarketRegimeStateFromHistory(
      env.KV,
      databaseForDataDomain(env, 'market'),
      runDate,
    )
    if (restored?.source === 'hmm' && restored.run_date === runDate) {
      return `regime=${restored.label} idx=${restored.regime_index} kv=restored source=immutable_market_d1_history`
    }
  }
  requireController(env)

  let preflight: any = null
  if (live) {
    const now = paperExecutionNow()
    const today = new Date(now + 8 * 3600_000).toISOString().slice(0, 10)
    // Cover the entire next buy session, including weekends and official holidays.
    let nextSession = await nextTwTradingDate(env.KV, runDate ?? today, undefined,
      { requireOfficialFutureCalendar: true, nowMs: now })
    if (Date.parse(nextSession + 'T13:30:00+08:00') < now) {
      nextSession = await nextTwTradingDate(env.KV, today, undefined,
        { requireOfficialFutureCalendar: true, nowMs: now })
    }
    const check = await controllerFetch(env, '/regime/preflight', {
      method: 'POST', jsonBody: { run_date: runDate, required_until: nextSession + 'T13:30:00+08:00' }, timeoutMs: 45_000,
    })
    if (!check.ok) throw new Error(`HMM_PREFLIGHT_HTTP_${check.status}:${(await check.text()).slice(0, 200)}`)
    preflight = await check.json()
    if (!preflight?.ready) throw new Error(`HMM_MODEL_UPDATE_REQUIRED:${preflight?.maintenance ?? 'unknown'}`)
    const current = await readMarketRegimeState(env.KV)
    if (reusableHmmState(current, preflight, paperExecutionNow())) {
      return `regime=${current!.label} idx=${current!.regime_index} kv=verified source=matching_hmm_version`
    }
    // D1 recovery is valid only if it matches the active model AND current input.
    const restored = await restoreMarketRegimeStateFromHistory(env.KV, databaseForDataDomain(env, 'market'), preflight.run_date,
      {accept: state => reusableHmmState(state, preflight, paperExecutionNow())})
    if (reusableHmmState(restored, preflight, paperExecutionNow())) {
      return `regime=${restored!.label} idx=${restored!.regime_index} kv=restored source=matching_hmm_version`
    }
  }

  const prevLabel = await readCurrentLegacyRegimeLabel(env.KV)
  const res = await controllerFetch(env, '/regime/compute', {
    method: 'POST',
    jsonBody: { force_retrain: false, history_days: 180, run_date: runDate, live },
    timeoutMs: 180_000,
  })
  if (!res.ok) {
    throw new Error(`Controller /regime/compute HTTP ${res.status}: ${(await res.text()).slice(0, 200)}`)
  }

  const data = await res.json() as any
  assertRegimeComputeClosure(data, runDate)
  const expectedRunDate = runDate ?? String(data.run_date ?? '')
  let persisted = null
  for (let attempt = 0; attempt <= REGIME_KV_READBACK_DELAYS_MS.length; attempt += 1) {
    persisted = await readMarketRegimeState(env.KV)
    if (
      persisted?.run_date === expectedRunDate &&
      Object.keys(persisted.regime_surface).length === REGIME_SURFACE_LABELS.length
    ) {
      break
    }
    const delayMs = REGIME_KV_READBACK_DELAYS_MS[attempt]
    if (delayMs != null) await new Promise((resolve) => setTimeout(resolve, delayMs))
  }
  if (persisted?.run_date !== expectedRunDate) {
    throw new Error(
      `market_regime_state readback mismatch: expected=${expectedRunDate} actual=${persisted?.run_date ?? 'missing'}`,
    )
  }
  assertRegimeComputeClosure({
    kv_push_ok: true,
    run_date: persisted.run_date,
    regime_surface: persisted.regime_surface,
  }, expectedRunDate)
  if (preflight && !reusableHmmState(persisted, preflight, paperExecutionNow())) {
    throw new Error('HMM_PUBLICATION_VERSION_OR_INPUT_CHANGED_RETRY_PREFLIGHT')
  }

  const newLabel = persisted.label
  let shiftSummary = 'n/a'
  try {
    const { detectRegimeShift } = await import('./riskTriggers')
    shiftSummary = await detectRegimeShift(env, prevLabel, newLabel)
  } catch (e: any) {
    shiftSummary = `hook_error(${String(e?.message ?? e).slice(0, 30)})`
  }

  return `regime=${newLabel} idx=${persisted.regime_index} kv=verified shift=${shiftSummary}`
}
/** Model maintenance is detached from L4 and also runs on non-trading days. */
export async function runHmmMaintenance(env: Bindings): Promise<string> {
  requireController(env)
  const now = paperExecutionNow()
  const today = new Date(now + 8 * 3600_000).toISOString().slice(0, 10)
  const next = await nextTwTradingDate(env.KV, today, undefined,
    {requireOfficialFutureCalendar: true, nowMs: now})
  const requiredUntil = next + 'T13:30:00+08:00'
  if (Date.parse(requiredUntil) - now > 9 * 86400_000) return 'hmm=deferred next_session_beyond_9_day_horizon'
  // Cold start reached 62 s (FG-11b); the scheduler attempt deadline is 300 s.
  const response = await controllerFetch(env, '/regime/preflight', {
    method: 'POST', jsonBody: {required_until: requiredUntil, maintenance_only: true}, timeoutMs: 120_000,
  })
  if (!response.ok) throw new Error(`HMM_MAINTENANCE_HTTP_${response.status}:${(await response.text()).slice(0, 200)}`)
  const result = await response.json() as any
  if (['not_approved', 'dispatch_failed', 'attempt_limit'].includes(result.maintenance)) {
    throw new Error(`HMM_MAINTENANCE_${result.maintenance}`)
  }
  const status = result.maintenance === 'dispatched' ? 'triggered' : result.maintenance === 'running' ? 'running' : 'success'
  return `status=${status} hmm=${result.maintenance} coverage=${result.ready} call=${result.maintenance_call_id ?? 'none'}`
}
export async function runModelIcFullCheck(env: Bindings, runDate?: string,
  context: {schedulerTicketId?: string; schedulerRunId?: string} = {}) {
  requireController(env)
  const { dispatchWeeklyOperation } = await import('./weeklyOperationsDispatch')
  return dispatchWeeklyOperation(env, 'model-ic-full-check', runDate, context)
}

// Worker-side work after the controller returns (evidence capture, receipt write) must fit in the same task budget.
const MODEL_IC_POST_RESPONSE_RESERVE_MS = 20_000

export function modelIcFetchTimeoutMs(deadlineAt: number | undefined, now = Date.now()) {
  if (deadlineAt == null || !Number.isFinite(deadlineAt)) return 120_000
  return Math.max(1_000, Math.floor(deadlineAt - now - MODEL_IC_POST_RESPONSE_RESERVE_MS))
}

export async function runModelIcRollingRefresh(env: Bindings, runDate?: string, budget: { deadlineAt?: number } = {}) {
  requireController(env)
  const icData = await controllerJson<any>(env, '/model_pool/compute_weekly_ic', {
    method: 'POST',
    jsonBody: {
      lookback_days: 35,
      min_samples: 50,
      min_dates: 10,
      append_history: false,
      run_date: runDate || undefined,
    },
    timeoutMs: modelIcFetchTimeoutMs(budget.deadlineAt),
  })
  const summary = summarizeRollingIc(icData, runDate)
  const alert = rollingIcAlert(icData, runDate)
  if (alert) {
    // Never throws; one alert per state (KV marker `operator-alert:<key>`), a failed send retried by the next run.
    const { operatorAlertEventKey, sendOperatorAlertOnce } = await import('./operatorAlert')
    await sendOperatorAlertOnce(env, await operatorAlertEventKey('model-ic-rolling', alert.signature),
      'model-ic-rolling', alert.message)
  }
  return summary
}

/**
 * The run itself completed, so the status stays success: model-ic-rolling is a required stage and
 * any other terminal status reads as overdue/blocked downstream. The IC state is carried by the
 * summary (`computed=C/S`, `ic_state=`, `attention=no_model_ic_computed`, per-model root causes) and,
 * when no serving model has an IC or a serving model is broken, by an operator alert (rollingIcAlert).
 *
 * Only serving models count (S): the controller marks names outside the published roster and
 * challenger slots without a selected candidate `status=not_serving` (12/1: 13 of the 17 names).
 * ic_state: ok = every serving model computed; maturing = the rest only wait for labels
 * (ROLLING_IC_MATURING_CAUSES, expected for ~10 sessions after each promotion); degraded = any
 * other cause, or no serving model at all.
 */
export const ROLLING_IC_MATURING_CAUSES: readonly string[] = ['date_coverage_low', 'coverage_low']
type RollingIcState = { serving: [string, any][]; computed: [string, any][]; notServing: number
  state: 'ok' | 'maturing' | 'degraded' }

function rollingIcState(icData: any): RollingIcState {
  const entries = Object.entries(icData?.per_model_ic || {}) as [string, any][]
  const serving = entries.filter(([, value]) => value?.status !== 'not_serving')
  const computed = serving.filter(([, value]) => value?.status === 'computed')
  const pending = serving.filter(([, value]) => value?.status !== 'computed')
  const state = serving.length === 0 || pending.some(([, value]) => !ROLLING_IC_MATURING_CAUSES.includes(value?.root_cause))
    ? 'degraded' : pending.length ? 'maturing' : 'ok'
  return { serving, computed, notServing: entries.length - serving.length, state }
}

/** `3/10d` for a serving model still short of min_dates, '' otherwise. */
function dateProgress(value: any): string {
  const have = value?.n_dates, need = value?.evaluation_contract?.min_dates
  return Number.isSafeInteger(have) && Number.isSafeInteger(need) ? `(${have}/${need}d)` : ''
}

/**
 * The alert when no serving model has an IC or a serving model is degraded; null otherwise. `signature`
 * (state + each pending model's root cause, never counts that move daily) keys the once-per-event marker.
 */
export function rollingIcAlert(icData: any, runDate?: string): { signature: string; message: string } | null {
  const { serving, computed, state } = rollingIcState(icData)
  if (computed.length > 0 && state !== 'degraded') return null
  const pending = serving.filter(([, value]) => value?.status !== 'computed')
    .map(([name, value]) => [summaryToken(name), summaryToken(value?.root_cause || value?.status || 'unknown'), dateProgress(value)])
  const signature = `${state}|${pending.map(([name, cause]) => `${name}=${cause}`).sort().join(',')}`
  const lines = [
    `滾動 IC ${state === 'maturing' ? '尚未有模型可算（等標籤成熟）' : '異常'}：run_date=${runDate ?? 'latest'} computed=${computed.length}/${serving.length} ic_state=${state}`,
    serving.length === 0 ? '沒有任何 serving 模型（roster／pool 讀取異常）' : '',
    ...pending.map(([name, cause, progress]) => `- ${name}: ${cause}${progress}`),
    'live gate、auto-promotion、OBS-IC 都拿不到 serving 版本的 IC；不影響交易。',
  ].filter(Boolean)
  return { signature, message: lines.join('\n') }
}
// Per-section caps keep the summary well inside SCHEDULER_RUN_SUMMARY_MAX_CHARS; the full set is in
// the controller response.
const PRIOR_VERSION_IC_MAX = 24
const MODEL_LIST_MAX = 24
const ROOT_CAUSE_LIST_MAX = 12

function cappedList(items: string[], max: number, separator: string): string {
  return items.slice(0, max).join(separator) + (items.length > max ? `${separator}+${items.length - max}_more` : '')
}

export function summarizeRollingIc(icData: any, runDate?: string): string {
  const entries = Object.entries(icData?.per_model_ic || {}) as [string, any][]
  const { serving, computed, notServing, state } = rollingIcState(icData)
  const rootCauses: Record<string, number> = {}
  const uncomputed: string[] = []
  for (const [name, value] of serving) {
    if (value?.status === 'computed') continue
    const cause = summaryToken(value?.root_cause || value?.status || 'unknown')
    rootCauses[cause] = (rootCauses[cause] ?? 0) + 1
    uncomputed.push(`${summaryToken(name)}=${cause}${cause === 'date_coverage_low' ? dateProgress(value) : ''}`)
  }
  const causeSummary = cappedList(Object.entries(rootCauses).sort(([a], [b]) => a.localeCompare(b))
    .map(([cause, n]) => `${cause}=${n}`), ROOT_CAUSE_LIST_MAX, ',') || 'none'
  const fixed = (value: unknown, digits: number) =>
    typeof value === 'number' && Number.isFinite(value) ? value.toFixed(digits) : 'na'
  const count = (value: unknown) => Number.isSafeInteger(value) ? String(value) : 'na'
  const computedSummary = cappedList(computed
    .map(([name, value]) => `${summaryToken(name)}:${fixed(value.ic, 3)}(${count(value.n_samples)})`), MODEL_LIST_MAX, ' ') || 'none'
  const attention = computed.length === 0 ? ' attention=no_model_ic_computed' : ''
  // Diagnostics track only (controller ic_by_version): what the previously served versions scored
  // while the serving version's labels mature. Never a gate input.
  const prior = computed.length === 0 ? entries.flatMap(([name, value]) => {
    const tracks = value?.ic_by_version
    if (!tracks || typeof tracks !== 'object' || Array.isArray(tracks)) return []
    return Object.entries(tracks)
      .filter(([, track]: [string, any]) => track?.status === 'computed' && track?.serving_version !== true)
      .map(([version, track]: [string, any]) =>
        `${summaryToken(name)}@${summaryToken(version)}=${fixed(track.ic, 4)}(${count(track.n_dates)}d)`)
  }) : []
  const head = `rolling_ic owner=D1Registry run_date=${/^\d{4}-\d{2}-\d{2}$/.test(runDate ?? '') ? runDate : 'latest'}`
    + ` n_rows=${count(icData?.n_rows_total)} computed=${computed.length}/${serving.length}${attention} ic_state=${state}`
    + (notServing ? ` not_serving=${notServing}` : '')
  const summary = `${head} root_causes=${causeSummary} | ${computedSummary}`
    + (prior.length ? ` | prior_version_ic ${cappedList(prior, PRIOR_VERSION_IC_MAX, ' ')}` : '')
    + (uncomputed.length ? ` | uncomputed ${cappedList(uncomputed, MODEL_LIST_MAX, ' ')}` : '')
  // Each token is checked alone, but adjacent tokens joined by `=`/`:` can still form a marker
  // (`status=blocked`, `kv=fail`, `not_sent:0.1`): the assembled string must classify as success,
  // otherwise only our own counts are reported.
  if (summary.length <= SCHEDULER_RUN_SUMMARY_MAX_CHARS && classifySchedulerSummary(summary) === 'success') return summary
  return `${head} summary_tokens_redacted`
}

/**
 * Controller-supplied names (models, versions, root causes) enter the run summary, which
 * classifySchedulerSummary reads: keep a narrow character set, and a token that would still change
 * the classification (e.g. `promotion_failed`) is replaced outright.
 */
function summaryToken(value: unknown): string {
  const token = String(value ?? '').replace(/[^A-Za-z0-9._@-]/g, '_').slice(0, 80) || 'unknown'
  return classifySchedulerSummary(`rolling_ic ${token}`) === 'success' ? token : 'unsafe_token'
}

export async function runArtifactAutoPromotion(env: Bindings) {
  requireController(env)
  const result = await controllerJson<any>(env, '/model_pool/artifact_registry/auto_promote', {
    method: 'POST',
    jsonBody: {
      confirm: true,
      max_candidates: 16,
      reason: 'scheduled_post_verify_evidence_based_auto_promotion',
    },
    timeoutMs: 120_000,
  })
  return `artifact auto-promotion eligible=${result.eligible ?? 0} promoted=${result.promoted ?? 0} readback=${result.readback_verified === true ? 'verified' : 'failed'}`
}

export async function runVerifyV2(env: Bindings, runDate?: string, idempotencyKey?: string) {
  requireController(env)

  let data: any
  try {
    data = await controllerJson<any>(env, '/verify/run', {
      method: 'POST',
      headers: opsCorrelationHeaders(),
      jsonBody: {
        lookback_days: 5,
        limit: 600, // page size; controller cursor-pagination drains the mature workset
        run_date: runDate || undefined,
        idempotency_key: idempotencyKey || undefined,
        async_mode: true,
        callback_task: 'verify-v2',
      },
      timeoutMs: 30_000,
    })
  } catch (error) {
    const message = error instanceof Error ? error.message : String(error)
    if (message.includes('verify-v2 already has an active execution')) {
      throw new Error(
        `verify_v2_active_execution_conflict:${runDate ?? 'current-date'}:retry_required`,
      )
    }
    throw error
  }

  if (data?.status === 'triggered') {
    return `triggered run_id=${data.run_id} callback expected`
  }

  return `verified ${data.verified}/${data.pending} correct ${data.correct} pnl ${(data.total_pnl_pct * 100).toFixed(1)}% arf ${data.arf_updated}`
}

export async function expectedVerifyProducerRunId(runDate: string, idempotencyKey: string): Promise<string> {
  const digest = await crypto.subtle.digest('SHA-256', new TextEncoder().encode(idempotencyKey))
  const shortHash = Array.from(new Uint8Array(digest))
    .map((value) => value.toString(16).padStart(2, '0'))
    .join('')
    .slice(0, 12)
  return `verify-${runDate.replaceAll('/', '-')}-${shortHash}`
}

export async function runVerifyV2Repair(
  env: Bindings,
  runDate?: string,
  options: { resumeWaiting?: boolean } = {},
): Promise<string> {
  const businessDate = String(runDate ?? '').trim()
  if (!/^\d{4}-\d{2}-\d{2}$/.test(businessDate)) {
    throw new Error('verify_v2_repair_run_date_required')
  }
  const opsDb = databaseForDataDomain(env, 'ops')
  const canonicalRunId = `verify-repair:${businessDate}`
  let stage = await enqueuePipelineStage(opsDb, {
    businessDate,
    stage: 'verify_v2',
    runId: canonicalRunId,
  })
  if (!stage.shouldEnqueue && stage.row.status === 'error') {
    stage = await enqueuePipelineStage(opsDb, {
      businessDate,
      stage: 'verify_v2',
      runId: canonicalRunId,
      resumeWaiting: stage.row.canonical_run_id === canonicalRunId,
      adoptRunIdOnResume: stage.row.canonical_run_id !== canonicalRunId,
    })
  } else if (!stage.shouldEnqueue && stage.row.status === 'waiting' && options.resumeWaiting) {
    stage = await enqueuePipelineStage(opsDb, {
      businessDate,
      stage: 'verify_v2',
      runId: canonicalRunId,
      resumeWaiting: true,
      expectedCanonicalRunId: stage.row.canonical_run_id,
    })
  }
  if (!stage.shouldEnqueue) {
    return `verify repair already ${stage.row.status} date=${businessDate} run_id=${stage.row.canonical_run_id}`
  }

  const leaseOwner = `${canonicalRunId}:dispatch:${crypto.randomUUID()}`
  const claimed = await claimPipelineStage(opsDb, {
    businessDate,
    stage: 'verify_v2',
    ownerId: leaseOwner,
    canonicalRunId: stage.row.canonical_run_id,
    leaseSeconds: 120,
  })
  if (!claimed) {
    return `verify repair already claimed date=${businessDate} run_id=${stage.row.canonical_run_id}`
  }
  const idempotencyKey = `verify_v2_repair:${businessDate}:${stage.row.canonical_run_id}`
  const producerRunId = await expectedVerifyProducerRunId(businessDate, idempotencyKey)
  const cursorStored = await setPipelineStageCursorFenced(opsDb, {
    businessDate,
    stage: 'verify_v2',
    canonicalRunId: stage.row.canonical_run_id,
    leaseOwner,
    cursorKey: producerRunId,
  })
  if (!cursorStored) throw new Error('verify_v2_repair_cursor_fence_lost')

  let summary: string
  try {
    summary = await runVerifyV2(env, businessDate, idempotencyKey)
  } catch (error) {
    await markPipelineStageFenced(opsDb, {
      businessDate,
      stage: 'verify_v2',
      canonicalRunId: stage.row.canonical_run_id,
      cursorKey: producerRunId,
      leaseOwner,
      status: 'error',
      error: error instanceof Error ? error.message : String(error),
    })
    throw error
  }
  const finalized = await markPipelineStageFenced(opsDb, {
    businessDate,
    stage: 'verify_v2',
    canonicalRunId: stage.row.canonical_run_id,
    cursorKey: producerRunId,
    leaseOwner,
    status: 'waiting',
  })
  if (!finalized) {
    const callbackWonRace = await opsDb.prepare(`
      SELECT 1 AS ok FROM pipeline_stage_runs
       WHERE business_date=? AND stage='verify_v2'
         AND canonical_run_id=? AND cursor_key=? AND status='success'
    `).bind(businessDate, stage.row.canonical_run_id, producerRunId).first<{ ok: number }>()
    if (!callbackWonRace) throw new Error('verify_v2_repair_finalize_fence_lost')
  }
  return `${summary}; canonical_run_id=${stage.row.canonical_run_id}; producer_run_id=${producerRunId}`
}

export async function runPaperActivePostmarketPromotion(env: Bindings, runDate?: string): Promise<string> {
  requireController(env)

  const res = await controllerFetch(env, '/paper_challenger/postmarket_report', {
    method: 'POST',
    jsonBody: { run_date: runDate || undefined },
    timeoutMs: 60_000,
  })
  if (res.status === 404) {
    return 'SKIP: paper-active postmarket controller route unavailable'
  }
  if (!res.ok) {
    throw new Error(`Controller /paper_challenger/postmarket_report HTTP ${res.status}: ${(await res.text()).slice(0, 200)}`)
  }

  const report = await res.json() as Record<string, unknown>
  const persisted = await recordPaperActivePostmarketReport(env, report)
  return [
    `paper-active-postmarket run_date=${runDate ?? 'latest'}`,
    `candidate_count=${Number(report.candidate_count ?? 0)}`,
    `evaluated=${Number(report.evaluated_count ?? 0)}`,
    `persisted candidates=${persisted.candidates} metrics=${persisted.dailyMetrics} audits=${persisted.auditEvents}`,
  ].join(' ')
}
