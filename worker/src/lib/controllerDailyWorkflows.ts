import type { Bindings } from '../types'
import { twToday } from './dateUtils'
import { paperExecutionNow } from './paperExecutionScope'
import { isTwHoliday, nextTwTradingDate } from './schedulerPolicy'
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
  const maturity = await rollingIcMaturity(env.KV, icData, runDate)
  const summary = summarizeRollingIc(icData, runDate, maturity)
  const alert = rollingIcAlert(icData, runDate, maturity)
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
 * challenger slots without a selected candidate `status=not_serving`.
 * ic_state: ok = every serving model computed; maturing = the rest only wait for the serving version's
 * labels (ROLLING_IC_MATURING_CAUSES) and are still inside their bound (rollingIcMaturity); degraded =
 * any other cause (coverage_low included: ~600 names a day never fall short of min_samples while healthy),
 * a wait past its bound (`<cause>_overdue`) or without the facts to bound it (`<cause>_unbounded`), or no
 * serving model at all.
 */
export const ROLLING_IC_MATURING_CAUSES: readonly string[] = ['date_coverage_low', 'awaiting_labels_for_serving_version']
/** Early upper-bound buffer (sessions) when borrowing a same-contract peer lag for a brand-new model with 0 labels (HC-05 P1-4). */
export const ROLLING_IC_PEER_LAG_EARLY_BUFFER_SESSIONS = 2
/** Per serving model in a maturing cause: trading sessions since the serving version's first prediction date
 * (`elapsed`) against min_dates + the measured label lag (`limit`), or peer_lag + 2 while awaiting first labels. */
export type RollingIcMaturity = Record<string, { elapsed: number; limit: number; source?: 'self' | 'cohort_peer' }>
type RollingIcState = { serving: [string, any][]; computed: [string, any][]; notServing: number
  state: 'ok' | 'maturing' | 'degraded'; causes: Map<string, string> }

/** Trading sessions d with start < d <= end (weekends and holiday KV / TWSE schedule excluded, isTwHoliday). */
async function twSessionsBetween(kv: KVNamespace, start: string, end: string, memo: Map<string, boolean>): Promise<number> {
  let sessions = 0
  const last = Date.parse(`${end}T00:00:00Z`)
  for (let t = Date.parse(`${start}T00:00:00Z`) + 86400_000, days = 0; t <= last && days < 400; t += 86400_000, days++) {
    const day = new Date(t)
    if (day.getUTCDay() === 0 || day.getUTCDay() === 6) continue
    const iso = day.toISOString().slice(0, 10)
    if (!memo.has(iso)) memo.set(iso, await isTwHoliday(kv, iso))
    if (!memo.get(iso)) sessions++
  }
  return sessions
}

/**
 * Bounds each maturing wait with D1 facts the controller returns (serving_version_coverage): the serving
 * version's first prediction date and the model's newest label lag sample (prediction_date -> known_date).
 * When a brand-new model name has no own label_lag_sample yet, borrows cohort_label_lag_sample from a
 * same-contract serving peer with a tighter early upper bound (`peer_lag + 2` sessions) until its first
 * label arrives. Missing both facts (or an old controller response without cohort_label_lag_sample) leaves
 * the model out so it reads as `<cause>_unbounded`.
 */
export async function rollingIcMaturity(kv: KVNamespace | undefined, icData: any, runDate?: string): Promise<RollingIcMaturity> {
  const out: RollingIcMaturity = {}
  if (!kv) return out
  const end = /^\d{4}-\d{2}-\d{2}$/.test(runDate ?? '') ? runDate! : new Date(Date.now() + 8 * 3600_000).toISOString().slice(0, 10)
  const memo = new Map<string, boolean>()
  const isDate = (v: unknown): v is string => typeof v === 'string' && /^\d{4}-\d{2}-\d{2}$/.test(v)
  for (const [name, value] of Object.entries(icData?.per_model_ic || {}) as [string, any][]) {
    if (value?.status === 'computed' || value?.status === 'not_serving' || !ROLLING_IC_MATURING_CAUSES.includes(value?.root_cause)) continue
    const coverage = value?.serving_version_coverage
    const ownSample = coverage?.label_lag_sample
    const peerSample = coverage?.cohort_label_lag_sample
    const hasOwnSample = isDate(ownSample?.prediction_date) && isDate(ownSample?.known_date)
    const hasPeerSample = !hasOwnSample && isDate(peerSample?.prediction_date) && isDate(peerSample?.known_date)
    const sample = hasOwnSample ? ownSample : hasPeerSample ? peerSample : null
    const minDates = value?.evaluation_contract?.min_dates ?? icData?.min_dates
    if (!isDate(coverage?.first_prediction_date) || !sample || !Number.isSafeInteger(minDates)) continue
    try {
      const elapsed = await twSessionsBetween(kv, coverage.first_prediction_date, end, memo)
      const lag = await twSessionsBetween(kv, sample.prediction_date, sample.known_date, memo)
      const labelledDates = Number.isSafeInteger(coverage?.labelled_dates) ? coverage.labelled_dates : 0
      const limit = hasPeerSample && labelledDates === 0
        ? lag + ROLLING_IC_PEER_LAG_EARLY_BUFFER_SESSIONS
        : minDates + lag
      out[name] = { elapsed, limit, ...(hasPeerSample ? { source: 'cohort_peer' as const } : {}) }
    } catch {
      // unbounded: the summary and alert report it as degraded
    }
  }
  return out
}

function rollingIcState(icData: any, maturity: RollingIcMaturity = {}): RollingIcState {
  const entries = Object.entries(icData?.per_model_ic || {}) as [string, any][]
  const serving = entries.filter(([, value]) => value?.status !== 'not_serving')
  const computed = serving.filter(([, value]) => value?.status === 'computed')
  const causes = new Map<string, string>()
  let degraded = serving.length === 0, maturing = false
  for (const [name, value] of serving) {
    if (value?.status === 'computed') continue
    const cause = summaryToken(value?.root_cause || value?.status || 'unknown')
    const bound = maturity[name]
    if (!ROLLING_IC_MATURING_CAUSES.includes(cause)) { degraded = true; causes.set(name, cause); continue }
    if (!bound) { degraded = true; causes.set(name, `${cause}_unbounded`); continue }
    if (bound.elapsed > bound.limit) { degraded = true; causes.set(name, `${cause}_overdue`); continue }
    maturing = true
    causes.set(name, cause)
  }
  return { serving, computed, notServing: entries.length - serving.length, causes,
    state: degraded ? 'degraded' : maturing ? 'maturing' : 'ok' }
}

/** `(3/10d,7/15s)`: labelled serving dates against min_dates, sessions since the serving version's first
 * prediction date against its bound; each part only when known. */
function maturityProgress(value: any, bound?: { elapsed: number; limit: number }): string {
  const have = value?.n_dates, need = value?.evaluation_contract?.min_dates
  const parts = [
    Number.isSafeInteger(have) && Number.isSafeInteger(need) ? `${have}/${need}d` : '',
    bound ? `${bound.elapsed}/${bound.limit}s` : '',
  ].filter(Boolean)
  return parts.length ? `(${parts.join(',')})` : ''
}

/**
 * The alert when no serving model has an IC or any serving model is degraded (also while others compute);
 * null otherwise. `signature` (state + each pending model's effective cause, never counts that move daily)
 * keys the once-per-event marker, so a wait that turns overdue is a new event.
 */
export function rollingIcAlert(icData: any, runDate?: string, maturity: RollingIcMaturity = {}): { signature: string; message: string } | null {
  const { serving, computed, state, causes } = rollingIcState(icData, maturity)
  if (computed.length > 0 && state !== 'degraded') return null
  const pending = serving.filter(([, value]) => value?.status !== 'computed')
    .map(([name, value]) => [summaryToken(name), causes.get(name) ?? 'unknown', maturityProgress(value, maturity[name])])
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

export function summarizeRollingIc(icData: any, runDate?: string, maturity: RollingIcMaturity = {}): string {
  const entries = Object.entries(icData?.per_model_ic || {}) as [string, any][]
  const { serving, computed, notServing, state, causes } = rollingIcState(icData, maturity)
  const rootCauses: Record<string, number> = {}
  const uncomputed: string[] = []
  for (const [name, value] of serving) {
    if (value?.status === 'computed') continue
    const cause = causes.get(name) ?? 'unknown'
    rootCauses[cause] = (rootCauses[cause] ?? 0) + 1
    const progress = ROLLING_IC_MATURING_CAUSES.some((base) => cause.startsWith(base)) ? maturityProgress(value, maturity[name]) : ''
    uncomputed.push(`${summaryToken(name)}=${cause}${progress}`)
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

export type R33AutoPromotionNotification = 'none' | 'alert' | 'critical'

export const R33_AUTO_PROMO_CALLBACK_TIMEOUT_SECONDS = 45 * 60
export const R33_AUTO_PROMO_DISPATCH_TIMEOUT_MS = 60_000
export const R33_AUTO_PROMO_STATUS_TIMEOUT_MS = 15_000

export interface R33AutoPromotionOutcome {
  rawStatus: string
  normalizedStatus: string
  schedulerStatus: 'success' | 'skipped' | 'error'
  notification: R33AutoPromotionNotification
  cohortId: string | null
  mode: string | null
  reason: string | null
  summary: string
}

export interface R33AutoPromotionRehearsal {
  assume_live_cohort?: string
  cohort_id?: string
}

export interface R33AutoPromotionOptions {
  rehearsal?: R33AutoPromotionRehearsal
  schedulerTicketId?: string
  schedulerRunId?: string
  dispatchTimeoutMs?: number
  statusTimeoutMs?: number
  callbackTimeoutSeconds?: number
}

export interface R33AutoPromotionStatusProbe {
  ok: boolean
  controllerStatus: string
  cohortId: string | null
  mode: string | null
  reason: string | null
}

const R33_AUTO_PROMO_ASYNC_DISPATCH_STATUSES = new Set([
  'triggered',
  'dispatched',
  'accepted',
  'spawned',
])

const R33_AUTO_PROMO_NON_ALERT_SKIP_STATUSES = new Set([
  'off',
  'noop',
  'no_op',
  'idle',
  'no_candidate',
  'up_to_date',
  'already_decided',
  'already_running',
])

const R33_AUTO_PROMO_NON_ALERT_SUCCESS_STATUSES = new Set([
  'verified',
  'dry_run',
  'applied_unverified',
  'applied',
])

const R33_AUTO_PROMO_CRITICAL_STATUSES = new Set([
  'rollback_failed',
  'critical',
])

const R33_AUTO_PROMO_ALERT_STATUSES = new Set([
  'hold',
  'held',
  'rollback',
  'rolled_back',
  'rolling_back',
  'inconclusive',
  'halted_by_kill_switch',
  'lock_lost',
  'drift',
  'fail_attributable',
  'error',
  'failed',
])

const R33_AUTO_PROMO_TERMINAL_STATES = new Set(['success', 'error', 'blocked', 'skipped'])

function safeR33Token(value: unknown, fallback = 'none'): string {
  const cleaned = String(value ?? '').trim().replace(/[^A-Za-z0-9.:_-]/g, '_').slice(0, 80)
  return cleaned || fallback
}

function safeNonAlertToken(value: unknown, fallback = 'none'): string {
  const token = safeR33Token(value, fallback)
  return classifySchedulerSummary(`r33-auto-promotion ${token}`) === 'success' ? token : 'redacted'
}

function extractR33Reason(data: Record<string, unknown>, rawStatus: string): string | null {
  for (const key of ['hold_reason', 'rollback_reason', 'reason', 'error', 'detail']) {
    const val = data[key]
    if (typeof val === 'string' && val.trim()) return val.trim()
  }
  if (rawStatus.toLowerCase().startsWith('hold:') && rawStatus.length > 5) {
    return rawStatus.slice(5).trim() || null
  }
  return null
}

function isControllerTimeoutError(error: unknown): boolean {
  if (!error || typeof error !== 'object') return false
  const name = 'name' in error ? String((error as { name?: unknown }).name ?? '') : ''
  if (name === 'TimeoutError' || name === 'AbortError') return true
  const msg = error instanceof Error ? error.message : String(error)
  return /\b(timed?\s*out|timeout|aborted)\b/i.test(msg)
}

/**
 * Best-effort single read of controller `GET /r33/auto_promotion/status` used when dispatch or
 * async callback times out (SPEC §14-7 / board#843 F1). Never throws.
 */
export async function probeR33AutoPromotionStatus(
  env: Bindings,
  timeoutMs = R33_AUTO_PROMO_STATUS_TIMEOUT_MS,
): Promise<R33AutoPromotionStatusProbe> {
  try {
    const res = await controllerFetch(env, '/r33/auto_promotion/status', {
      method: 'GET',
      headers: opsCorrelationHeaders(),
      timeoutMs,
    })
    if (!res.ok) {
      return {
        ok: false,
        controllerStatus: `status_probe_http_${res.status}`,
        cohortId: null,
        mode: null,
        reason: `status_http_${res.status}`,
      }
    }
    const parsed = await res.json().catch(() => null)
    if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed)) {
      return {
        ok: false,
        controllerStatus: 'status_probe_invalid_json',
        cohortId: null,
        mode: null,
        reason: 'status_invalid_json',
      }
    }
    const data = parsed as Record<string, unknown>
    const record = data.record && typeof data.record === 'object' && !Array.isArray(data.record)
      ? data.record as Record<string, unknown>
      : null
    const receipts = data.receipts && typeof data.receipts === 'object' && !Array.isArray(data.receipts)
      ? data.receipts as Record<string, unknown>
      : null
    const rawStatus = [data.status, record?.status, receipts?.decision_status]
      .find((value) => typeof value === 'string' && value.trim().length > 0) as string | undefined
    const cohortId = [data.cohort_id, record?.cohort_id]
      .find((value) => typeof value === 'string' && value.trim().length > 0) as string | undefined
    const mode = typeof data.mode === 'string' && data.mode.trim() ? data.mode.trim() : null
    const reason = (record && extractR33Reason(record, String(record.status ?? '')))
      ?? extractR33Reason(data, rawStatus ?? '')
    return {
      ok: true,
      controllerStatus: rawStatus ? rawStatus.trim() : 'idle',
      cohortId: cohortId ? cohortId.trim() : null,
      mode,
      reason,
    }
  } catch (error) {
    const msg = error instanceof Error ? error.message : String(error)
    return {
      ok: false,
      controllerStatus: 'status_probe_unreachable',
      cohortId: null,
      mode: null,
      reason: safeR33Token(msg, 'status_probe_failed'),
    }
  }
}

export function formatR33ControllerTimeoutSummary(input: {
  asOf: string
  runId: string
  probe: R33AutoPromotionStatusProbe
  fallbackReason: string
}): string {
  const safeCohort = safeR33Token(input.probe.cohortId, 'none')
  const safeMode = safeR33Token(input.probe.mode, 'unknown')
  const safeRunId = safeR33Token(input.runId, 'unknown')
  const safeControllerStatus = safeR33Token(input.probe.controllerStatus, 'unknown')
  const safeReason = safeR33Token(input.probe.reason ?? input.fallbackReason, input.fallbackReason)
  return `r33-auto-promotion status=error outcome=controller_timeout cohort=${safeCohort} mode=${safeMode} as_of=${input.asOf} run_id=${safeRunId} controller_status=${safeControllerStatus} reason=${safeReason}`
}

/**
 * Pure status classifier for controller R33 auto-promotion outcomes (SPEC §4, §5 P3 AP-7b, §14).
 *
 * - `verified` / `off` / `dry_run` / `applied_unverified` / `wait` / `noop` / `already_running`: no operator alert.
 * - `hold` / `rollback` / `inconclusive` / `halted_by_kill_switch` / `lock_lost` / unknown: alert (`status=error`).
 * - `rollback_failed` / `critical`: critical alert (`status=error severity=critical`, bypasses daily dedup).
 */
export function classifyR33AutoPromotionOutcome(
  data: Record<string, unknown> | null | undefined,
  asOf: string,
): R33AutoPromotionOutcome {
  const payload = data && typeof data === 'object' && !Array.isArray(data) ? data : {}
  const rawStatus = typeof payload.status === 'string' ? payload.status.trim() : ''
  const lower = rawStatus.toLowerCase()
  const cohortId = typeof payload.cohort_id === 'string' && payload.cohort_id.trim()
    ? payload.cohort_id.trim()
    : null
  const mode = typeof payload.mode === 'string' && payload.mode.trim()
    ? payload.mode.trim()
    : null
  const reason = extractR33Reason(payload, rawStatus)
  const isCriticalSeverity = String(payload.severity ?? '').trim().toLowerCase() === 'critical'

  if (lower === 'wait') {
    const safeCohort = safeNonAlertToken(cohortId, 'none')
    const safeMode = safeNonAlertToken(mode, 'unknown')
    const reasonPart = reason ? ` reason=${safeNonAlertToken(reason, 'unspecified')}` : ''
    // Daily poll completed cleanly with no action yet; settle ticket as terminal `skipped`
    // (sync HTTP tickets cannot transition `running -> queued`, which `status=waiting` maps to).
    const summary = `status=skipped r33-auto-promotion outcome=wait cohort=${safeCohort} mode=${safeMode} as_of=${asOf}${reasonPart}`
    return {
      rawStatus,
      normalizedStatus: 'wait',
      schedulerStatus: 'skipped',
      notification: 'none',
      cohortId,
      mode,
      reason,
      summary: classifySchedulerSummary(summary) === 'skipped'
        ? summary
        : `status=skipped r33-auto-promotion outcome=wait as_of=${asOf}`,
    }
  }

  if (R33_AUTO_PROMO_NON_ALERT_SKIP_STATUSES.has(lower)) {
    const safeOutcome = safeNonAlertToken(lower, 'off')
    const safeMode = safeNonAlertToken(mode ?? (lower === 'off' ? 'off' : 'unknown'), 'off')
    const reasonPart = reason ? ` reason=${safeNonAlertToken(reason, 'unspecified')}` : ''
    const summary = `status=skipped r33-auto-promotion outcome=${safeOutcome} mode=${safeMode} as_of=${asOf}${reasonPart}`
    return {
      rawStatus,
      normalizedStatus: lower,
      schedulerStatus: 'skipped',
      notification: 'none',
      cohortId,
      mode: mode ?? (lower === 'off' ? 'off' : null),
      reason,
      summary: classifySchedulerSummary(summary) === 'skipped'
        ? summary
        : `status=skipped r33-auto-promotion outcome=${safeOutcome} as_of=${asOf}`,
    }
  }

  if (R33_AUTO_PROMO_NON_ALERT_SUCCESS_STATUSES.has(lower)) {
    const safeOutcome = safeNonAlertToken(lower, 'verified')
    const safeCohort = safeNonAlertToken(cohortId, 'none')
    const safeMode = safeNonAlertToken(mode ?? (lower === 'dry_run' ? 'dry_run' : 'on'), 'on')
    const summary = `r33-auto-promotion outcome=${safeOutcome} cohort=${safeCohort} mode=${safeMode} as_of=${asOf}`
    return {
      rawStatus,
      normalizedStatus: lower,
      schedulerStatus: 'success',
      notification: 'none',
      cohortId,
      mode,
      reason,
      summary: classifySchedulerSummary(summary) === 'success'
        ? summary
        : `r33-auto-promotion outcome=${safeOutcome} as_of=${asOf}`,
    }
  }

  const isHoldPrefix = lower.startsWith('hold:')
  const normalizedStatus = isHoldPrefix
    ? 'hold'
    : R33_AUTO_PROMO_CRITICAL_STATUSES.has(lower) || R33_AUTO_PROMO_ALERT_STATUSES.has(lower)
      ? lower
      : 'unknown_status'
  const notification: R33AutoPromotionNotification =
    R33_AUTO_PROMO_CRITICAL_STATUSES.has(normalizedStatus) || isCriticalSeverity
      ? 'critical'
      : 'alert'
  const safeOutcome = safeR33Token(normalizedStatus, 'unknown_status')
  const safeCohort = safeR33Token(cohortId, 'none')
  const safeMode = safeR33Token(mode, 'unknown')
  const safeReason = safeR33Token(
    reason ?? (normalizedStatus === 'unknown_status' ? (rawStatus || 'missing_status') : 'unspecified'),
    'unspecified',
  )
  const severityPart = notification === 'critical' ? ' severity=critical' : ''
  const summary = `r33-auto-promotion status=error${severityPart} outcome=${safeOutcome} cohort=${safeCohort} mode=${safeMode} as_of=${asOf} reason=${safeReason}`

  return {
    rawStatus,
    normalizedStatus,
    schedulerStatus: 'error',
    notification,
    cohortId,
    mode,
    reason,
    summary,
  }
}

/**
 * Worker admin task `r33-auto-promotion` (Card #843 / SPEC §4, §5 P3 AP-7b, §14-1, §14-7, §14-8).
 * Dispatches controller `POST /r33/auto_promotion/run` asynchronously (Cloud Run Job + 202 + run_id):
 *
 * - 202 (or async dispatch status) -> enqueues a 45-minute `r33_auto_promotion_timeout_check`
 *   on `UPDATE_QUEUE` and returns `status=triggered ... callback expected` so the scheduler ticket
 *   stays `triggered` until `/api/admin/scheduler-callback` closes it.
 * - `already_running` (200/202/409) -> does not resend, settles `skipped`, 0 alerts.
 * - HTTP timeout -> sends ONCE (never retries), probes `GET /r33/auto_promotion/status`, throws
 *   `outcome=controller_timeout` with the probed status (distinct from `controller_unreachable`).
 * - Synchronous 200 terminal outcomes (`off`, `verified`, `hold`, `rollback_failed`, etc.) ->
 *   classified fail-closed via `classifyR33AutoPromotionOutcome`.
 */
export async function runR33AutoPromotion(
  env: Bindings,
  asOf?: string,
  options: R33AutoPromotionOptions = {},
): Promise<string> {
  requireController(env)
  if (asOf && !/^\d{4}-\d{2}-\d{2}$/.test(asOf)) {
    throw new Error(`r33-auto-promotion status=error outcome=invalid_as_of as_of=${safeR33Token(asOf)}`)
  }
  const resolvedAsOf = asOf ?? twToday()
  const dispatchRunId = options.schedulerRunId || `r33-auto-promotion-${resolvedAsOf}-${crypto.randomUUID().slice(0, 8)}`
  const jsonBody: Record<string, unknown> = {
    as_of: resolvedAsOf,
    run_id: dispatchRunId,
    callback_task: 'r33-auto-promotion',
    ...(options.schedulerTicketId ? { scheduler_ticket_id: options.schedulerTicketId } : {}),
    ...(options.schedulerRunId ? { scheduler_run_id: options.schedulerRunId } : {}),
  }
  const rehearsalAssumeLive = options.rehearsal?.assume_live_cohort?.trim() || undefined
  const rehearsalCohortId = options.rehearsal?.cohort_id?.trim() || undefined
  if (rehearsalAssumeLive || rehearsalCohortId) {
    jsonBody.rehearsal = {
      ...(rehearsalAssumeLive ? { assume_live_cohort: rehearsalAssumeLive } : {}),
      ...(rehearsalCohortId ? { cohort_id: rehearsalCohortId } : {}),
    }
  }

  let res: Response
  try {
    res = await controllerFetch(env, '/r33/auto_promotion/run', {
      method: 'POST',
      headers: opsCorrelationHeaders(),
      jsonBody,
      timeoutMs: options.dispatchTimeoutMs ?? R33_AUTO_PROMO_DISPATCH_TIMEOUT_MS,
    })
  } catch (error) {
    if (isControllerTimeoutError(error)) {
      const probe = await probeR33AutoPromotionStatus(env, options.statusTimeoutMs ?? R33_AUTO_PROMO_STATUS_TIMEOUT_MS)
      throw new Error(formatR33ControllerTimeoutSummary({
        asOf: resolvedAsOf,
        runId: dispatchRunId,
        probe,
        fallbackReason: 'dispatch_timeout',
      }))
    }
    const msg = error instanceof Error ? error.message : String(error)
    throw new Error(`r33-auto-promotion status=error outcome=controller_unreachable as_of=${resolvedAsOf} run_id=${safeR33Token(dispatchRunId, 'unknown')} reason=${safeR33Token(msg)}`)
  }

  const text = await res.text().catch(() => '')
  let parsedJson: Record<string, unknown> | null = null
  try {
    const parsed = text ? JSON.parse(text) : null
    if (parsed && typeof parsed === 'object' && !Array.isArray(parsed)) {
      parsedJson = parsed as Record<string, unknown>
    }
  } catch {
    parsedJson = null
  }

  // SPEC §14-7: an already-running job returns `already_running` (HTTP 200/202/409); do not resend or alert.
  const rawStatus = typeof parsedJson?.status === 'string' ? parsedJson.status.trim().toLowerCase() : ''
  if (rawStatus === 'already_running' && (res.ok || res.status === 409)) {
    const existingRunId = typeof parsedJson?.run_id === 'string' && parsedJson.run_id.trim()
      ? parsedJson.run_id.trim()
      : dispatchRunId
    const safeRunId = safeNonAlertToken(existingRunId, 'unknown')
    const safeMode = safeNonAlertToken(parsedJson?.mode, 'unknown')
    return `status=skipped r33-auto-promotion outcome=already_running mode=${safeMode} as_of=${resolvedAsOf} run_id=${safeRunId}`
  }

  if (!res.ok) {
    throw new Error(
      `r33-auto-promotion status=error outcome=controller_http_${res.status} as_of=${resolvedAsOf} run_id=${safeR33Token(dispatchRunId, 'unknown')} reason=${safeR33Token(text.slice(0, 200), 'http_error')}`,
    )
  }

  if (!parsedJson) {
    throw new Error(`r33-auto-promotion status=error outcome=controller_invalid_json as_of=${resolvedAsOf} run_id=${safeR33Token(dispatchRunId, 'unknown')}`)
  }

  // SPEC §14-7: async Cloud Run Job dispatch (HTTP 202 + run_id, or 200 with triggered/dispatched/accepted/spawned).
  if (res.status === 202 || R33_AUTO_PROMO_ASYNC_DISPATCH_STATUSES.has(rawStatus)) {
    const returnedRunId = typeof parsedJson.run_id === 'string' ? parsedJson.run_id.trim() : ''
    if (!returnedRunId) {
      throw new Error(`r33-auto-promotion status=error outcome=dispatch_receipt_missing as_of=${resolvedAsOf} run_id=${safeR33Token(dispatchRunId, 'unknown')} reason=missing_run_id`)
    }
    const executionId = typeof parsedJson.execution_id === 'string' && parsedJson.execution_id.trim()
      ? parsedJson.execution_id.trim()
      : undefined
    const delaySeconds = Math.max(
      1,
      Math.floor(options.callbackTimeoutSeconds ?? R33_AUTO_PROMO_CALLBACK_TIMEOUT_SECONDS),
    )
    if (env.UPDATE_QUEUE?.send) {
      await env.UPDATE_QUEUE.send({
        type: 'r33_auto_promotion_timeout_check',
        cursor: 0,
        triggerTime: resolvedAsOf,
        runId: returnedRunId,
        schedulerTicketId: options.schedulerTicketId,
        schedulerRunId: options.schedulerRunId,
      }, { delaySeconds }).catch((queueErr) => {
        console.warn(`[r33-auto-promotion] callback timeout watchdog enqueue failed run_id=${returnedRunId}:`, queueErr)
      })
    }
    const safeRunId = safeNonAlertToken(returnedRunId, 'unknown')
    const execPart = executionId ? ` execution_id=${safeNonAlertToken(executionId, 'unknown')}` : ''
    return `status=triggered r33-auto-promotion outcome=triggered run_id=${safeRunId}${execPart} as_of=${resolvedAsOf} callback expected`
  }

  const outcome = classifyR33AutoPromotionOutcome(parsedJson, resolvedAsOf)
  if (outcome.notification !== 'none') {
    throw new Error(outcome.summary)
  }
  return outcome.summary
}

/**
 * 45-minute delayed callback watchdog for `r33-auto-promotion` (SPEC §14-7 / board#843 F1).
 * If `/api/admin/scheduler-callback` has not settled the ticket/run within 45 minutes, probes
 * `GET /r33/auto_promotion/status` once, settles the open ticket as `error`, and logs
 * `outcome=controller_timeout` so `operatorAlert` reports the current controller state.
 */
export async function checkR33AutoPromotionCallbackTimeout(
  env: Bindings,
  msg: {
    triggerTime: string
    runId?: string
    schedulerTicketId?: string
    schedulerRunId?: string
  },
  options: { statusTimeoutMs?: number } = {},
): Promise<{ timedOut: boolean; reason: string; summary?: string }> {
  const asOf = String(msg.triggerTime ?? '').slice(0, 10) || twToday()
  const runId = String(msg.runId ?? msg.schedulerRunId ?? '').trim() || `r33-auto-promotion-${asOf}`
  const ticketId = String(msg.schedulerTicketId ?? '').trim()
  const schedulerRunId = String(msg.schedulerRunId ?? '').trim()

  if (ticketId && schedulerRunId) {
    try {
      const opsDb = databaseForDataDomain(env, 'ops')
      const ticket = await opsDb.prepare(`
        SELECT status FROM scheduler_execution_tickets_v1
         WHERE ticket_id=? AND run_id=? AND task='r33-auto-promotion'
         LIMIT 1
      `).bind(ticketId, schedulerRunId).first<{ status: string }>()
      if (ticket && R33_AUTO_PROMO_TERMINAL_STATES.has(ticket.status)) {
        return { timedOut: false, reason: `ticket_already_${ticket.status}` }
      }
    } catch (error) {
      console.warn(`[r33-auto-promotion] timeout watchdog ticket check failed ticket=${ticketId}:`, error)
    }
  }

  try {
    const existingLog = await env.KV.get(`scheduler:run:r33-auto-promotion:${asOf}`, 'json') as {
      status?: string
      run_id?: string
    } | null
    if (
      existingLog
      && (!existingLog.run_id || existingLog.run_id === runId || existingLog.run_id === schedulerRunId)
      && typeof existingLog.status === 'string'
      && R33_AUTO_PROMO_TERMINAL_STATES.has(existingLog.status)
    ) {
      return { timedOut: false, reason: `run_log_already_${existingLog.status}` }
    }
  } catch (error) {
    console.warn(`[r33-auto-promotion] timeout watchdog KV check failed date=${asOf}:`, error)
  }

  const probe = await probeR33AutoPromotionStatus(env, options.statusTimeoutMs ?? R33_AUTO_PROMO_STATUS_TIMEOUT_MS)
  const summary = formatR33ControllerTimeoutSummary({
    asOf,
    runId,
    probe,
    fallbackReason: 'callback_timeout_45m',
  })

  if (ticketId && schedulerRunId) {
    try {
      const { updateSchedulerExecutionTicket } = await import('./schedulerExecutionTickets')
      await updateSchedulerExecutionTicket(databaseForDataDomain(env, 'ops'), {
        ticketId,
        runId: schedulerRunId,
        status: 'error',
        authority: 'durable_queue',
        summary,
        error: summary,
      })
    } catch (error) {
      console.warn(`[r33-auto-promotion] timeout watchdog ticket settle failed ticket=${ticketId}:`, error)
    }
  }

  const { logSchedulerRunResult } = await import('./schedulerRunLogger')
  await logSchedulerRunResult(env.KV, 'r33-auto-promotion', {
    status: 'error',
    summary,
    error: summary,
    duration_ms: R33_AUTO_PROMO_CALLBACK_TIMEOUT_SECONDS * 1000,
    run_id: runId,
    run_date: asOf,
  }, env)

  return { timedOut: true, reason: 'callback_timeout_45m', summary }
}
