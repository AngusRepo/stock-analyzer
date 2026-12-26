/**
 * HL1-1#B2: monthly FinLab revenue release (Wei 11/23, D1-D7).
 *
 * Scheduler job `finlab-revenue-monthly` (trading days TW 18:40 and 20:40). From the 10th on it dispatches
 * one FinLab Modal run with `monthly_release_asof=true`; the remote tool resolves FinLab's index date itself
 * (the latest revenue date in [1st of the month, run date]), checks coverage and idempotency before it
 * writes, and writes canonical_revenue_monthly for that one date only (write_d1=false: no macro context,
 * external evidence or runtime tables).
 *
 * The run has its own callback task and run ids (`finlab-revenue-YYYYMMDD-s{slot}-d{n}`, never -daily-/-3y-),
 * so the daily FinLab head, fence, completion outbox, evening chain and long-sequence refresh never see it.
 * Its dispatches live in KV `finlab-revenue-monthly:state:<YYYY-MM>`; the callback fence reads that, not the
 * scheduler head that every tick overwrites.
 *
 * Every failure is logged as an error (the scheduler run logger alerts once per task and day). Ingestion
 * and scheduling constants here are reliability knobs, not trading decisions (plan §3): no KV entry.
 */
import type { Bindings } from '../types'
import { databaseForDataDomain } from './dataDomainRegistry'
import { controllerFetch } from './controllerClient'
import { nextTwTradingDate } from './schedulerPolicy'

export const FINLAB_REVENUE_MONTHLY_TASK = 'finlab-revenue-monthly'
/** Index day and the next two trading days, two slots each; after that the manual HL1-1#C path. */
export const REVENUE_MONTHLY_MAX_DISPATCHES = 6
/** A run takes about 3 minutes (11/18 -02: 173 s); no terminal callback after 30 minutes means it was lost. */
export const REVENUE_MONTHLY_IN_FLIGHT_MS = 30 * 60_000
/** D4: same threshold as the tool's coverage gate (25 months moved at most -1.2%). */
export const REVENUE_MONTHLY_COVERAGE_MIN_PERCENT = 97
/** Modal stops the run and reports after this; the 21:45 daily FinLab run shares the one container. */
export const REVENUE_MONTHLY_CAPTURE_DEADLINE_SECONDS = 1500
export const REVENUE_MONTHLY_LANES = 'revenue,emerging_revenue_diversity'
export const REVENUE_MONTHLY_DATASET = 'canonical_revenue_monthly'
export const REVENUE_MONTHLY_SOURCES = { listed: 'finlab.monthly_revenue', rotc: 'finlab.rotc_monthly_revenue' } as const
const STATE_TTL_SECONDS = 120 * 86400
const PLATFORM_RETRY_DELAYS_MS = [5_000, 10_000]

type SourceCounts = Record<string, number>
export type RevenueMonthCounts = Record<string, SourceCounts>

export interface RevenueMonthlyDispatch {
  run_id: string
  run_date: string
  slot: 1 | 2
  dispatched_at: string
  function_call_id?: string
  rehearsal?: boolean
  started_at?: string
  finished_at?: string
  outcome?: string
}

export interface RevenueMonthlyState {
  month: string
  dispatches: RevenueMonthlyDispatch[]
  active: RevenueMonthlyDispatch | null
  completed?: { run_id: string | null; revenue_month: string; at: string }
}

export interface RevenueMonthlyOptions {
  nowMs?: number
  runDate?: string
  dryRun?: boolean
  rehearsal?: boolean
  force?: boolean
  showBody?: boolean
  platformRetryDelaysMs?: number[]
}

function twClock(nowMs: number): { date: string; hour: number } {
  const tw = new Date(nowMs + 8 * 3600_000)
  return { date: tw.toISOString().slice(0, 10), hour: tw.getUTCHours() }
}

export function revenueMonthWindow(runDate: string): { previousMonthStart: string; monthStart: string; month: string } {
  if (!/^\d{4}-\d{2}-\d{2}$/.test(runDate)) throw new Error(`finlab-revenue-monthly run date must be YYYY-MM-DD: ${runDate}`)
  const year = Number(runDate.slice(0, 4))
  const month = Number(runDate.slice(5, 7))
  const previous = month === 1 ? `${year - 1}-12` : `${year}-${String(month - 1).padStart(2, '0')}`
  return { previousMonthStart: `${previous}-01`, monthStart: `${runDate.slice(0, 7)}-01`, month: runDate.slice(0, 7) }
}

export function meetsRevenueCoverage(rows: number, previousRows: number): boolean {
  return rows * 100 >= previousRows * REVENUE_MONTHLY_COVERAGE_MIN_PERCENT
}

/**
 * SEARCH canonical_revenue_monthly USING INDEX idx_canonical_revenue_month_stock (revenue_month>? AND
 * revenue_month<?): the previous and the current month's index dates, about 2 x 2.4k rows.
 */
export const REVENUE_MONTH_COUNTS_SQL = `SELECT revenue_month, source, COUNT(*) AS n
  FROM canonical_revenue_monthly
 WHERE revenue_month >= ? AND revenue_month <= ?
 GROUP BY revenue_month, source`

/** SEARCH ... USING INDEX idx_canonical_revenue_month_stock (revenue_month=?): one index date. */
export const REVENUE_READBACK_SQL = `SELECT source, as_of_date, COUNT(*) AS n
  FROM canonical_revenue_monthly
 WHERE revenue_month = ?
 GROUP BY source, as_of_date`

// Card #955 Batch 955-b3 (Phase 1 PG-native SQL — additive, not wired into live execution).
// Shared table: market.canonical_revenue_monthly (read-only).
export const REVENUE_MONTH_COUNTS_PG_SQL = `SELECT revenue_month, source, COUNT(*) AS n
  FROM market.canonical_revenue_monthly
 WHERE revenue_month >= $1 AND revenue_month <= $2
 GROUP BY revenue_month, source`

export const REVENUE_READBACK_PG_SQL = `SELECT source, as_of_date, COUNT(*) AS n
  FROM market.canonical_revenue_monthly
 WHERE revenue_month = $1
 GROUP BY source, as_of_date`

async function readRevenueMonthCounts(env: Bindings, from: string, to: string): Promise<RevenueMonthCounts> {
  const { results } = await databaseForDataDomain(env, 'market').prepare(REVENUE_MONTH_COUNTS_SQL)
    .bind(from, to).all<{ revenue_month: string; source: string; n: number }>()
  const counts: RevenueMonthCounts = {}
  for (const row of results ?? []) {
    const month = String(row.revenue_month).slice(0, 10)
    counts[month] = { ...(counts[month] ?? {}), [String(row.source)]: Number(row.n ?? 0) }
  }
  return counts
}

export interface RevenueIngestion {
  current: string | null
  previous: string | null
  ingested: boolean
  rows: { listed: number; rotc: number }
  previousRows: { listed: number; rotc: number }
}

/** Same rule as the tool's already_materialized gate: every source at >= 97% of its previous index rows. */
export function assessRevenueIngestion(counts: RevenueMonthCounts, monthStart: string): RevenueIngestion {
  const months = Object.keys(counts).sort()
  const current = months.filter((month) => month >= monthStart).pop() ?? null
  const previous = months.filter((month) => month < monthStart).pop() ?? null
  const pick = (month: string | null) => ({
    listed: month ? counts[month]?.[REVENUE_MONTHLY_SOURCES.listed] ?? 0 : 0,
    rotc: month ? counts[month]?.[REVENUE_MONTHLY_SOURCES.rotc] ?? 0 : 0,
  })
  const rows = pick(current)
  const previousRows = pick(previous)
  const ingested = Boolean(current) && (['listed', 'rotc'] as const)
    .every((key) => rows[key] > 0 && meetsRevenueCoverage(rows[key], previousRows[key]))
  return { current, previous, ingested, rows, previousRows }
}

function stateKey(month: string): string {
  return `${FINLAB_REVENUE_MONTHLY_TASK}:state:${month}`
}

export async function readRevenueMonthlyState(kv: KVNamespace, month: string): Promise<RevenueMonthlyState> {
  const stored = await kv.get(stateKey(month), 'json') as RevenueMonthlyState | null
  return stored && Array.isArray(stored.dispatches)
    ? { month, dispatches: stored.dispatches, active: stored.active ?? null, completed: stored.completed }
    : { month, dispatches: [], active: null }
}

async function writeRevenueMonthlyState(kv: KVNamespace, state: RevenueMonthlyState): Promise<void> {
  await kv.put(stateKey(state.month), JSON.stringify(state), { expirationTtl: STATE_TTL_SECONDS })
}

function runSlot(hour: number): 1 | 2 {
  return hour < 20 ? 1 : 2
}

export function slotFromRunId(runId: string): 1 | 2 | null {
  const match = runId.match(/^finlab-revenue-\d{8}-s([12])-d\d+$/)
  return match ? (Number(match[1]) as 1 | 2) : null
}

export function buildFinLabRevenueMonthlyRequestBody(env: Bindings, input: {
  runId: string
  runDate: string
  rehearsal: boolean
  dryRun: boolean
  supersedeFunctionCallId?: string
}): Record<string, unknown> {
  const { previousMonthStart } = revenueMonthWindow(input.runDate)
  const chunk = Number.parseInt(String((env as any).FINLAB_BACKFILL_CANONICAL_D1_CHUNK_SIZE ?? ''), 10)
  return {
    years: 3,
    run_id: input.runId,
    run_date: input.runDate,
    // D5: canonical only. No macro context, external evidence, trading restrictions or source key report.
    write_d1: false,
    apply_canonical_d1: true,
    canonical_dry_run: input.rehearsal,
    // The tool resolves the index date in [1st of run month, run date]; the previous month is its coverage baseline.
    monthly_release_asof: true,
    source_start_date: previousMonthStart,
    source_end_date: input.runDate,
    lanes: REVENUE_MONTHLY_LANES,
    canonical_datasets: REVENUE_MONTHLY_DATASET,
    canonical_d1_chunk_size: Number.isFinite(chunk) && chunk > 0 ? chunk : undefined,
    gcs_bucket: String((env as any).FINLAB_BACKFILL_GCS_BUCKET ?? '').trim() || undefined,
    gcs_prefix: String((env as any).FINLAB_BACKFILL_GCS_PREFIX ?? '').trim() || 'finlab/v4/backfill',
    callback_task: FINLAB_REVENUE_MONTHLY_TASK,
    trigger_source: 'worker_scheduler',
    trigger_id: input.runId,
    mode: 'monthly_revenue_release',
    force: false,
    post_writebacks: false,
    skip_diff_counts: true,
    capture_deadline_seconds: REVENUE_MONTHLY_CAPTURE_DEADLINE_SECONDS,
    dispatch_attempt: 1,
    supersede_function_call_id: input.supersedeFunctionCallId,
    dry_run: input.dryRun,
  }
}

async function postRevenueRun(env: Bindings, jsonBody: Record<string, unknown>, retryDelaysMs: number[]) {
  const { isCloudRunPlatformError } = await import('./controllerResearchWorkflows')
  for (let attempt = 0; ; attempt++) {
    const resp = await controllerFetch(env, '/finlab/backfill/run', { method: 'POST', jsonBody, timeoutMs: 60_000 })
    const text = await resp.text().catch(() => '')
    const delayMs = retryDelaysMs[attempt]
    if (resp.ok || delayMs === undefined || !isCloudRunPlatformError(resp.status, text)) return { resp, text }
    await new Promise((resolve) => setTimeout(resolve, delayMs))
  }
}

function countsText(prefix: string, rows: { listed: number; rotc: number }): string {
  return `${prefix}listed=${rows.listed} ${prefix}rotc=${rows.rotc}`
}

/** Scheduler entry. Returns a run-log summary; `failed ...` summaries are logged as errors and alert. */
export async function runFinLabRevenueMonthly(env: Bindings, options: RevenueMonthlyOptions = {}): Promise<string> {
  const {
    finLabBackfillModalTriggerEnabled, isCloudRunPlatformError, isFinLabDispatchOutcomeUnknown, isFinLabDispatchTransportError,
  } = await import('./controllerResearchWorkflows')
  const nowMs = options.nowMs ?? Date.now()
  const clock = twClock(nowMs)
  const runDate = options.runDate ?? clock.date
  const preview = Boolean(options.dryRun || options.rehearsal)
  if (runDate !== clock.date && !preview) {
    return `failed run_date_override_requires_dry_run_or_rehearsal run_date=${runDate} today=${clock.date}`
  }
  const { previousMonthStart, monthStart, month } = revenueMonthWindow(runDate)
  const counts = await readRevenueMonthCounts(env, previousMonthStart, runDate)
  const ingestion = assessRevenueIngestion(counts, monthStart)
  const day = Number(runDate.slice(8, 10))

  if (day < 10 && !preview) {
    if (!ingestion.previous || ingestion.previousRows.listed <= 0 || ingestion.previousRows.rotc <= 0) {
      return `failed previous_month_missing run_date=${runDate} since=${previousMonthStart} `
        + `latest=${ingestion.previous ?? 'none'} ${countsText('', ingestion.previousRows)}`
    }
    return `skipped not_due run_date=${runDate} previous_revenue_month=${ingestion.previous} ${countsText('', ingestion.previousRows)}`
  }

  const state = await readRevenueMonthlyState(env.KV, month)
  // The 97% count only stands in for "done" when this job has not run yet this month (a month filled by
  // hand). Once it has dispatched, only a confirmed run closes the month: a failed apply can leave more
  // than 97% of the rows, and the tool's exact gate (every FinLab row in D1) decides whether to write.
  const dispatchedThisMonth = state.dispatches.some((dispatch) => !dispatch.rehearsal)
  const closed = state.completed?.revenue_month != null && state.completed.revenue_month === ingestion.current
  if (ingestion.ingested && (closed || !dispatchedThisMonth) && !options.rehearsal && !options.dryRun && !options.force) {
    if (!state.completed || state.completed.revenue_month !== ingestion.current) {
      // Best effort: a month filled by hand (HL1-1#C) is recorded as done here too.
      state.completed = { run_id: null, revenue_month: ingestion.current!, at: new Date(nowMs).toISOString() }
      await writeRevenueMonthlyState(env.KV, state).catch(() => {})
    }
    return `skipped already_ingested revenue_month=${ingestion.current} ${countsText('', ingestion.rows)} `
      + `previous_revenue_month=${ingestion.previous ?? 'none'} ${countsText('previous_', ingestion.previousRows)}`
  }

  let lostRun: RevenueMonthlyDispatch | null = null
  if (state.active && !options.dryRun) {
    const ageMs = nowMs - Date.parse(state.active.dispatched_at)
    if (Number.isFinite(ageMs) && ageMs < REVENUE_MONTHLY_IN_FLIGHT_MS) {
      return `skipped in_flight active_run_id=${state.active.run_id} age_min=${Math.max(0, Math.floor(ageMs / 60_000))}`
    }
    lostRun = state.active
  }
  const realDispatches = state.dispatches.filter((dispatch) => !dispatch.rehearsal)
  if (!options.rehearsal && !options.dryRun && !options.force && realDispatches.length >= REVENUE_MONTHLY_MAX_DISPATCHES) {
    if (ingestion.ingested) {
      // No run can close the month any more (a hand fill after the cap, or the last run's success callback
      // lost). Close it on the 97% count and alert once, so an operator checks the rows against FinLab.
      const nowIso = new Date(nowMs).toISOString()
      await writeRevenueMonthlyState(env.KV, {
        ...state,
        dispatches: state.dispatches.map((entry) => entry.run_id === lostRun?.run_id
          ? { ...entry, outcome: 'superseded_callback_lost', finished_at: nowIso } : entry),
        active: null,
        completed: { run_id: null, revenue_month: ingestion.current!, at: nowIso },
      })
      return `failed exhausted_closed_on_coverage month=${month} dispatches=${realDispatches.length} `
        + `revenue_month=${ingestion.current} ${countsText('', ingestion.rows)} previous_revenue_month=${ingestion.previous ?? 'none'} `
        + `${countsText('previous_', ingestion.previousRows)}${lostRun ? ` lost_run_id=${lostRun.run_id}` : ''}; `
        + 'check the rows against FinLab once (HL1-1#C if short)'
    }
    return `failed exhausted month=${month} dispatches=${realDispatches.length} revenue_month=${ingestion.current ?? 'none'} `
      + `${countsText('', ingestion.rows)}${lostRun ? ` lost_run_id=${lostRun.run_id}` : ''}; fill by hand (HL1-1#C)`
  }

  if (!finLabBackfillModalTriggerEnabled(env)) {
    throw new Error('FINLAB_BACKFILL_MODAL_TRIGGER_ENABLED not enabled; FinLab monthly revenue release is blocked')
  }
  if (!env.ML_CONTROLLER_URL) throw new Error('ML_CONTROLLER_URL not set')
  const slot = runSlot(clock.hour)
  const compact = runDate.replace(/-/g, '')
  const runId = options.rehearsal
    ? `finlab-revenue-rehearsal-${compact}-${nowMs}`
    : `finlab-revenue-${compact}-s${slot}-d${realDispatches.length + 1}`
  const jsonBody = buildFinLabRevenueMonthlyRequestBody(env, {
    runId, runDate, rehearsal: Boolean(options.rehearsal), dryRun: Boolean(options.dryRun),
    supersedeFunctionCallId: lostRun?.function_call_id,
  })
  const lostText = lostRun ? ` lost_run_id=${lostRun.run_id}` : ''

  if (options.dryRun) {
    const { resp, text } = await postRevenueRun(env, jsonBody, [])
    if (!resp.ok) return `failed dry_run (${resp.status}): ${text.slice(0, 200)}`
    const result = text ? JSON.parse(text) as Record<string, unknown> : {}
    return `skipped dry_run controller_status=${String(result.status ?? 'unknown')} executor=${String(result.executor ?? 'unknown')} `
      + `run_date=${runDate} revenue_month=${ingestion.current ?? 'none'} ingested=${ingestion.ingested} `
      + `dispatches=${realDispatches.length}${options.showBody ? ` body=${JSON.stringify(jsonBody)}` : ''}`
  }

  // A refused dispatch still counts against the monthly cap so a broken controller cannot loop. A lost run it
  // was meant to replace stays superseded: its late callback is stale, and the next tick does not count it twice.
  const recordRefused = async (outcome: string) => {
    const nowIso = new Date(nowMs).toISOString()
    const dispatches = state.dispatches.map((entry) => entry.run_id === lostRun?.run_id
      ? { ...entry, outcome: 'superseded_callback_lost', finished_at: nowIso } : entry)
    await writeRevenueMonthlyState(env.KV, {
      ...state,
      active: lostRun ? null : state.active,
      dispatches: [...dispatches, { run_id: runId, run_date: runDate, slot, dispatched_at: nowIso, outcome,
        ...(options.rehearsal ? { rehearsal: true } : {}) }],
    })
  }
  const record = async (functionCallId: string | undefined) => {
    const dispatch: RevenueMonthlyDispatch = {
      run_id: runId, run_date: runDate, slot, dispatched_at: new Date(nowMs).toISOString(),
      ...(functionCallId ? { function_call_id: functionCallId } : {}),
      ...(options.rehearsal ? { rehearsal: true } : {}),
    }
    const dispatches = state.dispatches.map((entry) => entry.run_id === lostRun?.run_id
      ? { ...entry, outcome: 'superseded_callback_lost', finished_at: new Date(nowMs).toISOString() } : entry)
    await writeRevenueMonthlyState(env.KV, { ...state, dispatches: [...dispatches, dispatch], active: dispatch })
  }

  let resp: Response
  let text: string
  try {
    ({ resp, text } = await postRevenueRun(env, jsonBody, options.platformRetryDelaysMs ?? PLATFORM_RETRY_DELAYS_MS))
  } catch (error) {
    if (!isFinLabDispatchTransportError(error)) throw error
    // The spawn may have happened: hold the slot as in flight so no tick spawns a second writer.
    await record(undefined)
    return `failed (dispatch_unconfirmed) run_id=${runId} function_call_id=unknown error=${String((error as Error)?.message ?? error).slice(0, 120)}${lostText}`
  }
  if (!resp.ok && !isCloudRunPlatformError(resp.status, text) && isFinLabDispatchOutcomeUnknown(resp.status, text)) {
    await record(undefined)
    return `failed (dispatch_unconfirmed) run_id=${runId} function_call_id=unknown error=html_${resp.status}${lostText}`
  }
  if (!resp.ok) {
    await recordRefused(`dispatch_failed_${resp.status}`)
    return `failed (${resp.status}): ${text.slice(0, 200)} run_id=${runId}${lostText}`
  }
  const result = text ? JSON.parse(text) as Record<string, unknown> : {}
  if (result.status === 'failed' || result.status === 'error') {
    await recordRefused(`dispatch_${String(result.status)}`)
    return `failed: ${String(result.error ?? result.status)} run_id=${runId}${lostText}`
  }
  const functionCallId = String(result.function_call_id ?? result.execution_id ?? '') || undefined
  await record(functionCallId)
  if (lostRun) {
    // The lost run is an incident even though a new run is on its way.
    return `failed (callback_lost) redispatched run_id=${runId} function_call_id=${functionCallId ?? 'unknown'}${lostText} `
      + `superseded_function_call_id=${lostRun.function_call_id ?? 'unknown'}`
  }
  return `triggered ${FINLAB_REVENUE_MONTHLY_TASK} run_id=${runId} function_call_id=${functionCallId ?? 'unknown'} `
    + `slot=s${slot}${options.rehearsal ? ' rehearsal=canonical_dry_run' : ''} source=${previousMonthStart}..${runDate} callback expected`
}

type CallbackBody = Record<string, any>

interface MonthlyRelease {
  status?: string
  blocker?: string | null
  resolved_index?: string | null
  previous_index?: string | null
  warnings?: string[]
  unpublished_lanes?: string[]
  low_coverage_lanes?: string[]
  lanes?: Record<string, { rows?: number; previous_rows?: number; coverage?: number | null; d1_rows?: number }>
}

export type RevenueCallbackOutcome = {
  status: 'success' | 'error' | 'skipped' | 'waiting'
  summary: string
  readbackMonth?: string
}

function laneText(release: MonthlyRelease): string {
  const lanes = release.lanes ?? {}
  const pick = (lane: string, label: string) => {
    const value = lanes[lane]
    return value ? ` ${label}=${value.rows ?? 0}/${value.previous_rows ?? 0}${value.coverage != null ? `(${value.coverage})` : ''}` : ''
  }
  return `${pick('revenue', 'listed')}${pick('emerging_revenue_diversity', 'rotc')}`
}

/** Pure classification of a terminal callback (before the success readback). */
export function classifyRevenueMonthlyCallback(body: CallbackBody, context: { indexDay: boolean }): RevenueCallbackOutcome {
  const runId = String(body.run_id ?? '')
  const release: MonthlyRelease | undefined = body.result?.canonical_d1_apply?.monthly_release
  const rehearsal = runId.startsWith('finlab-revenue-rehearsal-')
  const tail = ` run_id=${runId}`
  if (!release) {
    return { status: 'error', summary: `failed monthly revenue run without a release report status=${String(body.status)} `
      + `${String(body.summary ?? '').slice(0, 300)}${tail}` }
  }
  const resolved = release.resolved_index ?? 'none'
  const detail = `resolved_index=${resolved} previous_index=${release.previous_index ?? 'none'}${laneText(release)}`
  if (body.status === 'success' && release.status === 'dry_run_ready' && rehearsal) {
    return { status: 'success', summary: `rehearsal ok canonical_dry_run ${detail} warnings=${(release.warnings ?? []).join(',') || 'none'}${tail}` }
  }
  if (rehearsal) {
    // An operator-run canonical dry run: a gate result is the answer being looked for, not an incident.
    return { status: 'skipped', summary: `skipped rehearsal blocked=${release.blocker ?? release.status ?? 'unknown'} ${detail}${tail}` }
  }
  if (body.status === 'success' && release.status === 'materialized' && release.resolved_index) {
    return { status: 'success', summary: `ingested ${detail}${tail}`, readbackMonth: release.resolved_index }
  }
  if (release.blocker === 'monthly_release_already_materialized' && release.resolved_index) {
    // A run whose success callback was lost, or a month filled by hand: read back and close the month.
    return { status: 'skipped', summary: `skipped already_ingested ${detail}${tail}`, readbackMonth: release.resolved_index }
  }
  if (release.blocker === 'monthly_release_not_published') {
    const lanes = (release.unpublished_lanes ?? []).join(',') || 'all'
    const slot = slotFromRunId(runId)
    // D3: FinLab may update the index date late; only the 18:40 run of the index day may wait silently.
    if (context.indexDay && slot === 1) {
      return { status: 'waiting', summary: `status=waiting not_published unpublished_lanes=${lanes} retry=20:40 ${detail}${tail}` }
    }
    return { status: 'error', summary: `failed not_published unpublished_lanes=${lanes} slot=s${slot ?? '?'} ${detail}${tail}` }
  }
  if (release.blocker) {
    const extra = release.low_coverage_lanes?.length ? ` low_coverage_lanes=${release.low_coverage_lanes.join(',')}` : ''
    return { status: 'error', summary: `failed ${release.blocker}${extra} ${detail}${tail}` }
  }
  return { status: 'error', summary: `failed release_status=${release.status ?? 'unknown'} callback_status=${String(body.status)} `
    + `${detail} ${String(body.summary ?? '').slice(0, 200)}${tail}` }
}

async function isIndexDay(env: Bindings, runDate: string): Promise<boolean> {
  try {
    // Only decides whether an unpublished 18:40 result alerts; the tool decides which date it writes.
    return await nextTwTradingDate(env.KV, `${runDate.slice(0, 7)}-09`) === runDate
  } catch {
    return false
  }
}

async function readBack(env: Bindings, revenueMonth: string, release: MonthlyRelease): Promise<{ ok: boolean; text: string }> {
  try {
    const { results } = await databaseForDataDomain(env, 'market').prepare(REVENUE_READBACK_SQL)
      .bind(revenueMonth).all<{ source: string; as_of_date: string; n: number }>()
    const bySource: Record<string, number> = {}
    const asOf = new Set<string>()
    for (const row of results ?? []) {
      bySource[String(row.source)] = (bySource[String(row.source)] ?? 0) + Number(row.n ?? 0)
      asOf.add(String(row.as_of_date))
    }
    const listed = bySource[REVENUE_MONTHLY_SOURCES.listed] ?? 0
    const rotc = bySource[REVENUE_MONTHLY_SOURCES.rotc] ?? 0
    const expected = { listed: release.lanes?.revenue?.rows ?? 1, rotc: release.lanes?.emerging_revenue_diversity?.rows ?? 1 }
    const ok = listed >= Math.max(1, expected.listed) && rotc >= Math.max(1, expected.rotc)
    return { ok, text: `readback listed=${listed} rotc=${rotc} expected_listed=${expected.listed} expected_rotc=${expected.rotc} as_of=${[...asOf].sort().join(',') || 'none'}` }
  } catch (error) {
    return { ok: false, text: `readback_failed ${error instanceof Error ? error.message : String(error)}`.slice(0, 300) }
  }
}

/** Callback for `finlab-revenue-monthly`. Always answers 200 so the controller relay never fails. */
export async function handleFinLabRevenueMonthlyCallback(env: Bindings, body: CallbackBody): Promise<Record<string, unknown>> {
  const { logSchedulerResult } = await import('./schedulerRunLogger')
  const runId = String(body.run_id ?? '')
  const runDate = typeof body.run_date === 'string' && /^\d{4}-\d{2}-\d{2}$/.test(body.run_date) ? body.run_date : ''
  if (!runId || !runDate) return { success: false, ignored: true, reason: 'missing_run_id_or_run_date' }
  const { month } = revenueMonthWindow(runDate)
  const state = await readRevenueMonthlyState(env.KV, month)
  const entry = state.dispatches.find((dispatch) => dispatch.run_id === runId)
  // A known run that is no longer the active one (superseded, or already reported) never rewrites the log.
  if (entry && state.active?.run_id !== runId && (entry.outcome || state.active)) {
    return { success: true, ignored: true, reason: 'stale_run_id', run_id: runId, active_run_id: state.active?.run_id ?? null }
  }
  const nowIso = new Date().toISOString()
  const duration = Number(body.duration_ms ?? 0)
  if (body.status === 'running' || body.status === 'triggered') {
    if (entry && !entry.started_at) {
      entry.started_at = nowIso
      if (state.active?.run_id === runId) state.active = entry
      await writeRevenueMonthlyState(env.KV, state).catch(() => {})
    }
    await logSchedulerResult(env.KV, FINLAB_REVENUE_MONTHLY_TASK, {
      status: 'running', summary: `running run_id=${runId}`, duration_ms: duration, run_id: runId, run_date: runDate,
    }, env as any)
    return { success: true, task: FINLAB_REVENUE_MONTHLY_TASK, status: 'running' }
  }

  const outcome = classifyRevenueMonthlyCallback(body, { indexDay: await isIndexDay(env, runDate) })
  let { status, summary } = outcome
  if (outcome.readbackMonth) {
    const release = body.result?.canonical_d1_apply?.monthly_release as MonthlyRelease
    const readback = await readBack(env, outcome.readbackMonth, release)
    summary = `${summary} ${readback.text}`
    if (!readback.ok) {
      status = 'error'
      summary = `failed ${summary}`
    }
  }
  if (entry) {
    entry.outcome = status
    entry.finished_at = nowIso
  }
  const completed = (status === 'success' || status === 'skipped') && outcome.readbackMonth
    ? { run_id: runId, revenue_month: outcome.readbackMonth, at: nowIso } : state.completed
  await writeRevenueMonthlyState(env.KV, {
    ...state,
    active: state.active?.run_id === runId ? null : state.active,
    ...(completed ? { completed } : {}),
  })
  await logSchedulerResult(env.KV, FINLAB_REVENUE_MONTHLY_TASK, {
    status,
    summary,
    duration_ms: duration,
    run_id: runId,
    run_date: runDate,
    ...(status === 'error' ? { error: String(body.error ?? summary).slice(0, 500) } : {}),
  }, env as any)
  return { success: true, task: FINLAB_REVENUE_MONTHLY_TASK, status, run_id: runId }
}
