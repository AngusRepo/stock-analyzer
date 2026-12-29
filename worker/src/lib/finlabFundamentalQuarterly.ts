/**
 * Board #559 Track 2: scheduled quarterly FinLab financial statements release (`finlab-fundamental-quarterly`).
 *
 * Modeled directly on `worker/src/lib/finlabRevenueMonthly.ts`. Runs on trading days TW 19:10 and 20:10
 * (outside the 14:15-15:00 and 21:45-00:30 TW D1 windows, offset 30 min from `finlab-revenue-monthly`).
 *
 * After each of Taiwan's four statutory quarterly filing deadlines (3/31 Q4/annual, 5/15 Q1, 8/14 Q2,
 * 11/14 Q3), dispatches FinLab Modal runs with `write_d1=false`, `apply_canonical_d1=true`,
 * `lanes='fundamental_factor_diversity'`, `canonical_datasets='canonical_fundamental_features'`, and an
 * explicit 63-field `key_scope_json` (`FINLAB_FUNDAMENTAL_QUARTERLY_FIELDS`, verbatim match to
 * `build_fundamental_rows` in `ml-controller/services/finlab_canonical_materializer.py` and `CORE_SPECS`
 * minus daily valuation `pe`/`pb`/`dividend_yield`) so `build_valuation_rows` never writes
 * `finlab.daily_valuation` rows or touches daily readiness parity / serving `dividend_yield`.
 *
 * Window & late-industry sweep semantics:
 * - Each quarter's `[sourceStart, runDate]` starts at the previous quarter's `filingDeadline` so consecutive
 *   cycles overlap completely (idempotent PK upserts catch any late filers between cycles).
 * - Because Taiwan financial/banking/insurance/holding companies have later statutory deadlines (e.g. Q2
 *   `08-31` — verified on 2026-08-31 for `6026` in `test_financial_availability_r22.py:60-65`, Q1 `05-31`,
 *   Q3 `11-30`, Q4/ROTC `04-30`), a cycle does NOT permanently close on its first coverage pass when
 *   `runDate <= cycle.lateIndustryDeadline`. Instead it records `initial_completed` (skipping intermediate
 *   days with 0 D1 queries) and runs one final sweep dispatch after `cycle.lateIndustryDeadline` before
 *   setting `completed` (after which remaining days skip in 1 KV read with 0 D1 queries).
 *
 * Its run IDs (`finlab-fundamental-YYYYMMDD-s{slot}-d{n}`) and callback task never touch the daily FinLab
 * head, fence, outbox, evening chain, or long-sequence refresh.
 */
import type { Bindings } from '../types'
import { databaseForDataDomain } from './dataDomainRegistry'
import { controllerFetch } from './controllerClient'
import { nextTwTradingDate } from './schedulerPolicy'

export const FINLAB_FUNDAMENTAL_QUARTERLY_TASK = 'finlab-fundamental-quarterly'
/** Up to 6 real dispatches per quarter across Phase 1 (initial) + Phase 2 (post-late-industry sweep). */
export const FUNDAMENTAL_QUARTERLY_MAX_DISPATCHES = 6
/** 10/07 manual quarterly run took ~10 minutes; no terminal callback after 45 minutes means it was lost. */
export const FUNDAMENTAL_QUARTERLY_IN_FLIGHT_MS = 45 * 60_000
/** Minimum distinct stocks with `source='finlab.fundamental_factor_diversity'` to accept a quarterly cycle. */
export const FUNDAMENTAL_QUARTERLY_MIN_STOCKS = 1000
/** Coverage floor relative to the previous completed cycle's stock count. */
export const FUNDAMENTAL_QUARTERLY_COVERAGE_MIN_PERCENT = 95
/** Minimum share of materialized stocks that must carry non-null `eps` and `roe`. */
export const FUNDAMENTAL_QUARTERLY_EPS_ROE_MIN_PERCENT = 85
/** 30-minute hard budget so a 20:10 slot always finishes well ahead of the 21:45 evening chain. */
export const FUNDAMENTAL_QUARTERLY_CAPTURE_DEADLINE_SECONDS = 1800
export const FUNDAMENTAL_QUARTERLY_LANES = 'fundamental_factor_diversity'
export const FUNDAMENTAL_QUARTERLY_DATASET = 'canonical_fundamental_features'
export const FUNDAMENTAL_QUARTERLY_SOURCE = 'finlab.fundamental_factor_diversity'

/**
 * Exact 63 quarterly financial statement fields materialized by `build_fundamental_rows`
 * (`ml-controller/services/finlab_canonical_materializer.py:1718-1782`), equal to
 * `CORE_SPECS['fundamental_factor_diversity']` (66 keys) minus daily valuation (`pe`, `pb`, `dividend_yield`).
 * Always passed explicitly via `key_scope_json` so quarterly runs never produce `finlab.daily_valuation` rows.
 */
export const FINLAB_FUNDAMENTAL_QUARTERLY_FIELDS = [
  'revenue_growth_yoy',
  'gross_margin',
  'operating_margin',
  'roe',
  'eps',
  'debt_ratio',
  'current_ratio',
  'operating_cash_flow',
  'roa',
  'roa_comprehensive',
  'roe_comprehensive',
  'ebitda',
  'free_cash_flow',
  'ebitda_margin',
  'pretax_margin',
  'net_margin',
  'non_operating_income_revenue_ratio',
  'berry_ratio',
  'operating_expense_ratio',
  'sales_expense_ratio',
  'admin_expense_ratio',
  'rd_expense_ratio',
  'cash_flow_ratio',
  'tax_rate',
  'sales_per_share',
  'operating_income_per_share',
  'comprehensive_income_per_share',
  'liabilities_to_equity',
  'equity_to_assets',
  'gross_margin_growth',
  'operating_income_growth',
  'pretax_income_growth',
  'net_income_growth',
  'recurring_income_growth',
  'total_assets_growth',
  'equity_growth',
  'quick_ratio',
  'interest_expense_ratio',
  'total_asset_turnover',
  'receivables_turnover',
  'inventory_turnover',
  'fixed_asset_turnover',
  'equity_turnover',
  'revenue',
  'operating_income',
  'net_income',
  'financial_cost',
  'operating_expenses',
  'cash_flow_per_share',
  'pretax_income_per_share',
  'property_plant_equipment',
  'working_capital',
  'current_liabilities',
  'operating_cash_flow_statement',
  'non_current_assets',
  'cash_and_cash_equivalents_increase_decrease',
  'other_payables',
  'capital_amount',
  'common_stock_capital',
  'preferred_stock_capital',
  'total_assets',
  'total_liabilities',
  'equity_parent',
] as const

export const FINLAB_FUNDAMENTAL_QUARTERLY_KEY_SCOPE_JSON = JSON.stringify({
  [FUNDAMENTAL_QUARTERLY_LANES]: [...FINLAB_FUNDAMENTAL_QUARTERLY_FIELDS],
})

const STATE_TTL_SECONDS = 180 * 86400
const PLATFORM_RETRY_DELAYS_MS = [5_000, 10_000]

export interface FundamentalQuarterCycle {
  /** Filing quarter identifier, e.g. `2026Q3`, `2025Q4`. */
  cycleId: string
  previousCycleId: string
  /** Statutory general-issuer filing deadline (`YYYY-MM-DD`, strictly before active run dates). */
  filingDeadline: string
  /** Latest industry filing deadline (financial/banking/insurance/holding/ROTC); final sweep runs after this date. */
  lateIndustryDeadline: string
  /** Inclusive start date of the FinLab source & canonical apply window (= previous cycle's filingDeadline for overlap). */
  sourceStart: string
}

export interface FundamentalQuarterlyCoverage {
  maxAvailableDate: string | null
  sessionCount: number
  rowCount: number
  stockCount: number
  epsRoeStockCount: number
}

export interface FundamentalQuarterlyAssessment {
  covered: boolean
  requiredStocks: number
  requiredEpsRoeStocks: number
  reason: string | null
  coverage: FundamentalQuarterlyCoverage
}

export interface FundamentalQuarterlyDispatch {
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

export interface FundamentalQuarterlyCompleted {
  run_id: string | null
  cycle_id: string
  max_available_date: string
  session_count?: number
  stock_count: number
  eps_roe_stock_count: number
  row_count: number
  at: string
}

export interface FundamentalQuarterlyState {
  cycle_id: string
  dispatches: FundamentalQuarterlyDispatch[]
  active: FundamentalQuarterlyDispatch | null
  /** Phase 1 completion after general filingDeadline (before lateIndustryDeadline sweep). */
  initial_completed?: FundamentalQuarterlyCompleted
  /** Permanent Phase 2 cycle completion after lateIndustryDeadline sweep. */
  completed?: FundamentalQuarterlyCompleted
  /** Last Taiwan date an `exhausted` alert was emitted (throttles exhausted alerts to once per trading day). */
  last_exhausted_alert_date?: string
}

export interface FundamentalQuarterlyOptions {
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

/**
 * Resolve the active quarterly filing cycle for `runDate` based on Taiwan's four statutory deadlines,
 * with consecutive overlapping windows (`sourceStart` = previous cycle's `filingDeadline`) and
 * industry-specific late deadlines (`lateIndustryDeadline` for financial/banking/insurance/ROTC sweep):
 * - After 03-31 (04-01..05-15): `(Y-1)Q4`, `filingDeadline=Y-03-31`, `lateIndustryDeadline=Y-04-30`, `sourceStart=(Y-1)-11-14`
 * - After 05-15 (05-16..08-14): `YQ1`,    `filingDeadline=Y-05-15`, `lateIndustryDeadline=Y-05-31`, `sourceStart=Y-03-31`
 * - After 08-14 (08-15..11-14): `YQ2`,    `filingDeadline=Y-08-14`, `lateIndustryDeadline=Y-08-31`, `sourceStart=Y-05-15`
 * - After 11-14 (11-15..12-31): `YQ3`,    `filingDeadline=Y-11-14`, `lateIndustryDeadline=Y-11-30`, `sourceStart=Y-08-14`
 * - Before 04-01 (01-01..03-31): `(Y-1)Q3` (closed in KV after post-11-30 sweep; catches up if unmaterialized)
 */
export function fundamentalQuarterCycle(runDate: string): FundamentalQuarterCycle {
  if (!/^\d{4}-\d{2}-\d{2}$/.test(runDate)) {
    throw new Error(`finlab-fundamental-quarterly run date must be YYYY-MM-DD: ${runDate}`)
  }
  const year = Number(runDate.slice(0, 4))
  const mmdd = runDate.slice(5, 10)
  if (mmdd >= '11-15') {
    return {
      cycleId: `${year}Q3`,
      previousCycleId: `${year}Q2`,
      filingDeadline: `${year}-11-14`,
      lateIndustryDeadline: `${year}-11-30`,
      sourceStart: `${year}-08-14`,
    }
  }
  if (mmdd >= '08-15') {
    return {
      cycleId: `${year}Q2`,
      previousCycleId: `${year}Q1`,
      filingDeadline: `${year}-08-14`,
      lateIndustryDeadline: `${year}-08-31`,
      sourceStart: `${year}-05-15`,
    }
  }
  if (mmdd >= '05-16') {
    return {
      cycleId: `${year}Q1`,
      previousCycleId: `${year - 1}Q4`,
      filingDeadline: `${year}-05-15`,
      lateIndustryDeadline: `${year}-05-31`,
      sourceStart: `${year}-03-31`,
    }
  }
  if (mmdd >= '04-01') {
    return {
      cycleId: `${year - 1}Q4`,
      previousCycleId: `${year - 1}Q3`,
      filingDeadline: `${year}-03-31`,
      lateIndustryDeadline: `${year}-04-30`,
      sourceStart: `${year - 1}-11-14`,
    }
  }
  return {
    cycleId: `${year - 1}Q3`,
    previousCycleId: `${year - 1}Q2`,
    filingDeadline: `${year - 1}-11-14`,
    lateIndustryDeadline: `${year - 1}-11-30`,
    sourceStart: `${year - 1}-08-14`,
  }
}

/**
 * SEARCH canonical_fundamental_features USING INDEX idx_canonical_fundamental_features_available
 * (available_date>? AND available_date<?): scans only `[filingDeadline, runDate]` on active dispatch/readback days.
 */
export const FUNDAMENTAL_QUARTERLY_COVERAGE_SQL = `SELECT
    MAX(available_date) AS max_available_date,
    COUNT(DISTINCT available_date) AS session_count,
    COUNT(*) AS row_count,
    COUNT(DISTINCT stock_id) AS stock_count,
    COUNT(DISTINCT CASE WHEN eps IS NOT NULL AND roe IS NOT NULL THEN stock_id END) AS eps_roe_stock_count
  FROM canonical_fundamental_features
 WHERE available_date >= ? AND available_date <= ?
   AND source = 'finlab.fundamental_factor_diversity'`

async function readFundamentalCoverage(
  env: Bindings,
  from: string,
  to: string,
): Promise<FundamentalQuarterlyCoverage> {
  const row = await databaseForDataDomain(env, 'market')
    .prepare(FUNDAMENTAL_QUARTERLY_COVERAGE_SQL)
    .bind(from, to)
    .first<{
      max_available_date?: string | null
      session_count?: number | null
      row_count?: number | null
      stock_count?: number | null
      eps_roe_stock_count?: number | null
    }>()
  return {
    maxAvailableDate: row?.max_available_date ? String(row.max_available_date).slice(0, 10) : null,
    sessionCount: Number(row?.session_count ?? 0),
    rowCount: Number(row?.row_count ?? 0),
    stockCount: Number(row?.stock_count ?? 0),
    epsRoeStockCount: Number(row?.eps_roe_stock_count ?? 0),
  }
}

export function assessFundamentalCoverage(
  coverage: FundamentalQuarterlyCoverage,
  minAvailableDate: string,
  previousStockCount: number | null = null,
): FundamentalQuarterlyAssessment {
  const baseline = previousStockCount && previousStockCount > 0
    ? Math.ceil((previousStockCount * FUNDAMENTAL_QUARTERLY_COVERAGE_MIN_PERCENT) / 100)
    : 0
  const requiredStocks = Math.max(FUNDAMENTAL_QUARTERLY_MIN_STOCKS, baseline)
  const requiredEpsRoeStocks = Math.ceil((Math.max(coverage.stockCount, requiredStocks) * FUNDAMENTAL_QUARTERLY_EPS_ROE_MIN_PERCENT) / 100)
  if (!coverage.maxAvailableDate || coverage.maxAvailableDate < minAvailableDate || coverage.stockCount <= 0) {
    return { covered: false, requiredStocks, requiredEpsRoeStocks, reason: 'not_published', coverage }
  }
  if (coverage.stockCount < requiredStocks) {
    return { covered: false, requiredStocks, requiredEpsRoeStocks, reason: 'low_stock_coverage', coverage }
  }
  const actualEpsRoeMin = Math.ceil((coverage.stockCount * FUNDAMENTAL_QUARTERLY_EPS_ROE_MIN_PERCENT) / 100)
  if (coverage.epsRoeStockCount < actualEpsRoeMin) {
    return { covered: false, requiredStocks, requiredEpsRoeStocks: actualEpsRoeMin, reason: 'low_eps_roe_coverage', coverage }
  }
  return { covered: true, requiredStocks, requiredEpsRoeStocks: actualEpsRoeMin, reason: null, coverage }
}

function stateKey(cycleId: string): string {
  return `${FINLAB_FUNDAMENTAL_QUARTERLY_TASK}:state:${cycleId}`
}

export async function readFundamentalQuarterlyState(
  kv: KVNamespace,
  cycleId: string,
): Promise<FundamentalQuarterlyState> {
  const stored = await kv.get(stateKey(cycleId), 'json') as FundamentalQuarterlyState | null
  return stored && Array.isArray(stored.dispatches)
    ? {
        cycle_id: cycleId,
        dispatches: stored.dispatches,
        active: stored.active ?? null,
        initial_completed: stored.initial_completed,
        completed: stored.completed,
        last_exhausted_alert_date: stored.last_exhausted_alert_date,
      }
    : { cycle_id: cycleId, dispatches: [], active: null }
}

async function writeFundamentalQuarterlyState(kv: KVNamespace, state: FundamentalQuarterlyState): Promise<void> {
  await kv.put(stateKey(state.cycle_id), JSON.stringify(state), { expirationTtl: STATE_TTL_SECONDS })
}

function runSlot(hour: number): 1 | 2 {
  return hour < 20 ? 1 : 2
}

export function fundamentalSlotFromRunId(runId: string): 1 | 2 | null {
  const match = runId.match(/^finlab-fundamental-\d{8}-s([12])-d\d+$/)
  return match ? (Number(match[1]) as 1 | 2) : null
}

export function buildFinLabFundamentalQuarterlyRequestBody(env: Bindings, input: {
  runId: string
  runDate: string
  rehearsal: boolean
  dryRun: boolean
  supersedeFunctionCallId?: string
}): Record<string, unknown> {
  const cycle = fundamentalQuarterCycle(input.runDate)
  const chunk = Number.parseInt(String((env as any).FINLAB_BACKFILL_CANONICAL_D1_CHUNK_SIZE ?? ''), 10)
  return {
    years: 3,
    run_id: input.runId,
    run_date: input.runDate,
    // Canonical only (matches 10/07 manual repair): no macro context, external evidence, or source key report.
    write_d1: false,
    apply_canonical_d1: true,
    canonical_dry_run: input.rehearsal,
    source_start_date: cycle.sourceStart,
    source_end_date: input.runDate,
    canonical_start_date: cycle.sourceStart,
    canonical_end_date: input.runDate,
    // Explicit 63-field quarterly statement scope (excludes daily valuation pe/pb/dividend_yield so
    // build_valuation_rows stays empty and never touches daily readiness parity or serving dividend_yield).
    lanes: FUNDAMENTAL_QUARTERLY_LANES,
    key_scope_json: FINLAB_FUNDAMENTAL_QUARTERLY_KEY_SCOPE_JSON,
    canonical_datasets: FUNDAMENTAL_QUARTERLY_DATASET,
    canonical_d1_chunk_size: Number.isFinite(chunk) && chunk > 0 ? chunk : undefined,
    gcs_bucket: String((env as any).FINLAB_BACKFILL_GCS_BUCKET ?? '').trim() || undefined,
    gcs_prefix: String((env as any).FINLAB_BACKFILL_GCS_PREFIX ?? '').trim() || 'finlab/v4/backfill',
    callback_task: FINLAB_FUNDAMENTAL_QUARTERLY_TASK,
    trigger_source: 'worker_scheduler',
    trigger_id: input.runId,
    mode: 'quarterly_fundamental_release',
    force: false,
    post_writebacks: false,
    skip_diff_counts: true,
    capture_deadline_seconds: FUNDAMENTAL_QUARTERLY_CAPTURE_DEADLINE_SECONDS,
    dispatch_attempt: 1,
    supersede_function_call_id: input.supersedeFunctionCallId,
    dry_run: input.dryRun,
  }
}

async function postQuarterlyRun(env: Bindings, jsonBody: Record<string, unknown>, retryDelaysMs: number[]) {
  const { isCloudRunPlatformError } = await import('./controllerResearchWorkflows')
  for (let attempt = 0; ; attempt++) {
    const resp = await controllerFetch(env, '/finlab/backfill/run', { method: 'POST', jsonBody, timeoutMs: 60_000 })
    const text = await resp.text().catch(() => '')
    const delayMs = retryDelaysMs[attempt]
    if (resp.ok || delayMs === undefined || !isCloudRunPlatformError(resp.status, text)) return { resp, text }
    await new Promise((resolve) => setTimeout(resolve, delayMs))
  }
}

function coverageText(c: FundamentalQuarterlyCoverage): string {
  return `max_available_date=${c.maxAvailableDate ?? 'none'} sessions=${c.sessionCount} stocks=${c.stockCount} eps_roe_stocks=${c.epsRoeStockCount} rows=${c.rowCount}`
}

/** Scheduler entry. Returns a run-log summary; `failed ...` summaries are logged as errors and alert. */
export async function runFinLabFundamentalQuarterly(
  env: Bindings,
  options: FundamentalQuarterlyOptions = {},
): Promise<string> {
  const {
    finLabBackfillModalTriggerEnabled,
    isCloudRunPlatformError,
    isFinLabDispatchOutcomeUnknown,
    isFinLabDispatchTransportError,
  } = await import('./controllerResearchWorkflows')
  const nowMs = options.nowMs ?? Date.now()
  const clock = twClock(nowMs)
  const runDate = options.runDate ?? clock.date
  const preview = Boolean(options.dryRun || options.rehearsal)
  if (runDate !== clock.date && !preview) {
    return `failed run_date_override_requires_dry_run_or_rehearsal run_date=${runDate} today=${clock.date}`
  }

  const cycle = fundamentalQuarterCycle(runDate)
  const inLateSweepPhase = runDate > cycle.lateIndustryDeadline
  const state = await readFundamentalQuarterlyState(env.KV, cycle.cycleId)

  // Fast path 1: once this filing cycle is permanently closed in KV (after lateIndustryDeadline sweep),
  // skip every remaining trading day with 0 D1 queries.
  if (state.completed?.cycle_id === cycle.cycleId && !options.rehearsal && !options.dryRun && !options.force) {
    return `skipped already_ingested cycle=${cycle.cycleId} max_available_date=${state.completed.max_available_date} `
      + `stocks=${state.completed.stock_count} eps_roe_stocks=${state.completed.eps_roe_stock_count}`
  }

  // Fast path 2: Phase 1 (initial post-filingDeadline pass) succeeded and we are waiting for
  // lateIndustryDeadline to pass before the final sweep — skip intermediate trading days with 0 D1 queries.
  if (!inLateSweepPhase && state.initial_completed?.cycle_id === cycle.cycleId && !options.rehearsal && !options.dryRun && !options.force) {
    return `skipped waiting_late_industry_sweep cycle=${cycle.cycleId} sweep_after=${cycle.lateIndustryDeadline} `
      + `max_available_date=${state.initial_completed.max_available_date} stocks=${state.initial_completed.stock_count}`
  }

  const previousState = await readFundamentalQuarterlyState(env.KV, cycle.previousCycleId)
  const previousStockCount = previousState.completed?.stock_count ?? null
  // Query from cycle.filingDeadline (not cycle.sourceStart): align_financial_availability guarantees
  // eligible_date = max(disclosure_date, deadline_date) forward-shifted to a trading day >= filingDeadline,
  // whereas prior-quarter ffill() spillover (e.g. Q4 on 04-01 or Q2 financial/insurance on 08-31/09-01)
  // falls inside [sourceStart, filingDeadline) and must never falsely close the new cycle.
  const coverage = await readFundamentalCoverage(env, cycle.filingDeadline, runDate)
  const assessment = assessFundamentalCoverage(coverage, cycle.filingDeadline, previousStockCount)

  // Only treat D1 coverage as "already ingested" without a confirmed run when this job has not yet
  // dispatched in this cycle (e.g., an operator filled the quarter manually). In Phase 2 (after
  // lateIndustryDeadline), require max_available_date >= lateIndustryDeadline to avoid skipping the
  // sweep because of an earlier pre-late-deadline manual backfill.
  const dispatchedThisCycle = state.dispatches.some((dispatch) => !dispatch.rehearsal)
  if (assessment.covered && !dispatchedThisCycle && !options.rehearsal && !options.dryRun && !options.force) {
    const completedRecord: FundamentalQuarterlyCompleted = {
      run_id: null,
      cycle_id: cycle.cycleId,
      max_available_date: coverage.maxAvailableDate!,
      session_count: coverage.sessionCount,
      stock_count: coverage.stockCount,
      eps_roe_stock_count: coverage.epsRoeStockCount,
      row_count: coverage.rowCount,
      at: new Date(nowMs).toISOString(),
    }
    if (!inLateSweepPhase) {
      await writeFundamentalQuarterlyState(env.KV, { ...state, initial_completed: completedRecord }).catch(() => {})
      return `skipped initial_already_ingested cycle=${cycle.cycleId} sweep_after=${cycle.lateIndustryDeadline} ${coverageText(coverage)}`
    }
    if (coverage.maxAvailableDate! >= cycle.lateIndustryDeadline) {
      await writeFundamentalQuarterlyState(env.KV, { ...state, completed: completedRecord }).catch(() => {})
      return `skipped already_ingested cycle=${cycle.cycleId} ${coverageText(coverage)}`
    }
  }

  let lostRun: FundamentalQuarterlyDispatch | null = null
  if (state.active && !options.dryRun) {
    const ageMs = nowMs - Date.parse(state.active.dispatched_at)
    if (Number.isFinite(ageMs) && ageMs < FUNDAMENTAL_QUARTERLY_IN_FLIGHT_MS) {
      return `skipped in_flight cycle=${cycle.cycleId} active_run_id=${state.active.run_id} age_min=${Math.max(0, Math.floor(ageMs / 60_000))}`
    }
    lostRun = state.active
  }

  const realDispatches = state.dispatches.filter((dispatch) => !dispatch.rehearsal)
  if (!options.rehearsal && !options.dryRun && !options.force && realDispatches.length >= FUNDAMENTAL_QUARTERLY_MAX_DISPATCHES) {
    if (assessment.covered && inLateSweepPhase) {
      const nowIso = new Date(nowMs).toISOString()
      await writeFundamentalQuarterlyState(env.KV, {
        ...state,
        dispatches: state.dispatches.map((entry) => entry.run_id === lostRun?.run_id
          ? { ...entry, outcome: 'superseded_callback_lost', finished_at: nowIso } : entry),
        active: null,
        completed: {
          run_id: null,
          cycle_id: cycle.cycleId,
          max_available_date: coverage.maxAvailableDate!,
          session_count: coverage.sessionCount,
          stock_count: coverage.stockCount,
          eps_roe_stock_count: coverage.epsRoeStockCount,
          row_count: coverage.rowCount,
          at: nowIso,
        },
      })
      return `failed exhausted_closed_on_coverage cycle=${cycle.cycleId} dispatches=${realDispatches.length} `
        + `${coverageText(coverage)}${lostRun ? ` lost_run_id=${lostRun.run_id}` : ''}; verify quarterly rows once`
    }
    if (state.last_exhausted_alert_date === runDate) {
      return `skipped exhausted_alerted_today cycle=${cycle.cycleId} dispatches=${realDispatches.length} ${coverageText(coverage)}`
    }
    await writeFundamentalQuarterlyState(env.KV, { ...state, last_exhausted_alert_date: runDate }).catch(() => {})
    return `failed exhausted cycle=${cycle.cycleId} dispatches=${realDispatches.length} `
      + `${coverageText(coverage)} required_stocks=${assessment.requiredStocks}${lostRun ? ` lost_run_id=${lostRun.run_id}` : ''}; fill manually with force=1`
  }

  if (!finLabBackfillModalTriggerEnabled(env)) {
    throw new Error('FINLAB_BACKFILL_MODAL_TRIGGER_ENABLED not enabled; FinLab quarterly fundamentals release is blocked')
  }
  if (!env.ML_CONTROLLER_URL) throw new Error('ML_CONTROLLER_URL not set')

  const slot = runSlot(clock.hour)
  const compact = runDate.replace(/-/g, '')
  const runId = options.rehearsal
    ? `finlab-fundamental-rehearsal-${compact}-${nowMs}`
    : `finlab-fundamental-${compact}-s${slot}-d${realDispatches.length + 1}`
  const jsonBody = buildFinLabFundamentalQuarterlyRequestBody(env, {
    runId,
    runDate,
    rehearsal: Boolean(options.rehearsal),
    dryRun: Boolean(options.dryRun),
    supersedeFunctionCallId: lostRun?.function_call_id,
  })
  const lostText = lostRun ? ` lost_run_id=${lostRun.run_id}` : ''
  const phaseTag = inLateSweepPhase ? 'sweep' : 'initial'

  if (options.dryRun) {
    const { resp, text } = await postQuarterlyRun(env, jsonBody, [])
    if (!resp.ok) return `failed dry_run (${resp.status}): ${text.slice(0, 200)}`
    const result = text ? JSON.parse(text) as Record<string, unknown> : {}
    return `skipped dry_run controller_status=${String(result.status ?? 'unknown')} executor=${String(result.executor ?? 'unknown')} `
      + `cycle=${cycle.cycleId} phase=${phaseTag} run_date=${runDate} source=${cycle.sourceStart}..${runDate} covered=${assessment.covered} `
      + `dispatches=${realDispatches.length}${options.showBody ? ` body=${JSON.stringify(jsonBody)}` : ''}`
  }

  const recordRefused = async (outcome: string) => {
    const nowIso = new Date(nowMs).toISOString()
    const dispatches = state.dispatches.map((entry) => entry.run_id === lostRun?.run_id
      ? { ...entry, outcome: 'superseded_callback_lost', finished_at: nowIso } : entry)
    await writeFundamentalQuarterlyState(env.KV, {
      ...state,
      active: lostRun ? null : state.active,
      dispatches: [...dispatches, {
        run_id: runId, run_date: runDate, slot, dispatched_at: nowIso, outcome,
        ...(options.rehearsal ? { rehearsal: true } : {}),
      }],
    })
  }
  const record = async (functionCallId: string | undefined) => {
    const dispatch: FundamentalQuarterlyDispatch = {
      run_id: runId, run_date: runDate, slot, dispatched_at: new Date(nowMs).toISOString(),
      ...(functionCallId ? { function_call_id: functionCallId } : {}),
      ...(options.rehearsal ? { rehearsal: true } : {}),
    }
    const dispatches = state.dispatches.map((entry) => entry.run_id === lostRun?.run_id
      ? { ...entry, outcome: 'superseded_callback_lost', finished_at: new Date(nowMs).toISOString() } : entry)
    await writeFundamentalQuarterlyState(env.KV, { ...state, dispatches: [...dispatches, dispatch], active: dispatch })
  }

  let resp: Response
  let text: string
  try {
    ({ resp, text } = await postQuarterlyRun(env, jsonBody, options.platformRetryDelaysMs ?? PLATFORM_RETRY_DELAYS_MS))
  } catch (error) {
    if (!isFinLabDispatchTransportError(error)) throw error
    await record(undefined)
    return `failed (dispatch_unconfirmed) cycle=${cycle.cycleId} phase=${phaseTag} run_id=${runId} function_call_id=unknown `
      + `error=${String((error as Error)?.message ?? error).slice(0, 120)}${lostText}`
  }
  if (!resp.ok && !isCloudRunPlatformError(resp.status, text) && isFinLabDispatchOutcomeUnknown(resp.status, text)) {
    await record(undefined)
    return `failed (dispatch_unconfirmed) cycle=${cycle.cycleId} phase=${phaseTag} run_id=${runId} function_call_id=unknown error=html_${resp.status}${lostText}`
  }
  if (!resp.ok) {
    await recordRefused(`dispatch_failed_${resp.status}`)
    return `failed (${resp.status}): ${text.slice(0, 200)} cycle=${cycle.cycleId} phase=${phaseTag} run_id=${runId}${lostText}`
  }
  const result = text ? JSON.parse(text) as Record<string, unknown> : {}
  if (result.status === 'failed' || result.status === 'error') {
    await recordRefused(`dispatch_${String(result.status)}`)
    return `failed: ${String(result.error ?? result.status)} cycle=${cycle.cycleId} phase=${phaseTag} run_id=${runId}${lostText}`
  }
  const functionCallId = String(result.function_call_id ?? result.execution_id ?? '') || undefined
  await record(functionCallId)
  if (lostRun) {
    return `failed (callback_lost) redispatched cycle=${cycle.cycleId} phase=${phaseTag} run_id=${runId} `
      + `function_call_id=${functionCallId ?? 'unknown'}${lostText} superseded_function_call_id=${lostRun.function_call_id ?? 'unknown'}`
  }
  return `triggered ${FINLAB_FUNDAMENTAL_QUARTERLY_TASK} cycle=${cycle.cycleId} phase=${phaseTag} run_id=${runId} `
    + `function_call_id=${functionCallId ?? 'unknown'} slot=s${slot}`
    + `${options.rehearsal ? ' rehearsal=canonical_dry_run' : ''} source=${cycle.sourceStart}..${runDate} callback expected`
}

type CallbackBody = Record<string, any>

export type FundamentalCallbackOutcome = {
  status: 'success' | 'error' | 'skipped' | 'waiting'
  summary: string
  shouldReadBack: boolean
}

/** Pure classification of a terminal callback (before D1 coverage readback). */
export function classifyFundamentalQuarterlyCallback(body: CallbackBody): FundamentalCallbackOutcome {
  const runId = String(body.run_id ?? '')
  const rehearsal = runId.startsWith('finlab-fundamental-rehearsal-')
  const apply = body.result?.canonical_d1_apply as Record<string, any> | undefined
  const applyStatus = String(apply?.status ?? 'missing')
  const tail = ` run_id=${runId}`
  if (rehearsal) {
    if (body.status === 'success' && (applyStatus === 'dry_run' || applyStatus === 'ready')) {
      return { status: 'success', summary: `rehearsal ok canonical_dry_run apply_status=${applyStatus}${tail}`, shouldReadBack: false }
    }
    return { status: 'skipped', summary: `skipped rehearsal status=${String(body.status)} apply_status=${applyStatus}${tail}`, shouldReadBack: false }
  }
  if (body.status !== 'success') {
    return {
      status: 'error',
      summary: `failed quarterly fundamental run status=${String(body.status)} apply_status=${applyStatus} `
        + `${String(body.error ?? body.summary ?? '').slice(0, 260)}${tail}`,
      shouldReadBack: false,
    }
  }
  if (!apply || applyStatus !== 'ready') {
    return {
      status: 'error',
      summary: `failed canonical_d1_apply not ready apply_status=${applyStatus} ${String(body.summary ?? '').slice(0, 200)}${tail}`,
      shouldReadBack: false,
    }
  }
  return { status: 'success', summary: `applied canonical_fundamental_features apply_status=ready${tail}`, shouldReadBack: true }
}

async function isFirstPostDeadlineTradingDay(env: Bindings, cycle: FundamentalQuarterCycle, runDate: string): Promise<boolean> {
  try {
    return await nextTwTradingDate(env.KV, cycle.filingDeadline) === runDate
  } catch {
    return false
  }
}

/** Callback for `finlab-fundamental-quarterly`. Always answers 200 so the controller relay never fails. */
export async function handleFinLabFundamentalQuarterlyCallback(
  env: Bindings,
  body: CallbackBody,
): Promise<Record<string, unknown>> {
  const { logSchedulerResult } = await import('./schedulerRunLogger')
  const runId = String(body.run_id ?? '')
  const runDate = typeof body.run_date === 'string' && /^\d{4}-\d{2}-\d{2}$/.test(body.run_date) ? body.run_date : ''
  if (!runId || !runDate) return { success: false, ignored: true, reason: 'missing_run_id_or_run_date' }
  const cycle = fundamentalQuarterCycle(runDate)
  const inLateSweepPhase = runDate > cycle.lateIndustryDeadline
  const state = await readFundamentalQuarterlyState(env.KV, cycle.cycleId)
  const entry = state.dispatches.find((dispatch) => dispatch.run_id === runId)
  if (entry && state.active?.run_id !== runId && (entry.outcome || state.active)) {
    return { success: true, ignored: true, reason: 'stale_run_id', run_id: runId, active_run_id: state.active?.run_id ?? null }
  }
  const nowIso = new Date().toISOString()
  const duration = Number(body.duration_ms ?? 0)
  if (body.status === 'running' || body.status === 'triggered') {
    if (entry && !entry.started_at) {
      entry.started_at = nowIso
      if (state.active?.run_id === runId) state.active = entry
      await writeFundamentalQuarterlyState(env.KV, state).catch(() => {})
    }
    await logSchedulerResult(env.KV, FINLAB_FUNDAMENTAL_QUARTERLY_TASK, {
      status: 'running', summary: `running cycle=${cycle.cycleId} run_id=${runId}`, duration_ms: duration, run_id: runId, run_date: runDate,
    }, env as any)
    return { success: true, task: FINLAB_FUNDAMENTAL_QUARTERLY_TASK, status: 'running' }
  }

  const outcome = classifyFundamentalQuarterlyCallback(body)
  let { status, summary } = outcome
  let initialCompleted: FundamentalQuarterlyCompleted | undefined = state.initial_completed
  let completed: FundamentalQuarterlyCompleted | undefined = state.completed
  if (outcome.shouldReadBack) {
    try {
      const previousState = await readFundamentalQuarterlyState(env.KV, cycle.previousCycleId)
      const coverage = await readFundamentalCoverage(env, cycle.filingDeadline, runDate)
      const assessment = assessFundamentalCoverage(coverage, cycle.filingDeadline, previousState.completed?.stock_count ?? null)
      if (assessment.covered) {
        const record: FundamentalQuarterlyCompleted = {
          run_id: runId,
          cycle_id: cycle.cycleId,
          max_available_date: coverage.maxAvailableDate!,
          session_count: coverage.sessionCount,
          stock_count: coverage.stockCount,
          eps_roe_stock_count: coverage.epsRoeStockCount,
          row_count: coverage.rowCount,
          at: nowIso,
        }
        if (inLateSweepPhase) {
          summary = `ingested cycle=${cycle.cycleId} ${coverageText(coverage)} run_id=${runId}`
          completed = record
        } else {
          // Do not permanently close the cycle until after lateIndustryDeadline (e.g. 08-31 for Q2 financial/insurance)
          // so a post-late-deadline sweep dispatch always captures late-industry sessions.
          summary = `ingested_initial cycle=${cycle.cycleId} sweep_after=${cycle.lateIndustryDeadline} ${coverageText(coverage)} run_id=${runId}`
          initialCompleted = record
        }
      } else {
        const slot = fundamentalSlotFromRunId(runId)
        const firstDay = await isFirstPostDeadlineTradingDay(env, cycle, runDate)
        if (assessment.reason === 'not_published' && firstDay && slot === 1) {
          status = 'waiting'
          summary = `status=waiting not_published cycle=${cycle.cycleId} retry=20:10 ${coverageText(coverage)} run_id=${runId}`
        } else {
          status = 'error'
          summary = `failed coverage_gate=${assessment.reason} cycle=${cycle.cycleId} ${coverageText(coverage)} `
            + `required_stocks=${assessment.requiredStocks} required_eps_roe=${assessment.requiredEpsRoeStocks} run_id=${runId}`
        }
      }
    } catch (error) {
      status = 'error'
      summary = `failed readback_failed cycle=${cycle.cycleId} ${error instanceof Error ? error.message : String(error)} run_id=${runId}`.slice(0, 400)
    }
  }

  if (entry) {
    entry.outcome = status
    entry.finished_at = nowIso
  }
  await writeFundamentalQuarterlyState(env.KV, {
    ...state,
    active: state.active?.run_id === runId ? null : state.active,
    ...(initialCompleted ? { initial_completed: initialCompleted } : {}),
    ...(completed ? { completed } : {}),
  })
  await logSchedulerResult(env.KV, FINLAB_FUNDAMENTAL_QUARTERLY_TASK, {
    status,
    summary,
    duration_ms: duration,
    run_id: runId,
    run_date: runDate,
    ...(status === 'error' ? { error: String(body.error ?? summary).slice(0, 500) } : {}),
  }, env as any)
  return { success: true, task: FINLAB_FUNDAMENTAL_QUARTERLY_TASK, status, cycle_id: cycle.cycleId, run_id: runId }
}

// ---------------------------------------------------------------------------
// PG-native SQL constants (Card #955 Batch `955-b4`, Phase 1 — additive only;
// NOT wired into live execution).
// ---------------------------------------------------------------------------

export const FUNDAMENTAL_QUARTERLY_COVERAGE_PG_SQL =
  `SELECT MAX(available_date) AS max_available_date, COUNT(DISTINCT available_date) AS session_count, COUNT(*) AS row_count, COUNT(DISTINCT stock_id) AS stock_count, COUNT(DISTINCT CASE WHEN eps IS NOT NULL AND roe IS NOT NULL THEN stock_id END) AS eps_roe_stock_count FROM market.canonical_fundamental_features WHERE available_date >= $1 AND available_date <= $2 AND source = 'finlab.fundamental_factor_diversity'`
