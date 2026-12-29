// /api/paper/drawdown-check: how deep the paper account is below its NAV high, next to two drawdown
// references (latest backtest_results max drawdown; p95 of the latest paper-sourced Monte Carlo run, which the
// backtest card's unfiltered /backtest/monte-carlo may not pick on a same-second tie), plus each R33 entry's
// predicted E-hat against its realised five-session pool-relative excess.
//
// Sources (all read-only; prod EXPLAIN in audits/tradingroom-gap-research-20261203):
//   paper    paper_daily_snapshots (account_id, date) autoindex · paper_orders idx_paper_orders_account_side_id
//            l4_portfolio_plans_v1 plan_id autoindex (CROSS JOIN keeps it; see positionEhat.readEntryPlanTargets)
//   research backtest_results: latest row (id breaks a same-second tie) · monte_carlo_results: latest
//            source='paper' run, which resamples this account's own NAV sessions; the backtest-sourced
//            run of the same night is a different distribution (tables of a few dozen rows)
//   core     stocks idx_stocks_symbol
//   learning price_horizon_labels_v1 PK (stock_id, price_date) — one signal date at a time
//
// "Actual" follows ml-controller r33_forward_projection.pool_relative_labels: five-session gross return
// (next open -> fifth close, adjusted) minus the mean over the plan's whole pool, only when every pool name
// was scored (score and expected_excess, the controller's r33_unscored test) and has a matured label. A pool
// with an unscored name is a coverage_blocker day in the controller, so the whole day is left out here too.
import { ehatFromPlanRow, type EhatReading, type PlanTargetRow } from './positionEhat'
import { routedQueryFirst, type DualSqlSpec, type FlowRoutingContext } from './pgNativeRouting'

export const DRAWDOWN_SNAPSHOTS_SQL = `
  SELECT date, total_value, sharpe_30d FROM paper_daily_snapshots WHERE account_id = ? ORDER BY date ASC`

export const BACKTEST_REFERENCE_SQL = `
  SELECT id, run_date, strategy, timerange, total_trades, max_drawdown
    FROM backtest_results ORDER BY run_date DESC, created_at DESC, id DESC LIMIT 1`

export const BACKTEST_REFERENCE_DUAL_SQL: DualSqlSpec = {
  id: 'research.drawdown_check.backtest_reference',
  d1Sql: BACKTEST_REFERENCE_SQL,
  pgSql:
    'SELECT id, run_date, strategy, timerange, total_trades, max_drawdown ' +
    'FROM research.backtest_results ORDER BY run_date DESC, created_at DESC NULLS LAST, id DESC LIMIT 1',
}

export const MONTE_CARLO_REFERENCE_SQL = `
  WITH m AS (SELECT * FROM monte_carlo_results WHERE source = 'paper' ORDER BY run_date DESC, created_at DESC, id DESC LIMIT 1)
  SELECT id, run_date, source, n_simulations, n_trades, mdd_95th,
         CASE WHEN json_valid(raw_distribution) THEN json_extract(raw_distribution, '$.simulation_method') END AS simulation_method,
         CASE WHEN json_valid(raw_distribution) THEN json_extract(raw_distribution, '$.return_semantics') END AS return_semantics,
         CASE WHEN json_valid(raw_distribution) THEN json_extract(raw_distribution, '$.source_provenance.source_first_date') END AS source_first_date,
         CASE WHEN json_valid(raw_distribution) THEN json_extract(raw_distribution, '$.source_provenance.source_last_date') END AS source_last_date
    FROM m`

export const MONTE_CARLO_REFERENCE_DUAL_SQL: DualSqlSpec = {
  id: 'research.drawdown_check.monte_carlo_reference',
  d1Sql: MONTE_CARLO_REFERENCE_SQL,
  pgSql:
    "WITH m AS (SELECT * FROM research.monte_carlo_results WHERE source = 'paper' ORDER BY run_date DESC, created_at DESC NULLS LAST, id DESC LIMIT 1) " +
    'SELECT id, run_date, source, n_simulations, n_trades, mdd_95th, ' +
    "CASE WHEN sv_compat.json_valid(raw_distribution) THEN sv_compat.json_extract(raw_distribution, '$.simulation_method') END AS simulation_method, " +
    "CASE WHEN sv_compat.json_valid(raw_distribution) THEN sv_compat.json_extract(raw_distribution, '$.return_semantics') END AS return_semantics, " +
    "CASE WHEN sv_compat.json_valid(raw_distribution) THEN sv_compat.json_extract(raw_distribution, '$.source_provenance.source_first_date') END AS source_first_date, " +
    "CASE WHEN sv_compat.json_valid(raw_distribution) THEN sv_compat.json_extract(raw_distribution, '$.source_provenance.source_last_date') END AS source_last_date " +
    'FROM m',
}

/** Recent buys with the L4 plan they executed (binds: account, limit). */
export const ENTRY_BUYS_SQL = `
  SELECT id, symbol, shares, price, created_at,
         CASE WHEN json_valid(note) THEN json_extract(note, '$.l4_plan_id') END AS plan_id
    FROM paper_orders
   WHERE account_id = ? AND side = 'buy'
   ORDER BY id DESC
   LIMIT ?`

/** One (plan, symbol) slice per pair (binds: JSON [[plan_id, symbol], ...], account). */
export const ENTRY_PLAN_SLICES_SQL = `
  SELECT p.plan_id, p.signal_date, json_extract(p.payload_json, '$.signal_date') AS payload_signal_date,
         json_type(p.payload_json, '$.r33_projection') AS r33, json_extract(j.value, '$[1]') AS symbol,
         p.payload_json -> ('$.targets."' || json_extract(j.value, '$[1]') || '"') AS target
    FROM json_each(?) j
    CROSS JOIN l4_portfolio_plans_v1 p ON p.plan_id = json_extract(j.value, '$[0]')
   WHERE p.account_id = ? AND p.activated = 1`

/** The plan's R33 pool (binds: plan_id, account), each name flagged scored or not. */
export const PLAN_POOL_SQL = `
  SELECT j.key AS symbol,
         (json_extract(j.value, '$.r33.score') IS NOT NULL
          AND json_extract(j.value, '$.r33.expected_excess') IS NOT NULL) AS scored
    FROM l4_portfolio_plans_v1 p, json_each(p.payload_json, '$.targets') j
   WHERE p.plan_id = ? AND p.account_id = ?
     AND json_extract(j.value, '$.r33.role') = 'pool'`

/** Core ids of symbols (binds: JSON array of symbols). */
export const STOCK_IDS_SQL = `
  SELECT id, symbol FROM stocks WHERE symbol IN (SELECT value FROM json_each(?))`

/** Five-session labels of one signal date (binds: price_date, JSON array of stock ids). */
export const HORIZON_LABELS_SQL = `
  SELECT stock_id, entry_date, entry_raw_open, entry_adjustment_factor,
         exit_date, exit_raw_close, exit_adjustment_factor, outcome_known_date
    FROM price_horizon_labels_v1
   WHERE price_date = ? AND stock_id IN (SELECT value FROM json_each(?))`

/** Every label of one signal date (binds: price_date) for the pool mean: one idx_price_horizon_labels_date range,
 * about 850 rows read in prod, where the json_each IN form above reads ~4 per pool name (2,800 for 700). */
export const HORIZON_LABELS_BY_DATE_SQL = `
  SELECT stock_id, entry_date, entry_raw_open, entry_adjustment_factor,
         exit_date, exit_raw_close, exit_adjustment_factor, outcome_known_date
    FROM price_horizon_labels_v1
   WHERE price_date = ?`

// Card #957 (P4 paper Batch 2): PG-native SQL constants (additive only; D1 runtime untouched).
export const DRAWDOWN_SNAPSHOTS_PG_SQL = `
  SELECT date, total_value, sharpe_30d
    FROM paper.paper_daily_snapshots
   WHERE account_id = $1
   ORDER BY date ASC`

export const ENTRY_BUYS_PG_SQL = `
  SELECT id, symbol, shares, price, created_at,
         CASE WHEN sv_compat.json_valid(note) THEN sv_compat.json_extract(note, '$.l4_plan_id') END AS plan_id
    FROM paper.paper_orders
   WHERE account_id = $1 AND side = 'buy'
   ORDER BY id DESC
   LIMIT $2`

export const ENTRY_PLAN_SLICES_PG_SQL = `
  SELECT p.plan_id, p.signal_date,
         sv_compat.json_extract(p.payload_json, '$.signal_date') AS payload_signal_date,
         CASE WHEN (p.payload_json::jsonb) ? 'r33_projection'
              THEN sv_compat.json_type(((p.payload_json::jsonb) -> 'r33_projection')::text)
              ELSE NULL END AS r33,
         (j.value ->> 1) AS symbol,
         CASE WHEN jsonb_typeof((p.payload_json::jsonb) -> 'targets') = 'object'
               AND ((p.payload_json::jsonb) -> 'targets') ? (j.value ->> 1)
              THEN (((p.payload_json::jsonb) -> 'targets') -> (j.value ->> 1))::text
              ELSE NULL END AS target
    FROM jsonb_array_elements($1::text::jsonb) AS j(value)
    JOIN paper.l4_portfolio_plans_v1 p ON p.plan_id = (j.value ->> 0)
   WHERE p.account_id = $2 AND p.activated = 1`

export const PLAN_POOL_PG_SQL = `
  SELECT j.key AS symbol,
         CASE WHEN (j.value #>> '{r33,score}') IS NOT NULL
               AND (j.value #>> '{r33,expected_excess}') IS NOT NULL
              THEN 1::bigint ELSE 0::bigint END AS scored
    FROM paper.l4_portfolio_plans_v1 p
    CROSS JOIN LATERAL jsonb_each(
      CASE WHEN jsonb_typeof((p.payload_json::jsonb) -> 'targets') = 'object'
           THEN (p.payload_json::jsonb) -> 'targets'
           ELSE '{}'::jsonb END
    ) AS j(key, value)
   WHERE p.plan_id = $1 AND p.account_id = $2
     AND (j.value #>> '{r33,role}') = 'pool'`

export const STOCK_IDS_PG_SQL = `
  SELECT id, symbol
    FROM core.stocks
   WHERE symbol IN (SELECT value FROM jsonb_array_elements_text($1::text::jsonb) AS j(value))`

export const HORIZON_LABELS_PG_SQL = `
  SELECT stock_id, entry_date, entry_raw_open, entry_adjustment_factor,
         exit_date, exit_raw_close, exit_adjustment_factor, outcome_known_date
    FROM learning.price_horizon_labels_v1
   WHERE price_date = $1
     AND stock_id IN (SELECT (j.value)::bigint FROM jsonb_array_elements_text($2::text::jsonb) AS j(value))`

export const HORIZON_LABELS_BY_DATE_PG_SQL = `
  SELECT stock_id, entry_date, entry_raw_open, entry_adjustment_factor,
         exit_date, exit_raw_close, exit_adjustment_factor, outcome_known_date
    FROM learning.price_horizon_labels_v1
   WHERE price_date = $1`

export const ENTRY_BUYS_LIMIT = 200
/** Below this many matured trades the panel lists the pairs and draws no conclusion. */
export const CALIBRATION_MIN_SAMPLE = 20
const SAFE_SYMBOL = /^[0-9A-Za-z]{1,12}$/
const PLAN_ID = /^[a-f0-9]{64}$/

export interface SnapshotRow { date: string; total_value: number | string | null; sharpe_30d?: number | string | null }

export interface RollingSharpeDisplay {
  as_of: string | null
  sharpe_30d: number | null
  /** Display threshold from KV trading:config.risk.sharpe_rolling_threshold (null when unavailable; never hardcoded). */
  threshold: number | null
  below_threshold: boolean | null
  /** Display-only (Wei 2026-12-11 AQ, board#620): never halts or scales orders. */
  display_only: true
}

export interface DrawdownPoint { date: string; nav: number; peak: number; drawdown: number }

export interface DrawdownSummary {
  as_of: string | null
  current: number | null
  current_nav: number | null
  peak_nav: number | null
  peak_date: string | null
  /** Snapshot sessions after the peak (each snapshot row is one valuation session). */
  sessions_since_peak: number | null
  max_drawdown: number | null
  max_drawdown_date: string | null
  /** The current drawdown is the deepest so far. */
  at_max: boolean
  series: DrawdownPoint[]
}

const round = (n: number, digits = 6) => Math.round(n * 10 ** digits) / 10 ** digits

/** Drawdown of each NAV snapshot below the running high (0 at a new high, negative below it). */
export function drawdownFromSnapshots(rows: SnapshotRow[]): DrawdownSummary {
  const clean = rows
    .map((row) => ({ date: String(row.date ?? '').slice(0, 10), nav: Number(row.total_value) }))
    .filter((row) => /^\d{4}-\d{2}-\d{2}$/.test(row.date) && Number.isFinite(row.nav) && row.nav > 0)
    .sort((a, b) => a.date.localeCompare(b.date))
  const series: DrawdownPoint[] = []
  let peak = 0, peakDate: string | null = null, peakIndex = -1
  let worst = 0, worstDate: string | null = null
  clean.forEach((row, index) => {
    if (row.nav >= peak) { peak = row.nav; peakDate = row.date; peakIndex = index }
    const drawdown = round(row.nav / peak - 1)
    if (drawdown < worst) { worst = drawdown; worstDate = row.date }
    series.push({ date: row.date, nav: row.nav, peak, drawdown })
  })
  const last = series[series.length - 1]
  return {
    as_of: last?.date ?? null,
    current: last ? last.drawdown : null,
    current_nav: last?.nav ?? null,
    peak_nav: last ? peak : null,
    peak_date: peakDate,
    sessions_since_peak: last ? clean.length - 1 - peakIndex : null,
    max_drawdown: last ? worst : null,
    max_drawdown_date: worstDate,
    at_max: !!last && last.drawdown <= worst,
    series,
  }
}

/** Latest valid rolling 30d Sharpe for this account against the KV display threshold (display-only, board#620). */
export function rollingSharpeFromSnapshots(
  rows: SnapshotRow[],
  threshold?: number | null,
): RollingSharpeDisplay {
  const validThreshold = threshold != null && Number.isFinite(Number(threshold)) ? Number(threshold) : null
  const clean = rows
    .map((row) => ({
      date: String(row.date ?? '').slice(0, 10),
      sharpe: row.sharpe_30d == null || row.sharpe_30d === '' ? Number.NaN : Number(row.sharpe_30d),
    }))
    .filter((row) => /^\d{4}-\d{2}-\d{2}$/.test(row.date) && Number.isFinite(row.sharpe))
    .sort((a, b) => a.date.localeCompare(b.date))
  const latest = clean[clean.length - 1]
  const sharpe30d = latest ? round(latest.sharpe) : null
  return {
    as_of: latest?.date ?? null,
    sharpe_30d: sharpe30d,
    threshold: validThreshold,
    below_threshold: sharpe30d != null && validThreshold != null ? sharpe30d < validThreshold : null,
    display_only: true,
  }
}

export interface BacktestReferenceRow { id: number; run_date: string; strategy: string | null; timerange: string | null;
  total_trades: number | null; max_drawdown: number | null }
export interface MonteCarloReferenceRow { id: number; run_date: string; source: string | null; n_simulations: number | null;
  n_trades: number | null; mdd_95th: number | null; simulation_method: string | null; return_semantics: string | null;
  source_first_date: string | null; source_last_date: string | null }

export type DrawdownReference =
  | { status: 'ok'; key: 'backtest_mdd' | 'mc_p95'; value: number; run_date: string; sample: number | null;
      sample_unit: 'trades' | 'nav_sessions' | 'unknown'; detail: Record<string, unknown> }
  | { status: 'missing'; key: 'backtest_mdd' | 'mc_p95'; reason: string }

const positiveFraction = (value: unknown): number | null => {
  const n = Number(value)
  return value != null && value !== '' && Number.isFinite(n) && n >= 0 && n < 1 ? n : null
}
const count = (value: unknown): number | null => {
  const n = Number(value)
  return value != null && value !== '' && Number.isInteger(n) && n >= 0 ? n : null
}

/** The backtest card's MDD (backtest_results.max_drawdown, a positive fraction) as a drawdown line. */
export function backtestReference(row: BacktestReferenceRow | null | undefined): DrawdownReference {
  if (!row) return { status: 'missing', key: 'backtest_mdd', reason: 'backtest_results_empty' }
  const value = positiveFraction(row.max_drawdown)
  if (value == null) return { status: 'missing', key: 'backtest_mdd', reason: 'backtest_max_drawdown_invalid' }
  return { status: 'ok', key: 'backtest_mdd', value: -value, run_date: row.run_date, sample: count(row.total_trades),
    sample_unit: 'trades', detail: { id: row.id, strategy: row.strategy, timerange: row.timerange } }
}

/** The backtest card's Monte Carlo p95 drawdown. A paper-sourced run resamples daily NAV returns, so its
 * n_trades counts NAV sessions (return_semantics daily_paper_portfolio_nav_return), not trades. */
export function monteCarloReference(row: MonteCarloReferenceRow | null | undefined): DrawdownReference {
  if (!row) return { status: 'missing', key: 'mc_p95', reason: 'monte_carlo_results_empty' }
  const value = positiveFraction(row.mdd_95th)
  if (value == null) return { status: 'missing', key: 'mc_p95', reason: 'monte_carlo_p95_invalid' }
  const navSessions = String(row.return_semantics ?? '').includes('nav_return')
  return { status: 'ok', key: 'mc_p95', value: -value, run_date: row.run_date, sample: count(row.n_trades),
    sample_unit: navSessions ? 'nav_sessions' : row.return_semantics ? 'trades' : 'unknown',
    detail: { id: row.id, source: row.source, simulations: count(row.n_simulations), method: row.simulation_method,
      first_date: row.source_first_date, last_date: row.source_last_date } }
}

export interface EntryBuyRow { id: number; symbol: string | null; shares: number | string; price: number | string;
  created_at: string; plan_id: string | null }

export interface EntryTrade { symbol: string; plan_id: string; entry_date: string; first_order_id: number;
  shares: number; avg_price: number | null }

/** TW calendar date of a UTC 'YYYY-MM-DD HH:MM:SS' or ISO time. */
export function twDateOfUtc(createdAt: unknown): string | null {
  if (typeof createdAt !== 'string' || !createdAt.trim()) return null
  const text = createdAt.trim()
  const iso = text.includes('T') ? text : text.replace(' ', 'T')
  const ms = Date.parse(/[zZ]|[+-]\d\d:?\d\d$/.test(iso) ? iso : `${iso}Z`)
  return Number.isFinite(ms) ? new Date(ms + 8 * 3600_000).toISOString().slice(0, 10) : null
}

/** One entry per (plan, symbol): the buys an L4 plan authorised, first fill date and share-weighted price. */
export function groupEntries(buys: EntryBuyRow[]): EntryTrade[] {
  const slots = new Map<string, { symbol: string; plan_id: string; first: EntryBuyRow; shares: number; notional: number; priced: boolean }>()
  for (const row of [...buys].sort((a, b) => a.id - b.id)) {
    const symbol = String(row.symbol ?? '').trim()
    const planId = typeof row.plan_id === 'string' ? row.plan_id : ''
    if (!SAFE_SYMBOL.test(symbol) || !PLAN_ID.test(planId)) continue
    const key = `${planId}:${symbol}`
    const shares = Number(row.shares), price = Number(row.price)
    const slot = slots.get(key) ?? { symbol, plan_id: planId, first: row, shares: 0, notional: 0, priced: true }
    if (Number.isFinite(shares) && shares > 0) {
      slot.shares += shares
      if (Number.isFinite(price) && price > 0) slot.notional += shares * price
      else slot.priced = false
    }
    slots.set(key, slot)
  }
  return [...slots.values()].flatMap((slot) => {
    const entryDate = twDateOfUtc(slot.first.created_at)
    if (!entryDate) return []
    return [{ symbol: slot.symbol, plan_id: slot.plan_id, entry_date: entryDate, first_order_id: slot.first.id, shares: slot.shares,
      avg_price: slot.priced && slot.shares > 0 ? round(slot.notional / slot.shares, 4) : null }]
  })
}

export interface HorizonLabelRow { stock_id: number; entry_date: string; entry_raw_open: number; entry_adjustment_factor: number;
  exit_date: string; exit_raw_close: number; exit_adjustment_factor: number; outcome_known_date: string }

/** Adjusted next-open -> fifth-close gross return, or null when the label is invalid or not yet known. */
export function labelGrossReturn(row: HorizonLabelRow | null | undefined, today: string): number | null {
  if (!row || !(row.outcome_known_date <= today)) return null
  const values = [row.entry_raw_open, row.entry_adjustment_factor, row.exit_raw_close, row.exit_adjustment_factor].map(Number)
  if (values.some((v) => !Number.isFinite(v) || v <= 0)) return null
  return (values[2] * values[3]) / (values[0] * values[1]) - 1
}

export interface PoolOutcome { status: 'ready'; mean: number; n: number }
export interface PoolGap { status: 'incomplete'; matured: number; pool: number; missing_ids: number }
/** The pool had unscored names: the controller's coverage_blocker, so the day has no pool-relative label. */
export interface PoolUnscored { status: 'unscored'; unscored: number; pool: number }

/** Pool mean of matured gross returns, only when every pool name has one (pool_relative_labels rule). */
export function poolMean(poolSymbols: string[], idBySymbol: Map<string, number>, labelsById: Map<number, HorizonLabelRow>,
  today: string): PoolOutcome | PoolGap {
  const returns: number[] = []
  let missingIds = 0
  for (const symbol of poolSymbols) {
    const id = idBySymbol.get(symbol)
    if (id == null) { missingIds++; continue }
    const gross = labelGrossReturn(labelsById.get(id), today)
    if (gross != null) returns.push(gross)
  }
  if (returns.length < 2 || returns.length !== poolSymbols.length)
    return { status: 'incomplete', matured: returns.length, pool: poolSymbols.length, missing_ids: missingIds }
  return { status: 'ready', mean: returns.reduce((s, v) => s + v, 0) / returns.length, n: returns.length }
}

export type OwnTradeOutcome =
  | { status: 'matured'; actual: number; gross: number; pool_mean: number; pool_n: number; exit_date: string }
  | { status: 'pending'; expected_exit_date: string | null }
  | { status: 'pool_incomplete'; exit_date: string; matured: number; pool: number }
  | { status: 'pool_unscored'; exit_date: string; unscored: number; pool: number }
  | { status: 'unavailable'; reason: string }

export interface OwnTradeRow {
  symbol: string
  plan_id: string
  signal_date: string
  entry_date: string
  shares: number
  avg_price: number | null
  still_held: boolean
  predicted: EhatReading
  outcome: OwnTradeOutcome
}

export interface OwnTradeCalibration {
  min_sample: number
  matured: number
  total: number
  /** Matured trades meet the sample floor; below it the UI lists pairs only. */
  conclusive: boolean
  rows: OwnTradeRow[]
  label_semantic: 'five_session_pool_relative_excess'
}

export interface DrawdownCheckResponse {
  status: 'success'
  drawdown: DrawdownSummary
  rolling_sharpe: RollingSharpeDisplay
  references: { backtest_mdd: DrawdownReference; mc_p95: DrawdownReference }
  own_trades: OwnTradeCalibration | { status: 'unavailable'; reason: string }
}

const addDays = (date: string, days: number) => new Date(Date.parse(date + 'T00:00:00Z') + days * 86400000).toISOString().slice(0, 10)

/** Fifth open session after the signal date (entry = first open session after it), from recorded closures. */
export async function fifthSessionAfter(signalDate: string, closed: (date: string) => Promise<boolean>): Promise<string | null> {
  let found = 0
  for (let i = 1; i <= 30; i++) {
    const day = addDays(signalDate, i)
    if (!await closed(day) && ++found === 5) return day
  }
  return null
}

type D1Like = { prepare: (sql: string) => { bind: (...values: unknown[]) => { all: <T>() => Promise<{ results?: T[] }>; first: <T>() => Promise<T | null> } } }

export interface DrawdownCheckDatabases { paper: D1Like; research: D1Like; core: D1Like; learning: D1Like }

/** A ready pool mean never changes (matured labels of a sealed plan), so callers may keep it per plan. */
export interface PoolMeanStore { get(planId: string): Promise<PoolOutcome | null>; put(planId: string, value: PoolOutcome): Promise<void> }

async function stockIds(core: D1Like, symbols: string[]): Promise<Map<string, number>> {
  if (!symbols.length) return new Map()
  const { results } = await core.prepare(STOCK_IDS_SQL).bind(JSON.stringify(symbols)).all<{ id: number; symbol: string }>()
  return new Map((results ?? []).map((row) => [String(row.symbol), Number(row.id)]))
}

async function horizonLabels(learning: D1Like, priceDate: string, ids: number[] | 'all'): Promise<Map<number, HorizonLabelRow>> {
  if (ids !== 'all' && !ids.length) return new Map()
  const { results } = ids === 'all'
    ? await learning.prepare(HORIZON_LABELS_BY_DATE_SQL).bind(priceDate).all<HorizonLabelRow>()
    : await learning.prepare(HORIZON_LABELS_SQL).bind(priceDate, JSON.stringify(ids)).all<HorizonLabelRow>()
  return new Map((results ?? []).map((row) => [Number(row.stock_id), row]))
}

async function planPoolMean(dbs: DrawdownCheckDatabases, input: { accountId: number; today: string; poolStore?: PoolMeanStore },
  planId: string, signalDate: string): Promise<PoolOutcome | PoolGap | PoolUnscored> {
  const stored = await input.poolStore?.get(planId).catch(() => null)
  if (stored?.status === 'ready') return stored
  const { results: poolRows } = await dbs.paper.prepare(PLAN_POOL_SQL).bind(planId, input.accountId)
    .all<{ symbol: string; scored: number }>()
  const unscored = (poolRows ?? []).filter((row) => !Number(row.scored)).length
  if (unscored) return { status: 'unscored', unscored, pool: (poolRows ?? []).length }
  const poolSymbols = (poolRows ?? []).map((row) => String(row.symbol))
  // A malformed name would silently shrink the pool; treat it like a missing label instead.
  if (!poolSymbols.every((symbol) => SAFE_SYMBOL.test(symbol)))
    return { status: 'incomplete', matured: 0, pool: poolSymbols.length, missing_ids: 0 }
  const poolIds = await stockIds(dbs.core, poolSymbols)
  const pool = poolMean(poolSymbols, poolIds, await horizonLabels(dbs.learning, signalDate, 'all'), input.today)
  if (pool.status === 'ready') await input.poolStore?.put(planId, pool).catch(() => undefined)
  return pool
}

/** Own R33 entries: predicted E-hat at entry vs realised five-session pool-relative excess. */
export async function loadOwnTradeCalibration(dbs: DrawdownCheckDatabases, input: { accountId: number; today: string;
  heldSymbols: Set<string>; closed: (date: string) => Promise<boolean>; poolStore?: PoolMeanStore }): Promise<OwnTradeCalibration> {
  const { results: buys } = await dbs.paper.prepare(ENTRY_BUYS_SQL).bind(input.accountId, ENTRY_BUYS_LIMIT).all<EntryBuyRow>()
  const entries = groupEntries(buys ?? [])
  const pairs = entries.map((entry) => [entry.plan_id, entry.symbol])
  const { results: slices } = pairs.length
    ? await dbs.paper.prepare(ENTRY_PLAN_SLICES_SQL).bind(JSON.stringify(pairs), input.accountId).all<PlanTargetRow>()
    : { results: [] as PlanTargetRow[] }
  const sliceByKey = new Map((slices ?? []).map((row) => [`${row.plan_id}:${row.symbol}`, row]))
  // R33 entries only: the plan carries r33_projection (the Ê semantics this panel compares).
  const r33 = entries.flatMap((entry) => {
    const slice = sliceByKey.get(`${entry.plan_id}:${entry.symbol}`)
    return slice && slice.r33 != null ? [{ entry, slice }] : []
  }).sort((a, b) => b.entry.entry_date.localeCompare(a.entry.entry_date) || a.entry.symbol.localeCompare(b.entry.symbol))

  const ids = await stockIds(dbs.core, [...new Set(r33.map(({ entry }) => entry.symbol))])
  const bySignal = new Map<string, typeof r33>()
  for (const item of r33) bySignal.set(item.slice.signal_date, [...(bySignal.get(item.slice.signal_date) ?? []), item])

  const rows: OwnTradeRow[] = []
  for (const [signalDate, items] of bySignal) {
    const tradedIds = items.map(({ entry }) => ids.get(entry.symbol)).filter((id): id is number => id != null)
    const traded = await horizonLabels(dbs.learning, signalDate, [...new Set(tradedIds)])
    const anyMatured = items.some(({ entry }) => labelGrossReturn(traded.get(ids.get(entry.symbol) ?? -1), input.today) != null)
    let pool: PoolOutcome | PoolGap | PoolUnscored | null = null
    if (anyMatured) {
      // The pool of the plan these entries used: one activated plan per signal date; two would be two pools.
      const planIds = [...new Set(items.map(({ entry }) => entry.plan_id))]
      pool = planIds.length === 1 ? await planPoolMean(dbs, input, planIds[0], signalDate)
        : { status: 'incomplete', matured: 0, pool: 0, missing_ids: 0 }
    }
    const expectedExit = anyMatured ? null : await fifthSessionAfter(signalDate, input.closed).catch(() => null)
    for (const { entry, slice } of items) {
      const label = traded.get(ids.get(entry.symbol) ?? -1)
      const gross = labelGrossReturn(label, input.today)
      let outcome: OwnTradeOutcome
      if (!ids.has(entry.symbol)) outcome = { status: 'unavailable', reason: 'stock_identity_missing' }
      else if (gross == null) outcome = label && label.outcome_known_date <= input.today
        ? { status: 'unavailable', reason: 'label_values_invalid' }
        : { status: 'pending', expected_exit_date: label?.exit_date ?? expectedExit }
      else if (pool?.status === 'ready') outcome = { status: 'matured', actual: round(gross - pool.mean), gross: round(gross),
        pool_mean: round(pool.mean), pool_n: pool.n, exit_date: label!.exit_date }
      else if (pool?.status === 'unscored') outcome = { status: 'pool_unscored', exit_date: label!.exit_date,
        unscored: pool.unscored, pool: pool.pool }
      else outcome = { status: 'pool_incomplete', exit_date: label!.exit_date, matured: pool?.status === 'incomplete' ? pool.matured : 0,
        pool: pool?.status === 'incomplete' ? pool.pool : 0 }
      rows.push({ symbol: entry.symbol, plan_id: entry.plan_id, signal_date: signalDate, entry_date: entry.entry_date,
        shares: entry.shares, avg_price: entry.avg_price, still_held: input.heldSymbols.has(entry.symbol),
        predicted: ehatFromPlanRow(slice, entry.symbol), outcome })
    }
  }
  rows.sort((a, b) => b.entry_date.localeCompare(a.entry_date) || a.symbol.localeCompare(b.symbol))
  const matured = rows.filter((row) => row.outcome.status === 'matured' && row.predicted.status === 'ok').length
  return { min_sample: CALIBRATION_MIN_SAMPLE, matured, total: rows.length, conclusive: matured >= CALIBRATION_MIN_SAMPLE,
    rows, label_semantic: 'five_session_pool_relative_excess' }
}

export async function loadDrawdownCheck(dbs: DrawdownCheckDatabases, input: { accountId: number; today: string;
  heldSymbols: Set<string>; closed: (date: string) => Promise<boolean>; poolStore?: PoolMeanStore;
  sharpeThreshold?: number | null; routing: FlowRoutingContext | null }): Promise<DrawdownCheckResponse> {
  const routingMissing = input.routing === null
  const [snapshots, backtest, monteCarlo] = await Promise.all([
    dbs.paper.prepare(DRAWDOWN_SNAPSHOTS_SQL).bind(input.accountId).all<SnapshotRow>(),
    routingMissing
      ? Promise.resolve(undefined)
      : routedQueryFirst<BacktestReferenceRow>({
          domain: 'research',
          db: dbs.research as unknown as D1Database,
          routing: input.routing!,
          sql: BACKTEST_REFERENCE_DUAL_SQL,
        }).catch(() => undefined),
    routingMissing
      ? Promise.resolve(undefined)
      : routedQueryFirst<MonteCarloReferenceRow>({
          domain: 'research',
          db: dbs.research as unknown as D1Database,
          routing: input.routing!,
          sql: MONTE_CARLO_REFERENCE_DUAL_SQL,
        }).catch(() => undefined),
  ])
  let ownTrades: DrawdownCheckResponse['own_trades']
  try {
    ownTrades = await loadOwnTradeCalibration(dbs, input)
  } catch (error) {
    console.warn('[paper/drawdown-check] own trade calibration failed:', error)
    ownTrades = { status: 'unavailable', reason: 'own_trade_calibration_query_failed' }
  }
  const snapshotRows = snapshots.results ?? []
  return {
    status: 'success',
    drawdown: drawdownFromSnapshots(snapshotRows),
    rolling_sharpe: rollingSharpeFromSnapshots(snapshotRows, input.sharpeThreshold),
    references: {
      backtest_mdd: backtest === undefined
        ? { status: 'missing', key: 'backtest_mdd', reason: routingMissing ? 'research_routing_unavailable' : 'backtest_query_failed' }
        : backtestReference(backtest),
      mc_p95: monteCarlo === undefined
        ? { status: 'missing', key: 'mc_p95', reason: routingMissing ? 'research_routing_unavailable' : 'monte_carlo_query_failed' }
        : monteCarloReference(monteCarlo),
    },
    own_trades: ownTrades,
  }
}
