/** v6 ④ / ① reads (11/26 Wei: 研究資料新鮮度 folded into ④ and ①, no new dashboard, no new ops tables).
 * Each answers one question from rows that already exist; every read is an index seek (monitoringV6Endpoints.test.ts).
 * - /v1/policy/seal: was today's formal plan sealed before the premarket cutoff (paper_daily_plan_heads_v1 is written only
 *   then, persistDailyReview), and the 14-day history of sealed / missing trading days.
 * - /v1/opb/ledger: how far the OPB reward ledger lags in trading days, and how much of it the live context has
 *   (dispatched by the latest activated plan's $.opb.schema_version: l4_opb_arm_replay_v1 for v2, l4_opb_arm_replay_v2 for v3).
 * - /v1/models/serving: per published model and trading day, whether the day's predictions were served, and which
 *   champion version served them (model_champion_history).
 * - /v1/models/rolling-ic: per active model daily cross-sectional IC (model_health_daily) with 20-day rolling mean
 *   (null below 10 valid days) and champion version switch dates.
 * - /v1/serving-guard: the T+5 serving-forward guard of the Fusion artifact (expected_return_forward_guard_state):
 *   degraded / recovery streaks against the 3-date thresholds of expected_return_serving_forward_guard.py. */
import { publishedAlphaModelOrderProjected } from '../lib/alphaModelRoster'
import { premarketPublicationCutoff } from '../lib/premarketPublicationWindow'
import { addDays, TW_OFFSET_MS, twDate, type MonitoringEnv } from './env'
import { PAPER_ACCOUNT_ID } from './paperNav'
import { replayTableForSchema } from './opb'
import { isTradingDay, previousTradingDay } from './tradingDay'

/** Trading days in [from, to], oldest first (KV calendar, memoized per day). */
export async function tradingDaysBetween(env: Pick<MonitoringEnv, 'KV' | 'MEMO'>, from: string, to: string): Promise<string[]> {
  const out: string[] = []
  for (let date = from; date <= to; date = addDays(date, 1)) if (await isTradingDay(env, date)) out.push(date)
  return out
}
const twMinutes = (nowMs: number) => Math.floor(((nowMs + TW_OFFSET_MS) % 86_400_000) / 60_000)
/** SQLite CURRENT_TIMESTAMP ('YYYY-MM-DD HH:MM:SS', UTC) or an ISO stamp, to epoch ms. */
const utcMs = (value: string | null | undefined) => value ? Date.parse(/[zZ]|[+-]\d\d:\d\d$/.test(value) ? value : `${value.replace(' ', 'T')}Z`) : NaN

/* ---- /v1/policy/seal ---- */

export const SEAL_DAYS = 14
const HEADS_SQL = 'SELECT trade_date, plan_id FROM paper_daily_plan_heads_v1 WHERE account_id = ? AND trade_date >= ? AND trade_date <= ?'
// GROUP BY the primary key's second column after its first: no temp B-tree.
const REVIEWS_SQL = `SELECT trade_date, MIN(created_at) AS first_sealed_at, MAX(created_at) AS last_revised_at, MAX(revision) AS revision
  FROM paper_daily_plan_reviews_v1 WHERE account_id = ? AND trade_date >= ? AND trade_date <= ? GROUP BY trade_date`

export async function policySealReport(env: MonitoringEnv, nowMs: number) {
  const today = twDate(nowMs)
  const since = addDays(today, -(SEAL_DAYS - 1))
  const [heads, reviews, days] = await Promise.all([
    env.PAPER_DB.prepare(HEADS_SQL).bind(PAPER_ACCOUNT_ID, since, today).all<{ trade_date: string; plan_id: string }>(),
    env.PAPER_DB.prepare(REVIEWS_SQL).bind(PAPER_ACCOUNT_ID, since, today)
      .all<{ trade_date: string; first_sealed_at: string; last_revised_at: string; revision: number }>(),
    tradingDaysBetween(env, since, today),
  ])
  const head = new Map((heads.results ?? []).map((row) => [row.trade_date, row]))
  const review = new Map((reviews.results ?? []).map((row) => [row.trade_date, row]))
  const rows = days.map((date) => {
    const sealed = head.get(date)
    const cutoffMs = premarketPublicationCutoff(date)
    const first = sealed ? review.get(date) : undefined
    const sealedMs = utcMs(first?.first_sealed_at)
    return {
      date, status: sealed ? 'sealed' : nowMs < cutoffMs ? 'waiting' : 'missing', plan_id: sealed?.plan_id ?? null,
      sealed_at: first?.first_sealed_at ?? null, revised_at: first && first.revision > 0 ? first.last_revised_at : null, revision: first?.revision ?? null,
      cutoff_at: new Date(cutoffMs).toISOString(),
      minutes_before_cutoff: Number.isFinite(sealedMs) ? Math.round((cutoffMs - sealedMs) / 60_000) : null,
    }
  })
  const todayRow = rows.find((row) => row.date === today) ?? null
  return {
    account_id: PAPER_ACCOUNT_ID, today, since, days: SEAL_DAYS,
    definitions: { sealed: 'paper_daily_plan_heads_v1 has the trade date (first published before the premarket cutoff, persistDailyReview)' },
    summary: {
      today_trading: todayRow != null, today_status: todayRow?.status ?? 'not_trading', today_sealed_at: todayRow?.sealed_at ?? null,
      today_cutoff_at: todayRow?.cutoff_at ?? null, trading_days: rows.length,
      sealed_days: rows.filter((row) => row.status === 'sealed').length, missing_days: rows.filter((row) => row.status === 'missing').length,
      latest_missing_date: rows.filter((row) => row.status === 'missing').at(-1)?.date ?? null,
    },
    rows,
  }
}

/* ---- /v1/opb/ledger ---- */

/** Rowid tail of the replay ledger:
 * - v1: one nightly run inserts at most 10 dates × 6 arms (BACKFILL_DATES_PER_RUN), so 128 covers ~2 runs.
 * - v2: one nightly run inserts up to 10 dates × 4–6 arms × 5 session offsets = 200–300 rows, so 512 covers ~2 runs.
 * known_date has no global index; we also take max(tail, current_context) so historical warm-start rows cannot mask fresher live dates. */
export const LEDGER_TAIL_ROWS = 128
export const LEDGER_TAIL_ROWS_V2 = 512
/** The daily closure that writes the replay (active8-oof-daily, 14:30 TW) is counted as run from 16:00 TW. */
const CLOSURE_DONE_MINUTES = 16 * 60
/** Lags are counted up to this many trading days (then served as this value with lag_capped). */
export const LEDGER_LAG_CAP = 20
const LEDGER_PLAN_DAYS = 10
const LEDGER_PLANS_SQL = `SELECT signal_date, activated, created_at,
  json_extract(payload_json, '$.opb.context_identity') AS context_identity,
  json_extract(payload_json, '$.opb.schema_version') AS schema_version
  FROM l4_portfolio_plans_v1 WHERE account_id = ? AND signal_date >= ?`
export const LEDGER_TAIL_V1_SQL = `SELECT MAX(known_date) AS last_known_date, MAX(signal_date) AS last_signal_date, COUNT(*) AS tail_rows
  FROM l4_opb_arm_replay_v1 WHERE rowid > (SELECT MAX(rowid) FROM l4_opb_arm_replay_v1) - ?`
export const LEDGER_TAIL_V2_SQL = `SELECT MAX(known_date) AS last_known_date, MAX(signal_date) AS last_signal_date, COUNT(*) AS tail_rows
  FROM l4_opb_arm_replay_v2 WHERE rowid > (SELECT MAX(rowid) FROM l4_opb_arm_replay_v2) - ?`
/** A context's rows/days are counted up to this cap via PK prefix covering index (no temp B-tree):
 * - v1: row cap 500 (observations × arms is far below it).
 * - v2: distinct signal_date cap 120 (~6 months of trading days, twice the 60-observation window; at 20 rows/day = ~2,400 rows). */
export const LEDGER_CONTEXT_ROW_CAP = 500
export const LEDGER_CONTEXT_DAY_CAP_V2 = 120
export const LEDGER_CONTEXT_COUNT_V1_SQL = 'SELECT COUNT(*) AS rows_in_context FROM (SELECT 1 FROM l4_opb_arm_replay_v1 WHERE context_identity = ? LIMIT ?)'
export const LEDGER_CONTEXT_DAYS_V2_SQL = 'SELECT signal_date, COUNT(*) AS rows_in_day FROM l4_opb_arm_replay_v2 WHERE context_identity = ? GROUP BY signal_date LIMIT ?'
export const LEDGER_CONTEXT_LAST_V1_SQL = 'SELECT known_date FROM l4_opb_arm_replay_v1 WHERE context_identity = ? ORDER BY known_date DESC LIMIT 1'
export const LEDGER_CONTEXT_LAST_V2_SQL = 'SELECT known_date FROM l4_opb_arm_replay_v2 WHERE context_identity = ? ORDER BY known_date DESC LIMIT 1'

const maxIsoDate = (a: string | null | undefined, b: string | null | undefined): string | null => {
  const va = typeof a === 'string' && a ? a : null
  const vb = typeof b === 'string' && b ? b : null
  if (!va) return vb
  if (!vb) return va
  return va >= vb ? va : vb
}

/** Trading days after `last` up to and including `expected` (0 when last >= expected), walking back at most `cap`. */
async function tradingLag(env: MonitoringEnv, last: string | null, expected: string | null, cap = LEDGER_LAG_CAP) {
  if (!last || !expected) return { lag: null as number | null, capped: false }
  let lag = 0
  for (let date = expected; date > last; date = addDays(date, -1)) {
    if (await isTradingDay(env, date)) lag += 1
    if (lag >= cap) return { lag: cap, capped: true }
  }
  return { lag, capped: false }
}

export async function opbLedgerReport(env: MonitoringEnv, nowMs: number) {
  const today = twDate(nowMs)
  const [plans, todayTrading] = await Promise.all([
    env.PAPER_DB.prepare(LEDGER_PLANS_SQL).bind(PAPER_ACCOUNT_ID, addDays(today, -(LEDGER_PLAN_DAYS - 1)))
      .all<{ signal_date: string; activated: number; created_at: string; context_identity: string | null; schema_version: string | null }>(),
    isTradingDay(env, today),
  ])
  const activated = (plans.results ?? []).filter((row) => row.activated === 1)
    .sort((a, b) => a.signal_date.localeCompare(b.signal_date) || a.created_at.localeCompare(b.created_at))
  const latest = activated.at(-1) ?? null
  const context = latest?.context_identity ?? null
  const replayTable = replayTableForSchema(latest?.schema_version)

  const tailPromise = env.LEARNING_DB
    .prepare(replayTable === 'v2' ? LEDGER_TAIL_V2_SQL : LEDGER_TAIL_V1_SQL)
    .bind(replayTable === 'v2' ? LEDGER_TAIL_ROWS_V2 : LEDGER_TAIL_ROWS)
    .first<{ last_known_date: string | null; last_signal_date: string | null; tail_rows: number }>()

  const countPromise = !context
    ? Promise.resolve<{ rows: number; signalDays: number | null; capped: boolean; lastSignalDate: string | null } | null>(null)
    : replayTable === 'v2'
      ? env.LEARNING_DB.prepare(LEDGER_CONTEXT_DAYS_V2_SQL).bind(context, LEDGER_CONTEXT_DAY_CAP_V2)
          .all<{ signal_date: string; rows_in_day: number }>()
          .then((res) => {
            const dayRows = res.results ?? []
            return {
              rows: dayRows.reduce((sum, row) => sum + Number(row.rows_in_day ?? 0), 0),
              signalDays: dayRows.length,
              capped: dayRows.length >= LEDGER_CONTEXT_DAY_CAP_V2,
              lastSignalDate: dayRows.at(-1)?.signal_date ?? null,
            }
          })
      : env.LEARNING_DB.prepare(LEDGER_CONTEXT_COUNT_V1_SQL).bind(context, LEDGER_CONTEXT_ROW_CAP)
          .first<{ rows_in_context: number }>()
          .then((row) => {
            const rows = Number(row?.rows_in_context ?? 0)
            return {
              rows,
              signalDays: rows === 0 ? 0 : null,
              capped: rows >= LEDGER_CONTEXT_ROW_CAP,
              lastSignalDate: null,
            }
          })

  const newestPromise = context
    ? env.LEARNING_DB
        .prepare(replayTable === 'v2' ? LEDGER_CONTEXT_LAST_V2_SQL : LEDGER_CONTEXT_LAST_V1_SQL)
        .bind(context)
        .first<{ known_date: string }>()
    : Promise.resolve(null)

  const [tail, counted, newest] = await Promise.all([tailPromise, countPromise, newestPromise])
  const current = counted ? {
    rows_in_context: counted.rows,
    signal_days_in_context: counted.signalDays,
    rows_capped: counted.capped,
    last_known_date: newest?.known_date ?? null,
    last_signal_date: counted.lastSignalDate,
  } : null
  const ledgerLastKnown = maxIsoDate(tail?.last_known_date, current?.last_known_date)
  const ledgerLastSignal = maxIsoDate(tail?.last_signal_date, current?.last_signal_date)
  // The latest closure that has run, and the newest known_date it can replay (known_date < its business date).
  const lastClosure = todayTrading && twMinutes(nowMs) >= CLOSURE_DONE_MINUTES ? today : await previousTradingDay(env, today)
  const expectedKnown = lastClosure ? await previousTradingDay(env, lastClosure) : null
  const ledger = await tradingLag(env, ledgerLastKnown, expectedKnown)
  const live = await tradingLag(env, current?.last_known_date ?? null, expectedKnown)
  const contextSince = context ? activated.find((row) => row.context_identity === context)?.signal_date ?? null : null
  return {
    today, expected_known_date: expectedKnown, last_closure_date: lastClosure,
    definitions: {
      replay_table: 'v1 = l4_opb_arm_replay_v1 (OPB v2); v2 = l4_opb_arm_replay_v2 (OPB v3+), dispatched by latest activated plan $.opb.schema_version',
      lag_trading_days: 'trading days after the newest replay known_date up to expected_known_date (the trading day before the latest daily closure); 0 = current',
      current_context: 'the OPB context of the newest activated plan; current_context_rows and current_context_signal_days report ledger coverage across all row_kind/status (selection evidence depends on admission switches and status)',
    },
    summary: {
      replay_table: replayTable,
      ledger_last_known_date: ledgerLastKnown, ledger_last_signal_date: ledgerLastSignal,
      lag_trading_days: ledger.lag, lag_capped: ledger.capped,
      current_context_identity: context, current_context_since: contextSince,
      current_context_rows: current?.rows_in_context ?? 0,
      current_context_signal_days: current ? current.signal_days_in_context : 0,
      current_context_rows_capped: current?.rows_capped ?? false,
      current_context_last_known_date: current?.last_known_date ?? null, current_context_lag_trading_days: live.lag, current_context_lag_capped: live.capped,
      latest_plan_signal_date: latest?.signal_date ?? null,
    },
    rows: [{ ledger: 'all_contexts', last_known_date: ledgerLastKnown, lag_trading_days: ledger.lag },
      { ledger: 'current_context', last_known_date: current?.last_known_date ?? null, lag_trading_days: live.lag }],
  }
}

/* ---- /v1/models/serving ---- */

export const SERVING_DAYS = 14
/** Predictions of a signal date land on the next trading day's morning (L3 by ~08:00 TW; a Friday's on Monday: 10/30, 11/06
 * and 11/20 rows written Sun 23:2x UTC): until 09:00 of the trading day after it, a date is pending, not missing. */
const PIPELINE_DONE_MINUTES = 9 * 60
const SERVED_SQL = 'SELECT 1 AS served FROM predictions WHERE prediction_date = ? AND model_name = ? LIMIT 1'
const CHAMPION_BEFORE_SQL = `SELECT model_name, version, effective_at FROM model_champion_history
 WHERE model_name = ? AND effective_at < ? ORDER BY effective_at DESC LIMIT 1`
const championWindowSql = (models: number) => `SELECT model_name, version, effective_at FROM model_champion_history
 WHERE model_name IN (${Array(models).fill('?').join(', ')}) AND effective_at >= ?`

type Champion = { model_name: string; version: string; effective_at: string }

/** Loads model_champion_history for `models` covering `[since, ∞)` via indexed seeks and returns `versionOn(model, date)`. */
async function loadChampionVersionLookup(db: D1Database, models: readonly string[], since: string) {
  // Window start as the UTC instant of `since` 00:00 TW, in model_champion_history's ISO shape.
  const sinceUtc = new Date(Date.parse(`${since}T00:00:00Z`) - TW_OFFSET_MS).toISOString().slice(0, 19)
  const [before, inWindow] = await Promise.all([
    models.length ? db.batch<Champion>(models.map((model) => db.prepare(CHAMPION_BEFORE_SQL).bind(model, sinceUtc))) : [],
    models.length ? db.prepare(championWindowSql(models.length)).bind(...models, sinceUtc).all<Champion>() : null,
  ])
  const history = [...before.flatMap((result) => result.results ?? []), ...(inWindow?.results ?? [])]
    .sort((a, b) => utcMs(a.effective_at) - utcMs(b.effective_at))
  /** The champion in effect at the end of a TW date. */
  const versionOn = (model: string, date: string) => {
    const end = Date.parse(`${addDays(date, 1)}T00:00:00Z`) - TW_OFFSET_MS
    return history.filter((row) => row.model_name === model && utcMs(row.effective_at) < end).at(-1)?.version ?? null
  }
  return { history, versionOn }
}

export async function modelServingReport(env: MonitoringEnv, nowMs: number) {
  const today = twDate(nowMs)
  const since = addDays(today, -(SERVING_DAYS - 1))
  const db = env.LEARNING_DB
  const [models, days, prevTrading] = await Promise.all([
    publishedAlphaModelOrderProjected(db), tradingDaysBetween(env, since, today), previousTradingDay(env, today)])
  const pairs = days.flatMap((date) => models.map((model) => ({ date, model })))
  const [served, { versionOn }] = await Promise.all([
    pairs.length ? db.batch<{ served: number }>(pairs.map(({ date, model }) => db.prepare(SERVED_SQL).bind(date, model))) : [],
    loadChampionVersionLookup(db, models, since),
  ])
  // The last date whose predictions are due: the previous trading day once today trades and it is past 09:00, else the
  // trading day before that (a weekend or holiday waits for the next trading morning).
  const lastDue = (await isTradingDay(env, today)) && twMinutes(nowMs) >= PIPELINE_DONE_MINUTES
    ? prevTrading : prevTrading ? await previousTradingDay(env, prevTrading) : null
  const pending = (date: string) => date === today || (lastDue !== null && date > lastDue)
  const rows = pairs.map(({ date, model }, i) => {
    const version = versionOn(model, date)
    const previous = days.indexOf(date) > 0 ? versionOn(model, days[days.indexOf(date) - 1]) : version
    const isServed = (served[i]?.results ?? []).length > 0
    const state = isServed ? (version && previous && version !== previous ? 'switched' : 'serving') : pending(date) ? 'pending' : 'missing'
    return { date, model_name: model, state, version, cell: `${state}|${version ?? '—'}` }
  })
  const latestDone = [...days].reverse().find((date) => !pending(date)) ?? null
  return {
    today, since, days: SERVING_DAYS, models,
    definitions: {
      serving: 'predictions has rows for the model and prediction_date', switched: 'served, and the champion version changed since the previous trading day',
      pending: 'not due until 09:00 TW of the next trading day', missing: 'past 09:00 TW of the next trading day without predictions for the model',
    },
    summary: {
      model_count: models.length, trading_days: days.length, latest_finished_date: latestDone,
      missing_cells: rows.filter((row) => row.state === 'missing').length,
      latest_missing_models: latestDone ? rows.filter((row) => row.date === latestDone && row.state === 'missing').map((row) => row.model_name) : [],
    },
    rows,
  }
}

/* ---- /v1/models/rolling-ic (board#219 OBS-IC) ---- */

export const ROLLING_IC_DEFAULT_DAYS = 60
export const ROLLING_IC_MAX_DAYS = 90
export const ROLLING_IC_WINDOW = 20
export const ROLLING_IC_MIN_DAYS = 10
// Uses idx_model_health_date (date DESC); sort in JS so SQLite needs 0 SCAN and 0 temp B-tree.
export const ROLLING_IC_SQL = 'SELECT date, model_name, ic_mean FROM model_health_daily WHERE date >= ?'
export const ROLLING_IC_PG_SQL = 'SELECT date, model_name, ic_mean FROM learning.model_health_daily WHERE date >= $1'

type ModelHealthDailyRow = { date: string; model_name: string; ic_mean: number | null }

export async function modelRollingIcReport(env: MonitoringEnv, nowMs: number, days = ROLLING_IC_DEFAULT_DAYS) {
  const today = twDate(nowMs)
  const since = addDays(today, -(days - 1))
  const db = env.LEARNING_DB
  const [models, healthRes, tradingDays] = await Promise.all([
    publishedAlphaModelOrderProjected(db),
    db.prepare(ROLLING_IC_SQL).bind(since).all<ModelHealthDailyRow>(),
    tradingDaysBetween(env, since, today),
  ])
  const { versionOn } = await loadChampionVersionLookup(db, models, since)

  const activeOrder = new Map(models.map((name, idx) => [name, idx]))
  const byModelDate = new Map<string, Map<string, number | null>>()
  const dateSet = new Set<string>(tradingDays)
  for (const row of healthRes.results ?? []) {
    if (!activeOrder.has(row.model_name)) continue
    dateSet.add(row.date)
    let modelDates = byModelDate.get(row.model_name)
    if (!modelDates) {
      modelDates = new Map<string, number | null>()
      byModelDate.set(row.model_name, modelDates)
    }
    const raw = row.ic_mean
    modelDates.set(row.date, raw != null && Number.isFinite(Number(raw)) ? Number(raw) : null)
  }
  const allDates = [...dateSet].sort()

  const rows: Array<{
    date: string
    model_name: string
    daily_ic: number | null
    rolling_ic_20d: number | null
    valid_days: number
  }> = []
  let modelsWithRollingIc = 0

  for (const model of models) {
    const modelDates = byModelDate.get(model)
    const windowValues: number[] = []
    let hasRolling = false
    for (const date of allDates) {
      // Emit an explicit null row on trading days where this model has no daily IC so Grafana spanNulls:false breaks the line.
      const dailyIc = modelDates?.get(date) ?? null
      if (dailyIc !== null) {
        windowValues.push(dailyIc)
        if (windowValues.length > ROLLING_IC_WINDOW) windowValues.shift()
      }
      const validDays = windowValues.length
      const rollingIc = dailyIc !== null && validDays >= ROLLING_IC_MIN_DAYS
        ? Math.round((windowValues.reduce((sum, v) => sum + v, 0) / validDays) * 1e6) / 1e6
        : null
      if (rollingIc !== null) hasRolling = true
      rows.push({
        date,
        model_name: model,
        daily_ic: dailyIc,
        rolling_ic_20d: rollingIc,
        valid_days: validDays,
      })
    }
    if (hasRolling) modelsWithRollingIc += 1
  }

  rows.sort((a, b) => a.date.localeCompare(b.date) || (activeOrder.get(a.model_name) ?? 0) - (activeOrder.get(b.model_name) ?? 0))
  let latestDataDate: string | null = null
  for (let i = rows.length - 1; i >= 0; i -= 1) {
    if (rows[i].daily_ic !== null) {
      latestDataDate = rows[i].date
      break
    }
  }

  const versionSwitches: Array<{
    date: string
    models: string[]
    versions: Record<string, { from: string; to: string }>
  }> = []
  for (let i = 0; i < tradingDays.length; i += 1) {
    const date = tradingDays[i]
    const prevDate = i > 0 ? tradingDays[i - 1] : addDays(since, -1)
    const switchedModels: string[] = []
    const versions: Record<string, { from: string; to: string }> = {}
    for (const model of models) {
      const current = versionOn(model, date)
      const previous = versionOn(model, prevDate)
      if (current && previous && current !== previous) {
        switchedModels.push(model)
        versions[model] = { from: previous, to: current }
      }
    }
    if (switchedModels.length > 0) {
      versionSwitches.push({ date, models: switchedModels, versions })
    }
  }

  return {
    today,
    since,
    days,
    window_days: ROLLING_IC_WINDOW,
    min_days: ROLLING_IC_MIN_DAYS,
    models,
    definitions: {
      daily_ic: 'per-model cross-sectional Spearman rank IC on each prediction_date (model_health_daily.ic_mean); null on trading days without a value',
      rolling_ic_20d: 'mean of the trailing 20 valid daily IC dates per model; null when fewer than 10 valid dates exist or on missing trading days',
      version_switches: 'trading days on which an active model champion version changed (model_champion_history)',
    },
    summary: {
      model_count: models.length,
      models_with_rolling_ic: modelsWithRollingIc,
      row_count: rows.length,
      latest_date: latestDataDate,
      switch_count: versionSwitches.length,
    },
    version_switches: versionSwitches,
    rows,
  }
}

/* ---- /v1/serving-guard ---- */

/** expected_return_serving_forward_guard.py: three jointly inferior forward dates bypass the residual, three passing
 * dates recover it, from five evaluable dates. */
export const GUARD_THRESHOLDS = { degraded_streak_to_bypass: 3, pass_streak_to_recover: 3, min_evaluable_dates: 5 } as const
export const GUARD_EVALUATION_DAYS = 30
const GUARD_SQL = `SELECT model_name, artifact_id, model_fingerprint, model_version, state, evaluable_date_count, degraded_streak, recovery_streak,
       last_prediction_date, json_extract(evidence_json, '$.reason') AS reason, updated_at
  FROM expected_return_forward_guard_state WHERE model_name = 'allocator_ev_fusion'`
const GUARD_EVALUATIONS_SQL = `SELECT prediction_date, label_known_date, quality_decision, sample_count, corr_delta, spread_delta
  FROM expected_return_serving_forward_evaluations WHERE artifact_id = ? AND model_fingerprint = ? AND prediction_date >= ?`

type GuardRow = { model_name: string; artifact_id: string; model_fingerprint: string; model_version: string; state: 'monitoring' | 'residual_bypass'
  evaluable_date_count: number; degraded_streak: number; recovery_streak: number; last_prediction_date: string; reason: string | null; updated_at: string }

/** expectedReturnServingState.ts EXPECTED_RETURN_SERVING_STATE_KEY (not imported: that module pulls the main Worker's
 * serving registry into this bundle; monitoringV6Endpoints.test.ts asserts the two are equal). */
export const SERVING_STATE_KEY = 'expected-return:serving-state:v1'
/** The Fusion artifact the main Worker serves: none while trading:config carries l4Distribution (readNewL4ServingState
 * retires Fusion), else the persisted serving state's allocator_ev_fusion (refreshExpectedReturnServingState). KV only,
 * read only when a guard row exists. */
async function servingFusionIdentity(env: MonitoringEnv): Promise<{ artifact_id: string | null; model_fingerprint: string | null; source: string }> {
  const config = await env.KV.get('trading:config', 'json') as Record<string, unknown> | null
  if (config?.l4Distribution != null) return { artifact_id: null, model_fingerprint: null, source: 'l4_distribution_retires_fusion' }
  const state = await env.KV.get(SERVING_STATE_KEY, 'json') as
    { artifacts?: { allocator_ev_fusion?: { artifact_id?: string | null; model_fingerprint?: string | null } } } | null
  const fusion = state?.artifacts?.allocator_ev_fusion
  return { artifact_id: fusion?.artifact_id ?? null, model_fingerprint: fusion?.model_fingerprint ?? null, source: state ? 'serving_state' : 'serving_state_missing' }
}

export async function servingGuardReport(env: MonitoringEnv, nowMs: number) {
  const guard = await env.LEARNING_DB.prepare(GUARD_SQL).first<GuardRow>()
  // pipelineDecisionMaturity: a guard row counts only when it is bound to the serving Fusion artifact and fingerprint.
  const serving = guard ? await servingFusionIdentity(env) : null
  const bound = Boolean(guard && serving?.artifact_id && serving.model_fingerprint
    && guard.artifact_id === serving.artifact_id && guard.model_fingerprint === serving.model_fingerprint)
  const evaluations = guard && bound
    ? (await env.LEARNING_DB.prepare(GUARD_EVALUATIONS_SQL).bind(guard.artifact_id, guard.model_fingerprint, addDays(twDate(nowMs), -GUARD_EVALUATION_DAYS))
      .all<{ prediction_date: string; label_known_date: string; quality_decision: string; sample_count: number; corr_delta: number | null; spread_delta: number | null }>()).results ?? []
    : []
  const status = !guard ? 'not_applicable' : !bound ? 'mismatch' : guard.state === 'residual_bypass' ? 'bypass' : guard.degraded_streak > 0 ? 'warning' : 'monitoring'
  const streaks = guard && bound
  return {
    thresholds: GUARD_THRESHOLDS,
    definitions: {
      not_applicable: 'no guard row: no Fusion residual is serving, so no T+5 guard is required (pipelineDecisionMaturity no_serving_residual_guard_required)',
      mismatch: 'a guard row not bound to the serving Fusion artifact_id and model_fingerprint (runtime_guard_identity_mismatch); its streaks are not served',
    },
    summary: {
      status, state: guard?.state ?? null, identity_bound: guard ? bound : null, serving_identity_source: serving?.source ?? null,
      guard_artifact_id: guard?.artifact_id ?? null, serving_artifact_id: serving?.artifact_id ?? null,
      degraded_streak: streaks ? guard.degraded_streak : null, recovery_streak: streaks ? guard.recovery_streak : null,
      evaluable_date_count: streaks ? guard.evaluable_date_count : null, last_prediction_date: guard?.last_prediction_date ?? null,
      model_version: guard?.model_version ?? null, reason: !guard ? null : bound ? guard.reason : 'runtime_guard_identity_mismatch', updated_at: guard?.updated_at ?? null,
    },
    rows: evaluations.sort((a, b) => a.prediction_date.localeCompare(b.prediction_date)),
  }
}

/* ---- /v1/models/signal-buckets (board#221 OBS-SIGBUCKET) ---- */

/** Mirror of signalStrengthBuckets.ts constants (kept out of monitoring bundle imports;
 * monitoringV6Endpoints.test.ts asserts exact equality). */
export const SIGNAL_BUCKETS_SCHEME = 'ehat-over-cost-v1'
export const SIGNAL_BUCKETS_MAX_TRADING_DAYS = 120
export const SIGNAL_BUCKETS_HAC_LAG = 4
export const SIGNAL_BUCKETS_HAC_LEVEL = 0.90
/** Two-sided 90% normal quantile Φ⁻¹(0.95), matching statsmodels conf_int(alpha=0.10, use_t=False). */
export const Z_90_TWO_SIDED = 1.6448536269514722

const SIGNAL_BUCKETS_LOOKBACK_CALENDAR_DAYS = 190
const SIGNAL_BUCKETS_DISPLAY_ORDER = ['k<=0', '0-0.5', '0.5-1', '1-1.5', '1.5-2', '>2', 'unscored'] as const
type SignalBucketId = (typeof SIGNAL_BUCKETS_DISPLAY_ORDER)[number]

const SIGNAL_BUCKET_META: Record<SignalBucketId, { label: string; group: 'sell' | 'hold' | 'buy' | 'unscored'; fieldKey: string }> = {
  'k<=0': { label: '≤0', group: 'sell', fieldKey: 'sell' },
  '0-0.5': { label: '0–0.5', group: 'hold', fieldKey: 'hold_low' },
  '0.5-1': { label: '0.5–1', group: 'hold', fieldKey: 'hold_high' },
  '1-1.5': { label: '1–1.5', group: 'buy', fieldKey: 'buy_low' },
  '1.5-2': { label: '1.5–2', group: 'buy', fieldKey: 'buy_mid' },
  '>2': { label: '>2', group: 'buy', fieldKey: 'buy_high' },
  unscored: { label: '無分數', group: 'unscored', fieldKey: 'unscored' },
}

// Primary key is (prediction_date, bucket_scheme, bucket): seek prediction_date >= ? with 0 SCAN and 0 temp B-tree (sort in JS).
export const SIGNAL_BUCKETS_SQL = `SELECT prediction_date, bucket_scheme, bucket, n_rows, n_matured,
  sum_ehat_over_cost, sum_net_return, sum_net_return_sq, sum_excess_return, sum_excess_return_sq,
  day_rows, round_trip_cost, label_schema_version, computed_at
  FROM signal_strength_bucket_daily_v1
  WHERE bucket_scheme = ? AND prediction_date >= ?`

export interface WeightedHacPoint {
  date: string
  mean: number
  weight: number
}

export interface WeightedHac90Estimate {
  mean: number | null
  se: number | null
  ci90_low: number | null
  ci90_high: number | null
  matured_days: number
  total_matured: number
}

/**
 * Weighted Newey-West HAC90 confidence interval (Bartlett kernel, maxlags = min(lag, T - 1),
 * small-sample df correction T / (T - 1), two-sided 90% normal CI).
 * Algebraically identical to Python statsmodels:
 *   sm.WLS(y, np.ones(T), weights=w).fit(cov_type='HAC', cov_kwds={'maxlags': lag})
 *   res.conf_int(alpha=0.10)
 */
export function weightedNeweyWestHac90(
  points: readonly WeightedHacPoint[],
  lag: number = SIGNAL_BUCKETS_HAC_LAG,
): WeightedHac90Estimate {
  const valid = points.filter((p) => Number.isFinite(p.mean) && Number.isFinite(p.weight) && p.weight > 0)
  const T = valid.length
  if (T === 0) {
    return { mean: null, se: null, ci90_low: null, ci90_high: null, matured_days: 0, total_matured: 0 }
  }
  const totalWeight = valid.reduce((sum, p) => sum + p.weight, 0)
  const mean = valid.reduce((sum, p) => sum + p.weight * p.mean, 0) / totalWeight
  if (T === 1) {
    return { mean, se: null, ci90_low: null, ci90_high: null, matured_days: 1, total_matured: totalWeight }
  }
  const scores = valid.map((p) => (p.weight / totalWeight) * (p.mean - mean))
  let rawVar = 0
  for (let t = 0; t < T; t += 1) rawVar += scores[t] * scores[t]
  const effectiveLag = Math.min(Math.max(0, Math.floor(lag)), T - 1)
  for (let k = 1; k <= effectiveLag; k += 1) {
    const bartlett = 1 - k / (effectiveLag + 1)
    let gammaK = 0
    for (let t = k; t < T; t += 1) gammaK += scores[t] * scores[t - k]
    rawVar += 2 * bartlett * gammaK
  }
  const variance = Math.max(0, rawVar) * (T / (T - 1))
  const se = Math.sqrt(variance)
  const half = Z_90_TWO_SIDED * se
  return {
    mean,
    se,
    ci90_low: mean - half,
    ci90_high: mean + half,
    matured_days: T,
    total_matured: totalWeight,
  }
}

function ciOverlaps(a: WeightedHac90Estimate, b: WeightedHac90Estimate): boolean | null {
  if (a.ci90_low == null || a.ci90_high == null || b.ci90_low == null || b.ci90_high == null) return null
  return a.ci90_low <= b.ci90_high && b.ci90_low <= a.ci90_high
}

type SignalBucketDbRow = {
  prediction_date: string
  bucket_scheme: string
  bucket: string
  n_rows: number
  n_matured: number
  sum_ehat_over_cost: number | null
  sum_net_return: number | null
  sum_net_return_sq: number | null
  sum_excess_return: number | null
  sum_excess_return_sq: number | null
  day_rows: number
  round_trip_cost: number | null
  label_schema_version: string | null
  computed_at: string
}

export async function signalBucketsReport(env: MonitoringEnv, nowMs: number) {
  const today = twDate(nowMs)
  const querySince = addDays(today, -SIGNAL_BUCKETS_LOOKBACK_CALENDAR_DAYS)
  const res = await env.LEARNING_DB
    .prepare(SIGNAL_BUCKETS_SQL)
    .bind(SIGNAL_BUCKETS_SCHEME, querySince)
    .all<SignalBucketDbRow>()
  const rawRows = res.results ?? []

  // Group by prediction_date, sort ascending, and cap to the latest 120 trading days (<= 840 bucket rows).
  const byDate = new Map<string, SignalBucketDbRow[]>()
  for (const row of rawRows) {
    const list = byDate.get(row.prediction_date) ?? []
    list.push(row)
    byDate.set(row.prediction_date, list)
  }
  const allDates = [...byDate.keys()].sort()
  const dates = allDates.slice(-SIGNAL_BUCKETS_MAX_TRADING_DAYS)

  const dailyRows = dates.map((predictionDate) => {
    const dayBucketRows = byDate.get(predictionDate) ?? []
    const counts: Record<string, number> = {
      sell: 0, hold_low: 0, hold_high: 0, buy_low: 0, buy_mid: 0, buy_high: 0, unscored: 0,
    }
    const rawCounts: Record<string, number> = {
      'k<=0': 0, '0-0.5': 0, '0.5-1': 0, '1-1.5': 0, '1.5-2': 0, '>2': 0, unscored: 0,
    }
    let dayRows = 0
    let maturedRows = 0
    let roundTripCost: number | null = null
    for (const r of dayBucketRows) {
      dayRows = Math.max(dayRows, Number(r.day_rows ?? 0))
      maturedRows += Number(r.n_matured ?? 0)
      if (r.round_trip_cost != null && Number.isFinite(Number(r.round_trip_cost))) {
        roundTripCost = Number(r.round_trip_cost)
      }
      if (r.bucket in SIGNAL_BUCKET_META) {
        const meta = SIGNAL_BUCKET_META[r.bucket as SignalBucketId]
        counts[meta.fieldKey] = Number(r.n_rows ?? 0)
        rawCounts[r.bucket] = Number(r.n_rows ?? 0)
      }
    }
    return {
      prediction_date: predictionDate,
      day_rows: dayRows,
      matured_rows: maturedRows,
      round_trip_cost: roundTripCost,
      ...counts,
      counts: rawCounts,
    }
  })

  // Build per-bucket pooled net & excess returns with Newey-West lag-4 HAC90.
  const bucketSummaries = SIGNAL_BUCKETS_DISPLAY_ORDER.map((bucketId, order) => {
    const meta = SIGNAL_BUCKET_META[bucketId]
    let daysPresent = 0
    let totalRows = 0
    let totalScored = 0
    let sumK = 0
    const netPoints: WeightedHacPoint[] = []
    const excessPoints: WeightedHacPoint[] = []

    for (const date of dates) {
      const row = (byDate.get(date) ?? []).find((r) => r.bucket === bucketId)
      if (!row) continue
      const nRows = Number(row.n_rows ?? 0)
      const nMatured = Number(row.n_matured ?? 0)
      if (nRows > 0) daysPresent += 1
      totalRows += nRows
      if (bucketId !== 'unscored' && nRows > 0 && row.sum_ehat_over_cost != null && Number.isFinite(Number(row.sum_ehat_over_cost))) {
        totalScored += nRows
        sumK += Number(row.sum_ehat_over_cost)
      }
      if (nMatured > 0 && row.sum_net_return != null && row.sum_excess_return != null) {
        netPoints.push({ date, mean: Number(row.sum_net_return) / nMatured, weight: nMatured })
        excessPoints.push({ date, mean: Number(row.sum_excess_return) / nMatured, weight: nMatured })
      }
    }

    const netHac = weightedNeweyWestHac90(netPoints, SIGNAL_BUCKETS_HAC_LAG)
    const excessHac = weightedNeweyWestHac90(excessPoints, SIGNAL_BUCKETS_HAC_LAG)
    const buyAlert = meta.group === 'buy' && excessHac.ci90_high != null && excessHac.ci90_high < 0

    return {
      bucket: bucketId,
      label: meta.label,
      group: meta.group,
      order,
      days_present: daysPresent,
      matured_days: netHac.matured_days,
      total_rows: totalRows,
      total_matured: netHac.total_matured,
      mean_ehat_over_cost: totalScored > 0 ? sumK / totalScored : null,
      net_return: {
        mean: netHac.mean,
        se: netHac.se,
        ci90_low: netHac.ci90_low,
        ci90_high: netHac.ci90_high,
      },
      excess_return: {
        mean: excessHac.mean,
        se: excessHac.se,
        ci90_low: excessHac.ci90_low,
        ci90_high: excessHac.ci90_high,
      },
      buy_alert: buyAlert,
    }
  })

  // Group-level pooled excess return for monotonicity (BUY vs HOLD vs SELL).
  const groupHac = (group: 'sell' | 'hold' | 'buy'): WeightedHac90Estimate => {
    const pts: WeightedHacPoint[] = []
    for (const date of dates) {
      let n = 0
      let sumEx = 0
      for (const r of byDate.get(date) ?? []) {
        const meta = SIGNAL_BUCKET_META[r.bucket as SignalBucketId]
        if (!meta || meta.group !== group) continue
        const m = Number(r.n_matured ?? 0)
        if (m > 0 && r.sum_excess_return != null) {
          n += m
          sumEx += Number(r.sum_excess_return)
        }
      }
      if (n > 0) pts.push({ date, mean: sumEx / n, weight: n })
    }
    return weightedNeweyWestHac90(pts, SIGNAL_BUCKETS_HAC_LAG)
  }

  const buyGroup = groupHac('buy')
  const holdGroup = groupHac('hold')
  const sellGroup = groupHac('sell')
  const groupMonotone = buyGroup.mean != null && holdGroup.mean != null && sellGroup.mean != null
    ? buyGroup.mean >= holdGroup.mean && holdGroup.mean >= sellGroup.mean
    : null
  const buyBuckets = bucketSummaries.filter((b) => b.group === 'buy' && b.excess_return.mean != null)
  const allBuyBucketsGeHoldGeSell = buyBuckets.length > 0 && holdGroup.mean != null && sellGroup.mean != null
    ? buyBuckets.every((b) => (b.excess_return.mean as number) >= (holdGroup.mean as number))
      && (holdGroup.mean as number) >= (sellGroup.mean as number)
    : null
  const buyVsHoldOverlap = ciOverlaps(buyGroup, holdGroup)
  const holdVsSellOverlap = ciOverlaps(holdGroup, sellGroup)
  const buyVsSellOverlap = ciOverlaps(buyGroup, sellGroup)
  const anyOverlap = buyVsHoldOverlap == null && holdVsSellOverlap == null && buyVsSellOverlap == null
    ? null
    : Boolean(buyVsHoldOverlap || holdVsSellOverlap || buyVsSellOverlap)

  const latestRow = dailyRows.at(-1) ?? null
  const maturedTradingDays = dailyRows.filter((d) => d.matured_rows > 0).length
  const anyBuyAlert = bucketSummaries.some((b) => b.buy_alert)

  return {
    today,
    since: dates[0] ?? querySince,
    bucket_scheme: SIGNAL_BUCKETS_SCHEME,
    max_trading_days: SIGNAL_BUCKETS_MAX_TRADING_DAYS,
    hac_lag: SIGNAL_BUCKETS_HAC_LAG,
    hac_level: SIGNAL_BUCKETS_HAC_LEVEL,
    definitions: {
      bucket_scheme: 'k = ensemble_v2.forecast_return_5bar / signal_policy.round_trip_cost; left-open right-closed (k<=0 SELL, 0<k<=1 HOLD, k>1 BUY)',
      net_return: 'pooled actual_return_pct (canonical close-net-v4, after round-trip cost)',
      excess_return: 'pooled (actual_return_pct - same-day mean actual_return_pct over all matured R33 rows)',
      hac90: 'Newey-West Bartlett HAC lag 4 on daily n-weighted bucket means, two-sided 90% CI (z=1.6449, df correction T/(T-1))',
    },
    summary: {
      trading_days: dates.length,
      matured_days: maturedTradingDays,
      latest_date: latestRow?.prediction_date ?? null,
      latest_day_rows: latestRow?.day_rows ?? 0,
      latest_round_trip_cost: latestRow?.round_trip_cost ?? null,
      any_buy_hac90_upper_below_zero: anyBuyAlert,
      monotonicity: {
        buy_excess_mean: buyGroup.mean,
        hold_excess_mean: holdGroup.mean,
        sell_excess_mean: sellGroup.mean,
        buy_excess_ci90: buyGroup.ci90_low != null && buyGroup.ci90_high != null ? [buyGroup.ci90_low, buyGroup.ci90_high] : null,
        hold_excess_ci90: holdGroup.ci90_low != null && holdGroup.ci90_high != null ? [holdGroup.ci90_low, holdGroup.ci90_high] : null,
        sell_excess_ci90: sellGroup.ci90_low != null && sellGroup.ci90_high != null ? [sellGroup.ci90_low, sellGroup.ci90_high] : null,
        group_monotone: groupMonotone,
        all_buy_buckets_ge_hold_ge_sell: allBuyBucketsGeHoldGeSell,
        ci90_overlaps: {
          buy_vs_hold: buyVsHoldOverlap,
          hold_vs_sell: holdVsSellOverlap,
          buy_vs_sell: buyVsSellOverlap,
          any_overlap: anyOverlap,
        },
      },
    },
    buckets: bucketSummaries,
    rows: dailyRows,
  }
}
