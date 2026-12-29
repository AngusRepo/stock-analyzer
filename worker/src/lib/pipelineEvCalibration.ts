// 五日 EV 準不準：R33 每日 L4 計畫候選池的 Ê（預測）對照 5 個交易日後的 pool-relative 超額報酬（實際）。
//
// 口徑（12/03 對過程式碼）：
// - 預測＝l4_portfolio_plans_v1.payload.targets[symbol].expected_return_gross。R33 計畫裡它就是
//   rank pool 的 expected_excess（l3_equal_weight_bundle.project），語意
//   five_session_relative_pool_decimal：五個交易日、相對同日候選池平均、小數。
// - 實際＝r33_forward_projection.pool_relative_labels 同一算法：該股 gross 報酬 − 同日池平均。
//   gross＝price_horizon_labels_v1 的 (exit_raw_close×exit_factor)/(entry_raw_open×entry_factor)−1，
//   entry＝訊號日後第 1 個交易日開盤、exit＝第 5 個交易日收盤，與 l4_forward_materialization 相同。
//   池＝計畫 targets 中 r33.role='pool' 的全部列。池內有未評分（Ê 為 null）的股票，或任一檔沒有結果，
//   整天不算：controller 遇到 coverage_blocker（l4_forward_refresh.py）也不給 label，不拿部分池算平均。
// - 分組：逐日依 Ê 由低到高分 5 組；Ê 相同（isotonic 階梯，常見 60–90% 同值）時用同一筆的 R33 score
//   排序（Ê 是 score 的單調函數），再用代號。逐日分組讓每天在每組的份量相同，不讓某天整體 Ê 偏高的日子
//   佔滿最高組；L4 也只在同一天內比較。
// - 90% 區間：以決策日為群集的穩健標準誤（同一天的股票一起漲跌，不能當獨立樣本），
//   小樣本修正 D/(D−1)，t 分布自由度 D−1；少於 2 天不給區間。
import type { Bindings } from '../types'
import { databaseForDataDomain } from './dataDomainRegistry'

export const EV_CALIBRATION_SCHEMA = 'pipeline-ev-calibration-v1'
export const EV_CALIBRATION_WINDOW_DAYS = 20
export const EV_CALIBRATION_GROUPS = 5
export const EV_CALIBRATION_MIN_TOTAL_N = 100
export const EV_CALIBRATION_MIN_GROUP_N = 10
export const EV_CALIBRATION_SEMANTIC = 'five_session_relative_pool_decimal'
// 顯示用門檻（不是交易參數）：同一天的股票一起漲跌，決策日少於這個數只說「初步：方向一致／不一致」，
// 圖示用 na；滿這個數才判排序有效／無效。
export const EV_CALIBRATION_MIN_VERDICT_DAYS = 20
// R33 上線前的計畫（single_b_tabpack…）Ê 是絕對 gross 報酬，口徑不同，不混入。
const R33_STRATEGY_MODE_PREFIX = 'r33_'
// 20 個已到期決策日＋最多 5 個未到期，再留國定假日的餘裕。
const PLAN_LOOKBACK_CALENDAR_DAYS = 75
// 已到期但池不完整時往前補的天數上限。
const MATURED_CANDIDATE_LIMIT = EV_CALIBRATION_WINDOW_DAYS + 5

// t_{0.95, df}，df=1..30；>30 用 1.645。
const T95 = [6.314, 2.92, 2.353, 2.132, 2.015, 1.943, 1.895, 1.86, 1.833, 1.812, 1.796, 1.782, 1.771, 1.761, 1.753,
  1.746, 1.74, 1.734, 1.729, 1.725, 1.721, 1.717, 1.714, 1.711, 1.708, 1.706, 1.703, 1.701, 1.699, 1.697]

export function t95(df: number): number {
  if (!Number.isInteger(df) || df < 1) throw new Error('ev_calibration_df_invalid')
  return df <= T95.length ? T95[df - 1] : 1.645
}

export type EvCalibrationRowInput = {
  symbol: string
  ehat: number | null
  score: number | null
  semantic: string | null
  /** 5 日 gross 報酬（小數）；沒有結果＝null。 */
  gross_return: number | null
}

export type EvCalibrationDayInput = {
  signal_date: string
  plan_id: string
  entry_date: string | null
  exit_date: string | null
  rows: EvCalibrationRowInput[]
}

export type EvCalibrationExcludedReason = 'unscored_in_pool' | 'labels_incomplete' | 'semantic_mismatch' | 'pool_too_small'

export type EvCalibrationDay =
  | { status: 'complete'; signal_date: string; plan_id: string; entry_date: string | null; exit_date: string | null
      n: number; pool_mean_gross: number; distinct_ehat: number; top_tie_share: number; members: Array<{ symbol: string; ehat: number; score: number | null; actual_excess: number; group: number }> }
  | { status: 'excluded'; signal_date: string; plan_id: string; reason: EvCalibrationExcludedReason; missing?: number }

export type EvCalibrationGroup = {
  /** 1＝Ê 最低 20%，5＝最高 20%。 */
  group: number
  n: number
  days: number
  predicted_mean: number
  predicted_min: number
  predicted_max: number
  actual_mean: number
  /** 90% 區間（決策日群集）；少於 2 天為 null。 */
  actual_ci90: [number, number] | null
}

export type EvCalibrationVerdict = 'effective' | 'ineffective' | 'inconclusive' | 'insufficient' | 'preliminary_aligned' | 'preliminary_misaligned'

export type EvCalibrationPacket = {
  schema_version: typeof EV_CALIBRATION_SCHEMA
  as_of: string
  definition: {
    prediction: string
    actual: string
    horizon: string
    grouping: string
    interval: string
  }
  window: {
    target_days: number
    days: number
    first_signal_date: string | null
    last_signal_date: string | null
    /** 有 R33 計畫但 5 日結果還沒出來的決策日（新到舊）。 */
    pending_signal_dates: string[]
    excluded: Array<{ signal_date: string; reason: EvCalibrationExcludedReason; missing?: number }>
    /** 每個計入日的 Ê 同值狀況（isotonic 階梯）：幾種值、最大同值群佔比。 */
    ehat_ties: Array<{ signal_date: string; n: number; distinct_ehat: number; top_tie_share: number }>
  }
  /** 由 ehat_ties 算出的白話說明（同值時分組實際由 R33 score 決定）。 */
  tie_note: string
  total_n: number
  sufficient: boolean
  insufficient_reasons: string[]
  groups: EvCalibrationGroup[]
  verdict: EvCalibrationVerdict
  conclusion: string
}

function finiteOrNull(value: unknown): number | null {
  const n = typeof value === 'string' && value.trim() !== '' ? Number(value) : value
  return typeof n === 'number' && Number.isFinite(n) ? n : null
}

/** 一天：池平均、每檔 pool-relative 超額、逐日分組。池內有未評分或任一檔沒有結果＝整天不算。 */
export function evaluateCalibrationDay(day: EvCalibrationDayInput, groups = EV_CALIBRATION_GROUPS): EvCalibrationDay {
  const base = { signal_date: day.signal_date, plan_id: day.plan_id }
  const unscored = day.rows.filter((row) => finiteOrNull(row.ehat) == null).length
  if (unscored) return { status: 'excluded', ...base, reason: 'unscored_in_pool', missing: unscored }
  const pool = day.rows
  if (pool.some((row) => row.semantic !== EV_CALIBRATION_SEMANTIC)) return { status: 'excluded', ...base, reason: 'semantic_mismatch' }
  const missing = pool.filter((row) => finiteOrNull(row.gross_return) == null).length
  if (missing) return { status: 'excluded', ...base, reason: 'labels_incomplete', missing }
  if (pool.length < groups) return { status: 'excluded', ...base, reason: 'pool_too_small' }
  const mean = pool.reduce((sum, row) => sum + Number(row.gross_return), 0) / pool.length
  const sorted = pool.map((row) => ({ symbol: row.symbol, ehat: Number(row.ehat), score: finiteOrNull(row.score), gross: Number(row.gross_return) }))
    .sort((a, b) => a.ehat - b.ehat || (a.score ?? -Infinity) - (b.score ?? -Infinity) || a.symbol.localeCompare(b.symbol))
  const n = sorted.length
  const tieCounts = new Map<number, number>()
  for (const row of sorted) tieCounts.set(row.ehat, (tieCounts.get(row.ehat) ?? 0) + 1)
  return {
    status: 'complete', ...base, entry_date: day.entry_date, exit_date: day.exit_date, n, pool_mean_gross: mean,
    distinct_ehat: tieCounts.size, top_tie_share: Math.max(...tieCounts.values()) / n,
    members: sorted.map((row, index) => ({
      symbol: row.symbol, ehat: row.ehat, score: row.score, actual_excess: row.gross - mean,
      group: Math.floor((index * groups) / n) + 1,
    })),
  }
}

function aggregateGroup(group: number, members: Array<{ signal_date: string; ehat: number; actual_excess: number }>): EvCalibrationGroup {
  const n = members.length
  const predicted = members.map((m) => m.ehat)
  const actualMean = members.reduce((sum, m) => sum + m.actual_excess, 0) / n
  const byDay = new Map<string, number>()
  for (const m of members) byDay.set(m.signal_date, (byDay.get(m.signal_date) ?? 0) + (m.actual_excess - actualMean))
  const days = byDay.size
  let ci: [number, number] | null = null
  if (days >= 2) {
    const sumSquares = [...byDay.values()].reduce((sum, v) => sum + v * v, 0)
    const se = (Math.sqrt(sumSquares) / n) * Math.sqrt(days / (days - 1))
    const half = t95(days - 1) * se
    ci = [actualMean - half, actualMean + half]
  }
  return {
    group, n, days,
    predicted_mean: predicted.reduce((sum, v) => sum + v, 0) / n,
    predicted_min: Math.min(...predicted),
    predicted_max: Math.max(...predicted),
    actual_mean: actualMean,
    actual_ci90: ci,
  }
}

/** 幅度：高低兩組實際差距是預測差距的幾倍（由資料算，不寫死）。方向相反或預測沒有差距時不說。 */
export function evMagnitudeText(groups: EvCalibrationGroup[]): string {
  if (groups.length < 2) return ''
  const best = groups[groups.length - 1]
  const worst = groups[0]
  const predicted = best.predicted_mean - worst.predicted_mean
  const actual = best.actual_mean - worst.actual_mean
  if (!(predicted > 0) || !(actual > 0)) return ''
  const ratio = actual / predicted
  if (ratio >= 1.5) return `預測幅度約只有實際的 1/${Math.round(ratio)}`
  if (ratio <= 1 / 1.5) return `預測幅度約是實際的 ${Math.round(1 / ratio)} 倍`
  return '幅度相近'
}

export function evCalibrationConclusion(groups: EvCalibrationGroup[], sufficient: boolean, days = 0, minVerdictDays = EV_CALIBRATION_MIN_VERDICT_DAYS): { verdict: EvCalibrationVerdict; text: string } {
  if (!groups.length) return { verdict: 'insufficient', text: '還沒有已到期的 R33 決策日，無法比對。' }
  // 各組預測／實際已畫在圖上，結論只說判定和一句幅度。
  const best = groups[groups.length - 1]
  const worst = groups[0]
  const magnitude = evMagnitudeText(groups)
  const tail = magnitude ? `；${magnitude}。` : '。'
  const fewDays = days < minVerdictDays ? `只有 ${days} 個決策日，滿 ${minVerdictDays} 天才下結論` : ''
  if (!sufficient) return { verdict: 'insufficient', text: `樣本不足，不下結論${fewDays ? `（${fewDays}）` : ''}。` }
  // 同一天的股票一起漲跌：天數不足時 n 再大也只代表這幾天的盤勢，只說方向。
  if (fewDays) {
    const aligned = best.actual_mean > worst.actual_mean
    return { verdict: aligned ? 'preliminary_aligned' : 'preliminary_misaligned',
      text: `初步：方向${aligned ? '一致' : '不一致'}（${fewDays}）${tail}` }
  }
  let verdict: EvCalibrationVerdict
  if (best.actual_mean <= worst.actual_mean) verdict = 'ineffective'
  else if (best.actual_ci90 && worst.actual_ci90 && best.actual_ci90[0] > worst.actual_ci90[1]) verdict = 'effective'
  else verdict = 'inconclusive'
  const label = verdict === 'effective' ? '排序有效' : verdict === 'ineffective' ? '排序無效' : '排序方向對，但兩組 90% 區間重疊，還不能說有效'
  return { verdict, text: `${label}${tail}` }
}

function shortDate(date: string): string {
  return `${Number(date.slice(5, 7))}/${Number(date.slice(8, 10))}`
}

/** 例：「11/20 475 檔共 4 種 Ê 值（最大同值群佔 71%）…；同值依 R33 分數排序後切組」。 */
export function evTieNote(ties: Array<{ signal_date: string; n: number; distinct_ehat: number; top_tie_share: number }>): string {
  if (!ties.length) return ''
  const parts = [...ties].sort((a, b) => a.signal_date.localeCompare(b.signal_date))
    .map((t) => `${shortDate(t.signal_date)} ${t.n} 檔共 ${t.distinct_ehat} 種 Ê 值（最大同值群佔 ${Math.round(t.top_tie_share * 100)}%）`)
  const heavy = ties.some((t) => t.top_tie_share >= 0.2)
  return `${parts.join('、')}${heavy ? '；同值的股票依 R33 分數（Ê 由它單調轉換）排序後切組，所以 Ê 相同的組實際是由 R33 分數分開' : ''}。`
}

/** 純計算：取最新 windowDays 個完整的決策日，逐日分組後跨日合併。 */
export function buildEvCalibration(input: {
  asOf: string
  days: EvCalibrationDayInput[]
  pendingSignalDates?: string[]
  windowDays?: number
}): EvCalibrationPacket {
  const windowDays = input.windowDays ?? EV_CALIBRATION_WINDOW_DAYS
  const evaluated = [...input.days].sort((a, b) => b.signal_date.localeCompare(a.signal_date)).map((day) => evaluateCalibrationDay(day))
  const complete = evaluated.filter((day): day is Extract<EvCalibrationDay, { status: 'complete' }> => day.status === 'complete').slice(0, windowDays)
  const cutoff = complete.length === windowDays ? complete[complete.length - 1].signal_date : ''
  const excluded = evaluated
    .filter((day): day is Extract<EvCalibrationDay, { status: 'excluded' }> => day.status === 'excluded' && day.signal_date >= cutoff)
    .map((day) => ({ signal_date: day.signal_date, reason: day.reason, ...(day.missing ? { missing: day.missing } : {}) }))
  const buckets = Array.from({ length: EV_CALIBRATION_GROUPS }, () => [] as Array<{ signal_date: string; ehat: number; actual_excess: number }>)
  for (const day of complete) for (const m of day.members) buckets[m.group - 1].push({ signal_date: day.signal_date, ehat: m.ehat, actual_excess: m.actual_excess })
  const groups = complete.length ? buckets.map((members, index) => aggregateGroup(index + 1, members)) : []
  const totalN = groups.reduce((sum, g) => sum + g.n, 0)
  const reasons: string[] = []
  if (totalN < EV_CALIBRATION_MIN_TOTAL_N) reasons.push(`總樣本 ${totalN} < ${EV_CALIBRATION_MIN_TOTAL_N}`)
  const thin = groups.filter((g) => g.n < EV_CALIBRATION_MIN_GROUP_N)
  if (thin.length) reasons.push(`第 ${thin.map((g) => g.group).join('、')} 組 n < ${EV_CALIBRATION_MIN_GROUP_N}`)
  if (!groups.length) reasons.push('沒有已到期的決策日')
  const sufficient = reasons.length === 0
  const { verdict, text } = evCalibrationConclusion(groups, sufficient, complete.length)
  const ehatTies = complete.map((day) => ({ signal_date: day.signal_date, n: day.n, distinct_ehat: day.distinct_ehat, top_tie_share: day.top_tie_share }))
  return {
    schema_version: EV_CALIBRATION_SCHEMA,
    as_of: input.asOf,
    definition: {
      prediction: 'R33 每日 L4 計畫候選池每檔的 Ê（targets.expected_return_gross，五日、相對同日池平均）',
      actual: '同一檔 5 日 gross 報酬 − 同日候選池平均（r33_forward_projection.pool_relative_labels 同算法）',
      horizon: '訊號日後第 1 個交易日開盤進、第 5 個交易日收盤出（還原權值）',
      grouping: '逐日依 Ê 分 5 組（Ê 同值依 R33 score），再跨日合併',
      interval: '90% 區間：決策日群集穩健標準誤 × t(天數−1)',
    },
    window: {
      target_days: windowDays,
      days: complete.length,
      first_signal_date: complete.length ? complete[complete.length - 1].signal_date : null,
      last_signal_date: complete.length ? complete[0].signal_date : null,
      pending_signal_dates: [...(input.pendingSignalDates ?? [])].sort((a, b) => b.localeCompare(a)),
      excluded,
      ehat_ties: ehatTies,
    },
    tie_note: evTieNote(ehatTies),
    total_n: totalN,
    sufficient,
    insufficient_reasons: reasons,
    groups,
    verdict,
    conclusion: text,
  }
}

function shiftIsoDate(date: string, days: number): string {
  const d = new Date(`${date}T00:00:00Z`)
  d.setUTCDate(d.getUTCDate() + days)
  return d.toISOString().slice(0, 10)
}

// ─── D1 讀取（全部唯讀，每條都走索引；EXPLAIN 見 pipelineEvCalibration.test.ts） ──────────────

/** paper：近 75 天已啟用的計畫（不讀 payload，只走索引）；同一天多份取最後建立的那份。 */
export const EV_CALIBRATION_PLANS_SQL = `
  SELECT plan_id, signal_date, created_at
    FROM l4_portfolio_plans_v1 INDEXED BY idx_l4_portfolio_plans_date
   WHERE account_id=1 AND signal_date>=? AND signal_date<=? AND activated=1
   ORDER BY signal_date DESC, created_at DESC`

/** paper：哪些計畫是 R33（只對未到期的少數幾份解析 payload）。 */
export const EV_CALIBRATION_R33_PLANS_SQL = `
  SELECT plan_id
    FROM l4_portfolio_plans_v1
   WHERE plan_id IN (SELECT value FROM json_each(?))
     AND substr(json_extract(payload_json,'$.strategy_mode'),1,${R33_STRATEGY_MODE_PREFIX.length})=?`

/** ops：哪些訊號日的 5 日標籤已產出（主鍵查詢）。 */
export const EV_CALIBRATION_MATURITY_SQL = `
  SELECT signal_date, entry_date, exit_date, status
    FROM price_horizon_projection_status
   WHERE signal_date IN (SELECT value FROM json_each(?))`

/** paper：已到期計畫中 R33 那幾份的候選池 Ê／score（主鍵查詢＋展開 targets；非 R33 計畫回 0 列）。 */
export const EV_CALIBRATION_TARGETS_SQL = `
  SELECT p.plan_id, t.key AS symbol,
         json_extract(t.value,'$.expected_return_gross') AS ehat,
         json_extract(t.value,'$.distribution.expected_return_semantic') AS semantic,
         json_extract(t.value,'$.r33.score') AS score
    FROM l4_portfolio_plans_v1 p, json_each(p.payload_json,'$.targets') t
   WHERE p.plan_id IN (SELECT value FROM json_each(?))
     AND substr(json_extract(p.payload_json,'$.strategy_mode'),1,${R33_STRATEGY_MODE_PREFIX.length})=?
     AND json_extract(t.value,'$.r33.role')='pool'`

/** core：代號 → stock_id（symbol UNIQUE 索引）。 */
export const EV_CALIBRATION_STOCK_IDS_SQL = `
  SELECT id, symbol FROM stocks WHERE symbol IN (SELECT value FROM json_each(?))`

/** learning：單一訊號日、池內 stock_id 的 5 日 gross（idx_price_horizon_labels_date (price_date, stock_id)）。 */
export const EV_CALIBRATION_LABELS_SQL = `
  SELECT stock_id,
         (exit_raw_close*exit_adjustment_factor)/(entry_raw_open*entry_adjustment_factor)-1.0 AS gross_return
    FROM price_horizon_labels_v1 INDEXED BY idx_price_horizon_labels_date
   WHERE price_date=? AND stock_id IN (SELECT value FROM json_each(?))`

// Card #957 (P4 paper Batch 2): PG-native SQL constants (additive only; D1 runtime untouched).
export const EV_CALIBRATION_PLANS_PG_SQL = `
  SELECT plan_id, signal_date, created_at
    FROM paper.l4_portfolio_plans_v1
   WHERE account_id = 1 AND signal_date >= $1 AND signal_date <= $2 AND activated = 1
   ORDER BY signal_date DESC, created_at DESC`

export const EV_CALIBRATION_R33_PLANS_PG_SQL = `
  SELECT plan_id
    FROM paper.l4_portfolio_plans_v1
   WHERE plan_id IN (SELECT value FROM jsonb_array_elements_text($1::text::jsonb) AS j(value))
     AND substr(sv_compat.json_extract(payload_json, '$.strategy_mode'), 1, ${R33_STRATEGY_MODE_PREFIX.length}) = $2`

export const EV_CALIBRATION_MATURITY_PG_SQL = `
  SELECT signal_date, entry_date, exit_date, status
    FROM ops.price_horizon_projection_status
   WHERE signal_date IN (SELECT value FROM jsonb_array_elements_text($1::text::jsonb) AS j(value))`

export const EV_CALIBRATION_TARGETS_PG_SQL = `
  SELECT p.plan_id, t.key AS symbol,
         CASE WHEN jsonb_typeof(t.value -> 'expected_return_gross') = 'number'
              THEN (t.value ->> 'expected_return_gross')::double precision
              ELSE NULL END AS ehat,
         (t.value #>> '{distribution,expected_return_semantic}') AS semantic,
         CASE WHEN jsonb_typeof(t.value #> '{r33,score}') = 'number'
              THEN (t.value #>> '{r33,score}')::double precision
              ELSE NULL END AS score
    FROM paper.l4_portfolio_plans_v1 p
    CROSS JOIN LATERAL jsonb_each(
      CASE WHEN jsonb_typeof((p.payload_json::jsonb) -> 'targets') = 'object'
           THEN (p.payload_json::jsonb) -> 'targets'
           ELSE '{}'::jsonb END
    ) AS t(key, value)
   WHERE p.plan_id IN (SELECT value FROM jsonb_array_elements_text($1::text::jsonb) AS j(value))
     AND substr(sv_compat.json_extract(p.payload_json, '$.strategy_mode'), 1, ${R33_STRATEGY_MODE_PREFIX.length}) = $2
     AND (t.value #>> '{r33,role}') = 'pool'`

export const EV_CALIBRATION_STOCK_IDS_PG_SQL = `
  SELECT id, symbol
    FROM core.stocks
   WHERE symbol IN (SELECT value FROM jsonb_array_elements_text($1::text::jsonb) AS j(value))`

export const EV_CALIBRATION_LABELS_PG_SQL = `
  SELECT stock_id,
         ((exit_raw_close * exit_adjustment_factor) / (entry_raw_open * entry_adjustment_factor) - 1.0::double precision)::double precision AS gross_return
    FROM learning.price_horizon_labels_v1
   WHERE price_date = $1
     AND stock_id IN (SELECT (j.value)::bigint FROM jsonb_array_elements_text($2::text::jsonb) AS j(value))`

type PlanRow = { plan_id: string; signal_date: string; created_at: string }

export async function readPipelineEvCalibration(env: Pick<Bindings, 'DB'> & Partial<Bindings>, asOf: string): Promise<EvCalibrationPacket> {
  if (!/^\d{4}-\d{2}-\d{2}$/.test(asOf)) throw new Error('ev_calibration_date_invalid')
  const paper = databaseForDataDomain(env, 'paper')
  const plansResult = await paper.prepare(EV_CALIBRATION_PLANS_SQL)
    .bind(shiftIsoDate(asOf, -PLAN_LOOKBACK_CALENDAR_DAYS), asOf).all<PlanRow>()
  const planByDate = new Map<string, PlanRow>()
  for (const row of plansResult.results ?? []) if (!planByDate.has(row.signal_date)) planByDate.set(row.signal_date, row)
  const planDates = [...planByDate.keys()].sort((a, b) => b.localeCompare(a))
  if (!planDates.length) return buildEvCalibration({ asOf, days: [] })

  const maturity = await databaseForDataDomain(env, 'ops').prepare(EV_CALIBRATION_MATURITY_SQL)
    .bind(JSON.stringify(planDates)).all<{ signal_date: string; entry_date: string; exit_date: string; status: string }>()
  // 狀態列在出場日收盤後的標籤工作才寫入；出場日不晚於今天才算到期。
  const horizon = new Map((maturity.results ?? []).filter((row) => row.exit_date <= asOf).map((row) => [row.signal_date, row]))
  const matured = planDates.filter((date) => horizon.has(date)).slice(0, MATURED_CANDIDATE_LIMIT)
  const pendingCandidates = planDates.filter((date) => !horizon.has(date) && date > (matured[0] ?? ''))

  const r33Pending = pendingCandidates.length
    ? await paper.prepare(EV_CALIBRATION_R33_PLANS_SQL)
      .bind(JSON.stringify(pendingCandidates.map((date) => planByDate.get(date)!.plan_id)), R33_STRATEGY_MODE_PREFIX).all<{ plan_id: string }>()
    : { results: [] as Array<{ plan_id: string }> }
  const r33PendingIds = new Set((r33Pending.results ?? []).map((row) => row.plan_id))
  const pending = pendingCandidates.filter((date) => r33PendingIds.has(planByDate.get(date)!.plan_id))
  if (!matured.length) return buildEvCalibration({ asOf, days: [], pendingSignalDates: pending })

  const targets = await paper.prepare(EV_CALIBRATION_TARGETS_SQL)
    .bind(JSON.stringify(matured.map((date) => planByDate.get(date)!.plan_id)), R33_STRATEGY_MODE_PREFIX)
    .all<{ plan_id: string; symbol: string; ehat: number | null; semantic: string | null; score: number | null }>()
  const rowsByPlan = new Map<string, Array<{ symbol: string; ehat: number | null; semantic: string | null; score: number | null }>>()
  for (const row of targets.results ?? []) {
    const list = rowsByPlan.get(row.plan_id) ?? []
    list.push({ symbol: String(row.symbol), ehat: finiteOrNull(row.ehat), semantic: row.semantic ?? null, score: finiteOrNull(row.score) })
    rowsByPlan.set(row.plan_id, list)
  }
  // 非 R33 計畫（Ê 是絕對報酬）不回任何列，直接不列入視窗。
  const r33Matured = matured.filter((date) => rowsByPlan.has(planByDate.get(date)!.plan_id))
  if (!r33Matured.length) return buildEvCalibration({ asOf, days: [], pendingSignalDates: pending })
  const symbols = [...new Set((targets.results ?? []).map((row) => String(row.symbol)))].sort()
  const ids = await databaseForDataDomain(env, 'core').prepare(EV_CALIBRATION_STOCK_IDS_SQL)
    .bind(JSON.stringify(symbols)).all<{ id: number; symbol: string }>()
  const idBySymbol = new Map((ids.results ?? []).map((row) => [String(row.symbol), Number(row.id)]))

  const learning = databaseForDataDomain(env, 'learning')
  const labelsByDate = await Promise.all(r33Matured.map(async (date) => {
    const rows = rowsByPlan.get(planByDate.get(date)!.plan_id) ?? []
    const stockIds = [...new Set(rows.map((row) => idBySymbol.get(row.symbol)).filter((id): id is number => id != null))].sort((a, b) => a - b)
    if (!stockIds.length) return new Map<number, number>()
    const result = await learning.prepare(EV_CALIBRATION_LABELS_SQL).bind(date, JSON.stringify(stockIds))
      .all<{ stock_id: number; gross_return: number }>()
    return new Map((result.results ?? []).map((row) => [Number(row.stock_id), Number(row.gross_return)]))
  }))

  const days: EvCalibrationDayInput[] = r33Matured.map((date, index) => {
    const plan = planByDate.get(date)!
    const labels = labelsByDate[index]
    const h = horizon.get(date)!
    return {
      signal_date: date, plan_id: plan.plan_id, entry_date: h.entry_date ?? null, exit_date: h.exit_date ?? null,
      rows: (rowsByPlan.get(plan.plan_id) ?? []).map((row) => {
        const id = idBySymbol.get(row.symbol)
        const gross = id == null ? undefined : labels.get(id)
        return { ...row, gross_return: gross != null && Number.isFinite(gross) ? gross : null }
      }),
    }
  })
  return buildEvCalibration({ asOf, days, pendingSignalDates: pending })
}
