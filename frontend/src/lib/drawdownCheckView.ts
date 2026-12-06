/** 交易室「回撤與預期」：目前回撤 vs 回測卡兩條參考線的白話結論、SVG 幾何、自家交易 Ê vs 實際的列。 */
import type { DrawdownCheckResponse, DrawdownReference, OwnTradeRow } from './api'
import { formatDateShort } from './format'

export type VerdictTone = 'ok' | 'warn' | 'fail' | 'na'

/** 後端原因碼 → 人話（畫面不露原碼）。 */
const REASON_TEXT: Record<string, string> = {
  backtest_results_empty: '還沒有回測結果', backtest_max_drawdown_invalid: '回測 MDD 數值異常', backtest_query_failed: '讀取失敗',
  monte_carlo_results_empty: '還沒有模擬結果', monte_carlo_p95_invalid: '模擬數值異常', monte_carlo_query_failed: '讀取失敗',
  stock_identity_missing: '缺股票代號對照', label_values_invalid: '五日價格標籤異常', own_trade_calibration_query_failed: '讀取失敗',
  ehat_plan_missing: '找不到進場計畫', ehat_target_missing: '進場計畫沒有這檔', ehat_value_missing: '進場計畫沒有 Ê',
  ehat_plan_not_r33: '進場計畫不是 R33', ehat_plan_signal_date_mismatch: '計畫日期對不上',
}
export const reasonText = (code: string | null | undefined) => (code && REASON_TEXT[code]) || '資料不足'

/** 回撤一律帶負號、一位小數；0 寫 0%。 */
export function ddText(value: number | null | undefined, digits = 1): string {
  if (value == null || !Number.isFinite(value)) return '—'
  if (Math.abs(value) < 0.00005) return '0%'
  return `−${(Math.abs(value) * 100).toFixed(digits)}%`
}

export type ReferenceLine = { key: 'backtest_mdd' | 'mc_p95'; label: string; value: number; sample: string }

/** 兩條參考線的名字與樣本說明；沒有資料的線不畫，另回傳原因。 */
export function referenceLines(refs: DrawdownCheckResponse['references']): { lines: ReferenceLine[]; missing: string[] } {
  const lines: ReferenceLine[] = []
  const missing: string[] = []
  const bt = refs.backtest_mdd
  if (bt.status === 'ok') {
    lines.push({ key: 'backtest_mdd', label: `回測最大 ${ddText(bt.value)}`, value: bt.value,
      sample: bt.sample == null ? '交易數不明' : `${bt.sample} 筆交易` })
  } else missing.push(`回測最大（${reasonText(bt.reason)}）`)
  const mc = refs.mc_p95
  if (mc.status === 'ok') {
    const sample = mc.sample == null ? '樣本數不明' : mc.sample_unit === 'nav_sessions' ? `${mc.sample} 日 NAV` : `${mc.sample} 筆交易`
    lines.push({ key: 'mc_p95', label: `模擬 95% ${ddText(mc.value)}`, value: mc.value, sample })
  } else missing.push(`模擬 95%（${reasonText(mc.reason)}）`)
  return { lines, missing }
}

/** 圖下的一句白話結論：目前回撤和兩條參考線比。 */
export function drawdownVerdict(current: number | null, refs: DrawdownCheckResponse['references']): { text: string; tone: VerdictTone } {
  if (current == null) return { text: '還沒有 NAV 快照，算不出目前回撤', tone: 'na' }
  // 目前回撤的數字就在這句左邊，句子只說和兩條線比的結果。
  const depth = Math.abs(current)
  if (depth < 0.00005) return { text: '在 NAV 新高', tone: 'ok' }
  const bt = refs.backtest_mdd.status === 'ok' ? refs.backtest_mdd : null
  const mc = refs.mc_p95.status === 'ok' ? refs.mc_p95 : null
  const btPart = bt ? (depth > Math.abs(bt.value) ? `超過回測最大 ${ddText(bt.value)}` : `在回測最大 ${ddText(bt.value)} 內`) : '回測最大回撤讀不到'
  const mcPart = mc ? (depth > Math.abs(mc.value) ? `也超過模擬 95% ${ddText(mc.value)}` : `在模擬 95% ${ddText(mc.value)} 內`) : '模擬 95% 讀不到'
  const beyondBt = bt != null && depth > Math.abs(bt.value)
  const beyondMc = mc != null && depth > Math.abs(mc.value)
  const joiner = beyondBt && mc && !beyondMc ? '，但' : '，'
  const tone: VerdictTone = beyondMc ? 'fail' : beyondBt ? 'warn' : bt || mc ? 'ok' : 'na'
  return { text: `${btPart}${joiner}${mcPart}`, tone }
}

export type ChartGeometry = {
  width: number
  height: number
  plot: { left: number; right: number; top: number; bottom: number }
  area: string
  line: string
  yMin: number
  y: (value: number) => number
  x: (index: number) => number
  yTicks: Array<{ value: number; y: number }>
  refs: Array<ReferenceLine & { y: number }>
  last: { x: number; y: number; value: number } | null
  peak: { x: number; y: number; date: string } | null
}

/** SVG 幾何：y 軸 0 在上、往下是回撤；範圍涵蓋最深回撤與兩條參考線。 */
export function drawdownGeometry(series: Array<{ date: string; drawdown: number }>, lines: ReferenceLine[], width: number, height: number,
  pad = { left: 44, right: 12, top: 10, bottom: 22 }): ChartGeometry {
  const plot = { left: pad.left, right: Math.max(pad.left + 1, width - pad.right), top: pad.top, bottom: Math.max(pad.top + 1, height - pad.bottom) }
  const deepest = Math.min(0, ...series.map((p) => p.drawdown), ...lines.map((l) => l.value))
  // 下緣多留 10%，參考線不貼底；刻度取 5% 的倍數。
  const yMin = deepest === 0 ? -0.05 : deepest * 1.1
  const y = (value: number) => plot.top + (Math.min(0, value) / yMin) * (plot.bottom - plot.top)
  const n = series.length
  const x = (index: number) => n <= 1 ? plot.right : plot.left + (index / (n - 1)) * (plot.right - plot.left)
  const pts = series.map((p, i) => `${x(i).toFixed(1)},${y(p.drawdown).toFixed(1)}`)
  const line = pts.length ? `M${pts.join('L')}` : ''
  const area = pts.length ? `M${x(0).toFixed(1)},${y(0).toFixed(1)}L${pts.join('L')}L${x(n - 1).toFixed(1)},${y(0).toFixed(1)}Z` : ''
  const step = Math.abs(yMin) > 0.4 ? 0.1 : Math.abs(yMin) > 0.15 ? 0.05 : 0.02
  const yTicks: ChartGeometry['yTicks'] = []
  for (let v = 0; v >= yMin; v = Math.round((v - step) * 1e6) / 1e6) yTicks.push({ value: v, y: y(v) })
  let peakIndex = -1
  series.forEach((p, i) => { if (p.drawdown === 0) peakIndex = i })
  return {
    width, height, plot, area, line, yMin, y, x, yTicks,
    refs: lines.map((l) => ({ ...l, y: y(l.value) })),
    last: n ? { x: x(n - 1), y: y(series[n - 1].drawdown), value: series[n - 1].drawdown } : null,
    peak: peakIndex >= 0 && peakIndex < n - 1 ? { x: x(peakIndex), y: y(0), date: series[peakIndex].date } : null,
  }
}

export type OwnTradeView = {
  symbol: string
  entry: string
  held: string
  predicted: string
  predictedValue: number | null
  /** 五日超額＝個股五日報酬 − 同日池平均（和預測 Ê 同一個口徑）。 */
  excess: string
  excessValue: number | null
  /** 個股自己的五日報酬（次日開盤 → 第五日收盤，還原權值）。 */
  gross: string
  grossValue: number | null
  /** 說明格（池平均、到期日或缺資料原因），直接顯示，不放 tooltip。 */
  note: string
}

const pct = (value: number) => `${value > 0 ? '+' : value < 0 ? '−' : ''}${(Math.abs(value) * 100).toFixed(2)}%`

/** 自家交易一列：進場時 Ê（五日 pool 超額）vs 實際五日 pool 超額，另列個股自己的五日報酬。 */
export function ownTradeView(row: OwnTradeRow): OwnTradeView {
  const o = row.outcome
  const predicted = row.predicted.status === 'ok' ? pct(row.predicted.value) : '—'
  let excess = '—', excessValue: number | null = null, gross = '—', grossValue: number | null = null, note: string
  if (o.status === 'matured') {
    excess = pct(o.actual); excessValue = o.actual
    gross = pct(o.gross); grossValue = o.gross
    note = `池平均 ${pct(o.pool_mean)}`
  } else if (o.status === 'pending') {
    note = o.expected_exit_date ? `${formatDateShort(o.expected_exit_date)} 收盤後` : '未到期'
  } else if (o.status === 'pool_incomplete') {
    note = `池未全到期（${o.matured}/${o.pool}）`
  } else if (o.status === 'pool_unscored') {
    note = `池有 ${o.unscored} 檔未評分，整天不算`
  } else {
    note = reasonText(o.reason)
  }
  return {
    symbol: row.symbol,
    entry: formatDateShort(row.entry_date),
    held: row.still_held ? '持有中' : '已出場',
    predicted: row.predicted.status === 'ok' ? predicted : `—（${reasonText(row.predicted.reason)}）`,
    predictedValue: row.predicted.status === 'ok' ? row.predicted.value : null,
    excess, excessValue, gross, grossValue, note,
  }
}

/** 自家交易標題句：n < 門檻只寫樣本數，不下結論。 */
export function ownTradeHeadline(own: DrawdownCheckResponse['own_trades']): string {
  if ('status' in own) return `自家交易${reasonText(own.reason)}`
  if (!own.total) return 'R33 期間還沒有自家交易'
  if (!own.conclusive) return `到期 ${own.matured}／${own.total} 筆，滿 ${own.min_sample} 筆才看`
  return `到期 ${own.matured}／${own.total} 筆`
}

/** 前高與未創新高天數的說明。 */
export function peakNote(dd: DrawdownCheckResponse['drawdown']): string {
  if (!dd.peak_date || dd.peak_nav == null) return ''
  const since = dd.sessions_since_peak ? `，${dd.sessions_since_peak} 個交易日未創新高` : '，目前就是新高'
  const deepest = dd.at_max && dd.current != null && dd.current < 0 ? '；目前最深' : dd.max_drawdown != null && dd.max_drawdown < 0
    ? `；最深 ${ddText(dd.max_drawdown)}（${formatDateShort(dd.max_drawdown_date)}）` : ''
  return `前高 ${formatDateShort(dd.peak_date)}${since}${deepest}`
}
