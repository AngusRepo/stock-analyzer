// Display model for each holding's Ê (L4 五日預期超額, before costs) from /api/paper/positions:
// ehat_latest / ehat_entry / decay_state / cost_hurdle. The Worker reads the plans and the stored
// R33 decay state; this file only formats them and never derives an exit on its own.
import { formatNumber, formatSignedRatio } from './format'

export type EhatReading =
  | { status: 'ok'; value: number; signal_date: string; plan_id: string }
  | { status: 'missing'; reason: string; signal_date: string | null; plan_id: string | null }

export type EhatDecayState = {
  active: boolean | null
  inactive_reason: string | null
  /** Swing state entryDate (the runtime's gate), not the position row's entry_date. */
  entry_date?: string | null
  checked_signal_date: string | null
  last_check?: { signal_date: string; date: string; action: string; reason: string } | null
  pending_exit: { reason: string; not_before_ms: number } | null
  /** Next trading day the evaluator can check decay, and the plan signal date that check reads. */
  next_check_date?: string | null
  next_check_signal_date?: string | null
  /** When a decay found by that check may sell (the runtime's 09:05 not-before). */
  next_check_exit_not_before_ms?: number | null
}

export type EhatPosition = {
  ehat_latest?: EhatReading | null
  ehat_entry?: EhatReading | null
  decay_state?: EhatDecayState | null
  cost_hurdle?: { round_trip_cost: number } | null
  swing_exit?: { sessions_held?: number | null; max_hold_sessions?: number } | { error: string } | null
}

export type PositionEhatView = {
  /** Signed % (2 decimals) or '—'. */
  latestText: string
  /** Number for priceToneClass; null when missing. */
  latestValue: number | null
  /** '12/2 計畫'. */
  latestPlan: string | null
  latestMissing: string | null
  /** '進場 +0.92%' when the entry Ê is known. */
  entryText: string | null
  /** '11/26 計畫': the plan the entry used. */
  entryPlan: string | null
  /** Sentence for a missing entry Ê (wraps; never nowrap). */
  entryMissing: string | null
  changeText: string | null
  changeValue: number | null
  /** fail: an exit is coming; warn: a problem to look at; na: plain statement, no exit. */
  status: { tone: 'fail' | 'warn' | 'na'; text: string } | null
}

const REASON_ZH: Record<string, string> = {
  ehat_plan_missing: '找不到 L4 計畫',
  ehat_plan_ambiguous: '同一天有多份 L4 計畫',
  ehat_plan_signal_date_mismatch: 'L4 計畫日期不符',
  ehat_plan_not_r33: 'L4 計畫不是 R33 模式',
  ehat_target_missing: 'L4 計畫沒有這檔',
  ehat_value_missing: 'L4 計畫沒有 Ê 數值',
  ehat_plan_query_failed: 'L4 計畫讀取失敗',
  ehat_entry_order_missing: '找不到進場買單',
  ehat_entry_date_missing: '沒有進場日期',
  ehat_entry_plan_reference_missing: '進場買單沒有記錄 L4 計畫',
  ehat_entry_plan_ambiguous: '進場買單對到多份 L4 計畫',
  ehat_symbol_invalid: '股票代號格式不支援',
  r33_rank_pool_missing: '不在 R33 評分池',
  prediction_missing: '當日沒有模型預測',
  no_model_available: '沒有可用的模型評分',
}

/** Short zh label for a missing-Ê reason code; an unknown code is shown as-is rather than hidden. */
export function ehatReasonText(reason: string): string {
  if (REASON_ZH[reason]) return REASON_ZH[reason]
  if (reason.startsWith('stale:')) return `模型預測過期（${reason.slice('stale:'.length)}）`
  return `原因代碼 ${reason}`
}

const md = (date: string | null | undefined) => {
  const m = date ? /^\d{4}-(\d{2})-(\d{2})$/.exec(date) : null
  return m ? `${Number(m[1])}/${Number(m[2])}` : null
}
const planLabel = (date: string | null) => md(date) ? `${md(date)} 計畫` : null

const twDay = (ms: number) => new Date(ms + 8 * 3600_000).toISOString().slice(0, 10)
const dayDiff = (a: string, b: string) => Math.round((Date.parse(b + 'T00:00:00Z') - Date.parse(a + 'T00:00:00Z')) / 86400000)

/** '0.585%': the cost is a fee schedule, so keep its exact digits instead of rounding to 2. */
export function costText(cost: number): string {
  return `${Number((cost * 100).toFixed(3))}%`
}

/** Opening when the sell is still ahead of the not-before time; once today's not-before has passed,
 * the sell goes out on the next intraday poll, so it is 今日盤中. */
const whenText = (nowMs: number, date: string, notBeforeMs: number | null | undefined) => {
  const days = dayDiff(twDay(nowMs), date)
  if (days <= 0) return typeof notBeforeMs === 'number' && nowMs >= notBeforeMs ? '今日盤中' : '今日開盤'
  return days === 1 ? '明日開盤' : `${md(date)} 開盤`
}

function lastCheckText(ds: EhatDecayState, plan: string): string {
  const check = ds.last_check
  if (!check) return `${plan}的衰退檢查已記為略過（紀錄讀不到原因）`
  if (check.action === 'skip') return `${plan}的衰退檢查已記為略過（${ehatReasonText(check.reason)}）`
  if (check.action === 'hold') return `${plan}已在 ${md(check.date)} 檢查過，當時判定續抱`
  return `${plan}已在 ${md(check.date)} 檢查過（${check.reason}）`
}

/** Mirrors paperSwingRuntime: on trading day T only the plan for the session before T is checked, once
 * per signal date, and only when that date is on or after the swing entryDate. The Worker supplies T
 * (next_check_date) and its plan date (next_check_signal_date) from the recorded trading calendar. */
function decayStatus(p: EhatPosition, latest: EhatReading | null, nowMs: number): PositionEhatView['status'] {
  const ds = p.decay_state
  const pending = ds?.pending_exit
  const today = twDay(nowMs)
  if (pending?.reason === 'swing_ehat_decay') {
    if (nowMs >= pending.not_before_ms) return { tone: 'fail', text: 'Ê ≤ 0：衰退出場已觸發，等待賣出' }
    return { tone: 'fail', text: `Ê ≤ 0：${whenText(nowMs, twDay(pending.not_before_ms), pending.not_before_ms)}衰退出場` }
  }
  // Another exit (stop, holding limit) is already scheduled; the decay exit no longer applies.
  if (pending) return null
  if (ds && ds.active == null && ds.inactive_reason !== 'not_swing_position')
    return { tone: 'warn', text: `Ê 衰退出場規則讀取失敗（${ds.inactive_reason ?? '原因不明'}）` }
  if (latest?.status !== 'ok') return null
  if (latest.value <= 0 && ds?.active === true) {
    const plan = planLabel(latest.signal_date)!
    if (ds.entry_date && latest.signal_date < ds.entry_date)
      return { tone: 'na', text: `${plan}早於進場日 ${md(ds.entry_date)}，不列入衰退檢查` }
    if (ds.checked_signal_date === latest.signal_date) return { tone: 'na', text: lastCheckText(ds, plan) }
    const next = ds.next_check_signal_date, date = ds.next_check_date
    if (!next || !date) return { tone: 'warn', text: `Ê ≤ 0，但推算不出下次衰退檢查日（交易日曆讀取失敗）` }
    if (latest.signal_date !== next)
      return { tone: 'na', text: latest.signal_date < next ? `${plan}已過檢查時點，衰退出場改看 ${planLabel(next)}`
        : `${plan}還不到檢查時點，${md(date)} 的衰退檢查看 ${planLabel(next)}` }
    // A holding at its session limit before the check day's open is sold by the time stop instead:
    // closeSwingSession schedules it at the prior close, and the decay check skips a pending exit.
    const swing = p.swing_exit && !('error' in p.swing_exit) ? p.swing_exit : null
    const held = swing?.sessions_held, max = swing?.max_hold_sessions
    if (typeof held === 'number' && typeof max === 'number' && (date === today ? held - 1 : held) >= max)
      return { tone: 'warn', text: `已持有 ${held} 個交易日（上限 ${max}），持有期滿出場會先觸發，不算衰退出場` }
    return { tone: 'fail', text: `Ê ≤ 0：${whenText(nowMs, date, ds.next_check_exit_not_before_ms)}衰退出場` }
  }
  const cost = p.cost_hurdle?.round_trip_cost
  if (typeof cost === 'number' && Number.isFinite(cost) && latest.value > 0 && latest.value < cost)
    return { tone: 'warn', text: `預期不足以扣成本（來回成本 ${costText(cost)}）` }
  return null
}

export function positionEhatView(p: EhatPosition, nowMs: number): PositionEhatView {
  const latest = p.ehat_latest ?? null
  const entry = p.ehat_entry ?? null
  const latestOk = latest?.status === 'ok' ? latest : null
  const entryOk = entry?.status === 'ok' ? entry : null
  const change = latestOk && entryOk ? latestOk.value - entryOk.value : null
  return {
    latestText: latestOk ? formatSignedRatio(latestOk.value, 2) : '—',
    latestValue: latestOk?.value ?? null,
    latestPlan: planLabel(latest?.signal_date ?? null),
    latestMissing: !latest ? '持倉資料沒有 Ê 欄位' : latest.status === 'missing' ? ehatReasonText(latest.reason) : null,
    entryText: entryOk ? `進場 ${formatSignedRatio(entryOk.value, 2)}` : null,
    entryPlan: planLabel(entryOk?.signal_date ?? null),
    entryMissing: entryOk ? null : entry?.status === 'missing' ? `進場 Ê：${ehatReasonText(entry.reason)}` : '進場 Ê：持倉資料沒有這個欄位',
    changeText: change == null ? null : `較進場 ${change > 0 ? '+' : ''}${formatNumber(change * 100, 2)} 百分點`,
    changeValue: change,
    status: decayStatus(p, latest, nowMs),
  }
}
