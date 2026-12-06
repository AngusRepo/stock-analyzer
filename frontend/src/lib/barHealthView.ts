// 交易室「分 K 資料健康」的畫面資料（純函式，無 I/O）。
// 來源：GET /api/paper/bar-health（worker/src/lib/paperBarHealth.ts）。
import type { BarHealthResponse, BarHealthSymbol } from './api'

/** 最新報價年齡超過這個秒數才標暖色。 */
export const QUOTE_AGE_WARN_S = 10

const SOURCE_LABEL: Record<'streaming' | 'research' | 'other', string> = { streaming: '串流', research: '備援', other: '其他' }

export function barSourceLabel(cls: string | null | undefined): string {
  return cls === 'streaming' || cls === 'research' || cls === 'other' ? SOURCE_LABEL[cls] : '—'
}

/** ISO（UTC）→ 台灣時間 HH:MM 或 HH:MM:SS。 */
export function twTime(iso: string | null | undefined, seconds = false): string {
  const ms = Date.parse(String(iso ?? ''))
  if (!Number.isFinite(ms)) return '—'
  return new Date(ms + 8 * 3600_000).toISOString().slice(11, seconds ? 19 : 16)
}

export interface DataHealthView {
  symbol: string
  cls: 'streaming' | 'research' | 'other' | null
  sourceLabel: string
  /** 列上第二行：來源＋最新報價年齡＋換源次數。 */
  inline: string
  ageWarn: boolean
  errorWarn: boolean
  /** 明細卡逐行列出（不放 tooltip）。 */
  lines: string[]
}

function ageText(seconds: number | null | undefined): string {
  return seconds == null || !Number.isFinite(seconds) ? '—' : `${seconds < 10 ? seconds.toFixed(1) : Math.round(seconds)} 秒`
}

function firstClass(row: BarHealthSymbol): string | null {
  const s = row.first_bar_source ?? ''
  return s.startsWith('streaming') ? 'streaming' : s.startsWith('research') ? 'research' : s ? 'other' : null
}

export function buildDataHealthView(row: BarHealthSymbol): DataHealthView {
  const cls = row.latest_bar_class
  const switches = row.switches ?? []
  // 暖色只看最新報價：早上一次舊報價不該讓整天都標暖色（最大值仍寫在明細）。
  const ageWarn = (row.latest_quote_age_s ?? 0) > QUOTE_AGE_WARN_S
  const inline = [
    `分 K ${barSourceLabel(cls)}`,
    `報價 ${ageText(row.latest_quote_age_s)}`,
    ...(switches.length ? [`換源 ${switches.length} 次`] : []),
  ].join(' · ')
  const lines = [
    `第一筆 ${twTime(row.first_bar_source_at)} ${barSourceLabel(firstClass(row))}（${row.first_bar_source ?? '—'}）`,
    ...switches.map((s) => `${twTime(s.at)} 換源 ${barSourceLabel(s.from_class)} → ${barSourceLabel(s.to_class)}（${s.from} → ${s.to}）`),
    `最新 ${twTime(row.latest_bar_source_at)} ${barSourceLabel(cls)}（${row.latest_bar_source ?? '—'}）· 共 ${row.feed_checks} 次檢查`,
    `報價年齡 最新 ${ageText(row.latest_quote_age_s)}、最大 ${ageText(row.max_quote_age_s)}`,
    row.or_bars_complete == null
      ? '開盤區間分 K：尚未檢查'
      : `開盤區間分 K：${row.or_bars_complete ? '完整' : '不完整'}${row.or_bars_incomplete_checks ? `（不完整 ${row.or_bars_incomplete_checks} 次）` : ''}`,
    row.last_bar_error ? `最近錯誤 ${twTime(row.last_bar_error_at)} ${row.last_bar_error}` : '分 K 錯誤：無',
    `訂閱時間：${row.subscribed_at ? twTime(row.subscribed_at, true) : '尚未記錄（ENTRY-BARS-1203 上線後才有）'}`,
  ]
  return { symbol: row.symbol, cls, sourceLabel: barSourceLabel(cls), inline, ageWarn, errorWarn: Boolean(row.last_bar_error), lines }
}

export function barHealthBySymbol(data: BarHealthResponse | null | undefined): Record<string, DataHealthView> {
  const out: Record<string, DataHealthView> = {}
  for (const row of data?.symbols ?? []) out[row.symbol] = buildDataHealthView(row)
  return out
}
