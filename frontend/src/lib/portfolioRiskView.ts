/** 交易室「組合風險」bullet 列：數字、上限文字、底色分段（只用 KV 給的門檻）、狀態形狀＋顏色。 */
import type { PortfolioRiskMetric, PortfolioRiskResponse } from './api'
import type { StatusTone } from './colorTokens'
import { formatDateShort, formatNumber } from './format'
import { formatSectorLabel } from './sectorLabel'
import { marketRiskShield, tradingMarketRisk, type TradingMarketRisk } from './marketRiskLevel'

export type BandKind = 'safe' | 'warn' | 'danger' | 'plain'
export type BulletView = {
  key: PortfolioRiskMetric['key']
  label: string
  valueText: string
  /** 0..1 在 bar 上的位置（數值超出刻度時貼右端，文字仍寫實際值）。 */
  valuePos: number | null
  limitPos: number | null
  limitText: string
  bands: Array<{ from: number; to: number; kind: BandKind }>
  statusTone: StatusTone
  statusLabel: string
  /** 只有留意以上才是暖色。 */
  warm: boolean
  detail: string
}

const LEVEL_LABEL: Record<string, string> = { green: '綠', yellow: '黃', orange: '橘', red: '紅', black: '黑' }
const HEADER_LEVEL_LABEL: Record<string, string> = { green: '綠燈', yellow: '黃燈', orange: '橘燈', red: '紅燈', black: '黑燈' }
const pct = (value: number, digits = 1) => `${(value * 100).toFixed(digits)}%`

export type NavHeaderView = {
  text: string
  staleLabel: string | null
  staleNote: string | null
  warm: boolean
  levelText: string | null
}

export type MarketRiskHeaderView =
  | { state: 'error'; label: string }
  | { state: 'loading'; label: string }
  | {
      state: 'ready'
      trading: TradingMarketRisk
      shield: 'alert' | 'check' | 'neutral'
      lightLabel: string | null
      scoreText: string | null
      summaryText: string
      staleError: boolean
    }

/**
 * 組合風險標題列的市場風險燈號＋分數（資料一律走 marketApi.riskRuntime ＋ tradingMarketRisk，不另算一套）。
 * fail-closed：讀取失敗且無舊資料時明確回 state='error'，絕不顯示成正常或拿其他欄位充數；
 * 已有舊資料但背景重抓失敗時標記 staleError=true，提醒使用者更新失敗並提供重試。
 */
export function marketRiskHeaderView(
  riskPayload: unknown,
  options: { isError?: boolean; isLoading?: boolean } = {},
): MarketRiskHeaderView {
  if (options.isError && !riskPayload) {
    return { state: 'error', label: '讀取失敗' }
  }
  if (options.isLoading && !riskPayload) {
    return { state: 'loading', label: '載入中' }
  }
  const trading = tradingMarketRisk(riskPayload)
  const shield = marketRiskShield(trading)
  const lightLabel = trading.level ? HEADER_LEVEL_LABEL[trading.level] ?? null : null
  const scoreText = trading.score != null ? `${Math.round(trading.score)}／100` : null
  const summaryText = lightLabel && scoreText
    ? `市場風險 ${lightLabel} · ${scoreText}`
    : lightLabel && trading.status === 'blocked'
      ? `市場風險 ${lightLabel} · ${trading.label}`
      : lightLabel
        ? `市場風險 ${lightLabel}`
        : `市場風險 ${trading.label}`
  return { state: 'ready', trading, shield, lightLabel, scoreText, summaryText, staleError: Boolean(options.isError && riskPayload) }
}

/** 組合風險面板標頭：{收盤日} 收盤價 · NAV $x（{快照日} 快照）；快照落後時附琥珀色「快照落後」與 tooltip 說明。 */
export function navHeaderText(risk: PortfolioRiskResponse): NavHeaderView {
  const closeDate = formatDateShort(risk.as_of)
  const snapDate = risk.nav_source?.date ? formatDateShort(risk.nav_source.date) : null
  const navPart = risk.nav != null ? `$${formatNumber(risk.nav, 0)}` : '—'
  const snapPart = snapDate ? `（${snapDate} 快照）` : ''
  const level = risk.market_risk_level ? HEADER_LEVEL_LABEL[risk.market_risk_level] ?? risk.market_risk_level : null
  const isStale = risk.nav_source?.basis === 'snapshot_stale'
  const staleNote = isStale
    ? `快照落後：最新快照 ${snapDate ?? '—'}，收盤價已到 ${closeDate}；回撤面板用的也是這一列`
    : null
  return {
    text: `${closeDate} 收盤價 · NAV ${navPart}${snapPart}`,
    staleLabel: isStale ? '快照落後' : null,
    staleNote,
    warm: isStale,
    levelText: level ? ` · 市場風險 ${level}` : null,
  }
}

const STATUS: Record<PortfolioRiskMetric['status'], { tone: StatusTone; label: string }> = {
  safe: { tone: 'ok', label: '上限內' },
  warn: { tone: 'warn', label: '留意' },
  danger: { tone: 'fail', label: '到達上限' },
  no_limit: { tone: 'na', label: '未設上限' },
  unavailable: { tone: 'na', label: '無資料' },
}

/** 後端原因碼 → 人話（畫面不露原碼）。 */
export function riskReasonText(reason: string | null | undefined): string {
  if (!reason) return '資料不足'
  if (reason.startsWith('price_missing:')) return `缺 ${reason.slice('price_missing:'.length).split(',').join('、')} 的收盤價`
  const map: Record<string, string> = {
    nav_snapshot_missing: '還沒有 paper NAV 快照', no_positions: '目前沒有持股',
    sector_missing: '持股在 stocks 表沒有產業（sector）',  correlation_window_missing: '缺相關性視窗設定', beta_history_insufficient: '日報酬重疊天數不足',
    fewer_than_two_positions: '持股不到 2 檔，沒有兩兩相關', correlation_history_insufficient: '日報酬重疊天數不足',
    adv_lookback_missing: '缺均量天數設定', volume_history_missing: '缺成交量資料',
  }
  return map[reason] ?? '資料不足'
}

function valueText(m: PortfolioRiskMetric): string {
  if (m.value == null) return '—'
  if (m.key === 'beta' || m.key === 'correlation') return m.value.toFixed(2)
  if (m.key === 'liquidity') return pct(m.value, 2)
  return pct(m.value)
}

function limitText(m: PortfolioRiskMetric, level: string | null): string {
  if (m.key === 'sector' && !m.limit && typeof m.detail?.sector_cap_inactive === 'number')
    return `KV 上限 ${pct(m.detail.sector_cap_inactive, 0)} 不生效`
  // 沒有上限時右上角狀態已寫「未設上限」，這裡不重複。
  if (!m.limit) return m.key === 'exposure' ? '上限讀不到' : ''
  const v = m.key === 'correlation' ? m.limit.value.toFixed(2) : pct(m.limit.value, 0)
  if (m.key === 'exposure') return `上限 ${v}${level && LEVEL_LABEL[level] ? `（${LEVEL_LABEL[level]}燈）` : ''}`
  // G14 的 5% 管單筆委託，不是整個部位：標出來，免得把持股比當成到上限。
  if (m.key === 'liquidity') return `上限 ${v}（單筆委託）`
  return `上限 ${v}`
}

function detailText(m: PortfolioRiskMetric, risk: PortfolioRiskResponse): string {
  const d = m.detail ?? {}
  if (m.value == null) return `算不出：${riskReasonText(m.reason)}`
  if (m.key === 'exposure')
    return `持股 $${formatNumber(d.positions_value, 0)}／NAV $${formatNumber(d.nav, 0)}`
  if (m.key === 'sector') return sectorDetail(m, risk)
  if (m.key === 'beta') {
    return risk.holdings.map((h) => `${h.symbol} ${h.beta == null ? '—' : h.beta.toFixed(2)}`).join(' · ')
  }
  if (m.key === 'correlation')
    return `${(d.pair ?? []).join(' × ')}（${d.overlap ?? '—'} 日）`
  if (m.key === 'liquidity') {
    const days = typeof d.days_to_liquidate === 'number' ? d.days_to_liquidate.toFixed(2) : '—'
    return `${d.symbol} ${formatNumber(d.shares, 0)} 股／均量 ${formatNumber(d.adv, 0)} 股，${days} 天可出清`
  }
  return ''
}

/** 產業列說明：最大產業的持股、沒有產業分類的例外、進場關卡的檔數上限（另一個 owner、單位是檔）。
 * 分類口徑（core stocks.sector，L4 與進場關卡同一欄）留在 API detail.taxonomy。 */
function sectorDetail(m: PortfolioRiskMetric, risk: PortfolioRiskResponse): string {
  const d = m.detail ?? {}
  const topSymbols: string[] = d.symbols ?? []
  const uncategorized: string[] = d.uncategorized ?? []
  const noRow: string[] = d.no_stocks_row ?? []
  const parts = [`${formatSectorLabel(d.sector)}：${topSymbols.join('、')}`]
  const blank = uncategorized.filter((s) => !noRow.includes(s))
  if (blank.length) parts.push(`${blank.join('、')} 無產業分類，不計入`)
  if (noRow.length) parts.push(`${noRow.join('、')} 無 stocks 資料，不計入`)
  const gate = d.entry_gate as { max_names: number } | null | undefined
  const cap = d.max_per_sector?.value
  if (cap) parts.push(`進場關卡同產業 ≤ ${cap} 檔${gate ? `（目前 ${gate.max_names}）` : ''}`)
  return parts.join('；')
}

/** 刻度上限：數值與上限的較大者再留 25%；ρ 固定 0..1；β 至少到 1（和 0050 同步的位置）。 */
export function scaleMax(m: PortfolioRiskMetric): number {
  if (m.key === 'correlation') return 1
  const top = Math.max(m.value ?? 0, m.limit?.value ?? 0, m.warn?.value ?? 0)
  if (m.key === 'beta') return Math.max(1, top * 1.25)
  return top > 0 ? top * 1.25 : 1
}

export function bulletView(m: PortfolioRiskMetric, risk: PortfolioRiskResponse): BulletView {
  const max = scaleMax(m)
  const pos = (v: number) => Math.max(0, Math.min(1, v / max))
  const bands: BulletView['bands'] = []
  if (m.limit) {
    const warnAt = m.warn && m.warn.value < m.limit.value ? m.warn.value : null
    bands.push({ from: 0, to: pos(warnAt ?? m.limit.value), kind: 'safe' })
    if (warnAt != null) bands.push({ from: pos(warnAt), to: pos(m.limit.value), kind: 'warn' })
    bands.push({ from: pos(m.limit.value), to: 1, kind: 'danger' })
  } else {
    bands.push({ from: 0, to: 1, kind: 'plain' })
  }
  // 曝險的上限來自市場風險執行層：讀不到是讀取問題，不是 KV 沒設。
  const status = m.key === 'exposure' && m.status === 'no_limit' ? { tone: 'na' as StatusTone, label: '上限讀不到' } : STATUS[m.status]
  const labels: Record<PortfolioRiskMetric['key'], string> = {
    exposure: '總曝險', sector: '最大產業佔比', beta: '加權 β（對 0050）', correlation: '持股間最高相關 ρ', liquidity: '最大持股／20 日均量',
  }
  return {
    key: m.key,
    label: m.key === 'liquidity' && typeof m.detail?.lookback === 'number' ? `最大持股／${m.detail.lookback} 日均量` : labels[m.key],
    valueText: valueText(m),
    valuePos: m.value == null ? null : pos(m.value),
    limitPos: m.limit ? pos(m.limit.value) : null,
    limitText: limitText(m, risk.market_risk_level),
    bands,
    statusTone: status.tone,
    statusLabel: status.label,
    warm: m.status === 'warn' || m.status === 'danger',
    detail: detailText(m, risk),
  }
}

/** KV 缺哪些設定（上限或留意區間），面板底下一行列出，交給 Wei 決定。 */
export function missingSettingsText(risk: PortfolioRiskResponse): string {
  const name: Record<PortfolioRiskMetric['key'], string> = { exposure: '曝險', sector: '產業佔比', beta: 'β', correlation: 'ρ', liquidity: '均量比' }
  const limits = risk.missing_settings.filter((m) => m.band === 'limit').map((m) => name[m.metric])
  const warns = risk.missing_settings.filter((m) => m.band === 'warn').map((m) => name[m.metric])
  const parts = [limits.length ? `${limits.join('、')} 上限` : null, warns.length ? `${warns.join('、')} 的留意區間` : null].filter(Boolean)
  return parts.length ? `KV 未設：${parts.join('；')}` : ''
}
