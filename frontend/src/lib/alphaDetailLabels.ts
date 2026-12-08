/**
 * 將後端 Alpha 調整明細（alphaReason.details）的英文欄位與 raw flag keys 轉譯為繁體中文。
 */

const LABEL_MAP: Record<string, string> = {
  bucket_bonus: 'ML 優勢分層加分',
  'edge bucket': 'ML 優勢分層加分',
  regime_weight: '大盤盤勢權重調整',
  'regime weight': '大盤盤勢權重調整',
  market_heat_alpha: '市場熱度動能疊加',
  'market heat': '市場熱度動能疊加',
  risk_overlay: '風控風險折減',
  'risk overlay': '風控風險折減',
}

const FLAG_MAP: Record<string, string> = {
  low_liquidity: '低流動性',
  high_volatility: '高波動度',
  extreme_volatility: '極端波動',
  skip: '風控略過',
  daily_proxy_fallback: '日線代理估值',
  ohlcv_trade_plan_proxy: '價量代理計畫線',
  risk_overlay: '風控疊加',
  attention_stock: '注意股',
  disposition: '處置股',
  earnings_blackout: '財報靜默期',
  overheated: '短線過熱',
  weak_trend: '趨勢轉弱',
  concentration_cap: '集中度上限',
}

export function translateAlphaFlag(flag: unknown): string {
  const raw = String(flag ?? '').trim()
  if (!raw) return ''
  const key = raw.toLowerCase()
  return FLAG_MAP[key] ?? raw
}

function translateInlineTokens(text: string): string {
  let out = text
  for (const [token, zh] of Object.entries(FLAG_MAP)) {
    out = out.replace(new RegExp(`\\b${token}\\b`, 'gi'), zh)
  }
  return out
}

export function formatAlphaDetailItem(item: {
  key?: unknown
  label?: unknown
  explain?: unknown
  flags?: unknown
}): { label: string; explain: string } {
  const rawKey = String(item?.key ?? '').trim().toLowerCase()
  const rawLabel = String(item?.label ?? '').trim()
  const label = LABEL_MAP[rawKey] ?? LABEL_MAP[rawLabel.toLowerCase()] ?? (rawLabel || rawKey || 'Alpha 調整')

  const rawExplain = String(item?.explain ?? '').trim()
  if (!rawExplain) return { label, explain: '' }

  const lower = rawExplain.toLowerCase()
  if (lower.includes('score bonus for the ml edge bucket')) {
    return { label, explain: '依 ML 優勢分層套用設定加分' }
  }
  if (lower.includes('market-regime weight adjustment')) {
    return { label, explain: '依目前大盤盤勢狀態微調權重' }
  }
  if (lower.includes('momentum/relative-strength score overlay')) {
    return { label, explain: '疊加相對強弱與動能分數（僅作排序輔助，非下單期望報酬）' }
  }
  if (lower.includes('risk-overlay penalty for')) {
    const flags = Array.isArray(item?.flags) && item.flags.length
      ? item.flags.map(translateAlphaFlag).filter(Boolean)
      : rawExplain
          .replace(/^.*risk-overlay penalty for\s*/i, '')
          .replace(/\.$/, '')
          .split(/,\s*/)
          .map(translateAlphaFlag)
          .filter(Boolean)
    return {
      label,
      explain: flags.length ? `依風控疊加規則折減分數（${flags.join('、')}）` : '依風控疊加規則折減分數',
    }
  }

  return { label, explain: translateInlineTokens(rawExplain) }
}
