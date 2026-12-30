// View helpers for homepage Fear & Greed card (SA #1: stale credit OAS notice + missing factor indicator).

export interface FearGreedFactorLike {
  id?: string
  label?: string
  value?: string
  raw_value?: number | string | null
  score?: number | null
  status?: string
  source?: string
  detail?: string
  staleNotice?: string | null
}

export interface FearGreedMissingInfo {
  missingCount: number
  activeCount: number
  totalCount: number
  badgeText: string | null
  tooltip: string | undefined
}

export interface CreditStressView {
  value: string
  staleNotice: string | null
  note: string
  isStalePriorOfficial: boolean
}

const FACTOR_LABEL_FALLBACK: Record<string, string> = {
  market_momentum: '市場動能',
  options_positioning: '選擇權情緒',
  volatility_pressure: '波動壓力',
  credit_stress: '信用風險',
  safe_haven_fx: '避險匯率',
  global_risk_appetite: '全球風險偏好',
}

export function fearGreedMissingInfo(index: any): FearGreedMissingInfo {
  const factors: FearGreedFactorLike[] = Array.isArray(index?.factors) ? index.factors : []
  const totalCount = typeof index?.totalFactorCount === 'number' && Number.isFinite(index.totalFactorCount)
    ? index.totalFactorCount
    : factors.length

  const missingIds: string[] = Array.isArray(index?.missingFactors)
    ? index.missingFactors.filter((id: unknown): id is string => typeof id === 'string' && id.trim().length > 0)
    : factors.filter((f) => f?.score == null).map((f) => String(f?.id ?? '')).filter(Boolean)

  const missingCount = typeof index?.missingCount === 'number' && Number.isFinite(index.missingCount)
    ? index.missingCount
    : missingIds.length

  const activeCount = typeof index?.activeFactorCount === 'number' && Number.isFinite(index.activeFactorCount)
    ? index.activeFactorCount
    : Math.max(0, totalCount - missingCount)

  if (missingCount <= 0) {
    return { missingCount: 0, activeCount, totalCount, badgeText: null, tooltip: undefined }
  }

  const labelById = new Map<string, string>()
  for (const f of factors) {
    if (f?.id && f?.label) labelById.set(f.id, f.label)
  }
  const missingLabels = missingIds.map((id) => labelById.get(id) ?? FACTOR_LABEL_FALLBACK[id] ?? id)
  const badgeText = typeof index?.missingSummary === 'string' && index.missingSummary.trim()
    ? index.missingSummary.trim()
    : `少 ${missingCount} 項`
  const ratioText = totalCount > 0 ? `，以剩餘 ${activeCount}/${totalCount} 項計算` : ''
  const tooltip = missingLabels.length > 0
    ? `缺項：${missingLabels.join('、')}${ratioText}`
    : `少 ${missingCount} 項${ratioText}`

  return { missingCount, activeCount, totalCount, badgeText, tooltip }
}

const STALE_SUFFIX_RE = /（(今天沒更新(?:，資料日\s*\d{4}-\d{2}-\d{2})?)）$/

export function creditStressView(factor: FearGreedFactorLike | null | undefined, fallbackValue: string): CreditStressView {
  if (!factor) {
    return { value: fallbackValue, staleNotice: null, note: '風險補償需求', isStalePriorOfficial: false }
  }
  const rawValue = typeof factor.value === 'string' ? factor.value.trim() : ''
  const explicitNotice = typeof factor.staleNotice === 'string' && factor.staleNotice.trim()
    ? factor.staleNotice.trim()
    : null
  const matchedSuffix = rawValue.match(STALE_SUFFIX_RE)
  const staleNotice = explicitNotice ?? matchedSuffix?.[1] ?? null

  if (staleNotice) {
    const cleanValue = matchedSuffix ? rawValue.slice(0, matchedSuffix.index).trim() : (rawValue || fallbackValue)
    return {
      value: cleanValue || fallbackValue,
      staleNotice,
      note: '缺項不計入指數',
      isStalePriorOfficial: true,
    }
  }

  if (factor.status === 'info' && factor.score == null) {
    return {
      value: rawValue || fallbackValue,
      staleNotice: null,
      note: '備援不計入指數',
      isStalePriorOfficial: false,
    }
  }

  return {
    value: rawValue || fallbackValue,
    staleNotice: null,
    note: '風險補償需求',
    isStalePriorOfficial: false,
  }
}
