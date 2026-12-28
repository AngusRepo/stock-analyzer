/**
 * FinLab ETF 產業英文代碼 → 前端顯示用中文標籤。
 * 資料庫（core stocks.sector、daily_recommendations.sector）與同產業上限等風控比對維持原值不動；
 * 只在前端顯示時套用，未列於對照表的代碼或中文產業名稱照原樣顯示。
 */
export const ETF_SECTOR_LABELS: Readonly<Record<string, string>> = {
  domestic_etf: '國內 ETF',
  foreign_etf: '國外 ETF',
  leveraged_etf: '槓桿／反向 ETF',
  fixed_income_etf: '債券 ETF',
  leveraged_futures_etf: '槓桿期貨 ETF',
  vanilla_futures_etf: '期貨 ETF',
  multi_asset_etf: '多資產 ETF',
}

export function formatSectorLabel(sector: unknown): string {
  if (typeof sector !== 'string') return ''
  const trimmed = sector.trim()
  if (!trimmed) return ''
  return ETF_SECTOR_LABELS[trimmed.toLowerCase()] ?? trimmed
}
