import { paperExecutionFetch } from './paperExecutionScope'

export interface BulkValuationRow {
  symbol: string
  dividend_yield: number | null
  pe: number | null
  pb: number | null
}

export interface BulkFinancialRow {
  symbol: string
  year: string          // 西元年
  quarter: string       // "1"~"4"
  eps: number | null
  revenue: number | null            // 千元
  operating_income: number | null   // 千元 — 營業利益
  net_income: number | null         // 千元 — 本期淨利（算 ROE 用）
  total_assets: number | null       // 千元 — 資產總計
  total_liabilities: number | null  // 千元 — 負債總計
  equity: number | null             // 千元（算 ROE 用）
  roe: number | null                // %
}

export interface TwseValuationBody {
  stat?: string
  fields?: unknown[]
  data?: unknown[][]
}

function twseDate(isoDate: string): string {
  return isoDate.replace(/-/g, '')
}

function isStockCode(s: string): boolean {
  return /^\d{4,6}$/.test(s.trim())
}

function parseTwFloat(value: unknown): number | null {
  if (value == null) return null
  const text = String(value).replace(/,/g, '').trim()
  if (!text || text === '--' || text === '-') return null
  const parsed = Number(text)
  return Number.isFinite(parsed) ? parsed : null
}

export function parseTwseValuationBody(body: TwseValuationBody | null | undefined): BulkValuationRow[] {
  if (!body || body.stat !== 'OK' || !Array.isArray(body.data)) return []

  const fields = Array.isArray(body.fields) ? body.fields.map((f) => String(f ?? '').trim()) : []
  const findCol = (matcher: (label: string) => boolean, fallback: number): number => {
    const idx = fields.findIndex(matcher)
    return idx >= 0 ? idx : fallback
  }

  // Verified live TWSE BWIBBU_ALL fields order:
  // ['股票代號', '股票名稱', '本益比', '殖利率(%)', '股價淨值比']
  const symbolIdx = findCol((f) => f.includes('代號'), 0)
  const peIdx = findCol((f) => f.includes('本益比') || /\bPER?\b/i.test(f), 2)
  const dyIdx = findCol((f) => f.includes('殖利率'), 3)
  const pbIdx = findCol((f) => f.includes('股價淨值比') || /\bPBR?\b/i.test(f), 4)

  return body.data
    .filter((r): r is unknown[] => Array.isArray(r) && isStockCode(String(r[symbolIdx] ?? '')))
    .map((r) => ({
      symbol: String(r[symbolIdx]).trim(),
      dividend_yield: parseTwFloat(r[dyIdx]),
      pe: parseTwFloat(r[peIdx]),
      pb: parseTwFloat(r[pbIdx]),
    }))
}

export async function fetchTwseValuation(date: string): Promise<BulkValuationRow[]> {
  const url = `https://www.twse.com.tw/rwd/zh/afterTrading/BWIBBU_ALL?date=${twseDate(date)}&response=json`
  const res = await paperExecutionFetch(url, {
    headers: { 'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36' },
    signal: AbortSignal.timeout(30000),
  })
  if (!res.ok) return []
  const body = await res.json() as TwseValuationBody
  return parseTwseValuationBody(body)
}

export function parseTwseFinancialsRows(
  incomeRows: Record<string, unknown>[],
  bsRows: Record<string, unknown>[],
): BulkFinancialRow[] {
  const bsMap = new Map<string, { equity: number | null; total_assets: number | null; total_liabilities: number | null }>()
  for (const r of bsRows) {
    if (!r || typeof r !== 'object') continue
    const sym = String(r['公司代號'] ?? '').trim()
    if (!isStockCode(sym)) continue
    const keys = Object.keys(r)
    // 一般業 (t187ap07_L_ci) / 保險業 (_ins) 用「權益總計」，銀行業 (_basi) / 金控業 (_fh) 用「權益總額」
    const eqValue = r['權益總計'] ?? r['權益總額']
    const equity = parseTwFloat(eqValue)
    const taKey = keys.find((k) => k === '資產總計' || k === '資產總額')
    const totalAssets = taKey ? parseTwFloat(r[taKey]) : null
    const tlKey = keys.find((k) => k === '負債總計' || k === '負債總額')
    const totalLiabilities = tlKey ? parseTwFloat(r[tlKey]) : null
    if (equity != null || totalAssets != null || totalLiabilities != null) {
      bsMap.set(sym, { equity, total_assets: totalAssets, total_liabilities: totalLiabilities })
    }
  }

  const results: BulkFinancialRow[] = []
  for (const r of incomeRows) {
    if (!r || typeof r !== 'object') continue
    const sym = String(r['公司代號'] ?? '').trim()
    if (!isStockCode(sym)) continue

    const rocYear = parseInt(String(r['年度'] ?? '0'), 10) || 0
    const quarter = String(r['季別'] ?? '').trim()
    const year = rocYear > 0 ? String(rocYear + 1911) : ''
    if (!year || !quarter) continue

    const keys = Object.keys(r)
    const epsKey = keys.find((k) => k.includes('每股') && k.includes('盈餘')) ?? keys[keys.length - 1]
    const eps = epsKey ? parseTwFloat(r[epsKey]) : null

    const revenueKey = keys.find((k) => k === '營業收入' || (k.includes('營業') && k.includes('收入')))
    const revenue = revenueKey ? parseTwFloat(r[revenueKey]) : null

    const opIncKey = keys.find(
      (k) => k === '營業利益' || (k.includes('營業') && k.includes('利益')) || (k.includes('營業') && k.includes('淨利')),
    )
    const operatingIncome = opIncKey ? parseTwFloat(r[opIncKey]) : null

    const netIncomeKey = keys.find(
      (k) => (k.includes('本期') && k.includes('淨利')) || (k.includes('稅後') && k.includes('淨利')),
    )
    const netIncome = netIncomeKey ? parseTwFloat(r[netIncomeKey]) : null

    const bs = bsMap.get(sym)
    const equity = bs?.equity ?? null
    const rawRoe = netIncome != null && equity != null && equity > 0 ? (netIncome / equity) * 100 : null

    results.push({
      symbol: sym,
      year,
      quarter,
      eps,
      revenue,
      operating_income: operatingIncome,
      net_income: netIncome,
      total_assets: bs?.total_assets ?? null,
      total_liabilities: bs?.total_liabilities ?? null,
      equity,
      roe: rawRoe != null ? Math.round(rawRoe * 100) / 100 : null,
    })
  }

  return results
}

export async function fetchTwseFinancials(): Promise<BulkFinancialRow[]> {
  const incomeUrls = [
    'https://openapi.twse.com.tw/v1/opendata/t187ap06_L_ci',   // 一般業
    'https://openapi.twse.com.tw/v1/opendata/t187ap06_L_basi', // 金融業
    'https://openapi.twse.com.tw/v1/opendata/t187ap06_L_ins',  // 保險業
    'https://openapi.twse.com.tw/v1/opendata/t187ap06_L_fh',   // 金控業
  ]
  const bsUrls = [
    'https://openapi.twse.com.tw/v1/opendata/t187ap07_L_ci',
    'https://openapi.twse.com.tw/v1/opendata/t187ap07_L_basi',
    'https://openapi.twse.com.tw/v1/opendata/t187ap07_L_ins',
    'https://openapi.twse.com.tw/v1/opendata/t187ap07_L_fh',
  ]

  const fetchJson = async (url: string): Promise<Record<string, unknown>[]> => {
    try {
      const res = await paperExecutionFetch(url, {
        headers: { 'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36' },
        signal: AbortSignal.timeout(30000),
      })
      if (!res.ok) return []
      const parsed = await res.json()
      return Array.isArray(parsed) ? (parsed as Record<string, unknown>[]) : []
    } catch {
      return []
    }
  }

  const [incomeResults, bsResults] = await Promise.all([
    Promise.all(incomeUrls.map(fetchJson)),
    Promise.all(bsUrls.map(fetchJson)),
  ])

  return parseTwseFinancialsRows(incomeResults.flat(), bsResults.flat())
}
