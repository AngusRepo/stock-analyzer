import { paperExecutionFetch } from './paperExecutionScope'
import type { BulkFinancialRow, BulkValuationRow } from './twseApi'

/**
 * TPEx (OTC) quarterly financials and daily valuation OpenAPI fetcher.
 *
 * Kept separate from twseApi.ts (which is a native paper identity input via
 * pendingBuyOrchestrator -> fetchTaifexNightClose) so Wave2 OTC sync changes
 * stay identity=reuse.
 *
 * TPEx blocks Cloudflare Worker egress (dd415fc6, ea15c9c7), so requests go
 * through ml-controller's allowlisted GET /tpex/openapi/{dataset} proxy when
 * controllerUrl is configured, falling back to direct TPEx only on HTTP 404
 * (e.g. Worker deployed before controller allowlist update).
 */

const TPEX_OPENAPI_BASE = 'https://www.tpex.org.tw/openapi/v1/'
const BROWSER_UA = { 'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36' }
const DIRECT_TIMEOUT_MS = 30_000
const CONTROLLER_PROXY_TIMEOUT_MS = 40_000

export const TPEX_FINANCIAL_INCOME_DATASETS = [
  'mopsfin_t187ap06_O_ci',   // 一般業
  'mopsfin_t187ap06_O_bd',   // 證券業
  'mopsfin_t187ap06_O_basi', // 銀行業
  'mopsfin_t187ap06_O_ins',  // 保險業
  'mopsfin_t187ap06_O_fh',   // 金控業
  'mopsfin_t187ap06_O_mim',  // 異業
] as const

export const TPEX_FINANCIAL_BALANCE_SHEET_DATASETS = [
  'mopsfin_t187ap07_O_ci',
  'mopsfin_t187ap07_O_bd',
  'mopsfin_t187ap07_O_basi',
  'mopsfin_t187ap07_O_ins',
  'mopsfin_t187ap07_O_fh',
  'mopsfin_t187ap07_O_mim',
] as const

export const TPEX_VALUATION_DATASET = 'tpex_mainboard_peratio_analysis' as const

export interface TpexOpenApiFetchOptions {
  controllerUrl?: string
  controllerSecret?: string
  fetcher?: typeof paperExecutionFetch
  timeoutMs?: number
}

function isStockCode(raw: unknown): boolean {
  return /^\d{4,6}$/.test(String(raw ?? '').trim())
}

function parseFiniteNumber(raw: unknown): number | null {
  const text = String(raw ?? '').replace(/,/g, '').trim()
  if (!text) return null
  const value = Number(text)
  return Number.isFinite(value) ? value : null
}

function parsePositiveNumber(raw: unknown): number | null {
  const value = parseFiniteNumber(raw)
  return value !== null && value > 0 ? value : null
}

function parseNonNegativeNumber(raw: unknown): number | null {
  const value = parseFiniteNumber(raw)
  return value !== null && value >= 0 ? value : null
}

function extractSymbol(row: Record<string, unknown>): string {
  return String(row['SecuritiesCompanyCode'] ?? row['公司代號'] ?? '').trim()
}

function extractRocYear(row: Record<string, unknown>): number {
  const raw = String(row['Year'] ?? row['年度'] ?? '').trim()
  const parsed = Number.parseInt(raw, 10)
  return Number.isFinite(parsed) && parsed > 0 ? parsed : 0
}

function extractQuarter(row: Record<string, unknown>): string {
  const raw = String(row['Season'] ?? row['季別'] ?? '').trim()
  return /^[1-4]$/.test(raw) ? raw : ''
}

function parseOpenApiJsonArray(text: string): Record<string, unknown>[] | null {
  const normalized = text.replace(/^\uFEFF/, '').trimStart()
  if (!normalized.startsWith('[')) return null
  try {
    const parsed = JSON.parse(normalized)
    return Array.isArray(parsed) ? parsed as Record<string, unknown>[] : null
  } catch {
    return null
  }
}

async function fetchJsonArrayUrl(
  url: string,
  headers: Record<string, string>,
  timeoutMs: number,
  fetcher: typeof paperExecutionFetch,
): Promise<{ ok: boolean; status: number; rows: Record<string, unknown>[] | null }> {
  const res = await fetcher(url, {
    headers,
    signal: AbortSignal.timeout(timeoutMs),
  })
  if (!res.ok) return { ok: false, status: res.status, rows: null }
  const text = await res.text()
  const rows = parseOpenApiJsonArray(text)
  return { ok: rows !== null, status: res.status, rows }
}

async function fetchTpexOpenApiDataset(
  dataset: string,
  options: TpexOpenApiFetchOptions = {},
): Promise<Record<string, unknown>[]> {
  const fetcher = options.fetcher ?? paperExecutionFetch
  const controllerBase = String(options.controllerUrl ?? '').trim().replace(/\/+$/, '')

  if (controllerBase) {
    const headers: Record<string, string> = {}
    if (options.controllerSecret) headers['X-Controller-Token'] = options.controllerSecret
    try {
      const proxied = await fetchJsonArrayUrl(
        `${controllerBase}/tpex/openapi/${dataset}`,
        headers,
        options.timeoutMs ?? CONTROLLER_PROXY_TIMEOUT_MS,
        fetcher,
      )
      if (proxied.ok && proxied.rows) return proxied.rows
      if (proxied.status !== 404) {
        console.warn(`[tpexFinancialsApi] proxy ${dataset} failed status=${proxied.status}`)
        return []
      }
      console.warn(`[tpexFinancialsApi] proxy ${dataset} returned 404; falling back to direct TPEx`)
    } catch (error) {
      console.warn(
        `[tpexFinancialsApi] proxy ${dataset} error:`,
        error instanceof Error ? error.message : String(error),
      )
      return []
    }
  }

  try {
    const direct = await fetchJsonArrayUrl(
      `${TPEX_OPENAPI_BASE}${dataset}`,
      BROWSER_UA,
      options.timeoutMs ?? DIRECT_TIMEOUT_MS,
      fetcher,
    )
    if (direct.ok && direct.rows) return direct.rows
    console.warn(`[tpexFinancialsApi] direct ${dataset} failed status=${direct.status}`)
    return []
  } catch (error) {
    console.warn(
      `[tpexFinancialsApi] direct ${dataset} error:`,
      error instanceof Error ? error.message : String(error),
    )
    return []
  }
}

export function parseTpexFinancialRows(
  incomeRows: Record<string, unknown>[],
  bsRows: Record<string, unknown>[],
): BulkFinancialRow[] {
  const bsMap = new Map<string, {
    equity: number | null
    total_assets: number | null
    total_liabilities: number | null
  }>()

  for (const r of bsRows) {
    const sym = extractSymbol(r)
    if (!isStockCode(sym)) continue
    const keys = Object.keys(r)
    const equityKey = keys.find((k) => k === '權益總計' || k === '權益總額')
    const equity = equityKey ? parseFiniteNumber(r[equityKey]) : null
    const taKey = keys.find((k) => k === '資產總計' || k === '資產總額')
    const totalAssets = taKey ? parseFiniteNumber(r[taKey]) : null
    const tlKey = keys.find((k) => k === '負債總計' || k === '負債總額')
    const totalLiabilities = tlKey ? parseFiniteNumber(r[tlKey]) : null
    if (equity !== null || totalAssets !== null || totalLiabilities !== null) {
      bsMap.set(sym, { equity, total_assets: totalAssets, total_liabilities: totalLiabilities })
    }
  }

  const results: BulkFinancialRow[] = []
  const seen = new Set<string>()
  for (const r of incomeRows) {
    const sym = extractSymbol(r)
    if (!isStockCode(sym)) continue

    const rocYear = extractRocYear(r)
    const quarter = extractQuarter(r)
    const year = rocYear > 0 ? String(rocYear + 1911) : ''
    if (!year || !quarter) continue

    const dedupKey = `${sym}:${year}Q${quarter}`
    if (seen.has(dedupKey)) continue
    seen.add(dedupKey)

    const keys = Object.keys(r)
    const epsKey = keys.find((k) => k.includes('每股') && k.includes('盈餘')) ?? keys[keys.length - 1]
    const eps = epsKey ? parseFiniteNumber(r[epsKey]) : null

    const revenueKey = keys.find(
      (k) => k === '營業收入' || (k.includes('營業') && k.includes('收入')) || k === '收益' || k === '淨收益',
    )
    const revenue = revenueKey ? parseFiniteNumber(r[revenueKey]) : null

    const opIncKey = keys.find(
      (k) => k === '營業利益' || (k.includes('營業') && k.includes('利益')) || (k.includes('營業') && k.includes('淨利')),
    )
    const operatingIncome = opIncKey ? parseFiniteNumber(r[opIncKey]) : null

    const netIncomeKey = keys.find(
      (k) => (k.includes('本期') && k.includes('淨利')) || (k.includes('稅後') && k.includes('淨利')),
    )
    const netIncome = netIncomeKey ? parseFiniteNumber(r[netIncomeKey]) : null

    const bs = bsMap.get(sym)
    const equity = bs?.equity ?? null
    const roe = netIncome !== null && equity !== null && equity > 0
      ? Math.round((netIncome / equity) * 10000) / 100
      : null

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
      roe,
    })
  }

  return results
}

export function parseTpexValuationRows(rows: Record<string, unknown>[]): BulkValuationRow[] {
  const results: BulkValuationRow[] = []
  for (const r of rows) {
    const sym = extractSymbol(r)
    if (!isStockCode(sym)) continue
    results.push({
      symbol: sym,
      dividend_yield: parseNonNegativeNumber(r['YieldRatio'] ?? r['DividendYield']),
      pe: parsePositiveNumber(r['PriceEarningRatio']),
      pb: parsePositiveNumber(r['PriceBookRatio']),
    })
  }
  return results
}

export async function fetchTpexFinancials(
  options: TpexOpenApiFetchOptions = {},
): Promise<BulkFinancialRow[]> {
  const [incomeResults, bsResults] = await Promise.all([
    Promise.all(TPEX_FINANCIAL_INCOME_DATASETS.map((ds) => fetchTpexOpenApiDataset(ds, options))),
    Promise.all(TPEX_FINANCIAL_BALANCE_SHEET_DATASETS.map((ds) => fetchTpexOpenApiDataset(ds, options))),
  ])
  return parseTpexFinancialRows(incomeResults.flat(), bsResults.flat())
}

export async function fetchTpexValuation(
  options: TpexOpenApiFetchOptions = {},
): Promise<BulkValuationRow[]> {
  const rows = await fetchTpexOpenApiDataset(TPEX_VALUATION_DATASET, options)
  return parseTpexValuationRows(rows)
}
