/**
 * creditSpreadFree.ts — 首頁信用風險（HY OAS / HYG-IEI 代理）免費零金鑰抓取與 KV 讀取
 *
 * - KV single owner：只有本檔的 `refreshCreditSpreadFree` 會寫入
 *   `market:credit:hy_oas:latest` 與 `market:credit:hyg_iei:latest`（TTL 14 天）。
 * - 唯一讀者：`worker/src/routes/other.ts` 的 `loadMarketRiskPacket`。
 * - 隔離邊界：不 import `usLeading` 或 `paperExecutionScope`（維持 PR-A 為 reuse 軌道），
 *   也不寫入任何盤前或 ML 交易用資料表／快取。
 * - 反擋爬紀律（Wei / Claude C1 12/11 拍板）：FRED 與 Yahoo 皆僅做一般 HTTPS GET + 10s timeout，
 *   不偽裝瀏覽器 User-Agent、不帶 Cookie、不繞過 challenge；失敗時不重試且保留既有 KV。
 * - 代理邊界（Wei W2 12/11 拍板）：HYG/IEI 代理僅供首頁文字顯示，不計入貪婪指數或避險情緒分數，
 *   亦絕不寫入任何 OAS 利差數值欄位。
 */

export const CREDIT_HY_OAS_KV_KEY = 'market:credit:hy_oas:latest'
export const CREDIT_HY_OAS_SCHEMA_VERSION = 'credit-hy-oas-v1'
export const CREDIT_HY_OAS_SERIES = 'BAMLH0A0HYM2'
export const CREDIT_HY_OAS_SOURCE_FRED_CSV = 'fred:fredgraph_csv'

export const CREDIT_PROXY_KV_KEY = 'market:credit:hyg_iei:latest'
export const CREDIT_PROXY_SCHEMA_VERSION = 'credit-hyg-iei-proxy-v1'
export const CREDIT_PROXY_SOURCE_YAHOO = 'yahoo:HYG/IEI'

export const CREDIT_KV_TTL_SECONDS = 14 * 86400
export const CREDIT_FRESHNESS_DAYS = 7
export const CREDIT_D1_LOOKBACK_DAYS = 10

const FRED_CSV_BASE_URL = 'https://fred.stlouisfed.org/graph/fredgraph.csv'
const FRED_LOOKBACK_CALENDAR_DAYS = 30
const YAHOO_HYG_URL = 'https://query1.finance.yahoo.com/v8/finance/chart/HYG?interval=1d&range=2mo'
const YAHOO_IEI_URL = 'https://query1.finance.yahoo.com/v8/finance/chart/IEI?interval=1d&range=2mo'
const CREDIT_FETCH_TIMEOUT_MS = 10_000

// Display-only sanity bounds (not trading decision constants; used solely for homepage credit stress display).
const HY_OAS_MIN_VALUE = 0.5
const HY_OAS_MAX_VALUE = 25
const HY_OAS_MAX_ABS_CHANGE = 3
const HY_PROXY_MAX_ABS_PCT = 50
const HY_PROXY_MIN_COMMON_DAYS_5D = 6
const HY_PROXY_MIN_COMMON_DAYS_20D = 21

const ISO_DATE_RE = /^\d{4}-\d{2}-\d{2}$/

export interface CreditHyOasRecord {
  schema_version: typeof CREDIT_HY_OAS_SCHEMA_VERSION
  series: typeof CREDIT_HY_OAS_SERIES
  value: number
  prev_value: number
  change: number
  observation_date: string
  source: typeof CREDIT_HY_OAS_SOURCE_FRED_CSV
  fetched_at: string
}

export interface CreditProxyRecord {
  schema_version: typeof CREDIT_PROXY_SCHEMA_VERSION
  proxy_5d_pct: number
  proxy_20d_pct: number | null
  observation_date: string
  source: typeof CREDIT_PROXY_SOURCE_YAHOO
  fetched_at: string
}

export interface CreditSpreadRefreshResult {
  oas: 'ok' | 'failed'
  proxy: 'ok' | 'failed'
  oasRecord?: CreditHyOasRecord
  proxyRecord?: CreditProxyRecord
  reasons: string[]
}

export interface CreditFreeSummary {
  oas: 'ok' | 'failed'
  proxy: 'ok' | 'failed'
  reasons: string[]
}

export interface CreditD1HySignal {
  date?: string | null
  hySpread?: number | null
  hySpreadChange?: number | null
  source?: string | null
}

export interface ResolvedCreditStress {
  mode: 'oas' | 'proxy' | null
  hySpread: number | null
  hySpreadChange: number | null
  proxy20dPct: number | null
  proxy5dPct: number | null
  source: string | null
  sourceDate: string | null
}

export interface CreditKvWriter {
  put(key: string, value: string, options?: { expirationTtl?: number }): Promise<void>
}

export interface CreditKvReader {
  get(key: string): Promise<string | null>
}

export interface CreditRefreshDeps {
  fetch?: typeof fetch
  now?: () => number
  timeoutMs?: number
}

const CREDIT_FREE_REASON_CODE_RE = /^(?:fred|yahoo|proxy|credit_free)_[a-z0-9_]{1,52}$/

function isTimeoutError(error: unknown): boolean {
  if (!error || typeof error !== 'object') return false
  const name = 'name' in error ? String((error as { name?: unknown }).name ?? '') : ''
  if (name === 'TimeoutError' || name === 'AbortError') return true
  const message = 'message' in error ? String((error as { message?: unknown }).message ?? '') : ''
  return /\b(?:timed?\s*out|timeout|aborted)\b/i.test(message)
}

export function sanitizeCreditFreeReasonCode(raw: string): string {
  const head = raw.split(':', 1)[0]?.trim().toLowerCase() ?? ''
  return CREDIT_FREE_REASON_CODE_RE.test(head) ? head : 'credit_free_unknown_error'
}

export function summarizeCreditFreeResult(result: CreditSpreadRefreshResult): CreditFreeSummary {
  return {
    oas: result.oas,
    proxy: result.proxy,
    reasons: result.reasons.map(sanitizeCreditFreeReasonCode),
  }
}

function round4(value: number): number {
  return (Math.round(value * 10_000) / 10_000) || 0
}

function round2(value: number): number {
  return (Math.round(value * 100) / 100) || 0
}

function parseIsoUtcMs(isoDate: string): number | null {
  if (typeof isoDate !== 'string' || !ISO_DATE_RE.test(isoDate)) return null
  const [y, m, d] = isoDate.split('-').map(Number)
  const ms = Date.UTC(y, m - 1, d)
  const check = new Date(ms)
  if (
    check.getUTCFullYear() !== y
    || check.getUTCMonth() !== m - 1
    || check.getUTCDate() !== d
  ) {
    return null
  }
  return ms
}

export function shiftIsoDate(isoDate: string, deltaDays: number): string {
  const ms = parseIsoUtcMs(isoDate)
  if (ms == null) return isoDate
  return new Date(ms + deltaDays * 86_400_000).toISOString().slice(0, 10)
}

function isWithinFreshnessWindow(observationDate: string, today: string, maxDays = CREDIT_FRESHNESS_DAYS): boolean {
  const obsMs = parseIsoUtcMs(observationDate)
  const todayMs = parseIsoUtcMs(today)
  if (obsMs == null || todayMs == null) return false
  const diffDays = (todayMs - obsMs) / 86_400_000
  return diffDays >= -1 && diffDays <= maxDays
}

function isHyOasInRange(value: unknown): value is number {
  return typeof value === 'number' && Number.isFinite(value) && value >= HY_OAS_MIN_VALUE && value <= HY_OAS_MAX_VALUE
}

function isProxyPctInRange(value: unknown): value is number {
  return typeof value === 'number' && Number.isFinite(value) && Math.abs(value) <= HY_PROXY_MAX_ABS_PCT
}

export function isValidCreditHyOasRecord(value: unknown): value is CreditHyOasRecord {
  if (!value || typeof value !== 'object') return false
  const rec = value as Record<string, unknown>
  if (rec.schema_version !== CREDIT_HY_OAS_SCHEMA_VERSION) return false
  if (rec.series !== CREDIT_HY_OAS_SERIES) return false
  if (!isHyOasInRange(rec.value) || !isHyOasInRange(rec.prev_value)) return false
  if (typeof rec.change !== 'number' || !Number.isFinite(rec.change) || Math.abs(rec.change) > HY_OAS_MAX_ABS_CHANGE) return false
  if (typeof rec.observation_date !== 'string' || parseIsoUtcMs(rec.observation_date) == null) return false
  if (rec.source !== CREDIT_HY_OAS_SOURCE_FRED_CSV) return false
  if (typeof rec.fetched_at !== 'string' || rec.fetched_at.trim().length === 0) return false
  return true
}

export function isValidCreditProxyRecord(value: unknown): value is CreditProxyRecord {
  if (!value || typeof value !== 'object') return false
  const rec = value as Record<string, unknown>
  if (rec.schema_version !== CREDIT_PROXY_SCHEMA_VERSION) return false
  if (!isProxyPctInRange(rec.proxy_5d_pct)) return false
  if (rec.proxy_20d_pct !== null && !isProxyPctInRange(rec.proxy_20d_pct)) return false
  if (typeof rec.observation_date !== 'string' || parseIsoUtcMs(rec.observation_date) == null) return false
  if (rec.source !== CREDIT_PROXY_SOURCE_YAHOO) return false
  if (typeof rec.fetched_at !== 'string' || rec.fetched_at.trim().length === 0) return false
  return true
}

export type ParsedFredHyOas =
  | { ok: true; value: number; prev_value: number; change: number; observation_date: string }
  | { ok: false; reason: string }

export function parseFredHyOasCsv(rawBody: string): ParsedFredHyOas {
  const cleaned = rawBody.replace(/^\uFEFF/, '').trimStart()
  if (!cleaned) return { ok: false, reason: 'fred_empty_body' }
  if (cleaned.startsWith('<')) return { ok: false, reason: 'fred_body_html' }

  const lines = cleaned.split(/\r?\n/).map((line) => line.trim()).filter((line) => line.length > 0)
  if (lines.length < 2) return { ok: false, reason: 'fred_insufficient_rows' }

  const headerCols = lines[0].split(',').map((col) => col.trim())
  if (
    headerCols.length < 2
    || (headerCols[0] !== 'observation_date' && headerCols[0] !== 'DATE')
    || headerCols[1] !== CREDIT_HY_OAS_SERIES
  ) {
    return { ok: false, reason: 'fred_invalid_header' }
  }

  const valid: Array<{ date: string; value: number }> = []
  for (let i = 1; i < lines.length; i++) {
    const parts = lines[i].split(',')
    if (parts.length < 2) continue
    const date = parts[0].trim()
    const rawVal = parts[1].trim()
    if (!date || !rawVal || rawVal === '.') continue
    if (parseIsoUtcMs(date) == null) continue
    const num = Number(rawVal)
    if (!Number.isFinite(num)) continue
    valid.push({ date, value: num })
  }

  if (valid.length < 2) return { ok: false, reason: 'fred_insufficient_rows' }

  const prev = valid[valid.length - 2]
  const curr = valid[valid.length - 1]
  if (!isHyOasInRange(curr.value) || !isHyOasInRange(prev.value)) {
    return { ok: false, reason: 'fred_value_out_of_range' }
  }
  const change = round4(curr.value - prev.value)
  if (Math.abs(change) > HY_OAS_MAX_ABS_CHANGE) {
    return { ok: false, reason: 'fred_change_out_of_range' }
  }

  return {
    ok: true,
    value: curr.value,
    prev_value: prev.value,
    change,
    observation_date: curr.date,
  }
}

function extractYahooAdjCloseByDate(payload: unknown, expectedSymbol: string): { ok: true; byDate: Map<string, number> } | { ok: false; reason: string } {
  const symbolTag = expectedSymbol.toLowerCase()
  const result = (payload as any)?.chart?.result?.[0]
  const meta = result?.meta
  if (!result || !meta) return { ok: false, reason: `yahoo_${symbolTag}_missing_result` }
  if (meta.symbol !== expectedSymbol) {
    return { ok: false, reason: `yahoo_${symbolTag}_symbol_mismatch` }
  }

  const timestamps: unknown[] = Array.isArray(result.timestamp) ? result.timestamp : []
  const adjCloses: unknown[] = Array.isArray(result?.indicators?.adjclose?.[0]?.adjclose)
    ? result.indicators.adjclose[0].adjclose
    : []
  if (!timestamps.length || !adjCloses.length) {
    return { ok: false, reason: `yahoo_${symbolTag}_missing_adjclose` }
  }

  const byDate = new Map<string, number>()
  const len = Math.min(timestamps.length, adjCloses.length)
  for (let i = 0; i < len; i++) {
    const ts = timestamps[i]
    const px = adjCloses[i]
    if (typeof ts !== 'number' || !Number.isFinite(ts) || ts <= 0) continue
    if (typeof px !== 'number' || !Number.isFinite(px) || px <= 0) continue
    const isoDate = new Date(ts * 1000).toISOString().slice(0, 10)
    byDate.set(isoDate, px)
  }

  if (byDate.size === 0) return { ok: false, reason: `yahoo_${symbolTag}_empty_adjclose` }
  return { ok: true, byDate }
}

export type ComputedHygIeiProxy =
  | { ok: true; proxy_5d_pct: number; proxy_20d_pct: number | null; observation_date: string }
  | { ok: false; reason: string }

export function computeHygIeiProxy(hygPayload: unknown, ieiPayload: unknown): ComputedHygIeiProxy {
  const hyg = extractYahooAdjCloseByDate(hygPayload, 'HYG')
  if ('reason' in hyg) return hyg
  const iei = extractYahooAdjCloseByDate(ieiPayload, 'IEI')
  if ('reason' in iei) return iei

  const commonDates = [...hyg.byDate.keys()]
    .filter((date) => iei.byDate.has(date))
    .sort()

  if (commonDates.length < HY_PROXY_MIN_COMMON_DAYS_5D) {
    return { ok: false, reason: 'proxy_insufficient_common_days' }
  }

  const ratios = commonDates.map((date) => Math.log(hyg.byDate.get(date)! / iei.byDate.get(date)!))
  const u = ratios.length - 1
  const proxy5d = round2(-(ratios[u] - ratios[u - 5]) * 100)
  const proxy20d = commonDates.length >= HY_PROXY_MIN_COMMON_DAYS_20D
    ? round2(-(ratios[u] - ratios[u - 20]) * 100)
    : null

  if (!isProxyPctInRange(proxy5d) || (proxy20d !== null && !isProxyPctInRange(proxy20d))) {
    return { ok: false, reason: 'proxy_out_of_range' }
  }

  return {
    ok: true,
    proxy_5d_pct: proxy5d,
    proxy_20d_pct: proxy20d,
    observation_date: commonDates[u],
  }
}

async function fetchPlainJson(
  fetchFn: typeof fetch,
  url: string,
  tag: string,
  timeoutMs: number,
): Promise<{ ok: true; json: unknown } | { ok: false; reason: string }> {
  let res: Response
  try {
    // Claude C1: never spoof User-Agent or bypass challenges on Yahoo or FRED.
    res = await fetchFn(url, { signal: AbortSignal.timeout(timeoutMs) })
  } catch (error) {
    return { ok: false, reason: isTimeoutError(error) ? `${tag}_timeout` : `${tag}_fetch_error` }
  }
  if (!res.ok) return { ok: false, reason: `${tag}_http_${res.status}` }
  const contentType = (res.headers.get('content-type') ?? '').toLowerCase()
  if (contentType.includes('text/html')) return { ok: false, reason: `${tag}_content_type_html` }
  let text: string
  try {
    text = await res.text()
  } catch (error) {
    return { ok: false, reason: isTimeoutError(error) ? `${tag}_timeout` : `${tag}_read_error` }
  }
  if (text.replace(/^\uFEFF/, '').trimStart().startsWith('<')) {
    return { ok: false, reason: `${tag}_body_html` }
  }
  try {
    return { ok: true, json: JSON.parse(text) }
  } catch {
    return { ok: false, reason: `${tag}_invalid_json` }
  }
}

async function refreshFredOas(
  env: { KV?: CreditKvWriter | null },
  fetchFn: typeof fetch,
  nowMs: number,
  timeoutMs: number,
): Promise<{ status: 'ok'; record: CreditHyOasRecord } | { status: 'failed'; reason: string }> {
  const todayUtc = new Date(nowMs).toISOString().slice(0, 10)
  const cosd = shiftIsoDate(todayUtc, -FRED_LOOKBACK_CALENDAR_DAYS)
  const url = `${FRED_CSV_BASE_URL}?id=${CREDIT_HY_OAS_SERIES}&cosd=${cosd}`

  let res: Response
  try {
    // Claude C1: default fetch only, no spoofed User-Agent / Cookie.
    res = await fetchFn(url, { signal: AbortSignal.timeout(timeoutMs) })
  } catch (error) {
    return { status: 'failed', reason: isTimeoutError(error) ? 'fred_timeout' : 'fred_fetch_error' }
  }
  if (!res.ok) return { status: 'failed', reason: `fred_http_${res.status}` }
  const contentType = (res.headers.get('content-type') ?? '').toLowerCase()
  if (contentType.includes('text/html')) return { status: 'failed', reason: 'fred_content_type_html' }

  let body: string
  try {
    body = await res.text()
  } catch (error) {
    return { status: 'failed', reason: isTimeoutError(error) ? 'fred_timeout' : 'fred_read_error' }
  }

  const parsed = parseFredHyOasCsv(body)
  if ('reason' in parsed) return { status: 'failed', reason: parsed.reason }

  const record: CreditHyOasRecord = {
    schema_version: CREDIT_HY_OAS_SCHEMA_VERSION,
    series: CREDIT_HY_OAS_SERIES,
    value: parsed.value,
    prev_value: parsed.prev_value,
    change: parsed.change,
    observation_date: parsed.observation_date,
    source: CREDIT_HY_OAS_SOURCE_FRED_CSV,
    fetched_at: new Date(nowMs).toISOString(),
  }

  if (!env?.KV) return { status: 'failed', reason: 'fred_kv_binding_missing' }
  try {
    await env.KV.put(CREDIT_HY_OAS_KV_KEY, JSON.stringify(record), { expirationTtl: CREDIT_KV_TTL_SECONDS })
  } catch {
    return { status: 'failed', reason: 'fred_kv_put_error' }
  }

  return { status: 'ok', record }
}

async function refreshHygIeiProxy(
  env: { KV?: CreditKvWriter | null },
  fetchFn: typeof fetch,
  nowMs: number,
  timeoutMs: number,
): Promise<{ status: 'ok'; record: CreditProxyRecord } | { status: 'failed'; reason: string }> {
  const [hygRes, ieiRes] = await Promise.all([
    fetchPlainJson(fetchFn, YAHOO_HYG_URL, 'yahoo_hyg', timeoutMs),
    fetchPlainJson(fetchFn, YAHOO_IEI_URL, 'yahoo_iei', timeoutMs),
  ])
  if ('reason' in hygRes) return { status: 'failed', reason: hygRes.reason }
  if ('reason' in ieiRes) return { status: 'failed', reason: ieiRes.reason }

  const computed = computeHygIeiProxy(hygRes.json, ieiRes.json)
  if ('reason' in computed) return { status: 'failed', reason: computed.reason }

  const record: CreditProxyRecord = {
    schema_version: CREDIT_PROXY_SCHEMA_VERSION,
    proxy_5d_pct: computed.proxy_5d_pct,
    proxy_20d_pct: computed.proxy_20d_pct,
    observation_date: computed.observation_date,
    source: CREDIT_PROXY_SOURCE_YAHOO,
    fetched_at: new Date(nowMs).toISOString(),
  }

  if (!env?.KV) return { status: 'failed', reason: 'proxy_kv_binding_missing' }
  try {
    await env.KV.put(CREDIT_PROXY_KV_KEY, JSON.stringify(record), { expirationTtl: CREDIT_KV_TTL_SECONDS })
  } catch {
    return { status: 'failed', reason: 'proxy_kv_put_error' }
  }

  return { status: 'ok', record }
}

export async function refreshCreditSpreadFree(
  env: { KV?: CreditKvWriter | null },
  deps?: CreditRefreshDeps,
): Promise<CreditSpreadRefreshResult> {
  const fetchFn = deps?.fetch ?? fetch
  const nowMs = (deps?.now ?? Date.now)()
  const timeoutMs = deps?.timeoutMs ?? CREDIT_FETCH_TIMEOUT_MS

  const [oasResult, proxyResult] = await Promise.all([
    refreshFredOas(env, fetchFn, nowMs, timeoutMs),
    refreshHygIeiProxy(env, fetchFn, nowMs, timeoutMs),
  ])

  const reasons: string[] = []
  if ('reason' in oasResult) reasons.push(oasResult.reason)
  if ('reason' in proxyResult) reasons.push(proxyResult.reason)

  return {
    oas: oasResult.status,
    proxy: proxyResult.status,
    oasRecord: 'record' in oasResult ? oasResult.record : undefined,
    proxyRecord: 'record' in proxyResult ? proxyResult.record : undefined,
    reasons,
  }
}

export async function readCreditHyOas(kv: CreditKvReader | null | undefined): Promise<CreditHyOasRecord | null> {
  if (!kv) return null
  try {
    const raw = await kv.get(CREDIT_HY_OAS_KV_KEY)
    if (!raw) return null
    const parsed: unknown = JSON.parse(raw)
    return isValidCreditHyOasRecord(parsed) ? parsed : null
  } catch {
    return null
  }
}

export async function readCreditProxy(kv: CreditKvReader | null | undefined): Promise<CreditProxyRecord | null> {
  if (!kv) return null
  try {
    const raw = await kv.get(CREDIT_PROXY_KV_KEY)
    if (!raw) return null
    const parsed: unknown = JSON.parse(raw)
    return isValidCreditProxyRecord(parsed) ? parsed : null
  } catch {
    return null
  }
}

export function formatCreditProxyText(proxy20dPct: number | null | undefined, proxy5dPct?: number | null): string | null {
  if (typeof proxy20dPct === 'number' && Number.isFinite(proxy20dPct)) {
    const sign = proxy20dPct >= 0 ? '+' : ''
    return `信用代理（HYG/IEI 20 日）${sign}${proxy20dPct.toFixed(2)}%`
  }
  if (typeof proxy5dPct === 'number' && Number.isFinite(proxy5dPct)) {
    const sign = proxy5dPct >= 0 ? '+' : ''
    return `信用代理（HYG/IEI 5 日）${sign}${proxy5dPct.toFixed(2)}%`
  }
  return null
}

export function resolveCreditStress(
  oasRecord: CreditHyOasRecord | null | undefined,
  d1Signal: CreditD1HySignal | null | undefined,
  proxyRecord: CreditProxyRecord | null | undefined,
  today: string,
): ResolvedCreditStress {
  const csvFresh = isValidCreditHyOasRecord(oasRecord)
    && isWithinFreshnessWindow(oasRecord.observation_date, today, CREDIT_FRESHNESS_DAYS)

  const d1Spread = d1Signal?.hySpread
  const d1Valid = typeof d1Spread === 'number' && Number.isFinite(d1Spread)
  const d1Date = typeof d1Signal?.date === 'string' && parseIsoUtcMs(d1Signal.date) != null ? d1Signal.date : null
  const d1Change = typeof d1Signal?.hySpreadChange === 'number' && Number.isFinite(d1Signal.hySpreadChange)
    ? d1Signal.hySpreadChange
    : null
  const d1Source = typeof d1Signal?.source === 'string' && d1Signal.source.trim().length > 0
    ? d1Signal.source
    : 'd1_hy_spread'

  // Claude SPEC 更正 (12/11 D3 S1): D1 `date` is Taipei pre-open date, not FRED observation date.
  // When both are OAS, fresh keyless FRED CSV always takes priority over D1.
  if (csvFresh) {
    return {
      mode: 'oas',
      hySpread: oasRecord.value,
      hySpreadChange: oasRecord.change,
      proxy20dPct: null,
      proxy5dPct: null,
      source: oasRecord.source,
      sourceDate: oasRecord.observation_date,
    }
  }

  if (d1Valid) {
    return {
      mode: 'oas',
      hySpread: d1Spread,
      hySpreadChange: d1Change,
      proxy20dPct: null,
      proxy5dPct: null,
      source: d1Source,
      sourceDate: d1Date,
    }
  }

  const proxyFresh = isValidCreditProxyRecord(proxyRecord)
    && isWithinFreshnessWindow(proxyRecord.observation_date, today, CREDIT_FRESHNESS_DAYS)
  if (proxyFresh) {
    return {
      mode: 'proxy',
      hySpread: null,
      hySpreadChange: null,
      proxy20dPct: proxyRecord.proxy_20d_pct,
      proxy5dPct: proxyRecord.proxy_5d_pct,
      source: proxyRecord.source,
      sourceDate: proxyRecord.observation_date,
    }
  }

  return {
    mode: null,
    hySpread: null,
    hySpreadChange: null,
    proxy20dPct: null,
    proxy5dPct: null,
    source: null,
    sourceDate: null,
  }
}
