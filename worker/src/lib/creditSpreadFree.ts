/**
 * creditSpreadFree.ts — 首頁信用風險（FRED API HY OAS 紀錄與 Yahoo HYG/IEI 備援）KV 讀寫與告警
 *
 * - KV single owner：只有本檔會寫入
 *   `market:credit:hy_oas:latest`（由 us-leading 同一輪正式 FRED API 結果寫入，不重複抓取）、
 *   `market:credit:hyg_iei:latest`（Yahoo HYG/IEI 備援，TTL 14 天）、
 *   `credit:alert:fred_api:<date>`（FRED 每日告警去重）與
 *   `market:credit:hyg_iei:failure_streak`（Yahoo 連續失敗交易日計數）。
 * - 唯一首頁讀者：`worker/src/routes/other.ts` 的 `loadMarketRiskPacket`。
 * - 隔離邊界：不 import `usLeading` 或 `paperExecutionScope`，也不寫入任何盤前或 ML 交易用資料表／快取。
 * - 反擋爬紀律（12/28 SPEC 補充）：Yahoo HYG/IEI 帶誠實程式名稱 `User-Agent: StockVisionBot/1.0`
 *   （與 `marketRisk.ts` 共用常數，絕不假裝成瀏覽器），失敗重試 1 次，429 遵守 `Retry-After`（≤20s 才等，>20s 放棄）。
 * - 代理邊界（Wei W2 + 12/28 #6）：HYG/IEI 代理僅供首頁文字顯示，不計入貪婪指數或避險情緒分數，
 *   亦絕不填入任何 `hy_spread` 欄位。
 */

import { STOCKVISION_BOT_USER_AGENT } from './httpUserAgent'
import { recordedClosure } from './twRecordedClosure'

export const CREDIT_HY_OAS_KV_KEY = 'market:credit:hy_oas:latest'
export const CREDIT_HY_OAS_SCHEMA_VERSION = 'credit-hy-oas-v1'
export const CREDIT_HY_OAS_SERIES = 'BAMLH0A0HYM2'
export const CREDIT_HY_OAS_SOURCE_FRED_API = 'fred:api'

export const CREDIT_PROXY_KV_KEY = 'market:credit:hyg_iei:latest'
export const CREDIT_PROXY_SCHEMA_VERSION = 'credit-hyg-iei-proxy-v1'
export const CREDIT_PROXY_SOURCE_YAHOO = 'yahoo:HYG/IEI'

export const CREDIT_FRED_ALERT_DEDUP_PREFIX = 'credit:alert:fred_api:'
/** Set whenever today's FRED fetch failed, even if the Discord alert could not be sent; the homepage reads it. */
export const CREDIT_FRED_FAILED_PREFIX = 'credit:fred_failed:'
export const CREDIT_YAHOO_STREAK_KV_KEY = 'market:credit:hyg_iei:failure_streak'
export const CREDIT_YAHOO_ALERT_CONSECUTIVE_DAYS = 3

export const CREDIT_KV_TTL_SECONDS = 14 * 86400
export const CREDIT_ALERT_DEDUP_TTL_SECONDS = 7 * 86400
export const CREDIT_YAHOO_STREAK_TTL_SECONDS = 30 * 86400
export const CREDIT_FRESHNESS_DAYS = 7
export const CREDIT_D1_LOOKBACK_DAYS = 10
/** Scheduled Taipei minute of day (06:30 TW) when daily us-leading updates official HY OAS. */
export const CREDIT_DAILY_UPDATE_DUE_TW_MINUTES = 6 * 60 + 30
const CREDIT_TRADING_DATE_LOOKBACK_DAYS = 14

const YAHOO_HYG_URL = 'https://query1.finance.yahoo.com/v8/finance/chart/HYG?interval=1d&range=2mo'
const YAHOO_IEI_URL = 'https://query1.finance.yahoo.com/v8/finance/chart/IEI?interval=1d&range=2mo'
const CREDIT_FETCH_TIMEOUT_MS = 10_000
const YAHOO_MAX_ATTEMPTS = 2
const YAHOO_DEFAULT_RETRY_DELAY_MS = 1_000
const YAHOO_MAX_RETRY_AFTER_SECONDS = 20
const DISCORD_ALERT_TIMEOUT_MS = 5_000

// Display-only sanity bounds (not trading decision constants; used solely for homepage credit stress display).
const HY_OAS_MIN_VALUE = 0.5
const HY_OAS_MAX_VALUE = 25
const HY_OAS_MAX_ABS_CHANGE = 3
const HY_PROXY_MAX_ABS_PCT = 50
const HY_PROXY_MIN_COMMON_DAYS_5D = 6
const HY_PROXY_MIN_COMMON_DAYS_20D = 21

const ISO_DATE_RE = /^\d{4}-\d{2}-\d{2}$/

let yahooSleepOverrideForTest: ((ms: number) => Promise<void>) | null = null

/** Tests only: override default sleep used by Yahoo retry when no deps.sleep is passed. */
export function setYahooCreditSleepForTest(sleepFn: ((ms: number) => Promise<void>) | null = null): void {
  yahooSleepOverrideForTest = sleepFn
}

function defaultSleep(ms: number): Promise<void> {
  if (yahooSleepOverrideForTest) return yahooSleepOverrideForTest(ms)
  return new Promise((resolve) => setTimeout(resolve, ms))
}

export interface CreditHyOasRecord {
  schema_version: typeof CREDIT_HY_OAS_SCHEMA_VERSION
  series: typeof CREDIT_HY_OAS_SERIES
  value: number
  prev_value: number
  change: number
  observation_date: string
  source: typeof CREDIT_HY_OAS_SOURCE_FRED_API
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

export interface CreditFredApiInput {
  data: { value: number; prevValue: number; observedAt: string } | null
  source: 'fred_api' | 'none'
  reason: string | null
  attempts: number
}

export type CreditProxyRefreshResult =
  | { status: 'ok'; record: CreditProxyRecord }
  | { status: 'failed'; reason: string }

export type CreditAlertStatus = 'none' | 'logged_only' | 'sent' | 'deduped' | 'send_failed'

export interface CreditSpreadRefreshResult {
  oas: 'ok' | 'failed'
  proxy: 'ok' | 'failed'
  oasRecord?: CreditHyOasRecord
  proxyRecord?: CreditProxyRecord
  reasons: string[]
  fredAlert?: CreditAlertStatus
  yahooAlert?: CreditAlertStatus
  yahooConsecutiveFailedDays?: number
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
  /**
   * SA #1 (12/28): true when displaying a prior official FRED value because today's FRED fetch failed
   * or did not update for the latest session. Homepage must show 「今天沒更新，資料日 YYYY-MM-DD」,
   * and Fear & Greed / Hedge Sentiment must treat credit stress as missing (never score stale OAS).
   */
  isStalePriorOfficial: boolean
}

export interface ResolveCreditStressOptions {
  /** Latest expected session TW date (e.g. max of market risk date, US signal date, and latest due TW trading day). */
  latestSessionDate?: string | null
  /** True when today's FRED fetch is known to have failed (e.g. null hy_spread on latest signal or today's failed marker). */
  fredFailedToday?: boolean
}

export interface CreditKvStore {
  get(key: string): Promise<string | null>
  put(key: string, value: string, options?: { expirationTtl?: number }): Promise<void>
}

export interface CreditKvWriter {
  put(key: string, value: string, options?: { expirationTtl?: number }): Promise<void>
}

export interface CreditKvReader {
  get(key: string): Promise<string | null>
}

export interface CreditHomepageEnv {
  KV?: CreditKvStore | null
  DISCORD_WEBHOOK_URL?: string
  FRED_API_KEY?: string
}

export interface CreditRefreshDeps {
  fetch?: typeof fetch
  now?: () => number
  sleep?: (ms: number) => Promise<void>
  timeoutMs?: number
  retryDelayMs?: number
  sendDiscord?: (message: string) => Promise<boolean>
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

export function scrubCreditLogText(text: string, secret?: string): string {
  let out = String(text ?? '')
  if (typeof secret === 'string' && secret.trim().length > 0) {
    const trimmed = secret.trim()
    out = out.split(trimmed).join('***')
    const encoded = encodeURIComponent(trimmed)
    if (encoded !== trimmed) out = out.split(encoded).join('***')
  }
  out = out.replace(/api_key=[^&\s"'<>]+/gi, 'api_key=***')
  out = out.replace(/https?:\/\/\S+/gi, '[redacted-url]')
  return out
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

/** Convert an ISO timestamp string to its Taipei (UTC+8) calendar date YYYY-MM-DD. */
export function twDateFromIsoTimestamp(iso: string | null | undefined): string | null {
  if (typeof iso !== 'string' || !iso.trim()) return null
  const ms = Date.parse(iso)
  if (!Number.isFinite(ms)) return null
  return new Date(ms + 8 * 3600_000).toISOString().slice(0, 10)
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
  if (rec.source !== CREDIT_HY_OAS_SOURCE_FRED_API) return false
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

export function parseRetryAfterSeconds(headerValue: string | null | undefined, nowMs: number): number | null {
  if (typeof headerValue !== 'string') return null
  const trimmed = headerValue.trim()
  if (!trimmed) return null
  if (/^\d+(?:\.\d+)?$/.test(trimmed)) {
    const secs = Number(trimmed)
    return Number.isFinite(secs) && secs >= 0 ? secs : null
  }
  const parsedMs = Date.parse(trimmed)
  if (!Number.isFinite(parsedMs)) return null
  return Math.max(0, (parsedMs - nowMs) / 1000)
}

async function fetchYahooJsonWithRetry(
  fetchFn: typeof fetch,
  url: string,
  tag: string,
  opts: { timeoutMs: number; retryDelayMs: number; now: () => number; sleep: (ms: number) => Promise<void> },
): Promise<{ ok: true; json: unknown } | { ok: false; reason: string }> {
  let lastReason = `${tag}_fetch_error`

  for (let attempt = 1; attempt <= YAHOO_MAX_ATTEMPTS; attempt++) {
    let res: Response
    try {
      res = await fetchFn(url, {
        headers: { 'User-Agent': STOCKVISION_BOT_USER_AGENT },
        signal: AbortSignal.timeout(opts.timeoutMs),
      })
    } catch (error) {
      lastReason = isTimeoutError(error) ? `${tag}_timeout` : `${tag}_fetch_error`
      if (attempt < YAHOO_MAX_ATTEMPTS) {
        if (opts.retryDelayMs > 0) await opts.sleep(opts.retryDelayMs)
        continue
      }
      return { ok: false, reason: lastReason }
    }

    if (!res.ok) {
      lastReason = `${tag}_http_${res.status}`
      if (attempt >= YAHOO_MAX_ATTEMPTS) return { ok: false, reason: lastReason }

      if (res.status === 429) {
        const retryAfterSec = parseRetryAfterSeconds(res.headers.get('retry-after'), opts.now())
        if (retryAfterSec != null) {
          if (retryAfterSec > YAHOO_MAX_RETRY_AFTER_SECONDS) {
            return { ok: false, reason: lastReason }
          }
          if (retryAfterSec > 0) await opts.sleep(Math.ceil(retryAfterSec * 1000))
          continue
        }
      }
      if (opts.retryDelayMs > 0) await opts.sleep(opts.retryDelayMs)
      continue
    }

    const contentType = (res.headers.get('content-type') ?? '').toLowerCase()
    if (contentType.includes('text/html')) {
      lastReason = `${tag}_content_type_html`
      if (attempt < YAHOO_MAX_ATTEMPTS) {
        if (opts.retryDelayMs > 0) await opts.sleep(opts.retryDelayMs)
        continue
      }
      return { ok: false, reason: lastReason }
    }

    let text: string
    try {
      text = await res.text()
    } catch (error) {
      lastReason = isTimeoutError(error) ? `${tag}_timeout` : `${tag}_read_error`
      if (attempt < YAHOO_MAX_ATTEMPTS) {
        if (opts.retryDelayMs > 0) await opts.sleep(opts.retryDelayMs)
        continue
      }
      return { ok: false, reason: lastReason }
    }

    if (text.replace(/^\uFEFF/, '').trimStart().startsWith('<')) {
      lastReason = `${tag}_body_html`
      if (attempt < YAHOO_MAX_ATTEMPTS) {
        if (opts.retryDelayMs > 0) await opts.sleep(opts.retryDelayMs)
        continue
      }
      return { ok: false, reason: lastReason }
    }

    try {
      return { ok: true, json: JSON.parse(text) }
    } catch {
      lastReason = `${tag}_invalid_json`
      if (attempt < YAHOO_MAX_ATTEMPTS) {
        if (opts.retryDelayMs > 0) await opts.sleep(opts.retryDelayMs)
        continue
      }
      return { ok: false, reason: lastReason }
    }
  }

  return { ok: false, reason: lastReason }
}

export async function writeCreditHyOasFromFredApi(
  env: { KV?: CreditKvWriter | null },
  fredData: { value: number; prevValue: number; observedAt: string },
  todayTw: string,
  nowMs: number,
): Promise<{ status: 'ok'; record: CreditHyOasRecord } | { status: 'failed'; reason: string }> {
  const change = round4(fredData.value - fredData.prevValue)
  const record: CreditHyOasRecord = {
    schema_version: CREDIT_HY_OAS_SCHEMA_VERSION,
    series: CREDIT_HY_OAS_SERIES,
    value: fredData.value,
    prev_value: fredData.prevValue,
    change,
    observation_date: fredData.observedAt,
    source: CREDIT_HY_OAS_SOURCE_FRED_API,
    fetched_at: new Date(nowMs).toISOString(),
  }

  if (!isValidCreditHyOasRecord(record) || !isWithinFreshnessWindow(record.observation_date, todayTw, CREDIT_FRESHNESS_DAYS)) {
    return { status: 'failed', reason: 'fred_invalid_record' }
  }
  if (!env?.KV) return { status: 'failed', reason: 'fred_kv_binding_missing' }
  try {
    await env.KV.put(CREDIT_HY_OAS_KV_KEY, JSON.stringify(record), { expirationTtl: CREDIT_KV_TTL_SECONDS })
  } catch {
    return { status: 'failed', reason: 'fred_kv_put_error' }
  }
  return { status: 'ok', record }
}

export async function refreshHygIeiProxy(
  env: { KV?: CreditKvWriter | null },
  deps?: CreditRefreshDeps,
): Promise<CreditProxyRefreshResult> {
  const fetchFn = deps?.fetch ?? fetch
  const nowFn = deps?.now ?? Date.now
  const sleepFn = deps?.sleep ?? defaultSleep
  const timeoutMs = deps?.timeoutMs ?? CREDIT_FETCH_TIMEOUT_MS
  const retryDelayMs = deps?.retryDelayMs ?? YAHOO_DEFAULT_RETRY_DELAY_MS
  const fetchOpts = { timeoutMs, retryDelayMs, now: nowFn, sleep: sleepFn }

  const [hygRes, ieiRes] = await Promise.all([
    fetchYahooJsonWithRetry(fetchFn, YAHOO_HYG_URL, 'yahoo_hyg', fetchOpts),
    fetchYahooJsonWithRetry(fetchFn, YAHOO_IEI_URL, 'yahoo_iei', fetchOpts),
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
    fetched_at: new Date(nowFn()).toISOString(),
  }

  if (!env?.KV) return { status: 'failed', reason: 'proxy_kv_binding_missing' }
  try {
    await env.KV.put(CREDIT_PROXY_KV_KEY, JSON.stringify(record), { expirationTtl: CREDIT_KV_TTL_SECONDS })
  } catch {
    return { status: 'failed', reason: 'proxy_kv_put_error' }
  }

  return { status: 'ok', record }
}

// ─── Discord Alerts & Failure Streak Tracking ────────────────────────────────

export async function postCreditDiscordAlert(
  webhookUrl: string | undefined,
  message: string,
  deps?: { fetch?: typeof fetch; timeoutMs?: number },
): Promise<boolean> {
  if (!webhookUrl) return false
  const fetchFn = deps?.fetch ?? fetch
  const timeoutMs = deps?.timeoutMs ?? DISCORD_ALERT_TIMEOUT_MS
  try {
    const res = await fetchFn(webhookUrl, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ content: message.slice(0, 1900) }),
      signal: AbortSignal.timeout(timeoutMs),
    })
    if (!res.ok) {
      console.warn(`[credit-alert] discord HTTP ${res.status}`)
      return false
    }
    return true
  } catch (error) {
    console.warn(`[credit-alert] discord failed: ${isTimeoutError(error) ? 'timeout' : 'fetch_error'}`)
    return false
  }
}

async function deliverDiscord(
  env: CreditHomepageEnv,
  rawMessage: string,
  deps?: CreditRefreshDeps,
): Promise<boolean> {
  const safeMessage = scrubCreditLogText(rawMessage, env.FRED_API_KEY)
  if (deps?.sendDiscord) {
    try {
      return await deps.sendDiscord(safeMessage)
    } catch {
      return false
    }
  }
  return postCreditDiscordAlert(env.DISCORD_WEBHOOK_URL, safeMessage, { fetch: deps?.fetch })
}

export async function maybeSendFredApiFailureAlert(
  env: CreditHomepageEnv,
  params: {
    todayTw: string
    fredReason: string
    attempts: number
    proxySucceeded: boolean
    proxyReason?: string | null
  },
  deps?: CreditRefreshDeps,
): Promise<CreditAlertStatus> {
  const kv = env.KV
  const dedupKey = `${CREDIT_FRED_ALERT_DEDUP_PREFIX}${params.todayTw}`
  if (kv) {
    try {
      const existing = await kv.get(dedupKey)
      if (existing) return 'deduped'
    } catch {
      // Unknown dedup state: do not send, so a KV outage cannot page on every run.
      console.warn('[credit-alert] dedup marker read failed; FRED alert not sent')
      return 'send_failed'
    }
  }

  const safeFredReason = sanitizeCreditFreeReasonCode(params.fredReason)
  const safeProxyStatus = params.proxySucceeded
    ? '成功'
    : `失敗（${sanitizeCreditFreeReasonCode(params.proxyReason ?? 'proxy_unknown_error')}）`
  const message = `[credit-risk] ${params.todayTw} FRED 正式 API 失敗（原因：${safeFredReason}，嘗試 ${params.attempts} 次），今天盤前的利差是空的。首頁備援（Yahoo HYG/IEI）：${safeProxyStatus}。`

  const delivered = await deliverDiscord(env, message, deps)
  if (!delivered) return 'send_failed'

  if (kv) {
    const nowIso = new Date((deps?.now ?? Date.now)()).toISOString()
    try {
      await kv.put(
        dedupKey,
        JSON.stringify({ date: params.todayTw, reason: safeFredReason, sent_at: nowIso }),
        { expirationTtl: CREDIT_ALERT_DEDUP_TTL_SECONDS },
      )
    } catch {
      console.warn('[credit-alert] dedup marker write failed')
    }
  }
  return 'sent'
}

interface YahooFailureStreakState {
  failed_dates: string[]
  alerted: boolean
  last_alerted_date?: string | null
}

function parseYahooStreakState(raw: string | null): YahooFailureStreakState {
  if (!raw) return { failed_dates: [], alerted: false }
  try {
    const parsed = JSON.parse(raw) as Record<string, unknown>
    const dates = Array.isArray(parsed?.failed_dates)
      ? parsed.failed_dates.filter((d): d is string => typeof d === 'string' && parseIsoUtcMs(d) != null)
      : []
    const uniqueSorted = [...new Set(dates)].sort().slice(-30)
    return {
      failed_dates: uniqueSorted,
      alerted: Boolean(parsed?.alerted),
      last_alerted_date: typeof parsed?.last_alerted_date === 'string' ? parsed.last_alerted_date : null,
    }
  } catch {
    return { failed_dates: [], alerted: false }
  }
}

export async function recordYahooProxyOutcomeAndMaybeAlert(
  env: CreditHomepageEnv,
  params: {
    todayTw: string
    proxy: CreditProxyRefreshResult
  },
  deps?: CreditRefreshDeps,
): Promise<{ consecutiveDays: number; alertStatus: CreditAlertStatus }> {
  const kv = env.KV
  let state: YahooFailureStreakState = { failed_dates: [], alerted: false }
  if (kv) {
    try {
      state = parseYahooStreakState(await kv.get(CREDIT_YAHOO_STREAK_KV_KEY))
    } catch {
      console.warn('[credit-proxy] streak state read failed')
    }
  }

  if (params.proxy.status === 'ok') {
    if (kv && (state.failed_dates.length > 0 || state.alerted)) {
      try {
        await kv.put(
          CREDIT_YAHOO_STREAK_KV_KEY,
          JSON.stringify({ failed_dates: [], alerted: false, last_alerted_date: null }),
          { expirationTtl: CREDIT_YAHOO_STREAK_TTL_SECONDS },
        )
      } catch {
        console.warn('[credit-proxy] streak reset write failed')
      }
    }
    return { consecutiveDays: 0, alertStatus: 'none' }
  }

  const safeReason = sanitizeCreditFreeReasonCode(params.proxy.reason)
  console.warn(`[credit-proxy] Yahoo HYG/IEI failed (${params.todayTw}): ${safeReason}`)

  const failedDates = state.failed_dates.includes(params.todayTw)
    ? state.failed_dates
    : [...state.failed_dates, params.todayTw].sort().slice(-30)
  const consecutiveDays = failedDates.length

  const nextState: YahooFailureStreakState = {
    failed_dates: failedDates,
    alerted: state.alerted,
    last_alerted_date: state.last_alerted_date ?? null,
  }

  if (kv) {
    try {
      await kv.put(CREDIT_YAHOO_STREAK_KV_KEY, JSON.stringify(nextState), { expirationTtl: CREDIT_YAHOO_STREAK_TTL_SECONDS })
    } catch {
      console.warn('[credit-proxy] streak write failed')
    }
  }

  if (consecutiveDays < CREDIT_YAHOO_ALERT_CONSECUTIVE_DAYS) {
    return { consecutiveDays, alertStatus: 'logged_only' }
  }
  if (nextState.alerted) {
    return { consecutiveDays, alertStatus: 'deduped' }
  }

  const recentDates = failedDates.slice(-CREDIT_YAHOO_ALERT_CONSECUTIVE_DAYS).join('、')
  const message = `[credit-proxy] Yahoo HYG/IEI 首頁備援連續 ${consecutiveDays} 個交易日失敗（${recentDates}，原因：${safeReason}），不影響盤前 hy_spread。`
  const delivered = await deliverDiscord(env, message, deps)
  if (!delivered) {
    return { consecutiveDays, alertStatus: 'send_failed' }
  }

  if (kv) {
    try {
      await kv.put(
        CREDIT_YAHOO_STREAK_KV_KEY,
        JSON.stringify({ failed_dates: failedDates, alerted: true, last_alerted_date: params.todayTw }),
        { expirationTtl: CREDIT_YAHOO_STREAK_TTL_SECONDS },
      )
    } catch {
      console.warn('[credit-proxy] streak alert marker write failed')
    }
  }
  return { consecutiveDays, alertStatus: 'sent' }
}

export async function finalizeCreditSpreadHomepage(
  env: CreditHomepageEnv,
  params: {
    todayTw: string
    fred: CreditFredApiInput
    proxy: CreditProxyRefreshResult
  },
  deps?: CreditRefreshDeps,
): Promise<CreditSpreadRefreshResult> {
  const nowMs = (deps?.now ?? Date.now)()
  const reasons: string[] = []

  let oasStatus: 'ok' | 'failed' = 'failed'
  let oasRecord: CreditHyOasRecord | undefined
  let fredAlert: CreditAlertStatus = 'none'

  if (params.fred.source === 'fred_api' && params.fred.data) {
    // Cached replay (attempts === 0): preserve today's existing morning KV record without rewriting fetched_at.
    const existingSameDay = params.fred.attempts === 0 ? await readCreditHyOas(env.KV) : null
    if (existingSameDay && twDateFromIsoTimestamp(existingSameDay.fetched_at) === params.todayTw) {
      oasStatus = 'ok'
      oasRecord = existingSameDay
    } else {
      const written = await writeCreditHyOasFromFredApi(env, params.fred.data, params.todayTw, nowMs)
      if (written.status === 'ok') {
        oasStatus = 'ok'
        oasRecord = written.record
      } else {
        reasons.push(written.reason)
      }
    }
  } else {
    // SA #3 (12/28): if 06:30 already succeeded today, a later retry failure must neither
    // overwrite morning's KV record nor emit a false FRED failure alert.
    const existingSameDay = await readCreditHyOas(env.KV)
    if (existingSameDay && twDateFromIsoTimestamp(existingSameDay.fetched_at) === params.todayTw) {
      oasStatus = 'ok'
      oasRecord = existingSameDay
      fredAlert = 'none'
    } else {
      const fredReason = sanitizeCreditFreeReasonCode(params.fred.reason ?? 'fred_fetch_error')
      reasons.push(fredReason)
      if (env.KV) {
        try {
          await env.KV.put(`${CREDIT_FRED_FAILED_PREFIX}${params.todayTw}`, fredReason, { expirationTtl: CREDIT_ALERT_DEDUP_TTL_SECONDS })
        } catch {
          console.warn('[credit-free] fred failed marker write failed')
        }
      }
      fredAlert = await maybeSendFredApiFailureAlert(
        env,
        {
          todayTw: params.todayTw,
          fredReason,
          attempts: params.fred.attempts,
          proxySucceeded: params.proxy.status === 'ok',
          proxyReason: params.proxy.status === 'failed' ? params.proxy.reason : null,
        },
        deps,
      )
    }
  }

  if (params.proxy.status === 'failed') {
    reasons.push(sanitizeCreditFreeReasonCode(params.proxy.reason))
  }
  const yahooOutcome = await recordYahooProxyOutcomeAndMaybeAlert(
    env,
    { todayTw: params.todayTw, proxy: params.proxy },
    deps,
  )

  return {
    oas: oasStatus,
    proxy: params.proxy.status,
    oasRecord,
    proxyRecord: params.proxy.status === 'ok' ? params.proxy.record : undefined,
    reasons,
    fredAlert,
    yahooAlert: yahooOutcome.alertStatus,
    yahooConsecutiveFailedDays: yahooOutcome.consecutiveDays,
  }
}

// ─── KV Readers & Homepage Resolution ────────────────────────────────────────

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

/**
 * Latest TW trading day whose 06:30 TW credit update is already due at `nowMs`.
 *
 * Uses cache-only `recordedClosure` (weekend, `holiday:YYYY-MM-DD`, ad-hoc closure, cached TWSE schedule)
 * so homepage reads never trigger external TWSE network fetches.
 * - On a TW trading day at/after 06:30 TW -> returns today (TW date).
 * - Before 06:30 TW on a trading day, or on a weekend / TWSE holiday -> walks backward to the most recent TW trading day.
 * - Returns null if KV lookup fails or no trading day is found within 14 calendar days.
 */
export async function resolveLatestDueCreditTradingDate(
  kv: KVNamespace | null | undefined,
  nowMs: number = Date.now(),
): Promise<string | null> {
  if (!kv || !Number.isFinite(nowMs)) return null
  const tw = new Date(nowMs + 8 * 3600_000)
  const todayTw = tw.toISOString().slice(0, 10)
  const twMinutes = tw.getUTCHours() * 60 + tw.getUTCMinutes()
  let candidate = twMinutes >= CREDIT_DAILY_UPDATE_DUE_TW_MINUTES
    ? todayTw
    : shiftIsoDate(todayTw, -1)
  for (let i = 0; i < CREDIT_TRADING_DATE_LOOKBACK_DAYS; i++) {
    try {
      const closed = await recordedClosure(kv, candidate)
      if (!closed) return candidate
    } catch {
      return null
    }
    candidate = shiftIsoDate(candidate, -1)
  }
  return null
}

export function resolveCreditStress(
  oasRecord: CreditHyOasRecord | null | undefined,
  d1Signal: CreditD1HySignal | null | undefined,
  proxyRecord: CreditProxyRecord | null | undefined,
  today: string,
  options?: ResolveCreditStressOptions,
): ResolvedCreditStress {
  const latestSessionDate = typeof options?.latestSessionDate === 'string' && parseIsoUtcMs(options.latestSessionDate) != null
    ? options.latestSessionDate
    : null
  const fredFailedToday = Boolean(options?.fredFailedToday)

  const apiFresh = isValidCreditHyOasRecord(oasRecord)
    && isWithinFreshnessWindow(oasRecord.observation_date, today, CREDIT_FRESHNESS_DAYS)
  const oasFetchedTwDate = apiFresh ? twDateFromIsoTimestamp(oasRecord.fetched_at) : null
  const oasUpdatedToday = oasFetchedTwDate === today
  const oasStale = apiFresh && !oasUpdatedToday && (
    fredFailedToday
    || (latestSessionDate != null && (oasFetchedTwDate == null || oasFetchedTwDate < latestSessionDate))
  )

  const d1Spread = d1Signal?.hySpread
  const d1Valid = typeof d1Spread === 'number' && Number.isFinite(d1Spread)
  const d1Date = typeof d1Signal?.date === 'string' && parseIsoUtcMs(d1Signal.date) != null ? d1Signal.date : null
  const d1Change = typeof d1Signal?.hySpreadChange === 'number' && Number.isFinite(d1Signal.hySpreadChange)
    ? d1Signal.hySpreadChange
    : null
  const d1Source = typeof d1Signal?.source === 'string' && d1Signal.source.trim().length > 0
    ? d1Signal.source
    : 'd1_hy_spread'
  const d1UpdatedToday = d1Date === today
  const d1Stale = d1Valid && !d1UpdatedToday && (
    fredFailedToday
    || (latestSessionDate != null && (d1Date == null || d1Date < latestSessionDate))
  )

  // 1. Fresh official FRED API KV (updated for current session)
  if (apiFresh && !oasStale) {
    return {
      mode: 'oas',
      hySpread: oasRecord.value,
      hySpreadChange: oasRecord.change,
      proxy20dPct: null,
      proxy5dPct: null,
      source: oasRecord.source,
      sourceDate: oasRecord.observation_date,
      isStalePriorOfficial: false,
    }
  }

  // 2. Fresh D1 official HY OAS (updated for current session)
  if (d1Valid && !d1Stale) {
    return {
      mode: 'oas',
      hySpread: d1Spread,
      hySpreadChange: d1Change,
      proxy20dPct: null,
      proxy5dPct: null,
      source: d1Source,
      sourceDate: d1Date,
      isStalePriorOfficial: false,
    }
  }

  // 3. Prior official FRED API KV within 7d (display-only with explicit stale notice, never scored)
  if (apiFresh) {
    return {
      mode: 'oas',
      hySpread: oasRecord.value,
      hySpreadChange: oasRecord.change,
      proxy20dPct: null,
      proxy5dPct: null,
      source: oasRecord.source,
      sourceDate: oasRecord.observation_date,
      isStalePriorOfficial: true,
    }
  }

  // 4. Prior official D1 HY OAS within lookback (display-only with explicit stale notice, never scored)
  if (d1Valid) {
    return {
      mode: 'oas',
      hySpread: d1Spread,
      hySpreadChange: d1Change,
      proxy20dPct: null,
      proxy5dPct: null,
      source: d1Source,
      sourceDate: d1Date,
      isStalePriorOfficial: true,
    }
  }

  // 5. Yahoo HYG/IEI proxy fallback (display-only, never enters hySpread or scores)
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
      isStalePriorOfficial: false,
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
    isStalePriorOfficial: false,
  }
}
