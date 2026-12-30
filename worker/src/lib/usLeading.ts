import { premarketOptionalSourcesLastChance } from './tradingConfig'
import { paperExecutionFetch, paperExecutionNow, paperExecutionDate } from './paperExecutionScope'
import { databaseForDataDomain } from './dataDomainRegistry'
/**
 * usLeading.ts — 美股先行指標
 *
 * 每日 06:30 TW (22:30 UTC) 抓取美股前夜收盤，寫入 D1 + KV。
 * 標的：SOX, TSM(TSMC ADR), ^GSPC, DXY, HY OAS, VIX
 * 數據源：Yahoo Finance（免費）+ 正式 FRED API（HY OAS）
 */

import type { Bindings } from '../types'
import { runPremarketEvidenceStage } from './premarketEvidenceStage'

export type HySpreadSource = 'fred_api' | 'none'

export interface FredHySpreadObservation {
  value: number
  prevValue: number
  observedAt: string
}

export interface FredHySpreadFetchResult {
  data: FredHySpreadObservation | null
  source: HySpreadSource
  reason: string | null
  attempts: number
}

export interface FredApiFetchDeps {
  sleep?: (ms: number) => Promise<void>
  now?: () => number
  attemptTimeoutMs?: number
  totalBudgetMs?: number
  backoffMs?: readonly number[]
}

export interface USLeadingRunOptions {
  fredDeps?: FredApiFetchDeps
  /** Called once per real fetch, before the quote-readiness check, so a missing US quote cannot hide the FRED outcome. */
  onFredResult?: (result: FredHySpreadFetchResult, twDate: string, nowMs: number) => void
}

interface USSignal {
  date: string
  fetched_at?: string
  source_times?: Record<string, string | null>
  // US trading date the quotes belong to (UTC date of the Yahoo ^GSPC bar). `date` is the TW
  // pre-open date; readers join history as of us_session_date < TW business date (US-DATE-ALIGN).
  us_session_date?: string | null
  available_at?: string
  sox_close: number | null; sox_return: number | null; sox_ma5: number | null
  tsm_close: number | null; tsm_return: number | null; tsm_premium: number | null
  gspc_close: number | null; gspc_return: number | null
  dxy_close: number | null; dxy_return: number | null
  hy_spread: number | null; hy_spread_chg: number | null
  hy_source?: HySpreadSource
  vix_close: number | null
  sentiment: 'bullish' | 'neutral' | 'bearish'
}

// ─── Yahoo Finance 抓取 ──────────────────────────────────────────────────────

async function fetchYahooQuote(symbol: string): Promise<{ close: number; prevClose: number; observedAt: string } | null> {
  try {
    const res = await paperExecutionFetch(
      `https://query1.finance.yahoo.com/v8/finance/chart/${symbol}?interval=1d&range=5d`,
      { headers: { 'User-Agent': 'Mozilla/5.0' }, signal: AbortSignal.timeout(10000) },
    )
    if (!res.ok) return null
    const json = await res.json() as any
    const closes: number[] = json?.chart?.result?.[0]?.indicators?.quote?.[0]?.close ?? []
    const timestamps: number[] = json?.chart?.result?.[0]?.timestamp ?? []
    const valid = closes.map((close, i) => ({ close, time: timestamps[i] })).filter(c => Number.isFinite(c.close) && c.close > 0 && Number.isFinite(c.time))
    if (valid.length < 2) return null
    return { close: valid[valid.length - 1].close, prevClose: valid[valid.length - 2].close, observedAt: new Date(valid[valid.length - 1].time * 1000).toISOString() }
  } catch { return null }
}

async function fetchYahooMA5(symbol: string): Promise<number | null> {
  try {
    const res = await paperExecutionFetch(
      `https://query1.finance.yahoo.com/v8/finance/chart/${symbol}?interval=1d&range=10d`,
      { headers: { 'User-Agent': 'Mozilla/5.0' }, signal: AbortSignal.timeout(10000) },
    )
    if (!res.ok) return null
    const json = await res.json() as any
    const closes: number[] = (json?.chart?.result?.[0]?.indicators?.quote?.[0]?.close ?? [])
      .filter((c: any) => c != null && c > 0)
    if (closes.length < 5) return null
    return closes.slice(-5).reduce((s: number, v: number) => s + v, 0) / 5
  } catch { return null }
}

// ─── 正式 FRED API（HY OAS 信用利差）─────────────────────────────────────────

const FRED_HY_SERIES = 'BAMLH0A0HYM2'
const FRED_API_BASE_URL = 'https://api.stlouisfed.org/fred/series/observations'
const HY_OAS_MIN_VALUE = 0.5
const HY_OAS_MAX_VALUE = 25
const HY_OAS_MAX_ABS_CHANGE = 3
const HY_OAS_MAX_AGE_DAYS = 7
const FRED_API_MAX_ATTEMPTS = 3
const FRED_API_DEFAULT_BACKOFF_MS: readonly number[] = [2_000, 5_000]
const FRED_API_DEFAULT_ATTEMPT_TIMEOUT_MS = 8_000
const FRED_API_DEFAULT_TOTAL_BUDGET_MS = 30_000
const FRED_NON_RETRYABLE_STATUSES = new Set([400, 401, 403])
const ISO_DATE_RE = /^\d{4}-\d{2}-\d{2}$/

let fredSleepOverrideForTest: ((ms: number) => Promise<void>) | null = null

/** Tests only: override default sleep used by fetchHYSpreadFromFredApi when no deps.sleep is passed. */
export function setFredApiSleepForTest(sleepFn: ((ms: number) => Promise<void>) | null = null): void {
  fredSleepOverrideForTest = sleepFn
}

function defaultSleep(ms: number): Promise<void> {
  if (fredSleepOverrideForTest) return fredSleepOverrideForTest(ms)
  return new Promise((resolve) => setTimeout(resolve, ms))
}

function isTimeoutError(error: unknown): boolean {
  if (!error || typeof error !== 'object') return false
  const name = 'name' in error ? String((error as { name?: unknown }).name ?? '') : ''
  if (name === 'TimeoutError' || name === 'AbortError') return true
  const message = 'message' in error ? String((error as { message?: unknown }).message ?? '') : ''
  return /\b(?:timed?\s*out|timeout|aborted)\b/i.test(message)
}

function parseIsoUtcMs(isoDate: string): number | null {
  if (typeof isoDate !== 'string' || !ISO_DATE_RE.test(isoDate)) return null
  const [y, m, d] = isoDate.split('-').map(Number)
  const ms = Date.UTC(y, m - 1, d)
  const check = new Date(ms)
  if (check.getUTCFullYear() !== y || check.getUTCMonth() !== m - 1 || check.getUTCDate() !== d) return null
  return ms
}

export type ParsedFredApiHyOas =
  | { ok: true; data: FredHySpreadObservation }
  | { ok: false; reason: string }

export function parseFredHyOasApiPayload(payload: unknown, todayIso: string): ParsedFredApiHyOas {
  const rawObs = (payload as { observations?: unknown } | null | undefined)?.observations
  if (!Array.isArray(rawObs)) return { ok: false, reason: 'fred_invalid_payload' }

  // Skip FRED '.' missing markers (weekends/holidays); keep malformed rows so they fail validation
  // rather than silently falling back to yesterday's observation.
  const nonDot = rawObs.filter((o) => {
    if (!o || typeof o !== 'object') return true
    const rawVal = (o as { value?: unknown }).value
    return !(typeof rawVal === 'string' && rawVal.trim() === '.')
  })
  if (nonDot.length < 2) return { ok: false, reason: 'fred_insufficient_rows' }

  const curr = nonDot[0] as { date?: unknown; value?: unknown } | null
  const prev = nonDot[1] as { date?: unknown; value?: unknown } | null
  if (!curr || typeof curr !== 'object' || !prev || typeof prev !== 'object') {
    return { ok: false, reason: 'fred_invalid_payload' }
  }

  const currDate = typeof curr.date === 'string' ? curr.date.trim() : ''
  const prevDate = typeof prev.date === 'string' ? prev.date.trim() : ''
  const currMs = parseIsoUtcMs(currDate)
  const prevMs = parseIsoUtcMs(prevDate)
  const todayMs = parseIsoUtcMs(todayIso)
  if (currMs == null || prevMs == null || todayMs == null || currMs <= prevMs) {
    return { ok: false, reason: 'fred_invalid_date' }
  }

  const ageDays = (todayMs - currMs) / 86_400_000
  if (ageDays < -1) return { ok: false, reason: 'fred_invalid_date' }
  if (ageDays > HY_OAS_MAX_AGE_DAYS) return { ok: false, reason: 'fred_stale_observation' }

  const currRaw = typeof curr.value === 'string' || typeof curr.value === 'number' ? String(curr.value).trim() : ''
  const prevRaw = typeof prev.value === 'string' || typeof prev.value === 'number' ? String(prev.value).trim() : ''
  if (!currRaw || !prevRaw) return { ok: false, reason: 'fred_value_out_of_range' }

  const currVal = Number(currRaw)
  const prevVal = Number(prevRaw)
  if (
    !Number.isFinite(currVal) || !Number.isFinite(prevVal)
    || currVal < HY_OAS_MIN_VALUE || currVal > HY_OAS_MAX_VALUE
    || prevVal < HY_OAS_MIN_VALUE || prevVal > HY_OAS_MAX_VALUE
  ) {
    return { ok: false, reason: 'fred_value_out_of_range' }
  }

  const change = Math.round((currVal - prevVal) * 10_000) / 10_000
  if (Math.abs(change) > HY_OAS_MAX_ABS_CHANGE) {
    return { ok: false, reason: 'fred_change_out_of_range' }
  }

  return {
    ok: true,
    data: { value: currVal, prevValue: prevVal, observedAt: currDate },
  }
}

export async function fetchHYSpreadFromFredApi(
  apiKey?: string,
  deps?: FredApiFetchDeps,
): Promise<FredHySpreadFetchResult> {
  const trimmedKey = typeof apiKey === 'string' ? apiKey.trim() : ''
  if (!trimmedKey) {
    console.warn('[USLeading] FRED API skipped: fred_api_key_missing')
    return { data: null, source: 'none', reason: 'fred_api_key_missing', attempts: 0 }
  }

  const nowFn = deps?.now ?? paperExecutionNow
  const sleepFn = deps?.sleep ?? defaultSleep
  const attemptTimeoutMs = deps?.attemptTimeoutMs ?? FRED_API_DEFAULT_ATTEMPT_TIMEOUT_MS
  const totalBudgetMs = deps?.totalBudgetMs ?? FRED_API_DEFAULT_TOTAL_BUDGET_MS
  const backoffMs = deps?.backoffMs ?? FRED_API_DEFAULT_BACKOFF_MS

  const startedAt = nowFn()
  const todayTw = new Date(startedAt + 8 * 3600_000).toISOString().slice(0, 10)
  const url = `${FRED_API_BASE_URL}?series_id=${FRED_HY_SERIES}&sort_order=desc&limit=10&file_type=json&api_key=${encodeURIComponent(trimmedKey)}`

  let attempts = 0
  let sleptMs = 0
  let lastReason = 'fred_fetch_error'

  for (let attempt = 1; attempt <= FRED_API_MAX_ATTEMPTS; attempt++) {
    const elapsed = Math.max(Math.max(0, nowFn() - startedAt), sleptMs)
    const remainingMs = totalBudgetMs - elapsed
    if (remainingMs <= 0) {
      if (attempts === 0) lastReason = 'fred_budget_exhausted'
      break
    }

    attempts = attempt
    const perAttemptTimeout = Math.min(attemptTimeoutMs, remainingMs)
    let nonRetryable = false

    try {
      const res = await paperExecutionFetch(url, { signal: AbortSignal.timeout(perAttemptTimeout) })
      if (!res.ok) {
        lastReason = `fred_http_${res.status}`
        if (FRED_NON_RETRYABLE_STATUSES.has(res.status)) {
          nonRetryable = true
        }
      } else {
        const contentType = (res.headers.get('content-type') ?? '').toLowerCase()
        if (contentType.includes('text/html')) {
          lastReason = 'fred_content_type_html'
        } else {
          let bodyText = ''
          let readOk = false
          try {
            bodyText = await res.text()
            readOk = true
          } catch (readErr) {
            lastReason = isTimeoutError(readErr) ? 'fred_timeout' : 'fred_read_error'
          }
          if (readOk) {
            if (!bodyText.trim()) {
              lastReason = 'fred_empty_body'
            } else if (bodyText.replace(/^\uFEFF/, '').trimStart().startsWith('<')) {
              lastReason = 'fred_body_html'
            } else {
              let json: unknown
              let jsonOk = false
              try {
                json = JSON.parse(bodyText)
                jsonOk = true
              } catch {
                lastReason = 'fred_invalid_json'
              }
              if (jsonOk) {
                const parsed = parseFredHyOasApiPayload(json, todayTw)
                if ('data' in parsed) {
                  return { data: parsed.data, source: 'fred_api', reason: null, attempts }
                }
                lastReason = parsed.reason
              }
            }
          }
        }
      }
    } catch (error) {
      // Never log raw error or URL (URL carries api_key in query string).
      lastReason = isTimeoutError(error) ? 'fred_timeout' : 'fred_fetch_error'
    }

    if (nonRetryable || attempt >= FRED_API_MAX_ATTEMPTS) break

    const delayMs = backoffMs[attempt - 1] ?? 0
    const elapsedAfter = Math.max(Math.max(0, nowFn() - startedAt), sleptMs)
    if (totalBudgetMs - elapsedAfter <= delayMs) break

    if (delayMs > 0) {
      await sleepFn(delayMs)
      sleptMs += delayMs
    }
  }

  console.warn(`[USLeading] FRED API failed after ${attempts} attempt(s): ${lastReason}`)
  return { data: null, source: 'none', reason: lastReason, attempts }
}

// ─── Main: 蒐集 + 存儲 ──────────────────────────────────────────────────────

/** US trading date of a Yahoo daily bar: its timestamp falls inside the US session day in UTC. */
export function usSessionDate(observedAt: string | null | undefined): string | null {
  const timestamp = Date.parse(observedAt ?? '')
  return Number.isFinite(timestamp) ? new Date(timestamp).toISOString().slice(0, 10) : null
}

export function isReadyUSSignal(signal: any, date: string, now = paperExecutionNow()): signal is USSignal {
  return Boolean(signal && signal.date === date && Number.isFinite(signal.gspc_close) && Number.isFinite(signal.sox_close) &&
    Number.isFinite(signal.vix_close) && ['sox', 'gspc', 'vix'].every(key => {
      const timestamp = Date.parse(signal.source_times?.[key] ?? '')
      return Number.isFinite(timestamp) && timestamp <= now && now - timestamp <= 96 * 3600_000
    }))
}

function twDateFromIso(iso: unknown): string | null {
  if (typeof iso !== 'string' || !iso.trim()) return null
  const ms = Date.parse(iso)
  if (!Number.isFinite(ms)) return null
  return new Date(ms + 8 * 3600_000).toISOString().slice(0, 10)
}

/**
 * SA #3 (12/28): when 06:30 already succeeded on official FRED API (persisted into KV for today)
 * but a later same-day retry encounters a FRED failure, reuse morning's official value so the
 * failed retry never overwrites today's morning data. Strictly requires fetched_at TW date === today
 * (never carries forward yesterday's observation).
 */
async function readSameDayOfficialFredFromKv(
  kv: Bindings['KV'] | undefined,
  today: string,
): Promise<FredHySpreadObservation | null> {
  if (!kv) return null
  try {
    const raw = await kv.get('market:credit:hy_oas:latest', 'json') as Record<string, unknown> | null
    if (!raw || typeof raw !== 'object') return null
    if (raw.source !== 'fred:api') return null
    if (twDateFromIso(raw.fetched_at) !== today) return null
    const value = typeof raw.value === 'number' ? raw.value : NaN
    const prevValue = typeof raw.prev_value === 'number' ? raw.prev_value : NaN
    const observedAt = typeof raw.observation_date === 'string' ? raw.observation_date : ''
    const obsMs = parseIsoUtcMs(observedAt)
    const todayMs = parseIsoUtcMs(today)
    if (
      !Number.isFinite(value) || !Number.isFinite(prevValue)
      || value < HY_OAS_MIN_VALUE || value > HY_OAS_MAX_VALUE
      || prevValue < HY_OAS_MIN_VALUE || prevValue > HY_OAS_MAX_VALUE
      || Math.abs(Math.round((value - prevValue) * 10_000) / 10_000) > HY_OAS_MAX_ABS_CHANGE
      || obsMs == null || todayMs == null
    ) {
      return null
    }
    const ageDays = (todayMs - obsMs) / 86_400_000
    if (ageDays < -1 || ageDays > HY_OAS_MAX_AGE_DAYS) return null
    return { value, prevValue, observedAt }
  } catch {
    return null
  }
}

export async function fetchAndStoreUSLeading(env: Bindings, options?: USLeadingRunOptions): Promise<USSignal | null> {
  const date = new Date(paperExecutionNow() + 8 * 3600_000).toISOString().slice(0, 10)
  return runPremarketEvidenceStage(env, date, 'us-leading', async () => {
    const cached = await env.KV.get(`us:leading:${date}`, 'json')
    return isReadyUSSignal(cached, date) ? cached : null
  }, assertOwner => produceUSLeading(env, assertOwner, options), await premarketOptionalSourcesLastChance(env.KV, date))
}

async function produceUSLeading(
  env: Bindings,
  assertOwner: () => Promise<void>,
  options?: USLeadingRunOptions,
): Promise<USSignal> {
  const today = new Date(paperExecutionNow() + 8 * 3600_000).toISOString().slice(0, 10) // TW date
  console.log(`[USLeading] Fetching US market signals for ${today}...`)

  // 平行抓 6 支標的 + 正式 FRED API（與行情平行，不額外拖慢盤前）
  const [sox, tsm, gspc, dxy, vix, soxMa5, hyResult] = await Promise.all([
    fetchYahooQuote('%5ESOX'),     // ^SOX 費半
    fetchYahooQuote('TSM'),        // TSMC ADR
    fetchYahooQuote('%5EGSPC'),    // S&P 500
    fetchYahooQuote('DX-Y.NYB'),   // DXY 美元指數
    fetchYahooQuote('%5EVIX'),     // VIX
    fetchYahooMA5('%5ESOX'),       // SOX 5日均線
    fetchHYSpreadFromFredApi(env.FRED_API_KEY, options?.fredDeps),
  ])
  options?.onFredResult?.(hyResult, today, paperExecutionNow())
  const sameDayMorningHy = hyResult.data ? null : await readSameDayOfficialFredFromKv(env.KV, today)
  const hy = hyResult.data ?? sameDayMorningHy
  const effectiveHySource: HySpreadSource = hy ? 'fred_api' : hyResult.source

  const soxReturn = sox ? (sox.close - sox.prevClose) / sox.prevClose : null
  const tsmReturn = tsm ? (tsm.close - tsm.prevClose) / tsm.prevClose : null
  const gspcReturn = gspc ? (gspc.close - gspc.prevClose) / gspc.prevClose : null
  const dxyReturn = dxy ? (dxy.close - dxy.prevClose) / dxy.prevClose : null
  const hySpreadChg = hy ? hy.value - hy.prevValue : null

  // 綜合情緒判斷
  let sentiment: 'bullish' | 'neutral' | 'bearish' = 'neutral'
  const bullSignals = [
    soxReturn != null && soxReturn > 0.01,
    gspcReturn != null && gspcReturn > 0.005,
    vix?.close != null && vix.close < 20,
  ].filter(Boolean).length
  const bearSignals = [
    soxReturn != null && soxReturn < -0.02,
    gspcReturn != null && gspcReturn < -0.01,
    vix?.close != null && vix.close > 30,
    hy != null && hy.value > 5,  // HY spread > 500bps = stress
  ].filter(Boolean).length

  if (bullSignals >= 2) sentiment = 'bullish'
  else if (bearSignals >= 2) sentiment = 'bearish'

  const fetchedAt = paperExecutionDate().toISOString()
  const signal: USSignal = {
    date: today, fetched_at: fetchedAt,
    source_times: { sox: sox?.observedAt ?? null, tsm: tsm?.observedAt ?? null, gspc: gspc?.observedAt ?? null, dxy: dxy?.observedAt ?? null, vix: vix?.observedAt ?? null, hy: hy?.observedAt ?? null },
    us_session_date: usSessionDate(gspc?.observedAt), available_at: fetchedAt,
    sox_close: sox?.close ?? null, sox_return: soxReturn, sox_ma5: soxMa5,
    tsm_close: tsm?.close ?? null, tsm_return: tsmReturn, tsm_premium: null,  // 需台股開盤價對比
    gspc_close: gspc?.close ?? null, gspc_return: gspcReturn,
    dxy_close: dxy?.close ?? null, dxy_return: dxyReturn,
    hy_spread: hy?.value ?? null, hy_spread_chg: hySpreadChg,
    hy_source: effectiveHySource,
    vix_close: vix?.close ?? null,
    sentiment,
  }

  if (!isReadyUSSignal(signal, today)) throw new Error('premarket_wait:us-leading_missing_or_stale')
  await assertOwner()

  // 存 D1
  try {
    await databaseForDataDomain(env, 'market').prepare(`
      INSERT INTO us_market_signals (date, sox_close, sox_return, sox_ma5, tsm_close, tsm_return, tsm_premium,
        gspc_close, gspc_return, dxy_close, dxy_return, hy_spread, hy_spread_chg, vix_close, sentiment,
        us_session_date, available_at, source_times)
      VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
      ON CONFLICT(date) DO UPDATE SET
        sox_close=excluded.sox_close, sox_return=excluded.sox_return, sox_ma5=excluded.sox_ma5,
        tsm_close=excluded.tsm_close, tsm_return=excluded.tsm_return, tsm_premium=excluded.tsm_premium,
        gspc_close=excluded.gspc_close, gspc_return=excluded.gspc_return,
        dxy_close=excluded.dxy_close, dxy_return=excluded.dxy_return,
        hy_spread=COALESCE(excluded.hy_spread, us_market_signals.hy_spread), hy_spread_chg=COALESCE(excluded.hy_spread_chg, us_market_signals.hy_spread_chg),
        vix_close=excluded.vix_close, sentiment=excluded.sentiment, created_at=CURRENT_TIMESTAMP,
        us_session_date=excluded.us_session_date, available_at=excluded.available_at, source_times=excluded.source_times
    `).bind(today, signal.sox_close, signal.sox_return, signal.sox_ma5,
            signal.tsm_close, signal.tsm_return, signal.tsm_premium,
            signal.gspc_close, signal.gspc_return,
            signal.dxy_close, signal.dxy_return,
            signal.hy_spread, signal.hy_spread_chg,
            signal.vix_close, signal.sentiment,
            signal.us_session_date ?? null, signal.available_at ?? null, JSON.stringify(signal.source_times ?? {})).run()
  } catch (e) { console.warn('[USLeading] D1 write failed:', e instanceof Error ? e.name : typeof e) }

  await assertOwner()
  // 存 KV（供 Screener/Debate 快速讀取）
  await env.KV.put(`us:leading:${today}`, JSON.stringify(signal), { expirationTtl: 86400 })

  const summary = [
    sox ? `SOX ${soxReturn! >= 0 ? '+' : ''}${((soxReturn ?? 0) * 100).toFixed(1)}%` : null,
    gspc ? `S&P ${gspcReturn! >= 0 ? '+' : ''}${((gspcReturn ?? 0) * 100).toFixed(1)}%` : null,
    vix ? `VIX ${vix.close.toFixed(1)}` : null,
    hy ? `HY ${(hy.value * 100).toFixed(0)}bps (${effectiveHySource})` : 'HY none',
    `→ ${sentiment}`,
  ].filter(Boolean).join(' | ')
  console.log(`[USLeading] ${summary}`)

  return signal
}

// ── Card #955 Batch 955-ng (P2 market+core Phase 1): PG-native SQL (additive; D1 unchanged) ──

export const UPSERT_US_MARKET_SIGNALS_PG_SQL = `
INSERT INTO market.us_market_signals (
  date, sox_close, sox_return, sox_ma5, tsm_close, tsm_return, tsm_premium,
  gspc_close, gspc_return, dxy_close, dxy_return, hy_spread, hy_spread_chg,
  vix_close, sentiment, us_session_date, available_at, source_times
)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18)
ON CONFLICT (date) DO UPDATE SET
  sox_close = EXCLUDED.sox_close,
  sox_return = EXCLUDED.sox_return,
  sox_ma5 = EXCLUDED.sox_ma5,
  tsm_close = EXCLUDED.tsm_close,
  tsm_return = EXCLUDED.tsm_return,
  tsm_premium = EXCLUDED.tsm_premium,
  gspc_close = EXCLUDED.gspc_close,
  gspc_return = EXCLUDED.gspc_return,
  dxy_close = EXCLUDED.dxy_close,
  dxy_return = EXCLUDED.dxy_return,
  hy_spread = COALESCE(EXCLUDED.hy_spread, us_market_signals.hy_spread),
  hy_spread_chg = COALESCE(EXCLUDED.hy_spread_chg, us_market_signals.hy_spread_chg),
  vix_close = EXCLUDED.vix_close,
  sentiment = EXCLUDED.sentiment,
  created_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'),
  us_session_date = EXCLUDED.us_session_date,
  available_at = EXCLUDED.available_at,
  source_times = EXCLUDED.source_times
`.trim()
