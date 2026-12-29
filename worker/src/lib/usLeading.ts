import { paperExecutionFetch, paperExecutionNow, paperExecutionDate } from './paperExecutionScope'
import { databaseForDataDomain } from './dataDomainRegistry'
/**
 * usLeading.ts — 美股先行指標
 *
 * 每日 06:30 TW (22:30 UTC) 抓取美股前夜收盤，寫入 D1 + KV。
 * 標的：SOX, TSM(TSMC ADR), ^GSPC, DXY, HY OAS, VIX
 * 數據源：Yahoo Finance（免費）+ FRED API（HY spread，免費）
 */

import type { Bindings } from '../types'
import { runPremarketEvidenceStage } from './premarketEvidenceStage'

export type HySpreadSource = 'fred_csv' | 'fred_api' | 'none'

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

// ─── FRED（HY OAS 信用利差：免金鑰 CSV 為主，FRED API 備援）─────────────────

const FRED_HY_SERIES = 'BAMLH0A0HYM2'
const FRED_CSV_BASE_URL = 'https://fred.stlouisfed.org/graph/fredgraph.csv'
const FRED_CSV_LOOKBACK_DAYS = 30
const HY_OAS_MIN_VALUE = 0.5
const HY_OAS_MAX_VALUE = 25
const HY_OAS_MAX_ABS_CHANGE = 3
const ISO_DATE_RE = /^\d{4}-\d{2}-\d{2}$/

function parseIsoUtcMs(isoDate: string): number | null {
  if (!ISO_DATE_RE.test(isoDate)) return null
  const [y, m, d] = isoDate.split('-').map(Number)
  const ms = Date.UTC(y, m - 1, d)
  const check = new Date(ms)
  if (check.getUTCFullYear() !== y || check.getUTCMonth() !== m - 1 || check.getUTCDate() !== d) return null
  return ms
}

export function parseFredHyOasCsvForUSLeading(rawBody: string): { value: number; prevValue: number; observedAt: string } | null {
  const cleaned = rawBody.replace(/^\uFEFF/, '').trimStart()
  if (!cleaned || cleaned.startsWith('<')) return null
  const lines = cleaned.split(/\r?\n/).map(line => line.trim()).filter(line => line.length > 0)
  if (lines.length < 2) return null
  const headerCols = lines[0].split(',').map(col => col.trim())
  if (
    headerCols.length < 2
    || (headerCols[0] !== 'observation_date' && headerCols[0] !== 'DATE')
    || headerCols[1] !== FRED_HY_SERIES
  ) {
    return null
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
  if (valid.length < 2) return null
  const prev = valid[valid.length - 2]
  const curr = valid[valid.length - 1]
  if (
    curr.value < HY_OAS_MIN_VALUE || curr.value > HY_OAS_MAX_VALUE
    || prev.value < HY_OAS_MIN_VALUE || prev.value > HY_OAS_MAX_VALUE
  ) {
    return null
  }
  const change = Math.round((curr.value - prev.value) * 10_000) / 10_000
  if (Math.abs(change) > HY_OAS_MAX_ABS_CHANGE) return null
  return { value: curr.value, prevValue: prev.value, observedAt: curr.date }
}

export async function fetchHYSpreadKeyless(): Promise<{ value: number; prevValue: number; observedAt: string } | null> {
  try {
    const cosd = new Date(paperExecutionNow() - FRED_CSV_LOOKBACK_DAYS * 86_400_000).toISOString().slice(0, 10)
    // Claude C1: default paperExecutionFetch only, no spoofed User-Agent / Cookie / retry.
    const res = await paperExecutionFetch(
      `${FRED_CSV_BASE_URL}?id=${FRED_HY_SERIES}&cosd=${cosd}`,
      { signal: AbortSignal.timeout(10000) },
    )
    if (!res.ok) return null
    const contentType = (res.headers.get('content-type') ?? '').toLowerCase()
    if (contentType.includes('text/html')) return null
    const body = await res.text()
    return parseFredHyOasCsvForUSLeading(body)
  } catch { return null }
}

async function fetchHYSpread(apiKey: string): Promise<{ value: number; prevValue: number; observedAt: string } | null> {
  try {
    // BAMLH0A0HYM2 = ICE BofA US High Yield OAS
    const res = await paperExecutionFetch(
      `https://api.stlouisfed.org/fred/series/observations?series_id=BAMLH0A0HYM2&sort_order=desc&limit=5&file_type=json&api_key=${apiKey}`,
      { signal: AbortSignal.timeout(10000) },
    )
    if (!res.ok) return null
    const json = await res.json() as any
    const obs = (json?.observations ?? []).filter((o: any) => o.value !== '.')
    if (obs.length < 2) return null
    return { value: parseFloat(obs[0].value), prevValue: parseFloat(obs[1].value), observedAt: obs[0].date }
  } catch { return null }
}

export async function fetchHYSpreadWithFallback(
  apiKey?: string,
): Promise<{ data: { value: number; prevValue: number; observedAt: string } | null; source: HySpreadSource }> {
  const keyless = await fetchHYSpreadKeyless()
  if (keyless) return { data: keyless, source: 'fred_csv' }
  if (apiKey) {
    const api = await fetchHYSpread(apiKey)
    if (api) return { data: api, source: 'fred_api' }
  }
  return { data: null, source: 'none' }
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

export async function fetchAndStoreUSLeading(env: Bindings): Promise<USSignal | null> {
  const date = new Date(paperExecutionNow() + 8 * 3600_000).toISOString().slice(0, 10)
  return runPremarketEvidenceStage(env, date, 'us-leading', async () => {
    const cached = await env.KV.get(`us:leading:${date}`, 'json')
    return isReadyUSSignal(cached, date) ? cached : null
  }, assertOwner => produceUSLeading(env, assertOwner))
}

async function produceUSLeading(env: Bindings, assertOwner: () => Promise<void>): Promise<USSignal> {
  const today = new Date(paperExecutionNow() + 8 * 3600_000).toISOString().slice(0, 10) // TW date
  console.log(`[USLeading] Fetching US market signals for ${today}...`)

  // 平行抓 6 支標的
  const [sox, tsm, gspc, dxy, vix, soxMa5, hyResult] = await Promise.all([
    fetchYahooQuote('%5ESOX'),     // ^SOX 費半
    fetchYahooQuote('TSM'),        // TSMC ADR
    fetchYahooQuote('%5EGSPC'),    // S&P 500
    fetchYahooQuote('DX-Y.NYB'),   // DXY 美元指數
    fetchYahooQuote('%5EVIX'),     // VIX
    fetchYahooMA5('%5ESOX'),       // SOX 5日均線
    fetchHYSpreadWithFallback(env.FRED_API_KEY),  // HY OAS (keyless CSV primary, FRED API fallback)
  ])
  const hy = hyResult.data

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
    hy_source: hyResult.source,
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
        hy_spread=excluded.hy_spread, hy_spread_chg=excluded.hy_spread_chg,
        vix_close=excluded.vix_close, sentiment=excluded.sentiment, created_at=CURRENT_TIMESTAMP,
        us_session_date=excluded.us_session_date, available_at=excluded.available_at, source_times=excluded.source_times
    `).bind(today, signal.sox_close, signal.sox_return, signal.sox_ma5,
            signal.tsm_close, signal.tsm_return, signal.tsm_premium,
            signal.gspc_close, signal.gspc_return,
            signal.dxy_close, signal.dxy_return,
            signal.hy_spread, signal.hy_spread_chg,
            signal.vix_close, signal.sentiment,
            signal.us_session_date ?? null, signal.available_at ?? null, JSON.stringify(signal.source_times ?? {})).run()
  } catch (e) { console.warn(`[USLeading] D1 write failed:`, e) }

  await assertOwner()
  // 存 KV（供 Screener/Debate 快速讀取）
  await env.KV.put(`us:leading:${today}`, JSON.stringify(signal), { expirationTtl: 86400 })

  const summary = [
    sox ? `SOX ${soxReturn! >= 0 ? '+' : ''}${((soxReturn ?? 0) * 100).toFixed(1)}%` : null,
    gspc ? `S&P ${gspcReturn! >= 0 ? '+' : ''}${((gspcReturn ?? 0) * 100).toFixed(1)}%` : null,
    vix ? `VIX ${vix.close.toFixed(1)}` : null,
    hy ? `HY ${(hy.value * 100).toFixed(0)}bps (${hyResult.source})` : 'HY none',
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
  hy_spread = EXCLUDED.hy_spread,
  hy_spread_chg = EXCLUDED.hy_spread_chg,
  vix_close = EXCLUDED.vix_close,
  sentiment = EXCLUDED.sentiment,
  created_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'),
  us_session_date = EXCLUDED.us_session_date,
  available_at = EXCLUDED.available_at,
  source_times = EXCLUDED.source_times
`.trim()
