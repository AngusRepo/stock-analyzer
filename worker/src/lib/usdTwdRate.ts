/**
 * usdTwdRate.ts — USD/TWD 每日匯率抓取與 KV 讀取（首頁顯示用）
 *
 * - KV single owner：只有本檔的 `refreshUsdTwdRate` 會寫入 `market:fx:usd_twd:latest`。
 * - 唯一讀者：`worker/src/routes/other.ts` 的 `loadMarketRiskPacket`（透過 `readUsdTwdRate` + `resolveUsdTwd`）。
 * - 為何不放進 `usLeading.ts`：`usLeading.ts` 是 native identity input（修改會從 reuse 變成 new-grant），
 *   且 `us:leading` 是盤前鏈的 fail-closed 輸入；首頁顯示用匯率必須與盤前鏈完全隔離。
 * - 為何 TTL 設 14 天（1,209,600 秒）：台灣國定假日 cron 會整個跳過，14 天足以跨過春節連假，
 *   且 Yahoo 抓取失敗時不覆蓋舊值，讓首頁保留上一筆有效匯率與資料日。
 * - 資料源（Wei 12/09 拍板）：只用 Yahoo `TWD=X`，不接臺銀牌告 CSV。
 */

export const USD_TWD_KV_KEY = 'market:fx:usd_twd:latest'
export const USD_TWD_SCHEMA_VERSION = 'usd-twd-rate-v1'
export const USD_TWD_SOURCE_YAHOO = 'yahoo:TWD=X'
export const USD_TWD_KV_TTL_SECONDS = 14 * 86400

const USD_TWD_YAHOO_URL = 'https://query1.finance.yahoo.com/v8/finance/chart/TWD%3DX?interval=1d&range=5d'
const USD_TWD_FETCH_TIMEOUT_MS = 10_000

// Display-only sanity bounds (not trading decision constants; used solely for homepage FX display).
const USD_TWD_MIN_RATE = 20
const USD_TWD_MAX_RATE = 50
const USD_TWD_MAX_ABS_CHANGE_PCT = 5

const FINLAB_WORLD_INDEX_SOURCE = 'canonical_regime_context_daily.world_index'
const ISO_DATE_RE = /^\d{4}-\d{2}-\d{2}$/

export interface UsdTwdRateRecord {
  schema_version: typeof USD_TWD_SCHEMA_VERSION
  rate: number
  prev_rate: number | null
  change_pct: number | null
  source: typeof USD_TWD_SOURCE_YAHOO
  observed_at: string
  source_date: string
  fetched_at: string
}

export interface UsdTwdRefreshResult {
  status: 'yahoo' | 'failed'
  record?: UsdTwdRateRecord
  reasons: string[]
}

export interface ResolvedUsdTwd {
  usdTwd: number | null
  usdTwdChangePct: number | null
  source: string | null
  sourceDate: string | null
  fxStatus: '穩定' | null
}

export interface UsdTwdKvWriter {
  put(key: string, value: string, options?: { expirationTtl?: number }): Promise<void>
}

export interface UsdTwdKvReader {
  get(key: string): Promise<string | null>
}

export interface UsdTwdRefreshDeps {
  fetch?: typeof fetch
  now?: () => number
}

function roundPct(current: number, previous: number): number {
  return Math.round(((current - previous) / previous) * 10_000) / 100
}

function toTwDateString(epochMs: number): string {
  return new Date(epochMs + 8 * 3600_000).toISOString().slice(0, 10)
}

function isRateInRange(value: unknown): value is number {
  return typeof value === 'number' && Number.isFinite(value) && value >= USD_TWD_MIN_RATE && value <= USD_TWD_MAX_RATE
}

function isValidUsdTwdRateRecord(value: unknown): value is UsdTwdRateRecord {
  if (!value || typeof value !== 'object') return false
  const rec = value as Record<string, unknown>
  if (rec.schema_version !== USD_TWD_SCHEMA_VERSION) return false
  if (!isRateInRange(rec.rate)) return false
  if (rec.prev_rate !== null && !isRateInRange(rec.prev_rate)) return false
  if (rec.change_pct !== null && (typeof rec.change_pct !== 'number' || !Number.isFinite(rec.change_pct))) return false
  if (rec.source !== USD_TWD_SOURCE_YAHOO) return false
  if (typeof rec.source_date !== 'string' || !ISO_DATE_RE.test(rec.source_date)) return false
  if (typeof rec.observed_at !== 'string' || rec.observed_at.trim().length === 0) return false
  if (typeof rec.fetched_at !== 'string' || rec.fetched_at.trim().length === 0) return false
  return true
}

export async function refreshUsdTwdRate(
  env: { KV?: UsdTwdKvWriter | null },
  deps?: UsdTwdRefreshDeps,
): Promise<UsdTwdRefreshResult> {
  const fetchFn = deps?.fetch ?? fetch
  const nowFn = deps?.now ?? Date.now
  const reasons: string[] = []

  let payload: any
  try {
    const res = await fetchFn(USD_TWD_YAHOO_URL, {
      headers: { 'User-Agent': 'Mozilla/5.0' },
      signal: AbortSignal.timeout(USD_TWD_FETCH_TIMEOUT_MS),
    })
    if (!res.ok) {
      reasons.push(`yahoo_http_${res.status}`)
      return { status: 'failed', reasons }
    }
    payload = await res.json()
  } catch (error) {
    const message = error instanceof Error ? error.message : String(error)
    reasons.push(`yahoo_fetch_error:${message}`)
    return { status: 'failed', reasons }
  }

  const result = payload?.chart?.result?.[0]
  const meta = result?.meta
  if (!result || !meta) {
    reasons.push('yahoo_missing_result')
    return { status: 'failed', reasons }
  }

  if (meta.symbol !== 'TWD=X') {
    reasons.push(`yahoo_symbol_mismatch:${String(meta.symbol ?? 'missing')}`)
    return { status: 'failed', reasons }
  }
  if (meta.currency !== 'TWD') {
    reasons.push(`yahoo_currency_mismatch:${String(meta.currency ?? 'missing')}`)
    return { status: 'failed', reasons }
  }

  const regularMarketTime = meta.regularMarketTime
  if (typeof regularMarketTime !== 'number' || !Number.isFinite(regularMarketTime) || regularMarketTime <= 0) {
    reasons.push('yahoo_invalid_regular_market_time')
    return { status: 'failed', reasons }
  }

  const rawCloses: unknown[] = Array.isArray(result?.indicators?.quote?.[0]?.close)
    ? result.indicators.quote[0].close
    : []
  const validCloses = rawCloses.filter((v): v is number => typeof v === 'number' && Number.isFinite(v) && v > 0)
  if (validCloses.length < 2) {
    reasons.push('yahoo_insufficient_closes')
    return { status: 'failed', reasons }
  }

  const rate = validCloses[validCloses.length - 1]
  const prevRate = validCloses[validCloses.length - 2]
  if (!isRateInRange(rate) || !isRateInRange(prevRate)) {
    reasons.push(`yahoo_rate_out_of_range:${rate}/${prevRate}`)
    return { status: 'failed', reasons }
  }

  const changePct = roundPct(rate, prevRate)
  if (Math.abs(changePct) > USD_TWD_MAX_ABS_CHANGE_PCT) {
    reasons.push(`yahoo_change_pct_out_of_range:${changePct}`)
    return { status: 'failed', reasons }
  }

  const observedMs = regularMarketTime * 1000
  const record: UsdTwdRateRecord = {
    schema_version: USD_TWD_SCHEMA_VERSION,
    rate,
    prev_rate: prevRate,
    change_pct: changePct,
    source: USD_TWD_SOURCE_YAHOO,
    observed_at: new Date(observedMs).toISOString(),
    source_date: toTwDateString(observedMs),
    fetched_at: new Date(nowFn()).toISOString(),
  }

  if (!env?.KV) {
    reasons.push('kv_binding_missing')
    return { status: 'failed', reasons }
  }

  try {
    await env.KV.put(USD_TWD_KV_KEY, JSON.stringify(record), { expirationTtl: USD_TWD_KV_TTL_SECONDS })
  } catch (error) {
    const message = error instanceof Error ? error.message : String(error)
    reasons.push(`kv_put_error:${message}`)
    return { status: 'failed', reasons }
  }

  return { status: 'yahoo', record, reasons: [] }
}

export async function readUsdTwdRate(kv: UsdTwdKvReader | null | undefined): Promise<UsdTwdRateRecord | null> {
  if (!kv) return null
  try {
    const raw = await kv.get(USD_TWD_KV_KEY)
    if (!raw) return null
    const parsed: unknown = JSON.parse(raw)
    return isValidUsdTwdRateRecord(parsed) ? parsed : null
  } catch {
    return null
  }
}

export function resolveUsdTwd(
  record: UsdTwdRateRecord | null | undefined,
  regimeContext: {
    usdTwd?: number | null
    usdTwdChangePct?: number | null
    factors?: Array<{ id?: string; source_date?: string | null }> | null
  } | null | undefined,
): ResolvedUsdTwd {
  if (isValidUsdTwdRateRecord(record)) {
    return {
      usdTwd: record.rate,
      usdTwdChangePct: record.change_pct,
      source: record.source,
      sourceDate: record.source_date,
      fxStatus: '穩定',
    }
  }

  const finlabRate = regimeContext?.usdTwd
  if (typeof finlabRate === 'number' && Number.isFinite(finlabRate)) {
    const finlabChange = regimeContext?.usdTwdChangePct
    const finlabFactor = Array.isArray(regimeContext?.factors)
      ? regimeContext.factors.find((item) => item?.id === 'usd_twd')
      : null
    return {
      usdTwd: finlabRate,
      usdTwdChangePct: typeof finlabChange === 'number' && Number.isFinite(finlabChange) ? finlabChange : null,
      source: FINLAB_WORLD_INDEX_SOURCE,
      sourceDate: typeof finlabFactor?.source_date === 'string' ? finlabFactor.source_date : null,
      fxStatus: '穩定',
    }
  }

  return {
    usdTwd: null,
    usdTwdChangePct: null,
    source: null,
    sourceDate: null,
    fxStatus: null,
  }
}
