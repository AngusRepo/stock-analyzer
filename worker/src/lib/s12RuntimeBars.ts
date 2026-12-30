import { paperExecutionFetch, paperExecutionNow } from './paperExecutionScope'
import type { Bindings } from '../types'
import { databaseForDataDomain } from './dataDomainRegistry'
import { writeEvidenceArtifact } from './artifactLifecycle'
import { sha256Text } from './datasetSnapshots'
import { floorRollingBarIntervalMs, type IntradayRollingBar } from './intradayTechnicalSnapshot'
import type { OhlcvRow } from './ohlcvTradePlanLevels'
import { paperDomainDatabase } from './paperDomainDatabase'
import { loadCoreStockIdentitiesBySymbols } from './stockIdentityMarketBridge'

interface IntradaySnapshotSample {
  startMs: number
  close: number
  totalVolume: number
}

export interface S12KbarRow {
  ts?: string | null
  time?: string | null
  datetime?: string | null
  open?: number | string | null
  high?: number | string | null
  low?: number | string | null
  close?: number | string | null
  volume?: number | string | null
}

export type S12BaseBarSource =
  | 'shioaji_kbars_usable'
  | 'canonical_minute_bar_continuity'
  | 'shioaji_kbars_unusable_fallback_event_history'
  | 'event_history_only'

export interface S12BaseBarDiagnostics {
  [key: string]: string | number | boolean | null | undefined
  raw_kbars_count: number
  parsed_kbars_count: number
  invalid_kbars_count: number
  event_bars_count: number
  base_bars_count: number
  kbars_first_tw: string | null
  kbars_last_tw: string | null
  kbars_min_interval_ms: number | null
  kbars_granularity: 'intraday' | 'daily_like' | 'single_bar' | 'empty'
  kbars_unusable_reason: string | null
  kbars_time_adjustment: string | null
  kbars_raw_first_tw: string | null
  kbars_raw_last_tw: string | null
  kbars_raw_session_count: number
  kbars_shifted_session_count: number
  kbars_normalized_session_count: number
  kbars_filtered_count: number
  kbars_filtered_outside_trade_date_count: number
  kbars_filtered_outside_session_count: number
  previous_4h_fallback_loaded: boolean
  previous_4h_reference_date: string | null
  previous_4h_reference_close: number | null
  previous_daily_context_loaded: boolean
  previous_daily_context_date: string | null
  previous_daily_raw_close: number | null
  previous_daily_context_row_count?: number
  previous_daily_context_rejected_reason?: string | null
  previous_daily_context_source?: string
  previous_session_kbars_count: number
  previous_session_kbars_date: string | null
  previous_session_kbars_first_tw: string | null
  previous_session_kbars_last_tw: string | null
  previous_session_seed_source?: string | null
  previous_session_seed_error?: string | null
  kbars_error: string | null
  kbars_provider?: string | null
  kbars_cache_hit?: boolean
  canonical_minute_bars_count?: number
  canonical_minute_bars_latest_tw?: string | null
  canonical_minute_bars_appended?: number
  canonical_minute_bar_continuity_restored?: boolean
  canonical_minute_bar_error?: string | null
  kbars_cache_business_date?: string | null
  kbars_point_in_time_reconstruction?: boolean
  kbars_research_fallback_reason?: string | null
}

export interface S12ResearchBarsOverride {
  bars: IntradayRollingBar[]
  cacheHit: boolean
  cacheBusinessDate: string | null
  error?: string | null
}

export interface S12DailyPriceDomainValidation {
  bars: IntradayRollingBar[]
  rejectedReason: string | null
}

const H1_MS = 60 * 60_000
const TW_OFFSET_MS = 8 * H1_MS
const TW_SESSION_OPEN_MINUTE = 9 * 60
const TW_SESSION_CLOSE_MINUTE = 13 * 60 + 30
const S12_RESEARCH_READY_MINUTE = 15 * 60 + 30
const S12_RESEARCH_ARTIFACT_DOMAIN = 's12_research_minute_bars'
// v3: bars carry minute-START labels (research end label - 60s), so the 13:30 auction bar is 13:29.
// v2 artifacts hold end labels without the auction bar; they are never read back.
const S12_RESEARCH_ARTIFACT_SCHEMA = 's12-research-minute-bars-v3'

export interface S12ResearchUsageStatus {
  status: 'ok' | 'exhausted'
  connections: number
  bytes: number
  limit_bytes: number
  remaining_bytes: number
}

export async function loadS12ResearchUsageStatus(env: Bindings): Promise<S12ResearchUsageStatus> {
  const researchUrl = String(env.S12_RESEARCH_KBARS_URL ?? '').replace(/\/+$/, '')
  const token = String(env.PROXY_SERVICE_TOKEN ?? '').trim()
  if (!researchUrl) throw new Error('s12_research_service_url_missing')
  if (!token) throw new Error('s12_research_service_token_missing')
  const response = await paperExecutionFetch(`${researchUrl}/usage`, {
    headers: { Authorization: `Bearer ${token}` },
    signal: AbortSignal.timeout(15_000),
  })
  const payload = await response.json().catch(() => null) as Partial<S12ResearchUsageStatus> & { detail?: string } | null
  if (!response.ok) {
    const detail = String(payload?.detail ?? `http_${response.status}`).replace(/\s+/g, ' ').slice(0, 180)
    throw new Error(`s12_research_usage_${response.status}:${detail}`)
  }
  const limitBytes = Number(payload?.limit_bytes ?? 0)
  const remainingBytes = Number(payload?.remaining_bytes ?? 0)
  if (!Number.isFinite(limitBytes) || limitBytes <= 0 || !Number.isFinite(remainingBytes)) {
    throw new Error('s12_research_usage_invalid_payload')
  }
  return {
    status: remainingBytes > 0 ? 'ok' : 'exhausted',
    connections: Math.max(0, Number(payload?.connections ?? 0) || 0),
    bytes: Math.max(0, Number(payload?.bytes ?? 0) || 0),
    limit_bytes: limitBytes,
    remaining_bytes: remainingBytes,
  }
}

export function s12ResearchTerminalDataSourceReason(
  diagnostics: Pick<S12BaseBarDiagnostics, 'kbars_error' | 'kbars_research_fallback_reason'> | null | undefined,
): string | null {
  const reasons = [diagnostics?.kbars_error, diagnostics?.kbars_research_fallback_reason]
    .map((value) => String(value ?? '').trim())
    .filter(Boolean)
  return reasons.find((reason) => (
    reason.includes('shioaji_research_bandwidth_exhausted')
    || reason.includes('s12_research_service_token_missing')
    || reason.includes('s12_research_service_401')
    || reason.includes('s12_research_service_403')
  )) ?? null
}

function finiteNumber(value: unknown): number | null {
  const n = Number(value)
  return Number.isFinite(n) ? n : null
}

function optionalPositiveNumber(value: unknown, fallback: number): number {
  const n = Number(value)
  return Number.isFinite(n) && n > 0 ? n : fallback
}

function enabledFlag(value: unknown, fallback = false): boolean {
  const normalized = String(value ?? '').trim().toLowerCase()
  if (!normalized) return fallback
  if (['0', 'false', 'no', 'off'].includes(normalized)) return false
  if (['1', 'true', 'yes', 'on'].includes(normalized)) return true
  return fallback
}

function parseEventTimeMs(value: unknown): number | null {
  if (!value) return null
  const text = String(value)
  const parsed = new Date(text.includes('T') ? text : text.replace(' ', 'T')).getTime()
  return Number.isFinite(parsed) ? parsed : null
}

function parseTwKbarTimeMs(value: unknown): number | null {
  if (!value) return null
  const text = String(value).trim()
  if (/^\d{10,19}$/.test(text)) {
    const raw = Number(text)
    if (!Number.isFinite(raw)) return null
    if (text.length >= 18) return Math.floor(raw / 1_000_000)
    if (text.length >= 15) return Math.floor(raw / 1_000)
    if (text.length >= 13) return Math.floor(raw)
    return Math.floor(raw * 1000)
  }
  const direct = /(?:Z|[+-]\d{2}:?\d{2})$/.test(text) ? Date.parse(text) : Number.NaN
  if (Number.isFinite(direct)) return direct
  const match = text.match(/^(\d{4})-(\d{2})-(\d{2})[ T](\d{2}):(\d{2})(?::(\d{2}))?/)
  if (!match) {
    const parsed = Date.parse(text)
    return Number.isFinite(parsed) ? parsed : null
  }
  const [, y, mo, d, h, mi, s] = match
  return Date.UTC(Number(y), Number(mo) - 1, Number(d), Number(h) - 8, Number(mi), Number(s ?? 0))
}

function twTimeText(ms: number | null | undefined): string | null {
  if (ms == null || !Number.isFinite(ms)) return null
  return new Date(ms + 8 * 3600_000).toISOString().replace('T', ' ').slice(0, 19)
}

function isTwSessionTime(ms: number): boolean {
  if (!Number.isFinite(ms)) return false
  const tw = new Date(ms + TW_OFFSET_MS)
  const minute = tw.getUTCHours() * 60 + tw.getUTCMinutes()
  return minute >= TW_SESSION_OPEN_MINUTE && minute < TW_SESSION_CLOSE_MINUTE
}

function countTwSessionBars(bars: IntradayRollingBar[]): number {
  return bars.reduce((count, bar) => count + (isTwSessionTime(bar.startMs) ? 1 : 0), 0)
}

export function normalizeS12KbarSessionTimeSkew(bars: IntradayRollingBar[]): {
  bars: IntradayRollingBar[]
  adjustment: string | null
  rawSessionCount: number
  shiftedSessionCount: number
  normalizedSessionCount: number
} {
  const rawSessionCount = countTwSessionBars(bars)
  const shifted = bars.map((bar) => ({ ...bar, startMs: bar.startMs - TW_OFFSET_MS }))
  const shiftedSessionCount = countTwSessionBars(shifted)
  if (
    bars.length >= 3 &&
    shiftedSessionCount >= 3 &&
    shiftedSessionCount > rawSessionCount &&
    shiftedSessionCount >= Math.max(3, rawSessionCount * 4)
  ) {
    return {
      bars: shifted,
      adjustment: 'proxy_utc_label_to_tw_local_minus_8h',
      rawSessionCount,
      shiftedSessionCount,
      normalizedSessionCount: shiftedSessionCount,
    }
  }
  return {
    bars,
    adjustment: null,
    rawSessionCount,
    shiftedSessionCount,
    normalizedSessionCount: rawSessionCount,
  }
}

function twDateText(ms: number): string {
  return new Date(ms + TW_OFFSET_MS).toISOString().slice(0, 10)
}

function mergeMinuteBars(...sources: IntradayRollingBar[][]): IntradayRollingBar[] {
  const byStart = new Map<number, IntradayRollingBar>()
  for (const bars of sources) {
    for (const bar of bars) {
      if (!Number.isFinite(bar.startMs)) continue
      byStart.set(bar.startMs, bar)
    }
  }
  return [...byStart.values()].sort((left, right) => left.startMs - right.startMs)
}

export function mergeS12CurrentSessionBars(
  canonicalBars: IntradayRollingBar[],
  hubBars: IntradayRollingBar[],
  eventBars: IntradayRollingBar[],
): IntradayRollingBar[] {
  const completedBars = mergeMinuteBars(canonicalBars, hubBars)
  const latestCompletedMs = completedBars[completedBars.length - 1]?.startMs ?? Number.NEGATIVE_INFINITY
  return mergeMinuteBars(completedBars, eventBars.filter((bar) => bar.startMs > latestCompletedMs))
}

export async function loadCanonicalIntradayMinuteBars(
  env: Pick<Bindings, 'DB'>,
  symbol: string,
  tradeDate: string,
): Promise<{ bars: IntradayRollingBar[]; error: string | null }> {
  try {
    const { results } = await databaseForDataDomain(env, 'market').prepare(`
      SELECT minute_start, open, high, low, close, volume
        FROM intraday_minute_bars
       WHERE trade_date = ? AND symbol = ?
       ORDER BY minute_start ASC
    `).bind(tradeDate, symbol).all<{
      minute_start: string
      open: number
      high: number
      low: number
      close: number
      volume: number
    }>()
    const bars = (results ?? []).map((row) => ({
      startMs: Date.parse(row.minute_start),
      open: Number(row.open),
      high: Number(row.high),
      low: Number(row.low),
      close: Number(row.close),
      volume: Math.max(0, Number(row.volume ?? 0)),
    })).filter((bar) => (
      Number.isFinite(bar.startMs) &&
      [bar.open, bar.high, bar.low, bar.close].every((value) => Number.isFinite(value) && value > 0)
    ))
    return { bars, error: null }
  } catch (error) {
    return { bars: [], error: error instanceof Error ? error.message : String(error) }
  }
}

async function appendCanonicalIntradayMinuteBars(
  env: Pick<Bindings, 'DB'>,
  symbol: string,
  tradeDate: string,
  bars: IntradayRollingBar[],
  latestPersistedMs: number | null,
): Promise<{ appended: number; error: string | null }> {
  const completed = bars.filter((bar) => (
    twDateText(bar.startMs) === tradeDate &&
    isTwSessionTime(bar.startMs) &&
    (latestPersistedMs == null || bar.startMs > latestPersistedMs)
  ))
  if (completed.length === 0) return { appended: 0, error: null }
  let appended = 0
  try {
    const marketDb = databaseForDataDomain(env, 'market')
    for (let offset = 0; offset < completed.length; offset += 50) {
      const chunk = completed.slice(offset, offset + 50)
      const results = await marketDb.batch(chunk.map((bar) => marketDb.prepare(`
        INSERT OR IGNORE INTO intraday_minute_bars
          (trade_date, symbol, minute_start, open, high, low, close, volume, source)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'shioaji_streaming_tick_accumulator')
      `).bind(
        tradeDate,
        symbol,
        new Date(bar.startMs).toISOString(),
        bar.open,
        bar.high,
        bar.low,
        bar.close,
        Math.max(0, Math.floor(Number(bar.volume ?? 0))),
      )))
      appended += results.reduce((sum, result) => sum + Number(result.meta?.changes ?? 0), 0)
    }
    return { appended, error: null }
  } catch (error) {
    return { appended, error: error instanceof Error ? error.message : String(error) }
  }
}

export function filterS12KbarsToTradeDate(bars: IntradayRollingBar[], tradeDate: string): {
  bars: IntradayRollingBar[]
  outsideTradeDateCount: number
  outsideSessionCount: number
} {
  const tradeDateBars = bars.filter((bar) => twDateText(bar.startMs) === tradeDate)
  const filtered = tradeDateBars.filter((bar) => isTwSessionTime(bar.startMs))
  return {
    bars: filtered,
    outsideTradeDateCount: Math.max(0, bars.length - tradeDateBars.length),
    outsideSessionCount: Math.max(0, tradeDateBars.length - filtered.length),
  }
}

function selectPreviousSessionKbars(bars: IntradayRollingBar[], tradeDate: string): {
  bars: IntradayRollingBar[]
  date: string | null
} {
  const byDate = new Map<string, IntradayRollingBar[]>()
  for (const bar of bars) {
    const date = twDateText(bar.startMs)
    if (date >= tradeDate || !isTwSessionTime(bar.startMs)) continue
    const bucket = byDate.get(date) ?? []
    bucket.push(bar)
    byDate.set(date, bucket)
  }
  const latestDate = [...byDate.keys()].sort().pop() ?? null
  if (!latestDate) return { bars: [], date: null }
  return {
    bars: (byDate.get(latestDate) ?? []).sort((a, b) => a.startMs - b.startMs),
    date: latestDate,
  }
}

export function validatePreviousSessionSeedBars(
  bars: IntradayRollingBar[],
  tradeDate: string,
  referenceDate: string,
  referenceClose: number,
): { bars: IntradayRollingBar[]; error: string | null } {
  const previous = selectPreviousSessionKbars(bars, tradeDate)
  if (previous.date !== referenceDate || previous.bars.length === 0) {
    return { bars: [], error: 'previous_session_date_mismatch' }
  }
  const lastClose = previous.bars[previous.bars.length - 1].close
  if (lastClose / referenceClose < 0.8 || lastClose / referenceClose > 1.2) {
    return { bars: [], error: 'previous_session_price_domain_mismatch' }
  }
  return { bars: previous.bars, error: null }
}

function parseIntradaySnapshotSample(row: { created_at?: string | null; detail_json?: string | null }): IntradaySnapshotSample | null {
  const startMs = parseEventTimeMs(row.created_at)
  if (startMs == null) return null
  try {
    const detail = row.detail_json ? JSON.parse(row.detail_json) : null
    const close = finiteNumber(detail?.latestClose)
    if (close == null || close <= 0) return null
    return {
      startMs,
      close,
      totalVolume: Math.max(0, finiteNumber(detail?.totalVolume) ?? 0),
    }
  } catch {
    return null
  }
}

function samplesToRollingBars(samples: IntradaySnapshotSample[], intervalMs: number): IntradayRollingBar[] {
  const ordered = [...samples].sort((a, b) => a.startMs - b.startMs)
  const buckets = new Map<number, { open: number; high: number; low: number; close: number; lastTotalVolume: number }>()
  for (const sample of ordered) {
    const bucketMs = Math.floor(sample.startMs / intervalMs) * intervalMs
    const bucket = buckets.get(bucketMs)
    if (!bucket) {
      buckets.set(bucketMs, {
        open: sample.close,
        high: sample.close,
        low: sample.close,
        close: sample.close,
        lastTotalVolume: sample.totalVolume,
      })
    } else {
      bucket.high = Math.max(bucket.high, sample.close)
      bucket.low = Math.min(bucket.low, sample.close)
      bucket.close = sample.close
      bucket.lastTotalVolume = Math.max(bucket.lastTotalVolume, sample.totalVolume)
    }
  }

  const bars: IntradayRollingBar[] = []
  let previousTotalVolume: number | null = null
  for (const [startMs, bucket] of [...buckets.entries()].sort((a, b) => a[0] - b[0])) {
    const volume = previousTotalVolume == null
      ? Math.max(0, bucket.lastTotalVolume)
      : Math.max(0, bucket.lastTotalVolume - previousTotalVolume)
    bars.push({
      startMs,
      open: bucket.open,
      high: bucket.high,
      low: bucket.low,
      close: bucket.close,
      volume,
    })
    previousTotalVolume = Math.max(previousTotalVolume ?? 0, bucket.lastTotalVolume)
  }
  return bars
}

function s12ResearchProducerRunId(tradeDate: string, symbol: string): string {
  return `shioaji-research:${tradeDate}:${symbol}`
}

function isResearchWindow(tradeDate: string, nowMs = paperExecutionNow()): boolean {
  const tw = new Date(nowMs + TW_OFFSET_MS)
  const currentDate = tw.toISOString().slice(0, 10)
  if (tradeDate < currentDate) return true
  if (tradeDate > currentDate) return false
  return tw.getUTCHours() * 60 + tw.getUTCMinutes() >= S12_RESEARCH_READY_MINUTE
}

async function loadCachedS12ResearchBars(
  env: Bindings,
  symbol: string,
  tradeDate: string,
): Promise<{ bars: IntradayRollingBar[]; artifactBusinessDate: string } | null> {
  if (!env.ARTIFACTS && !env.EVIDENCE_ARTIFACT_READER) return null
  const manifest = await databaseForDataDomain(env, 'ops').prepare(`
    SELECT r2_key, checksum, schema_version, business_date
      FROM run_artifacts
     WHERE domain = ?
       AND business_date >= ?
       AND business_date <= date(?, '+7 days')
       AND producer_run_id LIKE ?
       AND status = 'ready'
       AND schema_version = ?
     ORDER BY business_date ASC, created_at DESC
     LIMIT 1
  `).bind(
    S12_RESEARCH_ARTIFACT_DOMAIN,
    tradeDate,
    tradeDate,
    `shioaji-research:%:${symbol}`,
    S12_RESEARCH_ARTIFACT_SCHEMA,
  ).first<{ r2_key?: string | null; checksum?: string | null; schema_version?: string | null; business_date?: string | null }>()
  if (!manifest?.r2_key || manifest.schema_version !== S12_RESEARCH_ARTIFACT_SCHEMA) return null
  const body = env.ARTIFACTS
    ? await env.ARTIFACTS.get(manifest.r2_key).then((object: any) => object?.text() ?? null)
    : await env.EVIDENCE_ARTIFACT_READER?.read(manifest.r2_key) ?? null
  if (!body) return null
  if (await sha256Text(body) !== manifest.checksum) {
    throw new Error(`s12_research_cache_checksum_mismatch:${symbol}:${tradeDate}`)
  }
  const document = JSON.parse(body) as {
    schema_version?: string
    business_date?: string
    payload?: { symbol?: string; bars?: IntradayRollingBar[] }
  }
  if (
    document.schema_version !== S12_RESEARCH_ARTIFACT_SCHEMA ||
    document.business_date !== manifest.business_date ||
    document.payload?.symbol !== symbol ||
    !Array.isArray(document.payload?.bars)
  ) {
    throw new Error(`s12_research_cache_contract_mismatch:${symbol}:${tradeDate}`)
  }
  const bars = document.payload.bars
    .filter((bar) => (
      Number.isFinite(bar?.startMs) &&
      Number.isFinite(bar?.open) &&
      Number.isFinite(bar?.high) &&
      Number.isFinite(bar?.low) &&
      Number.isFinite(bar?.close) &&
      twDateText(bar.startMs) <= tradeDate &&
      isTwSessionTime(bar.startMs)
    ))
    .sort((left, right) => left.startMs - right.startMs)
  return bars.length && manifest.business_date
    ? { bars, artifactBusinessDate: manifest.business_date }
    : null
}

function dateDaysBefore(date: string, days: number): string {
  const parsed = Date.parse(`${date}T00:00:00.000Z`)
  if (!Number.isFinite(parsed)) throw new Error(`invalid_trade_date:${date}`)
  return new Date(parsed - Math.max(0, days) * 86_400_000).toISOString().slice(0, 10)
}

async function fetchS12ResearchKbars(
  env: Bindings,
  symbol: string,
  tradeDate: string,
  timeoutMs = 60_000,
): Promise<{ bars: IntradayRollingBar[]; cacheHit: boolean; cacheBusinessDate: string | null }> {
  const cached = await loadCachedS12ResearchBars(env, symbol, tradeDate)
  if (cached) return { bars: cached.bars, cacheHit: true, cacheBusinessDate: cached.artifactBusinessDate }

  const researchUrl = String(env.S12_RESEARCH_KBARS_URL ?? '').replace(/\/+$/, '')
  const token = String(env.PROXY_SERVICE_TOKEN ?? '').trim()
  if (!researchUrl) throw new Error('s12_research_service_url_missing')
  if (!token) throw new Error('s12_research_service_token_missing')
  const startDate = dateDaysBefore(tradeDate, 7)
  const url = `${researchUrl}/kbars/${encodeURIComponent(symbol)}?start=${encodeURIComponent(startDate)}&end=${encodeURIComponent(tradeDate)}&limit=5000`
  let lastError = 'unknown'
  for (let attempt = 1; attempt <= 3; attempt += 1) {
    try {
      const response = await paperExecutionFetch(url, {
        headers: { Authorization: `Bearer ${token}` },
        signal: AbortSignal.timeout(Math.max(3_000, Math.min(60_000, Math.floor(timeoutMs)))),
      })
      const document = await response.json().catch(() => null) as {
        status?: string
        detail?: string
        data?: S12KbarRow[]
      } | null
      if (!response.ok) {
        const message = String(document?.detail ?? `http_${response.status}`).replace(/\s+/g, ' ').slice(0, 180)
        lastError = `s12_research_service_${response.status}:${message}`
        if (
          (response.status !== 429 && response.status < 500)
          || lastError.includes('shioaji_research_bandwidth_exhausted')
        ) throw new Error(lastError)
      } else {
        const sourceRows = Array.isArray(document?.data) ? document.data : []
        const bars = s12ResearchArtifactBars(sourceRows, symbol, tradeDate)
        if (!bars.length) throw new Error(`s12_research_service_empty:${symbol}:${tradeDate}`)
        await writeEvidenceArtifact(env, {
          domain: S12_RESEARCH_ARTIFACT_DOMAIN,
          businessDate: tradeDate,
          producerRunId: s12ResearchProducerRunId(tradeDate, symbol),
          retentionClass: 'raw_market_unreferenced',
          schemaVersion: S12_RESEARCH_ARTIFACT_SCHEMA,
          payload: {
            symbol,
            provider: 'shioaji_research_service',
            bars,
          },
          rowCount: bars.length,
          metadata: {
            symbol,
            source_service: 'shioaji-research',
            source_start_date: startDate,
            source_end_date: tradeDate,
            source_kbar_rows: sourceRows.length,
          },
        })
        return { bars, cacheHit: false, cacheBusinessDate: null }
      }
    } catch (error) {
      lastError = error instanceof Error ? error.message : String(error)
      if (
        lastError.includes('url_missing') ||
        lastError.includes('token_missing') ||
        lastError.includes('service_400') ||
        lastError.includes('service_401') ||
        lastError.includes('service_403') ||
        lastError.includes('service_empty') ||
        lastError.includes('legacy_close_label') ||
        lastError.includes('shioaji_research_bandwidth_exhausted')
      ) throw error
    }
    if (attempt < 3) await new Promise((resolve) => setTimeout(resolve, attempt * 500))
  }
  throw new Error(lastError)
}

export async function fetchS12ResearchKbarsBatch(
  env: Bindings,
  symbols: string[],
  tradeDate: string,
  timeoutMs = 120_000,
): Promise<Map<string, S12ResearchBarsOverride>> {
  const uniqueSymbols = [...new Set(
    symbols.map((symbol) => String(symbol ?? '').trim().toUpperCase()).filter(Boolean),
  )]
  if (uniqueSymbols.length > 64) throw new Error(`s12_research_batch_too_large:${uniqueSymbols.length}`)
  const out = new Map<string, S12ResearchBarsOverride>()
  const cached = await Promise.all(uniqueSymbols.map(async (symbol) => ({
    symbol,
    value: await loadCachedS12ResearchBars(env, symbol, tradeDate).catch(() => null),
  })))
  for (const item of cached) {
    if (!item.value) continue
    out.set(item.symbol, {
      bars: item.value.bars,
      cacheHit: true,
      cacheBusinessDate: item.value.artifactBusinessDate,
    })
  }
  const misses = uniqueSymbols.filter((symbol) => !out.has(symbol))
  if (!misses.length) return out
  const researchUrl = String(env.S12_RESEARCH_KBARS_URL ?? '').replace(/\/+$/, '')
  const token = String(env.PROXY_SERVICE_TOKEN ?? '').trim()
  if (!researchUrl) throw new Error('s12_research_service_url_missing')
  if (!token) throw new Error('s12_research_service_token_missing')
  const startDate = dateDaysBefore(tradeDate, 7)
  const response = await paperExecutionFetch(`${researchUrl}/kbars/batch`, {
    method: 'POST',
    headers: { Authorization: `Bearer ${token}`, 'Content-Type': 'application/json' },
    body: JSON.stringify({ symbols: misses, start: startDate, end: tradeDate, limit: 5000 }),
    signal: AbortSignal.timeout(Math.max(10_000, Math.min(600_000, Math.floor(timeoutMs)))),
  })
  const payload = await response.json().catch(() => null) as {
    detail?: string
    results?: Array<{ symbol?: string; status?: string; data?: S12KbarRow[]; detail?: string }>
  } | null
  if (!response.ok) {
    const detail = String(payload?.detail ?? `http_${response.status}`).replace(/\s+/g, ' ').slice(0, 180)
    throw new Error(`s12_research_service_${response.status}:${detail}`)
  }
  const bySymbol = new Map(
    (payload?.results ?? []).map((item) => [String(item.symbol ?? '').toUpperCase(), item]),
  )
  for (const symbol of misses) {
    const item = bySymbol.get(symbol)
    if (!item || item.status !== 'ok') {
      out.set(symbol, {
        bars: [], cacheHit: false, cacheBusinessDate: null,
        error: `s12_research_batch_symbol_error:${symbol}:${String(item?.detail ?? 'missing_result').slice(0, 180)}`,
      })
      continue
    }
    const sourceRows = Array.isArray(item.data) ? item.data : []
    let bars: IntradayRollingBar[]
    try {
      bars = s12ResearchArtifactBars(sourceRows, symbol, tradeDate)
    } catch (error) {
      out.set(symbol, {
        bars: [], cacheHit: false, cacheBusinessDate: null,
        error: error instanceof Error ? error.message : String(error),
      })
      continue
    }
    if (!bars.length) {
      out.set(symbol, {
        bars: [], cacheHit: false, cacheBusinessDate: null,
        error: `s12_research_service_empty:${symbol}:${tradeDate}`,
      })
      continue
    }
    await writeEvidenceArtifact(env, {
      domain: S12_RESEARCH_ARTIFACT_DOMAIN,
      businessDate: tradeDate,
      producerRunId: s12ResearchProducerRunId(tradeDate, symbol),
      retentionClass: 'raw_market_unreferenced',
      schemaVersion: S12_RESEARCH_ARTIFACT_SCHEMA,
      payload: { symbol, provider: 'shioaji_research_service_batch', bars },
      rowCount: bars.length,
      metadata: {
        symbol,
        source_service: 'shioaji-research',
        source_start_date: startDate,
        source_end_date: tradeDate,
        source_kbar_rows: sourceRows.length,
        transport: 'batch_v1',
      },
    })
    out.set(symbol, { bars, cacheHit: false, cacheBusinessDate: null })
  }
  return out
}

export function s12KbarRowToBar(row: S12KbarRow): IntradayRollingBar | null {
  const startMs = parseTwKbarTimeMs(row.ts ?? row.time ?? row.datetime)
  const open = finiteNumber(row.open)
  const high = finiteNumber(row.high)
  const low = finiteNumber(row.low)
  const close = finiteNumber(row.close)
  if (startMs == null || open == null || high == null || low == null || close == null) return null
  return {
    startMs,
    open,
    high: Math.max(high, open, close),
    low: Math.min(low, open, close),
    close,
    volume: Math.max(0, finiteNumber(row.volume) ?? 0),
  }
}

// shioaji-research (SDK api.kbars / tick warmup) labels a minute by its END: 09:01 is 09:00-09:01 and the
// 13:30 closing auction is 13:29-13:30. Every Worker reader and isTwSessionTime use START labels, so the
// research boundary converts exactly once here; the proxy streaming bars are start-labelled already.
export function s12ResearchKbarRowToBar(row: S12KbarRow): IntradayRollingBar | null {
  const bar = s12KbarRowToBar(row)
  return bar ? { ...bar, startMs: bar.startMs - 60_000 } : null
}

/**
 * Rows destined for the long-lived v3 R2 artifact. A research service that still emits the 13:30 closing
 * auction as 21:30+08:00 (pre-fix _normalize_datetime) would make the artifact miss that bar for good, so
 * such a reply is refused instead of cached (deploy order: research first, then the Worker).
 */
export function s12ResearchArtifactBars(rows: S12KbarRow[], symbol: string, tradeDate: string): IntradayRollingBar[] {
  const parsed = rows.map(s12ResearchKbarRowToBar).filter((bar): bar is IntradayRollingBar => bar != null)
  if (parsed.some((bar) => twTimeText(bar.startMs)?.slice(11, 16) === '21:29')) {
    throw new Error(`s12_research_legacy_close_label:${symbol}:${tradeDate}`)
  }
  return parsed
    .filter((bar) => twDateText(bar.startMs) <= tradeDate && isTwSessionTime(bar.startMs))
    .sort((left, right) => left.startMs - right.startMs)
}

function kbarGranularity(bars: IntradayRollingBar[]): {
  minIntervalMs: number | null
  granularity: S12BaseBarDiagnostics['kbars_granularity']
  unusableReason: string | null
} {
  if (bars.length === 0) return { minIntervalMs: null, granularity: 'empty', unusableReason: 'empty_kbars' }
  if (bars.length === 1) return { minIntervalMs: null, granularity: 'single_bar', unusableReason: null }
  const ordered = [...bars].sort((a, b) => a.startMs - b.startMs)
  const intervals: number[] = []
  for (let i = 1; i < ordered.length; i += 1) {
    const diff = ordered[i].startMs - ordered[i - 1].startMs
    if (Number.isFinite(diff) && diff > 0) intervals.push(diff)
  }
  const minIntervalMs = intervals.length ? Math.min(...intervals) : null
  if (minIntervalMs != null && minIntervalMs >= 6 * 3600_000) {
    return { minIntervalMs, granularity: 'daily_like', unusableReason: 'daily_like_kbars' }
  }
  return { minIntervalMs, granularity: 'intraday', unusableReason: null }
}

/** KBAR-NOTRADE-1208: the proxy's Tick-stream continuity evidence for one kbars response. */
export interface S12StreamContinuity {
  subscribedAt: string | null
  subscriptionEpoch: number | null
  subscriptionGeneration: string | null
  sessionEpoch: number | null
  processInstance: string | null
  streamLive: boolean
  lastTickTotalVolume: number | null
  lastTickTs: string | null
  lastTickEpoch: number | null
  /** Latest Tick or board-lot BidAsk receive time for the symbol and its epoch (stream still delivering). */
  lastCallbackAt: string | null
  lastCallbackEpoch: number | null
  /** Live (non-restored) minutes on either side of a session-epoch change: their bars miss the gap's ticks. */
  epochBoundaryMinutes: number[]
  pendingVolume: number | null
  truncatedBars: number | null
  snapshotAt: string | null
  completedBefore: string | null
  /** Distinct session_epoch values on the returned trade-date rows of this process (restored rows excluded). */
  barEpochs: Array<number | null>
  /** Bars restored from the proxy bar store after a restart; null when none. */
  restored: {
    restoredUntil: string | null
    totalVolumeThrough: number | null
    originSubscribedAt: string | null
    /** Volume of the returned restored trade-date session rows (computed here). */
    rowsVolume: number
    rowsN: number
    /** Latest restored row start (ms), for the rows-before-restoredUntil check. */
    rowsLastMs: number | null
  } | null
}

function parseS12StreamContinuity(value: unknown, rows: S12KbarRow[], tradeDate: string): S12StreamContinuity | null {
  if (value == null || typeof value !== 'object' || Array.isArray(value)) return null
  const v = value as Record<string, unknown>
  const int = (x: unknown) => typeof x === 'number' && Number.isInteger(x) ? x : null
  const text = (x: unknown) => typeof x === 'string' && x ? x : null
  const barEpochs = new Set<number | null>()
  let rowsVolume = 0, rowsN = 0, rowsLastMs: number | null = null
  const live: Array<{ startMs: number; epoch: number | null }> = []
  for (const row of rows) {
    const bar = s12KbarRowToBar(row)
    if (!bar || twDateText(bar.startMs) !== tradeDate) continue
    if ((row as Record<string, unknown>).restored === true) {
      if (!isTwSessionTime(bar.startMs)) continue
      rowsVolume += bar.volume; rowsN += 1; rowsLastMs = Math.max(rowsLastMs ?? bar.startMs, bar.startMs)
    } else {
      const epoch = int((row as Record<string, unknown>).session_epoch)
      barEpochs.add(epoch)
      live.push({ startMs: bar.startMs, epoch })
    }
  }
  live.sort((a, b) => a.startMs - b.startMs)
  const boundary = new Set<number>()
  for (let i = 1; i < live.length; i += 1)
    if (live[i].epoch !== live[i - 1].epoch) { boundary.add(live[i - 1].startMs); boundary.add(live[i].startMs) }
  const epochBoundaryMinutes = [...boundary].sort((a, b) => a - b)
  const r = v.restored != null && typeof v.restored === 'object' && !Array.isArray(v.restored)
    ? v.restored as Record<string, unknown> : null
  return {
    subscribedAt: text(v.subscribed_at),
    subscriptionEpoch: int(v.subscription_epoch),
    subscriptionGeneration: text(v.subscription_generation),
    sessionEpoch: int(v.session_epoch),
    processInstance: text(v.process_instance),
    streamLive: v.stream_live === true,
    lastTickTotalVolume: int(v.last_tick_total_volume),
    lastTickTs: text(v.last_tick_ts),
    lastTickEpoch: int(v.last_tick_epoch),
    lastCallbackAt: text(v.last_callback_at),
    lastCallbackEpoch: int(v.last_callback_epoch),
    epochBoundaryMinutes,
    pendingVolume: int(v.pending_volume),
    truncatedBars: int(v.truncated_bars),
    snapshotAt: text(v.snapshot_at),
    completedBefore: text(v.completed_before),
    barEpochs: [...barEpochs],
    restored: r ? { restoredUntil: text(r.restored_until), totalVolumeThrough: int(r.total_volume_through),
      originSubscribedAt: text(r.origin_subscribed_at), rowsVolume, rowsN, rowsLastMs } : null,
  }
}

async function fetchS12ShioajiKbars(
  env: Bindings,
  symbol: string,
  tradeDate: string,
  options: { researchTimeoutMs?: number; researchBarsOverride?: S12ResearchBarsOverride } = {},
): Promise<{
  bars: IntradayRollingBar[]
  previousSessionBars: IntradayRollingBar[]
  diagnostics: Pick<S12BaseBarDiagnostics,
    'raw_kbars_count' | 'parsed_kbars_count' | 'invalid_kbars_count' | 'kbars_first_tw' |
    'kbars_last_tw' | 'kbars_min_interval_ms' | 'kbars_granularity' | 'kbars_unusable_reason' |
    'kbars_time_adjustment' | 'kbars_raw_first_tw' | 'kbars_raw_last_tw' |
    'kbars_raw_session_count' | 'kbars_shifted_session_count' | 'kbars_normalized_session_count' |
    'kbars_filtered_count' | 'kbars_filtered_outside_trade_date_count' | 'kbars_filtered_outside_session_count' |
    'previous_session_kbars_count' | 'previous_session_kbars_date' |
    'previous_session_kbars_first_tw' | 'previous_session_kbars_last_tw' |
    'kbars_provider' | 'kbars_cache_hit' | 'kbars_cache_business_date' | 'kbars_point_in_time_reconstruction' |
    'kbars_research_fallback_reason'
  >
  /** Proxy time its board-lot Tick subscription started (streaming bars only cover ticks after it). */
  subscribedAt?: string | null
  /** KBAR-NOTRADE-1208: proxy Tick-stream continuity evidence; null when absent (older proxy) or not loaded. */
  streamContinuity?: S12StreamContinuity | null
}> {
  if (!enabledFlag((env as any).S12_INTRADAY_KBARS_ENABLED, true)) {
    return {
      bars: [],
      previousSessionBars: [],
      diagnostics: {
        raw_kbars_count: 0,
        parsed_kbars_count: 0,
        invalid_kbars_count: 0,
        kbars_first_tw: null,
        kbars_last_tw: null,
        kbars_min_interval_ms: null,
        kbars_granularity: 'empty',
        kbars_unusable_reason: 'kbars_disabled',
        kbars_time_adjustment: null,
        kbars_raw_first_tw: null,
        kbars_raw_last_tw: null,
        kbars_raw_session_count: 0,
        kbars_shifted_session_count: 0,
        kbars_normalized_session_count: 0,
        kbars_filtered_count: 0,
        kbars_filtered_outside_trade_date_count: 0,
        kbars_filtered_outside_session_count: 0,
        previous_session_kbars_count: 0,
        previous_session_kbars_date: null,
        previous_session_kbars_first_tw: null,
        previous_session_kbars_last_tw: null,
      },
    }
  }
  const proxyUrl = String((env as any).SHIOAJI_PROXY_URL ?? '').replace(/\/+$/, '')
  const useResearchSource = isResearchWindow(tradeDate)
  if (!proxyUrl && !useResearchSource) {
    return {
      bars: [],
      previousSessionBars: [],
      diagnostics: {
        raw_kbars_count: 0,
        parsed_kbars_count: 0,
        invalid_kbars_count: 0,
        kbars_first_tw: null,
        kbars_last_tw: null,
        kbars_min_interval_ms: null,
        kbars_granularity: 'empty',
        kbars_unusable_reason: 'missing_proxy_url',
        kbars_time_adjustment: null,
        kbars_raw_first_tw: null,
        kbars_raw_last_tw: null,
        kbars_raw_session_count: 0,
        kbars_shifted_session_count: 0,
        kbars_normalized_session_count: 0,
        kbars_filtered_count: 0,
        kbars_filtered_outside_trade_date_count: 0,
        kbars_filtered_outside_session_count: 0,
        previous_session_kbars_count: 0,
        previous_session_kbars_date: null,
        previous_session_kbars_first_tw: null,
        previous_session_kbars_last_tw: null,
      },
    }
  }
  const limit = Math.max(200, Math.min(5000, Math.floor(optionalPositiveNumber((env as any).S12_INTRADAY_KBARS_LIMIT, 3000))))
  let rawRowCount = 0
  let rawBars: IntradayRollingBar[] = []
  let provider = 'shioaji_streaming_tick_accumulator'
  let cacheHit = false
  let cacheBusinessDate: string | null = null
  let researchFallbackReason: string | null = null
  let loadCurrentSessionProxy = !useResearchSource
  let subscribedAt: string | null = null
  let streamContinuity: S12StreamContinuity | null = null
  if (useResearchSource) {
    try {
      const research: S12ResearchBarsOverride = options.researchBarsOverride ?? await fetchS12ResearchKbars(
        env, symbol, tradeDate, options.researchTimeoutMs ?? 60_000,
      )
      if (research.error) throw new Error(research.error)
      if (!research.bars.length) throw new Error(`s12_research_service_empty:${symbol}:${tradeDate}`)
      rawBars = research.bars
      rawRowCount = rawBars.length
      provider = 'shioaji_research_service'
      cacheHit = research.cacheHit
      cacheBusinessDate = research.cacheBusinessDate
    } catch (error) {
      if (tradeDate !== twDateText(paperExecutionNow()) || !proxyUrl) throw error
      researchFallbackReason = error instanceof Error ? error.message : String(error)
      provider = 'shioaji_streaming_tick_accumulator_same_session_fallback'
      loadCurrentSessionProxy = true
    }
  }
  if (loadCurrentSessionProxy) {
    const url = `${proxyUrl}/kbars/${encodeURIComponent(symbol)}?start=${encodeURIComponent(tradeDate)}&end=${encodeURIComponent(tradeDate)}&limit=${limit}`
    const res = await paperExecutionFetch(url, {
      headers: (env as any).PROXY_SERVICE_TOKEN ? { Authorization: `Bearer ${(env as any).PROXY_SERVICE_TOKEN}` } : {},
      signal: AbortSignal.timeout(5000),
    })
    if (!res.ok) throw new Error(`s12_kbars_http_${res.status}`)
    const json = await res.json() as { data?: S12KbarRow[]; subscribed_at?: unknown; tick_continuity?: unknown }
    const rows = Array.isArray(json.data) ? json.data : []
    subscribedAt = typeof json.subscribed_at === 'string' ? json.subscribed_at : null
    streamContinuity = parseS12StreamContinuity(json.tick_continuity, rows, tradeDate)
    rawRowCount = rows.length
    rawBars = rows
      .map(s12KbarRowToBar)
      .filter((bar): bar is IntradayRollingBar => bar != null)
      .sort((a, b) => a.startMs - b.startMs)
  }
  const normalized = normalizeS12KbarSessionTimeSkew(rawBars)
  const filtered = filterS12KbarsToTradeDate(normalized.bars, tradeDate)
  const previousSession = useResearchSource
    ? { bars: [] as IntradayRollingBar[], date: null as string | null }
    : selectPreviousSessionKbars(normalized.bars, tradeDate)
  const bars = filtered.bars.sort((a, b) => a.startMs - b.startMs)
  const granularity = kbarGranularity(bars)
  return {
    bars,
    previousSessionBars: previousSession.bars,
    subscribedAt,
    streamContinuity,
    diagnostics: {
      raw_kbars_count: rawRowCount,
      parsed_kbars_count: rawBars.length,
      invalid_kbars_count: Math.max(0, rawRowCount - rawBars.length),
      kbars_raw_first_tw: twTimeText(rawBars[0]?.startMs),
      kbars_raw_last_tw: twTimeText(rawBars[rawBars.length - 1]?.startMs),
      kbars_first_tw: twTimeText(bars[0]?.startMs),
      kbars_last_tw: twTimeText(bars[bars.length - 1]?.startMs),
      kbars_min_interval_ms: granularity.minIntervalMs,
      kbars_granularity: granularity.granularity,
      kbars_unusable_reason: granularity.unusableReason,
      kbars_time_adjustment: normalized.adjustment,
      kbars_raw_session_count: normalized.rawSessionCount,
      kbars_shifted_session_count: normalized.shiftedSessionCount,
      kbars_normalized_session_count: normalized.normalizedSessionCount,
      kbars_filtered_count: bars.length,
      kbars_filtered_outside_trade_date_count: filtered.outsideTradeDateCount,
      kbars_filtered_outside_session_count: filtered.outsideSessionCount,
      previous_session_kbars_count: previousSession.bars.length,
      previous_session_kbars_date: previousSession.date,
      previous_session_kbars_first_tw: twTimeText(previousSession.bars[0]?.startMs),
      previous_session_kbars_last_tw: twTimeText(previousSession.bars[previousSession.bars.length - 1]?.startMs),
      kbars_provider: provider,
      kbars_cache_hit: cacheHit,
      kbars_cache_business_date: cacheBusinessDate,
      kbars_point_in_time_reconstruction: cacheBusinessDate != null && cacheBusinessDate !== tradeDate,
      kbars_research_fallback_reason: researchFallbackReason,
    },
  }
}

async function loadPreviousTradingDayContext(
  env: Bindings,
  symbol: string,
  tradeDate: string,
): Promise<{
  bars: IntradayRollingBar[]
  referenceDate: string | null
  referenceClose: number | null
  rejectedReason: string | null
}> {
  type DailyRow = {
    date: string
    open: number | string | null
    high: number | string | null
    low: number | string | null
    close: number | string | null
    raw_close?: number | string | null
    volume: number | string | null
  }
  const identities = await loadCoreStockIdentitiesBySymbols(env, [symbol])
  const requestedIdentity = identities.get(symbol) ?? null
  let dailyRows: DailyRow[] = []
  if (requestedIdentity) {
    const numericNamespace = String(requestedIdentity.id)
    const namespaceIdentities = await loadCoreStockIdentitiesBySymbols(env, [numericNamespace])
    const numericNamespaceCollision = namespaceIdentities.has(numericNamespace) ? 1 : 0
    try {
      const { results } = await databaseForDataDomain(env, 'market').prepare(`
        WITH candidate_rows AS (
          SELECT cmd.date, cmd.open, cmd.high, cmd.low, cmd.close,
                 cmd.close AS raw_close, cmd.volume, cmd.source, cmd.created_at,
                 0 AS identifier_namespace_rank
            FROM canonical_market_daily cmd
           WHERE cmd.stock_id = ?
             AND cmd.date < ?
             AND cmd.open IS NOT NULL AND cmd.high IS NOT NULL
             AND cmd.low IS NOT NULL AND cmd.close IS NOT NULL
          UNION ALL
          SELECT cmd.date, cmd.open, cmd.high, cmd.low, cmd.close,
                 cmd.close AS raw_close, cmd.volume, cmd.source, cmd.created_at,
                 1 AS identifier_namespace_rank
            FROM canonical_market_daily cmd
           WHERE cmd.stock_id = ?
             AND cmd.date < ?
             AND ? = 0
             AND cmd.open IS NOT NULL AND cmd.high IS NOT NULL
             AND cmd.low IS NOT NULL AND cmd.close IS NOT NULL
        ),
        ranked AS (
          SELECT date, open, high, low, close, raw_close, volume, identifier_namespace_rank,
                 ROW_NUMBER() OVER (
                   PARTITION BY date
                   ORDER BY identifier_namespace_rank,
                            CASE WHEN source LIKE 'finlab%' THEN 0 ELSE 1 END,
                            created_at DESC
                 ) AS source_rank
            FROM candidate_rows
        )
        SELECT date, open, high, low, close, raw_close, volume
          FROM ranked
         WHERE source_rank = 1
         ORDER BY date DESC
         LIMIT 120
      `).bind(symbol, tradeDate, numericNamespace, tradeDate, numericNamespaceCollision).all<DailyRow>()
      dailyRows = results ?? []
    } catch {
      dailyRows = []
    }
  }
  const rawReference = requestedIdentity
    ? await databaseForDataDomain(env, 'market').prepare(`
        SELECT date, close
          FROM stock_prices
         WHERE stock_id = ?
           AND date < ?
           AND close IS NOT NULL
         ORDER BY date DESC
         LIMIT 1
      `).bind(requestedIdentity.id, tradeDate).first<{ date?: string | null; close?: number | string | null }>()
    : null
  const bars = dailyRows
    .map((row): IntradayRollingBar | null => {
      const open = finiteNumber(row.open)
      const high = finiteNumber(row.high)
      const low = finiteNumber(row.low)
      const close = finiteNumber(row.close)
      if (!row.date || open == null || high == null || low == null || close == null) return null
      return {
        startMs: Date.parse(`${row.date}T01:00:00.000Z`),
        open,
        high: Math.max(high, open, close),
        low: Math.min(low, open, close),
        close,
        volume: Math.max(0, finiteNumber(row.volume) ?? 0),
      }
    })
    .filter((bar): bar is IntradayRollingBar => bar != null)
    .sort((a, b) => a.startMs - b.startMs)
  const latestDaily = dailyRows[0]
  const referenceDate = String(rawReference?.date ?? latestDaily?.date ?? '').trim() || null
  const referenceClose = finiteNumber(rawReference?.close) ?? finiteNumber(latestDaily?.raw_close)
  const validated = validateS12DailyPriceDomain(bars, referenceDate, referenceClose)
  return {
    bars: validated.bars,
    referenceDate,
    referenceClose,
    rejectedReason: validated.rejectedReason,
  }
}

async function loadPreviousSessionSeedBars(
  env: Bindings,
  symbol: string,
  tradeDate: string,
  referenceDate: string | null,
  referenceClose: number | null,
): Promise<{ bars: IntradayRollingBar[]; source: string | null; error: string | null }> {
  if (!referenceDate || referenceDate >= tradeDate || referenceClose == null || referenceClose <= 0) {
    return { bars: [], source: null, error: 'previous_session_reference_unavailable' }
  }
  try {
    // Keep the minute execution loop free of historical network calls. The
    // premarket job loads this checksum-verified artifact before trading.
    const cached = await loadCachedS12ResearchBars(env, symbol, referenceDate)
    if (!cached) return { bars: [], source: null, error: 'previous_session_seed_not_prefetched' }
    const validated = validatePreviousSessionSeedBars(cached.bars, tradeDate, referenceDate, referenceClose)
    return {
      bars: validated.bars,
      source: validated.error ? null : 'research_r2_cache',
      error: validated.error,
    }
  } catch (error) {
    return { bars: [], source: null, error: error instanceof Error ? error.message : String(error) }
  }
}

export async function prefetchS12PreviousSessionSeeds(
  env: Bindings,
  tradeDate: string,
  symbols: string[],
): Promise<{ requested: number; ready: number; errors: string[] }> {
  const unique = [...new Set(symbols.map((symbol) => String(symbol ?? '').trim()).filter(Boolean))]
  if (unique.length > 64) throw new Error('s12_previous_session_prefetch_too_large')
  const groups = new Map<string, string[]>()
  const closes = new Map<string, number>()
  const errors: string[] = []
  for (const symbol of unique) {
    const reference = await loadPreviousTradingDayContext(env, symbol, tradeDate)
    if (!reference.referenceDate || reference.referenceDate >= tradeDate || reference.referenceClose == null) {
      errors.push(`${symbol}:previous_session_reference_unavailable`)
      continue
    }
    groups.set(reference.referenceDate, [...(groups.get(reference.referenceDate) ?? []), symbol])
    closes.set(symbol, reference.referenceClose)
  }
  let ready = 0
  for (const [referenceDate, group] of groups) {
    try {
      const result = await fetchS12ResearchKbarsBatch(env, group, referenceDate, 25_000)
      for (const symbol of group) {
        const item = result.get(symbol)
        if (!item?.bars.length) {
          errors.push(`${symbol}:${item?.error ?? 'previous_session_seed_empty'}`)
          continue
        }
        const validated = validatePreviousSessionSeedBars(item.bars, tradeDate, referenceDate, closes.get(symbol)!)
        if (validated.error) errors.push(`${symbol}:${validated.error}`)
        else ready += 1
      }
    } catch (error) {
      const reason = error instanceof Error ? error.message : String(error)
      errors.push(...group.map((symbol) => `${symbol}:${reason}`))
    }
  }
  return { requested: unique.length, ready, errors }
}

export function validateS12DailyPriceDomain(
  barsInput: IntradayRollingBar[],
  referenceDate: string | null,
  referenceClose: number | null,
): S12DailyPriceDomainValidation {
  const bars = [...barsInput].sort((a, b) => a.startMs - b.startMs)
  if (!bars.length) return { bars: [], rejectedReason: 'missing_canonical_daily_rows' }
  if (!referenceDate || referenceClose == null || !Number.isFinite(referenceClose) || referenceClose <= 0) {
    return { bars: [], rejectedReason: 'missing_independent_reference_close' }
  }

  const latest = bars[bars.length - 1]
  if (twDateText(latest.startMs) !== referenceDate) {
    return { bars: [], rejectedReason: 'latest_daily_date_reference_mismatch' }
  }
  const latestRatio = latest.close / referenceClose
  if (latestRatio < 0.8 || latestRatio > 1.2) {
    return { bars: [], rejectedReason: 'latest_daily_close_reference_mismatch' }
  }

  const contiguous: IntradayRollingBar[] = [latest]
  for (let index = bars.length - 2; index >= 0; index -= 1) {
    const current = bars[index]
    const newer = contiguous[0]
    const closeRatio = current.close / newer.close
    const ohlcInDomain = [current.open, current.high, current.low].every((value) => {
      const ratio = value / current.close
      return ratio >= 0.8 && ratio <= 1.2
    })
    if (!ohlcInDomain || closeRatio < 0.8 || closeRatio > 1.2) break
    contiguous.unshift(current)
  }
  return {
    bars: contiguous,
    rejectedReason: contiguous.length < bars.length ? 'older_daily_price_domain_boundary_trimmed' : null,
  }
}

export function rollingBarsToOhlcvRows(tradeDate: string, bars: IntradayRollingBar[]): OhlcvRow[] {
  return bars
    .filter((bar) => (
      Number.isFinite(bar.open) &&
      Number.isFinite(bar.high) &&
      Number.isFinite(bar.low) &&
      Number.isFinite(bar.close) &&
      bar.high >= bar.low
    ))
    .map((bar) => {
      const d = new Date(bar.startMs + 8 * 3600_000)
      return {
        date: tradeDate,
        time: `${String(d.getUTCHours()).padStart(2, '0')}${String(d.getUTCMinutes()).padStart(2, '0')}${String(d.getUTCSeconds()).padStart(2, '0')}`,
        open: bar.open,
        high: bar.high,
        low: bar.low,
        close: bar.close,
        volume: Math.max(0, Number(bar.volume ?? 0)),
      }
    })
}

export async function loadIntradayTechnicalRollingBars(
  env: Bindings,
  symbol: string,
  tradeDate: string,
  currentPrice: number,
  currentTotalVolume: number,
  options: { intervalMs?: number; lookback?: number } = {},
): Promise<IntradayRollingBar[]> {
  const intervalMs = floorRollingBarIntervalMs(Number(options.intervalMs ?? (env as any).INTRADAY_TECHNICAL_BAR_INTERVAL_MS ?? 30_000))
  const defaultLookback = options.lookback ?? Number((env as any).INTRADAY_TECHNICAL_BAR_LOOKBACK ?? 40)
  const lookback = Math.max(6, Math.min(720, Math.floor(Number(defaultLookback))))
  const { results } = await paperDomainDatabase(env).prepare(`
    SELECT created_at, detail_json
      FROM paper_execution_events
     WHERE trade_date = ?
       AND symbol = ?
       AND event_type = 'intraday_technical_decision'
     ORDER BY id DESC
     LIMIT ?
  `).bind(tradeDate, symbol, lookback).all<{ created_at: string | null; detail_json: string | null }>()
  const samples = (results ?? [])
    .map(parseIntradaySnapshotSample)
    .filter((sample): sample is IntradaySnapshotSample => sample != null)
  samples.push({
    startMs: paperExecutionNow(),
    close: currentPrice,
    totalVolume: Math.max(0, currentTotalVolume),
  })
  const bars = samplesToRollingBars(samples, intervalMs)
  return bars.length > 0
    ? bars.slice(-lookback)
    : [{
      startMs: paperExecutionNow(),
      open: currentPrice,
      high: currentPrice,
      low: currentPrice,
      close: currentPrice,
      volume: Math.max(0, currentTotalVolume),
    }]
}

function hasOr15OpeningBars(bars: IntradayRollingBar[], tradeDate: string): boolean {
  const openMs = Date.parse(`${tradeDate}T09:00:00+08:00`)
  const minutes = new Set(bars.map((bar) => bar.startMs))
  const firstMs = minutes.has(openMs) ? openMs : openMs + 60_000
  return Array.from({ length: 15 }, (_, index) => minutes.has(firstMs + index * 60_000)).every(Boolean)
}

function dropUntradedLeadingResearchBars(bars: IntradayRollingBar[], symbol: string, tradeDate: string): IntradayRollingBar[] {
  const ordered = [...bars].sort((a, b) => a.startMs - b.startMs)
  const kept: IntradayRollingBar[] = []
  let droppedCount = 0
  let firstDroppedMs = Infinity
  const recordDrop = (bar: IntradayRollingBar) => {
    droppedCount += 1
    if (Number.isFinite(bar.startMs) && bar.startMs < firstDroppedMs) firstDroppedMs = bar.startMs
  }
  for (const bar of ordered) {
    if (!Number.isFinite(bar.volume) || bar.volume < 0) {
      recordDrop(bar)
      continue
    }
    if (bar.volume > 0) {
      kept.push(bar)
      continue
    }
    const prev = kept[kept.length - 1]
    if (
      prev != null &&
      Number.isFinite(prev.close) &&
      bar.open === prev.close &&
      bar.high === prev.close &&
      bar.low === prev.close &&
      bar.close === prev.close
    ) {
      kept.push(bar)
    } else {
      recordDrop(bar)
    }
  }
  if (droppedCount > 0) {
    const firstHhmm = twHhmm(Number.isFinite(firstDroppedMs) ? firstDroppedMs : null) ?? 'unknown'
    console.warn(`[OR15] dropped ${droppedCount} zero-volume research bar(s) for ${symbol} ${tradeDate} (first=${firstHhmm})`)
  }
  return kept
}

export async function loadOr15ResearchSessionBars(
  env: Bindings,
  symbol: string,
  tradeDate: string,
): Promise<IntradayRollingBar[]> {
  const researchUrl = String(env.S12_RESEARCH_KBARS_URL ?? '').replace(/\/+$/, '')
  const token = String(env.PROXY_SERVICE_TOKEN ?? '').trim()
  if (!researchUrl || !token) throw new Error('or15_research_source_unconfigured')
  const minute = Math.floor(paperExecutionNow() / 60_000)
  // A per-run cache of the research source, never a shared source: the `paper:` prefix keeps it private in the
  // sealed native scope (KV_READ_POLICY), where an unregistered prefix fails the whole run closed. One key per
  // session and symbol, overwritten each minute: a per-minute key would leave one expired row per minute in the
  // sealed state, which carries across sessions.
  const cacheKey = `paper:or15-research-session:${tradeDate}:${symbol}`
  const cached = await env.KV.get(cacheKey)
  if (cached) {
    try {
      const entry = JSON.parse(cached) as { minute?: number; label?: string; bars?: IntradayRollingBar[] }
      // An untagged entry predates start labels; reading it would shift its bars a minute late.
      if (entry?.minute === minute && entry.label === 'start' && Array.isArray(entry.bars)) {
        return dropUntradedLeadingResearchBars(entry.bars, symbol, tradeDate)
      }
    } catch {
      // A malformed cache entry must not prevent a fresh, authoritative read.
    }
  }
  const response = await paperExecutionFetch(
    `${researchUrl}/kbars/${encodeURIComponent(symbol)}?start=${encodeURIComponent(tradeDate)}&end=${encodeURIComponent(tradeDate)}&limit=500`,
    { headers: { Authorization: `Bearer ${token}` }, signal: AbortSignal.timeout(25_000) },
  )
  if (!response.ok) throw new Error(`or15_research_http_${response.status}`)
  const payload = await response.json() as { data?: S12KbarRow[] }
  const rawBars = (Array.isArray(payload.data) ? payload.data : [])
    .map((row): IntradayRollingBar | null => {
      const bar = s12ResearchKbarRowToBar(row)
      if (!bar) return null
      const rawVolume = row.volume == null || row.volume === '' ? Number.NaN : Number(row.volume)
      return { ...bar, volume: rawVolume }
    })
    .filter((bar): bar is IntradayRollingBar => bar != null)
    .filter((bar) => twDateText(bar.startMs) === tradeDate && isTwSessionTime(bar.startMs))
    .sort((a, b) => a.startMs - b.startMs)
  const bars = dropUntradedLeadingResearchBars(rawBars, symbol, tradeDate)
  await env.KV.put(cacheKey, JSON.stringify({ minute, label: 'start', bars }), { expirationTtl: 90 })
  return bars
}

/** Historical tail rebuilt from a successful broker tick query, never from gap guessing. */
export async function loadAtrTickWarmupBars(
  env: Bindings,
  symbol: string,
  tradeDate: string,
  blocks: number = 4,
  minBlocks: number = blocks,
): Promise<IntradayRollingBar[]> {
  if (!Number.isSafeInteger(blocks) || blocks < 1 || blocks > 4
    || !Number.isSafeInteger(minBlocks) || minBlocks < 1 || minBlocks > blocks) {
    throw new Error('atr_tick_warmup_blocks_invalid')
  }
  const researchUrl = String(env.S12_RESEARCH_KBARS_URL ?? '').replace(/\/+$/, '')
  const token = String(env.PROXY_SERVICE_TOKEN ?? '').trim()
  if (!researchUrl || !token) throw new Error('atr_tick_warmup_source_unconfigured')
  const query = blocks === 1
    ? `date=${encodeURIComponent(tradeDate)}`
    : `date=${encodeURIComponent(tradeDate)}&blocks=${blocks}`
  const response = await paperExecutionFetch(
    `${researchUrl}/atr-warmup/${encodeURIComponent(symbol)}?${query}`,
    { headers: { Authorization: `Bearer ${token}` }, signal: AbortSignal.timeout(25_000) },
  )
  if (!response.ok) throw new Error(`atr_tick_warmup_http_${response.status}`)
  const payload = await response.json() as {
    status?: string
    source?: string
    completed_only?: boolean
    blocks?: number
    count?: number
    data?: S12KbarRow[]
  }
  if (payload.status !== 'ok' || payload.source !== 'shioaji_ticks_atr_warmup_v1' || payload.completed_only !== true
    || !Array.isArray(payload.data)) {
    throw new Error('atr_tick_warmup_unverified')
  }
  const requestedRows = 5 * blocks + 1
  const fullBlocksMatch = blocks > 1
    ? payload.blocks === blocks
    : (payload.blocks === undefined || payload.blocks === 1)
  const fullCountMatch = payload.count === undefined || payload.count === requestedRows
  const isFullMatch = fullBlocksMatch && fullCountMatch && payload.data.length === requestedRows
  // SPEC v1.2: when k >= 4 (minBlocks === 1), a legacy research server that ignores `blocks` and
  // returns the exact 6-row legacy contract must remain usable rather than throwing unverified.
  const legacyBlocksMatch = payload.blocks === undefined || payload.blocks === 1
  const legacyCountMatch = payload.count === undefined || payload.count === 6
  const isLegacy1Match = blocks > 1 && minBlocks === 1
    && legacyBlocksMatch && legacyCountMatch && payload.data.length === 6
  if (!isFullMatch && !isLegacy1Match) {
    throw new Error('atr_tick_warmup_unverified')
  }
  const expectedRows = isFullMatch ? requestedRows : 6
  if (payload.data.some(row => ![row.open, row.high, row.low, row.close].every(value => typeof value === 'number' && Number.isFinite(value) && value > 0)
    || typeof row.volume !== 'number' || !Number.isFinite(row.volume) || row.volume < 0
    || Number(row.low) > Math.min(Number(row.open), Number(row.close))
    || Number(row.high) < Math.max(Number(row.open), Number(row.close)))) {
    throw new Error('atr_tick_warmup_ohlcv_invalid')
  }
  // The endpoint keeps SDK end labels (e.g. 13:05..13:25 for blocks=4, 13:20..13:25 for blocks=1); Worker reads start labels.
  const bars = payload.data.map(s12ResearchKbarRowToBar)
  const endMs = Date.parse(`${tradeDate}T13:25:00+08:00`)
  const firstStart = endMs - expectedRows * 60_000
  if (!Number.isFinite(firstStart) || bars.some((bar, index) => bar == null || bar.startMs !== firstStart + index * 60_000)) {
    throw new Error('atr_tick_warmup_minutes_invalid')
  }
  return bars as IntradayRollingBar[]
}

/**
 * KBAR-DIAG-1208: why a swing bar load used streaming or research bars, stored in the entry decision's detail_json.
 * Times are TW HH:MM bar starts. Free-text fields are capped so the JSON stays under SWING_BAR_DIAGNOSTICS_MAX_BYTES.
 */
export interface SwingBarDiagnostics {
  used: 'streaming' | 'research'
  /** 'ok', or the streaming fetch error class. */
  stream_fetch: string
  unusable: string | null
  research_fallback: string | null
  stream_n: number
  stream_first: string | null
  stream_last: string | null
  subscribed_at: string | null
  /** Exclusive end of the minutes that must all be present (last complete 5-minute boundary). */
  complete_until: string
  missing_n: number
  /** At most the first SWING_BAR_DIAGNOSTICS_MISSING_LIST minutes from 09:00 that the check found absent. */
  missing: string[]
  missing_last: string | null
  /** Set once research bars load; null while loading or if the research read throws. */
  research_n: number | null
  research_last: string | null
  /** KBAR-NOTRADE-1208: missing minutes filled as zero-volume bars (streaming kept); 0 when none filled. */
  filled_no_trade_minutes: number
  /** Proven trade-free leading minutes before the first stream trade bar (omitted from bars, never patched). */
  no_trade_leading_n: number
  /** Why a stream with missing minutes was not filled (minutes patched from research); null when no fill was needed or it was accepted. */
  fill_rejected_reason: string | null
  /** Proxy bar-store restore boundary (bars before it were restored after a proxy restart); null when none. */
  restored_until: string | null
  /** Live minutes known to miss ticks (mid-minute subscription start, epoch-gap edges); replaced from research
   *  (listed in patched_minutes_research) unless the stream is proven complete. */
  partial_minutes: string[]
  /** Why the whole day came from research (stream unreachable / unusable / no bars); null while streaming is used. */
  research_whole_day_reason: string | null
  /** Missing minutes (first SWING_BAR_DIAGNOSTICS_MISSING_LIST) taken one by one from research after fill_rejected_reason. */
  patched_minutes_research: string[]
  patched_n: number
  /** Patched minutes filled with a zero-volume flat bar from research (#875). */
  patched_zero_volume_n: number
  /** Missing minutes research lacked too (or research failed); they stay missing. */
  unpatched_n: number
  /** Research read error while patching (the stream is still used). */
  patch_error: string | null
}
export const SWING_BAR_DIAGNOSTICS_MISSING_LIST = 18
export const SWING_BAR_DIAGNOSTICS_MAX_BYTES = 1100

function twHhmm(ms: number | null | undefined): string | null {
  if (ms == null || !Number.isFinite(ms)) return null
  return new Date(ms + TW_OFFSET_MS).toISOString().slice(11, 16)
}

/** Bounded, URL-free text for diagnostics persisted in D1. */
function diagnosticText(value: unknown, max: number): string | null {
  if (value == null) return null
  return String(value).replace(/[a-z][a-z0-9+.-]*:\/\/\S+/gi, '<url>').slice(0, max)
}

function streamFetchErrorClass(error: unknown): string {
  const name = error instanceof Error ? error.name : ''
  const message = error instanceof Error ? error.message : String(error)
  return diagnosticText(name && name !== 'Error' ? `${name}:${message}` : message, 40) ?? 'unknown'
}

type NoTradeProof = { ok: true } | { ok: false; reason: string; flatBefore: number | null }

/**
 * KBAR-NOTRADE-1208: the proxy builds minute bars only from received ticks, so a minute without trades has no bar.
 * Missing minutes are proven trade-free (and become zero-volume bars at the previous close) only when the stream
 * itself shows no tick was lost: the Tick subscription (or, after a proxy restart restored from its bar store, the
 * first subscription of that restore chain) started before 09:00 of the trade date; every live-process bar, the
 * last tick and the subscription share the current broker session epoch (a reconnect bumps the epoch and resets
 * subscribed_at; a process restart loses unpersisted bars and resets subscribed_at; a Tick stream is never
 * resubscribed within one epoch); and all bars' volume (restored + completed + in-progress) equals the last
 * tick's cumulative total_volume. Bar volume and total_volume both come from the same TickSTKv1 (board lots),
 * with no conversion on either side (trial-match/simtrade ticks are excluded on both sides by the proxy). Only
 * missing minutes before the last trade tick's minute can be proven; later ones go to research.
 * When that fails but restored bars add up exactly to the exchange volume through restoredUntil, the minutes before
 * restoredUntil are still proven trade-free (flatBefore); later minutes are patched from research.
 */
function assessNoTradeProof(remote: Awaited<ReturnType<typeof fetchS12ShioajiKbars>> | null,
  missing: number[], tradeDate: string, open: number, completeUntil: number): NoTradeProof {
  if (!remote) return { ok: false, reason: 'stream_unavailable', flatBefore: null }
  if (remote.diagnostics.kbars_unusable_reason != null) return { ok: false, reason: 'stream_unusable', flatBefore: null }
  if (remote.diagnostics.kbars_time_adjustment != null) return { ok: false, reason: 'stream_time_adjusted', flatBefore: null }
  const c = remote.streamContinuity
  if (!c) return { ok: false, reason: 'continuity_missing', flatBefore: null }
  const restoredUntil = Date.parse(c.restored?.restoredUntil ?? '')
  const flatBefore = c.restored && Number.isFinite(restoredUntil)
    && Date.parse(c.restored.originSubscribedAt ?? '') < open
    && c.restored.totalVolumeThrough != null && c.restored.rowsVolume === c.restored.totalVolumeThrough
    && (c.restored.rowsLastMs == null || c.restored.rowsLastMs < restoredUntil) ? restoredUntil : null
  const fail = (reason: string): NoTradeProof => ({ ok: false, reason, flatBefore })
  const startedMs = Date.parse((c.restored ? c.restored.originSubscribedAt : c.subscribedAt) ?? '')
  if (!Number.isFinite(startedMs)) return fail('subscribed_at_missing')
  if (startedMs >= open) return fail('subscribed_late')
  const epoch = c.sessionEpoch
  if (epoch == null || c.subscriptionEpoch == null || c.lastTickEpoch == null || !c.subscriptionGeneration)
    return fail('epoch_missing')
  const [genInstance, genEpoch] = c.subscriptionGeneration.split(':')
  if (c.subscriptionEpoch !== epoch || c.lastTickEpoch !== epoch || genInstance !== c.processInstance
    || genEpoch !== String(epoch) || c.barEpochs.some((e) => e !== epoch)) return fail('epoch_changed')
  if (!c.streamLive) return fail('stream_not_live')
  const lastTickMs = Date.parse(c.lastTickTs ?? '')
  if (!Number.isFinite(lastTickMs) || twDateText(lastTickMs) !== tradeDate) return fail('last_tick_not_today')
  // In-progress bars are excluded from data but counted in pending_volume; they must all lie at/after completeUntil.
  const completedBefore = Date.parse(c.completedBefore ?? '')
  if (!Number.isFinite(completedBefore) || completedBefore < completeUntil) return fail('proxy_behind')
  if (c.truncatedBars !== 0) return fail('bars_truncated')
  const bars = remote.bars
  if (!bars.length) return fail('stream_no_bars')
  const volume = bars.reduce((sum, bar) => sum + bar.volume, 0) + (c.pendingVolume ?? NaN)
  if (c.lastTickTotalVolume == null || volume !== c.lastTickTotalVolume) return fail('volume_mismatch')
  // Volume proves nothing was lost only up to the last trade tick. A minute after it cannot be told apart from a
  // dead Tick stream (BidAsk callbacks may still flow; the execution proxy may not call api.snapshots), so trailing
  // minutes always come from research, one by one.
  const lastTickMinute = Math.floor(lastTickMs / 60_000) * 60_000
  if (missing.some((t) => t > lastTickMinute))
    return { ok: false, reason: 'after_last_trade_unproven', flatBefore: Math.max(flatBefore ?? -Infinity, lastTickMinute) }
  return { ok: true }
}

/**
 * Partial minutes (subscription start, epoch gap edges) are replaced by the research bar of that minute when research
 * has one; otherwise the stream bar stays. Then each missing minute gets, in time order: 'flat' = zero volume at the
 * previous close (needs a previous bar), a research bar of that exact minute, or nothing (stays missing).
 * Other stream minutes are never replaced.
 */
function patchMissingMinutes(bars: IntradayRollingBar[], missing: number[], partial: number[],
  pick: (t: number) => 'flat' | IntradayRollingBar | null, researchAt: (t: number) => IntradayRollingBar | undefined) {
  const replaced = new Map<number, IntradayRollingBar>()
  let researchZeroVolume = 0
  for (const t of partial) {
    const r = researchAt(t)
    if (r) {
      replaced.set(t, r)
      if (r.volume === 0) researchZeroVolume += 1
    }
  }
  const all = [...bars.filter((b) => !replaced.has(b.startMs)), ...replaced.values()].sort((a, b) => a.startMs - b.startMs)
  const out: IntradayRollingBar[] = []
  const flat: number[] = [], research: number[] = [...replaced.keys()], unpatched: number[] = []
  let i = 0
  for (const t of missing) {
    while (i < all.length && all[i].startMs < t) out.push(all[i++])
    let choice = pick(t)
    if (choice === 'flat' && !out.length) choice = null
    if (choice === 'flat') {
      const close = out[out.length - 1].close
      out.push({ startMs: t, open: close, high: close, low: close, close, volume: 0 }); flat.push(t)
    } else if (choice) {
      out.push(choice)
      research.push(t)
      if (choice.volume === 0) researchZeroVolume += 1
    } else unpatched.push(t)
  }
  while (i < all.length) out.push(all[i++])
  return { bars: out, flat, research: research.sort((a, b) => a - b), researchZeroVolume, unpatched }
}

/**
 * Current-session completed OHLCV only; the Paper A entry never loads S12 history.
 * KBAR-NOTRADE-1208 (Wei 12/08): the proxy stream is the primary source and is never swapped out wholesale.
 *  1. No missing minute: the stream as is.
 *  2. Missing minutes the stream proves trade-free (assessNoTradeProof, incl. minutes before a bar-store
 *     restore boundary whose restored bars add up): flat zero-volume bars.
 *  3. Missing minutes otherwise: each missing minute alone is patched with the research bar of that minute;
 *     minutes the stream has are never replaced. Minutes research lacks too stay missing (counted).
 *  4. Research for the whole day only when the stream has no bars for the symbol/date or is unreachable.
 * After a proxy restart the proxy's bar store restores the earlier bars, so step 3 then covers only the lost window.
 */
export async function loadSwingMinuteBars(env: Bindings, symbol: string, tradeDate: string,
  diagnosticsSink?: { current: SwingBarDiagnostics | null }) {
  let fetchError: unknown = null
  const remote = await fetchS12ShioajiKbars(env,symbol,tradeDate).catch((error)=>{ fetchError=error; return null })
  const bars = remote?.diagnostics.kbars_unusable_reason == null ? remote?.bars ?? [] : []
  const open=Date.parse(tradeDate+'T09:00:00+08:00')
  const completeUntil=Math.floor((paperExecutionNow()-open)/300_000)*300_000+open
  const byTime=new Set(bars.map(b=>b.startMs))
  const liveSubscribedAt=remote?.subscribedAt ?? null
  const missing=completeUntil>open
    ? Array.from({length:(completeUntil-open)/60_000},(_,i)=>open+i*60_000).filter(t=>!byTime.has(t)) : []
  const wholeDayReason = !remote ? 'stream_unreachable'
    : remote.diagnostics.kbars_unusable_reason === 'empty_kbars' ? 'stream_no_bars'
    : remote.diagnostics.kbars_unusable_reason != null ? `stream_unusable:${remote.diagnostics.kbars_unusable_reason}`
    : bars.length === 0 ? 'stream_no_bars' : null
  // The minute a Tick subscription starts mid-minute, and the live minutes around an epoch change, miss ticks.
  const subscribedMs=Date.parse(liveSubscribedAt ?? '')
  const partialSet=new Set<number>(remote?.streamContinuity?.epochBoundaryMinutes ?? [])
  if(Number.isFinite(subscribedMs) && subscribedMs>open && subscribedMs%60_000!==0) partialSet.add(Math.floor(subscribedMs/60_000)*60_000)
  const partial=[...partialSet].filter(t=>t>=open && t<completeUntil && byTime.has(t)).sort((a,b)=>a-b)
  const proof: NoTradeProof | null = wholeDayReason == null && (missing.length>0 || partial.length>0)
    ? assessNoTradeProof(remote, missing, tradeDate, open, completeUntil) : null
  const proofFlatBefore = proof == null ? null : 'flatBefore' in proof ? proof.flatBefore ?? -Infinity : Infinity
  // After a proxy restart restored from its bar store, the restore chain's first subscription stands for the
  // opening range only when the restored part is proven (ENTRY-BARS-1203 late-subscribe guard otherwise).
  const origin=remote?.streamContinuity?.restored?.originSubscribedAt
  const subscribedAt=origin && proofFlatBefore != null && proofFlatBefore>=open+15*60_000 ? origin : liveSubscribedAt
  const restoredUntilMs = Date.parse(remote?.streamContinuity?.restored?.restoredUntil ?? '')
  const streamBars=remote?.bars ?? []
  const diagnostics: SwingBarDiagnostics = {
    used: wholeDayReason == null ? 'streaming' : 'research',
    stream_fetch: remote ? 'ok' : streamFetchErrorClass(fetchError),
    unusable: diagnosticText(remote?.diagnostics.kbars_unusable_reason, 24),
    research_fallback: diagnosticText(remote?.diagnostics.kbars_research_fallback_reason, 40),
    stream_n: streamBars.length,
    stream_first: twHhmm(streamBars[0]?.startMs),
    stream_last: twHhmm(streamBars[streamBars.length - 1]?.startMs),
    subscribed_at: diagnosticText(subscribedAt, 32),
    complete_until: twHhmm(completeUntil) ?? 'invalid',
    missing_n: missing.length,
    missing: missing.slice(0, SWING_BAR_DIAGNOSTICS_MISSING_LIST).map(t=>twHhmm(t)!),
    missing_last: twHhmm(missing[missing.length - 1]),
    research_n: null,
    research_last: null,
    restored_until: twHhmm(Number.isFinite(restoredUntilMs) ? restoredUntilMs : null),
    filled_no_trade_minutes: 0,
    no_trade_leading_n: 0,
    fill_rejected_reason: proof && 'reason' in proof ? proof.reason : null,
    research_whole_day_reason: diagnosticText(wholeDayReason, 40),
    partial_minutes: partial.slice(0, SWING_BAR_DIAGNOSTICS_MISSING_LIST).map(t=>twHhmm(t)!),
    patched_minutes_research: [],
    patched_n: 0,
    patched_zero_volume_n: 0,
    unpatched_n: 0,
    patch_error: null,
  }
  if(diagnosticsSink) diagnosticsSink.current=diagnostics
  if(wholeDayReason == null) {
    if(proof == null) return {bars,source:'streaming_start_label',error:null,subscribedAt,provenNoTradeMinutes:[] as number[]}
    const flatBefore = proofFlatBefore!
    const firstBarMs = Math.min(...bars.map(b=>b.startMs))
    // Leading minutes before the first real trade bar are proven trade-free only under the full continuity proof
    // (proof.ok or flatBefore); they emit no bar and never read research.
    const provenNoTradeMinutes = missing.filter(t => t < firstBarMs && t < flatBefore)
    const provenLeadingSet = new Set(provenNoTradeMinutes)
    diagnostics.no_trade_leading_n = provenNoTradeMinutes.length
    const flat = (t: number) => t<flatBefore && t>firstBarMs
    // A proven stream lost nothing, so its partial-looking minutes are complete.
    const partialToPatch = proof.ok ? [] : partial
    const missingToPatch = missing.filter(t => !provenLeadingSet.has(t))
    // Continuity not proven for some minutes: patch only those minutes, one by one, from research.
    const researchByTime=new Map<number, IntradayRollingBar>()
    if(missingToPatch.some(t=>!flat(t)) || partialToPatch.length) {
      try {
        const research = await loadOr15ResearchSessionBars(env,symbol,tradeDate)
        for(const b of research) researchByTime.set(b.startMs,b)
        diagnostics.research_n=research.length
        diagnostics.research_last=twHhmm(research[research.length - 1]?.startMs)
      } catch (error) {
        diagnostics.patch_error=streamFetchErrorClass(error)
      }
    }
    const patched=patchMissingMinutes(bars,missingToPatch,partialToPatch,t=>flat(t) ? 'flat' : researchByTime.get(t) ?? null,
      t=>researchByTime.get(t))
    diagnostics.filled_no_trade_minutes=patched.flat.length
    diagnostics.patched_n=patched.research.length
    diagnostics.patched_zero_volume_n=patched.researchZeroVolume
    diagnostics.unpatched_n=patched.unpatched.length
    diagnostics.patched_minutes_research=patched.research.slice(0, SWING_BAR_DIAGNOSTICS_MISSING_LIST).map(t=>twHhmm(t)!)
    // Fail closed as before when research is needed but unreadable or empty: a stale or holed stream (e.g. no bar
    // since 09:24 at 10:35) must not be assessed as if complete. Research that loads but lacks a minute is used as is.
    if((diagnostics.patch_error || diagnostics.research_n === 0) && patched.unpatched.length)
      throw new Error(`swing_bars_patch_unavailable:${diagnostics.patch_error ?? 'research_empty'}`)
    return {bars:patched.bars,source:'streaming_start_label',error:null,subscribedAt,provenNoTradeMinutes}
  }
  // Research bars arrive start-labelled (converted once at the research boundary).
  // Never infer the label from whether a missing opening minute happens to exist.
  const history=await loadOr15ResearchSessionBars(env,symbol,tradeDate)
  diagnostics.research_n=history.length
  diagnostics.research_last=twHhmm(history[history.length - 1]?.startMs)
  return {bars:history,source:'research_start_label',error:null,subscribedAt,provenNoTradeMinutes:[] as number[]}
}

export async function loadOr15AuthoritativeMinuteBars(
  env: Bindings,
  symbol: string,
  tradeDate: string,
): Promise<{ bars: IntradayRollingBar[]; source: string; error: string | null }> {
  const [canonical, remote] = await Promise.all([
    loadCanonicalIntradayMinuteBars(env, symbol, tradeDate),
    fetchS12ShioajiKbars(env, symbol, tradeDate)
      .then(value => ({ value, error: null as string | null }))
      .catch(error => ({ value: null, error: error instanceof Error ? error.message : String(error) })),
  ])
  const streamingBars = remote.value?.bars.length && remote.value.diagnostics.kbars_unusable_reason == null
    ? mergeS12CurrentSessionBars(canonical.bars, remote.value.bars, [])
    : canonical.bars
  if (hasOr15OpeningBars(streamingBars, tradeDate)) {
    return {
      bars: streamingBars,
      source: remote.value?.bars.length ? 'shioaji_kbars_with_canonical_continuity' : 'canonical_intraday_minute_bars',
      error: canonical.error,
    }
  }
  if (paperExecutionNow() < Date.parse(`${tradeDate}T09:16:00+08:00`)) {
    return {
      bars: streamingBars,
      source: streamingBars.length ? 'incomplete_streaming_session' : 'unavailable',
      error: remote.error ?? remote.value?.diagnostics.kbars_unusable_reason ?? canonical.error,
    }
  }
  try {
    const researchBars = await loadOr15ResearchSessionBars(env, symbol, tradeDate)
    if (hasOr15OpeningBars(researchBars, tradeDate)) {
      return { bars: researchBars, source: 'shioaji_research_current_session', error: null }
    }
  } catch (error) {
    return {
      bars: streamingBars,
      source: streamingBars.length ? 'incomplete_streaming_session' : 'unavailable',
      error: error instanceof Error ? error.message : String(error),
    }
  }
  return {
    bars: streamingBars,
    source: streamingBars.length ? 'incomplete_streaming_session' : 'unavailable',
    error: remote.error ?? remote.value?.diagnostics.kbars_unusable_reason ?? canonical.error,
  }
}

export async function loadS12IntradayBaseBars(
  env: Bindings,
  symbol: string,
  tradeDate: string,
  currentPrice: number,
  currentTotalVolume: number,
): Promise<{
  bars: IntradayRollingBar[]
  fallback15mBars: IntradayRollingBar[]
  fallback4hBars: IntradayRollingBar[]
  fallback1hBars: IntradayRollingBar[]
  fallbackDailyBars: IntradayRollingBar[]
  source: S12BaseBarSource
  diagnostics: S12BaseBarDiagnostics
}> {
  const [eventBars, previousDaily, canonicalMinuteBars] = await Promise.all([
    loadIntradayTechnicalRollingBars(
      env,
      symbol,
      tradeDate,
      currentPrice,
      currentTotalVolume,
      {
        intervalMs: optionalPositiveNumber((env as any).S12_INTRADAY_BASE_BAR_INTERVAL_MS, 60_000),
        lookback: optionalPositiveNumber((env as any).S12_INTRADAY_BAR_LOOKBACK, 720),
      },
    ),
    loadPreviousTradingDayContext(env, symbol, tradeDate),
    loadCanonicalIntradayMinuteBars(env, symbol, tradeDate),
  ])
  const previousSeed = await loadPreviousSessionSeedBars(
    env, symbol, tradeDate, previousDaily.referenceDate, previousDaily.referenceClose,
  )
  let diagnostics: S12BaseBarDiagnostics = {
    raw_kbars_count: 0,
    parsed_kbars_count: 0,
    invalid_kbars_count: 0,
    event_bars_count: eventBars.length,
    base_bars_count: eventBars.length,
    kbars_first_tw: null,
    kbars_last_tw: null,
    kbars_min_interval_ms: null,
    kbars_granularity: 'empty',
    kbars_unusable_reason: 'not_loaded',
    kbars_time_adjustment: null,
    kbars_raw_first_tw: null,
    kbars_raw_last_tw: null,
    kbars_raw_session_count: 0,
    kbars_shifted_session_count: 0,
    kbars_normalized_session_count: 0,
    kbars_filtered_count: 0,
    kbars_filtered_outside_trade_date_count: 0,
    kbars_filtered_outside_session_count: 0,
    previous_4h_fallback_loaded: false,
    previous_4h_reference_date: null,
    previous_4h_reference_close: null,
    previous_daily_context_loaded: previousDaily.bars.length > 0,
    previous_daily_context_date: previousDaily.referenceDate,
    previous_daily_raw_close: previousDaily.referenceClose,
    previous_daily_context_row_count: previousDaily.bars.length,
    previous_daily_context_rejected_reason: previousDaily.rejectedReason,
    previous_daily_context_source: 'canonical_market_daily.raw_ohlcv.namespace_safe_v1',
    previous_session_kbars_count: previousSeed.bars.length,
    previous_session_kbars_date: previousSeed.bars.length ? previousDaily.referenceDate : null,
    previous_session_kbars_first_tw: twTimeText(previousSeed.bars[0]?.startMs),
    previous_session_kbars_last_tw: twTimeText(previousSeed.bars[previousSeed.bars.length - 1]?.startMs),
    previous_session_seed_source: previousSeed.source,
    previous_session_seed_error: previousSeed.error,
    kbars_error: null,
    canonical_minute_bars_count: canonicalMinuteBars.bars.length,
    canonical_minute_bars_latest_tw: twTimeText(canonicalMinuteBars.bars[canonicalMinuteBars.bars.length - 1]?.startMs),
    canonical_minute_bars_appended: 0,
    canonical_minute_bar_continuity_restored: false,
    canonical_minute_bar_error: canonicalMinuteBars.error,
  }
  let previousSessionBars: IntradayRollingBar[] = previousSeed.bars
  try {
    const kbars = await fetchS12ShioajiKbars(env, symbol, tradeDate)
    if (kbars.previousSessionBars.length > 0) previousSessionBars = kbars.previousSessionBars
    diagnostics = {
      ...diagnostics,
      ...kbars.diagnostics,
      previous_session_kbars_count: previousSessionBars.length,
      previous_session_kbars_date: previousSessionBars.length ? previousDaily.referenceDate : null,
      previous_session_kbars_first_tw: twTimeText(previousSessionBars[0]?.startMs),
      previous_session_kbars_last_tw: twTimeText(previousSessionBars[previousSessionBars.length - 1]?.startMs),
    }
    if (kbars.bars.length > 0 && diagnostics.kbars_unusable_reason == null) {
      const latestPersistedMs = canonicalMinuteBars.bars[canonicalMinuteBars.bars.length - 1]?.startMs ?? null
      // intraday_minute_bars rows are stamped as streaming-accumulator bars. Research bars (today after 15:30)
      // are another source: appending them after the last streaming minute would leave a row whose label
      // depends on which Worker version wrote it, so only the streaming accumulator persists.
      const persistence = String(kbars.diagnostics.kbars_provider ?? '').startsWith('shioaji_streaming_tick_accumulator')
        ? await appendCanonicalIntradayMinuteBars(env, symbol, tradeDate, kbars.bars, latestPersistedMs)
        : { appended: 0, error: null }
      const bars = mergeS12CurrentSessionBars(canonicalMinuteBars.bars, kbars.bars, eventBars)
      const continuityRestored = canonicalMinuteBars.bars.some((bar) => (
        kbars.bars.length === 0 || bar.startMs < kbars.bars[0].startMs
      ))
      return {
        bars,
        fallback15mBars: previousSessionBars,
        fallback4hBars: [],
        fallback1hBars: previousSessionBars,
        fallbackDailyBars: previousDaily.bars,
        source: 'shioaji_kbars_usable',
        diagnostics: {
          ...diagnostics,
          base_bars_count: bars.length,
          canonical_minute_bars_appended: persistence.appended,
          canonical_minute_bar_continuity_restored: continuityRestored,
          canonical_minute_bar_error: persistence.error ?? canonicalMinuteBars.error,
        },
      }
    }
  } catch (error) {
    diagnostics = {
      ...diagnostics,
      kbars_error: error instanceof Error ? error.message : String(error),
      kbars_unusable_reason: 'kbars_fetch_error',
    }
    console.warn(`[S12] kbars unavailable for ${symbol}: ${error instanceof Error ? error.message : String(error)}`)
  }
  if (canonicalMinuteBars.bars.length > 0) {
    const bars = mergeS12CurrentSessionBars(canonicalMinuteBars.bars, [], eventBars)
    return {
      bars,
      fallback15mBars: previousSessionBars,
      fallback4hBars: [],
      fallback1hBars: previousSessionBars,
      fallbackDailyBars: previousDaily.bars,
      source: 'canonical_minute_bar_continuity',
      diagnostics: {
        ...diagnostics,
        base_bars_count: bars.length,
        canonical_minute_bar_continuity_restored: true,
      },
    }
  }
  return {
    bars: eventBars,
    fallback15mBars: previousSessionBars,
    fallback4hBars: [],
    fallback1hBars: previousSessionBars,
    fallbackDailyBars: previousDaily.bars,
    source: diagnostics.raw_kbars_count > 0
      ? 'shioaji_kbars_unusable_fallback_event_history'
      : 'event_history_only',
    diagnostics: {
      ...diagnostics,
      base_bars_count: eventBars.length,
    },
  }
}

export async function loadS12HistoricalReplayBars(
  env: Bindings,
  symbol: string,
  tradeDate: string,
  options: { researchTimeoutMs?: number; researchBarsOverride?: S12ResearchBarsOverride } = {},
): Promise<{
  bars: IntradayRollingBar[]
  fallback15mBars: IntradayRollingBar[]
  fallback4hBars: IntradayRollingBar[]
  fallback1hBars: IntradayRollingBar[]
  fallbackDailyBars: IntradayRollingBar[]
  diagnostics: S12BaseBarDiagnostics
}> {
  const previousDaily = await loadPreviousTradingDayContext(env, symbol, tradeDate)
  let diagnostics: S12BaseBarDiagnostics = {
    raw_kbars_count: 0,
    parsed_kbars_count: 0,
    invalid_kbars_count: 0,
    event_bars_count: 0,
    base_bars_count: 0,
    kbars_first_tw: null,
    kbars_last_tw: null,
    kbars_min_interval_ms: null,
    kbars_granularity: 'empty',
    kbars_unusable_reason: 'not_loaded',
    kbars_time_adjustment: null,
    kbars_raw_first_tw: null,
    kbars_raw_last_tw: null,
    kbars_raw_session_count: 0,
    kbars_shifted_session_count: 0,
    kbars_normalized_session_count: 0,
    kbars_filtered_count: 0,
    kbars_filtered_outside_trade_date_count: 0,
    kbars_filtered_outside_session_count: 0,
    previous_4h_fallback_loaded: false,
    previous_4h_reference_date: null,
    previous_4h_reference_close: null,
    previous_daily_context_loaded: previousDaily.bars.length > 0,
    previous_daily_context_date: previousDaily.referenceDate,
    previous_daily_raw_close: previousDaily.referenceClose,
    previous_daily_context_row_count: previousDaily.bars.length,
    previous_daily_context_rejected_reason: previousDaily.rejectedReason,
    previous_daily_context_source: 'canonical_market_daily.raw_ohlcv.namespace_safe_v1',
    previous_session_kbars_count: 0,
    previous_session_kbars_date: null,
    previous_session_kbars_first_tw: null,
    previous_session_kbars_last_tw: null,
    kbars_error: null,
  }
  try {
    const kbars = await fetchS12ShioajiKbars(env, symbol, tradeDate, options)
    diagnostics = {
      ...diagnostics,
      ...kbars.diagnostics,
      base_bars_count: kbars.diagnostics.kbars_unusable_reason == null ? kbars.bars.length : 0,
    }
    return {
      bars: kbars.diagnostics.kbars_unusable_reason == null ? kbars.bars : [],
      fallback15mBars: kbars.previousSessionBars,
      fallback4hBars: [],
      fallback1hBars: kbars.previousSessionBars,
      fallbackDailyBars: previousDaily.bars,
      diagnostics,
    }
  } catch (error) {
    return {
      bars: [],
      fallback15mBars: [],
      fallback4hBars: [],
      fallback1hBars: [],
      fallbackDailyBars: previousDaily.bars,
      diagnostics: {
        ...diagnostics,
        kbars_error: error instanceof Error ? error.message : String(error),
        kbars_unusable_reason: 'kbars_fetch_error',
      },
    }
  }
}

export async function loadS12HistoricalReplayLifecycleBars(
  env: Bindings,
  symbol: string,
  entryDate: string,
  maxSessions = 5,
  maxAvailableDate = '9999-12-31',
  options: { researchTimeoutMs?: number } = {},
): Promise<{
  bars: IntradayRollingBar[]
  fallback15mBars: IntradayRollingBar[]
  fallback4hBars: IntradayRollingBar[]
  fallback1hBars: IntradayRollingBar[]
  fallbackDailyBars: IntradayRollingBar[]
  diagnostics: S12BaseBarDiagnostics
}> {
  const sessionLimit = Math.max(1, Math.min(10, Math.floor(maxSessions)))
  const replayIdentity = (await loadCoreStockIdentitiesBySymbols(env, [symbol])).get(symbol) ?? null
  const { results } = replayIdentity
    ? await databaseForDataDomain(env, 'market').prepare(`
        SELECT DISTINCT date(date) AS session_date
          FROM stock_prices
         WHERE stock_id = ?
           AND date(date) >= date(?)
           AND date(date) <= date(?)
           AND open IS NOT NULL
           AND high IS NOT NULL
           AND low IS NOT NULL
           AND close IS NOT NULL
         ORDER BY date(date) ASC
         LIMIT ?
      `).bind(replayIdentity.id, entryDate, maxAvailableDate, sessionLimit).all<{ session_date?: string | null }>()
    : { results: [] as Array<{ session_date?: string | null }> }
  const sessionDates = (results ?? [])
    .map((row) => String(row.session_date ?? '').slice(0, 10))
    .filter((value) => /^\d{4}-\d{2}-\d{2}$/.test(value))
  if (!sessionDates.includes(entryDate)) sessionDates.unshift(entryDate)

  const requestedSessionDates = sessionDates.slice(0, sessionLimit)
  const loadedByDate = new Map<string, Awaited<ReturnType<typeof loadS12HistoricalReplayBars>>>()
  let terminalDataSourceReason: string | null = null
  // Load newest first and sequentially. A successful research artifact contains
  // the preceding seven calendar days, so older sessions can reuse R2 instead
  // of issuing five concurrent broker queries for one replay candidate.
  for (const sessionDate of [...requestedSessionDates].reverse()) {
    const loaded = await loadS12HistoricalReplayBars(env, symbol, sessionDate, options)
    loadedByDate.set(sessionDate, loaded)
    terminalDataSourceReason = terminalDataSourceReason
      ?? s12ResearchTerminalDataSourceReason(loaded.diagnostics)
    if (terminalDataSourceReason) break
  }
  const loadedSessions = requestedSessionDates
    .filter((sessionDate) => loadedByDate.has(sessionDate))
    .map((sessionDate) => ({ sessionDate, loaded: loadedByDate.get(sessionDate)! }))
  const first = loadedSessions[0]?.loaded ?? await loadS12HistoricalReplayBars(env, symbol, entryDate, options)
  const barsByStart = new Map<number, IntradayRollingBar>()
  const completeSessionDates: string[] = []
  for (const session of loadedSessions) {
    const sessionBars = session.loaded.bars.filter((bar) => twDateText(bar.startMs) === session.sessionDate)
    if (sessionBars.length > 0) completeSessionDates.push(session.sessionDate)
    for (const bar of session.loaded.bars) barsByStart.set(bar.startMs, bar)
  }
  const bars = [...barsByStart.values()].sort((left, right) => left.startMs - right.startMs)
  return {
    bars,
    fallback15mBars: first.fallback15mBars,
    fallback4hBars: first.fallback4hBars,
    fallback1hBars: first.fallback1hBars,
    fallbackDailyBars: first.fallbackDailyBars,
    diagnostics: {
      ...first.diagnostics,
      kbars_error: terminalDataSourceReason ?? first.diagnostics.kbars_error,
      base_bars_count: bars.length,
      lifecycle_requested_session_dates: requestedSessionDates.join(','),
      lifecycle_requested_session_count: requestedSessionDates.length,
      lifecycle_session_dates: completeSessionDates.join(','),
      lifecycle_session_count: completeSessionDates.length,
      lifecycle_missing_session_dates: requestedSessionDates
        .filter((sessionDate) => !completeSessionDates.includes(sessionDate))
        .join(','),
      lifecycle_horizon_sessions: sessionLimit,
      lifecycle_contract: 'next_session_entry_then_multisession_canonical_exit',
    },
  }
}

// ── Card #955 Batch 955-ng (P2 market+core Phase 1): PG-native SQL (additive; D1 unchanged) ──

export const LOAD_CANONICAL_INTRADAY_MINUTE_BARS_PG_SQL = `
SELECT minute_start, open, high, low, close, volume
  FROM market.intraday_minute_bars
 WHERE trade_date = $1
   AND symbol = $2
 ORDER BY minute_start ASC
`.trim()

export const APPEND_CANONICAL_INTRADAY_MINUTE_BAR_PG_SQL = `
INSERT INTO market.intraday_minute_bars
  (trade_date, symbol, minute_start, open, high, low, close, volume, source)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, 'shioaji_streaming_tick_accumulator')
ON CONFLICT (trade_date, symbol, minute_start) DO NOTHING
`.trim()

export const LOAD_CACHED_S12_RESEARCH_BARS_PG_SQL = `
SELECT r2_key, checksum, schema_version, business_date
  FROM ops.run_artifacts
 WHERE domain = $1
   AND business_date >= $2
   AND business_date <= left(sv_compat.sqlite_datetime($3, '+7 days'), 10)
   AND producer_run_id ILIKE $4
   AND status = 'ready'
   AND schema_version = $5
 ORDER BY business_date ASC, created_at DESC, artifact_id ASC
 LIMIT 1
`.trim()

export const LOAD_PREVIOUS_TRADING_DAY_CANONICAL_PG_SQL = `
WITH candidate_rows AS (
  SELECT cmd.date, cmd.open, cmd.high, cmd.low, cmd.close,
         cmd.close AS raw_close, cmd.volume, cmd.source, cmd.created_at,
         0 AS identifier_namespace_rank
    FROM market.canonical_market_daily cmd
   WHERE cmd.stock_id = $1
     AND cmd.date < $2
     AND cmd.open IS NOT NULL AND cmd.high IS NOT NULL
     AND cmd.low IS NOT NULL AND cmd.close IS NOT NULL
  UNION ALL
  SELECT cmd.date, cmd.open, cmd.high, cmd.low, cmd.close,
         cmd.close AS raw_close, cmd.volume, cmd.source, cmd.created_at,
         1 AS identifier_namespace_rank
    FROM market.canonical_market_daily cmd
   WHERE cmd.stock_id = $3
     AND cmd.date < $4
     AND $5 = 0
     AND cmd.open IS NOT NULL AND cmd.high IS NOT NULL
     AND cmd.low IS NOT NULL AND cmd.close IS NOT NULL
),
ranked AS (
  SELECT date, open, high, low, close, raw_close, volume, identifier_namespace_rank,
         ROW_NUMBER() OVER (
           PARTITION BY date
           ORDER BY identifier_namespace_rank ASC,
                    CASE WHEN source ILIKE 'finlab%' THEN 0 ELSE 1 END ASC,
                    created_at DESC,
                    source ASC
         ) AS source_rank
    FROM candidate_rows
)
SELECT date, open, high, low, close, raw_close, volume
  FROM ranked
 WHERE source_rank = 1
 ORDER BY date DESC
 LIMIT 120
`.trim()

export const LOAD_PREVIOUS_TRADING_DAY_RAW_REFERENCE_PG_SQL = `
SELECT date, close
  FROM market.stock_prices
 WHERE stock_id = $1
   AND date < $2
   AND close IS NOT NULL
 ORDER BY date DESC
 LIMIT 1
`.trim()

export const LOAD_INTRADAY_TECHNICAL_ROLLING_BARS_PG_SQL = `
SELECT created_at, detail_json
  FROM paper.paper_execution_events
 WHERE trade_date = $1
   AND symbol = $2
   AND event_type = 'intraday_technical_decision'
 ORDER BY id DESC
 LIMIT $3
`.trim()

export const LOAD_S12_LIFECYCLE_SESSION_DATES_PG_SQL = `
SELECT DISTINCT sv_compat.sqlite_date(date) AS session_date
  FROM market.stock_prices
 WHERE stock_id = $1
   AND sv_compat.sqlite_date(date) >= sv_compat.sqlite_date($2)
   AND sv_compat.sqlite_date(date) <= sv_compat.sqlite_date($3)
   AND open IS NOT NULL
   AND high IS NOT NULL
   AND low IS NOT NULL
   AND close IS NOT NULL
 ORDER BY session_date ASC
 LIMIT $4
`.trim()
