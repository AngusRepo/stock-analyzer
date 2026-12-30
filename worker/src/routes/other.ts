import { buildDailyFunnelLayers, buildFinalSignalLayer, type StageReasonRow } from '../lib/dailyFunnelSummary'
import {
  ARCHIVED_STATUS_LABEL,
  loadDrainedDatasetArchiveStatus,
  loadMarketDatasetArchiveStatus,
  sanitizeDailyRecommendationAuditFields,
} from '../lib/retentionArchivedDisplay'
import { Hono } from 'hono'
import {
  formatPremarketMissingSourcesLabel,
  readPremarketMissingSourcesRecord,
} from '../lib/premarketOptionalSources'
import {
  readPremarketRestrictionsDeadlineState,
  readPremarketRestrictionsHaltRun,
} from '../lib/tradingRestrictions'
import { paperExecutionNow } from '../lib/paperExecutionScope'

import { d1SafeInChunks } from '../lib/d1BindChunks'
import { loadCoreStockIdentitiesByIds, loadMarketPriceHistoryBySymbols } from '../lib/stockIdentityMarketBridge'
import {
  DEFAULT_STRATEGY_SPECS,
  STRATEGY_FORMAL_LABELER_VERSIONS,
} from '../lib/strategySpec'

// ── 安全的 ID 解析（parseInt NaN 防護）─────────────────────────────────────
function parseId(s: string | undefined | null): number | null {
  const n = parseInt(s ?? '')
  return isNaN(n) || n <= 0 ? null : n
}
function parsePosInt(s: string | undefined | null, fallback: number): number {
  const n = parseInt(s ?? '')
  return isNaN(n) || n <= 0 ? fallback : n
}
function decodeXmlEntities(value: string): string {
  return value
    .replace(/<!\[CDATA\[([\s\S]*?)\]\]>/g, '$1')
    .replace(/&amp;/g, '&')
    .replace(/&lt;/g, '<')
    .replace(/&gt;/g, '>')
    .replace(/&quot;/g, '"')
    .replace(/&#39;/g, "'")
    .replace(/&nbsp;/g, ' ')
    .trim()
}
function extractXmlTag(item: string, tag: string): string {
  const match = item.match(new RegExp(`<${tag}[^>]*>([\\s\\S]*?)<\\/${tag}>`, 'i'))
  return match ? decodeXmlEntities(match[1]) : ''
}
function parseRssItems(xml: string, source: string, limit: number) {
  return Array.from(xml.matchAll(/<item\b[\s\S]*?<\/item>/gi))
    .slice(0, limit)
    .map((match) => {
      const raw = match[0]
      const title = extractXmlTag(raw, 'title')
      const url = extractXmlTag(raw, 'link')
      const publishedAt = extractXmlTag(raw, 'pubDate') || extractXmlTag(raw, 'published')
      const publishedDate = publishedAt ? new Date(publishedAt) : null
      const summary = extractXmlTag(raw, 'description').replace(/<[^>]+>/g, '').slice(0, 180)
      return {
        source,
        title,
        url,
        published_at: publishedDate && Number.isFinite(publishedDate.getTime()) ? publishedDate.toISOString() : null,
        summary,
      }
    })
    .filter((item) => item.title && item.url)
}
function stripNewsHtml(value: unknown): string {
  return decodeXmlEntities(String(value ?? ''))
    .replace(/<[^>]+>/g, ' ')
    .replace(/\s+/g, ' ')
    .trim()
}
async function fetchCnyesStockNews(limit: number) {
  try {
    const url = `https://api.cnyes.com/media/api/v1/newslist/category/tw_stock?limit=${Math.max(limit * 6, 12)}`
    const res = await fetch(url, {
      headers: {
        Accept: 'application/json',
        'User-Agent': 'StockVisionBot/1.0 (+https://stockvision)',
      },
    })
    if (!res.ok) throw new Error(`cnyes_http_${res.status}`)
    const body = await res.json() as any
    const rows = Array.isArray(body?.items?.data) ? body.items.data : []
    return rows
      .map((row: any) => {
        const newsId = row?.newsId ?? row?.id
        const publishedAt = Number(row?.publishAt ?? row?.publishedAt)
        return {
          source: '鉅亨網',
          title: String(row?.title ?? row?.summary ?? '').trim(),
          url: newsId ? `https://news.cnyes.com/news/id/${newsId}` : null,
          published_at: Number.isFinite(publishedAt) ? new Date(publishedAt * 1000).toISOString() : null,
          summary: stripNewsHtml(row?.summary ?? row?.content).slice(0, 180),
        }
      })
      .filter((item: any) => item.title && item.url)
      .filter(isStockMarketNews)
      .slice(0, limit)
  } catch (e) {
    console.warn('[market/news] Cnyes API failed:', e)
    return []
  }
}
const STOCK_NEWS_PATTERN = /股票|台股|股市|上市|上櫃|櫃買|個股|類股|股價|收盤|開盤|盤中|盤後|外資|投信|自營商|三大法人|成交量|融資|融券|台積電|鴻海|聯發科|電子股|金融股|權值股|ETF|除權息|營收|法說|財報|殖利率|現金股利|當沖|期貨|台指期/i
function isStockMarketNews(item: { title?: string | null; summary?: string | null; url?: string | null }): boolean {
  const text = `${item.title ?? ''} ${item.summary ?? ''}`
  return STOCK_NEWS_PATTERN.test(text)
}
function vixLevelFromValue(vix: number | null): string {
  if (vix == null) return 'unknown'
  if (vix < 15) return 'low'
  if (vix < 20) return 'normal'
  if (vix < 30) return 'elevated'
  if (vix < 40) return 'high'
  return 'extreme'
}
async function fetchYahooCloses(symbol: string, range = '3mo'): Promise<number[]> {
  try {
    const url = `https://query1.finance.yahoo.com/v8/finance/chart/${encodeURIComponent(symbol)}?interval=1d&range=${range}`
    const res = await fetch(url, { headers: { 'User-Agent': 'Mozilla/5.0' } })
    if (!res.ok) return []
    const json = await res.json() as any
    return (json.chart?.result?.[0]?.indicators?.quote?.[0]?.close ?? [])
      .map((v: unknown) => Number(v))
      .filter((v: number) => Number.isFinite(v) && v > 0)
  } catch {
    return []
  }
}
function annualizedVolPct(closes: number[]): number | null {
  if (closes.length < 22) return null
  const last = closes.slice(-21)
  const returns = last.slice(1).map((close, index) => Math.log(close / last[index]))
  const mean = returns.reduce((sum, value) => sum + value, 0) / returns.length
  const variance = returns.reduce((sum, value) => sum + Math.pow(value - mean, 2), 0) / Math.max(1, returns.length - 1)
  return Math.round(Math.sqrt(variance) * Math.sqrt(252) * 1000) / 10
}
// The level Paper buys/halts use (riskChain → P3), not the factor packet level; null only if it cannot be built.
function loadRuntimeMarketRisk(env: Bindings) {
  // One clock for the runtime's decision date and the display's awaiting check.
  const computedAt = new Date().toISOString()
  return getRiskConfig(env.KV)
    .then(riskConfig => resolveCanonicalMarketRisk({
      core: databaseForDataDomain(env, 'core'),
      market: databaseForDataDomain(env, 'market'),
    }, env.KV, riskConfig))
    .then(context => runtimeMarketRiskDisplay(context, computedAt))
    .catch((error) => {
      console.warn('[market/risk] canonical runtime level failed', error)
      return null
    })
}

async function buildMarketRiskFallback(env: Bindings, reason: string) {
  const [vixCloses, twiiCloses, runtimeRisk] = await Promise.all([
    fetchYahooCloses('^VIX', '5d'),
    fetchYahooCloses('^TWII', '3mo'),
    loadRuntimeMarketRisk(env),
  ])
  const vix = vixCloses.length ? Math.round(vixCloses[vixCloses.length - 1] * 10) / 10 : null
  const twiiVol20 = annualizedVolPct(twiiCloses)
  return {
    date: new Date().toISOString().slice(0, 10),
    vix,
    vixLevel: vixLevelFromValue(vix),
    twiiClose: twiiCloses.length ? Math.round(twiiCloses[twiiCloses.length - 1] * 100) / 100 : null,
    twiiVol20,
    twiiMa20: null,
    twiiBias: null,
    foreignConsecutiveSell: null,
    foreignNet5d: null,
    marginRatio: null,
    limitDownCount: null,
    limitDownPct: null,
    // No market_risk row: score and level are unknown, never a placeholder value.
    riskScore: null,
    riskLevel: null,
    riskOwner: 'market_risk_unavailable',
    riskStatus: 'unavailable',
    riskUnavailableReason: reason,
    runtimeRisk,
    // The reason stays in riskUnavailableReason (admin-only); the public summary never carries a raw error.
    riskSummary: '市場風險資料暫時讀不到，暫以 Yahoo VIX／加權指數 20 日波動率顯示。',
    calculatedAt: new Date().toISOString(),
    contextFactors: [],
    usMarketSignal: null,
    globalEventContext: {
      source: 'gdelt_events',
      provider: 'GDELT',
      status: 'missing',
      label: '尚未匯入',
      date: null,
      eventCount: 0,
      sourceQuality: null,
      entityConfidence: null,
      decisionEffect: 'risk_context_only',
      allowedUse: 'shadow_global_event_context',
      events: [],
      missingReason: 'market_risk_fallback',
    },
    fearGreedIndex: {
      schemaVersion: 'stockvision_fear_greed_v1',
      date: new Date().toISOString().slice(0, 10),
      score: null,
      label: '待匯入',
      source: 'local_fallback',
      methodology: '0=恐懼、100=貪婪；有效因子等權平均，缺資料因子不硬補。',
      factors: [],
      missingFactors: ['market_risk_empty'],
    },
    hedgeSentiment: {
      schemaVersion: 'stockvision_hedge_sentiment_v1',
      date: new Date().toISOString().slice(0, 10),
      score: null,
      label: '待匯入',
      source: 'local_fallback',
      methodology: '0=低避險、100=高避險；PCR、大戶部位、外資5日流、波動、信用利差、美元避險有效因子等權平均。',
      factors: [],
    },
    hedgeSentimentFactors: [],
  }
}

import type { Bindings, Variables } from '../types'
import { databaseForDataDomain } from '../lib/dataDomainRegistry'
import { optionalLegacyDatabase } from '../lib/legacyDatabase'
import { PIT_FACTOR_MAX_SYMBOLS, loadPitFactorFlowMap } from '../lib/pitFactorFlowMap'
import { authMiddleware, adminMiddleware, requireAdminOrServiceToken } from '../lib/auth'
import { publicMarketRisk } from '../lib/marketRiskPublic'
import { readStaleWhileRevalidate, readThroughWorkerCache, requestWaitUntil, shouldBypassWorkerReadCache, workerReadCacheHeaders, workerReadCacheKey } from '../lib/workerReadCache'
import { hydratePredictionRows, manualPredictionForecastData } from '../lib/predictionsRunContract'
import { rateLimitMiddleware } from '../lib/rateLimit'
import { withCache, TTL } from '../lib/cache'
import { fetchAndStoreStockData } from './stocks'
import { computeAndStoreIndicators } from '../lib/technicalIndicators'
import {
  buildHardGateSummary,
  buildSparseAllocationSummary,
  buildMlDiagnostics,
  buildMlVoteSummary,
  compactRecommendationForCard,
  DIRECT_ALPHA_VOTE_MODEL_NAMES,
  parsePredictionForecastData,
  resolveMlVoteSummary,
} from '../lib/recommendationContext'
import { getTradingConfig } from '../lib/tradingConfig'
import {
  CONFIDENCE_SORT_MODES,
  confidenceForSymbol,
  loadConfidenceContext,
  parseConfidenceSort,
  sortRecommendationsByConfidence,
} from '../lib/recommendationConfidence'
import { classifyBoard, resolveRecommendationGovernance } from '../lib/boardTradability'
import { summarizeScreenerFunnelRows, summarizeStrategyPortfolioIntelligenceHealth } from '../lib/screenerFunnelEvidence'
import { resolveRecommendationFunnelRun } from '../lib/recommendationFunnelRun'
import { FunnelArchiveReader, isAuditPointerEvidence, visitArchivedFunnelEvidence } from '../lib/screenerEvidenceResolver'
import { loadFunnelStageStrategyRows } from '../lib/funnelStageStrategyRows'
import { readMarketRegimeState } from '../lib/marketRegimeState'
import { loadMarketRegimeFactorPacket } from '../lib/marketRegimeFactorPacket'
import { resolveCanonicalMarketRisk } from '../lib/marketRiskRuntime'
import { getRiskConfig } from '../lib/riskConfig'
import { runtimeMarketRiskDisplay } from '../lib/marketRiskDisplay'
import { readDailyRecommendationPredictions, readPredictionTradeHistory } from '../lib/retentionPredictionsReader'
import { buildMarketOptimisticOutlook } from '../lib/marketOutlook'
import { loadRecommendationEvidenceLinks } from '../lib/recommendationEvidenceLinks'
import { SCORE_V2_VERSION } from '../lib/scoreV2Taxonomy'
import { getAdaptiveParamsForRegime } from '../lib/adaptiveConfig'
import { fetchTaifexDayClose, fetchTaifexNightClose } from '../lib/twseApi'
import { finLabRegimeContextD1CategoryScope, finLabRegimeContextScopePredicate } from '../lib/finlabSourceContract'
import { readUsdTwdRate, resolveUsdTwd } from '../lib/usdTwdRate'
import {
  CREDIT_D1_LOOKBACK_DAYS,
  CREDIT_FRED_FAILED_PREFIX,
  CREDIT_HY_OAS_SOURCE_FRED_API,
  CREDIT_PROXY_SOURCE_YAHOO,
  formatCreditProxyText,
  readCreditHyOas,
  readCreditProxy,
  resolveCreditStress, resolveLatestDueCreditTradingDate,
  shiftIsoDate,
} from '../lib/creditSpreadFree'
import { STOCKVISION_BOT_USER_AGENT } from '../lib/httpUserAgent'

// ════════════════════════════════════════════════════════════════════════════
// MARKET routes
// ════════════════════════════════════════════════════════════════════════════
export const market = new Hono<{ Bindings: Bindings; Variables: Variables }>()

type MarketSeriesCandidate = {
  sql: string
  binds?: unknown[]
  source: string
}

type MarketSeriesPoint = {
  date: string
  close: number
  // Source-reported move; futures quote it against the prior settlement price, not the prior close.
  reportedChange?: number | null
  reportedChangePct?: number | null
}

function numberOrNull(value: unknown): number | null {
  if (value == null || value === '') return null
  const n = typeof value === 'number' ? value : Number(value)
  return Number.isFinite(n) ? n : null
}

function formatTaipeiIsoDate(date: Date): string {
  const parts = new Intl.DateTimeFormat('en-US', {
    timeZone: 'Asia/Taipei',
    year: 'numeric',
    month: '2-digit',
    day: '2-digit',
  }).formatToParts(new Date())
  const year = parts.find((part) => part.type === 'year')?.value ?? '1970'
  const month = parts.find((part) => part.type === 'month')?.value ?? '01'
  const day = parts.find((part) => part.type === 'day')?.value ?? '01'
  return `${year}-${month}-${day}`
}

function taipeiIsoDate(): string {
  return formatTaipeiIsoDate(new Date())
}

function taipeiIsoDateMinusDays(daysBack: number): string {
  const todayStartTw = new Date(`${taipeiIsoDate()}T00:00:00+08:00`)
  return formatTaipeiIsoDate(new Date(todayStartTw.getTime() - daysBack * 86400_000))
}

function parseOfficialNumber(value: unknown): number | null {
  const text = String(value ?? '').replace(/,/g, '').trim()
  if (!text || text === '-') return null
  const n = Number(text)
  return Number.isFinite(n) ? n : null
}

function parseOfficialDate(value: unknown): string | null {
  const text = String(value ?? '').trim()
  const slash = text.match(/^(\d{2,4})\/(\d{1,2})\/(\d{1,2})$/)
  if (slash) {
    let year = Number(slash[1])
    if (year < 1911) year += 1911
    return `${year.toString().padStart(4, '0')}-${slash[2].padStart(2, '0')}-${slash[3].padStart(2, '0')}`
  }
  const compact = text.match(/^(\d{4})(\d{2})(\d{2})$/)
  if (compact) return `${compact[1]}-${compact[2]}-${compact[3]}`
  return null
}

function buildIndexSnapshot(
  symbol: string,
  name: string,
  points: MarketSeriesPoint[],
  source: string,
) {
  const byDate = new Map<string, MarketSeriesPoint>()
  for (const point of points) {
    if (Number.isFinite(point.close)) byDate.set(point.date, point)
  }
  const series = [...byDate.values()]
    .sort((a, b) => a.date.localeCompare(b.date))
    .slice(-30)
  const latest = series.at(-1)
  const current = latest?.close ?? null
  const date = latest?.date ?? null
  const prev = series.length >= 2 ? series.at(-2)?.close ?? null : null
  const reportedChange = numberOrNull(latest?.reportedChange)
  const reportedChangePct = numberOrNull(latest?.reportedChangePct)
  const hasReported = reportedChange != null && reportedChangePct != null
  const change = hasReported ? reportedChange : current != null && prev != null ? current - prev : null
  const changePct = hasReported ? reportedChangePct : current != null && prev ? (change! / prev) * 100 : null

  return {
    symbol,
    name,
    current: current == null ? null : Math.round(current * 100) / 100,
    change: change == null ? null : Math.round(change * 100) / 100,
    changePct: changePct == null ? null : Math.round(changePct * 100) / 100,
    date,
    source,
    status: current == null ? 'missing_finlab_source' : 'ok',
    history: series.map((point) => ({ date: point.date, close: Math.round(point.close * 100) / 100 })),
  }
}

function twiiCanonicalSourceRank(source: string): number {
  if (source === 'finlab.taiex_total_index') return 0
  if (source === 'twse.mi_5mins_hist.official') return 1
  return 2
}

async function loadCanonicalTwiiSeries(db: D1Database) {
  try {
    const { results } = await db.prepare(
      `SELECT date, close, source
       FROM canonical_market_index_daily
       WHERE symbol IN ('TWII', 'TAIEX')
         AND source IN ('finlab.taiex_total_index', 'twse.mi_5mins_hist.official')
         AND close > 1000
         AND close < 100000
       ORDER BY date DESC
       LIMIT 90`
    ).all<any>()

    const byDate = new Map<string, { date: string; close: number; source: string }>()
    for (const row of results ?? []) {
      const date = String(row.date ?? '').slice(0, 10)
      const close = numberOrNull(row.close)
      const source = String(row.source ?? '')
      if (!date || close == null) continue
      const previous = byDate.get(date)
      if (!previous || twiiCanonicalSourceRank(source) < twiiCanonicalSourceRank(previous.source)) {
        byDate.set(date, { date, close, source })
      }
    }

    const points = [...byDate.values()].map(({ date, close }) => ({ date, close }))
    return buildIndexSnapshot(
      'TWII',
      '加權指數',
      points,
      'canonical_market_index_daily FinLab primary + TWSE official date fallback',
    )
  } catch (e) {
    console.warn('[market/indices] canonical TWII series failed', e)
    return buildIndexSnapshot('TWII', '加權指數', [], 'canonical_market_index_daily TWII source missing')
  }
}

async function loadFinlabSeries(
  db: D1Database,
  symbol: string,
  name: string,
  candidates: MarketSeriesCandidate[],
) {
  let fallbackSnapshot: ReturnType<typeof buildIndexSnapshot> | null = null
  for (const candidate of candidates) {
    try {
      const query = db.prepare(candidate.sql)
      const result = candidate.binds?.length
        ? await query.bind(...candidate.binds).all<any>()
        : await query.all<any>()
      const points = (result.results ?? [])
        .map((row: any): MarketSeriesPoint | null => {
          const date = String(row.date ?? row.trading_date ?? row.data_date ?? '').slice(0, 10)
          const close = numberOrNull(row.close ?? row.value ?? row.current ?? row.price)
          return date && close != null
            ? { date, close, reportedChange: numberOrNull(row.change), reportedChangePct: numberOrNull(row.change_pct) }
            : null
        })
        .filter((point): point is MarketSeriesPoint => Boolean(point))

      if (points.length > 0) {
        const snapshot = buildIndexSnapshot(symbol, name, points, candidate.source)
        if (!fallbackSnapshot) fallbackSnapshot = snapshot
        if (snapshot.history.length >= 2 && snapshot.change != null) return snapshot
      }
    } catch (e) {
      console.warn(`[market/indices] FinLab candidate skipped for ${symbol}: ${candidate.source}`, e)
    }
  }

  return fallbackSnapshot ?? buildIndexSnapshot(symbol, name, [], `FinLab source missing: ${candidates.map((item) => item.source).join(' / ')}`)
}

async function fetchTwseTaiexOfficialPoints(queryIsoDate: string): Promise<MarketSeriesPoint[]> {
  const queryDate = queryIsoDate.replace(/-/g, '')
  const res = await fetch(`https://www.twse.com.tw/rwd/zh/TAIEX/MI_5MINS_HIST?date=${queryDate}&response=json`, {
    headers: { Accept: 'application/json', 'User-Agent': STOCKVISION_BOT_USER_AGENT },
  })
  if (!res.ok) return []
  const body = await res.json() as any
  const rows = Array.isArray(body?.data) ? body.data : []
  return rows
    .map((row: any) => {
      if (!Array.isArray(row) || row.length < 5) return null
      const date = parseOfficialDate(row[0])
      const close = parseOfficialNumber(row[4])
      return date && close != null ? { date, close } : null
    })
    .filter((point: MarketSeriesPoint | null): point is MarketSeriesPoint => Boolean(point))
}

async function fetchTwseTaiexOfficialSeries() {
  try {
    const dates = Array.from({ length: 11 }, (_, daysBack) => taipeiIsoDateMinusDays(daysBack))
    const groups = await Promise.all(dates.map((date) => fetchTwseTaiexOfficialPoints(date).catch(() => [])))
    const points = groups.flat()
    return buildIndexSnapshot('TWII', '加權指數', points, 'TWSE MI_5MINS_HIST official')
  } catch (e) {
    console.warn('[market/indices] TWSE MI_5MINS_HIST fallback failed', e)
    return missingMaterializationSnapshot('TWII', '加權指數', 'TWSE MI_5MINS_HIST official')
  }
}

function hasMarketSeriesData(snapshot: any): boolean {
  return numberOrNull(snapshot?.current) != null
}

function hasMarketSeriesDelta(snapshot: any): boolean {
  return hasMarketSeriesData(snapshot) &&
    numberOrNull(snapshot?.change) != null &&
    numberOrNull(snapshot?.changePct ?? snapshot?.change_pct) != null
}

function normalizeMarketSeriesDate(value: unknown): string {
  const raw = String(value ?? '').trim()
  const compact = raw.match(/^(\d{4})(\d{2})(\d{2})$/)
  if (compact) return `${compact[1]}-${compact[2]}-${compact[3]}`
  return raw.slice(0, 10)
}

function chooseBestMarketSeries(primary: any, fallbacks: any[]): any {
  const candidates = [primary, ...fallbacks].filter((snapshot) => hasMarketSeriesData(snapshot))
  if (!candidates.length) return primary
  const withDelta = candidates.filter((snapshot) => hasMarketSeriesDelta(snapshot))
  const pool = withDelta.length ? withDelta : candidates
  return pool.sort((a, b) => {
    const dateCompare = normalizeMarketSeriesDate(b?.date).localeCompare(normalizeMarketSeriesDate(a?.date))
    if (dateCompare !== 0) return dateCompare
    return marketSeriesFreshnessRank(b) - marketSeriesFreshnessRank(a)
  })[0] ?? primary
}

function marketSeriesFreshnessRank(snapshot: any): number {
  const source = String(snapshot?.source ?? '')
  if (source.includes('TAIFEX MIS')) return 2
  if (snapshot?.time) return 1
  return 0
}

function percentChange(current: number | null, previous: number | null): number | null {
  if (current == null || previous == null || previous === 0) return null
  return Math.round(((current - previous) / previous) * 10_000) / 100
}

const LISTED_OTC_SCOPE = {
  label: '上市櫃，不含興櫃',
  marketSegment: 'LISTED_OTC',
  includesListed: true,
  includesOtc: true,
  includesEmerging: false,
}

const TRACKED_UNIVERSE_SCOPE = {
  label: '追蹤股票池，不含興櫃',
  marketSegment: 'TRACKED_LISTED_OTC',
  includesListed: true,
  includesOtc: true,
  includesEmerging: false,
}

function missingMaterializationSnapshot(symbol: string, name: string, source: string) {
  return {
    symbol,
    name,
    current: null,
    change: null,
    changePct: null,
    source,
    status: 'finlab_not_materialized',
    history: [],
  }
}

async function loadMarketRiskTwiiSeries(db: D1Database) {
  try {
    const { results } = await db.prepare(
      `SELECT date, twii_close AS close
       FROM market_risk
       WHERE twii_close IS NOT NULL
       ORDER BY date DESC
       LIMIT 30`
    ).all<any>()
    const points = (results ?? [])
      .map((row: any) => {
        const date = String(row.date ?? '').slice(0, 10)
        const close = numberOrNull(row.close)
        return date && close != null ? { date, close } : null
      })
      .filter((point): point is MarketSeriesPoint => Boolean(point))
    return buildIndexSnapshot('TWII', '加權指數', points, 'FinLab canonical market_risk.twii_close')
  } catch (e) {
    console.warn('[market/indices] market_risk.twii_close fallback failed', e)
    return missingMaterializationSnapshot('TWII', '加權指數', 'FinLab canonical market_risk.twii_close')
  }
}

async function loadCanonicalMarketOverview(db: D1Database) {
  try {
    const row = await db.prepare(
      `WITH ordered_dates AS (
       SELECT date
       FROM canonical_market_daily
       WHERE market_segment = 'LISTED_OTC'
       GROUP BY date
       ORDER BY date DESC
       LIMIT 2
       ),
       latest_date AS (
         SELECT MAX(date) AS date FROM ordered_dates
       ),
       previous_date AS (
         SELECT MIN(date) AS date FROM ordered_dates
       ),
       joined_rows AS (
         SELECT
           cur.date,
           cur.stock_id,
           cur.close,
           prev.close AS prev_close,
           cur.volume,
           cur.value
         FROM canonical_market_daily cur
         JOIN latest_date ld ON cur.date = ld.date
         LEFT JOIN canonical_market_daily prev
           ON prev.stock_id = cur.stock_id
          AND prev.date = (SELECT date FROM previous_date)
          AND prev.market_segment = cur.market_segment
         WHERE cur.close IS NOT NULL
           AND cur.market_segment = 'LISTED_OTC'
       )
       SELECT
         (SELECT date FROM latest_date) AS date,
         SUM(CASE WHEN prev_close IS NOT NULL AND close > prev_close THEN 1 ELSE 0 END) AS advance_count,
         SUM(CASE WHEN prev_close IS NOT NULL AND close = prev_close THEN 1 ELSE 0 END) AS unchanged_count,
         SUM(CASE WHEN prev_close IS NOT NULL AND close < prev_close THEN 1 ELSE 0 END) AS decline_count,
         COUNT(CASE WHEN prev_close IS NOT NULL THEN 1 END) AS compared_count,
         SUM(COALESCE(volume, 0)) AS market_volume,
         SUM(COALESCE(value, 0)) AS market_value
       FROM joined_rows`
    ).first<any>()
    if (!row?.date) return null

    return {
      breadthSnapshot: {
        date: row.date,
        advance_count: numberOrNull(row.advance_count),
        unchanged_count: numberOrNull(row.unchanged_count),
        decline_count: numberOrNull(row.decline_count),
        compared_count: numberOrNull(row.compared_count),
        source: 'canonical_market_daily.finlab.price',
        scope: LISTED_OTC_SCOPE,
      },
      marketStats: {
        date: row.date,
        volume: numberOrNull(row.market_volume),
        amount: numberOrNull(row.market_value),
        comparedCount: numberOrNull(row.compared_count),
        source: 'canonical_market_daily.finlab.price',
        scope: LISTED_OTC_SCOPE,
        unit: {
          volume: 'shares',
          amount: 'TWD',
        },
      },
    }
  } catch (e) {
    console.warn('[market/risk] canonical_market_daily overview failed', e)
    return null
  }
}

async function loadCanonicalCreditTrading(db: D1Database) {
  const summary = await loadMarketSummaryCreditTrading(db)
  if (summary) {
    const canonicalChip = await loadCanonicalChipCreditTrading(db)
    return mergeCreditTradingSummaryWithCanonicalEstimate(summary, canonicalChip)
  }
  const canonicalChip = await loadCanonicalChipCreditTrading(db)
  if (canonicalChip) return canonicalChip
  return loadLegacyMarginDataCreditTrading(db)
}

function mergeCreditTradingSummaryWithCanonicalEstimate(summary: any, canonicalChip: any | null) {
  if (!canonicalChip || canonicalChip.date !== summary.date) return summary
  const merged = { ...summary }
  if (merged.estimatedMarginPositionValue == null && canonicalChip.estimatedMarginPositionValue != null) {
    merged.estimatedMarginPositionValue = canonicalChip.estimatedMarginPositionValue
    merged.estimatedMarginPositionValueChangePct = canonicalChip.estimatedMarginPositionValueChangePct ?? null
  }
  if (merged.estimatedShortPositionValue == null && canonicalChip.estimatedShortPositionValue != null) {
    merged.estimatedShortPositionValue = canonicalChip.estimatedShortPositionValue
    merged.estimatedShortPositionValueChangePct = canonicalChip.estimatedShortPositionValueChangePct ?? null
  }
  if (merged.marginBalanceUnits == null && canonicalChip.marginBalanceUnits != null) {
    merged.marginBalanceUnits = canonicalChip.marginBalanceUnits
  }
  if (merged.shortBalanceUnits == null && canonicalChip.shortBalanceUnits != null) {
    merged.shortBalanceUnits = canonicalChip.shortBalanceUnits
  }
  if (canonicalChip.pricedCount != null) merged.pricedCount = canonicalChip.pricedCount
  merged.source = `${summary.source};${canonicalChip.source}:estimated_value`
  merged.valueMethod = `${summary.valueMethod}+canonical_chip_estimated_value`
  return merged
}

async function loadMarketSummaryCreditTrading(db: D1Database) {
  try {
    const { results } = await db.prepare(
      `WITH ordered_dates AS (
         SELECT date
         FROM canonical_market_summary_daily
         WHERE UPPER(COALESCE(market_segment, '')) IN ('LISTED', 'OTC', 'LISTED_OTC', 'ALL')
           AND (
             margin_balance_value IS NOT NULL
             OR margin_balance_units IS NOT NULL
             OR short_balance_units IS NOT NULL
           )
         GROUP BY date
         ORDER BY date DESC
         LIMIT 2
       ),
       scoped AS (
         SELECT s.*,
                CASE WHEN s.market_segment = 'ALL' THEN 1 ELSE 0 END AS is_all
         FROM canonical_market_summary_daily s
         JOIN ordered_dates d ON s.date = d.date
         WHERE UPPER(COALESCE(s.market_segment, '')) IN ('LISTED', 'OTC', 'LISTED_OTC', 'ALL')
       ),
       mode AS (
         SELECT
           date,
           MAX(CASE WHEN is_all = 1 AND (
             margin_balance_value IS NOT NULL
             OR margin_balance_units IS NOT NULL
             OR short_balance_units IS NOT NULL
           ) THEN 1 ELSE 0 END) AS has_all_credit
         FROM scoped
         GROUP BY date
       )
       SELECT
         s.date,
         SUM(CASE WHEN m.has_all_credit = 1 AND s.market_segment <> 'ALL' THEN NULL ELSE s.margin_balance_value END) AS margin_balance_value,
         SUM(CASE WHEN m.has_all_credit = 1 AND s.market_segment <> 'ALL' THEN NULL ELSE s.margin_balance_units END) AS margin_balance_units,
         SUM(CASE WHEN m.has_all_credit = 1 AND s.market_segment <> 'ALL' THEN NULL ELSE s.short_balance_units END) AS short_balance_units,
         AVG(CASE WHEN m.has_all_credit = 1 AND s.market_segment <> 'ALL' THEN NULL ELSE s.margin_balance_change_pct END) AS margin_balance_change_pct,
         AVG(CASE WHEN m.has_all_credit = 1 AND s.market_segment <> 'ALL' THEN NULL ELSE s.short_balance_change_pct END) AS short_balance_change_pct,
         COUNT(*) AS coverage_count,
         GROUP_CONCAT(DISTINCT s.source) AS sources
       FROM scoped s
       JOIN mode m ON m.date = s.date
       GROUP BY s.date
       ORDER BY s.date DESC`
    ).all<any>()
    const latest = results?.[0]
    const previous = results?.[1]
    if (!latest?.date) return null
    const marginBalanceValue = numberOrNull(latest.margin_balance_value)
    const marginBalanceUnits = numberOrNull(latest.margin_balance_units)
    const shortBalanceUnits = numberOrNull(latest.short_balance_units)
    const previousMarginBalanceValue = numberOrNull(previous?.margin_balance_value)
    const previousMarginBalanceUnits = numberOrNull(previous?.margin_balance_units)
    const previousShortBalanceUnits = numberOrNull(previous?.short_balance_units)
    return {
      date: latest.date,
      marginBalance: marginBalanceValue ?? marginBalanceUnits,
      marginBalanceValue,
      marginBalanceUnits,
      marginBalanceUnit: marginBalanceValue != null ? 'TWD' : 'lots',
      shortBalance: shortBalanceUnits,
      shortBalanceUnits,
      shortBalanceValue: null,
      marginBalanceChangePct: numberOrNull(latest.margin_balance_change_pct)
        ?? percentChange(marginBalanceValue ?? marginBalanceUnits, previousMarginBalanceValue ?? previousMarginBalanceUnits),
      shortBalanceChangePct: numberOrNull(latest.short_balance_change_pct) ?? percentChange(shortBalanceUnits, previousShortBalanceUnits),
      maintenanceRate: null,
      coverageCount: numberOrNull(latest.coverage_count),
      source: `canonical_market_summary_daily:${latest.sources ?? 'market_summary'}`,
      scope: LISTED_OTC_SCOPE,
      valueMethod: marginBalanceValue != null ? 'official_market_summary' : 'official_units',
    }
  } catch (e) {
    console.warn('[market/risk] canonical_market_summary_daily credit trading failed', e)
    return null
  }
}

async function loadLegacyMarginDataCreditTrading(db: D1Database) {
  try {
    const { results } = await db.prepare(
      `WITH ordered_dates AS (
         SELECT date
         FROM margin_data
         GROUP BY date
         ORDER BY date DESC
         LIMIT 2
       )
       SELECT
         m.date,
         SUM(COALESCE(m.margin_balance, 0)) AS margin_balance_units,
         SUM(COALESCE(m.short_balance, 0)) AS short_balance_units,
         COUNT(*) AS coverage_count
       FROM margin_data m
       JOIN ordered_dates d ON m.date = d.date
       GROUP BY m.date
       ORDER BY m.date DESC`
    ).all<any>()
    const latest = results?.[0]
    const previous = results?.[1]
    if (!latest?.date) return null
    const marginBalanceUnits = numberOrNull(latest.margin_balance_units)
    const shortBalanceUnits = numberOrNull(latest.short_balance_units)
    const previousMarginBalanceUnits = numberOrNull(previous?.margin_balance_units)
    const previousShortBalanceUnits = numberOrNull(previous?.short_balance_units)
    return {
      date: latest.date,
      marginBalance: marginBalanceUnits,
      marginBalanceValue: null,
      marginBalanceUnits,
      marginBalanceUnit: 'lots',
      shortBalance: shortBalanceUnits,
      shortBalanceUnits,
      shortBalanceValue: null,
      marginBalanceChangePct: percentChange(marginBalanceUnits, previousMarginBalanceUnits),
      shortBalanceChangePct: percentChange(shortBalanceUnits, previousShortBalanceUnits),
      maintenanceRate: null,
      coverageCount: numberOrNull(latest.coverage_count),
      source: 'margin_data.legacy_serving_table',
      scope: TRACKED_UNIVERSE_SCOPE,
      valueMethod: 'tracked_universe_units',
    }
  } catch (e) {
    console.warn('[market/risk] margin_data credit trading failed', e)
    return null
  }
}

async function loadCanonicalChipCreditTrading(db: D1Database) {
  try {
    const { results } = await db.prepare(
      `WITH ordered_dates AS (
         SELECT date
         FROM canonical_chip_daily
         WHERE market_segment = 'LISTED_OTC'
         GROUP BY date
         ORDER BY date DESC
         LIMIT 2
       )
       SELECT
         c.date,
         SUM(COALESCE(c.margin_balance, 0)) AS margin_balance,
         SUM(COALESCE(c.short_balance, 0)) AS short_balance,
         SUM(CASE WHEN p.close IS NOT NULL THEN COALESCE(c.margin_balance, 0) * p.close * 1000 ELSE NULL END) AS estimated_margin_position_value,
         SUM(CASE WHEN p.close IS NOT NULL THEN COALESCE(c.short_balance, 0) * p.close * 1000 ELSE NULL END) AS estimated_short_position_value,
         COUNT(*) AS coverage_count,
         SUM(CASE WHEN p.close IS NOT NULL THEN 1 ELSE 0 END) AS priced_count
       FROM canonical_chip_daily c
       JOIN ordered_dates d ON c.date = d.date
       LEFT JOIN canonical_market_daily p
         ON p.stock_id = c.stock_id
        AND p.date = c.date
        AND p.market_segment = 'LISTED_OTC'
        AND p.source = 'finlab.price'
       WHERE c.market_segment = 'LISTED_OTC'
       GROUP BY c.date
       ORDER BY c.date DESC`
    ).all<any>()
    const latest = results?.[0]
    const previous = results?.[1]
    if (!latest?.date) return null
    const marginBalance = numberOrNull(latest.margin_balance)
    const shortBalance = numberOrNull(latest.short_balance)
    const estimatedMarginPositionValue = numberOrNull(latest.estimated_margin_position_value)
    const estimatedShortPositionValue = numberOrNull(latest.estimated_short_position_value)
    const previousMarginBalance = numberOrNull(previous?.margin_balance)
    const previousShortBalance = numberOrNull(previous?.short_balance)
    const previousEstimatedMarginPositionValue = numberOrNull(previous?.estimated_margin_position_value)
    const previousEstimatedShortPositionValue = numberOrNull(previous?.estimated_short_position_value)
    return {
      date: latest.date,
      marginBalance,
      shortBalance,
      marginBalanceValue: null,
      marginBalanceUnits: marginBalance,
      marginBalanceUnit: 'lots',
      shortBalanceUnits: shortBalance,
      shortBalanceValue: null,
      estimatedMarginPositionValue,
      estimatedShortPositionValue,
      marginBalanceChangePct: percentChange(marginBalance, previousMarginBalance),
      shortBalanceChangePct: percentChange(shortBalance, previousShortBalance),
      estimatedMarginPositionValueChangePct: percentChange(estimatedMarginPositionValue, previousEstimatedMarginPositionValue),
      estimatedShortPositionValueChangePct: percentChange(estimatedShortPositionValue, previousEstimatedShortPositionValue),
      maintenanceRate: null,
      coverageCount: numberOrNull(latest.coverage_count),
      pricedCount: numberOrNull(latest.priced_count),
      source: 'canonical_chip_daily.finlab.margin_transactions',
      scope: LISTED_OTC_SCOPE,
      valueMethod: 'official_units_pending_market_summary_value',
    }
  } catch (e) {
    console.warn('[market/risk] canonical_chip_daily credit trading failed', e)
    return null
  }
}

async function loadCanonicalInstitutionalFlows(db: D1Database) {
  try {
    const row = await db.prepare(
      `WITH latest_date AS (
         SELECT MAX(date) AS date
         FROM canonical_institutional_amount_daily
         WHERE UPPER(COALESCE(market_segment, '')) NOT IN ('EMERGING', 'ROTC', 'ESB')
       )
       SELECT
         (SELECT date FROM latest_date) AS date,
         SUM(CASE WHEN investor = 'foreign' THEN net_amount ELSE 0 END) / 100000000.0 AS foreign_net,
         SUM(CASE WHEN investor = 'trust' THEN net_amount ELSE 0 END) / 100000000.0 AS trust_net,
         SUM(CASE WHEN investor IN ('dealer', 'dealer_self', 'dealer_hedge') THEN net_amount ELSE 0 END) / 100000000.0 AS dealer_net,
         SUM(CASE WHEN investor IN ('foreign', 'trust', 'dealer', 'dealer_self', 'dealer_hedge') THEN net_amount ELSE 0 END) / 100000000.0 AS total_net,
         COUNT(*) AS row_count
       FROM canonical_institutional_amount_daily
       WHERE date = (SELECT date FROM latest_date)
         AND UPPER(COALESCE(market_segment, '')) NOT IN ('EMERGING', 'ROTC', 'ESB')`
    ).first<any>()
    if (!row?.date) return null
    return {
      date: row.date,
      foreignNet: numberOrNull(row.foreign_net),
      trustNet: numberOrNull(row.trust_net),
      dealerNet: numberOrNull(row.dealer_net),
      totalNet: numberOrNull(row.total_net),
      rowCount: numberOrNull(row.row_count),
      source: 'canonical_institutional_amount_daily.finlab.institutional_investors_trading_all_market_summary',
      scope: LISTED_OTC_SCOPE,
    }
  } catch (e) {
    console.warn('[market/risk] canonical_institutional_amount_daily flows failed', e)
    return null
  }
}

async function loadLatestUsMarketSignal(db: D1Database) {
  try {
    const row = await db.prepare(
      `SELECT date, sox_return, gspc_return, dxy_return, hy_spread, hy_spread_chg, vix_close, sentiment
       FROM us_market_signals
       ORDER BY date DESC
       LIMIT 1`
    ).first<any>()
    if (!row?.date) return null
    return {
      date: String(row.date ?? '').slice(0, 10),
      soxReturn: numberOrNull(row.sox_return),
      gspcReturn: numberOrNull(row.gspc_return),
      dxyReturn: numberOrNull(row.dxy_return),
      hySpread: numberOrNull(row.hy_spread),
      hySpreadChange: numberOrNull(row.hy_spread_chg),
      vixClose: numberOrNull(row.vix_close),
      sentiment: row.sentiment == null ? null : String(row.sentiment),
      source: 'us_market_signals',
    }
  } catch (e) {
    console.warn('[market/risk] us_market_signals failed', e)
    return null
  }
}

export async function loadRecentUsHySpread(db: D1Database, cutoffDate: string) {
  try {
    const row = await db.prepare(
      `SELECT date, hy_spread, hy_spread_chg
       FROM us_market_signals
       WHERE date >= ? AND hy_spread IS NOT NULL
       ORDER BY date DESC
       LIMIT 1`
    ).bind(cutoffDate).first<any>()
    if (!row?.date) return null
    const hySpread = numberOrNull(row.hy_spread)
    if (hySpread == null) return null
    return {
      date: String(row.date).slice(0, 10),
      hySpread,
      hySpreadChange: numberOrNull(row.hy_spread_chg),
      source: 'us_market_signals.hy_spread',
    }
  } catch (e) {
    console.warn('[market/risk] us_market_signals recent hy_spread lookup failed', e)
    return null
  }
}

function parseJsonStringArray(value: unknown): string[] {
  if (Array.isArray(value)) return value.map(String).filter(Boolean)
  if (typeof value !== 'string' || !value.trim()) return []
  try {
    const parsed = JSON.parse(value)
    return Array.isArray(parsed) ? parsed.map(String).filter(Boolean) : []
  } catch {
    return []
  }
}

export const GDELT_GLOBAL_EVENT_CONTEXT_SQL = `
  SELECT source_kind, title, source_url, published_at, themes_json, symbols_json,
         allowed_use, decision_effect, source_quality_score, entity_linking_confidence
    FROM external_evidence_items
   WHERE source_id = 'gdelt_events'
     AND +accepted = 1
     AND source_kind <> 'global_event_graph_status'
     AND published_at >= ?
   ORDER BY published_at DESC
   LIMIT 6
`

export const GDELT_GLOBAL_EVENT_QUALITY_STATUS_SQL = `
  SELECT freshness_status, as_of_date, metrics_json
    FROM source_quality_metrics
   WHERE source = 'gdelt_events'
     AND dataset = 'global_event_pressure'
   ORDER BY as_of_date DESC
   LIMIT 1
`

export async function loadGdeltGlobalEventContext(db: D1Database, nowMs = Date.now()) {
  try {
    const cutoffDate = new Date(nowMs - 14 * 24 * 60 * 60 * 1000).toISOString().slice(0, 10)
    const [{ results }, qualityRow] = await Promise.all([
      db.prepare(GDELT_GLOBAL_EVENT_CONTEXT_SQL).bind(cutoffDate).all<any>(),
      db.prepare(GDELT_GLOBAL_EVENT_QUALITY_STATUS_SQL).first<any>().catch(() => null),
    ])
    const rows = (results ?? []).map((row: any) => ({
      title: String(row.title ?? '').trim(),
      url: String(row.source_url ?? '').trim(),
      publishedAt: String(row.published_at ?? '').slice(0, 19),
      sourceKind: String(row.source_kind ?? 'global_event_graph'),
      allowedUse: String(row.allowed_use ?? 'shadow_global_event_context'),
      decisionEffect: String(row.decision_effect ?? 'risk_context_only'),
      sourceQuality: numberOrNull(row.source_quality_score),
      entityConfidence: numberOrNull(row.entity_linking_confidence),
      themes: parseJsonStringArray(row.themes_json).slice(0, 4),
      symbols: parseJsonStringArray(row.symbols_json).slice(0, 4),
    })).filter((row) => row.title)

    let metrics: Record<string, any> = {}
    if (typeof qualityRow?.metrics_json === 'string' && qualityRow.metrics_json.trim()) {
      try {
        const parsed = JSON.parse(qualityRow.metrics_json)
        if (parsed && typeof parsed === 'object') metrics = parsed
      } catch {
        metrics = {}
      }
    }
    const freshness = String(qualityRow?.freshness_status ?? '')
    const rootCause = String(metrics.root_cause ?? '')
    const qualityFetchFailed = freshness === 'fetch_failed' || /fetch_failed/i.test(rootCause)
    const qualityAsOfDate = typeof qualityRow?.as_of_date === 'string' && qualityRow.as_of_date.trim()
      ? qualityRow.as_of_date.trim().slice(0, 10)
      : null
    const failureReason = typeof metrics.reason === 'string' && metrics.reason.trim()
      ? metrics.reason.trim().slice(0, 200)
      : (rootCause || 'gdelt_fetch_failed')

    if (!rows.length) {
      if (qualityFetchFailed) {
        return {
          source: 'gdelt_events',
          provider: 'GDELT',
          status: 'fetch_failed',
          label: '讀取失敗',
          date: qualityAsOfDate,
          stale: false,
          staleEventsDate: null,
          eventCount: 0,
          sourceQuality: null,
          entityConfidence: null,
          decisionEffect: 'risk_context_only',
          allowedUse: 'shadow_global_event_context',
          events: [],
          missingReason: failureReason,
        }
      }
      return {
        source: 'gdelt_events',
        provider: 'GDELT',
        status: 'missing',
        label: '尚未匯入',
        date: null,
        stale: false,
        staleEventsDate: null,
        eventCount: 0,
        sourceQuality: null,
        entityConfidence: null,
        decisionEffect: 'risk_context_only',
        allowedUse: 'shadow_global_event_context',
        events: [],
        missingReason: 'no_accepted_gdelt_events_last_14d',
      }
    }

    const sourceQuality = averageNumbers(rows.map((row) => row.sourceQuality))
    const entityConfidence = averageNumbers(rows.map((row) => row.entityConfidence))
    const latest = rows[0]
    const latestEventDate = latest?.publishedAt?.slice(0, 10) ?? null
    if (qualityFetchFailed && (!latestEventDate || (qualityAsOfDate != null && qualityAsOfDate >= latestEventDate))) {
      return {
        source: 'gdelt_events',
        provider: 'GDELT',
        status: 'fetch_failed',
        label: '讀取失敗',
        date: qualityAsOfDate ?? latestEventDate,
        stale: true,
        staleEventsDate: latestEventDate,
        eventCount: rows.length,
        sourceQuality,
        entityConfidence,
        decisionEffect: 'risk_context_only',
        allowedUse: 'shadow_global_event_context',
        events: rows,
        missingReason: failureReason,
      }
    }
    const label = sourceQuality == null
      ? '全球事件脈絡'
      : sourceQuality >= 0.65
        ? '高品質事件脈絡'
        : sourceQuality >= 0.4
          ? '中等品質事件脈絡'
          : '低品質事件脈絡'

    return {
      source: 'gdelt_events',
      provider: 'GDELT',
      status: 'ok',
      label,
      date: latestEventDate,
      stale: false,
      staleEventsDate: null,
      eventCount: rows.length,
      sourceQuality,
      entityConfidence,
      decisionEffect: 'risk_context_only',
      allowedUse: 'shadow_global_event_context',
      events: rows,
      missingReason: null,
    }
  } catch (e) {
    console.warn('[market/risk] gdelt global event context failed', e)
    return {
      source: 'gdelt_events',
      provider: 'GDELT',
      status: 'unavailable',
      label: '尚未匯入',
      date: null,
      eventCount: 0,
      sourceQuality: null,
      entityConfidence: null,
      decisionEffect: 'risk_context_only',
      allowedUse: 'shadow_global_event_context',
      events: [],
      missingReason: 'external_evidence_items_unavailable',
    }
  }
}

function clamp100(value: number): number {
  return Math.max(0, Math.min(100, Math.round(value)))
}

function averageNumbers(values: Array<number | null | undefined>): number | null {
  const valid = values.filter((value): value is number => Number.isFinite(value))
  if (!valid.length) return null
  return valid.reduce((sum, value) => sum + value, 0) / valid.length
}

function scoreFromFearGreedRange(value: number | null, fearAt: number, greedAt: number): number | null {
  if (value == null) return null
  if (fearAt === greedAt) return null
  return clamp100(((value - fearAt) / (greedAt - fearAt)) * 100)
}

function signedPctText(value: number | null, digits = 2): string {
  if (value == null) return '待匯入'
  return `${value >= 0 ? '+' : ''}${value.toFixed(digits)}%`
}

function signedBillionText(value: number | null, digits = 1): string {
  if (value == null) return '待匯入'
  return `${value >= 0 ? '+' : ''}${value.toFixed(digits)}億`
}

function signedContractsText(value: number | null): string {
  if (value == null) return '待匯入'
  return `${value >= 0 ? '+' : ''}${Math.round(value).toLocaleString('zh-TW')}口`
}

function fearGreedLabel(score: number | null): string {
  if (score == null) return '待匯入'
  if (score < 20) return '極度恐懼'
  if (score < 45) return '恐懼'
  if (score < 55) return '中性'
  if (score < 75) return '貪婪'
  return '極度貪婪'
}

function fearGreedFactor(
  id: string,
  label: string,
  score: number | null,
  value: string,
  source: string,
  detail: string,
  statusOverride?: 'ok' | 'info' | 'missing',
  staleNotice?: string | null,
) {
  return {
    id,
    label,
    score,
    value,
    status: statusOverride ?? (score == null ? 'missing' : 'ok'),
    source,
    detail,
    ...(staleNotice ? { staleNotice } : {}),
  }
}

function creditSourceLabel(source: string | null | undefined): string | null {
  if (source === CREDIT_HY_OAS_SOURCE_FRED_API) return 'FRED 官方 API'
  if (source === 'us_market_signals.hy_spread') return 'D1 us_market_signals'
  if (source === CREDIT_PROXY_SOURCE_YAHOO) return 'Yahoo HYG/IEI'
  return null
}

// Claude SPEC 更正 (12/11 D3 S1): D1 `date` is Taipei pre-open date, not FRED observation date.
function creditSourceDateDisplay(source: string | null | undefined, sourceDate: string | null | undefined): string | null {
  if (!sourceDate) return null
  if (source === 'us_market_signals.hy_spread') return `台北 ${sourceDate} 盤前`
  return sourceDate
}

export function buildEffectiveUsSignal(
  usMarketSignal: Record<string, any> | null,
  credit: {
    mode: 'oas' | 'proxy' | null
    hySpread: number | null
    hySpreadChange: number | null
    source: string | null
    sourceDate: string | null
    proxy20dPct: number | null
    proxy5dPct: number | null
    isStalePriorOfficial?: boolean
  },
) {
  if (!usMarketSignal && !credit.mode) return null
  return {
    ...(usMarketSignal ?? {}),
    hySpread: credit.hySpread,
    hySpreadChange: credit.hySpreadChange,
    creditMode: credit.mode,
    creditSource: credit.source,
    creditSourceDate: credit.sourceDate,
    creditProxy20dPct: credit.proxy20dPct,
    creditProxy5dPct: credit.proxy5dPct,
    creditIsStalePriorOfficial: Boolean(credit.isStalePriorOfficial),
  }
}

export function buildFearGreedIndex(args: {
  row: any
  canonicalOverview: any | null
  regimeContext: any | null
  usSignal: any | null
}) {
  const { row, regimeContext, usSignal } = args
  const twiiBias = numberOrNull(row?.twii_bias)
  const pcr = numberOrNull(regimeContext?.putCallRatio)
  const usVix = numberOrNull(row?.vix) ?? numberOrNull(usSignal?.vixClose)
  const twVol20 = numberOrNull(row?.twii_vol20)
  const hySpread = numberOrNull(usSignal?.hySpread)
  const hySpreadChange = numberOrNull(usSignal?.hySpreadChange)
  const creditMode = usSignal?.creditMode === 'oas' || usSignal?.creditMode === 'proxy' ? usSignal.creditMode : null
  const creditSource = typeof usSignal?.creditSource === 'string' ? usSignal.creditSource : null
  const creditSourceDate = typeof usSignal?.creditSourceDate === 'string' ? usSignal.creditSourceDate : null
  const creditStalePriorOfficial = Boolean(usSignal?.creditIsStalePriorOfficial) && hySpread != null
  const creditStaleNotice = creditStalePriorOfficial
    ? (creditSourceDate ? `今天沒更新，資料日 ${creditSourceDate}` : '今天沒更新')
    : null
  const creditProxyText = creditMode === 'proxy'
    ? formatCreditProxyText(numberOrNull(usSignal?.creditProxy20dPct), numberOrNull(usSignal?.creditProxy5dPct))
    : null
  const dxyReturnPct = usSignal?.dxyReturn == null ? null : numberOrNull(usSignal.dxyReturn)! * 100
  const usdTwdChangePct = numberOrNull(regimeContext?.usdTwdChangePct)
  const gspcReturnPct = usSignal?.gspcReturn == null ? null : numberOrNull(usSignal.gspcReturn)! * 100
  const soxReturnPct = usSignal?.soxReturn == null ? null : numberOrNull(usSignal.soxReturn)! * 100

  const volatilityScore = averageNumbers([
    scoreFromFearGreedRange(usVix, 35, 12),
    scoreFromFearGreedRange(twVol20, 55, 12),
  ])
  // Wei W2 + SA #1 (12/28): HYG/IEI proxy is display-only, and stale prior official HY OAS
  // (when FRED did not update today) MUST NOT enter Fear & Greed numerical score.
  const creditScore = hySpread == null || creditStalePriorOfficial
    ? null
    : averageNumbers([
      scoreFromFearGreedRange(hySpread, 5.5, 2.5),
      scoreFromFearGreedRange(hySpreadChange, 0.35, -0.2),
    ])
  const fxScore = averageNumbers([
    scoreFromFearGreedRange(dxyReturnPct, 1.2, -1.2),
    scoreFromFearGreedRange(usdTwdChangePct, 1.0, -0.8),
  ])
  const globalRiskScore = averageNumbers([
    scoreFromFearGreedRange(gspcReturnPct, -2, 2),
    scoreFromFearGreedRange(soxReturnPct, -4, 4),
  ])
  const creditFactorValue = creditStalePriorOfficial
    ? `高收益債利差 ${hySpread!.toFixed(2)}%（${creditStaleNotice}）`
    : hySpread != null
      ? `高收益債利差 ${hySpread.toFixed(2)}%`
      : (creditProxyText ?? '待匯入')
  const creditFactorSource = hySpread != null
    ? (creditSource ?? 'us_market_signals.hy_spread')
    : creditProxyText != null
      ? (creditSource ?? CREDIT_PROXY_SOURCE_YAHOO)
      : 'us_market_signals.hy_spread'
  const creditFactorDetail = (() => {
    const label = creditSourceLabel(creditFactorSource)
    const dateLabel = creditSourceDateDisplay(creditFactorSource, creditSourceDate)
    if (creditStalePriorOfficial) {
      const sourceSuffix = label ? `（${label}）` : ''
      return `${creditStaleNotice}；此為上一筆官方值，不計入今日貪婪指數${sourceSuffix}。`
    }
    if (hySpread != null) {
      const base = '信用利差擴大通常代表市場風險承受度下降。'
      return label && dateLabel ? `${base}（${label}，${dateLabel}）` : base
    }
    if (creditProxyText != null) {
      const dateSuffix = dateLabel ? `，${dateLabel}` : ''
      return `FRED 利差暫時讀不到，改用 ETF 代理僅供顯示，不計入貪婪指數（${label ?? 'Yahoo HYG/IEI'}${dateSuffix}）。`
    }
    return '信用利差擴大通常代表市場風險承受度下降。'
  })()
  const creditFactorStatus = creditStalePriorOfficial
    ? 'missing'
    : hySpread != null
      ? 'ok'
      : creditProxyText != null
        ? 'info'
        : 'missing'

  const factors = [
    fearGreedFactor(
      'market_momentum',
      '市場動能',
      scoreFromFearGreedRange(twiiBias, -6, 6),
      signedPctText(twiiBias),
      'market_risk.twii_bias',
      '加權指數相對 20MA；越強代表風險偏好越高。',
    ),
    fearGreedFactor(
      'options_positioning',
      '選擇權情緒',
      scoreFromFearGreedRange(pcr, 1.4, 0.6),
      pcr == null ? '待匯入' : pcr.toFixed(2),
      'canonical_regime_context_daily.tw_option_put_call_ratio',
      '賣買權未平倉量比越高通常代表避險需求越強。',
    ),
    fearGreedFactor(
      'volatility_pressure',
      '波動壓力',
      volatilityScore == null ? null : clamp100(volatilityScore),
      usVix == null ? '待匯入' : `VIX ${usVix.toFixed(2)} / 台股波動 ${twVol20 == null ? '--' : `${twVol20.toFixed(2)}%`}`,
      'market_risk.vix_twii_vol20 / us_market_signals.vix_close',
      '隱含波動與台股實現波動越高，分數越偏恐懼。',
    ),
    fearGreedFactor(
      'credit_stress',
      '信用風險',
      creditScore == null ? null : clamp100(creditScore),
      creditFactorValue,
      creditFactorSource,
      creditFactorDetail,
      creditFactorStatus,
      creditStaleNotice,
    ),
    fearGreedFactor(
      'safe_haven_fx',
      '避險匯率',
      fxScore == null ? null : clamp100(fxScore),
      dxyReturnPct == null ? '待匯入' : `美元指數 ${signedPctText(dxyReturnPct)}`,
      `us_market_signals.dxy_return / ${regimeContext?.usdTwdSource ?? 'canonical_regime_context_daily.world_index'}`,
      '美元與美元兌台幣走強通常代表避險需求上升。',
    ),
    fearGreedFactor(
      'global_risk_appetite',
      '全球風險偏好',
      globalRiskScore == null ? null : clamp100(globalRiskScore),
      gspcReturnPct == null ? '待匯入' : `S&P 500 ${signedPctText(gspcReturnPct)} / SOX ${soxReturnPct == null ? '--' : signedPctText(soxReturnPct)}`,
      'us_market_signals.gspc_return_sox_return',
      '美股與半導體風險偏好會外溢到台股。',
    ),
  ]
  const score = averageNumbers(factors.map((factor) => factor.score))
  const rounded = score == null ? null : clamp100(score)
  const missingFactors = factors.filter((factor) => factor.score == null).map((factor) => factor.id)
  const totalFactorCount = factors.length
  const missingCount = missingFactors.length
  const activeFactorCount = totalFactorCount - missingCount

  return {
    schemaVersion: 'stockvision_fear_greed_v4',
    date: row?.date ?? null,
    score: rounded,
    label: fearGreedLabel(rounded),
    source: 'StockVision composite: price momentum, options positioning, volatility, credit, safe-haven FX, global equity appetite',
    methodology: '0=恐懼、100=貪婪；有效因子等權平均，缺資料因子不硬補；不納入景氣燈號、法人買賣超、期貨大戶部位，避免混入非核心或避險情緒因子。',
    factors,
    missingFactors,
    activeFactorCount,
    totalFactorCount,
    missingCount,
    missingSummary: missingCount > 0 ? `少 ${missingCount} 項` : null,
  }
}

export function buildHedgeSentimentFactors(args: {
  row: any
  regimeContext: any | null
  usSignal: any | null
}) {
  const { row, regimeContext, usSignal } = args
  const foreignNet5d = numberOrNull(row?.foreign_net_5d)
  const largeTraderNet = numberOrNull(regimeContext?.largeTraderNet)
  const pcr = numberOrNull(regimeContext?.putCallRatio)
  const twVol20 = numberOrNull(row?.twii_vol20)
  const usVix = numberOrNull(row?.vix) ?? numberOrNull(usSignal?.vixClose)
  const hySpread = numberOrNull(usSignal?.hySpread)
  const creditMode = usSignal?.creditMode === 'oas' || usSignal?.creditMode === 'proxy' ? usSignal.creditMode : null
  const creditSource = typeof usSignal?.creditSource === 'string' ? usSignal.creditSource : null
  const creditSourceDate = typeof usSignal?.creditSourceDate === 'string' ? usSignal.creditSourceDate : null
  const creditStalePriorOfficial = Boolean(usSignal?.creditIsStalePriorOfficial) && hySpread != null
  const creditStaleNotice = creditStalePriorOfficial
    ? (creditSourceDate ? `今天沒更新，資料日 ${creditSourceDate}` : '今天沒更新')
    : null
  const creditProxyText = creditMode === 'proxy'
    ? formatCreditProxyText(numberOrNull(usSignal?.creditProxy20dPct), numberOrNull(usSignal?.creditProxy5dPct))
    : null
  const hySpreadSource = hySpread != null
    ? (creditSource ?? 'us_market_signals.hy_spread')
    : creditProxyText != null
      ? (creditSource ?? CREDIT_PROXY_SOURCE_YAHOO)
      : 'us_market_signals.hy_spread'
  const hySpreadDetail = (() => {
    const label = creditSourceLabel(hySpreadSource)
    const dateLabel = creditSourceDateDisplay(hySpreadSource, creditSourceDate)
    if (creditStalePriorOfficial) {
      const sourceSuffix = label ? `（${label}）` : ''
      return `${creditStaleNotice}；此為上一筆官方值，不計入今日避險分數${sourceSuffix}。`
    }
    if (hySpread != null) {
      const base = '信用利差擴大通常代表市場要求更高風險補償。'
      return label && dateLabel ? `${base}（${label}，${dateLabel}）` : base
    }
    if (creditProxyText != null) {
      const dateSuffix = dateLabel ? `，${dateLabel}` : ''
      return `FRED 利差暫時讀不到，改用 ETF 代理僅供顯示，不計入避險分數（${label ?? 'Yahoo HYG/IEI'}${dateSuffix}）。`
    }
    return '信用利差擴大通常代表市場要求更高風險補償。'
  })()
  const dxyReturnPct = usSignal?.dxyReturn == null ? null : numberOrNull(usSignal.dxyReturn)! * 100
  const usdTwd = numberOrNull(regimeContext?.usdTwd)
  const usdTwdChangePct = numberOrNull(regimeContext?.usdTwdChangePct)

  return [
    {
      id: 'foreign_net_5d',
      label: '外資5日買賣超',
      value: signedBillionText(foreignNet5d),
      raw_value: foreignNet5d,
      source: 'market_risk.foreign_net_5d',
      detail: '外資連續買超代表風險偏好較強；賣超代表籌碼壓力。',
    },
    {
      id: 'large_trader_net',
      label: '大戶前五淨部位',
      value: signedContractsText(largeTraderNet),
      raw_value: largeTraderNet,
      source: 'canonical_regime_context_daily.tw_taifex_futures_large_trader',
      detail: '臺股期貨 TX+MTX/4+TMF/20 口徑；前五大交易人買方部位減賣方部位。',
    },
    {
      id: 'put_call_ratio',
      label: '賣買權未平倉量比',
      value: pcr == null ? '待匯入' : pcr.toFixed(2),
      raw_value: pcr,
      source: 'canonical_regime_context_daily.tw_option_put_call_ratio',
      detail: '賣權未平倉相對買權未平倉越高，代表避險需求越強。',
    },
    {
      id: 'twii_vol20',
      label: '台股波動率',
      value: twVol20 == null ? '待匯入' : `${twVol20.toFixed(2)}%`,
      raw_value: twVol20,
      source: 'market_risk.twii_vol20',
      detail: '加權指數 20 日實現波動率；越高代表市場震盪越大。',
    },
    {
      id: 'us_vix',
      label: '美股 VIX',
      value: usVix == null ? '待匯入' : usVix.toFixed(2),
      raw_value: usVix,
      source: 'market_risk.vix / us_market_signals.vix_close',
      detail: 'S&P 500 選擇權隱含波動，常作為全球避險壓力 proxy。',
    },
    {
      id: 'hy_spread',
      label: '高收益債利差',
      value: creditStalePriorOfficial
        ? `${hySpread!.toFixed(2)}%（${creditStaleNotice}）`
        : hySpread != null
          ? `${hySpread.toFixed(2)}%`
          : (creditProxyText ?? '待匯入'),
      raw_value: creditStalePriorOfficial ? null : hySpread,
      source: hySpreadSource,
      detail: hySpreadDetail,
      ...(creditStaleNotice ? { staleNotice: creditStaleNotice } : {}),
    },
    {
      id: 'dxy_return',
      label: '美元指數變動',
      value: signedPctText(dxyReturnPct),
      raw_value: dxyReturnPct,
      source: 'us_market_signals.dxy_return',
      detail: '美元走強常見於全球資金轉向避險。',
    },
    {
      id: 'usd_twd',
      label: '美元兌台幣',
      value: usdTwd == null ? '待匯入' : usdTwd.toFixed(3),
      raw_value: usdTwd,
      source: regimeContext?.usdTwdSource ?? 'canonical_regime_context_daily.world_index',
      detail: (() => {
        const base = usdTwdChangePct == null
          ? '匯率避險因子。'
          : `日變動 ${signedPctText(usdTwdChangePct)}；台幣轉弱通常代表風險偏好下降。`
        if (usdTwd == null) return base
        const sourceLabel = regimeContext?.usdTwdSource === 'yahoo:TWD=X' ? 'Yahoo TWD=X' : null
        const sourceDate = typeof regimeContext?.usdTwdSourceDate === 'string' ? regimeContext.usdTwdSourceDate : null
        return sourceLabel && sourceDate ? `${base}（${sourceLabel}，${sourceDate}）` : base
      })(),
    },
  ]
}

function hedgeSentimentLabel(score: number | null): string {
  if (score == null) return '待匯入'
  if (score >= 70) return '偏高避險'
  if (score >= 46) return '中高避險'
  if (score >= 28) return '中性避險'
  return '低避險'
}

export function buildHedgeSentiment(args: {
  row: any
  regimeContext: any | null
  usSignal: any | null
  factors: any[]
}) {
  const { row, regimeContext, usSignal, factors } = args
  const foreignNet5d = numberOrNull(row?.foreign_net_5d)
  const largeTraderNet = numberOrNull(regimeContext?.largeTraderNet)
  const pcr = numberOrNull(regimeContext?.putCallRatio)
  const twVol20 = numberOrNull(row?.twii_vol20)
  const usVix = numberOrNull(row?.vix) ?? numberOrNull(usSignal?.vixClose)
  // Wei W2 + SA #1 (12/28): in proxy mode or stale prior official OAS mode, HY OAS never enters hedgeSentiment score.
  const creditStalePriorOfficial = Boolean(usSignal?.creditIsStalePriorOfficial)
  const hySpread = creditStalePriorOfficial ? null : numberOrNull(usSignal?.hySpread)
  const hySpreadChange = creditStalePriorOfficial ? null : numberOrNull(usSignal?.hySpreadChange)
  const dxyReturnPct = usSignal?.dxyReturn == null ? null : numberOrNull(usSignal.dxyReturn)! * 100
  const usdTwdChangePct = numberOrNull(regimeContext?.usdTwdChangePct)
  const score = averageNumbers([
    scoreFromFearGreedRange(pcr, 0.6, 1.4),
    scoreFromFearGreedRange(largeTraderNet, 6000, -6000),
    scoreFromFearGreedRange(foreignNet5d, 3500, -3500),
    scoreFromFearGreedRange(twVol20, 12, 55),
    scoreFromFearGreedRange(usVix, 12, 35),
    scoreFromFearGreedRange(hySpread, 2.5, 5.5),
    scoreFromFearGreedRange(hySpreadChange, -0.2, 0.35),
    scoreFromFearGreedRange(dxyReturnPct, -1.2, 1.2),
    scoreFromFearGreedRange(usdTwdChangePct, -0.8, 1.0),
  ])
  const rounded = score == null ? null : clamp100(score)

  return {
    schemaVersion: 'stockvision_hedge_sentiment_v1',
    date: row?.date ?? null,
    score: rounded,
    label: hedgeSentimentLabel(rounded),
    source: 'StockVision composite hedge sentiment',
    methodology: '0=低避險、100=高避險；PCR、大戶淨部位、外資5日流、台股/美股波動、信用利差、美元避險壓力有效因子等權平均；不納入景氣燈號或新聞事件主觀判讀。',
    factors,
  }
}

function cycleSignalLabel(score: number | null): string {
  if (score == null) return '待匯入'
  if (score <= 16) return '藍燈'
  if (score <= 22) return '黃藍燈'
  if (score <= 31) return '綠燈'
  if (score <= 37) return '黃紅燈'
  return '紅燈'
}

function businessCycleFromFactorPacket(factorPacket: any, fallbackDate: string) {
  const factors = Array.isArray(factorPacket?.factors) ? factorPacket.factors : []
  const businessFactor = factors.find((item: any) => (
    String(item?.id ?? '').toLowerCase() === 'business_cycle'
    || String(item?.id ?? '').toLowerCase().includes('breadth')
    || String(item?.label ?? '').includes('景氣對策')
    || String(item?.source ?? '').includes('tw_business_indicators')
  ))
  const rawScore = numberOrNull(businessFactor?.raw_value)
    ?? numberOrNull(String(businessFactor?.value ?? '').match(/-?\d+(?:\.\d+)?/)?.[0])
  const sourceDate = String(businessFactor?.source_date ?? fallbackDate ?? '').slice(0, 10)
  if (rawScore == null) {
    return {
      source: 'finlab.tw_business_indicators',
      status: 'finlab_not_materialized',
      months: [],
    }
  }
  return {
    source: businessFactor?.source ?? 'finlab.tw_business_indicators',
    status: 'ok',
    latest: {
      month: sourceDate ? sourceDate.slice(0, 7) : String(fallbackDate).slice(0, 7),
      score: rawScore,
      label: cycleSignalLabel(rawScore),
      sourceDate: sourceDate || null,
    },
    months: [{
      month: sourceDate ? sourceDate.slice(0, 7) : String(fallbackDate).slice(0, 7),
      score: rawScore,
      label: cycleSignalLabel(rawScore),
      sourceDate: sourceDate || null,
    }],
  }
}

type CanonicalRegimeContextRow = {
  date: string
  dataset: string
  field: string
  category: string
  value: number | null
  textValue: string | null
  source: string
}

function contextLabelValue(row: CanonicalRegimeContextRow | null, fallback = 'n/a') {
  if (!row) return fallback
  if (row.value != null) return Number.isInteger(row.value) ? String(row.value) : String(Math.round(row.value * 1000) / 1000)
  return row.textValue ?? fallback
}

function pickContextRow(rows: CanonicalRegimeContextRow[], patterns: RegExp[]) {
  return rows.find((row) => patterns.some((pattern) => pattern.test(`${row.field} ${row.category}`))) ?? rows[0] ?? null
}

function latestContextRows(rows: CanonicalRegimeContextRow[]) {
  const latestDate = rows.map((row) => row.date).sort().at(-1)
  return latestDate ? rows.filter((row) => row.date === latestDate) : []
}

function derivedContextRow(
  base: CanonicalRegimeContextRow,
  field: string,
  value: number,
  textValue: string | null = null,
): CanonicalRegimeContextRow {
  return {
    ...base,
    field,
    value,
    textValue,
  }
}

function derivePutCallOpenInterestRatio(rows: CanonicalRegimeContextRow[]): CanonicalRegimeContextRow | null {
  const latestRows = latestContextRows(rows)
  const ratio = latestRows.find((row) => /買賣權未平倉量比率|賣買權未平倉量比率|put.*call.*open.*interest/i.test(row.field) && row.value != null)
  if (ratio?.value != null) {
    const normalized = ratio.value > 10 ? ratio.value / 100 : ratio.value
    return derivedContextRow(ratio, '賣買權未平倉量比', Math.round(normalized * 1000) / 1000)
  }
  const putOpenInterest = latestRows.find((row) => /賣權未平倉量|put.*open.*interest/i.test(row.field) && row.value != null)
  const callOpenInterest = latestRows.find((row) => /買權未平倉量|call.*open.*interest/i.test(row.field) && row.value != null)
  if (putOpenInterest?.value != null && callOpenInterest?.value) {
    return derivedContextRow(putOpenInterest, '賣買權未平倉量比', Math.round((putOpenInterest.value / callOpenInterest.value) * 1000) / 1000)
  }
  return null
}

const LARGE_TRADER_MIN_INDEX_OI = 50_000
const LARGE_TRADER_INDEX_CATEGORY = new RegExp(
  (finLabRegimeContextD1CategoryScope().tw_taifex_futures_large_trader ?? [])
    .map((part) => part.replace(/[.*+?^${}()|[\]\\]/g, '\\$&')).join('|') || '(?!)',
  'i',
)

function largeTraderCategoryPriority(category: string) {
  if (/所有契約|all contracts|total/i.test(category)) return 0
  if (/週契約|weekly|week/i.test(category)) return 2
  return 1
}

function largeTraderExpiryLabel(category: string) {
  const parts = category.split('/').map((part) => part.trim()).filter(Boolean)
  return parts.length > 1 ? parts.at(-1)! : category
}

function selectLargeTraderScope(rows: CanonicalRegimeContextRow[], topN: 5 | 10) {
  const dates = Array.from(new Set(rows.map((row) => row.date).filter(Boolean))).sort().reverse()
  let fallback: {
    date: string
    category: string
    buy: CanonicalRegimeContextRow
    sell: CanonicalRegimeContextRow
    marketOi: number | null
  } | null = null
  const buyPattern = topN === 5 ? /買方前五大交易人部位數/ : /買方前十大交易人部位數/
  const sellPattern = topN === 5 ? /賣方前五大交易人部位數/ : /賣方前十大交易人部位數/

  for (const date of dates) {
    const dateRows = rows.filter((row) => row.date === date)
    const indexRows = dateRows.filter((row) => LARGE_TRADER_INDEX_CATEGORY.test(row.category))
    const scopedRows = indexRows.length ? indexRows : dateRows
    const groups = new Map<string, CanonicalRegimeContextRow[]>()
    for (const row of scopedRows) {
      const key = row.category || 'market'
      groups.set(key, [...(groups.get(key) ?? []), row])
    }

    const candidates = Array.from(groups.entries())
      .map(([category, groupRows]) => {
        const buy = groupRows.find((row) => buyPattern.test(row.field) && row.value != null)
        const sell = groupRows.find((row) => sellPattern.test(row.field) && row.value != null)
        const marketOi = groupRows.find((row) => /全市場未沖銷部位數|market.*open.*interest/i.test(row.field) && row.value != null)?.value ?? null
        return buy?.value != null && sell?.value != null
          ? { date, category, buy, sell, marketOi }
          : null
      })
      .filter((candidate): candidate is NonNullable<typeof candidate> => candidate != null)
      .sort((a, b) => {
        const priorityDelta = largeTraderCategoryPriority(a.category) - largeTraderCategoryPriority(b.category)
        if (priorityDelta !== 0) return priorityDelta
        return (b.marketOi ?? Number.NEGATIVE_INFINITY) - (a.marketOi ?? Number.NEGATIVE_INFINITY)
      })

    fallback ??= candidates[0] ?? null
    const valid = candidates.find((candidate) => (candidate.marketOi ?? 0) >= LARGE_TRADER_MIN_INDEX_OI)
    if (valid) return valid
  }

  return fallback
}

function deriveLargeTraderNet(rows: CanonicalRegimeContextRow[]): CanonicalRegimeContextRow | null {
  const top5 = selectLargeTraderScope(rows, 5)
  if (top5) {
    const buyTop5 = top5.buy
    const sellTop5 = top5.sell
    const oiDetail = top5.marketOi == null ? '' : ` / 全市場未沖銷 ${Math.round(top5.marketOi).toLocaleString('zh-TW')} 口`
    return derivedContextRow(
      buyTop5,
      '前五大交易人淨部位',
      Math.round(buyTop5.value - sellTop5.value),
      `${largeTraderExpiryLabel(top5.category)}；買方前五 ${Math.round(buyTop5.value).toLocaleString('zh-TW')} 口 / 賣方前五 ${Math.round(sellTop5.value).toLocaleString('zh-TW')} 口${oiDetail}`,
    )
  }
  const top10 = selectLargeTraderScope(rows, 10)
  if (top10) {
    const buyTop10 = top10.buy
    const sellTop10 = top10.sell
    const oiDetail = top10.marketOi == null ? '' : ` / 全市場未沖銷 ${Math.round(top10.marketOi).toLocaleString('zh-TW')} 口`
    return derivedContextRow(
      buyTop10,
      '前十大交易人淨部位',
      Math.round(buyTop10.value - sellTop10.value),
      `${largeTraderExpiryLabel(top10.category)}；買方前十 ${Math.round(buyTop10.value).toLocaleString('zh-TW')} 口 / 賣方前十 ${Math.round(sellTop10.value).toLocaleString('zh-TW')} 口${oiDetail}`,
    )
  }
  return null
}

function contextFactor(
  id: string,
  label: string,
  row: CanonicalRegimeContextRow | null,
  status: 'ok' | 'warn' | 'error' | 'info' | 'missing' = 'info',
) {
  return {
    id,
    label,
    value: contextLabelValue(row),
    raw_value: row?.value ?? null,
    status: row ? status : 'missing',
    source: row?.source ?? 'canonical_regime_context_daily',
    source_date: row?.date ?? null,
    detail: row ? (row.textValue ?? `${row.dataset}.${row.field}.${row.category}`) : 'not_materialized',
  }
}

async function loadCanonicalRegimeContext(db: D1Database) {
  try {
    const regimeScope = finLabRegimeContextScopePredicate()
    const { results } = await db.prepare(
      `SELECT date, dataset, field, category, value, text_value, source
       FROM canonical_regime_context_daily
       WHERE dataset IN (
         'tw_business_indicators',
         'tw_option_put_call_ratio',
         'tw_taifex_futures_large_trader',
         'tw_taifex_option_large_trader',
         'world_index',
         'margin_context'
       )
       AND ${regimeScope.sql}
       ORDER BY date DESC
       LIMIT 720`
    ).bind(...regimeScope.binds).all<any>()
    const rows: CanonicalRegimeContextRow[] = (results ?? [])
      .map((row: any) => ({
        date: String(row.date ?? '').slice(0, 10),
        dataset: String(row.dataset ?? ''),
        field: String(row.field ?? ''),
        category: String(row.category ?? 'market'),
        value: numberOrNull(row.value),
        textValue: row.text_value == null ? null : String(row.text_value),
        source: String(row.source ?? 'canonical_regime_context_daily'),
      }))
      .filter((row) => row.date && row.dataset)

    const pcrRows = rows.filter((row) => row.dataset === 'tw_option_put_call_ratio' && row.value != null)
    const largeRows = rows.filter((row) => row.dataset === 'tw_taifex_futures_large_trader' && row.value != null)
    const businessRows = rows
      .filter((row) => row.dataset === 'tw_business_indicators' && row.value != null)
      .filter((row) => row.field === 'business_signal_score' || /景氣|signal/i.test(`${row.field} ${row.category}`))
    const usdRows = rows
      .filter((row) => row.dataset === 'world_index' && row.value != null)
      .filter((row) => /usd|twd|美元|台幣|匯率/i.test(`${row.field} ${row.category}`))
    const pcr = derivePutCallOpenInterestRatio(pcrRows) ?? pickContextRow(pcrRows, [/pcr/i, /put.*call.*open.*interest/i, /未平倉量比率|賣買權未平倉|買賣權未平倉/])
    const largeTrader = deriveLargeTraderNet(largeRows) ?? pickContextRow(largeRows, [/net/i, /淨|部位|大戶|未平倉/])
    const usdTwd = pickContextRow(usdRows, [/usd.*twd/i, /twd.*usd/i, /美元|台幣|匯率/])
    const usdPrevious = usdTwd
      ? usdRows.find((row) => row.field === usdTwd.field && row.category === usdTwd.category && row.date < usdTwd.date) ?? null
      : null
    const latestBusiness = businessRows[0] ?? null
    const businessMonths = businessRows
      .slice(0, 6)
      .map((row) => ({
        month: row.date.slice(0, 7),
        score: row.value,
        label: cycleSignalLabel(row.value),
        sourceDate: row.date,
      }))
      .reverse()

    const factors = [
      contextFactor('put_call_ratio', '賣買權未平倉量比', pcr, 'info'),
      contextFactor('large_trader_net', '大戶前五淨部位', largeTrader, (largeTrader?.value ?? 0) < 0 ? 'warn' : 'info'),
      contextFactor('usd_twd', '美元兌台幣', usdTwd, 'info'),
    ]

    return {
      source: 'canonical_regime_context_daily',
      putCallRatio: pcr?.value ?? null,
      largeTraderNet: largeTrader?.value ?? null,
      usdTwd: usdTwd?.value ?? null,
      usdTwdChangePct: percentChange(usdTwd?.value ?? null, usdPrevious?.value ?? null),
      fxStatus: usdTwd?.value == null ? null : '穩定',
      businessCycle: latestBusiness ? {
        source: latestBusiness.source,
        status: 'ok',
        latest: {
          month: latestBusiness.date.slice(0, 7),
          score: latestBusiness.value,
          label: cycleSignalLabel(latestBusiness.value),
          sourceDate: latestBusiness.date,
        },
        months: businessMonths,
      } : null,
      factors,
      missing: {
        putCallRatio: pcr == null,
        largeTraderNet: largeTrader == null,
        usdTwd: usdTwd == null,
        businessSignal: latestBusiness == null,
      },
    }
  } catch (e) {
    console.warn('[market/risk] canonical_regime_context_daily failed', e)
    return null
  }
}

async function loadMarketRiskDetailBreakdown(db: D1Database) {
  const [liquidity, chipPressure, regime] = await Promise.all([
    loadCanonicalLiquidityDetail(db),
    loadCanonicalChipPressureDetail(db),
    loadCanonicalRegimeRiskDetail(db),
  ])

  if (!liquidity && !chipPressure && !regime) return null
  return {
    schemaVersion: 'market_risk_detail_breakdown_v1',
    liquidity,
    chipPressure,
    regime,
  }
}

async function loadCanonicalLiquidityDetail(db: D1Database) {
  try {
    const row = await db.prepare(
      `WITH latest_date AS (
         SELECT MAX(date) AS date
         FROM canonical_market_daily
         WHERE market_segment = 'LISTED_OTC'
       )
       SELECT
         (SELECT date FROM latest_date) AS date,
         SUM(COALESCE(value, 0)) AS turnover_amount,
         SUM(COALESCE(market_value, 0)) AS market_value,
         SUM(COALESCE(trade_count, 0)) AS trade_count,
         COALESCE(
           SUM(CASE
             WHEN close > 0 AND last_ask_price IS NOT NULL AND last_bid_price IS NOT NULL AND last_ask_price >= last_bid_price
             THEN ((last_ask_price - last_bid_price) / close) * 10000.0 * COALESCE(value, 0)
             ELSE 0
           END) / NULLIF(SUM(CASE
             WHEN close > 0 AND last_ask_price IS NOT NULL AND last_bid_price IS NOT NULL AND last_ask_price >= last_bid_price
             THEN COALESCE(value, 0)
             ELSE 0
           END), 0),
           AVG(CASE
             WHEN close > 0 AND last_ask_price IS NOT NULL AND last_bid_price IS NOT NULL AND last_ask_price >= last_bid_price
             THEN ((last_ask_price - last_bid_price) / close) * 10000.0
             ELSE NULL
           END)
         ) AS bid_ask_spread_bps,
         100.0 * SUM(CASE WHEN adj_close IS NOT NULL THEN 1 ELSE 0 END) / NULLIF(COUNT(*), 0) AS adjusted_ohlc_coverage_pct,
         COUNT(*) AS coverage_count,
         SUM(CASE WHEN last_ask_price IS NOT NULL AND last_bid_price IS NOT NULL THEN 1 ELSE 0 END) AS quote_coverage_count
       FROM canonical_market_daily
       WHERE date = (SELECT date FROM latest_date)
         AND market_segment = 'LISTED_OTC'`
    ).first<any>()
    if (!row?.date) return null
    return {
      date: row.date,
      turnoverAmount: numberOrNull(row.turnover_amount),
      marketValue: numberOrNull(row.market_value),
      tradeCount: numberOrNull(row.trade_count),
      bidAskSpreadBps: numberOrNull(row.bid_ask_spread_bps),
      adjustedOhlcCoveragePct: numberOrNull(row.adjusted_ohlc_coverage_pct),
      coverageCount: numberOrNull(row.coverage_count),
      quoteCoverageCount: numberOrNull(row.quote_coverage_count),
      source: 'canonical_market_daily.finlab.price',
    }
  } catch (e) {
    console.warn('[market/risk] canonical liquidity detail failed', e)
    return null
  }
}

async function loadCanonicalChipPressureDetail(db: D1Database) {
  try {
    const row = await db.prepare(
      `WITH latest_date AS (
         SELECT MAX(date) AS date
         FROM canonical_chip_daily
         WHERE market_segment = 'LISTED_OTC'
       )
       SELECT
         (SELECT date FROM latest_date) AS date,
         COALESCE(
           100.0 * SUM(COALESCE(margin_balance, 0)) / NULLIF(SUM(COALESCE(margin_limit, 0)), 0),
           AVG(margin_usage_ratio)
         ) AS margin_usage_ratio,
         COALESCE(
           100.0 * SUM(COALESCE(short_balance, 0)) / NULLIF(SUM(COALESCE(short_limit, 0)), 0),
           AVG(short_usage_ratio)
         ) AS short_usage_ratio,
         SUM(COALESCE(margin_balance, 0)) AS margin_balance,
         SUM(COALESCE(margin_limit, 0)) AS margin_limit,
         SUM(COALESCE(short_balance, 0)) AS short_balance,
         SUM(COALESCE(short_limit, 0)) AS short_limit,
         SUM(COALESCE(security_lending_sell_balance, 0)) / 1000.0 AS security_lending_sell_balance,
         AVG(broker_balance_index) AS broker_balance_index,
         AVG(broker_buy_sell_ratio) AS broker_buy_sell_ratio,
         SUM(COALESCE(foreign_buy, 0)) AS foreign_buy,
         SUM(COALESCE(foreign_sell, 0)) AS foreign_sell,
         SUM(COALESCE(trust_buy, 0)) AS trust_buy,
         SUM(COALESCE(trust_sell, 0)) AS trust_sell,
         SUM(COALESCE(dealer_buy, 0)) AS dealer_buy,
         SUM(COALESCE(dealer_sell, 0)) AS dealer_sell,
         COUNT(*) AS coverage_count
       FROM canonical_chip_daily
       WHERE date = (SELECT date FROM latest_date)
         AND market_segment = 'LISTED_OTC'
         AND LOWER(COALESCE(stock_id, '')) NOT IN ('', 'nan', 'none', 'null')
         AND stock_id NOT LIKE '%.%'`
    ).first<any>()
    if (!row?.date) return null
    return {
      date: row.date,
      marginUsageRatio: numberOrNull(row.margin_usage_ratio),
      shortUsageRatio: numberOrNull(row.short_usage_ratio),
      marginBalance: numberOrNull(row.margin_balance),
      marginLimit: numberOrNull(row.margin_limit),
      shortBalance: numberOrNull(row.short_balance),
      shortLimit: numberOrNull(row.short_limit),
      securityLendingSellBalance: numberOrNull(row.security_lending_sell_balance),
      brokerBalanceIndex: numberOrNull(row.broker_balance_index),
      brokerBuySellRatio: numberOrNull(row.broker_buy_sell_ratio),
      foreignBuy: numberOrNull(row.foreign_buy),
      foreignSell: numberOrNull(row.foreign_sell),
      trustBuy: numberOrNull(row.trust_buy),
      trustSell: numberOrNull(row.trust_sell),
      dealerBuy: numberOrNull(row.dealer_buy),
      dealerSell: numberOrNull(row.dealer_sell),
      coverageCount: numberOrNull(row.coverage_count),
      source: 'canonical_chip_daily.finlab.chip_diversity',
    }
  } catch (e) {
    console.warn('[market/risk] canonical chip pressure detail failed', e)
    return null
  }
}

export async function loadCanonicalRegimeRiskDetail(db: D1Database) {
  try {
    const futuresRows = await db.prepare(
      `WITH latest_date AS (
           SELECT MAX(date) AS date
           FROM canonical_regime_context_daily
           WHERE dataset = 'futures_institutional_investors_trading_summary'
         ),
         previous_date AS (
           SELECT MAX(date) AS date
           FROM canonical_regime_context_daily
           WHERE dataset = 'futures_institutional_investors_trading_summary'
             AND date < (SELECT date FROM latest_date)
         ),
         tx_categories AS (
           SELECT 'dealer' AS participant_id, '自營商' AS label, '臺股期貨_自營商' AS category
           UNION ALL SELECT 'trust', '投信', '臺股期貨_投信'
           UNION ALL SELECT 'foreign', '外資', '臺股期貨_外資及陸資'
         )
         SELECT
           (SELECT date FROM latest_date) AS date,
           tx.participant_id,
           tx.label,
           tx.category,
           (SELECT date FROM previous_date) AS previous_date,
           SUM(CASE WHEN c.field = 'futures_inst_net_trade_lots' THEN c.value ELSE 0 END) AS futures_inst_net_trade_lots,
           SUM(CASE WHEN c.field = 'futures_inst_net_oi_lots' THEN c.value ELSE 0 END) AS futures_inst_net_oi_lots,
           SUM(CASE WHEN c.field = 'futures_inst_net_trade_amount_k' THEN c.value ELSE 0 END) AS futures_inst_net_trade_amount_k,
           SUM(CASE WHEN c.field = 'futures_inst_net_oi_amount_k' THEN c.value ELSE 0 END) AS futures_inst_net_oi_amount_k,
           SUM(CASE WHEN c.field = 'futures_inst_net_oi_lots' THEN prev.value END) AS previous_futures_inst_net_oi_lots,
           SUM(CASE WHEN c.field = 'futures_inst_net_oi_amount_k' THEN prev.value END) AS previous_futures_inst_net_oi_amount_k,
           COUNT(c.field) AS coverage_count
         FROM tx_categories tx
         LEFT JOIN canonical_regime_context_daily c
           ON c.date = (SELECT date FROM latest_date)
          AND c.dataset = 'futures_institutional_investors_trading_summary'
          AND c.category = tx.category
          AND c.field IN (
             'futures_inst_net_trade_lots',
             'futures_inst_net_oi_lots',
             'futures_inst_net_trade_amount_k',
             'futures_inst_net_oi_amount_k'
           )
         LEFT JOIN canonical_regime_context_daily prev
           ON prev.date = (SELECT date FROM previous_date)
          AND prev.dataset = c.dataset
          AND prev.category = c.category
          AND prev.field = c.field
         GROUP BY tx.participant_id, tx.label, tx.category
         ORDER BY CASE tx.participant_id WHEN 'dealer' THEN 1 WHEN 'trust' THEN 2 WHEN 'foreign' THEN 3 ELSE 4 END`
    ).all<any>()
    const participantRows = (futuresRows?.results ?? []).map((row: any) => ({
      id: String(row.participant_id ?? ''),
      label: String(row.label ?? ''),
      category: String(row.category ?? ''),
      netTradeLots: numberOrNull(row.futures_inst_net_trade_lots) ?? 0,
      netOiLots: numberOrNull(row.futures_inst_net_oi_lots) ?? 0,
      netTradeAmountK: numberOrNull(row.futures_inst_net_trade_amount_k) ?? 0,
      netOiAmountK: numberOrNull(row.futures_inst_net_oi_amount_k) ?? 0,
      previousNetOiLots: numberOrNull(row.previous_futures_inst_net_oi_lots),
      netOiDeltaLots:
        numberOrNull(row.futures_inst_net_oi_lots) == null || numberOrNull(row.previous_futures_inst_net_oi_lots) == null
          ? null
          : (numberOrNull(row.futures_inst_net_oi_lots)! - numberOrNull(row.previous_futures_inst_net_oi_lots)!),
      previousNetOiAmountK: numberOrNull(row.previous_futures_inst_net_oi_amount_k),
      netOiDeltaAmountK:
        numberOrNull(row.futures_inst_net_oi_amount_k) == null || numberOrNull(row.previous_futures_inst_net_oi_amount_k) == null
          ? null
          : (numberOrNull(row.futures_inst_net_oi_amount_k)! - numberOrNull(row.previous_futures_inst_net_oi_amount_k)!),
      coverageCount: numberOrNull(row.coverage_count) ?? 0,
      date: row.date ?? null,
      previousDate: row.previous_date ?? null,
    })).filter((row) => row.id && row.label)
    const totalRow = participantRows.reduce((acc, row) => ({
      ...acc,
      netTradeLots: acc.netTradeLots + row.netTradeLots,
      netOiLots: acc.netOiLots + row.netOiLots,
      netTradeAmountK: acc.netTradeAmountK + row.netTradeAmountK,
      netOiAmountK: acc.netOiAmountK + row.netOiAmountK,
      previousNetOiLots: acc.previousNetOiLots == null || row.previousNetOiLots == null
        ? null
        : acc.previousNetOiLots + row.previousNetOiLots,
      netOiDeltaLots: acc.netOiDeltaLots == null || row.netOiDeltaLots == null
        ? null
        : acc.netOiDeltaLots + row.netOiDeltaLots,
      previousNetOiAmountK: acc.previousNetOiAmountK == null || row.previousNetOiAmountK == null
        ? null
        : acc.previousNetOiAmountK + row.previousNetOiAmountK,
      netOiDeltaAmountK: acc.netOiDeltaAmountK == null || row.netOiDeltaAmountK == null
        ? null
        : acc.netOiDeltaAmountK + row.netOiDeltaAmountK,
      coverageCount: acc.coverageCount + row.coverageCount,
    }), {
      id: 'total',
      label: '合計',
      category: '臺股期貨_三大法人合計',
      netTradeLots: 0,
      netOiLots: 0,
      netTradeAmountK: 0,
      netOiAmountK: 0,
      previousNetOiLots: 0 as number | null,
      netOiDeltaLots: 0 as number | null,
      previousNetOiAmountK: 0 as number | null,
      netOiDeltaAmountK: 0 as number | null,
      coverageCount: 0,
      date: participantRows.find((row) => row.date)?.date ?? null,
      previousDate: participantRows.find((row) => row.previousDate)?.previousDate ?? null,
    })
    const futuresBreakdown = [...participantRows, totalRow]
    if (!totalRow.date) return null
    return {
      date: totalRow.date,
      futuresInstNetTradeLots: totalRow.netTradeLots,
      futuresInstNetOiLots: totalRow.netOiLots,
      futuresInstPreviousNetOiLots: totalRow.previousNetOiLots,
      futuresInstNetOiDeltaLots: totalRow.netOiDeltaLots,
      futuresInstNetTradeAmountK: totalRow.netTradeAmountK,
      futuresInstNetOiAmountK: totalRow.netOiAmountK,
      futuresInstPreviousNetOiAmountK: totalRow.previousNetOiAmountK,
      futuresInstNetOiDeltaAmountK: totalRow.netOiDeltaAmountK,
      previousDate: totalRow.previousDate,
      futuresInstitutionalBreakdown: futuresBreakdown,
      coverageCount: totalRow.coverageCount,
      source: 'canonical_regime_context_daily.finlab',
    }
  } catch (e) {
    console.warn('[market/risk] canonical regime risk detail failed', e)
    return null
  }
}

// Public homepage packets. A cold rebuild of indices calls TWSE/TAIFEX plus seven market-db
// reads (2 s+ per Grok's IAD sample), so expired copies are served at once while one background
// refresh runs; only a copy older than the stale window is rebuilt inline. Intraday freshness:
// indices 60 s fresh / 10 min stale; the packet carries updatedAt for display.
const MARKET_INDICES_FRESH_SECONDS = 60
const MARKET_INDICES_STALE_SECONDS = 600
const MARKET_NEWS_FRESH_SECONDS = TTL.NEWS
const MARKET_NEWS_STALE_SECONDS = 3600

market.get('/indices', async (c) => {
  const cached = await readStaleWhileRevalidate(c.env.KV, workerReadCacheKey('market:indices:finlab-clean:v18-futures-settlement-change'), async () => {
    const [canonicalTwii, finlabTwoii, finlabTxfDay, finlabTxfNight, taifexDay, taifexNight, twseOfficialTwii] = await Promise.all([
      loadCanonicalTwiiSeries(databaseForDataDomain(c.env, 'market')),
      loadFinlabSeries(databaseForDataDomain(c.env, 'market'), 'TWOII', '櫃買指數', [
        {
          sql: 'SELECT date, close FROM canonical_market_index_daily WHERE symbol IN (?, ?, ?) AND close > 10 AND close < 10000 ORDER BY date DESC LIMIT 30',
          binds: ['TWOII', 'OTC', 'TPEX'],
          source: 'FinLab canonical_market_index_daily',
        },
        {
          sql: 'SELECT date, close FROM market_index_daily WHERE symbol IN (?, ?, ?) ORDER BY date DESC LIMIT 30',
          binds: ['TWOII', 'OTC', 'TPEX'],
          source: 'FinLab market_index_daily',
        },
        {
          sql: 'SELECT date, close FROM finlab_tw_stock_market_ind WHERE symbol IN (?, ?, ?) ORDER BY date DESC LIMIT 30',
          binds: ['TWOII', 'OTC', 'TPEX'],
          source: 'FinLab etl:finlab_tw_stock_market_ind',
        },
      ]),
      loadFinlabSeries(databaseForDataDomain(c.env, 'market'), 'TXF', '台指期貨', [
        {
          sql: "SELECT date, close, change, change_pct FROM canonical_futures_daily WHERE symbol IN (?, ?) AND session = 'day' AND close > 1000 ORDER BY date DESC, contract_month ASC LIMIT 30",
          binds: ['TXF', 'TX'],
          source: 'FinLab canonical_futures_daily',
        },
        {
          sql: 'SELECT date, close FROM finlab_futures_price WHERE symbol IN (?, ?) ORDER BY date DESC LIMIT 30',
          binds: ['TXF', 'TX'],
          source: 'FinLab futures_price',
        },
        {
          sql: 'SELECT date, "收盤價" AS close FROM futures_price WHERE symbol IN (?, ?) ORDER BY date DESC LIMIT 30',
          binds: ['TXF', 'TX'],
          source: 'FinLab futures_price:收盤價',
        },
        {
          sql: 'SELECT date, close FROM futures_price WHERE symbol IN (?, ?) ORDER BY date DESC LIMIT 30',
          binds: ['TXF', 'TX'],
          source: 'FinLab futures_price',
        },
      ]),
      loadFinlabSeries(databaseForDataDomain(c.env, 'market'), 'TXF', '台指期貨夜盤', [
        {
          sql: "SELECT date, close, change, change_pct FROM canonical_futures_daily WHERE symbol IN (?, ?) AND session = 'night' AND close > 1000 ORDER BY date DESC, contract_month ASC LIMIT 30",
          binds: ['TXF', 'TX'],
          source: 'FinLab canonical_futures_daily night',
        },
      ]),
      fetchTaifexDayClose().catch(() => null),
      fetchTaifexNightClose(c.env.ML_CONTROLLER_URL, c.env.ML_CONTROLLER_SECRET).catch(() => null),
      fetchTwseTaiexOfficialSeries(),
    ])
    const taifexDaySnapshot = taifexDay ? {
      symbol: 'TXF',
      name: '台指期貨',
      current: Math.round(taifexDay.lastPrice * 100) / 100,
      change: Math.round(taifexDay.changePoints * 100) / 100,
      changePct: Math.round(taifexDay.changePct * 100) / 100,
      date: taifexDay.date,
      time: taifexDay.time,
      source: 'TAIFEX MIS day session',
      status: 'ok',
      history: [],
    } : null
    const twii = chooseBestMarketSeries(canonicalTwii, [twseOfficialTwii])
    const twoii = hasMarketSeriesData(finlabTwoii)
      ? finlabTwoii
      : missingMaterializationSnapshot('TWOII', '櫃買指數', 'FinLab canonical_market_index_daily not materialized by GCP backfill')
    const bestTxfDay = chooseBestMarketSeries(finlabTxfDay, taifexDaySnapshot ? [taifexDaySnapshot] : [])
    const txfDay = hasMarketSeriesData(bestTxfDay)
      ? bestTxfDay
      : missingMaterializationSnapshot('TXF', '台指期貨', 'FinLab futures_price not materialized')
    const taifexNightSnapshot = taifexNight ? {
      symbol: 'TXF',
      name: '台指期貨夜盤',
      current: Math.round(taifexNight.lastPrice * 100) / 100,
      change: Math.round(taifexNight.changePoints * 100) / 100,
      changePct: Math.round(taifexNight.changePct * 100) / 100,
      date: taifexNight.date,
      time: taifexNight.time,
      source: 'TAIFEX MIS',
      status: 'ok',
      history: [],
    } : null
    const bestTxfNight = chooseBestMarketSeries(finlabTxfNight, taifexNightSnapshot ? [taifexNightSnapshot] : [])
    const txfNight = hasMarketSeriesData(bestTxfNight)
      ? bestTxfNight
      : missingMaterializationSnapshot('TXF', '台指期貨夜盤', 'FinLab canonical_futures_daily night / TAIFEX MIS')
    return {
      twii,
      twoii,
      txfDay,
      txfNight,
      updatedAt: new Date().toISOString(),
    }
  }, { freshSeconds: MARKET_INDICES_FRESH_SECONDS, staleSeconds: MARKET_INDICES_STALE_SECONDS, waitUntil: requestWaitUntil(c) })
  c.header('Cache-Control', `public, max-age=30, stale-while-revalidate=${MARKET_INDICES_STALE_SECONDS}`)
  c.header('X-SV-Cache', cached.revalidating ? `${cached.status}-stale` : cached.status)
  c.header('X-SV-Cache-Age', String(cached.ageSeconds))
  return c.json(cached.value)
})

market.get('/news', async (c) => {
  const limitPerSource = Math.min(parsePosInt(c.req.query('perSource'), 3), 6)
  const cached = await readStaleWhileRevalidate(c.env.KV, workerReadCacheKey(`market:news:v6:rss-expanded:${limitPerSource}`), async () => {
    const feeds = [
      { source: '經濟日報', url: 'https://money.udn.com/rssfeed/news/1001/5591' },
      { source: '經濟日報', url: 'https://money.udn.com/rssfeed/news/1001/5588' },
      { source: '自由財經', url: 'https://news.ltn.com.tw/rss/business.xml' },
      { source: 'MoneyDJ', url: 'https://www.moneydj.com/KMDJ/RssCenter.aspx' },
    ]
    const [rssGroups, cnyesRows] = await Promise.all([
      Promise.all(feeds.map(async (feed) => {
        try {
          const res = await fetch(feed.url, {
            headers: {
              Accept: 'application/rss+xml, application/xml, text/xml',
              'User-Agent': 'StockVisionBot/1.0 (+https://stockvision)',
            },
          })
          if (!res.ok) throw new Error(`rss_http_${res.status}`)
          return parseRssItems(await res.text(), feed.source, limitPerSource * 10)
            .filter(isStockMarketNews)
            .slice(0, limitPerSource)
        } catch (e) {
          console.warn(`[market/news] RSS failed ${feed.url}:`, e)
          return []
        }
      })),
      fetchCnyesStockNews(limitPerSource),
    ])

    const d1Rows = await databaseForDataDomain(c.env, 'market').prepare(`
      SELECT source, title, url, published_at, summary
      FROM news
      WHERE published_at >= datetime('now', '-10 days')
      ORDER BY published_at DESC
      LIMIT 120
    `).all<any>().catch(() => ({ results: [] as any[] }))

    const bySource = new Map<string, any[]>()
    for (const row of d1Rows.results ?? []) {
      const source = String(row.source || 'StockVision').trim()
      if (/經濟日報|money\s*udn|udn/i.test(source) && !isStockMarketNews(row)) continue
      const list = bySource.get(source) ?? []
      if (list.length < limitPerSource) {
        list.push({
          source,
          title: String(row.title || '').trim(),
          url: row.url,
          published_at: row.published_at,
          summary: row.summary,
        })
        bySource.set(source, list)
      }
    }

    const merged = new Map<string, any>()
    for (const item of [...rssGroups.flat(), ...cnyesRows]) merged.set(item.url || item.title, item)
    for (const rows of bySource.values()) {
      for (const item of rows) merged.set(item.url || `${item.source}:${item.title}`, item)
    }

    const sourceCounts = new Map<string, number>()
    const balanced = Array.from(merged.values())
      .sort((a, b) => new Date(b.published_at ?? 0).getTime() - new Date(a.published_at ?? 0).getTime())
      .filter((item) => {
        const source = String(item.source || 'unknown')
        const count = sourceCounts.get(source) ?? 0
        if (count >= limitPerSource) return false
        sourceCounts.set(source, count + 1)
        return true
      })

    return balanced
  }, { freshSeconds: MARKET_NEWS_FRESH_SECONDS, staleSeconds: MARKET_NEWS_STALE_SECONDS, waitUntil: requestWaitUntil(c) })
  c.header('Cache-Control', `public, max-age=300, stale-while-revalidate=${MARKET_NEWS_STALE_SECONDS}`)
  c.header('X-SV-Cache', cached.revalidating ? `${cached.status}-stale` : cached.status)
  c.header('X-SV-Cache-Age', String(cached.ageSeconds))
  return c.json(cached.value)
})

// ════════════════════════════════════════════════════════════════════════════
// LLM routes
// ════════════════════════════════════════════════════════════════════════════
export const llm = new Hono<{ Bindings: Bindings; Variables: Variables }>()

// Explicitly retired: no external provider, cache read, or DB fan-out.
for (const path of ['/technical-analysis', '/trading-advice', '/analyst-summary', '/ask']) {
  llm.post(path, authMiddleware, adminMiddleware, (c) => c.json({
    error: '付費 AI 分析功能已停用。', code: 'paid_llm_retired',
  }, 410))
}

// ════════════════════════════════════════════════════════════════════════════
// WATCHLIST routes
// ════════════════════════════════════════════════════════════════════════════
export const watchlist = new Hono<{ Bindings: Bindings; Variables: Variables }>()
watchlist.use('*', authMiddleware, adminMiddleware)

// GET /api/watchlist — 回傳用戶追蹤清單（含股票基本資訊 + 最新報價）
watchlist.get('/', async (c) => {
  const userId = c.get('userId')
  const coreDb = databaseForDataDomain(c.env, 'core')
  const marketDb = databaseForDataDomain(c.env, 'market')
  const coreRows = await coreDb.prepare(`
    SELECT w.stock_id, w.cost_price, w.shares, w.note,
           s.symbol, s.name, s.market, s.sector
      FROM watchlist w
      JOIN stocks s ON s.id=w.stock_id
     WHERE w.user_id=?
     ORDER BY w.created_at DESC
  `).bind(userId).all<any>()
  const symbols = (coreRows.results ?? []).map((row) => String(row.symbol))
  const prices = await loadMarketPriceHistoryBySymbols(c.env, symbols, { rowsPerSymbol: 2 })
  const pricesBySymbol = new Map<string, typeof prices>()
  for (const row of prices) {
    const list = pricesBySymbol.get(row.symbol) ?? []
    list.push(row)
    pricesBySymbol.set(row.symbol, list)
  }
  const tagsBySymbol = new Map<string, string[]>()
  for (const chunk of d1SafeInChunks(symbols)) {
    if (!chunk.length) continue
    const marks = chunk.map(() => '?').join(',')
    const tags = await marketDb.prepare(`
      SELECT symbol, tag
      FROM (
        SELECT symbol, tag, weight,
               CASE tag_type WHEN 'industry_theme' THEN 0 WHEN 'subindustry' THEN 1 ELSE 2 END AS priority
          FROM finlab_taxonomy_tags
         WHERE symbol IN (${marks})
           AND ((tag_type='industry' AND source='finlab.security_categories')
             OR (tag_type IN ('industry_theme','subindustry') AND source='finlab.security_industry_themes'))
      )
      ORDER BY symbol, priority, weight DESC, tag
    `).bind(...chunk).all<{ symbol: string; tag: string }>()
    for (const row of tags.results ?? []) {
      const list = tagsBySymbol.get(row.symbol) ?? []
      if (list.length < 3) list.push(row.tag)
      tagsBySymbol.set(row.symbol, list)
    }
  }
  const results = (coreRows.results ?? []).map((row) => {
    const series = (pricesBySymbol.get(String(row.symbol)) ?? []).sort((a, b) => b.date.localeCompare(a.date))
    const latest = series[0]
    const previous = series[1]
    const close = Number(latest?.avg_price ?? latest?.close ?? 0)
    const previousClose = Number(previous?.avg_price ?? previous?.close ?? 0)
    return {
      ...row,
      close: latest ? close : null,
      open: latest?.open ?? null,
      high: latest?.high ?? null,
      low: latest?.low ?? null,
      volume: latest?.volume ?? null,
      change_pct: previousClose > 0 ? Math.round(((close - previousClose) / previousClose) * 10000) / 100 : null,
      tags: (tagsBySymbol.get(String(row.symbol)) ?? []).join(',') || null,
    }
  })
  return c.json(results ?? [])
})

watchlist.get('/:stockId', async (c) => {
  const row = await databaseForDataDomain(c.env, 'core').prepare(
    'SELECT * FROM watchlist WHERE user_id=? AND stock_id=?'
  ).bind(c.get('userId'), parseInt(c.req.param('stockId'))).first()
  return c.json(row ?? null)
})

watchlist.put('/:stockId', async (c) => {
  const userId  = c.get('userId')
  const stockId = parseId(c.req.param('stockId'))
  if (!stockId) return c.json({ error: '無效 ID' }, 400)
  const { costPrice, shares, note } = await c.req.json()
  await databaseForDataDomain(c.env, 'core').prepare(
    `INSERT INTO watchlist (user_id, stock_id, cost_price, shares, note)
     VALUES (?,?,?,?,?)
     ON CONFLICT(user_id, stock_id) DO UPDATE SET
       cost_price=excluded.cost_price, shares=excluded.shares,
       note=excluded.note, updated_at=datetime('now')`
  ).bind(userId, stockId, costPrice ?? null, shares ?? null, note ?? null).run()
  return c.json({ success: true })
})

// POST /api/watchlist/:stockId — 快速加入追蹤（不需 body）
watchlist.post('/:stockId', async (c) => {
  const userId  = c.get('userId')
  const stockId = parseId(c.req.param('stockId'))
  if (!stockId) return c.json({ error: '無效 ID' }, 400)
  await databaseForDataDomain(c.env, 'core').prepare(
    `INSERT OR IGNORE INTO watchlist (user_id, stock_id) VALUES (?,?)`
  ).bind(userId, stockId).run()
  return c.json({ success: true })
})

// DELETE /api/watchlist/:stockId — 移除追蹤
watchlist.delete('/:stockId', async (c) => {
  const userId  = c.get('userId')
  const stockId = parseId(c.req.param('stockId'))
  if (!stockId) return c.json({ error: '無效 ID' }, 400)
  await databaseForDataDomain(c.env, 'core').prepare(
    'DELETE FROM watchlist WHERE user_id=? AND stock_id=?'
  ).bind(userId, stockId).run()
  return c.json({ success: true })
})

// ════════════════════════════════════════════════════════════════════════════
// ALERTS routes
// ════════════════════════════════════════════════════════════════════════════
export const alerts = new Hono<{ Bindings: Bindings; Variables: Variables }>()
alerts.use('*', authMiddleware, adminMiddleware)

alerts.get('/', async (c) => {
  const { results } = await databaseForDataDomain(c.env, 'core').prepare(
    'SELECT a.*, s.symbol, s.name FROM alert_rules a JOIN stocks s ON a.stock_id=s.id WHERE a.user_id=? AND a.is_active=1'
  ).bind(c.get('userId')).all()
  return c.json(results)
})

alerts.post('/', async (c) => {
  const userId = c.get('userId')
  const { stockId, ruleType, threshold } = await c.req.json()

  const count = await databaseForDataDomain(c.env, 'core').prepare(
    'SELECT COUNT(*) as cnt FROM alert_rules WHERE user_id=? AND is_active=1'
  ).bind(userId).first<{ cnt: number }>()
  if ((count?.cnt ?? 0) >= 20) return c.json({ error: '最多設定 20 個警報' }, 400)

  await databaseForDataDomain(c.env, 'core').prepare(
    'INSERT INTO alert_rules (user_id, stock_id, rule_type, threshold) VALUES (?,?,?,?)'
  ).bind(userId, stockId, ruleType, threshold ?? null).run()
  return c.json({ success: true }, 201)
})

alerts.delete('/:id', async (c) => {
  const userId = c.get('userId')
  await databaseForDataDomain(c.env, 'core').prepare(
    'UPDATE alert_rules SET is_active=0 WHERE id=? AND user_id=?'
  ).bind(parseInt(c.req.param('id')), userId).run()
  return c.json({ success: true })
})

// ════════════════════════════════════════════════════════════════════════════
// NEWS routes
// ════════════════════════════════════════════════════════════════════════════
import { crawlAndStoreNews } from '../lib/news'
export const news = new Hono<{ Bindings: Bindings; Variables: Variables }>()

// POST /api/news/:stockId/crawl  →  手動觸發爬蟲（admin only）
news.post('/:stockId/crawl', authMiddleware, adminMiddleware, async (c) => {
  const stockId = parseId(c.req.param('stockId'))
  if (!stockId) return c.json({ error: '無效 ID' }, 400)
  const stock = await databaseForDataDomain(c.env, 'core').prepare('SELECT * FROM stocks WHERE id=?').bind(stockId).first<any>()
  if (!stock) return c.json({ error: '股票不存在' }, 404)
  const result = await crawlAndStoreNews(databaseForDataDomain(c.env, 'market'), stock)
  return c.json({ success: true, count: result.count, ...(result.skipped ? { skipped: result.skipped } : {}) })
})

// ════════════════════════════════════════════════════════════════════════════
// ML PREDICTION routes  (proxy → Cloud Run Python)
// ════════════════════════════════════════════════════════════════════════════
export const ml = new Hono<{ Bindings: Bindings; Variables: Variables }>()

// A session without an observed close is absent, not a bar: never send it to ml-service.
export function observedClosePriceRows<T extends { close?: unknown }>(rows: T[]): T[] {
  return rows.filter((row) => {
    const close = Number(row.close)
    return row.close != null && Number.isFinite(close) && close > 0
  })
}

ml.use('/*', authMiddleware, adminMiddleware)

// POST /api/ml/predict/:stockId
ml.post('/predict/:stockId', async (c) => {
  const stockId = parseId(c.req.param('stockId'))
  if (!stockId) return c.json({ error: '無效 ID' }, 400)
  const mlUrl = (c.env as any).ML_SERVICE_URL
  if (!mlUrl) return c.json({ error: 'ML service not configured' }, 503)

  // ── Step 1：基礎資料查詢 ──────────────────────────────────────────────────
  const stock = await databaseForDataDomain(c.env, 'core').prepare('SELECT * FROM stocks WHERE id=?').bind(stockId).first<any>()
  if (!stock) return c.json({ error: 'Stock not found' }, 404)

  const [prices, indicators, chips, news, modelAccRows, marketRiskRow] = await Promise.all([
    databaseForDataDomain(c.env, 'market').prepare('SELECT date, close, high, low, open, volume FROM stock_prices WHERE stock_id=? ORDER BY date DESC LIMIT 500').bind(stockId).all<any>(),
    databaseForDataDomain(c.env, 'market').prepare('SELECT date, ma5, ma10, ma20, ma60, rsi14, macd_hist as macdHist, bb_upper, bb_lower, atr14, plus_di14 as plusDi14, minus_di14 as minusDi14, adx14, parabolic_sar as parabolicSar, cci20, volume_weighted_rsi14 as volumeWeightedRsi14, volume_momentum_divergence_13_27_10 as volumeMomentumDivergence132710 FROM technical_indicators WHERE stock_id=? ORDER BY date DESC LIMIT 500').bind(stockId).all<any>(),
    databaseForDataDomain(c.env, 'market').prepare('SELECT date, foreign_net, trust_net, dealer_net FROM chip_data WHERE symbol=? ORDER BY date DESC LIMIT 200').bind(stock.symbol).all<any>(),
    databaseForDataDomain(c.env, 'market').prepare('SELECT date(published_at) as date, AVG(CASE sentiment WHEN \'positive\' THEN 1 WHEN \'negative\' THEN -1 ELSE 0 END) as score FROM news WHERE stock_id=? GROUP BY date(published_at) ORDER BY date DESC LIMIT 90').bind(stockId).all<any>(),
    // 各模型 30d 準確率（供 weighted_vote 動態加權）
    databaseForDataDomain(c.env, 'learning').prepare("SELECT model_name, accuracy FROM model_accuracy WHERE stock_id=? AND period='30d'").bind(stockId).all<any>(),
    // 當前市場風險環境（供 HMM Regime / LinUCB bandit context）
    databaseForDataDomain(c.env, 'core').prepare('SELECT risk_level, risk_score, twii_bias AS twii_bias_20d, twii_close FROM market_risk ORDER BY date DESC LIMIT 1').first<any>(),
  ])

  // ── Step 2：新股票自動初始化（資料不足 60 筆時）───────────────────────────
  let priceRows = observedClosePriceRows(prices.results ?? [])
  let indRows   = indicators.results ?? []

  if (priceRows.length < 60) {
    console.log(`[ML predict] ${stock.symbol} 資料不足（${priceRows.length} 筆），嘗試補資料（只有美股會從 Yahoo 補）...`)
    try {
      // 美股從 Yahoo 補缺的日期；台股回 skipped，價格只由每日 FinLab canonical 同步寫入
      await fetchAndStoreStockData(databaseForDataDomain(c.env, 'market'), c.env.KV, stock, (c.env as any).FINMIND_TOKEN)
      // 計算技術指標（約 1 秒）
      await computeAndStoreIndicators(databaseForDataDomain(c.env, 'market'), stockId)

      // 重新查詢
      const [p2, i2] = await Promise.all([
        databaseForDataDomain(c.env, 'market').prepare('SELECT date, close, high, low, open, volume FROM stock_prices WHERE stock_id=? ORDER BY date DESC LIMIT 500').bind(stockId).all<any>(),
        databaseForDataDomain(c.env, 'market').prepare('SELECT date, ma5, ma10, ma20, ma60, rsi14, macd_hist as macdHist, bb_upper, bb_lower, atr14, plus_di14 as plusDi14, minus_di14 as minusDi14, adx14, parabolic_sar as parabolicSar, cci20, volume_weighted_rsi14 as volumeWeightedRsi14, volume_momentum_divergence_13_27_10 as volumeMomentumDivergence132710 FROM technical_indicators WHERE stock_id=? ORDER BY date DESC LIMIT 500').bind(stockId).all<any>(),
      ])
      priceRows = observedClosePriceRows(p2.results ?? [])
      indRows   = i2.results ?? []
    } catch (e) {
      console.error(`[ML predict] 自動初始化失敗 ${stock.symbol}:`, e)
    }

    // 補完仍不足：台股多半是新上市，要等每日同步累積到 60 筆
    if (priceRows.length < 60) {
      return c.json({
        error: `${stock.symbol} 歷史資料不足（取得 ${priceRows.length} 筆，需 60+ 筆）。` +
               `台股價格只由每日 FinLab 同步寫入，新上市股要等累積到 60 筆；美股可能是代碼錯誤或 Yahoo 暫無資料。`,
        symbol: stock.symbol,
        data_count: priceRows.length,
      }, 422)
    }

    // 初始化成功 → 繼續往下執行 ML 預測（不 early return，讓流程一次完成）
    console.log(`[ML predict] ${stock.symbol} 初始化完成（${priceRows.length} 筆），繼續 ML 預測...`)
  }

  // ── Step 3：組裝完整 payload（含動態加權欄位）───────────────────────────────

  // real_accuracies: { "KalmanFilter": 0.65, ... }
  const realAccuracies: Record<string, number> = {}
  for (const row of (modelAccRows.results ?? []) as any[]) {
    if (row.model_name && row.accuracy != null) {
      realAccuracies[row.model_name] = parseFloat(row.accuracy)
    }
  }

  // market_env: 傳入最新市場風險指標，供 HMM Regime 偵測 + LinUCB context
  const marketEnv = marketRiskRow ? {
    risk_level:      marketRiskRow.risk_level,
    risk_score:      marketRiskRow.risk_score,
    twii_bias_20d:   marketRiskRow.twii_bias_20d ?? 0,
  } : null
  const [tradingConfig, adaptiveParams] = await Promise.all([
    getTradingConfig(c.env.KV),
    getAdaptiveParamsForRegime(c.env.KV),
  ])

  const payload = {
    stock_id:         stockId,
    symbol:           stock.symbol,
    prices:           priceRows.slice().reverse(),
    indicators:       indRows.slice().reverse(),
    chips:            (chips.results ?? []).slice().reverse(),
    sentiment_scores: (news.results ?? []).slice().reverse(),
    horizon:          14,
    trading_config:   tradingConfig,
    adaptive_params:  adaptiveParams,
    real_accuracies:  realAccuracies,   // ✅ 動態準確率加權
    market_env:       marketEnv,        // ✅ HMM Regime + LinUCB context
    // model_stats（profit_factor / expectancy）目前 D1 無此欄位，保留空物件
  }

  try {
    const cacheKey = `ml:predict:${stockId}`
    // POST = 用戶主動觸發 → 不讀 cache（GET 才讀 cache）

    const mlHeaders: Record<string, string> = { 'Content-Type': 'application/json' }
    if ((c.env as any).ML_SERVICE_SECRET) mlHeaders['X-Service-Token'] = (c.env as any).ML_SERVICE_SECRET

    const res = await fetch(`${mlUrl}/predict`, {
      method: 'POST',
      headers: mlHeaders,
      body: JSON.stringify(payload),
      signal: AbortSignal.timeout(90_000),  // 90s timeout（Modal cold start 可能需要 30-60s）
    })
    if (!res.ok) {
      const errText = await res.text().catch(() => '')
      throw new Error(`ML service HTTP ${res.status}: ${errText.slice(0, 200)}`)
    }
    const data = await res.json()

    // 快取 1 小時（供 GET 讀取）
    await c.env.KV.put(cacheKey, JSON.stringify(data), { expirationTtl: 3600 })

    // 儲存預測結果到 D1
    const d = data as any
    if (d.signal && d.forecasts) {
      await databaseForDataDomain(c.env, 'learning').prepare(
        `INSERT INTO predictions
         (stock_id, model_name, horizon, direction_accuracy, forecast_data, trade_signal, entry_price, stop_loss, target1, target2, best_model, created_at)
         VALUES (?, 'Ensemble', 14, ?, ?, ?, ?, ?, ?, ?, 1, datetime('now'))`
      ).bind(
        stockId,
        d.confidence ?? 0,
        manualPredictionForecastData(d),
        d.signal,
        d.entry_price,
        d.stop_loss,
        d.target1,
        d.target2,
      ).run()
    }

    return c.json(data)
  } catch (e: any) {
    const msg = e?.name === 'AbortError'
      ? `ML 預測逾時（90s），可能是 cold start。請 1 分鐘後重試。`
      : `ML 預測失敗：${e?.message?.slice(0, 200) ?? '未知錯誤'}`
    console.error(`[ML predict] ${stock.symbol}:`, e?.message)
    return c.json({ error: msg, symbol: stock.symbol }, 502)
  }
})

// GET /api/ml/predict/:stockId  →  取最新快取結果
ml.get('/predict/:stockId', async (c) => {
  const stockId = parseId(c.req.param('stockId'))
  if (!stockId) return c.json({ error: '無效 ID' }, 400)
  const cached = await c.env.KV.get(`ml:predict:${stockId}`)
  if (cached) return c.json(JSON.parse(cached))

  // 從 D1 取最新儲存的預測（model_name 存入時為 'ensemble' 小寫）
  const row = await databaseForDataDomain(c.env, 'learning').prepare(
    `SELECT * FROM predictions WHERE stock_id=? AND model_name='ensemble' ORDER BY generated_at DESC LIMIT 1`
  ).bind(stockId).first<any>()

  if (!row) return c.json({ error: 'No prediction available' }, 404)
  // forecasts / models / signal are pinned (never moved by the predictions run contract), so a
  // compact row is read as is: no contract fetch on this path (predictionsRunContractReaders.test.ts).
  const fd = JSON.parse(row.forecast_data ?? '{}')
  return c.json({
    signal: row.trade_signal,
    entry_price: parseFloat(row.entry_price),
    stop_loss: parseFloat(row.stop_loss),
    target1: parseFloat(row.target1),
    target2: parseFloat(row.target2),
    confidence: row.direction_accuracy,
    forecasts: fd.forecasts ?? [],
    models: fd.models ?? [],
    reasoning: fd.signal ?? '',
  })
})

// ════════════════════════════════════════════════════════════════════════════
// Market Risk routes
// ════════════════════════════════════════════════════════════════════════════

export async function attachPremarketStatusIfDegraded(env: Bindings, packet: Record<string, any>): Promise<Record<string, any>> {
  const twToday = new Date(paperExecutionNow() + 8 * 3600_000).toISOString().slice(0, 10)
  const [record, restrictionsHalt] = await Promise.all([
    readPremarketMissingSourcesRecord(env.KV, twToday),
    readPremarketRestrictionsHaltRun(env, twToday).catch(() => null),
  ])
  const label = record ? formatPremarketMissingSourcesLabel(record.missing_sources) : null
  if (!label && !restrictionsHalt) return packet
  const deadlineTw = restrictionsHalt
    ? (await readPremarketRestrictionsDeadlineState(env.KV, twToday, paperExecutionNow()).catch(() => null))?.deadlineTw ?? '08:30'
    : undefined
  return {
    ...packet,
    premarketStatus: {
      date: twToday,
      status: 'degraded',
      ...(record && label
        ? {
            missing_sources: record.missing_sources,
            label,
            deadline_tw: record.deadline_tw,
          }
        : {}),
      ...(restrictionsHalt
        ? {
            restrictions_buy_halted: true,
            restrictions_halt_label: restrictionsHalt.label,
            restrictions_deadline_tw: deadlineTw,
          }
        : {}),
    },
  }
}

// GET /api/market/risk — 取最新大盤風險（快取30分鐘）
// Public: the market fields only (publicMarketRisk). The trading level, regime monitors and outlook are admin-only.
market.get('/risk', async (c) => {
  c.header('Cache-Control', 'public, max-age=60, stale-while-revalidate=300')
  return c.json(publicMarketRisk(await loadMarketRiskPacket(c)))
})

// GET /api/market/risk/runtime — the full packet, including runtimeRisk (the level Paper buys/halts use).
market.get('/risk/runtime', authMiddleware, adminMiddleware, async (c) => {
  c.header('Cache-Control', 'private, no-store')
  return c.json(await loadMarketRiskPacket(c))
})

// KV holds the full packet (invalidated by marketRiskMaterialization on a new row); both routes read it.
// Live premarket degraded status (SPEC §G.7) is attached after cache read so cached packets never hide today's missing sources.
async function loadMarketRiskPacket(c: { env: Bindings }): Promise<Record<string, any>> {
  return attachPremarketStatusIfDegraded(c.env, await loadCachedOrBuiltMarketRiskPacket(c))
}

async function loadCachedOrBuiltMarketRiskPacket(c: { env: Bindings }): Promise<Record<string, any>> {
  const cacheKey = 'market:risk:latest:v21-runtime-level'
  const cached = await c.env.KV.get(cacheKey)
  if (cached) return JSON.parse(cached)

  // 從 D1 取最新一筆
  let row: any | null = null
  try {
    row = await databaseForDataDomain(c.env, 'core').prepare(
      'SELECT * FROM market_risk ORDER BY date DESC LIMIT 1'
    ).first<any>()
  } catch (error) {
    const message = error instanceof Error ? error.message : String(error)
    const fallback = await buildMarketRiskFallback(c.env, message)
    await c.env.KV.put(cacheKey, JSON.stringify(fallback), { expirationTtl: 300 }).catch(() => {})
    return fallback
  }

  if (!row) {
    const fallback = await buildMarketRiskFallback(c.env, 'market_risk_empty')
    await c.env.KV.put(cacheKey, JSON.stringify(fallback), { expirationTtl: 300 }).catch(() => {})
    return fallback
  }

  const regimeState = await readMarketRegimeState(c.env.KV).catch(() => null)
  const factor = (
    id: string,
    label: string,
    value: string,
    status: 'ok' | 'warn' | 'error' | 'info' | 'missing',
    source: string,
    detail = '',
  ) => ({ id, label, value, status, source, detail })
  const numberOrNull = (value: unknown): number | null => {
    if (value == null) return null
    if (typeof value === 'string' && value.trim() === '') return null
    const parsed = Number(value)
    return Number.isFinite(parsed) ? parsed : null
  }
  const formatPct = (value: number | null, digits = 2) => value == null ? 'n/a' : `${value.toFixed(digits)}%`
  const formatBillion = (value: number | null) => value == null ? 'n/a' : `${value.toFixed(1)}億`
  const twiiBias = numberOrNull(row.twii_bias)
  const foreignNet5d = numberOrNull(row.foreign_net_5d)
  const marginRatio = numberOrNull(row.margin_ratio)
  // market_risk.limit_down_pct is a fraction of the breadth sample; the factor shows percent.
  const limitDownFraction = numberOrNull(row.limit_down_pct)
  const limitDownPct = limitDownFraction == null ? null : limitDownFraction * 100
  const regimeSurface = regimeState?.regime_surface ?? {}
  const monitors = regimeState?.monitors ?? {}
  const transitionGuard = regimeState?.transition_guard ?? {}
  const legacyContextFactors = [
    factor('price_trend', '價格趨勢', formatPct(twiiBias), twiiBias == null ? 'missing' : twiiBias < -3 ? 'error' : twiiBias < -1 ? 'warn' : 'ok', 'market_risk.twii_bias', `TWII close ${row.twii_close ?? 'n/a'} vs MA20 ${row.twii_ma20 ?? 'n/a'}`),
    factor('volatility', '波動', row.vix != null ? `VIX ${Number(row.vix).toFixed(1)}` : `${Number(row.twii_vol20 ?? 0).toFixed(2)}%`, String(row.vix_level ?? '').toLowerCase().includes('high') ? 'warn' : 'info', 'market_risk.vix_twii_vol20'),
    factor('breadth', '市場廣度', formatPct(limitDownPct), limitDownPct == null ? 'missing' : limitDownPct > 3 ? 'error' : limitDownPct > 1 ? 'warn' : 'ok', 'market_risk.limit_down_pct', `limit_down_count=${row.limit_down_count ?? 'n/a'}`),
    factor('chips', '籌碼', formatBillion(foreignNet5d), foreignNet5d == null ? 'missing' : foreignNet5d < 0 ? 'warn' : 'ok', 'market_risk.foreign_net_5d', `foreign_consecutive_sell=${row.foreign_consecutive_sell ?? 0}`),
    factor('leverage', '槓桿', formatPct(marginRatio), marginRatio == null ? 'missing' : marginRatio > 40 ? 'warn' : 'info', 'market_risk.margin_ratio'),
    factor('regime', 'Regime', regimeState?.label ?? 'missing', regimeState ? (regimeState.family === 'bear' ? 'warn' : 'ok') : 'error', regimeState?.source === 'legacy_label' ? 'legacy_regime_fallback' : 'market_regime_state', `run_date=${regimeState?.run_date ?? 'missing'}`),
    factor('global_risk', '全球風險', String((monitors as any).global_event_pressure ?? (regimeSurface as any).global_risk ?? 'context'), (regimeSurface as any).global_risk > 0.6 ? 'warn' : 'info', 'market_regime_state.monitors'),
    factor('lppls', 'LPPLS', String((monitors as any).lppls ?? 'context'), (transitionGuard as any).bubble_risk ? 'warn' : 'info', 'market_regime_state.monitors.lppls'),
    factor('hawkes', 'Hawkes', String((monitors as any).hawkes ?? 'context'), (transitionGuard as any).contagion_risk ? 'warn' : 'info', 'market_regime_state.monitors.hawkes'),
  ]
  const factorPacket = await loadMarketRegimeFactorPacket(
    databaseForDataDomain(c.env, 'market'),
    row.date,
  ).catch(() => null)
  const nowMs = Date.now()
  const todayTw = new Date(nowMs + 8 * 3600_000).toISOString().slice(0, 10)
  const [canonicalOverview, creditTradingBase, institutionalFlows, regimeContext, usMarketSignal, globalEventContext, marketRiskDetail, runtimeRisk, usdTwdRecord, creditHyOasRecord, creditProxyRecord, todayFredFailedMarker, latestDueCreditTradingDate] = await Promise.all([
    loadCanonicalMarketOverview(databaseForDataDomain(c.env, 'market')),
    loadCanonicalCreditTrading(databaseForDataDomain(c.env, 'market')),
    loadCanonicalInstitutionalFlows(databaseForDataDomain(c.env, 'market')),
    loadCanonicalRegimeContext(databaseForDataDomain(c.env, 'market')),
    loadLatestUsMarketSignal(databaseForDataDomain(c.env, 'market')),
    loadGdeltGlobalEventContext(databaseForDataDomain(c.env, 'market')),
    loadMarketRiskDetailBreakdown(databaseForDataDomain(c.env, 'market')),
    loadRuntimeMarketRisk(c.env),
    readUsdTwdRate(c.env.KV).catch(() => null),
    readCreditHyOas(c.env.KV).catch(() => null),
    readCreditProxy(c.env.KV).catch(() => null),
    c.env.KV.get(`${CREDIT_FRED_FAILED_PREFIX}${todayTw}`).catch(() => null),
    resolveLatestDueCreditTradingDate(c.env.KV, nowMs).catch(() => null),
  ])
  // Claude C2: if latest us_market_signals row has null hy_spread, look back up to 10 days for recent non-null hy_spread.
  const d1HySignal = usMarketSignal?.hySpread != null
    ? {
      date: usMarketSignal.date,
      hySpread: usMarketSignal.hySpread,
      hySpreadChange: usMarketSignal.hySpreadChange,
      source: 'us_market_signals.hy_spread',
    }
    : await loadRecentUsHySpread(
      databaseForDataDomain(c.env, 'market'),
      shiftIsoDate(todayTw, -CREDIT_D1_LOOKBACK_DAYS),
    )
  const latestSessionDate = [row?.date, usMarketSignal?.date, latestDueCreditTradingDate]
    .filter((d): d is string => typeof d === 'string' && /^\d{4}-\d{2}-\d{2}$/.test(d))
    .sort()
    .at(-1) ?? null
  const fredFailedToday = (usMarketSignal != null && usMarketSignal.hySpread == null)
    || Boolean(todayFredFailedMarker)
  const credit = resolveCreditStress(creditHyOasRecord, d1HySignal, creditProxyRecord, todayTw, {
    latestSessionDate,
    fredFailedToday,
  })
  const effectiveUsSignal = buildEffectiveUsSignal(usMarketSignal, credit)
  const fx = resolveUsdTwd(usdTwdRecord, regimeContext)
  const effectiveRegimeContext = {
    ...(regimeContext ?? {}),
    usdTwd: fx.usdTwd,
    usdTwdChangePct: fx.usdTwdChangePct,
    usdTwdSource: fx.source,
    usdTwdSourceDate: fx.sourceDate,
  }
  const creditTrading = creditTradingBase
  const businessCycle = regimeContext?.businessCycle ?? businessCycleFromFactorPacket(factorPacket, row.date)
  const fxContextFactor = fx.usdTwd != null && fx.source && fx.source !== 'canonical_regime_context_daily.world_index'
    ? {
      id: 'usd_twd',
      label: '美元兌台幣',
      value: fx.usdTwd.toFixed(3),
      raw_value: fx.usdTwd,
      status: 'info' as const,
      source: fx.source,
      source_date: fx.sourceDate,
      detail: fx.usdTwdChangePct == null
        ? `Yahoo TWD=X（${fx.sourceDate ?? 'n/a'}）`
        : `日變動 ${signedPctText(fx.usdTwdChangePct)}（Yahoo TWD=X，${fx.sourceDate ?? 'n/a'}）`,
    }
    : null
  const regimeContextFactors = Array.isArray(regimeContext?.factors)
    ? regimeContext.factors.map((item: any) => (fxContextFactor && item?.id === 'usd_twd' ? fxContextFactor : item))
    : (fxContextFactor ? [fxContextFactor] : [])
  const contextFactors = [
    ...regimeContextFactors,
    ...(factorPacket?.factors ?? legacyContextFactors),
  ]
  const marketOutlook = buildMarketOptimisticOutlook({
    marketRiskRow: row,
    regimeState,
    factorPacket,
  })
  const fearGreedIndex = buildFearGreedIndex({
    row,
    canonicalOverview,
    regimeContext: effectiveRegimeContext,
    usSignal: effectiveUsSignal,
  })
  const hedgeSentimentFactors = buildHedgeSentimentFactors({
    row,
    regimeContext: effectiveRegimeContext,
    usSignal: effectiveUsSignal,
  })
  const hedgeSentiment = buildHedgeSentiment({
    row,
    regimeContext: effectiveRegimeContext,
    usSignal: effectiveUsSignal,
    factors: hedgeSentimentFactors,
  })
  const rawSummary = String(row.risk_summary ?? '').trim()
  const packetSummary = rawSummary && !rawSummary.includes('V4 weighted factors')
    ? rawSummary
    : `市場風險 ${Math.round(Number(factorPacket?.score ?? row.risk_score ?? 0))}/100，等級 ${factorPacket?.level ?? row.risk_level ?? 'unknown'}。`

  const data = {
    date:                   row.date,
    vix:                    row.vix,
    vixLevel:               row.vix_level,
    twiiClose:              row.twii_close,
    twiiVol20:              row.twii_vol20,
    twiiMa20:               row.twii_ma20,
    twiiBias:              row.twii_bias,
    foreignConsecutiveSell: row.foreign_consecutive_sell,
    foreignNet5d:           row.foreign_net_5d,
    marginRatio:            row.margin_ratio,
    limitDownCount:         row.limit_down_count,
    limitDownPct:           row.limit_down_pct,
    riskScore:              factorPacket?.score ?? row.risk_score,
    riskLevel:              factorPacket?.level ?? row.risk_level,
    riskOwner:              factorPacket ? 'market_regime_factor_packets' : 'market_risk_fallback',
    riskStatus:             factorPacket ? 'ready' : 'degraded',
    runtimeRisk,
    riskSummary:            packetSummary,
    calculatedAt:           row.calculated_at,
    breadthSnapshot:        canonicalOverview?.breadthSnapshot ?? null,
    marketStats:            canonicalOverview?.marketStats ?? null,
    marketDataScope:        canonicalOverview?.marketStats?.scope ?? null,
    marketVolume:           canonicalOverview?.marketStats?.volume ?? null,
    marketTurnoverAmount:   canonicalOverview?.marketStats?.amount ?? null,
    creditTrading,
    marginBalance:          creditTrading?.marginBalance ?? null,
    marginBalanceValue:     creditTrading?.marginBalanceValue ?? null,
    marginBalanceUnits:     creditTrading?.marginBalanceUnits ?? null,
    marginBalanceUnit:      creditTrading?.marginBalanceUnit ?? null,
    shortBalance:           creditTrading?.shortBalance ?? null,
    shortBalanceValue:      creditTrading?.shortBalanceValue ?? null,
    shortBalanceUnits:      creditTrading?.shortBalanceUnits ?? null,
    marginBalanceChangePct: creditTrading?.marginBalanceChangePct ?? null,
    shortBalanceChangePct:  creditTrading?.shortBalanceChangePct ?? null,
    putCallRatio:           regimeContext?.putCallRatio ?? null,
    largeTraderNet:         regimeContext?.largeTraderNet ?? null,
    usdTwd:                 fx.usdTwd,
    usdTwdChangePct:        fx.usdTwdChangePct,
    fxStatus:               fx.fxStatus,
    institutionalFlows,
    businessCycle,
    regimeContext,
    usMarketSignal,
    globalEventContext,
    marketRiskDetail,
    fearGreedIndex,
    hedgeSentiment,
    hedgeSentimentFactors,
    dataSourcePriority: [
      'FinLab canonical materialized tables',
      'market_risk / market_regime_factor_packets',
      'TAIFEX MIS only for live night futures',
    ],
    materializationGaps: {
      factorPacket: factorPacket ? null : `market_regime_factor_packets missing for ${row.date}`,
      putCallRatio: regimeContext?.missing?.putCallRatio ? 'FinLab tw_option_put_call_ratio not materialized' : null,
      largeTraderNet: regimeContext?.missing?.largeTraderNet ? 'FinLab tw_taifex_futures_large_trader not materialized' : null,
      usdTwd: fx.usdTwd == null
        ? 'KV market:fx:usd_twd:latest missing (Yahoo TWD=X failed) and FinLab world_index USD/TWD not materialized'
        : null,
    },
    regimeState: regimeState ? {
      label: regimeState.label,
      family: regimeState.family,
      runDate: regimeState.run_date,
      computedAt: regimeState.computed_at,
      source: regimeState.source,
      regimeSurface: regimeState.regime_surface,
      transitionGuard: regimeState.transition_guard,
      monitors: regimeState.monitors,
    } : null,
    marketOutlook,
    factorPacket,
    contextFactors,
  }

  // The runtime level flips at the TW date change, and a non-ready one when a late receipt lands: re-read sooner.
  const untilTwMidnight = 86400 - Math.floor(((Date.now() + 8 * 3600_000) % 86400_000) / 1000)
  const ttl = Math.max(60, Math.min(runtimeRisk?.status === 'ready' ? 1800 : 300, untilTwMidnight))
  await c.env.KV.put(cacheKey, JSON.stringify(data), { expirationTtl: ttl })
  return data
}

// GET /api/market/risk/history?days=30 — 歷史風險趨勢（admin / service only）
market.get('/risk/history', async (c) => {
  const authError = await requireAdminOrServiceToken(c)
  if (authError) return authError
  const days = Math.min(parsePosInt(c.req.query('days'), 30), 90)
  const since = new Date(Date.now() - days * 86400000).toISOString().split('T')[0]
  const { results: riskRows } = await databaseForDataDomain(c.env, 'core').prepare(
    `SELECT date, risk_score, risk_level, vix, twii_close, twii_vol20, twii_bias,
            foreign_consecutive_sell, foreign_net_5d
     FROM market_risk WHERE date >= ? ORDER BY date ASC`
  ).bind(since).all<any>()
  const { results: packetRows } = await databaseForDataDomain(c.env, 'market').prepare(
    `SELECT date, score, level, schema_version, generated_at
       FROM market_regime_factor_packets
      WHERE date >= ?
      ORDER BY date ASC`
  ).bind(since).all<any>()
  const packetByDate = new Map((packetRows ?? []).map((packet: any) => [String(packet.date), packet]))
  const results = (riskRows ?? []).map((row: any) => {
    const packet = packetByDate.get(String(row.date)) as any
    return {
      ...row,
      raw_risk_score: row.risk_score,
      raw_risk_level: row.risk_level,
      risk_score: packet?.score ?? row.risk_score,
      risk_level: packet?.level ?? row.risk_level,
      factor_packet_schema_version: packet?.schema_version ?? null,
      factor_packet_generated_at: packet?.generated_at ?? null,
      risk_owner: packet ? 'market_regime_factor_packets' : 'market_risk_fallback',
    }
  })
  return c.json(results)
})

// GET /api/market/ex-dividend — 除權除息預告（admin / service only）
market.get('/ex-dividend', async (c) => {
  const authError = await requireAdminOrServiceToken(c)
  if (authError) return authError
  const raw = await c.env.KV.get('market:ex_dividend_forecast')
  if (!raw) return c.json([])
  return c.json(JSON.parse(raw))
})

// GET /api/market/attention-stocks — 注意股清單（admin / service only）
market.get('/attention-stocks', async (c) => {
  const authError = await requireAdminOrServiceToken(c)
  if (authError) return authError
  const raw = await c.env.KV.get('market:attention_stocks')
  if (!raw) return c.json([])
  return c.json(JSON.parse(raw))
})

// ─── 聊天對話持久化 ────────────────────────────────────────────────────────────
export const chat = new Hono<{ Bindings: Bindings; Variables: Variables }>()
// GET  /api/chat/sessions?stockId=   取對話列表（userId 從 JWT 取，非 query param）
// GET  /api/chat/sessions/:id/messages       取對話訊息
// POST /api/chat/sessions                    建立 session
// POST /api/chat/sessions/:id/messages       新增訊息（user + assistant）
// DELETE /api/chat/sessions/:id              刪除對話

chat.use('/*', authMiddleware, adminMiddleware)

chat.get('/sessions', async (c) => {
  // Fix: userId 從 JWT 取，不信任 query param
  const userId  = String(c.get('userId'))
  const stockId = c.req.query('stockId')
  const { results } = await databaseForDataDomain(c.env, 'core').prepare(`
    SELECT cs.*, s.symbol, s.name as stock_name,
           (SELECT content FROM chat_messages WHERE session_id=cs.id ORDER BY created_at DESC LIMIT 1) as last_message
    FROM chat_sessions cs
    LEFT JOIN stocks s ON cs.stock_id = s.id
    WHERE cs.user_id=? ${stockId ? 'AND cs.stock_id=?' : ''}
    ORDER BY cs.updated_at DESC LIMIT 20
  `).bind(...(stockId ? [userId, parseInt(stockId)] : [userId])).all<any>()
  return c.json(results ?? [])
})

chat.get('/sessions/:id/messages', async (c) => {
  const sessionId = parseId(c.req.param('id'))
  if (!sessionId) return c.json({ error: '無效 ID' }, 400)

  // Fix IDOR: 確認 session 屬於當前用戶
  const session = await databaseForDataDomain(c.env, 'core').prepare(
    'SELECT user_id FROM chat_sessions WHERE id=?'
  ).bind(sessionId).first<{ user_id: string }>()
  if (!session) return c.json({ error: '對話不存在' }, 404)
  if (String(session.user_id) !== String(c.get('userId'))) {
    return c.json({ error: '無權限' }, 403)
  }

  const before = parseId(c.req.query('before'))  // 往前翻頁：載入比此 ID 更早的訊息
  const limit  = Math.min(parsePosInt(c.req.query('limit'), 50), 100)

  const { results } = await databaseForDataDomain(c.env, 'core').prepare(
    before
      ? 'SELECT id, role, content, created_at FROM chat_messages WHERE session_id=? AND id < ? ORDER BY id DESC LIMIT ?'
      : 'SELECT id, role, content, created_at FROM chat_messages WHERE session_id=? ORDER BY id DESC LIMIT ?'
  ).bind(...(before ? [sessionId, before, limit] : [sessionId, limit])).all<any>()

  // 回傳時反轉為時間正序（前端顯示用）
  return c.json((results ?? []).reverse())
})

chat.post('/sessions', async (c) => {
  // Fix: userId 永遠從 JWT 取
  const userId  = String(c.get('userId'))
  const { stockId, title } = await c.req.json()
  const result = await databaseForDataDomain(c.env, 'core').prepare(`
    INSERT INTO chat_sessions (user_id, stock_id, title) VALUES (?,?,?)
  `).bind(userId, stockId ?? null, title ?? null).run()
  return c.json({ id: result.meta?.last_row_id, userId, stockId })
})

chat.post('/sessions/:id/messages', async (c) => {
  const sessionId = parseId(c.req.param('id'))
  if (!sessionId) return c.json({ error: '無效 ID' }, 400)

  // Fix IDOR: 確認 session 屬於當前用戶
  const session = await databaseForDataDomain(c.env, 'core').prepare(
    'SELECT user_id FROM chat_sessions WHERE id=?'
  ).bind(sessionId).first<{ user_id: string }>()
  if (!session) return c.json({ error: '對話不存在' }, 404)
  if (String(session.user_id) !== String(c.get('userId'))) {
    return c.json({ error: '無權限' }, 403)
  }

  const { role, content } = await c.req.json()
  if (!['user', 'assistant'].includes(role) || !content) {
    return c.json({ error: 'invalid role or content' }, 400)
  }

  // Fix: 限制 content 長度，防止超大 payload 塞滿 D1
  const safeContent = typeof content === 'string' ? content.slice(0, 8000) : ''
  if (!safeContent) return c.json({ error: 'content 不可為空' }, 400)

  await databaseForDataDomain(c.env, 'core').prepare(
    'INSERT INTO chat_messages (session_id, role, content) VALUES (?,?,?)'
  ).bind(sessionId, role, safeContent).run()
  await databaseForDataDomain(c.env, 'core').prepare(
    "UPDATE chat_sessions SET updated_at=datetime('now') WHERE id=?"
  ).bind(sessionId).run()
  return c.json({ ok: true })
})

chat.delete('/sessions/:id', async (c) => {
  const sessionId = parseId(c.req.param('id'))
  if (!sessionId) return c.json({ error: '無效 ID' }, 400)

  // Fix IDOR: 確認 session 屬於當前用戶（或 admin 可刪任何 session）
  const session = await databaseForDataDomain(c.env, 'core').prepare(
    'SELECT user_id FROM chat_sessions WHERE id=?'
  ).bind(sessionId).first<{ user_id: string }>()
  if (!session) return c.json({ error: '對話不存在' }, 404)
  const isAdmin = c.get('userRole') === 'admin'
  if (!isAdmin && String(session.user_id) !== String(c.get('userId'))) {
    return c.json({ error: '無權限' }, 403)
  }

  await databaseForDataDomain(c.env, 'core').prepare('DELETE FROM chat_sessions WHERE id=?').bind(sessionId).run()
  return c.json({ ok: true })
})

// ─── 交易模擬損益查詢 ──────────────────────────────────────────────────────────
ml.use('/trade-performance/*', rateLimitMiddleware('api'))
ml.use('/trade-history/*', rateLimitMiddleware('api'))
// system-logs 只有 admin 能看（包含內部 Cron 錯誤細節）
ml.use('/system-logs*', adminMiddleware)


// GET /api/ml/system-logs
ml.get('/system-logs', async (c) => {
  const limit = parsePosInt(c.req.query('limit'), 50)
  const level = c.req.query('level')  // filter by 'error' | 'warn' | 'info'
  const whereLevel = level ? `AND level=?` : ''
  const params = level ? [limit, level] : [limit]
  const { results } = await databaseForDataDomain(c.env, 'ops').prepare(`
    SELECT * FROM system_logs
    ${level ? 'WHERE level=?' : ''}
    ORDER BY created_at DESC LIMIT ?
  `).bind(...(level ? [level, limit] : [limit])).all<any>()
  return c.json(results ?? [])
})

ml.get('/trade-performance/:stockId', async (c) => {
  const stockId = parseId(c.req.param('stockId'))
  if (!stockId) return c.json({ error: '無效 ID' }, 400)
  const { results } = await databaseForDataDomain(c.env, 'learning').prepare(`
    SELECT tp.*,
           ma.accuracy, ma.profit_factor as acc_profit_factor
    FROM trade_performance tp
    LEFT JOIN model_accuracy ma
      ON tp.stock_id = ma.stock_id AND tp.model_name = ma.model_name AND ma.period = tp.period
    WHERE tp.stock_id=?
    ORDER BY tp.period, tp.profit_factor DESC NULLS LAST
  `).bind(stockId).all<any>()
  return c.json(results ?? [])
})

ml.get('/trade-performance/global', async (c) => {
  // 全局績效統計（所有股票加總）
  const { results } = await databaseForDataDomain(c.env, 'learning').prepare(`
    SELECT model_name, period,
           SUM(total_trades)  as total_trades,
           SUM(win_trades)    as win_trades,
           SUM(total_pnl_pct) as total_pnl,
           ROUND(CAST(SUM(win_trades) AS REAL) / SUM(total_trades), 3) as win_rate,
           AVG(profit_factor) as avg_profit_factor,
           AVG(expectancy)    as avg_expectancy,
           AVG(avg_pnl_r)     as avg_r
    FROM trade_performance
    WHERE total_trades >= 5
    GROUP BY model_name, period
    ORDER BY period, avg_profit_factor DESC NULLS LAST
  `).all<any>()
  return c.json(results ?? [])
})

// 某支股票的逐筆模擬交易記錄
ml.get('/trade-history/:stockId', async (c) => {
  const stockId = parseId(c.req.param('stockId'))
  if (!stockId) return c.json({ error: '無效 ID' }, 400)
  const limit   = parsePosInt(c.req.query('limit'), 50)
  return c.json(await readPredictionTradeHistory(c.env, stockId, limit))
})

// ─── ML 準確率查詢 ────────────────────────────────────────────────────────────
ml.get('/accuracy/:stockId', async (c) => {
  const stockId = parseId(c.req.param('stockId'))
  if (!stockId) return c.json({ error: '無效 ID' }, 400)
  const { results } = await databaseForDataDomain(c.env, 'learning').prepare(`
    SELECT model_name, accuracy, total_count, correct_count, avg_price_error, period, last_updated
    FROM model_accuracy
    WHERE stock_id=?
    ORDER BY period, accuracy DESC
  `).bind(stockId).all<any>()
  return c.json(results ?? [])
})

ml.get('/accuracy/global', async (c) => {
  // 跨所有股票的準確率統計
  const { results } = await databaseForDataDomain(c.env, 'learning').prepare(`
    SELECT model_name, period,
           SUM(total_count) as total, SUM(correct_count) as correct,
           ROUND(CAST(SUM(correct_count) AS REAL) / SUM(total_count), 3) as accuracy
    FROM model_accuracy
    WHERE total_count >= 5
    GROUP BY model_name, period
    ORDER BY period, accuracy DESC
  `).all<any>()
  return c.json(results ?? [])
})

// ════════════════════════════════════════════════════════════════════════════
// Notification routes  GET /api/notifications
// ════════════════════════════════════════════════════════════════════════════
export const notifications = new Hono<{ Bindings: Bindings; Variables: Variables }>()
notifications.use('/*', authMiddleware, adminMiddleware)

// GET /api/notifications — 未讀通知列表
notifications.get('/', async (c) => {
  const userId = c.get('userId')
  const { results } = await databaseForDataDomain(c.env, 'core').prepare(
    `SELECT id, stock_symbol, rule_type, threshold, triggered_price, created_at
     FROM alert_notifications WHERE user_id=? AND is_read=0
     ORDER BY created_at DESC LIMIT 20`
  ).bind(userId).all<any>()
  return c.json(results ?? [])
})

// GET /api/notifications/count — 未讀數量（badge 用）
notifications.get('/count', async (c) => {
  const userId = c.get('userId')
  const row = await databaseForDataDomain(c.env, 'core').prepare(
    'SELECT COUNT(*) as cnt FROM alert_notifications WHERE user_id=? AND is_read=0'
  ).bind(userId).first<{ cnt: number }>()
  return c.json({ count: row?.cnt ?? 0 })
})

// POST /api/notifications/read-all — 全部標為已讀
notifications.post('/read-all', async (c) => {
  const userId = c.get('userId')
  await databaseForDataDomain(c.env, 'core').prepare(
    "UPDATE alert_notifications SET is_read=1 WHERE user_id=? AND is_read=0"
  ).bind(userId).run()
  return c.json({ success: true })
})

// ════════════════════════════════════════════════════════════════════════════
// System Status  GET /api/system/status
// ════════════════════════════════════════════════════════════════════════════
export const system = new Hono<{ Bindings: Bindings; Variables: Variables }>()

// Ops freshness counters are not public: no page reaches this without a login (only /obs uses
// it, as an admin), so unauthenticated callers get 401 instead of DB row counts. The packet is
// shared across admins and cached for 2 minutes; /obs polls it every minute.
system.get('/status', async (c) => {
  const authError = await requireAdminOrServiceToken(c)
  if (authError) return authError
  const ttlSeconds = 120
  const cached = await readThroughWorkerCache(c.env.KV, workerReadCacheKey('system:status:v1'), () => buildSystemStatusPacket(c.env), {
    ttlSeconds,
    bypass: shouldBypassWorkerReadCache(c.req.query('fresh')),
    waitUntil: requestWaitUntil(c),
  })
  for (const [name, value] of Object.entries(workerReadCacheHeaders(cached, ttlSeconds))) c.header(name, value)
  return c.json(cached.value)
})

async function buildSystemStatusPacket(env: Bindings) {
  const marketDb = databaseForDataDomain(env, 'market')
  const coreDb = databaseForDataDomain(env, 'core')

  // 查各資料表最新一筆的日期
  const [
    latestPrice,
    latestChip,
    latestNews,
    latestPrediction,
    latestMarketRisk,
    totalStocks,
    totalNews,
    dbSize,
  ] = await Promise.all([
    marketDb.prepare(`
      SELECT latest.date AS d, COUNT(prices.stock_id) AS cnt
        FROM (SELECT date FROM stock_prices ORDER BY date DESC LIMIT 1) latest
        LEFT JOIN stock_prices prices ON prices.date = latest.date
       GROUP BY latest.date
    `).first<any>(),
    marketDb.prepare('SELECT MAX(date) as d FROM chip_data').first<any>(),
    marketDb.prepare('SELECT MAX(published_at) as d, COUNT(*) as cnt FROM news').first<any>(),
    // MAX(generated_at) walked idx_pred_stock_generated end to end (~392K learning rows per call,
    // 7.06M rows on 2026-11-25); prediction_date leads idx_pred_date_model_stock, so MAX is one seek.
    databaseForDataDomain(env, 'learning').prepare('SELECT MAX(prediction_date) as d FROM predictions').first<any>(),
    coreDb.prepare('SELECT date, risk_level, risk_score, calculated_at FROM market_risk ORDER BY date DESC LIMIT 1').first<any>(),
    coreDb.prepare('SELECT COUNT(*) as cnt FROM stocks WHERE in_current_watchlist=1').first<any>(),
    marketDb.prepare('SELECT COUNT(*) as cnt FROM news').first<any>(),
    // Size of the frozen legacy DB while it is still bound; null after retirement.
    (optionalLegacyDatabase(env)?.prepare("SELECT SUM(pgsize * ncell) as sz FROM dbstat").first<any>() ?? Promise.resolve(null)).catch(() => null),
  ])

  // 判斷各資料是否為今日（台灣交易日）
  const today     = new Date().toISOString().split('T')[0]
  const yesterday = new Date(Date.now() - 86400000).toISOString().split('T')[0]
  const isRecent  = (dateStr: string | null, allowYesterday = true) => {
    if (!dateStr) return false
    const d = dateStr.split('T')[0]
    return d === today || (allowYesterday && d === yesterday)
  }

  const priceDate      = latestPrice?.d ?? null
  const chipDate       = latestChip?.d ?? null
  const newsDate       = latestNews?.d ? latestNews.d.split('T')[0] : null
  const predictionDate = latestPrediction?.d ? latestPrediction.d.split('T')[0] : null
  const riskDate       = latestMarketRisk?.date ?? null

  // 整體狀態：全部都有今日或昨日資料才算 ok
  const priceOk      = isRecent(priceDate)
  const chipOk       = isRecent(chipDate)
  const newsOk       = isRecent(newsDate)
  const predOk       = isRecent(predictionDate)
  const riskOk       = isRecent(riskDate)

  const allOk    = priceOk && chipOk
  const hasWarn  = !priceOk || !chipOk

  return {
    overall: allOk ? 'ok' : hasWarn ? 'warning' : 'stale',
    updatedAt: new Date().toISOString(),
    data: {
      prices: {
        lastDate:  priceDate,
        isRecent:  priceOk,
        rowCount:  latestPrice?.cnt ?? 0,
        rowCountScope: 'latest_session',
      },
      chips: {
        lastDate:  chipDate,
        isRecent:  chipOk,
      },
      news: {
        lastDate:  newsDate,
        isRecent:  newsOk,
        rowCount:  totalNews?.cnt ?? 0,
      },
      predictions: {
        lastDate:  predictionDate,
        isRecent:  predOk,
      },
      marketRisk: {
        lastDate:    riskDate,
        isRecent:    riskOk,
        riskLevel:   latestMarketRisk?.risk_level ?? null,
        riskScore:   latestMarketRisk?.risk_score ?? null,
        calculatedAt: latestMarketRisk?.calculated_at ?? null,
      },
    },
    meta: {
      activeStocks: totalStocks?.cnt ?? 0,
      dbSizeBytes:  dbSize?.sz ?? null,
    },
  }
}


// ══════════════════════════════════════════════════════════════════════════════
// 每日選股推薦 & 族群資金流向
// ══════════════════════════════════════════════════════════════════════════════
export const recommendations = new Hono<{ Bindings: Bindings; Variables: Variables }>()

recommendations.use('/*', authMiddleware)

const FINAL_RECOMMENDATION_WHERE = "signal IS NOT NULL AND confidence IS NOT NULL AND score_components LIKE '%score_v2%'"
const FINAL_RECOMMENDATION_ROW_WHERE = "r.signal IS NOT NULL AND r.confidence IS NOT NULL AND r.score_components LIKE '%score_v2%'"
const CARD_RECOMMENDATION_ROW_WHERE = `(
  COALESCE(r.has_buy_signal, 0) = 1
  OR UPPER(COALESCE(r.signal, '')) IN ('BUY', 'STRONG_BUY', 'POTENTIAL_BUY')
  OR COALESCE(CASE WHEN json_valid(r.alpha_allocation) THEN json_extract(r.alpha_allocation, '$.potential_buy') END, 0) IN (1, 'true')
  OR COALESCE(CASE WHEN json_valid(r.alpha_allocation) THEN json_extract(r.alpha_allocation, '$.selected') END, 0) IN (1, 'true')
  OR COALESCE(r.watch_points, '') LIKE '%allocation:potential_buy%'
)`

function isEmergingRecommendation(row: Record<string, any>): boolean {
  return String(row.recommendation_lane ?? '').toLowerCase() === 'emerging_watchlist'
    || String(row.market_segment ?? '').toUpperCase() === 'EMERGING'
}

function finiteNumber(value: unknown): number | null {
  const n = typeof value === 'number' ? value : Number(value)
  return Number.isFinite(n) ? n : null
}

type InstitutionalRawCardRow = {
  key: string
  label: string
  buy_shares: number | null
  sell_shares: number | null
  net_shares: number | null
}

function buildInstitutionalRawToday(row: Record<string, any> | null | undefined): Record<string, any> | null {
  if (!row) return null
  const rows: InstitutionalRawCardRow[] = [
    {
      key: 'foreign',
      label: '外資',
      buy_shares: finiteNumber(row.foreign_buy),
      sell_shares: finiteNumber(row.foreign_sell),
      net_shares: finiteNumber(row.foreign_net),
    },
    {
      key: 'trust',
      label: '投信',
      buy_shares: finiteNumber(row.trust_buy),
      sell_shares: finiteNumber(row.trust_sell),
      net_shares: finiteNumber(row.trust_net),
    },
    {
      key: 'dealer',
      label: '自營商',
      buy_shares: finiteNumber(row.dealer_buy),
      sell_shares: finiteNumber(row.dealer_sell),
      net_shares: finiteNumber(row.dealer_net),
    },
  ]
  const hasData = rows.some((item) => (
    item.buy_shares != null || item.sell_shares != null || item.net_shares != null
  ))
  if (!hasData) return null
  return {
    schema_version: 'institutional_raw_card_v1',
    date: String(row.date ?? ''),
    source: 'chip_data',
    unit: 'shares',
    rows,
    total_net_shares: rows.reduce((sum, item) => sum + (item.net_shares ?? 0), 0),
  }
}

function normalizeBrokerRankRow(row: Record<string, any>): Record<string, any> {
  return {
    rank: finiteNumber(row.rank_no),
    broker_code: row.broker_code == null ? null : String(row.broker_code),
    broker_name: row.broker_name == null ? null : String(row.broker_name),
    buy_lots: finiteNumber(row.buy_lots ?? row.buy_shares),
    sell_lots: finiteNumber(row.sell_lots ?? row.sell_shares),
    net_lots: finiteNumber(row.net_lots ?? row.net_shares),
  }
}

function buildBrokerTopFlowsToday(
  row: Record<string, any> | null | undefined,
  date: string,
  rankRows: Record<string, any>[] = [],
): Record<string, any> {
  const topBuy = rankRows
    .filter((rankRow) => String(rankRow.rank_side ?? '').toLowerCase() === 'buy')
    .sort((a, b) => Number(a.rank_no ?? 999) - Number(b.rank_no ?? 999))
    .slice(0, 5)
    .map(normalizeBrokerRankRow)
  const topSell = rankRows
    .filter((rankRow) => String(rankRow.rank_side ?? '').toLowerCase() === 'sell')
    .sort((a, b) => Number(a.rank_no ?? 999) - Number(b.rank_no ?? 999))
    .slice(0, 5)
    .map(normalizeBrokerRankRow)
  if (!row) {
    return {
      schema_version: 'broker_top_flows_card_v1',
      date,
      source: 'canonical_broker_flow_daily',
      unit: 'lots',
      top_buy: topBuy,
      top_sell: topSell,
      aggregate: null,
      missing_reason: topBuy.length || topSell.length ? null : 'no_canonical_broker_flow_row_for_symbol_date',
      materialization_gap: topBuy.length || topSell.length ? null : 'broker_level_top5_not_materialized_in_d1',
    }
  }
  return {
    schema_version: 'broker_top_flows_card_v1',
    date: String(row.date ?? date),
    source: String(row.source ?? 'canonical_broker_flow_daily'),
    unit: 'lots',
    top_buy: topBuy,
    top_sell: topSell,
    aggregate: {
      market_segment: row.market_segment ?? null,
      buy_lots: finiteNumber(row.buy_shares),
      sell_lots: finiteNumber(row.sell_shares),
      net_lots: finiteNumber(row.net_shares),
      dominant_net_lots: finiteNumber(row.dominant_net_shares),
      gross_imbalance_lots: finiteNumber(row.gross_imbalance_shares),
      estimated_amount: finiteNumber(row.estimated_amount),
      broker_count: finiteNumber(row.broker_count),
      concentration: finiteNumber(row.concentration),
    },
    missing_reason: topBuy.length || topSell.length ? null : 'broker_level_detail_table_missing',
    materialization_gap: topBuy.length || topSell.length
      ? null
      : 'FinLab broker_transactions was compressed into canonical_broker_flow_daily aggregates; broker_code/name top5 rows are not persisted yet.',
  }
}


function roundMetric(value: number | null, digits = 3): number | null {
  if (value == null || !Number.isFinite(value)) return null
  const factor = 10 ** digits
  return Math.round(value * factor) / factor
}

function jaccard(left: Set<string>, right: Set<string>): number | null {
  const union = new Set([...left, ...right])
  if (union.size === 0) return null
  let intersection = 0
  for (const symbol of left) if (right.has(symbol)) intersection += 1
  return intersection / union.size
}

function binaryCorr(left: Set<string>, right: Set<string>, universeSize: number): number | null {
  if (universeSize <= 1) return null
  let both = 0
  for (const symbol of left) if (right.has(symbol)) both += 1
  const leftOnly = left.size - both
  const rightOnly = right.size - both
  const neither = Math.max(0, universeSize - both - leftOnly - rightOnly)
  const denom = Math.sqrt(
    (both + leftOnly) *
    (rightOnly + neither) *
    (both + rightOnly) *
    (leftOnly + neither),
  )
  if (!Number.isFinite(denom) || denom <= 0) return null
  return ((both * neither) - (leftOnly * rightOnly)) / denom
}

export async function buildDailyPipelineSummaries(
  opsDb: Bindings['DB'],
  coreDb: Bindings['DB'],
  learningDb: Bindings['DB'],
  date: string,
  archiveEnv: Pick<Bindings, 'DB' | 'ARTIFACTS'> | null = null,
  archiveReader: FunnelArchiveReader | null = archiveEnv ? new FunnelArchiveReader(archiveEnv) : null,
): Promise<Record<string, any>> {
  // Same run as the recommendation evidence (resolveRecommendationFunnelRun): the latest
  // successful run. A rerun still writing (status='error') or failed is reported only as
  // latest_attempt, never mixed into the summary counts.
  const [latestRun, latestAttempt] = await Promise.all([
    opsDb.prepare(`
    SELECT run_id, date, status, universe_count, candidate_count, final_count, emerging_count, metadata, created_at
      FROM screener_funnel_runs
     WHERE date = ?
       AND status = 'success'
     ORDER BY created_at DESC
     LIMIT 1
  `).bind(date).first<any>(),
    opsDb.prepare(`
    SELECT run_id, status, created_at
      FROM screener_funnel_runs
     WHERE date = ?
     ORDER BY created_at DESC
     LIMIT 1
  `).bind(date).first<any>(),
  ])
  // Equal to the summary run normally; a newer run_id here is a rerun still writing or failed.
  const latestFunnelAttempt = latestAttempt?.run_id
    ? { run_id: latestAttempt.run_id, status: latestAttempt.status, created_at: latestAttempt.created_at }
    : null
  if (!latestRun?.run_id) {
    const funnelArchive = await loadDrainedDatasetArchiveStatus(opsDb, 'ops_funnel_hot_v1', 'screener_funnel_items', date)
    return {
      funnel_summary: funnelArchive.archived
        ? {
            schema_version: 'daily_pipeline_funnel_summary_v1',
            date,
            archived: true,
            status_label: ARCHIVED_STATUS_LABEL,
            archived_before_date: funnelArchive.archived_before_date,
          }
        : null,
      strategy_summary: null,
      latest_funnel_attempt: latestFunnelAttempt,
    }
  }

  // Every read below depends only on latestRun: one parallel fan-out instead of ~9 sequential
  // D1 round trips. Only signalCounts must wait, for the seed list from ops-db (cross-DB IN).
  const runId = latestRun.run_id
  const seedSignalCounts = async () => {
    // GROUP BY +symbol keeps the (run_id, stage, decision) index; DISTINCT ... ORDER BY symbol made the
    // planner walk the run's whole (run_id, symbol, ...) index instead (5.6k vs 1.2k rows, 2026-11-27 run).
    const seedSymbols = await opsDb.prepare(`
    SELECT json_group_array(symbol) AS symbols FROM (
      SELECT symbol FROM screener_funnel_items
       WHERE run_id=? AND stage='l1_candidate_seed_after_overlay' AND decision='selected'
       GROUP BY +symbol
    )
  `).bind(runId).first<any>()
    // Recommendations are a mutable daily snapshot; created_at is not a run watermark.
    // Scope by date and exact seed membership, and do not claim immutable run lineage.
    return coreDb.prepare(`
    SELECT COUNT(DISTINCT symbol) AS recommendation_count,
           COUNT(DISTINCT CASE WHEN signal IN ('BUY','STRONG_BUY') THEN symbol END) AS buy_signal_count,
           COUNT(DISTINCT CASE WHEN signal='HOLD' THEN symbol END) AS hold_count,
           COUNT(DISTINCT CASE WHEN signal IN ('SELL','STRONG_SELL') THEN symbol END) AS sell_count,
           COUNT(DISTINCT CASE WHEN signal IS NULL OR signal NOT IN ('BUY','STRONG_BUY','HOLD','SELL','STRONG_SELL') THEN symbol END) AS other_count
      FROM daily_recommendations
     WHERE date=?
       AND symbol IN (SELECT value FROM json_each(?))
  `).bind(date, seedSymbols?.symbols ?? '[]').first<any>().catch(() => null)
  }
  // A failed matrix read must not pass for "no canonical matrix": record which read failed so the
  // summary says read_failed (and the log names the error) instead of silently falling back.
  const matrixReadErrors: string[] = []
  const noteMatrixReadError = (read: string, error: unknown): null => {
    const message = error instanceof Error ? error.message : String(error)
    matrixReadErrors.push(`${read}: ${message.slice(0, 200)}`)
    console.warn(`[daily-pipeline-summary] ${read} read failed:`, message)
    return null
  }
  // Learning-db reads start here (in flight together with the ops/core reads below). Named so the
  // matrix/labeler contract tests can extract the exact SQL.
  // Cells carry their run header's signal_date; keying on it uses the matrix
  // key prefix instead of scanning the whole matrix. rowid keeps the former order.
  const rawMatrixRowsRead = learningDb.prepare(`
    SELECT symbol, strategy_id
      FROM strategy_label_matrix_v4
     WHERE signal_date = (SELECT signal_date FROM strategy_label_matrix_runs_v4 WHERE producer_run_id = ?)
       AND producer_run_id = ?
       AND production_owner = 1
       AND strategy_hit = 1
       AND EXISTS (
         SELECT 1 FROM strategy_label_matrix_runs_v4 mr
          WHERE mr.producer_run_id=strategy_label_matrix_v4.producer_run_id
            AND mr.status='ready'
            AND mr.labeler_version IN (${STRATEGY_FORMAL_LABELER_VERSIONS.map(() => '?').join(',')})
            AND mr.labeler_version=strategy_label_matrix_v4.labeler_version
       )
     ORDER BY strategy_label_matrix_v4.rowid
  `).bind(
    runId,
    runId,
    ...STRATEGY_FORMAL_LABELER_VERSIONS,
  ).all<any>().catch((error: unknown) => { noteMatrixReadError('raw_matrix_rows', error); return null })
  const referenceCountRead = learningDb.prepare(`
    SELECT COUNT(*) AS candidate_count
      FROM selection_reference_snapshots_v1
     WHERE producer_run_id = ?
       AND hard_gate_passed = 1
       AND EXISTS (
         SELECT 1 FROM strategy_label_matrix_runs_v4 mr
          WHERE mr.producer_run_id=selection_reference_snapshots_v1.producer_run_id
            AND mr.status='ready'
            AND mr.labeler_version IN (${STRATEGY_FORMAL_LABELER_VERSIONS.map(() => '?').join(',')})
            AND mr.labeler_version=selection_reference_snapshots_v1.strategy_labeler_version
       )
  `).bind(
    runId,
    ...STRATEGY_FORMAL_LABELER_VERSIONS,
  ).first<any>().catch((error: unknown) => noteMatrixReadError('reference_count', error))
  const matrixRunRead = learningDb.prepare(`
    SELECT status, reference_candidate_count, expected_cell_count, persisted_cell_count
      FROM strategy_label_matrix_runs_v4
     WHERE producer_run_id=?
       AND status='ready'
       AND labeler_version IN (${STRATEGY_FORMAL_LABELER_VERSIONS.map(() => '?').join(',')})
  `).bind(
    runId,
    ...STRATEGY_FORMAL_LABELER_VERSIONS,
  ).first<any>().catch((error: unknown) => noteMatrixReadError('matrix_run', error))
  const [
    { results: stageRows },
    signalCounts,
    reasonRows,
    rawMatrixRead,
    referenceCount,
    matrixRun,
    [routerStage, finalStage],
    registryActiveRows,
  ] = await Promise.all([
    opsDb.prepare(`
    SELECT stage,
           COUNT(DISTINCT symbol) AS total_count,
           COUNT(DISTINCT CASE WHEN decision = 'pass' THEN symbol END) AS pass_count,
           COUNT(DISTINCT CASE WHEN decision = 'selected' THEN symbol END) AS selected_count,
           COUNT(DISTINCT CASE WHEN decision = 'observe' THEN symbol END) AS observe_count,
           COUNT(DISTINCT CASE WHEN decision = 'drop' THEN symbol END) AS drop_count
      FROM screener_funnel_items
     WHERE run_id = ?
     GROUP BY stage
  `).bind(runId).all<any>(),
    seedSignalCounts(),
    // Elimination reasons of the formal ML gate (non-pass rows only); L0 reasons come from the run's
    // conservation receipt, L1/signals from counters already read.
    opsDb.prepare(`
    SELECT stage, decision, reason_code, COUNT(DISTINCT symbol) AS symbol_count
      FROM screener_funnel_items
     WHERE run_id = ?
       AND stage = 'layer3_formal_ml_gate'
       AND decision != 'pass'
     GROUP BY stage, decision, reason_code
  `).bind(runId).all<StageReasonRow>().then((res) => res.results ?? [], () => [] as StageReasonRow[]),
    rawMatrixRowsRead,
    referenceCountRead,
    matrixRunRead,
    // Archived (pointer) evidence of older dates is read back from R2 for display; rows it
    // cannot read back are reported in strategy_summary.archived_unresolved, not hidden.
    Promise.all([
      loadFunnelStageStrategyRows(opsDb, archiveEnv, latestRun.run_id, 'l1_candidate_seed_after_overlay', archiveReader),
      loadFunnelStageStrategyRows(opsDb, archiveEnv, latestRun.run_id, 'final_selection', archiveReader),
    ]),
    // name rides on the same active-registry read (display label for the flow-tracking table).
    learningDb.prepare(`
    SELECT strategy_id, name
      FROM strategy_spec_registry
     WHERE status = 'active'
     ORDER BY strategy_id, updated_at DESC
  `).all<any>().catch(() => ({ results: [] as any[] })),
  ])
  const recommendationCount = finiteNumber(signalCounts?.recommendation_count)
  const buySignalCount = finiteNumber(signalCounts?.buy_signal_count)
  const holdCount = finiteNumber(signalCounts?.hold_count)
  const layers = buildDailyFunnelLayers(latestRun, stageRows ?? [], signalCounts, reasonRows)
  const routerRows = routerStage.rows
  const finalRows = finalStage.rows
  const archivedUnresolved = {
    l15_router_slate: routerStage.archived_unresolved,
    final_recommendation: finalStage.archived_unresolved,
  }
  const setsFromStrategyRows = (rows: any[]): Map<string, Set<string>> => {
    const out = new Map<string, Set<string>>()
    for (const row of rows ?? []) {
      const symbol = String(row.symbol ?? '').trim()
      const strategyId = String(row.strategy_id ?? '').trim()
      if (!symbol || !strategyId) continue
      const symbols = out.get(strategyId) ?? new Set<string>()
      symbols.add(symbol)
      out.set(strategyId, symbols)
    }
    return out
  }
  const rawMatrixRows = rawMatrixRead?.results ?? []
  const rawStrategySymbols = new Map<string, Set<string>>()
  for (const row of rawMatrixRows) {
    const symbol = String(row.symbol ?? '').trim()
    const strategyId = String(row.strategy_id ?? '').trim()
    if (!symbol || !strategyId) continue
    const symbols = rawStrategySymbols.get(strategyId) ?? new Set<string>()
    symbols.add(symbol)
    rawStrategySymbols.set(strategyId, symbols)
  }
  const routerStrategySymbols = setsFromStrategyRows(routerRows ?? [])
  const finalStrategySymbols = setsFromStrategyRows(finalRows ?? [])
  const hasCanonicalRawMatrix = rawMatrixRead != null
    && matrixRun?.status === 'ready'
    && Number(matrixRun.reference_candidate_count ?? -1) === Number(referenceCount?.candidate_count ?? -2)
    && Number(matrixRun.expected_cell_count ?? -1) === Number(matrixRun.persisted_cell_count ?? -2)
  const strategySymbols = hasCanonicalRawMatrix ? rawStrategySymbols : routerStrategySymbols
  const candidateCount = hasCanonicalRawMatrix
    ? Number(referenceCount?.candidate_count ?? 0)
    : new Set((routerRows ?? []).map((row: any) => String(row.symbol ?? '').trim()).filter(Boolean)).size
  const registryActiveIds = new Set(
    (registryActiveRows.results ?? [])
      .map((row: any) => String(row.strategy_id ?? '').trim())
      .filter(Boolean),
  )
  const strategyDisplayNames = new Map<string, string>()
  for (const spec of DEFAULT_STRATEGY_SPECS) if (spec.name) strategyDisplayNames.set(spec.id, spec.name)
  // Registry rows win over the built-in defaults; the newest active version of an id comes first.
  const registryNamed = new Set<string>()
  for (const row of registryActiveRows.results ?? []) {
    const id = String(row.strategy_id ?? '').trim()
    const name = String(row.name ?? '').trim()
    if (!id || !name || registryNamed.has(id)) continue
    registryNamed.add(id)
    strategyDisplayNames.set(id, name)
  }
  const defaultActiveIds = DEFAULT_STRATEGY_SPECS
    .filter((spec) => spec.status === 'active')
    .map((spec) => spec.id)
  const activeStrategyIds = registryActiveIds.size ? registryActiveIds : new Set(defaultActiveIds)
  for (const strategyId of activeStrategyIds) {
    if (!strategySymbols.has(strategyId)) strategySymbols.set(strategyId, new Set())
    if (!routerStrategySymbols.has(strategyId)) routerStrategySymbols.set(strategyId, new Set())
    if (!finalStrategySymbols.has(strategyId)) finalStrategySymbols.set(strategyId, new Set())
  }
  const strategyDisplayIds = [...new Set([...activeStrategyIds, ...strategySymbols.keys()])]
  const strategyUniverseSize = Math.max(candidateCount, finiteNumber(latestRun.final_count) ?? 0)
  const strategyCounts = strategyDisplayIds
    .map((strategy_id) => {
      const symbols = strategySymbols.get(strategy_id) ?? new Set<string>()
      return {
      strategy_id,
      display_name: strategyDisplayNames.get(strategy_id) ?? null,
      selected_count: symbols.size,
      symbols: [...symbols].sort(),
      status: activeStrategyIds.has(strategy_id) ? 'active' : 'observed',
      source: registryActiveIds.has(strategy_id) ? 'strategy_spec_registry' : activeStrategyIds.has(strategy_id) ? 'default_strategy_specs' : 'strategy_evidence',
    }
    })
    .sort((a, b) => b.selected_count - a.selected_count || a.strategy_id.localeCompare(b.strategy_id))
  const buildPairwise = (sets: Map<string, Set<string>>, universeSize: number): Array<Record<string, any>> => {
    const rows: Array<Record<string, any>> = []
    const entries = [...sets.entries()].sort(([a], [b]) => a.localeCompare(b))
    for (let i = 0; i < entries.length; i += 1) {
      for (let j = i + 1; j < entries.length; j += 1) {
        const [leftId, leftSet] = entries[i]
        const [rightId, rightSet] = entries[j]
        const overlap = [...leftSet].filter((symbol) => rightSet.has(symbol)).length
        rows.push({
          left: leftId,
          right: rightId,
          overlap,
          jaccard: roundMetric(jaccard(leftSet, rightSet)),
          corr: roundMetric(binaryCorr(leftSet, rightSet, universeSize)),
        })
      }
    }
    return rows
  }
  const projectedStrategyUniverseSize = (rows: any[]) => new Set(
    rows.map((row) => String(row.symbol ?? '').trim()).filter(Boolean),
  ).size
  const pairwise = buildPairwise(strategySymbols, strategyUniverseSize)
  const routerPairwise = buildPairwise(routerStrategySymbols, Math.max(1, projectedStrategyUniverseSize(routerRows ?? [])))
  const finalPairwise = buildPairwise(finalStrategySymbols, Math.max(1, projectedStrategyUniverseSize(finalRows ?? [])))
  const avg = (values: Array<number | null | undefined>) => {
    const clean = values.filter((value): value is number => value != null && Number.isFinite(value))
    return clean.length ? roundMetric(clean.reduce((sum, value) => sum + value, 0) / clean.length) : null
  }

  // Only query O-1 drain archive status when non-permanent funnel stages are absent (0 extra ops queries on hot dates).
  const hasEphemeralStages = (stageRows ?? []).some(
    (row: any) => row?.stage && row.stage !== 'final_selection' && row.stage !== 'scoring',
  )
  const funnelArchive = hasEphemeralStages
    ? { archived: false, status_label: null, archived_before_date: null }
    : await loadDrainedDatasetArchiveStatus(opsDb, 'ops_funnel_hot_v1', 'screener_funnel_items', date)

  return {
    funnel_summary: {
      schema_version: 'daily_pipeline_funnel_summary_v1',
      source_of_truth: 'same_run_conservation_receipt + protected_stage_evidence + scoped_signals',
      run_id: latestRun.run_id,
      status: latestRun.status,
      date: latestRun.date,
      created_at: latestRun.created_at,
      universe_count: layers[0].input_count,
      candidate_count: layers[0].passed,
      final_count: finiteNumber(latestRun.final_count),
      recommendation_count: recommendationCount,
      buy_signal_count: buySignalCount,
      hold_count: holdCount,
      emerging_count: finiteNumber(latestRun.emerging_count),
      layers,
      stage_counts: stageRows ?? [],
      latest_attempt: latestFunnelAttempt,
      ...(funnelArchive.archived
        ? {
            archived: true,
            status_label: ARCHIVED_STATUS_LABEL,
            archived_before_date: funnelArchive.archived_before_date,
          }
        : {}),
    },
    strategy_summary: {
      schema_version: 'daily_active_strategy_summary_v2',
      source_of_truth: hasCanonicalRawMatrix
        ? 'strategy_label_matrix_v4 + selection_reference_snapshots_v1'
        : 'legacy_fallback:screener_funnel_items.l1_candidate_seed_after_overlay',
      raw_matrix_status: hasCanonicalRawMatrix ? 'canonical_v4' : matrixReadErrors.length ? 'read_failed' : 'legacy_fallback',
      raw_matrix_read_errors: matrixReadErrors,
      raw_matrix_coverage: matrixRun ? {
        status: matrixRun.status,
        reference_candidates: Number(matrixRun.reference_candidate_count ?? 0),
        expected_cells: Number(matrixRun.expected_cell_count ?? 0),
        persisted_cells: Number(matrixRun.persisted_cell_count ?? 0),
      } : null,
      run_id: latestRun.run_id,
      candidate_count: candidateCount,
      active_strategy_count: activeStrategyIds.size,
      observed_strategy_count: strategySymbols.size,
      // >0: those funnel items' strategies are missing (archived evidence not read back).
      archived_unresolved: archivedUnresolved,
      strategies: strategyCounts,
      pairwise,
      avg_jaccard: avg(pairwise.map((row) => row.jaccard)),
      avg_corr: avg(pairwise.map((row) => row.corr)),
      overlap_metrics: {
        l1_raw_strategy_hit: {
          universe: 'all_l0_hard_gate_survivors',
          pairwise,
          avg_jaccard: avg(pairwise.map((row) => row.jaccard)),
          avg_corr: avg(pairwise.map((row) => row.corr)),
        },
        l15_router_slate: {
          universe: 'post_l15_router_slate',
          pairwise: routerPairwise,
          avg_jaccard: avg(routerPairwise.map((row) => row.jaccard)),
          avg_corr: avg(routerPairwise.map((row) => row.corr)),
        },
        final_recommendation: {
          universe: 'final_selection',
          pairwise: finalPairwise,
          avg_jaccard: avg(finalPairwise.map((row) => row.jaccard)),
          avg_corr: avg(finalPairwise.map((row) => row.corr)),
        },
      },
    },
  }
}

type DailyPipelineSectorAggregateRow = {
  sector: string
  count: number
  avg_score: number | null
  avg_chip: number | null
  avg_tech: number | null
  symbols: string | null
  buy_signal_count: number
  hold_count: number
  generated_at: string | null
}

const DAILY_PIPELINE_VIEW_MAX_BYTES = 512_000
const DAILY_PIPELINE_STRATEGY_LIMIT = 64
const DAILY_PIPELINE_PAIRWISE_LIMIT = 120

function compactDailyPipelineStrategySummary(summary: Record<string, any> | null | undefined): Record<string, any> | null {
  if (!summary) return null
  const rawStrategies = Array.isArray(summary.strategies) ? summary.strategies : []
  const strategies = rawStrategies
    .map((row: Record<string, any>) => ({
      strategy_id: row.strategy_id,
      display_name: row.display_name ?? null,
      selected_count: row.selected_count,
      status: row.status,
      source: row.source,
    }))
    .sort((left: Record<string, any>, right: Record<string, any>) => (
      Number(right.selected_count ?? 0) - Number(left.selected_count ?? 0)
      || String(left.strategy_id ?? '').localeCompare(String(right.strategy_id ?? ''))
    ))
    .slice(0, DAILY_PIPELINE_STRATEGY_LIMIT)
  const rawPairwise = Array.isArray(summary.pairwise) ? summary.pairwise : []
  const pairwise = rawPairwise
    .map((row: Record<string, any>) => ({
      left: row.left,
      right: row.right,
      overlap: row.overlap,
      jaccard: row.jaccard,
      corr: row.corr,
    }))
    .sort((left: Record<string, any>, right: Record<string, any>) => (
      Number(right.overlap ?? 0) - Number(left.overlap ?? 0)
      || Math.abs(Number(right.corr ?? 0)) - Math.abs(Number(left.corr ?? 0))
      || String(left.left ?? '').localeCompare(String(right.left ?? ''))
      || String(left.right ?? '').localeCompare(String(right.right ?? ''))
    ))
    .slice(0, DAILY_PIPELINE_PAIRWISE_LIMIT)
  return {
    schema_version: summary.schema_version,
    source_of_truth: summary.source_of_truth,
    raw_matrix_status: summary.raw_matrix_status,
    raw_matrix_coverage: summary.raw_matrix_coverage,
    raw_matrix_read_errors: summary.raw_matrix_read_errors ?? [],
    run_id: summary.run_id,
    candidate_count: summary.candidate_count,
    active_strategy_count: summary.active_strategy_count,
    observed_strategy_count: summary.observed_strategy_count,
    archived_unresolved: summary.archived_unresolved,
    strategies_total_count: rawStrategies.length,
    strategies_truncated: rawStrategies.length > strategies.length,
    strategies,
    pairwise_total_count: rawPairwise.length,
    pairwise_truncated: rawPairwise.length > pairwise.length,
    pairwise,
    avg_jaccard: summary.avg_jaccard,
    avg_corr: summary.avg_corr,
  }
}
async function buildDailyPipelineViewPayload(
  opsDb: Bindings['DB'],
  coreDb: Bindings['DB'],
  learningDb: Bindings['DB'],
  date: string,
  archiveEnv: Pick<Bindings, 'DB' | 'ARTIFACTS'> | null = null,
): Promise<Record<string, any>> {
  const [pipelineSummaries, sectorResult] = await Promise.all([
    buildDailyPipelineSummaries(opsDb, coreDb, learningDb, date, archiveEnv),
    coreDb.prepare(`
      WITH eligible AS (
        SELECT COALESCE(
                 NULLIF(TRIM(r.industry), ''),
                 NULLIF(TRIM(r.sector), ''),
                 NULLIF(TRIM(r.market_segment), ''),
                 '未分類'
               ) AS sector,
               r.symbol, r.score, r.chip_score, r.tech_score,
               r.signal, r.has_buy_signal, r.created_at
          FROM daily_recommendations r
          LEFT JOIN stocks s ON s.id = r.stock_id
         WHERE r.date = ?
           AND ${FINAL_RECOMMENDATION_ROW_WHERE}
           AND COALESCE(r.recommendation_lane, '') != 'emerging_watchlist'
           AND UPPER(COALESCE(r.market_segment, s.market, '')) NOT IN ('EMERGING', 'ESB', 'ROTC')
      )
      SELECT sector,
             COUNT(*) AS count,
             ROUND(AVG(COALESCE(score, 0)), 3) AS avg_score,
             ROUND(AVG(COALESCE(chip_score, 0)), 3) AS avg_chip,
             ROUND(AVG(COALESCE(tech_score, 0)), 3) AS avg_tech,
             GROUP_CONCAT(symbol) AS symbols,
             SUM(CASE WHEN signal IN ('BUY', 'STRONG_BUY') OR has_buy_signal = 1 THEN 1 ELSE 0 END) AS buy_signal_count,
             SUM(CASE WHEN signal = 'HOLD' THEN 1 ELSE 0 END) AS hold_count,
             MAX(created_at) AS generated_at
        FROM eligible
       GROUP BY sector
       ORDER BY count DESC, avg_score DESC, sector ASC
    `).bind(date).all<DailyPipelineSectorAggregateRow>(),
  ])

  const rows = sectorResult.results ?? []
  const counts = rows.reduce(
    (total, row) => ({
      recommendation_count: total.recommendation_count + Number(row.count ?? 0),
      buy_signal_count: total.buy_signal_count + Number(row.buy_signal_count ?? 0),
      hold_count: total.hold_count + Number(row.hold_count ?? 0),
    }),
    { recommendation_count: 0, buy_signal_count: 0, hold_count: 0 },
  )
  const generatedAt = rows
    .map((row) => String(row.generated_at ?? '').trim())
    .filter(Boolean)
    .sort()
    .pop() ?? null
  const sectorSummary = rows.slice(0, 8).map((row) => {
    const symbols = String(row.symbols ?? '')
      .split(',')
      .map((symbol) => symbol.trim())
      .filter(Boolean)
      .slice(0, 4)
    return {
      sector: row.sector,
      count: Number(row.count ?? 0),
      avgScore: Number(row.avg_score ?? 0),
      avgChip: Number(row.avg_chip ?? 0),
      avgTech: Number(row.avg_tech ?? 0),
      symbols,
      themeText: `${Number(row.count ?? 0)} 檔正式推薦`,
      rotationText: `BUY ${Number(row.buy_signal_count ?? 0)} / HOLD ${Number(row.hold_count ?? 0)}`,
      strategyText: '策略命中彙總見 Active strategy',
      reasonText: 'daily_recommendations pipeline aggregate',
    }
  })
  const fallbackFunnelSummary = {
    schema_version: 'daily_pipeline_funnel_summary_v1',
    source_of_truth: 'daily_recommendations.pipeline_aggregate',
    run_id: null,
    status: 'materialized',
    date,
    ...counts,
    layers: [buildFinalSignalLayer({
      ...counts, sell_count: null, other_count: null,
    })],
    stage_counts: [],
    latest_attempt: pipelineSummaries.latest_funnel_attempt ?? null,
  }
  const funnelSummary = pipelineSummaries.funnel_summary
    ? pipelineSummaries.funnel_summary
    : fallbackFunnelSummary

  const payload = {
    schema_version: 'daily_pipeline_view_v1',
    counts,
    funnel_summary: funnelSummary,
    strategy_summary: compactDailyPipelineStrategySummary(pipelineSummaries.strategy_summary),
    sector_summary: sectorSummary,
    generated_at: generatedAt,
  }
  const payloadBytes = new TextEncoder().encode(JSON.stringify(payload)).byteLength
  if (payloadBytes > DAILY_PIPELINE_VIEW_MAX_BYTES) {
    throw new Error(`daily_pipeline_view_payload_too_large:${payloadBytes}/${DAILY_PIPELINE_VIEW_MAX_BYTES}`)
  }
  return payload
}

function formatAbsTwdAmountFromBillion(value: number): string {
  const abs = Math.abs(value)
  if (abs < 0.01 && abs > 0) return `${Math.round(abs * 10_000)}萬`
  return `${abs.toFixed(2)}億`
}

function formatSignedTwdAmountFromBillion(value: number): string {
  if (!Number.isFinite(value)) return '待同步'
  const direction = value >= 0 ? '買超' : '賣超'
  return `${direction} ${formatAbsTwdAmountFromBillion(value)}`
}

function formatSignedLots(value: number | null | undefined): string | null {
  if (value == null || !Number.isFinite(value)) return null
  const direction = value >= 0 ? '買超' : '賣超'
  return `${direction} ${Math.round(Math.abs(value)).toLocaleString('en-US')} 張`
}

function totalInstitutionalNetLots(institutionalRawToday: Record<string, any> | null | undefined): number | null {
  const shares = finiteNumber(institutionalRawToday?.total_net_shares)
  return shares == null ? null : shares / 1000
}

function brokerAggregateNetLots(brokerTopFlowsToday: Record<string, any> | null | undefined): number | null {
  const aggregate = brokerTopFlowsToday?.aggregate
  return finiteNumber(aggregate?.net_lots ?? aggregate?.dominant_net_lots)
}

function buildChipDisplaySummary(
  row: Record<string, any>,
  institutionalRawToday: Record<string, any> | null | undefined,
  brokerTopFlowsToday: Record<string, any> | null | undefined,
  brokerEvidence: Record<string, any> | null,
): Record<string, any> {
  const isEmerging = isEmergingRecommendation(row)
  const primaryAmount = finiteNumber(
    isEmerging
      ? row.broker_chip_cash_total_5d ?? row.chip_cash_total_5d
      : row.chip_cash_total_5d ?? (finiteNumber(row.chip_cash_foreign_5d) ?? 0) + (finiteNumber(row.chip_cash_trust_5d) ?? 0),
  )
  const brokerAmount = finiteNumber(brokerEvidence?.broker_net_amount_5d_billion ?? row.broker_chip_cash_total_5d)
  const institutionalLots = totalInstitutionalNetLots(institutionalRawToday)
  const brokerLots = brokerAggregateNetLots(brokerTopFlowsToday)
  const secondaryParts = [
    institutionalLots == null ? null : `法人今日${formatSignedLots(institutionalLots)}`,
    brokerLots == null ? null : `分點當日${formatSignedLots(brokerLots)}`,
    brokerAmount == null ? null : `分點5日${formatSignedTwdAmountFromBillion(brokerAmount)}`,
  ].filter(Boolean)

  return {
    schema_version: 'chip_display_summary_v1',
    primary_label: isEmerging ? '分點5日' : '籌碼5日',
    primary_text: primaryAmount == null ? '待同步' : formatSignedTwdAmountFromBillion(primaryAmount),
    primary_unit: 'twd_billion',
    primary_value: primaryAmount,
    primary_source: isEmerging
      ? 'canonical_broker_flow_daily.estimated_amount_5d'
      : 'daily_recommendations.foreign_net_5d+trust_net_5d',
    secondary_text: secondaryParts.length ? secondaryParts.join(' / ') : null,
    as_of_date: String(row.date ?? ''),
  }
}

function buildEmergingBrokerEvidence(row: Record<string, any>): Record<string, any> | null {
  if (!isEmergingRecommendation(row)) return null
  const amountBillion = finiteNumber(row.broker_chip_cash_total_5d ?? row.chip_cash_total_5d)
  const netShares = finiteNumber(row.broker_net_shares_5d)
  if ((amountBillion == null || amountBillion === 0) && (netShares == null || netShares === 0)) return null
  const latestAmount = finiteNumber(row.broker_chip_cash_latest)
  const brokerCount = finiteNumber(row.broker_count_latest)
  const concentration = finiteNumber(row.broker_concentration_latest)
  const sourceDate = String(row.broker_flow_source_date ?? row.date ?? '')
  const source = String(row.broker_flow_source ?? 'finlab.rotc_broker_transactions')
  const direction = (amountBillion ?? 0) >= 0 ? '買超' : '賣超'
  const reasonParts = [`券商分點近5日${direction}${formatAbsTwdAmountFromBillion(amountBillion ?? 0)}`]
  if (brokerCount != null) reasonParts.push(`券商數${Math.round(brokerCount)}`)
  if (concentration != null) reasonParts.push(`集中度${concentration.toFixed(2)}`)
  return {
    source,
    source_date: sourceDate,
    broker_net_amount_5d_billion: amountBillion ?? 0,
    broker_net_amount_latest_billion: latestAmount ?? null,
    broker_net_shares_5d: netShares ?? null,
    broker_count_latest: brokerCount ?? null,
    concentration_latest: concentration ?? null,
    reason: reasonParts.join('、'),
  }
}

function isScoreV2Payload(value: unknown): value is Record<string, any> {
  return Boolean(value && typeof value === 'object' && !Array.isArray(value) && (value as any).version === SCORE_V2_VERSION)
}

function normalizeScoreV2ReasonText(reason: unknown): string {
  const text = typeof reason === 'string' ? reason.trim() : ''
  if (!text) return ''
  return text
    .replace(/^【籌碼】[^｜\n]+｜/, '')
    .replace(/【技術】/g, 'Technical:')
    .replace(/【ML】/g, 'ML Edge:')
    .replace(/｜/g, '; ')
    .trim()
}

function mergeEmergingBrokerReason(reason: unknown, evidence: Record<string, any> | null): string | unknown {
  if (!evidence) return reason
  const chipReason = String(evidence.reason ?? '券商分點資料已更新')
  const text = normalizeScoreV2ReasonText(reason)
  if (!text) return `Score V2 Chip Flow evidence: ${chipReason}`
  if (text.includes(chipReason)) return text
  return text.includes('Score V2')
    ? `${text}; Chip Flow evidence: ${chipReason}`
    : `Score V2 Chip Flow evidence: ${chipReason}; ${text}`
}

function mergeEmergingBrokerScoreComponents(scoreComponents: unknown, evidence: Record<string, any> | null): unknown {
  if (!evidence) return scoreComponents
  if (!isScoreV2Payload(scoreComponents)) {
    return scoreComponents ? { ...(scoreComponents as Record<string, any>), chipEvidence: evidence } : null
  }
  const reasons = Array.isArray(scoreComponents.reasons)
    ? scoreComponents.reasons.map(String).filter(Boolean)
    : []
  reasons.push(`chipFlowEvidence:${String(evidence.reason ?? 'broker evidence updated')}`)
  return {
    ...scoreComponents,
    chipEvidence: evidence,
    reasons: Array.from(new Set(reasons)),
  }
}

function mergeEmergingBrokerWatchPoints(points: unknown, evidence: Record<string, any> | null): string[] {
  const list = Array.isArray(points) ? points.map((p) => String(p ?? '')).filter(Boolean) : []
  if (!evidence) return list
  const filtered = list.filter((p) => !p.includes('籌碼資料不足：興櫃或資料源未提供三大法人明細'))
  filtered.push(
    `chip_source=${evidence.source},source_date=${evidence.source_date},broker_net_amount_5d=${evidence.broker_net_amount_5d_billion},broker_net_shares_5d=${evidence.broker_net_shares_5d ?? 'n/a'},broker_count=${evidence.broker_count_latest ?? 'n/a'},concentration=${evidence.concentration_latest ?? 'n/a'}`,
  )
  return Array.from(new Set(filtered))
}

// The full view of one day exceeds the Worker's 128 MB, so it is served only when asked for by name.
export function resolveDailyRecommendationView(requestedView: string | undefined): 'card' | 'full' | 'pipeline' {
  return requestedView === 'full' || requestedView === 'pipeline' ? requestedView : 'card'
}

// GET /api/recommendations/daily?date=YYYY-MM-DD[&view=card|full|pipeline]（預設 card）
// 不帶 date → 先查今天，沒資料則查上一個交易日（D1 最新有推薦的日期）
recommendations.get('/daily', async (c) => {
  const view = resolveDailyRecommendationView(c.req.query('view'))
  if (view !== 'card' && c.get('userRole') !== 'admin') {
    return c.json({ error: '需要管理員權限' }, 403)
  }
  let date = c.req.query('date')
  const requestedDate = date
  let resolvedFrom: 'requested' | 'today' | 'fallback_prev' = date ? 'requested' : 'today'
  if (!date) {
    const twToday = new Date(Date.now() + 8 * 3600_000).toISOString().slice(0, 10)
    // 先看今天有沒有
    const todayCount = await databaseForDataDomain(c.env, 'core').prepare(
      `SELECT COUNT(*) as cnt FROM daily_recommendations WHERE date = ? AND ${FINAL_RECOMMENDATION_WHERE}`
    ).bind(twToday).first<{ cnt: number }>()
    if ((todayCount?.cnt ?? 0) > 0) {
      date = twToday
    } else {
      // 沒有 → 查上一個交易日（最新有推薦資料的日期）
      const prev = await databaseForDataDomain(c.env, 'core').prepare(
        `SELECT date FROM daily_recommendations WHERE date < ? AND ${FINAL_RECOMMENDATION_WHERE} ORDER BY date DESC LIMIT 1`
      ).bind(twToday).first<{ date: string }>()
      date = prev?.date ?? twToday
      if (date !== twToday) resolvedFrom = 'fallback_prev'
    }
  }
  const requestedOrToday = requestedDate ?? new Date(Date.now() + 8 * 3600_000).toISOString().slice(0, 10)
  if (view === 'pipeline') {
    const pipelinePayload = await buildDailyPipelineViewPayload(
      databaseForDataDomain(c.env, 'ops'),
      databaseForDataDomain(c.env, 'core'),
      databaseForDataDomain(c.env, 'learning'),
      String(date),
      c.env,
    )
    return c.json({
      requested_date: requestedOrToday,
      date,
      is_stale: date !== requestedOrToday,
      resolved_from: resolvedFrom,
      view,
      ...pipelinePayload,
    })
  }
  const cardDataAsOfDate = String(requestedOrToday)
  const coreResult = await databaseForDataDomain(c.env, 'core').prepare(`
    SELECT r.*, s.market, NULL AS prediction_forecast_data,
           ROUND(COALESCE(r.foreign_net_5d, 0), 6) AS chip_cash_foreign_5d,
           ROUND(COALESCE(r.trust_net_5d, 0), 6) AS chip_cash_trust_5d,
           0 AS dealer_net_5d,
           ROUND(COALESCE(r.foreign_net_5d, 0) + COALESCE(r.trust_net_5d, 0), 6) AS chip_cash_total_5d,
           NULL AS broker_chip_cash_total_5d,
           NULL AS broker_chip_cash_latest,
           NULL AS broker_net_shares_5d,
           NULL AS broker_count_latest,
           NULL AS broker_concentration_latest,
           NULL AS broker_flow_source,
           NULL AS broker_flow_source_date,
           NULL AS latest_open,
           NULL AS latest_avg_price
      FROM daily_recommendations r
      LEFT JOIN stocks s ON s.id=r.stock_id
     WHERE r.date=? AND ${FINAL_RECOMMENDATION_ROW_WHERE}
       AND ${view === 'card' ? CARD_RECOMMENDATION_ROW_WHERE : '1=1'}
       AND COALESCE(r.recommendation_lane, '') != 'emerging_watchlist'
       AND UPPER(COALESCE(r.market_segment, s.market, '')) NOT IN ('EMERGING', 'ESB', 'ROTC')
     ORDER BY r.rank ASC
  `).bind(date).all<any>()
  const results = coreResult.results ?? []
  const symbolsForHydration = [...new Set(results.map((row: any) => String(row.symbol ?? '').trim()).filter(Boolean))]
  if (symbolsForHydration.length && view !== 'card') {
    const marketDb = databaseForDataDomain(c.env, 'market')
    const prices = await loadMarketPriceHistoryBySymbols(c.env, symbolsForHydration, {
      onOrBeforeDate: String(date),
      rowsPerSymbol: 1,
    })
    const priceBySymbol = new Map(prices.map((row) => [row.symbol, row]))
    const brokerBySymbol = new Map<string, any>()
    try {
      for (const chunk of d1SafeInChunks(symbolsForHydration)) {
        const marks = chunk.map(() => '?').join(',')
        const broker = await marketDb.prepare(`
          WITH scoped AS (
            SELECT stock_id, date, estimated_amount, net_shares, broker_count, concentration, source,
                   ROW_NUMBER() OVER (PARTITION BY stock_id ORDER BY date DESC) AS rn
              FROM canonical_broker_flow_daily
             WHERE stock_id IN (${marks}) AND date <= ? AND date >= date(?, '-14 days')
          )
          SELECT stock_id,
                 SUM(estimated_amount) AS amount_5d,
                 SUM(net_shares) AS net_shares_5d,
                 MAX(CASE WHEN rn=1 THEN estimated_amount END) AS latest_amount,
                 MAX(CASE WHEN rn=1 THEN broker_count END) AS broker_count_latest,
                 MAX(CASE WHEN rn=1 THEN concentration END) AS concentration_latest,
                 MAX(CASE WHEN rn=1 THEN source END) AS latest_source,
                 MAX(CASE WHEN rn=1 THEN date END) AS latest_date
            FROM scoped GROUP BY stock_id
        `).bind(...chunk, date, date).all<any>()
        for (const row of broker.results ?? []) brokerBySymbol.set(String(row.stock_id), row)
      }
    } catch (error) {
      console.warn('[recommendations/daily] optional broker aggregate hydration unavailable:', error)
    }
    for (const row of results) {
      const symbol = String(row.symbol ?? '').trim()
      const price = priceBySymbol.get(symbol)
      const broker = brokerBySymbol.get(symbol)
      row.latest_open = price?.open ?? null
      row.latest_avg_price = price?.avg_price ?? null
      row.broker_chip_cash_total_5d = broker?.amount_5d == null ? 0 : Math.round((Number(broker.amount_5d) / 100000000) * 1e6) / 1e6
      row.broker_chip_cash_latest = broker?.latest_amount == null ? 0 : Math.round((Number(broker.latest_amount) / 100000000) * 1e6) / 1e6
      row.broker_net_shares_5d = broker?.net_shares_5d ?? null
      row.broker_count_latest = broker?.broker_count_latest ?? null
      row.broker_concentration_latest = broker?.concentration_latest ?? null
      row.broker_flow_source = broker?.latest_source ?? null
      row.broker_flow_source_date = broker?.latest_date ?? null
    }
  }
  const screenerFunnelBySymbol = new Map<string, any>()
  // Per symbol: funnel rows whose archived evidence could not be read back (still pointers).
  const screenerFunnelArchivedUnresolved = new Map<string, number>()
  // Request-scoped: one read per R2 chunk for all symbol slices and both pipeline stages.
  const archiveReader = new FunnelArchiveReader(c.env)
  const resultSymbols = [...new Set((results ?? [])
    .map((r: any) => String(r.symbol ?? '').trim())
    .filter(Boolean))]
  const institutionalRawBySymbol = new Map<string, any>()
  const brokerTopFlowsBySymbol = new Map<string, any>()
  const brokerRankRowsBySymbol = new Map<string, any[]>()
  if (resultSymbols.length > 0 && view !== 'card') {
    for (const resultSymbolChunk of d1SafeInChunks(resultSymbols)) {
      const placeholders = resultSymbolChunk.map(() => '?').join(',')
      try {
      const { results: chipRows } = await databaseForDataDomain(c.env, 'market').prepare(`
        WITH latest_chip AS (
          SELECT symbol, MAX(date) AS date
            FROM chip_data
           WHERE date <= ?
             AND symbol IN (${placeholders})
           GROUP BY symbol
        )
        SELECT c.symbol, c.date,
               c.foreign_buy, c.foreign_sell, c.foreign_net,
               c.trust_buy, c.trust_sell, c.trust_net,
               c.dealer_buy, c.dealer_sell, c.dealer_net
          FROM chip_data c
          JOIN latest_chip l
            ON l.symbol = c.symbol
           AND l.date = c.date
      `).bind(cardDataAsOfDate, ...resultSymbolChunk).all<any>()
      for (const row of chipRows ?? []) {
        const payload = buildInstitutionalRawToday(row)
        if (payload) institutionalRawBySymbol.set(String(row.symbol ?? '').trim(), payload)
      }
    } catch (e) {
      console.warn('[recommendations/daily] institutional raw card data unavailable:', e)
    }
    try {
      const rankTable = await databaseForDataDomain(c.env, 'market').prepare(`
        SELECT name FROM sqlite_master
         WHERE type = 'table'
           AND name = 'canonical_broker_rank_daily'
         LIMIT 1
      `).first<{ name: string }>()
      if (rankTable?.name) {
        const { results: rankRows } = await databaseForDataDomain(c.env, 'market').prepare(`
          WITH latest_rank AS (
            SELECT stock_id, MAX(date) AS date
              FROM canonical_broker_rank_daily
             WHERE date <= ?
               AND stock_id IN (${placeholders})
             GROUP BY stock_id
          )
          SELECT r.stock_id, r.date, r.market_segment, r.rank_side, r.rank_no,
                 r.broker_code, r.broker_name, r.buy_lots, r.sell_lots, r.net_lots, r.source
            FROM canonical_broker_rank_daily r
            JOIN latest_rank l
              ON l.stock_id = r.stock_id
             AND l.date = r.date
           WHERE r.rank_side IN ('buy', 'sell')
           ORDER BY r.stock_id ASC, r.rank_side ASC, r.rank_no ASC
        `).bind(cardDataAsOfDate, ...resultSymbolChunk).all<any>()
        for (const row of rankRows ?? []) {
          const symbol = String(row.stock_id ?? '').trim()
          const rows = brokerRankRowsBySymbol.get(symbol) ?? []
          rows.push(row)
          brokerRankRowsBySymbol.set(symbol, rows)
        }
      }
    } catch (e) {
      console.warn('[recommendations/daily] broker top5 rank table unavailable:', e)
    }
    try {
      const { results: brokerRows } = await databaseForDataDomain(c.env, 'market').prepare(`
        WITH latest_broker_flow AS (
          SELECT stock_id, MAX(date) AS date
            FROM canonical_broker_flow_daily
           WHERE date <= ?
             AND stock_id IN (${placeholders})
           GROUP BY stock_id
        )
        SELECT f.stock_id, f.date, f.market_segment, f.buy_shares, f.sell_shares, f.net_shares,
               f.dominant_net_shares, f.gross_imbalance_shares, f.estimated_amount,
               f.broker_count, f.concentration, f.source
          FROM canonical_broker_flow_daily f
          JOIN latest_broker_flow l
            ON l.stock_id = f.stock_id
           AND l.date = f.date
      `).bind(cardDataAsOfDate, ...resultSymbolChunk).all<any>()
      for (const row of brokerRows ?? []) {
        const symbol = String(row.stock_id ?? '').trim()
        brokerTopFlowsBySymbol.set(
          symbol,
          buildBrokerTopFlowsToday(row, String(row.date ?? cardDataAsOfDate), brokerRankRowsBySymbol.get(symbol) ?? []),
        )
      }
      } catch (e) {
        console.warn('[recommendations/daily] broker flow card data unavailable:', e)
      }
    }
  }
  // Evidence comes from the canonical successful screener run that produced these
  // recommendations, never from a later rerun that is still writing or failed.
  const recommendationFunnelRun = resultSymbols.length > 0 && view !== 'card'
    ? await resolveRecommendationFunnelRun(databaseForDataDomain(c.env, 'ops'), date).catch((e) => {
        console.warn('[recommendations/daily] canonical screener run unavailable:', e)
        return null
      })
    : null
  if (recommendationFunnelRun && !recommendationFunnelRun.is_canonical_head) {
    console.warn(`[recommendations/daily] producer screener run ${recommendationFunnelRun.run_id} is not the canonical head for ${date}`)
  }
  if (recommendationFunnelRun) {
    const archivedFunnelRows: any[] = []
    for (const resultSymbolChunk of d1SafeInChunks(resultSymbols)) {
      try {
        const placeholders = resultSymbolChunk.map(() => '?').join(',')
      const { results: funnelRows } = await databaseForDataDomain(c.env, 'ops').prepare(`
        SELECT id, run_id, symbol, stage, decision, reason_code, score_before, score_after, rank, evidence
          FROM screener_funnel_items
         WHERE run_id = ?
           AND symbol IN (${placeholders})
           AND stage IN (
             'universe',
             'scoring',
             'pit_residual_momentum_shadow',
             'buzz_evidence',
             'diversity_cooldown',
             'layer1_strategy_breadth_gate',
             'l15_ml_slate_queue',
             'layer2_timesfm_enrichment',
             'layer2_coarse_ml_gate',
             'layer3_formal_ml_gate',
             'l1_candidate_seed_after_overlay',
             'strategy_pool_ml_queue',
             'strategy_pool_research_only',
             'final_selection'
           )
         ORDER BY symbol ASC, created_at ASC
      `).bind(recommendationFunnelRun.run_id, ...resultSymbolChunk).all<any>()
      // Dates past audit-json retention keep pointers in D1: those slices are restored together
      // below, so each R2 chunk is read once for all slices instead of once per slice.
      if ((funnelRows ?? []).some((row: any) => isAuditPointerEvidence(row.evidence))) {
        archivedFunnelRows.push(...(funnelRows ?? []))
        continue
      }
      for (const [symbol, summary] of summarizeScreenerFunnelRows(funnelRows ?? [])) {
        screenerFunnelBySymbol.set(symbol, summary)
      }
      } catch (e) {
        console.warn('[recommendations/daily] screener funnel evidence unavailable:', e)
      }
    }
    if (archivedFunnelRows.length) {
      // Verified R2 originals, one chunk at a time; only the parsed evidence of these rows is kept.
      let traceRows: any[] = archivedFunnelRows.slice()
      try {
        await visitArchivedFunnelEvidence(c.env, archivedFunnelRows, (index, row, _text, evidence) => {
          traceRows[index] = { ...row, evidence }
        }, { reader: archiveReader })
      } catch (e) {
        console.warn('[recommendations/daily] archived screener funnel evidence unavailable:', e)
        traceRows = archivedFunnelRows
        for (const row of archivedFunnelRows) {
          if (!isAuditPointerEvidence(row.evidence)) continue
          const symbol = String(row.symbol ?? '').trim()
          screenerFunnelArchivedUnresolved.set(symbol, (screenerFunnelArchivedUnresolved.get(symbol) ?? 0) + 1)
        }
      }
      for (const [symbol, summary] of summarizeScreenerFunnelRows(traceRows)) {
        screenerFunnelBySymbol.set(symbol, summary)
      }
    }
  }

  const stockIds = [...new Set((results ?? []).map((r: any) => Number(r.stock_id)).filter((id: number) => Number.isFinite(id)))]
  const perModelByStock = new Map<number, any[]>()
  const ensembleByStock = new Map<number, any>()
  if (stockIds.length > 0 && view !== 'card') {
    const learningDb = databaseForDataDomain(c.env, 'learning')
    for (const stockIdChunk of d1SafeInChunks(stockIds)) {
      const { ensembleRows, perModelRows } = await readDailyRecommendationPredictions(c.env, learningDb, date, stockIdChunk)
      for (const row of ensembleRows.results ?? []) {
      if (!ensembleByStock.has(Number(row.stock_id))) ensembleByStock.set(Number(row.stock_id), row)
    }
      await hydratePredictionRows(c.env, [...ensembleByStock.values()], 'forecast_data')
      for (const row of perModelRows.results ?? []) {
      const id = Number(row.stock_id)
      const list = perModelByStock.get(id) ?? []
      list.push(row)
        perModelByStock.set(id, list)
      }
    }
    for (const row of results ?? []) {
      row.prediction_forecast_data = ensembleByStock.get(Number(row.stock_id))?.forecast_data ?? null
    }
  }

  // 解析 watch_points JSON
  const tradingConfig = await getTradingConfig(c.env.KV)
  const recs = (results ?? []).map((rawRow: any) => {
    const audit = sanitizeDailyRecommendationAuditFields(rawRow)
    const r = audit.archived ? { ...rawRow, ...audit.sanitized } : rawRow
    const forecastData = parsePredictionForecastData(r.prediction_forecast_data) ?? {}
    const persistedAlphaContext = parsePredictionForecastData(r.alpha_context)
    const persistedAlphaAllocation = parsePredictionForecastData(r.alpha_allocation)
    const alphaAllocation = forecastData?.alpha_allocation ?? persistedAlphaAllocation ?? null
    const l4SparseAllocation = buildSparseAllocationSummary(alphaAllocation)
    const persistedScoreComponents = parsePredictionForecastData(r.score_components)
    const screenerFunnel = screenerFunnelBySymbol.get(String(r.symbol ?? '').trim()) ?? null
    const screenerFunnelEvidenceBase = screenerFunnel?.evidence
      ? {
          ...screenerFunnel.evidence,
          ...(l4SparseAllocation ? { layer4_sparse_allocation: l4SparseAllocation } : {}),
        }
      : l4SparseAllocation
        ? { layer4_sparse_allocation: l4SparseAllocation }
        : null
    const perModelRows = perModelByStock.get(Number(r.stock_id)) ?? []
    const computedMlVoteSummary = buildMlVoteSummary(forecastData, perModelRows, tradingConfig.signal)
    const parsedWatchPoints = (() => { try { return JSON.parse(r.watch_points ?? '[]') } catch { return [] } })()
    const emergingBrokerEvidence = buildEmergingBrokerEvidence(r)
    const watchPoints = mergeEmergingBrokerWatchPoints(parsedWatchPoints, emergingBrokerEvidence)
    const scoreComponents = mergeEmergingBrokerScoreComponents(persistedScoreComponents, emergingBrokerEvidence)
    const symbol = String(r.symbol ?? '').trim()
    const institutionalRawToday = institutionalRawBySymbol.get(symbol) ?? null
    const rankRows = brokerRankRowsBySymbol.get(symbol) ?? []
    const brokerTopFlowsToday = brokerTopFlowsBySymbol.get(symbol)
      ?? buildBrokerTopFlowsToday(null, String(rankRows[0]?.date ?? r.date ?? date), rankRows)
    const chipDisplaySummary = buildChipDisplaySummary(
      r,
      institutionalRawToday,
      brokerTopFlowsToday,
      emergingBrokerEvidence,
    )
    const board = classifyBoard({
      market: r.market,
      open: r.latest_open,
      avg_price: r.latest_avg_price,
      symbol: r.symbol,
    })
    const persistedLane = String(r.recommendation_lane || '').trim()
    const governance = resolveRecommendationGovernance(board, {
      recommendationLane: persistedLane,
      eligibleForMl: r.eligible_for_ml,
      eligibleForPendingBuy: r.eligible_for_pending_buy,
    })
    const layer0UniverseFeatures = screenerFunnelEvidenceBase?.layer0_universe_features as Record<string, unknown> | undefined
    const hardGateSummary = buildHardGateSummary({
      boardType: board.boardType,
      tradabilityTier: board.tradabilityTier,
      recommendationLane: governance.recommendationLane,
      marketSegment: r.market_segment || board.boardType,
      boardReason: board.reason,
      persistedRecommendationLane: persistedLane,
      eligibleForMl: governance.eligibleForMl,
      eligibleForPendingBuy: governance.eligibleForPendingBuy,
      liquidityPolicyVersion: layer0UniverseFeatures?.liquidity_policy_version,
      liquidityPolicyChecksum: layer0UniverseFeatures?.liquidity_policy_checksum,
      liquidityMetric: layer0UniverseFeatures?.liquidity_metric,
      liquidityObservedSessions: layer0UniverseFeatures?.liquidity_observed_sessions,
      medianDailyTradedValueTwd: layer0UniverseFeatures?.median_daily_traded_value_twd,
      minMedianDailyTradedValueTwd: layer0UniverseFeatures?.min_median_daily_traded_value_twd,
      liquidityCapacityPassed: layer0UniverseFeatures?.liquidity_capacity_passed,
      universePassed: layer0UniverseFeatures?.universe_passed,
      maturityImpact: layer0UniverseFeatures?.maturity_impact,
    })
    const screenerFunnelEvidence = screenerFunnelEvidenceBase
      ? {
          ...screenerFunnelEvidenceBase,
          layer05_hard_gate: hardGateSummary,
        }
      : { layer05_hard_gate: hardGateSummary }
    return {
      ...r,
      market_segment: r.market_segment || board.boardType,
      board_type: board.boardType,
      tradability_tier: board.tradabilityTier,
      recommendation_lane: governance.recommendationLane,
      eligible_for_ml: governance.eligibleForMl,
      eligible_for_pending_buy: governance.eligibleForPendingBuy,
      board_reason: board.reason,
      l05_hard_gate: hardGateSummary,
      alpha_context: forecastData?.alpha_context ?? persistedAlphaContext ?? null,
      alpha_allocation: alphaAllocation,
      l4_sparse_allocation: l4SparseAllocation,
      ml_vote_summary: resolveMlVoteSummary(r.ml_vote_summary, computedMlVoteSummary),
      ml_diagnostics: buildMlDiagnostics(forecastData),
      score_components: scoreComponents,
      chip_evidence: emergingBrokerEvidence,
      reason: mergeEmergingBrokerReason(r.reason, emergingBrokerEvidence),
      screener_funnel_rank: screenerFunnel?.rank ?? null,
      screener_funnel_reason: screenerFunnel?.reason_code ?? null,
      screener_funnel_evidence: screenerFunnelEvidence,
      screener_funnel_timeline: screenerFunnel?.timeline ?? [],
      screener_funnel_archived_unresolved: screenerFunnelArchivedUnresolved.get(String(r.symbol ?? '').trim()) ?? 0,
      chip_display_summary: chipDisplaySummary,
      institutional_raw_today: institutionalRawToday,
      broker_top_flows_today: brokerTopFlowsToday,
      watch_points: watchPoints,
      ...(audit.archived ? { archived: true, status_label: ARCHIVED_STATUS_LABEL } : {}),
    }
  })
  // Display-only confidence (percentile + roster agreement, calibrated win rate) and card order;
  // `rank` stays the legacy screener rank and is only the last tie-break.
  const confidenceSort = parseConfidenceSort(c.req.query('sort'))
  const confidenceContext = await loadConfidenceContext(c.env, String(date), recs)
  for (const rec of recs) rec.r33_confidence = confidenceForSymbol(confidenceContext, String(rec.symbol ?? '').trim())
  const orderedRecs = sortRecommendationsByConfidence(recs, confidenceSort)
  recs.splice(0, recs.length, ...orderedRecs)
  const confidenceSummary = {
    sort: confidenceSort,
    sort_options: [...CONFIDENCE_SORT_MODES],
    plan_id: confidenceContext.header?.plan_id ?? null,
    signal_date: confidenceContext.header?.signal_date ?? null,
    pool_size: confidenceContext.sortedScores.length,
    unavailable_reason: confidenceContext.unavailableReason,
    win_rate_status: confidenceContext.winRateReason ? 'unavailable' : 'available',
    win_rate_reason: confidenceContext.winRateReason,
    win_rate_table_sha256: confidenceContext.table?.table_sha256 ?? null,
    win_rate_cohort_id: confidenceContext.table?.identity?.cohort_id ?? null,
  }
  const evidenceLinksBySymbol = view === 'card'
    ? new Map<string, any[]>()
    : await loadRecommendationEvidenceLinks(
    c.env,
    String(date),
    recs.map((r: any) => ({ symbol: String(r.symbol ?? ''), name: String(r.name ?? '') })),
    3,
  ).catch((e) => {
    console.warn('[recommendations/daily] evidence links unavailable:', e)
    return new Map<string, any[]>()
  })
  for (const rec of recs) {
    rec.evidence_links = evidenceLinksBySymbol.get(String(rec.symbol ?? '').trim()) ?? []
  }
  const tradableRecs = recs.filter((r: any) => r.recommendation_lane === 'tradable')
  const emergingRecs: any[] = []
  const researchOnlyRecs = recs.filter((r: any) => r.recommendation_lane === 'research_only')
  const shape = view === 'card' ? compactRecommendationForCard : (r: Record<string, any>) => r
  const tradablePayload = tradableRecs.map(shape)
  const emergingPayload = emergingRecs.map(shape)
  const researchOnlyPayload = researchOnlyRecs.map(shape)
  const allPayload = recs.map(shape)
  const strategyPortfolioIntelligenceHealth = summarizeStrategyPortfolioIntelligenceHealth(
    screenerFunnelBySymbol.values(),
    recs.length,
  )
  let pipelineSummaries: Record<string, any> = { funnel_summary: null, strategy_summary: null }
  if (view !== 'card') {
    try {
    pipelineSummaries = await buildDailyPipelineSummaries(
      databaseForDataDomain(c.env, 'ops'),
      databaseForDataDomain(c.env, 'core'),
      databaseForDataDomain(c.env, 'learning'),
      String(date),
      c.env,
      archiveReader,
    )
    } catch (e) {
      console.warn('[recommendations/daily] daily pipeline summaries unavailable:', e)
    }
  }

  return c.json({
    requested_date: requestedOrToday,
    date,
    is_stale: date !== requestedOrToday,
    resolved_from: resolvedFrom,
    view,
    recommendations: tradablePayload,
    tradable_recommendations: tradablePayload,
    emerging_recommendations: emergingPayload,
    research_only_recommendations: researchOnlyPayload,
    all_recommendations: allPayload,
    lanes: {
      tradable: { count: tradableRecs.length },
      emerging_watchlist: { count: emergingRecs.length },
      research_only: { count: researchOnlyRecs.length },
    },
    strategy_portfolio_intelligence_health: strategyPortfolioIntelligenceHealth,
    confidence: confidenceSummary,
    funnel_summary: pipelineSummaries.funnel_summary,
    latest_funnel_attempt: pipelineSummaries.latest_funnel_attempt ?? null,
    strategy_summary: pipelineSummaries.strategy_summary,
    generated_at: recs[0]?.created_at ?? null,
  })
})

// GET /api/recommendations/history?days=7
// 近 N 天的推薦歷史（用於追蹤推薦準確率）
recommendations.get('/history', adminMiddleware, async (c) => {
  const days = Math.min(parsePosInt(c.req.query('days'), 7), 30)
  const { results } = await databaseForDataDomain(c.env, 'core').prepare(`
    SELECT r.stock_id, r.date, r.symbol, r.name, r.sector, r.rank, r.score,
           r.score_components, r.ml_score, r.chip_score, r.tech_score,
           COALESCE(r.momentum_score, 0) AS momentum_score,
           r.signal, r.confidence, r.has_buy_signal, r.current_price
      FROM daily_recommendations r
     WHERE r.date >= date('now', '-' || ? || ' days')
     ORDER BY r.date DESC, r.rank ASC
  `).bind(days).all<any>()
  const predictionRows = await databaseForDataDomain(c.env, 'learning').prepare(`
    SELECT stock_id, prediction_date, actual_return_pct, direction_correct, trade_outcome
      FROM predictions
     WHERE model_name = 'ensemble'
       AND prediction_date >= date('now', '-' || ? || ' days')
     ORDER BY generated_at DESC, id DESC
  `).bind(days).all<any>().catch(() => ({ results: [] as any[] }))
  const byKey = new Map<string, any>()
  for (const row of predictionRows.results ?? []) {
    const key = `${row.stock_id}|${row.prediction_date}`
    if (!byKey.has(key)) byKey.set(key, row)
  }
  return c.json((results ?? []).map((row: any) => ({
    ...row,
    ...(byKey.get(`${row.stock_id}|${row.date}`) ?? {
      actual_return_pct: null, direction_correct: null, trade_outcome: null,
    }),
  })))
})

// GET /api/recommendations/sector-flow?date=YYYY-MM-DD&type=industry|theme
// 族群資金流向（可指定日期，預設今日；可指定分類，預設全部）
recommendations.get('/sector-flow', adminMiddleware, async (c) => {
  const date = c.req.query('date') ?? new Date(Date.now() + 8 * 3600_000).toISOString().slice(0, 10) // TW date
  const type = c.req.query('type') // 'industry' | 'theme' | undefined(all)

  const typeFilter = type ? 'AND classification = ?' : ''
  const binds = type ? [date, type] : [date]

  const { results } = await databaseForDataDomain(c.env, 'market').prepare(`
    SELECT *
    FROM sector_flow
    WHERE date = ? ${typeFilter}
    ORDER BY total_net DESC
  `).bind(...binds).all<any>()

  // 若今天沒資料，先檢查指定舊日期是否已超過 MK-6a 釋放門檻（W-14：顯示「已封存」）
  if (!results?.length) {
    const explicitDate = c.req.query('date')
    if (explicitDate) {
      const archiveStatus = await loadMarketDatasetArchiveStatus(
        databaseForDataDomain(c.env, 'market'),
        'sector_flow',
        explicitDate,
      )
      if (archiveStatus.archived) {
        return c.json({
          date,
          requested_date: date,
          archived: true,
          status_label: ARCHIVED_STATUS_LABEL,
          archived_before_date: archiveStatus.archived_before_date,
          stale: false,
          stale_date: null,
          flows: [],
        })
      }
    }
    const { results: latest } = await databaseForDataDomain(c.env, 'market').prepare(`
      SELECT *
      FROM sector_flow
      WHERE date = (SELECT MAX(date) FROM sector_flow WHERE 1=1 ${typeFilter})
      ${typeFilter}
      ORDER BY total_net DESC
    `).bind(...(type ? [type, type] : [])).all<any>()
    const staleDate = latest?.[0]?.date ?? null
    return c.json({
      date,
      requested_date: date,
      stale: Boolean(staleDate),
      stale_date: staleDate,
      flows: latest ?? [],
    })
  }

  return c.json({ date, requested_date: date, stale: false, stale_date: null, flows: results })
})

// GET /api/recommendations/factor-flow-map?date=YYYY-MM-DD&days=10&symbols=2330,2317
// The residual factor is the sole challenger; breadth and flow remain chart diagnostics only.
recommendations.get('/factor-flow-map', async (c) => {
  const requestedDate = c.req.query('date') ?? new Date(Date.now() + 8 * 3600_000).toISOString().slice(0, 10)
  if (!/^\d{4}-\d{2}-\d{2}$/.test(requestedDate)) {
    return c.json({ error: 'invalid_date', requested_date: requestedDate }, 400)
  }
  const requestedLayer = String(c.req.query('layer') ?? 'industry_theme')
  if (!['industry_theme', 'subindustry'].includes(requestedLayer)) {
    return c.json({ error: 'invalid_factor_group_layer', layer: requestedLayer }, 400)
  }
  const parentLayer = String(c.req.query('parent_layer') ?? '')
  const parent = String(c.req.query('parent') ?? '').trim()
  if (requestedLayer === 'subindustry' && (!parent || parentLayer !== 'industry_theme')) {
    return c.json({
      error: 'subindustry_parent_required',
      allowed: [
        { parent_layer: 'industry_theme', parent: 'non_empty' },
      ],
    }, 400)
  }
  if (requestedLayer !== 'subindustry' && (parent || parentLayer)) {
    return c.json({ error: 'industry_theme_parent_invalid' }, 400)
  }
  const symbols = String(c.req.query('symbols') ?? '')
    .split(',')
    .map((symbol) => symbol.trim())
    .filter(Boolean)
  try {
    const query = {
      requestedDate,
      days: Math.min(parsePosInt(c.req.query('days'), 10), 60),
      symbols,
      includeMovers: Math.max(0, Math.min(Number(c.req.query('include_movers') ?? 0) || 0, 12)),
      layer: requestedLayer as 'industry_theme' | 'subindustry',
      parentLayer: parentLayer === 'industry_theme' ? 'industry_theme' as const : undefined,
      parent: parent || undefined,
    }
    // Diagnostic-only chart over completed screener runs; the inputs change at most once per
    // evening chain, so a 10-minute shared copy is fresh enough and avoids re-reading ops/market.
    const ttlSeconds = 600
    const cached = await readThroughWorkerCache(c.env.KV, workerReadCacheKey('recommendations:factor-flow-map:v1', {
      // Request order matters: the loader keeps the first PIT_FACTOR_MAX_SYMBOLS distinct symbols.
      date: query.requestedDate, days: query.days, symbols: [...new Set(query.symbols)].slice(0, PIT_FACTOR_MAX_SYMBOLS).join(','),
      movers: query.includeMovers, layer: query.layer, parent: query.parent,
    }), () => loadPitFactorFlowMap(c.env, query), {
      ttlSeconds,
      bypass: shouldBypassWorkerReadCache(c.req.query('fresh')),
      waitUntil: requestWaitUntil(c),
    })
    for (const [name, value] of Object.entries(workerReadCacheHeaders(cached, ttlSeconds))) c.header(name, value)
    return c.json(cached.value)
  } catch (error) {
    console.warn('[recommendations/factor-flow-map] unavailable:', error)
    return c.json({
      error: 'pit_factor_flow_map_unavailable',
      requested_date: requestedDate,
      detail: String(error),
      governance: {
        auxiliary_authority: 'diagnostic_only',
        decision_effect: 'none',
      },
    }, 503)
  }
})

// GET /api/recommendations/sector-trend?sector=半導體&days=14&type=industry|theme
// 單一族群的資金流向趨勢
recommendations.get('/sector-trend', adminMiddleware, async (c) => {
  const sector = c.req.query('sector')
  const days   = Math.min(parsePosInt(c.req.query('days'), 14), 60)
  const type   = c.req.query('type')
  if (!sector) return c.json({ error: '請提供 sector 參數' }, 400)

  const typeFilter = type ? 'AND classification = ?' : ''
  const binds = type ? [sector, days, type] : [sector, days]

  const { results } = await databaseForDataDomain(c.env, 'market').prepare(`
    SELECT date, foreign_net, trust_net, total_net, avg_rsi, avg_momentum_5d, up_count, stock_count,
           classification, turnover_value, turnover_share, turnover_share_delta
    FROM sector_flow
    WHERE sector = ? AND date >= date('now', '-' || ? || ' days') ${typeFilter}
    ORDER BY date ASC
  `).bind(...binds).all<any>()
  return c.json({ sector, days, trend: results ?? [] })
})

// GET /api/recommendations/sector-flow-stocks?date=&theme=&classification=top|dark_horse
// 主題內個股法人買賣超明細
recommendations.get('/sector-flow-stocks', adminMiddleware, async (c) => {
  const date  = c.req.query('date') ?? new Date(Date.now() + 8 * 3600_000).toISOString().slice(0, 10)
  const theme = c.req.query('theme')
  const cls   = c.req.query('classification')

  let sql = 'SELECT * FROM sector_flow_stocks WHERE date = ?'
  const binds: any[] = [date]

  if (theme) { sql += ' AND theme = ?'; binds.push(theme) }
  if (cls)   { sql += ' AND classification = ?'; binds.push(cls) }
  sql += ' ORDER BY theme, classification, net_amount DESC'

  const { results } = await databaseForDataDomain(c.env, 'market').prepare(sql).bind(...binds).all<any>()

  // 若今天沒資料，先檢查指定舊日期是否已超過 MK-6a 釋放門檻（W-14：顯示「已封存」）
  if (!results?.length) {
    const explicitDate = c.req.query('date')
    if (explicitDate) {
      const archiveStatus = await loadMarketDatasetArchiveStatus(
        databaseForDataDomain(c.env, 'market'),
        'sector_flow_stocks',
        explicitDate,
      )
      if (archiveStatus.archived) {
        return c.json({
          date,
          requested_date: date,
          archived: true,
          status_label: ARCHIVED_STATUS_LABEL,
          archived_before_date: archiveStatus.archived_before_date,
          stale: false,
          stale_date: null,
          stocks: [],
          stale_preview_count: 0,
        })
      }
    }
    let fbSql = 'SELECT * FROM sector_flow_stocks WHERE date = (SELECT MAX(date) FROM sector_flow_stocks)'
    const fbBinds: any[] = []
    if (theme) { fbSql += ' AND theme = ?'; fbBinds.push(theme) }
    if (cls)   { fbSql += ' AND classification = ?'; fbBinds.push(cls) }
    fbSql += ' ORDER BY theme, classification, net_amount DESC'
    const { results: fb } = await databaseForDataDomain(c.env, 'market').prepare(fbSql).bind(...fbBinds).all<any>()
    const staleDate = fb?.[0]?.date ?? null
    return c.json({
      date,
      requested_date: date,
      stale: Boolean(staleDate),
      stale_date: staleDate,
      stale_reason: staleDate
        ? `sector_flow_stocks has no rows for ${date}; latest detail snapshot is ${staleDate}, refusing stale fallback`
        : `sector_flow_stocks has no rows for ${date}`,
      stocks: [],
      stale_preview_count: fb?.length ?? 0,
    })
  }

  return c.json({ date, requested_date: date, stale: false, stale_date: null, stocks: results })
})

// ══════════════════════════════════════════════════════════════════════════════
// Card #955 Batch 955-b2: Additive PG-native SQL constants & builders
// (Phase 1 — NOT wired into runtime execution; D1 SQL & runtime flow untouched)
// ══════════════════════════════════════════════════════════════════════════════

// Standalone 1st-statement TX lock serializing per-user active alert_rules quota (< 20) check + INSERT.
export const ALERT_RULES_LOCK_TIMEOUT_PG_SQL = "SET LOCAL lock_timeout = '5s'"
export const ALERT_RULES_USER_QUOTA_LOCK_PG_SQL =
  "SELECT pg_advisory_xact_lock(hashtextextended('core:alert_rules:user:' || $1::text, 0))"

const FINAL_RECOMMENDATION_WHERE_PG =
  "signal IS NOT NULL AND confidence IS NOT NULL AND score_components LIKE '%score_v2%'"
const FINAL_RECOMMENDATION_ROW_WHERE_PG =
  "r.signal IS NOT NULL AND r.confidence IS NOT NULL AND r.score_components LIKE '%score_v2%'"
const CARD_RECOMMENDATION_ROW_WHERE_PG = `(
  COALESCE(r.has_buy_signal, 0) = 1
  OR UPPER(COALESCE(r.signal, '')) IN ('BUY', 'STRONG_BUY', 'POTENTIAL_BUY')
  OR COALESCE(CASE WHEN sv_compat.json_valid(r.alpha_allocation) THEN sv_compat.json_extract(r.alpha_allocation, '$.potential_buy') END, '0') IN ('1', 'true')
  OR COALESCE(CASE WHEN sv_compat.json_valid(r.alpha_allocation) THEN sv_compat.json_extract(r.alpha_allocation, '$.selected') END, '0') IN ('1', 'true')
  OR COALESCE(r.watch_points, '') LIKE '%allocation:potential_buy%'
)`

// --- Market indices, breadth, margin, institutional, US & regime context (#1-#25) ---
export const OTHER_CANONICAL_TWII_SERIES_PG_SQL = `
  SELECT date, close, source
    FROM market.canonical_market_index_daily
   WHERE symbol IN ('TWII', 'TAIEX')
     AND source IN ('finlab.taiex_total_index', 'twse.mi_5mins_hist.official')
     AND close > 1000 AND close < 100000
   ORDER BY date DESC
   LIMIT 90
`

export const OTHER_MARKET_RISK_TWII_FALLBACK_PG_SQL = `
  SELECT date, twii_close AS close
    FROM core.market_risk
   WHERE twii_close IS NOT NULL
   ORDER BY date DESC
   LIMIT 30
`

export const OTHER_MARKET_BREADTH_DAILY_PG_SQL = `
  WITH ordered_dates AS (
    SELECT date FROM market.canonical_market_daily
     WHERE market_segment = 'LISTED_OTC'
     GROUP BY date ORDER BY date DESC LIMIT 2
  ), latest_date AS (
    SELECT MAX(date) AS date FROM ordered_dates
  ), previous_date AS (
    SELECT MIN(date) AS date FROM ordered_dates
  ), joined_rows AS (
    SELECT cur.date, cur.stock_id, cur.close, prev.close AS prev_close, cur.volume, cur.value
      FROM market.canonical_market_daily cur
      JOIN latest_date ld ON cur.date = ld.date
      LEFT JOIN market.canonical_market_daily prev
        ON prev.stock_id = cur.stock_id
       AND prev.date = (SELECT date FROM previous_date)
       AND prev.market_segment = cur.market_segment
     WHERE cur.close IS NOT NULL AND cur.market_segment = 'LISTED_OTC'
  )
  SELECT (SELECT date FROM latest_date) AS date,
         SUM(CASE WHEN prev_close IS NOT NULL AND close > prev_close THEN 1 ELSE 0 END)::bigint AS advance_count,
         SUM(CASE WHEN prev_close IS NOT NULL AND close = prev_close THEN 1 ELSE 0 END)::bigint AS unchanged_count,
         SUM(CASE WHEN prev_close IS NOT NULL AND close < prev_close THEN 1 ELSE 0 END)::bigint AS decline_count,
         COUNT(CASE WHEN prev_close IS NOT NULL THEN 1 END)::bigint AS compared_count,
         SUM(COALESCE(volume, 0))::double precision AS market_volume,
         SUM(COALESCE(value, 0))::double precision AS market_value
    FROM joined_rows
`

export const OTHER_MARKET_SUMMARY_CREDIT_PG_SQL = `
  WITH ordered_dates AS (
    SELECT date FROM market.canonical_market_summary_daily
     WHERE UPPER(COALESCE(market_segment, '')) IN ('LISTED', 'OTC', 'LISTED_OTC', 'ALL')
       AND (margin_balance_value IS NOT NULL OR margin_balance_units IS NOT NULL OR short_balance_units IS NOT NULL)
     GROUP BY date ORDER BY date DESC LIMIT 2
  ), scoped AS (
    SELECT s.*, CASE WHEN s.market_segment = 'ALL' THEN 1 ELSE 0 END AS is_all
      FROM market.canonical_market_summary_daily s
      JOIN ordered_dates d ON s.date = d.date
     WHERE UPPER(COALESCE(s.market_segment, '')) IN ('LISTED', 'OTC', 'LISTED_OTC', 'ALL')
  ), mode AS (
    SELECT date,
           MAX(CASE WHEN is_all = 1 AND (margin_balance_value IS NOT NULL OR margin_balance_units IS NOT NULL OR short_balance_units IS NOT NULL) THEN 1 ELSE 0 END) AS has_all_credit
      FROM scoped GROUP BY date
  )
  SELECT s.date,
         SUM(CASE WHEN m.has_all_credit = 1 AND s.market_segment <> 'ALL' THEN NULL ELSE s.margin_balance_value END)::double precision AS margin_balance_value,
         SUM(CASE WHEN m.has_all_credit = 1 AND s.market_segment <> 'ALL' THEN NULL ELSE s.margin_balance_units END)::double precision AS margin_balance_units,
         SUM(CASE WHEN m.has_all_credit = 1 AND s.market_segment <> 'ALL' THEN NULL ELSE s.short_balance_units END)::double precision AS short_balance_units,
         AVG(CASE WHEN m.has_all_credit = 1 AND s.market_segment <> 'ALL' THEN NULL ELSE s.margin_balance_change_pct END)::double precision AS margin_balance_change_pct,
         AVG(CASE WHEN m.has_all_credit = 1 AND s.market_segment <> 'ALL' THEN NULL ELSE s.short_balance_change_pct END)::double precision AS short_balance_change_pct,
         COUNT(*)::bigint AS coverage_count,
         string_agg(DISTINCT s.source, ',' ORDER BY s.source) AS sources
    FROM scoped s
    JOIN mode m ON m.date = s.date
   GROUP BY s.date
   ORDER BY s.date DESC
`

export const OTHER_MARGIN_DATA_SUMMARY_PG_SQL = `
  WITH ordered_dates AS (
    SELECT date FROM market.margin_data GROUP BY date ORDER BY date DESC LIMIT 2
  )
  SELECT m.date,
         SUM(COALESCE(m.margin_balance, 0))::bigint AS margin_balance_units,
         SUM(COALESCE(m.short_balance, 0))::bigint AS short_balance_units,
         COUNT(*)::bigint AS coverage_count
    FROM market.margin_data m
    JOIN ordered_dates d ON m.date = d.date
   GROUP BY m.date
   ORDER BY m.date DESC
`

export const OTHER_CANONICAL_CHIP_MARGIN_SUMMARY_PG_SQL = `
  WITH ordered_dates AS (
    SELECT date FROM market.canonical_chip_daily
     WHERE market_segment = 'LISTED_OTC'
     GROUP BY date ORDER BY date DESC LIMIT 2
  )
  SELECT c.date,
         SUM(COALESCE(c.margin_balance, 0))::double precision AS margin_balance,
         SUM(COALESCE(c.short_balance, 0))::double precision AS short_balance,
         SUM(CASE WHEN p.close IS NOT NULL THEN COALESCE(c.margin_balance, 0) * p.close * 1000 ELSE NULL END)::double precision AS estimated_margin_position_value,
         SUM(CASE WHEN p.close IS NOT NULL THEN COALESCE(c.short_balance, 0) * p.close * 1000 ELSE NULL END)::double precision AS estimated_short_position_value,
         COUNT(*)::bigint AS coverage_count,
         SUM(CASE WHEN p.close IS NOT NULL THEN 1 ELSE 0 END)::bigint AS priced_count
    FROM market.canonical_chip_daily c
    JOIN ordered_dates d ON c.date = d.date
    LEFT JOIN market.canonical_market_daily p
      ON p.stock_id = c.stock_id
     AND p.date = c.date
     AND p.market_segment = 'LISTED_OTC'
     AND p.source = 'finlab.price'
   WHERE c.market_segment = 'LISTED_OTC'
   GROUP BY c.date
   ORDER BY c.date DESC
`

export const OTHER_INSTITUTIONAL_AMOUNT_SUMMARY_PG_SQL = `
  WITH latest_date AS (
    SELECT MAX(date) AS date
      FROM market.canonical_institutional_amount_daily
     WHERE UPPER(COALESCE(market_segment, '')) NOT IN ('EMERGING', 'ROTC', 'ESB')
  )
  SELECT (SELECT date FROM latest_date) AS date,
         (SUM(CASE WHEN investor = 'foreign' THEN net_amount ELSE 0 END) / 100000000.0)::double precision AS foreign_net,
         (SUM(CASE WHEN investor = 'trust' THEN net_amount ELSE 0 END) / 100000000.0)::double precision AS trust_net,
         (SUM(CASE WHEN investor IN ('dealer', 'dealer_self', 'dealer_hedge') THEN net_amount ELSE 0 END) / 100000000.0)::double precision AS dealer_net,
         (SUM(CASE WHEN investor IN ('foreign', 'trust', 'dealer', 'dealer_self', 'dealer_hedge') THEN net_amount ELSE 0 END) / 100000000.0)::double precision AS total_net,
         COUNT(*)::bigint AS row_count
    FROM market.canonical_institutional_amount_daily
   WHERE date = (SELECT date FROM latest_date)
     AND UPPER(COALESCE(market_segment, '')) NOT IN ('EMERGING', 'ROTC', 'ESB')
`

export const OTHER_US_MARKET_LATEST_PG_SQL = `
  SELECT date, sox_return, gspc_return, dxy_return, hy_spread, hy_spread_chg, vix_close, sentiment
    FROM market.us_market_signals
   ORDER BY date DESC
   LIMIT 1
`

export const OTHER_US_MARKET_HY_SPREAD_PG_SQL = `
  SELECT date, hy_spread, hy_spread_chg
    FROM market.us_market_signals
   WHERE date >= $1 AND hy_spread IS NOT NULL
   ORDER BY date DESC
   LIMIT 1
`

export const OTHER_GDELT_EVENTS_RECENT_PG_SQL = `
  SELECT source_kind, title, source_url, published_at, themes_json, symbols_json,
         allowed_use, decision_effect, source_quality_score, entity_linking_confidence
    FROM market.external_evidence_items
   WHERE source_id = 'gdelt_events'
     AND accepted = 1
     AND source_kind <> 'global_event_graph_status'
     AND published_at >= $1
   ORDER BY published_at DESC
   LIMIT 6
`

export const OTHER_GDELT_PRESSURE_QUALITY_PG_SQL = `
  SELECT freshness_status, as_of_date, metrics_json
    FROM market.source_quality_metrics
   WHERE source = 'gdelt_events' AND dataset = 'global_event_pressure'
   ORDER BY as_of_date DESC
   LIMIT 1
`

export function buildOtherCanonicalRegimeContextPgSql(scopeD1Predicate: string): string {
  let idx = 0
  const pgPredicate = scopeD1Predicate.replace(/\?/g, () => `$${++idx}`)
  return `
    SELECT date, dataset, field, category, value, text_value, source
      FROM market.canonical_regime_context_daily
     WHERE dataset IN (
       'tw_business_indicators',
       'tw_option_put_call_ratio',
       'tw_taifex_futures_large_trader',
       'tw_taifex_option_large_trader',
       'world_index',
       'margin_context'
     )
       AND ${pgPredicate}
     ORDER BY date DESC,
              CASE WHEN source LIKE 'finlab.%' THEN 0 ELSE 1 END ASC,
              dataset ASC, field ASC, category ASC, source ASC
     LIMIT 720
  `
}

export const OTHER_CANONICAL_MICROSTRUCTURE_PG_SQL = `
  WITH latest_date AS (
    SELECT MAX(date) AS date FROM market.canonical_market_daily WHERE market_segment = 'LISTED_OTC'
  )
  SELECT (SELECT date FROM latest_date) AS date,
         SUM(COALESCE(value, 0))::double precision AS turnover_amount,
         SUM(COALESCE(market_value, 0))::double precision AS market_value,
         SUM(COALESCE(trade_count, 0))::double precision AS trade_count,
         COALESCE(
           SUM(CASE WHEN close > 0 AND last_ask_price IS NOT NULL AND last_bid_price IS NOT NULL AND last_ask_price >= last_bid_price THEN ((last_ask_price - last_bid_price) / close) * 10000.0 * COALESCE(value, 0) ELSE 0 END)
             / NULLIF(SUM(CASE WHEN close > 0 AND last_ask_price IS NOT NULL AND last_bid_price IS NOT NULL AND last_ask_price >= last_bid_price THEN COALESCE(value, 0) ELSE 0 END), 0),
           AVG(CASE WHEN close > 0 AND last_ask_price IS NOT NULL AND last_bid_price IS NOT NULL AND last_ask_price >= last_bid_price THEN ((last_ask_price - last_bid_price) / close) * 10000.0 ELSE NULL END)
         )::double precision AS bid_ask_spread_bps,
         (100.0 * SUM(CASE WHEN adj_close IS NOT NULL THEN 1 ELSE 0 END) / NULLIF(COUNT(*), 0))::double precision AS adjusted_ohlc_coverage_pct,
         COUNT(*)::bigint AS coverage_count,
         SUM(CASE WHEN last_ask_price IS NOT NULL AND last_bid_price IS NOT NULL THEN 1 ELSE 0 END)::bigint AS quote_coverage_count
    FROM market.canonical_market_daily
   WHERE date = (SELECT date FROM latest_date)
     AND market_segment = 'LISTED_OTC'
`

export const OTHER_CANONICAL_CHIP_CREDIT_DETAIL_PG_SQL = `
  WITH latest_date AS (
    SELECT MAX(date) AS date FROM market.canonical_chip_daily WHERE market_segment = 'LISTED_OTC'
  )
  SELECT (SELECT date FROM latest_date) AS date,
         COALESCE(100.0 * SUM(COALESCE(margin_balance, 0)) / NULLIF(SUM(COALESCE(margin_limit, 0)), 0), AVG(margin_usage_ratio))::double precision AS margin_usage_ratio,
         COALESCE(100.0 * SUM(COALESCE(short_balance, 0)) / NULLIF(SUM(COALESCE(short_limit, 0)), 0), AVG(short_usage_ratio))::double precision AS short_usage_ratio,
         SUM(COALESCE(margin_balance, 0))::double precision AS margin_balance,
         SUM(COALESCE(margin_limit, 0))::double precision AS margin_limit,
         SUM(COALESCE(short_balance, 0))::double precision AS short_balance,
         SUM(COALESCE(short_limit, 0))::double precision AS short_limit,
         (SUM(COALESCE(security_lending_sell_balance, 0)) / 1000.0)::double precision AS security_lending_sell_balance,
         AVG(broker_balance_index)::double precision AS broker_balance_index,
         AVG(broker_buy_sell_ratio)::double precision AS broker_buy_sell_ratio,
         SUM(COALESCE(foreign_buy, 0))::double precision AS foreign_buy,
         SUM(COALESCE(foreign_sell, 0))::double precision AS foreign_sell,
         SUM(COALESCE(trust_buy, 0))::double precision AS trust_buy,
         SUM(COALESCE(trust_sell, 0))::double precision AS trust_sell,
         SUM(COALESCE(dealer_buy, 0))::double precision AS dealer_buy,
         SUM(COALESCE(dealer_sell, 0))::double precision AS dealer_sell,
         COUNT(*)::bigint AS coverage_count
    FROM market.canonical_chip_daily
   WHERE date = (SELECT date FROM latest_date)
     AND market_segment = 'LISTED_OTC'
     AND LOWER(COALESCE(stock_id, '')) NOT IN ('', 'nan', 'none', 'null')
     AND stock_id NOT LIKE '%.%'
`

export const OTHER_FUTURES_INSTITUTIONAL_SUMMARY_PG_SQL = `
  WITH latest_date AS (
    SELECT MAX(date) AS date FROM market.canonical_regime_context_daily
     WHERE dataset = 'futures_institutional_investors_trading_summary'
  ), previous_date AS (
    SELECT MAX(date) AS date FROM market.canonical_regime_context_daily
     WHERE dataset = 'futures_institutional_investors_trading_summary'
       AND date < (SELECT date FROM latest_date)
  ), tx_categories AS (
    SELECT 'dealer'::text AS participant_id, '自營商'::text AS label, '臺股期貨_自營商'::text AS category
    UNION ALL SELECT 'trust', '投信', '臺股期貨_投信'
    UNION ALL SELECT 'foreign', '外資', '臺股期貨_外資及陸資'
  )
  SELECT (SELECT date FROM latest_date) AS date,
         tx.participant_id,
         tx.label,
         tx.category,
         (SELECT date FROM previous_date) AS previous_date,
         SUM(CASE WHEN c.field = 'futures_inst_net_trade_lots' THEN c.value ELSE 0 END)::double precision AS futures_inst_net_trade_lots,
         SUM(CASE WHEN c.field = 'futures_inst_net_oi_lots' THEN c.value ELSE 0 END)::double precision AS futures_inst_net_oi_lots,
         SUM(CASE WHEN c.field = 'futures_inst_net_trade_amount_k' THEN c.value ELSE 0 END)::double precision AS futures_inst_net_trade_amount_k,
         SUM(CASE WHEN c.field = 'futures_inst_net_oi_amount_k' THEN c.value ELSE 0 END)::double precision AS futures_inst_net_oi_amount_k,
         SUM(CASE WHEN c.field = 'futures_inst_net_oi_lots' THEN prev.value END)::double precision AS previous_futures_inst_net_oi_lots,
         SUM(CASE WHEN c.field = 'futures_inst_net_oi_amount_k' THEN prev.value END)::double precision AS previous_futures_inst_net_oi_amount_k,
         COUNT(c.field)::bigint AS coverage_count
    FROM tx_categories tx
    LEFT JOIN market.canonical_regime_context_daily c
      ON c.date = (SELECT date FROM latest_date)
     AND c.dataset = 'futures_institutional_investors_trading_summary'
     AND c.category = tx.category
     AND c.field IN ('futures_inst_net_trade_lots', 'futures_inst_net_oi_lots', 'futures_inst_net_trade_amount_k', 'futures_inst_net_oi_amount_k')
    LEFT JOIN market.canonical_regime_context_daily prev
      ON prev.date = (SELECT date FROM previous_date)
     AND prev.dataset = c.dataset
     AND prev.category = c.category
     AND prev.field = c.field
   GROUP BY tx.participant_id, tx.label, tx.category
   ORDER BY CASE tx.participant_id WHEN 'dealer' THEN 1 WHEN 'trust' THEN 2 WHEN 'foreign' THEN 3 ELSE 4 END
`

// Caller buildIndexSnapshot() iterates in row order and calls byDate.set(date, point) (last row per date wins),
// so preferred FinLab primary source and canonical symbol sort LAST, followed by full PK tie-breakers.
export const OTHER_CANONICAL_TWOII_SERIES_PG_SQL = `
  SELECT date, close
    FROM market.canonical_market_index_daily
   WHERE symbol IN ($1, $2, $3) AND close > 10 AND close < 10000
   ORDER BY date DESC,
            CASE WHEN source IN ('tpex.openapi.tpex_index', 'TPEX OpenAPI tpex_index') THEN 2
                 WHEN source LIKE 'finlab.%' THEN 1 ELSE 0 END ASC,
            CASE WHEN symbol = 'TWOII' THEN 1 ELSE 0 END ASC,
            symbol ASC,
            source ASC
   LIMIT 30
`

export const OTHER_CANONICAL_TXF_DAY_SERIES_PG_SQL = `
  SELECT date, close, change, change_pct
    FROM market.canonical_futures_daily
   WHERE symbol IN ($1, $2) AND session = 'day' AND close > 1000
   ORDER BY date DESC,
            contract_month ASC,
            CASE WHEN source LIKE 'finlab.%' THEN 1 ELSE 0 END ASC,
            CASE WHEN symbol = 'TXF' THEN 1 ELSE 0 END ASC,
            symbol ASC,
            session ASC,
            source ASC
   LIMIT 30
`

export const OTHER_CANONICAL_TXF_NIGHT_SERIES_PG_SQL = `
  SELECT date, close, change, change_pct
    FROM market.canonical_futures_daily
   WHERE symbol IN ($1, $2) AND session = 'night' AND close > 1000
   ORDER BY date DESC,
            contract_month ASC,
            CASE WHEN source LIKE 'finlab.%' THEN 1 ELSE 0 END ASC,
            CASE WHEN symbol = 'TXF' THEN 1 ELSE 0 END ASC,
            symbol ASC,
            session ASC,
            source ASC
   LIMIT 30
`

export const OTHER_MARKET_RECENT_NEWS_PG_SQL = `
  SELECT source, title, url, published_at, summary
    FROM market.news
   WHERE published_at >= to_char(((statement_timestamp() AT TIME ZONE 'UTC') - interval '10 days'), 'YYYY-MM-DD HH24:MI:SS')
   ORDER BY published_at DESC
   LIMIT 120
`

// --- Watchlist & Alert Rules (#26-#35) ---
export const OTHER_WATCHLIST_LIST_PG_SQL = `
  SELECT w.stock_id, w.cost_price, w.shares, w.note, s.symbol, s.name, s.market, s.sector
    FROM core.watchlist w
    JOIN core.stocks s ON s.id = w.stock_id
   WHERE w.user_id = $1
   ORDER BY w.created_at DESC
`

export function buildOtherWatchlistTaxonomyTagsPgSql(symbolCount: number): string {
  if (symbolCount < 1) throw new Error('symbolCount must be >= 1')
  const marks = Array.from({ length: symbolCount }, (_, idx) => `$${idx + 1}`).join(',')
  return `
    SELECT symbol, tag
      FROM (
        SELECT symbol, tag, weight,
               CASE tag_type WHEN 'industry_theme' THEN 0 WHEN 'subindustry' THEN 1 ELSE 2 END AS priority
          FROM market.finlab_taxonomy_tags
         WHERE symbol IN (${marks})
           AND ((tag_type = 'industry' AND source = 'finlab.security_categories')
             OR (tag_type IN ('industry_theme', 'subindustry') AND source = 'finlab.security_industry_themes'))
      ) AS sub
     ORDER BY symbol ASC, priority ASC, weight DESC, tag ASC
  `
}

export const OTHER_WATCHLIST_GET_PG_SQL =
  'SELECT * FROM core.watchlist WHERE user_id = $1 AND stock_id = $2'

export const OTHER_WATCHLIST_UPSERT_PG_SQL = `
  INSERT INTO core.watchlist (user_id, stock_id, cost_price, shares, note)
  VALUES ($1, $2, $3, $4, $5)
  ON CONFLICT (user_id, stock_id) DO UPDATE SET
    cost_price = EXCLUDED.cost_price,
    shares = EXCLUDED.shares,
    note = EXCLUDED.note,
    updated_at = to_char((statement_timestamp() AT TIME ZONE 'UTC'), 'YYYY-MM-DD HH24:MI:SS')
`

export const OTHER_WATCHLIST_INSERT_IGNORE_PG_SQL = `
  INSERT INTO core.watchlist (user_id, stock_id)
  VALUES ($1, $2)
  ON CONFLICT (user_id, stock_id) DO NOTHING
`

export const OTHER_WATCHLIST_DELETE_PG_SQL =
  'DELETE FROM core.watchlist WHERE user_id = $1 AND stock_id = $2'

export const OTHER_ALERTS_LIST_PG_SQL =
  'SELECT a.*, s.symbol, s.name FROM core.alert_rules a JOIN core.stocks s ON a.stock_id = s.id WHERE a.user_id = $1 AND a.is_active = 1'

export const OTHER_ALERTS_ACTIVE_COUNT_PG_SQL =
  'SELECT COUNT(*)::bigint AS cnt FROM core.alert_rules WHERE user_id = $1 AND is_active = 1'

export const OTHER_ALERTS_INSERT_PG_SQL =
  'INSERT INTO core.alert_rules (user_id, stock_id, rule_type, threshold) VALUES ($1, $2, $3, $4)'

export const OTHER_ALERTS_DEACTIVATE_PG_SQL =
  'UPDATE core.alert_rules SET is_active = 0 WHERE id = $1 AND user_id = $2'

// --- Stocks, ML Predict & Market Risk (#36-#49) ---
export const OTHER_STOCK_BY_ID_PG_SQL =
  'SELECT * FROM core.stocks WHERE id = $1'

export const OTHER_ML_STOCK_PRICES_500_PG_SQL =
  'SELECT date, close, high, low, open, volume FROM market.stock_prices WHERE stock_id = $1 ORDER BY date DESC LIMIT 500'

export const OTHER_ML_TECH_INDICATORS_500_PG_SQL = `
  SELECT date, ma5, ma10, ma20, ma60, rsi14,
         macd_hist AS "macdHist",
         bb_upper, bb_lower, atr14,
         plus_di14 AS "plusDi14",
         minus_di14 AS "minusDi14",
         adx14,
         parabolic_sar AS "parabolicSar",
         cci20,
         volume_weighted_rsi14 AS "volumeWeightedRsi14",
         volume_momentum_divergence_13_27_10 AS "volumeMomentumDivergence132710"
    FROM market.technical_indicators
   WHERE stock_id = $1
   ORDER BY date DESC
   LIMIT 500
`

export const OTHER_ML_CHIP_DATA_200_PG_SQL =
  'SELECT date, foreign_net, trust_net, dealer_net FROM market.chip_data WHERE symbol = $1 ORDER BY date DESC LIMIT 200'

export const OTHER_ML_MODEL_ACCURACY_30D_PG_SQL =
  "SELECT model_name, accuracy FROM learning.model_accuracy WHERE stock_id = $1 AND period = '30d'"

export const OTHER_ML_LATEST_MARKET_RISK_SUMMARY_PG_SQL =
  'SELECT risk_level, risk_score, twii_bias AS twii_bias_20d, twii_close FROM core.market_risk ORDER BY date DESC LIMIT 1'

export const OTHER_ML_INSERT_MANUAL_PREDICTION_PG_SQL = `
  INSERT INTO learning.predictions
    (stock_id, model_name, horizon, direction_accuracy, forecast_data, trade_signal, entry_price, stop_loss, target1, target2, best_model, created_at)
  VALUES ($1, 'Ensemble', 14, $2, $3, $4, $5, $6, $7, $8, 1, to_char((statement_timestamp() AT TIME ZONE 'UTC'), 'YYYY-MM-DD HH24:MI:SS'))
`

export const OTHER_ML_LATEST_ENSEMBLE_PREDICTION_PG_SQL =
  "SELECT * FROM learning.predictions WHERE stock_id = $1 AND model_name = 'ensemble' ORDER BY generated_at DESC LIMIT 1"

export const OTHER_MARKET_RISK_LATEST_FULL_PG_SQL =
  'SELECT * FROM core.market_risk ORDER BY date DESC LIMIT 1'

export const OTHER_MARKET_RISK_HISTORY_PG_SQL = `
  SELECT date, risk_score, risk_level, vix, twii_close, twii_vol20, twii_bias, foreign_consecutive_sell, foreign_net_5d
    FROM core.market_risk
   WHERE date >= $1
   ORDER BY date ASC
`

export const OTHER_MARKET_REGIME_FACTOR_PACKETS_PG_SQL = `
  SELECT date, score, level, schema_version, generated_at
    FROM market.market_regime_factor_packets
   WHERE date >= $1
   ORDER BY date ASC
`

// --- Chat Sessions & Messages (#50-#59) ---
export function buildOtherChatSessionsListPgSql(hasStockId: boolean): string {
  const stockClause = hasStockId ? 'AND cs.stock_id = $2' : ''
  return `
    SELECT cs.*, s.symbol, s.name AS stock_name,
           (SELECT content FROM core.chat_messages WHERE session_id = cs.id ORDER BY created_at DESC, id DESC LIMIT 1) AS last_message
      FROM core.chat_sessions cs
      LEFT JOIN core.stocks s ON cs.stock_id = s.id
     WHERE cs.user_id = $1 ${stockClause}
     ORDER BY cs.updated_at DESC, cs.id DESC
     LIMIT 20
  `
}

export const OTHER_CHAT_SESSION_OWNER_PG_SQL =
  'SELECT user_id FROM core.chat_sessions WHERE id = $1'

export const OTHER_CHAT_MESSAGES_BEFORE_PG_SQL =
  'SELECT id, role, content, created_at FROM core.chat_messages WHERE session_id = $1 AND id < $2 ORDER BY id DESC LIMIT $3'

export const OTHER_CHAT_MESSAGES_LATEST_PG_SQL =
  'SELECT id, role, content, created_at FROM core.chat_messages WHERE session_id = $1 ORDER BY id DESC LIMIT $2'

// PG does not expose SQLite's result.meta.last_row_id; PG caller reads rows[0].id via RETURNING id.
export const OTHER_CHAT_SESSION_INSERT_PG_SQL =
  'INSERT INTO core.chat_sessions (user_id, stock_id, title) VALUES ($1, $2, $3) RETURNING id'

export const OTHER_CHAT_MESSAGE_INSERT_PG_SQL =
  'INSERT INTO core.chat_messages (session_id, role, content) VALUES ($1, $2, $3)'

export const OTHER_CHAT_SESSION_TOUCH_PG_SQL =
  "UPDATE core.chat_sessions SET updated_at = to_char((statement_timestamp() AT TIME ZONE 'UTC'), 'YYYY-MM-DD HH24:MI:SS') WHERE id = $1"

export const OTHER_CHAT_SESSION_DELETE_PG_SQL =
  'DELETE FROM core.chat_sessions WHERE id = $1'

// --- System Logs, Trade Performance, Model Accuracy, Notifications, System Status (#60-#74) ---
export function buildOtherSystemLogsPgSql(hasLevel: boolean): string {
  return hasLevel
    ? 'SELECT * FROM ops.system_logs WHERE level = $1 ORDER BY created_at DESC LIMIT $2'
    : 'SELECT * FROM ops.system_logs ORDER BY created_at DESC LIMIT $1'
}

export const OTHER_TRADE_PERFORMANCE_BY_STOCK_PG_SQL = `
  SELECT tp.*, ma.accuracy, ma.profit_factor AS acc_profit_factor
    FROM learning.trade_performance tp
    LEFT JOIN learning.model_accuracy ma
      ON tp.stock_id = ma.stock_id AND tp.model_name = ma.model_name AND ma.period = tp.period
   WHERE tp.stock_id = $1
   ORDER BY tp.period ASC, tp.profit_factor DESC NULLS LAST
`

export const OTHER_TRADE_PERFORMANCE_SUMMARY_PG_SQL = `
  SELECT model_name, period,
         SUM(total_trades)::bigint AS total_trades,
         SUM(win_trades)::bigint AS win_trades,
         SUM(total_pnl_pct)::double precision AS total_pnl,
         ROUND((CAST(SUM(win_trades) AS DOUBLE PRECISION) / SUM(total_trades)::double precision)::numeric, 3)::double precision AS win_rate,
         AVG(profit_factor)::double precision AS avg_profit_factor,
         AVG(expectancy)::double precision AS avg_expectancy,
         AVG(avg_pnl_r)::double precision AS avg_r
    FROM learning.trade_performance
   WHERE total_trades >= 5
   GROUP BY model_name, period
   ORDER BY period ASC, avg_profit_factor DESC NULLS LAST
`

export const OTHER_MODEL_ACCURACY_BY_STOCK_PG_SQL = `
  SELECT model_name, accuracy, total_count, correct_count, avg_price_error, period, last_updated
    FROM learning.model_accuracy
   WHERE stock_id = $1
   ORDER BY period ASC, accuracy DESC
`

export const OTHER_MODEL_ACCURACY_SUMMARY_PG_SQL = `
  SELECT model_name, period,
         SUM(total_count)::bigint AS total,
         SUM(correct_count)::bigint AS correct,
         ROUND((CAST(SUM(correct_count) AS DOUBLE PRECISION) / SUM(total_count)::double precision)::numeric, 3)::double precision AS accuracy
    FROM learning.model_accuracy
   WHERE total_count >= 5
   GROUP BY model_name, period
   ORDER BY period ASC, accuracy DESC
`

export const OTHER_NOTIFICATIONS_UNREAD_LIST_PG_SQL = `
  SELECT id, stock_symbol, rule_type, threshold, triggered_price, created_at
    FROM core.alert_notifications
   WHERE user_id = $1 AND is_read = 0
   ORDER BY created_at DESC
   LIMIT 20
`

export const OTHER_NOTIFICATIONS_UNREAD_COUNT_PG_SQL =
  'SELECT COUNT(*)::bigint AS cnt FROM core.alert_notifications WHERE user_id = $1 AND is_read = 0'

export const OTHER_NOTIFICATIONS_MARK_ALL_READ_PG_SQL =
  'UPDATE core.alert_notifications SET is_read = 1 WHERE user_id = $1 AND is_read = 0'

export const OTHER_SYSTEM_LATEST_PRICE_COUNT_PG_SQL = `
  SELECT latest.date AS d, COUNT(prices.stock_id)::bigint AS cnt
    FROM (SELECT date FROM market.stock_prices ORDER BY date DESC LIMIT 1) AS latest
    LEFT JOIN market.stock_prices prices ON prices.date = latest.date
   GROUP BY latest.date
`

export const OTHER_SYSTEM_LATEST_CHIP_DATE_PG_SQL =
  'SELECT MAX(date) AS d FROM market.chip_data'

export const OTHER_SYSTEM_LATEST_NEWS_PG_SQL =
  'SELECT MAX(published_at) AS d, COUNT(*)::bigint AS cnt FROM market.news'

export const OTHER_SYSTEM_LATEST_PREDICTION_DATE_PG_SQL =
  'SELECT MAX(prediction_date) AS d FROM learning.predictions'

export const OTHER_SYSTEM_LATEST_MARKET_RISK_PG_SQL =
  'SELECT date, risk_level, risk_score, calculated_at FROM core.market_risk ORDER BY date DESC LIMIT 1'

export const OTHER_SYSTEM_ACTIVE_STOCKS_COUNT_PG_SQL =
  'SELECT COUNT(*)::bigint AS cnt FROM core.stocks WHERE in_current_watchlist = 1'

export const OTHER_SYSTEM_TOTAL_NEWS_COUNT_PG_SQL =
  'SELECT COUNT(*)::bigint AS cnt FROM market.news'

// --- Daily Pipeline Summary, Recommendations, Broker Flow, Sector Flow (#76-#102) ---
export const OTHER_FUNNEL_LATEST_SUCCESS_RUN_PG_SQL = `
  SELECT run_id, date, status, universe_count, candidate_count, final_count, emerging_count, metadata, created_at
    FROM ops.screener_funnel_runs
   WHERE date = $1 AND status = 'success'
   ORDER BY created_at DESC
   LIMIT 1
`

export const OTHER_FUNNEL_LATEST_ANY_RUN_PG_SQL = `
  SELECT run_id, status, created_at
    FROM ops.screener_funnel_runs
   WHERE date = $1
   ORDER BY created_at DESC
   LIMIT 1
`

export const OTHER_FUNNEL_SELECTED_SEED_SYMBOLS_PG_SQL = `
  SELECT COALESCE(json_agg(symbol)::text, '[]') AS symbols
    FROM (
      SELECT symbol
        FROM ops.screener_funnel_items
       WHERE run_id = $1 AND stage = 'l1_candidate_seed_after_overlay' AND decision = 'selected'
       GROUP BY symbol
    ) AS sub
`

export const OTHER_DAILY_REC_SIGNAL_COUNTS_PG_SQL = `
  SELECT COUNT(DISTINCT symbol)::bigint AS recommendation_count,
         COUNT(DISTINCT CASE WHEN signal IN ('BUY', 'STRONG_BUY') THEN symbol END)::bigint AS buy_signal_count,
         COUNT(DISTINCT CASE WHEN signal = 'HOLD' THEN symbol END)::bigint AS hold_count,
         COUNT(DISTINCT CASE WHEN signal IN ('SELL', 'STRONG_SELL') THEN symbol END)::bigint AS sell_count,
         COUNT(DISTINCT CASE WHEN signal IS NULL OR signal NOT IN ('BUY', 'STRONG_BUY', 'HOLD', 'SELL', 'STRONG_SELL') THEN symbol END)::bigint AS other_count
    FROM core.daily_recommendations
   WHERE date = $1
     AND symbol IN (SELECT value FROM jsonb_array_elements_text($2::jsonb) AS t(value))
`

export function buildOtherStrategyMatrixHitsPgSql(versionCount: number): string {
  if (versionCount < 1) throw new Error('versionCount must be >= 1')
  const placeholders = Array.from({ length: versionCount }, (_, idx) => `$${idx + 3}`).join(',')
  return `
    SELECT symbol, strategy_id
      FROM learning.strategy_label_matrix_v4
     WHERE signal_date = (SELECT signal_date FROM learning.strategy_label_matrix_runs_v4 WHERE producer_run_id = $1)
       AND producer_run_id = $2
       AND production_owner = 1
       AND strategy_hit = 1
       AND EXISTS (
         SELECT 1 FROM learning.strategy_label_matrix_runs_v4 mr
          WHERE mr.producer_run_id = learning.strategy_label_matrix_v4.producer_run_id
            AND mr.status = 'ready'
            AND mr.labeler_version IN (${placeholders})
            AND mr.labeler_version = learning.strategy_label_matrix_v4.labeler_version
       )
     ORDER BY learning.strategy_label_matrix_v4.legacy_rowid ASC
  `
}

export function buildOtherSelectionReferenceCandidateCountPgSql(versionCount: number): string {
  if (versionCount < 1) throw new Error('versionCount must be >= 1')
  const placeholders = Array.from({ length: versionCount }, (_, idx) => `$${idx + 2}`).join(',')
  return `
    SELECT COUNT(*)::bigint AS candidate_count
      FROM learning.selection_reference_snapshots_v1
     WHERE producer_run_id = $1
       AND hard_gate_passed = 1
       AND EXISTS (
         SELECT 1 FROM learning.strategy_label_matrix_runs_v4 mr
          WHERE mr.producer_run_id = learning.selection_reference_snapshots_v1.producer_run_id
            AND mr.status = 'ready'
            AND mr.labeler_version IN (${placeholders})
            AND mr.labeler_version = learning.selection_reference_snapshots_v1.strategy_labeler_version
       )
  `
}

export function buildOtherMatrixRunReadyPgSql(versionCount: number): string {
  if (versionCount < 1) throw new Error('versionCount must be >= 1')
  const placeholders = Array.from({ length: versionCount }, (_, idx) => `$${idx + 2}`).join(',')
  return `
    SELECT status, reference_candidate_count, expected_cell_count, persisted_cell_count
      FROM learning.strategy_label_matrix_runs_v4
     WHERE producer_run_id = $1
       AND status = 'ready'
       AND labeler_version IN (${placeholders})
  `
}

export const OTHER_FUNNEL_STAGE_COUNTS_PG_SQL = `
  SELECT stage,
         COUNT(DISTINCT symbol)::bigint AS total_count,
         COUNT(DISTINCT CASE WHEN decision = 'pass' THEN symbol END)::bigint AS pass_count,
         COUNT(DISTINCT CASE WHEN decision = 'selected' THEN symbol END)::bigint AS selected_count,
         COUNT(DISTINCT CASE WHEN decision = 'observe' THEN symbol END)::bigint AS observe_count,
         COUNT(DISTINCT CASE WHEN decision = 'drop' THEN symbol END)::bigint AS drop_count
    FROM ops.screener_funnel_items
   WHERE run_id = $1
   GROUP BY stage
`

export const OTHER_FUNNEL_L3_REASONS_PG_SQL = `
  SELECT stage, decision, reason_code, COUNT(DISTINCT symbol)::bigint AS symbol_count
    FROM ops.screener_funnel_items
   WHERE run_id = $1 AND stage = 'layer3_formal_ml_gate' AND decision <> 'pass'
   GROUP BY stage, decision, reason_code
`

export const OTHER_STRATEGY_SPEC_ACTIVE_PG_SQL = `
  SELECT strategy_id, name
    FROM learning.strategy_spec_registry
   WHERE status = 'active'
   ORDER BY strategy_id ASC, updated_at DESC
`

export const OTHER_DAILY_REC_SECTOR_AGG_PG_SQL = `
  WITH eligible AS (
    SELECT COALESCE(NULLIF(TRIM(r.industry), ''), NULLIF(TRIM(r.sector), ''), NULLIF(TRIM(r.market_segment), ''), '未分類') AS sector,
           r.symbol, r.score, r.chip_score, r.tech_score, r.signal, r.has_buy_signal, r.created_at, r.id
      FROM core.daily_recommendations r
      LEFT JOIN core.stocks s ON s.id = r.stock_id
     WHERE r.date = $1
       AND ${FINAL_RECOMMENDATION_ROW_WHERE_PG}
       AND COALESCE(r.recommendation_lane, '') <> 'emerging_watchlist'
       AND UPPER(COALESCE(r.market_segment, s.market, '')) NOT IN ('EMERGING', 'ESB', 'ROTC')
  )
  SELECT sector,
         COUNT(*)::bigint AS count,
         ROUND(AVG(COALESCE(score, 0))::numeric, 3)::double precision AS avg_score,
         ROUND(AVG(COALESCE(chip_score, 0))::numeric, 3)::double precision AS avg_chip,
         ROUND(AVG(COALESCE(tech_score, 0))::numeric, 3)::double precision AS avg_tech,
         string_agg(symbol, ',' ORDER BY has_buy_signal ASC NULLS FIRST, score DESC NULLS LAST, id ASC) AS symbols,
         SUM(CASE WHEN signal IN ('BUY', 'STRONG_BUY') OR has_buy_signal = 1 THEN 1 ELSE 0 END)::bigint AS buy_signal_count,
         SUM(CASE WHEN signal = 'HOLD' THEN 1 ELSE 0 END)::bigint AS hold_count,
         MAX(created_at) AS generated_at
    FROM eligible
   GROUP BY sector
   ORDER BY count DESC, avg_score DESC, sector ASC NULLS FIRST
`

export const OTHER_DAILY_REC_COUNT_FOR_DATE_PG_SQL = `
  SELECT COUNT(*)::bigint AS cnt
    FROM core.daily_recommendations
   WHERE date = $1 AND ${FINAL_RECOMMENDATION_WHERE_PG}
`

export const OTHER_DAILY_REC_PREV_DATE_PG_SQL = `
  SELECT date
    FROM core.daily_recommendations
   WHERE date < $1 AND ${FINAL_RECOMMENDATION_WHERE_PG}
   ORDER BY date DESC
   LIMIT 1
`

export function buildOtherDailyRecRowsPgSql(cardOnly: boolean): string {
  const viewClause = cardOnly ? CARD_RECOMMENDATION_ROW_WHERE_PG : '1 = 1'
  return `
    SELECT r.*, s.market,
           NULL::text AS prediction_forecast_data,
           ROUND(COALESCE(r.foreign_net_5d, 0)::numeric, 6)::double precision AS chip_cash_foreign_5d,
           ROUND(COALESCE(r.trust_net_5d, 0)::numeric, 6)::double precision AS chip_cash_trust_5d,
           0::bigint AS dealer_net_5d,
           ROUND((COALESCE(r.foreign_net_5d, 0) + COALESCE(r.trust_net_5d, 0))::numeric, 6)::double precision AS chip_cash_total_5d,
           NULL::double precision AS broker_chip_cash_total_5d,
           NULL::double precision AS broker_chip_cash_latest,
           NULL::double precision AS broker_net_shares_5d,
           NULL::bigint AS broker_count_latest,
           NULL::double precision AS broker_concentration_latest,
           NULL::text AS broker_flow_source,
           NULL::text AS broker_flow_source_date,
           NULL::double precision AS latest_open,
           NULL::double precision AS latest_avg_price
      FROM core.daily_recommendations r
      LEFT JOIN core.stocks s ON s.id = r.stock_id
     WHERE r.date = $1
       AND ${FINAL_RECOMMENDATION_ROW_WHERE_PG}
       AND ${viewClause}
       AND COALESCE(r.recommendation_lane, '') <> 'emerging_watchlist'
       AND UPPER(COALESCE(r.market_segment, s.market, '')) NOT IN ('EMERGING', 'ESB', 'ROTC')
     ORDER BY r.rank ASC
  `
}

export function buildOtherBrokerFlow5dPgSql(symbolCount: number): string {
  if (symbolCount < 1) throw new Error('symbolCount must be >= 1')
  const marks = Array.from({ length: symbolCount }, (_, idx) => `$${idx + 1}`).join(',')
  const pDate1 = `$${symbolCount + 1}`
  const pDate2 = `$${symbolCount + 2}`
  return `
    WITH scoped AS (
      SELECT stock_id, date, estimated_amount, net_shares, broker_count, concentration, source,
             ROW_NUMBER() OVER (PARTITION BY stock_id ORDER BY date DESC) AS rn
        FROM market.canonical_broker_flow_daily
       WHERE stock_id IN (${marks})
         AND date <= ${pDate1}
         AND date >= left(sv_compat.sqlite_datetime(${pDate2}, '-14 days'), 10)
    )
    SELECT stock_id,
           SUM(estimated_amount)::double precision AS amount_5d,
           SUM(net_shares)::double precision AS net_shares_5d,
           MAX(CASE WHEN rn = 1 THEN estimated_amount END)::double precision AS latest_amount,
           MAX(CASE WHEN rn = 1 THEN broker_count END)::bigint AS broker_count_latest,
           MAX(CASE WHEN rn = 1 THEN concentration END)::double precision AS concentration_latest,
           MAX(CASE WHEN rn = 1 THEN source END) AS latest_source,
           MAX(CASE WHEN rn = 1 THEN date END) AS latest_date
      FROM scoped
     GROUP BY stock_id
  `
}

export function buildOtherLatestChipBySymbolsPgSql(symbolCount: number): string {
  if (symbolCount < 1) throw new Error('symbolCount must be >= 1')
  const placeholders = Array.from({ length: symbolCount }, (_, idx) => `$${idx + 2}`).join(',')
  return `
    WITH latest_chip AS (
      SELECT symbol, MAX(date) AS date
        FROM market.chip_data
       WHERE date <= $1 AND symbol IN (${placeholders})
       GROUP BY symbol
    )
    SELECT c.symbol, c.date, c.foreign_buy, c.foreign_sell, c.foreign_net,
           c.trust_buy, c.trust_sell, c.trust_net, c.dealer_buy, c.dealer_sell, c.dealer_net
      FROM market.chip_data c
      JOIN latest_chip l ON l.symbol = c.symbol AND l.date = c.date
  `
}

export const OTHER_BROKER_RANK_TABLE_EXISTS_PG_SQL = ({
  pgSql: `
  SELECT tablename AS name
    FROM pg_catalog.pg_tables
   WHERE schemaname = 'market' AND tablename = 'canonical_broker_rank_daily'
   LIMIT 1
`,
}).pgSql

export function buildOtherLatestBrokerRankPgSql(symbolCount: number): string {
  if (symbolCount < 1) throw new Error('symbolCount must be >= 1')
  const placeholders = Array.from({ length: symbolCount }, (_, idx) => `$${idx + 2}`).join(',')
  return `
    WITH latest_rank AS (
      SELECT stock_id, MAX(date) AS date
        FROM market.canonical_broker_rank_daily
       WHERE date <= $1 AND stock_id IN (${placeholders})
       GROUP BY stock_id
    )
    SELECT r.stock_id, r.date, r.market_segment, r.rank_side, r.rank_no,
           r.broker_code, r.broker_name, r.buy_lots, r.sell_lots, r.net_lots, r.source
      FROM market.canonical_broker_rank_daily r
      JOIN latest_rank l ON l.stock_id = r.stock_id AND l.date = r.date
     WHERE r.rank_side IN ('buy', 'sell')
     ORDER BY r.stock_id ASC, r.rank_side ASC, r.rank_no ASC
  `
}

export function buildOtherLatestBrokerFlowPgSql(symbolCount: number): string {
  if (symbolCount < 1) throw new Error('symbolCount must be >= 1')
  const placeholders = Array.from({ length: symbolCount }, (_, idx) => `$${idx + 2}`).join(',')
  return `
    WITH latest_broker_flow AS (
      SELECT stock_id, MAX(date) AS date
        FROM market.canonical_broker_flow_daily
       WHERE date <= $1 AND stock_id IN (${placeholders})
       GROUP BY stock_id
    )
    SELECT f.stock_id, f.date, f.market_segment, f.buy_shares, f.sell_shares, f.net_shares,
           f.dominant_net_shares, f.gross_imbalance_shares, f.estimated_amount,
           f.broker_count, f.concentration, f.source
      FROM market.canonical_broker_flow_daily f
      JOIN latest_broker_flow l ON l.stock_id = f.stock_id AND l.date = f.date
  `
}

export function buildOtherFunnelItemsBySymbolsPgSql(symbolCount: number): string {
  if (symbolCount < 1) throw new Error('symbolCount must be >= 1')
  const placeholders = Array.from({ length: symbolCount }, (_, idx) => `$${idx + 2}`).join(',')
  return `
    SELECT id, run_id, symbol, stage, decision, reason_code, score_before, score_after, rank, evidence
      FROM ops.screener_funnel_items
     WHERE run_id = $1
       AND symbol IN (${placeholders})
       AND stage IN (
         'universe', 'scoring', 'pit_residual_momentum_shadow', 'buzz_evidence',
         'diversity_cooldown', 'layer1_strategy_breadth_gate', 'l15_ml_slate_queue',
         'layer2_timesfm_enrichment', 'layer2_coarse_ml_gate', 'layer3_formal_ml_gate',
         'l1_candidate_seed_after_overlay', 'strategy_pool_ml_queue',
         'strategy_pool_research_only', 'final_selection'
       )
     ORDER BY symbol ASC, created_at ASC, stage ASC, id ASC
  `
}

export const OTHER_DAILY_REC_HISTORY_PG_SQL = `
  SELECT r.stock_id, r.date, r.symbol, r.name, r.sector, r.rank, r.score, r.score_components,
         r.ml_score, r.chip_score, r.tech_score, COALESCE(r.momentum_score, 0) AS momentum_score,
         r.signal, r.confidence, r.has_buy_signal, r.current_price
    FROM core.daily_recommendations r
   WHERE r.date >= left(sv_compat.sqlite_datetime(to_char((statement_timestamp() AT TIME ZONE 'UTC'), 'YYYY-MM-DD HH24:MI:SS'), '-' || $1::text || ' days'), 10)
   ORDER BY r.date DESC, r.rank ASC
`

export const OTHER_ENSEMBLE_PREDICTION_HISTORY_PG_SQL = `
  SELECT stock_id, prediction_date, actual_return_pct, direction_correct, trade_outcome
    FROM learning.predictions
   WHERE model_name = 'ensemble'
     AND prediction_date >= left(sv_compat.sqlite_datetime(to_char((statement_timestamp() AT TIME ZONE 'UTC'), 'YYYY-MM-DD HH24:MI:SS'), '-' || $1::text || ' days'), 10)
   ORDER BY generated_at DESC, id DESC
`

export function buildOtherSectorFlowByDatePgSql(hasType: boolean): string {
  const typeClause = hasType ? 'AND classification = $2' : ''
  return `SELECT * FROM market.sector_flow WHERE date = $1 ${typeClause} ORDER BY total_net DESC NULLS LAST`
}

export function buildOtherSectorFlowLatestPgSql(hasType: boolean): string {
  const innerClause = hasType ? 'AND classification = $1' : ''
  const outerClause = hasType ? 'AND classification = $2' : ''
  return `
    SELECT *
      FROM market.sector_flow
     WHERE date = (SELECT MAX(date) FROM market.sector_flow WHERE 1 = 1 ${innerClause})
       ${outerClause}
     ORDER BY total_net DESC NULLS LAST
  `
}

export function buildOtherSectorTrendPgSql(hasType: boolean): string {
  const typeClause = hasType ? 'AND classification = $3' : ''
  return `
    SELECT date, foreign_net, trust_net, total_net, avg_rsi, avg_momentum_5d, up_count, stock_count,
           classification, turnover_value, turnover_share, turnover_share_delta
      FROM market.sector_flow
     WHERE sector = $1
       AND date >= left(sv_compat.sqlite_datetime(to_char((statement_timestamp() AT TIME ZONE 'UTC'), 'YYYY-MM-DD HH24:MI:SS'), '-' || $2::text || ' days'), 10)
       ${typeClause}
     ORDER BY date ASC
  `
}

export function buildOtherSectorFlowStocksByDatePgSql(hasTheme: boolean, hasClassification: boolean): string {
  let sql = 'SELECT * FROM market.sector_flow_stocks WHERE date = $1'
  let idx = 1
  if (hasTheme) sql += ` AND theme = $${++idx}`
  if (hasClassification) sql += ` AND classification = $${++idx}`
  sql += ' ORDER BY theme ASC, classification ASC, net_amount DESC'
  return sql
}

export function buildOtherSectorFlowStocksLatestPgSql(hasTheme: boolean, hasClassification: boolean): string {
  let sql = 'SELECT * FROM market.sector_flow_stocks WHERE date = (SELECT MAX(date) FROM market.sector_flow_stocks)'
  let idx = 0
  if (hasTheme) sql += ` AND theme = $${++idx}`
  if (hasClassification) sql += ` AND classification = $${++idx}`
  sql += ' ORDER BY theme ASC, classification ASC, net_amount DESC'
  return sql
}
