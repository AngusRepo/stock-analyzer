/**
 * tw-news-ingest: market-wide Taiwan stock material announcements into market-db `news`
 * (one row per announcement x stock).
 *
 * Sources (Wei 2026-12-25 AQ, board#32 / PR #454):
 * - TWSE OpenAPI t187ap04_L (上市公司每日重大訊息, data.gov.tw 18415)
 * - TPEx OpenAPI mopsfin_t187ap04_O (上櫃公司每日重大訊息, data.gov.tw 18418; TPEx blocks
 *   Cloudflare egress, so it goes through the ml-controller allowlisted proxy).
 * The MOPS / MOPSOV websites and media crawlers are never fetched.
 *
 * Every row carries OGDL v1 attribution aligned with board#617 D8 (`TW_NEWS_SOURCE` /
 * `TW_NEWS_OGDL_ATTRIBUTION`). `news` UNIQUE(stock_id, url) dedupes re-fetches, so `created_at` is
 * the first observation time and PIT readers (`created_at <= cutoff`) never see an announcement
 * before it was ingested.
 *
 * Health: TWSE and TPEx are evaluated independently; a failed source never blocks the other from
 * writing, yet any unhealthy source fails the run so the scheduler alerts red.
 * - Non-2xx HTTP, transport failure, invalid/non-JSON/non-array payload, or 0 parseable rows from
 *   a non-empty payload are errors.
 * - Official files are also judged by freshness (`出表日期` / `Date`) and non-emptiness when
 *   announcements are due: TWSE publishes every calendar day (~05:24 TW, the previous day's
 *   announcements), TPEx on trading days with up to 2 trading days of lag, so weekends/holidays
 *   are covered by `tw-news-official-daily`.
 */
import { analyzeSentiment } from './news'
import { databaseForDataDomain } from './dataDomainRegistry'
import { fetchTpexDataset, OfficialSourceError } from './officialRestrictionSources'
import { paperExecutionFetch } from './paperExecutionScope'
import { loadCoreStockIdentitiesBySymbols } from './stockIdentityMarketBridge'
import type { Bindings } from '../types'

export const TW_NEWS_OGDL_LICENSE_URL = 'https://data.gov.tw/license'
export const TW_NEWS_OGDL_LICENSE_NOTICE =
  '此開放資料依政府資料開放授權條款 (Open Government Data License) 進行公眾釋出，使用者於遵守本條款各項規定之前提下，得利用之。\n'
  + `政府資料開放授權條款： ${TW_NEWS_OGDL_LICENSE_URL}`

// Verbatim 3-line OGDL v1 attribution matching board#617 D8 (ml-controller/services/mops_openapi_archive.py).
export const TW_NEWS_OGDL_ATTRIBUTION = {
  twse: `金融監督管理委員會證券期貨局 2026 上市公司每日重大訊息（data.gov.tw 18415）\n${TW_NEWS_OGDL_LICENSE_NOTICE}`,
  tpex: `金融監督管理委員會證券期貨局 2026 上櫃公司每日重大訊息（data.gov.tw 18418）\n${TW_NEWS_OGDL_LICENSE_NOTICE}`,
} as const

// Per-row `news.source` value stored in D1: explicit provider, dataset name, data.gov.tw ID, and OGDL license.
export const TW_NEWS_SOURCE = {
  twse: `金融監督管理委員會證券期貨局 2026 上市公司每日重大訊息（data.gov.tw 18415；政府資料開放授權條款 ${TW_NEWS_OGDL_LICENSE_URL}）`,
  tpex: `金融監督管理委員會證券期貨局 2026 上櫃公司每日重大訊息（data.gov.tw 18418；政府資料開放授權條款 ${TW_NEWS_OGDL_LICENSE_URL}）`,
} as const
export type TwNewsSourceKey = keyof typeof TW_NEWS_SOURCE

// Ops constants (fetch endpoints / batch sizes), not trading decisions.
export const TWSE_MATERIAL_URL = 'https://openapi.twse.com.tw/v1/opendata/t187ap04_L'
export const TPEX_MATERIAL_DATASET = 'mopsfin_t187ap04_O'
/** TWSE t187ap04_L is regenerated around 05:24 TW; from this TW minute on, 出表日期 must be today. */
export const TWSE_REPORT_READY_TW_MINUTE = 6 * 60
/** TPEx mopsfin_t187ap04_O publishes on trading days and lags; its Date may trail by this many trading days. */
export const TPEX_REPORT_MAX_LAG_TRADING_DAYS = 2
const FETCH_TIMEOUT_MS = 20_000
const INSERT_CHUNK = 50
const SUMMARY_MAX = 400
const TITLE_MAX = 300
const BROWSER_UA = { 'User-Agent': 'Mozilla/5.0 (compatible; StockVision/1.0)', Accept: 'application/json' }

export interface TwNewsArticle {
  source: string
  title: string
  url: string
  publishedAt: string
  summary: string | null
  sentimentText: string
  codes: string[]
}

export class TwNewsSourceError extends Error {
  constructor(readonly source: TwNewsSourceKey, readonly httpStatus: number | null, readonly reason: string) {
    super(`tw_news_source_failed:${source}:${reason}`)
  }
}

type Fetcher = (input: RequestInfo | URL, init?: RequestInit) => Promise<Response>

// ─── parsing (pure) ──────────────────────────────────────────────────────────

const TW_CODE = /^\d{4,6}[A-Z]?$/

function decodeEntities(value: string): string {
  return value
    .replace(/&#(\d+);/g, (_, n) => String.fromCodePoint(Number(n)))
    .replace(/&#x([0-9a-f]+);/gi, (_, n) => String.fromCodePoint(parseInt(n, 16)))
    .replace(/&lt;/g, '<').replace(/&gt;/g, '>').replace(/&quot;/g, '"').replace(/&#39;/g, "'").replace(/&amp;/g, '&')
}

function cleanText(value: unknown, max: number): string {
  return decodeEntities(String(value ?? '')).replace(/<[^>]*>/g, ' ').replace(/[<>]/g, ' ').replace(/\s+/g, ' ').trim().slice(0, max)
}

/** ROC date '1151203' + time '70004' (HHMMSS, leading zero dropped), Taiwan time -> UTC ISO. */
export function rocDateTimeToIso(rocDate: unknown, time: unknown): string | null {
  const d = String(rocDate ?? '').trim()
  const t = String(time ?? '').trim().padStart(6, '0')
  if (!/^\d{6,7}$/.test(d) || !/^\d{6}$/.test(t)) return null
  const year = Number(d.slice(0, -4)) + 1911
  const iso = `${year}-${d.slice(-4, -2)}-${d.slice(-2)}T${t.slice(0, 2)}:${t.slice(2, 4)}:${t.slice(4, 6)}+08:00`
  const ms = Date.parse(iso)
  if (!Number.isFinite(ms)) return null
  const back = new Date(ms + 8 * 3600_000).toISOString()
  // Reject rolled-over dates (e.g. month 13) that Date.parse would accept on some engines.
  if (back.slice(0, 10) !== iso.slice(0, 10) || back.slice(11, 19) !== iso.slice(11, 19)) return null
  return new Date(ms).toISOString()
}

async function sha256Hex(text: string): Promise<string> {
  const digest = await crypto.subtle.digest('SHA-256', new TextEncoder().encode(text))
  return Array.from(new Uint8Array(digest)).map((v) => v.toString(16).padStart(2, '0')).join('')
}

/** Latest report date of an official file (TWSE 出表日期, TPEx Date) as YYYY-MM-DD; null when no row carries one. */
export function officialReportDate(body: unknown): string | null {
  if (!Array.isArray(body)) return null
  let latest: string | null = null
  for (const raw of body) {
    if (!raw || typeof raw !== 'object') continue
    const row = raw as Record<string, unknown>
    const iso = rocDateTimeToIso(row['出表日期'] ?? row.Date, '120000')
    const day = iso ? new Date(Date.parse(iso) + 8 * 3600_000).toISOString().slice(0, 10) : null
    if (day && (!latest || day > latest)) latest = day
  }
  return latest
}

/**
 * Official material-information rows (TWSE or TPEx shape). The datasets have no per-item link and
 * the MOPS site must not be crawled, so the dedupe key is a deterministic URN (frontend renders it
 * as text; the news-analyst evidence filter only takes http(s) links).
 */
export async function parseOfficialMaterialRows(body: unknown, venue: TwNewsSourceKey): Promise<TwNewsArticle[]> {
  if (!Array.isArray(body)) throw new TwNewsSourceError(venue, 200, 'schema:not_array')
  const out: TwNewsArticle[] = []
  for (const raw of body) {
    if (!raw || typeof raw !== 'object') continue
    // TWSE ships the key "主旨 " with a trailing space.
    const row: Record<string, unknown> = {}
    for (const [k, v] of Object.entries(raw as Record<string, unknown>)) row[k.trim()] = v
    const code = String(row['公司代號'] ?? row.SecuritiesCompanyCode ?? '').trim().toUpperCase()
    const subject = cleanText(row['主旨'], TITLE_MAX)
    const publishedAt = rocDateTimeToIso(row['發言日期'], row['發言時間'])
    if (!TW_CODE.test(code) || !subject || !publishedAt) continue
    const detail = cleanText(row['說明'], SUMMARY_MAX) || null
    const key = await sha256Hex(`${subject}\n${String(row['說明'] ?? '')}`)
    out.push({
      source: TW_NEWS_SOURCE[venue],
      title: subject,
      url: `urn:stockvision:${venue}-t187ap04:${code}:${String(row['發言日期']).trim()}:${String(row['發言時間']).trim().padStart(6, '0')}:${key.slice(0, 16)}`,
      publishedAt,
      summary: detail,
      // 說明 is boilerplate (財務報表, 資金貸與 ...) that the keyword engine misreads; the subject decides.
      sentimentText: subject,
      codes: [code],
    })
  }
  return out
}

// ─── fetching ────────────────────────────────────────────────────────────────

async function fetchJson(source: TwNewsSourceKey, url: string, fetcher: Fetcher): Promise<unknown> {
  let res: Response
  try {
    res = await fetcher(url, { headers: BROWSER_UA, signal: AbortSignal.timeout(FETCH_TIMEOUT_MS) })
  } catch (error) {
    throw new TwNewsSourceError(source, null, `transport:${error instanceof Error ? error.message : String(error)}`.slice(0, 160))
  }
  if (!res.ok) throw new TwNewsSourceError(source, res.status, `http_${res.status}`)
  const text = (await res.text()).replace(/^\uFEFF/, '').trimStart()
  if (!text.startsWith('{') && !text.startsWith('[')) {
    throw new TwNewsSourceError(source, res.status, `non_json:${text.slice(0, 40).replace(/\s+/g, ' ')}`)
  }
  try {
    return JSON.parse(text)
  } catch {
    throw new TwNewsSourceError(source, res.status, 'invalid_json')
  }
}

export interface SourceFetch {
  source: TwNewsSourceKey
  http: number | null
  articles: TwNewsArticle[]
  error?: string
  /** Official files: raw row count and latest report date (freshness + non-emptiness decide health). */
  rawRows?: number
  reportDate?: string | null
}

export async function fetchTwseMaterial(fetcher: Fetcher = paperExecutionFetch): Promise<SourceFetch> {
  const body = await fetchJson('twse', TWSE_MATERIAL_URL, fetcher)
  return {
    source: 'twse',
    http: 200,
    articles: await parseOfficialMaterialRows(body, 'twse'),
    rawRows: Array.isArray(body) ? body.length : 0,
    reportDate: officialReportDate(body),
  }
}

export async function fetchTpexMaterial(options: { controllerUrl?: string; controllerSecret?: string; fetcher?: Fetcher }): Promise<SourceFetch> {
  let body: unknown
  try {
    body = await fetchTpexDataset(TPEX_MATERIAL_DATASET, 'tpex_material_information', options)
  } catch (error) {
    if (error instanceof OfficialSourceError) {
      const status = /http_(\d{3})/.exec(error.reason)?.[1]
      throw new TwNewsSourceError('tpex', status ? Number(status) : null, error.reason)
    }
    throw error
  }
  return {
    source: 'tpex',
    http: 200,
    articles: await parseOfficialMaterialRows(body, 'tpex'),
    rawRows: Array.isArray(body) ? body.length : 0,
    reportDate: officialReportDate(body),
  }
}

function failedFetch(source: TwNewsSourceKey, error: unknown): SourceFetch {
  if (error instanceof TwNewsSourceError) return { source, http: error.httpStatus, articles: [], error: error.reason }
  return { source, http: null, articles: [], error: (error instanceof Error ? error.message : String(error)).slice(0, 160) }
}

// ─── storing ─────────────────────────────────────────────────────────────────

export interface SourceStats {
  source: TwNewsSourceKey
  http: number | null
  articles: number
  /** Articles with at least one code found in core `stocks`. */
  mapped: number
  /** One per article x mapped stock. */
  rows: number
  /** Rows actually inserted (the rest already existed). */
  written: number
  error?: string
  rawRows?: number
  reportDate?: string | null
}

export const TW_NEWS_INSERT_SQL = `INSERT OR IGNORE INTO news (stock_id, title, url, source, sentiment, published_at, summary)
  VALUES (?, ?, ?, ?, ?, ?, ?)`

async function storeArticles(env: Bindings, fetched: SourceFetch[]): Promise<SourceStats[]> {
  const codes = [...new Set(fetched.flatMap((f) => f.articles.flatMap((a) => a.codes)))]
  const identities = codes.length
    ? await loadCoreStockIdentitiesBySymbols(env, codes, { requireQuerySuccess: true })
    : new Map()
  const idByCode = new Map<string, number>()
  for (const [symbol, identity] of identities) {
    if (String(identity.market ?? '').toUpperCase() !== 'US') idByCode.set(symbol, identity.id)
  }
  const db = databaseForDataDomain(env, 'market')
  const stats: SourceStats[] = []
  for (const f of fetched) {
    const statements: D1PreparedStatement[] = []
    let mapped = 0
    for (const article of f.articles) {
      const ids = [...new Set(article.codes.map((c) => idByCode.get(c)).filter((id): id is number => Number.isSafeInteger(id)))]
      if (ids.length) mapped++
      const sentiment = analyzeSentiment(article.sentimentText).label
      for (const id of ids) {
        statements.push(db.prepare(TW_NEWS_INSERT_SQL).bind(
          id, article.title, article.url, article.source, sentiment, article.publishedAt, article.summary,
        ))
      }
    }
    let written = 0
    for (let i = 0; i < statements.length; i += INSERT_CHUNK) {
      const results = await db.batch(statements.slice(i, i + INSERT_CHUNK))
      written += results.reduce((sum, r) => sum + Number(r.meta?.changes ?? 0), 0)
    }
    stats.push({
      source: f.source,
      http: f.http,
      articles: f.articles.length,
      mapped,
      rows: statements.length,
      written,
      ...(f.error ? { error: f.error } : {}),
      ...(f.rawRows != null ? { rawRows: f.rawRows } : {}),
      ...(f.reportDate !== undefined ? { reportDate: f.reportDate } : {}),
    })
  }
  return stats
}

export function formatTwNewsStats(stats: SourceStats[]): string {
  return stats.map((s) => `${s.source}=http${s.http ?? 'none'} articles=${s.articles} mapped=${s.mapped} rows=${s.rows}`
    + ` written=${s.written}`
    + `${s.reportDate !== undefined ? ` report=${s.reportDate ?? 'none'}` : ''}${s.error ? ` error=${s.error}` : ''}`).join(' | ')
}

/** What a healthy run must show, from the TW calendar at run time. */
export interface TwNewsHealthContext {
  tradingDay: boolean
  /** Oldest acceptable TWSE 出表日期 / TPEx Date. */
  twseMinReport: string
  tpexMinReport: string
  /** The TWSE file holds the previous calendar day's announcements; empty is normal when that day was closed. */
  twseEmptyAllowed: boolean
}

export async function twNewsHealthContext(kv: KVNamespace, nowMs: number): Promise<TwNewsHealthContext> {
  const today = twDateOf(nowMs)
  const twMinute = Math.floor(((nowMs + TW_OFFSET_MS) % DAY_MS) / 60_000)
  const twseMinReport = twMinute >= TWSE_REPORT_READY_TW_MINUTE ? today : shiftDate(today, -1)
  let tpexMinReport = today
  for (let i = 0; i < TPEX_REPORT_MAX_LAG_TRADING_DAYS; i++) tpexMinReport = await previousTwTradingDay(kv, tpexMinReport)
  return {
    tradingDay: !await twClosed(kv, today),
    twseMinReport,
    tpexMinReport,
    twseEmptyAllowed: await twClosed(kv, shiftDate(twseMinReport, -1)),
  }
}

/**
 * Failures of a run: each official source is checked independently:
 * - any transport/parse error or non-2xx HTTP status;
 * - empty file when announcements were due (an empty file carries no report date to judge);
 * - non-empty raw array with zero valid parsed announcements (schema/content format error);
 * - missing or stale report date.
 */
export function twNewsFailures(stats: SourceStats[], ctx: TwNewsHealthContext): string[] {
  return stats.flatMap((s): string[] => {
    if (s.error || s.http == null || s.http < 200 || s.http >= 300) return [`${s.source}:${s.error ?? `http_${s.http}`}`]
    const rawCount = s.rawRows ?? s.articles
    if (rawCount === 0) {
      return s.source === 'twse' && ctx.twseEmptyAllowed ? [] : [`${s.source}:empty_unverifiable`]
    }
    if (s.articles === 0) return [`${s.source}:schema:no_valid_rows`]
    const min = s.source === 'twse' ? ctx.twseMinReport : ctx.tpexMinReport
    if (!s.reportDate) return [`${s.source}:report_date_missing`]
    return s.reportDate < min ? [`${s.source}:stale_report:${s.reportDate}<${min}`] : []
  })
}

// ─── calendar / window ───────────────────────────────────────────────────────

const DAY_MS = 86400_000
const TW_OFFSET_MS = 8 * 3600_000

function twDateOf(ms: number): string {
  return new Date(ms + TW_OFFSET_MS).toISOString().slice(0, 10)
}

function shiftDate(date: string, days: number): string {
  return new Date(Date.parse(`${date}T00:00:00Z`) + days * DAY_MS).toISOString().slice(0, 10)
}

async function twClosed(kv: KVNamespace, date: string): Promise<boolean> {
  const weekday = new Date(`${date}T00:00:00Z`).getUTCDay()
  return weekday === 0 || weekday === 6 || Boolean(await kv.get(`holiday:${date}`))
}

/** Previous TW trading day before `date` (weekend + truthy `holiday:` KV, the scheduler calendar). */
export async function previousTwTradingDay(kv: KVNamespace, date: string): Promise<string> {
  let ms = Date.parse(`${date}T00:00:00Z`)
  for (let i = 1; i <= 15; i++) {
    ms -= DAY_MS
    const candidate = new Date(ms).toISOString().slice(0, 10)
    if (!await twClosed(kv, candidate)) return candidate
  }
  throw new Error(`tw_news_previous_trading_day_unresolved:${date}`)
}

/**
 * evening: X 21:30, before the 21:45 payload cutoff (task tw-news-ingest, stage on X).
 * premarket: T 06:25, before news-analyst (task tw-news-ingest-premarket, trade_date stage on X).
 * official_daily: every calendar day 06:25; on non-trading days reads the official files (TWSE
 * publishes on weekends too, and each file holds one day), on trading days a no-op (premarket covers it).
 */
export type TwNewsMode = 'evening' | 'premarket' | 'official_daily'

// ─── entry points ────────────────────────────────────────────────────────────

export interface TwNewsIngestResult { summary: string; stats: SourceStats[]; failures: string[]; tradingDay: boolean }

/**
 * Scheduled ingest of TWSE and TPEx official material-information datasets.
 * Both sources are fetched independently; whatever arrived is written before the run is failed.
 * Re-fetched rows are ignored by UNIQUE(stock_id, url).
 */
export async function runTwNewsIngest(env: Bindings, input: { mode: TwNewsMode; nowMs?: number; fetcher?: Fetcher }): Promise<TwNewsIngestResult> {
  const nowMs = input.nowMs ?? Date.now()
  const ctx = await twNewsHealthContext(env.KV, nowMs)
  if (input.mode === 'official_daily' && ctx.tradingDay) {
    return { summary: 'tw_news_ingest mode=official_daily trading_day=true skipped=covered_by_premarket', stats: [], failures: [], tradingDay: true }
  }
  const fetcher = input.fetcher ?? paperExecutionFetch
  const jobs: Array<[TwNewsSourceKey, () => Promise<SourceFetch>]> = [
    ['twse', () => fetchTwseMaterial(fetcher)],
    ['tpex', () => fetchTpexMaterial({ controllerUrl: env.ML_CONTROLLER_URL, controllerSecret: env.ML_CONTROLLER_SECRET, fetcher: input.fetcher })],
  ]
  const settled = await Promise.allSettled(jobs.map(([, run]) => run()))
  const fetched = settled.map((r, i) => r.status === 'fulfilled' ? r.value : failedFetch(jobs[i][0], r.reason))
  const stats = await storeArticles(env, fetched)
  const failures = twNewsFailures(stats, ctx)
  const summary = `tw_news_ingest mode=${input.mode} trading_day=${ctx.tradingDay} | ${formatTwNewsStats(stats)}`
  return { summary, stats, failures, tradingDay: ctx.tradingDay }
}

export interface TwNewsProbeSource {
  source: string
  url: string
  http: number | null
  articles: number
  with_codes: number
  report_date?: string | null
  error?: string
}

/**
 * Read-only egress probe from the Worker: TWSE, TPEx direct and via the controller proxy.
 * Never touches D1.
 */
export async function probeTwNewsSources(
  env: Pick<Bindings, 'ML_CONTROLLER_URL' | 'ML_CONTROLLER_SECRET'>,
  fetcher: Fetcher = paperExecutionFetch,
  nowMs = Date.now(),
): Promise<{ probed_at: string; sources: TwNewsProbeSource[] }> {
  const probe = async (
    source: string,
    sourceKey: TwNewsSourceKey,
    url: string,
    run: () => Promise<Pick<SourceFetch, 'articles' | 'reportDate'>>,
  ): Promise<TwNewsProbeSource> => {
    try {
      const { articles, reportDate } = await run()
      return {
        source,
        url,
        http: 200,
        articles: articles.length,
        with_codes: articles.filter((a) => a.codes.length).length,
        ...(reportDate !== undefined ? { report_date: reportDate } : {}),
      }
    } catch (error) {
      const failed = failedFetch(sourceKey, error)
      return { source, url, http: failed.http, articles: 0, with_codes: 0, error: failed.error }
    }
  }
  const sources = await Promise.all([
    probe('twse', 'twse', TWSE_MATERIAL_URL, () => fetchTwseMaterial(fetcher)),
    probe('tpex_direct', 'tpex', `https://www.tpex.org.tw/openapi/v1/${TPEX_MATERIAL_DATASET}`, () => fetchTpexMaterial({ fetcher })),
    probe('tpex_controller_proxy', 'tpex', `${env.ML_CONTROLLER_URL ?? '(unset)'}/tpex/openapi/${TPEX_MATERIAL_DATASET}`, async () => {
      if (!env.ML_CONTROLLER_URL) throw new TwNewsSourceError('tpex', null, 'controller_url_unset')
      return fetchTpexMaterial({ controllerUrl: env.ML_CONTROLLER_URL, controllerSecret: env.ML_CONTROLLER_SECRET, fetcher })
    }),
  ])
  return { probed_at: new Date(nowMs).toISOString(), sources }
}

// ── Card #955 Closure Item A (P2 market+core): PG-native SQL constant (additive; D1 unchanged) ──

export const TW_NEWS_INSERT_PG_SQL = `INSERT INTO market.news (stock_id, title, url, source, sentiment, published_at, summary)
  VALUES ($1, $2, $3, $4, $5, $6, $7)
  ON CONFLICT (stock_id, url) DO NOTHING`
