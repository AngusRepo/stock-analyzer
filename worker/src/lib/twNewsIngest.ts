/**
 * tw-news-ingest: market-wide Taiwan stock news into market-db `news` (one row per article x stock).
 *
 * Sources (audits/news-tw-source-20261205/REPORT.md):
 * - 鉅亨 api.cnyes.com tw_stock list: every article carries the editor-tagged stock codes.
 * - Official material information: TWSE OpenAPI t187ap04_L and TPEx mopsfin_t187ap04_O (TPEx blocks
 *   Cloudflare egress, so it goes through the ml-controller allowlisted proxy). The MOPS website is
 *   never fetched (TWSE terms forbid crawling it).
 *
 * Replaces the per-watchlist-stock RSS loop (feeds.cnyes.com is NXDOMAIN; 0 TW rows since 05/19).
 * `news` UNIQUE(stock_id, url) dedupes re-fetches, so `created_at` is the first observation time and
 * PIT readers (created_at <= cutoff) never see an article before it was ingested. Backfilled rows
 * carry a `:backfill` source suffix so PIT training reads can exclude them.
 *
 * Every source failure, and a trading day with zero articles from any source, fails the run.
 */
import { analyzeSentiment } from './news'
import { databaseForDataDomain } from './dataDomainRegistry'
import { fetchTpexDataset, OfficialSourceError } from './officialRestrictionSources'
import { paperExecutionFetch } from './paperExecutionScope'
import { loadCoreStockIdentitiesBySymbols } from './stockIdentityMarketBridge'
import type { Bindings } from '../types'

export const TW_NEWS_SOURCE = {
  cnyes: '鉅亨網',
  twse: 'TWSE重大訊息',
  tpex: 'TPEx重大訊息',
} as const
export type TwNewsSourceKey = keyof typeof TW_NEWS_SOURCE
export const TW_NEWS_BACKFILL_SUFFIX = ':backfill'

// Ops constants (fetch window / paging), not trading decisions.
export const CNYES_LIST_URL = 'https://api.cnyes.com/media/api/v1/newslist/category/tw_stock'
export const CNYES_PAGE_SIZE = 30 // the API caps limit at 30 (12/05 probe: limit=100 -> per_page 30)
export const CNYES_MAX_PAGES = 60 // ~4 pages a trading day; a 10-day closure stays inside the cap
export const TWSE_MATERIAL_URL = 'https://openapi.twse.com.tw/v1/opendata/t187ap04_L'
export const TPEX_MATERIAL_DATASET = 'mopsfin_t187ap04_O'
export const TW_NEWS_BACKFILL_MAX_DAYS = 14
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
  return decodeEntities(String(value ?? '')).replace(/<[^>]*>/g, ' ').replace(/\s+/g, ' ').trim().slice(0, max)
}

export interface CnyesPage { articles: TwNewsArticle[]; lastPage: number; total: number }

/** One api.cnyes.com newslist page. Codes: `market[].code` (TWS/TWG symbols) plus `stock[]`. */
export function parseCnyesPage(body: unknown): CnyesPage {
  const items = (body as { items?: any })?.items
  if (!items || !Array.isArray(items.data) || !Number.isFinite(Number(items.last_page))) {
    throw new TwNewsSourceError('cnyes', 200, 'schema:items.data')
  }
  const articles: TwNewsArticle[] = []
  for (const item of items.data) {
    const id = Number(item?.newsId)
    const publishAt = Number(item?.publishAt)
    const title = cleanText(item?.title, TITLE_MAX)
    if (!Number.isSafeInteger(id) || id <= 0 || !Number.isFinite(publishAt) || publishAt <= 0 || !title) continue
    const codes = new Set<string>()
    for (const m of Array.isArray(item.market) ? item.market : []) {
      const code = String(m?.code ?? '').trim().toUpperCase()
      if (TW_CODE.test(code) && /^TW[SG]:/.test(String(m?.symbol ?? ''))) codes.add(code)
    }
    for (const s of Array.isArray(item.stock) ? item.stock : []) {
      const code = String(s ?? '').trim().toUpperCase()
      if (TW_CODE.test(code)) codes.add(code)
    }
    const summary = cleanText(item.summary, SUMMARY_MAX) || null
    articles.push({
      source: TW_NEWS_SOURCE.cnyes,
      title,
      url: `https://news.cnyes.com/news/id/${id}`,
      publishedAt: new Date(publishAt * 1000).toISOString(),
      summary,
      sentimentText: `${title} ${summary ?? ''}`,
      codes: [...codes].sort(),
    })
  }
  return { articles, lastPage: Number(items.last_page), total: Number(items.total ?? articles.length) }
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

/**
 * Official material-information rows (TWSE or TPEx shape). The datasets have no per-item link and
 * the MOPS site must not be crawled, so the dedupe key is a URN (frontend renders it as text; the
 * news-analyst evidence filter only takes http(s) links).
 */
export async function parseOfficialMaterialRows(body: unknown, venue: 'twse' | 'tpex'): Promise<TwNewsArticle[]> {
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
  const text = (await res.text()).replace(/^﻿/, '').trimStart()
  if (!text.startsWith('{') && !text.startsWith('[')) {
    throw new TwNewsSourceError(source, res.status, `non_json:${text.slice(0, 40).replace(/\s+/g, ' ')}`)
  }
  try {
    return JSON.parse(text)
  } catch {
    throw new TwNewsSourceError(source, res.status, 'invalid_json')
  }
}

export interface SourceFetch { source: TwNewsSourceKey; http: number | null; articles: TwNewsArticle[]; pages?: number; error?: string }

/** Every cnyes tw_stock article published in [startSec, endSec]; the fixed endAt keeps pages stable. */
export async function fetchCnyesWindow(startSec: number, endSec: number, fetcher: Fetcher = paperExecutionFetch,
  maxPages = CNYES_MAX_PAGES): Promise<SourceFetch> {
  const articles: TwNewsArticle[] = []
  let lastPage = 1
  let page = 1
  for (; page <= lastPage; page++) {
    if (page > maxPages) throw new TwNewsSourceError('cnyes', 200, `page_cap:${lastPage}>${maxPages}`)
    const url = `${CNYES_LIST_URL}?startAt=${startSec}&endAt=${endSec}&limit=${CNYES_PAGE_SIZE}&page=${page}`
    const parsed = parseCnyesPage(await fetchJson('cnyes', url, fetcher))
    lastPage = Math.max(1, parsed.lastPage)
    articles.push(...parsed.articles)
  }
  // The list can shift between pages; keep the first copy and union the codes of any repeat.
  const unique = new Map<string, TwNewsArticle>()
  for (const article of articles) {
    const seen = unique.get(article.url)
    if (!seen) unique.set(article.url, article)
    else seen.codes = [...new Set([...seen.codes, ...article.codes])].sort()
  }
  return { source: 'cnyes', http: 200, articles: [...unique.values()], pages: page - 1 }
}

export async function fetchTwseMaterial(fetcher: Fetcher = paperExecutionFetch): Promise<SourceFetch> {
  const body = await fetchJson('twse', TWSE_MATERIAL_URL, fetcher)
  return { source: 'twse', http: 200, articles: await parseOfficialMaterialRows(body, 'twse') }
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
  return { source: 'tpex', http: 200, articles: await parseOfficialMaterialRows(body, 'tpex') }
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
  pages?: number
  error?: string
}

export const TW_NEWS_INSERT_SQL = `INSERT OR IGNORE INTO news (stock_id, title, url, source, sentiment, published_at, summary)
  VALUES (?, ?, ?, ?, ?, ?, ?)`

async function storeArticles(env: Bindings, fetched: SourceFetch[], options: { backfill: boolean }): Promise<SourceStats[]> {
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
      const source = options.backfill ? article.source + TW_NEWS_BACKFILL_SUFFIX : article.source
      for (const id of ids) {
        statements.push(db.prepare(TW_NEWS_INSERT_SQL).bind(id, article.title, article.url, source, sentiment,
          article.publishedAt, article.summary))
      }
    }
    let written = 0
    for (let i = 0; i < statements.length; i += INSERT_CHUNK) {
      const results = await db.batch(statements.slice(i, i + INSERT_CHUNK))
      written += results.reduce((sum, r) => sum + Number(r.meta?.changes ?? 0), 0)
    }
    stats.push({ source: f.source, http: f.http, articles: f.articles.length, mapped, rows: statements.length, written,
      ...(f.pages != null ? { pages: f.pages } : {}), ...(f.error ? { error: f.error } : {}) })
  }
  return stats
}

export function formatTwNewsStats(stats: SourceStats[]): string {
  return stats.map((s) => `${s.source}=http${s.http ?? 'none'} articles=${s.articles} mapped=${s.mapped} rows=${s.rows}`
    + ` written=${s.written}${s.pages != null ? ` pages=${s.pages}` : ''}${s.error ? ` error=${s.error}` : ''}`).join(' | ')
}

/** Error when any source failed, or on a trading day when any source returned zero articles. */
export function twNewsFailures(stats: SourceStats[], tradingDay: boolean): string[] {
  return stats.flatMap((s) => s.error || s.http == null || s.http < 200 || s.http >= 300
    ? [`${s.source}:${s.error ?? `http_${s.http}`}`]
    : tradingDay && s.articles === 0 ? [`${s.source}:zero_articles`] : [])
}

// ─── calendar / window ───────────────────────────────────────────────────────

const DAY_MS = 86400_000
const TW_OFFSET_MS = 8 * 3600_000

function twDateOf(ms: number): string {
  return new Date(ms + TW_OFFSET_MS).toISOString().slice(0, 10)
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

export type TwNewsSlot = 'evening' | 'premarket'

export function parseTwNewsSlot(value: unknown): TwNewsSlot {
  if (value === 'evening' || value === 'premarket') return value
  throw new Error(`tw_news_ingest_slot_invalid:${String(value ?? 'missing')}`)
}

/**
 * Run-log business date. The evening run serves its own date X; the premarket run on T serves the
 * chain of the previous trading day X (sourceDate business_date, deadline next_trading_day 06:40).
 */
export async function resolveTwNewsIngestBusinessDate(
  env: Pick<Bindings, 'KV'>, task: string, requestedDate: string | undefined, slot: string | undefined, nowMs = Date.now(),
): Promise<string | undefined> {
  if (requestedDate || task !== 'tw-news-ingest' || slot !== 'premarket') return requestedDate
  return previousTwTradingDay(env.KV, twDateOf(nowMs))
}

// ─── entry points ────────────────────────────────────────────────────────────

export interface TwNewsIngestResult { summary: string; stats: SourceStats[]; failures: string[]; tradingDay: boolean }

/**
 * Scheduled ingest. Window: 00:00 TW of the previous trading day through now, so a run after a
 * weekend or a long closure covers the whole gap; re-fetched rows are ignored by UNIQUE(stock_id,url).
 */
export async function runTwNewsIngest(env: Bindings, input: { slot: TwNewsSlot; nowMs?: number; fetcher?: Fetcher }): Promise<TwNewsIngestResult> {
  const nowMs = input.nowMs ?? Date.now()
  const today = twDateOf(nowMs)
  const tradingDay = !await twClosed(env.KV, today)
  const startDate = await previousTwTradingDay(env.KV, today)
  const startSec = Math.floor((Date.parse(`${startDate}T00:00:00+08:00`)) / 1000)
  const endSec = Math.floor(nowMs / 1000)
  const fetcher = input.fetcher ?? paperExecutionFetch
  const settled = await Promise.allSettled([
    fetchCnyesWindow(startSec, endSec, fetcher),
    fetchTwseMaterial(fetcher),
    fetchTpexMaterial({ controllerUrl: env.ML_CONTROLLER_URL, controllerSecret: env.ML_CONTROLLER_SECRET, fetcher: input.fetcher }),
  ])
  const keys: TwNewsSourceKey[] = ['cnyes', 'twse', 'tpex']
  const fetched = settled.map((r, i) => r.status === 'fulfilled' ? r.value : failedFetch(keys[i], r.reason))
  // Write whatever arrived, then fail the run if anything was missing.
  const stats = await storeArticles(env, fetched, { backfill: false })
  const failures = twNewsFailures(stats, tradingDay)
  const window = `${new Date(startSec * 1000).toISOString()}..${new Date(endSec * 1000).toISOString()}`
  const summary = `tw_news_ingest slot=${input.slot} trading_day=${tradingDay} window=${window} | ${formatTwNewsStats(stats)}`
  return { summary, stats, failures, tradingDay }
}

/**
 * Manual cnyes backfill of TW dates [from, to] (the official datasets keep no history). Rows carry the
 * `:backfill` suffix and today's created_at, so PIT reads of earlier dates never see them.
 */
export async function runTwNewsBackfill(env: Bindings, input: { from: string; to: string; fetcher?: Fetcher }): Promise<TwNewsIngestResult> {
  if (!/^\d{4}-\d{2}-\d{2}$/.test(input.from) || !/^\d{4}-\d{2}-\d{2}$/.test(input.to) || input.from > input.to) {
    throw new Error('tw_news_backfill_range_invalid')
  }
  const startMs = Date.parse(`${input.from}T00:00:00+08:00`)
  const endMs = Math.min(Date.parse(`${input.to}T23:59:59+08:00`), Date.now())
  if (!Number.isFinite(startMs) || !Number.isFinite(endMs) || endMs <= startMs) throw new Error('tw_news_backfill_range_invalid')
  if (endMs - startMs > TW_NEWS_BACKFILL_MAX_DAYS * DAY_MS) throw new Error(`tw_news_backfill_range_over_${TW_NEWS_BACKFILL_MAX_DAYS}_days`)
  let fetched: SourceFetch
  try {
    fetched = await fetchCnyesWindow(Math.floor(startMs / 1000), Math.floor(endMs / 1000), input.fetcher ?? paperExecutionFetch)
  } catch (error) {
    fetched = failedFetch('cnyes', error)
  }
  const stats = await storeArticles(env, [fetched], { backfill: true })
  const failures = twNewsFailures(stats, false)
  return { summary: `tw_news_backfill from=${input.from} to=${input.to} | ${formatTwNewsStats(stats)}`, stats, failures, tradingDay: false }
}

export interface TwNewsProbeSource { source: string; url: string; http: number | null; articles: number; with_codes: number; error?: string }

/**
 * Read-only egress probe from the Worker: one cnyes page (last 24h), TWSE, TPEx direct and via the
 * controller proxy. Never touches D1.
 */
export async function probeTwNewsSources(env: Pick<Bindings, 'ML_CONTROLLER_URL' | 'ML_CONTROLLER_SECRET'>, fetcher: Fetcher = paperExecutionFetch,
  nowMs = Date.now()): Promise<{ probed_at: string; sources: TwNewsProbeSource[] }> {
  const endSec = Math.floor(nowMs / 1000)
  const cnyesUrl = `${CNYES_LIST_URL}?startAt=${endSec - 86400}&endAt=${endSec}&limit=${CNYES_PAGE_SIZE}&page=1`
  const probe = async (source: string, url: string, run: () => Promise<TwNewsArticle[]>): Promise<TwNewsProbeSource> => {
    try {
      const articles = await run()
      return { source, url, http: 200, articles: articles.length, with_codes: articles.filter((a) => a.codes.length).length }
    } catch (error) {
      const failed = failedFetch('cnyes', error)
      return { source, url, http: failed.http, articles: 0, with_codes: 0, error: failed.error }
    }
  }
  const sources = await Promise.all([
    probe('cnyes', cnyesUrl, async () => parseCnyesPage(await fetchJson('cnyes', cnyesUrl, fetcher)).articles),
    probe('twse', TWSE_MATERIAL_URL, async () => (await fetchTwseMaterial(fetcher)).articles),
    probe('tpex_direct', `https://www.tpex.org.tw/openapi/v1/${TPEX_MATERIAL_DATASET}`,
      async () => (await fetchTpexMaterial({ fetcher })).articles),
    probe('tpex_controller_proxy', `${env.ML_CONTROLLER_URL ?? '(unset)'}/tpex/openapi/${TPEX_MATERIAL_DATASET}`, async () => {
      if (!env.ML_CONTROLLER_URL) throw new TwNewsSourceError('tpex', null, 'controller_url_unset')
      return (await fetchTpexMaterial({ controllerUrl: env.ML_CONTROLLER_URL, controllerSecret: env.ML_CONTROLLER_SECRET, fetcher })).articles
    }),
  ])
  return { probed_at: new Date(nowMs).toISOString(), sources }
}
