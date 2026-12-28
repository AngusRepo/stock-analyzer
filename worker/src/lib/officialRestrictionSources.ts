import { paperExecutionFetch } from './paperExecutionScope'

/**
 * Official TWSE/TPEX trading-restriction feeds: 注意 (attention), 處置 (disposition)
 * and 暫停交易 (halts). Every parser throws on an HTTP, redirect, HTML or schema
 * failure, so a broken feed can never read as "no restricted stocks". An empty
 * list is returned only when the exchange answered with a well-formed empty table.
 *
 * TPEX blocks Cloudflare Worker egress (dd415fc6), so TPEX datasets go through the
 * controller's allowlisted /tpex/openapi/{dataset} proxy whenever it is configured.
 */

export type OfficialRestrictionType = 'attention' | 'disposition' | 'halted'
export type OfficialRestrictionSource =
  | 'official.twse_notice'
  | 'official.twse_punish'
  | 'official.tpex_notice'
  | 'official.tpex_punish'
  | 'official.twse_halt'
  | 'official.tpex_halt'

export interface OfficialRestrictionAnnouncement {
  date: string
  clauses: number[]
}

export interface OfficialRestrictionRow {
  symbol: string
  name: string | null
  /** ISO date the exchange published the row (halts: the halt date). */
  announcedDate: string | null
  /** ISO first restricted day, inclusive. */
  startDate: string | null
  /** ISO last restricted day, inclusive; null while open-ended. */
  endDate: string | null
  detail: string | null
  /**
   * board#912 F1: all exchange announcement dates (and full-text parsed clauses, prior to any
   * 240-char title truncation) observed for this symbol in the feed/window, sorted by date ASC.
   */
  announcements?: OfficialRestrictionAnnouncement[]
}

export interface OfficialRestrictionSnapshot {
  source: OfficialRestrictionSource
  type: OfficialRestrictionType
  market: 'LISTED' | 'OTC'
  sourceUrl: string
  /** Rows whose start_date is on/after this date are fully covered by the feed (null: the feed is the whole current set). */
  coverageStart: string | null
  rows: OfficialRestrictionRow[]
  /**
   * Resumed halts: the stored open halt of the symbol (started on haltDate, or, when
   * the halt is outside the feed's window such as TPEX's current-year list, any open
   * halt that started before resumeDate) ends on endDate.
   */
  closures: Array<{ symbol: string; haltDate: string | null; resumeDate: string; endDate: string }>
}

export interface OfficialFetchOptions {
  controllerUrl?: string
  controllerSecret?: string
  timeoutMs?: number
  fetcher?: (input: RequestInfo | URL, init?: RequestInit) => Promise<Response>
}

export class OfficialSourceError extends Error {
  constructor(readonly source: string, readonly reason: string) {
    super(`official_source_failed:${source}:${reason}`)
    this.name = 'OfficialSourceError'
  }
}

const BROWSER_UA = { 'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36' }
const SYMBOL_RE = /^\d{4,6}(?:[A-Z][A-Z0-9]?)?$/
const TWSE_EMPTY_STAT_RE = /沒有符合條件的資料/
/** TWSE notice lookback: wide enough to cover the longest TW market closure (Lunar New Year). */
const TWSE_NOTICE_LOOKBACK_DAYS = 20
const TWSE_DISPOSITION_LOOKAHEAD_DAYS = 30
const TWSE_HALT_LOOKBACK_DAYS = 365
// Only halts of traded codes extend the window (tradingRestrictions.tradedUniverse), and a
// code that leaves the price universe (delisted) has its halt closed there, so a halt open
// past three years is held open fail-closed until that happens.
const TWSE_HALT_MAX_LOOKBACK_DAYS = 1096
const EXCHANGE_TIMEOUT_MS = 20_000
/**
 * ml-controller official_market_events.fetch_json_array bounds one proxy call at
 * 3 attempts x 10 s + 0.5 s + 1 s backoff = 31.5 s; the Worker waits longer so a
 * controller retry is never cut off mid-flight.
 */
export const CONTROLLER_PROXY_TIMEOUT_MS = 40_000

export const TPEX_PROXY_DATASETS = [
  'tpex_disposal_information',
  'tpex_trading_warning_information',
  'tpex_spendi_history',
  // tw-news-ingest official material information (twNewsIngest.ts).
  'mopsfin_t187ap04_O',
] as const
export type TpexProxyDataset = typeof TPEX_PROXY_DATASETS[number]

// ─── date helpers ────────────────────────────────────────────────────────────

export function isoAddDays(iso: string, days: number): string {
  const d = new Date(`${iso}T00:00:00.000Z`)
  if (!Number.isFinite(d.getTime())) throw new Error(`invalid_iso_date:${iso}`)
  d.setUTCDate(d.getUTCDate() + days)
  return d.toISOString().slice(0, 10)
}

function compactDate(iso: string): string {
  return iso.replace(/-/g, '')
}

/** ROC date in any official spelling ('115/12/03', '115.12.02', '1151203', '115-12-03') → ISO, else null. */
export function rocToIso(value: unknown): string | null {
  const text = String(value ?? '').trim()
  let m = text.match(/^(\d{2,3})[/.\-](\d{1,2})[/.\-](\d{1,2})$/)
  if (!m) m = text.match(/^(\d{3})(\d{2})(\d{2})$/)
  if (!m) return null
  const year = Number(m[1]) + 1911
  const month = Number(m[2])
  const day = Number(m[3])
  if (month < 1 || month > 12 || day < 1 || day > 31) return null
  const iso = `${year}-${String(month).padStart(2, '0')}-${String(day).padStart(2, '0')}`
  const parsed = new Date(`${iso}T00:00:00.000Z`)
  return Number.isFinite(parsed.getTime()) && parsed.toISOString().slice(0, 10) === iso ? iso : null
}

function rocPeriod(value: unknown): { start: string; end: string } | null {
  const parts = String(value ?? '').split(/[～~]/).map((part) => part.trim())
  if (parts.length !== 2) return null
  const start = rocToIso(parts[0])
  const end = rocToIso(parts[1])
  return start && end && start <= end ? { start, end } : null
}

/** Minutes after midnight from '8:00', '13:30', '080000' or '0900'; null when blank. */
function clockMinutes(value: unknown): number | null {
  const text = String(value ?? '').trim()
  if (!text) return null
  const m = text.match(/^(\d{1,2}):(\d{2})(?::\d{2})?$/) ?? text.match(/^(\d{2})(\d{2})(?:\d{2})?$/)
  return m ? Number(m[1]) * 60 + Number(m[2]) : null
}

/** A resumption at or before the 09:00 open leaves the resumption day tradable. */
function haltEndDate(resumeDate: string | null, resumeTime: unknown): string | null {
  if (!resumeDate) return null
  const minutes = clockMinutes(resumeTime)
  return minutes === null || minutes <= 9 * 60 ? isoAddDays(resumeDate, -1) : resumeDate
}

function cleanSymbol(value: unknown): string {
  const symbol = String(value ?? '').trim().toUpperCase()
  return SYMBOL_RE.test(symbol) && symbol.length <= 6 ? symbol : ''
}

function text(value: unknown): string | null {
  const t = String(value ?? '').trim()
  return t ? t : null
}

const ATTENTION_CLAUSE_RE = /第\s*([一二三四五六七八九十]+|\d+)\s*款/g
const CHINESE_DIGITS: Record<string, number> = {
  一: 1,
  二: 2,
  三: 3,
  四: 4,
  五: 5,
  六: 6,
  七: 7,
  八: 8,
  九: 9,
}

function parseClauseTokenToNumber(token: string): number | null {
  const clean = token.trim()
  if (!clean) return null
  if (/^\d+$/.test(clean)) {
    const n = Number(clean)
    return Number.isSafeInteger(n) && n > 0 ? n : null
  }
  if (clean === '十') return 10
  if (clean.includes('十')) {
    const [tensStr, onesStr] = clean.split('十')
    if (clean.split('十').length !== 2) return null
    const tens = tensStr === '' ? 1 : CHINESE_DIGITS[tensStr]
    const ones = onesStr === '' ? 0 : CHINESE_DIGITS[onesStr]
    if (tens == null || ones == null) return null
    return tens * 10 + ones
  }
  return CHINESE_DIGITS[clean] ?? null
}

/** Extract raw clause tokens (`第X款`, e.g. `['一', '四']`) from official attention text or title. */
export function parseAttentionClauses(value: string | null | undefined): string[] {
  if (typeof value !== 'string' || !value) return []
  const clauses: string[] = []
  for (const match of value.matchAll(ATTENTION_CLAUSE_RE)) {
    if (match[1]) clauses.push(match[1])
  }
  return clauses
}

/** Extract sorted unique positive clause numbers (`第X款` -> `[1, 4, 13]`) from full official text. */
export function parseAttentionClauseNumbers(value: string | null | undefined): number[] {
  if (typeof value !== 'string' || !value) return []
  const nums = new Set<number>()
  for (const match of value.matchAll(ATTENTION_CLAUSE_RE)) {
    const parsed = match[1] ? parseClauseTokenToNumber(match[1]) : null
    if (parsed !== null) nums.add(parsed)
  }
  return [...nums].sort((a, b) => a - b)
}

function accumulateAnnouncement(
  map: Map<string, Map<string, Set<number>>>,
  symbol: string,
  announcedDate: string,
  rawDetail: string | null,
): void {
  let byDate = map.get(symbol)
  if (!byDate) {
    byDate = new Map<string, Set<number>>()
    map.set(symbol, byDate)
  }
  let clauseSet = byDate.get(announcedDate)
  if (!clauseSet) {
    clauseSet = new Set<number>()
    byDate.set(announcedDate, clauseSet)
  }
  for (const c of parseAttentionClauseNumbers(rawDetail)) {
    clauseSet.add(c)
  }
}

function finalizeAnnouncements(
  byDate: Map<string, Set<number>> | undefined,
): OfficialRestrictionAnnouncement[] {
  if (!byDate || byDate.size === 0) return []
  return [...byDate.entries()]
    .sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0))
    .map(([date, set]) => ({
      date,
      clauses: [...set].sort((a, b) => a - b),
    }))
}

// ─── response shape guards ───────────────────────────────────────────────────

function twseRecords(body: unknown, source: string, required: string[]): Array<Record<string, unknown>> {
  if (!body || typeof body !== 'object' || Array.isArray(body)) throw new OfficialSourceError(source, 'body_not_object')
  const { stat, fields, data } = body as { stat?: unknown; fields?: unknown; data?: unknown }
  if (stat !== 'OK') {
    if (typeof stat === 'string' && TWSE_EMPTY_STAT_RE.test(stat)) return []
    throw new OfficialSourceError(source, `stat:${String(stat ?? 'missing').slice(0, 60)}`)
  }
  if (!Array.isArray(fields) || !Array.isArray(data)) throw new OfficialSourceError(source, 'fields_or_data_missing')
  const missing = required.filter((field) => !fields.includes(field))
  if (missing.length) throw new OfficialSourceError(source, `schema_missing:${missing.join('|')}`)
  return data.map((row, index) => {
    if (!Array.isArray(row)) throw new OfficialSourceError(source, `row_not_array:${index}`)
    return Object.fromEntries(fields.map((field, i) => [String(field), row[i]]))
  })
}

function tpexRecords(body: unknown, source: string, required: string[]): Array<Record<string, unknown>> {
  if (!Array.isArray(body)) throw new OfficialSourceError(source, 'body_not_array')
  const rows: Array<Record<string, unknown>> = []
  for (const [index, row] of body.entries()) {
    if (!row || typeof row !== 'object' || Array.isArray(row)) throw new OfficialSourceError(source, `row_not_object:${index}`)
    const record = row as Record<string, unknown>
    if (!('SecuritiesCompanyCode' in record)) throw new OfficialSourceError(source, 'schema_missing:SecuritiesCompanyCode')
    // A blank placeholder row is how the open-data feeds spell "no rows today".
    if (!text(record.SecuritiesCompanyCode)) continue
    const missing = required.filter((field) => !(field in record))
    if (missing.length) throw new OfficialSourceError(source, `schema_missing:${missing.join('|')}`)
    rows.push(record)
  }
  return rows
}

// ─── pure builders (one per feed) ────────────────────────────────────────────

export function twseDispositionSnapshot(body: unknown, tradeDate: string): OfficialRestrictionSnapshot {
  const source = 'official.twse_punish'
  const rows: OfficialRestrictionRow[] = []
  for (const record of twseRecords(body, source, ['公布日期', '證券代號', '證券名稱', '處置起迄時間'])) {
    const symbol = cleanSymbol(record['證券代號'])
    if (!symbol) continue
    const period = rocPeriod(record['處置起迄時間'])
    if (!period) throw new OfficialSourceError(source, `period_unparseable:${symbol}:${String(record['處置起迄時間'])}`)
    if (period.end < tradeDate) continue
    rows.push({
      symbol,
      name: text(record['證券名稱']),
      announcedDate: rocToIso(record['公布日期']) ?? period.start,
      startDate: period.start,
      endDate: period.end,
      detail: text(record['處置條件']) ?? text(record['處置措施']),
    })
  }
  return {
    source, type: 'disposition', market: 'LISTED', coverageStart: null, rows, closures: [],
    sourceUrl: 'https://www.twse.com.tw/rwd/zh/announcement/punish',
  }
}

/** The latest published notice day in the window is the current attention list. */
export function twseAttentionSnapshot(body: unknown, tradeDate: string): OfficialRestrictionSnapshot {
  const source = 'official.twse_notice'
  const parsed: OfficialRestrictionRow[] = []
  // board#912 F1: collect ALL announcement dates + full-text clauses in the 20-day window per symbol.
  const announcementsBySymbol = new Map<string, Map<string, Set<number>>>()
  for (const record of twseRecords(body, source, ['證券代號', '證券名稱', '日期'])) {
    const symbol = cleanSymbol(record['證券代號'])
    if (!symbol) continue
    const announcedDate = rocToIso(record['日期'])
    if (!announcedDate) throw new OfficialSourceError(source, `date_unparseable:${symbol}:${String(record['日期'])}`)
    if (announcedDate > tradeDate) continue
    const detail = text(record['注意交易資訊'])
    accumulateAnnouncement(announcementsBySymbol, symbol, announcedDate, detail)
    parsed.push({
      symbol,
      name: text(record['證券名稱']),
      announcedDate,
      startDate: tradeDate,
      endDate: null,
      detail,
    })
  }
  if (!parsed.length) throw new OfficialSourceError(source, `empty_window:${TWSE_NOTICE_LOOKBACK_DAYS}d`)
  const latest = parsed.reduce((max, row) => (row.announcedDate! > max ? row.announcedDate! : max), '')
  const latestBySymbol = new Map<string, OfficialRestrictionRow>()
  for (const row of parsed) {
    if (row.announcedDate !== latest) continue
    const existing = latestBySymbol.get(row.symbol)
    if (!existing || (row.detail ?? '') > (existing.detail ?? '')) {
      latestBySymbol.set(row.symbol, {
        ...row,
        announcements: finalizeAnnouncements(announcementsBySymbol.get(row.symbol)),
      })
    }
  }
  return {
    source, type: 'attention', market: 'LISTED', coverageStart: null, closures: [],
    rows: [...latestBySymbol.values()],
    sourceUrl: 'https://www.twse.com.tw/rwd/zh/announcement/notice',
  }
}

/** windowStart must be the startDate of the TWTAWU query: TWTAWU filters on the halt date. */
export function twseHaltSnapshot(
  body: unknown,
  tradeDate: string,
  windowStart: string = twseHaltWindowStart(tradeDate),
): OfficialRestrictionSnapshot {
  const source = 'official.twse_halt'
  const rows: OfficialRestrictionRow[] = []
  const closures: OfficialRestrictionSnapshot['closures'] = []
  for (const record of twseRecords(body, source, ['證券代號', '證券名稱', '暫停交易日期', '恢復交易日期', '恢復交易時間'])) {
    const symbol = cleanSymbol(record['證券代號'])
    if (!symbol) continue
    const startDate = rocToIso(record['暫停交易日期'])
    if (!startDate) throw new OfficialSourceError(source, `halt_date_unparseable:${symbol}:${String(record['暫停交易日期'])}`)
    const resumeText = text(record['恢復交易日期'])
    const resumeDate = resumeText ? rocToIso(resumeText) : null
    if (resumeText && !resumeDate) throw new OfficialSourceError(source, `resume_date_unparseable:${symbol}:${resumeText}`)
    const endDate = haltEndDate(resumeDate, record['恢復交易時間'])
    if (endDate !== null && endDate < tradeDate) {
      closures.push({ symbol, haltDate: startDate, resumeDate: resumeDate!, endDate })
      continue
    }
    rows.push({ symbol, name: text(record['證券名稱']), announcedDate: startDate, startDate, endDate, detail: text(record['暫停交易時間']) })
  }
  return {
    source, type: 'halted', market: 'LISTED',
    coverageStart: windowStart, rows, closures,
    sourceUrl: 'https://www.twse.com.tw/rwd/zh/afterTrading/TWTAWU',
  }
}

export function tpexDispositionSnapshot(body: unknown, tradeDate: string): OfficialRestrictionSnapshot {
  const source = 'official.tpex_punish'
  const rows: OfficialRestrictionRow[] = []
  for (const record of tpexRecords(body, source, ['Date', 'DispositionPeriod'])) {
    const symbol = cleanSymbol(record.SecuritiesCompanyCode)
    if (!symbol) continue
    const period = rocPeriod(record.DispositionPeriod)
    if (!period) throw new OfficialSourceError(source, `period_unparseable:${symbol}:${String(record.DispositionPeriod)}`)
    if (period.end < tradeDate) continue
    rows.push({
      symbol,
      name: text(record.CompanyName),
      announcedDate: rocToIso(record.Date) ?? period.start,
      startDate: period.start,
      endDate: period.end,
      detail: text(record.DispositionReasons),
    })
  }
  return {
    source, type: 'disposition', market: 'OTC', coverageStart: null, rows, closures: [],
    sourceUrl: 'https://www.tpex.org.tw/openapi/v1/tpex_disposal_information',
  }
}

export function tpexAttentionSnapshot(body: unknown, tradeDate: string): OfficialRestrictionSnapshot {
  const source = 'official.tpex_notice'
  // board#912 T1 + F1: TPEX warning feed can return multiple rows for the same symbol across
  // different announcement dates; deterministically keep the row with the latest announcedDate
  // regardless of array order AND accumulate ALL announcement dates + full-text clauses in the feed.
  const latestBySymbol = new Map<string, OfficialRestrictionRow>()
  const announcementsBySymbol = new Map<string, Map<string, Set<number>>>()
  for (const record of tpexRecords(body, source, ['Date'])) {
    const symbol = cleanSymbol(record.SecuritiesCompanyCode)
    if (!symbol) continue
    const announcedDate = rocToIso(record.Date)
    if (!announcedDate) throw new OfficialSourceError(source, `date_unparseable:${symbol}:${String(record.Date)}`)
    const detail = text(record.TradingInformation)
    accumulateAnnouncement(announcementsBySymbol, symbol, announcedDate, detail)
    const candidate: OfficialRestrictionRow = {
      symbol,
      name: text(record.CompanyName),
      announcedDate,
      startDate: tradeDate,
      endDate: null,
      detail,
    }
    const existing = latestBySymbol.get(symbol)
    if (
      !existing
      || announcedDate > (existing.announcedDate ?? '')
      || (announcedDate === existing.announcedDate && (candidate.detail ?? '') > (existing.detail ?? ''))
    ) {
      latestBySymbol.set(symbol, candidate)
    }
  }
  const rows = [...latestBySymbol.values()]
    .map((row) => ({
      ...row,
      announcements: finalizeAnnouncements(announcementsBySymbol.get(row.symbol)),
    }))
    .sort((a, b) => (a.symbol < b.symbol ? -1 : a.symbol > b.symbol ? 1 : 0))
  return {
    source, type: 'attention', market: 'OTC', coverageStart: null, rows, closures: [],
    sourceUrl: 'https://www.tpex.org.tw/openapi/v1/tpex_trading_warning_information',
  }
}

/**
 * tpex_spendi_history lists the current year's halt and resumption events as
 * separate rows ordered by Serial; a resumption closes the symbol's open halt.
 */
export function tpexHaltSnapshot(body: unknown, tradeDate: string): OfficialRestrictionSnapshot {
  const source = 'official.tpex_halt'
  const records = tpexRecords(body, source, ['Serial', 'DateOfSuspendedTrading', 'DateOfResumedTrading', 'TimeOfResumedTrading'])
    .map((record) => ({ record, serial: Number(record.Serial) }))
  if (records.some(({ serial }) => !Number.isFinite(serial))) throw new OfficialSourceError(source, 'serial_not_numeric')
  records.sort((a, b) => a.serial - b.serial)
  const open = new Map<string, OfficialRestrictionRow>()
  const events: OfficialRestrictionRow[] = []
  const closures: OfficialRestrictionSnapshot['closures'] = []
  let listYear: number | null = null
  for (const { record } of records) {
    const symbol = cleanSymbol(record.SecuritiesCompanyCode)
    if (!symbol) continue
    const year = Number(String(record.Date ?? '').trim())
    if (Number.isFinite(year) && year > 0) listYear = Math.max(listYear ?? 0, year + 1911)
    const haltText = text(record.DateOfSuspendedTrading)
    const resumeText = text(record.DateOfResumedTrading)
    const haltDate = haltText ? rocToIso(haltText) : null
    const resumeDate = resumeText ? rocToIso(resumeText) : null
    if ((haltText && !haltDate) || (resumeText && !resumeDate)) {
      throw new OfficialSourceError(source, `date_unparseable:${symbol}:${haltText ?? ''}:${resumeText ?? ''}`)
    }
    if (haltDate) {
      const event: OfficialRestrictionRow = {
        symbol, name: text(record.CompanyName), announcedDate: haltDate, startDate: haltDate, endDate: null,
        detail: text(record.TimeOfSuspendedTrading),
      }
      events.push(event)
      open.set(symbol, event)
    }
    if (resumeDate) {
      const event = open.get(symbol)
      const endDate = haltEndDate(resumeDate, record.TimeOfResumedTrading)!
      if (event) {
        event.endDate = endDate
        open.delete(symbol)
      }
      // Closes the stored open halt by symbol, including one that started in an
      // earlier year and so is not in this current-year list.
      if (!event || endDate < tradeDate) closures.push({ symbol, haltDate: event?.startDate ?? null, resumeDate, endDate })
    }
  }
  const coverageYear = listYear ?? Number(tradeDate.slice(0, 4))
  return {
    source, type: 'halted', market: 'OTC',
    coverageStart: `${coverageYear}-01-01`,
    rows: events.filter((row) => row.endDate === null || row.endDate >= tradeDate),
    closures,
    sourceUrl: 'https://www.tpex.org.tw/openapi/v1/tpex_spendi_history',
  }
}

/** Symbols the snapshot restricts on or after tradeDate (for the legacy KV code lists). */
export function snapshotSymbols(snapshot: OfficialRestrictionSnapshot): string[] {
  return Array.from(new Set(snapshot.rows.map((row) => row.symbol)))
}

// ─── transport ───────────────────────────────────────────────────────────────

export async function fetchOfficialJson(
  url: string,
  source: string,
  options: OfficialFetchOptions = {},
  headers: Record<string, string> = BROWSER_UA,
): Promise<unknown> {
  const fetcher = options.fetcher ?? paperExecutionFetch
  let res: Response
  try {
    res = await fetcher(url, { headers, signal: AbortSignal.timeout(options.timeoutMs ?? EXCHANGE_TIMEOUT_MS) })
  } catch (error) {
    throw new OfficialSourceError(source, `transport:${error instanceof Error ? error.message : String(error)}`.slice(0, 160))
  }
  if (!res.ok) throw new OfficialSourceError(source, `http_${res.status}`)
  if (res.redirected) throw new OfficialSourceError(source, `redirected:${res.url}`.slice(0, 160))
  const raw = (await res.text()).replace(/^﻿/, '').trimStart()
  if (!raw.startsWith('{') && !raw.startsWith('[')) {
    throw new OfficialSourceError(source, `non_json:${raw.slice(0, 40).replace(/\s+/g, ' ')}`)
  }
  try {
    return JSON.parse(raw)
  } catch {
    throw new OfficialSourceError(source, 'invalid_json')
  }
}

export async function fetchTpexDataset(dataset: TpexProxyDataset, source: string, options: OfficialFetchOptions): Promise<unknown> {
  const direct = () => fetchOfficialJson(`https://www.tpex.org.tw/openapi/v1/${dataset}`, source, options)
  if (!options.controllerUrl) return direct()
  const headers: Record<string, string> = {}
  if (options.controllerSecret) headers['X-Controller-Token'] = options.controllerSecret
  try {
    return await fetchOfficialJson(`${options.controllerUrl}/tpex/openapi/${dataset}`, source,
      { ...options, timeoutMs: options.timeoutMs ?? CONTROLLER_PROXY_TIMEOUT_MS }, headers)
  } catch (error) {
    // 404 = a controller older than the proxy route (Worker deployed first). Any other
    // proxy failure is a TPEX failure and stays loud.
    if (!(error instanceof OfficialSourceError) || error.reason !== 'http_404') throw error
    try {
      return await direct()
    } catch (directError) {
      const reason = directError instanceof OfficialSourceError ? directError.reason : String(directError)
      throw new OfficialSourceError(source, `controller_route_missing;direct:${reason}`.slice(0, 160))
    }
  }
}

export function twseDispositionUrl(tradeDate: string): string {
  return `https://www.twse.com.tw/rwd/zh/announcement/punish?response=json&startDate=${compactDate(tradeDate)}&endDate=${compactDate(isoAddDays(tradeDate, TWSE_DISPOSITION_LOOKAHEAD_DAYS))}`
}

export function twseAttentionUrl(tradeDate: string): string {
  return `https://www.twse.com.tw/rwd/zh/announcement/notice?response=json&querytype=1&startDate=${compactDate(isoAddDays(tradeDate, -TWSE_NOTICE_LOOKBACK_DAYS))}&endDate=${compactDate(tradeDate)}`
}

/**
 * TWTAWU filters on the halt date, so the window must reach back to the oldest
 * halt we still hold open or its resumption is never seen.
 */
export function twseHaltWindowStart(tradeDate: string, oldestOpenHalt: string | null = null): string {
  const lookback = isoAddDays(tradeDate, -TWSE_HALT_LOOKBACK_DAYS)
  if (!oldestOpenHalt || oldestOpenHalt >= lookback) return lookback
  // Bounded so the native read allowlist can bound it too (ml-controller
  // native_paper_read_capabilities: TWTAWU 1096 days); a halt open longer stays open.
  const floor = isoAddDays(tradeDate, -TWSE_HALT_MAX_LOOKBACK_DAYS)
  return oldestOpenHalt > floor ? oldestOpenHalt : floor
}

/** TWTAWU rejects an end date after today, so the window ends at tradeDate. */
export function twseHaltUrl(tradeDate: string, windowStart: string = twseHaltWindowStart(tradeDate)): string {
  return `https://www.twse.com.tw/rwd/zh/afterTrading/TWTAWU?response=json&startDate=${compactDate(windowStart)}&endDate=${compactDate(tradeDate)}`
}

export async function fetchTwseDispositionSnapshot(tradeDate: string, options: OfficialFetchOptions = {}) {
  return twseDispositionSnapshot(await fetchOfficialJson(twseDispositionUrl(tradeDate), 'official.twse_punish', options), tradeDate)
}

export async function fetchTwseAttentionSnapshot(tradeDate: string, options: OfficialFetchOptions = {}) {
  return twseAttentionSnapshot(await fetchOfficialJson(twseAttentionUrl(tradeDate), 'official.twse_notice', options), tradeDate)
}

export async function fetchTwseHaltSnapshot(tradeDate: string, options: OfficialFetchOptions = {}, oldestOpenHalt: string | null = null) {
  const windowStart = twseHaltWindowStart(tradeDate, oldestOpenHalt)
  return twseHaltSnapshot(await fetchOfficialJson(twseHaltUrl(tradeDate, windowStart), 'official.twse_halt', options), tradeDate, windowStart)
}

export async function fetchTpexDispositionSnapshot(tradeDate: string, options: OfficialFetchOptions = {}) {
  return tpexDispositionSnapshot(await fetchTpexDataset('tpex_disposal_information', 'official.tpex_punish', options), tradeDate)
}

export async function fetchTpexAttentionSnapshot(tradeDate: string, options: OfficialFetchOptions = {}) {
  return tpexAttentionSnapshot(await fetchTpexDataset('tpex_trading_warning_information', 'official.tpex_notice', options), tradeDate)
}

export async function fetchTpexHaltSnapshot(tradeDate: string, options: OfficialFetchOptions = {}) {
  return tpexHaltSnapshot(await fetchTpexDataset('tpex_spendi_history', 'official.tpex_halt', options), tradeDate)
}
