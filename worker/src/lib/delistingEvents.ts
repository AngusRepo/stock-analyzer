import type { Bindings } from '../types'
import { resolveReportDeliveryChannel } from './reportDeliveryChannel'
import { capturePaperNotification, paperExecutionDate, paperExecutionFetch, paperExecutionNow } from './paperExecutionScope'

/**
 * Delisting announcement classifier, FinLab controller fetcher, trigger gate,
 * and daily-deduped notifications (Card #1014, SPEC §B.1–§B.6).
 *
 * Strictly native-bundle safe: uses only paperExecutionFetch / paperExecutionDate
 * and notify.ts (no unscoped Date.now, new Date, fetch, or crypto.randomUUID).
 */

export const DELISTING_FORCED_EXIT_REASON = 'delisting_forced_exit' as const
export const DELISTING_RESTRICTION_SOURCE = 'finlab.delisting_announcements' as const
export const DELISTING_SOURCE_URL = 'https://www.finlab.tw/delisting_announcements' as const
export const DELISTING_REFRESH_STATUS_KEY = 'market:delisting_announcements:refresh_status' as const
export const DELISTING_NOTIFY_DEDUP_PREFIX = 'market:delisting:notify:v1:' as const
export const DELISTING_SOURCE_ALERT_DEDUP_PREFIX = 'market:delisting:source_alert:v1:' as const
export const DELISTING_NOTIFY_TTL_SECONDS = 7 * 86400
/** Announcement notices are keyed by announcement date, so they must outlive the announcement-to-termination span. */
export const DELISTING_ANNOUNCED_NOTIFY_TTL_SECONDS = 180 * 86400
/** Past-termination manual-intervention alerts are sent at most once per symbol/delisting event across days. */
export const DELISTING_TERMINATED_MANUAL_NOTIFY_TTL_SECONDS = 365 * 86400
export const DELISTING_SOURCE_FAILURE_BACKOFF_MS = 5 * 60_000
export const DELISTING_CONTROLLER_TIMEOUT_MS = 40_000

export type DelistingClassification =
  | 'confirmed_delisting'
  | 'excluded_transfer'
  | 'excluded_rename_or_ticker_change'
  | 'ambiguous_notify_only'

export type DelistingMarket = 'LISTED' | 'OTC' | 'UNKNOWN'

export type DelistingNotificationEventType =
  | 'announced'
  | 'sold'
  | 'unsellable'
  | 'terminated_unsold'
  | 'ambiguous_or_excluded'

export interface RawDelistingAnnouncementInput {
  symbol: unknown
  market?: unknown
  announcement_date?: unknown
  announcementDate?: unknown
  termination_date?: unknown
  terminationDate?: unknown
  subject?: unknown
  source_dataset?: unknown
  sourceDataset?: unknown
  classification?: unknown
  classification_reason?: unknown
}

export interface ClassifiedDelistingAnnouncement {
  symbol: string
  market: DelistingMarket
  announcementDate: string | null
  terminationDate: string | null
  subject: string
  classification: DelistingClassification
  classificationReason: string
  sourceDataset: string
}

export interface ActiveDelistingRecord {
  symbol: string
  announcementDate: string
  terminationDate: string | null
  market: DelistingMarket
  subject: string
  source: string
}

export interface DelistingFetchOptions {
  controllerUrl?: string
  controllerSecret?: string
  sinceDate?: string
  timeoutMs?: number
  fetcher?: (input: RequestInfo | URL, init?: RequestInit) => Promise<Response>
}

export interface DelistingFetchResponse {
  schemaVersion: string
  source: string
  fetchedAt: string | null
  otcTransferCrossCheck: boolean
  announcements: ClassifiedDelistingAnnouncement[]
}

const SYMBOL_RE = /^\d{4,6}(?:[A-Z][A-Z0-9]?)?$/
const ISO_DATE_RE = /^\d{4}-\d{2}-\d{2}$/

const TRANSFER_SUBJECT_RE =
  /(?:上櫃轉上市|上市轉上櫃|興櫃轉上市|興櫃轉上櫃|(?:下櫃|上櫃|興櫃)轉上市|(?:下市|上市|興櫃)轉上櫃|轉上市買賣|轉上櫃買賣|轉上市掛牌|轉上櫃掛牌|申請轉上市|申請轉上櫃|因於臺灣證券交易所(?:創新板|)上市而申請終止|創新板轉(?:列|)一般板|一般板轉(?:列|)創新板)/

const RENAME_OR_TICKER_CHANGE_RE =
  /(?:更名|改名|變更公司名稱|變更簡稱|名稱變更|換代號|變更(?:證券|股票|)代號|代號變更|轉換為[^。；，]*投資控股|投資控股[^。；]*開始在[^。；]*買賣|換發新股票(?:上市|上櫃)買賣)/

const DELISTING_AFFIRMATIVE_RE =
  /(?:終止上市|終止上櫃|終止櫃檯買賣|終止在證券商營業處(?:所買賣|\.\.\.)|終止櫃買|終止(?:其|)(?:上市|上櫃|原上市|)有價證券|下市|下櫃|停止(?:櫃檯|在證券商營業處所)買賣[，,](?:並自|自|\.\.\.)|(?:起|日)終(?:止(?:櫃|在|上|市)?)?\.\.\.)/

// CR r4 (SA 3-stage rule) for subjects containing both delisting wording and a revoke verb:
// 1. No revoke verb (or exact literal Rule-4 phrase below) -> normal delisting check.
// 2. Clear revocation of the delisting itself -> `subject_delisting_revoked` (unblock, no auto-sell).
// 3. Revoke verb present alongside delisting wording, not matching (2) -> `subject_delisting_revoke_ambiguous`
//    (keep buy-block, no auto-sell, daily Discord alert to Wei, never cancel earlier confirmed delisting).
const DELISTING_REVOKE_VERB_RE = /(?:撤銷|撤回|廢止|取消|暫緩|停止執行)/

// Rule 4 explicit literal allowlist (no loose negative lookaheads): phrases where the revoke verb
// clearly targets public issuance / company registration rather than revoking the delisting itself.
const CONFIRMED_DELISTING_WITH_REVOKE_VERB_PHRASES: readonly string[] = [
  '撤銷公開發行並終止上市',
  '撤銷公開發行並終止上櫃',
  '撤銷公開發行並終止櫃檯買賣',
  '撤銷公司登記，終止上市',
  '撤銷公司登記，終止上櫃',
  '終止上市暨公開發行一併撤銷',
  '終止上櫃暨公開發行一併撤銷',
]

// Stage 2: verb directly next to delisting wording (at most prior-notice prefix + company name & code
// + optional share modifier in between), or "終止上市...案/處分/公告" directly followed by the verb.
const DELISTING_REVOKED_RE =
  /(?:撤銷|撤回|廢止|取消|暫緩|停止執行)(?:(?:原|本公司(?:\d{2,4}年\d{1,2}月\d{1,2}日)?)公告之?)?(?:[^，,、；;。暨並且而（(]{1,30}[（(](?:(?:公司|證券|股票)?代號[：:\s]*)?\d{4,6}(?:[A-Z][A-Z0-9]?)?(?:[，,][^）)]{0,20})?[）)])?之?(?:其|該)?(?:普通股|上[市櫃]之?|原上市)?(?:有價證券)?(?:終止其?(?:上市|上櫃|櫃檯買賣|櫃買|在證券商(?:營業處所)?買賣|買賣|有價證券)|下市|下櫃)|(?:終止其?(?:上市|上櫃|櫃檯買賣|櫃買|在證券商(?:營業處所)?買賣|買賣|有價證券)|下市|下櫃)之?(?:申請)?(?:乙案|一案|案|處分|公告|作業|程序)[，,]?(?:業經|已經|已|經|予|予以|應予)?(?:撤銷|撤回|廢止|取消|暫緩|停止執行)(?:確定|公告|案)?(?=$|[\s；;。，,、）)])/

const NON_DELISTING_ONLY_ACTION_RE =
  /(?:變更交易方[法式]|恢復普通交易|恢復交易|處置事由|列為處置)/

const SUBJECT_SYMBOL_RE =
  /(?:(?:公司|證券|股票|)代號[：:\s]*|[（(])(\d{4,6}(?:[A-Z][A-Z0-9]?)?)(?=[）)\s，、；。]|$)/g

// An OTC notice that mentions TWSE listing in words we do not know may be an OTC->TWSE move: never auto-sell it.
const OTC_LISTING_MENTION_RE = /證券交易所|集中交易市場|(?<!終止)上市/

const OTC_TRANSFER_WINDOW_DAYS = 45
export const DELISTING_REVOKED_REASON = 'subject_delisting_revoked' as const
export const DELISTING_REVOKE_AMBIGUOUS_REASON = 'subject_delisting_revoke_ambiguous' as const
/** Rows whose termination is older than this are not fetched or written again (they already expired in D1). */
export const DELISTING_LOOKBACK_DAYS = 180

export function cleanDelistingSymbol(value: unknown): string {
  const s = String(value ?? '').trim().toUpperCase()
  return s.length <= 6 && SYMBOL_RE.test(s) ? s : ''
}

export function normalizeDelistingMarket(value: unknown): DelistingMarket {
  const raw = String(value ?? '').trim().toLowerCase()
  if (raw === 'sii' || raw === 'tse' || raw === 'twse' || raw === 'listed' || raw === '上市') return 'LISTED'
  if (raw === 'otc' || raw === 'tpex' || raw === '上櫃') return 'OTC'
  return 'UNKNOWN'
}

export function normalizeIsoDate(value: unknown): string | null {
  if (value == null) return null
  const text = String(value).trim()
  if (!text || /^(?:nat|nan|none|null)$/i.test(text)) return null
  const candidate = text.slice(0, 10)
  if (!ISO_DATE_RE.test(candidate)) return null
  const parsed = new Date(`${candidate}T00:00:00.000Z`)
  return Number.isFinite(parsed.getTime()) && parsed.toISOString().slice(0, 10) === candidate ? candidate : null
}

function daysBetweenIso(a: string, b: string): number {
  return Math.abs(Math.round((Date.parse(`${a}T00:00:00.000Z`) - Date.parse(`${b}T00:00:00.000Z`)) / 86_400_000))
}

function omnibusSymbolClauseLacksDelisting(symbol: string, subject: string): boolean {
  const codes: string[] = []
  for (const match of subject.matchAll(SUBJECT_SYMBOL_RE)) {
    const code = String(match[1] ?? '').toUpperCase()
    if (code && !codes.includes(code)) codes.push(code)
  }
  if (codes.length < 2 || !codes.includes(symbol)) return false
  const clauses = subject.split(/[、；。]/).map((part) => part.trim()).filter(Boolean)
  if (clauses.length < 2) return false
  const ownClauses = clauses.filter((clause) => clause.includes(symbol))
  if (ownClauses.length === 0) return false
  if (ownClauses.some((clause) => DELISTING_AFFIRMATIVE_RE.test(clause))) return false
  const otherDelisting = clauses.some(
    (clause) => DELISTING_AFFIRMATIVE_RE.test(clause) && codes.some((code) => code !== symbol && clause.includes(code)),
  )
  return otherDelisting && ownClauses.some((clause) => NON_DELISTING_ONLY_ACTION_RE.test(clause))
}

/**
 * Deterministic classifier matching `ml-controller/services/finlab_delisting_source.py`.
 * Never auto-sells OTC<->TWSE transfers, renames, ticker changes, holding-company swaps,
 * or ambiguous omnibus notices.
 */
export function classifyDelistingAnnouncement(
  input: RawDelistingAnnouncementInput,
  otcTransferDates?: ReadonlyMap<string, readonly string[]>,
): ClassifiedDelistingAnnouncement {
  const symbol = cleanDelistingSymbol(input.symbol)
  const market = normalizeDelistingMarket(input.market)
  const announcementDate = normalizeIsoDate(input.announcementDate ?? input.announcement_date)
  const terminationDate = normalizeIsoDate(input.terminationDate ?? input.termination_date)
  const subject = String(input.subject ?? '').replace(/\s+/g, ' ').trim()
  const sourceDataset = String(input.sourceDataset ?? input.source_dataset ?? DELISTING_RESTRICTION_SOURCE).trim() || DELISTING_RESTRICTION_SOURCE

  if (!symbol) {
    return {
      symbol: '',
      market,
      announcementDate,
      terminationDate,
      subject,
      classification: 'ambiguous_notify_only',
      classificationReason: 'invalid_symbol',
      sourceDataset,
    }
  }

  if (!announcementDate || !terminationDate || terminationDate < announcementDate) {
    return {
      symbol,
      market,
      announcementDate,
      terminationDate,
      subject,
      classification: 'ambiguous_notify_only',
      classificationReason: 'invalid_or_missing_dates',
      sourceDataset,
    }
  }

  // Honor upstream transfer cross-check if already flagged by Controller's FinLab OTC registry.
  if (String(input.classification ?? '') === 'excluded_transfer') {
    return {
      symbol,
      market,
      announcementDate,
      terminationDate,
      subject,
      classification: 'excluded_transfer',
      classificationReason: String(input.classification_reason ?? 'otc_to_twse_transfer_registry'),
      sourceDataset,
    }
  }

  const transferDates = otcTransferDates?.get(symbol)
  if (transferDates && transferDates.some((d) => {
    const norm = normalizeIsoDate(d)
    return norm != null && daysBetweenIso(norm, terminationDate) <= OTC_TRANSFER_WINDOW_DAYS
  })) {
    return {
      symbol,
      market,
      announcementDate,
      terminationDate,
      subject,
      classification: 'excluded_transfer',
      classificationReason: 'otc_to_twse_transfer_registry',
      sourceDataset,
    }
  }

  if (!subject) {
    return {
      symbol,
      market,
      announcementDate,
      terminationDate,
      subject,
      classification: 'ambiguous_notify_only',
      classificationReason: 'missing_subject',
      sourceDataset,
    }
  }

  if (TRANSFER_SUBJECT_RE.test(subject)) {
    return {
      symbol,
      market,
      announcementDate,
      terminationDate,
      subject,
      classification: 'excluded_transfer',
      classificationReason: 'subject_market_transfer',
      sourceDataset,
    }
  }

  if (RENAME_OR_TICKER_CHANGE_RE.test(subject)) {
    return {
      symbol,
      market,
      announcementDate,
      terminationDate,
      subject,
      classification: 'excluded_rename_or_ticker_change',
      classificationReason: 'subject_rename_or_ticker_change',
      sourceDataset,
    }
  }

  // Stage 2: explicit revocation of the delisting itself -> unblock & no auto-sell.
  if (DELISTING_REVOKED_RE.test(subject)) {
    return {
      symbol,
      market,
      announcementDate,
      terminationDate,
      subject,
      classification: 'ambiguous_notify_only',
      classificationReason: DELISTING_REVOKED_REASON,
      sourceDataset,
    }
  }

  if (!DELISTING_AFFIRMATIVE_RE.test(subject)) {
    return {
      symbol,
      market,
      announcementDate,
      terminationDate,
      subject,
      classification: 'ambiguous_notify_only',
      classificationReason: 'subject_missing_delisting_phrase',
      sourceDataset,
    }
  }

  if (omnibusSymbolClauseLacksDelisting(symbol, subject)) {
    return {
      symbol,
      market,
      announcementDate,
      terminationDate,
      subject,
      classification: 'ambiguous_notify_only',
      classificationReason: 'omnibus_notice_symbol_clause_not_delisting',
      sourceDataset,
    }
  }

  // Stage 3 (+ Rule 4 literal exception): revoke verb co-occurs with delisting wording without
  // matching Stage 2 or an explicit literal Rule-4 phrase -> keep buy-block, no auto-sell, notify daily.
  let subjectForRevokeCheck = subject
  for (const phrase of CONFIRMED_DELISTING_WITH_REVOKE_VERB_PHRASES) {
    if (subjectForRevokeCheck.includes(phrase)) {
      subjectForRevokeCheck = subjectForRevokeCheck.split(phrase).join('')
    }
  }
  if (DELISTING_REVOKE_VERB_RE.test(subjectForRevokeCheck)) {
    return {
      symbol,
      market,
      announcementDate,
      terminationDate,
      subject,
      classification: 'ambiguous_notify_only',
      classificationReason: DELISTING_REVOKE_AMBIGUOUS_REASON,
      sourceDataset,
    }
  }

  // The controller may have downgraded the row for a reason only it can see; never upgrade it back.
  const upstream = String(input.classification ?? '')
  const upstreamReason = String(input.classification_reason ?? (input as { classificationReason?: unknown }).classificationReason ?? '')
  const downgrade = (classification: DelistingClassification, classificationReason: string): ClassifiedDelistingAnnouncement => ({
    symbol, market, announcementDate, terminationDate, subject, classification, classificationReason, sourceDataset,
  })
  if (upstream === 'ambiguous_notify_only' || upstream === 'excluded_rename_or_ticker_change') {
    return downgrade(upstream, upstreamReason || 'controller_not_confirmed')
  }
  if (market !== 'LISTED' && OTC_LISTING_MENTION_RE.test(subject)) {
    return downgrade('ambiguous_notify_only', 'otc_subject_mentions_listing')
  }

  return {
    symbol,
    market,
    announcementDate,
    terminationDate,
    subject,
    classification: 'confirmed_delisting',
    classificationReason: 'confirmed_delisting_subject',
    sourceDataset,
  }
}

/**
 * SA #3 + CR r4: Undecided OTC announcements (e.g., transfer registry unavailable or ambiguous listing wording)
 * and Stage-3 ambiguous delisting+revoke notices (both LISTED and OTC) temporarily buy-block without
 * triggering auto-sell, and auto-lift once resolved as transfer/rename/revocation.
 */
export function isTemporaryDelistingBuyBlockCandidate(
  row: Pick<ClassifiedDelistingAnnouncement, 'classification' | 'classificationReason' | 'market' | 'announcementDate'>,
): boolean {
  if (row.classification !== 'ambiguous_notify_only' || row.announcementDate == null) return false
  if (row.classificationReason === DELISTING_REVOKE_AMBIGUOUS_REASON) return true
  return (
    row.market !== 'LISTED'
    && row.classificationReason !== 'invalid_symbol'
    && row.classificationReason !== 'invalid_or_missing_dates'
    && row.classificationReason !== 'omnibus_notice_symbol_clause_not_delisting'
    && row.classificationReason !== DELISTING_REVOKED_REASON
  )
}

/**
 * The source can hold several rows for one notice (same symbol and announcement date) but D1 keeps one, so pick it
 * here instead of letting the last write win: not-a-delisting > undecided > confirmed > unrelated, then the later date.
 */
export function resolveDelistingNoticeDuplicates(
  rows: readonly ClassifiedDelistingAnnouncement[],
): ClassifiedDelistingAnnouncement[] {
  const rank = (row: ClassifiedDelistingAnnouncement): number => {
    if (row.classification === 'excluded_transfer' || row.classification === 'excluded_rename_or_ticker_change') return 3
    if (row.classificationReason === DELISTING_REVOKED_REASON) return 3
    if (isTemporaryDelistingBuyBlockCandidate(row)) return 2
    return row.classification === 'confirmed_delisting' ? 1 : 0
  }
  const picked = new Map<string, ClassifiedDelistingAnnouncement>()
  for (const row of rows) {
    const key = `${row.symbol}:${row.announcementDate ?? ''}`
    const prior = picked.get(key)
    const order = prior ? rank(row) - rank(prior) : 1
    if (order > 0 || (order === 0 && (row.terminationDate ?? '') > (prior!.terminationDate ?? ''))) picked.set(key, row)
  }
  return [...picked.values()]
}

/**
 * SA #2: Returns true once `tradeDate` is strictly past the delisting termination date.
 */
export function isPastDelistingTerminationDate(
  record: Pick<ActiveDelistingRecord, 'terminationDate'> | null | undefined,
  tradeDate: string,
): boolean {
  if (!record?.terminationDate) return false
  const term = normalizeIsoDate(record.terminationDate)
  const day = normalizeIsoDate(tradeDate)
  if (!term || !day) return false
  return day > term
}

/**
 * SPEC §B.4 + SA #2: Auto-sell on the first sellable trading day strictly AFTER announcementDate,
 * retrying through terminationDate and stopping once `tradeDate > terminationDate`.
 */
export function shouldTriggerDelistingAutoSell(
  record: Pick<ActiveDelistingRecord, 'announcementDate'> & Partial<Pick<ActiveDelistingRecord, 'terminationDate'>> | null | undefined,
  tradeDate: string,
): boolean {
  if (!record?.announcementDate) return false
  const ann = normalizeIsoDate(record.announcementDate)
  const day = normalizeIsoDate(tradeDate)
  if (!ann || !day) return false
  if (day <= ann) return false
  const term = normalizeIsoDate(record.terminationDate)
  if (term && day > term) return false
  return true
}

export function isDelistingForcedExitReason(reason: unknown): boolean {
  return String(reason ?? '').trim().includes(DELISTING_FORCED_EXIT_REASON)
}

/**
 * Next TW trading day strictly after `afterDate` (skips weekends and KV `holiday:YYYY-MM-DD`).
 * Never throws: if KV read fails, falls back to the next weekday.
 */
export async function nextTwTradingDay(
  kv: Pick<KVNamespace, 'get'> | null | undefined,
  afterDate: string,
): Promise<string | null> {
  const base = normalizeIsoDate(afterDate)
  if (!base) return null
  const startMs = Date.parse(`${base}T00:00:00Z`)
  if (!Number.isFinite(startMs)) return null
  let firstWeekday: string | null = null
  for (let i = 1; i <= 30; i++) {
    const d = new Date(startMs + i * 86_400_000)
    const dow = d.getUTCDay()
    if (dow === 0 || dow === 6) continue
    const candidate = d.toISOString().slice(0, 10)
    if (!firstWeekday) firstWeekday = candidate
    const isHoliday = kv ? await kv.get(`holiday:${candidate}`).catch(() => null) : null
    if (!isHoliday) return candidate
  }
  return firstWeekday
}

/**
 * SA #3 (12/28): Compute the planned auto-sell trading date for a confirmed delisting notice so
 * the prior-evening alert gives Wei the exact announcement subject and planned sell date to
 * disable via kill-switch if needed (e.g. TWSE->OTC transfer).
 */
export async function resolvePlannedDelistingSellDate(
  kv: Pick<KVNamespace, 'get'> | null | undefined,
  input: {
    announcementDate: string
    terminationDate?: string | null
    currentTradeDate?: string | null
    nowMs?: number
  },
): Promise<string | null> {
  const ann = normalizeIsoDate(input.announcementDate)
  if (!ann) return null
  const term = normalizeIsoDate(input.terminationDate)
  const cur = normalizeIsoDate(input.currentTradeDate)
  let planned: string | null
  if (!cur || cur <= ann) {
    planned = await nextTwTradingDay(kv, ann)
  } else {
    // Compare date and time together: a chain that finishes after midnight still runs with the prior trade date.
    const twNow = new Date((input.nowMs ?? paperExecutionNow()) + 8 * 3600_000).toISOString().slice(0, 16)
    const isAfterClose = twNow >= `${cur}T13:30`
    if (isAfterClose) {
      planned = await nextTwTradingDay(kv, cur)
    } else {
      const curDow = new Date(`${cur}T00:00:00Z`).getUTCDay()
      const curHoliday = kv ? await kv.get(`holiday:${cur}`).catch(() => null) : null
      planned = curDow !== 0 && curDow !== 6 && !curHoliday ? cur : await nextTwTradingDay(kv, cur)
    }
  }
  if (planned && term && planned > term) return null
  return planned
}

/**
 * SA #3 + G5 + SA #2: Shared formatter for confirmed delisting announcement alerts.
 * Always includes the announcement subject and planned sell date, and never promises auto-sell
 * when the toggle is explicitly disabled or malformed.
 */
export function formatDelistingAnnouncedMessage(input: {
  symbol: string
  name: string
  announcementDate: string
  terminationDate: string | null
  subject: string
  plannedSellDate: string | null
  autoSellEnabled: boolean
  configMalformed?: boolean
}): string {
  const subjectText = input.subject.trim() ? input.subject.trim().slice(0, 140) : '（無主旨）'
  const plannedText = !input.plannedSellDate
    ? '無（已逾終止日）'
    : input.autoSellEnabled && !input.configMalformed
      ? input.plannedSellDate
      : `暫停（開關打開時為 ${input.plannedSellDate}）`
  let plan: string
  if (input.configMalformed) {
    plan = '已擋買（自動賣開關格式異常，暫不自動賣出，請人工確認並修正設定）'
  } else if (!input.autoSellEnabled) {
    plan = '已擋買（自動賣開關已關閉，暫不自動賣出，請人工確認）'
  } else if (input.plannedSellDate) {
    plan = `已擋買，預計賣出日 ${input.plannedSellDate} 開盤全數自動賣出（若屬轉板等誤判請於開盤前以開關關閉）`
  } else {
    plan = '已擋買（已逾終止日，無法自動賣出，請人工處理）'
  }
  return `🚨 [持股下市公告] ${input.name}(${input.symbol}) 已公告下市（公告日 ${input.announcementDate}，終止日 ${input.terminationDate ?? '未知'}，預計賣出日 ${plannedText}），${plan}。主旨：${subjectText}`
}

/**
 * Fetch FinLab delisting announcements through ml-controller's authenticated
 * `/finlab/delisting-announcements` endpoint. Throws on HTTP/transport/schema failure
 * so callers NEVER treat an outage as "no delistings".
 */
export async function fetchFinLabDelistingAnnouncements(
  options: DelistingFetchOptions,
): Promise<DelistingFetchResponse> {
  const baseUrl = String(options.controllerUrl ?? '').replace(/\/+$/, '')
  if (!baseUrl) throw new Error('delisting_controller_url_missing')
  const query = options.sinceDate ? `?since_date=${encodeURIComponent(options.sinceDate)}` : ''
  const url = `${baseUrl}/finlab/delisting-announcements${query}`
  const headers: Record<string, string> = { Accept: 'application/json' }
  if (options.controllerSecret) headers['X-Controller-Token'] = options.controllerSecret
  const fetcher = options.fetcher ?? paperExecutionFetch
  const res = await fetcher(url, {
    method: 'GET',
    headers,
    signal: AbortSignal.timeout(options.timeoutMs ?? DELISTING_CONTROLLER_TIMEOUT_MS),
  })
  if (!res.ok) {
    const bodyPreview = await res.text().catch(() => '')
    throw new Error(`delisting_source_http_${res.status}:${bodyPreview.slice(0, 160)}`)
  }
  const rawText = await res.text()
  let body: any
  try {
    body = JSON.parse(rawText)
  } catch {
    throw new Error('delisting_source_invalid_json')
  }
  if (!body || typeof body !== 'object' || !Array.isArray(body.announcements)) {
    throw new Error('delisting_source_invalid_schema')
  }
  // The look-back window always holds some termination (stocks, ETFs): none at all is a broken source (SPEC §B.6).
  if (body.announcements.length === 0) throw new Error('delisting_source_empty')
  const announcements = (body.announcements as RawDelistingAnnouncementInput[])
    .map((row) => classifyDelistingAnnouncement(row))
    .filter((row) => Boolean(row.symbol))
  return {
    schemaVersion: String(body.schema_version ?? 'finlab-delisting-announcements-v1'),
    source: String(body.source ?? DELISTING_RESTRICTION_SOURCE),
    fetchedAt: typeof body.fetched_at === 'string' ? body.fetched_at : null,
    otcTransferCrossCheck: body.otc_transfer_cross_check === true,
    announcements,
  }
}

export function delistingNotifyDedupKey(
  symbol: string,
  eventType: DelistingNotificationEventType,
  twDate: string,
): string {
  return `${DELISTING_NOTIFY_DEDUP_PREFIX}${symbol}:${eventType}:${twDate}`
}

async function deliverDelistingOperatorMessage(
  env: {
    LINE_CHANNEL_ACCESS_TOKEN?: string
    LINE_USER_ID?: string
    DISCORD_WEBHOOK_URL?: string
  },
  message: string,
): Promise<'line' | 'discord' | 'not_sent:no_channel_configured' | 'failed'> {
  const channel = resolveReportDeliveryChannel(env)
  if (channel === 'line') {
    if (capturePaperNotification('line', message)) return 'line'
    if (!env.LINE_CHANNEL_ACCESS_TOKEN || !env.LINE_USER_ID) return 'not_sent:no_channel_configured'
    try {
      const res = await paperExecutionFetch('https://api.line.me/v2/bot/message/push', {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          Authorization: `Bearer ${env.LINE_CHANNEL_ACCESS_TOKEN}`,
        },
        body: JSON.stringify({ to: env.LINE_USER_ID, messages: [{ type: 'text', text: message.slice(0, 4500) }] }),
      })
      return res.ok ? 'line' : 'failed'
    } catch {
      return 'failed'
    }
  }
  if (channel === 'discord') {
    if (capturePaperNotification('discord', message)) return 'discord'
    if (!env.DISCORD_WEBHOOK_URL) return 'not_sent:no_channel_configured'
    try {
      const res = await paperExecutionFetch(env.DISCORD_WEBHOOK_URL, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ content: message.slice(0, 1900) }),
      })
      return res.ok ? 'discord' : 'failed'
    } catch {
      return 'failed'
    }
  }
  return 'not_sent:no_channel_configured'
}

/**
 * SPEC §B.5: Notify once per (symbol, event_type, twDate). Never throws so notification
 * outages cannot interrupt forced selling.
 */
export async function notifyDelistingEventOnce(
  env: Pick<Bindings, 'DB' | 'KV'> & Partial<Bindings>,
  input: {
    symbol: string
    name?: string | null
    eventType: DelistingNotificationEventType
    tradeDate: string
    message: string
    level?: 'info' | 'warn' | 'error'
    ttlSeconds?: number
    meta?: Record<string, unknown>
  },
): Promise<{ sent: boolean; deduped: boolean; channel?: string }> {
  const key = delistingNotifyDedupKey(input.symbol, input.eventType, input.tradeDate)
  try {
    const existing = await env.KV.get(key)
    if (existing != null) return { sent: false, deduped: true }
    // Deliver first: a failed delivery must stay retryable, not be marked as already sent.
    const channel = await deliverDelistingOperatorMessage(env, input.message)
    if (channel === 'failed') return { sent: false, deduped: false, channel }
    await env.KV.put(
      key,
      JSON.stringify({
        symbol: input.symbol,
        event_type: input.eventType,
        trade_date: input.tradeDate,
        sent_at: paperExecutionDate().toISOString(),
        ...(input.meta ?? {}),
      }),
      { expirationTtl: input.ttlSeconds ?? DELISTING_NOTIFY_TTL_SECONDS },
    )
    return { sent: true, deduped: false, channel }
  } catch (error) {
    console.warn(`[Delisting] notifyDelistingEventOnce(${input.symbol}, ${input.eventType}) failed:`, error)
    return { sent: false, deduped: false }
  }
}

/**
 * SPEC §B.6 & SA #2 (12/28): Alert once per tradeDate (dedup-after-send) when the delisting
 * announcement source fails, canonical restrictions read fails, or `delistingAutoSell` toggle
 * format is malformed. Never throws and never halts trading.
 */
export async function notifyDelistingSourceFailureOnce(
  env: Pick<Bindings, 'DB' | 'KV'> & Partial<Bindings>,
  tradeDate: string,
  errorMessage: string,
  kind: 'source' | 'restriction_read' | 'config_malformed' = 'source',
): Promise<{ sent: boolean; deduped: boolean }> {
  const key = `${DELISTING_SOURCE_ALERT_DEDUP_PREFIX}${kind === 'source' ? '' : `${kind}:`}${tradeDate}`
  const text = kind === 'source'
    ? `⚠️ [下市公告來源異常] ${tradeDate} 抓取 FinLab 下市公告失敗（已保留既有下市名單，不中斷正常交易）：${errorMessage.slice(0, 240)}`
    : kind === 'config_malformed'
      ? `⚠️ [下市自動賣開關格式異常] ${tradeDate} trading:config.delistingAutoSell 格式錯誤（${errorMessage.slice(0, 240)}），今日已暫停下市自動賣出（擋買照舊），請人工確認並修正設定為布林值。`
      : `⚠️ [下市名單讀取異常] ${tradeDate} 讀不到已公告下市的名單，這一輪無法自動賣出下市持股，下一輪再試（其他買賣照常）：${errorMessage.slice(0, 240)}`
  try {
    const existing = await env.KV.get(key)
    if (existing != null) return { sent: false, deduped: true }
    if (await deliverDelistingOperatorMessage(env, text) === 'failed') return { sent: false, deduped: false }
    await env.KV.put(
      key,
      JSON.stringify({ trade_date: tradeDate, kind, error: errorMessage.slice(0, 240), alerted_at: paperExecutionDate().toISOString() }),
      { expirationTtl: DELISTING_NOTIFY_TTL_SECONDS },
    )
    return { sent: true, deduped: false }
  } catch (error) {
    console.warn('[Delisting] notifyDelistingSourceFailureOnce failed:', error)
    return { sent: false, deduped: false }
  }
}

/** SA #2 (12/28): Same-day dedup-after-send alert when `trading:config.delistingAutoSell` is malformed. */
export async function notifyDelistingConfigMalformedOnce(
  env: Pick<Bindings, 'DB' | 'KV'> & Partial<Bindings>,
  tradeDate: string,
  reason: string,
): Promise<{ sent: boolean; deduped: boolean }> {
  return notifyDelistingSourceFailureOnce(env, tradeDate, reason, 'config_malformed')
}
