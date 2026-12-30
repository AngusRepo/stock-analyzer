import { paperAccountId, paperExecutionDate, paperExecutionNow, scopedPaperAccountId } from './paperExecutionScope'
import {
  classifyDelistingAnnouncement,
  DELISTING_ANNOUNCED_NOTIFY_TTL_SECONDS,
  DELISTING_LOOKBACK_DAYS,
  DELISTING_NOTIFY_TTL_SECONDS,
  DELISTING_REFRESH_STATUS_KEY,
  DELISTING_RESTRICTION_SOURCE,
  DELISTING_REVOKE_AMBIGUOUS_REASON,
  DELISTING_SOURCE_FAILURE_BACKOFF_MS,
  DELISTING_SOURCE_URL,
  fetchFinLabDelistingAnnouncements,
  formatDelistingAnnouncedMessage,
  isTemporaryDelistingBuyBlockCandidate,
  normalizeDelistingMarket,
  normalizeIsoDate,
  notifyDelistingConfigMalformedOnce,
  notifyDelistingEventOnce,
  notifyDelistingSourceFailureOnce,
  resolveDelistingNoticeDuplicates,
  resolvePlannedDelistingSellDate,
  type ActiveDelistingRecord,
  type ClassifiedDelistingAnnouncement,
  type DelistingFetchOptions,
} from './delistingEvents'
import { databaseForDataDomain } from './dataDomainRegistry'
import { paperDomainDatabase } from './paperDomainDatabase'
import { twToday } from './dateUtils'
import { recordPaperExecutionEvent } from './paperExecutionEvents'
import { listRecentTradingDays } from './l4UnfillableFeedback'
import {
  readDelistingAutoSellConfig,
  resolveDispositionPrecursorConfig,
  type ResolvedDispositionPrecursorConfig,
  type TradingConfig,
} from './tradingConfig'
import type { Bindings } from '../types'
import {
  fetchTpexAttentionSnapshot,
  fetchTpexDispositionSnapshot,
  fetchTpexHaltSnapshot,
  fetchTwseAttentionSnapshot,
  fetchTwseDispositionSnapshot,
  fetchTwseHaltSnapshot,
  isoAddDays,
  parseAttentionClauseNumbers,
  parseAttentionClauses,
  snapshotSymbols,
  type OfficialRestrictionAnnouncement,
  type OfficialRestrictionSnapshot,
  type OfficialRestrictionSource,
} from './officialRestrictionSources'

export { parseAttentionClauseNumbers, parseAttentionClauses }

export type TradingRestrictionSource =
  | 'finlab.trading_attention'
  | 'finlab.delisting_announcements'
  | 'official.twse_notice'
  | 'official.twse_punish'
  | 'official.tpex_notice'
  | 'official.tpex_punish'
  | 'official.twse_halt'
  | 'official.tpex_halt'
  | 'stock_trading_restrictions'
  | 'kv_fallback'

export const OFFICIAL_RESTRICTION_SOURCES: readonly OfficialRestrictionSource[] = Object.freeze([
  'official.twse_punish',
  'official.twse_notice',
  'official.tpex_punish',
  'official.tpex_notice',
  'official.twse_halt',
  'official.tpex_halt',
])

/** board#912 T2: the 4 official sources refreshed before L0 screener reads restriction lists. */
export const L0_PRE_REFRESH_SOURCES: readonly OfficialRestrictionSource[] = Object.freeze([
  'official.twse_punish',
  'official.twse_notice',
  'official.tpex_punish',
  'official.tpex_notice',
])

export const OFFICIAL_HALT_SOURCES: readonly OfficialRestrictionSource[] = Object.freeze([
  'official.twse_halt',
  'official.tpex_halt',
])

export const PREMARKET_OFFICIAL_RESTRICTION_SOURCES: readonly OfficialRestrictionSource[] = Object.freeze([
  'official.tpex_punish',
  'official.twse_halt',
  'official.tpex_halt',
])

export interface TradingRestrictionSet {
  symbols: Set<string>
  sourceCounts: Record<string, number>
  freshness: {
    canonicalLatestSourceDate: string | null
    canonicalLatestSourceDateBySource?: Record<string, string>
    officialCheckedAt: string | null
  }
  evidenceStatus: TradingRestrictionEvidenceStatus
}

export type TradingRestrictionEvidenceMode = 'live_current' | 'historical_replay'
export type TradingRestrictionEvidenceAuthority = 'LIVE_CURRENT' | 'UNKNOWN_LEGACY'
export type TradingRestrictionEvidenceCompleteness = 'COMPLETE' | 'DEGRADED_KV_FALLBACK' | 'DATA_BLOCKED'

export interface TradingRestrictionEvidenceStatus {
  evidenceMode: TradingRestrictionEvidenceMode
  authority: TradingRestrictionEvidenceAuthority
  completeness: TradingRestrictionEvidenceCompleteness
  promotionEligible: boolean
  reason: string | null
}

export interface TradingRestrictionLoadOptions {
  refreshOfficialIfStale?: boolean
  refreshTtlMs?: number
  evidenceMode?: TradingRestrictionEvidenceMode
}

export interface TradingRestrictionBuckets {
  hardBlockedSymbols: Set<string>
  riskEvidenceSymbols: Set<string>
  sourceCounts: Record<string, number>
  hardSourceCounts: Record<string, number>
  freshness: TradingRestrictionSet['freshness']
  evidenceStatus: TradingRestrictionEvidenceStatus
}

interface RestrictionQueryResult<T> {
  value: T
  querySucceeded: boolean
}

interface CurrentKvRestrictions {
  punished: string[]
  attention: string[]
  tpexPunished: string[]
  tpexAttention: string[]
  checkedAt: string | null
}

const FINLAB_TRADING_RESTRICTION_RETENTION_DAYS = 31
const HARD_RESTRICTION_TYPES = new Set([
  'delisting',
  'suspended',
  'halted',
  'untradable',
  'data_untrusted',
  'execution_block',
])

function isHardRestrictionType(type: unknown, source: unknown): boolean {
  const normalizedType = String(type ?? '').trim().toLowerCase()
  const normalizedSource = String(source ?? '').trim().toLowerCase()
  if (HARD_RESTRICTION_TYPES.has(normalizedType)) return true
  if (normalizedType === 'attention' || normalizedSource.includes('attention') || normalizedSource.includes('notice')) return false
  if (normalizedType === 'disposition' || normalizedSource.includes('punish') || normalizedSource.includes('disposition')) return true
  return false
}

function addSourceCount(counts: Record<string, number>, source: string, amount = 1): void {
  counts[source] = (counts[source] ?? 0) + amount
}

function isoDateDaysAgo(tradeDate: string, days: number): string {
  const base = new Date(`${tradeDate}T00:00:00.000Z`)
  const validBase = Number.isFinite(base.getTime()) ? base : paperExecutionDate()
  validBase.setUTCDate(validBase.getUTCDate() - days)
  return validBase.toISOString().slice(0, 10)
}

export function finlabTradingRestrictionCutoff(tradeDate: string): string {
  return isoDateDaysAgo(tradeDate, FINLAB_TRADING_RESTRICTION_RETENTION_DAYS)
}

// `active` is INTEGER NOT NULL DEFAULT 1, so `active = 1` is equivalent to a COALESCE fallback.
// Recursive skip-scan isolates always-active FinLab rows to a source_date range seek.
// Relies on idx_canonical_trading_restrictions_source_active (market migration 0017).
export const LIVE_CANONICAL_RESTRICTION_ROWS_CTE = `
  WITH RECURSIVE restriction_sources(source) AS (
    SELECT MIN(source) FROM canonical_trading_restrictions
    UNION ALL
    SELECT (SELECT MIN(c.source) FROM canonical_trading_restrictions c WHERE c.source > restriction_sources.source)
      FROM restriction_sources
     WHERE restriction_sources.source IS NOT NULL
  ),
  live_rows AS (
    SELECT r.symbol, r.restriction_type, r.source, r.source_date
      FROM restriction_sources s
      CROSS JOIN canonical_trading_restrictions r ON r.source = s.source
     WHERE s.source != 'finlab.trading_attention'
       AND r.active = 1
       AND (r.start_date IS NULL OR r.start_date <= ?1)
       AND (r.end_date IS NULL OR r.end_date >= ?1)
    UNION ALL
    SELECT symbol, restriction_type, source, source_date
      FROM canonical_trading_restrictions
     WHERE source = 'finlab.trading_attention'
       AND active = 1
       AND source_date >= ?2
       AND (start_date IS NULL OR start_date <= ?1)
       AND (end_date IS NULL OR end_date >= ?1)
  )
`.trim()

export const LIVE_CANONICAL_RESTRICTION_SET_SQL = `${LIVE_CANONICAL_RESTRICTION_ROWS_CTE}
SELECT symbol, source, MAX(source_date) AS latest_source_date
  FROM live_rows
 GROUP BY symbol, source`

export const LIVE_CANONICAL_RESTRICTION_DETAIL_SQL = `${LIVE_CANONICAL_RESTRICTION_ROWS_CTE}
SELECT symbol, restriction_type, source
  FROM live_rows`

function cleanSymbol(value: unknown): string {
  const m = String(value ?? '').trim().match(/^(\d{4,6}(?:[A-Z][A-Z0-9]?)?)(?:[ \t]+[^\d].*)?$/)
  return m && m[1].length <= 6 ? m[1] : ''
}

/**
 * Disposition lists are written as {symbol, end_date}; an entry whose official
 * period ended before tradeDate no longer blocks (an evening write for D must
 * not block D+1). Plain-string entries carry no period and always count.
 */
async function readSymbolList(kv: KVNamespace, key: string, tradeDate: string): Promise<string[]> {
  try {
    const value = await kv.get(key, 'json') as unknown
    return Array.isArray(value)
      ? value
        .filter((item) => {
          const end = typeof item === 'object' && item ? (item as any).end_date : null
          return !(typeof end === 'string' && end < tradeDate)
        })
        .map((item) => cleanSymbol(typeof item === 'string' ? item : (item as any)?.symbol ?? (item as any)?.code)).filter(Boolean)
      : []
  } catch {
    return []
  }
}

async function loadCanonicalRestrictions(
  db: D1Database,
  tradeDate: string,
  evidenceMode: TradingRestrictionEvidenceMode,
): Promise<RestrictionQueryResult<{
  symbols: string[]
  sourceCounts: Record<string, number>
  latestSourceDate: string | null
  latestSourceDateBySource: Record<string, string>
}>> {
  try {
    const finlabCutoff = finlabTradingRestrictionCutoff(tradeDate)
    const { results } = evidenceMode === 'live_current'
      ? await db.prepare(LIVE_CANONICAL_RESTRICTION_SET_SQL)
          .bind(tradeDate, finlabCutoff)
          .all<{ symbol: string | null; source: string | null; latest_source_date: string | null }>()
      : await db.prepare(`
      SELECT symbol, source, MAX(source_date) AS latest_source_date
        FROM canonical_trading_restrictions
       WHERE 1 = 1
         AND (start_date IS NULL OR start_date <= ?)
         AND (end_date IS NULL OR end_date >= ?)
         AND (source != 'finlab.trading_attention' OR source_date >= ?)
         AND date(source_date) <= date(?)
       GROUP BY symbol, source
    `).bind(tradeDate, tradeDate, finlabCutoff, tradeDate).all<{ symbol: string | null; source: string | null; latest_source_date: string | null }>()
    const counts: Record<string, number> = {}
    let latest: string | null = null
    const latestBySource: Record<string, string> = {}
    const symbols: string[] = []
    for (const row of results ?? []) {
      const symbol = cleanSymbol(row.symbol)
      if (!symbol) continue
      symbols.push(symbol)
      const src = row.source || 'canonical_trading_restrictions'
      addSourceCount(counts, src)
      if (row.latest_source_date) {
        if (!latest || row.latest_source_date > latest) latest = row.latest_source_date
        if (!latestBySource[src] || row.latest_source_date > latestBySource[src]) {
          latestBySource[src] = row.latest_source_date
        }
      }
    }
    return { value: { symbols, sourceCounts: counts, latestSourceDate: latest, latestSourceDateBySource: latestBySource }, querySucceeded: true }
  } catch {
    return { value: { symbols: [], sourceCounts: {}, latestSourceDate: null, latestSourceDateBySource: {} }, querySucceeded: false }
  }
}

async function loadGovernanceRestrictions(
  db: D1Database,
  tradeDate: string,
  evidenceMode: TradingRestrictionEvidenceMode,
): Promise<RestrictionQueryResult<string[]>> {
  try {
    const activeClause = evidenceMode === 'live_current' ? 'AND active = 1' : ''
    const { results } = await db.prepare(`
      SELECT symbol
        FROM stock_trading_restrictions
       WHERE 1 = 1
         ${activeClause}
         AND (start_date IS NULL OR start_date <= ?)
         AND (end_date IS NULL OR end_date >= ?)
    `).bind(tradeDate, tradeDate).all<{ symbol: string | null }>()
    return {
      value: (results ?? []).map((row) => cleanSymbol(row.symbol)).filter(Boolean),
      querySucceeded: true,
    }
  } catch {
    return { value: [], querySucceeded: false }
  }
}

async function loadCurrentKvRestrictions(kv: KVNamespace, tradeDate: string): Promise<CurrentKvRestrictions> {
  const [punished, attention, tpexPunished, tpexAttention, checkedAt] = await Promise.all([
    readSymbolList(kv, 'market:punished_stocks', tradeDate),
    readSymbolList(kv, 'market:attention_stocks', tradeDate),
    readSymbolList(kv, 'market:tpex_punished_stocks', tradeDate),
    readSymbolList(kv, 'market:tpex_attention_stocks', tradeDate),
    kv.get('market:trading_restrictions:checked_at').catch(() => null),
  ])
  return { punished, attention, tpexPunished, tpexAttention, checkedAt }
}

function restrictionEvidenceStatus(
  evidenceMode: TradingRestrictionEvidenceMode,
  d1Complete: boolean,
): TradingRestrictionEvidenceStatus {
  if (evidenceMode === 'historical_replay') {
    return {
      evidenceMode,
      authority: 'UNKNOWN_LEGACY',
      completeness: 'DATA_BLOCKED',
      promotionEligible: false,
      reason: 'historical_restriction_rows_lack_verified_available_at_or_append_only_revision_lineage',
    }
  }
  if (!d1Complete) {
    return {
      evidenceMode,
      authority: 'LIVE_CURRENT',
      completeness: 'DEGRADED_KV_FALLBACK',
      promotionEligible: false,
      reason: 'live_restriction_d1_incomplete_using_current_kv_safety_fallback',
    }
  }
  return {
    evidenceMode,
    authority: 'LIVE_CURRENT',
    completeness: 'COMPLETE',
    promotionEligible: true,
    reason: null,
  }
}

export function assertTradingRestrictionPromotionAuthority(
  tradeDate: string,
  status: TradingRestrictionEvidenceStatus,
): void {
  if (status.evidenceMode !== 'historical_replay' || status.promotionEligible) return
  throw new Error(
    `trading_restriction_pit_authority_blocked:run_date=${tradeDate}:authority=${status.authority}:completeness=${status.completeness}:reason=${status.reason ?? 'unknown'}`,
  )
}

export interface OfficialAttentionAnnouncement {
  date: string
  clauses: number[]
  first_seen_at: string
}

/**
 * board#912 F1 indexed SQL for reading existing same-day attention rows prior to upsert (0 SCAN).
 * Seeks `idx_canonical_trading_restrictions_source_active(source, active, source_date)`
 * (and `idx_canonical_trading_restrictions_active(active, source_date, ...)` on pre-0017 schemas).
 */
export const EXISTING_ATTENTION_SNAPSHOT_SQL = `
  SELECT symbol, title, lineage_json, created_at
    FROM canonical_trading_restrictions
   WHERE source = ?
     AND active IN (0, 1)
     AND source_date = ?
`.trim()

function normalizeTimestampIso(raw: string | null | undefined, fallbackIso: string): string {
  if (typeof raw !== 'string') return fallbackIso
  const trimmed = raw.trim()
  if (!trimmed) return fallbackIso
  if (/^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}$/.test(trimmed)) {
    return `${trimmed.replace(' ', 'T')}.000Z`
  }
  return trimmed
}

function pickEarlierTimestamp(a: string, b: string): string {
  if (!a) return b
  if (!b) return a
  const ma = Date.parse(a)
  const mb = Date.parse(b)
  if (Number.isFinite(ma) && Number.isFinite(mb)) {
    return ma <= mb ? a : b
  }
  return a <= b ? a : b
}

/**
 * board#912 F1: Extract normalized `{ date, clauses, first_seen_at }` announcements from a stored row.
 * - Uses `lineage_json.announcements` directly when present (pre-truncation clauses, no title re-parse).
 * - Falls back to legacy `lineage_json.announced_date` + parsed `title` when `announcements` is absent.
 * - Rows missing both `announcements` and a valid `announced_date` return `[]` (do not count).
 */
export function extractRowAnnouncements(
  lineageJson: string | null | undefined,
  title: string | null | undefined,
  fallbackFirstSeenAt = '',
): OfficialAttentionAnnouncement[] {
  if (typeof lineageJson !== 'string' || !lineageJson) return []
  let parsed: Record<string, unknown> | null = null
  try {
    const raw = JSON.parse(lineageJson) as unknown
    if (raw && typeof raw === 'object' && !Array.isArray(raw)) {
      parsed = raw as Record<string, unknown>
    }
  } catch {
    return []
  }
  if (!parsed) return []
  if (Array.isArray(parsed.announcements)) {
    const byDate = new Map<string, OfficialAttentionAnnouncement>()
    for (const item of parsed.announcements) {
      if (!item || typeof item !== 'object') continue
      const rec = item as { date?: unknown; clauses?: unknown; first_seen_at?: unknown }
      const date = typeof rec.date === 'string' ? rec.date.trim() : ''
      if (!ISO_DATE_RE.test(date)) continue
      const clauses = Array.isArray(rec.clauses)
        ? [...new Set(rec.clauses.map(Number).filter((n) => Number.isSafeInteger(n) && n > 0))].sort((a, b) => a - b)
        : []
      const firstSeen = normalizeTimestampIso(
        typeof rec.first_seen_at === 'string' ? rec.first_seen_at : null,
        fallbackFirstSeenAt,
      )
      const prev = byDate.get(date)
      if (!prev) {
        byDate.set(date, { date, clauses, first_seen_at: firstSeen })
      } else {
        byDate.set(date, {
          date,
          clauses: [...new Set([...prev.clauses, ...clauses])].sort((a, b) => a - b),
          first_seen_at: pickEarlierTimestamp(prev.first_seen_at, firstSeen),
        })
      }
    }
    return [...byDate.values()].sort((a, b) => (a.date < b.date ? -1 : a.date > b.date ? 1 : 0))
  }
  const announcedDate = typeof parsed.announced_date === 'string' ? parsed.announced_date.trim() : ''
  if (!ISO_DATE_RE.test(announcedDate)) return []
  return [{
    date: announcedDate,
    clauses: parseAttentionClauseNumbers(title),
    first_seen_at: fallbackFirstSeenAt,
  }]
}

/**
 * board#912 F1: Merge existing same-day `announcements` with incoming feed announcements by `date`:
 * - Dedupes by `date`
 * - Unions `clauses` (sorted ascending)
 * - Preserves the earlier `first_seen_at` for already-seen dates so evening refreshes never lose prior days.
 */
export function mergeAttentionAnnouncements(
  existing: readonly OfficialAttentionAnnouncement[],
  incoming: readonly OfficialRestrictionAnnouncement[],
  nowIso: string,
): OfficialAttentionAnnouncement[] {
  const byDate = new Map<string, OfficialAttentionAnnouncement>()
  for (const item of existing) {
    if (!ISO_DATE_RE.test(item.date)) continue
    const clauses = [...new Set(item.clauses.filter((n) => Number.isSafeInteger(n) && n > 0))].sort((a, b) => a - b)
    const prev = byDate.get(item.date)
    if (!prev) {
      byDate.set(item.date, { date: item.date, clauses, first_seen_at: item.first_seen_at || nowIso })
    } else {
      byDate.set(item.date, {
        date: item.date,
        clauses: [...new Set([...prev.clauses, ...clauses])].sort((a, b) => a - b),
        first_seen_at: pickEarlierTimestamp(prev.first_seen_at, item.first_seen_at || nowIso),
      })
    }
  }
  for (const item of incoming) {
    if (!ISO_DATE_RE.test(item.date)) continue
    const clauses = [...new Set(item.clauses.filter((n) => Number.isSafeInteger(n) && n > 0))].sort((a, b) => a - b)
    const prev = byDate.get(item.date)
    if (!prev) {
      byDate.set(item.date, { date: item.date, clauses, first_seen_at: nowIso })
    } else {
      byDate.set(item.date, {
        date: item.date,
        clauses: [...new Set([...prev.clauses, ...clauses])].sort((a, b) => a - b),
        first_seen_at: pickEarlierTimestamp(prev.first_seen_at, nowIso),
      })
    }
  }
  return [...byDate.values()].sort((a, b) => (a.date < b.date ? -1 : a.date > b.date ? 1 : 0))
}

function prepareUpsertCanonicalRestriction(
  marketDb: D1Database,
  params: {
    symbol: string
    restrictionType: string
    marketSegment: 'LISTED' | 'OTC'
    startDate: string
    endDate: string | null
    source: string
    sourceDate: string
    title: string
    sourceUrl: string
    lineageJson: string
    active?: 0 | 1
  },
): D1PreparedStatement {
  return marketDb.prepare(`
      INSERT INTO canonical_trading_restrictions (
        symbol, restriction_type, market_segment, start_date, end_date, source,
        source_date, title, source_url, lineage_json, active, updated_at
      )
      VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, CURRENT_TIMESTAMP)
      ON CONFLICT(symbol, restriction_type, source, source_date) DO UPDATE SET
        market_segment=excluded.market_segment,
        start_date=excluded.start_date,
        end_date=excluded.end_date,
        title=excluded.title,
        source_url=excluded.source_url,
        lineage_json=excluded.lineage_json,
        active=excluded.active,
        updated_at=CURRENT_TIMESTAMP
    `).bind(
    params.symbol,
    params.restrictionType,
    params.marketSegment,
    params.startDate,
    params.endDate,
    params.source,
    params.sourceDate,
    params.title,
    params.sourceUrl,
    params.lineageJson,
    params.active ?? 1,
  )
}

/**
 * Attention lists are daily snapshots: rows are keyed by the check date and every
 * older active row of the source is closed. Disposition and halt rows carry the
 * exchange's own period, keyed by announcement/halt date, and expire on their end
 * date; only open-ended rows the feed no longer lists are closed here.
 * `active` is NOT NULL, so `active = 1` (not COALESCE) keeps both closes on
 * idx_canonical_trading_restrictions_active instead of a table SCAN.
 */
function reconcileStatements(
  marketDb: D1Database,
  tradeDate: string,
  snapshot: OfficialRestrictionSnapshot,
  openSymbols: ReadonlySet<string> = new Set(),
  untrackedOpenSymbols: ReadonlySet<string> = new Set(),
  existingAttentionBySymbol: ReadonlyMap<string, OfficialAttentionAnnouncement[]> = new Map(),
  nowIso: string = paperExecutionDate().toISOString(),
): D1PreparedStatement[] {
  const { source, type, market, sourceUrl } = snapshot
  const snapshotModel = type === 'attention'
  const close = snapshotModel
    ? marketDb.prepare(`
        UPDATE canonical_trading_restrictions
           SET active = 0,
               end_date = date(?, '-1 day'),
               updated_at = CURRENT_TIMESTAMP
         WHERE source = ?
           AND active = 1
           AND source_date < ?
      `).bind(tradeDate, source, tradeDate)
    : marketDb.prepare(`
        UPDATE canonical_trading_restrictions
           SET active = 0,
               end_date = date(?, '-1 day'),
               updated_at = CURRENT_TIMESTAMP
         WHERE source = ?
           AND active = 1
           AND end_date IS NULL
           AND (? IS NULL OR start_date IS NULL OR start_date >= ?)
      `).bind(tradeDate, source, snapshot.coverageStart, snapshot.coverageStart)
  const upserts = snapshot.rows.map((row) => {
    const incomingAnnouncements: OfficialRestrictionAnnouncement[] = snapshotModel
      ? (row.announcements?.length
          ? row.announcements
          : row.announcedDate
            ? [{ date: row.announcedDate, clauses: parseAttentionClauseNumbers(row.detail) }]
            : [])
      : []
    const mergedAnnouncements = snapshotModel
      ? mergeAttentionAnnouncements(existingAttentionBySymbol.get(row.symbol) ?? [], incomingAnnouncements, nowIso)
      : null
    const latestAnnouncedDate = snapshotModel && mergedAnnouncements && mergedAnnouncements.length > 0
      ? mergedAnnouncements[mergedAnnouncements.length - 1].date
      : row.announcedDate
    const lineagePayload: Record<string, unknown> = {
      schema_version: 'canonical-trading-restrictions-v2',
      source,
      fetch_mode: 'official_fallback',
      checked_trade_date: tradeDate,
      announced_date: latestAnnouncedDate,
      ...(snapshotModel ? { announcements: mergedAnnouncements ?? [] } : {}),
      period: snapshotModel ? null : { start: row.startDate, end: row.endDate },
      name: row.name,
    }
    return prepareUpsertCanonicalRestriction(marketDb, {
      symbol: row.symbol,
      restrictionType: type,
      marketSegment: market,
      startDate: row.startDate ?? tradeDate,
      endDate: snapshotModel ? null : row.endDate,
      source,
      sourceDate: snapshotModel ? tradeDate : (row.announcedDate ?? row.startDate ?? tradeDate),
      title: `${type}:${row.symbol}${row.detail ? `:${row.detail}` : ''}`.slice(0, 240),
      sourceUrl,
      lineageJson: JSON.stringify(lineagePayload),
    })
  })
  // Resumptions close the matching open halt with the exchange's own end date, whatever
  // year it started in; only symbols we hold open get a statement. They run before the
  // coverage close so it does not stamp those rows with tradeDate - 1 instead.
  const closures = snapshot.closures.filter((closure) => openSymbols.has(closure.symbol)).map((closure) => marketDb.prepare(`
    UPDATE canonical_trading_restrictions
       SET end_date = ?,
           active = CASE WHEN ? < ? THEN 0 ELSE active END,
           updated_at = CURRENT_TIMESTAMP
     WHERE source = ?
       AND active = 1
       AND symbol = ?
       AND end_date IS NULL
       AND start_date < ?
       AND (? IS NULL OR start_date = ?)
  `).bind(closure.endDate, closure.endDate, tradeDate, source, closure.symbol, closure.resumeDate, closure.haltDate, closure.haltDate))
  // Open halts of codes that left the traded universe (expired warrants, delisted stocks).
  const untracked = Array.from(untrackedOpenSymbols, (symbol) => marketDb.prepare(`
    UPDATE canonical_trading_restrictions
       SET active = 0,
           end_date = date(?, '-1 day'),
           updated_at = CURRENT_TIMESTAMP
     WHERE source = ?
       AND active = 1
       AND symbol = ?
       AND end_date IS NULL
  `).bind(tradeDate, source, symbol))
  return [...closures, ...untracked, close, ...upserts]
}

async function reconcileOfficialRestrictions(
  env: Bindings,
  tradeDate: string,
  snapshot: OfficialRestrictionSnapshot,
  openSymbols: ReadonlySet<string>,
  untrackedOpenSymbols: ReadonlySet<string>,
): Promise<void> {
  const marketDb = databaseForDataDomain(env, 'market')
  const nowIso = paperExecutionDate().toISOString()
  const existingAttentionBySymbol = new Map<string, OfficialAttentionAnnouncement[]>()
  if (snapshot.type === 'attention') {
    const { results } = await marketDb.prepare(EXISTING_ATTENTION_SNAPSHOT_SQL)
      .bind(snapshot.source, tradeDate)
      .all<{ symbol: string | null; title: string | null; lineage_json: string | null; created_at: string | null }>()
    for (const row of results ?? []) {
      const sym = cleanSymbol(row.symbol)
      if (!sym) continue
      const fallbackSeen = normalizeTimestampIso(row.created_at, nowIso)
      const parsed = extractRowAnnouncements(row.lineage_json, row.title, fallbackSeen)
      if (parsed.length > 0) {
        const prior = existingAttentionBySymbol.get(sym) ?? []
        existingAttentionBySymbol.set(sym, [...prior, ...parsed])
      }
    }
  }
  const statements = reconcileStatements(
    marketDb,
    tradeDate,
    snapshot,
    openSymbols,
    untrackedOpenSymbols,
    existingAttentionBySymbol,
    nowIso,
  )
  for (let i = 0; i < statements.length; i += 50) {
    await marketDb.batch(statements.slice(i, i + 50))
  }
}

/** The legacy KV code lists stay the D1-outage safety net; halts live only in D1. */
const OFFICIAL_KV_KEYS: Partial<Record<OfficialRestrictionSource, string>> = {
  'official.twse_punish': 'market:punished_stocks',
  'official.twse_notice': 'market:attention_stocks',
  'official.tpex_punish': 'market:tpex_punished_stocks',
  'official.tpex_notice': 'market:tpex_attention_stocks',
}
/** Overwritten every trading day at 18:10; covers Lunar New Year closures without over-blocking because disposition entries filter expired end_date on read. */
export const OFFICIAL_KV_LIST_TTL_SECONDS = 14 * 86400

function kvEntries(snapshot: OfficialRestrictionSnapshot): Array<string | { symbol: string; end_date: string | null }> {
  if (snapshot.type !== 'disposition') return snapshotSymbols(snapshot)
  const latestEnd = new Map<string, string | null>()
  for (const row of snapshot.rows) {
    const prior = latestEnd.get(row.symbol)
    const end = row.endDate
    latestEnd.set(row.symbol, prior === undefined ? end : prior === null || end === null ? null : (end > prior ? end : prior))
  }
  return Array.from(latestEnd, ([symbol, end_date]) => ({ symbol, end_date }))
}

export const OFFICIAL_RESTRICTION_REFRESH_STATUS_KEY = 'market:trading_restrictions:refresh_status'
export const OFFICIAL_RESTRICTION_CHECKED_AT_KEY = 'market:trading_restrictions:checked_at'
export const OFFICIAL_RESTRICTION_DEFAULT_REFRESH_TTL_MS = 12 * 60 * 60_000

export interface OfficialRestrictionRefreshStatus {
  status?: string
  trade_date?: string
  source_counts?: Record<string, number>
  source_dates?: Record<string, string>
  source_failed_at?: Record<string, string>
  source_failure_warned_date?: Record<string, string>
  source_recovery_logged_date?: Record<string, string>
  checked_at?: string
}

const REFRESH_STATUS_KEY = OFFICIAL_RESTRICTION_REFRESH_STATUS_KEY
const HALT_SOURCES: ReadonlySet<string> = new Set(['official.twse_halt', 'official.tpex_halt'])
/** Covers a Lunar New Year closure; a code with no price row in this window is not traded. */
const TRADED_UNIVERSE_LOOKBACK_DAYS = 14

/**
 * Halts are tracked only for codes the system can buy: the FinLab daily price universe
 * (listed/OTC stocks and ETFs; a halted stock keeps its null-close row there, e.g. 9136
 * 2026-04-27..05-18). Warrants and delisted codes are absent, and an expired warrant never
 * gets a resumption record, so tracking it would hold its halt open (and the TWTAWU window
 * extended) forever. null means the universe sources have no row in the lookback (a data
 * gap): then every code is tracked, so a real halt is never dropped. Other sources in the
 * table (finlab.price.paper_benchmark backfills) never count as fresh universe data.
 */
const TRADED_UNIVERSE_SOURCES_SQL = `source IN ('finlab.price', 'finlab.rotc_price')`

async function tradedUniverse(marketDb: D1Database, tradeDate: string, symbols: Iterable<string>): Promise<Set<string> | null> {
  const since = isoAddDays(tradeDate, -TRADED_UNIVERSE_LOOKBACK_DAYS)
  // Walks idx_canonical_market_date_stock from tradeDate down and stops at the first
  // universe row (prod 2026-12-03: rows_read 1). MAX(date) with a source filter would
  // aggregate every row in the window instead.
  const latest = await marketDb.prepare(`
    SELECT date
      FROM canonical_market_daily
     WHERE date >= ?
       AND date <= ?
       AND ${TRADED_UNIVERSE_SOURCES_SQL}
     ORDER BY date DESC
     LIMIT 1
  `).bind(since, tradeDate).first<{ date: string | null }>()
  if (!latest?.date) return null
  const wanted = [...new Set(symbols)]
  const traded = new Set<string>()
  for (let i = 0; i < wanted.length; i += 90) {
    const chunk = wanted.slice(i, i + 90)
    // PK (stock_id, date, source) seek per code: rows_read ~ codes found x trading days.
    const { results } = await marketDb.prepare(`
      SELECT DISTINCT stock_id
        FROM canonical_market_daily
       WHERE stock_id IN (${chunk.map(() => '?').join(', ')})
         AND date >= ?
         AND date <= ?
         AND ${TRADED_UNIVERSE_SOURCES_SQL}
    `).bind(...chunk, since, tradeDate).all<{ stock_id: string }>()
    for (const row of results ?? []) traded.add(row.stock_id)
  }
  return traded
}

/** board#802 (CR F11 / SA ruling): per-source negative-cache backoff window on official feed failure (5 minutes). */
export const OFFICIAL_SOURCE_FAILURE_BACKOFF_MS = 5 * 60_000

/** Thrown when any official source failed; names each failed source for the alert. */
export class OfficialRestrictionsIncompleteError extends Error {
  constructor(
    readonly tradeDate: string,
    readonly failedSources: Array<{ source: string; error: string }>,
    readonly newlyWarnedSources: string[] = failedSources.map((row) => row.source),
  ) {
    super(`official_trading_restrictions_incomplete:${failedSources.map((row) => row.source).join(',')}`)
    this.name = 'OfficialRestrictionsIncompleteError'
  }
}

/**
 * Single writer of the official restriction KV lists and official.* canonical rows.
 * A source that fails keeps its last good KV list and D1 rows untouched; the
 * refresh then records status=error and throws, so callers never read a failed
 * feed as an empty restriction list.
 */
export async function refreshOfficialTradingRestrictions(
  env: Bindings,
  tradeDate: string,
  refreshOptions?: { sources?: readonly OfficialRestrictionSource[] },
): Promise<Record<string, number>> {
  const options = { controllerUrl: env.ML_CONTROLLER_URL, controllerSecret: env.ML_CONTROLLER_SECRET }
  const marketDb = databaseForDataDomain(env, 'market')
  const requestedSet = refreshOptions?.sources?.length ? new Set<OfficialRestrictionSource>(refreshOptions.sources) : null
  const wantsHalts = !requestedSet || requestedSet.has('official.twse_halt') || requestedSet.has('official.tpex_halt')
  const openSymbolsBySource = new Map<string, Set<string>>()
  const untrackedOpenBySource = new Map<string, Set<string>>()
  let oldestOpenTwseHalt: string | null = null
  if (wantsHalts) {
    // Halts held open in D1: resumption closures target them, and TWTAWU (which filters
    // on the halt date) must reach back to the oldest TWSE one or its resumption is never seen.
    const { results: openHaltRows } = await marketDb.prepare(`
      SELECT source, symbol, start_date
        FROM canonical_trading_restrictions
       WHERE source IN ('official.twse_halt', 'official.tpex_halt')
         AND active = 1
         AND end_date IS NULL
    `).all<{ source: string; symbol: string; start_date: string | null }>()
    const openTraded = openHaltRows?.length ? await tradedUniverse(marketDb, tradeDate, openHaltRows.map((row) => row.symbol)) : null
    for (const row of openHaltRows ?? []) {
      const bucket = openTraded && !openTraded.has(row.symbol) ? untrackedOpenBySource : openSymbolsBySource
      if (!bucket.has(row.source)) bucket.set(row.source, new Set())
      bucket.get(row.source)!.add(row.symbol)
      if (bucket !== openSymbolsBySource) continue
      if (row.source === 'official.twse_halt' && row.start_date && (!oldestOpenTwseHalt || row.start_date < oldestOpenTwseHalt)) {
        oldestOpenTwseHalt = row.start_date
      }
    }
  }
  const allFetchers: Array<[OfficialRestrictionSource, () => Promise<OfficialRestrictionSnapshot>]> = [
    ['official.twse_punish', () => fetchTwseDispositionSnapshot(tradeDate, options)],
    ['official.twse_notice', () => fetchTwseAttentionSnapshot(tradeDate, options)],
    ['official.tpex_punish', () => fetchTpexDispositionSnapshot(tradeDate, options)],
    ['official.tpex_notice', () => fetchTpexAttentionSnapshot(tradeDate, options)],
    ['official.twse_halt', () => fetchTwseHaltSnapshot(tradeDate, options, oldestOpenTwseHalt)],
    ['official.tpex_halt', () => fetchTpexHaltSnapshot(tradeDate, options)],
  ]
  const fetches: Array<[OfficialRestrictionSource, Promise<OfficialRestrictionSnapshot>]> = allFetchers
    .filter(([source]) => !requestedSet || requestedSet.has(source))
    .map(([source, run]) => [source, run()])
  const settled = await Promise.allSettled(fetches.map(([, promise]) => promise))
  const haltSymbols = settled.flatMap((result, index) => result.status === 'fulfilled' && HALT_SOURCES.has(fetches[index][0])
    ? result.value.rows.map((row) => row.symbol) : [])
  const snapshotTraded = haltSymbols.length ? await tradedUniverse(marketDb, tradeDate, haltSymbols) : null
  const counts: Record<string, number> = {}
  const failedSources: Array<{ source: string; error: string }> = []
  const refreshedSourceDates: Record<string, string> = {}
  for (const [index, result] of settled.entries()) {
    const source = fetches[index][0]
    if (result.status === 'rejected') {
      failedSources.push({ source, error: String(result.reason instanceof Error ? result.reason.message : result.reason).slice(0, 200) })
      continue
    }
    try {
      const snapshot = HALT_SOURCES.has(source) && snapshotTraded
        ? { ...result.value, rows: result.value.rows.filter((row) => snapshotTraded.has(row.symbol)) }
        : result.value
      await reconcileOfficialRestrictions(env, tradeDate, snapshot,
        openSymbolsBySource.get(source) ?? new Set(), untrackedOpenBySource.get(source) ?? new Set())
      const kvKey = OFFICIAL_KV_KEYS[source]
      if (kvKey) await env.KV.put(kvKey, JSON.stringify(kvEntries(snapshot)), { expirationTtl: OFFICIAL_KV_LIST_TTL_SECONDS })
      counts[source] = snapshot.rows.length
      refreshedSourceDates[source] = tradeDate
    } catch (error) {
      failedSources.push({ source, error: `write:${error instanceof Error ? error.message : String(error)}`.slice(0, 200) })
    }
  }
  const priorStatus = await env.KV.get(REFRESH_STATUS_KEY, 'json').catch(() => null) as {
    status?: string
    trade_date?: string
    source_dates?: Record<string, string>
    source_succeeded_at?: Record<string, string>
    source_failed_at?: Record<string, string>
    source_failure_warned_date?: Record<string, string>
    source_recovery_logged_date?: Record<string, string>
  } | null
  const sameDayPrior = priorStatus?.trade_date === tradeDate
  const mergedSourceDates: Record<string, string> = {
    ...(priorStatus?.source_dates ?? {}),
    ...refreshedSourceDates,
  }
  const mergedSourceSucceededAt: Record<string, string> = {
    ...(priorStatus?.source_succeeded_at ?? {}),
  }
  const mergedSourceFailedAt: Record<string, string> = sameDayPrior
    ? { ...(priorStatus?.source_failed_at ?? {}) }
    : {}
  const mergedFailureWarnedDate: Record<string, string> = sameDayPrior
    ? { ...(priorStatus?.source_failure_warned_date ?? {}) }
    : {}
  const mergedRecoveryLoggedDate: Record<string, string> = sameDayPrior
    ? { ...(priorStatus?.source_recovery_logged_date ?? {}) }
    : {}
  const nowIso = paperExecutionDate().toISOString()
  const recoveredSources: string[] = []
  for (const source of Object.keys(refreshedSourceDates)) {
    mergedSourceSucceededAt[source] = nowIso
    const hadFailure = Boolean(mergedSourceFailedAt[source]) || mergedFailureWarnedDate[source] === tradeDate
    delete mergedSourceFailedAt[source]
    if (hadFailure && mergedRecoveryLoggedDate[source] !== tradeDate) {
      recoveredSources.push(source)
      mergedRecoveryLoggedDate[source] = tradeDate
    }
  }
  const newlyWarnedSources: string[] = []
  for (const { source } of failedSources) {
    mergedSourceFailedAt[source] = nowIso
    if (mergedFailureWarnedDate[source] !== tradeDate) {
      newlyWarnedSources.push(source)
      mergedFailureWarnedDate[source] = tradeDate
    }
  }
  if (recoveredSources.length > 0) {
    await recordPaperExecutionEvent(env, {
      tradeDate,
      eventType: 'paper_order',
      status: 'ok',
      reason: 'official_restrictions_refresh_recovered',
      source: 'trading_restrictions_v1',
      detail: { trade_date: tradeDate, recovered_sources: recoveredSources },
    }).catch(() => {})
  }
  if (failedSources.length > 0) {
    console.error(`[TradingRestrictions] official refresh incomplete for ${tradeDate}: ${JSON.stringify(failedSources)}`)
    const attempt = {
      status: 'error',
      trade_date: tradeDate,
      failed_sources: failedSources,
      source_counts: counts,
      source_dates: mergedSourceDates,
      source_succeeded_at: mergedSourceSucceededAt,
      source_failed_at: mergedSourceFailedAt,
      source_failure_warned_date: mergedFailureWarnedDate,
      source_recovery_logged_date: mergedRecoveryLoggedDate,
      checked_at: nowIso,
    }
    const keepSuccess = priorStatus?.status === 'success' && priorStatus.trade_date === tradeDate
    await env.KV.put(
      REFRESH_STATUS_KEY,
      JSON.stringify(
        keepSuccess
          ? {
              ...priorStatus,
              source_dates: mergedSourceDates,
              source_succeeded_at: mergedSourceSucceededAt,
              source_failed_at: mergedSourceFailedAt,
              source_failure_warned_date: mergedFailureWarnedDate,
              source_recovery_logged_date: mergedRecoveryLoggedDate,
              last_failed_attempt: attempt,
            }
          : attempt,
      ),
      { expirationTtl: 86400 },
    )
    throw new OfficialRestrictionsIncompleteError(tradeDate, failedSources, newlyWarnedSources)
  }

  const checkedAt = nowIso
  const allOfficialSourcesRequested = requestedSet
    ? OFFICIAL_RESTRICTION_SOURCES.every((source) => requestedSet.has(source))
    : true
  const nextStatus = requestedSet
    ? (priorStatus?.status === 'success' && priorStatus.trade_date === tradeDate
        ? {
            ...priorStatus,
            source_dates: mergedSourceDates,
            source_succeeded_at: mergedSourceSucceededAt,
            source_failed_at: mergedSourceFailedAt,
            source_failure_warned_date: mergedFailureWarnedDate,
            source_recovery_logged_date: mergedRecoveryLoggedDate,
            checked_at: checkedAt,
          }
        : {
            status: allOfficialSourcesRequested ? 'success' : 'partial',
            trade_date: tradeDate,
            source_counts: counts,
            source_dates: mergedSourceDates,
            source_succeeded_at: mergedSourceSucceededAt,
            source_failed_at: mergedSourceFailedAt,
            source_failure_warned_date: mergedFailureWarnedDate,
            source_recovery_logged_date: mergedRecoveryLoggedDate,
            checked_at: checkedAt,
          })
    : {
        status: 'success',
        trade_date: tradeDate,
        source_counts: counts,
        source_dates: mergedSourceDates,
        source_succeeded_at: mergedSourceSucceededAt,
        source_failed_at: mergedSourceFailedAt,
        source_failure_warned_date: mergedFailureWarnedDate,
        source_recovery_logged_date: mergedRecoveryLoggedDate,
        checked_at: checkedAt,
      }
  await env.KV.put(REFRESH_STATUS_KEY, JSON.stringify(nextStatus), { expirationTtl: 86400 })
  await env.KV.put('market:restricted_execution_checked_at', checkedAt, { expirationTtl: 3600 })
  await env.KV.put('market:trading_restrictions:checked_at', checkedAt, { expirationTtl: 86400 })
  return counts
}

/**
 * Card #208 (r1 F1 / SPEC Appendix #1 & #2): refresh only the requested official sources that are
 * not yet fresh for `tradeDate`, honoring the existing 5-minute per-source failure backoff
 * (`OFFICIAL_SOURCE_FAILURE_BACKOFF_MS`) and emitting at most one warning event per failed source per session.
 */
export async function refreshOfficialSourcesIfStale(
  env: Bindings,
  tradeDate: string,
  sources: readonly OfficialRestrictionSource[],
  options: {
    refreshTtlMs?: number
    warningReason?: string
  } = {},
): Promise<{ ok: boolean; refreshed: OfficialRestrictionSource[]; counts: Record<string, number>; error?: string }> {
  const uniqueSources = [...new Set(sources)]
  if (uniqueSources.length === 0) return { ok: true, refreshed: [], counts: {} }
  const nowMs = paperExecutionNow()
  const refreshTtlMs = options.refreshTtlMs ?? OFFICIAL_RESTRICTION_DEFAULT_REFRESH_TTL_MS
  const [refreshStatus, checkedAtRaw] = await Promise.all([
    env.KV.get(REFRESH_STATUS_KEY, 'json').catch(() => null) as Promise<OfficialRestrictionRefreshStatus | null>,
    env.KV.get(OFFICIAL_RESTRICTION_CHECKED_AT_KEY).catch(() => null),
  ])
  const effectiveCheckedAt = refreshStatus?.checked_at ?? checkedAtRaw ?? null
  const checkedAtMs = effectiveCheckedAt ? Date.parse(effectiveCheckedAt) : Number.NaN
  const ttlExpired = !Number.isFinite(checkedAtMs) || nowMs - checkedAtMs > refreshTtlMs

  const staleSources = uniqueSources.filter((source) => {
    const failedAtIso = refreshStatus?.trade_date === tradeDate
      ? refreshStatus?.source_failed_at?.[source]
      : undefined
    if (failedAtIso) {
      const failedAtMs = Date.parse(failedAtIso)
      if (Number.isFinite(failedAtMs) && nowMs - failedAtMs < OFFICIAL_SOURCE_FAILURE_BACKOFF_MS) {
        return false
      }
      return true
    }
    const statusDate = refreshStatus?.source_dates?.[source]
      ?? (refreshStatus?.status === 'success' ? refreshStatus.trade_date : undefined)
    if (statusDate && statusDate >= tradeDate && !ttlExpired) return false
    return true
  })

  if (staleSources.length === 0) {
    return { ok: true, refreshed: [], counts: {} }
  }

  try {
    const counts = await refreshOfficialTradingRestrictions(env, tradeDate, { sources: staleSources })
    return { ok: true, refreshed: staleSources, counts }
  } catch (error) {
    const message = error instanceof Error ? error.message : String(error)
    console.warn(`[TradingRestrictions] stale official refresh failed (fail-open) for ${tradeDate} (${staleSources.join(',')}): ${message}`)
    const newlyWarned = error instanceof OfficialRestrictionsIncompleteError
      ? error.newlyWarnedSources
      : staleSources
    if (newlyWarned.length > 0) {
      await recordPaperExecutionEvent(env, {
        tradeDate,
        eventType: 'paper_order',
        status: 'warning',
        reason: options.warningReason ?? 'official_restrictions_refresh_failed',
        source: 'trading_restrictions_v1',
        detail: { trade_date: tradeDate, stale_sources: newlyWarned, fail_open: true, error: message },
      }).catch(() => {})
    }
    return { ok: false, refreshed: [], counts: {}, error: message }
  }
}

/**
 * board#802 + Card #208 (r1 F1 / SPEC Appendix #1): premarket refresh for TPEX disposition AND
 * official TWSE/TPEX halt feeds, even when there are no pending buys.
 * Fail-open on failure: respects 5m backoff and emits at most one warning event per session.
 */
export async function refreshPremarketOfficialRestrictions(
  env: Bindings,
  tradeDate: string,
): Promise<{ ok: boolean; counts: Record<string, number>; error?: string }> {
  const result = await refreshOfficialSourcesIfStale(env, tradeDate, PREMARKET_OFFICIAL_RESTRICTION_SOURCES, {
    warningReason: 'premarket_official_restrictions_refresh_failed',
  })
  return { ok: result.ok, counts: result.counts, error: result.error }
}

/**
 * board#802 (v1.3 R1, CR F4/F11): premarket (<08:45 publication) TPEX disposition refresh.
 * Fail-open on failure: logs + emits at most one warning execution event per session and continues.
 */
export async function refreshPremarketTpexDisposition(
  env: Bindings,
  tradeDate: string,
): Promise<{ ok: boolean; count: number; error?: string }> {
  try {
    const counts = await refreshOfficialTradingRestrictions(env, tradeDate, { sources: ['official.tpex_punish'] })
    return { ok: true, count: counts['official.tpex_punish'] ?? 0 }
  } catch (error) {
    const message = error instanceof Error ? error.message : String(error)
    console.warn(`[TradingRestrictions] premarket TPEX disposition refresh failed (fail-open) for ${tradeDate}: ${message}`)
    const shouldWarn = !(error instanceof OfficialRestrictionsIncompleteError) || error.newlyWarnedSources.length > 0
    if (shouldWarn) {
      await recordPaperExecutionEvent(env, {
        tradeDate,
        eventType: 'paper_order',
        status: 'warning',
        reason: 'premarket_tpex_disposition_refresh_failed',
        source: 'trading_restrictions_v1',
        detail: { trade_date: tradeDate, source: 'official.tpex_punish', fail_open: true, error: message },
      }).catch(() => {})
    }
    return { ok: false, count: 0, error: message }
  }
}

/**
 * board#912 T2 + F2: Pre-L0 refresh of the 4 official punishment/notice sources
 * (`official.{twse,tpex}_{punish,notice}`), plus stale-halt fallback for
 * `official.{twse,tpex}_halt` when today's halt refresh has not yet succeeded.
 *
 * - Runs ONLY when `evidenceMode === 'live_current'` AND `runDate === twToday()`.
 *   Historical replay / past dates make 0 fetch calls.
 * - Skips any of the 4 primary sources already successfully fetched within `refreshTtlMinutes` (default 30m).
 * - Includes `official.twse_halt` / `official.tpex_halt` only when `source_dates[source]` is not `runDate`
 *   (and not in 5-minute failure backoff), preserving main's L0 halt fallback without extra fetches when fresh.
 * - Preserves the existing 5-minute per-source failure backoff (`OFFICIAL_SOURCE_FAILURE_BACKOFF_MS`).
 * - Fail-open on failure: keeps last successful lists, writes at most 1 warning alert per newly failed source
 *   per session (`newlyWarnedSources` dedup), screener continues.
 */
export async function refreshOfficialRestrictionsForL0(
  env: Bindings,
  runDate: string,
  options: {
    evidenceMode: TradingRestrictionEvidenceMode
    refreshTtlMinutes?: number
  },
): Promise<{
  attempted: boolean
  fetchedSources: OfficialRestrictionSource[]
  skippedFreshSources: OfficialRestrictionSource[]
  skippedBackoffSources: OfficialRestrictionSource[]
  failed: boolean
  error?: string
}> {
  if (options.evidenceMode !== 'live_current' || runDate !== twToday()) {
    return {
      attempted: false,
      fetchedSources: [],
      skippedFreshSources: [],
      skippedBackoffSources: [],
      failed: false,
    }
  }
  const ttlMinutes = Number.isSafeInteger(options.refreshTtlMinutes) && (options.refreshTtlMinutes as number) > 0
    ? (options.refreshTtlMinutes as number)
    : 30
  const ttlMs = ttlMinutes * 60_000
  const nowMs = paperExecutionNow()
  const refreshStatus = await env.KV.get(REFRESH_STATUS_KEY, 'json').catch(() => null) as {
    status?: string
    trade_date?: string
    checked_at?: string
    source_dates?: Record<string, string>
    source_succeeded_at?: Record<string, string>
    source_failed_at?: Record<string, string>
  } | null

  const sourcesToFetch: OfficialRestrictionSource[] = []
  const skippedFreshSources: OfficialRestrictionSource[] = []
  const skippedBackoffSources: OfficialRestrictionSource[] = []

  const isInFailureBackoff = (source: OfficialRestrictionSource): boolean => {
    const failedAtIso = refreshStatus?.trade_date === runDate
      ? refreshStatus?.source_failed_at?.[source]
      : undefined
    if (!failedAtIso) return false
    const failedAtMs = Date.parse(failedAtIso)
    return Number.isFinite(failedAtMs) && nowMs - failedAtMs >= 0 && nowMs - failedAtMs < OFFICIAL_SOURCE_FAILURE_BACKOFF_MS
  }

  for (const source of L0_PRE_REFRESH_SOURCES) {
    const succeededAtIso = refreshStatus?.source_succeeded_at?.[source]
      ?? (
        refreshStatus?.trade_date === runDate
        && refreshStatus?.status === 'success'
        && (!refreshStatus.source_dates || refreshStatus.source_dates[source] === runDate)
          ? refreshStatus.checked_at
          : undefined
      )
    if (succeededAtIso) {
      const succeededAtMs = Date.parse(succeededAtIso)
      if (Number.isFinite(succeededAtMs) && nowMs - succeededAtMs >= 0 && nowMs - succeededAtMs < ttlMs) {
        skippedFreshSources.push(source)
        continue
      }
    }
    if (isInFailureBackoff(source)) {
      skippedBackoffSources.push(source)
      continue
    }
    sourcesToFetch.push(source)
  }

  // board#912 F2: preserve L0 fallback refresh for twse_halt / tpex_halt when today's halt
  // source_date is missing/stale and not in its 5-minute failure backoff window.
  for (const haltSource of ['official.twse_halt', 'official.tpex_halt'] as const) {
    const haltDate = refreshStatus?.source_dates?.[haltSource]
      ?? (refreshStatus?.status === 'success' ? refreshStatus.trade_date : undefined)
    if (haltDate && haltDate >= runDate) {
      skippedFreshSources.push(haltSource)
      continue
    }
    if (isInFailureBackoff(haltSource)) {
      skippedBackoffSources.push(haltSource)
      continue
    }
    sourcesToFetch.push(haltSource)
  }

  if (sourcesToFetch.length === 0) {
    return {
      attempted: false,
      fetchedSources: [],
      skippedFreshSources,
      skippedBackoffSources,
      failed: false,
    }
  }

  try {
    await refreshOfficialTradingRestrictions(env, runDate, { sources: sourcesToFetch })
    return {
      attempted: true,
      fetchedSources: sourcesToFetch,
      skippedFreshSources,
      skippedBackoffSources,
      failed: false,
    }
  } catch (error) {
    const message = error instanceof Error ? error.message : String(error)
    console.warn(`[TradingRestrictions] pre-L0 official refresh failed (fail-open) for ${runDate}: ${message}`)
    const failedSources = error instanceof OfficialRestrictionsIncompleteError
      ? error.failedSources
      : sourcesToFetch.map((source) => ({ source, error: message }))
    const newlyWarned = error instanceof OfficialRestrictionsIncompleteError
      ? error.newlyWarnedSources
      : sourcesToFetch
    if (newlyWarned.length > 0) {
      await recordPaperExecutionEvent(env, {
        tradeDate: runDate,
        eventType: 'paper_order',
        status: 'warning',
        reason: 'l0_pre_refresh_official_restrictions_failed',
        source: 'market_screener_l0',
        detail: {
          trade_date: runDate,
          requested_sources: sourcesToFetch,
          failed_sources: failedSources,
          newly_warned_sources: newlyWarned,
          fail_open: true,
          error: message,
        },
      }).catch(() => {})
    }
    return {
      attempted: true,
      fetchedSources: sourcesToFetch,
      skippedFreshSources,
      skippedBackoffSources,
      failed: true,
      error: message,
    }
  }
}

export type AttentionMarketFilter = 'OTC' | 'LISTED' | 'ALL'
export type AttentionClauseCondition = 'any' | 'clause_1'

export interface ConsecutiveAttentionHit {
  symbol: string
  market: 'OTC' | 'LISTED'
  source: string
  announcedDates: string[]
  consecutiveDays: number
  requiredDays: number
  clause: '第一款' | 'any'
}

export interface LoadConsecutiveAttentionOptions {
  tradeDate: string
  market: AttentionMarketFilter
  clauseCondition: AttentionClauseCondition
  minConsecutiveDays: number
  candidateSymbols?: readonly string[]
}

const ISO_DATE_RE = /^\d{4}-\d{2}-\d{2}$/

/** True iff `title` explicitly parses Clause 1 (`第一款`); truncated/unparseable returns false. */
export function hasAttentionClauseOne(title: string | null | undefined): boolean {
  return parseAttentionClauseNumbers(title).includes(1)
}

/** Extract valid YYYY-MM-DD `announced_date` from `lineage_json`; missing/malformed returns null. */
export function extractAnnouncedDate(lineageJson: string | null | undefined): string | null {
  if (typeof lineageJson !== 'string' || !lineageJson) return null
  try {
    const parsed = JSON.parse(lineageJson) as { announced_date?: unknown } | null
    const raw = typeof parsed?.announced_date === 'string' ? parsed.announced_date.trim() : ''
    return ISO_DATE_RE.test(raw) ? raw : null
  } catch {
    return null
  }
}

/**
 * board#912 T1 indexed SQL for market-wide notice reads (0 SCAN).
 * Seeks `idx_canonical_trading_restrictions_source_active(source, active, source_date)` across
 * both active=0 (closed past snapshots) and active=1 (current snapshot).
 */
export const CONSECUTIVE_ATTENTION_BY_SOURCE_SQL = `
  SELECT symbol, source, source_date, title, lineage_json
    FROM canonical_trading_restrictions
   WHERE source = ?
     AND active IN (0, 1)
     AND source_date >= ?
     AND source_date <= ?
`.trim()

/**
 * board#912 T1 indexed SQL for candidate-scoped notice reads (0 SCAN).
 * Seeks `idx_canonical_trading_restrictions_symbol(symbol, source_date DESC)`.
 */
export function buildConsecutiveAttentionBySymbolsSql(
  symbolCount: number,
  market: AttentionMarketFilter,
): string {
  const placeholders = Array.from({ length: symbolCount }, () => '?').join(', ')
  const sourceClause = market === 'OTC'
    ? `AND source = 'official.tpex_notice'`
    : market === 'LISTED'
      ? `AND source = 'official.twse_notice'`
      : `AND (restriction_type = 'attention' OR source IN ('official.twse_notice', 'official.tpex_notice'))`
  return `
    SELECT symbol, source, source_date, title, lineage_json
      FROM canonical_trading_restrictions
     WHERE symbol IN (${placeholders})
       AND source_date >= ?
       AND source_date <= ?
       ${sourceClause}
  `.trim()
}

/**
 * board#912 T3 indexed SQL for reading currently held paper positions (0 SCAN).
 * Uses covering index `idx_paper_positions_account_symbol_shares(account_id, symbol, shares)`.
 */
export const HELD_PAPER_POSITIONS_SQL = `
  SELECT symbol
    FROM paper_positions
   WHERE account_id = ?
     AND shares > 0
`.trim()

/**
 * board#912 T1: Shared announcement-date consecutive-attention reader used by BOTH
 * L0 disposition precursor blocking (Clause 1, OTC N=2 / LISTED N=3) and L4 rotation gate
 * (`loadConsecutiveAttentionSymbols`, any clause, `consecutiveAttentionDays`).
 *
 * Counts distinct `lineage_json.announced_date` values across `listRecentTradingDays(tradeDate, N+1)`.
 * Rows missing `announced_date` do NOT count. Matches trailing consecutive runs of length >= N
 * ending on `tradeDate` OR the previous trading day (`tradeDate - 1 trading day`).
 *
 * Throws on DB/KV errors so callers can explicitly handle fail-open + alerting.
 */
export async function loadConsecutiveAttentionByAnnouncedDate(
  env: Bindings,
  options: LoadConsecutiveAttentionOptions,
): Promise<Map<string, ConsecutiveAttentionHit>> {
  const hits = new Map<string, ConsecutiveAttentionHit>()
  const { tradeDate, market, clauseCondition, minConsecutiveDays, candidateSymbols } = options
  if (!Number.isSafeInteger(minConsecutiveDays) || minConsecutiveDays <= 0) {
    return hits
  }
  const uniqueSymbols = candidateSymbols !== undefined
    ? [...new Set(candidateSymbols.map(cleanSymbol).filter(Boolean))]
    : null
  if (uniqueSymbols !== null && uniqueSymbols.length === 0) {
    return hits
  }

  const tradingDays = await listRecentTradingDays(tradeDate, minConsecutiveDays + 1, env.KV)
  if (tradingDays.length < minConsecutiveDays) return hits
  const minDate = tradingDays[0]
  const maxDate = tradeDate
  const marketDb = databaseForDataDomain(env, 'market')

  type NoticeRow = {
    symbol: string | null
    source: string | null
    source_date: string | null
    title: string | null
    lineage_json: string | null
  }
  const rows: NoticeRow[] = []

  if (uniqueSymbols !== null) {
    for (let i = 0; i < uniqueSymbols.length; i += 90) {
      const chunk = uniqueSymbols.slice(i, i + 90)
      const sql = buildConsecutiveAttentionBySymbolsSql(chunk.length, market)
      const { results } = await marketDb.prepare(sql)
        .bind(...chunk, minDate, maxDate)
        .all<NoticeRow>()
      if (results?.length) rows.push(...results)
    }
  } else {
    const sources: OfficialRestrictionSource[] = market === 'OTC'
      ? ['official.tpex_notice']
      : market === 'LISTED'
        ? ['official.twse_notice']
        : ['official.twse_notice', 'official.tpex_notice']
    for (const source of sources) {
      const { results } = await marketDb.prepare(CONSECUTIVE_ATTENTION_BY_SOURCE_SQL)
        .bind(source, minDate, maxDate)
        .all<NoticeRow>()
      if (results?.length) rows.push(...results)
    }
  }

  const datesBySymbol = new Map<string, Set<string>>()
  const sourceBySymbol = new Map<string, string>()
  for (const row of rows) {
    const sym = cleanSymbol(row.symbol)
    if (!sym) continue
    // board#912 F1: read union of lineage_json.announcements (using pre-truncation clauses);
    // falls back to legacy announced_date + parsed title when announcements is absent.
    const rowAnnouncements = extractRowAnnouncements(row.lineage_json, row.title)
    if (rowAnnouncements.length === 0) continue
    for (const ann of rowAnnouncements) {
      if (clauseCondition === 'clause_1' && !ann.clauses.includes(1)) continue
      let set = datesBySymbol.get(sym)
      if (!set) {
        set = new Set<string>()
        datesBySymbol.set(sym, set)
      }
      set.add(ann.date)
      if (row.source && !sourceBySymbol.has(sym)) {
        sourceBySymbol.set(sym, row.source)
      }
    }
  }

  const L = tradingDays.length
  for (const [sym, dates] of datesBySymbol) {
    let runEndingToday = 0
    for (let i = L - 1; i >= 0; i -= 1) {
      if (dates.has(tradingDays[i])) runEndingToday += 1
      else break
    }
    let runEndingPrev = 0
    for (let i = L - 2; i >= 0; i -= 1) {
      if (dates.has(tradingDays[i])) runEndingPrev += 1
      else break
    }
    const bestRun = Math.max(runEndingToday, runEndingPrev)
    if (bestRun >= minConsecutiveDays) {
      const matchedDates = runEndingToday >= minConsecutiveDays
        ? tradingDays.slice(L - runEndingToday, L)
        : tradingDays.slice(L - 1 - runEndingPrev, L - 1)
      const source = sourceBySymbol.get(sym) ?? (market === 'OTC' ? 'official.tpex_notice' : 'official.twse_notice')
      const resolvedMarket: 'OTC' | 'LISTED' = market === 'OTC'
        ? 'OTC'
        : market === 'LISTED'
          ? 'LISTED'
          : (source === 'official.tpex_notice' ? 'OTC' : 'LISTED')
      hits.set(sym, {
        symbol: sym,
        market: resolvedMarket,
        source,
        announcedDates: matchedDates,
        consecutiveDays: bestRun,
        requiredDays: minConsecutiveDays,
        clause: clauseCondition === 'clause_1' ? '第一款' : 'any',
      })
    }
  }
  return hits
}

/**
 * board#802 (v1.2 R3, CR F5) + board#912 (T1 announced_date fix):
 * find symbols among `candidateSymbols` with >= `minConsecutiveDays` consecutive trading days
 * of exchange attention/notice announcements (any clause, counted by `lineage_json.announced_date`).
 *
 * Indexed SQL: seeks `idx_canonical_trading_restrictions_symbol(symbol, source_date DESC)` (0 SCAN).
 * Fail-open to empty Set on DB error so rotation is never halted by a transient market DB failure.
 */
export async function loadConsecutiveAttentionSymbols(
  env: Bindings,
  tradeDate: string,
  minConsecutiveDays: number,
  candidateSymbols: readonly string[],
): Promise<Set<string>> {
  try {
    const hits = await loadConsecutiveAttentionByAnnouncedDate(env, {
      tradeDate,
      market: 'ALL',
      clauseCondition: 'any',
      minConsecutiveDays,
      candidateSymbols,
    })
    return new Set(hits.keys())
  } catch (error) {
    console.warn(`[TradingRestrictions] consecutive attention query failed (fail-open): ${String(error)}`)
    return new Set<string>()
  }
}

/**
 * board#912 T3: Load Clause-1 consecutive-attention disposition precursor hits across
 * OTC (`otcConsecutiveDays`, default 2) and LISTED (`listedConsecutiveDays`, default 3).
 * Throws on DB/KV errors so callers can skip precursor blocking and log 1 alert event.
 */
export async function loadDispositionPrecursorHits(
  env: Bindings,
  tradeDate: string,
  cfg: Pick<ResolvedDispositionPrecursorConfig, 'enabled' | 'otcConsecutiveDays' | 'listedConsecutiveDays'>,
  options?: { candidateSymbols?: readonly string[] },
): Promise<Map<string, ConsecutiveAttentionHit>> {
  const combined = new Map<string, ConsecutiveAttentionHit>()
  if (!cfg.enabled) return combined
  const [otcHits, listedHits] = await Promise.all([
    loadConsecutiveAttentionByAnnouncedDate(env, {
      tradeDate,
      market: 'OTC',
      clauseCondition: 'clause_1',
      minConsecutiveDays: cfg.otcConsecutiveDays,
      candidateSymbols: options?.candidateSymbols,
    }),
    loadConsecutiveAttentionByAnnouncedDate(env, {
      tradeDate,
      market: 'LISTED',
      clauseCondition: 'clause_1',
      minConsecutiveDays: cfg.listedConsecutiveDays,
      candidateSymbols: options?.candidateSymbols,
    }),
  ])
  for (const [sym, hit] of otcHits) combined.set(sym, hit)
  for (const [sym, hit] of listedHits) {
    if (!combined.has(sym)) combined.set(sym, hit)
  }
  return combined
}

export interface L0DispositionPrecursorGateResult {
  blocked: Map<string, ConsecutiveAttentionHit>
  heldPreserved: Map<string, ConsecutiveAttentionHit>
  skippedReason: 'disabled' | 'held_positions_read_failed' | 'attention_read_failed' | null
  error?: string
}

/**
 * board#912 T3: Evaluate L0 disposition precursor blocks while preserving held positions.
 * - Held positions (`paper_positions` with `shares > 0`) are NEVER placed in `blocked`
 *   (they stay in L0 for exit scoring and are blocked from add-on buys in L4 `forbidden_buys`).
 * - If reading held positions fails OR reading attention records fails: skip precursor block
 *   completely and emit 1 warning alert event. Hard disposition/halt blocks remain untouched.
 */
export async function loadL0DispositionPrecursorGate(
  env: Bindings,
  runDate: string,
  cfg?: Pick<TradingConfig, 'screener'> | null,
): Promise<L0DispositionPrecursorGateResult> {
  const resolved = resolveDispositionPrecursorConfig(cfg)
  if (resolved.warnings.length > 0) {
    console.warn('[TradingRestrictions] invalid screener.dispositionPrecursor fields degraded:', resolved.warnings)
  }
  if (!resolved.values.enabled) {
    return { blocked: new Map(), heldPreserved: new Map(), skippedReason: 'disabled' }
  }

  let heldSymbols: Set<string>
  try {
    const paperDb = paperDomainDatabase(env)
    const { results } = await paperDb.prepare(HELD_PAPER_POSITIONS_SQL)
      .bind(paperAccountId())
      .all<{ symbol: string | null }>()
    heldSymbols = new Set((results ?? []).map((row) => cleanSymbol(row.symbol)).filter(Boolean))
  } catch (error) {
    const message = error instanceof Error ? error.message : String(error)
    console.warn(`[TradingRestrictions] L0 precursor held-positions read failed (skipping precursor block) for ${runDate}: ${message}`)
    await recordPaperExecutionEvent(env, {
      tradeDate: runDate,
      eventType: 'paper_order',
      status: 'warning',
      reason: 'disposition_precursor_held_positions_read_failed',
      source: 'market_screener_l0',
      detail: { trade_date: runDate, fail_open: true, error: message },
    }).catch(() => {})
    return {
      blocked: new Map(),
      heldPreserved: new Map(),
      skippedReason: 'held_positions_read_failed',
      error: message,
    }
  }

  let allHits: Map<string, ConsecutiveAttentionHit>
  try {
    allHits = await loadDispositionPrecursorHits(env, runDate, resolved.values)
  } catch (error) {
    const message = error instanceof Error ? error.message : String(error)
    console.warn(`[TradingRestrictions] L0 precursor attention read failed (skipping precursor block) for ${runDate}: ${message}`)
    await recordPaperExecutionEvent(env, {
      tradeDate: runDate,
      eventType: 'paper_order',
      status: 'warning',
      reason: 'disposition_precursor_attention_read_failed',
      source: 'market_screener_l0',
      detail: { trade_date: runDate, fail_open: true, error: message },
    }).catch(() => {})
    return {
      blocked: new Map(),
      heldPreserved: new Map(),
      skippedReason: 'attention_read_failed',
      error: message,
    }
  }

  const blocked = new Map<string, ConsecutiveAttentionHit>()
  const heldPreserved = new Map<string, ConsecutiveAttentionHit>()
  for (const [sym, hit] of allHits) {
    if (heldSymbols.has(sym)) heldPreserved.set(sym, hit)
    else blocked.set(sym, hit)
  }
  return { blocked, heldPreserved, skippedReason: null }
}

export async function loadTradingRestrictionSet(
  env: Bindings,
  tradeDate: string,
  options: TradingRestrictionLoadOptions = {},
): Promise<TradingRestrictionSet> {
  const target = new Set<string>()
  const sourceCounts: Record<string, number> = {}
  const evidenceMode = options.evidenceMode ?? 'live_current'

  // Both restriction tables are Market-owned (same owner as the hard-block reads below).
  const marketDb = databaseForDataDomain(env, 'market')
  const canonicalResult = await loadCanonicalRestrictions(marketDb, tradeDate, evidenceMode)
  const canonical = canonicalResult.value
  for (const symbol of canonical.symbols) target.add(symbol)
  for (const [source, count] of Object.entries(canonical.sourceCounts)) addSourceCount(sourceCounts, source, count)

  const governanceResult = await loadGovernanceRestrictions(marketDb, tradeDate, evidenceMode)
  const governance = governanceResult.value
  for (const symbol of governance) target.add(symbol)
  if (governance.length) addSourceCount(sourceCounts, 'stock_trading_restrictions', governance.length)

  let currentKv: CurrentKvRestrictions | null = null
  if (evidenceMode === 'live_current') {
    currentKv = await loadCurrentKvRestrictions(env.KV, tradeDate)
    const kvRows = [
      ...currentKv.punished,
      ...currentKv.attention,
      ...currentKv.tpexPunished,
      ...currentKv.tpexAttention,
    ]
    for (const symbol of kvRows) target.add(symbol)
    if (kvRows.length) addSourceCount(sourceCounts, 'kv_fallback', kvRows.length)

    // board#802 (v1.3 R1, CR F4/F11): evaluate freshness PER official source rather than collapsing
    // across all sources with a single scalar latestSourceDate, and apply per-source 5m negative-cache
    // backoff + first-failure/recovery-only warning events within the same session.
    const refreshTtlMs = options.refreshTtlMs ?? OFFICIAL_RESTRICTION_DEFAULT_REFRESH_TTL_MS
    const nowMs = paperExecutionNow()
    const checkedAtMs = currentKv.checkedAt ? Date.parse(currentKv.checkedAt) : 0
    const kvTtlExpired = !Number.isFinite(checkedAtMs) || nowMs - checkedAtMs > refreshTtlMs
    const refreshStatus = options.refreshOfficialIfStale
      ? await env.KV.get(REFRESH_STATUS_KEY, 'json').catch(() => null) as {
          status?: string
          trade_date?: string
          source_dates?: Record<string, string>
          source_failed_at?: Record<string, string>
        } | null
      : null
    const staleSources = OFFICIAL_RESTRICTION_SOURCES.filter((source) => {
      const canonicalDate = canonical.latestSourceDateBySource[source]
      if (canonicalDate && canonicalDate >= tradeDate) return false
      const statusDate = refreshStatus?.source_dates?.[source]
        ?? (refreshStatus?.status === 'success' ? refreshStatus.trade_date : undefined)
      if (statusDate && statusDate >= tradeDate && !kvTtlExpired) return false
      const failedAtIso = refreshStatus?.trade_date === tradeDate
        ? refreshStatus?.source_failed_at?.[source]
        : undefined
      if (failedAtIso) {
        const failedAtMs = Date.parse(failedAtIso)
        if (Number.isFinite(failedAtMs) && nowMs - failedAtMs < OFFICIAL_SOURCE_FAILURE_BACKOFF_MS) {
          return false
        }
      }
      return true
    })
    if (options.refreshOfficialIfStale && staleSources.length > 0 && (kvTtlExpired || staleSources.length < OFFICIAL_RESTRICTION_SOURCES.length || Object.keys(canonical.latestSourceDateBySource).length > 0)) {
      // A failed source keeps its last good rows; refresh_status records per-source backoff and emits
      // at most one warning event per failed source per session (plus one recovery event when it heals).
      const officialCounts = await refreshOfficialTradingRestrictions(env, tradeDate, { sources: staleSources }).catch(async (error) => {
        const message = error instanceof Error ? error.message : String(error)
        console.error(`[TradingRestrictions] entry-time official refresh failed: ${message}`)
        const newlyWarned = error instanceof OfficialRestrictionsIncompleteError
          ? error.newlyWarnedSources
          : staleSources
        if (newlyWarned.length > 0) {
          await recordPaperExecutionEvent(env, {
            tradeDate,
            eventType: 'paper_order',
            status: 'warning',
            reason: 'official_restrictions_refresh_failed',
            source: 'trading_restrictions_v1',
            detail: { trade_date: tradeDate, stale_sources: newlyWarned, fail_open: true, error: message },
          }).catch(() => {})
        }
        return {} as Record<string, number>
      })
      for (const [source, count] of Object.entries(officialCounts)) addSourceCount(sourceCounts, source, count)
      currentKv = await loadCurrentKvRestrictions(env.KV, tradeDate)
      for (const symbol of [
        ...currentKv.punished, ...currentKv.attention, ...currentKv.tpexPunished,
        ...currentKv.tpexAttention,
      ]) target.add(symbol)
    }
  }

  return {
    symbols: target,
    sourceCounts,
    freshness: {
      canonicalLatestSourceDate: canonical.latestSourceDate,
      canonicalLatestSourceDateBySource: canonical.latestSourceDateBySource,
      officialCheckedAt: currentKv?.checkedAt ?? null,
    },
    evidenceStatus: restrictionEvidenceStatus(evidenceMode, canonicalResult.querySucceeded && governanceResult.querySucceeded),
  }
}

export async function loadTradingRestrictionBuckets(
  env: Bindings,
  tradeDate: string,
  options: TradingRestrictionLoadOptions = {},
): Promise<TradingRestrictionBuckets> {
  const allRestrictions = await loadTradingRestrictionSet(env, tradeDate, options)
  const hardBlockedSymbols = new Set<string>()
  const hardSourceCounts: Record<string, number> = {}
  const finlabCutoff = finlabTradingRestrictionCutoff(tradeDate)
  const evidenceMode = options.evidenceMode ?? 'live_current'
  const activeClause = evidenceMode === 'live_current' ? 'AND active = 1' : ''
  let canonicalDetailsSucceeded = true

  try {
    const { results } = evidenceMode === 'live_current'
      ? await databaseForDataDomain(env, 'market')
          .prepare(LIVE_CANONICAL_RESTRICTION_DETAIL_SQL)
          .bind(tradeDate, finlabCutoff)
          .all<{ symbol: string | null; restriction_type: string | null; source: string | null }>()
      : await databaseForDataDomain(env, 'market').prepare(`
      SELECT symbol, restriction_type, source
        FROM canonical_trading_restrictions
       WHERE 1 = 1
         AND (start_date IS NULL OR start_date <= ?)
         AND (end_date IS NULL OR end_date >= ?)
         AND (source != 'finlab.trading_attention' OR source_date >= ?)
         AND date(source_date) <= date(?)
    `).bind(tradeDate, tradeDate, finlabCutoff, tradeDate).all<{ symbol: string | null; restriction_type: string | null; source: string | null }>()
    for (const row of results ?? []) {
      const symbol = cleanSymbol(row.symbol)
      if (!symbol || !isHardRestrictionType(row.restriction_type, row.source)) continue
      hardBlockedSymbols.add(symbol)
      addSourceCount(hardSourceCounts, row.source || 'canonical_trading_restrictions')
    }
  } catch {
    // Canonical restriction details are additive; continue with governance/KV hard sources.
    canonicalDetailsSucceeded = false
  }

  let governanceDetailsSucceeded = true
  try {
    const { results } = await databaseForDataDomain(env, 'market').prepare(`
      SELECT symbol, restriction_type, source
        FROM stock_trading_restrictions
       WHERE 1 = 1
         ${activeClause}
         AND (start_date IS NULL OR start_date <= ?)
         AND (end_date IS NULL OR end_date >= ?)
         AND LOWER(COALESCE(restriction_type, '')) IN ('punished','disposition','delisting','suspended','halted','untradable','data_untrusted','execution_block')
    `).bind(tradeDate, tradeDate).all<{ symbol: string | null; restriction_type: string | null; source: string | null }>()
    for (const row of results ?? []) {
      const symbol = cleanSymbol(row.symbol)
      if (!symbol) continue
      hardBlockedSymbols.add(symbol)
      addSourceCount(hardSourceCounts, row.source || 'stock_trading_restrictions')
    }
  } catch {
    // Older D1 snapshots may not carry restriction_type.
    governanceDetailsSucceeded = false
  }

  if (evidenceMode === 'live_current') {
    const currentKv = await loadCurrentKvRestrictions(env.KV, tradeDate)
    for (const [key, symbols] of [
      ['market:punished_stocks', currentKv.punished],
      ['market:tpex_punished_stocks', currentKv.tpexPunished],
    ] as const) {
      for (const symbol of symbols) hardBlockedSymbols.add(symbol)
      if (symbols.length) addSourceCount(hardSourceCounts, key, symbols.length)
    }
  }

  return {
    hardBlockedSymbols,
    riskEvidenceSymbols: allRestrictions.symbols,
    sourceCounts: allRestrictions.sourceCounts,
    hardSourceCounts,
    freshness: allRestrictions.freshness,
    evidenceStatus: restrictionEvidenceStatus(
      evidenceMode,
      allRestrictions.evidenceStatus.completeness === 'COMPLETE'
        && canonicalDetailsSucceeded && governanceDetailsSucceeded,
    ),
  }
}

// ─── Card #1014 (SPEC §B.1–§B.6): Delisting announcements refresh & reads ──────

export interface DelistingRefreshStatus {
  status: 'success' | 'error'
  trade_date: string
  checked_at: string
  confirmed_count?: number
  excluded_transfer_count?: number
  excluded_rename_count?: number
  ambiguous_count?: number
  last_success_at?: string | null
  last_success_date?: string | null
  error?: string | null
}

export interface DelistingRefreshResult {
  ok: boolean
  skipped?: boolean
  confirmedCount: number
  excludedTransferCount: number
  excludedRenameCount: number
  ambiguousCount: number
  error?: string
}

async function readHeldPositionNames(env: Bindings): Promise<Map<string, string>> {
  const held = new Map<string, string>()
  try {
    const db = paperDomainDatabase(env)
    if (!db || typeof (db as { prepare?: unknown }).prepare !== 'function') return held
    const { results } = await db.prepare(
      'SELECT symbol, name FROM paper_positions WHERE account_id = ? AND shares > 0',
    ).bind(paperAccountId()).all<{ symbol: string | null; name: string | null }>()
    for (const row of results ?? []) {
      const sym = cleanSymbol(row.symbol)
      if (sym) held.set(sym, String(row.name ?? sym))
    }
  } catch {
    // Non-fatal: position lookup is only for held-stock notifications.
  }
  return held
}

/**
 * Internal helper: load ALL active `finlab.delisting_announcements` rows (both confirmed
 * delistings and SA #3 temporary pending OTC buy-blocks) keyed by `${symbol}:${announcementDate}`.
 * Seeks (source, active) index. A failed read throws: without the current rows a confirmed notice could be
 * overwritten as undecided, so the whole refresh must fail and retry.
 */
async function loadActiveDelistingRestrictionStates(
  env: Bindings,
): Promise<Map<string, { symbol: string; announcementDate: string; classification: string; classificationReason: string }>> {
  const out = new Map<string, { symbol: string; announcementDate: string; classification: string; classificationReason: string }>()
  const marketDb = databaseForDataDomain(env, 'market')
  if (!marketDb || typeof (marketDb as { prepare?: unknown }).prepare !== 'function') return out
  const { results } = await marketDb.prepare(`
    SELECT symbol, start_date, source_date, lineage_json
      FROM canonical_trading_restrictions
     WHERE source = ?
       AND active = 1
       AND restriction_type = 'delisting'
  `).bind(DELISTING_RESTRICTION_SOURCE).all<{
    symbol: string | null
    start_date: string | null
    source_date: string | null
    lineage_json: string | null
  }>()
  for (const row of results ?? []) {
    const symbol = cleanSymbol(row.symbol)
    if (!symbol) continue
    let lineage: Record<string, unknown> | null = null
    if (row.lineage_json) {
      try {
        const parsed = JSON.parse(row.lineage_json)
        if (parsed && typeof parsed === 'object' && !Array.isArray(parsed)) {
          lineage = parsed as Record<string, unknown>
        }
      } catch {
        lineage = null
      }
    }
    const announcementDate = normalizeIsoDate(lineage?.announcement_date ?? row.start_date ?? row.source_date)
    if (!announcementDate) continue
    const classification = typeof lineage?.classification === 'string' && lineage.classification
      ? lineage.classification
      : 'confirmed_delisting'
    const classificationReason = typeof lineage?.classification_reason === 'string'
      ? lineage.classification_reason
      : ''
    out.set(`${symbol}:${announcementDate}`, { symbol, announcementDate, classification, classificationReason })
  }
  return out
}

/**
 * Single writer for `source = 'finlab.delisting_announcements'` rows in
 * `canonical_trading_restrictions` (restriction_type = 'delisting').
 *
 * - Writes `confirmed_delisting` records as buy-block + auto-sell eligible (SPEC §B.2/§B.3).
 * - Writes undecided OTC `ambiguous_notify_only` records as temporary buy-block only (SA #3:
 *   `temporary_buy_block: true`, `auto_sell_eligible: false`), automatically deactivated (`active=0`)
 *   when a later refresh resolves them as `excluded_transfer` or `excluded_rename_or_ticker_change`.
 * - Never writes transfers or renames/ticker changes as active delisting blocks.
 * - On fetch/write failure: preserves existing D1 rows, alerts once per tradeDate,
 *   and returns `{ ok: false }` without halting trading (SPEC §B.6).
 */
export async function refreshDelistingAnnouncements(
  env: Bindings,
  tradeDate: string,
  options?: DelistingFetchOptions,
): Promise<DelistingRefreshResult> {
  const nowIso = paperExecutionDate().toISOString()
  const prior = await env.KV?.get(DELISTING_REFRESH_STATUS_KEY, 'json').catch(() => null) as DelistingRefreshStatus | null
  const fetchOpts: DelistingFetchOptions = {
    controllerUrl: options?.controllerUrl ?? env.ML_CONTROLLER_URL,
    controllerSecret: options?.controllerSecret ?? env.ML_CONTROLLER_SECRET,
    sinceDate: options?.sinceDate ?? isoDateDaysAgo(tradeDate, DELISTING_LOOKBACK_DAYS),
    timeoutMs: options?.timeoutMs,
    fetcher: options?.fetcher,
  }
  try {
    const response = await fetchFinLabDelistingAnnouncements(fetchOpts)
    const confirmed: ClassifiedDelistingAnnouncement[] = []
    const excludedTransfers: ClassifiedDelistingAnnouncement[] = []
    const excludedRenames: ClassifiedDelistingAnnouncement[] = []
    const ambiguous: ClassifiedDelistingAnnouncement[] = []

    // Re-classify defensively so upstream drift can never bypass exclusion rules.
    const notices = resolveDelistingNoticeDuplicates(
      response.announcements.map((rawRow) => classifyDelistingAnnouncement(rawRow)).filter((row) => Boolean(row.symbol)),
    )
    // SA 12/29 (2-case rule): ambiguous delisting+revoke notices NEVER auto-unblock or cancel earlier
    // delistings; instead they pause auto-sell while latest, keep buy-block active, and remind daily.
    const latestNoticeDateBySymbol = new Map<string, string>()
    for (const row of notices) {
      if (row.announcementDate && row.announcementDate > (latestNoticeDateBySymbol.get(row.symbol) ?? '')) {
        latestNoticeDateBySymbol.set(row.symbol, row.announcementDate)
      }
      if (row.classification === 'confirmed_delisting' && row.announcementDate) {
        confirmed.push(row)
      } else if (row.classification === 'excluded_transfer') {
        excludedTransfers.push(row)
      } else if (row.classification === 'excluded_rename_or_ticker_change') {
        excludedRenames.push(row)
      } else {
        ambiguous.push(row)
      }
    }

    const marketDb = databaseForDataDomain(env, 'market')
    const statements: D1PreparedStatement[] = []
    // Load ALL existing active rows (confirmed + SA #3 temporary pending buy-blocks) so a notice
    // resolved later as transfer/rename automatically lifts its buy-block (`active=0`).
    // "Registry unavailable" says nothing about an already-confirmed notice, so it never downgrades it.
    const existingActive = await loadActiveDelistingRestrictionStates(env)
    const rowsToWrite: Array<{ row: ClassifiedDelistingAnnouncement; active: 0 | 1; temporaryBuyBlock: boolean }> = []
    for (const row of confirmed) {
      rowsToWrite.push({ row, active: 1, temporaryBuyBlock: false })
    }
    for (const row of ambiguous) {
      if (!row.announcementDate) continue
      const key = `${row.symbol}:${row.announcementDate}`
      const priorState = existingActive.get(key)
      if (row.classificationReason === 'otc_transfer_registry_unavailable' && priorState?.classification === 'confirmed_delisting') {
        // Registry outage says nothing about an already-confirmed notice: keep earlier confirmed decision.
        continue
      }
      if (isTemporaryDelistingBuyBlockCandidate(row)) {
        // SA #3 + SA 12/29: undecided OTC or ambiguous delisting+revoke notice temporarily buy-blocks without enabling auto-sell.
        rowsToWrite.push({ row, active: 1, temporaryBuyBlock: true })
      } else if (priorState && row.classificationReason !== 'otc_transfer_registry_unavailable') {
        rowsToWrite.push({ row, active: 0, temporaryBuyBlock: false })
      }
    }
    for (const row of [...excludedTransfers, ...excludedRenames]) {
      if (!row.announcementDate) continue
      const key = `${row.symbol}:${row.announcementDate}`
      if (existingActive.has(key)) {
        rowsToWrite.push({ row, active: 0, temporaryBuyBlock: false })
      }
    }
    // Mirror post-refresh active state so notification wording stays 100% consistent with auto-sell pause/resume.
    const postRefreshState = new Map(existingActive)
    for (const { row, active } of rowsToWrite) {
      if (!row.announcementDate) continue
      const key = `${row.symbol}:${row.announcementDate}`
      if (active === 1) {
        postRefreshState.set(key, {
          symbol: row.symbol,
          announcementDate: row.announcementDate,
          classification: row.classification,
          classificationReason: row.classificationReason,
        })
      } else {
        postRefreshState.delete(key)
      }
    }
    const latestAmbiguousRevokeDateBySymbol = new Map<string, string>()
    const hasConfirmedBySymbol = new Set<string>()
    for (const state of postRefreshState.values()) {
      if (state.classification === 'confirmed_delisting') {
        hasConfirmedBySymbol.add(state.symbol)
      } else if (
        state.classificationReason === DELISTING_REVOKE_AMBIGUOUS_REASON
        && state.announcementDate > (latestAmbiguousRevokeDateBySymbol.get(state.symbol) ?? '')
      ) {
        latestAmbiguousRevokeDateBySymbol.set(state.symbol, state.announcementDate)
      }
    }
    for (const { row, active, temporaryBuyBlock } of rowsToWrite) {
      const marketSegment = row.market === 'OTC' ? 'OTC' : 'LISTED'
      const titlePrefix = temporaryBuyBlock ? 'delisting_pending' : 'delisting'
      const title = `${titlePrefix}:${row.symbol}:${row.subject}`.slice(0, 240)
      const lineage = JSON.stringify({
        schema_version: 'delisting-announcement-v1',
        source: DELISTING_RESTRICTION_SOURCE,
        source_dataset: row.sourceDataset,
        announcement_date: row.announcementDate,
        termination_date: row.terminationDate,
        classification: row.classification,
        classification_reason: row.classificationReason,
        temporary_buy_block: temporaryBuyBlock,
        auto_sell_eligible: active === 1 && row.classification === 'confirmed_delisting',
        market: row.market,
        subject: row.subject.slice(0, 400),
      })
      statements.push(prepareUpsertCanonicalRestriction(marketDb, {
        symbol: row.symbol,
        restrictionType: 'delisting',
        marketSegment,
        startDate: row.announcementDate!,
        // The block and the auto-sell both end with the listing, so a code that is listed again later is not affected.
        endDate: row.terminationDate,
        source: DELISTING_RESTRICTION_SOURCE,
        sourceDate: row.announcementDate!,
        title,
        sourceUrl: DELISTING_SOURCE_URL,
        lineageJson: lineage,
        active,
      }))
    }

    for (let i = 0; i < statements.length; i += 50) {
      await marketDb.batch(statements.slice(i, i + 50))
    }

    const statusPayload: DelistingRefreshStatus = {
      status: 'success',
      trade_date: tradeDate,
      checked_at: nowIso,
      confirmed_count: confirmed.length,
      excluded_transfer_count: excludedTransfers.length,
      excluded_rename_count: excludedRenames.length,
      ambiguous_count: ambiguous.length,
      last_success_at: nowIso,
      last_success_date: tradeDate,
      error: null,
    }
    await env.KV.put(DELISTING_REFRESH_STATUS_KEY, JSON.stringify(statusPayload), { expirationTtl: OFFICIAL_KV_LIST_TTL_SECONDS })

    // SA #2 (12/28): Read toggle status once; malformed format pauses auto-sell and alerts same day.
    const delistingToggle = await readDelistingAutoSellConfig(env.KV)
    if (delistingToggle.malformed) {
      await notifyDelistingConfigMalformedOnce(
        env,
        tradeDate,
        delistingToggle.malformedReason ?? 'delistingAutoSell malformed',
      )
    }

    // SPEC §B.2 & §B.5 + SA #3 + SA 12/29: notify held positions on confirmed announcement OR ambiguous/rename notice.
    const heldMap = await readHeldPositionNames(env)
    if (heldMap.size > 0) {
      for (const row of confirmed) {
        if (!heldMap.has(row.symbol)) continue
        // SA 12/29 (CR r5 必修 3): when a newer-or-same-day ambiguous delisting+revoke notice pauses auto-sell,
        // do NOT emit a contradictory "planned auto-sell" notice for the paused earlier confirmed delisting.
        const latestAmbiguousRevoke = latestAmbiguousRevokeDateBySymbol.get(row.symbol)
        if (latestAmbiguousRevoke && latestAmbiguousRevoke >= row.announcementDate!) continue
        const name = heldMap.get(row.symbol)!
        const plannedSellDate = await resolvePlannedDelistingSellDate(env.KV, {
          announcementDate: row.announcementDate!,
          terminationDate: row.terminationDate,
          currentTradeDate: tradeDate,
        })
        await notifyDelistingEventOnce(env, {
          symbol: row.symbol,
          name,
          eventType: 'announced',
          tradeDate: row.announcementDate!,
          ttlSeconds: DELISTING_ANNOUNCED_NOTIFY_TTL_SECONDS,
          level: 'warn',
          message: formatDelistingAnnouncedMessage({
            symbol: row.symbol,
            name,
            announcementDate: row.announcementDate!,
            terminationDate: row.terminationDate,
            subject: row.subject,
            plannedSellDate,
            autoSellEnabled: delistingToggle.values.enabled,
            configMalformed: delistingToggle.malformed,
          }),
          meta: {
            announcement_date: row.announcementDate,
            termination_date: row.terminationDate,
            planned_sell_date: plannedSellDate,
            subject: row.subject.slice(0, 140),
            classification: row.classification,
            auto_sell_enabled: delistingToggle.values.enabled,
            config_malformed: delistingToggle.malformed,
          },
        })
      }
      for (const row of [...excludedRenames, ...ambiguous]) {
        if (!heldMap.has(row.symbol)) continue
        const isAmbiguousRevoke = row.classificationReason === DELISTING_REVOKE_AMBIGUOUS_REASON
        if (isAmbiguousRevoke) {
          // SA 12/29: remind once per trading day until a newer announcement arrives or termination passes.
          if (row.terminationDate && row.terminationDate < tradeDate) continue
          const latestDate = latestNoticeDateBySymbol.get(row.symbol)
          if (latestDate && row.announcementDate && latestDate > row.announcementDate) continue
        }
        const name = heldMap.get(row.symbol)!
        const label = row.classification === 'excluded_rename_or_ticker_change'
          ? '更名／換代號（不自動賣出）'
          : isAmbiguousRevoke
            ? (hasConfirmedBySymbol.has(row.symbol)
                ? '下市與撤銷字樣並存、無法判定（維持擋買、已暫停自動賣出，請人工確認）'
                : '下市與撤銷字樣並存、無法判定（維持擋買、不自動賣出，請人工確認）')
          : isTemporaryDelistingBuyBlockCandidate(row)
            ? '無法確認是否真下市（已暫時擋買、不自動賣出）'
            : '無法確認是否真下市（僅通知、不自動賣出）'
        await notifyDelistingEventOnce(env, {
          symbol: row.symbol,
          name,
          eventType: 'ambiguous_or_excluded',
          tradeDate: isAmbiguousRevoke ? tradeDate : (row.announcementDate ?? tradeDate),
          ttlSeconds: isAmbiguousRevoke ? DELISTING_NOTIFY_TTL_SECONDS : DELISTING_ANNOUNCED_NOTIFY_TTL_SECONDS,
          level: isAmbiguousRevoke ? 'warn' : 'info',
          message: `ℹ️ [下市相關公告提醒] ${name}(${row.symbol}) 歸類為「${label}」，系統不會自動賣出，請人工確認。公告日 ${row.announcementDate ?? '未知'}，主旨：${row.subject.slice(0, 140)}`,
          meta: {
            announcement_date: row.announcementDate,
            termination_date: row.terminationDate,
            classification: row.classification,
            classification_reason: row.classificationReason,
          },
        })
      }
    }

    return {
      ok: true,
      confirmedCount: confirmed.length,
      excludedTransferCount: excludedTransfers.length,
      excludedRenameCount: excludedRenames.length,
      ambiguousCount: ambiguous.length,
    }
  } catch (error) {
    const errorMsg = (error instanceof Error ? error.message : String(error)).slice(0, 240)
    console.error(`[TradingRestrictions] delisting announcements refresh failed for ${tradeDate}: ${errorMsg}`)
    const statusPayload: DelistingRefreshStatus = {
      status: 'error',
      trade_date: tradeDate,
      checked_at: nowIso,
      last_success_at: prior?.last_success_at ?? (prior?.status === 'success' ? prior.checked_at : null),
      last_success_date: prior?.last_success_date ?? (prior?.status === 'success' ? prior.trade_date : null),
      error: errorMsg,
    }
    await env.KV?.put(DELISTING_REFRESH_STATUS_KEY, JSON.stringify(statusPayload), { expirationTtl: OFFICIAL_KV_LIST_TTL_SECONDS }).catch(() => undefined)
    await notifyDelistingSourceFailureOnce(env, tradeDate, errorMsg)
    await recordPaperExecutionEvent(env, {
      tradeDate,
      eventType: 'paper_order',
      status: 'warning',
      reason: 'delisting_source_refresh_failed',
      source: 'delisting_auto_sell_v1',
      detail: { trade_date: tradeDate, error: errorMsg, fail_open: true },
    }).catch(() => undefined)
    return {
      ok: false,
      confirmedCount: 0,
      excludedTransferCount: 0,
      excludedRenameCount: 0,
      ambiguousCount: 0,
      error: errorMsg,
    }
  }
}

/**
 * Refresh FinLab delisting announcements if not yet succeeded today (with 5-min failure backoff).
 * Skips silently in private replay scopes or when controller URL is unconfigured.
 */
export async function refreshDelistingAnnouncementsIfStale(
  env: Bindings,
  tradeDate: string,
  options?: DelistingFetchOptions,
): Promise<DelistingRefreshResult> {
  if (scopedPaperAccountId() !== null) {
    return { ok: true, skipped: true, confirmedCount: 0, excludedTransferCount: 0, excludedRenameCount: 0, ambiguousCount: 0 }
  }
  const controllerUrl = options?.controllerUrl ?? env?.ML_CONTROLLER_URL
  if (!controllerUrl || !env?.KV) {
    return { ok: true, skipped: true, confirmedCount: 0, excludedTransferCount: 0, excludedRenameCount: 0, ambiguousCount: 0 }
  }
  const nowMs = paperExecutionNow()
  const status = await env.KV.get(DELISTING_REFRESH_STATUS_KEY, 'json').catch(() => null) as DelistingRefreshStatus | null
  if (status?.status === 'success' && status.trade_date === tradeDate) {
    return {
      ok: true,
      skipped: true,
      confirmedCount: Number(status.confirmed_count ?? 0),
      excludedTransferCount: Number(status.excluded_transfer_count ?? 0),
      excludedRenameCount: Number(status.excluded_rename_count ?? 0),
      ambiguousCount: Number(status.ambiguous_count ?? 0),
    }
  }
  if (status?.status === 'error' && status.trade_date === tradeDate && status.checked_at) {
    const failedAtMs = Date.parse(status.checked_at)
    if (Number.isFinite(failedAtMs) && nowMs - failedAtMs < DELISTING_SOURCE_FAILURE_BACKOFF_MS) {
      return { ok: false, skipped: true, confirmedCount: 0, excludedTransferCount: 0, excludedRenameCount: 0, ambiguousCount: 0, error: status.error ?? 'backoff' }
    }
  }
  return refreshDelistingAnnouncements(env, tradeDate, options)
}

/**
 * Confirmed notices written by `refreshDelistingAnnouncements`, one decision per symbol. Only that source is
 * classified, so only it may drive an auto-sell. The latest notice owns the termination date (a delisting can be
 * postponed or brought forward); the sale stays due from the earliest notice that is still running.
 * Seeks (source, active) or the symbol key: without the source filter this walks every active attention row each minute.
 */
async function readConfirmedDelistings(
  env: Bindings,
  tradeDate: string,
  symbols: readonly string[] | null,
): Promise<{ active: Map<string, ActiveDelistingRecord>; expired: Map<string, ActiveDelistingRecord> }> {
  const active = new Map<string, ActiveDelistingRecord>()
  const expired = new Map<string, ActiveDelistingRecord>()
  const marketDb = databaseForDataDomain(env, 'market')
  if (!marketDb || typeof (marketDb as { prepare?: unknown }).prepare !== 'function') return { active, expired }
  const { results } = await marketDb.prepare(`
    SELECT symbol, market_segment, start_date, end_date, source, source_date, title, lineage_json
      FROM canonical_trading_restrictions
     WHERE source = ?
       AND active = 1
       AND restriction_type = 'delisting'
       AND (start_date IS NULL OR start_date <= ?)
       ${symbols ? `AND symbol IN (${symbols.map(() => '?').join(',')})` : ''}
  `).bind(DELISTING_RESTRICTION_SOURCE, tradeDate, ...(symbols ?? [])).all<{
    symbol: string | null
    market_segment: string | null
    start_date: string | null
    end_date: string | null
    source: string | null
    source_date: string | null
    title: string | null
    lineage_json: string | null
  }>()
  const notices = new Map<string, ActiveDelistingRecord[]>()
  const latestAmbiguousRevokeBySymbol = new Map<string, string>()
  for (const row of results ?? []) {
    const symbol = cleanSymbol(row.symbol)
    if (!symbol) continue
    let lineage: Record<string, unknown> | null = null
    if (row.lineage_json) {
      try {
        const parsed = JSON.parse(row.lineage_json)
        if (parsed && typeof parsed === 'object' && !Array.isArray(parsed)) {
          lineage = parsed as Record<string, unknown>
        }
      } catch {
        lineage = null
      }
    }
    const announcementDate = normalizeIsoDate(lineage?.announcement_date ?? row.start_date ?? row.source_date)
    if (!announcementDate) continue
    if (lineage?.classification_reason === DELISTING_REVOKE_AMBIGUOUS_REASON) {
      if (announcementDate > (latestAmbiguousRevokeBySymbol.get(symbol) ?? '')) {
        latestAmbiguousRevokeBySymbol.set(symbol, announcementDate)
      }
      continue
    }
    if (lineage?.classification && lineage.classification !== 'confirmed_delisting') continue
    notices.set(symbol, [...(notices.get(symbol) ?? []), {
      symbol,
      announcementDate,
      terminationDate: normalizeIsoDate(lineage?.termination_date ?? row.end_date),
      market: normalizeDelistingMarket(lineage?.market ?? row.market_segment),
      subject: String(lineage?.subject ?? row.title ?? '').trim(),
      source: String(row.source ?? DELISTING_RESTRICTION_SOURCE),
    }])
  }
  for (const [symbol, rows] of notices) {
    rows.sort((a, b) => a.announcementDate.localeCompare(b.announcementDate))
    const latest = rows[rows.length - 1]
    const latestAmbiguousRevoke = latestAmbiguousRevokeBySymbol.get(symbol)
    // SA 12/29 (CR r5 必修 3): when the latest notice is ambiguous delisting+revoke,
    // pause auto-sell while preserving earlier confirmed rows and the buy-block;
    // resume only once a strictly newer confirmed_delisting arrives.
    if (latestAmbiguousRevoke && latestAmbiguousRevoke >= latest.announcementDate) continue
    const effectiveRows = latestAmbiguousRevoke
      ? rows.filter((row) => row.announcementDate > latestAmbiguousRevoke)
      : rows
    if (latest.terminationDate && latest.terminationDate < tradeDate) expired.set(symbol, latest)
    else {
      const running = effectiveRows.find((row) => !row.terminationDate || row.terminationDate >= tradeDate)!
      active.set(symbol, { ...latest, announcementDate: running.announcementDate })
    }
  }
  return { active, expired }
}

/** Never throws: a failed read alerts once a day and returns an empty map so other holdings still run. */
export async function loadActiveDelistingAnnouncements(
  env: Bindings,
  tradeDate: string,
): Promise<Map<string, ActiveDelistingRecord>> {
  try {
    return (await readConfirmedDelistings(env, tradeDate, null)).active
  } catch (error) {
    console.error('[TradingRestrictions] canonical delisting read failed:', error)
    await notifyDelistingSourceFailureOnce(env, tradeDate, error instanceof Error ? error.message : String(error), 'restriction_read')
    return new Map()
  }
}

/**
 * SA #2: confirmed delistings of the held symbols whose termination date has passed, so the exit path can stop
 * daily sell retries and emit a single manual-intervention alert while keeping the holding intact. Never throws.
 */
export async function loadExpiredDelistingAnnouncementsForSymbols(
  env: Bindings,
  tradeDate: string,
  symbols: readonly string[],
): Promise<Map<string, ActiveDelistingRecord>> {
  const cleanedSymbols = [...new Set(symbols.map((s) => cleanSymbol(s)).filter(Boolean))]
  if (cleanedSymbols.length === 0) return new Map()
  try {
    return (await readConfirmedDelistings(env, tradeDate, cleanedSymbols)).expired
  } catch (error) {
    console.warn('[TradingRestrictions] expired delisting read failed:', error)
    return new Map()
  }
}
