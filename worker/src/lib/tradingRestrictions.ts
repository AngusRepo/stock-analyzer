import { paperAccountId, paperExecutionDate, paperExecutionNow, paperExecutionSleep } from './paperExecutionScope'
import { databaseForDataDomain, databaseForTable } from './dataDomainRegistry'
import { paperDomainDatabase } from './paperDomainDatabase'
import { twToday } from './dateUtils'
import { recordPaperExecutionEvent } from './paperExecutionEvents'
import { sendDiscordNotification } from './discordWebhook'
import { listRecentTradingDays } from './l4UnfillableFeedback'
import {
  isPastPremarketRestrictionsDeadline,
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
  hardSourcesBySymbol: Record<string, string[]>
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
  if (status.promotionEligible) return
  if (status.evidenceMode === 'historical_replay') {
    throw new Error(
      `trading_restriction_pit_authority_blocked:run_date=${tradeDate}:authority=${status.authority}:completeness=${status.completeness}:reason=${status.reason ?? 'unknown'}`,
    )
  }
  throw new Error(
    `trading_restriction_evidence_incomplete:run_date=${tradeDate}:authority=${status.authority}:completeness=${status.completeness}:reason=${status.reason ?? 'unknown'}`,
  )
}

/** SPEC §F.2: live new-buy gates require complete D1 restriction evidence (official HTTP refresh failure
 * with a valid prior D1 snapshot still yields completeness === 'COMPLETE' and only warns). */
export function isTradingRestrictionEvidenceComplete(
  status: TradingRestrictionEvidenceStatus | null | undefined,
): boolean {
  return Boolean(status && status.completeness === 'COMPLETE')
}

export async function notifyTradingRestrictionEvidenceIncomplete(
  env: Partial<Bindings>,
  tradeDate: string,
  caller: string,
  reason: string,
  completeness: string = 'READ_ERROR',
): Promise<void> {
  const detailReason = String(reason || 'unknown').slice(0, 240)
  console.error(
    `[TradingRestrictions] ${caller} fail-closed buy halt (${tradeDate}): completeness=${completeness} reason=${detailReason}`,
  )
  await recordPaperExecutionEvent(env as Bindings, {
    tradeDate,
    side: 'buy',
    eventType: 'paper_order',
    status: 'warning',
    reason: 'trading_restrictions_unavailable',
    source: caller,
    detail: { trade_date: tradeDate, caller, completeness, reason: detailReason },
  }).catch(() => {})
  const dedupKey = `paper:alert:trading_restrictions_unavailable:${tradeDate}:${caller}`
  let shouldSend = true
  if (env.KV) {
    try {
      shouldSend = !(await env.KV.get(dedupKey))
    } catch {
      // KV unavailable: best-effort send alert anyway.
    }
  }
  if (shouldSend) {
    const sent = await sendDiscordNotification(
      env.DISCORD_WEBHOOK_URL,
      `⚠️ [風控] 停牌／下市名單讀取失敗或不完整，本輪暫停新買（${tradeDate} / ${caller}）：completeness=${completeness} ${detailReason}`,
    )
    // Dedup only a delivered alert, so a failed webhook is retried next round.
    if (sent) await env.KV?.put(dedupKey, detailReason, { expirationTtl: 86400 }).catch(() => {})
  }
}

export const PREMARKET_RESTRICTIONS_HALT_REASON = 'trading_restrictions_unavailable_deadline'
export const PREMARKET_RESTRICTIONS_HALT_LABEL = '停牌名單讀不到，今天停買'
export const PREMARKET_RESTRICTIONS_DEADLINE_RETRY_ATTEMPTS = 3
export const PREMARKET_RESTRICTIONS_DEADLINE_RETRY_DELAY_MS = 5_000

export interface PremarketRestrictionsHaltRun {
  run_id: number
  date: string
  triggered_at: string | null
  reason: string
  label: string
}

export async function readPremarketRestrictionsDeadlineState(
  kv: KVNamespace | undefined,
  tradeDate: string,
  nowMs: number = paperExecutionNow(),
): Promise<{ past: boolean; deadlineTw: string; deadlineMs: number }> {
  const rawCfg = kv
    ? await kv.get('trading:config', 'json').catch(() => null) as Pick<TradingConfig, 'premarket'> | null
    : null
  return isPastPremarketRestrictionsDeadline(tradeDate, nowMs, rawCfg)
}

/**
 * Card #1018 SA 12/29 #1: today's restriction-deadline buy-halt state lives ONLY in D1
 * `pending_buy_runs` (status='halted', error_message='trading_restrictions_unavailable_deadline'),
 * never in KV (KV holds alert dedup only). Critical premarket paths let D1 errors propagate;
 * display routes may catch and treat as absent.
 */
export async function readPremarketRestrictionsHaltRun(
  env: Pick<Bindings, 'DB'> & Partial<Bindings>,
  date: string,
): Promise<PremarketRestrictionsHaltRun | null> {
  const row = await databaseForTable(env as Bindings, 'pending_buy_runs').prepare(
    `SELECT id, trade_date, status, error_message, created_at, updated_at
       FROM pending_buy_runs
      WHERE trade_date = ? AND status != 'superseded'
      ORDER BY id DESC
      LIMIT 1`,
  ).bind(date).first<{
    id: number
    trade_date: string
    status: string
    error_message: string | null
    created_at: string | null
    updated_at: string | null
  }>()
  if (!row || row.status !== 'halted' || row.error_message !== PREMARKET_RESTRICTIONS_HALT_REASON) {
    return null
  }
  return {
    run_id: Number(row.id),
    date: row.trade_date,
    triggered_at: row.updated_at ?? row.created_at ?? null,
    reason: row.error_message,
    label: PREMARKET_RESTRICTIONS_HALT_LABEL,
  }
}

export interface TradingRestrictionLoadFailure {
  reason: string
  completeness: string
}

export interface TradingRestrictionLoadAttemptResult {
  ok: boolean
  policy: TradingRestrictionBuckets | null
  failure: TradingRestrictionLoadFailure | null
  attempts: number
  deadlinePast: boolean
  deadlineTw: string
}

async function loadCompleteRestrictionsOnce(
  env: Bindings,
  tradeDate: string,
): Promise<{
  ok: boolean
  policy: TradingRestrictionBuckets | null
  failure: TradingRestrictionLoadFailure | null
}> {
  try {
    const policy = await loadTradingRestrictionBuckets(env, tradeDate, { refreshOfficialIfStale: false })
    if (isTradingRestrictionEvidenceComplete(policy.evidenceStatus)) {
      return { ok: true, policy, failure: null }
    }
    return {
      ok: false,
      policy: null,
      failure: {
        reason: policy.evidenceStatus.reason ?? policy.evidenceStatus.completeness,
        completeness: policy.evidenceStatus.completeness,
      },
    }
  } catch (error) {
    return {
      ok: false,
      policy: null,
      failure: {
        reason: error instanceof Error ? error.message : String(error),
        completeness: 'READ_ERROR',
      },
    }
  }
}

/**
 * Card #1018 SA 12/29 #3: after the initial restriction read fails past the configured deadline,
 * retry within the same check (3 reads total, 5 seconds apart) so a transient D1 glitch does not
 * halt the whole day. Returns immediately on the first COMPLETE read.
 */
export async function retryTradingRestrictionBucketsPastDeadline(
  env: Bindings,
  tradeDate: string,
  initialFailure: TradingRestrictionLoadFailure,
  options?: { totalAttempts?: number; delayMs?: number },
): Promise<{
  ok: boolean
  policy: TradingRestrictionBuckets | null
  failure: TradingRestrictionLoadFailure | null
  attempts: number
}> {
  const totalAttempts = Math.max(1, options?.totalAttempts ?? PREMARKET_RESTRICTIONS_DEADLINE_RETRY_ATTEMPTS)
  const delayMs = Math.max(0, options?.delayMs ?? PREMARKET_RESTRICTIONS_DEADLINE_RETRY_DELAY_MS)
  let lastFailure = initialFailure
  for (let attempt = 2; attempt <= totalAttempts; attempt += 1) {
    await paperExecutionSleep(delayMs)
    const next = await loadCompleteRestrictionsOnce(env, tradeDate)
    if (next.ok && next.policy) return { ok: true, policy: next.policy, failure: null, attempts: attempt }
    if (next.failure) lastFailure = next.failure
  }
  return { ok: false, policy: null, failure: lastFailure, attempts: totalAttempts }
}

export async function loadTradingRestrictionBucketsWithDeadlineRetry(
  env: Bindings,
  tradeDate: string,
  options?: { allowDeadlineRetry?: boolean; totalAttempts?: number; delayMs?: number },
): Promise<TradingRestrictionLoadAttemptResult> {
  const first = await loadCompleteRestrictionsOnce(env, tradeDate)
  if (first.ok && first.policy) {
    return { ok: true, policy: first.policy, failure: null, attempts: 1, deadlinePast: false, deadlineTw: '08:30' }
  }
  const initialFailure = first.failure ?? { reason: 'incomplete', completeness: 'READ_ERROR' }
  const allowDeadlineRetry = options?.allowDeadlineRetry ?? false
  const deadlineState = allowDeadlineRetry
    ? await readPremarketRestrictionsDeadlineState(env.KV, tradeDate, paperExecutionNow())
    : { past: false, deadlineTw: '08:30', deadlineMs: Number.NaN }
  if (!allowDeadlineRetry || !deadlineState.past) {
    return {
      ok: false,
      policy: null,
      failure: initialFailure,
      attempts: 1,
      deadlinePast: false,
      deadlineTw: deadlineState.deadlineTw,
    }
  }
  const retried = await retryTradingRestrictionBucketsPastDeadline(env, tradeDate, initialFailure, options)
  if (retried.ok && retried.policy) {
    return {
      ok: true,
      policy: retried.policy,
      failure: null,
      attempts: retried.attempts,
      deadlinePast: true,
      deadlineTw: deadlineState.deadlineTw,
    }
  }
  return {
    ok: false,
    policy: null,
    failure: retried.failure ?? initialFailure,
    attempts: retried.attempts,
    deadlinePast: true,
    deadlineTw: deadlineState.deadlineTw,
  }
}

/**
 * Card #1018 SA 12/29 #1/#2: emit the once-per-day Discord alert and execution warning ONLY AFTER
 * today's `halted` row has been durably persisted in D1 `pending_buy_runs`. KV is used solely
 * for Discord alert deduplication (`paper:alert:premarket_restrictions_deadline_halt:<date>`).
 */
export async function notifyPremarketRestrictionsDeadlineHalt(
  env: Partial<Bindings>,
  params: {
    date: string
    deadlineTw: string
    caller: string
    reason: string
    completeness?: string
  },
): Promise<{ alerted: boolean }> {
  const detailReason = String(params.reason || 'unknown').slice(0, 240)
  const completeness = params.completeness ?? 'READ_ERROR'
  console.error(
    `[TradingRestrictions] ${params.caller} deadline buy-halt (${params.date}, deadline=${params.deadlineTw}): completeness=${completeness} reason=${detailReason}`,
  )
  await recordPaperExecutionEvent(env as Bindings, {
    tradeDate: params.date,
    side: 'buy',
    eventType: 'paper_order',
    status: 'warning',
    reason: 'premarket_restrictions_deadline_buy_halt',
    source: params.caller,
    detail: {
      trade_date: params.date,
      deadline_tw: params.deadlineTw,
      caller: params.caller,
      completeness,
      reason: detailReason,
      label: PREMARKET_RESTRICTIONS_HALT_LABEL,
    },
  }).catch(() => {})
  const dedupKey = `paper:alert:premarket_restrictions_deadline_halt:${params.date}`
  let shouldSend = true
  if (env.KV) {
    try {
      shouldSend = !(await env.KV.get(dedupKey))
    } catch {
      // KV unavailable: best-effort send alert anyway.
    }
  }
  let alerted = false
  if (shouldSend) {
    const sent = await sendDiscordNotification(
      env.DISCORD_WEBHOOK_URL,
      `⚠️ [盤前停買] ${params.date} 超過停牌／處置名單等待期限（${params.deadlineTw}）仍無法讀取（${completeness}），今日當成停買處理：照常出計畫、新買歸零、賣出照計畫執行（${detailReason}）`,
    )
    if (sent) {
      alerted = true
      await env.KV?.put(dedupKey, detailReason, { expirationTtl: 86400 }).catch(() => {})
    }
  }
  return { alerted }
}

export interface KvRestrictionFallbackFreshness {
  valid: boolean
  snapshotDate: string | null
  reason: string | null
}

const KV_SNAPSHOT_ISO_DATE_RE = /^\d{4}-\d{2}-\d{2}$/

/**
 * SA #3 (Card #1018): Night screener may continue with the prior KV restriction snapshot when D1 is
 * unreadable ONLY if a valid KV snapshot exists AND its verified date is >= previous trading day.
 * Missing or stale (< prevTradingDay) KV snapshots remain rejected so night screener enters backfill.
 */
export async function evaluateKvRestrictionFallbackFreshness(
  kv: KVNamespace | undefined,
  prevTradingDay: string,
): Promise<KvRestrictionFallbackFreshness> {
  if (!kv) return { valid: false, snapshotDate: null, reason: 'kv_binding_missing' }
  const [punishedRaw, tpexPunishedRaw, listDatesRaw, refreshStatusRaw] = await Promise.all([
    kv.get('market:punished_stocks', 'json').catch(() => null),
    kv.get('market:tpex_punished_stocks', 'json').catch(() => null),
    kv.get(OFFICIAL_KV_SNAPSHOT_DATE_KEY, 'json').catch(() => null),
    kv.get(OFFICIAL_RESTRICTION_REFRESH_STATUS_KEY, 'json').catch(() => null),
  ])
  // Both boards' disposition lists are the hard blocks; one missing list is not a complete fallback.
  if (!Array.isArray(punishedRaw) || !Array.isArray(tpexPunishedRaw)) {
    return { valid: false, snapshotDate: null, reason: 'kv_snapshot_missing' }
  }
  // Only the dates the lists themselves were written on count. A COMPLETE screener summary or a refresh of the halt
  // feeds says nothing about how old these KV lists are. The older board decides.
  const listDate = (source: OfficialRestrictionSource): string | null => {
    const dates = [listDatesRaw, refreshStatusRaw]
      .map((raw) => (raw as { source_dates?: Record<string, unknown> } | null)?.source_dates?.[source])
      .filter((value): value is string => typeof value === 'string' && KV_SNAPSHOT_ISO_DATE_RE.test(value))
      .sort()
    return dates.length ? dates[dates.length - 1] : null
  }
  const twseDate = listDate('official.twse_punish')
  const tpexDate = listDate('official.tpex_punish')
  if (!twseDate || !tpexDate) return { valid: false, snapshotDate: null, reason: 'kv_snapshot_date_missing' }
  const snapshotDate = twseDate <= tpexDate ? twseDate : tpexDate
  if (snapshotDate < prevTradingDay) {
    return {
      valid: false,
      snapshotDate,
      reason: `kv_snapshot_stale:got=${snapshotDate}:min=${prevTradingDay}`,
    }
  }
  return { valid: true, snapshotDate, reason: null }
}

/**
 * SA #3 (Card #1018): Emit warning event and once-per-day Discord alert when night screener continues
 * using a recent KV restriction snapshot after D1 read failure. Dedup written ONLY after webhook succeeds.
 */
export async function notifyScreenerRestrictionKvFallback(
  env: Partial<Bindings>,
  runDate: string,
  snapshotDate: string,
  prevTradingDay: string,
  reason: string,
): Promise<boolean> {
  const detailReason = String(reason || 'd1_unreadable').slice(0, 240)
  console.warn(
    `[TradingRestrictions] market_screener using KV restriction fallback (${runDate}): snapshotDate=${snapshotDate} prevTradingDay=${prevTradingDay} reason=${detailReason}`,
  )
  await recordPaperExecutionEvent(env as Bindings, {
    tradeDate: runDate,
    side: 'buy',
    eventType: 'paper_order',
    status: 'warning',
    reason: 'screener_restriction_kv_fallback',
    source: 'market_screener_l0',
    detail: { trade_date: runDate, snapshot_date: snapshotDate, prev_trading_day: prevTradingDay, reason: detailReason },
  }).catch(() => {})
  const dedupKey = `alert:screener_restriction_kv_fallback:${runDate}`
  let shouldSend = true
  if (env.KV) {
    try {
      shouldSend = !(await env.KV.get(dedupKey))
    } catch {
      // KV unavailable: best-effort send alert anyway.
    }
  }
  if (!shouldSend) return false
  const sent = await sendDiscordNotification(
    env.DISCORD_WEBHOOK_URL,
    `⚠️ [選股備援] ${runDate} 晚間選股讀取停牌／處置名單 D1 失敗，改用 KV 處置名單備援（名單日 ${snapshotDate}，前一交易日 ${prevTradingDay}）繼續選股；停牌／下市不在備援內，由隔天盤前與盤中檢查擋：${detailReason}`,
  )
  if (sent && env.KV) {
    await env.KV.put(dedupKey, `${snapshotDate}:${detailReason}`, { expirationTtl: 86400 }).catch(() => {})
  }
  return sent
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
    return marketDb.prepare(`
      INSERT INTO canonical_trading_restrictions (
        symbol, restriction_type, market_segment, start_date, end_date, source,
        source_date, title, source_url, lineage_json, active, updated_at
      )
      VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 1, CURRENT_TIMESTAMP)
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
      row.symbol,
      type,
      market,
      row.startDate ?? tradeDate,
      snapshotModel ? null : row.endDate,
      source,
      snapshotModel ? tradeDate : (row.announcedDate ?? row.startDate ?? tradeDate),
      `${type}:${row.symbol}${row.detail ? `:${row.detail}` : ''}`.slice(0, 240),
      sourceUrl,
      JSON.stringify(lineagePayload),
    )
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
export const OFFICIAL_KV_SNAPSHOT_DATE_KEY = 'market:trading_restrictions:kv_snapshot_date'
export const OFFICIAL_RESTRICTION_DEFAULT_REFRESH_TTL_MS = 12 * 60 * 60_000
/**
 * Card #973: operational wall-clock cap for premarket official restriction refresh
 * (measured 30d Cloud Run TPEX proxy p50 0.10-0.30s, p95 1.19-2.64s, max 10.81s;
 * paired with 8s per-source cap so >=4s headroom remains for D1/KV writes inside the 12s cap).
 */
export const PREMARKET_OFFICIAL_RESTRICTIONS_TIMEOUT_MS = 12_000
/**
 * Card #973 (CR r1 F1): per-source fetch timeout cap (8s) inside the 12s wall-clock cap,
 * ensuring one stalling source aborts with >=4s left for fast sources and failure-status writes.
 */
export const PREMARKET_OFFICIAL_RESTRICTION_SOURCE_TIMEOUT_MS = 8_000
/**
 * Card #973 (Claude 12/26 ruling): pre-L4 restriction staleness interval (30 min) so a
 * post-midnight evening fetch (e.g. 00:30 TW) never masks the 07:20 TW premarket refresh.
 */
export const PREMARKET_PRE_L4_RESTRICTION_REFRESH_TTL_MS = 30 * 60_000
/**
 * Card #973: post-L4 safety-net re-check TTL in finalizeSinglePlan (1 min) so late-arriving
 * exchange announcements during L4 allocation are still detected while immediate retries skip
 * redundant fetches and the 5-minute per-source failure backoff stays enforced.
 */
export const PREMARKET_POST_L4_RESTRICTION_REFRESH_TTL_MS = 60_000

export interface OfficialRestrictionRefreshStatus {
  status?: string
  trade_date?: string
  source_counts?: Record<string, number>
  source_dates?: Record<string, string>
  source_succeeded_at?: Record<string, string>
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
const OFFICIAL_TIMEOUT_ERROR_RE = /TimeoutError|aborted due to timeout|The operation was aborted|source_timeout:/i
const EMPTY_SYMBOL_SET: ReadonlySet<string> = new Set()

async function findLatestTradedUniverseDate(marketDb: D1Database, tradeDate: string): Promise<string | null> {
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
  return latest?.date ?? null
}

async function tradedUniverse(
  marketDb: D1Database,
  tradeDate: string,
  symbols: Iterable<string>,
  latestDatePromise?: Promise<string | null>,
): Promise<Set<string> | null> {
  const since = isoAddDays(tradeDate, -TRADED_UNIVERSE_LOOKBACK_DAYS)
  const latestDate = await (latestDatePromise ?? findLatestTradedUniverseDate(marketDb, tradeDate))
  if (!latestDate) return null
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

async function runWithSourceTimeout<T>(
  source: OfficialRestrictionSource,
  timeoutMs: number | undefined,
  run: (effectiveTimeoutMs: number | undefined) => Promise<T>,
): Promise<T> {
  if (timeoutMs == null) return run(undefined)
  const boundedTimeoutMs = Math.floor(timeoutMs)
  if (boundedTimeoutMs <= 0) throw new Error(`source_timeout:${source}:0ms`)
  let timer: ReturnType<typeof setTimeout> | undefined
  const work = run(boundedTimeoutMs)
  try {
    const raced = await Promise.race([
      work.then((value) => ({ kind: 'ok' as const, value })),
      new Promise<{ kind: 'timeout' }>((resolve) => {
        timer = setTimeout(() => resolve({ kind: 'timeout' }), boundedTimeoutMs)
      }),
    ])
    if (raced.kind === 'timeout') {
      work.catch(() => {})
      throw new Error(`source_timeout:${source}:${boundedTimeoutMs}ms`)
    }
    return raced.value
  } finally {
    if (timer !== undefined) clearTimeout(timer)
  }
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

/** Date each KV list was last written, kept as long as the lists (refresh_status expires in a day, so it cannot
 * date Friday's lists on Monday). Lists that were not refreshed keep their older date; on a read error nothing is
 * written, so a list can only look older than it is. */
async function recordOfficialKvListDates(kv: KVNamespace, refreshed: Record<string, string>): Promise<void> {
  const written = Object.entries(refreshed).filter(([source]) => OFFICIAL_KV_KEYS[source as OfficialRestrictionSource])
  if (!written.length) return
  try {
    const prior = await kv.get(OFFICIAL_KV_SNAPSHOT_DATE_KEY, 'json') as { source_dates?: Record<string, string> } | null
    await kv.put(OFFICIAL_KV_SNAPSHOT_DATE_KEY, JSON.stringify({
      source_dates: { ...(prior?.source_dates ?? {}), ...Object.fromEntries(written) },
      updated_at: paperExecutionDate().toISOString(),
    }), { expirationTtl: OFFICIAL_KV_LIST_TTL_SECONDS })
  } catch (error) {
    console.warn(`[TradingRestrictions] KV list dates not recorded: ${error instanceof Error ? error.message : String(error)}`)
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
  refreshOptions?: { sources?: readonly OfficialRestrictionSource[]; timeoutMs?: number; fetchDeadlineMs?: number },
): Promise<Record<string, number>> {
  const baseOptions = {
    controllerUrl: env.ML_CONTROLLER_URL,
    controllerSecret: env.ML_CONTROLLER_SECRET,
  }
  const marketDb = databaseForDataDomain(env, 'market')
  const requestedSet = refreshOptions?.sources?.length ? new Set<OfficialRestrictionSource>(refreshOptions.sources) : null
  const requestedSources = OFFICIAL_RESTRICTION_SOURCES.filter((source) => !requestedSet || requestedSet.has(source))
  const wantsHalts = requestedSources.some((source) => HALT_SOURCES.has(source))
  let latestUniverseDatePromise: Promise<string | null> | null = null
  const getLatestUniverseDate = (): Promise<string | null> => {
    if (!latestUniverseDatePromise) {
      latestUniverseDatePromise = findLatestTradedUniverseDate(marketDb, tradeDate)
    }
    return latestUniverseDatePromise
  }
  const haltContextPromise = wantsHalts
    ? (async () => {
        const openSymbolsBySource = new Map<string, Set<string>>()
        const untrackedOpenBySource = new Map<string, Set<string>>()
        let oldestOpenTwseHalt: string | null = null
        // Halts held open in D1: resumption closures target them, and TWTAWU (which filters
        // on the halt date) must reach back to the oldest TWSE one or its resumption is never seen.
        const { results: openHaltRows } = await marketDb.prepare(`
          SELECT source, symbol, start_date
            FROM canonical_trading_restrictions
           WHERE source IN ('official.twse_halt', 'official.tpex_halt')
             AND active = 1
             AND end_date IS NULL
        `).all<{ source: string; symbol: string; start_date: string | null }>()
        const openTraded = openHaltRows?.length
          ? await tradedUniverse(marketDb, tradeDate, openHaltRows.map((row) => row.symbol), getLatestUniverseDate())
          : null
        for (const row of openHaltRows ?? []) {
          const bucket = openTraded && !openTraded.has(row.symbol) ? untrackedOpenBySource : openSymbolsBySource
          if (!bucket.has(row.source)) bucket.set(row.source, new Set())
          bucket.get(row.source)!.add(row.symbol)
          if (bucket !== openSymbolsBySource) continue
          if (row.source === 'official.twse_halt' && row.start_date && (!oldestOpenTwseHalt || row.start_date < oldestOpenTwseHalt)) {
            oldestOpenTwseHalt = row.start_date
          }
        }
        return { openSymbolsBySource, untrackedOpenBySource, oldestOpenTwseHalt }
      })()
    : null
  haltContextPromise?.catch(() => {})

  const computeSourceTimeoutMs = (): number | undefined => {
    if (refreshOptions?.fetchDeadlineMs != null) {
      const remaining = Math.max(0, Math.floor(refreshOptions.fetchDeadlineMs - performance.now()))
      return refreshOptions.timeoutMs != null ? Math.min(Math.floor(refreshOptions.timeoutMs), remaining) : remaining
    }
    return refreshOptions?.timeoutMs != null ? Math.floor(refreshOptions.timeoutMs) : undefined
  }

  type PerSourceOutcome =
    | { source: OfficialRestrictionSource; ok: true; count: number }
    | { source: OfficialRestrictionSource; ok: false; error: string }

  // Serialize D1 batch transactions across sources within one refresh call so concurrent
  // completions never overlap transactions on SQLite/D1, while each source STILL writes
  // immediately upon return without waiting for slower/stalling siblings.
  let d1WriteTail: Promise<void> = Promise.resolve()
  const runSerializedWrite = <T>(fn: () => Promise<T>): Promise<T> => {
    const next = d1WriteTail.then(fn, fn)
    d1WriteTail = next.then(() => undefined, () => undefined)
    return next
  }

  // Card #973 (CR r1 F1): each source writes to D1/KV immediately upon return instead of waiting
  // for slower/stalling siblings, so a stalling source can never drop newly arrived symbols.
  const runSourcePipeline = async (source: OfficialRestrictionSource): Promise<PerSourceOutcome> => {
    let snapshot: OfficialRestrictionSnapshot
    let openSymbols: ReadonlySet<string> = EMPTY_SYMBOL_SET
    let untrackedOpenSymbols: ReadonlySet<string> = EMPTY_SYMBOL_SET
    try {
      if (source === 'official.twse_halt') {
        const haltContext = await haltContextPromise!
        openSymbols = haltContext.openSymbolsBySource.get(source) ?? EMPTY_SYMBOL_SET
        untrackedOpenSymbols = haltContext.untrackedOpenBySource.get(source) ?? EMPTY_SYMBOL_SET
        snapshot = await runWithSourceTimeout(source, computeSourceTimeoutMs(), (effectiveTimeoutMs) =>
          fetchTwseHaltSnapshot(tradeDate, {
            ...baseOptions,
            ...(effectiveTimeoutMs != null ? { timeoutMs: effectiveTimeoutMs } : {}),
          }, haltContext.oldestOpenTwseHalt))
      } else {
        const fetchSnapshot = (effectiveTimeoutMs: number | undefined): Promise<OfficialRestrictionSnapshot> => {
          const sourceOptions = {
            ...baseOptions,
            ...(effectiveTimeoutMs != null ? { timeoutMs: effectiveTimeoutMs } : {}),
          }
          switch (source) {
            case 'official.twse_punish': return fetchTwseDispositionSnapshot(tradeDate, sourceOptions)
            case 'official.twse_notice': return fetchTwseAttentionSnapshot(tradeDate, sourceOptions)
            case 'official.tpex_punish': return fetchTpexDispositionSnapshot(tradeDate, sourceOptions)
            case 'official.tpex_notice': return fetchTpexAttentionSnapshot(tradeDate, sourceOptions)
            case 'official.tpex_halt': return fetchTpexHaltSnapshot(tradeDate, sourceOptions)
          }
        }
        snapshot = await runWithSourceTimeout(source, computeSourceTimeoutMs(), fetchSnapshot)
        if (source === 'official.tpex_halt') {
          const haltContext = await haltContextPromise!
          openSymbols = haltContext.openSymbolsBySource.get(source) ?? EMPTY_SYMBOL_SET
          untrackedOpenSymbols = haltContext.untrackedOpenBySource.get(source) ?? EMPTY_SYMBOL_SET
        }
      }
    } catch (error) {
      return {
        source,
        ok: false,
        error: String(error instanceof Error ? error.message : error).slice(0, 200),
      }
    }
    try {
      if (HALT_SOURCES.has(source) && snapshot.rows.length > 0) {
        const snapshotTraded = await tradedUniverse(
          marketDb,
          tradeDate,
          snapshot.rows.map((row) => row.symbol),
          getLatestUniverseDate(),
        )
        if (snapshotTraded) {
          snapshot = { ...snapshot, rows: snapshot.rows.filter((row) => snapshotTraded.has(row.symbol)) }
        }
      }
      await runSerializedWrite(() => reconcileOfficialRestrictions(env, tradeDate, snapshot, openSymbols, untrackedOpenSymbols))
      const kvKey = OFFICIAL_KV_KEYS[source]
      if (kvKey) await env.KV.put(kvKey, JSON.stringify(kvEntries(snapshot)), { expirationTtl: OFFICIAL_KV_LIST_TTL_SECONDS })
      return { source, ok: true, count: snapshot.rows.length }
    } catch (error) {
      return {
        source,
        ok: false,
        error: `write:${error instanceof Error ? error.message : String(error)}`.slice(0, 200),
      }
    }
  }

  const outcomes = await Promise.all(requestedSources.map(runSourcePipeline))
  const counts: Record<string, number> = {}
  const failedSources: Array<{ source: string; error: string }> = []
  const refreshedSourceDates: Record<string, string> = {}
  for (const outcome of outcomes) {
    if ('error' in outcome) {
      failedSources.push({ source: outcome.source, error: outcome.error })
    } else {
      counts[outcome.source] = outcome.count
      refreshedSourceDates[outcome.source] = tradeDate
    }
  }
  await recordOfficialKvListDates(env.KV, refreshedSourceDates)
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
    timeoutMs?: number
    sourceTimeoutMs?: number
  } = {},
): Promise<{ ok: boolean; refreshed: OfficialRestrictionSource[]; counts: Record<string, number>; error?: string; timedOut?: boolean }> {
  const uniqueSources = [...new Set(sources)]
  if (uniqueSources.length === 0) return { ok: true, refreshed: [], counts: {} }
  const startedAtMs = performance.now()
  const outerTimeoutMs = typeof options.timeoutMs === 'number' && Number.isFinite(options.timeoutMs) && options.timeoutMs > 0
    ? Math.floor(options.timeoutMs)
    : undefined
  const sourceTimeoutMs = outerTimeoutMs !== undefined
    ? (typeof options.sourceTimeoutMs === 'number' && Number.isFinite(options.sourceTimeoutMs) && options.sourceTimeoutMs > 0
        ? Math.min(Math.floor(options.sourceTimeoutMs), outerTimeoutMs)
        : Math.min(PREMARKET_OFFICIAL_RESTRICTION_SOURCE_TIMEOUT_MS, Math.max(1, Math.floor((outerTimeoutMs * 2) / 3))))
    : (typeof options.sourceTimeoutMs === 'number' && Number.isFinite(options.sourceTimeoutMs) && options.sourceTimeoutMs > 0
        ? Math.floor(options.sourceTimeoutMs)
        : undefined)
  const fetchDeadlineMs = sourceTimeoutMs !== undefined ? startedAtMs + sourceTimeoutMs : undefined

  const run = async (): Promise<{ ok: boolean; refreshed: OfficialRestrictionSource[]; counts: Record<string, number>; error?: string; timedOut?: boolean }> => {
    const nowMs = paperExecutionNow()
    const refreshTtlMs = options.refreshTtlMs ?? OFFICIAL_RESTRICTION_DEFAULT_REFRESH_TTL_MS
    const [refreshStatus, checkedAtRaw] = await Promise.all([
      env.KV.get(REFRESH_STATUS_KEY, 'json').catch(() => null) as Promise<OfficialRestrictionRefreshStatus | null>,
      env.KV.get(OFFICIAL_RESTRICTION_CHECKED_AT_KEY).catch(() => null),
    ])
    const effectiveCheckedAt = refreshStatus?.checked_at ?? checkedAtRaw ?? null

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
      const sourceCheckedAtIso = refreshStatus?.source_succeeded_at?.[source] ?? effectiveCheckedAt
      const sourceCheckedAtMs = sourceCheckedAtIso ? Date.parse(sourceCheckedAtIso) : Number.NaN
      const sourceTtlExpired = !Number.isFinite(sourceCheckedAtMs) || nowMs - sourceCheckedAtMs > refreshTtlMs
      if (statusDate && statusDate >= tradeDate && !sourceTtlExpired) return false
      return true
    })

    if (staleSources.length === 0) {
      return { ok: true, refreshed: [], counts: {} }
    }

    try {
      const counts = await refreshOfficialTradingRestrictions(env, tradeDate, {
        sources: staleSources,
        ...(sourceTimeoutMs != null ? { timeoutMs: sourceTimeoutMs } : {}),
        ...(fetchDeadlineMs != null ? { fetchDeadlineMs } : {}),
      })
      return { ok: true, refreshed: staleSources, counts }
    } catch (error) {
      const message = error instanceof Error ? error.message : String(error)
      const timedOut = error instanceof OfficialRestrictionsIncompleteError
        ? error.failedSources.some((row) => OFFICIAL_TIMEOUT_ERROR_RE.test(row.error))
        : OFFICIAL_TIMEOUT_ERROR_RE.test(message)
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
      return { ok: false, refreshed: [], counts: {}, error: message, ...(timedOut ? { timedOut: true } : {}) }
    }
  }

  if (outerTimeoutMs === undefined) return run()

  const work = run()
  let timer: ReturnType<typeof setTimeout> | undefined
  try {
    const raceResult = await Promise.race([
      work.then((result) => ({ kind: 'done' as const, result })),
      new Promise<{ kind: 'timeout' }>((resolve) => {
        timer = setTimeout(() => resolve({ kind: 'timeout' }), outerTimeoutMs)
      }),
    ])
    if (raceResult.kind === 'timeout') {
      // Prevent unhandled rejection if the underlying refresh later rejects after outer wall-clock cap.
      work.catch(() => {})
      const error = `premarket_official_restrictions_timeout:${outerTimeoutMs}ms`
      console.warn(`[TradingRestrictions] official refresh timed out after ${outerTimeoutMs}ms (fail-open) for ${tradeDate}`)
      return { ok: false, refreshed: [], counts: {}, error, timedOut: true }
    }
    return raceResult.result
  } finally {
    if (timer !== undefined) clearTimeout(timer)
  }
}

/**
 * board#802 + Card #208 (r1 F1 / SPEC Appendix #1) + Card #973: premarket refresh for TPEX disposition AND
 * official TWSE/TPEX halt feeds, bounded by a strict wall-clock timeout cap (default 12s, 8s per source).
 * Fail-open on failure or timeout: respects 5m backoff and emits at most one warning event per session.
 */
export async function refreshPremarketOfficialRestrictions(
  env: Bindings,
  tradeDate: string,
  options: { timeoutMs?: number; sourceTimeoutMs?: number; refreshTtlMs?: number } = {},
): Promise<{ ok: boolean; counts: Record<string, number>; error?: string; timedOut?: boolean }> {
  const timeoutMs = typeof options.timeoutMs === 'number' && Number.isFinite(options.timeoutMs) && options.timeoutMs > 0
    ? options.timeoutMs
    : PREMARKET_OFFICIAL_RESTRICTIONS_TIMEOUT_MS
  const result = await refreshOfficialSourcesIfStale(env, tradeDate, PREMARKET_OFFICIAL_RESTRICTION_SOURCES, {
    warningReason: 'premarket_official_restrictions_refresh_failed',
    refreshTtlMs: options.refreshTtlMs,
    timeoutMs,
    sourceTimeoutMs: options.sourceTimeoutMs,
  })
  return {
    ok: result.ok,
    counts: result.counts,
    ...(result.error ? { error: result.error } : {}),
    ...(result.timedOut ? { timedOut: true } : {}),
  }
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
  const hardSourceSetsBySymbol = new Map<string, Set<string>>()
  const recordHardSymbolSource = (symbol: string, source: string) => {
    hardBlockedSymbols.add(symbol)
    let set = hardSourceSetsBySymbol.get(symbol)
    if (!set) {
      set = new Set<string>()
      hardSourceSetsBySymbol.set(symbol, set)
    }
    set.add(source)
  }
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
      const source = row.source || 'canonical_trading_restrictions'
      recordHardSymbolSource(symbol, source)
      addSourceCount(hardSourceCounts, source)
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
      const source = row.source || 'stock_trading_restrictions'
      recordHardSymbolSource(symbol, source)
      addSourceCount(hardSourceCounts, source)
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
      for (const symbol of symbols) recordHardSymbolSource(symbol, key)
      if (symbols.length) addSourceCount(hardSourceCounts, key, symbols.length)
    }
  }

  const hardSourcesBySymbol: Record<string, string[]> = {}
  for (const symbol of [...hardSourceSetsBySymbol.keys()].sort()) {
    hardSourcesBySymbol[symbol] = [...hardSourceSetsBySymbol.get(symbol)!].sort()
  }

  return {
    hardBlockedSymbols,
    riskEvidenceSymbols: allRestrictions.symbols,
    sourceCounts: allRestrictions.sourceCounts,
    hardSourceCounts,
    hardSourcesBySymbol,
    freshness: allRestrictions.freshness,
    evidenceStatus: restrictionEvidenceStatus(
      evidenceMode,
      allRestrictions.evidenceStatus.completeness === 'COMPLETE'
        && canonicalDetailsSucceeded && governanceDetailsSucceeded,
    ),
  }
}

// ── Card #955 Batch 955-ng (P2 market+core Phase 1): PG-native SQL & concurrency locks (additive; D1 unchanged) ──
// Shared writers on `market.canonical_trading_restrictions`:
//   - `worker/src/lib/tradingRestrictions.ts` (955-ng): `reconcileOfficialRestrictions` / `reconcileStatements`
//     (exclusive owner of `official.{twse,tpex}_{punish,notice,halt}`)
//   - `tools/finlab_v4_remote_backfill.py` (`source='finlab.trading_attention'`, disjoint source partition)
// Lock sequence for `reconcileOfficialRestrictions` per `source` (READ COMMITTED):
//   1. TRADING_RESTRICTIONS_LOCK_TIMEOUT_PG_SQL (`SET LOCAL lock_timeout = '5s'`)
//   2. TRADING_RESTRICTIONS_ADVISORY_LOCK_PG_SQL (`market:canonical_trading_restrictions:<source>`)
//   3. TRADING_RESTRICTIONS_ROW_LOCK_PG_SQL (`ORDER BY symbol ASC, restriction_type ASC, source_date ASC FOR UPDATE`)
//   4. Read existing attention snapshot (when `type === 'attention'`), apply closures/untracked/close/upserts

export const TRADING_RESTRICTIONS_LOCK_TIMEOUT_PG_SQL = "SET LOCAL lock_timeout = '5s'"

export const TRADING_RESTRICTIONS_ADVISORY_LOCK_PG_SQL =
  "SELECT pg_advisory_xact_lock(hashtextextended('market:canonical_trading_restrictions:' || $1::text, 0))"

export const TRADING_RESTRICTIONS_ROW_LOCK_PG_SQL = `
SELECT symbol, restriction_type, source, source_date
  FROM market.canonical_trading_restrictions
 WHERE source = $1
   AND active = 1
 ORDER BY symbol ASC, restriction_type ASC, source_date ASC
   FOR UPDATE
`.trim()

export const LIVE_CANONICAL_RESTRICTION_ROWS_PG_CTE = `
WITH live_rows AS (
  SELECT r.symbol, r.restriction_type, r.source, r.source_date
    FROM market.canonical_trading_restrictions r
   WHERE r.source != 'finlab.trading_attention'
     AND r.active = 1
     AND (r.start_date IS NULL OR r.start_date <= $1)
     AND (r.end_date IS NULL OR r.end_date >= $1)
  UNION ALL
  SELECT symbol, restriction_type, source, source_date
    FROM market.canonical_trading_restrictions
   WHERE source = 'finlab.trading_attention'
     AND active = 1
     AND source_date >= $2
     AND (start_date IS NULL OR start_date <= $1)
     AND (end_date IS NULL OR end_date >= $1)
)
`.trim()

export const LIVE_CANONICAL_RESTRICTION_SET_PG_SQL = `${LIVE_CANONICAL_RESTRICTION_ROWS_PG_CTE}
SELECT symbol, source, MAX(source_date) AS latest_source_date
  FROM live_rows
 GROUP BY symbol, source
 ORDER BY symbol ASC, source ASC`

export const LIVE_CANONICAL_RESTRICTION_DETAIL_PG_SQL = `${LIVE_CANONICAL_RESTRICTION_ROWS_PG_CTE}
SELECT symbol, restriction_type, source
  FROM live_rows
 ORDER BY symbol ASC, restriction_type ASC, source ASC`

export const HISTORICAL_CANONICAL_RESTRICTION_SET_PG_SQL = `
SELECT symbol, source, MAX(source_date) AS latest_source_date
  FROM market.canonical_trading_restrictions
 WHERE 1 = 1
   AND (start_date IS NULL OR start_date <= $1)
   AND (end_date IS NULL OR end_date >= $2)
   AND (source != 'finlab.trading_attention' OR source_date >= $3)
   AND sv_compat.sqlite_date(source_date) <= sv_compat.sqlite_date($4)
 GROUP BY symbol, source
 ORDER BY symbol ASC, source ASC
`.trim()

export const HISTORICAL_CANONICAL_RESTRICTION_DETAIL_PG_SQL = `
SELECT symbol, restriction_type, source
  FROM market.canonical_trading_restrictions
 WHERE 1 = 1
   AND (start_date IS NULL OR start_date <= $1)
   AND (end_date IS NULL OR end_date >= $2)
   AND (source != 'finlab.trading_attention' OR source_date >= $3)
   AND sv_compat.sqlite_date(source_date) <= sv_compat.sqlite_date($4)
 ORDER BY symbol ASC, restriction_type ASC, source ASC, source_date ASC
`.trim()

export function buildLoadGovernanceRestrictionsPgSql(evidenceMode: TradingRestrictionEvidenceMode): string {
  const activeClause = evidenceMode === 'live_current' ? 'AND active = 1' : ''
  return `
    SELECT symbol
      FROM market.stock_trading_restrictions
     WHERE 1 = 1
       ${activeClause}
       AND (start_date IS NULL OR start_date <= $1)
       AND (end_date IS NULL OR end_date >= $2)
     ORDER BY id ASC
  `.trim()
}

export function buildLoadGovernanceRestrictionBucketsPgSql(evidenceMode: TradingRestrictionEvidenceMode): string {
  const activeClause = evidenceMode === 'live_current' ? 'AND active = 1' : ''
  return `
    SELECT symbol, restriction_type, source
      FROM market.stock_trading_restrictions
     WHERE 1 = 1
       ${activeClause}
       AND (start_date IS NULL OR start_date <= $1)
       AND (end_date IS NULL OR end_date >= $2)
       AND LOWER(COALESCE(restriction_type, '')) IN ('punished','disposition','delisting','suspended','halted','untradable','data_untrusted','execution_block')
     ORDER BY id ASC
  `.trim()
}

export const EXISTING_ATTENTION_SNAPSHOT_PG_SQL = `
SELECT symbol, title, lineage_json, created_at
  FROM market.canonical_trading_restrictions
 WHERE source = $1
   AND active IN (0, 1)
   AND source_date = $2
 ORDER BY symbol ASC, restriction_type ASC
`.trim()

export const RECONCILE_CLOSE_ATTENTION_PG_SQL = `
UPDATE market.canonical_trading_restrictions
   SET active = 0,
       end_date = left(sv_compat.sqlite_datetime($1, '-1 day'), 10),
       updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
 WHERE source = $2
   AND active = 1
   AND source_date < $3
`.trim()

export const RECONCILE_CLOSE_PERIOD_PG_SQL = `
UPDATE market.canonical_trading_restrictions
   SET active = 0,
       end_date = left(sv_compat.sqlite_datetime($1, '-1 day'), 10),
       updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
 WHERE source = $2
   AND active = 1
   AND end_date IS NULL
   AND ($3::text IS NULL OR start_date IS NULL OR start_date >= $4::text)
`.trim()

export const RECONCILE_UPSERT_CANONICAL_RESTRICTION_PG_SQL = `
INSERT INTO market.canonical_trading_restrictions (
  symbol, restriction_type, market_segment, start_date, end_date, source,
  source_date, title, source_url, lineage_json, active, updated_at
)
VALUES (
  $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, 1,
  to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
)
ON CONFLICT (symbol, restriction_type, source, source_date) DO UPDATE SET
  market_segment = EXCLUDED.market_segment,
  start_date = EXCLUDED.start_date,
  end_date = EXCLUDED.end_date,
  title = EXCLUDED.title,
  source_url = EXCLUDED.source_url,
  lineage_json = EXCLUDED.lineage_json,
  active = EXCLUDED.active,
  updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
`.trim()

export const RECONCILE_CLOSURE_OPEN_HALT_PG_SQL = `
UPDATE market.canonical_trading_restrictions
   SET end_date = $1,
       active = CASE WHEN $2 < $3 THEN 0 ELSE active END,
       updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
 WHERE source = $4
   AND active = 1
   AND symbol = $5
   AND end_date IS NULL
   AND start_date < $6
   AND ($7::text IS NULL OR start_date = $8::text)
`.trim()

export const RECONCILE_CLOSE_UNTRACKED_HALT_PG_SQL = `
UPDATE market.canonical_trading_restrictions
   SET active = 0,
       end_date = left(sv_compat.sqlite_datetime($1, '-1 day'), 10),
       updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
 WHERE source = $2
   AND active = 1
   AND symbol = $3
   AND end_date IS NULL
`.trim()

export const TRADED_UNIVERSE_LATEST_DATE_PG_SQL = `
SELECT date
  FROM market.canonical_market_daily
 WHERE date >= $1
   AND date <= $2
   AND ${TRADED_UNIVERSE_SOURCES_SQL}
 ORDER BY date DESC
 LIMIT 1
`.trim()

export function buildTradedUniverseSymbolsPgSql(symbolCount: number): string {
  const n = Math.floor(symbolCount)
  if (!Number.isSafeInteger(n) || n <= 0) throw new Error('symbolCount must be positive')
  const placeholders = Array.from({ length: n }, (_, i) => `$${i + 1}`).join(', ')
  return `
    SELECT DISTINCT stock_id
      FROM market.canonical_market_daily
     WHERE stock_id IN (${placeholders})
       AND date >= $${n + 1}
       AND date <= $${n + 2}
       AND ${TRADED_UNIVERSE_SOURCES_SQL}
     ORDER BY stock_id ASC
  `.trim()
}

export const OPEN_OFFICIAL_HALTS_PG_SQL = `
SELECT source, symbol, start_date
  FROM market.canonical_trading_restrictions
 WHERE source IN ('official.twse_halt', 'official.tpex_halt')
   AND active = 1
   AND end_date IS NULL
 ORDER BY source ASC, symbol ASC, source_date ASC
`.trim()

export const CONSECUTIVE_ATTENTION_BY_SOURCE_PG_SQL = `
SELECT symbol, source, source_date, title, lineage_json
  FROM market.canonical_trading_restrictions
 WHERE source = $1
   AND active IN (0, 1)
   AND source_date >= $2
   AND source_date <= $3
 ORDER BY symbol ASC, source_date ASC
`.trim()

export function buildConsecutiveAttentionBySymbolsPgSql(
  symbolCount: number,
  market: AttentionMarketFilter,
): string {
  const n = Math.floor(symbolCount)
  if (!Number.isSafeInteger(n) || n <= 0) throw new Error('symbolCount must be positive')
  const placeholders = Array.from({ length: n }, (_, i) => `$${i + 1}`).join(', ')
  const sourceClause = market === 'OTC'
    ? `AND source = 'official.tpex_notice'`
    : market === 'LISTED'
      ? `AND source = 'official.twse_notice'`
      : `AND (restriction_type = 'attention' OR source IN ('official.twse_notice', 'official.tpex_notice'))`
  return `
    SELECT symbol, source, source_date, title, lineage_json
      FROM market.canonical_trading_restrictions
     WHERE symbol IN (${placeholders})
       AND source_date >= $${n + 1}
       AND source_date <= $${n + 2}
       ${sourceClause}
     ORDER BY symbol ASC, source_date ASC, source ASC
  `.trim()
}

export const HELD_PAPER_POSITIONS_PG_SQL = `
SELECT symbol
  FROM paper.paper_positions
 WHERE account_id = $1
   AND shares > 0
 ORDER BY symbol ASC
`.trim()

export const PREMARKET_RESTRICTIONS_HALT_RUN_PG_SQL = `
SELECT id, trade_date, status, error_message, created_at, updated_at
  FROM paper.pending_buy_runs
 WHERE trade_date = $1
   AND status <> 'superseded'
 ORDER BY id DESC
 LIMIT 1
`.trim()
