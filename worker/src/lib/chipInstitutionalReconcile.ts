/**
 * Board #38 (#37/#38/#39 SA finalized): Official TWSE/TPEx institutional chip reconcile.
 *
 * Runs inside daily_readiness `update` stage (runBulkFetch) after FinLab mirror + assertMarketDataReady.
 * Does NOT import or modify `twseApi.ts` or `opsChainStageCatalog.ts` (native bundle closure).
 *
 * Semantics (Wei 2026-12-17 AQ):
 * - Zero institutional trade (traded stock absent from BOTH official & canonical): legitimate 0 (`source='official_absent'`).
 * - Suspended / non-traded (no price row or volume <= 0): mask (`not_traded`).
 * - Official has / canonical misses, canonical has extra, or value mismatch:
 *   do NOT block the evening chain; alert + enqueue background `chip_reconcile_retry` with backoff 10 / 20 / 40 min
 *   (max 3 retries, refetching FinLab & overwriting the receipt on success). After 3rd retry exhausts,
 *   write `partial_excluded` listing ONLY those stocks + alert (update does NOT fail).
 * - Official page/proxy unavailable: alert + mark `unreconciled` + enqueue background `chip_reconcile_retry`
 *   at 10 / 20 / 40 min without blocking the evening chain; if official recovers, overwrite receipt for subsequent sessions.
 */
import type { Bindings } from '../types'
import { databaseForDataDomain } from './dataDomainRegistry'
import { sendOperatorAlertOnce } from './operatorAlert'
import { writeSystemLog } from './notify'

export const CHIP_RECONCILE_BACKOFF_SECONDS = [600, 1200, 2400] as const // 10m / 20m / 40m
export const CHIP_RECONCILE_MAX_ATTEMPTS = 3
export const OFFICIAL_FETCH_BACKOFF_MS = [1000, 2000, 4000] as const

export type ChipReconcileStatus = 'ok' | 'retrying' | 'partial_excluded' | 'unreconciled'

export interface OfficialChipSnapshotRow {
  symbol: string
  foreign_net: number
  trust_net: number
  dealer_net: number
}

export interface CanonicalChipSnapshotRow {
  stock_id: string
  foreign_net: number | null
  trust_net: number | null
  dealer_net: number | null
}

export interface ChipReconcileClassification {
  tradedCount: number
  okSymbols: string[]
  officialAbsentSymbols: string[] // no_institutional_trade: traded, absent from both official & canonical -> 0 (source=official_absent)
  notTradedSymbols: string[]      // suspended / volume<=0 -> mask
  droppedSymbols: string[]        // official has, canonical missing
  extraSymbols: string[]          // canonical has, official missing
  valueMismatchSymbols: string[]  // both have, values differ
  excludedSymbols: string[]       // sorted union(dropped, extra, valueMismatch)
  officialCanonicalSymbols: string[] // sorted traded symbols present in official
  canonicalPresentSymbols: string[]  // sorted traded symbols present in canonical (foreign_net != null || trust_net != null)
}

export interface ChipReconcileOutcome {
  businessDate: string
  status: ChipReconcileStatus
  attempt: number
  proceed: boolean
  delaySeconds?: number
  tradedCount: number
  okCount: number
  noInstitutionalTradeCount: number
  notTradedCount: number
  droppedCount: number
  extraCount: number
  valueMismatchCount: number
  officialAbsentSymbols: string[]
  excludedSymbols: string[]
  droppedSymbols: string[]
  extraSymbols: string[]
  valueMismatchSymbols: string[]
  officialSha256: string
  canonicalSha256: string
  alertSent: boolean
  summary: string
}

export interface ChipReconcileRecord {
  businessDate: string
  status: ChipReconcileStatus
  attempt: number
  officialAbsentSymbols: Set<string>
  excludedSymbols: Set<string>
  officialSha256: string
  canonicalSha256: string
}

function isOrdinaryStockSymbol(symbol: string): boolean {
  const s = String(symbol ?? '').trim()
  return /^\d{4}$/.test(s) && !s.startsWith('00')
}

function toFiniteNumber(value: unknown): number | null {
  if (value === null || value === undefined || value === '') return null
  const n = typeof value === 'number' ? value : Number(value)
  return Number.isFinite(n) ? n : null
}

function hasCanonicalInstitutionalRow(row: CanonicalChipSnapshotRow | undefined): boolean {
  if (!row) return false
  return toFiniteNumber(row.foreign_net) != null || toFiniteNumber(row.trust_net) != null
}

export function canonicalPresentOrdinarySymbols(canonicalRows: readonly CanonicalChipSnapshotRow[]): string[] {
  // Unified definition across ok / retrying / partial_excluded / unreconciled AND PR-B (#701):
  // ALL ordinary stocks present in canonical_chip_daily with institutional values (foreign_net or trust_net),
  // regardless of trading volume on that date.
  const out = new Set<string>()
  for (const r of canonicalRows) {
    const sym = String(r.stock_id ?? '').trim()
    if (hasCanonicalInstitutionalRow(r) && isOrdinaryStockSymbol(sym)) {
      out.add(sym)
    }
  }
  return [...out].sort()
}

export async function sha256SymbolSet(symbols: readonly string[]): Promise<string> {
  const canonical = JSON.stringify([...new Set(symbols)].sort())
  const bytes = new TextEncoder().encode(canonical)
  const digest = await crypto.subtle.digest('SHA-256', bytes)
  return [...new Uint8Array(digest)].map((b) => b.toString(16).padStart(2, '0')).join('')
}

/**
 * Pure classification of traded vs non-traded ordinary stocks against official TWSE/TPEx & canonical_chip_daily.
 */
export function classifyInstitutionalChipReconcile(params: {
  tradedSymbols: Iterable<string>
  allKnownSymbols?: Iterable<string>
  officialRows: readonly OfficialChipSnapshotRow[]
  canonicalRows: readonly CanonicalChipSnapshotRow[]
}): ChipReconcileClassification {
  const tradedSet = new Set<string>()
  for (const sym of params.tradedSymbols) {
    const clean = String(sym ?? '').trim()
    if (isOrdinaryStockSymbol(clean)) tradedSet.add(clean)
  }

  const notTradedSet = new Set<string>()
  for (const sym of params.allKnownSymbols ?? []) {
    const clean = String(sym ?? '').trim()
    if (isOrdinaryStockSymbol(clean) && !tradedSet.has(clean)) notTradedSet.add(clean)
  }

  const officialBySym = new Map<string, OfficialChipSnapshotRow>()
  for (const row of params.officialRows) {
    const sym = String(row.symbol ?? '').trim()
    if (!isOrdinaryStockSymbol(sym)) continue
    officialBySym.set(sym, {
      symbol: sym,
      foreign_net: toFiniteNumber(row.foreign_net) ?? 0,
      trust_net: toFiniteNumber(row.trust_net) ?? 0,
      dealer_net: toFiniteNumber(row.dealer_net) ?? 0,
    })
  }

  const canonicalBySym = new Map<string, CanonicalChipSnapshotRow>()
  for (const row of params.canonicalRows) {
    const sym = String(row.stock_id ?? '').trim()
    if (!isOrdinaryStockSymbol(sym)) continue
    if (hasCanonicalInstitutionalRow(row)) canonicalBySym.set(sym, row)
  }

  const okSymbols: string[] = []
  const officialAbsentSymbols: string[] = []
  const droppedSymbols: string[] = []
  const extraSymbols: string[] = []
  const valueMismatchSymbols: string[] = []
  const officialCanonicalSymbols: string[] = []
  const canonicalPresentSymbols: string[] = []

  const sortedTraded = [...tradedSet].sort()
  for (const sym of sortedTraded) {
    const off = officialBySym.get(sym)
    const can = canonicalBySym.get(sym)
    if (off) officialCanonicalSymbols.push(sym)
    if (can) canonicalPresentSymbols.push(sym)

    if (!off && !can) {
      officialAbsentSymbols.push(sym)
      continue
    }
    if (off && !can) {
      droppedSymbols.push(sym)
      continue
    }
    if (!off && can) {
      extraSymbols.push(sym)
      continue
    }
    // Both present: compare foreign_net, trust_net, dealer_net (integer share equality)
    const canF = Math.round(toFiniteNumber(can!.foreign_net) ?? 0)
    const canT = Math.round(toFiniteNumber(can!.trust_net) ?? 0)
    const canD = Math.round(toFiniteNumber(can!.dealer_net) ?? 0)
    const offF = Math.round(off!.foreign_net)
    const offT = Math.round(off!.trust_net)
    const offD = Math.round(off!.dealer_net)
    if (canF !== offF || canT !== offT || canD !== offD) {
      valueMismatchSymbols.push(sym)
    } else {
      okSymbols.push(sym)
    }
  }

  const excludedSymbols = [...new Set([...droppedSymbols, ...extraSymbols, ...valueMismatchSymbols])].sort()
  return {
    tradedCount: sortedTraded.length,
    okSymbols,
    officialAbsentSymbols,
    notTradedSymbols: [...notTradedSet].sort(),
    droppedSymbols,
    extraSymbols,
    valueMismatchSymbols,
    excludedSymbols,
    officialCanonicalSymbols,
    canonicalPresentSymbols,
  }
}

export type ChipReconcileRetryReason = 'canonical_mismatch' | 'official_unavailable'

export interface OfficialChipsFetchDeps {
  fetchOfficial?: (date: string) => Promise<OfficialChipSnapshotRow[]>
  sleep?: (ms: number) => Promise<void>
  scheduleBackgroundRetry?: (
    env: Bindings,
    date: string,
    attempt: number,
    delaySeconds: number,
    reason: ChipReconcileRetryReason,
  ) => Promise<void>
  sendAlert?: (env: Bindings, dedupKey: string, cron: string, message: string, meta: Record<string, unknown>) => Promise<void>
  isBackgroundRetry?: boolean
  retryAttempt?: number
}

export async function defaultScheduleChipReconcileRetry(
  env: Bindings,
  date: string,
  attempt: number,
  delaySeconds: number,
  reason: ChipReconcileRetryReason,
): Promise<void> {
  if (!env.UPDATE_QUEUE?.send) {
    console.warn(`[chip-reconcile] UPDATE_QUEUE unavailable; cannot schedule background retry ${attempt} for ${date}`)
    return
  }
  await env.UPDATE_QUEUE.send({
    type: 'chip_reconcile_retry',
    cursor: 0,
    triggerTime: date,
    attempt,
    reconcileReason: reason,
  }, { delaySeconds } as any)
}

async function fetchOfficialInstitutionalChipsViaProxy(env: Bindings, date: string): Promise<OfficialChipSnapshotRow[]> {
  const controllerUrl = env.ML_CONTROLLER_URL ?? env.SHIOAJI_PROXY_URL
  if (!controllerUrl) throw new Error('chip_reconcile_controller_url_missing')
  const headers: Record<string, string> = { 'Content-Type': 'application/json' }
  if (env.ML_CONTROLLER_SECRET) headers['X-Controller-Token'] = env.ML_CONTROLLER_SECRET

  const callProxy = async (endpoint: 'twse-chips' | 'tpex-chips'): Promise<OfficialChipSnapshotRow[]> => {
    const res = await fetch(`${controllerUrl}/${endpoint}`, {
      method: 'POST',
      headers,
      body: JSON.stringify({ date }),
      signal: AbortSignal.timeout(45_000),
    })
    if (!res.ok) throw new Error(`chip_reconcile_proxy_${endpoint}_http_${res.status}`)
    const data = await res.json() as { chips?: any[] }
    if (!Array.isArray(data?.chips)) throw new Error(`chip_reconcile_proxy_${endpoint}_invalid_payload`)
    return data.chips.map((c: any) => ({
      symbol: String(c.symbol ?? '').trim(),
      foreign_net: toFiniteNumber(c.foreign_net) ?? 0,
      trust_net: toFiniteNumber(c.trust_net) ?? 0,
      dealer_net: toFiniteNumber(c.dealer_net) ?? 0,
    }))
  }

  const [twse, tpex] = await Promise.all([callProxy('twse-chips'), callProxy('tpex-chips')])
  const combined = [...twse, ...tpex]
  if (twse.length === 0 || tpex.length === 0) {
    throw new Error(`chip_reconcile_official_empty:twse=${twse.length},tpex=${tpex.length}`)
  }
  return combined
}

async function defaultSendChipReconcileAlert(
  env: Bindings,
  dedupKey: string,
  cron: string,
  message: string,
  meta: Record<string, unknown>,
): Promise<void> {
  console.warn(`[${cron}] ${message}`)
  try {
    await writeSystemLog(databaseForDataDomain(env, 'ops'), 'warn', cron, message, meta)
  } catch (err) {
    console.warn(`[${cron}] writeSystemLog failed:`, err)
  }
  try {
    await sendOperatorAlertOnce(env, dedupKey, cron, message, { newEvent: true })
  } catch (err) {
    console.warn(`[${cron}] sendOperatorAlertOnce failed:`, err)
  }
}

export const CHIP_RECONCILE_EVENT_DOMAIN = 'chip_institutional_reconcile_v1'

// Card #955 Batch 955-b2: Additive PG-native SQL constants/builders (Phase 1 — not wired at runtime).
export const PERSIST_CHIP_RECONCILE_EVENT_PG_SQL = `
  INSERT INTO ops.observability_events (
    event_id, date, severity, domain, source, status, title, summary, owner, evidence
  ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
`

export const LOAD_CHIP_RECONCILE_PRICE_ROWS_PG_SQL =
  'SELECT stock_id, volume FROM market.stock_prices WHERE date = $1'

export const LOAD_CHIP_RECONCILE_CANONICAL_ROWS_PG_SQL =
  'SELECT stock_id, foreign_net, trust_net, dealer_net FROM market.canonical_chip_daily WHERE date = $1'

export const LOAD_CHIP_RECONCILE_STOCKS_PG_SQL =
  'SELECT id, symbol FROM core.stocks ORDER BY id ASC'

export function buildLoadChipReconcileReceiptsPgSql(dateCount: number): string {
  if (dateCount < 1) throw new Error('dateCount must be >= 1')
  const placeholders = Array.from({ length: dateCount }, (_, idx) => `$${idx + 2}`).join(',')
  return `SELECT date, status, evidence FROM ops.observability_events WHERE domain = $1 AND date IN (${placeholders}) ORDER BY id DESC`
}

async function persistChipReconcileEvent(opsDb: D1Database, outcome: ChipReconcileOutcome, detail: Record<string, unknown>): Promise<void> {
  try {
    const severity = outcome.status === 'ok' ? 'ok' : outcome.status === 'retrying' ? 'info' : 'warn'
    const evidence = JSON.stringify({
      business_date: outcome.businessDate,
      status: outcome.status,
      attempt: outcome.attempt,
      traded_count: outcome.tradedCount,
      ok_count: outcome.okCount,
      no_institutional_trade_count: outcome.noInstitutionalTradeCount,
      not_traded_count: outcome.notTradedCount,
      dropped_count: outcome.droppedCount,
      extra_count: outcome.extraCount,
      value_mismatch_count: outcome.valueMismatchCount,
      official_absent_symbols: outcome.officialAbsentSymbols,
      excluded_symbols: outcome.excludedSymbols,
      dropped_symbols: outcome.droppedSymbols,
      extra_symbols: outcome.extraSymbols,
      value_mismatch_symbols: outcome.valueMismatchSymbols,
      official_sha256: outcome.officialSha256,
      canonical_sha256: outcome.canonicalSha256,
      detail,
    })
    await opsDb.prepare(
      `INSERT INTO observability_events (
         event_id, date, severity, domain, source, status, title, summary, owner, evidence
       ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
    ).bind(
      `chip_reconcile:${outcome.businessDate}:attempt:${outcome.attempt}:${outcome.status}`,
      outcome.businessDate,
      severity,
      CHIP_RECONCILE_EVENT_DOMAIN,
      'chip-reconcile',
      outcome.status,
      `Institutional chip reconcile ${outcome.businessDate}`,
      outcome.summary,
      'worker.updateOrchestrator',
      evidence,
    ).run()
  } catch (err) {
    console.warn(`[chip-reconcile] failed to persist observability_events reconcile receipt for ${outcome.businessDate}:`, err)
  }
}

/**
 * Record an unexpected exception from reconcileDailyInstitutionalChips without falling into
 * TWSE/TPEx supplemental fetch (N3): alert, persist receipt (preserving prior active retrying/
 * partial_excluded exclusions so an error never lifts exclusion prematurely), and queue retry.
 */
export async function recordChipReconcileUnhandledFailure(
  env: Bindings,
  businessDate: string,
  errorMessage: string,
  deps: Pick<OfficialChipsFetchDeps, 'scheduleBackgroundRetry' | 'sendAlert' | 'isBackgroundRetry' | 'retryAttempt'> = {},
): Promise<void> {
  const opsDb = databaseForDataDomain(env, 'ops')
  const sendAlert = deps.sendAlert ?? defaultSendChipReconcileAlert
  const scheduleBackgroundRetry = deps.scheduleBackgroundRetry ?? defaultScheduleChipReconcileRetry
  const isBg = Boolean(deps.isBackgroundRetry)
  const bgAttempt = isBg ? Math.max(1, Math.floor(deps.retryAttempt ?? 1)) : 0
  const nextRetryAttempt = isBg ? bgAttempt + 1 : 1
  const canScheduleBg = nextRetryAttempt <= CHIP_RECONCILE_MAX_ATTEMPTS
  const nextDelaySeconds = canScheduleBg ? (CHIP_RECONCILE_BACKOFF_SECONDS[nextRetryAttempt - 1] ?? 2400) : undefined

  const prevReceipts = await loadChipReconcileReceipts(opsDb, [businessDate])
  const prev = prevReceipts.get(businessDate)
  const preserveExclusion = Boolean(
    prev && (prev.status === 'retrying' || prev.status === 'partial_excluded') && prev.excludedSymbols.size > 0,
  )
  const carriedExcluded = preserveExclusion ? [...prev!.excludedSymbols].sort() : []
  const carriedOfficialAbsent = preserveExclusion ? [...prev!.officialAbsentSymbols].sort() : []
  const persistedStatus: ChipReconcileStatus = preserveExclusion
    ? (canScheduleBg ? 'retrying' : 'partial_excluded')
    : 'unreconciled'
  const retryReason: ChipReconcileRetryReason = preserveExclusion ? 'canonical_mismatch' : 'official_unavailable'

  const msg = preserveExclusion
    ? `chip-reconcile unhandled error for ${businessDate} (${errorMessage}); preserving ${carriedExcluded.length} pending exclusion(s) as ${persistedStatus} until confirmed ok`
    : `chip-reconcile unhandled error for ${businessDate} (${errorMessage}); marking unreconciled, queuing 10m background retry, and proceeding`
  await sendAlert(
    env,
    `cron:alert:chip-reconcile-error:${businessDate}:bg${bgAttempt}`,
    'chip-reconcile',
    msg,
    {
      business_date: businessDate,
      status: persistedStatus,
      error: errorMessage,
      ...(preserveExclusion ? { excluded_symbols: carriedExcluded } : {}),
    },
  )
  const outcome: ChipReconcileOutcome = {
    businessDate,
    status: persistedStatus,
    attempt: bgAttempt,
    proceed: true,
    ...(nextDelaySeconds != null ? { delaySeconds: nextDelaySeconds } : {}),
    tradedCount: 0,
    okCount: 0,
    noInstitutionalTradeCount: carriedOfficialAbsent.length,
    notTradedCount: 0,
    droppedCount: 0,
    extraCount: 0,
    valueMismatchCount: 0,
    officialAbsentSymbols: carriedOfficialAbsent,
    excludedSymbols: carriedExcluded,
    droppedSymbols: [],
    extraSymbols: [],
    valueMismatchSymbols: [],
    officialSha256: prev?.officialSha256 ?? '',
    canonicalSha256: prev?.canonicalSha256 ?? '',
    alertSent: true,
    summary: `chip_reconcile=${persistedStatus} err=${errorMessage}`,
  }
  await persistChipReconcileEvent(opsDb, outcome, {
    unhandled_error: errorMessage,
    background_retry_scheduled: canScheduleBg,
    preserved_prior_exclusion: preserveExclusion,
  })
  if (canScheduleBg && nextDelaySeconds != null) {
    try {
      await scheduleBackgroundRetry(env, businessDate, nextRetryAttempt, nextDelaySeconds, retryReason)
    } catch (schedErr) {
      console.warn(`[chip-reconcile] failed to schedule background retry after unhandled error for ${businessDate}:`, schedErr)
    }
  }
}

/**
 * Reconcile canonical_chip_daily institutional rows against official TWSE/TPEx pages for `businessDate`.
 */
export async function reconcileDailyInstitutionalChips(
  env: Bindings,
  businessDate: string,
  deps: OfficialChipsFetchDeps = {},
): Promise<ChipReconcileOutcome> {
  const marketDb = databaseForDataDomain(env, 'market')
  const coreDb = databaseForDataDomain(env, 'core')
  const opsDb = databaseForDataDomain(env, 'ops')
  const sleep = deps.sleep ?? ((ms: number) => new Promise((resolve) => setTimeout(resolve, ms)))
  const fetchOfficial = deps.fetchOfficial ?? ((d: string) => fetchOfficialInstitutionalChipsViaProxy(env, d))
  const scheduleBackgroundRetry = deps.scheduleBackgroundRetry ?? defaultScheduleChipReconcileRetry
  const sendAlert = deps.sendAlert ?? defaultSendChipReconcileAlert
  const isBackgroundRetry = Boolean(deps.isBackgroundRetry)
  const backgroundAttempt = isBackgroundRetry ? Math.max(1, Math.floor(deps.retryAttempt ?? 1)) : 0

  // Offline unit-test harnesses without a proxy binding or with OFFICIAL_SUPPLEMENTAL_FETCH_MODE=disabled skip remote reconcile quietly.
  const officialModeDisabled = String(env.OFFICIAL_SUPPLEMENTAL_FETCH_MODE ?? '').trim().toLowerCase() === 'disabled'
  if (!deps.fetchOfficial && (officialModeDisabled || (!env.ML_CONTROLLER_URL && !env.SHIOAJI_PROXY_URL))) {
    return {
      businessDate,
      status: 'unreconciled',
      attempt: 0,
      proceed: true,
      tradedCount: 0,
      okCount: 0,
      noInstitutionalTradeCount: 0,
      notTradedCount: 0,
      droppedCount: 0,
      extraCount: 0,
      valueMismatchCount: 0,
      officialAbsentSymbols: [],
      excludedSymbols: [],
      droppedSymbols: [],
      extraSymbols: [],
      valueMismatchSymbols: [],
      officialSha256: '',
      canonicalSha256: '',
      alertSent: false,
      summary: 'chip_reconcile=skipped_unconfigured_proxy',
    }
  }

  // 1. Load traded symbols (volume > 0), known active symbols, and canonical_chip_daily rows for businessDate.
  const [{ results: priceRows }, { results: canonicalRows }, stockRowsResult] = await Promise.all([
    marketDb.prepare(
      `SELECT stock_id, volume FROM stock_prices WHERE date = ?`,
    ).bind(businessDate).all<{ stock_id: string | number; volume: number | null }>(),
    marketDb.prepare(
      `SELECT stock_id, foreign_net, trust_net, dealer_net FROM canonical_chip_daily WHERE date = ?`,
    ).bind(businessDate).all<CanonicalChipSnapshotRow>(),
    coreDb.prepare(
      `SELECT id, symbol FROM stocks`,
    ).all<{ id: number; symbol: string }>().catch(() => ({ results: [] as { id: number; symbol: string }[] })),
  ])

  const idToSymbol = new Map<string, string>()
  const allKnownSymbols: string[] = []
  for (const s of stockRowsResult.results ?? []) {
    const sym = String(s.symbol ?? '').trim()
    if (!sym) continue
    idToSymbol.set(String(s.id), sym)
    allKnownSymbols.push(sym)
  }

  const tradedSymbols: string[] = []
  for (const p of priceRows ?? []) {
    const rawId = String(p.stock_id ?? '').trim()
    const sym = idToSymbol.get(rawId) ?? rawId
    const vol = toFiniteNumber(p.volume) ?? 0
    if (vol > 0) tradedSymbols.push(sym)
  }

  // 2. Fetch official TWSE/TPEx pages with up to 3 attempts + backoff.
  let officialRows: OfficialChipSnapshotRow[] | null = null
  let officialError: string | null = null
  let officialAttempts = 0
  for (let i = 0; i < CHIP_RECONCILE_MAX_ATTEMPTS; i++) {
    officialAttempts = i + 1
    try {
      officialRows = await fetchOfficial(businessDate)
      officialError = null
      break
    } catch (err) {
      officialError = err instanceof Error ? err.message : String(err)
      if (officialError === 'chip_reconcile_controller_url_missing') break
      if (i + 1 < CHIP_RECONCILE_MAX_ATTEMPTS) {
        await sleep(OFFICIAL_FETCH_BACKOFF_MS[i] ?? 2000)
      }
    }
  }

  if (!officialRows) {
    const canonicalSha256 = await sha256SymbolSet(canonicalPresentOrdinarySymbols(canonicalRows ?? []))
    const nextRetryAttempt = isBackgroundRetry ? backgroundAttempt + 1 : 1
    const canScheduleBg = nextRetryAttempt <= CHIP_RECONCILE_MAX_ATTEMPTS
    const nextDelaySeconds = canScheduleBg ? (CHIP_RECONCILE_BACKOFF_SECONDS[nextRetryAttempt - 1] ?? 2400) : undefined

    // CR r3 N3 (Wei 12/17 AQ): if an earlier receipt for this date is `retrying` or `partial_excluded`
    // with pending excluded symbols, an official outage MUST NOT lift exclusion before `ok` is confirmed.
    const prevReceipts = await loadChipReconcileReceipts(opsDb, [businessDate])
    const prev = prevReceipts.get(businessDate)
    const preserveExclusion = Boolean(
      prev && (prev.status === 'retrying' || prev.status === 'partial_excluded') && prev.excludedSymbols.size > 0,
    )
    const carriedExcluded = preserveExclusion ? [...prev!.excludedSymbols].sort() : []
    const carriedOfficialAbsent = preserveExclusion ? [...prev!.officialAbsentSymbols].sort() : []
    const outageStatus: ChipReconcileStatus = preserveExclusion
      ? (canScheduleBg ? 'retrying' : 'partial_excluded')
      : 'unreconciled'
    const retryReason: ChipReconcileRetryReason = preserveExclusion ? 'canonical_mismatch' : 'official_unavailable'

    if (canScheduleBg && nextDelaySeconds != null) {
      await scheduleBackgroundRetry(env, businessDate, nextRetryAttempt, nextDelaySeconds, retryReason)
    }
    const msg = preserveExclusion
      ? (
        canScheduleBg
          ? `chip-reconcile official TWSE/TPEx unavailable for ${businessDate} (bg_attempt=${backgroundAttempt}/${CHIP_RECONCILE_MAX_ATTEMPTS}, err=${officialError}); preserving ${carriedExcluded.length} pending exclusion(s) as retrying, scheduling retry #${nextRetryAttempt} in ${nextDelaySeconds}s`
          : `chip-reconcile official TWSE/TPEx unavailable for ${businessDate} after all ${CHIP_RECONCILE_MAX_ATTEMPTS} retries (err=${officialError}); finalizing ${carriedExcluded.length} unverified symbol(s) as partial_excluded [${carriedExcluded.slice(0, 20).join(',')}]`
      )
      : (
        canScheduleBg
          ? `chip-reconcile official TWSE/TPEx unavailable for ${businessDate} (bg_attempt=${backgroundAttempt}/${CHIP_RECONCILE_MAX_ATTEMPTS}, err=${officialError}); marking unreconciled, scheduling background retry #${nextRetryAttempt} in ${nextDelaySeconds}s, and proceeding`
          : `chip-reconcile official TWSE/TPEx unavailable for ${businessDate} after all ${CHIP_RECONCILE_MAX_ATTEMPTS} background retries (10/20/40m, err=${officialError}); remaining unreconciled`
      )
    await sendAlert(
      env,
      `cron:alert:chip-reconcile-${outageStatus}:${businessDate}:bg${backgroundAttempt}`,
      'chip-reconcile',
      msg,
      {
        business_date: businessDate,
        status: outageStatus,
        attempts: officialAttempts,
        background_attempt: backgroundAttempt,
        next_retry_attempt: canScheduleBg ? nextRetryAttempt : null,
        next_delay_seconds: nextDelaySeconds ?? null,
        error: officialError,
        ...(preserveExclusion ? { excluded_symbols: carriedExcluded } : {}),
      },
    )
    const outcome: ChipReconcileOutcome = {
      businessDate,
      status: outageStatus,
      attempt: backgroundAttempt || officialAttempts,
      proceed: true,
      ...(nextDelaySeconds != null ? { delaySeconds: nextDelaySeconds } : {}),
      tradedCount: tradedSymbols.length,
      okCount: 0,
      noInstitutionalTradeCount: carriedOfficialAbsent.length,
      notTradedCount: 0,
      droppedCount: 0,
      extraCount: 0,
      valueMismatchCount: 0,
      officialAbsentSymbols: carriedOfficialAbsent,
      excludedSymbols: carriedExcluded,
      droppedSymbols: [],
      extraSymbols: [],
      valueMismatchSymbols: [],
      officialSha256: prev?.officialSha256 ?? '',
      canonicalSha256,
      alertSent: true,
      summary: `chip_reconcile=${outageStatus} bg_attempt=${backgroundAttempt}/${CHIP_RECONCILE_MAX_ATTEMPTS}${nextDelaySeconds != null ? ` next_retry=${nextRetryAttempt} delay=${nextDelaySeconds}s` : ' exhausted'} err=${officialError}`,
    }
    await persistChipReconcileEvent(opsDb, outcome, {
      error: officialError,
      official_attempts: officialAttempts,
      background_attempt: backgroundAttempt,
      next_delay_seconds: nextDelaySeconds ?? null,
      preserved_prior_exclusion: preserveExclusion,
    })
    return outcome
  }

  // 3. Classify traded vs non-traded symbols against official & canonical snapshots.
  const cls = classifyInstitutionalChipReconcile({
    tradedSymbols,
    allKnownSymbols,
    officialRows,
    canonicalRows: canonicalRows ?? [],
  })
  const [officialSha256, canonicalSha256] = await Promise.all([
    sha256SymbolSet(cls.officialCanonicalSymbols),
    sha256SymbolSet(canonicalPresentOrdinarySymbols(canonicalRows ?? [])),
  ])

  const kvKey = `cron:chip-reconcile:${businessDate}`
  const prevAttemptsRaw = await env.KV.get(kvKey).catch(() => null)
  const prevAttempts = prevAttemptsRaw ? Number.parseInt(prevAttemptsRaw, 10) || 0 : 0

  if (cls.excludedSymbols.length === 0) {
    const attempt = Math.max(1, prevAttempts + 1)
    const outcome: ChipReconcileOutcome = {
      businessDate,
      status: 'ok',
      attempt,
      proceed: true,
      tradedCount: cls.tradedCount,
      okCount: cls.okSymbols.length,
      noInstitutionalTradeCount: cls.officialAbsentSymbols.length,
      notTradedCount: cls.notTradedSymbols.length,
      droppedCount: 0,
      extraCount: 0,
      valueMismatchCount: 0,
      officialAbsentSymbols: cls.officialAbsentSymbols,
      excludedSymbols: [],
      droppedSymbols: [],
      extraSymbols: [],
      valueMismatchSymbols: [],
      officialSha256,
      canonicalSha256,
      alertSent: false,
      summary: `chip_reconcile=ok traded=${cls.tradedCount} ok=${cls.okSymbols.length} official_absent=${cls.officialAbsentSymbols.length} not_traded=${cls.notTradedSymbols.length}`,
    }
    await persistChipReconcileEvent(opsDb, outcome, { source: 'official_twse_tpex' })
    return outcome
  }

  // 4. Mismatch / dropped / extra found -> background retry 10/20/40m (does NOT block evening chain);
  //    alert immediately on retrying (never silent), overwrite receipt if FinLab refetch resolves mismatch,
  //    and mark partial_excluded ONLY after all 3 retries exhaust.
  const attempt = isBackgroundRetry ? backgroundAttempt + 1 : prevAttempts + 1
  await env.KV.put(kvKey, String(attempt), { expirationTtl: 86400 }).catch(() => {})

  if (attempt <= CHIP_RECONCILE_MAX_ATTEMPTS) {
    const delaySeconds = CHIP_RECONCILE_BACKOFF_SECONDS[attempt - 1] ?? 2400
    await scheduleBackgroundRetry(env, businessDate, attempt, delaySeconds, 'canonical_mismatch')
    const retryMsg =
      `chip-reconcile mismatch for ${businessDate} (retry=${attempt}/${CHIP_RECONCILE_MAX_ATTEMPTS}, delay=${delaySeconds}s): ` +
      `scheduling background chip-lane FinLab refetch (verified on next retry) + re-reconcile without blocking evening chain; ` +
      `pending_stock_ids=[${cls.excludedSymbols.slice(0, 20).join(',')}] ` +
      `(dropped=${cls.droppedSymbols.length}, extra=${cls.extraSymbols.length}, mismatch=${cls.valueMismatchSymbols.length})`
    await sendAlert(
      env,
      `cron:alert:chip-reconcile-retrying:${businessDate}:a${attempt}`,
      'chip-reconcile',
      retryMsg,
      {
        business_date: businessDate,
        status: 'retrying',
        attempt,
        delay_seconds: delaySeconds,
        excluded_symbols: cls.excludedSymbols,
        dropped_symbols: cls.droppedSymbols,
        extra_symbols: cls.extraSymbols,
        value_mismatch_symbols: cls.valueMismatchSymbols,
      },
    )
    const outcome: ChipReconcileOutcome = {
      businessDate,
      status: 'retrying',
      attempt,
      proceed: true,
      delaySeconds,
      tradedCount: cls.tradedCount,
      okCount: cls.okSymbols.length,
      noInstitutionalTradeCount: cls.officialAbsentSymbols.length,
      notTradedCount: cls.notTradedSymbols.length,
      droppedCount: cls.droppedSymbols.length,
      extraCount: cls.extraSymbols.length,
      valueMismatchCount: cls.valueMismatchSymbols.length,
      officialAbsentSymbols: cls.officialAbsentSymbols,
      excludedSymbols: cls.excludedSymbols,
      droppedSymbols: cls.droppedSymbols,
      extraSymbols: cls.extraSymbols,
      valueMismatchSymbols: cls.valueMismatchSymbols,
      officialSha256,
      canonicalSha256,
      alertSent: true,
      summary: `chip_reconcile=retrying retry=${attempt}/${CHIP_RECONCILE_MAX_ATTEMPTS} delay=${delaySeconds}s dropped=${cls.droppedSymbols.length} extra=${cls.extraSymbols.length} mismatch=${cls.valueMismatchSymbols.length}`,
    }
    await persistChipReconcileEvent(opsDb, outcome, { delay_seconds: delaySeconds, background_retry_scheduled: true })
    return outcome
  }

  // All 3 retries (10/20/40m) exhausted -> exclude ONLY mismatched/missing symbols from today's scoring, alert with exact stock_ids, do NOT fail update!
  const msg =
    `chip-reconcile exhausted ${CHIP_RECONCILE_MAX_ATTEMPTS} retries (attempt=${attempt}) for ${businessDate}: ` +
    `excluding ${cls.excludedSymbols.length} symbol(s) from today's scoring (update continues): ` +
    `stock_ids=[${cls.excludedSymbols.join(',')}] ` +
    `(dropped=${cls.droppedSymbols.length}, extra=${cls.extraSymbols.length}, mismatch=${cls.valueMismatchSymbols.length})`
  await sendAlert(
    env,
    `cron:alert:chip-reconcile-excluded:${businessDate}`,
    'chip-reconcile',
    msg,
    {
      business_date: businessDate,
      status: 'partial_excluded',
      attempt,
      excluded_symbols: cls.excludedSymbols,
      dropped_symbols: cls.droppedSymbols,
      extra_symbols: cls.extraSymbols,
      value_mismatch_symbols: cls.valueMismatchSymbols,
    },
  )
  const outcome: ChipReconcileOutcome = {
    businessDate,
    status: 'partial_excluded',
    attempt,
    proceed: true,
    tradedCount: cls.tradedCount,
    okCount: cls.okSymbols.length,
    noInstitutionalTradeCount: cls.officialAbsentSymbols.length,
    notTradedCount: cls.notTradedSymbols.length,
    droppedCount: cls.droppedSymbols.length,
    extraCount: cls.extraSymbols.length,
    valueMismatchCount: cls.valueMismatchSymbols.length,
    officialAbsentSymbols: cls.officialAbsentSymbols,
    excludedSymbols: cls.excludedSymbols,
    droppedSymbols: cls.droppedSymbols,
    extraSymbols: cls.extraSymbols,
    valueMismatchSymbols: cls.valueMismatchSymbols,
    officialSha256,
    canonicalSha256,
    alertSent: true,
    summary: `chip_reconcile=partial_excluded attempt=${attempt} excluded=${cls.excludedSymbols.length} [${cls.excludedSymbols.slice(0, 10).join(',')}]`,
  }
  await persistChipReconcileEvent(opsDb, outcome, { partial_excluded: true })
  return outcome
}

/**
 * Load latest chip institutional reconcile receipts from existing ops `observability_events`
 * (`domain = 'chip_institutional_reconcile_v1'`). Returns empty map gracefully if absent.
 */
export async function loadChipReconcileReceipts(
  opsDb: D1Database,
  dates: readonly string[],
): Promise<Map<string, ChipReconcileRecord>> {
  const out = new Map<string, ChipReconcileRecord>()
  const uniqueDates = [...new Set(dates)].filter(Boolean)
  if (!uniqueDates.length) return out
  try {
    const placeholders = uniqueDates.map(() => '?').join(',')
    const { results } = await opsDb.prepare(
      `SELECT date, status, evidence
       FROM observability_events
       WHERE domain = ? AND date IN (${placeholders})
       ORDER BY id DESC`,
    ).bind(CHIP_RECONCILE_EVENT_DOMAIN, ...uniqueDates).all<{
      date: string
      status: ChipReconcileStatus
      evidence: string | null
    }>()
    const finalizedDates = new Set<string>()
    for (const row of results ?? []) {
      const d = String(row.date ?? '')
      if (!d || finalizedDates.has(d)) continue
      let parsed: Record<string, unknown> = {}
      try {
        if (row.evidence) parsed = JSON.parse(row.evidence) as Record<string, unknown>
      } catch {
        parsed = {}
      }
      const toSet = (val: unknown): Set<string> =>
        new Set(Array.isArray(val) ? val.map(String) : [])
      const status = (parsed.status as ChipReconcileStatus) ?? row.status
      const record: ChipReconcileRecord = {
        businessDate: d,
        status,
        attempt: Number(parsed.attempt) || 1,
        officialAbsentSymbols: toSet(parsed.official_absent_symbols),
        excludedSymbols: toSet(parsed.excluded_symbols),
        officialSha256: String(parsed.official_sha256 ?? ''),
        canonicalSha256: String(parsed.canonical_sha256 ?? ''),
      }
      if (!out.has(d)) {
        out.set(d, record)
        // CR r3 N3 defense-in-depth: if latest row is `unreconciled`, peek older rows on the same date
        // so a transient outage receipt never lifts an active `retrying`/`partial_excluded` exclusion
        // unless an explicit `ok` receipt superseded it.
        if (status !== 'unreconciled') {
          finalizedDates.add(d)
        }
        continue
      }
      // Latest row for `d` was `unreconciled`; inspect older rows until `ok` or an active exclusion is found.
      if (status === 'ok') {
        finalizedDates.add(d)
      } else if ((status === 'retrying' || status === 'partial_excluded') && record.excludedSymbols.size > 0) {
        const latest = out.get(d)!
        out.set(d, {
          ...latest,
          status,
          excludedSymbols: record.excludedSymbols,
          officialAbsentSymbols: latest.officialAbsentSymbols.size > 0
            ? latest.officialAbsentSymbols
            : record.officialAbsentSymbols,
        })
        finalizedDates.add(d)
      }
    }
  } catch (err) {
    console.warn(`[chip-reconcile] loadChipReconcileReceipts failed for dates=[${uniqueDates.join(',')}]:`, err)
  }
  return out
}
