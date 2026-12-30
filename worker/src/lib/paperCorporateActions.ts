import type { Bindings } from '../types'
import { paperAccountId, paperExecutionDate } from './paperExecutionScope'
import { paperDomainDatabase } from './paperDomainDatabase'
import { batchGetClosingPricesByDomain } from './paperMarketDomainData'
import { getPrevTradingDay } from './paperMarketData'
import { databaseForDataDomain } from './dataDomainRegistry'
import { adjustCanonicalCorporatePriceBasis } from './canonicalTradeLifecycle'
import { prepareCorporateOpeningBasis, readCorporateOpeningBasis } from './paperCorporateOpeningBasis'
import { resolvePriorSessionHaltedValuationFallback } from './haltedHoldings'
import { fetchMissedCorporateSnapshotFromSource } from './paperCorporateSource'
import { paperAccountHeadLock, withDomainTransaction } from './pgDomainTransaction'

export interface SubscriptionRights {
  ratio: number; issued_ratio: number; subscription_price: number
  policy: 'do_not_subscribe'; payment_start: string; payment_deadline: string
  expiry_policy: 'unexercised_original_holder_rights_expire'
  fractional_policy: 'retain_no_automatic_pooling'
  fair_value_per_right: null; valuation_status: 'unobservable'; promotion_eligible: false
  evidence_checksums: string[]; quantity?: number; whole_quantity?: number
}
export interface CorporateAction {
  action_id: string
  symbol: string
  kind: 'cash' | 'stock' | 'exchange' | 'subscription'
  rights?: SubscriptionRights
  ex_date: string
  payable_date: string | null
  cash_per_share: number
  stock_per_share: number
  capital_return_per_share?: number
  official_share_ratio?: number
  stop_date?: string
  cash_quantity_basis?: 'exchange_fraction'
  share_conversion_ratio?: number
  related_exchange_action_id?: string
  fractional_treatment?: 'book_entry_fee' | null
  cash_rounding?: 'floor_twd' | null
}
export interface CorporateActionSuspension {
  symbol: string
  stop_date: string
  resume_date: string
  kind: 'capital_reduction' | 'par_value_change' | 'etf_split' | 'exchange'
  exchange?: string
  official_source: 'official.corporate_suspension'
  action_id?: string | null
}
export interface CorporateActionSnapshot {
  schema_version: 'paper-corporate-source-v1'
  session_date: string
  observed_at: string
  source_checksum: string
  covered_symbols: string[]
  actions: CorporateAction[]
  suspensions?: CorporateActionSuspension[]
  blockers: Record<string, string[]>
  tax_basis: 'gross_before_personal_tax'
}
export interface CorporateEntitlement {
  action_id: string; symbol: string; kind: 'cash' | 'stock' | 'subscription'; ex_date: string
  rights_json?: string | null
  eligible_shares: number; cash_due: number; shares_due: number; share_cost_basis: number
  whole_shares_due: number; fractional_treatment: 'book_entry_fee' | null
  cash_rounding?: 'floor_twd' | null
  position_basis_json?: string | null
  payable_date: string | null; terms_json: string; settled: number
}

const day = (raw: unknown): raw is string => typeof raw === 'string'
  && /^\d{4}-\d{2}-\d{2}$/.test(raw) && Number.isFinite(Date.parse(raw))
  && new Date(raw).toISOString().slice(0, 10) === raw
const nonnegative = (value: unknown): value is number => typeof value === 'number' && Number.isFinite(value) && value >= 0
const terms = (a: CorporateAction) => JSON.stringify([a.symbol, a.kind, a.ex_date, a.cash_per_share, a.stock_per_share,
  a.cash_quantity_basis ?? null, a.share_conversion_ratio ?? null, a.related_exchange_action_id ?? null,
  ...(a.kind === 'subscription' ? [a.rights?.ratio, a.rights?.issued_ratio, a.rights?.subscription_price, a.rights?.policy] : [])])

export function validateSubscriptionRights(r: SubscriptionRights | undefined, exDate: string): void {
  if (!r || ![r.ratio, r.issued_ratio, r.subscription_price].every(n => nonnegative(n) && n > 0)
    || !day(r.payment_start) || !day(r.payment_deadline) || r.payment_start < exDate || r.payment_deadline < r.payment_start
    || r.policy !== 'do_not_subscribe' || r.expiry_policy !== 'unexercised_original_holder_rights_expire'
    || r.fractional_policy !== 'retain_no_automatic_pooling' || r.fair_value_per_right !== null
    || r.valuation_status !== 'unobservable' || r.promotion_eligible !== false
    || !Array.isArray(r.evidence_checksums) || !r.evidence_checksums.length
    || r.evidence_checksums.some(s => !/^[0-9a-f]{64}$/.test(s))) throw new Error('paper_subscription_terms_invalid')
}

/** Decimal announced ratio, not binary floating-point floor (100 * .29 < 29). */
export function corporateStockQuantity(eligible: number, ratio: number): { total: number; whole: number } {
  if (!Number.isSafeInteger(eligible) || eligible < 0 || !nonnegative(ratio)) throw new Error('paper_corporate_quantity_invalid')
  const [mantissa, power = '0'] = ratio.toString().split('e')
  const [integer, fraction = ''] = mantissa.split('.')
  const exponent = Number(power) - fraction.length
  let numerator = BigInt(integer + fraction) * BigInt(eligible), denominator = 1n
  if (exponent >= 0) numerator *= 10n ** BigInt(exponent)
  else denominator = 10n ** BigInt(-exponent)
  const whole = Number(numerator / denominator)
  const total = exponent < 0 ? Number(numerator.toString() + 'e' + exponent) : Number(numerator)
  if (!Number.isSafeInteger(whole) || !Number.isFinite(total)) throw new Error('paper_corporate_quantity_overflow')
  return { whole, total }
}

export function corporateCashEntitlement(eligible: number, action: CorporateAction): number {
  if (!action.cash_quantity_basis) {
    const value = corporateStockQuantity(eligible, action.cash_per_share)
    return action.cash_rounding === 'floor_twd' ? value.whole : value.total
  }
  // Integer decimal arithmetic for the remainder: 101 * .75 -> .75, never
  // floor a binary floating product or pay cash for the full exchanged stock.
  const ratio = String(action.share_conversion_ratio)
  const [mantissa, power = '0'] = ratio.split('e')
  const [integer, fraction = ''] = mantissa.split('.')
  const exponent = Number(power) - fraction.length
  if (exponent >= 0) return 0
  const denominator = 10n ** BigInt(-exponent)
  const remainder = (BigInt(integer + fraction) * BigInt(eligible)) % denominator
  const [cashMantissa, cashPower = '0'] = String(action.cash_per_share).split('e')
  const [cashInteger, cashFraction = ''] = cashMantissa.split('.')
  const cashExponent = Number(cashPower) - cashFraction.length
  let numerator = remainder * BigInt(cashInteger + cashFraction), divisor = denominator
  if (cashExponent >= 0) numerator *= 10n ** BigInt(cashExponent)
  else divisor *= 10n ** BigInt(-cashExponent)
  const value = action.cash_rounding === 'floor_twd' ? Number(numerator / divisor) : Number(numerator) / Number(divisor)
  if (!Number.isFinite(value) || value < 0) throw new Error('paper_corporate_fraction_cash_invalid')
  return value
}

export function validateCorporateSnapshot(
  snapshot: CorporateActionSnapshot,
  sessionDate: string,
  nowMs: number,
  options?: { allowHistoricalSnapshot?: boolean },
): void {
  const allowHistorical = options?.allowHistoricalSnapshot === true
  if (snapshot?.schema_version !== 'paper-corporate-source-v1' || snapshot.session_date !== sessionDate
    || !day(sessionDate) || !/^[a-f0-9]{64}$/.test(snapshot.source_checksum)
    || !Number.isFinite(Date.parse(snapshot.observed_at)) || Date.parse(snapshot.observed_at) > nowMs
    || (!allowHistorical && nowMs - Date.parse(snapshot.observed_at) > 36 * 3600_000)
    || snapshot.tax_basis !== 'gross_before_personal_tax'
    || !Array.isArray(snapshot.covered_symbols) || !Array.isArray(snapshot.actions)
    || !snapshot.blockers || typeof snapshot.blockers !== 'object') throw new Error('paper_corporate_source_invalid')
  if (snapshot.suspensions !== undefined) {
    if (!Array.isArray(snapshot.suspensions)) throw new Error('paper_corporate_source_invalid')
    for (const s of snapshot.suspensions) {
      if (!s || typeof s.symbol !== 'string' || !snapshot.covered_symbols.includes(s.symbol)
        || !day(s.stop_date) || !day(s.resume_date) || s.stop_date >= s.resume_date
        || s.official_source !== 'official.corporate_suspension'
        || !['capital_reduction', 'par_value_change', 'etf_split', 'exchange'].includes(s.kind)) {
        throw new Error('paper_corporate_terms_invalid')
      }
    }
  }
  const ids = new Set<string>()
  for (const a of snapshot.actions) {
    if (!a.action_id || ids.has(a.action_id) || !a.symbol || !snapshot.covered_symbols.includes(a.symbol)
      || !['cash', 'stock', 'exchange', 'subscription'].includes(a.kind) || !day(a.ex_date)
      || (a.stop_date !== undefined && (!day(a.stop_date) || a.stop_date >= a.ex_date))
      || (a.payable_date !== null && (!day(a.payable_date) || a.payable_date < a.ex_date))
      || !nonnegative(a.cash_per_share) || !nonnegative(a.stock_per_share)
      || (a.capital_return_per_share != null && (a.kind !== 'exchange' || !nonnegative(a.capital_return_per_share)))
      || (a.kind === 'exchange' && a.payable_date !== a.ex_date)
      || (a.cash_quantity_basis != null && (a.kind !== 'cash' || a.cash_quantity_basis !== 'exchange_fraction'
        || !nonnegative(a.share_conversion_ratio) || a.share_conversion_ratio <= 0 || !a.related_exchange_action_id))
      || (a.cash_quantity_basis == null && (a.share_conversion_ratio != null || a.related_exchange_action_id != null))
      || (a.fractional_treatment != null && (!['stock', 'exchange'].includes(a.kind) || a.fractional_treatment !== 'book_entry_fee'))
      || (a.official_share_ratio != null && (a.kind !== 'exchange' || a.fractional_treatment !== 'book_entry_fee'
        || !nonnegative(a.official_share_ratio) || a.official_share_ratio <= 0))
      || (a.cash_rounding != null && (a.kind !== 'cash' || a.cash_rounding !== 'floor_twd'))
      || (a.kind === 'subscription' ? a.cash_per_share !== 0 || a.stock_per_share !== 0 || a.payable_date !== null
        : a.kind === 'cash' ? a.cash_per_share <= 0 || a.stock_per_share !== 0
        : a.stock_per_share <= 0 || a.cash_per_share !== 0)) throw new Error('paper_corporate_terms_invalid')
    if (a.kind === 'subscription') validateSubscriptionRights(a.rights, a.ex_date)
    ids.add(a.action_id)
  }
  for (const action of snapshot.actions.filter(a => a.cash_quantity_basis === 'exchange_fraction')) {
    const exchange = snapshot.actions.find(a => a.action_id === action.related_exchange_action_id)
    if (!exchange || exchange.kind !== 'exchange' || exchange.symbol !== action.symbol
      || exchange.ex_date !== action.ex_date || exchange.stock_per_share !== action.share_conversion_ratio) {
      throw new Error('paper_corporate_fraction_exchange_identity_mismatch')
    }
  }
}

export async function outstandingCorporateEntitlements(db: D1Database, accountId: number): Promise<CorporateEntitlement[]> {
  const result = await db.prepare('SELECT * FROM paper_corporate_entitlements_v1 WHERE account_id=? AND settled=0 ORDER BY action_id')
    .bind(accountId).all<CorporateEntitlement>()
  if (!result.success || !Array.isArray(result.results)) throw new Error('paper_corporate_ledger_read_failed')
  return result.results
}

export function corporateReceivableValue(rows: CorporateEntitlement[], prices: Map<string, number>): number {
  return rows.reduce((sum, row) => {
    if (row.kind === 'subscription') {
      // The issuer's exercise price is NOT a market valuation of the right.
      // Recognition/expiry remains durable even when no complete NAV exists.
      throw new Error('paper_subscription_fair_value_unobservable:' + row.action_id)
    }
    if (!nonnegative(row.cash_due) || !nonnegative(row.shares_due)) throw new Error('paper_corporate_receivable_invalid')
    if (row.shares_due === 0) return sum + row.cash_due
    const price = prices.get(row.symbol)
    if (!nonnegative(price) || price <= 0) throw new Error('paper_corporate_receivable_mark_missing:' + row.symbol)
    const shares = row.fractional_treatment === 'book_entry_fee' ? row.whole_shares_due : row.shares_due
    return sum + row.cash_due + shares * price
  }, 0)
}

/** Bounds for risk capacity only. No unpriced right is booked as cash or NAV. */
export function corporateReceivableBounds(rows: CorporateEntitlement[], prices: Map<string, number>) {
  const known = rows.filter(row => row.kind !== 'subscription')
  const lower = corporateReceivableValue(known, prices)
  let upper = lower
  const unpricedRights: string[] = []
  for (const row of rows.filter(row => row.kind === 'subscription')) {
    const rights: SubscriptionRights = JSON.parse(row.rights_json ?? 'null')
    validateSubscriptionRights(rights, row.ex_date)
    const quantity = corporateStockQuantity(row.eligible_shares, rights.ratio)
    if (row.cash_due !== 0 || row.shares_due !== 0 || quantity.total <= 0
      || rights.quantity !== quantity.total || rights.whole_quantity !== quantity.whole) {
      throw new Error('paper_subscription_quantity_mismatch')
    }
    const price = prices.get(row.symbol)
    if (!nonnegative(price) || price <= 0) throw new Error('paper_subscription_underlying_mark_missing:' + row.symbol)
    upper += quantity.total * price
    unpricedRights.push(row.action_id)
  }
  if (!Number.isFinite(upper)) throw new Error('paper_subscription_bound_invalid')
  return { lower, upper, unpricedRights: unpricedRights.sort(), complete: unpricedRights.length === 0 }
}

/**
 * AUD-20: a mark for a missing quote is a dated close — today's exact close once published,
 * otherwise the previous trading session's exact close. Never an older close.
 */
async function datedCloseFallback(env: Pick<Bindings, 'DB'> & Partial<Bindings>, symbols: string[],
  today: string): Promise<Map<string, number>> {
  if (!symbols.length) return new Map()
  const closes = await batchGetClosingPricesByDomain(env, symbols, today)
  const remaining = symbols.filter(symbol => !closes.has(symbol))
  if (!remaining.length) return closes
  const previous = await getPrevTradingDay(databaseForDataDomain(env, 'core'), env.KV, today)
  for (const [symbol, price] of await batchGetClosingPricesByDomain(env, remaining, previous)) closes.set(symbol, price)
  return closes
}

export async function corporateAccountRiskBounds(env: Pick<Bindings, 'DB'> & Partial<Bindings>,
  accountId: number, quotePrices = new Map<string, number>()) {
  const rows = await outstandingCorporateEntitlements(paperDomainDatabase(env), accountId)
  const missing = [...new Set(rows.filter(r => (r.shares_due > 0 || r.kind === 'subscription')
    && !quotePrices.has(r.symbol)).map(r => r.symbol))]
  const today = new Date(paperExecutionDate().getTime() + 8 * 3600_000).toISOString().slice(0, 10)
  const fallback = await datedCloseFallback(env, missing, today)
  return corporateReceivableBounds(rows, new Map([...fallback, ...quotePrices]))
}

/**
 * Card #208 (r3 F2 / SPEC Appendix #15): list Taiwan trading days strictly between
 * `afterDate` and `beforeDate` (skipping weekends and `holiday:{date}` KV keys).
 */
async function listMissedTradingDaysBetween(
  afterDate: string,
  beforeDate: string,
  kv?: KVNamespace,
): Promise<string[]> {
  if (!day(afterDate) || !day(beforeDate) || afterDate >= beforeDate) return []
  const missed: string[] = []
  let cursorMs = Date.parse(`${afterDate}T00:00:00.000Z`) + 86_400_000
  const endMs = Date.parse(`${beforeDate}T00:00:00.000Z`)
  for (let step = 0; step < 90 && cursorMs < endMs; step += 1) {
    const dt = new Date(cursorMs)
    const dow = dt.getUTCDay()
    if (dow !== 0 && dow !== 6) {
      const iso = dt.toISOString().slice(0, 10)
      const isHoliday = kv ? Boolean(await kv.get(`holiday:${iso}`).catch(() => null)) : false
      if (!isHoliday) missed.push(iso)
    }
    cursorMs += 86_400_000
  }
  return missed
}

async function loadAppliedExchangeActionIds(db: D1Database, accountId: number): Promise<Set<string>> {
  const applied = new Set<string>()
  const rows = await db.prepare(
    "SELECT detail_json FROM paper_execution_events WHERE account_id=? AND event_type='corporate_share_conversion'",
  ).bind(accountId).all<{ detail_json: string | null }>()
  if (!rows.success || !Array.isArray(rows.results)) {
    throw new Error('paper_corporate_conversion_history_read_failed')
  }
  for (const row of rows.results) {
    if (!row.detail_json) continue
    try {
      const parsed = JSON.parse(row.detail_json)
      if (typeof parsed?.action_id === 'string' && parsed.action_id) applied.add(parsed.action_id)
    } catch {
      // Ignore malformed legacy detail_json.
    }
  }
  return applied
}

export async function processCorporateActionsFromSource(env: Bindings, sessionDate: string): Promise<void> {
  const raw = await env.KV.get(`market:corporate_actions:v1:${sessionDate}`)
  if (!raw) throw new Error('paper_corporate_source_snapshot_missing:' + sessionDate)
  const snapshot: CorporateActionSnapshot = JSON.parse(raw)
  const nowMs = paperExecutionDate().getTime()
  validateCorporateSnapshot(snapshot, sessionDate, nowMs)

  const db = paperDomainDatabase(env)
  const accountId = paperAccountId()
  // Fast retry path: if today's corporate session already committed, delegate directly without re-scanning missed days.
  const alreadyDone = await db.prepare(
    'SELECT source_checksum FROM paper_corporate_sessions_v1 WHERE account_id=? AND session_date=?',
  ).bind(accountId, sessionDate).first<{ source_checksum: string }>()
  if (alreadyDone) {
    await processPaperCorporateActions(env, sessionDate, snapshot, new Map())
    return
  }

  // Card #208 (r3 Bonus #2): load already-applied exchange action_ids up front so completed
  // conversions with pending cash refunds never redundantly re-query reference closes.
  const appliedExchangeIds = await loadAppliedExchangeActionIds(db, accountId)

  // Card #208 (r3 F2 / SPEC Appendix #15): detect any missed trading days strictly between the
  // last completed `paper_corporate_sessions_v1` session and `sessionDate`. For each missed day:
  // load its KV snapshot (30d TTL) or query the corporate source if absent (fail loudly if unreachable),
  // and collect any unapplied exchange + companion cash legs to replay atomically.
  let effectiveSnapshot: CorporateActionSnapshot = snapshot
  const lastCompleted = await db.prepare(
    'SELECT MAX(session_date) AS last_date FROM paper_corporate_sessions_v1 WHERE account_id=? AND session_date<?',
  ).bind(accountId, sessionDate).first<{ last_date: string | null }>()
  if (lastCompleted?.last_date && day(lastCompleted.last_date)) {
    const missedDays = await listMissedTradingDaysBetween(lastCompleted.last_date, sessionDate, env.KV)
    if (missedDays.length > 0) {
      const [posResp, outstandingRows] = await Promise.all([
        db.prepare('SELECT symbol, entry_date FROM paper_positions WHERE account_id=? AND shares>0').bind(accountId).all<{ symbol: string; entry_date: string | null }>(),
        outstandingCorporateEntitlements(db, accountId),
      ])
      if (!posResp.success || !Array.isArray(posResp.results)) {
        throw new Error('paper_corporate_positions_read_failed')
      }
      // A position opened on or after the missed day had no opening entitlement that day.
      const requiredSymbolsOn = (missedDate: string) => [...new Set([
        ...posResp.results.filter((r) => !r.entry_date || r.entry_date.slice(0, 10) < missedDate).map((r) => String(r.symbol)),
        ...outstandingRows.filter((r) => r.ex_date <= missedDate).map((r) => r.symbol),
      ])].sort()
      const outstandingIds = outstandingRows.map((r) => r.action_id).sort()
      const mergedActions: CorporateAction[] = [...snapshot.actions]
      const mergedActionIds = new Set<string>(mergedActions.map((a) => a.action_id))
      const mergedCovered = new Set<string>(snapshot.covered_symbols)

      for (const missedDate of missedDays) {
        const requiredSymbols = requiredSymbolsOn(missedDate)
        const rawMissed = await env.KV.get(`market:corporate_actions:v1:${missedDate}`)
        let missedSnapshot: CorporateActionSnapshot
        if (rawMissed) {
          missedSnapshot = JSON.parse(rawMissed) as CorporateActionSnapshot
          validateCorporateSnapshot(missedSnapshot, missedDate, nowMs, { allowHistoricalSnapshot: true })
          for (const sym of requiredSymbols) {
            if (!missedSnapshot.covered_symbols.includes(sym) || (missedSnapshot.blockers[sym]?.length ?? 0) > 0) {
              throw new Error(`paper_corporate_missed_session_coverage_missing:${missedDate}:${sym}`)
            }
          }
        } else {
          missedSnapshot = await fetchMissedCorporateSnapshotFromSource(
            env,
            missedDate,
            sessionDate,
            requiredSymbols,
            outstandingIds,
          )
        }
        const missedExchanges = missedSnapshot.actions.filter(
          (a) => a.kind === 'exchange' && a.ex_date === missedDate && !appliedExchangeIds.has(a.action_id),
        )
        if (missedExchanges.length === 0) continue
        const exchangeKeys = new Set(missedExchanges.map((a) => `${a.symbol}|${a.ex_date}`))
        for (const action of missedSnapshot.actions) {
          const isTargetExchange = action.kind === 'exchange' && action.ex_date === missedDate && !appliedExchangeIds.has(action.action_id)
          const isCompanionCash = action.kind === 'cash' && exchangeKeys.has(`${action.symbol}|${action.ex_date}`)
          if (!isTargetExchange && !isCompanionCash) continue
          if (!mergedActionIds.has(action.action_id)) {
            mergedActions.push(action)
            mergedActionIds.add(action.action_id)
            mergedCovered.add(action.symbol)
          }
        }
      }

      if (mergedActions.length !== snapshot.actions.length) {
        effectiveSnapshot = {
          ...snapshot,
          covered_symbols: [...mergedCovered].sort(),
          actions: mergedActions,
        }
      }
    }
  }

  const todaySymbols = [...new Set(effectiveSnapshot.actions.filter(a => a.ex_date === sessionDate).map(a => a.symbol))]
  const previousCloses = await corporateReferenceCloses(env, todaySymbols, sessionDate)
  // Card #208 (r2 F3 / r3 F2 / r3 Bonus #2): resolve reference closes ONLY for unapplied prior-day
  // exchange actions (skipping already-applied exchanges whose cash refund is still pending).
  const priorExchangeDates = new Map<string, Set<string>>()
  for (const action of effectiveSnapshot.actions) {
    if (action.kind !== 'exchange' || action.ex_date >= sessionDate) continue
    if (appliedExchangeIds.has(action.action_id)) continue
    let set = priorExchangeDates.get(action.ex_date)
    if (!set) {
      set = new Set<string>()
      priorExchangeDates.set(action.ex_date, set)
    }
    set.add(action.symbol)
  }
  for (const [exDate, symSet] of priorExchangeDates) {
    const refCloses = await corporateReferenceCloses(env, [...symSet], exDate)
    for (const [sym, price] of refCloses) {
      previousCloses.set(`${sym}@${exDate}`, price)
      if (!previousCloses.has(sym)) previousCloses.set(sym, price)
    }
  }
  await processPaperCorporateActions(env, sessionDate, effectiveSnapshot, previousCloses)
}

/**
 * AUD-20 + Card #208 (r2 F3 / SPEC Appendix #13 & #17):
 * The reference close is the previous trading session's exact close (weekend and holiday:* aware).
 * If a symbol has no previous-session close ONLY because it is confirmed officially halted on
 * `previousSession` (via exchange halt table OR corporate-action stop_date suspension), use the
 * verified pre-halt last close. Unconfirmed missing closes still fail closed (`paper_corporate_previous_close_missing`).
 */
export async function corporateReferenceCloses(env: Pick<Bindings, 'DB' | 'KV'> & Partial<Bindings>, symbols: string[],
  sessionDate: string): Promise<Map<string, number>> {
  if (!symbols.length) return new Map()
  const previousSession = await getPrevTradingDay(databaseForDataDomain(env, 'core'), env.KV, sessionDate)
  const closes = await batchGetClosingPricesByDomain(env, symbols, previousSession)
  const missing = symbols.filter((symbol) => !closes.has(symbol))
  if (missing.length > 0 && env.KV) {
    const priorHalted = await resolvePriorSessionHaltedValuationFallback(env, {
      previousSession,
      symbols: missing,
      refreshTradeDate: sessionDate,
      resumeSnapshotDate: sessionDate,
    }).catch(() => new Map())
    for (const [symbol, record] of priorHalted) {
      closes.set(symbol, record.last_close)
    }
  }
  return closes
}

/** Common NAV consumer. This never changes the available-cash calculation. */
export async function corporateAccountReceivablesValue(env: Pick<Bindings, 'DB'> & Partial<Bindings>,
  accountId: number, quotePrices = new Map<string, number>()): Promise<number> {
  const rows = await outstandingCorporateEntitlements(paperDomainDatabase(env), accountId)
  const missing = [...new Set(rows.filter(r => r.shares_due > 0 && !quotePrices.has(r.symbol)).map(r => r.symbol))]
  const today = new Date(paperExecutionDate().getTime() + 8 * 3600_000).toISOString().slice(0, 10)
  const fallback = await datedCloseFallback(env, missing, today)
  return corporateReceivableValue(rows, new Map([...fallback, ...quotePrices]))
}

/** Morning transaction: entitlement before any ex-date trade, cash/stock only on
 * the documented payable date. A retry cannot entitle a newly bought position.
 * Unknown stock delivery dates remain valued, non-tradable receivables.
 */
export async function processPaperCorporateActions(env: Bindings, sessionDate: string,
  snapshot: CorporateActionSnapshot, previousCloses: Map<string, number>): Promise<void> {
  const db = paperDomainDatabase(env), accountId = paperAccountId()
  let now = paperExecutionDate()
  const startedAt = now.getTime()
  validateCorporateSnapshot(snapshot, sessionDate, now.getTime())
  await withDomainTransaction(
    env,
    'paper',
    [paperAccountHeadLock(accountId)],
    async () => {
  const done = await db.prepare('SELECT source_checksum FROM paper_corporate_sessions_v1 WHERE account_id=? AND session_date=?')
    .bind(accountId, sessionDate).first<{ source_checksum: string }>()
  if (done) {
    if (done.source_checksum !== snapshot.source_checksum) throw new Error('paper_corporate_session_source_changed')
    // Validate new evidence on retry; legacy absence is not fabricated history.
    await readCorporateOpeningBasis(db, accountId, sessionDate)
    return
  }
  // Late first execution cannot reconstruct entitlement from post-trade holdings.
  if (now.toISOString() >= sessionDate + 'T01:00:00.000Z') throw new Error('paper_corporate_exdate_opening_state_required')
  const positionResult = await db.prepare('SELECT * FROM paper_positions WHERE account_id=? AND shares>0').bind(accountId).all<any>()
  if (!positionResult.success || !Array.isArray(positionResult.results)) throw new Error('paper_corporate_positions_read_failed')
  const positions = positionResult.results
  const outstanding = await outstandingCorporateEntitlements(db, accountId)
  for (const symbol of new Set([...positions.map(p => String(p.symbol)), ...outstanding.map(p => p.symbol)])) {
    if (!snapshot.covered_symbols.includes(symbol) || (snapshot.blockers[symbol]?.length ?? 0) > 0) {
      throw new Error('paper_corporate_source_coverage_missing:' + symbol)
    }
  }
  // The ownership observation is complete only after these reads. A slow
  // response crossing open cannot be relabeled with the earlier request clock.
  now = paperExecutionDate()
  if (now.getTime() < startedAt) throw new Error('paper_corporate_opening_clock_regressed')
  if (now.toISOString() >= sessionDate + 'T01:00:00.000Z') throw new Error('paper_corporate_exdate_opening_state_required')
  const openingStatement = await prepareCorporateOpeningBasis(db, {
    schema_version: 'paper-corporate-opening-basis-v1', account_id: accountId, session_date: sessionDate,
    observed_at: now.toISOString(), source_checksum: snapshot.source_checksum, positions, actions: snapshot.actions,
  })
  const statements: D1PreparedStatement[] = []
  // A marker inserted last makes the entire D1 batch retry-idempotent. Conflict
  // on a concurrent first runner rolls back its earlier account mutations.
  const pending = [...outstanding]
  for (const row of outstanding) {
    const action = snapshot.actions.find(a => a.action_id === row.action_id)
    if (!action || terms(action) !== row.terms_json) throw new Error('paper_corporate_outstanding_terms_changed:' + row.action_id)
    if (row.kind === 'subscription') {
      const quantity = corporateStockQuantity(row.eligible_shares, action.rights!.ratio)
      row.rights_json = JSON.stringify({ ...action.rights, quantity: quantity.total, whole_quantity: quantity.whole })
      statements.push(db.prepare('UPDATE paper_corporate_entitlements_v1 SET rights_json=? WHERE account_id=? AND action_id=? AND settled=0')
        .bind(row.rights_json, accountId, row.action_id))
      continue
    }
    if (row.payable_date !== action.payable_date || row.fractional_treatment !== (action.fractional_treatment ?? null)
      || (row.cash_rounding ?? null) !== (action.cash_rounding ?? null)) {
      row.payable_date = action.payable_date
      row.fractional_treatment = action.fractional_treatment ?? null
      row.cash_rounding = action.cash_rounding ?? null
      row.cash_due = corporateCashEntitlement(row.eligible_shares, action)
      statements.push(db.prepare('UPDATE paper_corporate_entitlements_v1 SET payable_date=?,fractional_treatment=?,cash_rounding=?,cash_due=? WHERE account_id=? AND action_id=? AND settled=0')
        .bind(row.payable_date, row.fractional_treatment, row.cash_rounding, row.cash_due, accountId, row.action_id))
    }
  }
  // Card #208 (r2 F3 / SPEC Appendix #13): track already-applied exchange action_ids so
  // (a) an exchange conversion is never applied twice across reruns/days, and
  // (b) a missed prior-day exchange (e.g. day D failed) is caught up atomically on day D+1
  //     instead of being silently skipped forever.
  const appliedExchangeIds = new Set<string>()
  const appliedConvRows = await db.prepare(
    "SELECT detail_json FROM paper_execution_events WHERE account_id=? AND event_type='corporate_share_conversion'",
  ).bind(accountId).all<{ detail_json: string | null }>()
  if (!appliedConvRows.success || !Array.isArray(appliedConvRows.results)) {
    throw new Error('paper_corporate_conversion_history_read_failed')
  }
  for (const row of appliedConvRows.results) {
    if (!row.detail_json) continue
    try {
      const parsed = JSON.parse(row.detail_json)
      if (typeof parsed?.action_id === 'string' && parsed.action_id) appliedExchangeIds.add(parsed.action_id)
    } catch {
      // Ignore malformed legacy detail_json.
    }
  }
  const catchUpExchangeDatesBySymbol = new Map<string, string[]>()
  const catchUpExchangeKeys = new Set<string>()
  const positionBySymbol = new Map<string, any>(positions.map(p => [String(p.symbol), p]))
  for (const action of snapshot.actions) {
    if (action.kind !== 'exchange' || action.ex_date >= sessionDate) continue
    if (appliedExchangeIds.has(action.action_id)) continue
    const pos = positionBySymbol.get(action.symbol)
    if (!pos) continue
    const entryDate = typeof pos.entry_date === 'string' ? pos.entry_date.slice(0, 10) : null
    if (entryDate && entryDate > action.ex_date) continue
    try {
      const postExOrder = await db.prepare(
        'SELECT id FROM paper_orders WHERE account_id=? AND symbol=? AND substr(created_at,1,10)>=? LIMIT 1',
      ).bind(accountId, action.symbol, action.ex_date).first<{ id: number }>()
      if (postExOrder?.id) {
        throw new Error('paper_corporate_historical_capital_event_requires_reconciliation:' + action.action_id)
      }
    } catch (error) {
      if (!/no such table/i.test(String(error))) throw error
    }
    const key = `${action.symbol}|${action.ex_date}`
    if (!catchUpExchangeKeys.has(key)) {
      catchUpExchangeKeys.add(key)
      const list = catchUpExchangeDatesBySymbol.get(action.symbol) ?? []
      list.push(action.ex_date)
      catchUpExchangeDatesBySymbol.set(action.symbol, list)
    }
  }
  for (const list of catchUpExchangeDatesBySymbol.values()) list.sort()

  // A newly observable OLD cash dividend belongs to its original owner, even
  // after sale/rebuy. Never use today's quantity or rewrite old fills/stops.
  // Existing identities (including settled ones) prevent cross-day repayment.
  for (const action of snapshot.actions.filter(a => a.kind === 'cash' && a.ex_date < sessionDate)) {
    if (catchUpExchangeKeys.has(`${action.symbol}|${action.ex_date}`)) continue
    const existing = await db.prepare('SELECT * FROM paper_corporate_entitlements_v1 WHERE account_id=? AND action_id=?')
      .bind(accountId, action.action_id).first<CorporateEntitlement>()
    if (existing) {
      if (existing.terms_json !== terms(action)) throw new Error('paper_corporate_recorded_terms_changed:' + action.action_id)
      continue
    }
    if (action.cash_quantity_basis || snapshot.actions.some(a => a.kind === 'exchange'
      && a.symbol === action.symbol && a.ex_date === action.ex_date)) {
      throw new Error('paper_corporate_historical_capital_event_requires_reconciliation:' + action.action_id)
    }
    if (!snapshot.covered_symbols.includes(action.symbol) || snapshot.blockers[action.symbol]?.length) {
      throw new Error('paper_corporate_source_coverage_missing:' + action.symbol)
    }
    const basis = await readCorporateOpeningBasis(db, accountId, action.ex_date, now.getTime())
    if (!basis) throw new Error('paper_corporate_historical_opening_basis_missing:' + action.action_id)
    const position = basis.positions.find(p => p.symbol === action.symbol)
    if (!position) continue // A verified empty original holding, NOT missing history.
    const eligible = Number(position.shares), cashDue = corporateCashEntitlement(eligible, action)
    if (!cashDue) continue
    const row: CorporateEntitlement = { action_id: action.action_id, symbol: action.symbol, kind: 'cash',
      ex_date: action.ex_date, eligible_shares: eligible, cash_due: cashDue, shares_due: 0,
      whole_shares_due: 0, share_cost_basis: 0, fractional_treatment: null,
      cash_rounding: action.cash_rounding ?? null, payable_date: action.payable_date,
      terms_json: terms(action), settled: 0 }
    pending.push(row)
    statements.push(db.prepare(`INSERT INTO paper_corporate_entitlements_v1
      (account_id,action_id,symbol,kind,ex_date,eligible_shares,cash_due,shares_due,share_cost_basis,
       payable_date,terms_json,source_checksum,recognized_at,whole_shares_due,fractional_treatment,cash_rounding,position_basis_json)
      VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`)
      .bind(accountId, row.action_id, row.symbol, row.kind, row.ex_date, eligible, cashDue, 0, 0,
        row.payable_date, row.terms_json, snapshot.source_checksum, now.toISOString(), 0, null,
        row.cash_rounding, JSON.stringify(position)))
    // Explicit prior-period correction, not today's trading gain. Keep source
    // and original ownership links for independent accounting/performance audit.
    statements.push(db.prepare(`INSERT INTO paper_execution_events
      (account_id,trade_date,event_type,status,reason,detail_json,source,created_at) VALUES(?,?,?,?,?,?,?,?)`)
      .bind(accountId, sessionDate, 'corporate_cash_correction', 'recorded', 'late_original_cash',
        JSON.stringify({ action_id: action.action_id, ex_date: action.ex_date, eligible_shares: eligible,
          cash_due: cashDue, source_checksum: snapshot.source_checksum,
          opening_source_checksum: basis.source_checksum, opening_observed_at: basis.observed_at,
          recognized_at: now.toISOString(), prospective_backfill_credit: 0 }),
        'paper_corporate_actions_v1', now.toISOString()))
  }
  const conversionAudits: D1PreparedStatement[] = []
  for (const rawPosition of positions) {
    const position = { ...rawPosition }
    const targetExDates = [...(catchUpExchangeDatesBySymbol.get(String(position.symbol)) ?? []), sessionDate]
    for (const actionExDate of targetExDates) {
      const actions = snapshot.actions.filter(a => {
        if (a.symbol !== position.symbol || a.ex_date !== actionExDate) return false
        if (a.kind === 'exchange' && appliedExchangeIds.has(a.action_id)) return false
        return true
      })
      if (!actions.length) continue
      if (!Number.isSafeInteger(position.shares) || position.shares <= 0 || !nonnegative(position.avg_cost)) {
        throw new Error('paper_corporate_opening_position_invalid')
      }
      const exchanges = actions.filter(a => a.kind === 'exchange')
      const subscriptions = actions.filter(a => a.kind === 'subscription')
      const dividends = actions.filter((a): a is CorporateAction & { kind: 'cash' | 'stock' } => a.kind === 'cash' || a.kind === 'stock')
      if (subscriptions.length > 1 || exchanges.length > 1 || (exchanges.length && (subscriptions.length > 0 || dividends.some(a => a.kind === 'stock')
        || outstanding.some(r => r.symbol === position.symbol && r.shares_due > 0)))) {
        throw new Error('paper_corporate_combined_share_conversion_terms_required:' + position.symbol)
      }
      const exchange = exchanges[0]
      const cash = dividends.filter(a => !a.cash_quantity_basis).reduce((s, a) => s + a.cash_per_share, 0)
      const stock = dividends.reduce((s, a) => s + a.stock_per_share, 0)
      const conversion = exchange?.stock_per_share ?? 1
      const returnOfCapital = exchange?.capital_return_per_share ?? 0
      if (returnOfCapital > cash) throw new Error('paper_corporate_capital_cash_leg_missing')
      const sharesBeforeAction = position.shares
      let nextShares = position.shares
      let nextOriginalShares = position.original_shares
      if (exchange) {
        const converted = corporateStockQuantity(position.shares, conversion)
        if (exchange.official_share_ratio != null
          && corporateStockQuantity(position.shares, exchange.official_share_ratio).whole !== converted.whole) {
          throw new Error('paper_corporate_disclosed_quantity_conflict')
        }
        // Exchange fractional units have distinct issuer cash/election terms.
        // Do not create free tradable fractions or round them out of NAV.
        if (converted.total !== converted.whole && exchange.fractional_treatment !== 'book_entry_fee' && !dividends.some(a => a.kind === 'cash'
          && a.cash_quantity_basis === 'exchange_fraction' && a.related_exchange_action_id === exchange.action_id
          && a.share_conversion_ratio === conversion)) throw new Error('paper_corporate_exchange_fractional_terms_required')
        const original = position.original_shares == null ? null
          : corporateStockQuantity(position.original_shares, conversion).whole
        nextShares = converted.whole
        nextOriginalShares = original
        statements.push(db.prepare('UPDATE paper_positions SET shares=?,original_shares=? WHERE account_id=? AND symbol=?')
          .bind(converted.whole, original, accountId, position.symbol))
        // O04: an exchange has no entitlement row; record its share change so NAV reconciliation can explain it.
        const auditDetail = actionExDate === sessionDate
          ? { action_id: exchange.action_id, shares_before: position.shares, shares_after: converted.whole }
          : { action_id: exchange.action_id, ex_date: actionExDate, shares_before: position.shares, shares_after: converted.whole }
        conversionAudits.push(db.prepare(`INSERT INTO paper_execution_events
          (account_id,trade_date,symbol,event_type,status,reason,detail_json,source,created_at) VALUES(?,?,?,?,?,?,?,?,?)`)
          .bind(accountId, sessionDate, position.symbol, 'corporate_share_conversion', 'recorded', 'exchange',
            JSON.stringify(auditDetail),
            'paper_corporate_actions_v1', now.toISOString()))
        appliedExchangeIds.add(exchange.action_id)
      }
      const previousClose = previousCloses.get(`${position.symbol}@${actionExDate}`) ?? previousCloses.get(position.symbol)
      if (!nonnegative(previousClose) || previousClose <= cash) throw new Error('paper_corporate_previous_close_missing:' + position.symbol)
      const subscription = subscriptions[0]?.rights
      const paidRatio = subscription?.issued_ratio ?? 0
      const paidAmount = paidRatio * (subscription?.subscription_price ?? 0)
      // Theoretical ex-right price basis is for stops only, NEVER booked as NAV
      // or as the holder's (different) subscription-right quantity/value.
      const factor = (previousClose - cash + paidAmount) / previousClose / ((1 + stock + paidRatio) * conversion)
      const lifecycle = adjustCanonicalCorporatePriceBasis(position.trade_lifecycle_json, factor, actions.map(a => a.action_id), actionExDate)
      // Preserve the economic stop distance; an exchange adjustment is not a loss.
      // avg_cost nets every cash leg per share (dividend and capital return), so a sale's
      // realized P&L is total return and matches the factor-adjusted entry_price basis.
      statements.push(db.prepare(`UPDATE paper_positions SET avg_cost=MAX(0,avg_cost-?)/?,
        entry_price=entry_price*?, initial_stop=initial_stop*?, trailing_stop=trailing_stop*?,
        highest_since_entry=highest_since_entry*?, tp1_price=tp1_price*?, tp2_price=tp2_price*?, trade_lifecycle_json=?, updated_at=?
        WHERE account_id=? AND symbol=?`).bind(cash, (1 + stock) * conversion, factor, factor, factor, factor, factor, factor,
        lifecycle, now.toISOString(), accountId, position.symbol))
      for (const action of subscriptions) {
        const quantity = corporateStockQuantity(sharesBeforeAction, action.rights!.ratio)
        const row: CorporateEntitlement = { action_id: action.action_id, symbol: action.symbol, kind: 'subscription',
          ex_date: action.ex_date, eligible_shares: sharesBeforeAction, cash_due: 0, shares_due: 0,
          whole_shares_due: 0, share_cost_basis: 0, fractional_treatment: null, payable_date: null,
          terms_json: terms(action), settled: 0,
          rights_json: JSON.stringify({ ...action.rights, quantity: quantity.total, whole_quantity: quantity.whole }) }
        pending.push(row)
        statements.push(db.prepare(`INSERT INTO paper_corporate_entitlements_v1
          (account_id,action_id,symbol,kind,ex_date,eligible_shares,terms_json,source_checksum,recognized_at,rights_json)
          VALUES(?,?,?,?,?,?,?,?,?,?)`).bind(accountId, row.action_id, row.symbol, row.kind, row.ex_date,
          row.eligible_shares, row.terms_json, snapshot.source_checksum, now.toISOString(), row.rights_json))
      }
      for (const action of dividends) {
        if (actionExDate < sessionDate) {
          const existingDiv = await db.prepare('SELECT 1 AS present FROM paper_corporate_entitlements_v1 WHERE account_id=? AND action_id=?')
            .bind(accountId, action.action_id).first<{ present: number }>()
          if (existingDiv?.present) continue
        }
        const quantity = corporateStockQuantity(sharesBeforeAction, action.stock_per_share)
        const cashDue = corporateCashEntitlement(sharesBeforeAction, action)
        if (cashDue === 0 && quantity.total === 0) continue
        const row: CorporateEntitlement = { action_id: action.action_id, symbol: action.symbol, kind: action.kind,
          ex_date: action.ex_date, eligible_shares: sharesBeforeAction,
          cash_due: cashDue, shares_due: quantity.total,
          cash_rounding: action.cash_rounding ?? null,
          whole_shares_due: quantity.whole, fractional_treatment: action.fractional_treatment ?? null,
          share_cost_basis: stock > 0 ? position.avg_cost / (1 + stock) : 0,
          payable_date: action.payable_date, terms_json: terms(action), settled: 0 }
        if (action.kind === 'stock') {
          const basis = { ...position, avg_cost: row.share_cost_basis, trade_lifecycle_json: lifecycle }
          for (const key of ['entry_price', 'initial_stop', 'trailing_stop', 'highest_since_entry', 'tp1_price', 'tp2_price']) {
            basis[key] = position[key] == null ? null : position[key] * factor
          }
          row.position_basis_json = JSON.stringify(basis)
        }
        pending.push(row)
        statements.push(db.prepare(`INSERT INTO paper_corporate_entitlements_v1
          (account_id,action_id,symbol,kind,ex_date,eligible_shares,cash_due,shares_due,share_cost_basis,
           payable_date,terms_json,source_checksum,recognized_at,whole_shares_due,fractional_treatment,cash_rounding,position_basis_json) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`)
          .bind(accountId, row.action_id, row.symbol, row.kind, row.ex_date, row.eligible_shares,
            row.cash_due, row.shares_due, row.share_cost_basis, row.payable_date, row.terms_json,
            snapshot.source_checksum, now.toISOString(), row.whole_shares_due, row.fractional_treatment, row.cash_rounding,
            row.position_basis_json ?? null))
      }
      // Keep in-memory position state aligned if a catch-up date precedes a same-day action.
      position.shares = nextShares
      position.original_shares = nextOriginalShares
      position.avg_cost = Math.max(0, position.avg_cost - cash) / ((1 + stock) * conversion)
      for (const key of ['entry_price', 'initial_stop', 'trailing_stop', 'highest_since_entry', 'tp1_price', 'tp2_price']) {
        if (position[key] != null) position[key] = position[key] * factor
      }
      position.trade_lifecycle_json = lifecycle
    }
  }
  for (const row of pending) {
    if (row.kind === 'subscription') {
      const right = JSON.parse(row.rights_json!) as SubscriptionRights
      validateSubscriptionRights(right, row.ex_date)
      // The original holder's deadline is inclusive. A subsequent placement
      // deadline never prolongs this account's right. No cash/share delivery.
      if (sessionDate > right.payment_deadline) statements.push(db.prepare(
        'UPDATE paper_corporate_entitlements_v1 SET settled=1,settled_at=? WHERE account_id=? AND action_id=? AND settled=0')
        .bind(now.toISOString(), accountId, row.action_id))
      continue
    }
    if (!row.payable_date || row.payable_date > sessionDate) continue
    if (row.kind === 'cash') {
      if (!Number.isInteger(row.cash_due) && row.cash_rounding == null) {
        throw new Error('paper_corporate_cash_rounding_terms_missing:' + row.action_id)
      }
      statements.push(db.prepare('UPDATE paper_accounts SET cash=cash+?, updated_at=? WHERE id=?')
        .bind(row.cash_due, now.toISOString(), accountId))
    } else {
      // Fractional rights need the issuer's cash-in-lieu settlement; never round
      // them into free stock or drop them from economic NAV.
      if (row.shares_due !== row.whole_shares_due && row.fractional_treatment !== 'book_entry_fee') {
        throw new Error('paper_corporate_fractional_delivery_terms_missing:' + row.action_id)
      }
      if (row.whole_shares_due > 0) {
        const basis = row.position_basis_json ? JSON.parse(row.position_basis_json) : null
        if (!basis || basis.symbol !== row.symbol || basis.account_id !== accountId) {
          throw new Error('paper_corporate_position_basis_missing:' + row.action_id)
        }
        // If the old holding was sold before delivery, restore its own exit
        // owner/adjusted anchors; do not create an ownerless default strategy.
        // An existing newer holding keeps its current lifecycle on the upsert.
        statements.push(db.prepare(`INSERT INTO paper_positions(account_id,symbol,name,shares,avg_cost,
          entry_price,entry_date,updated_at,initial_stop,trailing_stop,highest_since_entry,
          stop_multiplier,tp1_price,tp2_price,tp1_hit,original_shares,trade_lifecycle_json)
          VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?) ON CONFLICT(account_id,symbol) DO UPDATE SET
          avg_cost=(paper_positions.shares*paper_positions.avg_cost+excluded.shares*excluded.avg_cost)/(paper_positions.shares+excluded.shares),
          shares=paper_positions.shares+excluded.shares, updated_at=excluded.updated_at`)
          .bind(accountId, row.symbol, basis.name ?? row.symbol, row.whole_shares_due, row.share_cost_basis,
            basis.entry_price ?? row.share_cost_basis, basis.entry_date ?? row.ex_date, now.toISOString(),
            basis.initial_stop ?? null, basis.trailing_stop ?? null, basis.highest_since_entry ?? null,
            basis.stop_multiplier ?? 2, basis.tp1_price ?? null, basis.tp2_price ?? null,
            basis.tp1_hit ?? 0, row.whole_shares_due, basis.trade_lifecycle_json ?? null))
      }
    }
    statements.push(db.prepare('UPDATE paper_corporate_entitlements_v1 SET settled=1, settled_at=? WHERE account_id=? AND action_id=? AND settled=0')
      .bind(now.toISOString(), accountId, row.action_id))
  }
  statements.push(db.prepare('INSERT INTO paper_corporate_sessions_v1(account_id,session_date,source_checksum,processed_at) VALUES(?,?,?,?)')
    .bind(accountId, sessionDate, snapshot.source_checksum, now.toISOString()))
  // Do not split the transaction into partial accrual/cash writes.
  if (statements.length > 100) throw new Error('paper_corporate_atomic_batch_limit_exceeded')
  // Keep the existing economic-operation capacity. One mandatory audit insert
  // must not turn an otherwise valid session into a new capacity failure.
  // D1's 100 bound-parameter limit is per statement, not per batch.
  statements.unshift(openingStatement)
  // Audit rows ride in the same transaction without reducing the economic capacity above.
  statements.push(...conversionAudits)
  const beforeCommit = paperExecutionDate()
  if (beforeCommit.getTime() < now.getTime()) throw new Error('paper_corporate_opening_clock_regressed')
  if (beforeCommit.toISOString() >= sessionDate + 'T01:00:00.000Z') throw new Error('paper_corporate_exdate_opening_state_required')
  const results = await db.batch(statements)
  if (results.length !== statements.length || results.some(r => r.success !== true)) throw new Error('paper_corporate_transaction_incomplete')
    },
    { onLockTimeout: 'fail_fast' },
  )
}

// Card #957 (P4 paper Phase 1 Batch 957-ng): PG-native SQL constants & concurrency lock contract
// (additive only; D1 runtime untouched).
// Concurrency Lock Contract (SPEC「同時寫入的規則」#2–#4 + Batch Rule #5):
// Shared Paper account writers across batches: `l4PortfolioPlan.ts`, `paperDailyPlan.ts`,
// `l4Replan.ts`, `premarketInfraHaltRebuild.ts`, `p5Recovery.ts`, `paperOrderIntent.ts`,
// `paperEntryTasks.ts`, `paperExitTasks.ts`, `paperSellTransaction.ts`, `paperSettlementTasks.ts`,
// `paperCorporateActions.ts`, `paperWorkerTasks.ts`, `paperSwingRuntime.ts`, `pendingBuyStore.ts`,
// `routes/paper.ts`.
// Every PG corporate-actions transaction MUST execute `PAPER_CORPORATE_LOCK_TIMEOUT_PG_SQL` and
// `PAPER_CORPORATE_HEAD_FOR_UPDATE_PG_SQL` as standalone first statements (fail closed if 0 rows)
// and re-read open positions, entitlements, and session state inside the locked transaction.
export const PAPER_CORPORATE_LOCK_TIMEOUT_PG_SQL = "SET LOCAL lock_timeout = '5s'"

export const PAPER_CORPORATE_HEAD_FOR_UPDATE_PG_SQL =
  'SELECT plan_id FROM paper.l4_portfolio_head_v1 WHERE account_id = $1 FOR UPDATE'

export const PAPER_CORPORATE_OUTSTANDING_ENTITLEMENTS_PG_SQL =
  'SELECT account_id, action_id, symbol, kind, ex_date, eligible_shares, cash_due, shares_due, ' +
  'whole_shares_due, fractional_treatment, cash_rounding, share_cost_basis, position_basis_json, ' +
  'rights_json, payable_date, terms_json, source_checksum, recognized_at, settled, settled_at ' +
  'FROM paper.paper_corporate_entitlements_v1 WHERE account_id = $1 AND settled = 0 ORDER BY action_id ASC'

export const PAPER_CORPORATE_APPLIED_CONVERSION_EVENTS_PG_SQL =
  "SELECT detail_json FROM paper.paper_execution_events WHERE account_id = $1 AND event_type = 'corporate_share_conversion'"

export const PAPER_CORPORATE_SESSION_CHECKSUM_PG_SQL =
  'SELECT source_checksum FROM paper.paper_corporate_sessions_v1 WHERE account_id = $1 AND session_date = $2'

export const PAPER_CORPORATE_PREV_SESSION_DATE_PG_SQL =
  'SELECT MAX(session_date) AS last_date FROM paper.paper_corporate_sessions_v1 WHERE account_id = $1 AND session_date < $2'

export const PAPER_CORPORATE_OPEN_POSITIONS_ENTRY_DATES_PG_SQL =
  'SELECT symbol, entry_date FROM paper.paper_positions WHERE account_id = $1 AND shares > 0'

export const PAPER_CORPORATE_OPEN_POSITIONS_ALL_PG_SQL =
  'SELECT * FROM paper.paper_positions WHERE account_id = $1 AND shares > 0'

export const PAPER_CORPORATE_UPDATE_ENTITLEMENT_RIGHTS_PG_SQL =
  'UPDATE paper.paper_corporate_entitlements_v1 SET rights_json = $1 ' +
  'WHERE account_id = $2 AND action_id = $3 AND settled = 0'

export const PAPER_CORPORATE_UPDATE_ENTITLEMENT_PAYABLE_PG_SQL =
  'UPDATE paper.paper_corporate_entitlements_v1 SET payable_date = $1, fractional_treatment = $2, ' +
  'cash_rounding = $3, cash_due = $4 WHERE account_id = $5 AND action_id = $6 AND settled = 0'

export const PAPER_CORPORATE_HAS_ORDER_SINCE_PG_SQL =
  'SELECT id FROM paper.paper_orders WHERE account_id = $1 AND symbol = $2 AND substr(created_at, 1, 10) >= $3 ' +
  'ORDER BY created_at DESC, id ASC LIMIT 1'

export const PAPER_CORPORATE_GET_ENTITLEMENT_PG_SQL =
  'SELECT account_id, action_id, symbol, kind, ex_date, eligible_shares, cash_due, shares_due, ' +
  'whole_shares_due, fractional_treatment, cash_rounding, share_cost_basis, position_basis_json, ' +
  'rights_json, payable_date, terms_json, source_checksum, recognized_at, settled, settled_at ' +
  'FROM paper.paper_corporate_entitlements_v1 WHERE account_id = $1 AND action_id = $2'

export const PAPER_CORPORATE_INSERT_ENTITLEMENT_FULL_PG_SQL = `INSERT INTO paper.paper_corporate_entitlements_v1
  (account_id, action_id, symbol, kind, ex_date, eligible_shares, cash_due, shares_due, share_cost_basis,
   payable_date, terms_json, source_checksum, recognized_at, whole_shares_due, fractional_treatment,
   cash_rounding, position_basis_json)
  VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17)`

export const PAPER_CORPORATE_INSERT_EVENT_NO_SYMBOL_PG_SQL =
  'INSERT INTO paper.paper_execution_events (account_id, trade_date, event_type, status, reason, detail_json, source, created_at) ' +
  'VALUES ($1, $2, $3, $4, $5, $6, $7, $8)'

export const PAPER_CORPORATE_UPDATE_POSITION_SHARES_PG_SQL =
  'UPDATE paper.paper_positions SET shares = $1, original_shares = $2 WHERE account_id = $3 AND symbol = $4'

export const PAPER_CORPORATE_INSERT_EVENT_WITH_SYMBOL_PG_SQL =
  'INSERT INTO paper.paper_execution_events (account_id, trade_date, symbol, event_type, status, reason, detail_json, source, created_at) ' +
  'VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)'

export const PAPER_CORPORATE_ADJUST_POSITION_BASIS_PG_SQL = `UPDATE paper.paper_positions
  SET avg_cost = (
        CASE
          WHEN (avg_cost - $1) IS NULL THEN NULL
          WHEN 0.0 >= (avg_cost - $1) THEN 0.0
          ELSE (avg_cost - $1)
        END
      ) / $2,
      entry_price = entry_price * $3,
      initial_stop = initial_stop * $4,
      trailing_stop = trailing_stop * $5,
      highest_since_entry = highest_since_entry * $6,
      tp1_price = tp1_price * $7,
      tp2_price = tp2_price * $8,
      trade_lifecycle_json = $9,
      updated_at = $10
  WHERE account_id = $11 AND symbol = $12`

export const PAPER_CORPORATE_INSERT_ENTITLEMENT_RIGHTS_PG_SQL = `INSERT INTO paper.paper_corporate_entitlements_v1
  (account_id, action_id, symbol, kind, ex_date, eligible_shares, terms_json, source_checksum, recognized_at, rights_json)
  VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)`

export const PAPER_CORPORATE_ENTITLEMENT_PRESENT_PG_SQL =
  'SELECT 1 AS present FROM paper.paper_corporate_entitlements_v1 WHERE account_id = $1 AND action_id = $2'

export const PAPER_CORPORATE_SETTLE_ENTITLEMENT_PG_SQL =
  'UPDATE paper.paper_corporate_entitlements_v1 SET settled = 1, settled_at = $1 ' +
  'WHERE account_id = $2 AND action_id = $3 AND settled = 0'

export const PAPER_CORPORATE_CREDIT_ACCOUNT_CASH_PG_SQL =
  'UPDATE paper.paper_accounts SET cash = cash + $1, updated_at = $2 WHERE id = $3'

export const PAPER_CORPORATE_UPSERT_STOCK_DIVIDEND_POSITION_PG_SQL = `INSERT INTO paper.paper_positions
  (account_id, symbol, name, shares, avg_cost, entry_price, entry_date, updated_at, initial_stop,
   trailing_stop, highest_since_entry, stop_multiplier, tp1_price, tp2_price, tp1_hit, original_shares,
   trade_lifecycle_json)
  VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17)
  ON CONFLICT (account_id, symbol) DO UPDATE SET
    avg_cost = (paper_positions.shares * paper_positions.avg_cost + EXCLUDED.shares * EXCLUDED.avg_cost)
      / (paper_positions.shares + EXCLUDED.shares),
    shares = paper_positions.shares + EXCLUDED.shares,
    updated_at = EXCLUDED.updated_at`

export const PAPER_CORPORATE_INSERT_SESSION_PG_SQL =
  'INSERT INTO paper.paper_corporate_sessions_v1 (account_id, session_date, source_checksum, processed_at) ' +
  'VALUES ($1, $2, $3, $4)'
