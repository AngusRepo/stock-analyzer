import { paperExecutionDate, paperExecutionNow } from './paperExecutionScope'
/**
 * postExit.ts - Post-exit discipline and candidate re-rank
 *
 * After a sell is executed, we:
 * 1. set per-symbol cooldown
 * 2. optionally enqueue one replacement candidate back into pending buys
 */

import { appendPendingBuy, loadPendingBuySnapshot } from './pendingBuyStore'
import { readScoreV2Snapshot, serializeScoreV2Snapshot } from './scoreV2Taxonomy'
import type { Bindings } from '../types'
import { databaseForDataDomain } from './dataDomainRegistry'
import { paperDomainDatabase } from './paperDomainDatabase'
import { writeSystemLog } from './notify'
import { recordPaperExecutionEvent } from './paperExecutionEvents'
import { loadTradingRestrictionBuckets } from './tradingRestrictions'
import {
  DEFAULT_COOLDOWN_DAYS,
  resolveCooldownDays,
  type CooldownDaysConfig,
  type PostExitCooldownCategory,
} from './tradingConfig'

export type ExitReasonCategory = PostExitCooldownCategory

export interface PostExitContext {
  env: Bindings
  today: string
  soldSymbol: string
  exitReason: string
  exitAction: 'full_sell' | 'partial_sell'
  accountId: number | string
}

export interface PostExitOutcome {
  category: ExitReasonCategory
  cooldown_days: number
  blocked_until_trading_date?: string | null
  rerank_queued: boolean
  rerank_symbol?: string
  reason?: string
}

export interface CooldownAlert {
  code: 'cooldown_holiday_calendar_unreadable' | 'cooldown_kv_read_failed' | 'cooldown_record_malformed' | 'cooldown_kv_list_failed'
  symbol?: string
  message: string
  detail?: Record<string, unknown>
}

export type CooldownAlertHandler = (alert: CooldownAlert) => void | Promise<void>

export interface CooldownCheckOptions {
  today?: string
  nowMs?: number
  kvExpirationSec?: number | null
  onAlert?: CooldownAlertHandler
}

export interface CooldownEvaluation {
  active: boolean
  malformed: boolean
  blockedUntilTradingDate: string | null
  legacyExpiresAtMs: number | null
  payload: Record<string, unknown> | null
}

export interface SymbolCooldownCheckResult {
  blocked: boolean
  reason: 'active' | 'none' | 'kv_read_error' | 'record_malformed'
  blockedUntilTradingDate: string | null
  legacyExpiresAtMs: number | null
}

export const COOLDOWN_DAYS: Readonly<Record<ExitReasonCategory, number>> = DEFAULT_COOLDOWN_DAYS

const TW_OFFSET_MS = 8 * 3600_000
const LEGACY_TRADING_DAY_SECONDS = Math.round(1.5 * 86400)
const COOLDOWN_KV_TTL_BUFFER_DAYS = 14
const COOLDOWN_KV_TTL_MIN_SECONDS = 7 * 86400
const COOLDOWN_PREFIX = 'paper:cooldown:'
const ISO_DATE_RE = /^\d{4}-\d{2}-\d{2}$/
const cooldownKey = (symbol: string) => `${COOLDOWN_PREFIX}${symbol}`

function twDateFromMs(nowMs: number): string {
  return new Date(nowMs + TW_OFFSET_MS).toISOString().slice(0, 10)
}

async function emitCooldownAlert(
  alert: CooldownAlert,
  onAlert?: CooldownAlertHandler,
): Promise<void> {
  console.warn(`[PostExit] ${alert.code}${alert.symbol ? `(${alert.symbol})` : ''}: ${alert.message}`)
  if (!onAlert) return
  try {
    await onAlert(alert)
  } catch (error) {
    console.warn('[PostExit] cooldown alert callback failed:', error)
  }
}

export function createEnvCooldownAlertHandler(
  env: Partial<Bindings> | undefined,
  source: string,
  tradeDate?: string,
): CooldownAlertHandler {
  return async (alert) => {
    const date = tradeDate ?? twDateFromMs(paperExecutionNow())
    if (env) {
      try {
        await writeSystemLog(
          databaseForDataDomain(env as Bindings, 'ops'),
          'warn',
          source,
          `${alert.code}: ${alert.message}`,
          { symbol: alert.symbol ?? null, trade_date: date, ...(alert.detail ?? {}) },
        )
      } catch {
        // non-fatal alert sink
      }
    }
    if (env) {
      try {
        await recordPaperExecutionEvent(env as Bindings, {
          tradeDate: date,
          symbol: alert.symbol ?? null,
          side: 'buy',
          eventType: 'paper_order',
          status: 'blocked',
          reason: alert.code,
          detail: { message: alert.message, ...(alert.detail ?? {}) },
          source,
        })
      } catch {
        // non-fatal alert sink
      }
    }
  }
}

/**
 * Compute the last non-buyable TWSE trading date for `tradingDays` sessions strictly after `fromDate`.
 * - Skips weekends and KV `holiday:{YYYY-MM-DD}` entries.
 * - If reading `holiday:*` fails, falls back to excluding weekends only and emits an alert (NEVER turns into no-block).
 */
export async function computeBlockedUntilTradingDate(
  kv: Pick<KVNamespace, 'get'> | undefined,
  fromDate: string,
  tradingDays: number,
  opts?: { onAlert?: CooldownAlertHandler },
): Promise<{ blockedUntilTradingDate: string | null; holidayCalendarDegraded: boolean }> {
  if (!Number.isSafeInteger(tradingDays) || tradingDays <= 0) {
    return { blockedUntilTradingDate: null, holidayCalendarDegraded: false }
  }
  const baseMs = Date.parse(`${fromDate}T00:00:00Z`)
  if (!Number.isFinite(baseMs)) {
    throw new Error(`cooldown_from_date_invalid:${fromDate}`)
  }

  let holidayCalendarDegraded = false
  let firstError: string | null = null
  let counted = 0
  let cursorMs = baseMs

  for (let step = 0; step < 180 && counted < tradingDays; step++) {
    cursorMs += 86400_000
    const d = new Date(cursorMs)
    const dow = d.getUTCDay()
    if (dow === 0 || dow === 6) continue
    const iso = d.toISOString().slice(0, 10)
    let isHoliday = false
    if (kv && typeof kv.get === 'function') {
      try {
        isHoliday = Boolean(await kv.get(`holiday:${iso}`))
      } catch (error) {
        holidayCalendarDegraded = true
        if (firstError == null) {
          firstError = error instanceof Error ? error.message : String(error)
        }
      }
    } else {
      holidayCalendarDegraded = true
      if (firstError == null) firstError = 'kv_holiday_unavailable'
    }
    if (isHoliday) continue
    counted += 1
  }

  const blockedUntilTradingDate = new Date(cursorMs).toISOString().slice(0, 10)
  if (holidayCalendarDegraded) {
    await emitCooldownAlert({
      code: 'cooldown_holiday_calendar_unreadable',
      message: `holiday:* calendar unreadable (${firstError ?? 'unknown'}); fell back to weekends-only until ${blockedUntilTradingDate}`,
      detail: { from_date: fromDate, trading_days: tradingDays, blocked_until_trading_date: blockedUntilTradingDate, error: firstError },
    }, opts?.onAlert)
  }
  return { blockedUntilTradingDate, holidayCalendarDegraded }
}

/**
 * Single canonical cooldown record evaluator shared across premarket L4 (`forbidden_buys`),
 * morning pending-buy setup, intraday buy gate, rotation gate, and AccountRiskPanel.
 * - New records carry `blocked_until_trading_date` (YYYY-MM-DD): active iff `today <= blocked_until_trading_date`.
 * - Deploy-day legacy records (no `blocked_until_trading_date`) honor their original TTL/expiry until natural expiry.
 * - Malformed/unparseable records fail closed (`active: true, malformed: true`).
 */
export function evaluateCooldownRecord(
  raw: string | Record<string, unknown> | null | undefined,
  opts: { today: string; nowMs: number; kvExpirationSec?: number | null },
): CooldownEvaluation {
  if (raw == null) {
    return { active: false, malformed: false, blockedUntilTradingDate: null, legacyExpiresAtMs: null, payload: null }
  }
  let parsed: unknown = raw
  if (typeof raw === 'string') {
    try {
      parsed = JSON.parse(raw)
    } catch {
      return { active: true, malformed: true, blockedUntilTradingDate: null, legacyExpiresAtMs: null, payload: null }
    }
  }
  if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed)) {
    return { active: true, malformed: true, blockedUntilTradingDate: null, legacyExpiresAtMs: null, payload: null }
  }
  const obj = parsed as Record<string, unknown>
  const blockedRaw = obj.blocked_until_trading_date
  if (typeof blockedRaw === 'string' && ISO_DATE_RE.test(blockedRaw)) {
    return {
      active: opts.today <= blockedRaw,
      malformed: false,
      blockedUntilTradingDate: blockedRaw,
      legacyExpiresAtMs: null,
      payload: obj,
    }
  }

  // Legacy TTL format (deploy-day backward compatibility): never invalidate live cooldowns prematurely.
  let legacyExpiresAtMs: number | null = null
  if (typeof obj.untilMs === 'number' && Number.isFinite(obj.untilMs)) {
    legacyExpiresAtMs = obj.untilMs
  } else if (typeof obj.expiresAt === 'string' && Number.isFinite(Date.parse(obj.expiresAt))) {
    legacyExpiresAtMs = Date.parse(obj.expiresAt)
  } else if (typeof opts.kvExpirationSec === 'number' && Number.isFinite(opts.kvExpirationSec)) {
    legacyExpiresAtMs = opts.kvExpirationSec * 1000
  } else if (
    typeof obj.set_at === 'string'
    && Number.isFinite(Date.parse(obj.set_at))
    && typeof obj.days === 'number'
    && Number.isFinite(obj.days)
    && obj.days > 0
  ) {
    legacyExpiresAtMs = Date.parse(obj.set_at) + obj.days * LEGACY_TRADING_DAY_SECONDS * 1000
  }

  return {
    active: legacyExpiresAtMs == null ? true : legacyExpiresAtMs > opts.nowMs,
    malformed: false,
    blockedUntilTradingDate: null,
    legacyExpiresAtMs,
    payload: obj,
  }
}

export function classifyExitReason(raw: string): ExitReasonCategory {
  const s = (raw ?? '').toString()
  if (/HardStop|硬停損|hard[-_ ]?stop/i.test(s)) return 'HardStop'
  if (/InitStop|ATR 初始停損|initial\s*stop/i.test(s)) return 'InitStop'
  if (/TrailStop|Trailing Stop|移動停損|trailing/i.test(s)) return 'TrailStop'
  if (/ML[_\s-]*SELL|ML 賣出/i.test(s)) return 'ML_SELL'
  if (/\[L4Target\]|l4[\s_-]*rotation|l4[\s_-]*rebalance|\brebalance\b/i.test(s)) return 'ModelRebalance'
  if (/swing[_\s-]*ehat[_\s-]*decay|\behat[_\s-]*decay\b/i.test(s)) return 'EhatDecay'
  if (/TP1|部分停利|partial/i.test(s)) return 'TP1'
  if (/TP2|全部停利|target2/i.test(s)) return 'TP2'
  if (/TimeStop|時間停損|max[_\s-]*hold|swing[_\s-]*20[_\s-]*sessions/i.test(s)) return 'TimeStop'
  return 'Unknown'
}

export async function setCooldown(
  kv: KVNamespace,
  symbol: string,
  category: ExitReasonCategory,
  cooldownDaysOverride?: CooldownDaysConfig,
  opts?: { today?: string; onAlert?: CooldownAlertHandler },
): Promise<number> {
  const table = resolveCooldownDays(
    cooldownDaysOverride !== undefined ? { position: { cooldownDays: cooldownDaysOverride } as any } : undefined,
  )
  const days = table[category] ?? 1
  if (days <= 0) return 0

  const nowMs = paperExecutionNow()
  const soldDate = opts?.today ?? twDateFromMs(nowMs)
  const { blockedUntilTradingDate, holidayCalendarDegraded } = await computeBlockedUntilTradingDate(
    kv,
    soldDate,
    days,
    { onAlert: opts?.onAlert },
  )
  if (!blockedUntilTradingDate) return 0

  let effectiveBlockedUntil = blockedUntilTradingDate
  let effectiveDays = days
  let effectiveCategory = category
  // Same-day / overlapping second exit must never shorten an already-active longer cooldown.
  try {
    const existingRaw = await kv.get(cooldownKey(symbol))
    if (existingRaw != null) {
      const existingEval = evaluateCooldownRecord(existingRaw, { today: soldDate, nowMs })
      if (existingEval.active && !existingEval.malformed) {
        const existingUntil = existingEval.blockedUntilTradingDate
          ?? (existingEval.legacyExpiresAtMs != null ? twDateFromMs(existingEval.legacyExpiresAtMs) : null)
        if (existingUntil && existingUntil > effectiveBlockedUntil) {
          effectiveBlockedUntil = existingUntil
          if (typeof existingEval.payload?.days === 'number' && Number.isFinite(existingEval.payload.days)) {
            effectiveDays = Math.max(days, existingEval.payload.days)
          }
          if (typeof existingEval.payload?.category === 'string' && existingEval.payload.category.trim()) {
            effectiveCategory = existingEval.payload.category.trim() as ExitReasonCategory
          }
        }
      }
    }
  } catch (error) {
    console.warn(`[PostExit] setCooldown(${symbol}) existing-read failed (writing new cooldown):`, error)
  }

  const spanDays = Math.max(
    1,
    Math.ceil((Date.parse(`${effectiveBlockedUntil}T00:00:00Z`) - Date.parse(`${soldDate}T00:00:00Z`)) / 86400_000),
  )
  const ttl = Math.max(COOLDOWN_KV_TTL_MIN_SECONDS, (spanDays + COOLDOWN_KV_TTL_BUFFER_DAYS) * 86400)
  const payload = {
    symbol,
    category: effectiveCategory,
    days: effectiveDays,
    sold_date: soldDate,
    blocked_until_trading_date: effectiveBlockedUntil,
    holiday_calendar_degraded: holidayCalendarDegraded,
    set_at: new Date(nowMs).toISOString(),
  }
  try {
    await kv.put(cooldownKey(symbol), JSON.stringify(payload), { expirationTtl: ttl })
  } catch (error) {
    console.warn(`[PostExit] setCooldown(${symbol}) failed:`, error)
  }
  return days
}

/**
 * Single shared buy-side cooldown check (premarket + intraday + rotation + rerank).
 * Fail-closed (Card #1013 A.2 補充): when KV is unreadable or payload is malformed,
 * blocks buying this symbol in this round and emits an alert.
 */
export async function checkSymbolCooldown(
  kv: KVNamespace | undefined,
  symbol: string,
  opts?: CooldownCheckOptions,
): Promise<SymbolCooldownCheckResult> {
  const nowMs = opts?.nowMs ?? paperExecutionNow()
  const today = opts?.today ?? twDateFromMs(nowMs)
  if (!kv || typeof kv.get !== 'function') {
    await emitCooldownAlert({
      code: 'cooldown_kv_read_failed',
      symbol,
      message: 'KV binding unavailable while checking cooldown; blocking buy fail-closed',
    }, opts?.onAlert)
    return { blocked: true, reason: 'kv_read_error', blockedUntilTradingDate: null, legacyExpiresAtMs: null }
  }
  let raw: string | null
  try {
    raw = await kv.get(cooldownKey(symbol))
  } catch (error) {
    const errMsg = error instanceof Error ? error.message : String(error)
    await emitCooldownAlert({
      code: 'cooldown_kv_read_failed',
      symbol,
      message: `failed to read ${cooldownKey(symbol)}: ${errMsg}; blocking buy fail-closed`,
      detail: { error: errMsg },
    }, opts?.onAlert)
    return { blocked: true, reason: 'kv_read_error', blockedUntilTradingDate: null, legacyExpiresAtMs: null }
  }
  const evaluated = evaluateCooldownRecord(raw, { today, nowMs, kvExpirationSec: opts?.kvExpirationSec })
  if (evaluated.malformed) {
    await emitCooldownAlert({
      code: 'cooldown_record_malformed',
      symbol,
      message: `malformed cooldown record at ${cooldownKey(symbol)}; blocking buy fail-closed`,
    }, opts?.onAlert)
    return { blocked: true, reason: 'record_malformed', blockedUntilTradingDate: null, legacyExpiresAtMs: null }
  }
  return {
    blocked: evaluated.active,
    reason: evaluated.active ? 'active' : 'none',
    blockedUntilTradingDate: evaluated.blockedUntilTradingDate,
    legacyExpiresAtMs: evaluated.legacyExpiresAtMs,
  }
}

/** #601 + #1013 A.2: list all symbols currently on active post-exit cooldown using the shared evaluator. */
export async function listActiveCooldownSymbols(
  kv: KVNamespace,
  opts?: { today?: string; nowMs?: number; onAlert?: CooldownAlertHandler },
): Promise<string[]> {
  if (typeof (kv as any)?.list !== 'function') return []
  const nowMs = opts?.nowMs ?? paperExecutionNow()
  const today = opts?.today ?? twDateFromMs(nowMs)
  const hasGet = typeof (kv as any)?.get === 'function'
  const symbols = new Set<string>()
  let cursor: string | undefined
  try {
    for (let page = 0; page < 50; page++) {
      const listed: any = await kv.list({ prefix: COOLDOWN_PREFIX, ...(cursor ? { cursor } : {}) })
      for (const key of listed?.keys ?? []) {
        const expSec = typeof key?.expiration === 'number' && Number.isFinite(key.expiration) ? key.expiration : null
        if (expSec != null && expSec * 1000 <= nowMs) continue
        const name = String(key?.name ?? '')
        if (!name.startsWith(COOLDOWN_PREFIX)) continue
        const sym = name.slice(COOLDOWN_PREFIX.length).trim()
        if (!sym) continue
        if (hasGet) {
          const check = await checkSymbolCooldown(kv, sym, {
            today,
            nowMs,
            kvExpirationSec: expSec,
            onAlert: opts?.onAlert,
          })
          if (check.blocked) symbols.add(sym)
        } else {
          symbols.add(sym)
        }
      }
      if (!listed || listed.list_complete || !listed.cursor) break
      cursor = listed.cursor
    }
  } catch (error) {
    const errMsg = error instanceof Error ? error.message : String(error)
    await emitCooldownAlert({
      code: 'cooldown_kv_list_failed',
      message: `listActiveCooldownSymbols failed: ${errMsg}`,
      detail: { error: errMsg, preserved_symbols: symbols.size },
    }, opts?.onAlert)
    return [...symbols].sort()
  }
  return [...symbols].sort()
}

export async function filterOutCooldowns(
  kv: KVNamespace,
  symbols: readonly string[],
  opts?: CooldownCheckOptions,
): Promise<string[]> {
  const out: string[] = []
  for (const sym of symbols) {
    const check = await checkSymbolCooldown(kv, sym, opts)
    if (!check.blocked) out.push(sym)
  }
  return out
}

export async function isOnCooldown(
  kv: KVNamespace,
  symbol: string,
  opts?: CooldownCheckOptions,
): Promise<boolean> {
  const check = await checkSymbolCooldown(kv, symbol, opts)
  return check.blocked
}

export async function onPostExit(
  ctx: PostExitContext,
  opts: {
    enableRerank?: boolean
    maxPositions: number
    cooldownDays?: CooldownDaysConfig
  },
): Promise<PostExitOutcome> {
  const category = classifyExitReason(ctx.exitReason)
  const paperDb = paperDomainDatabase(ctx.env)
  const coreDb = databaseForDataDomain(ctx.env, 'core')
  const outcome: PostExitOutcome = {
    category,
    cooldown_days: 0,
    rerank_queued: false,
  }

  const alertHandler = createEnvCooldownAlertHandler(ctx.env, 'post_exit', ctx.today)
  outcome.cooldown_days = await setCooldown(ctx.env.KV, ctx.soldSymbol, category, opts.cooldownDays, {
    today: ctx.today,
    onAlert: alertHandler,
  })
  if (outcome.cooldown_days > 0) {
    const check = await checkSymbolCooldown(ctx.env.KV, ctx.soldSymbol, { today: ctx.today })
    outcome.blocked_until_trading_date = check.blockedUntilTradingDate
  }

  if (!opts.enableRerank) {
    outcome.reason = 'rerank_disabled'
    return outcome
  }

  try {
    const holdingsRow = await paperDb.prepare(
      'SELECT COUNT(*) AS n FROM paper_positions WHERE account_id = ?',
    ).bind(ctx.accountId).first<{ n: number }>()
    const nHoldings = Number(holdingsRow?.n ?? 0)
    if (nHoldings >= opts.maxPositions) {
      outcome.reason = `position_cap(${nHoldings}/${opts.maxPositions})`
      return outcome
    }

    const { results: recs } = await coreDb.prepare(`
      SELECT dr.symbol, dr.name, dr.signal, dr.confidence, dr.current_price,
             dr.reason, dr.score_components, dr.has_buy_signal,
             dr.eligible_for_ml, dr.eligible_for_pending_buy, dr.alpha_allocation
        FROM daily_recommendations dr
       WHERE dr.date = ?
         AND dr.eligible_for_pending_buy = 1
         AND COALESCE(dr.has_buy_signal, 0) = 1
         AND json_valid(dr.alpha_allocation)
         AND json_extract(dr.alpha_allocation, '$.selected') = 1
         AND json_extract(dr.alpha_allocation, '$.engine') = 'sparse_tangent_inverse_risk'
       ORDER BY CASE WHEN json_valid(dr.score_components) THEN
          COALESCE(
            CAST(json_extract(dr.score_components, '$.finalScore') AS REAL),
            CAST(json_extract(dr.score_components, '$.total') AS REAL),
            0
          ) ELSE 0 END DESC,
          dr.confidence DESC
       LIMIT 20
    `).bind(ctx.today).all<any>()
    if (!recs || recs.length === 0) {
      outcome.reason = 'no_candidates'
      return outcome
    }

    const { results: heldRows } = await paperDb.prepare(
      'SELECT symbol FROM paper_positions WHERE account_id = ?',
    ).bind(ctx.accountId).all<{ symbol: string }>()
    const heldSet = new Set((heldRows ?? []).map((row) => row.symbol))
    heldSet.add(ctx.soldSymbol)

    // Same hard-block policy as the pending-buy gate: TWSE/TPEX disposition, halts
    // and governance blocks, with KV entries whose official period ended dropped.
    let hardBlockedSet = new Set<string>()
    try {
      hardBlockedSet = (await loadTradingRestrictionBuckets(ctx.env, ctx.today, { refreshOfficialIfStale: false })).hardBlockedSymbols
    } catch {
      hardBlockedSet = new Set()
    }

    const candidates = recs.filter((row: any) => !heldSet.has(row.symbol) && !hardBlockedSet.has(row.symbol)) as any[]
    const eligibleSet = new Set(await filterOutCooldowns(ctx.env.KV, candidates.map((row) => row.symbol), {
      today: ctx.today,
      onAlert: alertHandler,
    }))
    const best = candidates.find((row: any) => eligibleSet.has(row.symbol))
    if (!best) {
      outcome.reason = 'all_candidates_cooldown_or_excluded'
      return outcome
    }
    const scoreV2 = readScoreV2Snapshot(best)
    if (!scoreV2) {
      outcome.reason = 'missing_score_v2_payload'
      return outcome
    }
    const rerankSignal = best.signal ?? 'BUY'
    const rerankSource = 'post_exit_l4_sparse_rerank'

    const snapshot = await loadPendingBuySnapshot(ctx.env, ctx.today, { allowFallbackRecent: false })
    const alreadyQueued = (snapshot.pendingBuys ?? []).some((item: any) => item.symbol === best.symbol)
    if (alreadyQueued) {
      outcome.reason = 'already_queued'
      return outcome
    }

    const newEntry = {
      symbol: best.symbol,
      name: best.name ?? best.symbol,
      signal: rerankSignal,
      confidence: Number(best.confidence ?? 0.6),
      ml_entry_price: Number(best.current_price ?? 0),
      ml_stop_loss: null,
      ml_target1: null,
      ml_target2: null,
      reason: `${rerankSource} (replaces ${ctx.soldSymbol}; ${best.reason ?? ''})`,
      debate_verdict: 'skipped',
      risk_pct: 0.01,
      kelly_pct: null,
      score_v2: serializeScoreV2Snapshot(scoreV2),
      source: rerankSource,
    }

    await appendPendingBuy(ctx.env, ctx.today, newEntry as any, {
      stage: 'post_exit_rerank',
      sold_symbol: ctx.soldSymbol,
      exit_reason: ctx.exitReason,
    })

    outcome.rerank_queued = true
    outcome.rerank_symbol = best.symbol
    outcome.reason = `queued(${best.symbol})`
    console.log(
      `[PostExit] re-rank queued: ${ctx.soldSymbol} -> ${best.symbol} ` +
      `(score=${scoreV2.finalScore}, reason=${ctx.exitReason})`,
    )
  } catch (error) {
    outcome.reason = `rerank_error(${String(error).slice(0, 80)})`
    console.warn('[PostExit] re-rank failed (non-fatal):', error)
  }

  return outcome
}

// Card #957 (P4 paper Phase 1 Batch 957-ng): PG-native SQL constants (additive only; D1 runtime untouched).
// `POST_EXIT_CANDIDATE_RECOMMENDATIONS_PG_SQL` parses `dr.alpha_allocation` and `dr.score_components`
// at most once per filtered row inside a `MATERIALIZED` CTE (SPEC PG001) and appends `p.id ASC`
// tie-breaker matching SQLite `idx_rec_date_signal_score` order (SPEC PG006).
export const POST_EXIT_POSITIONS_COUNT_PG_SQL =
  'SELECT COUNT(*) AS n FROM paper.paper_positions WHERE account_id = $1'

export const POST_EXIT_CANDIDATE_RECOMMENDATIONS_PG_SQL = `WITH parsed AS MATERIALIZED (
    SELECT
      dr.id, dr.symbol, dr.name, dr.signal, dr.confidence, dr.current_price, dr.reason,
      dr.score_components, dr.has_buy_signal, dr.eligible_for_ml, dr.eligible_for_pending_buy,
      dr.alpha_allocation,
      CASE WHEN sv_compat.json_valid(dr.alpha_allocation) THEN dr.alpha_allocation::jsonb END AS alloc_j,
      CASE WHEN sv_compat.json_valid(dr.score_components) THEN dr.score_components::jsonb END AS sc_j
    FROM core.daily_recommendations dr
    WHERE dr.date = $1
      AND dr.eligible_for_pending_buy = 1
      AND COALESCE(dr.has_buy_signal, 0) = 1
  )
  SELECT
    p.symbol, p.name, p.signal, p.confidence, p.current_price, p.reason,
    p.score_components, p.has_buy_signal, p.eligible_for_ml, p.eligible_for_pending_buy,
    p.alpha_allocation
  FROM parsed p
  WHERE p.alloc_j IS NOT NULL
    AND (p.alloc_j -> 'selected' IN ('true'::jsonb, '1'::jsonb))
    AND (p.alloc_j ->> 'engine') = 'sparse_tangent_inverse_risk'
  ORDER BY
    CASE
      WHEN p.sc_j IS NOT NULL THEN COALESCE(
        CAST(p.sc_j ->> 'finalScore' AS DOUBLE PRECISION),
        CAST(p.sc_j ->> 'total' AS DOUBLE PRECISION),
        0.0
      )
      ELSE 0.0
    END DESC,
    p.confidence DESC NULLS LAST,
    p.id ASC
  LIMIT 20`

export const POST_EXIT_HELD_SYMBOLS_PG_SQL =
  'SELECT symbol FROM paper.paper_positions WHERE account_id = $1'
