import { paperExecutionDate, paperExecutionNow } from './paperExecutionScope'
/**
 * postExit.ts - Post-exit discipline and candidate re-rank
 *
 * After a sell is executed, we:
 * 1. set per-symbol cooldown
 * 2. activate stop-day freeze for hard stop / init stop exits
 * 3. optionally enqueue one replacement candidate back into pending buys
 */

import { appendPendingBuy, loadPendingBuySnapshot } from './pendingBuyStore'
import { readScoreV2Snapshot, serializeScoreV2Snapshot } from './scoreV2Taxonomy'
import type { Bindings } from '../types'
import { databaseForDataDomain } from './dataDomainRegistry'
import { paperDomainDatabase } from './paperDomainDatabase'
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
  freeze_applied: boolean
  rerank_queued: boolean
  rerank_symbol?: string
  reason?: string
}

export const COOLDOWN_DAYS: Readonly<Record<ExitReasonCategory, number>> = DEFAULT_COOLDOWN_DAYS

const TRADING_DAY_SECONDS = Math.round(1.5 * 86400)
const COOLDOWN_PREFIX = 'paper:cooldown:'
const cooldownKey = (symbol: string) => `${COOLDOWN_PREFIX}${symbol}`
const stopDayFreezeKey = (today: string) => `paper:stop_day_freeze:${today}`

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
  if (/TimeStop|時間停損|max[_\s-]*hold/i.test(s)) return 'TimeStop'
  return 'Unknown'
}

export async function setCooldown(
  kv: KVNamespace,
  symbol: string,
  category: ExitReasonCategory,
  cooldownDaysOverride?: CooldownDaysConfig,
  tradeDate?: string,
): Promise<number> {
  const table = resolveCooldownDays(
    cooldownDaysOverride !== undefined ? { position: { cooldownDays: cooldownDaysOverride } as any } : undefined,
  )
  const days = table[category] ?? 1
  if (days <= 0) return 0
  const ttl = days * TRADING_DAY_SECONDS
  const payload = {
    symbol,
    category,
    days,
    set_at: paperExecutionDate().toISOString(),
  }
  const payloadJson = JSON.stringify(payload)
  const key = cooldownKey(symbol)
  try {
    await kv.put(key, payloadJson, { expirationTtl: ttl })
  } catch (error) {
    console.warn(`[PostExit] setCooldown(${symbol}) failed:`, error)
    const { enqueuePendingCooldownBackfill, twTodayString } = await import('./paperKvOutageSnapshot')
    await enqueuePendingCooldownBackfill({
      kind: 'cooldown',
      key,
      payload_json: payloadJson,
      ttl_seconds: ttl,
      symbol,
      category,
      trade_date: tradeDate ?? twTodayString(),
    })
  }
  return days
}

/** #601: list all symbols currently on active post-exit cooldown in KV (used by captureL4AccountContext -> forbidden_buys). */
export async function listActiveCooldownSymbols(kv: KVNamespace): Promise<string[]> {
  if (typeof (kv as any)?.list !== 'function') return []
  const nowMs = paperExecutionNow()
  const symbols = new Set<string>()
  let cursor: string | undefined
  try {
    for (let page = 0; page < 50; page++) {
      const listed: any = await kv.list({ prefix: COOLDOWN_PREFIX, ...(cursor ? { cursor } : {}) })
      for (const key of listed?.keys ?? []) {
        if (typeof key?.expiration === 'number' && Number.isFinite(key.expiration) && key.expiration * 1000 <= nowMs) continue
        const name = String(key?.name ?? '')
        if (!name.startsWith(COOLDOWN_PREFIX)) continue
        const sym = name.slice(COOLDOWN_PREFIX.length).trim()
        if (sym) symbols.add(sym)
      }
      if (!listed || listed.list_complete || !listed.cursor) break
      cursor = listed.cursor
    }
  } catch (error) {
    console.warn('[PostExit] listActiveCooldownSymbols failed:', error)
    return []
  }
  return [...symbols].sort()
}

export async function filterOutCooldowns(
  kv: KVNamespace,
  symbols: readonly string[],
): Promise<string[]> {
  const out: string[] = []
  for (const sym of symbols) {
    try {
      const raw = await kv.get(cooldownKey(sym))
      if (raw == null) out.push(sym)
    } catch {
      out.push(sym)
    }
  }
  return out
}

export async function isOnCooldown(kv: KVNamespace, symbol: string): Promise<boolean> {
  try {
    return (await kv.get(cooldownKey(symbol))) != null
  } catch {
    return false
  }
}

export async function markStopDayFreeze(
  kv: KVNamespace,
  today: string,
  triggerSymbol: string,
  category: ExitReasonCategory,
): Promise<void> {
  const payload = {
    date: today,
    trigger_symbol: triggerSymbol,
    category,
    set_at: paperExecutionDate().toISOString(),
  }
  const payloadJson = JSON.stringify(payload)
  const key = stopDayFreezeKey(today)
  try {
    await kv.put(key, payloadJson, { expirationTtl: 86400 })
    console.warn(`[PostExit] Stop-day freeze ACTIVE (${today}) | trigger=${triggerSymbol} reason=${category}`)
  } catch (error) {
    console.warn('[PostExit] markStopDayFreeze failed:', error)
    const { enqueuePendingCooldownBackfill } = await import('./paperKvOutageSnapshot')
    await enqueuePendingCooldownBackfill({
      kind: 'stop_day_freeze',
      key,
      payload_json: payloadJson,
      ttl_seconds: 86400,
      symbol: triggerSymbol,
      category,
      trade_date: today,
    })
  }
}

export async function isStopDayFrozen(kv: KVNamespace, today: string): Promise<boolean> {
  try {
    return (await kv.get(stopDayFreezeKey(today))) != null
  } catch {
    return false
  }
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
    freeze_applied: false,
    rerank_queued: false,
  }

  outcome.cooldown_days = await setCooldown(ctx.env.KV, ctx.soldSymbol, category, opts.cooldownDays, ctx.today)

  if (category === 'HardStop' || category === 'InitStop') {
    await markStopDayFreeze(ctx.env.KV, ctx.today, ctx.soldSymbol, category)
    outcome.freeze_applied = true
    outcome.reason = `stop_day_freeze(${category})`
    return outcome
  }

  const { canExecuteNewBuys } = await import('./paperKvOutageSnapshot')
  if (!canExecuteNewBuys(ctx.env)) {
    outcome.reason = 'kv_outage_snapshot_rerank_disabled'
    return outcome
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

    if (await isStopDayFrozen(ctx.env.KV, ctx.today)) {
      outcome.reason = 'stop_day_frozen_earlier'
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
    const eligibleSet = new Set(await filterOutCooldowns(ctx.env.KV, candidates.map((row) => row.symbol)))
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
