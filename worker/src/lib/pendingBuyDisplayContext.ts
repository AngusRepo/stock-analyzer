import type { Bindings } from '../types'
import { readL4ExecutionPlan, dailyPlanOwner } from './paperDailyPlanRuntime'
import { planIdFromWatchPoints, type L4PortfolioPlan } from './l4PortfolioPlan'
import { paperDomainDatabase } from './paperDomainDatabase'

// Card #957 (P4 paper Phase 1 Batch 1): PG-native SQL builder (not wired into live flow).
export function buildPaperPendingBuyDisplayFillsPgSql(symbolCount: number): string {
  if (!Number.isInteger(symbolCount) || symbolCount <= 0) {
    throw new Error('symbolCount must be a positive integer')
  }
  const placeholders = Array.from({ length: symbolCount }, (_, i) => `$${i + 3}`).join(',')
  return (
    'SELECT symbol, SUM(shares)::bigint AS shares, ' +
    'SUM(price * shares) / SUM(shares)::double precision AS average_price, ' +
    'MAX(created_at) AS last_fill_at, COUNT(*) AS order_count ' +
    "FROM paper.paper_orders WHERE account_id = 1 AND side = 'buy' " +
    `AND created_at >= $1 AND created_at < $2 AND symbol IN (${placeholders}) ` +
    'GROUP BY symbol'
  )
}

/** Display the signed plan, never invoke optimization or grant execution authority. */
export function projectPendingPlan(plan: L4PortfolioPlan | null, symbol: string, points: unknown, date: string) {
  if (!plan?.execution_review || plan.execution_review.tradeDate !== date) return null
  try { if (planIdFromWatchPoints(points) !== plan.plan_id) return null } catch { return null }
  const target = plan.targets[symbol]
  const weight = plan.execution_review.weights[symbol]
  if (!target || !Number.isFinite(weight)) return null
  const originalWeight = Number.isFinite(target.weight) ? target.weight : weight
  const reviewReasons = Array.isArray(plan.execution_review.reasons?.[symbol])
    ? plan.execution_review.reasons[symbol].filter((r): r is string => typeof r === 'string' && r.trim().length > 0)
    : []
  return { plan_id: plan.plan_id, review_checksum: plan.execution_review.checksum,
    finalized_at: new Date(plan.execution_review.finalizedAtMs).toISOString(),
    target_weight: weight, target_value: weight * plan.nav_at_decision,
    original_target_weight: originalWeight, original_target_value: originalWeight * plan.nav_at_decision,
    review_reasons: reviewReasons,
    review_revision: Number.isSafeInteger(plan.execution_review.revision) ? plan.execution_review.revision : 0,
    locked: target.locked, basis: 'sealed_plan_nav', executable: false }
}
export async function loadPendingDisplayContext(env: Bindings, date: string,
  items: Array<{symbol: string; watch_points?: unknown}>) {
  const output = new Map<string, {planned_allocation: ReturnType<typeof projectPendingPlan>; today_fills: any}>()
  if (!items.length) return output
  const plan = dailyPlanOwner(env) ? await readL4ExecutionPlan(env, undefined, date).catch(() => null) : null
  const symbols = [...new Set(items.map(x => x.symbol))]
  const start = new Date(`${date}T00:00:00+08:00`).getTime()
  const sqlDate = (ms: number) => new Date(ms).toISOString().slice(0,19).replace('T',' ')
  const {results} = await paperDomainDatabase(env).prepare(`SELECT symbol, SUM(shares) shares,
    SUM(price*shares)/SUM(shares) average_price, MAX(created_at) last_fill_at, COUNT(*) order_count
    FROM paper_orders WHERE account_id=1 AND side='buy' AND created_at>=? AND created_at<?
    AND symbol IN (${symbols.map(()=>'?').join(',')}) GROUP BY symbol`)
    .bind(sqlDate(start),sqlDate(start+86_400_000),...symbols).all<any>()
    .catch(() => ({results: null}))
  for (const item of items) output.set(item.symbol, {
    planned_allocation: projectPendingPlan(plan,item.symbol,item.watch_points,date),
    today_fills: results?.find(row=>row.symbol===item.symbol) ?? null,
  })
  return output
}
