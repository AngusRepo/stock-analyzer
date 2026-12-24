import type { L4PortfolioPlan } from './l4PortfolioPlan'
import { decodeExcludedPairs } from './l4ExcludedPairs'

/**
 * Resolve a symbol's effective target weight in the currently active plan
 * (`execution_review.weights` when finalized, else `plan.targets[symbol].weight`).
 */
export function effectivePlanTargetWeight(plan: L4PortfolioPlan | null | undefined, symbol: string): number | null {
  if (!plan || !symbol) return null
  const effectiveWeights = plan.execution_review?.weights
  const weight = effectiveWeights ? effectiveWeights[symbol] : plan.targets?.[symbol]?.weight
  return typeof weight === 'number' && Number.isFinite(weight) ? weight : null
}

/**
 * Card #916 D3: a blocking peer is scheduled to fully exit today iff its effective target is 0
 * AND its sealed exit rule is `unconditional` or `selected_ready_or_filled`.
 * `retain_until_next_seal` (or missing rule) will NOT exit today and remains a permanent block.
 */
export function isPeerScheduledFullExit(plan: L4PortfolioPlan | null | undefined, peerSymbol: string): boolean {
  if (!plan || !peerSymbol) return false
  if (effectivePlanTargetWeight(plan, peerSymbol) !== 0) return false
  const rule = plan.sealed_execution?.exit_rules?.[peerSymbol]
  if (!rule) return false
  return rule.mode === 'unconditional' || rule.mode === 'selected_ready_or_filled'
}

/**
 * Card #916 D1: a peer is bound to exit specifically against `buySymbol` iff its effective target is 0
 * AND its sealed exit rule is `selected_ready_or_filled` with a credit referencing `buySymbol`.
 */
export function isPeerBoundFullExitForBuy(
  plan: L4PortfolioPlan | null | undefined,
  peerSymbol: string,
  buySymbol: string,
): boolean {
  if (!plan || !peerSymbol || !buySymbol) return false
  if (effectivePlanTargetWeight(plan, peerSymbol) !== 0) return false
  const rule = plan.sealed_execution?.exit_rules?.[peerSymbol]
  if (!rule || rule.mode !== 'selected_ready_or_filled' || !Array.isArray(rule.credits)) return false
  return rule.credits.some((credit) => credit.symbol === buySymbol)
}

/**
 * Card #916 Part B + D3: when `position_correlation_cap` blocks a buy leg in `paperEntryTasks`,
 * defer with `position_correlation_waiting_exit` (no permanent daily veto) iff ALL blocking peers
 * have effective target 0 AND exit rule `unconditional` or `selected_ready_or_filled`.
 * Actual order placement still re-checks correlation against real holdings every tick.
 */
export function isCorrelationWaitingForPairedExit(input: {
  candidateSymbol: string
  blockingPeers: ReadonlyArray<{ symbol: string }>
  plan: L4PortfolioPlan | null | undefined
}): boolean {
  const { candidateSymbol, blockingPeers, plan } = input
  if (!plan || !candidateSymbol || !blockingPeers.length) return false
  return blockingPeers.every((peer) => {
    const peerSymbol = String(peer.symbol ?? '').trim()
    return Boolean(peerSymbol) && isPeerScheduledFullExit(plan, peerSymbol)
  })
}

/**
 * Card #916 D1: in `checkL4RotationGate`, when evaluating correlation ONLY (never position count,
 * sector cap, exposure groups, or cash), exclude other held peers whose effective target is 0 AND
 * whose sell rule is bound to the same replacement buy leg so many-to-1 correlated exits do not
 * mutually deadlock.
 */
export function correlationHoldingSymbolsForRotationGate(input: {
  plan: L4PortfolioPlan | null | undefined
  replacementSymbol: string
  afterHoldingSymbols: ReadonlyArray<string>
}): string[] {
  const { plan, replacementSymbol, afterHoldingSymbols } = input
  return afterHoldingSymbols.filter((sym) => !isPeerBoundFullExitForBuy(plan, sym, replacementSymbol))
}

/**
 * Return the set of symbols paired with `symbol` in plan excluded-pair constraints (v1 or v2).
 */
export function excludedPairPartnersForSymbol(
  plan: L4PortfolioPlan | null | undefined,
  symbol: string,
): Set<string> {
  const out = new Set<string>()
  if (!plan || !symbol || !plan.constraints) return out
  const targetSymbols = plan.targets ? Object.keys(plan.targets) : []
  for (const [a, b] of decodeExcludedPairs(plan.constraints, targetSymbols)) {
    if (a === symbol && b && b !== symbol) out.add(b)
    else if (b === symbol && a && a !== symbol) out.add(a)
  }
  return out
}

/**
 * Card #916 D2 (Wei 12/23 AQ: 「一次賣完留現金」):
 * When an exiting holding has effective target 0 and a `selected_ready_or_filled` rule with credits,
 * if ANY buy leg paired with `symbol` in `plan.constraints.excluded_pairs` AND bound in `rule.credits`
 * is ready to buy (or already confirmed filled), release the ENTIRE holding in one shot (coverage = 1)
 * without waiting for other buy legs bound to the same holding. Excess proceeds remain cash until the
 * next plan; all sealed credit intervals on `rule.credits` remain intact and strictly disjoint (D5).
 */
export function evaluateCorrelatedFullExitTrigger(input: {
  plan: L4PortfolioPlan | null | undefined
  symbol: string
  credits: ReadonlyArray<{ symbol: string; credit_start: number; credit_end: number }>
  evidence: Readonly<Record<string, { grossCredit: number; preparedGross: number; validUntilMs?: number }>>
  nowMs: number
  minPositionValue: number
}): { triggered: boolean; confirmedOnly: boolean; validUntilMs?: number; readySymbols: string[] } {
  const { plan, symbol, credits, evidence, nowMs, minPositionValue } = input
  if (!plan || !symbol || !credits.length) {
    return { triggered: false, confirmedOnly: false, readySymbols: [] }
  }
  if (effectivePlanTargetWeight(plan, symbol) !== 0) {
    return { triggered: false, confirmedOnly: false, readySymbols: [] }
  }
  const partners = excludedPairPartnersForSymbol(plan, symbol)
  if (partners.size === 0) {
    return { triggered: false, confirmedOnly: false, readySymbols: [] }
  }
  const creditsByCorrelatedBuy = new Map<string, Array<{ credit_start: number; credit_end: number }>>()
  for (const c of credits) {
    if (!partners.has(c.symbol)) continue
    const span = c.credit_end - c.credit_start
    if (!(span > 0)) continue
    const list = creditsByCorrelatedBuy.get(c.symbol) ?? []
    list.push({ credit_start: c.credit_start, credit_end: c.credit_end })
    creditsByCorrelatedBuy.set(c.symbol, list)
  }
  if (creditsByCorrelatedBuy.size === 0) {
    return { triggered: false, confirmedOnly: false, readySymbols: [] }
  }
  const minReadyGross = Number.isFinite(minPositionValue) && minPositionValue > 0 ? minPositionValue : 0
  const readySymbols: string[] = []
  let confirmedOnly = false
  let minValidUntil = Infinity
  for (const [buySym, slices] of creditsByCorrelatedBuy.entries()) {
    const e = evidence[buySym]
    if (!e) continue
    const sliceTotal = slices.reduce((sum, s) => sum + (s.credit_end - s.credit_start), 0)
    const confirmedCovered = slices.reduce(
      (sum, s) => sum + Math.max(0, Math.min(e.grossCredit - s.credit_start, s.credit_end - s.credit_start)),
      0,
    )
    if (sliceTotal > 0 && confirmedCovered >= sliceTotal - 1e-9 * Math.max(1, sliceTotal)) {
      readySymbols.push(buySym)
      confirmedOnly = true
      continue
    }
    const preparedActive = e.validUntilMs != null && nowMs < e.validUntilMs && e.preparedGross > 0
    if (!preparedActive) continue
    const avail = e.grossCredit + e.preparedGross
    const totalCovered = slices.reduce(
      (sum, s) => sum + Math.max(0, Math.min(avail - s.credit_start, s.credit_end - s.credit_start)),
      0,
    )
    const sliceCovered = sliceTotal > 0 && totalCovered >= sliceTotal - 1e-9 * Math.max(1, sliceTotal)
    // A genuinely buyable correlated leg (meeting minPositionValue, or covering its entire bound slice)
    // satisfies D2 even when board-lot or 1-share integer rounding leaves preparedGross slightly below credit_end.
    if (sliceCovered || (minReadyGross > 0 && e.preparedGross >= minReadyGross)) {
      readySymbols.push(buySym)
      minValidUntil = Math.min(minValidUntil, e.validUntilMs!)
    }
  }
  if (readySymbols.length === 0) {
    return { triggered: false, confirmedOnly: false, readySymbols: [] }
  }
  return {
    triggered: true,
    confirmedOnly,
    ...(!confirmedOnly && Number.isFinite(minValidUntil) ? { validUntilMs: minValidUntil } : {}),
    readySymbols,
  }
}
