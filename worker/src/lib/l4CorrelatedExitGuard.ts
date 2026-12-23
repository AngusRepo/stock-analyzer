import type { L4PortfolioPlan } from './l4PortfolioPlan'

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
