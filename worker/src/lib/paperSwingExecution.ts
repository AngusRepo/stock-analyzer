import { SECOND_BREAKOUT_POLICY, SECOND_WAITING_DEADLINE_POLICY, recoveryDeadlineInBounds, secondWaitingDeadlineWindow } from './paperSecondBreakout'
import { SWING_POLICY_VERSION, type SwingEntryDecision } from './paperSwingPolicy'

/** The assessor owns the ceiling. Execution may refresh the book, never reprice this authorization. */
export function swingExecutionAuthorization(decision: SwingEntryDecision | undefined, expectedDeadlineMs?: number) {
  if (decision?.action !== 'pass' || decision.policy !== SWING_POLICY_VERSION
    || !decision.signalKey || !Number.isFinite(decision.signalMs)
    || ![decision.maxBuyPrice, decision.orHigh, decision.orLow].every(v => Number.isFinite(v) && v! > 0)) return null
  const tradeDate = new Date(decision.signalMs! + 8 * 3600000).toISOString().slice(0, 10)
  if (decision.recoveryPolicy === SECOND_WAITING_DEADLINE_POLICY) {
    const win = secondWaitingDeadlineWindow(tradeDate, decision.signalMs!)
    if (!win || (expectedDeadlineMs !== undefined && decision.signalMs !== expectedDeadlineMs)
      || decision.signalKey !== `${tradeDate}:deadline`
      || decision.submitUntilMs !== win.submitUntilMs
      || decision.atrOnce?.policy !== SECOND_BREAKOUT_POLICY
      || decision.atrOnce.status !== 'weak_waiting'
      || !Number.isFinite(decision.atrOnce.firstSignalMs)
      || decision.atrOnce.deadlineAuthorization?.recoveryPolicy !== SECOND_WAITING_DEADLINE_POLICY
      || decision.atrOnce.deadlineAuthorization?.signalKey !== decision.signalKey
      || decision.atrOnce.deadlineAuthorization?.signalMs !== decision.signalMs
      || decision.atrOnce.deadlineAuthorization?.submitUntilMs !== decision.submitUntilMs) return null
    return Object.freeze({
      policy: decision.policy,
      entryRuleVersion: SECOND_WAITING_DEADLINE_POLICY,
      triggerKind: 'deadline_second_waiting' as const,
      signalKey: decision.signalKey,
      signalMs: decision.signalMs!,
      submitUntilMs: decision.submitUntilMs!,
      maxBuyPrice: decision.maxBuyPrice!,
      orHigh: decision.orHigh!,
      orLow: decision.orLow!,
    })
  }
  // PAPER-EXEC-FILL-GAP E1: a second-breakout deadline runs from the 30-minute recovery to the L4 entry deadline.
  if (!(decision.recoveryPolicy === SECOND_BREAKOUT_POLICY
    ? recoveryDeadlineInBounds(tradeDate, decision.signalMs!, decision.submitUntilMs!)
    : decision.submitUntilMs === decision.signalMs! + 60_000)) return null
  if (decision.recoveryPolicy === SECOND_BREAKOUT_POLICY && (decision.atrOnce?.policy !== SECOND_BREAKOUT_POLICY
    || decision.atrOnce.status !== 'passed' || decision.atrOnce.triggerMs !== decision.signalMs
    || decision.atrOnce.authorization?.submitUntilMs !== decision.submitUntilMs)) return null
  return Object.freeze({
    policy: decision.policy,
    entryRuleVersion: decision.atrOnce?.policy ?? 'atr5-sma-first-signal-v1',
    triggerKind: decision.atrOnce?.policy === SECOND_BREAKOUT_POLICY ? decision.atrOnce.triggerKind : 'first',
    signalKey: decision.signalKey,
    signalMs: decision.signalMs!,
    submitUntilMs: decision.submitUntilMs!,
    maxBuyPrice: decision.maxBuyPrice!,
    orHigh: decision.orHigh!,
    orLow: decision.orLow!,
  })
}

export type SwingExecutionAuthorization = NonNullable<ReturnType<typeof swingExecutionAuthorization>>

export function swingExecutionRejection(authorization: SwingExecutionAuthorization | null,
  input: { nowMs: number; fillPrice: number; limitPrice: number; limitUp: number; continuationUntilMs?: number | null }) {
  if (!authorization) return 'swing_execution_window_or_price_changed'
  // An L4 entry continuation's deadline is fixed at its first fill (L4-FILL-WINDOW-EXTEND).
  if (!Number.isFinite(input.nowMs) || input.nowMs < authorization.signalMs
    || input.nowMs >= (input.continuationUntilMs ?? authorization.submitUntilMs)) return 'swing_next_bar_submission_missed'
  if (![input.fillPrice, input.limitPrice, input.limitUp].every(v => Number.isFinite(v) && v > 0))
    return 'swing_execution_window_or_price_changed'
  if (Math.max(input.fillPrice, input.limitPrice) > authorization.maxBuyPrice) return 'swing_chase_limit'
  if (Math.max(input.fillPrice, input.limitPrice) >= input.limitUp) return 'swing_buy_at_limit'
  return null
}
