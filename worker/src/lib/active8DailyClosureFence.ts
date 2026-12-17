import type { Bindings } from '../types'

/**
 * Dispatch gate for a daily native L4 closure:
 * - Unverified fence (`active8:oof:daily:closure-unverified:<day>`): blocks redundant watchdog dispatches
 *   while closure inputs are unchanged and re-verification still fails for the recorded reason.
 * - Verified receipt (`active8:oof:daily:closure-verified:<day>`): records a verified daily closure whose
 *   forward learning data is `refreshed`; subsequent slots re-verify without Cloud Run and reuse the receipt
 *   instead of spawning duplicate OOF materialize jobs.
 */
export const active8DailyClosureFenceKey = (day: string) => `active8:oof:daily:closure-unverified:${day}`
export const active8DailyClosureVerifiedKey = (day: string) => `active8:oof:daily:closure-verified:${day}`
const SCHEMA = 'active8-daily-closure-unverified-v1'
const VERIFIED_SCHEMA = 'active8-daily-closure-verified-v1'
const TTL_SECONDS = 14 * 86400
const REASON_CHARS = 300

type ClosureFence = {
  schema_version: typeof SCHEMA
  business_date: string
  reason: string
  /** Head plan and configured model at the failure; null when they could not be read. */
  closure_inputs: string | null
  receipt: Record<string, unknown>
  run_id: string | null
  attempt_id: string | null
  recorded_at: string
}

export type Active8DailyClosureVerifiedReceipt = {
  schema_version: typeof VERIFIED_SCHEMA
  business_date: string
  closure_inputs: string | null
  receipt: Record<string, unknown>
  forward_status: string
  forward_observed: string | null
  forward_mature: string | null
  run_id: string | null
  attempt_id: string | null
  scheduler_ticket_id: string | null
  scheduler_run_id: string | null
  recorded_at: string
}

export type Active8DailyRedispatchDecision =
  | { action: 'dispatch' }
  | { action: 'reuse_verified'; receipt: Active8DailyClosureVerifiedReceipt }

/**
 * The inputs a re-run builds its closure from. A new head (e.g. D+1 activated after D failed) makes the job
 * write a superseded receipt instead, so a different fingerprint always means another dispatch can differ.
 */
async function closureInputs(env: Bindings): Promise<string | null> {
  try {
    const { readL4PortfolioPlan } = await import('./l4PortfolioPlan')
    const head = await readL4PortfolioPlan(env)
    const cfg = await env.KV.get('trading:config', 'json') as { l4Distribution?: { artifact?: { model_checksum?: string } } } | null
    return `head=${head?.plan_id ?? 'none'}@${head?.signal_date ?? 'none'};model=${cfg?.l4Distribution?.artifact?.model_checksum ?? 'none'}`
  } catch (error) {
    console.warn('[active8-daily] closure inputs unreadable:', error)
    return null
  }
}

export async function recordActive8DailyClosureUnverified(
  env: Bindings,
  day: string,
  input: { receipt: Record<string, unknown>; reason: string; runId?: string; attemptId?: string },
): Promise<void> {
  const fence: ClosureFence = {
    schema_version: SCHEMA,
    business_date: day,
    reason: input.reason.slice(0, REASON_CHARS),
    closure_inputs: await closureInputs(env),
    receipt: input.receipt,
    run_id: input.runId ?? null,
    attempt_id: input.attemptId ?? null,
    recorded_at: new Date().toISOString(),
  }
  await env.KV.put(active8DailyClosureFenceKey(day), JSON.stringify(fence), { expirationTtl: TTL_SECONDS })
}

export async function clearActive8DailyClosureUnverified(kv: Pick<KVNamespace, 'delete'>, day: string): Promise<void> {
  await kv.delete(active8DailyClosureFenceKey(day))
}

export async function recordActive8DailyClosureVerified(
  env: Bindings,
  day: string,
  input: {
    receipt: Record<string, unknown>
    forwardStatus: string
    forwardObserved?: string | null
    forwardMature?: string | null
    runId?: string
    attemptId?: string
    schedulerTicketId?: string
    schedulerRunId?: string
  },
): Promise<void> {
  if (input.forwardStatus !== 'refreshed') return
  const verified: Active8DailyClosureVerifiedReceipt = {
    schema_version: VERIFIED_SCHEMA,
    business_date: day,
    closure_inputs: await closureInputs(env),
    receipt: input.receipt,
    forward_status: input.forwardStatus,
    forward_observed: input.forwardObserved ?? null,
    forward_mature: input.forwardMature ?? null,
    run_id: input.runId ?? null,
    attempt_id: input.attemptId ?? null,
    scheduler_ticket_id: input.schedulerTicketId ?? null,
    scheduler_run_id: input.schedulerRunId ?? null,
    recorded_at: new Date().toISOString(),
  }
  await env.KV.put(active8DailyClosureVerifiedKey(day), JSON.stringify(verified), { expirationTtl: TTL_SECONDS })
}

export async function clearActive8DailyClosureVerified(kv: Pick<KVNamespace, 'delete'>, day: string): Promise<void> {
  await kv.delete(active8DailyClosureVerifiedKey(day))
}

/**
 * Single daily dispatch gate:
 * 1. When a verified closure receipt exists for `day` with `forward_status === 'refreshed'`, unchanged
 *    closure inputs, and a live re-verification (`verifyL4DailyClosureWithRetry`) that still returns
 *    `verified`, returns `{ action: 'reuse_verified', receipt }` without calling Cloud Run.
 * 2. Otherwise falls through to `assertActive8DailyClosureRedispatchable` (blocking only deterministic
 *    unchanged unverified failures) and returns `{ action: 'dispatch' }` (fail-open to dispatch on any
 *    KV error, input change, transient check, or failed re-verification).
 */
export async function evaluateActive8DailyClosureRedispatch(
  env: Bindings,
  day: string,
): Promise<Active8DailyRedispatchDecision> {
  let verified: Active8DailyClosureVerifiedReceipt | null = null
  try {
    verified = await env.KV.get(active8DailyClosureVerifiedKey(day), 'json') as Active8DailyClosureVerifiedReceipt | null
  } catch (error) {
    console.warn(`[active8-daily] verified closure receipt read failed for ${day}; dispatch proceeds:`, error)
  }
  if (verified != null) {
    const validShape = verified.schema_version === VERIFIED_SCHEMA
      && verified.business_date === day
      && verified.forward_status === 'refreshed'
      && typeof verified.closure_inputs === 'string'
      && Boolean(verified.receipt) && typeof verified.receipt === 'object' && !Array.isArray(verified.receipt)
    if (validShape && await closureInputs(env) === verified.closure_inputs) {
      try {
        const { verifyL4DailyClosureWithRetry } = await import('./l4DistributionClosure')
        const check = await verifyL4DailyClosureWithRetry(env, verified.receipt, day)
        if (check.status === 'verified') {
          return { action: 'reuse_verified', receipt: verified }
        }
      } catch (error) {
        console.warn(`[active8-daily] verified closure re-check failed for ${day}; dispatch proceeds:`, error)
      }
    }
  }
  await assertActive8DailyClosureRedispatchable(env, day)
  return { action: 'dispatch' }
}

/**
 * Re-runs the callback's closure verification on the recorded receipt (no Cloud Run, no job) before a
 * daily dispatch. The slot dispatches nothing only while the closure inputs are unchanged and the receipt
 * still fails for the recorded reason. A new head plan or model, a different failure reason, a verified or
 * transient re-check, or an unreadable fence (or inputs) all dispatch: the fence only skips a slot whose
 * outcome is already known.
 */
export async function assertActive8DailyClosureRedispatchable(env: Bindings, day: string): Promise<void> {
  let fence: ClosureFence | null
  try {
    fence = await env.KV.get(active8DailyClosureFenceKey(day), 'json') as ClosureFence | null
  } catch (error) {
    console.warn(`[active8-daily] closure fence read failed for ${day}; dispatch proceeds:`, error)
    return
  }
  if (fence == null) return
  if (fence.schema_version !== SCHEMA || fence.business_date !== day || typeof fence.reason !== 'string'
    || typeof fence.closure_inputs !== 'string'
    || !fence.receipt || typeof fence.receipt !== 'object' || Array.isArray(fence.receipt)) {
    console.warn(`[active8-daily] closure fence unreadable for ${day}; dispatch proceeds`)
    return
  }
  if (await closureInputs(env) !== fence.closure_inputs) return
  const { verifyL4DailyClosureWithRetry } = await import('./l4DistributionClosure')
  const verification = await verifyL4DailyClosureWithRetry(env, fence.receipt, day)
  if (verification.status !== 'failed' || verification.reason.slice(0, REASON_CHARS) !== fence.reason) return
  throw new Error(`active8_daily_blocked:new_l4_daily_closure_unverified:${day}:${verification.reason}`
    + `:recorded_run=${fence.run_id ?? 'unknown'}:awaiting=closure_input_change`)
}
