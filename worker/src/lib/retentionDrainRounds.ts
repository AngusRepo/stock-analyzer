// Admission budget: finish an in-flight verified archive/delete transaction before stopping.
// Future calls resume from remaining source rows and immutable release receipts.
export type DrainPass = {
  policy_id: string
  status: 'dry_run' | 'success' | 'error'
  backlog_remaining: boolean
  deleted_rows: number
  /**
   * When true, the policy reported a non-fatal status='error' (e.g. an overdue rebuild hold
   * on a later date) while still making forward deletion progress on earlier eligible rows.
   * Rounds continue up to the normal maxRounds / budgetMs ceiling instead of stopping at 1 pass.
   */
  continue_rounds_despite_error?: boolean
}

export async function runRetentionDrainRounds<T extends DrainPass>(input: {
  policyIds: readonly string[]
  dryRun: boolean
  maxRounds?: number
  budgetMs?: number
  // Ceilings for maxRounds / budgetMs; callers pass their configured caps (NEW-D08).
  roundsCap?: number
  budgetCapMs?: number
  run: (policyId: string) => Promise<T>
  now?: () => number
}) {
  const bounded = (v: number | undefined, fallback: number, max: number) =>
    Number.isFinite(v) ? Math.max(1, Math.min(Math.floor(v!), max)) : fallback
  const roundsCap = bounded(input.roundsCap, 10, Number.MAX_SAFE_INTEGER)
  const budgetCapMs = bounded(input.budgetCapMs, 120_000, Number.MAX_SAFE_INTEGER)
  const maxRounds = input.dryRun ? 1 : bounded(input.maxRounds, 1, roundsCap)
  const budgetMs = bounded(input.budgetMs, Math.min(60_000, budgetCapMs), budgetCapMs)
  const now = input.now ?? (() => performance.now())
  const started = now()
  const attempts: T[] = []
  const latest = new Map<string, T>()
  let pending = [...new Set(input.policyIds)]
  let stopReason: 'complete' | 'preflight' | 'round_limit' | 'time_budget' | 'blocked_or_no_progress' = 'complete'
  for (let round = 0; round < maxRounds && pending.length; round++) {
    const next: string[] = []
    for (const id of pending) {
      if (now() - started >= budgetMs) { stopReason = 'time_budget'; break }
      const result = await input.run(id)
      attempts.push(result)
      latest.set(id, result)
      // Do not spin on failed readers, source changes, or zero-progress reconciliation.
      // An overdue rebuild hold keeps status='error' for alerting while still allowing
      // normal multi-round progress on eligible rows before the hold cutoff.
      const canContinue = result.status === 'success' || result.continue_rounds_despite_error === true
      if (!input.dryRun && canContinue
          && result.backlog_remaining && result.deleted_rows > 0) next.push(id)
    }
    if (stopReason === 'time_budget') break
    pending = next
  }
  const unstarted = [...new Set(input.policyIds)].filter(id => !latest.has(id))
  const remaining = [...new Set(input.policyIds)].filter(id => {
    const result = latest.get(id)
    return !result || result.status === 'error' || result.backlog_remaining
  })
  if (stopReason !== 'time_budget') {
    stopReason = input.dryRun ? 'preflight' : pending.length ? 'round_limit'
      : remaining.length ? 'blocked_or_no_progress' : 'complete'
  }
  return { attempts, latest: [...latest.values()], pendingPolicyIds: remaining,
    unstartedPolicyIds: unstarted, stopReason, elapsedMs: Math.max(0, now() - started) }
}
