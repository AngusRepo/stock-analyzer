// The indicator finalizer runs as a chain of queue hops, one stage per consumer invocation. Cloudflare caps a
// queue consumer invocation at 15 minutes of wall time; regime, the four mature-evidence phases, and sector flow
// plus the screener trigger took 12.7–14.5 min back to back, and on 2026-12-03 one run was cut off before the
// screener trigger. Each finished stage is recorded here, so a retry or a lease takeover resumes at the first
// stage not yet done instead of rerunning regime and mature evidence.

export const INDICATOR_FINALIZE_STAGES = [
  'pre',
  'recover_mature_selection',
  'canonical_selection_labels',
  'marginal_edge',
  'reward_ledger',
  'sector_screener',
] as const
export type IndicatorFinalizeStage = typeof INDICATOR_FINALIZE_STAGES[number]

/** The mature-evidence phases, in order; their names are the phase= values the scheduler page already reads. */
export const MATURE_EVIDENCE_PHASES = [
  'recover_mature_selection',
  'canonical_selection_labels',
  'marginal_edge',
  'reward_ledger',
] as const
export type MatureEvidencePhase = typeof MATURE_EVIDENCE_PHASES[number]

/** Platform cap on one queue consumer invocation; a stage started longer ago than this cannot still be running. */
export const QUEUE_CONSUMER_WALL_LIMIT_MS = 15 * 60_000

export type IndicatorFinalizeProgress = {
  /** Summary of each finished stage. */
  done: Partial<Record<IndicatorFinalizeStage, string>>
  /** The stage an owner has started and not finished. */
  current: { stage: IndicatorFinalizeStage; started_at: string } | null
  /** When the first mature-evidence phase started, for that stage's total duration. */
  mature_started_at: string | null
  updated_at: string
}

export function isIndicatorFinalizeStage(value: unknown): value is IndicatorFinalizeStage {
  return typeof value === 'string' && (INDICATOR_FINALIZE_STAGES as readonly string[]).includes(value)
}

export function isMatureEvidencePhase(value: unknown): value is MatureEvidencePhase {
  return typeof value === 'string' && (MATURE_EVIDENCE_PHASES as readonly string[]).includes(value)
}

export function indicatorFinalizeProgressKey(triggerTime: string, runId: string): string {
  return `cron:indicator-queue:${triggerTime}:${runId}:finalize-progress`
}

export function emptyIndicatorFinalizeProgress(nowIso = new Date().toISOString()): IndicatorFinalizeProgress {
  return { done: {}, current: null, mature_started_at: null, updated_at: nowIso }
}

/** First stage without a finished record; null once every stage is done. */
export function nextIndicatorFinalizeStage(done: IndicatorFinalizeProgress['done']): IndicatorFinalizeStage | null {
  return INDICATOR_FINALIZE_STAGES.find((stage) => typeof done[stage] !== 'string') ?? null
}

export function stageAfter(stage: IndicatorFinalizeStage): IndicatorFinalizeStage | null {
  const index = INDICATOR_FINALIZE_STAGES.indexOf(stage)
  return INDICATOR_FINALIZE_STAGES[index + 1] ?? null
}

/** Keeps only well-formed fields, so a malformed record reads as "nothing finished" rather than a skipped stage. */
export function parseIndicatorFinalizeProgress(value: unknown): IndicatorFinalizeProgress | null {
  if (!value || typeof value !== 'object') return null
  const raw = value as Record<string, unknown>
  const done: IndicatorFinalizeProgress['done'] = {}
  if (raw.done && typeof raw.done === 'object') {
    for (const [stage, summary] of Object.entries(raw.done as Record<string, unknown>)) {
      if (isIndicatorFinalizeStage(stage) && typeof summary === 'string') done[stage] = summary
    }
  }
  const current = raw.current && typeof raw.current === 'object' ? raw.current as Record<string, unknown> : null
  return {
    done,
    current: current && isIndicatorFinalizeStage(current.stage) && typeof current.started_at === 'string'
      ? { stage: current.stage, started_at: current.started_at }
      : null,
    mature_started_at: typeof raw.mature_started_at === 'string' ? raw.mature_started_at : null,
    updated_at: typeof raw.updated_at === 'string' ? raw.updated_at : '',
  }
}

/** Union of the stored record and the one a hop carries (the hop is newer when KV has not caught up yet). */
export function mergeIndicatorFinalizeProgress(
  stored: IndicatorFinalizeProgress | null,
  carried: IndicatorFinalizeProgress | null,
): IndicatorFinalizeProgress {
  const base = stored ?? emptyIndicatorFinalizeProgress('')
  if (!carried) return base
  return {
    done: { ...base.done, ...carried.done },
    current: carried.current ?? base.current,
    mature_started_at: carried.mature_started_at ?? base.mature_started_at,
    updated_at: carried.updated_at > base.updated_at ? carried.updated_at : base.updated_at,
  }
}

export async function readIndicatorFinalizeProgress(
  kv: KVNamespace, triggerTime: string, runId: string,
): Promise<IndicatorFinalizeProgress | null> {
  return parseIndicatorFinalizeProgress(await kv.get(indicatorFinalizeProgressKey(triggerTime, runId), 'json'))
}

export async function writeIndicatorFinalizeProgress(
  kv: KVNamespace, triggerTime: string, runId: string, progress: IndicatorFinalizeProgress,
): Promise<void> {
  await kv.put(indicatorFinalizeProgressKey(triggerTime, runId), JSON.stringify(progress), { expirationTtl: 7 * 86400 })
}

const STAGE_LABEL: Record<IndicatorFinalizeStage, string> = {
  pre: 'HMM 市場狀態',
  recover_mature_selection: '成熟證據 1/4',
  canonical_selection_labels: '成熟證據 2/4',
  marginal_edge: '成熟證據 3/4',
  reward_ledger: '成熟證據 4/4',
  sector_screener: '產業流＋觸發 Screener',
}

function twClock(iso: string): string {
  const ms = Date.parse(iso)
  return Number.isFinite(ms) ? new Date(ms + 8 * 3600_000).toISOString().slice(11, 16) : '—'
}

/**
 * What the screener is waiting on while the finalizer has not triggered it.
 * Interrupted: a stage started longer ago than one invocation can last, or the lease lapsed with no retry queued.
 * The deferred marker outlives the retry's start, so it only counts while no owner holds the lease.
 */
export function describeIndicatorFinalizerWait(input: {
  progress: IndicatorFinalizeProgress | null
  finalized: boolean
  deferred: boolean
  leaseExpiresAt: string | null
  nowMs: number
}): { text: string; interrupted: boolean } | null {
  if (input.finalized) return null
  const done = input.progress?.done ?? {}
  const pending = input.progress?.current?.stage ?? nextIndicatorFinalizeStage(done)
  if (!pending) return null
  const position = `${INDICATOR_FINALIZE_STAGES.indexOf(pending) + 1}/${INDICATOR_FINALIZE_STAGES.length}`
  const where = `${position}（${STAGE_LABEL[pending]}）`
  const leaseMs = input.leaseExpiresAt ? Date.parse(input.leaseExpiresAt) : NaN
  const leaseLive = Number.isFinite(leaseMs) && leaseMs > input.nowMs
  // A queued retry with no live owner is the expected wait; while an owner holds the lease, its stage decides.
  if (input.deferred && !leaseLive) return { text: `收尾 ${where} 等待重試`, interrupted: false }
  const startedMs = input.progress?.current ? Date.parse(input.progress.current.started_at) : NaN
  const overran = Number.isFinite(startedMs) && input.nowMs - startedMs > QUEUE_CONSUMER_WALL_LIMIT_MS
  if (overran || (!leaseLive && Object.keys(done).length > 0)) {
    const takeover = leaseLive ? `，${twClock(input.leaseExpiresAt!)} lease 到期後接手` : '，等待接手'
    return { text: `收尾中斷於 ${where}${takeover}`, interrupted: true }
  }
  return { text: `等待收尾 ${where}`, interrupted: false }
}
