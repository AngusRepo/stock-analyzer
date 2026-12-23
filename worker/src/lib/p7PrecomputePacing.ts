/**
 * Post-verify evening P7 cache precomputation pacing & overload retry wrapper (Card #930).
 *
 * Kept outside `riskChecks/p7Streak.ts` so the premarket trading path (`checkP7Streak`,
 * 2/5/10s backoff) and the native Paper identity source graph remain untouched (`reuse`).
 * Each D1 query inside `precomputeP7Cache` runs through `createLearningReadPacer`
 * (cost-based pause, 12s single-query overload retry up to 3 times, lease fencing).
 */
import {
  LEARNING_READ_OVERLOAD_RETRY_DELAY_MS,
  createLearningReadPacer,
  createPacedLearningD1,
  type LearningReadPacer,
  type LearningReadPacingOptions,
} from './learningReadPacing'
import {
  precomputeP7Cache,
  type P7PrecomputeResult,
} from './riskChecks/p7Streak'
import type { TradingConfig } from './tradingConfig'

// Worst-case evening P7 precompute budget: 4 attempts × 45s cohort SQL + 3 × 12s overload waits
// + 5 coverage queries & pauses (~8s) ≈ 224s, capped cleanly at 240s.
export const P7_PRECOMPUTE_TIMEOUT_MS = 240_000

// Safe wall-clock budget for a post-verify queue consumer invocation (900s Cloudflare Queue /
// PIPELINE_STAGE_LEASE_SECONDS window minus a 300s safety margin).
export const POST_VERIFY_QUEUE_WALL_BUDGET_MS = 600_000

export type P7PrecomputePacingOptions = Omit<
  LearningReadPacingOptions,
  'stage' | 'pagePauseMs' | 'assertLease' | 'deadlineAt'
>

function shortRetryReason(error: unknown): string {
  return (error instanceof Error ? error.message : String(error)).replace(/\s+/g, ' ').trim().slice(0, 120)
}

function createLeaseFencedKv(
  kv: KVNamespace,
  assertLease?: () => Promise<void>,
): KVNamespace {
  if (!assertLease) return kv
  return new Proxy(kv, {
    get(target, prop, receiver) {
      if (prop === 'put') {
        return async (...args: Parameters<KVNamespace['put']>) => {
          await assertLease()
          return target.put(...args)
        }
      }
      const value = Reflect.get(target, prop, receiver)
      return typeof value === 'function' ? value.bind(target) : value
    },
  })
}

export async function runPacedP7CachePrecompute(
  db: D1Database,
  cfg: TradingConfig,
  kv: KVNamespace,
  options: {
    pagePauseMs?: number
    assertLease?: () => Promise<void>
    deadlineAt?: number
    pacing?: P7PrecomputePacingOptions
    pacer?: LearningReadPacer
    sleep?: (ms: number) => Promise<void>
  } = {},
): Promise<P7PrecomputeResult> {
  const retryNotes: string[] = []
  const now = options.pacing?.now ?? (() => Date.now())
  const baseSleep = options.pacing?.sleep
    ?? options.sleep
    ?? ((ms: number) => new Promise<void>((resolve) => setTimeout(resolve, ms)))
  const retryDelayMs = Math.max(0, options.pacing?.retryDelayMs ?? LEARNING_READ_OVERLOAD_RETRY_DELAY_MS)
  const ownsPacer = !options.pacer
  const pacer = options.pacer ?? createLearningReadPacer({
    ...options.pacing,
    stage: 'p7_precompute',
    pagePauseMs: options.pagePauseMs,
    assertLease: options.assertLease,
    deadlineAt: options.deadlineAt,
    now,
    sleep: baseSleep,
    onRetry: (retryNumber, delayMs, error) => {
      retryNotes.push(`p7_retry n=${retryNumber} reason=${shortRetryReason(error)}`)
      options.pacing?.onRetry?.(retryNumber, delayMs, error)
    },
  })

  let terminalD1Error: unknown = null
  const pacedDb = createPacedLearningD1(db, pacer, {
    onTerminalError: (error) => {
      terminalD1Error = error
    },
  })
  const fencedKv = createLeaseFencedKv(kv, options.assertLease)

  // Outer retry sleep in `precomputeP7Cache` is only reached if (a) a D1 query already
  // exhausted pacer's 3 retries (in which case rethrow immediately without sleeping or
  // restarting from pointer/probe) or (b) a non-D1 transient error (e.g. KV timeout)
  // occurred (in which case wait 12s rather than 2/5/10s, bounded by lease & deadline).
  const outerSleep = async (_ignoredPremarketBackoffMs: number): Promise<void> => {
    if (terminalD1Error !== null) {
      throw terminalD1Error
    }
    await options.assertLease?.()
    if (options.deadlineAt != null && now() + retryDelayMs >= options.deadlineAt) {
      throw new Error('p7_precompute_retry_budget_exhausted')
    }
    if (retryDelayMs > 0) await baseSleep(retryDelayMs)
    await options.assertLease?.()
  }

  let completed = false
  try {
    const result = await precomputeP7Cache(pacedDb, cfg, fencedKv, { sleep: outerSleep })
    completed = true
    if (retryNotes.length === 0) return result
    return {
      ...result,
      retries: [...retryNotes, ...(result.retries ?? [])],
    }
  } finally {
    if (ownsPacer) pacer.finish(completed ? 'ok' : 'error')
  }
}
