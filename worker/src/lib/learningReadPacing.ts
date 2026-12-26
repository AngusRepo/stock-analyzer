import { isD1CapacityError } from './d1CapacityErrors'
import { LEARNING_MIRROR_INNER_STATEMENT_SYMBOL } from './learningMirrorRecorder'

// Cost-based pacing bounds for learning-db read scans (marginal_edge, reward_ledger).
// Infrastructure protection constants (not trading parameters; no KV entry).
// Pause = clamp(cost * 2, [200 ms, 5,000 ms]), keeping DB busy share <= ~33%.
export const LEARNING_READ_PAUSE_MULTIPLIER = 2
export const LEARNING_READ_PAUSE_MIN_MS = 200
export const LEARNING_READ_PAUSE_MAX_MS = 5_000
// Wait past D1's 10-second overload resource window before retrying the exact same page.
export const LEARNING_READ_OVERLOAD_RETRY_DELAY_MS = 12_000
// Up to 3 retries of the same page (4 total attempts) before surfacing the original error.
export const LEARNING_READ_OVERLOAD_MAX_RETRIES = 3
// Periodic lease check interval during long scans without retries (matches the 60s heartbeat).
export const LEARNING_READ_LEASE_CHECK_INTERVAL_MS = 60_000

export type LearningReadPacingSharedState = {
  hasCompletedPage: boolean
  lastPageCostMs: number
  leaseLost?: boolean
  leaseLostError?: unknown
}

export function createLearningReadPacingSharedState(): LearningReadPacingSharedState {
  return { hasCompletedPage: false, lastPageCostMs: 0 }
}

export type LearningReadPacingOptions = {
  /** Stage label emitted in the completion summary log (e.g. 'marginal_edge', 'reward_ledger'). */
  stage: string
  /** Explicit fixed pause in ms (tests pass 0 or a small value). Omit for cost-based pacing. */
  pagePauseMs?: number
  /** Lease fencing check; throws when lease is lost so reads stop immediately. */
  assertLease?: () => Promise<void>
  /** Retry wait in ms on D1 capacity error (default 12,000 ms). */
  retryDelayMs?: number
  /** Max retries per page on D1 capacity error (default 3 retries = 4 total attempts). */
  maxRetries?: number
  /** Periodic lease check interval during long non-retrying scans (default 60,000 ms). */
  leaseCheckIntervalMs?: number
  /** Optional shared cross-stage pacing state so a stage inherits the previous stage's last query cost. */
  sharedState?: LearningReadPacingSharedState
  /** Optional wall-clock deadline (epoch ms); skips overload retry sleep if it would cross this deadline. */
  deadlineAt?: number
  /** Injectable clock for deterministic tests (default Date.now). */
  now?: () => number
  /** Injectable sleep for deterministic tests (default setTimeout). */
  sleep?: (ms: number) => Promise<void>
  /** Observer called before each inter-page pause. */
  onPause?: (pauseMs: number, previousCostMs: number) => void
  /** Observer called before each overload retry wait (retryNumber is 1-based). */
  onRetry?: (retryNumber: number, delayMs: number, error: unknown) => void
  /** Summary log sink (default console.log). */
  log?: (line: string) => void
}

export type LearningReadPacingStats = {
  stage: string
  queries: number
  retries: number
  totalPauseMs: number
  totalDurationMs: number
}

export type LearningReadPacer = {
  runPage: <T>(execute: () => Promise<T>) => Promise<T>
  runAuxQuery: <T>(execute: () => Promise<T>) => Promise<T>
  pauseIfNeeded: () => Promise<void>
  stats: () => LearningReadPacingStats
  finish: (status?: 'ok' | 'error') => LearningReadPacingStats
}

function defaultSleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms))
}

export function extractD1MetaDurationMs(result: unknown): number {
  if (Array.isArray(result)) {
    let total = 0
    for (const item of result) {
      total += extractD1MetaDurationMs(item)
    }
    return total
  }
  const raw = (result as { meta?: { duration?: unknown } } | null | undefined)?.meta?.duration
  const parsed = Number(raw)
  return Number.isFinite(parsed) && parsed > 0 ? parsed : 0
}

export function computeLearningReadPauseMs(
  actualDurationMs: number,
  metaDurationMs?: number | null,
  bounds: {
    multiplier?: number
    minMs?: number
    maxMs?: number
  } = {},
): number {
  const actual = Number.isFinite(actualDurationMs) && actualDurationMs > 0 ? actualDurationMs : 0
  const meta = metaDurationMs != null && Number.isFinite(metaDurationMs) && metaDurationMs > 0 ? metaDurationMs : 0
  const costMs = Math.max(actual, meta)
  const multiplier = bounds.multiplier ?? LEARNING_READ_PAUSE_MULTIPLIER
  const minMs = bounds.minMs ?? LEARNING_READ_PAUSE_MIN_MS
  const maxMs = bounds.maxMs ?? LEARNING_READ_PAUSE_MAX_MS
  return Math.round(Math.min(maxMs, Math.max(minMs, costMs * multiplier)))
}

export function isLearningReadRetryableError(error: unknown): boolean {
  const message = error instanceof Error ? error.message : String(error ?? '')
  return isD1CapacityError(message)
}

export function createLearningReadPacer(options: LearningReadPacingOptions): LearningReadPacer {
  const now = options.now ?? (() => Date.now())
  const sleep = options.sleep ?? defaultSleep
  const log = options.log ?? ((line: string) => console.log(line))
  const retryDelayMs = Math.max(0, options.retryDelayMs ?? LEARNING_READ_OVERLOAD_RETRY_DELAY_MS)
  const maxRetries = Math.max(0, Math.floor(options.maxRetries ?? LEARNING_READ_OVERLOAD_MAX_RETRIES))
  const leaseCheckIntervalMs = Math.max(1, options.leaseCheckIntervalMs ?? LEARNING_READ_LEASE_CHECK_INTERVAL_MS)
  const fixedPauseMs = options.pagePauseMs !== undefined ? Math.max(0, options.pagePauseMs) : undefined
  const assertLease = options.assertLease
  const deadlineAt = options.deadlineAt
  const state = options.sharedState ?? createLearningReadPacingSharedState()

  const startedAt = now()
  let queries = 0
  let retries = 0
  let totalPauseMs = 0
  let lastLeaseCheckedAt: number | null = null
  let finished = false
  let serialTail: Promise<void> = Promise.resolve()

  const serialize = <T>(fn: () => Promise<T>): Promise<T> => {
    const run = serialTail.then(fn, fn)
    serialTail = run.then(() => undefined, () => undefined)
    return run
  }

  const checkLease = async (): Promise<void> => {
    if (state.leaseLost) throw state.leaseLostError
    if (!assertLease) return
    try {
      await assertLease()
      lastLeaseCheckedAt = now()
    } catch (error) {
      state.leaseLost = true
      state.leaseLostError = error
      throw error
    }
  }

  const checkLeaseIfDue = async (): Promise<void> => {
    if (state.leaseLost) throw state.leaseLostError
    if (!assertLease) return
    if (lastLeaseCheckedAt === null || now() - lastLeaseCheckedAt >= leaseCheckIntervalMs) {
      await checkLease()
    }
  }

  const pauseBeforeNext = async (): Promise<void> => {
    if (!state.hasCompletedPage) return
    const pauseMs = fixedPauseMs !== undefined
      ? fixedPauseMs
      : computeLearningReadPauseMs(state.lastPageCostMs)
    options.onPause?.(pauseMs, state.lastPageCostMs)
    if (pauseMs > 0) {
      totalPauseMs += pauseMs
      await sleep(pauseMs)
      await checkLeaseIfDue()
    }
  }

  const pauseIfNeeded = async (): Promise<void> => serialize(async () => {
    await checkLeaseIfDue()
    if (!state.hasCompletedPage) return
    await pauseBeforeNext()
    state.hasCompletedPage = false
    state.lastPageCostMs = 0
  })

  const executeWithOverloadRetry = async <T>(
    execute: () => Promise<T>,
  ): Promise<{ result: T; costMs: number }> => {
    for (let pageRetry = 0; ; pageRetry += 1) {
      const attemptStartedAt = now()
      try {
        const result = await execute()
        const actualDurationMs = Math.max(0, now() - attemptStartedAt)
        const metaDurationMs = extractD1MetaDurationMs(result)
        return { result, costMs: Math.max(actualDurationMs, metaDurationMs) }
      } catch (error) {
        if (!isLearningReadRetryableError(error) || pageRetry >= maxRetries) {
          throw error
        }
        await checkLease()
        if (deadlineAt != null && now() + retryDelayMs >= deadlineAt) {
          throw error
        }
        retries += 1
        options.onRetry?.(pageRetry + 1, retryDelayMs, error)
        if (retryDelayMs > 0) await sleep(retryDelayMs)
        await checkLease()
      }
    }
  }

  const runAuxQuery = async <T>(execute: () => Promise<T>): Promise<T> => serialize(async () => {
    await checkLeaseIfDue()
    if (options.sharedState && state.hasCompletedPage) {
      await pauseBeforeNext()
    }
    const { result, costMs } = await executeWithOverloadRetry(execute)
    if (options.sharedState) {
      state.lastPageCostMs = costMs
      state.hasCompletedPage = true
    }
    return result
  })

  const runPage = async <T>(execute: () => Promise<T>): Promise<T> => serialize(async () => {
    await checkLeaseIfDue()
    await pauseBeforeNext()
    queries += 1
    const { result, costMs } = await executeWithOverloadRetry(execute)
    state.lastPageCostMs = costMs
    state.hasCompletedPage = true
    return result
  })

  const stats = (): LearningReadPacingStats => ({
    stage: options.stage,
    queries,
    retries,
    totalPauseMs,
    totalDurationMs: Math.max(0, now() - startedAt),
  })

  const finish = (status: 'ok' | 'error' = 'ok'): LearningReadPacingStats => {
    const snapshot = stats()
    if (!finished) {
      finished = true
      log(
        `[LearningReadPacing] stage=${snapshot.stage} status=${status}`
        + ` queries=${snapshot.queries} retries=${snapshot.retries}`
        + ` total_pause_ms=${snapshot.totalPauseMs} total_duration_ms=${snapshot.totalDurationMs}`,
      )
    }
    return snapshot
  }

  return { runPage, runAuxQuery, pauseIfNeeded, stats, finish }
}

/**
 * Wrap a D1Database so every prepared statement execution and `batch()` runs through
 * `pacer.runPage(...)`, while unwrapping statements back to the native D1PreparedStatement
 * instances before calling `db.batch(...)`.
 */
export function createPacedLearningD1(
  db: D1Database,
  pacer: LearningReadPacer,
  options: { onTerminalError?: (error: unknown) => void } = {},
): D1Database {
  const rawStatements = new WeakMap<object, D1PreparedStatement>()
  const runGuarded = async <T>(execute: () => Promise<T>): Promise<T> => {
    try {
      return await pacer.runPage(execute)
    } catch (error) {
      options.onTerminalError?.(error)
      throw error
    }
  }
  const wrapStatement = (raw: D1PreparedStatement): D1PreparedStatement => {
    const wrapped = {
      bind(...values: unknown[]) {
        return wrapStatement(raw.bind(...values))
      },
      first<T = unknown>(colName?: string) {
        return runGuarded(() => (colName !== undefined ? raw.first<T>(colName) : raw.first<T>()))
      },
      all<T = Record<string, unknown>>() {
        return runGuarded(() => raw.all<T>())
      },
      run<T = Record<string, unknown>>() {
        return runGuarded(() => raw.run<T>())
      },
      raw<T = unknown[]>(...args: unknown[]) {
        return runGuarded(() => (raw.raw as (...params: unknown[]) => Promise<T[]>)(...args))
      },
      get [LEARNING_MIRROR_INNER_STATEMENT_SYMBOL]() {
        return (raw as unknown as Record<symbol, unknown> | null | undefined)?.[LEARNING_MIRROR_INNER_STATEMENT_SYMBOL]
      },
    } as unknown as D1PreparedStatement
    rawStatements.set(wrapped as unknown as object, raw)
    return wrapped
  }
  return {
    prepare(query: string) {
      return wrapStatement(db.prepare(query))
    },
    batch<T = unknown>(statements: D1PreparedStatement[]) {
      const unwrapped = statements.map((stmt) => rawStatements.get(stmt as unknown as object) ?? stmt)
      return runGuarded(() => db.batch<T>(unwrapped))
    },
    exec(query: string) {
      return runGuarded(() => db.exec(query))
    },
    ...(typeof (db as { dump?: unknown }).dump === 'function'
      ? { dump: () => (db as unknown as { dump: () => Promise<ArrayBuffer> }).dump() }
      : {}),
  } as unknown as D1Database
}
