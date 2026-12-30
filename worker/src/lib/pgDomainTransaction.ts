/**
 * Card #989 W3: Transactional Lock Wrapping (`withDomainTransaction`) & Card #957
 * Sell-Order `55P03`/`40P01` Per-Symbol Retry / Buy Fail-Fast / Independent TX.
 *
 * SPEC: output/cloudsql-wiring-20261227/SPEC.md (§4 W3)
 *       output/cloudsql-pg-native-cutover-20261225/SPEC.md (Concurrency Lock Rules)
 *
 * Guarantees:
 *   1. D1 zero-regression: when the domain is routed to D1 (or paper sandbox, or a
 *      native D1Database handle is passed), `withDomainTransaction` runs `fn()`
 *      directly with ZERO extra queries and ZERO behavior change.
 *   2. PG single transaction: opens ONE PG transaction on the invocation's connection
 *      with `AsyncLocalStorage` transaction context so every `databaseForDataDomain()`
 *      call inside `fn()` executes on that SAME open PG transaction.
 *   3. `SET LOCAL lock_timeout = '5s'` (configurable) before acquiring locks.
 *   4. Strict global lock order: `ops -> paper -> learning` (then `execution -> market -> core -> research`),
 *      advisory locks before row locks within each domain, ascending key within each kind.
 *      Row locks (`FOR UPDATE` / `FOR SHARE`) fail closed (`pg_lock_row_missing`) if `requireRow !== false`
 *      and 0 rows are returned.
 *   5. Satisfies `PgD1Adapter` F11 `pg_lock_required` guard for all held locks; calling a locked
 *      SQL write outside `withDomainTransaction` or with a mismatched lock still throws `pg_lock_required`.
 *   6. Lock-timeout policy (`onLockTimeout`):
 *      - `'fail_fast'` (default, REQUIRED for all buys — Card #957 Condition 3):
 *        rolls back cleanly and throws `pg_55P03` immediately with 0 retries.
 *      - `'retry'` (REQUIRED for sells — Card #957 Conditions 1 & 2):
 *        rolls back cleanly between attempts, retries per-symbol on `55P03`/`40P01`
 *        (`maxRetries >= 2`, default `2`), then rethrows if exhausted so the caller's
 *        per-symbol `try/catch` can alert and continue selling remaining holdings.
 *   7. `withIndependentDomainTransaction`: executes in its own isolated PG transaction
 *      (and independent short-lived connection if nested inside an outer transaction) so
 *      auxiliary writes like `paper_order_sizing_v1` (Card #957 Condition 4) NEVER abort
 *      or block the outer order placement transaction.
 */

import type { Bindings } from '../types'
import type { DataDomain } from './dataDomainRegistry'
import {
  classifyPgDriverError,
  getActivePgTransactionForConnection,
  InvocationPgConnection,
  PgD1Adapter,
  PgD1AdapterError,
  PgSqlMissingError,
  resolvePgTransactionTarget,
  runWithActivePgTransaction,
  runWithIndependentPgRoutingConnection,
  sqlSha8,
  type ActivePgHeldLock,
  type ActivePgTransactionState,
  type PgClientLike,
} from './pgD1Adapter'

export const DEFAULT_LOCK_TIMEOUT_MS = 5_000
export const DEFAULT_SELL_PASS1_LOCK_TIMEOUT_MS = 2_000
export const DEFAULT_SELL_LOCK_MAX_RETRIES = 2
export const DEFAULT_SELL_LOCK_RETRY_DELAY_MS = 250

/**
 * Strict global lock domain hierarchy (SPEC: `ops -> paper -> learning`,
 * extended deterministically to the remaining 4 domains so every cross-domain
 * lock set has a unique total order).
 */
export const DOMAIN_LOCK_ORDER: Readonly<Record<DataDomain, number>> = Object.freeze({
  ops: 0,
  paper: 1,
  learning: 2,
  execution: 3,
  market: 4,
  core: 5,
  research: 6,
})

export interface AdvisoryDomainLock {
  readonly kind: 'advisory'
  readonly domain: DataDomain
  readonly key: string
  /** Default `'hashtextextended'` (64-bit); `'hashtext'` for 32-bit legacy keys. */
  readonly hashFn?: 'hashtextextended' | 'hashtext'
  readonly lockTag?: string
}

export interface RowDomainLock {
  readonly kind: 'row'
  readonly domain: DataDomain
  /** Deterministic ascending sort key within `(domain, 'row')`. */
  readonly key: string
  /** Standalone PG `SELECT ... FOR UPDATE` or `SELECT ... FOR SHARE` statement. */
  readonly sql: string
  readonly params?: readonly unknown[]
  /** Fail closed with `pg_lock_row_missing` when 0 rows return (default: `true`). */
  readonly requireRow?: boolean
  readonly lockTag?: string
}

export type DomainTransactionLock = AdvisoryDomainLock | RowDomainLock

export type DomainLockTimeoutPolicy = 'fail_fast' | 'retry'
export type DomainLockOrderPolicy = 'sort' | 'reject'

export interface WithDomainTransactionOptions {
  /** Default `'fail_fast'` (buys); use `'retry'` with `maxRetries >= 2` for sells. */
  readonly onLockTimeout?: DomainLockTimeoutPolicy
  /** Number of retries after initial attempt when `onLockTimeout === 'retry'` (default 2). */
  readonly maxRetries?: number
  /** Delay between rollback and next retry attempt in ms (default 250). */
  readonly retryDelayMs?: number
  /** PG `SET LOCAL lock_timeout` in milliseconds (default 5000 -> `'5s'`). */
  readonly lockTimeoutMs?: number
  /** `'sort'` (default) canonically sorts locks; `'reject'` throws on out-of-order input. */
  readonly enforceLockOrder?: DomainLockOrderPolicy
  /** SQLSTATEs eligible for retry when `onLockTimeout === 'retry'` (default `['55P03', '40P01']`). */
  readonly retrySqlstates?: readonly string[]
  /** Optional observer called before each retry attempt (for logging/tests). */
  readonly onRetry?: (attempt: number, error: PgD1AdapterError) => void | Promise<void>
  /** Optional sleep override for deterministic tests. */
  readonly sleep?: (ms: number) => Promise<void>
  /**
   * Test-only fault injection hook (used ONLY by W3 drop-lock mutation RED tests).
   * Production callers never set this.
   */
  readonly __unsafeSkipLocksForMutationRedTest?: boolean
}

// ─── Lock Builders (Canonical PG Locks from P0-P4) ───────────────────────────

export function advisoryLock(
  domain: DataDomain,
  key: string,
  options?: { hashFn?: 'hashtextextended' | 'hashtext'; lockTag?: string },
): AdvisoryDomainLock {
  const trimmedKey = String(key ?? '').trim()
  if (!trimmedKey) {
    throw new PgD1AdapterError('pg_lock_key_empty', domain, '')
  }
  return {
    kind: 'advisory',
    domain,
    key: trimmedKey,
    hashFn: options?.hashFn ?? 'hashtextextended',
    lockTag: options?.lockTag,
  }
}

export function rowLock(
  domain: DataDomain,
  key: string,
  sql: string,
  params: readonly unknown[] = [],
  options?: { requireRow?: boolean; lockTag?: string },
): RowDomainLock {
  const trimmedSql = String(sql ?? '').trim()
  if (!trimmedSql || !/\bFOR\s+(?:(?:NO\s+KEY\s+)?UPDATE|(?:KEY\s+)?SHARE)\b/i.test(trimmedSql)) {
    throw new PgD1AdapterError('pg_row_lock_sql_invalid', domain, sqlSha8(trimmedSql))
  }
  return {
    kind: 'row',
    domain,
    key: String(key ?? trimmedSql),
    sql: trimmedSql,
    params,
    requireRow: options?.requireRow !== false,
    lockTag: options?.lockTag,
  }
}

export const PAPER_ACCOUNT_HEAD_FOR_UPDATE_PG_SQL =
  'SELECT plan_id FROM paper.l4_portfolio_head_v1 WHERE account_id = $1 FOR UPDATE'

/** Canonical Paper account serialization lock (Card #957: all Paper account writers). */
export function paperAccountHeadLock(accountId: number): RowDomainLock {
  const padded = String(Math.max(0, Math.floor(Number(accountId)))).padStart(12, '0')
  return rowLock(
    'paper',
    `paper:l4_portfolio_head_v1:${padded}`,
    PAPER_ACCOUNT_HEAD_FOR_UPDATE_PG_SQL,
    [accountId],
    { requireRow: true, lockTag: PAPER_ACCOUNT_HEAD_FOR_UPDATE_PG_SQL },
  )
}

export const PAPER_SECOND_BREAKOUT_FOR_SHARE_PG_SQL =
  'SELECT first_signal_ms FROM paper.paper_second_breakout_state_v2 WHERE account_id = $1 AND trade_date = $2 AND symbol = $3 AND policy = $4 FOR SHARE'

/** Canonical Paper second-breakout parent row lock (Card #957). */
export function paperSecondBreakoutLock(
  accountId: number,
  tradeDate: string,
  symbol: string,
  policy: string,
  requireRow = true,
): RowDomainLock {
  const padded = String(Math.max(0, Math.floor(Number(accountId)))).padStart(12, '0')
  return rowLock(
    'paper',
    `paper:paper_second_breakout_state_v2:${padded}:${tradeDate}:${symbol}:${policy}`,
    PAPER_SECOND_BREAKOUT_FOR_SHARE_PG_SQL,
    [accountId, tradeDate, symbol, policy],
    { requireRow, lockTag: PAPER_SECOND_BREAKOUT_FOR_SHARE_PG_SQL },
  )
}

/** Canonical Learning champion promotion lock set (Card #954 SSOT). */
export function learningChampionPromotionLocks(
  modelNames: readonly string[],
  options?: { includeNavAdoption?: boolean; pairIds?: readonly string[] },
): DomainTransactionLock[] {
  const locks: DomainTransactionLock[] = [
    advisoryLock('learning', 'learning:active8_bundle_promotion'),
  ]
  for (const name of [...new Set(modelNames)].sort()) {
    locks.push(advisoryLock('learning', `learning:model_champion_pointer:${name}`))
  }
  if (options?.includeNavAdoption) {
    locks.push(advisoryLock('learning', 'learning:nav_adoption'))
  }
  for (const pairId of [...new Set(options?.pairIds ?? [])].sort()) {
    locks.push(advisoryLock('learning', `learning:paired_nav_daily_journal:${pairId}`))
  }
  return locks
}

// ─── Global Lock Ordering (`ops -> paper -> learning`, ascending key) ────────

function lockOrderTuple(lock: DomainTransactionLock): readonly [number, number, string] {
  const domainRank = DOMAIN_LOCK_ORDER[lock.domain]
  if (domainRank === undefined) {
    throw new PgD1AdapterError('pg_lock_unknown_domain', lock.domain, '')
  }
  const kindRank = lock.kind === 'advisory' ? 0 : 1
  return [domainRank, kindRank, lock.key] as const
}

function compareOrderTuples(
  a: readonly [number, number, string],
  b: readonly [number, number, string],
): number {
  if (a[0] !== b[0]) return a[0] - b[0]
  if (a[1] !== b[1]) return a[1] - b[1]
  return a[2] < b[2] ? -1 : a[2] > b[2] ? 1 : 0
}

function lockFingerprint(lock: DomainTransactionLock): string {
  if (lock.kind === 'advisory') {
    return `advisory\0${lock.domain}\0${lock.hashFn ?? 'hashtextextended'}\0${lock.key}`
  }
  return `row\0${lock.domain}\0${lock.key}\0${lock.sql}\0${JSON.stringify(lock.params ?? [])}`
}

/** Verify that `locks` already follow the global `ops -> paper -> learning` ascending order. */
export function assertCanonicalLockOrder(locks: readonly DomainTransactionLock[]): void {
  for (let i = 1; i < locks.length; i += 1) {
    const prev = lockOrderTuple(locks[i - 1])
    const curr = lockOrderTuple(locks[i])
    if (compareOrderTuples(prev, curr) > 0) {
      throw new PgD1AdapterError('pg_lock_order_violation', locks[i].domain, '')
    }
  }
}

/** Deduplicate and sort locks in strict global `ops -> paper -> learning` ascending key order. */
export function sortDomainLocks(locks: readonly DomainTransactionLock[]): DomainTransactionLock[] {
  const seen = new Set<string>()
  const unique: DomainTransactionLock[] = []
  for (const lock of locks) {
    const fp = lockFingerprint(lock)
    if (seen.has(fp)) continue
    seen.add(fp)
    unique.push(lock)
  }
  return unique.sort((a, b) => compareOrderTuples(lockOrderTuple(a), lockOrderTuple(b)))
}

// ─── SQLSTATE Error Classifiers ──────────────────────────────────────────────

export function extractPgSqlstate(err: unknown): string | null {
  if (!err || typeof err !== 'object') return null
  if (err instanceof PgD1AdapterError) {
    if (err.sqlstate) return err.sqlstate
    if (/^pg_[0-9A-Z]{5}$/.test(err.code)) return err.code.slice(3)
    return null
  }
  const rec = err as Record<string, unknown>
  if (typeof rec.sqlstate === 'string' && /^[0-9A-Z]{5}$/.test(rec.sqlstate)) {
    return rec.sqlstate
  }
  if (typeof rec.code === 'string') {
    if (/^[0-9A-Z]{5}$/.test(rec.code)) return rec.code
    if (/^pg_[0-9A-Z]{5}$/.test(rec.code)) return rec.code.slice(3)
  }
  return null
}

/** True when error is PostgreSQL `55P03` (`lock_not_available` / `lock_timeout`). */
export function isPgLockTimeoutError(err: unknown): boolean {
  return extractPgSqlstate(err) === '55P03'
}

/** True when error is PostgreSQL `40P01` (`deadlock_detected`). */
export function isPgDeadlockError(err: unknown): boolean {
  return extractPgSqlstate(err) === '40P01'
}

/** True when error is a retryable PG lock contention error (`55P03` or `40P01`). */
export function isPgRetryableLockError(
  err: unknown,
  retrySqlstates: readonly string[] = ['55P03', '40P01'],
): boolean {
  const sqlstate = extractPgSqlstate(err)
  return sqlstate !== null && retrySqlstates.includes(sqlstate)
}

// ─── Lock Acquisition Primitives ─────────────────────────────────────────────

function formatLockTimeoutSql(lockTimeoutMs: number): string {
  const ms = Math.max(1, Math.floor(Number(lockTimeoutMs)))
  if (!Number.isFinite(ms)) {
    return "SET LOCAL lock_timeout = '5s'"
  }
  if (ms % 1_000 === 0) {
    return `SET LOCAL lock_timeout = '${ms / 1_000}s'`
  }
  return `SET LOCAL lock_timeout = '${ms}ms'`
}

/** Run a transaction-control statement; raw driver errors never leave this module unclassified. */
async function txControl(client: PgClientLike, domain: DataDomain, sql: string): Promise<string | undefined> {
  try {
    return (await client.query(sql))?.command
  } catch (err) {
    throw classifyPgDriverError(err, domain, '')
  }
}

/** COMMIT must be proven: an aborted transaction answers `ROLLBACK`, a lost answer is `pg_commit_unknown`. */
async function commitOrThrow(client: PgClientLike, domain: DataDomain): Promise<void> {
  let command: string | undefined
  try {
    command = await txControl(client, domain, 'COMMIT')
  } catch (err) {
    const code = (err as PgD1AdapterError).code
    if (/^pg_(?!08|57P)[0-9A-Z]{5}$/.test(code)) throw err // the server refused the commit: nothing was written
    throw new PgD1AdapterError('pg_commit_unknown', domain, '')
  }
  if (command === 'ROLLBACK') throw new PgD1AdapterError('pg_tx_aborted', domain, '')
}

async function acquireSingleLock(
  client: PgClientLike,
  lock: DomainTransactionLock,
): Promise<ActivePgHeldLock> {
  if (lock.kind === 'advisory') {
    const hashFn = lock.hashFn ?? 'hashtextextended'
    const sql =
      hashFn === 'hashtext'
        ? 'SELECT pg_advisory_xact_lock(hashtext($1::text))'
        : 'SELECT pg_advisory_xact_lock(hashtextextended($1::text, 0))'
    try {
      await client.query({ text: sql, values: [lock.key] })
    } catch (err) {
      throw classifyPgDriverError(err, lock.domain, sqlSha8(sql))
    }
    return {
      kind: 'advisory',
      domain: lock.domain,
      key: lock.key,
      hashFn,
      lockTag: lock.lockTag,
    }
  }

  const sha8 = sqlSha8(lock.sql)
  let raw
  try {
    raw = await client.query({
      text: lock.sql,
      values: [...(lock.params ?? [])],
    })
  } catch (err) {
    throw classifyPgDriverError(err, lock.domain, sha8)
  }
  const rowCount = raw.rows?.length ?? 0
  if (lock.requireRow !== false && rowCount === 0) {
    throw new PgD1AdapterError('pg_lock_row_missing', lock.domain, sha8)
  }
  return {
    kind: 'row',
    domain: lock.domain,
    key: lock.key,
    sql: lock.sql,
    params: lock.params ?? [],
    lockTag: lock.lockTag,
  }
}

function alreadyHeld(
  activeTx: ActivePgTransactionState,
  lock: DomainTransactionLock,
): boolean {
  const fp = lockFingerprint(lock)
  return activeTx.heldLocks.some((held) => {
    const heldSpec: DomainTransactionLock =
      held.kind === 'advisory'
        ? { kind: 'advisory', domain: held.domain, key: held.key, hashFn: held.hashFn }
        : { kind: 'row', domain: held.domain, key: held.key, sql: held.sql ?? '', params: held.params }
    return lockFingerprint(heldSpec) === fp
  })
}

async function defaultSleep(ms: number): Promise<void> {
  if (ms <= 0) return
  await new Promise<void>((resolve) => setTimeout(resolve, ms))
}

/** True only inside a live `withDomainTransaction` on PG; always false in D1 mode and the Paper sandbox. */
export function isPgDomainTransaction(
  envOrDb: Partial<Bindings> | D1Database | null | undefined,
  domain: DataDomain,
): boolean {
  const target = resolvePgTransactionTarget(envOrDb, domain)
  return target !== null && getActivePgTransactionForConnection(target.connection) !== null
}

// ─── Public API: `withDomainTransaction` & `withIndependentDomainTransaction` ─

/**
 * Execute `fn` inside a domain-aware transaction with explicit PG locks.
 *
 * - **D1 mode / Paper sandbox**: executes `fn()` directly with ZERO extra queries.
 * - **PG mode**: opens ONE PG transaction on the invocation's connection, sets
 *   `SET LOCAL lock_timeout = '5s'`, acquires all requested locks in strict global
 *   `ops -> paper -> learning` ascending order, binds `AsyncLocalStorage` transaction
 *   context so all `databaseForDataDomain()` / `PgD1Adapter` calls run on that same tx,
 *   and commits on success or rolls back cleanly on error.
 */
export async function withDomainTransaction<T>(
  envOrDb: Partial<Bindings> | D1Database | null | undefined,
  domain: DataDomain,
  locks: readonly DomainTransactionLock[],
  fn: () => Promise<T>,
  options: WithDomainTransactionOptions = {},
): Promise<T> {
  const target = resolvePgTransactionTarget(envOrDb, domain)
  if (!target) {
    // D1 mode or native Paper sandbox: exact pass-through, ZERO extra queries.
    return await fn()
  }

  const enforceOrder = options.enforceLockOrder ?? 'sort'
  if (enforceOrder === 'reject') {
    assertCanonicalLockOrder(locks)
  }
  const orderedLocks = sortDomainLocks(locks)

  const { connection, readOnly } = target
  const existingTx = getActivePgTransactionForConnection(connection)
  if (existingTx) {
    if (existingTx.aborted) {
      throw new PgD1AdapterError('pg_tx_aborted', domain, '')
    }
    if (!options.__unsafeSkipLocksForMutationRedTest) {
      for (const lock of orderedLocks) {
        if (alreadyHeld(existingTx, lock)) continue
        const nextTuple = lockOrderTuple(lock)
        if (existingTx.maxOrderTuple && compareOrderTuples(existingTx.maxOrderTuple, nextTuple) > 0) {
          throw new PgD1AdapterError('pg_lock_order_violation', lock.domain, '')
        }
        let held: ActivePgHeldLock
        try {
          held = await acquireSingleLock(existingTx.client, lock)
        } catch (err) {
          existingTx.aborted = true
          throw err
        }
        existingTx.heldLocks.push(held)
        existingTx.maxOrderTuple = nextTuple
      }
    }
    return await fn()
  }

  const policy: DomainLockTimeoutPolicy = options.onLockTimeout ?? 'fail_fast'
  const maxRetries =
    policy === 'retry'
      ? Math.max(0, Math.floor(options.maxRetries ?? DEFAULT_SELL_LOCK_MAX_RETRIES))
      : 0
  const retryDelayMs = Math.max(0, Math.floor(options.retryDelayMs ?? DEFAULT_SELL_LOCK_RETRY_DELAY_MS))
  const lockTimeoutMs = options.lockTimeoutMs ?? DEFAULT_LOCK_TIMEOUT_MS
  const retrySqlstates = options.retrySqlstates ?? ['55P03', '40P01']
  const sleep = options.sleep ?? defaultSleep

  for (let attempt = 0; ; attempt += 1) {
    try {
      return await connection.withLock(domain, '', async (client) => {
        let inTx = false
        let state: ActivePgTransactionState | null = null
        try {
          await txControl(client, domain, readOnly ? 'BEGIN READ ONLY' : 'BEGIN')
          inTx = true
          await txControl(client, domain, formatLockTimeoutSql(lockTimeoutMs))

          const txState: ActivePgTransactionState = {
            connection,
            client,
            domain,
            heldLocks: [],
            maxOrderTuple: null,
            savepointSeq: 0,
            aborted: false,
          }
          state = txState

          if (!options.__unsafeSkipLocksForMutationRedTest) {
            for (const lock of orderedLocks) {
              const held = await acquireSingleLock(client, lock)
              txState.heldLocks.push(held)
              txState.maxOrderTuple = lockOrderTuple(lock)
            }
          }

          const result = await runWithActivePgTransaction(txState, fn)
          txState.finished = true
          // A statement failed and `fn` swallowed it: PG would silently turn COMMIT into ROLLBACK.
          if (txState.aborted) throw new PgD1AdapterError('pg_tx_aborted', domain, '')
          inTx = false // whatever COMMIT answers, there is nothing left to roll back
          await commitOrThrow(client, domain)
          return result
        } catch (err) {
          if (state) state.finished = true
          if (inTx) {
            try {
              await client.query('ROLLBACK')
            } catch {
              // preserve original error
            }
          }
          if (err instanceof PgD1AdapterError || err instanceof PgSqlMissingError) throw err
          // Preserve domain/application errors (non-PG driver errors) without masking their message
          const sqlstate = extractPgSqlstate(err)
          if (sqlstate) {
            throw classifyPgDriverError(err, domain, '')
          }
          throw err
        }
      })
    } catch (err) {
      if (policy === 'retry' && attempt < maxRetries && isPgRetryableLockError(err, retrySqlstates)) {
        const adapterErr =
          err instanceof PgD1AdapterError ? err : classifyPgDriverError(err, domain, '')
        await options.onRetry?.(attempt + 1, adapterErr)
        await sleep(retryDelayMs)
        continue
      }
      throw err
    }
  }
}

/**
 * Execute `fn` in an independent PG transaction that NEVER shares or aborts an outer
 * transaction (Card #957 Condition 4: e.g. `paper_order_sizing_v1` INSERT).
 *
 * - **D1 mode**: runs `fn()` directly with ZERO extra queries.
 * - **PG mode (no outer tx)**: opens a normal standalone PG transaction on the invocation connection.
 * - **PG mode (nested inside an outer tx)**: opens a short-lived independent PG connection
 *   and transaction (always closed in `finally`) so any failure/rollback inside `fn` CANNOT
 *   trigger `25P02` (`in_failed_sql_transaction`) on the outer order transaction.
 */
export async function withIndependentDomainTransaction<T>(
  envOrDb: Partial<Bindings> | D1Database | null | undefined,
  domain: DataDomain,
  fn: (dbOverride?: D1Database) => Promise<T>,
  options: Omit<WithDomainTransactionOptions, 'onLockTimeout' | 'maxRetries'> = {},
): Promise<T> {
  const target = resolvePgTransactionTarget(envOrDb, domain)
  if (!target) {
    return await fn(envOrDb instanceof PgD1Adapter ? undefined : (typeof (envOrDb as Partial<D1Database>)?.prepare === 'function' ? (envOrDb as D1Database) : undefined))
  }

  const existingTx = getActivePgTransactionForConnection(target.connection)
  if (!existingTx) {
    return await withDomainTransaction(envOrDb, domain, [], () => fn(target.adapter), {
      ...options,
      onLockTimeout: 'fail_fast',
      maxRetries: 0,
    })
  }

  return await runWithIndependentPgRoutingConnection(target.connection, async (independentConn) => {
    const independentAdapter = target.adapter?.cloneWithConnection(independentConn)
    const txTarget = independentAdapter ?? envOrDb
    return await withDomainTransaction(txTarget, domain, [], () => fn(independentAdapter), {
      ...options,
      onLockTimeout: 'fail_fast',
      maxRetries: 0,
    })
  })
}
