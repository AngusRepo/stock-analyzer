import type { Bindings } from '../types'
import { paperAccountId, paperExecutionNow } from './paperExecutionScope'
import { paperDomainDatabase } from './paperDomainDatabase'
import { getSettlementDate } from './dateUtils'
import { executeContinuousPaperBatch } from './paperContinuousExecution'
import {
  DEFAULT_SELL_LOCK_MAX_RETRIES,
  isPgDomainTransaction,
  paperAccountHeadLock,
  withDomainTransaction,
  type WithDomainTransactionOptions,
} from './pgDomainTransaction'

export const SELL_RETRY_QUOTE_MAX_AGE_MS = 5_000
/** The refresh runs while the account lock is held; the broker chain alone can take 33s, past the 13:25 close. */
export const SELL_RETRY_QUOTE_REFRESH_TIMEOUT_MS = 2_000
export const PAPER_SELL_LIMIT_DOWN_NO_BID_ERROR = 'tw_equity_limit_down_unfilled'

/** Non-retryable abort raised by `refreshSellOnRetry` (e.g. confirmed limit-down with no bid). */
export class PaperSellAbortError extends Error {
  readonly code: string
  constructor(code: string, message?: string) {
    super(message ?? code)
    this.name = 'PaperSellAbortError'
    this.code = code
  }
}

export interface PaperSellRefreshedPayload {
  readonly statements: D1PreparedStatement[]
  readonly proceeds: number
  /** Called only when these statements are the ones being sold (never for a refresh that timed out). */
  readonly apply?: () => void
}

export interface PaperSellQuoteRefreshEvent {
  readonly refreshed: boolean
  readonly quoteAgeMs: number
  readonly fallbackReason?: string
}

export interface PaperSellBatchOptions {
  /** Shares the sell was computed from; re-checked under the PG account lock (D1 mode: unused). */
  readonly expectedShares?: number
  readonly maxRetries?: number
  readonly retryDelayMs?: number
  readonly lockTimeoutMs?: number
  readonly onRetry?: WithDomainTransactionOptions['onRetry']
  readonly sleep?: WithDomainTransactionOptions['sleep']
  /** Timestamp (ms from `paperExecutionNow()`) when the held quote was fetched. */
  readonly quoteFetchedAtMs?: number
  /** True when the caller is already on a retry pass (e.g., two-pass Pass 2). */
  readonly isRetryPass?: boolean
  /** Max quote age (ms) on retry before re-fetching quote once (default 5_000ms, SPEC §4.1 #2). */
  readonly quoteMaxAgeMs?: number
  /**
   * SPEC §4.1 #2 + SA §6: Invoked after acquiring the PG lock and re-reading holdings when retrying
   * with a quote older than `quoteMaxAgeMs` (5s). Returns rebuilt `{ statements, proceeds }`; `null`,
   * a generic throw or 2s without an answer keep the last usable quote and still sell. Raising
   * `PaperSellAbortError` (e.g. confirmed limit-down with no bid) aborts the sell without fallback.
   */
  readonly refreshSellOnRetry?: () => Promise<PaperSellRefreshedPayload | null>
  /** Optional observer for quote refresh outcome (telemetry/tests). */
  readonly onQuoteRefresh?: (event: PaperSellQuoteRefreshEvent) => void
}

export const PAPER_POSITION_CHANGED_ERROR = 'paper_position_changed_while_waiting_lock'

/**
 * PG only (D1 runs no extra query): the quantity was computed before waiting up to 3 x 5s for the
 * account lock, so re-read the holding under the lock. Another writer may have sold it meanwhile;
 * writing anyway would sell and credit the same shares twice.
 */
export async function assertPgPositionUnchanged(env: Bindings, symbol: string, expectedShares?: number): Promise<void> {
  if (expectedShares == null || !isPgDomainTransaction(env, 'paper')) return
  const row = await paperDomainDatabase(env).prepare('SELECT shares FROM paper_positions WHERE account_id=? AND symbol=?')
    .bind(paperAccountId(), symbol).first<{ shares: number }>()
  if (Number(row?.shares ?? 0) !== Number(expectedShares)) throw new Error(PAPER_POSITION_CHANGED_ERROR)
}

async function withinRefreshTimeout<T>(work: Promise<T>): Promise<T> {
  let timer: ReturnType<typeof setTimeout> | undefined
  const timeout = new Promise<never>((_, reject) => {
    timer = setTimeout(() => reject(new Error('sell_quote_refresh_timeout')), SELL_RETRY_QUOTE_REFRESH_TIMEOUT_MS)
  })
  try {
    return await Promise.race([work, timeout])
  } finally {
    clearTimeout(timer)
  }
}

/** The native position mutation, order and T+2 receivable are one atomic transaction.
 * The supplied statements must end in the corresponding paper_orders INSERT.
 * Card #957 Conditions 1 & 2 + SPEC §4.1 #2: in PG mode acquires `paper.l4_portfolio_head_v1 FOR UPDATE`
 * with `SET LOCAL lock_timeout` (default 5s; Pass 1 uses 2s with 0 retries, Pass 2 retries per-symbol
 * on `55P03`/`40P01` >= 2 times) with full rollback between attempts. On retry, FIRST re-reads
 * holdings under the lock; if the held quote is older than 5s, re-fetches the quote once and falls
 * back to the original quote on any failure (never skips selling). In D1 mode runs directly with zero extra queries.
 */
export async function executePaperSellBatch(env: Bindings, statements: D1PreparedStatement[],
  symbol: string, proceeds: number, notAfterMs?:number, options?: PaperSellBatchOptions): Promise<number> {
  if (!symbol || !Number.isFinite(proceeds) || proceeds<0 || statements.length<2)
    throw new Error('paper_sell_transaction_invalid')
  const accountId=paperAccountId()
  const day=new Date(paperExecutionNow()+8*3600_000).toISOString().slice(0,10)
  const settlementDate=await getSettlementDate(day,env.KV)
  if(notAfterMs!=null && (!Number.isFinite(notAfterMs) || paperExecutionNow()>=notAfterMs))
    throw new Error('paper_sell_submission_window_expired')
  // A lock timeout happens before the transaction body runs, so the body cannot count its own retries.
  let isRetry = Boolean(options?.isRetryPass)
  let activeStatements = statements
  let activeProceeds = proceeds
  let quoteFetchedAtMs = options?.quoteFetchedAtMs
  return withDomainTransaction(
    env,
    'paper',
    [paperAccountHeadLock(accountId)],
    async () => {
      const db=paperDomainDatabase(env)
      // Step 1 (SPEC §4.1 #2): ALWAYS re-read holdings FIRST under the lock before any quote refresh.
      await assertPgPositionUnchanged(env,symbol,options?.expectedShares)
      // Step 2 (SPEC §4.1 #2): On retry, if held quote is older than 5s, re-fetch once;
      // on ANY refresh error/empty result, fall back to the last usable quote and still sell.
      if (isRetry && options?.refreshSellOnRetry) {
        const maxAgeMs = Math.max(0, Number(options.quoteMaxAgeMs ?? SELL_RETRY_QUOTE_MAX_AGE_MS))
        const quoteAgeMs = quoteFetchedAtMs != null
          ? Math.max(0, paperExecutionNow() - quoteFetchedAtMs)
          : Infinity
        if (quoteAgeMs > maxAgeMs) {
          try {
            const refreshed = await withinRefreshTimeout(options.refreshSellOnRetry())
            if (
              refreshed &&
              Array.isArray(refreshed.statements) &&
              refreshed.statements.length >= 2 &&
              Number.isFinite(refreshed.proceeds) &&
              refreshed.proceeds >= 0
            ) {
              activeStatements = refreshed.statements
              activeProceeds = refreshed.proceeds
              quoteFetchedAtMs = paperExecutionNow()
              refreshed.apply?.()
              options.onQuoteRefresh?.({ refreshed: true, quoteAgeMs })
            } else {
              console.warn(`[PaperSell/W3] quote refresh returned empty/unfillable for ${symbol} (age=${quoteAgeMs}ms); falling back to original quote`)
              options.onQuoteRefresh?.({ refreshed: false, quoteAgeMs, fallbackReason: 'empty_or_unfillable' })
            }
          } catch (refreshErr) {
            if (refreshErr instanceof PaperSellAbortError) {
              options.onQuoteRefresh?.({ refreshed: false, quoteAgeMs, fallbackReason: refreshErr.code })
              throw refreshErr
            }
            const reason = refreshErr instanceof Error ? refreshErr.message : String(refreshErr)
            console.warn(`[PaperSell/W3] quote refresh failed for ${symbol} (age=${quoteAgeMs}ms); falling back to original quote: ${reason}`)
            options.onQuoteRefresh?.({ refreshed: false, quoteAgeMs, fallbackReason: reason })
          }
        }
      }
      const result=await executeContinuousPaperBatch(env,[...activeStatements,db.prepare(`INSERT INTO paper_settlements
    (account_id,order_id,symbol,side,amount,trade_date,settlement_date)
    VALUES (?,(SELECT id FROM paper_orders WHERE id=last_insert_rowid()
      AND account_id=? AND symbol=? AND side='sell' AND total_cost=?),?,'sell',?,?,?)`)
        .bind(accountId,accountId,symbol,activeProceeds,symbol,activeProceeds,day,settlementDate)],notAfterMs)
      if (result.length!==activeStatements.length+1 || result.some(row=>row.success!==true)
        || Number(result[result.length-1].meta?.changes)!==1) throw new Error('paper_sell_transaction_incomplete')
      const row=await db.prepare(`SELECT order_id FROM paper_settlements
    WHERE account_id=? AND symbol=? AND side='sell' ORDER BY id DESC LIMIT 1`)
        .bind(accountId,symbol).first<{order_id:number}>()
      if (!Number.isSafeInteger(row?.order_id)) throw new Error('paper_sell_settlement_readback_missing')
      return row!.order_id
    },
    {
      onLockTimeout: 'retry',
      maxRetries: options?.maxRetries ?? DEFAULT_SELL_LOCK_MAX_RETRIES,
      retryDelayMs: options?.retryDelayMs,
      lockTimeoutMs: options?.lockTimeoutMs,
      onRetry: async (attempt, error) => {
        isRetry = true
        await options?.onRetry?.(attempt, error)
      },
      sleep: options?.sleep,
    },
  )
}

// Card #957 (P4 paper Phase 1 Batch 957-ng): PG-native SQL constants & concurrency lock contract
// (additive only; D1 runtime untouched).
// Concurrency Lock Contract (SPEC「同時寫入的規則」#2–#4 + Batch Rule #5):
// Shared Paper account writers across batches: `l4PortfolioPlan.ts`, `paperDailyPlan.ts`,
// `l4Replan.ts`, `premarketInfraHaltRebuild.ts`, `p5Recovery.ts`, `paperOrderIntent.ts`,
// `paperEntryTasks.ts`, `paperExitTasks.ts`, `paperSellTransaction.ts`, `paperSettlementTasks.ts`,
// `paperCorporateActions.ts`, `paperWorkerTasks.ts`, `paperSwingRuntime.ts`, `pendingBuyStore.ts`,
// `routes/paper.ts`.
// Every PG sell transaction MUST execute `PAPER_SELL_TX_LOCK_TIMEOUT_PG_SQL` and
// `PAPER_SELL_TX_HEAD_FOR_UPDATE_PG_SQL` as standalone first statements (fail closed if 0 rows),
// re-read holdings inside the locked transaction, run the sell order INSERT (`paper.paper_orders`),
// and then execute `PAPER_SELL_TX_INSERT_SETTLEMENT_PG_SQL` within the same PG transaction.
// A lock wait must never drop a sell: on SQLSTATE 55P03 (5s lock timeout) or 40P01, nothing was written;
// ROLLBACK and retry from the first statement (see the retry rule in `paperExitTasks.ts`).
export const PAPER_SELL_TX_LOCK_TIMEOUT_PG_SQL = "SET LOCAL lock_timeout = '5s'"

export const PAPER_SELL_TX_HEAD_FOR_UPDATE_PG_SQL =
  'SELECT plan_id FROM paper.l4_portfolio_head_v1 WHERE account_id = $1 FOR UPDATE'

/** Same text as `paperEntryTasks.ts`: one D1 sentence keeps one PG sentence. */
export const PAPER_SELL_TX_READ_SHARES_PG_SQL =
  'SELECT shares FROM paper.paper_positions WHERE account_id = $1 AND symbol = $2'

export const PAPER_SELL_TX_INSERT_SETTLEMENT_PG_SQL = `INSERT INTO paper.paper_settlements
  (account_id, order_id, symbol, side, amount, trade_date, settlement_date)
  VALUES (
    $1,
    (SELECT id FROM paper.paper_orders
      WHERE id = currval(pg_get_serial_sequence('paper.paper_orders', 'id'))
        AND account_id = $2 AND symbol = $3 AND side = 'sell' AND total_cost = $4),
    $5, 'sell', $6, $7, $8
  )`

export const PAPER_SELL_TX_READ_LAST_ORDER_ID_PG_SQL =
  "SELECT order_id FROM paper.paper_settlements WHERE account_id = $1 AND symbol = $2 AND side = 'sell' " +
  'ORDER BY id DESC LIMIT 1'
