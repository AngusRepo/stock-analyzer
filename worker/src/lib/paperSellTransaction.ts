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

export interface PaperSellRefreshedPayload {
  readonly statements: D1PreparedStatement[]
  readonly proceeds: number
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
   * SPEC §4.1 #2: Invoked ONCE after acquiring the PG lock and re-reading holdings when retrying
   * with a quote older than `quoteMaxAgeMs` (5s). Returns rebuilt `{ statements, proceeds }`, or
   * `null`/throws to fall back to the original quote and still sell (NEVER skips selling!).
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
  let txAttempt = 0
  return withDomainTransaction(
    env,
    'paper',
    [paperAccountHeadLock(accountId)],
    async () => {
      const attemptIdx = txAttempt++
      const db=paperDomainDatabase(env)
      // Step 1 (SPEC §4.1 #2): ALWAYS re-read holdings FIRST under the lock before any quote refresh.
      await assertPgPositionUnchanged(env,symbol,options?.expectedShares)
      let activeStatements = statements
      let activeProceeds = proceeds
      // Step 2 (SPEC §4.1 #2): On retry, if held quote is older than 5s, re-fetch once;
      // on ANY refresh error/empty result, fall back to original quote and still sell.
      const isRetry = Boolean(options?.isRetryPass) || attemptIdx > 0
      if (isRetry && options?.refreshSellOnRetry) {
        const maxAgeMs = Math.max(0, Number(options.quoteMaxAgeMs ?? SELL_RETRY_QUOTE_MAX_AGE_MS))
        const quoteAgeMs = options.quoteFetchedAtMs != null
          ? Math.max(0, paperExecutionNow() - options.quoteFetchedAtMs)
          : Infinity
        if (quoteAgeMs > maxAgeMs) {
          try {
            const refreshed = await options.refreshSellOnRetry()
            if (
              refreshed &&
              Array.isArray(refreshed.statements) &&
              refreshed.statements.length >= 2 &&
              Number.isFinite(refreshed.proceeds) &&
              refreshed.proceeds >= 0
            ) {
              activeStatements = refreshed.statements
              activeProceeds = refreshed.proceeds
              options.onQuoteRefresh?.({ refreshed: true, quoteAgeMs })
            } else {
              console.warn(`[PaperSell/W3] quote refresh returned empty/unfillable for ${symbol} (age=${quoteAgeMs}ms); falling back to original quote`)
              options.onQuoteRefresh?.({ refreshed: false, quoteAgeMs, fallbackReason: 'empty_or_unfillable' })
            }
          } catch (refreshErr) {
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
      onRetry: options?.onRetry,
      sleep: options?.sleep,
    },
  )
}
