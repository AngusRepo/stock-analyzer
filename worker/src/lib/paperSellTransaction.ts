import type { Bindings } from '../types'
import { paperAccountId, paperExecutionNow } from './paperExecutionScope'
import { paperDomainDatabase } from './paperDomainDatabase'
import { getSettlementDate } from './dateUtils'
import { executeContinuousPaperBatch } from './paperContinuousExecution'
import {
  DEFAULT_SELL_LOCK_MAX_RETRIES,
  paperAccountHeadLock,
  withDomainTransaction,
  type WithDomainTransactionOptions,
} from './pgDomainTransaction'

export interface PaperSellBatchOptions {
  readonly maxRetries?: number
  readonly retryDelayMs?: number
  readonly lockTimeoutMs?: number
  readonly onRetry?: WithDomainTransactionOptions['onRetry']
  readonly sleep?: WithDomainTransactionOptions['sleep']
}

/** The native position mutation, order and T+2 receivable are one atomic transaction.
 * The supplied statements must end in the corresponding paper_orders INSERT.
 * Card #957 Conditions 1 & 2: in PG mode acquires `paper.l4_portfolio_head_v1 FOR UPDATE`
 * with `SET LOCAL lock_timeout = '5s'` and retries per-symbol on `55P03`/`40P01` (>= 2 retries)
 * with full rollback between attempts. In D1 mode runs directly with zero extra queries.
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
  return withDomainTransaction(
    env,
    'paper',
    [paperAccountHeadLock(accountId)],
    async () => {
      const db=paperDomainDatabase(env)
      const result=await executeContinuousPaperBatch(env,[...statements,db.prepare(`INSERT INTO paper_settlements
    (account_id,order_id,symbol,side,amount,trade_date,settlement_date)
    VALUES (?,(SELECT id FROM paper_orders WHERE id=last_insert_rowid()
      AND account_id=? AND symbol=? AND side='sell' AND total_cost=?),?,'sell',?,?,?)`)
        .bind(accountId,accountId,symbol,proceeds,symbol,proceeds,day,settlementDate)],notAfterMs)
      if (result.length!==statements.length+1 || result.some(row=>row.success!==true)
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
