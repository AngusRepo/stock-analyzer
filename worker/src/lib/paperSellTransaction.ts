import type { Bindings } from '../types'
import { paperAccountId, paperExecutionNow } from './paperExecutionScope'
import { paperDomainDatabase } from './paperDomainDatabase'
import { getSettlementDate } from './dateUtils'
import { executeContinuousPaperBatch } from './paperContinuousExecution'
import {
  getActiveKvOutageLeaseOwner,
  isKvOutageSnapshotActive,
  verifyPaperKvOutageLeaseStillOwned,
} from './paperKvOutageSnapshot'

/** The native position mutation, order and T+2 receivable are one D1 transaction.
 * The supplied statements must end in the corresponding paper_orders INSERT.
 */
export async function executePaperSellBatch(env: Bindings, statements: D1PreparedStatement[],
  symbol: string, proceeds: number, notAfterMs?:number): Promise<number> {
  if (!symbol || !Number.isFinite(proceeds) || proceeds<0 || statements.length<2)
    throw new Error('paper_sell_transaction_invalid')
  const db=paperDomainDatabase(env),accountId=paperAccountId()
  const day=new Date(paperExecutionNow()+8*3600_000).toISOString().slice(0,10)
  const settlementDate=await getSettlementDate(day,env.KV)
  if(notAfterMs!=null && (!Number.isFinite(notAfterMs) || paperExecutionNow()>=notAfterMs))
    throw new Error('paper_sell_submission_window_expired')
  // Card #965 (CR r1 #3): In KV outage snapshot mode, re-verify the 120s Cloud SQL outage lease
  // is STILL owned and unexpired right before committing the sell batch so a stalled worker A
  // waking up past expiry cannot double-sell after worker B took over.
  if (isKvOutageSnapshotActive(env)) {
    const leaseOwner = getActiveKvOutageLeaseOwner(env)
    const leaseCheck = await verifyPaperKvOutageLeaseStillOwned(day, leaseOwner)
    if (!leaseCheck.owned) {
      throw new Error(`kv_outage_lease_lost_before_sell:${leaseCheck.reason}`)
    }
  }
  const result=await executeContinuousPaperBatch(env,[...statements,db.prepare(`INSERT INTO paper_settlements
    (account_id,order_id,symbol,side,amount,trade_date,settlement_date)
    VALUES (?,(SELECT id FROM paper_orders WHERE id=last_insert_rowid()
      AND changes()=1 AND account_id=? AND symbol=? AND side='sell' AND total_cost=?),?,'sell',?,?,?)`)
    .bind(accountId,accountId,symbol,proceeds,symbol,proceeds,day,settlementDate)],notAfterMs)
  if (result.length!==statements.length+1 || result.some(row=>row.success!==true)
    || Number(result[0].meta?.changes)!==1
    || Number(result[result.length-1].meta?.changes)!==1) throw new Error('paper_sell_transaction_incomplete')
  const row=await db.prepare(`SELECT order_id FROM paper_settlements
    WHERE account_id=? AND symbol=? AND side='sell' ORDER BY id DESC LIMIT 1`)
    .bind(accountId,symbol).first<{order_id:number}>()
  if (!Number.isSafeInteger(row?.order_id)) throw new Error('paper_sell_settlement_readback_missing')
  return row!.order_id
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
// re-read holdings inside the locked transaction, run the position DELETE/UPDATE with
// `AND shares = $N` and verify `rowCount === 1` (if 0 rows, ROLLBACK immediately without executing
// `paper.paper_orders` or `paper.paper_settlements` INSERT — PG equivalent of SQLite `changes() = 1`),
// then run the sell order INSERT (`paper.paper_orders`, verify `rowCount === 1`),
// and finally execute `PAPER_SELL_TX_INSERT_SETTLEMENT_PG_SQL` within the same PG transaction.
// A lock wait must never drop a sell: on SQLSTATE 55P03 (5s lock timeout) or 40P01, nothing was written;
// ROLLBACK and retry from the first statement (see the retry rule in `paperExitTasks.ts`).
export const PAPER_SELL_TX_LOCK_TIMEOUT_PG_SQL = "SET LOCAL lock_timeout = '5s'"

export const PAPER_SELL_TX_HEAD_FOR_UPDATE_PG_SQL =
  'SELECT plan_id FROM paper.l4_portfolio_head_v1 WHERE account_id = $1 FOR UPDATE'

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
