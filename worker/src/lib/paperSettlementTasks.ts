import type { Bindings } from '../types'
import { twToday } from './dateUtils'
import { paperDomainDatabase } from './paperDomainDatabase'
import { scopedPaperAccountId } from './paperExecutionScope'
import { processCorporateActionsFromSource } from './paperCorporateActions'
import {
  PAPER_ACCOUNT_HEAD_FOR_UPDATE_PG_SQL,
  paperAccountHeadLock,
  rowLock,
  withDomainTransaction,
} from './pgDomainTransaction'

/** Cash and settlement flags share one D1 transaction, including on retries. */
export async function settlePaperT2(env: Bindings): Promise<void> {
  const db = paperDomainDatabase(env)
  const today = twToday()
  const accountId = scopedPaperAccountId()
  const locks = accountId != null
    ? [paperAccountHeadLock(accountId)]
    : [rowLock(
        'paper',
        'paper:l4_portfolio_head_v1:*',
        'SELECT account_id FROM paper.l4_portfolio_head_v1 ORDER BY account_id ASC FOR UPDATE',
        [],
        { requireRow: true, lockTag: PAPER_ACCOUNT_HEAD_FOR_UPDATE_PG_SQL },
      )]
  await withDomainTransaction(
    env,
    'paper',
    locks,
    async () => {
      const rows = await db.batch([
        db.prepare(`UPDATE paper_accounts SET cash=cash+(
      SELECT SUM(CASE WHEN side='buy' THEN -amount ELSE amount END)
      FROM paper_settlements s WHERE s.account_id=paper_accounts.id
        AND s.settled=0 AND s.settlement_date<=?
    ), updated_at=datetime('now')
    WHERE (? IS NULL OR id=?) AND EXISTS (
      SELECT 1 FROM paper_settlements s WHERE s.account_id=paper_accounts.id
        AND s.settled=0 AND s.settlement_date<=?
    )`).bind(today, accountId, accountId, today),
        db.prepare(`UPDATE paper_settlements SET settled=1,settled_at=datetime('now')
      WHERE settled=0 AND settlement_date<=? AND (? IS NULL OR account_id=?)
        AND EXISTS (SELECT 1 FROM paper_accounts a WHERE a.id=paper_settlements.account_id)
    `).bind(today, accountId, accountId),
      ])
      if (rows.length !== 2 || rows.some(row => row.success !== true)) {
        throw new Error('paper_settlement_transaction_incomplete')
      }
    },
    { onLockTimeout: 'fail_fast' },
  )
  await processCorporateActionsFromSource(env, today)
}

// Card #957 (P4 paper Phase 1 Batch 957-ng): PG-native SQL constants & concurrency lock contract
// (additive only; D1 runtime untouched).
// Concurrency Lock Contract (SPEC「同時寫入的規則」#2–#4 + Batch Rule #5):
// Shared Paper account writers across batches: `l4PortfolioPlan.ts`, `paperDailyPlan.ts`,
// `l4Replan.ts`, `premarketInfraHaltRebuild.ts`, `p5Recovery.ts`, `paperOrderIntent.ts`,
// `paperEntryTasks.ts`, `paperExitTasks.ts`, `paperSellTransaction.ts`, `paperSettlementTasks.ts`,
// `paperCorporateActions.ts`, `paperWorkerTasks.ts`, `paperSwingRuntime.ts`, `pendingBuyStore.ts`,
// `routes/paper.ts`.
// Every PG T+2 settlement transaction MUST execute `PAPER_SETTLEMENT_LOCK_TIMEOUT_PG_SQL` and
// `PAPER_SETTLEMENT_HEAD_FOR_UPDATE_PG_SQL` (or `PAPER_SETTLEMENT_ALL_HEADS_FOR_UPDATE_PG_SQL` in
// ascending `account_id` order when `accountId` is NULL) as standalone first statements before
// updating `paper.paper_accounts` and `paper.paper_settlements`; fail closed if 0 head rows exist.
export const PAPER_SETTLEMENT_LOCK_TIMEOUT_PG_SQL = "SET LOCAL lock_timeout = '5s'"

export const PAPER_SETTLEMENT_HEAD_FOR_UPDATE_PG_SQL =
  'SELECT plan_id FROM paper.l4_portfolio_head_v1 WHERE account_id = $1 FOR UPDATE'

export const PAPER_SETTLEMENT_ALL_HEADS_FOR_UPDATE_PG_SQL =
  'SELECT account_id, plan_id FROM paper.l4_portfolio_head_v1 ORDER BY account_id ASC FOR UPDATE'

export const PAPER_SETTLEMENT_APPLY_CASH_PG_SQL = `UPDATE paper.paper_accounts
  SET cash = cash + (
    SELECT SUM(CASE WHEN side = 'buy' THEN -amount ELSE amount END)
    FROM paper.paper_settlements s
    WHERE s.account_id = paper_accounts.id AND s.settled = 0 AND s.settlement_date <= $1
  ),
  updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
  WHERE ($2::bigint IS NULL OR id = $3::bigint)
    AND EXISTS (
      SELECT 1 FROM paper.paper_settlements s
      WHERE s.account_id = paper_accounts.id AND s.settled = 0 AND s.settlement_date <= $4
    )`

export const PAPER_SETTLEMENT_MARK_SETTLED_PG_SQL = `UPDATE paper.paper_settlements
  SET settled = 1,
      settled_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
  WHERE settled = 0
    AND settlement_date <= $1
    AND ($2::bigint IS NULL OR account_id = $3::bigint)
    AND EXISTS (SELECT 1 FROM paper.paper_accounts a WHERE a.id = paper_settlements.account_id)`
