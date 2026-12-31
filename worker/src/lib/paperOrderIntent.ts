import { paperAccountId, paperExecutionDate } from './paperExecutionScope'
import type { Bindings } from '../types'
import { isMissingTableError } from './d1ErrorClassification'
import { paperDomainDatabase } from './paperDomainDatabase'
import { readL4EntryContinuation } from './l4EntryContinuation'
import { paperAccountHeadLock, withDomainTransaction } from './pgDomainTransaction'


export interface PaperOrderIntent {
  acquired: boolean
  intentKey: string
  fallback: boolean
  recovered?: boolean
  reason?: string
}

export interface PaperOrderIntentRow {
  status: string
  updated_at: string | null
}

export type PaperBuyIntentCompletionStatus = 'filled' | 'partial' | 'failed'

export function buildPaperBuyIntentKey(tradeDate: string, symbol: string): string {
  return `${paperAccountId()}:${tradeDate}:${symbol}:buy:auto_ml`
}

function parseD1Date(value: string | null | undefined): number | null {
  if (!value) return null
  const normalized = value.includes('T') ? value : `${value.replace(' ', 'T')}Z`
  const ts = new Date(normalized).getTime()
  return Number.isFinite(ts) ? ts : null
}

export function shouldRecoverPaperBuyIntent(
  row: PaperOrderIntentRow | null | undefined,
  now = paperExecutionDate(),
  staleMs = 15 * 60_000,
): boolean {
  if (!row) return false
  if (row.status === 'failed') return true
  if (row.status !== 'running') return false
  const updatedAt = parseD1Date(row.updated_at)
  if (updatedAt == null) return false
  return now.getTime() - updatedAt >= staleMs
}

export async function acquirePaperBuyIntent(
  env: Bindings,
  tradeDate: string,
  symbol: string,
  targetRevision?: {planId:string; currentShares:number; dailyReview?:string},
): Promise<PaperOrderIntent> {
  if (targetRevision && (!/^[a-f0-9]{64}$/.test(targetRevision.planId) || !Number.isSafeInteger(targetRevision.currentShares) || targetRevision.currentShares<0))
    throw new Error('l4_buy_intent_revision_invalid')
  if (env.PAPER_DAILY_PLAN_OWNER==='premarket_once_v1' && !targetRevision?.dailyReview)
    throw new Error('daily_plan_buy_review_required')
  if (targetRevision?.dailyReview && !/^[a-f0-9]{64}$/.test(targetRevision.dailyReview))
    throw new Error('daily_plan_buy_revision_invalid')
  const intentKey = buildPaperBuyIntentKey(tradeDate, symbol) + (targetRevision ? `:l4:${targetRevision.planId}:from:${targetRevision.currentShares}` : '')
  let continuationError: unknown = null
  try {
    return await withDomainTransaction(
      env,
      'paper',
      [paperAccountHeadLock(paperAccountId())],
      async () => {
        let continuing=false
        if(targetRevision?.dailyReview && targetRevision.currentShares>0) {
          const original=await readL4EntryContinuation(env,tradeDate,symbol,targetRevision.planId,targetRevision.dailyReview)
            .catch(error=>{ continuationError=error; throw error })
          if(!original || original.remainingShares<=0 || original.filledShares!==targetRevision.currentShares)
            return {acquired:false,intentKey:buildPaperBuyIntentKey(tradeDate,symbol),fallback:false,reason:'daily_plan_no_original_remainder'}
          continuing=true
        }
        let revisionGuard = targetRevision ? ` AND EXISTS(SELECT 1 FROM l4_portfolio_head_v1 WHERE account_id=? AND plan_id=?)
    AND COALESCE((SELECT shares FROM paper_positions WHERE account_id=? AND symbol=?),0)=?` : ''
        const revisionArgs = targetRevision ? [paperAccountId(),targetRevision.planId,paperAccountId(),symbol,targetRevision.currentShares] : []
        if (targetRevision?.dailyReview) {
          revisionGuard += ` AND EXISTS(SELECT 1 FROM paper_daily_plan_heads_v1 WHERE account_id=? AND trade_date=? AND checksum=? AND plan_id=?)
      AND NOT EXISTS(SELECT 1 FROM paper_order_intents WHERE account_id=? AND trade_date=? AND symbol=? AND side='buy' AND status IN (${continuing ? "'running'" : "'filled','partial'"}))`
          revisionArgs.push(paperAccountId(),tradeDate,targetRevision.dailyReview,targetRevision.planId,paperAccountId(),tradeDate,symbol)
        }
        const result = await paperDomainDatabase(env).prepare(
          `INSERT OR IGNORE INTO paper_order_intents
        (intent_key, account_id, trade_date, symbol, side, source, status, created_at, updated_at)
       SELECT ?, ?, ?, ?, 'buy', 'auto_ml', 'running', datetime('now'), datetime('now') WHERE 1=1${revisionGuard}`,
        ).bind(intentKey, paperAccountId(), tradeDate, symbol,...revisionArgs).run()
        if (Number(result.meta?.changes ?? 0) > 0) {
          return { acquired: true, intentKey, fallback: false }
        }

        const existing = await paperDomainDatabase(env).prepare(
          'SELECT status, updated_at FROM paper_order_intents WHERE intent_key=? LIMIT 1',
        ).bind(intentKey).first<PaperOrderIntentRow>()
        if (!shouldRecoverPaperBuyIntent(existing)) {
          return { acquired: false, intentKey, fallback: false, reason: existing?.status ?? 'duplicate' }
        }

        const recover = await paperDomainDatabase(env).prepare(
          `UPDATE paper_order_intents
          SET status='running', order_id=NULL, error_message=NULL, updated_at=datetime('now')
        WHERE intent_key=?
          AND (
            status='failed'
            OR (status='running' AND updated_at <= datetime('now', '-15 minutes'))
          )${revisionGuard}`,
        ).bind(intentKey,...revisionArgs).run()
        const recovered = Number(recover.meta?.changes ?? 0) > 0
        return { acquired: recovered, intentKey, fallback: false, recovered, reason: recovered ? 'recovered' : existing?.status ?? 'duplicate' }
      },
      { onLockTimeout: 'fail_fast' },
    )
  } catch (error) {
    // Only a missing intent table is a soft refusal; a failed continuation read always propagates.
    if (error === continuationError || !isMissingTableError(error)) throw error
    return { acquired: false, intentKey, fallback: false, reason: 'paper_order_intents_missing' }
  }
}

export async function completePaperBuyIntent(
  env: Bindings,
  intentKey: string,
  status: PaperBuyIntentCompletionStatus,
  orderId?: number | null,
  errorMessage?: string | null,
): Promise<void> {
  try {
    await withDomainTransaction(
      env,
      'paper',
      [paperAccountHeadLock(paperAccountId())],
      async () => {
        await paperDomainDatabase(env).prepare(
          `UPDATE paper_order_intents
          SET status=?, order_id=?, error_message=?, updated_at=datetime('now')
        WHERE intent_key=?`,
        ).bind(status, orderId ?? null, errorMessage ?? null, intentKey).run()
      },
      { onLockTimeout: 'fail_fast' },
    )
  } catch (error) {
    if (isMissingTableError(error)) throw new Error('paper_order_intents_missing')
    throw error
  }
}

/** Append after the native buy order in the SAME D1 batch as its position. */
export function l4BuySettlementStatements(env:Bindings, input:{symbol:string;totalCost:number;tradeDate:string;
  settlementDate:string;intentKey:string;status:'partial'|'filled'}):D1PreparedStatement[] {
  const {symbol,totalCost,tradeDate,settlementDate,intentKey,status}=input
  return [
    paperDomainDatabase(env).prepare(`INSERT INTO paper_settlements
      (account_id,order_id,symbol,side,amount,trade_date,settlement_date)
      SELECT ?,id,?,'buy',?,?,? FROM paper_orders
       WHERE account_id=? AND symbol=? AND side='buy' AND json_extract(note,'$.intent_key')=?
       ORDER BY id DESC LIMIT 1`).bind(paperAccountId(),symbol,totalCost,tradeDate,settlementDate,
         paperAccountId(),symbol,intentKey),
    paperDomainDatabase(env).prepare(`UPDATE paper_order_intents
       SET status=?,order_id=(SELECT id FROM paper_orders WHERE account_id=? AND symbol=?
         AND side='buy' AND json_extract(note,'$.intent_key')=? ORDER BY id DESC LIMIT 1),
         error_message=NULL,updated_at=datetime('now') WHERE intent_key=?`)
      .bind(status,paperAccountId(),symbol,intentKey,intentKey),
  ]
}

// Card #957 (P4 paper Phase 1 Batch 957-ng): PG-native SQL constants, builders & concurrency lock contract
// (additive only; D1 runtime untouched).
// Concurrency Lock Contract (SPEC「同時寫入的規則」#2–#4 + Batch Rule #5):
// Shared Paper account writers across batches: `l4PortfolioPlan.ts`, `paperDailyPlan.ts`,
// `l4Replan.ts`, `premarketInfraHaltRebuild.ts`, `p5Recovery.ts`, `paperOrderIntent.ts`,
// `paperEntryTasks.ts`, `paperExitTasks.ts`, `paperSellTransaction.ts`, `paperSettlementTasks.ts`,
// `paperCorporateActions.ts`, `paperWorkerTasks.ts`, `paperSwingRuntime.ts`, `pendingBuyStore.ts`,
// `routes/paper.ts`.
// Every PG buy-intent / L4-settlement transaction MUST execute `PAPER_ORDER_INTENT_LOCK_TIMEOUT_PG_SQL`
// and `PAPER_ORDER_INTENT_HEAD_FOR_UPDATE_PG_SQL` as standalone first statements (fail closed if 0 rows)
// before reading/writing `paper.paper_order_intents`, `paper.paper_orders`, `paper.paper_positions`,
// or `paper.paper_settlements`.
export const PAPER_ORDER_INTENT_LOCK_TIMEOUT_PG_SQL = "SET LOCAL lock_timeout = '5s'"

export const PAPER_ORDER_INTENT_HEAD_FOR_UPDATE_PG_SQL =
  'SELECT plan_id FROM paper.l4_portfolio_head_v1 WHERE account_id = $1 FOR UPDATE'

export type PaperOrderIntentRevisionMode = 'none' | 'l4_only' | 'l4_daily_new' | 'l4_daily_continuing'

function buildPaperOrderIntentRevisionGuardPg(mode: PaperOrderIntentRevisionMode, startIdx: number): string {
  if (mode === 'none') return ''
  let i = startIdx
  let guard =
    ` AND EXISTS (SELECT 1 FROM paper.l4_portfolio_head_v1 WHERE account_id = $${i} AND plan_id = $${i + 1})` +
    ` AND COALESCE((SELECT shares FROM paper.paper_positions WHERE account_id = $${i + 2} AND symbol = $${i + 3}), 0) = $${i + 4}`
  i += 5
  if (mode === 'l4_daily_new' || mode === 'l4_daily_continuing') {
    const statusList = mode === 'l4_daily_continuing' ? "'running'" : "'filled', 'partial'"
    guard +=
      ` AND EXISTS (SELECT 1 FROM paper.paper_daily_plan_heads_v1 WHERE account_id = $${i} AND trade_date = $${i + 1} AND checksum = $${i + 2} AND plan_id = $${i + 3})` +
      ` AND NOT EXISTS (SELECT 1 FROM paper.paper_order_intents WHERE account_id = $${i + 4} AND trade_date = $${i + 5} AND symbol = $${i + 6} AND side = 'buy' AND status IN (${statusList}))`
  }
  return guard
}

export function buildPaperOrderIntentAcquirePgSql(mode: PaperOrderIntentRevisionMode): string {
  const guard = buildPaperOrderIntentRevisionGuardPg(mode, 5)
  return `INSERT INTO paper.paper_order_intents
    (intent_key, account_id, trade_date, symbol, side, source, status, created_at, updated_at)
    SELECT $1, $2, $3, $4, 'buy', 'auto_ml', 'running',
      to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'),
      to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
    WHERE 1 = 1${guard}
    ON CONFLICT (intent_key) DO NOTHING`
}

export const PAPER_ORDER_INTENT_READ_STATUS_PG_SQL =
  'SELECT status, updated_at FROM paper.paper_order_intents WHERE intent_key = $1 ORDER BY intent_key ASC LIMIT 1'

export function buildPaperOrderIntentRecoverPgSql(mode: PaperOrderIntentRevisionMode): string {
  const guard = buildPaperOrderIntentRevisionGuardPg(mode, 2)
  return `UPDATE paper.paper_order_intents
    SET status = 'running', order_id = NULL, error_message = NULL,
        updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
    WHERE intent_key = $1
      AND (
        status = 'failed'
        OR (status = 'running' AND updated_at <= to_char((statement_timestamp() AT TIME ZONE 'UTC') - INTERVAL '15 minutes', 'YYYY-MM-DD HH24:MI:SS'))
      )${guard}`
}

export const PAPER_ORDER_INTENT_COMPLETE_PG_SQL = `UPDATE paper.paper_order_intents
  SET status = $1, order_id = $2, error_message = $3,
      updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
  WHERE intent_key = $4`

export const PAPER_ORDER_INTENT_L4_BUY_SETTLEMENT_PG_SQL = `INSERT INTO paper.paper_settlements
  (account_id, order_id, symbol, side, amount, trade_date, settlement_date)
  SELECT $1, id, $2, 'buy', $3, $4, $5
  FROM paper.paper_orders
  WHERE account_id = $6 AND symbol = $7 AND side = 'buy'
    AND sv_compat.json_extract(note, '$.intent_key') = $8
  ORDER BY id DESC
  LIMIT 1`

export const PAPER_ORDER_INTENT_L4_COMPLETE_PG_SQL = `UPDATE paper.paper_order_intents
  SET status = $1,
      order_id = (
        SELECT id FROM paper.paper_orders
        WHERE account_id = $2 AND symbol = $3 AND side = 'buy'
          AND sv_compat.json_extract(note, '$.intent_key') = $4
        ORDER BY id DESC
        LIMIT 1
      ),
      error_message = NULL,
      updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
  WHERE intent_key = $5`
