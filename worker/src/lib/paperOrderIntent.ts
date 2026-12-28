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
