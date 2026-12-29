import { paperAccountId, paperExecutionNow } from './paperExecutionScope'
import { paperDomainDatabase } from './paperDomainDatabase'
import type { Bindings } from '../types'
import { parseSellOrderNote as parsePaperOrderNote } from './paperOrderAccounting'

/** An original Paper entry, not a new portfolio target or a broker order. */
export interface L4EntryAuthorization {
  schema: 'l4-entry-authorization-v1'; id:string; planId:string; review:string;
  tradeDate:string; symbol:string; requestedShares:number; maxPrice:number;
  grossBudget:number; expiresAtMs:number;
}
export interface L4EntryContinuation {
  authorization:L4EntryAuthorization; filledShares:number; grossSpent:number; remainingShares:number;
  /** L4-FILL-WINDOW-EXTEND: when the continuation after the first fill stops; fixed at the first fill. */
  continuationUntilMs:number;
}
/** Order-note field beside entry_authorization; the authorization itself never changes. */
export const L4_ENTRY_CONTINUATION_UNTIL_NOTE='entry_continuation_until_ms'
/**
 * The first fill fixes its continuation deadline from the configured deadline: never earlier than the
 * original authorization's expiry and never later than the 13:21 entry limit. Later KV changes do not move it.
 */
export function l4ContinuationUntilMs(a:L4EntryAuthorization,configuredDeadlineMs:number|null):number {
  if(configuredDeadlineMs==null || !Number.isFinite(configuredDeadlineMs)) throw new Error('l4_entry_continuation_deadline_invalid')
  return validateContinuationUntil(a,Math.max(a.expiresAtMs,configuredDeadlineMs))
}
function validateContinuationUntil(a:L4EntryAuthorization,until:unknown):number {
  if(typeof until!=='number' || !Number.isFinite(until) || until<a.expiresAtMs
    || until>Date.parse(`${a.tradeDate}T13:21:00+08:00`)) throw new Error('l4_entry_continuation_deadline_invalid')
  return until
}
export function validateEntryAuthorization(a:L4EntryAuthorization) {
  if(a?.schema!=='l4-entry-authorization-v1' || !/^[a-f0-9]{64}$/.test(a.planId)
    || !/^[a-f0-9]{64}$/.test(a.review) || !/^\d{4}-\d{2}-\d{2}$/.test(a.tradeDate)
    || !a.symbol || a.id!==`${a.planId}:${a.review}:${a.tradeDate}:${a.symbol}`
    || !Number.isSafeInteger(a.requestedShares) || a.requestedShares<1
    || !Number.isFinite(a.maxPrice) || a.maxPrice<=0 || !Number.isFinite(a.grossBudget) || a.grossBudget<=0
    || !Number.isFinite(a.expiresAtMs)
    || a.expiresAtMs>Date.parse(`${a.tradeDate}T13:21:00+08:00`)
    || a.expiresAtMs<=Date.parse(`${a.tradeDate}T09:00:00+08:00`)) throw new Error('l4_entry_authorization_invalid')
  return a
}
export async function readL4EntryContinuation(env:Bindings,tradeDate:string,symbol:string,planId:string,review:string):Promise<L4EntryContinuation|null> {
  const {results:rows}=await paperDomainDatabase(env).prepare(`SELECT id,side,shares,price,note FROM paper_orders
    WHERE account_id=? AND symbol=? AND created_at>=? AND created_at<? ORDER BY id`)
    .bind(paperAccountId(),symbol,`${tradeDate} 00:00:00`,`${tradeDate} 23:59:59`).all<{id:number;side:string;shares:number;price:number;note:string}>()
  // created_at is UTC; trade window begins at 01:00 UTC, so the same date applies.
  let original:L4EntryAuthorization|null=null,continuationUntilMs=0,filledShares=0,grossSpent=0
  for(const row of rows) {
    if(row.side==='sell' && original) return null // Never refill an exited position.
    if(row.side!=='buy') continue
    const note=parsePaperOrderNote(row.note),a=note.entry_authorization as L4EntryAuthorization|undefined
    if(!a || a.planId!==planId || a.review!==review || a.tradeDate!==tradeDate) continue
    validateEntryAuthorization(a)
    if(a.symbol!==symbol || note.paper_child_terminal!==true || note.l4_plan_id!==planId)
      throw new Error('l4_entry_child_not_terminal')
    if(original && JSON.stringify(a)!==JSON.stringify(original)) throw new Error('l4_entry_authorization_changed')
    // An order written before the deadline field existed keeps the original expiry.
    const until=validateContinuationUntil(a,(note as Record<string,unknown>)[L4_ENTRY_CONTINUATION_UNTIL_NOTE] ?? a.expiresAtMs)
    if(original && until!==continuationUntilMs) throw new Error('l4_entry_continuation_deadline_changed')
    original=a;continuationUntilMs=until;filledShares+=Number(row.shares);grossSpent+=Number(row.shares)*Number(row.price)
  }
  if(!original || paperExecutionNow()>=continuationUntilMs) return null
  if(!Number.isSafeInteger(filledShares) || filledShares<0 || filledShares>original.requestedShares
    || !Number.isFinite(grossSpent) || grossSpent>original.grossBudget+1e-6) throw new Error('l4_entry_ledger_exceeds_authorization')
  return {authorization:original,filledShares,grossSpent,remainingShares:original.requestedShares-filledShares,continuationUntilMs}
}

/** Event status of the durable capped-completion evidence the rotation gate reads. */
export const L4_ENTRY_CAPPED_COMPLETION_STATUS='l4_entry_completed'
/**
 * L4-FILL-LOT-REMAINDER: an original entry that stopped short of its target because budget or caps could
 * not buy one more share is complete. This row, written before the pending buy turns terminal, names the
 * original authorization; false when the insert fails, so the entry stays open and retries.
 */
export async function recordL4EntryCappedCompletion(env:Bindings,tradeDate:string,symbol:string,detail:string):Promise<boolean> {
  try {
    await paperDomainDatabase(env).prepare(`INSERT INTO paper_execution_events
      (account_id,trade_date,symbol,side,event_type,status,reason,detail_json,source,created_at)
      VALUES(?,?,?,'buy','pending_buy',?,'l4_target_capped',?,'l4_entry_completion',datetime('now'))`)
      .bind(paperAccountId(),tradeDate,symbol,L4_ENTRY_CAPPED_COMPLETION_STATUS,JSON.stringify({detail})).run()
    return true
  } catch (error) {
    console.warn(`[L4Entry] capped completion evidence not written for ${symbol}: ${error instanceof Error ? error.message : String(error)}`)
    return false
  }
}
/** The (trade_date, event_type, status) index reads only that day's completion rows. */
// Evidence counts only for the position it completed: the same authorization and the same filled shares.
export async function readL4EntryCappedCompletion(env:Bindings,tradeDate:string,symbol:string,authorizationId:string,filledShares:number):Promise<boolean> {
  const {results:rows}=await paperDomainDatabase(env).prepare(`SELECT detail_json FROM paper_execution_events INDEXED BY idx_paper_execution_events_date
    WHERE account_id=? AND event_type='pending_buy' AND trade_date=? AND symbol=? AND status=? AND reason='l4_target_capped'
    ORDER BY id DESC LIMIT 20`).bind(paperAccountId(),tradeDate,symbol,L4_ENTRY_CAPPED_COMPLETION_STATUS).all<{detail_json:string|null}>()
  return rows.some(row=>{
    let detail:unknown
    try { detail=JSON.parse(String(row.detail_json ?? 'null'))?.detail } catch { return false }
    if(typeof detail!=='string') return false
    const parts=detail.split(';')
    return parts.includes(`authorization=${authorizationId}`) && parts.includes(`filled=${filledShares}`)
  })
}

// Card #957 (P4 paper Phase 1 Batch 957-ng): PG-native SQL constants (additive only; D1 runtime untouched).
export const L4_ENTRY_CONTINUATION_ORDERS_PG_SQL =
  'SELECT id, side, shares, price, note FROM paper.paper_orders ' +
  'WHERE account_id = $1 AND symbol = $2 AND created_at >= $3 AND created_at < $4 ORDER BY id ASC'

export const L4_ENTRY_CAPPED_COMPLETION_INSERT_PG_SQL =
  'INSERT INTO paper.paper_execution_events ' +
  '(account_id, trade_date, symbol, side, event_type, status, reason, detail_json, source, created_at) ' +
  "VALUES ($1, $2, $3, 'buy', 'pending_buy', $4, 'l4_target_capped', $5, 'l4_entry_completion', " +
  "to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'))"

export const L4_ENTRY_CAPPED_COMPLETION_READ_PG_SQL =
  'SELECT detail_json FROM paper.paper_execution_events ' +
  "WHERE account_id = $1 AND event_type = 'pending_buy' AND trade_date = $2 AND symbol = $3 AND status = $4 " +
  "AND reason = 'l4_target_capped' ORDER BY id DESC LIMIT 20"
