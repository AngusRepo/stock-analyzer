import { SECOND_BREAKOUT_POLICY, SECOND_WAITING_DEADLINE_POLICY, recoveryDeadline, type SecondBreakoutEvidence } from './paperSecondBreakout'
import type { SwingEntryDecision } from './paperSwingPolicy'
export async function readSecondBreakout(db:D1Database,account:number,date:string,symbol:string):Promise<SecondBreakoutEvidence|null> {
  const row=await db.prepare('SELECT evidence_json FROM paper_second_breakout_state_v2 WHERE account_id=? AND trade_date=? AND symbol=? AND policy=?')
    .bind(account,date,symbol,SECOND_BREAKOUT_POLICY).first<{evidence_json:string}>()
  if(!row)return null
  const value=JSON.parse(row.evidence_json) as SecondBreakoutEvidence
  if(value.policy!==SECOND_BREAKOUT_POLICY || !['unknown','weak_waiting','passed'].includes(value.status)
    || !Number.isFinite(value.firstSignalMs) || !Number.isFinite(value.evaluatedMs)) throw new Error('swing_second_breakout_state_invalid')
  return value
}
export async function latchSecondBreakout(db:D1Database,account:number,date:string,symbol:string,value:SecondBreakoutEvidence):Promise<SecondBreakoutEvidence> {
  if(!value.firstSignalMs)return value
  const statements=[db.prepare(`INSERT INTO paper_second_breakout_state_v2(account_id,trade_date,symbol,policy,first_signal_ms,evaluated_ms,status,evidence_json)
    VALUES(?,?,?,?,?,?,?,?) ON CONFLICT(account_id,trade_date,symbol,policy) DO UPDATE SET
    evaluated_ms=excluded.evaluated_ms,status=excluded.status,
    evidence_json=CASE
      WHEN json_extract(paper_second_breakout_state_v2.evidence_json,'$.deadlineAuthorization') IS NOT NULL
        AND json_extract(excluded.evidence_json,'$.deadlineAuthorization') IS NULL
      THEN json_set(excluded.evidence_json,'$.deadlineAuthorization',json(json_extract(paper_second_breakout_state_v2.evidence_json,'$.deadlineAuthorization')))
      ELSE excluded.evidence_json
    END
    WHERE paper_second_breakout_state_v2.status!='passed'
    AND paper_second_breakout_state_v2.first_signal_ms=excluded.first_signal_ms
    AND paper_second_breakout_state_v2.evaluated_ms<=excluded.evaluated_ms`)
    .bind(account,date,symbol,value.policy,value.firstSignalMs,value.evaluatedMs,value.status,JSON.stringify(value)),
    ...value.signals.map(signal=>db.prepare(`INSERT INTO paper_second_breakout_signals_v2(account_id,trade_date,symbol,policy,signal_ms,evidence_json)
      SELECT ?,?,?,?,?,? WHERE EXISTS (SELECT 1 FROM paper_second_breakout_state_v2 WHERE account_id=? AND trade_date=? AND symbol=? AND policy=? AND first_signal_ms=?)
      ON CONFLICT(account_id,trade_date,symbol,policy,signal_ms) DO NOTHING`)
      .bind(account,date,symbol,value.policy,signal.signalMs,JSON.stringify(signal),account,date,symbol,value.policy,value.firstSignalMs))]
  const result=await db.batch(statements)
  if(result.some(r=>!r.success))throw new Error('swing_second_breakout_write_failed')
  const saved=await readSecondBreakout(db,account,date,symbol)
  if(!saved || saved.firstSignalMs!==value.firstSignalMs)throw new Error('swing_atr_first_signal_conflict')
  return saved
}
/**
 * R14: add the authorization to an already-latched passed signal exactly once. The row must still
 * be unauthorized and carry the same first signal and trigger, and nowMs must be before the original
 * recovery deadline (all in the UPDATE); an existing authorization is never replaced.
 */
export async function authorizeLatchedSecondBreakout(db:D1Database,account:number,date:string,symbol:string,value:SecondBreakoutEvidence,nowMs:number,entryDeadlineMs:number|null):Promise<SecondBreakoutEvidence> {
  if(value.status!=='passed' || !value.authorization || !value.triggerMs || !value.firstSignalMs)return value
  const result=await db.prepare(`UPDATE paper_second_breakout_state_v2 SET evidence_json=?
    WHERE account_id=? AND trade_date=? AND symbol=? AND policy=? AND status='passed' AND first_signal_ms=?
    AND json_extract(evidence_json,'$.authorization') IS NULL AND json_extract(evidence_json,'$.triggerMs')=? AND ?<?`)
    .bind(JSON.stringify(value),account,date,symbol,value.policy,value.firstSignalMs,value.triggerMs,nowMs,recoveryDeadline(date,value.triggerMs,entryDeadlineMs)).run()
  if(!result.success)throw new Error('swing_second_breakout_write_failed')
  const saved=await readSecondBreakout(db,account,date,symbol)
  if(!saved || saved.firstSignalMs!==value.firstSignalMs || saved.triggerMs!==value.triggerMs)throw new Error('swing_atr_first_signal_conflict')
  return saved
}
/**
 * R14: whether a saved passed signal that was latched without authorization may still be authorized now.
 * Only before its original recovery deadline; the caller then re-evaluates it even off the bar minute.
 */
export function secondBreakoutLateAuthorizationOpen(saved:SecondBreakoutEvidence|null|undefined,today:string,nowMs:number,entryDeadlineMs:number|null):boolean {
  return saved?.status==='passed' && !saved.authorization && Boolean(saved.triggerMs) && nowMs<recoveryDeadline(today,saved.triggerMs!,entryDeadlineMs)
}
/**
 * #603 Phase 1-B (#644): latch a one-shot deadline authorization onto a `weak_waiting` row,
 * write-once (`json_extract(evidence_json,'$.deadlineAuthorization') IS NULL`), and verify by readback.
 */
export async function latchDeadlineAuthorization(
  db: D1Database,
  account: number,
  date: string,
  symbol: string,
  authorization: SwingEntryDecision,
): Promise<SecondBreakoutEvidence> {
  if (authorization.action !== 'pass' || authorization.recoveryPolicy !== SECOND_WAITING_DEADLINE_POLICY
    || !authorization.signalKey || !Number.isFinite(authorization.signalMs) || !Number.isFinite(authorization.submitUntilMs)) {
    throw new Error('swing_deadline_authorization_invalid')
  }
  const current = await readSecondBreakout(db, account, date, symbol)
  if (!current || current.status !== 'weak_waiting' || !Number.isFinite(current.firstSignalMs)) {
    throw new Error('swing_deadline_authorization_state_mismatch')
  }
  const stored: SwingEntryDecision = { ...authorization }
  delete stored.atrOnce
  delete stored.quotePrice
  delete stored.quoteObservedAtMs
  const next: SecondBreakoutEvidence = { ...current, deadlineAuthorization: stored }
  const result = await db.prepare(`UPDATE paper_second_breakout_state_v2 SET evidence_json=?
    WHERE account_id=? AND trade_date=? AND symbol=? AND policy=? AND status='weak_waiting'
    AND json_extract(evidence_json,'$.deadlineAuthorization') IS NULL`)
    .bind(JSON.stringify(next), account, date, symbol, SECOND_BREAKOUT_POLICY).run()
  if (!result.success) throw new Error('swing_second_breakout_write_failed')
  const saved = await readSecondBreakout(db, account, date, symbol)
  if (!saved || saved.firstSignalMs !== current.firstSignalMs || !saved.deadlineAuthorization
    || saved.deadlineAuthorization.recoveryPolicy !== SECOND_WAITING_DEADLINE_POLICY
    || saved.deadlineAuthorization.signalKey !== stored.signalKey
    || saved.deadlineAuthorization.signalMs !== stored.signalMs
    || saved.deadlineAuthorization.submitUntilMs !== stored.submitUntilMs) {
    throw new Error('swing_deadline_authorization_latch_mismatch')
  }
  return saved
}

// Card #957 (P4 paper Phase 1 Batch 957-ng): PG-native SQL constants & concurrency lock contract
// (additive only; D1 runtime untouched).
// Concurrency Lock Contract (SPEC「同時寫入的規則」#2–#4 + Batch Rule #5):
// `paper_second_breakout_state_v2` and `paper_second_breakout_signals_v2` are written exclusively by
// `paperSecondBreakoutState.ts`. Before inserting into `paper_second_breakout_signals_v2` with a
// `WHERE EXISTS (SELECT 1 FROM paper.paper_second_breakout_state_v2 ...)`, the PG transaction MUST
// acquire `PAPER_SECOND_BREAKOUT_LOCK_TIMEOUT_PG_SQL` and `PAPER_SECOND_BREAKOUT_STATE_FOR_SHARE_PG_SQL`
// as standalone first statements so the parent state row cannot be mutated mid-check; fail closed if
// `FOR SHARE` returns 0 rows.
export const PAPER_SECOND_BREAKOUT_LOCK_TIMEOUT_PG_SQL = "SET LOCAL lock_timeout = '5s'"

export const PAPER_SECOND_BREAKOUT_STATE_FOR_SHARE_PG_SQL =
  'SELECT first_signal_ms FROM paper.paper_second_breakout_state_v2 WHERE account_id = $1 AND trade_date = $2 AND symbol = $3 AND policy = $4 FOR SHARE'

export const PAPER_SECOND_BREAKOUT_READ_PG_SQL =
  'SELECT evidence_json FROM paper.paper_second_breakout_state_v2 ' +
  'WHERE account_id = $1 AND trade_date = $2 AND symbol = $3 AND policy = $4'

export const PAPER_SECOND_BREAKOUT_LATCH_STATE_PG_SQL = `INSERT INTO paper.paper_second_breakout_state_v2
  (account_id, trade_date, symbol, policy, first_signal_ms, evaluated_ms, status, evidence_json)
  VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
  ON CONFLICT (account_id, trade_date, symbol, policy) DO UPDATE SET
    evaluated_ms = EXCLUDED.evaluated_ms,
    status = EXCLUDED.status,
    evidence_json = (
      SELECT CASE
        WHEN parsed.old_j -> 'deadlineAuthorization' IS NOT NULL
          AND parsed.old_j -> 'deadlineAuthorization' <> 'null'::jsonb
          AND (parsed.new_j -> 'deadlineAuthorization' IS NULL OR parsed.new_j -> 'deadlineAuthorization' = 'null'::jsonb)
        THEN jsonb_set(parsed.new_j, '{deadlineAuthorization}', parsed.old_j -> 'deadlineAuthorization', true)::text
        ELSE EXCLUDED.evidence_json
      END
      FROM (
        SELECT
          paper_second_breakout_state_v2.evidence_json::jsonb AS old_j,
          $8::text::jsonb AS new_j
      ) AS parsed
    )
  WHERE paper_second_breakout_state_v2.status <> 'passed'
    AND paper_second_breakout_state_v2.first_signal_ms = EXCLUDED.first_signal_ms
    AND paper_second_breakout_state_v2.evaluated_ms <= EXCLUDED.evaluated_ms`

export const PAPER_SECOND_BREAKOUT_INSERT_SIGNAL_PG_SQL = `INSERT INTO paper.paper_second_breakout_signals_v2
  (account_id, trade_date, symbol, policy, signal_ms, evidence_json)
  SELECT $1, $2, $3, $4, $5, $6
  WHERE EXISTS (
    SELECT 1 FROM paper.paper_second_breakout_state_v2
    WHERE account_id = $7 AND trade_date = $8 AND symbol = $9 AND policy = $10 AND first_signal_ms = $11
  )
  ON CONFLICT (account_id, trade_date, symbol, policy, signal_ms) DO NOTHING`

export const PAPER_SECOND_BREAKOUT_AUTHORIZE_PG_SQL = `WITH matched AS MATERIALIZED (
    SELECT
      account_id, trade_date, symbol, policy,
      CASE WHEN sv_compat.json_valid(evidence_json) THEN evidence_json::jsonb END AS ev_j
    FROM paper.paper_second_breakout_state_v2
    WHERE account_id = $2 AND trade_date = $3 AND symbol = $4 AND policy = $5
      AND status = 'passed' AND first_signal_ms = $6
  )
  UPDATE paper.paper_second_breakout_state_v2 AS t
  SET evidence_json = $1
  FROM matched AS m
  WHERE t.account_id = m.account_id
    AND t.trade_date = m.trade_date
    AND t.symbol = m.symbol
    AND t.policy = m.policy
    AND (m.ev_j IS NULL OR m.ev_j -> 'authorization' IS NULL OR m.ev_j -> 'authorization' = 'null'::jsonb)
    AND CAST(m.ev_j ->> 'triggerMs' AS BIGINT) = $7
    AND $8 < $9`

export const PAPER_SECOND_BREAKOUT_LATCH_DEADLINE_AUTH_PG_SQL = `UPDATE paper.paper_second_breakout_state_v2
  SET evidence_json = $1
  WHERE account_id = $2 AND trade_date = $3 AND symbol = $4 AND policy = $5
    AND status = 'weak_waiting'
    AND sv_compat.json_extract(evidence_json, '$.deadlineAuthorization') IS NULL`
