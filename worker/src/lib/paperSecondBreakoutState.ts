import { SECOND_BREAKOUT_POLICY, SECOND_WAITING_DEADLINE_POLICY, recoveryDeadline, type SecondBreakoutEvidence } from './paperSecondBreakout'
import type { SwingEntryDecision } from './paperSwingPolicy'
import { PgD1Adapter } from './pgD1Adapter'
import { paperSecondBreakoutLock, withDomainTransaction } from './pgDomainTransaction'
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
  const stateUpsert = db.prepare(`INSERT INTO paper_second_breakout_state_v2(account_id,trade_date,symbol,policy,first_signal_ms,evaluated_ms,status,evidence_json)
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
    .bind(account,date,symbol,value.policy,value.firstSignalMs,value.evaluatedMs,value.status,JSON.stringify(value))
  const signalInserts = value.signals.map(signal=>db.prepare(`INSERT INTO paper_second_breakout_signals_v2(account_id,trade_date,symbol,policy,signal_ms,evidence_json)
      SELECT ?,?,?,?,?,? WHERE EXISTS (SELECT 1 FROM paper_second_breakout_state_v2 WHERE account_id=? AND trade_date=? AND symbol=? AND policy=? AND first_signal_ms=?)
      ON CONFLICT(account_id,trade_date,symbol,policy,signal_ms) DO NOTHING`)
      .bind(account,date,symbol,value.policy,signal.signalMs,JSON.stringify(signal),account,date,symbol,value.policy,value.firstSignalMs))
  if (!(db instanceof PgD1Adapter)) {
    // D1 mode: single native batch (zero behavior change)
    const result=await db.batch([stateUpsert, ...signalInserts])
    if(result.some(r=>!r.success))throw new Error('swing_second_breakout_write_failed')
    const saved=await readSecondBreakout(db,account,date,symbol)
    if(!saved || saved.firstSignalMs!==value.firstSignalMs)throw new Error('swing_atr_first_signal_conflict')
    return saved
  }
  // PG mode (Card #957): state UPSERT creates & locks parent row first, then standalone FOR SHARE
  // (0 rows = roll back), then signal inserts + readback in the SAME transaction.
  return withDomainTransaction(db, 'paper', [], async () => {
    const upsertRes = await stateUpsert.run()
    if (!upsertRes.success) throw new Error('swing_second_breakout_write_failed')
    await withDomainTransaction(
      db,
      'paper',
      [paperSecondBreakoutLock(account, date, symbol, value.policy, true)],
      async () => {
        if (signalInserts.length > 0) {
          const result = await db.batch(signalInserts)
          if (result.some((r) => !r.success)) throw new Error('swing_second_breakout_write_failed')
        }
      },
    )
    const saved = await readSecondBreakout(db, account, date, symbol)
    if (!saved || saved.firstSignalMs !== value.firstSignalMs) throw new Error('swing_atr_first_signal_conflict')
    return saved
  })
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
// `paperSecondBreakoutState.ts`. `latchSecondBreakout` is ONE D1 batch, so it MUST stay ONE PG transaction,
// in the D1 order:
//   1. `PAPER_SECOND_BREAKOUT_LOCK_TIMEOUT_PG_SQL`.
//   2. `PAPER_SECOND_BREAKOUT_LATCH_STATE_PG_SQL`. The UPSERT creates the row on the first signal of the day
//      and takes its row lock (ON CONFLICT DO UPDATE locks the row even when its WHERE is false).
//   3. `PAPER_SECOND_BREAKOUT_STATE_FOR_SHARE_PG_SQL`; roll back if it returns 0 rows.
//   4. `PAPER_SECOND_BREAKOUT_INSERT_SIGNAL_PG_SQL` for each signal.
// Never run step 3 before step 2: the first latch has no row yet (it could never be written), and two
// latchers that both hold FOR SHARE deadlock when they upgrade in step 2.
// The two authorization UPDATEs are write-once: every condition is on the UPDATE target row itself, so a
// concurrent winner makes the waiting UPDATE match 0 rows (READ COMMITTED re-checks target-row conditions
// only, never conditions inside a CTE).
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

export const PAPER_SECOND_BREAKOUT_AUTHORIZE_PG_SQL = `UPDATE paper.paper_second_breakout_state_v2
  SET evidence_json = $1
  WHERE account_id = $2 AND trade_date = $3 AND symbol = $4 AND policy = $5
    AND status = 'passed' AND first_signal_ms = $6
    AND sv_compat.json_extract(evidence_json, '$.authorization') IS NULL
    AND CAST(sv_compat.json_extract(evidence_json, '$.triggerMs') AS DOUBLE PRECISION) = $7::double precision
    AND $8::double precision < $9::double precision`

export const PAPER_SECOND_BREAKOUT_LATCH_DEADLINE_AUTH_PG_SQL = `UPDATE paper.paper_second_breakout_state_v2
  SET evidence_json = $1
  WHERE account_id = $2 AND trade_date = $3 AND symbol = $4 AND policy = $5
    AND status = 'weak_waiting'
    AND sv_compat.json_extract(evidence_json, '$.deadlineAuthorization') IS NULL`
