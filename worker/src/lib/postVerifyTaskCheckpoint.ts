import type { Bindings } from '../types'
import { databaseForDataDomain } from './dataDomainRegistry'
import { advisoryLock, withDomainTransaction } from './pgDomainTransaction'
import { loadLatestSchedulerRootTicket } from './schedulerExecutionTickets'
import type { SchedulerRunStatus } from './schedulerRunLogger'
import { postVerifyDigest as digest, recordPostVerifyOwnerAck, registerPostVerifyScope, type EffectAck } from './postVerifyEffectScope'
export { assertPostVerifyEffectAllowed, isPostVerifyTaskScope, postVerifyAckDescriptor, postVerifyControllerResponse,
  postVerifyOwnerAckEvidence, recordPostVerifyOwnerAck } from './postVerifyEffectScope'

export type PostVerifyTaskResult = { task: string; summary: string; status: SchedulerRunStatus; critical?: boolean; evidence?: Record<string, unknown> }
type Identity = {
  businessDate: string; canonicalRunId: string; rootTicketId: string; sourceSha: string; versionId: string
  productionEligible: boolean
  configurationChecksum: string
}
type Receipt = {
  schema: 'post-verify-task-receipt-v1'; identity: Identity; task: string; predecessor: string
  claim: string; leaseOwner: string; retrySafe?: boolean; independentEffect?: boolean; result?: PostVerifyTaskResult; checksum?: string
}
type Row = { state: string; receipt_json: string }
/** Idempotent post-verify producers: a closed claim may simply run again (the chain passes retrySafe from this).
 * The strategy-evidence pair qualifies because the metric snapshot publishes receipt and rows in one batch and a
 * rerun returns the published receipt, while calibration rows are keyed by the artifact checksum and the head
 * upsert is monotonic by cutoff (EC-F: a dead producer on 11/2 otherwise needed manual reconciliation).
 * model-ic-rolling qualifies because /model_pool/compute_weekly_ic only reads predictions and its one write is
 * update_live_gate_from_ic's UPDATE of the selected registry rows by artifact_id (no history append since 8/27;
 * the Worker sends append_history:false). A Worker abort at the 120 s fetch limit while the controller still
 * returned 200 (11/16) otherwise left an UNCERTAIN receipt that blocked every later claim of the date.
 * The list also releases RUNNING claims left by earlier revisions, so add a task only if every revision that could
 * have left such a claim was idempotent, or reconcile those claims first. linucb-reward-ledger no longer runs (LinUCB
 * retired 12/1) and stays listed only so a claim an earlier revision left is still released. */
export const POST_VERIFY_RETRY_SAFE_TASKS: readonly string[] = ['price-horizon-projection', 'strategy-multi-horizon-outcomes',
  'strategy-evidence-current', 'strategy-evidence-metric-backfill', 'linucb-reward-ledger', 'model-ic-rolling',
  'signal-strength-buckets']
const PREFIX = 'post_verify_task_v1:'
const RUNNING = PREFIX + 'running'
const SUCCESS = PREFIX + 'success'
const ERROR = PREFIX + 'error'
const UNCERTAIN = PREFIX + 'uncertain'
/** D1-OVL-C: a later hop of one continuation trusts a SUCCESS receipt settled this recently. Every hop restarts the
 * chain from the top, so without this each hop re-ran the full readback of every earlier receipt (the outcomes proof
 * alone is three 120-day GROUP BYs). Hop 0 of every dispatch, redispatch and late-producer wake still verifies. */
export const POST_VERIFY_FRESH_RECEIPT_SECONDS = 900

/** The ERROR receipt that closes a running claim whose stage lease expired (also used by the operator reconcile). */
export async function closeExpiredPostVerifyReceipt(receiptJson: string): Promise<{ task: string; leaseOwner: string; receiptJson: string }> {
  const stale = JSON.parse(receiptJson) as Receipt
  // An independent effect replays this ERROR without rerunning, so it must stay optional (every such task is
  // non-critical since linucb-reward-ledger left the chain on 12/1).
  const closed: Receipt = { ...stale, result: { task: stale.task, status: 'error',
    summary: `post_verify_checkpoint_lease_expired_reclaimed:${stale.task}:lease_owner=${stale.leaseOwner}`,
    ...(stale.independentEffect === true ? { critical: false } : {}) } }
  closed.checksum = await digest(closed)
  return { task: stale.task, leaseOwner: stale.leaseOwner, receiptJson: JSON.stringify(closed) }
}

function writes(sql: string): boolean {
  // WITH may contain writes. False-positive guards are safe; no writes bypass
  // the guard through a RETURNING first/all/raw call.
  return !/^\s*(?:--[^\n]*\n\s*)*(SELECT\b|EXPLAIN\b)/i.test(sql)
}

export function scopedEnvironment(env: Bindings, assertActive: () => Promise<void>): Bindings {
  const cache = new WeakMap<object, object>()
  const statements = new WeakMap<object, object>()
  const statementInputs = new WeakMap<object, {sql:string;binds:unknown[]}>()
  const acks:EffectAck[]=[]
  let scoped:Bindings
  const wrapStatement = (statement: any, mutates: boolean, sql: string, binds: unknown[] = []): any => {
    const proxy = new Proxy(statement, {
    get(target, property) {
      const value = Reflect.get(target, property, target)
      if (typeof value !== 'function') return value
      if (property === 'bind') return (...args: unknown[]) => wrapStatement(value.apply(target, args), mutates,sql,args)
      return async (...args: unknown[]) => {
        if (mutates && ['run', 'all', 'first', 'raw'].includes(String(property))) await assertActive()
        const result=await value.apply(target, args)
        if(mutates) await recordPostVerifyOwnerAck(scoped,'d1',String(property),{sql,binds},result,
          {table:sql.match(/\b(?:INSERT(?:\s+OR\s+\w+)?\s+INTO|UPDATE|DELETE\s+FROM)\s+([A-Za-z_]\w*)/i)?.[1]??null,successful:result?.success!==false})
        return result
      }
    },
    })
    statements.set(proxy, statement)
    statementInputs.set(proxy,{sql,binds})
    return proxy
  }
  const wrap = (binding: any, kind: 'db' | 'effect'): any => {
    if (!binding || typeof binding !== 'object') return binding
    const previous = cache.get(binding)
    if (previous) return previous
    const proxy = new Proxy(binding, {
      get(target, property) {
        const value = Reflect.get(target, property, target)
        if (typeof value !== 'function') return value
        if (kind === 'db' && property === 'prepare') return (sql: string) => wrapStatement(value.call(target, sql), writes(sql),sql)
        return async (...args: unknown[]) => {
          const request=kind==='db'&&property==='batch'&&Array.isArray(args[0])?args[0].map(statement=>statementInputs.get(statement)??null):args
          if ((kind === 'db' && ['batch', 'exec'].includes(String(property)))
              || (kind === 'effect' && ['put', 'delete', 'send', 'sendBatch', 'write'].includes(String(property)))) await assertActive()
          if (kind === 'db' && property === 'batch' && Array.isArray(args[0])) args[0] = args[0].map(statement => statements.get(statement) ?? statement)
          const result=await value.apply(target, args)
          if(kind==='db'&&['batch','exec'].includes(String(property))) await recordPostVerifyOwnerAck(scoped,'d1',String(property),request,result,
            {successful:Array.isArray(result)?result.every(row=>row?.success!==false):result?.success!==false})
          if(kind==='effect'&&['put','delete','send','sendBatch','write'].includes(String(property))) {
            const effectKind = ['send','sendBatch'].includes(String(property)) ? 'queue' : property==='write' ? 'artifact' : 'storage'
            await recordPostVerifyOwnerAck(scoped,effectKind,String(property),args,result,
              effectKind==='queue'?{enqueue_acknowledged:true,payload_checksum:await digest(args[0])}:{successful:true})
          }
          return result
        }
      },
    })
    cache.set(binding, proxy)
    return proxy
  }
  scoped = new Proxy(env, {
    get(target, property) {
      const value = Reflect.get(target, property, target)
      if (/^(?:DB|[A-Z]+_DB)$/.test(String(property))) return wrap(value, 'db')
      if (['KV', 'ARTIFACTS', 'EVIDENCE_ARTIFACT_WRITER', 'UPDATE_QUEUE', 'NEWS_QUEUE', 'ML_QUEUE'].includes(String(property))) return wrap(value, 'effect')
      return value
    },
  })
  registerPostVerifyScope(scoped, assertActive, acks)
  return scoped
}

export async function createPostVerifyTaskCheckpoints(env: Bindings, input: {
  businessDate: string; canonicalRunId: string; leaseOwner: string; productionEligible: boolean
  assertStageLease: (boundary?: string) => Promise<void>
  /** The continuation hop of this invocation (0 for a dispatch). */
  hop?: number
}) {
  const sourceSha = String(env.CF_VERSION_METADATA?.tag ?? '')
  const versionId = String(env.CF_VERSION_METADATA?.id ?? '')
  if (!/^[a-f0-9]{40}$/.test(sourceSha) || !versionId || !input.leaseOwner) {
    throw new Error('post_verify_checkpoint_source_or_lease_identity_missing')
  }
  const db = databaseForDataDomain(env, 'ops')
  const root = await loadLatestSchedulerRootTicket(db, { schedulerJobId: 'evening-chain', businessDate: input.businessDate })
  if (!root) throw new Error('post_verify_checkpoint_root_missing')
  const identity: Identity = { businessDate: input.businessDate, canonicalRunId: input.canonicalRunId,
    rootTicketId: root.ticket_id, sourceSha, versionId, productionEligible: input.productionEligible,
    configurationChecksum: await digest(await env.KV.get('trading:config')) }
  let predecessor = await digest(identity)
  const assertAuthority = async (receiptKey?: string, receiptJson?: string) => {
    if (!receiptKey) await input.assertStageLease('post-verify:checkpoint-write')
    const current = await db.prepare(`SELECT 1 AS ok FROM pipeline_stage_runs stage
      WHERE stage.business_date=? AND stage.stage='post_verify_chain' AND stage.canonical_run_id=?
        AND stage.status='running' AND stage.lease_owner=? AND stage.lease_expires_at >= CURRENT_TIMESTAMP
        AND ?=(SELECT ticket_id FROM scheduler_execution_tickets_v1
          WHERE scheduler_job_id='evening-chain' AND business_date=? AND ticket_kind='physical_root'
          ORDER BY updated_at DESC, ticket_id DESC LIMIT 1)
        AND (? IS NULL OR EXISTS(SELECT 1 FROM post_verify_task_receipts_v1
          WHERE receipt_key=? AND state=? AND receipt_json=?))`)
      .bind(input.businessDate, input.canonicalRunId, input.leaseOwner, identity.rootTicketId, input.businessDate,
        receiptKey ?? null, receiptKey ?? null, RUNNING, receiptJson ?? null).first()
    if (!current) throw new Error('post_verify_checkpoint_authority_lost')
  }
  const authority=`EXISTS(SELECT 1 FROM pipeline_stage_runs WHERE business_date=? AND stage='post_verify_chain'
    AND canonical_run_id=? AND status='running' AND lease_owner=? AND lease_expires_at>=CURRENT_TIMESTAMP)
    AND ?=(SELECT ticket_id FROM scheduler_execution_tickets_v1 WHERE scheduler_job_id='evening-chain'
      AND business_date=? AND ticket_kind='physical_root' ORDER BY updated_at DESC,ticket_id DESC LIMIT 1)`
  const binds=[input.businessDate,input.canonicalRunId,input.leaseOwner,identity.rootTicketId,input.businessDate]
  // A running receipt belongs to the stage lease that claimed it. Once that
  // lease is no longer live, its producer can no longer write through the
  // scoped environment, so an idempotent claim closes as ERROR and may run
  // again, and an independent-effect claim closes as an ERROR that is never
  // rerun. Elapsed time alone never reclaims; other claims keep blocking.
  const reclaimExpiredLeases = async (task: string, retrySafe: boolean) => {
    const rows = await db.prepare('SELECT receipt_key,receipt_json FROM post_verify_task_receipts_v1 WHERE business_date=? AND state=?')
      .bind(input.businessDate, RUNNING).all<{ receipt_key: string; receipt_json: string }>()
    let reclaimed = false
    const requiresReconciliation: string[] = []
    for (const row of rows.results ?? []) {
      const stale = JSON.parse(row.receipt_json) as Receipt
      if (!stale.leaseOwner || stale.leaseOwner === input.leaseOwner) continue
      // Retry safety is the producer's contract, and a task joins the list only once its producer is proven
      // idempotent. So a claim stored before the flag, or as not retry-safe by an earlier revision, closes like a
      // flagged one from any task (NEW-1030-22: a dead outcomes producer must not block projection; EC-F: the
      // 11/2 strategy-evidence-current claim was stored as retrySafe:false).
      const listedRetrySafe = POST_VERIFY_RETRY_SAFE_TASKS.includes(stale.task)
      // An independent-effect claim (LIVE-AUTH-B) has no dependent task, so closing it unblocks the date; the ERROR
      // receipt is a settled optional error that the non-retry-safe path returns without running the producer again.
      if (stale.retrySafe !== true && !listedRetrySafe && stale.independentEffect !== true
          && !(retrySafe && stale.task === task)) {
        requiresReconciliation.push(stale.task)
        continue
      }
      const closed = await closeExpiredPostVerifyReceipt(row.receipt_json)
      const changed = await withDomainTransaction(
        db,
        'ops',
        [advisoryLock('ops', `ops:post_verify_receipt:${input.businessDate}`)],
        () => db.prepare(`UPDATE post_verify_task_receipts_v1 SET state=?,receipt_json=?,updated_at=CURRENT_TIMESTAMP
        WHERE receipt_key=? AND state=? AND receipt_json=? AND ${authority}
          AND NOT EXISTS(SELECT 1 FROM pipeline_stage_runs WHERE business_date=? AND stage='post_verify_chain'
            AND status='running' AND lease_owner=? AND lease_expires_at>=CURRENT_TIMESTAMP)
        RETURNING receipt_key`).bind(ERROR, closed.receiptJson, row.receipt_key, RUNNING, row.receipt_json,
          ...binds, input.businessDate, stale.leaseOwner).first(),
      )
      if (changed) reclaimed = true
    }
    return { reclaimed, requiresReconciliation }
  }
  const checkpoints = {
    async run(task: string, fn: (scoped: Bindings) => Promise<PostVerifyTaskResult>, options: {
      timeoutMs?: number; retrySafe?: boolean; critical?: boolean; verifyResult?: (result: PostVerifyTaskResult) => Promise<boolean>
      /** No later task depends on this producer's effect: an unknown remote outcome settles as a never-rerun ERROR
       * instead of an UNCERTAIN receipt that blocks every later claim of the date (LIVE-AUTH-B). */
      independentEffect?: boolean
    } = {}): Promise<PostVerifyTaskResult> {
      await assertAuthority()
      const key = PREFIX + await digest({ identity, task, predecessor })
      const old = await db.prepare(`SELECT state,receipt_json,CAST((julianday('now')-julianday(updated_at))*86400 AS INTEGER) AS age_seconds
        FROM post_verify_task_receipts_v1 WHERE receipt_key=?`).bind(key).first<Row & { age_seconds: number | null }>()
      if (old && [SUCCESS, ERROR].includes(old.state)) {
        const receipt = JSON.parse(old.receipt_json) as Receipt
        if (JSON.stringify(receipt.identity) !== JSON.stringify(identity) || receipt.task !== task
            || receipt.predecessor !== predecessor || !receipt.result || !receipt.checksum
            || receipt.checksum !== await digest({ ...receipt, checksum: undefined })) {
          throw new Error(`post_verify_checkpoint_corrupt:${task}`)
        }
        const fresh = (input.hop ?? 0) > 0 && typeof old.age_seconds === 'number'
          && old.age_seconds >= 0 && old.age_seconds < POST_VERIFY_FRESH_RECEIPT_SECONDS
        const verified = old.state !== SUCCESS || !options.verifyResult || fresh || await options.verifyResult(receipt.result)
        if (!verified) {
          if (!options.retrySafe) {
            if(options.critical===false){
              // The original producer is confirmed terminal. Report a fresh
              // optional integrity error without repeating its side effects or
              // invalidating already completed downstream operations.
              predecessor=receipt.checksum
              return {task,summary:`post_verify_checkpoint_artifact_changed_requires_reconciliation:${task}`,status:'error',critical:false}
            }
            throw new Error(`post_verify_checkpoint_artifact_changed_requires_reconciliation:${task}`)
          }
          // Preserve the previous success receipt before invalidating its active
          // alias. An idempotent producer may repair changed/missing output.
          const changed = await withDomainTransaction(
            db,
            'ops',
            [advisoryLock('ops', `ops:post_verify_receipt:${input.businessDate}`)],
            async () => {
              await db.prepare(`INSERT OR IGNORE INTO post_verify_task_receipts_v1(receipt_key,state,business_date,receipt_json)
            SELECT ?,?,?,? WHERE ${authority}`).bind(`${key}:invalidated:${receipt.checksum}`, ERROR, input.businessDate, old.receipt_json,...binds).run()
              return db.prepare(`UPDATE post_verify_task_receipts_v1 SET state=?
            WHERE receipt_key=? AND state=? AND receipt_json=? AND ${authority} RETURNING receipt_key`)
                .bind(ERROR,key,SUCCESS,old.receipt_json,...binds).first()
            },
          )
          if(!changed)throw new Error('post_verify_checkpoint_authority_lost_during_invalidation')
        } else if (old.state === SUCCESS || options.retrySafe !== true) {
          // A settled optional error remains an error, never a successful hit.
          predecessor = receipt.checksum
          return receipt.result
        }
      }
      const receipt: Receipt = { schema: 'post-verify-task-receipt-v1', identity, task, predecessor,
        claim: crypto.randomUUID(), leaseOwner: input.leaseOwner, retrySafe: options.retrySafe === true,
        ...(options.independentEffect === true ? { independentEffect: true } : {}) }
      const serialized = JSON.stringify(receipt)
      const claimOnce = () => withDomainTransaction(
        db,
        'ops',
        [advisoryLock('ops', `ops:post_verify_receipt:${input.businessDate}`)],
        () => db.prepare(`INSERT INTO post_verify_task_receipts_v1(receipt_key,state,business_date,receipt_json)
        SELECT ?,?,?,? WHERE EXISTS(SELECT 1 FROM pipeline_stage_runs
          WHERE business_date=? AND stage='post_verify_chain' AND canonical_run_id=? AND status='running'
            AND lease_owner=? AND lease_expires_at>=CURRENT_TIMESTAMP)
          AND ?=(SELECT ticket_id FROM scheduler_execution_tickets_v1
            WHERE scheduler_job_id='evening-chain' AND business_date=? AND ticket_kind='physical_root'
            ORDER BY updated_at DESC,ticket_id DESC LIMIT 1)
          AND NOT EXISTS(SELECT 1 FROM post_verify_task_receipts_v1 WHERE state IN (?,?) AND business_date=?)
        ON CONFLICT(receipt_key) DO UPDATE SET state=excluded.state,receipt_json=excluded.receipt_json,updated_at=CURRENT_TIMESTAMP
          WHERE post_verify_task_receipts_v1.state=? AND ?=1
        RETURNING receipt_key`).bind(key, RUNNING, input.businessDate, serialized, input.businessDate,
          input.canonicalRunId, input.leaseOwner, identity.rootTicketId, input.businessDate,
          RUNNING, UNCERTAIN, input.businessDate, ERROR, options.retrySafe === true ? 1 : 0).first(),
      )
      let claim = await claimOnce()
      if (!claim) {
        const blocked = await reclaimExpiredLeases(task, options.retrySafe === true)
        if (blocked.reclaimed) claim = await claimOnce()
        // This task's own independent-effect claim may be the one just closed: the lookup now settles on that ERROR.
        if (!claim && blocked.reclaimed && options.independentEffect === true) return checkpoints.run(task, fn, options)
        if (!claim) throw new Error(`post_verify_checkpoint_unsettled_side_effect:${task}`
          + (blocked.requiresReconciliation.length ? `:expired_lease_requires_reconciliation:${blocked.requiresReconciliation.join(',')}` : ''))
      }
      let terminal = false
      let timedOut = false
      let timer: ReturnType<typeof setTimeout> | undefined
      const assertEffects = async () => {
        if (terminal) throw new Error(`post_verify_checkpoint_task_closed:${task}`)
        await assertAuthority(key, serialized)
      }
      const scoped = scopedEnvironment(env, assertEffects)
      // Only this exact original claim may publish its own terminal receipt.
      // It never mutates a newer stage/root or claims that root succeeded.
      const persist = async (state: string, encoded: string) => {
        await withDomainTransaction(
          db,
          'ops',
          [advisoryLock('ops', `ops:post_verify_receipt:${input.businessDate}`)],
          async () => {
            const saved = await db.prepare(`UPDATE post_verify_task_receipts_v1 SET state=?,receipt_json=?,updated_at=CURRENT_TIMESTAMP
          WHERE receipt_key=? AND state=? AND receipt_json=? RETURNING receipt_key`)
              .bind(state, encoded, key, RUNNING, serialized).first()
            if (!saved) throw new Error(`post_verify_checkpoint_terminal_write_conflict:${task}`)
            const readback = await db.prepare('SELECT state,receipt_json FROM post_verify_task_receipts_v1 WHERE receipt_key=?').bind(key).first<Row>()
            if (!readback || readback.receipt_json !== encoded
                || readback.state !== state) {
              throw new Error(`post_verify_checkpoint_terminal_readback_mismatch:${task}`)
            }
          },
        )
      }
      const settle = async (result: PostVerifyTaskResult) => {
        terminal = true
        let completed: Receipt, encoded: string, state: string
        try {
          completed = { ...receipt, result }
          completed.checksum = await digest(completed)
          encoded = JSON.stringify(completed)
          if (new TextEncoder().encode(encoded).length > 32_768) throw new Error(`post_verify_checkpoint_receipt_too_large:${task}`)
          const uncertain = result.status === 'error' && options.retrySafe !== true && options.independentEffect !== true
            && /timeout|timed out|abort|network|fetch failed|HTTP\s*5\d\d|socket|connection|unacknowledged/i.test(result.summary)
          state = result.status === 'error' ? uncertain ? UNCERTAIN : ERROR : SUCCESS
        } catch (error) {
          // A result that cannot be recorded still closes this claim as a
          // bounded ERROR before failing; a running claim blocks the date.
          const reason = (error instanceof Error ? error.message : String(error)).slice(0, 512)
          const closed: Receipt = { ...receipt, result: { task, status: 'error', critical: result?.critical,
            summary: `${reason}; original_status=${String(result?.status)}; ${String(result?.summary).slice(0, 1024)}` } }
          closed.checksum = await digest(closed)
          await persist(ERROR, JSON.stringify(closed))
          throw error
        }
        await persist(state, encoded)
        return completed
      }
      const work = (async () => {
        let result: PostVerifyTaskResult
        try {
          result = await fn(scoped)
        } catch (error) {
          // Rejection is an observed terminal result. The function is no longer
          // running; only explicitly idempotent tasks may retry this failure.
          result = { task, status: 'error', summary: error instanceof Error ? error.message : String(error) }
          await settle(result)
          throw error
        }
        return settle(result)
      })()
      // If a live producer settles after the observer timed out, wake the same
      // canonical stage. Queue duplication is harmless: the stage lease and
      // validated task receipts still own execution. Stale roots never wake.
      const wake = async () => {
        if (!timedOut) return
        const current = await db.prepare(`SELECT 1 AS ok FROM pipeline_stage_runs
          WHERE business_date=? AND stage='post_verify_chain' AND canonical_run_id=?
            AND ?=(SELECT ticket_id FROM scheduler_execution_tickets_v1
              WHERE scheduler_job_id='evening-chain' AND business_date=? AND ticket_kind='physical_root'
              ORDER BY updated_at DESC,ticket_id DESC LIMIT 1)`)
          .bind(input.businessDate, input.canonicalRunId, identity.rootTicketId, input.businessDate).first()
        if (current) await env.UPDATE_QUEUE.send({ type: 'post_verify_chain', cursor: 0,
          triggerTime: input.businessDate, runId: input.canonicalRunId })
      }
      void work.then(wake, wake).catch(() => {})
      try {
        const completed = options.timeoutMs ? await Promise.race([work, new Promise<never>((_, reject) => {
          timer = setTimeout(() => { timedOut = true; reject(new Error(`post_verify_checkpoint_timeout_unsettled:${task}`)) }, options.timeoutMs)
        })]) : await work
        predecessor = completed.checksum!
        return completed.result!
      } catch (error) {
        // Timeout does not cancel the producer. Its running claim remains and
        // blocks attempts under this stage lease until the original promise
        // really settles; only a later stage lease may reclaim it.
        void work.catch(() => {})
        throw error
      } finally {
        if (timer) clearTimeout(timer)
      }
    },
  }
  return checkpoints
}

/**
 * Card #956 (P3 `ops` Phase 1 Batch 1): Named PostgreSQL-native SQL constants.
 * Phase 1 ONLY — NOT wired into live execution flow; D1 SQL above remains byte-for-byte unchanged.
 *
 * Concurrency contract (CR r1 F1 + SPEC「同時寫入的規則」#2–#4):
 * Under PostgreSQL READ COMMITTED, `claimReceipt`'s `NOT EXISTS (... state IN ('running','uncertain')
 * AND business_date = $12)` checks other rows with different `receipt_key` PKs, so two concurrent
 * tasks on the same `business_date` would both see 0 uncommitted rows and both succeed without a
 * per-date transaction lock. Every receipt-claiming/reclaiming/invalidating write in this module
 * (`claimReceipt`, `reclaimExpiredReceipt`, `archiveInvalidatedReceipt`, `invalidateActiveReceipt`)
 * MUST execute inside a single `BEGIN ... COMMIT` transaction whose standalone first statements are:
 *   1. `POST_VERIFY_RECEIPT_LOCK_TIMEOUT_PG_SQL` (`SET LOCAL lock_timeout = '5000ms'`, SPEC #4)
 *   2. `POST_VERIFY_RECEIPT_LOCK_PG_SQL` bound with `[businessDate]` (NEVER folded into INSERT/UPDATE!)
 */
export const POST_VERIFY_RECEIPT_LOCK_NAMESPACE = 'ops:post_verify_receipt'
export const POST_VERIFY_RECEIPT_LOCK_TIMEOUT_MS = 5_000
export const POST_VERIFY_RECEIPT_LOCK_TIMEOUT_PG_SQL = "SET LOCAL lock_timeout = '5000ms'"
export const POST_VERIFY_RECEIPT_LOCK_PG_SQL =
  "SELECT pg_advisory_xact_lock(hashtextextended('ops:post_verify_receipt:' || $1::text, 0))"

export const POST_VERIFY_TASK_CHECKPOINT_PG_SQL = {
  assertAuthority: {
    statementKey: 'ops:read:5e3681ac59c1b51e',
    pgSql: `SELECT 1 AS ok
  FROM ops.pipeline_stage_runs stage
 WHERE stage.business_date = $1
   AND stage.stage = 'post_verify_chain'
   AND stage.canonical_run_id = $2
   AND stage.status = 'running'
   AND stage.lease_owner = $3
   AND stage.lease_expires_at >= to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
   AND $4 = (
     SELECT ticket_id
       FROM ops.scheduler_execution_tickets_v1
      WHERE scheduler_job_id = 'evening-chain'
        AND business_date = $5
        AND ticket_kind = 'physical_root'
      ORDER BY updated_at DESC NULLS LAST, ticket_id DESC
      LIMIT 1
   )
   AND (
     $6::text IS NULL
     OR EXISTS (
       SELECT 1
         FROM ops.post_verify_task_receipts_v1
        WHERE receipt_key = $7 AND state = $8 AND receipt_json = $9
     )
   )`,
  },
  listRunningReceipts: {
    statementKey: 'ops:read:b4f07bf77d0d1a50',
    pgSql: `SELECT receipt_key, receipt_json
  FROM ops.post_verify_task_receipts_v1
 WHERE business_date = $1 AND state = $2`,
  },
  reclaimExpiredReceipt: {
    statementKey: 'ops:write:0e4f91be05aaf07f',
    pgSql: `UPDATE ops.post_verify_task_receipts_v1
   SET state = $1,
       receipt_json = $2,
       updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
 WHERE receipt_key = $3
   AND state = $4
   AND receipt_json = $5
   AND EXISTS (
     SELECT 1
       FROM ops.pipeline_stage_runs
      WHERE business_date = $6
        AND stage = 'post_verify_chain'
        AND canonical_run_id = $7
        AND status = 'running'
        AND lease_owner = $8
        AND lease_expires_at >= to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
   )
   AND $9 = (
     SELECT ticket_id
       FROM ops.scheduler_execution_tickets_v1
      WHERE scheduler_job_id = 'evening-chain'
        AND business_date = $10
        AND ticket_kind = 'physical_root'
      ORDER BY updated_at DESC NULLS LAST, ticket_id DESC
      LIMIT 1
   )
   AND NOT EXISTS (
     SELECT 1
       FROM ops.pipeline_stage_runs
      WHERE business_date = $11
        AND stage = 'post_verify_chain'
        AND status = 'running'
        AND lease_owner = $12
        AND lease_expires_at >= to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
   )
RETURNING receipt_key`,
  },
  loadReceiptWithAge: {
    statementKey: 'ops:read:539a6e0cfe01aa29',
    pgSql: `SELECT state,
       receipt_json,
       CAST(TRUNC((((EXTRACT(EPOCH FROM statement_timestamp()) / 86400.0) + 2440587.5) - sv_compat.julianday(updated_at)) * 86400.0) AS BIGINT) AS age_seconds
  FROM ops.post_verify_task_receipts_v1
 WHERE receipt_key = $1`,
  },
  archiveInvalidatedReceipt: {
    statementKey: 'ops:write:3be4b5c5d4e49610',
    pgSql: `INSERT INTO ops.post_verify_task_receipts_v1 (receipt_key, state, business_date, receipt_json)
SELECT $1::text, $2::text, $3::text, $4::text
 WHERE EXISTS (
   SELECT 1
     FROM ops.pipeline_stage_runs
    WHERE business_date = $5
      AND stage = 'post_verify_chain'
      AND canonical_run_id = $6
      AND status = 'running'
      AND lease_owner = $7
      AND lease_expires_at >= to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
 )
   AND $8 = (
     SELECT ticket_id
       FROM ops.scheduler_execution_tickets_v1
      WHERE scheduler_job_id = 'evening-chain'
        AND business_date = $9
        AND ticket_kind = 'physical_root'
      ORDER BY updated_at DESC NULLS LAST, ticket_id DESC
      LIMIT 1
   )
ON CONFLICT DO NOTHING`,
  },
  invalidateActiveReceipt: {
    statementKey: 'ops:write:6377797878a5c0a0',
    pgSql: `UPDATE ops.post_verify_task_receipts_v1
   SET state = $1
 WHERE receipt_key = $2
   AND state = $3
   AND receipt_json = $4
   AND EXISTS (
     SELECT 1
       FROM ops.pipeline_stage_runs
      WHERE business_date = $5
        AND stage = 'post_verify_chain'
        AND canonical_run_id = $6
        AND status = 'running'
        AND lease_owner = $7
        AND lease_expires_at >= to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
   )
   AND $8 = (
     SELECT ticket_id
       FROM ops.scheduler_execution_tickets_v1
      WHERE scheduler_job_id = 'evening-chain'
        AND business_date = $9
        AND ticket_kind = 'physical_root'
      ORDER BY updated_at DESC NULLS LAST, ticket_id DESC
      LIMIT 1
   )
RETURNING receipt_key`,
  },
  claimReceipt: {
    statementKey: 'ops:write:782b68d32cc549e7',
    pgSql: `INSERT INTO ops.post_verify_task_receipts_v1 (receipt_key, state, business_date, receipt_json)
SELECT $1::text, $2::text, $3::text, $4::text
 WHERE EXISTS (
   SELECT 1
     FROM ops.pipeline_stage_runs
    WHERE business_date = $5
      AND stage = 'post_verify_chain'
      AND canonical_run_id = $6
      AND status = 'running'
      AND lease_owner = $7
      AND lease_expires_at >= to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
 )
   AND $8 = (
     SELECT ticket_id
       FROM ops.scheduler_execution_tickets_v1
      WHERE scheduler_job_id = 'evening-chain'
        AND business_date = $9
        AND ticket_kind = 'physical_root'
      ORDER BY updated_at DESC NULLS LAST, ticket_id DESC
      LIMIT 1
   )
   AND NOT EXISTS (
     SELECT 1
       FROM ops.post_verify_task_receipts_v1
      WHERE state IN ($10, $11) AND business_date = $12
   )
ON CONFLICT (receipt_key) DO UPDATE SET
  state = EXCLUDED.state,
  receipt_json = EXCLUDED.receipt_json,
  updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
WHERE post_verify_task_receipts_v1.state = $13 AND $14::integer = 1
RETURNING receipt_key`,
  },
  persistTerminalReceipt: {
    statementKey: 'ops:write:7740c90b4d9d3ac6',
    pgSql: `UPDATE ops.post_verify_task_receipts_v1
   SET state = $1,
       receipt_json = $2,
       updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
 WHERE receipt_key = $3 AND state = $4 AND receipt_json = $5
RETURNING receipt_key`,
  },
  readbackReceipt: {
    statementKey: 'ops:read:0aabb4e636df4218',
    pgSql: `SELECT state, receipt_json
  FROM ops.post_verify_task_receipts_v1
 WHERE receipt_key = $1`,
  },
  wakeCheckCurrentRoot: {
    statementKey: 'ops:read:22970b0b1f3c0dd3',
    pgSql: `SELECT 1 AS ok
  FROM ops.pipeline_stage_runs
 WHERE business_date = $1
   AND stage = 'post_verify_chain'
   AND canonical_run_id = $2
   AND $3 = (
     SELECT ticket_id
       FROM ops.scheduler_execution_tickets_v1
      WHERE scheduler_job_id = 'evening-chain'
        AND business_date = $4
        AND ticket_kind = 'physical_root'
      ORDER BY updated_at DESC NULLS LAST, ticket_id DESC
      LIMIT 1
   )`,
  },
} as const
