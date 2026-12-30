import { dailyPlanOwner, restrictDailyExecutionPlan } from './paperDailyPlanRuntime'
import { databaseForDataDomain } from './dataDomainRegistry'
import { runWithMaintenanceLease, isMaintenanceLeaseBusy } from './maintenanceLease'
import { paperAccountId, scopedPaperAccountId } from './paperExecutionScope'
import { replanPrivateL4 } from './l4PrivateExecution'
import type { Bindings } from '../types'
import { controllerFetch } from './controllerClient'
import { paperDomainDatabase } from './paperDomainDatabase'
import { PgD1AdapterError, PgSqlMissingError } from './pgD1Adapter'
import { paperAccountHeadLock, withDomainTransaction } from './pgDomainTransaction'

/** Persist a veto before removing pending buys; delivery may safely retry. */
export async function requestL4Replan(env: Bindings, planId: string, vetoSymbols: string[], reason: string, weightCaps: Record<string,number> = {}) {
  if (!vetoSymbols.length && !Object.keys(weightCaps).length && reason!=='account_risk_changed') return
  const request = { plan_id:planId, veto_symbols:[...new Set(vetoSymbols)].sort(), weight_caps:weightCaps, reason }
  const payload = JSON.stringify(request)
  const id = Array.from(new Uint8Array(await crypto.subtle.digest('SHA-256',new TextEncoder().encode(payload))))
    .map(b=>b.toString(16).padStart(2,'0')).join('')
  await withDomainTransaction(
    env,
    'paper',
    [paperAccountHeadLock(paperAccountId())],
    async () => {
      await paperDomainDatabase(env).prepare('INSERT INTO l4_replan_outbox_v1(request_id,source_plan_id,request_json) VALUES(?,?,?) ON CONFLICT(request_id) DO NOTHING')
        .bind(id,planId,payload).run()
    },
    { onLockTimeout: 'fail_fast' },
  )
  return id
}

interface ReplanRow { request_id: string; request_json: string }
interface ReplanRequest {
  plan_id: string
  veto_symbols: string[]
  weight_caps?: Record<string, number>
  reason: string
}

/** Canonical payload preserves retry identity and the strictest known caps. */
function mergeRequests(rows: ReplanRow[]): ReplanRequest {
  const requests = rows.map(row => JSON.parse(row.request_json) as ReplanRequest)
  const caps: Record<string, number> = {}
  for (const request of requests) for (const [symbol, cap] of Object.entries(request.weight_caps ?? {})) {
    if (!Number.isFinite(cap) || cap < 0 || cap > 1) throw new Error('l4_replan_weight_cap_invalid')
    caps[symbol] = Math.min(caps[symbol] ?? 1, cap)
  }
  return {
    plan_id: requests[0].plan_id,
    veto_symbols: [...new Set(requests.flatMap(request => request.veto_symbols))].sort(),
    weight_caps: Object.fromEntries(Object.entries(caps).sort(([a], [b]) => a.localeCompare(b))),
    reason: requests.length === 1 ? requests[0].reason
      : requests.some(request => request.reason === 'account_risk_changed') ? 'account_risk_changed' : 'batched_constraints',
  }
}

/** Returns false while constraints are undelivered: buys wait, exits continue. */
export async function flushL4Replans(
  env: Bindings, signalDate: string,
): Promise<boolean> {
  const result = await runWithMaintenanceLease(databaseForDataDomain(env, 'ops'), {
    taskName: 'l4-replan-delivery', leaseGroup: `l4-replan:${scopedPaperAccountId() ?? 1}:${signalDate}`, leaseSeconds: 300,
    run: () => flushL4ReplansOwned(env, signalDate),
  })
  return isMaintenanceLeaseBusy(result) ? false : result
}

async function flushL4ReplansOwned(env: Bindings, signalDate: string): Promise<boolean> {
  const db = paperDomainDatabase(env)
  const results = await withDomainTransaction(
    env,
    'paper',
    [paperAccountHeadLock(paperAccountId())],
    async () => {
      await db.prepare("UPDATE l4_replan_outbox_v1 SET status='expired' WHERE status='pending' AND source_plan_id IN (SELECT plan_id FROM l4_portfolio_plans_v1 WHERE signal_date<?)")
        .bind(signalDate).run()
      // Debate is advisory. Expire legacy requests before they can alter a plan.
      await db.prepare("UPDATE l4_replan_outbox_v1 SET status='expired' WHERE status='pending' AND substr(json_extract(request_json,'$.reason'),1,7)='debate_'").run()
      const { results: pendingRows } = await db.prepare("SELECT o.request_id,o.request_json FROM l4_replan_outbox_v1 o JOIN l4_portfolio_plans_v1 p ON p.plan_id=o.source_plan_id WHERE o.status='pending' AND p.signal_date=? ORDER BY o.created_at,o.request_id")
        .bind(signalDate).all<ReplanRow>()
      return pendingRows
    },
    { onLockTimeout: 'fail_fast' },
  )
  if (!results.length) return true
  let result: { status?: string; plan_id?: string }
  try {
    const request = mergeRequests(results)
    if (dailyPlanOwner(env)) {
      // One frozen candidate set: deliver reductions, never call an optimizer.
      if (results.some(row=>JSON.parse(row.request_json).plan_id!==request.plan_id)) throw new Error('daily_plan_mixed_sources')
      const restrictions=results.flatMap(row=>{
        const item=JSON.parse(row.request_json) as ReplanRequest
        return [...item.veto_symbols.map(symbol=>({symbol,maxWeight:0,reason:item.reason})),
          ...Object.entries(item.weight_caps ?? {}).map(([symbol,maxWeight])=>({symbol,maxWeight,reason:item.reason}))]
      })
      await restrictDailyExecutionPlan(env,request.plan_id,restrictions)
      result={status:'replanned',plan_id:request.plan_id}
    } else if (scopedPaperAccountId() != null) {
      // The private account adapter reads the same union of durable constraints.
      result = await replanPrivateL4(env, signalDate)
    } else {
      const response = await controllerFetch(env, '/l4_distribution/replan', {
        method: 'POST', timeoutMs: 180_000, jsonBody: request,
      })
      if (!response.ok) throw new Error(`http_${response.status}`)
      result = await response.json() as { status?: string; plan_id?: string }
    }
    if (result.status === 'in_progress') return false
    if (result.status !== 'replanned' || !/^[a-f0-9]{64}$/.test(result.plan_id ?? '')) throw new Error('receipt_missing')
    // Complete only the captured request IDs; arrivals during execution belong
    // to the next information batch and must not be silently acknowledged.
    // Stays inside the try: a failed D1 completion is recorded as delivery_failed and buys wait.
    await withDomainTransaction(
      env,
      'paper',
      [paperAccountHeadLock(paperAccountId())],
      async () => {
        await db.batch(results.map(row => db.prepare("UPDATE l4_replan_outbox_v1 SET status='completed',result_plan_id=?,attempts=attempts+1,last_error=NULL WHERE request_id=? AND status='pending'")
          .bind(result.plan_id!, row.request_id)))
      },
      { onLockTimeout: 'fail_fast' },
    )
  } catch (err) {
    if (err instanceof PgD1AdapterError || err instanceof PgSqlMissingError) throw err
    await withDomainTransaction(
      env,
      'paper',
      [paperAccountHeadLock(paperAccountId())],
      async () => {
        await db.batch(results.map(row => db.prepare("UPDATE l4_replan_outbox_v1 SET attempts=attempts+1,last_error='delivery_failed' WHERE request_id=? AND status='pending'")
          .bind(row.request_id)))
      },
      { onLockTimeout: 'fail_fast' },
    )
    return false
  }
  const remaining = await db.prepare("SELECT COUNT(*) AS n FROM l4_replan_outbox_v1 o JOIN l4_portfolio_plans_v1 p ON p.plan_id=o.source_plan_id WHERE o.status='pending' AND p.signal_date=?")
    .bind(signalDate).first<{ n: number }>()
  return Number(remaining?.n ?? 0) === 0
}

// Card #957 (P4 paper Phase 1 Batch 957-ng): PG-native SQL constants & concurrency lock contract
// (additive only; D1 runtime untouched).
// Concurrency Lock Contract (SPEC「同時寫入的規則」#2–#4 + Batch Rule #5):
// Shared Paper account writers across batches: `l4PortfolioPlan.ts`, `paperDailyPlan.ts`,
// `l4Replan.ts`, `premarketInfraHaltRebuild.ts`, `p5Recovery.ts`, `paperOrderIntent.ts`,
// `paperEntryTasks.ts`, `paperExitTasks.ts`, `paperSellTransaction.ts`, `paperSettlementTasks.ts`,
// `paperCorporateActions.ts`, `paperWorkerTasks.ts`, `paperSwingRuntime.ts`, `pendingBuyStore.ts`,
// `routes/paper.ts`.
// Every PG transaction writing `paper.l4_replan_outbox_v1` MUST execute `L4_REPLAN_LOCK_TIMEOUT_PG_SQL`
// and `L4_REPLAN_HEAD_FOR_UPDATE_PG_SQL` as standalone first statements (fail closed if 0 rows) so
// outbox transitions serialize with `premarketInfraHaltRebuild.ts` and plan swaps.
export const L4_REPLAN_LOCK_TIMEOUT_PG_SQL = "SET LOCAL lock_timeout = '5s'"

export const L4_REPLAN_HEAD_FOR_UPDATE_PG_SQL =
  'SELECT plan_id FROM paper.l4_portfolio_head_v1 WHERE account_id = $1 FOR UPDATE'

export const L4_REPLAN_INSERT_OUTBOX_PG_SQL =
  'INSERT INTO paper.l4_replan_outbox_v1 (request_id, source_plan_id, request_json) ' +
  'VALUES ($1, $2, $3) ON CONFLICT (request_id) DO NOTHING'

export const L4_REPLAN_EXPIRE_STALE_OUTBOX_PG_SQL =
  "UPDATE paper.l4_replan_outbox_v1 SET status = 'expired' " +
  "WHERE status = 'pending' AND source_plan_id IN (SELECT plan_id FROM paper.l4_portfolio_plans_v1 WHERE signal_date < $1)"

export const L4_REPLAN_EXPIRE_DEBATE_OUTBOX_PG_SQL =
  "UPDATE paper.l4_replan_outbox_v1 SET status = 'expired' " +
  "WHERE status = 'pending' AND substr(sv_compat.json_extract(request_json, '$.reason'), 1, 7) = 'debate_'"

export const L4_REPLAN_PENDING_OUTBOX_FOR_DATE_PG_SQL =
  'SELECT o.request_id, o.request_json FROM paper.l4_replan_outbox_v1 o ' +
  'JOIN paper.l4_portfolio_plans_v1 p ON p.plan_id = o.source_plan_id ' +
  "WHERE o.status = 'pending' AND p.signal_date = $1 ORDER BY o.created_at ASC, o.request_id ASC"

export const L4_REPLAN_COMPLETE_OUTBOX_PG_SQL =
  "UPDATE paper.l4_replan_outbox_v1 SET status = 'completed', result_plan_id = $1, attempts = attempts + 1, last_error = NULL " +
  "WHERE request_id = $2 AND status = 'pending'"

export const L4_REPLAN_FAIL_OUTBOX_ATTEMPT_PG_SQL =
  "UPDATE paper.l4_replan_outbox_v1 SET attempts = attempts + 1, last_error = 'delivery_failed' " +
  "WHERE request_id = $1 AND status = 'pending'"

export const L4_REPLAN_PENDING_OUTBOX_COUNT_PG_SQL =
  'SELECT COUNT(*) AS n FROM paper.l4_replan_outbox_v1 o ' +
  'JOIN paper.l4_portfolio_plans_v1 p ON p.plan_id = o.source_plan_id ' +
  "WHERE o.status = 'pending' AND p.signal_date = $1"
