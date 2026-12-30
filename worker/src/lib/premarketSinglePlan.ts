import type { Bindings } from '../types'
import { controllerJson } from './controllerClient'
import { databaseForDataDomain } from './dataDomainRegistry'
import { paperDomainDatabase } from './paperDomainDatabase'
import { paperAccountHeadLock, withDomainTransaction } from './pgDomainTransaction'
import { paperExecutionNow, privateL4ResearchAllowed } from './paperExecutionScope'
import { readL4PortfolioPlan,planIdFromWatchPoints } from './l4PortfolioPlan'
import { readL4ExecutionPlan } from './paperDailyPlanRuntime'
import { sealDailyReview,persistDailyReview,type RiskRestriction } from './paperDailyPlan'
import { readCurrentNewsReport } from './newsAnalyst'
import { isReadyUSSignal } from './usLeading'
import { loadPendingBuySnapshot } from './pendingBuyStore'
import type { PremarketPayload } from './premarketEventChain'
import { verifyStoredPublication,type ServingPublication } from './premarketPublicationReceipt'
import {
  loadTradingRestrictionBuckets,
  PREMARKET_OFFICIAL_RESTRICTIONS_TIMEOUT_MS,
  PREMARKET_POST_L4_RESTRICTION_REFRESH_TTL_MS,
  refreshPremarketOfficialRestrictions,
} from './tradingRestrictions'
import { recordPaperExecutionEvent } from './paperExecutionEvents'
function stable(value:any):string {
  if(Array.isArray(value))return '['+value.map(stable).join(',')+']'
  if(value&&typeof value==='object')return '{'+Object.keys(value).sort().map(k=>JSON.stringify(k)+':'+stable(value[k])).join(',')+'}'
  return JSON.stringify(value)
}
/** 5xx, 408/429, timeout or a lost connection is an unavailable controller: a bounded wait until the
 * publication deadline. 408/429 are capacity answers (Cloud Run with no available instance).
 * Other 4xx and malformed or mismatching responses stay hard errors. */
export function controllerUnavailable(error:unknown):boolean {
 const name=(error as {name?:unknown}|null)?.name,message=String(error instanceof Error?error.message:error)
 if(name==='TimeoutError'||name==='AbortError')return true
 // An HTTP answer is classified by its status alone, never by words in its body.
 const http=/^Controller \S+ HTTP (\d{3})\b/.exec(message)
 if(http)return http[1].startsWith('5') || http[1] === '408' || http[1] === '429'
 // workerd reports a dropped connection as a plain Error, not only TypeError.
 return /network connection lost|fetch failed|connection (?:reset|refused|closed|lost)|socket hang up|ECONNRESET/i.test(message)
}
async function controllerOrWait<T>(env:Bindings,path:string,options?:Parameters<typeof controllerJson>[2]):Promise<T> {
 try {return await controllerJson<T>(env,path,options)} catch(error) {
   if(!controllerUnavailable(error))throw error
   throw new Error('premarket_wait:controller_unavailable:'+String(error instanceof Error?error.message:error).slice(0,160))
 }
}
async function checksum(value:any) {
 return Array.from(new Uint8Array(await crypto.subtle.digest('SHA-256',new TextEncoder().encode(stable(value)))))
   .map(x=>x.toString(16).padStart(2,'0')).join('')
}
export async function singlePlanContext(env:Bindings,date:string,signalDate:string) {
 const stage=await databaseForDataDomain(env,'ops').prepare("SELECT canonical_run_id FROM pipeline_stage_runs WHERE business_date=? AND stage='pipeline_execution'")
   .bind(signalDate).first<{canonical_run_id:string}>()
 if(!stage)throw new Error('premarket_wait:l3_source')
 const seal=await controllerOrWait<{status:string;receipt:any}>(env,'/pipeline/v2/premarket-state?'+new URLSearchParams({date:signalDate,run_id:stage.canonical_run_id}))
 if(seal.status!=='sealed')throw new Error('premarket_wait:l3_seal')
 const [us,news]=await Promise.all([env.KV.get('us:leading:'+date,'json'),readCurrentNewsReport(env.KV,date)])
 if(!isReadyUSSignal(us,date)||!news?.evidence_receipt)throw new Error('premarket_wait:context')
 const body={trade_date:date,cutoff:new Date(paperExecutionNow()).toISOString(),us,news}
 const hash=await checksum(body)
 return {signal_date:signalDate,l3_receipt:seal.receipt,morning_context:{...body,checksum:hash},context_hash:hash}
}
export async function dispatchSinglePlan(env:Bindings,input:PremarketPayload) {
 const receipt=input.l3_receipt as {run_id:string;run_date:string;checksum:string}
 // Serving is published before the open; the research tail waits for the close and never gates the plan.
 const serving=await controllerOrWait<{status:string;publication:ServingPublication|null}>(env,
   '/pipeline/v2/premarket-state?'+new URLSearchParams({date:receipt.run_date,run_id:receipt.run_id}))
 if(serving.publication) {
   const plan=await readL4PortfolioPlan(env)
   if(!plan||plan.signal_date!==receipt.run_date)throw new Error('premarket_wait:l4_publication')
   await verifyStoredPublication(env,{publication:serving.publication,source:receipt,
     context:input.morning_context as {trade_date:string;checksum:string},plan})
   return plan.plan_id
 }
 const row=await databaseForDataDomain(env,'ops').prepare("SELECT status FROM pipeline_stage_runs WHERE business_date=? AND stage='pipeline_execution' AND canonical_run_id=?")
   .bind(receipt.run_date,receipt.run_id).first<{status:string}>()
 if(row?.status!=='success') {
 // Retrying is safe: the controller's generation-matched dispatch claim never launches twice.
 const status=await controllerOrWait<{status:string;reason?:string}>(env,'/pipeline/v2/premarket-resume',{
   method:'POST',jsonBody:{receipt:input.l3_receipt,context:input.morning_context},timeoutMs:60_000})
 if(status.status==='reconciliation_required')throw new Error(status.reason ?? 'premarket_dispatch_outcome_unknown')
 if(!['dispatching','dispatched','completed'].includes(status.status))throw new Error('premarket_dispatch_receipt_invalid')

 throw new Error('premarket_wait:l4_completion')
 }
 const plan=await readL4PortfolioPlan(env)
 if(!plan||plan.signal_date!==receipt.run_date)throw new Error('premarket_wait:l4_publication')
 return plan.plan_id
}
/** Acknowledge delivered replan requests under the account lock. */
export async function completeReplanRequests(env:Bindings,plan:{plan_id:string;account_id:number},rows:{request_id:string}[]) {
 const db=paperDomainDatabase(env)
 await withDomainTransaction(env,'paper',[paperAccountHeadLock(plan.account_id)],()=>db.batch(rows.map(r=>db.prepare("UPDATE l4_replan_outbox_v1 SET status='completed',result_plan_id=? WHERE request_id=? AND status='pending'").bind(plan.plan_id,r.request_id))))
}
/** The daily head admits the sealed L4 plan and deterministic pending-buy checks. */
export async function finalizeSinglePlan(
  env:Bindings,
  date:string,
  input:PremarketPayload,
  options?: { restrictionRefreshTimeoutMs?: number; restrictionRefreshTtlMs?: number },
) {
 const plan=await readL4PortfolioPlan(env)
 if(!plan||plan.plan_id!==input.plan_id||plan.signal_date!==input.signal_date)throw new Error('daily_plan_source_changed')
 const state=await loadPendingBuySnapshot(env,date,{allowFallbackRecent:false})
 if(!['ready','empty','halted'].includes(String(state.meta?.status)) || state.pendingBuys.some(p=>
   planIdFromWatchPoints(p.watch_points)!==plan.plan_id))
   throw new Error('premarket_wait:pending_publication')
 const db=paperDomainDatabase(env)
 const rows=(await db.prepare("SELECT request_id,request_json FROM l4_replan_outbox_v1 WHERE source_plan_id=? AND status='pending' AND substr(json_extract(request_json,'$.reason'),1,7)!='debate_' ORDER BY request_id")
   .bind(plan.plan_id).all<{request_id:string;request_json:string}>()).results
 const restrictions:RiskRestriction[]=rows.flatMap(row=>{
   const r=JSON.parse(row.request_json)
   return [...r.veto_symbols.map((symbol:string)=>({symbol,maxWeight:0,reason:r.reason})),
     ...Object.entries(r.weight_caps??{}).map(([symbol,maxWeight])=>({symbol,maxWeight:Number(maxWeight),reason:r.reason}))]
 })
 // A complete halted publication is a veto of new allocations, not a fabricated liquidation of missing holdings.
 if(state.meta?.status==='halted')for(const [symbol,t]of Object.entries(plan.targets))
   if(!t.locked&&t.current_weight===0)restrictions.push({symbol,maxWeight:0,reason:'premarket_halted'})
 // Card #973 (CR r1 F2): check for an already-finalized daily plan review FIRST so a retry
 // after finalization returns the existing finalized result immediately without re-fetching
 // official restrictions or throwing non-retryable daily_plan_unpublished_cap on late arrivals.
 let review
 try {review=(await readL4ExecutionPlan(env, undefined, date))?.execution_review} catch(error) {
   if(!String(error).includes('daily_plan_not_finalized'))throw error
 }
 if(!review) {
   // board#802 + Card #208 (r1 F1) + Card #973 (SPEC Part A #3): keep a post-L4 safety-net check (bounded, fail-open).
   // Skip live external HTTP fetches inside sealed private-research replay (offline preopen contract).
   // Any non-held symbol with positive L4 target weight that first appears restricted here is zeroed and logged with its late source(s).
   if (!privateL4ResearchAllowed(env.KV)) {
     await refreshPremarketOfficialRestrictions(env,date,{
       timeoutMs: options?.restrictionRefreshTimeoutMs ?? PREMARKET_OFFICIAL_RESTRICTIONS_TIMEOUT_MS,
       refreshTtlMs: options?.restrictionRefreshTtlMs ?? PREMARKET_POST_L4_RESTRICTION_REFRESH_TTL_MS,
     }).catch(()=>{})
   }
   const lateRestrictions: Array<{ symbol: string; previous_weight: number; late_sources: string[] }> = []
   const restrictionPolicy=await loadTradingRestrictionBuckets(env,date,{refreshOfficialIfStale:false}).catch(()=>null)
   if(restrictionPolicy?.hardBlockedSymbols.size) {
     for(const [symbol,t]of Object.entries(plan.targets)) {
       if(!t.locked&&t.current_weight===0&&restrictionPolicy.hardBlockedSymbols.has(symbol)) {
         restrictions.push({symbol,maxWeight:0,reason:'premarket_disposition_restricted'})
         if (t.weight > 0) {
           lateRestrictions.push({
             symbol,
             previous_weight: t.weight,
             late_sources: restrictionPolicy.hardSourcesBySymbol[symbol] ?? ['unknown'],
           })
         }
       }
     }
   }
   review=await sealDailyReview({plan,tradeDate:date,contextHash:String(input.context_hash),nowMs:paperExecutionNow(),restrictions})
   await persistDailyReview(db,plan,review)
   if (lateRestrictions.length > 0) {
     const lateSources = [...new Set(lateRestrictions.flatMap((row) => row.late_sources))].sort()
     const totalZeroedWeight = lateRestrictions.reduce((sum, row) => sum + row.previous_weight, 0)
     console.warn(
       `[PremarketSinglePlan] post-L4 late restriction arrival on ${date}: symbols=${lateRestrictions.map((row) => row.symbol).join(',')} sources=${lateSources.join(',')} zeroed_weight=${totalZeroedWeight.toFixed(4)}`,
     )
     await recordPaperExecutionEvent(env, {
       tradeDate: date,
       symbol: lateRestrictions.length === 1 ? lateRestrictions[0].symbol : null,
       side: 'buy',
       eventType: 'paper_order',
       status: 'warning',
       reason: 'premarket_post_l4_restriction_late_arrival',
       source: 'premarket_single_plan_v1',
       detail: {
         trade_date: date,
         signal_date: plan.signal_date,
         plan_id: plan.plan_id,
         late_symbols: lateRestrictions,
         late_sources: lateSources,
         total_zeroed_weight: totalZeroedWeight,
       },
     }).catch(() => {})
   }
 } else if(review.planId!==plan.plan_id||review.contextHash!==input.context_hash)throw new Error('daily_plan_publication_conflict')
 // A retry after the atomic head commit only acknowledges already-delivered caps.
 for(const r of restrictions)if(review.weights[r.symbol]>r.maxWeight)throw new Error('daily_plan_unpublished_cap')
 if(rows.length)await completeReplanRequests(env,plan,rows)
 return {...input,ready:true,plan_id:plan.plan_id,review_checksum:review.checksum,pending_run_id:state.meta?.run_id,
   pending_status:state.meta?.status,symbols:state.pendingBuys.map(p=>p.symbol)}
}

// Card #956 (P3 ops 956-b3): Additive PG-native SQL constants (D1 runtime untouched).
export const PREMARKET_SINGLE_PLAN_PG_SQL = {
  readPipelineExecutionRunId: {
    statementKey: 'ops:read:c6516c3c64d1d596',
    pgSql: `SELECT canonical_run_id
  FROM ops.pipeline_stage_runs
 WHERE business_date = $1
   AND stage = 'pipeline_execution'`,
  },
  readPipelineExecutionStatus: {
    statementKey: 'ops:read:5eca53b78b05bb25',
    pgSql: `SELECT status
  FROM ops.pipeline_stage_runs
 WHERE business_date = $1
   AND stage = 'pipeline_execution'
   AND canonical_run_id = $2`,
  },
  listPendingNonDebateReplanOutbox: {
    statementKey: 'paper:read:0efbd04ab269145d',
    pgSql: `SELECT request_id, request_json
  FROM paper.l4_replan_outbox_v1
 WHERE source_plan_id = $1
   AND status = 'pending'
   AND substr(sv_compat.json_extract(request_json, '$.reason'), 1, 7) <> 'debate_'
 ORDER BY request_id ASC`,
  },
  completeReplanOutboxRequest: {
    statementKey: 'paper:write:04fc4017e3aabc73',
    pgSql: `UPDATE paper.l4_replan_outbox_v1
   SET status = 'completed',
       result_plan_id = $1
 WHERE request_id = $2
   AND status = 'pending'`,
  },
} as const
