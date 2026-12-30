import type { Bindings } from '../types'
import { controllerJson } from './controllerClient'
import { databaseForDataDomain } from './dataDomainRegistry'
import { paperDomainDatabase } from './paperDomainDatabase'
import { paperExecutionNow, privateL4ResearchAllowed } from './paperExecutionScope'
import { readL4PortfolioPlan,planIdFromWatchPoints } from './l4PortfolioPlan'
import { readL4ExecutionPlan } from './paperDailyPlanRuntime'
import { sealDailyReview,persistDailyReview,type RiskRestriction } from './paperDailyPlan'
import { isReadyNight, readCurrentNewsReport, validSessionFloor } from './newsAnalyst'
import { isReadyUSSignal } from './usLeading'
import { getPrevTradingDay } from './paperMarketData'
import { isPastPremarketOptionalSourcesDeadline } from './tradingConfig'
import {
  normalizePremarketMissingSources,
  recordPremarketMissingSourcesAndAlert,
  type PremarketOptionalSource,
} from './premarketOptionalSources'
import { loadPendingBuySnapshot, replacePendingBuyState } from './pendingBuyStore'
import type { PremarketPayload } from './premarketEventChain'
import { verifyStoredPublication,type ServingPublication } from './premarketPublicationReceipt'
import {
  loadTradingRestrictionBucketsWithDeadlineRetry,
  notifyPremarketRestrictionsDeadlineHalt,
  notifyTradingRestrictionEvidenceIncomplete,
  PREMARKET_OFFICIAL_RESTRICTIONS_TIMEOUT_MS,
  PREMARKET_POST_L4_RESTRICTION_REFRESH_TTL_MS,
  PREMARKET_RESTRICTIONS_HALT_REASON,
  readPremarketRestrictionsDeadlineState,
  refreshPremarketOfficialRestrictions,
  type TradingRestrictionBuckets,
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
 // SPEC §G.6: once today's context has already been emitted (and sealed into premarket_v3:context),
 // late-arriving optional sources must never regenerate a second plan or change context_hash.
 const existingContext=await databaseForDataDomain(env,'ops').prepare(
   "SELECT cursor_key FROM pipeline_stage_runs WHERE business_date=? AND canonical_run_id=? AND stage='premarket_v3:context' AND status='success'")
   .bind(date,`${date}:premarket-v3`).first<{cursor_key:string|null}>().catch(()=>null)
 if(existingContext?.cursor_key) {
   try {
     const parsed=JSON.parse(existingContext.cursor_key) as {output?:Record<string,any>}
     const out=parsed?.output
     if(out && typeof out.context_hash==='string' && out.morning_context?.trade_date===date) {
       return out as any
     }
   } catch { /* fall through if cursor_key is not a valid emitted context */ }
 }
 // SPEC §G.5: L3 source, L3 seal, and controller reachability remain strictly required (never relaxed).
 const stage=await databaseForDataDomain(env,'ops').prepare("SELECT canonical_run_id FROM pipeline_stage_runs WHERE business_date=? AND stage='pipeline_execution'")
   .bind(signalDate).first<{canonical_run_id:string}>()
 if(!stage)throw new Error('premarket_wait:l3_source')
 const seal=await controllerOrWait<{status:string;receipt:any}>(env,'/pipeline/v2/premarket-state?'+new URLSearchParams({date:signalDate,run_id:stage.canonical_run_id}))
 if(seal.status!=='sealed')throw new Error('premarket_wait:l3_seal')
 const rawCfg=await env.KV.get('trading:config','json').catch(()=>null)
 const deadlineState=isPastPremarketOptionalSourcesDeadline(date,paperExecutionNow(),rawCfg)
 const [rawUs,rawNews]=await Promise.all([
   env.KV.get('us:leading:'+date,'json').catch(()=>null),
   readCurrentNewsReport(env.KV,date),
 ])
 // SPEC §G.3/G.4: stale or malformed optional sources are strictly treated as absent (never substitute old data).
 const us=isReadyUSSignal(rawUs,date)?rawUs:null
 const news=rawNews?.evidence_receipt?rawNews:null
 let standaloneTaifexNight:{lastPrice:number;changePct:number;changePoints:number;date:string;time:string}|null=null
 let standaloneTaifexSessionFloor:string|undefined
 let nightReady=false
 if(news) {
   const newsNight=(news.macro_evidence as any)?.taifex_night
   const newsFloor=validSessionFloor((news.macro_evidence as any)?.taifex_session_floor,date)
   nightReady=isReadyNight(newsNight,paperExecutionNow(),newsFloor)
 } else if(deadlineState.past && !privateL4ResearchAllowed(env.KV)) {
   // News report is unavailable past deadline; probe TAIFEX night directly so missing_sources
   // accurately records only the feeds that are actually absent.
   try {
     const { fetchTaifexNightClose }=await import('./twseApi')
     const tf=await fetchTaifexNightClose(env.ML_CONTROLLER_URL,env.ML_CONTROLLER_SECRET)
     if(tf) {
       const candidate={date:tf.date,time:tf.time,lastPrice:tf.lastPrice,changePct:tf.changePct,changePoints:tf.changePoints}
       let floor:string|null=null
       if(!isReadyNight(candidate,paperExecutionNow())) {
         const prevDay=await getPrevTradingDay(databaseForDataDomain(env,'core'),env.KV,date).catch(()=>null)
         floor=validSessionFloor(prevDay,date)
       }
       if(isReadyNight(candidate,paperExecutionNow(),floor)) {
         standaloneTaifexNight=candidate
         if(floor)standaloneTaifexSessionFloor=floor
         nightReady=true
       }
     }
   } catch { /* unavailable past deadline -> treated as missing */ }
 }
 const missingSources:PremarketOptionalSource[]=[]
 if(!us)missingSources.push('us-leading')
 if(!nightReady)missingSources.push('taifex-night')
 if(!news)missingSources.push('news-headlines')
 missingSources.sort()
 if(missingSources.length>0 && !deadlineState.past)throw new Error('premarket_wait:context')
 const cutoff=new Date(paperExecutionNow()).toISOString()
 if(missingSources.length===0) {
   // SPEC §G.9: when all 3 optional sources are present, output and context_hash are identical to main.
   const body={trade_date:date,cutoff,us,news}
   const hash=await checksum(body)
   return {signal_date:signalDate,l3_receipt:seal.receipt,morning_context:{...body,checksum:hash},context_hash:hash}
 }
 const body={
   trade_date:date,
   cutoff,
   us,
   news,
   missing_sources:missingSources,
   ...(standaloneTaifexNight?{taifex_night:standaloneTaifexNight}:{}),
   ...(standaloneTaifexSessionFloor?{taifex_session_floor:standaloneTaifexSessionFloor}:{}),
 }
 const hash=await checksum(body)
 await recordPremarketMissingSourcesAndAlert(env,{
   date,
   missing_sources:missingSources,
   deadline_tw:deadlineState.deadlineTw,
   cutoff,
   context_hash:hash,
 })
 return {
   signal_date:signalDate,
   l3_receipt:seal.receipt,
   morning_context:{...body,checksum:hash},
   context_hash:hash,
   missing_sources:missingSources,
 }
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
 // Reserved contract if controller ever returns synchronous risk_data_unavailable (currently fails in pre_seal and redispatches).
 if(status.status==='risk_data_unavailable')throw new Error('premarket_wait:risk_data_unavailable:'+String(status.reason ?? 'controller_account_read').slice(0,180))
 if(status.status==='reconciliation_required')throw new Error(status.reason ?? 'premarket_dispatch_outcome_unknown')
 if(!['dispatching','dispatched','completed'].includes(status.status))throw new Error('premarket_dispatch_receipt_invalid')

 throw new Error('premarket_wait:l4_completion')
 }
 const plan=await readL4PortfolioPlan(env)
 if(!plan||plan.signal_date!==receipt.run_date)throw new Error('premarket_wait:l4_publication')
 return plan.plan_id
}
function planSignalsBuysHalted(plan: { risk_limits?: { buys_halted?: boolean }; forbidden_buy_reasons?: Record<string, string> }): boolean {
  if (plan.risk_limits?.buys_halted === true) return true
  return Object.values(plan.forbidden_buy_reasons ?? {}).includes('buys_halted')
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
 let effectivePendingStatus = state.meta?.status
 let effectivePendingRunId = state.meta?.run_id
 let effectiveSymbols = state.pendingBuys.map(p=>p.symbol)
 if(!review) {
   // board#802 + Card #208 (r1 F1) + Card #973 (SPEC Part A #3) + Card #1018 (§F.2 / SA 12/29 #1–#4):
   // refresh official feeds (bounded, skipped in sealed replay) and require complete D1 restriction
   // evidence before sealing; before the configured restriction deadline (default 08:30 TW), unreadable/incomplete
   // evidence waits & retries. Past that deadline (after 3 reads separated by 5s all fail), persist today's
   // `halted` row in D1 `pending_buy_runs` FIRST (never swallowing D1 errors), then alert once and seal the
   // daily plan with zero new buys and intact plan-driven exits.
   const isPrivateResearch = privateL4ResearchAllowed(env.KV)
   if (!isPrivateResearch) {
     await refreshPremarketOfficialRestrictions(env,date,{
       timeoutMs: options?.restrictionRefreshTimeoutMs ?? PREMARKET_OFFICIAL_RESTRICTIONS_TIMEOUT_MS,
       refreshTtlMs: options?.restrictionRefreshTtlMs ?? PREMARKET_POST_L4_RESTRICTION_REFRESH_TTL_MS,
     }).catch(()=>{})
   }
   const priorDeadlineHalt = !isPrivateResearch
     && state.meta?.status === 'halted'
     && state.meta?.error_message === PREMARKET_RESTRICTIONS_HALT_REASON
   const hasGenuineHalt = state.meta?.status === 'halted' && !priorDeadlineHalt
   const planHasBuysHalted = !isPrivateResearch && !hasGenuineHalt && !priorDeadlineHalt && planSignalsBuysHalted(plan)
   let restrictionsDeadlineHalted = priorDeadlineHalt
   let deadlineAlertParams: { deadlineTw: string; reason: string; completeness: string } | null = null
   let restrictionPolicy: TradingRestrictionBuckets | null = null
   const restrictionCheck = await loadTradingRestrictionBucketsWithDeadlineRetry(env, date, {
     allowDeadlineRetry: !isPrivateResearch && !hasGenuineHalt && !priorDeadlineHalt,
   })
   if (restrictionCheck.ok && restrictionCheck.policy) {
     restrictionPolicy = restrictionCheck.policy
     if (priorDeadlineHalt) {
       const deadlineState = await readPremarketRestrictionsDeadlineState(env.KV, date, paperExecutionNow())
       deadlineAlertParams = {
         deadlineTw: deadlineState.deadlineTw,
         reason: PREMARKET_RESTRICTIONS_HALT_REASON,
         completeness: 'PRIOR_D1_HALT',
       }
     } else if (planHasBuysHalted) {
       // SA 12/29 #1 / CR r5 必修 #1: official L4 account read (read-only) failed past deadline and
       // produced a `buys_halted` plan; finalize backfills D1 `pending_buy_runs` `halted` + Discord alert.
       const deadlineState = await readPremarketRestrictionsDeadlineState(env.KV, date, paperExecutionNow())
       if (deadlineState.past) {
         restrictionsDeadlineHalted = true
         deadlineAlertParams = {
           deadlineTw: deadlineState.deadlineTw,
           reason: 'l4_plan_buys_halted_past_restrictions_deadline',
           completeness: 'L4_PLAN_BUYS_HALTED',
         }
       }
     }
   } else {
     const failure = restrictionCheck.failure ?? { reason: 'incomplete', completeness: 'READ_ERROR' }
     // A genuine halt already zeroed every new allocation above, so the list cannot let a buy through. Waiting on it would
     // only drop the day's plan and with it the plan-owned exits; exits never wait on this list.
     if (hasGenuineHalt) {
       await notifyTradingRestrictionEvidenceIncomplete(
         env, date, 'premarket_single_plan', failure.reason, failure.completeness,
       )
     } else if (priorDeadlineHalt) {
       const deadlineState = await readPremarketRestrictionsDeadlineState(env.KV, date, paperExecutionNow())
       restrictionsDeadlineHalted = true
       deadlineAlertParams = {
         deadlineTw: deadlineState.deadlineTw,
         reason: failure.reason,
         completeness: failure.completeness,
       }
     } else if (restrictionCheck.deadlinePast && !isPrivateResearch) {
       restrictionsDeadlineHalted = true
       deadlineAlertParams = {
         deadlineTw: restrictionCheck.deadlineTw,
         reason: failure.reason,
         completeness: failure.completeness,
       }
     } else {
       await notifyTradingRestrictionEvidenceIncomplete(
         env, date, 'premarket_single_plan', failure.reason, failure.completeness,
       )
       throw new Error('premarket_wait:trading_restrictions_unavailable:' + failure.reason.slice(0, 160))
     }
   }
   if(restrictionsDeadlineHalted && state.meta?.status!=='halted') {
     for(const [symbol,t]of Object.entries(plan.targets)) {
       if(!t.locked&&t.current_weight===0) {
         restrictions.push({symbol,maxWeight:0,reason:'premarket_restrictions_unavailable_halted'})
       }
     }
   }
   const lateRestrictions: Array<{ symbol: string; previous_weight: number; late_sources: string[] }> = []
   if(!restrictionsDeadlineHalted && restrictionPolicy?.hardBlockedSymbols.size) {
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
   // SA 12/29 #2 & CR r5 必修 #2: persist D1 `halted` pending_buy_runs BEFORE alerting or sealing
   // `paper_daily_plan_heads_v1`, and NEVER swallow D1 write errors. If the write fails, prior active
   // pending_buy_runs remains untouched and finalize retries cleanly on the next round.
   if(restrictionsDeadlineHalted && !priorDeadlineHalt) {
     let haltedRunId: number | null
     try {
       haltedRunId = await replacePendingBuyState(env, {
         tradeDate: date,
         sourceRecoDate: String(input.signal_date),
         status: 'halted',
         debateStatus: 'skipped',
         errorMessage: PREMARKET_RESTRICTIONS_HALT_REASON,
         pendingBuys: [],
         meta: {
           status: 'halted',
           reason: PREMARKET_RESTRICTIONS_HALT_REASON,
           l4_plan_id: plan.plan_id,
         },
       })
     } catch (persistError) {
       const message = persistError instanceof Error ? persistError.message : String(persistError)
       throw new Error(`premarket_wait:trading_restrictions_halt_persist_failed:${message.slice(0, 160)}`)
     }
     effectivePendingStatus = 'halted'
     if (haltedRunId != null) effectivePendingRunId = haltedRunId
     effectiveSymbols = []
   }
   if(restrictionsDeadlineHalted && deadlineAlertParams) {
     await notifyPremarketRestrictionsDeadlineHalt(env, {
       date,
       deadlineTw: deadlineAlertParams.deadlineTw,
       caller: 'premarket_single_plan',
       reason: deadlineAlertParams.reason,
       completeness: deadlineAlertParams.completeness,
     })
   }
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
 if(rows.length)await db.batch(rows.map(r=>db.prepare("UPDATE l4_replan_outbox_v1 SET status='completed',result_plan_id=? WHERE request_id=? AND status='pending'").bind(plan.plan_id,r.request_id)))
 const missingSources=normalizePremarketMissingSources(
   input.missing_sources ?? (input.morning_context as {missing_sources?:unknown}|undefined)?.missing_sources,
 )
 return {
   ...input,
   ...(missingSources.length?{missing_sources:missingSources}:{}),
   ready:true,plan_id:plan.plan_id,review_checksum:review.checksum,pending_run_id:effectivePendingRunId,
   pending_status:effectivePendingStatus,symbols:effectiveSymbols,
 }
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
  readSinglePlanContext: {
    statementKey: 'ops:read:bc16c56cf0c8ca44',
    pgSql: `SELECT cursor_key
  FROM ops.pipeline_stage_runs
 WHERE business_date = $1
   AND canonical_run_id = $2
   AND stage = 'premarket_v3:context'
   AND status = 'success'`,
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
