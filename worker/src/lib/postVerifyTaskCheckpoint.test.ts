import assert from 'node:assert/strict'
import { DatabaseSync } from 'node:sqlite'
import { readFileSync } from 'node:fs'
import { createHash } from 'node:crypto'
import test from 'node:test'
import { createPostVerifyTaskCheckpoints, POST_VERIFY_FRESH_RECEIPT_SECONDS, POST_VERIFY_RETRY_SAFE_TASKS, postVerifyOwnerAckEvidence, postVerifyAckDescriptor, type PostVerifyTaskResult } from './postVerifyTaskCheckpoint'
import { POST_CLOSE_LIVE_EFFECT_TASKS, POST_VERIFY_HEAVY_TASKS, POST_VERIFY_MAX_HOPS, runPostVerifyCallbackChain } from './postMarketChain'
import { controllerFetch } from './controllerClient'
import { claimPipelineStage, markPipelineStageFenced, requeuePipelineStageFenced } from './pipelineStageLease'
import { sendReportToChannels } from './notify'
import { capturePostVerifyOwnerEvidence, verifyPostVerifyOwnerEvidence } from './postVerifyOwnerEvidence'
import { recordPaperActivePostmarketReport } from './paperActiveChallenger'
import { verifyPostVerifyLabelEvidence } from './postVerifyLabelEvidence'
import { reconcileStatements } from '../../scripts/postVerifyReceiptReconcile'
import { summarizeRollingIc } from './controllerDailyWorkflows'
import { classifySchedulerSummary } from './schedulerRunLogger'

const date = '2026-10-16', run = 'canonical-A', source = 'a'.repeat(40)
const tasks = ['price-horizon-projection','strategy-multi-horizon-outcomes','strategy-evidence-current',
  'strategy-evidence-metric-backfill','model-ic-rolling','signal-strength-buckets','s12-replay-backfill',
  'paper-intraday-cache-clear','adapt','paper-active-postmarket',
  'ga-shadow-daily','strategy-learning']

function fixture() {
  const sqlite = new DatabaseSync(':memory:')
  sqlite.exec(readFileSync('domain-migrations/ops/0011_scheduler_execution_tickets.sql','utf8'))
  sqlite.exec(readFileSync('domain-migrations/ops/0023_post_verify_task_receipts.sql','utf8'))
  sqlite.exec(`CREATE TABLE pipeline_stage_runs(business_date TEXT,stage TEXT,canonical_run_id TEXT,status TEXT,
    lease_owner TEXT,lease_expires_at TEXT,cursor_key TEXT,processed_count INTEGER DEFAULT 0,expected_count INTEGER,
    persisted_count INTEGER DEFAULT 0,attempt_count INTEGER DEFAULT 0,queued_at TEXT,started_at TEXT,completed_at TEXT,
    last_error TEXT,updated_at TEXT,PRIMARY KEY(business_date,stage)); CREATE TABLE writes(id INTEGER PRIMARY KEY,value TEXT);`)
  sqlite.prepare('INSERT INTO pipeline_stage_runs(business_date,stage,canonical_run_id,status,lease_owner,lease_expires_at) VALUES(?,?,?,?,?,?)').run(date,'post_verify_chain',run,'running','lease-A','2099-01-01')
  const root = (id:string,updated:string) => sqlite.prepare(`INSERT INTO scheduler_execution_tickets_v1
    (ticket_id,dedupe_key,root_ticket_id,scheduler_job_id,task,business_date,run_id,attempt_id,ticket_kind,status,status_authority,payload_checksum,updated_at)
    VALUES(?,?,?,'evening-chain','evening-chain',?,?,'attempt','physical_root','running','scheduler_http','checksum',?)`)
    .run(id,id,id,date,run,updated)
  root('root-A','2026-10-16 01:00:00')
  let queries = 0, wakeChecks = 0
  const db = { prepare(sql:string) {
    let args:any[]=[]
    const statement = { bind(...values:any[]) { args=values;return statement },
      async first(column?:string) { queries++; const row=sqlite.prepare(sql).get(...args) as any
        if(WAKE_CHECK.test(sql))wakeChecks++
        return column ? row?.[column] ?? null:row ?? null },
      async all() { queries++;return {results:sqlite.prepare(sql).all(...args),success:true} },
      async raw() { queries++;return sqlite.prepare(sql).all(...args).map(row=>Object.values(row)) },
      async run() { queries++;return {success:true,meta:{changes:Number(sqlite.prepare(sql).run(...args).changes)}} } }
    return statement
  }, async batch(statements:any[]) { const out=[]; for(const statement of statements)out.push(await statement.run());return out },
  async exec(sql:string) { sqlite.exec(sql);return {success:true} } }
  const kv=new Map<string,string>(), enqueued:any[]=[], effects:string[]=[]
  const env={DB:db,OPS_DB:db,MULTI_D1_ACTIVE_DOMAINS:'ops',CF_VERSION_METADATA:{tag:source,id:'version-A',timestamp:'now'},
    KV:{get:async(key:string,type?:string)=>{const value=kv.get(key);return value==null?null:type==='json'?JSON.parse(value):value},
      put:async(key:string,value:string)=>{kv.set(key,value);effects.push('kv')},delete:async(key:string)=>kv.delete(key)},
    UPDATE_QUEUE:{send:async(value:any)=>{enqueued.push(value);effects.push('queue')}},
    ARTIFACTS:{put:async()=>{effects.push('r2')},delete:async()=>{effects.push('r2-delete')}},
    EVIDENCE_ARTIFACT_WRITER:{write:async()=>{effects.push('artifact-writer');return {status:'ready'}}},
    ML_CONTROLLER_URL:'https://never-network.invalid', ENVIRONMENT:'test'} as any
  const ctx={runDate:date,upstreamRunId:run,stageLeaseOwner:'lease-A',assertStageLease:async()=>{}}
  const authority=async()=>({allowed:true,runScope:'live_canonical' as const,reason:'fixture',queuedAt:'now',queuedTaipeiDate:date,nextSessionOpenUtc:null,liveEffectsAllowed:true,liveEffectsReason:'fixture'})
  const manager=()=>createPostVerifyTaskCheckpoints(env,{businessDate:date,canonicalRunId:run,leaseOwner:'lease-A',productionEligible:true,assertStageLease:ctx.assertStageLease})
  return {sqlite,env,ctx,authority,manager,root,enqueued,effects,queries:()=>queries,wakeChecks:()=>wakeChecks}
}
/** The timed-out producer's last step after it settles: the wake check, then (for a current root) the queue send. */
const WAKE_CHECK=/^SELECT 1 AS ok FROM pipeline_stage_runs\s+WHERE business_date=\? AND stage='post_verify_chain'/
/** Wait for a released late producer to finish. A fixed 10 ms sleep raced its async receipt digest when the suite ran
 * loaded (flaky 11/28); this waits for the wake check instead, bounded so a producer that never settles still fails. */
const lateProducerSettled=async(f:{wakeChecks:()=>number},before:number)=>{
  for(const end=Date.now()+5_000;f.wakeChecks()<=before;){
    if(Date.now()>end)throw new Error('late producer never reached its wake check')
    await new Promise(resolve=>setTimeout(resolve,1))
  }
  await new Promise(resolve=>setImmediate(resolve))
}
const success=(task:string):PostVerifyTaskResult=>({task,status:'success',summary:`${task} validated`,critical:true})

test('actual post-verify owner preserves order and reuses successful phases after a later failure',async()=>{
  const f=fixture(), calls:string[]=[]
  let fail=true
  const taskRunner=async(task:string)=>{calls.push(task);if(task==='strategy-multi-horizon-outcomes'&&fail)return {...success(task),status:'error' as const,summary:'injected'};return success(task)}
  await assert.rejects(runPostVerifyCallbackChain(f.env,f.ctx,{productionAuthority:f.authority,taskRunner}),/post_verify_chain_failed/)
  fail=false
  assert.equal(await runPostVerifyCallbackChain(f.env,f.ctx,{productionAuthority:f.authority,taskRunner}),'success')
  assert.equal(calls.filter(x=>x===tasks[0]).length,1)
  assert.equal(calls.filter(x=>x===tasks[1]).length,2)
  assert.deepEqual(calls.slice(2),tasks.slice(1))
  const before=calls.length
  await runPostVerifyCallbackChain(f.env,f.ctx,{productionAuthority:f.authority,taskRunner})
  assert.equal(calls.length,before)
  f.sqlite.close()
})

test('model-ic-rolling with no computed IC stays success with the attention summary and never stops the chain',async()=>{
  const f=fixture(), calls:string[]=[]
  const summary=summarizeRollingIc({n_rows_total:1,per_model_ic:{LightGBM:{status:'insufficient_samples',root_cause:'artifact_version_mismatch'}}},date)
  const taskRunner=async(task:string)=>{calls.push(task)
    return task==='model-ic-rolling'?{...success(task),status:classifySchedulerSummary(summary),summary}:success(task)}
  assert.equal(await runPostVerifyCallbackChain(f.env,f.ctx,{productionAuthority:f.authority,taskRunner}),'success')
  assert.deepEqual(calls,tasks)
  const receipt=f.sqlite.prepare(`SELECT state,receipt_json FROM post_verify_task_receipts_v1 WHERE json_extract(receipt_json,'$.task')=? LIMIT 1`).get('model-ic-rolling') as any
  assert.equal(receipt.state,'post_verify_task_v1:success')
  const result=JSON.parse(receipt.receipt_json).result
  assert.equal(result.status,'success')
  assert.match(result.summary,/computed=0\/1 attention=no_model_ic_computed ic_state=degraded root_causes=artifact_version_mismatch=1/)
  const chainLog=await f.env.KV.get(`scheduler:run:post-verify-chain:${date}`,'json')
  assert.equal(chainLog.status,'success')
  assert.match(chainLog.summary,/model-ic-rolling:success/)
  // Legacy nightly artifact-auto-promotion disabled (Wei 12/05 #8, board#842): design-disabled skip in live_canonical scope too.
  const promotion=await f.env.KV.get(`scheduler:run:artifact-auto-promotion:${date}`,'json')
  assert.equal(promotion.status,'skipped')
  assert.match(promotion.summary,/^disabled_by_design:r33_auto_promotion; artifact-auto-promotion does not run/)
  assert.doesNotMatch(promotion.summary,/live-canonical only/,'must not read as a should-have-run skip')
  assert.match(chainLog.summary,/artifact-auto-promotion:disabled_by_design/)
  // Daily report retired (Wei 12/3, DAILYREPORT-PAPER-COLS): design-disabled skip in live_canonical scope too.
  const dailyReport=await f.env.KV.get(`scheduler:run:daily-report:${date}`,'json')
  assert.equal(dailyReport.status,'skipped')
  assert.match(dailyReport.summary,/^disabled_by_design:daily_report_retired; daily-report does not run/)
  assert.match(chainLog.summary,/daily-report:disabled_by_design/)
  // Meta-learning shadow retired (Wei 12/13, board#656): design-disabled skip in live_canonical scope too, 0 queue enqueues.
  const metaShadow=await f.env.KV.get(`scheduler:run:meta-learning-shadow:${date}`,'json')
  assert.equal(metaShadow.status,'skipped')
  assert.match(metaShadow.summary,/^disabled_by_design:meta_learning_retired; meta-learning-shadow does not run/)
  assert.doesNotMatch(metaShadow.summary,/live-canonical only/,'must not read as a should-have-run skip')
  assert.match(chainLog.summary,/meta-learning-shadow:disabled_by_design/)
  assert.equal(f.enqueued.some((m:any)=>m?.type==='meta_learning_shadow_closure'),false)
  await runPostVerifyCallbackChain(f.env,f.ctx,{productionAuthority:f.authority,taskRunner})
  assert.deepEqual(calls,tasks,'the settled receipt is terminal: the rerun does not call the producer again')
  f.sqlite.close()
})

for(const failedTask of tasks) test(`actual owner injects settled failure at ${failedTask}; no prior work repeats`,async()=>{
  const f=fixture(), calls=new Map<string,number>()
  const taskRunner=async(task:string)=>{calls.set(task,(calls.get(task)??0)+1);return task===failedTask?{...success(task),status:'error' as const,summary:'injected terminal failure'}:success(task)}
  await runPostVerifyCallbackChain(f.env,f.ctx,{productionAuthority:f.authority,taskRunner}).catch(()=>{})
  await runPostVerifyCallbackChain(f.env,f.ctx,{productionAuthority:f.authority,taskRunner}).catch(()=>{})
  for(const task of tasks.slice(0,tasks.indexOf(failedTask))) assert.equal(calls.get(task),1,task)
  const receipt=f.sqlite.prepare(`SELECT state,receipt_json FROM post_verify_task_receipts_v1 WHERE json_extract(receipt_json,'$.task')=? LIMIT 1`).get(failedTask) as any
  assert.equal(receipt.state,'post_verify_task_v1:error')
  assert.equal(JSON.parse(receipt.receipt_json).result.status,'error')
  if(!POST_VERIFY_RETRY_SAFE_TASKS.includes(failedTask)) assert.equal(calls.get(failedTask),1,'non-idempotent failed phase must not blindly run again')
  f.sqlite.close()
})

test('LIVE-AUTH-B: the post-close window runs only the two live-effect tasks; promotion, adapt and GA stay historical',async()=>{
  assert.deepEqual([...POST_CLOSE_LIVE_EFFECT_TASKS],['paper-intraday-cache-clear','paper-active-postmarket'])
  const scopes=[
    {liveEffectsAllowed:true,skipped:['adapt','ga-shadow-daily']},
    {liveEffectsAllowed:false,skipped:['paper-intraday-cache-clear','adapt',
      'paper-active-postmarket','ga-shadow-daily']},
  ]
  for(const scope of scopes){
    const f=fixture(), calls:string[]=[]
    const taskRunner=async(task:string)=>{calls.push(task);return success(task)}
    const authority=async()=>({...await f.authority(),allowed:false,runScope:'historical_replay' as const,
      reason:'next_executable_session_opened_use_snapshot_only_repair',liveEffectsAllowed:scope.liveEffectsAllowed,
      liveEffectsReason:scope.liveEffectsAllowed?'post_close_next_session_window':'post_close_window_closed'})
    const fetched:string[]=[], realFetch=globalThis.fetch
    globalThis.fetch=(async(input:any)=>{fetched.push(String(input?.url??input));throw new Error('network_disabled_in_test')}) as any
    try{assert.equal(await runPostVerifyCallbackChain(f.env,f.ctx,{productionAuthority:authority,taskRunner}),'success')}
    finally{globalThis.fetch=realFetch}
    assert.deepEqual(calls,tasks.filter(task=>!scope.skipped.includes(task)))
    // Design-disabled (Wei 11/18): no promotion call, so no serving pointer write, and the receipt says so.
    assert.ok(!fetched.some(url=>url.includes('auto_promote')),fetched.join(','))
    const promotion=await f.env.KV.get(`scheduler:run:artifact-auto-promotion:${date}`,'json')
    assert.equal(promotion.status,'skipped')
    assert.match(promotion.summary,/^disabled_by_design:r33_auto_promotion; artifact-auto-promotion does not run/)
    assert.doesNotMatch(promotion.summary,/live-canonical only/,'must not read as a should-have-run skip')
    const adapt=await f.env.KV.get(`scheduler:run:adapt:${date}`,'json')
    assert.match(adapt.summary,/adapt is live-canonical only/,'other historical skips keep their attention summary')
    const chainLog=await f.env.KV.get(`scheduler:run:post-verify-chain:${date}`,'json')
    assert.match(chainLog.summary,/artifact-auto-promotion:disabled_by_design/)
    assert.match(chainLog.summary,/adapt:skipped/)
    // LinUCB retired (Wei 12/1): never handed to a producer, settled by a design-disabled skip in every scope.
    const linucb=await f.env.KV.get(`scheduler:run:linucb-reward-ledger:${date}`,'json')
    assert.equal(linucb.status,'skipped')
    assert.match(linucb.summary,/^disabled_by_design:linucb_retired; linucb-reward-ledger does not run/)
    assert.match(chainLog.summary,/linucb-reward-ledger:disabled_by_design/)
    // Obsidian sync retired (Wei 12/2, FG-11g): no controller call in any scope, settled by a design-disabled skip.
    assert.ok(!fetched.some(url=>url.includes('/obsidian/')),fetched.join(','))
    const obsidian=await f.env.KV.get(`scheduler:run:obsidian-sync:${date}`,'json')
    assert.equal(obsidian.status,'skipped')
    assert.match(obsidian.summary,/^disabled_by_design:obsidian_retired; obsidian-sync does not run/)
    assert.match(chainLog.summary,/obsidian-sync:disabled_by_design/)
    // Daily report retired (Wei 12/3, DAILYREPORT-PAPER-COLS): never handed to a producer, settled by a design-disabled skip in every scope.
    const dailyReport=await f.env.KV.get(`scheduler:run:daily-report:${date}`,'json')
    assert.equal(dailyReport.status,'skipped')
    assert.match(dailyReport.summary,/^disabled_by_design:daily_report_retired; daily-report does not run/)
    assert.doesNotMatch(dailyReport.summary,/live-canonical only/,'must not read as a should-have-run skip')
    assert.match(chainLog.summary,/daily-report:disabled_by_design/)
    // Meta-learning shadow retired (Wei 12/13, board#656): never handed to a producer, settled by a design-disabled skip in every scope.
    const metaShadow=await f.env.KV.get(`scheduler:run:meta-learning-shadow:${date}`,'json')
    assert.equal(metaShadow.status,'skipped')
    assert.match(metaShadow.summary,/^disabled_by_design:meta_learning_retired; meta-learning-shadow does not run/)
    assert.doesNotMatch(metaShadow.summary,/live-canonical only/,'must not read as a should-have-run skip')
    assert.match(chainLog.summary,/meta-learning-shadow:disabled_by_design/)
    assert.equal(f.enqueued.some((m:any)=>m?.type==='meta_learning_shadow_closure'),false)
    f.sqlite.close()
  }
})

test('EC-F: the chain yields after each heavy task it ran and the continuations resume from receipts',async()=>{
  const f=fixture(), calls:string[]=[]
  const taskRunner=async(task:string)=>{calls.push(task);return success(task)}
  const statuses:string[]=[]
  let ctx=f.ctx
  for(let hop=0;hop<6;hop++){
    const status=await runPostVerifyCallbackChain(f.env,ctx,{productionAuthority:f.authority,taskRunner,yieldAfterHeavyTask:true,hop})
    statuses.push(status)
    if(status!=='continue')break
    // As the queue consumer does: hand the lease back; the continuation delivery claims it under a new owner.
    assert.equal(await requeuePipelineStageFenced(f.env.OPS_DB,{businessDate:date,stage:'post_verify_chain',canonicalRunId:run,leaseOwner:ctx.stageLeaseOwner}),true)
    const owner=`lease-hop-${hop+1}`
    assert.ok(await claimPipelineStage(f.env.OPS_DB,{businessDate:date,stage:'post_verify_chain',canonicalRunId:run,ownerId:owner}))
    ctx={...ctx,stageLeaseOwner:owner}
  }
  assert.deepEqual(statuses,[...POST_VERIFY_HEAVY_TASKS.map(()=>'continue'),'success'])
  assert.deepEqual(calls,tasks)
  // A finished chain is all receipts: nothing heavy runs, so it neither yields nor repeats a producer.
  assert.equal(await runPostVerifyCallbackChain(f.env,ctx,{productionAuthority:f.authority,taskRunner,yieldAfterHeavyTask:true}),'success')
  assert.deepEqual(calls,tasks)
  f.sqlite.close()
})

test('EC-F: a heavy task served from its receipt does not yield; the next fresh heavy task does',async()=>{
  const f=fixture(), calls:string[]=[]
  const taskRunner=async(task:string)=>{calls.push(task);return success(task)}
  assert.equal(await runPostVerifyCallbackChain(f.env,f.ctx,{productionAuthority:f.authority,taskRunner,yieldAfterHeavyTask:true}),'continue')
  assert.equal(await runPostVerifyCallbackChain(f.env,f.ctx,{productionAuthority:f.authority,taskRunner,yieldAfterHeavyTask:true}),'continue')
  assert.deepEqual(calls,POST_VERIFY_HEAVY_TASKS.slice(0,2))
  // Without the yield (the test default) the rest of the chain finishes in one invocation.
  assert.equal(await runPostVerifyCallbackChain(f.env,f.ctx,{productionAuthority:f.authority,taskRunner}),'success')
  assert.deepEqual(calls,tasks)
  f.sqlite.close()
})

test('EC-F: a failing optional heavy task does not yield, so its rerun on every delivery cannot starve the tail',async()=>{
  const f=fixture(), calls:string[]=[]
  const taskRunner=async(task:string)=>{calls.push(task)
    return task==='strategy-evidence-metric-backfill'?{...success(task),status:'error' as const,summary:'injected'}:success(task)}
  const statuses:string[]=[]
  for(let hop=0;hop<6;hop++){
    const status=await runPostVerifyCallbackChain(f.env,f.ctx,{productionAuthority:f.authority,taskRunner,yieldAfterHeavyTask:true,hop})
    statuses.push(status)
    if(status!=='continue')break
  }
  assert.deepEqual(statuses,['continue','continue','continue','success'])
  assert.deepEqual(calls,tasks)
  f.sqlite.close()
})

test('EC-F: past the hop bound the chain finishes in one delivery instead of yielding again',async()=>{
  const f=fixture(), calls:string[]=[]
  const taskRunner=async(task:string)=>{calls.push(task);return success(task)}
  assert.equal(await runPostVerifyCallbackChain(f.env,f.ctx,{productionAuthority:f.authority,taskRunner,yieldAfterHeavyTask:true,hop:POST_VERIFY_MAX_HOPS}),'success')
  assert.deepEqual(calls,tasks)
  f.sqlite.close()
})

test('partial idempotent batch writes resume without replaying previous phase',async()=>{
  const f=fixture(), manager=await f.manager()
  await manager.run('before',async()=>success('before'))
  await assert.rejects(manager.run('projection',async env=>{
    await env.OPS_DB!.batch([env.OPS_DB!.prepare('INSERT INTO writes VALUES(?,?)').bind(1,'a')])
    throw new Error('partial write')
  },{retrySafe:true}),/partial write/)
  const result=await manager.run('projection',async env=>{
    await env.OPS_DB!.batch([env.OPS_DB!.prepare('INSERT OR REPLACE INTO writes VALUES(?,?)').bind(1,'a'),env.OPS_DB!.prepare('INSERT INTO writes VALUES(?,?)').bind(2,'b')])
    return success('projection')
  },{retrySafe:true})
  assert.equal(result.status,'success')
  assert.equal((f.sqlite.prepare('SELECT COUNT(*) n FROM writes').get() as any).n,2)
  f.sqlite.close()
})

test('timeout is unresolved until original producer settles; duplicate root cannot re-enter',async()=>{
  const f=fixture(), manager=await f.manager()
  let release!:(value:PostVerifyTaskResult)=>void
  const pending=new Promise<PostVerifyTaskResult>(resolve=>{release=resolve})
  await assert.rejects(manager.run('slow',async()=>pending,{timeoutMs:2}),/timeout_unsettled/)
  const second=await f.manager()
  let repeated=0
  await assert.rejects(second.run('slow',async()=>{repeated++;return success('slow')}),/unsettled_side_effect/)
  assert.equal(repeated,0)
  const wakeChecks=f.wakeChecks()
  release(success('slow'))
  await lateProducerSettled(f,wakeChecks)
  assert.equal(f.enqueued[0]?.runId,run)
  assert.equal((await second.run('slow',async()=>{repeated++;return success('slow')})).status,'success')
  assert.equal(repeated,0)
  f.sqlite.close()
})

test('lease loss fences DB/KV/R2/queue/controller writes while pending claim stays exclusive',async()=>{
  const f=fixture(), manager=await f.manager()
  let scope:any
  await manager.run('capture',async env=>{scope=env;return success('capture')})
  // Closed scope must also reject late detached writes.
  for(const effect of [()=>scope.DB.prepare('INSERT INTO writes VALUES(3,\'bad\')').run(),
    ()=>scope.KV.put('bad','bad'),()=>scope.ARTIFACTS.put('bad','bad'),()=>scope.UPDATE_QUEUE.send({}),
    ()=>scope.EVIDENCE_ARTIFACT_WRITER.write({}),
    ()=>controllerFetch(scope,'/mutation',{method:'POST'})]) await assert.rejects(effect,/task_closed/)
  assert.equal(f.effects.length,0)
  const next=await f.manager()
  await assert.rejects(next.run('lost',async env=>{
    f.sqlite.prepare("UPDATE pipeline_stage_runs SET lease_owner='other'").run()
    await env.DB.prepare('INSERT INTO writes VALUES(4,\'bad\')').run()
    return success('lost')
  }),/authority_lost/)
  assert.equal((f.sqlite.prepare('SELECT COUNT(*) n FROM writes').get() as any).n,0)
  f.sqlite.close()
})

test('claim statement atomically rejects a root change after the first authority read',async()=>{
  const f=fixture(), manager=await f.manager(), prepare=f.env.OPS_DB.prepare.bind(f.env.OPS_DB)
  let changed=false, starts=0
  f.env.OPS_DB.prepare=(sql:string)=>{
    if(!changed&&sql.startsWith('INSERT INTO post_verify_task_receipts_v1')){
      changed=true;f.root('root-between-check-and-claim','2026-10-16 05:00:00')
    }
    return prepare(sql)
  }
  await assert.rejects(manager.run('phase',async()=>{starts++;return success('phase')}),/unsettled_side_effect/)
  assert.equal(starts,0)
  f.sqlite.close()
})

test('actual owner timeout survives real stage error/lease clear and late original terminal completion',async()=>{
  const f=fixture(), calls:string[]=[]
  let finish!:(value:PostVerifyTaskResult)=>void
  const pending=new Promise<PostVerifyTaskResult>(resolve=>{finish=resolve})
  const actualLeaseGuard=async()=>{
    const row=f.sqlite.prepare("SELECT 1 ok FROM pipeline_stage_runs WHERE status='running' AND lease_owner='lease-A'").get()
    if(!row)throw new Error('pipeline_stage_lease_lost:fixture')
  }
  const ctx={...f.ctx,assertStageLease:actualLeaseGuard}
  const taskRunner=async(task:string)=>{calls.push(task);return task===tasks[0]?pending:success(task)}
  await assert.rejects(runPostVerifyCallbackChain(f.env,ctx,{productionAuthority:f.authority,taskRunner,taskTimeoutMs:2}),/timeout_unsettled/)
  assert.equal(await markPipelineStageFenced(f.env.OPS_DB,{businessDate:date,stage:'post_verify_chain',canonicalRunId:run,
    leaseOwner:'lease-A',status:'error',error:'outer timeout'}),true)
  const wakeChecks=f.wakeChecks()
  finish(success(tasks[0]))
  await lateProducerSettled(f,wakeChecks)
  assert.equal(f.enqueued[0]?.runId,run)
  f.sqlite.prepare("UPDATE pipeline_stage_runs SET status='queued' WHERE business_date=?").run(date)
  const claimed=await claimPipelineStage(f.env.OPS_DB,{businessDate:date,stage:'post_verify_chain',canonicalRunId:run,ownerId:'lease-A'})
  assert.ok(claimed)
  assert.equal(await runPostVerifyCallbackChain(f.env,ctx,{productionAuthority:f.authority,taskRunner}),'success')
  assert.equal(calls.filter(task=>task===tasks[0]).length,1,'original late-success producer must not repeat')
  f.sqlite.close()
})

test('same-date new root or new revision cannot reuse old successful receipt',async()=>{
  const f=fixture()
  await (await f.manager()).run('phase',async()=>success('phase'))
  f.root('root-B','2026-10-16 02:00:00')
  let reruns=0
  await (await f.manager()).run('phase',async()=>{reruns++;return success('phase')})
  f.env.CF_VERSION_METADATA={tag:'b'.repeat(40),id:'version-B',timestamp:'now'}
  await (await f.manager()).run('phase',async()=>{reruns++;return success('phase')})
  assert.equal(reruns,2)
  f.sqlite.close()
})

test('tampered stored checksum fails closed before another producer starts',async()=>{
  const f=fixture()
  await (await f.manager()).run('phase',async()=>success('phase'))
  f.sqlite.prepare("UPDATE post_verify_task_receipts_v1 SET receipt_json=json_set(receipt_json,'$.result.summary','forged')").run()
  await assert.rejects((await f.manager()).run('phase',async()=>success('phase')),/corrupt/)
  f.sqlite.close()
})

test('one batch adds one write-fence read rather than one per row',async()=>{
  const f=fixture(), manager=await f.manager()
  let cost=0
  await manager.run('batch',async env=>{
    const before=f.queries()
    await env.OPS_DB!.batch(Array.from({length:20},(_,i)=>env.OPS_DB!.prepare('INSERT INTO writes VALUES(?,?)').bind(i,String(i))))
    cost=f.queries()-before
    return success('batch')
  })
  assert.equal(cost,21,'20 producer writes + one batch authority check')
  f.sqlite.close()
})

test('LIVE-AUTH-B: an independent effect with an unknown outcome settles as a never-rerun error and blocks nothing',async()=>{
  const f=fixture(), manager=await f.manager()
  let calls=0
  const failed=await manager.run('paper-active-postmarket',async()=>{calls++;return {...success('paper-active-postmarket'),
    status:'error',critical:false,summary:'Controller HTTP 502: connection lost'}},{critical:false,independentEffect:true})
  assert.equal(failed.status,'error')
  assert.equal((f.sqlite.prepare('SELECT state FROM post_verify_task_receipts_v1').get() as any).state,'post_verify_task_v1:error')
  // A later task of the same date still claims; the settled error is replayed, never rerun.
  assert.equal((await manager.run('strategy-learning',async()=>success('strategy-learning'))).status,'success')
  const again=await f.manager()
  assert.equal((await again.run('paper-active-postmarket',async()=>{calls++;return success('paper-active-postmarket')},
    {critical:false,independentEffect:true})).status,'error')
  assert.equal(calls,1)
  // In the chain: a 5xx from a released task in the post-close window still reaches strategy-learning.
  const g=fixture(), seen:string[]=[]
  const authority=async()=>({...await g.authority(),allowed:false,runScope:'historical_replay' as const,
    reason:'next_executable_session_opened_use_snapshot_only_repair',liveEffectsAllowed:true,liveEffectsReason:'post_close_next_session_window'})
  const taskRunner=async(task:string)=>{seen.push(task);return ['paper-active-postmarket'].includes(task)
    ?{...success(task),status:'error' as const,summary:'Controller HTTP 504: timeout'}:success(task)}
  assert.equal(await runPostVerifyCallbackChain(g.env,g.ctx,{productionAuthority:authority,taskRunner}),'success')
  assert.equal(seen.at(-1),'strategy-learning')
  assert.equal((g.sqlite.prepare(`SELECT COUNT(*) n FROM post_verify_task_receipts_v1 WHERE state='post_verify_task_v1:uncertain'`).get() as any).n,0)
  f.sqlite.close(); g.sqlite.close()
})

test('unknown remote side effects stay uncertain across new root/revision and never redispatch',async()=>{
  const f=fixture(), manager=await f.manager()
  await manager.run('promotion',async()=>({...success('promotion'),status:'error',summary:'Controller HTTP 502: connection lost'}))
  const row=f.sqlite.prepare('SELECT state FROM post_verify_task_receipts_v1').get() as any
  assert.equal(row.state,'post_verify_task_v1:uncertain')
  f.root('new-root','2026-10-16 03:00:00')
  f.env.CF_VERSION_METADATA={tag:'c'.repeat(40),id:'version-C',timestamp:'now'}
  let repeats=0
  await assert.rejects((await f.manager()).run('promotion',async()=>{repeats++;return success('promotion')}),/unsettled_side_effect/)
  assert.equal(repeats,0)
  f.sqlite.close()
})

test('stale old-root producer cannot write new data or wake a new root',async()=>{
  const f=fixture(), manager=await f.manager()
  let release!:()=>void
  const gate=new Promise<void>(resolve=>{release=resolve})
  await assert.rejects(manager.run('old',async env=>{
    await gate
    await env.DB.prepare('INSERT INTO writes VALUES(9,\'stale\')').run()
    return success('old')
  },{timeoutMs:2}),/timeout_unsettled/)
  f.root('root-new','2026-10-16 04:00:00')
  const wakeChecks=f.wakeChecks()
  release()
  await lateProducerSettled(f,wakeChecks)
  assert.equal((f.sqlite.prepare('SELECT COUNT(*) n FROM writes').get() as any).n,0)
  assert.equal(f.enqueued.length,0)
  const old=f.sqlite.prepare('SELECT receipt_json FROM post_verify_task_receipts_v1').get() as any
  assert.equal(JSON.parse(old.receipt_json).identity.rootTicketId,'root-A')
  assert.equal(JSON.parse(old.receipt_json).result.status,'error')
  f.sqlite.close()
})

test('receipt write acknowledged late still reuses actual readback rather than repeating producer',async()=>{
  const f=fixture(), original=f.env.OPS_DB.prepare.bind(f.env.OPS_DB)
  let interrupted=true, calls=0
  f.env.OPS_DB.prepare=(sql:string)=>{
    const statement=original(sql)
    if(sql.startsWith('UPDATE post_verify_task_receipts_v1')){
      const first=statement.first.bind(statement)
      statement.first=async()=>{const result=await first();if(interrupted){interrupted=false;throw new Error('fixture response lost after durable write')}return result}
    }
    return statement
  }
  const manager=await f.manager()
  await assert.rejects(manager.run('persist',async()=>{calls++;return success('persist')}),/response lost/)
  const result=await (await f.manager()).run('persist',async()=>{calls++;return success('persist')})
  assert.equal(result.status,'success');assert.equal(calls,1)
  f.sqlite.close()
})

test('fresh artifact validator detects deletion and idempotent owner repairs actual output',async()=>{
  const f=fixture();let calls=0
  const produce=async(env:any)=>{calls++;await env.DB.prepare('INSERT OR REPLACE INTO writes VALUES(1,\'valid\')').run();return success('artifact')}
  const options={retrySafe:true,verifyResult:async()=>Boolean(f.sqlite.prepare("SELECT 1 FROM writes WHERE id=1 AND value='valid'").get())}
  await (await f.manager()).run('artifact',produce,options)
  f.sqlite.prepare('DELETE FROM writes').run()
  await (await f.manager()).run('artifact',produce,options)
  assert.equal(calls,2)
  assert.equal((f.sqlite.prepare('SELECT value FROM writes').get() as any).value,'valid')
  assert.equal((f.sqlite.prepare("SELECT COUNT(*) n FROM post_verify_task_receipts_v1 WHERE receipt_key LIKE '%:invalidated:%'").get() as any).n,1)
  f.sqlite.close()
})

test('unavailable readback does not invalidate receipt or allocate another producer',async()=>{
  const f=fixture();let calls=0
  const produce=async()=>{calls++;return success('artifact')}
  await (await f.manager()).run('artifact',produce)
  await assert.rejects((await f.manager()).run('artifact',produce,{retrySafe:true,verifyResult:async()=>{throw new Error('fixture readback network unavailable')}}),/network unavailable/)
  assert.equal(calls,1)
  assert.equal((f.sqlite.prepare('SELECT state FROM post_verify_task_receipts_v1').get() as any).state,'post_verify_task_v1:success')
  f.sqlite.close()
})

test('a later hop trusts a receipt settled within the fresh window and hop 0 re-verifies it (D1-OVL-C)',async()=>{
  const f=fixture();let calls=0,checks=0
  const produce=async()=>{calls++;return success('artifact')}
  const options={retrySafe:true,verifyResult:async()=>{checks++;return true}}
  const at=(hop:number)=>createPostVerifyTaskCheckpoints(f.env,{businessDate:date,canonicalRunId:run,leaseOwner:'lease-A',
    productionEligible:true,assertStageLease:async()=>{},hop})
  await (await at(0)).run('artifact',produce,options)
  assert.equal((await (await at(2)).run('artifact',produce,options)).status,'success')
  assert.equal(checks,0)
  await (await at(0)).run('artifact',produce,options)
  assert.equal(checks,1)
  // Past the window a later hop takes the full readback again.
  f.sqlite.prepare(`UPDATE post_verify_task_receipts_v1 SET updated_at=datetime('now',?)`).run(`-${POST_VERIFY_FRESH_RECEIPT_SECONDS+1} seconds`)
  await (await at(3)).run('artifact',produce,options)
  assert.equal(checks,2)
  assert.equal(calls,1)
  f.sqlite.close()
})

test('the fresh-receipt skip stays behind the identity and checksum checks',async()=>{
  const f=fixture();let checks=0
  const produce=async()=>success('artifact')
  const at=(hop:number)=>createPostVerifyTaskCheckpoints(f.env,{businessDate:date,canonicalRunId:run,leaseOwner:'lease-A',
    productionEligible:true,assertStageLease:async()=>{},hop})
  await (await at(0)).run('artifact',produce)
  f.sqlite.exec(`UPDATE post_verify_task_receipts_v1 SET receipt_json=json_set(receipt_json,'$.result.summary','tampered')`)
  await assert.rejects((await at(1)).run('artifact',produce,{verifyResult:async()=>{checks++;return true}}),/post_verify_checkpoint_corrupt:artifact/)
  assert.equal(checks,0)
  f.sqlite.close()
})

test('lost lease during awaited fresh verification cannot invalidate a new owners success alias',async()=>{
  const f=fixture();let calls=0
  const producer=async()=>{calls++;return success('artifact')}
  await (await f.manager()).run('artifact',producer)
  await assert.rejects((await f.manager()).run('artifact',producer,{retrySafe:true,verifyResult:async()=>{
    f.sqlite.exec("UPDATE pipeline_stage_runs SET lease_owner='lease-B'")
    return false
  }}),/authority_lost_during_invalidation/)
  assert.equal((f.sqlite.prepare("SELECT state FROM post_verify_task_receipts_v1 WHERE receipt_key NOT LIKE '%:invalidated:%'").get() as any).state,'post_verify_task_v1:success')
  const next=await createPostVerifyTaskCheckpoints(f.env,{businessDate:date,canonicalRunId:run,leaseOwner:'lease-B',
    productionEligible:true,assertStageLease:async()=>{}})
  await next.run('artifact',producer,{retrySafe:true,verifyResult:async()=>true})
  assert.equal(calls,1)
  f.sqlite.close()
})

test('five hundred D1 acknowledgements keep receipt bounded and finish success',async()=>{
  const f=fixture()
  await (await f.manager()).run('capacity',async env=>{
    await env.DB.batch(Array.from({length:500},(_,i)=>env.DB.prepare('INSERT INTO writes VALUES(?,?)').bind(i,String(i))))
    return {...success('capacity'),evidence:await postVerifyOwnerAckEvidence(env)}
  })
  const row=f.sqlite.prepare('SELECT state,receipt_json FROM post_verify_task_receipts_v1').get() as any
  assert.equal(row.state,'post_verify_task_v1:success')
  assert.ok(Buffer.byteLength(row.receipt_json)<4096)
  f.sqlite.close()
})

test('binary acknowledgement hashes actual bytes without JSON numeric-key expansion',async()=>{
  const first=new Uint8Array([1,2,3]),second=new Uint8Array([1,2,4])
  const a=await postVerifyAckDescriptor(first.buffer),b=await postVerifyAckDescriptor(first),c=await postVerifyAckDescriptor(second)
  assert.equal(a.content_sha256,b.content_sha256)
  assert.notEqual(a.content_sha256,c.content_sha256)
  assert.equal(a.byte_length,3)
  const large=await postVerifyAckDescriptor(new Uint8Array(8*1024*1024))
  assert.ok(JSON.stringify(large).length<200)
})

test('stream acknowledgements remain explicitly unverified and retain provider witness',async()=>{
  const stream=new ReadableStream({start(controller){controller.enqueue(new Uint8Array([1]));controller.close()}})
  const descriptor=await postVerifyAckDescriptor(stream)
  assert.equal(descriptor.kind,'stream');assert.equal(descriptor.content_sha256,null)
  assert.equal(descriptor.content_unverified,true);assert.equal(stream.locked,false)
  const f=fixture()
  f.env.ARTIFACTS.put=async(key:string)=>({key,etag:'provider-etag',size:1,checksums:{sha256:new Uint8Array([1,2]).buffer}})
  await (await f.manager()).run('stream',async env=>{
    await env.ARTIFACTS!.put('actual-key',stream)
    return {...success('stream'),evidence:await postVerifyOwnerAckEvidence(env)}
  })
  const proof=JSON.parse((f.sqlite.prepare('SELECT receipt_json FROM post_verify_task_receipts_v1').get() as any).receipt_json).result.evidence
  const witness=proof.owners.find((row:any)=>row.kind==='storage').owner
  assert.equal(witness.requires_artifact_readback,true)
  assert.equal(witness.provider_objects[0].key,'actual-key')
  assert.equal(witness.provider_objects[0].checksums.sha256.kind,'binary')
  f.sqlite.close()
})

test('confirmed optional artifact loss is visible error without replaying downstream side effects',async()=>{
  const f=fixture();let previousCalls=0,laterCalls=0
  let valid=true
  const first=async()=>{previousCalls++;return {...success('optional'),critical:false}}
  const last=async()=>{laterCalls++;return success('later')}
  const options={critical:false,verifyResult:async()=>valid}
  const a=await f.manager();await a.run('optional',first,options);await a.run('later',last)
  valid=false
  const b=await f.manager()
  const observed=await b.run('optional',first,options)
  assert.equal(observed.status,'error');assert.equal(observed.critical,false)
  await b.run('later',last)
  assert.equal(previousCalls,1);assert.equal(laterCalls,1)
  f.sqlite.close()
})

test('scoped report rejects failed provider delivery instead of recording a false ACK',async()=>{
  const f=fixture(),previous=globalThis.fetch
  f.env.DISCORD_WEBHOOK_URL='https://fixture-not-a-real-provider.invalid'
  globalThis.fetch=async()=>new Response('fixture unavailable',{status:503})
  try{
    await assert.rejects((await f.manager()).run('delivery',async env=>{
      await sendReportToChannels(env as any,[{description:'fixture'}],'fixture')
      return success('delivery')
    }),/HTTP503/)
    assert.equal((f.sqlite.prepare('SELECT state FROM post_verify_task_receipts_v1').get() as any).state,'post_verify_task_v1:uncertain')
  }finally{globalThis.fetch=previous;f.sqlite.close()}
})

test('Paper owner proof reads actual candidate/metric/audit rows and never repeats optional mutation',async()=>{
  const f=fixture(),previous=globalThis.fetch
  const ddl=readFileSync('domain-schemas/paper.sql','utf8')
  for(const table of ['paper_challenger_candidates','paper_challenger_daily_metrics','promotion_audit_events']){
    const definition=ddl.match(new RegExp(`CREATE TABLE IF NOT EXISTS ${table} \\([\\s\\S]*?\\n\\);`))
    assert.ok(definition);f.sqlite.exec(definition[0])
  }
  const report={generated_at:date+'T21:00:00Z',candidate_count:1,evaluated_count:1,real_trading_effect:'none',
    promotion_packets:[{candidate_id:'candidate-1',candidate_type:'fixture',current_state:'paper_active_challenger',decision:'hold',
      challenger_metrics:{paper_decision_count:4,hit_rate:0.5,regime_split_passed:true}}],
    audit_events:[{candidate_id:'candidate-1',decision:'hold',to_state:'paper_active_challenger',packet:{reason:'fixture'},real_trading_effect:'none'}]}
  let requests=0
  globalThis.fetch=async()=>{requests++;return Response.json(report)}
  const produce=async(env:any)=>{
    const response=await controllerFetch(env,'/paper_challenger/postmarket_report',{method:'POST',jsonBody:{run_date:date}})
    await recordPaperActivePostmarketReport(env,await response.json())
    const result=success('paper-active-postmarket')
    return {...result,critical:false,evidence:await capturePostVerifyOwnerEvidence(env,'paper-active-postmarket',date,result)}
  }
  const options={critical:false,verifyResult:(result:PostVerifyTaskResult)=>verifyPostVerifyOwnerEvidence(f.env,'paper-active-postmarket',date,result)}
  try{
    await (await f.manager()).run('paper-active-postmarket',produce,options)
    const prepare=f.env.OPS_DB.prepare.bind(f.env.OPS_DB)
    f.env.OPS_DB.prepare=(sql:string)=>{
      const statement=prepare(sql)
      if(sql.includes('FROM paper_challenger_candidates'))statement.all=async()=>({success:false,results:[]})
      return statement
    }
    await assert.rejects((await f.manager()).run('paper-active-postmarket',produce,options),/readback_failed/)
    assert.equal(requests,1)
    assert.equal((f.sqlite.prepare('SELECT state FROM post_verify_task_receipts_v1').get() as any).state,'post_verify_task_v1:success')
    f.env.OPS_DB.prepare=prepare
    f.sqlite.exec("DELETE FROM paper_challenger_daily_metrics")
    const observed=await (await f.manager()).run('paper-active-postmarket',produce,options)
    assert.equal(observed.status,'error');assert.equal(observed.critical,false)
    assert.equal(requests,1)
  }finally{globalThis.fetch=previous;f.sqlite.close()}
})

test('Paper fresh proof handles 120 candidates with bounded D1 parameter pages',async()=>{
  const f=fixture(),previous=globalThis.fetch
  const ddl=readFileSync('domain-schemas/paper.sql','utf8')
  for(const table of ['paper_challenger_candidates','paper_challenger_daily_metrics','promotion_audit_events'])
    f.sqlite.exec(ddl.match(new RegExp(`CREATE TABLE IF NOT EXISTS ${table} \\([\\s\\S]*?\\n\\);`))![0])
  const report={generated_at:date+'T21:00:00Z',candidate_count:120,evaluated_count:120,real_trading_effect:'none',audit_events:[],
    promotion_packets:Array.from({length:120},(_,i)=>({candidate_id:`candidate-${i.toString().padStart(3,'0')}`,candidate_type:'fixture',
      current_state:'paper_active_challenger',decision:'hold',challenger_metrics:{paper_decision_count:4,hit_rate:0.5}}))}
  globalThis.fetch=async()=>Response.json(report)
  let maxReadBindings=0
  const prepare=f.env.OPS_DB.prepare.bind(f.env.OPS_DB)
  f.env.OPS_DB.prepare=(sql:string)=>{
    const statement=prepare(sql),bind=statement.bind.bind(statement)
    statement.bind=(...args:any[])=>{if(sql.includes(' IN ('))maxReadBindings=Math.max(maxReadBindings,args.length);return bind(...args)}
    return statement
  }
  try{
    await (await f.manager()).run('paper-active-postmarket',async env=>{
      const response=await controllerFetch(env,'/paper_challenger/postmarket_report',{method:'POST',jsonBody:{run_date:date}})
      await recordPaperActivePostmarketReport(env,await response.json())
      const result=success('paper-active-postmarket')
      return {...result,evidence:await capturePostVerifyOwnerEvidence(env,'paper-active-postmarket',date,result)}
    })
    assert.ok(maxReadBindings<=65)
    const result=JSON.parse((f.sqlite.prepare('SELECT receipt_json FROM post_verify_task_receipts_v1').get() as any).receipt_json).result
    assert.equal(result.evidence.paper.candidateCount,120)
    assert.equal(await verifyPostVerifyOwnerEvidence(f.env,'paper-active-postmarket',date,result),true)
  }finally{globalThis.fetch=previous;f.sqlite.close()}
})

test('Obsidian sync retired (FG-11g): obsidian-sync has no post-verify owner evidence adapter any more',async()=>{
  const f=fixture()
  try{
    // The task left the chain on 12/2; a success claimed for it cannot be captured as an owner operation.
    await assert.rejects(capturePostVerifyOwnerEvidence(f.env,'obsidian-sync',date,success('obsidian-sync')),
      /post_verify_owner_evidence_adapter_missing:obsidian-sync/)
  }finally{f.sqlite.close()}
})

test('Daily report retired (Wei 12/3, DAILYREPORT-PAPER-COLS): daily-report has no post-verify owner evidence adapter any more',async()=>{
  const f=fixture()
  try{
    // The task left the chain on 12/3; a success claimed for it cannot be captured as an owner operation.
    await assert.rejects(capturePostVerifyOwnerEvidence(f.env,'daily-report',date,success('daily-report')),
      /post_verify_owner_evidence_adapter_missing:daily-report/)
  }finally{f.sqlite.close()}
})

test('unrecordable result closes its claim as ERROR before failing instead of leaving it running',async()=>{
  const f=fixture(), manager=await f.manager()
  await assert.rejects(manager.run('huge',async()=>({...success('huge'),evidence:{blob:'x'.repeat(40_000)}}),{retrySafe:true}),/receipt_too_large/)
  const row=f.sqlite.prepare('SELECT state,receipt_json FROM post_verify_task_receipts_v1').get() as any
  assert.equal(row.state,'post_verify_task_v1:error')
  assert.match(JSON.parse(row.receipt_json).result.summary,/receipt_too_large:huge; original_status=success/)
  await assert.rejects(manager.run('bigint',async()=>({...success('bigint'),evidence:{n:1n}})),/BigInt/)
  await assert.rejects(manager.run('thrown',async()=>{throw new Error('y'.repeat(40_000))}),/receipt_too_large/)
  assert.equal((f.sqlite.prepare("SELECT COUNT(*) n FROM post_verify_task_receipts_v1 WHERE state='post_verify_task_v1:running'").get() as any).n,0)
  assert.equal((f.sqlite.prepare("SELECT COUNT(*) n FROM post_verify_task_receipts_v1 WHERE state='post_verify_task_v1:error'").get() as any).n,3)
  // The date is not blocked: the idempotent task runs again under the same lease.
  assert.equal((await (await f.manager()).run('huge',async()=>success('huge'),{retrySafe:true})).status,'success')
  f.sqlite.close()
})

const takeover=async(f:ReturnType<typeof fixture>,owner:string)=>{
  f.sqlite.prepare("UPDATE pipeline_stage_runs SET lease_expires_at='2000-01-01 00:00:00'").run()
  assert.ok(await claimPipelineStage(f.env.OPS_DB,{businessDate:date,stage:'post_verify_chain',canonicalRunId:run,ownerId:owner}))
  return createPostVerifyTaskCheckpoints(f.env,{businessDate:date,canonicalRunId:run,leaseOwner:owner,productionEligible:true,assertStageLease:async()=>{}})
}

test('expired stage lease reclaims an idempotent running receipt; the stale producer stays fenced',async()=>{
  const f=fixture();let calls=0
  let release!:()=>void
  const gate=new Promise<void>(resolve=>{release=resolve})
  await assert.rejects((await f.manager()).run('projection',async env=>{
    calls++;await gate
    await env.DB.prepare("INSERT INTO writes VALUES(1,'stale')").run()
    return success('projection')
  },{retrySafe:true,timeoutMs:2}),/timeout_unsettled/)
  // Same live lease: the claim may still be in flight, so nothing is reclaimed.
  await assert.rejects((await f.manager()).run('projection',async()=>{calls++;return success('projection')},{retrySafe:true}),/unsettled_side_effect/)
  assert.equal(calls,1)
  const next=await takeover(f,'lease-B')
  const result=await next.run('projection',async env=>{
    calls++;await env.DB.prepare("INSERT INTO writes VALUES(2,'fresh')").run();return success('projection')
  },{retrySafe:true})
  assert.equal(result.status,'success');assert.equal(calls,2)
  const wakeChecks=f.wakeChecks()
  release()
  await lateProducerSettled(f,wakeChecks)
  assert.deepEqual(f.sqlite.prepare('SELECT id FROM writes').all().map((row:any)=>row.id),[2])
  assert.equal((f.sqlite.prepare('SELECT state FROM post_verify_task_receipts_v1').get() as any).state,'post_verify_task_v1:success')
  f.sqlite.close()
})

test('unexpired stage lease cannot be taken over, so its running receipt is never reclaimed',async()=>{
  const f=fixture();let calls=0
  await assert.rejects((await f.manager()).run('projection',async()=>{calls++;return new Promise<PostVerifyTaskResult>(()=>{})},
    {retrySafe:true,timeoutMs:2}),/timeout_unsettled/)
  assert.equal(await claimPipelineStage(f.env.OPS_DB,{businessDate:date,stage:'post_verify_chain',canonicalRunId:run,ownerId:'lease-B'}),null)
  const other=await createPostVerifyTaskCheckpoints(f.env,{businessDate:date,canonicalRunId:run,leaseOwner:'lease-B',productionEligible:true,assertStageLease:async()=>{}})
  await assert.rejects(other.run('projection',async()=>{calls++;return success('projection')},{retrySafe:true}),/authority_lost/)
  assert.equal(calls,1)
  assert.equal((f.sqlite.prepare('SELECT state FROM post_verify_task_receipts_v1').get() as any).state,'post_verify_task_v1:running')
  f.sqlite.close()
})

test('expired lease keeps a non-idempotent running receipt blocked and names it',async()=>{
  const f=fixture();let calls=0
  await assert.rejects((await f.manager()).run('promotion',async()=>{calls++;return new Promise<PostVerifyTaskResult>(()=>{})},{timeoutMs:2}),/timeout_unsettled/)
  const next=await takeover(f,'lease-B')
  await assert.rejects(next.run('promotion',async()=>{calls++;return success('promotion')}),/unsettled_side_effect:promotion:expired_lease_requires_reconciliation:promotion/)
  await assert.rejects(next.run('projection',async()=>{calls++;return success('projection')},{retrySafe:true}),/expired_lease_requires_reconciliation:promotion/)
  assert.equal(calls,1)
  assert.equal((f.sqlite.prepare('SELECT state FROM post_verify_task_receipts_v1').get() as any).state,'post_verify_task_v1:running')
  f.sqlite.close()
})

test('LIVE-AUTH-B: an expired independent-effect claim settles as a never-rerun error for the same task and unblocks the date',async()=>{
  const f=fixture();let calls=0
  // paper-active-postmarket hangs on an untimed controller call past the checkpoint timeout and its invocation dies.
  await assert.rejects((await f.manager()).run('paper-active-postmarket',async()=>{calls++;return new Promise<PostVerifyTaskResult>(()=>{})},
    {timeoutMs:2,critical:false,independentEffect:true}),/timeout_unsettled/)
  const next=await takeover(f,'lease-B')
  const settled=await next.run('paper-active-postmarket',async()=>{calls++;return success('paper-active-postmarket')},{critical:false,independentEffect:true})
  assert.equal(settled.status,'error');assert.match(settled.summary,/lease_expired_reclaimed:paper-active-postmarket/)
  // Replayed, never rerun: it must stay optional or the chain fails the date on every delivery.
  assert.equal(settled.critical,false)
  assert.equal(calls,1,'the postmarket report is not rerun')
  assert.equal((await next.run('strategy-learning',async()=>{calls++;return success('strategy-learning')})).status,'success')
  assert.equal(calls,2)
  assert.deepEqual(f.sqlite.prepare('SELECT state FROM post_verify_task_receipts_v1 ORDER BY state').all().map((row:any)=>row.state),
    ['post_verify_task_v1:error','post_verify_task_v1:success'])
  f.sqlite.close()
})

test('LIVE-AUTH-B: in the chain a paper-active-postmarket claim left by a dead invocation is replayed as optional and the date succeeds',async()=>{
  const f=fixture(), seen:string[]=[]
  const authority=async()=>({...await f.authority(),allowed:false,runScope:'historical_replay' as const,
    reason:'next_executable_session_opened_use_snapshot_only_repair',liveEffectsAllowed:true,liveEffectsReason:'post_close_next_session_window'})
  let hang=true
  const taskRunner=async(task:string)=>{seen.push(task)
    return task==='paper-active-postmarket'&&hang?new Promise<PostVerifyTaskResult>(()=>{}):success(task)}
  // Earlier tasks settle immediately; the budget only has to expire on the hanging paper-active-postmarket.
  await assert.rejects(runPostVerifyCallbackChain(f.env,f.ctx,{productionAuthority:authority,taskRunner,taskTimeoutMs:200}),
    /timeout_unsettled:paper-active-postmarket/)
  hang=false
  await takeover(f,'lease-B')
  const next={...f.ctx,stageLeaseOwner:'lease-B'}
  // Replays settle immediately; a 5 ms budget times out under a loaded CI runner.
  assert.equal(await runPostVerifyCallbackChain(f.env,next,{productionAuthority:authority,taskRunner,taskTimeoutMs:10_000}),'success')
  assert.equal(seen.filter(task=>task==='paper-active-postmarket').length,1,'the postmarket report is not rerun')
  assert.equal(seen.at(-1),'strategy-learning')
  // A further delivery replays the same settled receipts and still succeeds.
  assert.equal(await runPostVerifyCallbackChain(f.env,next,{productionAuthority:authority,taskRunner,taskTimeoutMs:10_000}),'success')
  assert.equal(seen.filter(task=>task==='paper-active-postmarket').length,1)
  f.sqlite.close()
})

test('LIVE-AUTH-B: a later task closes an expired independent-effect claim; the same claim without the flag still blocks',async()=>{
  const f=fixture();let calls=0
  await assert.rejects((await f.manager()).run('paper-active-postmarket',async()=>{calls++;return new Promise<PostVerifyTaskResult>(()=>{})},
    {timeoutMs:2,critical:false,independentEffect:true}),/timeout_unsettled/)
  // An unflagged claim (an earlier revision, or a gated task) keeps requiring reconciliation.
  f.sqlite.prepare("UPDATE post_verify_task_receipts_v1 SET receipt_json=json_remove(receipt_json,'$.independentEffect')").run()
  const unflagged=f.sqlite.prepare('SELECT receipt_json FROM post_verify_task_receipts_v1').get() as any
  const blocked=await takeover(f,'lease-B')
  await assert.rejects(blocked.run('strategy-learning',async()=>{calls++;return success('strategy-learning')}),
    /expired_lease_requires_reconciliation:paper-active-postmarket/)
  f.sqlite.prepare('UPDATE post_verify_task_receipts_v1 SET receipt_json=?').run(
    JSON.stringify({...JSON.parse(unflagged.receipt_json),independentEffect:true}))
  const next=await takeover(f,'lease-C')
  assert.equal((await next.run('strategy-learning',async()=>{calls++;return success('strategy-learning')})).status,'success')
  assert.equal(calls,2)
  f.sqlite.close()
})

test('legacy running receipt from an older revision is reclaimed by the same idempotent task under a new lease',async()=>{
  const f=fixture();let calls=0
  await assert.rejects((await f.manager()).run(tasks[0],async()=>{calls++;return new Promise<PostVerifyTaskResult>(()=>{})},
    {retrySafe:true,timeoutMs:2}),/timeout_unsettled/)
  // Receipts claimed before this change carry no retrySafe flag.
  f.sqlite.prepare("UPDATE post_verify_task_receipts_v1 SET receipt_json=json_remove(receipt_json,'$.retrySafe')").run()
  const stale=f.sqlite.prepare('SELECT receipt_key FROM post_verify_task_receipts_v1').get() as any
  f.env.CF_VERSION_METADATA={tag:'d'.repeat(40),id:'version-D',timestamp:'now'}
  const next=await takeover(f,'lease-B')
  assert.equal((await next.run(tasks[0],async()=>{calls++;return success(tasks[0])},{retrySafe:true})).status,'success')
  assert.equal(calls,2)
  const closed=f.sqlite.prepare('SELECT state,receipt_json FROM post_verify_task_receipts_v1 WHERE receipt_key=?').get(stale.receipt_key) as any
  assert.equal(closed.state,'post_verify_task_v1:error')
  assert.match(JSON.parse(closed.receipt_json).result.summary,/lease_expired_reclaimed/)
  // The closed receipt keeps a valid checksum for its own identity.
  f.env.CF_VERSION_METADATA={tag:source,id:'version-A',timestamp:'now'}
  const own=await createPostVerifyTaskCheckpoints(f.env,{businessDate:date,canonicalRunId:run,leaseOwner:'lease-B',productionEligible:true,assertStageLease:async()=>{}})
  assert.equal((await own.run(tasks[0],async()=>{calls++;return success(tasks[0])},{retrySafe:true})).status,'success')
  assert.equal(calls,3)
  f.sqlite.close()
})

test('NEW-1030-22: a legacy running receipt of a retry-safe task is reclaimed across tasks after its lease expires',async()=>{
  const f=fixture();let calls=0
  // 10/28 shape: a pre-flag outcomes claim died with its invocation and stays running.
  await assert.rejects((await f.manager()).run('strategy-multi-horizon-outcomes',async()=>{calls++;return new Promise<PostVerifyTaskResult>(()=>{})},
    {retrySafe:true,timeoutMs:2}),/timeout_unsettled/)
  f.sqlite.prepare("UPDATE post_verify_task_receipts_v1 SET receipt_json=json_remove(receipt_json,'$.retrySafe')").run()
  const stale=f.sqlite.prepare('SELECT receipt_key FROM post_verify_task_receipts_v1').get() as any
  f.env.CF_VERSION_METADATA={tag:'d'.repeat(40),id:'version-D',timestamp:'now'}
  const next=await takeover(f,'lease-B')
  // The new revision starts with projection, a different task: it closes the legacy claim and runs.
  assert.equal((await next.run('price-horizon-projection',async()=>{calls++;return success('price-horizon-projection')},{retrySafe:true})).status,'success')
  assert.equal(calls,2)
  const closed=f.sqlite.prepare('SELECT state,receipt_json FROM post_verify_task_receipts_v1 WHERE receipt_key=?').get(stale.receipt_key) as any
  assert.equal(closed.state,'post_verify_task_v1:error')
  assert.match(JSON.parse(closed.receipt_json).result.summary,/lease_expired_reclaimed:strategy-multi-horizon-outcomes/)
  f.sqlite.close()
})

test('NEW-1030-22 counter: a legacy running receipt of a task outside the retry-safe list still requires reconciliation',async()=>{
  const f=fixture();let calls=0
  await assert.rejects((await f.manager()).run('adapt',async()=>{calls++;return new Promise<PostVerifyTaskResult>(()=>{})},{timeoutMs:2}),/timeout_unsettled/)
  f.sqlite.prepare("UPDATE post_verify_task_receipts_v1 SET receipt_json=json_remove(receipt_json,'$.retrySafe')").run()
  const next=await takeover(f,'lease-B')
  await assert.rejects(next.run('price-horizon-projection',async()=>{calls++;return success('price-horizon-projection')},{retrySafe:true}),
    /unsettled_side_effect:price-horizon-projection:expired_lease_requires_reconciliation:adapt/)
  await assert.rejects(next.run('adapt',async()=>{calls++;return success('adapt')}),/expired_lease_requires_reconciliation:adapt/)
  assert.equal(calls,1)
  assert.equal((f.sqlite.prepare('SELECT state FROM post_verify_task_receipts_v1').get() as any).state,'post_verify_task_v1:running')
  f.sqlite.close()
})

test('EC-F: the 11/2 claim (strategy-evidence-current stored as retrySafe:false by an earlier revision) no longer blocks the next revision',async()=>{
  const f=fixture();let calls=0
  await assert.rejects((await f.manager()).run('strategy-evidence-current',async()=>{calls++;return new Promise<PostVerifyTaskResult>(()=>{})},
    {timeoutMs:2}),/timeout_unsettled/)
  const stored=f.sqlite.prepare('SELECT receipt_key,receipt_json FROM post_verify_task_receipts_v1').get() as any
  assert.equal(JSON.parse(stored.receipt_json).retrySafe,false)
  // The fix ships as a new version, so the next delivery has a new identity and starts at projection.
  f.env.CF_VERSION_METADATA={tag:'d'.repeat(40),id:'version-D',timestamp:'now'}
  const next=await takeover(f,'lease-B')
  assert.equal((await next.run('price-horizon-projection',async()=>{calls++;return success('price-horizon-projection')},{retrySafe:true})).status,'success')
  assert.equal(calls,2)
  const closed=f.sqlite.prepare('SELECT state,receipt_json FROM post_verify_task_receipts_v1 WHERE receipt_key=?').get(stored.receipt_key) as any
  assert.equal(closed.state,'post_verify_task_v1:error')
  assert.match(JSON.parse(closed.receipt_json).result.summary,/lease_expired_reclaimed:strategy-evidence-current/)
  f.sqlite.close()
})

test('NEW-1030-22: a settled receipt with v1 label evidence no longer verifies, so the retry-safe producer reruns once',async()=>{
  const f=fixture();let calls=0
  const legacyEvidence={schema:'post-verify-label-evidence-v1',checksum:'0'.repeat(64),input:{businessDate:date,canonicalRunId:run}}
  const verifyResult=(result:PostVerifyTaskResult)=>verifyPostVerifyLabelEvidence(f.env,result.evidence)
  const produce=async()=>{calls++;return {...success('price-horizon-projection'),evidence:calls===1?legacyEvidence:{schema:'fresh'}}}
  assert.equal((await (await f.manager()).run('price-horizon-projection',produce,{retrySafe:true,verifyResult})).status,'success')
  assert.equal(calls,1)
  // The next attempt re-reads the stored v1 proof: superseded, so the idempotent producer runs again.
  assert.equal((await (await f.manager()).run('price-horizon-projection',produce,{retrySafe:true,verifyResult})).status,'success')
  assert.equal(calls,2)
  assert.ok(f.sqlite.prepare("SELECT 1 FROM post_verify_task_receipts_v1 WHERE receipt_key LIKE '%:invalidated:%'").get(),'the v1 success receipt is preserved')
  // Counter: a task that is not retry-safe never reruns on a superseded proof; it asks for reconciliation.
  const g=fixture();let other=0
  const once=async()=>{other++;return {...success('model-ic-rolling'),evidence:legacyEvidence}}
  const check=(result:PostVerifyTaskResult)=>verifyPostVerifyLabelEvidence(g.env,result.evidence)
  await (await g.manager()).run('model-ic-rolling',once,{verifyResult:check})
  await assert.rejects((await g.manager()).run('model-ic-rolling',once,{verifyResult:check}),/artifact_changed_requires_reconciliation:model-ic-rolling/)
  assert.equal(other,1)
  f.sqlite.close();g.sqlite.close()
})

test('NEW-1030-22 operator CAS closes a dead running receipt exactly like the lease reclaim; a live owner is skipped',async()=>{
  const f=fixture();let calls=0
  await assert.rejects((await f.manager()).run('strategy-multi-horizon-outcomes',async()=>{calls++;return new Promise<PostVerifyTaskResult>(()=>{})},
    {retrySafe:true,timeoutMs:2}),/timeout_unsettled/)
  f.sqlite.prepare("UPDATE post_verify_task_receipts_v1 SET receipt_json=json_remove(receipt_json,'$.retrySafe')").run()
  const receipts=f.sqlite.prepare('SELECT receipt_key,state,business_date,receipt_json FROM post_verify_task_receipts_v1').all() as any[]
  // Counter: a post-verify run of the date (its owner or another) holds a live lease -> no statement.
  const live=await reconcileStatements(receipts,[{business_date:date,status:'running',lease_owner:'lease-other',lease_live:1}])
  assert.equal(live.statements.length,0);assert.match(String(live.report[0].action),/lease is live/)
  // The SQL guard itself refuses while the stage lease is live, even if the dump was stale.
  const stale=await reconcileStatements(receipts,[{business_date:date,status:'running',lease_owner:'lease-A',lease_live:0}])
  assert.deepEqual(f.sqlite.prepare(stale.statements[0]).all(),[])
  f.sqlite.prepare("UPDATE pipeline_stage_runs SET lease_expires_at='2000-01-01 00:00:00'").run()
  const dead=await reconcileStatements(receipts,[{business_date:date,status:'running',lease_owner:'lease-A',lease_live:0}])
  assert.equal(dead.statements.length,1);assert.equal(dead.report[0].retry_safe,'legacy')
  assert.deepEqual(f.sqlite.prepare(dead.statements[0]).all().map((row:any)=>row.receipt_key),[receipts[0].receipt_key])
  // The CAS is exact: running it again changes nothing.
  assert.deepEqual(f.sqlite.prepare(dead.statements[0]).all(),[])
  const closed=f.sqlite.prepare('SELECT state,receipt_json FROM post_verify_task_receipts_v1').get() as any
  assert.equal(closed.state,'post_verify_task_v1:error')
  // The closed receipt is valid for the checkpoint: the retry-safe task runs again under a new lease.
  const next=await takeover(f,'lease-B')
  assert.equal((await next.run('strategy-multi-horizon-outcomes',async()=>{calls++;return success('strategy-multi-horizon-outcomes')},{retrySafe:true})).status,'success')
  assert.equal(calls,2)
  // An uncertain receipt blocks its task too: reported, never closed by the operator CAS.
  const uncertain=await reconcileStatements([{...receipts[0],state:'post_verify_task_v1:uncertain'}],[{business_date:date,status:'running',lease_owner:'lease-A',lease_live:0}])
  assert.equal(uncertain.statements.length,0);assert.match(String(uncertain.report[0].action),/uncertain/)
  assert.equal(uncertain.report[0].task,'strategy-multi-horizon-outcomes')
  // Counter: a running receipt of a task that is not retry-safe (legacy 'adapt', or flagged false) gets no statement.
  for(const [task,flag] of [['adapt',undefined],['adapt',false]] as const){
    const g=fixture()
    await assert.rejects((await g.manager()).run(task,async()=>new Promise<PostVerifyTaskResult>(()=>{}),{timeoutMs:2}),/timeout_unsettled/)
    g.sqlite.prepare(flag===undefined?"UPDATE post_verify_task_receipts_v1 SET receipt_json=json_remove(receipt_json,'$.retrySafe')"
      :"UPDATE post_verify_task_receipts_v1 SET receipt_json=json_set(receipt_json,'$.retrySafe',json('false'))").run()
    const rows=g.sqlite.prepare('SELECT receipt_key,state,business_date,receipt_json FROM post_verify_task_receipts_v1').all() as any[]
    const out=await reconcileStatements(rows,[{business_date:date,status:'running',lease_owner:'lease-A',lease_live:0}])
    assert.equal(out.statements.length,0,task);assert.match(String(out.report[0].action),/not retry-safe/)
    g.sqlite.close()
  }
  f.sqlite.close()
})

const dumpRows=(f:ReturnType<typeof fixture>)=>f.sqlite.prepare(`SELECT receipt_key,state,business_date,receipt_json FROM post_verify_task_receipts_v1
  WHERE state IN ('post_verify_task_v1:running','post_verify_task_v1:uncertain')`).all() as any[]
const deadStage=[{business_date:date,status:'running',lease_owner:'lease-A',lease_live:0}]

// EC-F: an uncertain receipt (HTTP 5xx from a non-retry-safe producer, 11/10 model-ic-rolling) or a dead running claim of a
// task outside the retry-safe list stays blocked until the operator records a verdict.
for(const origin of ['uncertain','running'] as const) test(`EC-F: operator verdicts settle a ${origin} non-retry-safe receipt`,async()=>{
  for(const verdict of ['no-effect','keep-error'] as const){
    const f=fixture();let calls=0
    if(origin==='uncertain')await (await f.manager()).run('promotion',async()=>{calls++;return {...success('promotion'),status:'error',summary:'Controller HTTP 500: Internal Server Error'}})
    else await assert.rejects((await f.manager()).run('promotion',async()=>{calls++;return new Promise<PostVerifyTaskResult>(()=>{})},{timeoutMs:2}),/timeout_unsettled/)
    const rows=dumpRows(f)
    assert.equal(rows.length,1);assert.equal(rows[0].state,`post_verify_task_v1:${origin}`)
    const verdicts=[{receipt_key:rows[0].receipt_key,verdict,reason:'controller wrote no rows for 2026-10-16',
      ...(origin==='running'&&verdict==='keep-error'?{critical:true}:{})}]
    // Without a verdict the dump only reports it.
    const plain=await reconcileStatements(rows,deadStage)
    assert.equal(plain.statements.length,0);assert.match(String(plain.report[0].action),/verdict/)
    // Counter: a live post-verify lease of the date gets no statement, and a stale dump's SQL changes nothing.
    const live=await reconcileStatements(rows,[{...deadStage[0],lease_live:1}],verdicts,'20261115')
    assert.equal(live.statements.length,0);assert.match(String(live.report[0].action),/lease is live/)
    const stale=await reconcileStatements(rows,deadStage,verdicts,'20261115')
    assert.equal(stale.statements.length,1)
    assert.deepEqual(f.sqlite.prepare(stale.statements[0]).all(),[])
    f.sqlite.prepare("UPDATE pipeline_stage_runs SET lease_expires_at='2000-01-01 00:00:00'").run()
    assert.deepEqual(f.sqlite.prepare(stale.statements[0]).all().map((row:any)=>row.receipt_key),
      [verdict==='no-effect'?stale.report[0].archive_key:rows[0].receipt_key])
    // The CAS is exact: running it again changes nothing.
    assert.deepEqual(f.sqlite.prepare(stale.statements[0]).all(),[])
    const settled=f.sqlite.prepare('SELECT receipt_key,state,receipt_json FROM post_verify_task_receipts_v1').all() as any[]
    assert.equal(settled.length,1);assert.equal(settled[0].state,'post_verify_task_v1:error')
    assert.equal(settled[0].receipt_key===rows[0].receipt_key,verdict==='keep-error')
    assert.match(JSON.parse(settled[0].receipt_json).result.summary,
      new RegExp(`^post_verify_operator_settled_${verdict.replace('-','_')}:promotion:controller wrote no rows`))
    // The settled receipt is valid for the checkpoint under the next lease.
    const next=await takeover(f,'lease-B'), before=calls
    const again=await next.run('promotion',async()=>{calls++;return success('promotion')})
    if(verdict==='no-effect'){assert.equal(again.status,'success');assert.equal(calls,before+1)}
    else{assert.equal(again.status,'error');assert.equal(calls,before);assert.match(again.summary,/operator_settled_keep_error/)}
    // Either way the date is no longer blocked: the next task claims and runs.
    assert.equal((await next.run('report',async()=>{calls++;return success('report')})).status,'success')
    f.sqlite.close()
  }
})

test('EC-F counter: an invalid verdict fails the whole batch instead of emitting partial SQL',async()=>{
  const f=fixture()
  await (await f.manager()).run('promotion',async()=>({...success('promotion'),status:'error',summary:'Controller HTTP 502: connection lost'}))
  const g=fixture()
  await assert.rejects((await g.manager()).run('strategy-multi-horizon-outcomes',async()=>new Promise<PostVerifyTaskResult>(()=>{}),
    {retrySafe:true,timeoutMs:2}),/timeout_unsettled/)
  const uncertain=dumpRows(f)[0], retrySafe=dumpRows(g)[0]
  const ok={receipt_key:uncertain.receipt_key,verdict:'no-effect' as const,reason:'checked'}
  for(const [verdicts,settledOn,error] of [
    [[ok,{receipt_key:'post_verify_task_v1:missing',verdict:'no-effect',reason:'x'}],'20261115',/verdict_receipt_not_in_dump/],
    [[{...ok,reason:'  '}],'20261115',/verdict_reason_missing/],
    [[{...ok,verdict:'applied'}],'20261115',/verdict_unknown/],
    [[ok,ok],'20261115',/verdict_duplicate/],
    [[ok],'2026-11-15',/verdict_settled_date_invalid/],
    // A retry-safe running claim is closed by the lease reclaim; it never takes a verdict.
    [[ok,{receipt_key:retrySafe.receipt_key,verdict:'keep-error',reason:'x'}],'20261115',/verdict_receipt_needs_no_judgment/],
    // The stored uncertain result already says critical:true; a verdict cannot flip it.
    [[{...ok,verdict:'keep-error',critical:false}],'20261115',/verdict_critical_conflicts_with_receipt/],
    [[{...ok,critical:'no'}],'20261115',/verdict_critical_invalid/],
  ] as const) await assert.rejects(reconcileStatements([uncertain,retrySafe],deadStage,verdicts as any,settledOn),error)
  f.sqlite.close();g.sqlite.close()
})

test('EC-F: the operator dump closes a listed task stored as retrySafe:false, matching the checkpoint reclaim',async()=>{
  const f=fixture()
  await assert.rejects((await f.manager()).run('strategy-evidence-current',async()=>new Promise<PostVerifyTaskResult>(()=>{}),{timeoutMs:2}),/timeout_unsettled/)
  const rows=dumpRows(f)
  assert.equal(JSON.parse(rows[0].receipt_json).retrySafe,false)
  f.sqlite.prepare("UPDATE pipeline_stage_runs SET lease_expires_at='2000-01-01 00:00:00'").run()
  const out=await reconcileStatements(rows,deadStage)
  assert.match(String(out.report[0].action),/close as ERROR/)
  assert.deepEqual(f.sqlite.prepare(out.statements[0]).all().map((row:any)=>row.receipt_key),[rows[0].receipt_key])
  // It takes no verdict: the reclaim already settles it.
  await assert.rejects(reconcileStatements(rows,deadStage,[{receipt_key:rows[0].receipt_key,verdict:'keep-error',reason:'x'}],'20261115'),
    /verdict_receipt_needs_no_judgment/)
  f.sqlite.close()
})

test('LIVE-AUTH-B: the operator dump closes an expired independent-effect claim without a verdict, matching the reclaim',async()=>{
  const f=fixture()
  await assert.rejects((await f.manager()).run('paper-active-postmarket',async()=>new Promise<PostVerifyTaskResult>(()=>{}),
    {timeoutMs:2,critical:false,independentEffect:true}),/timeout_unsettled/)
  const rows=dumpRows(f)
  f.sqlite.prepare("UPDATE pipeline_stage_runs SET lease_expires_at='2000-01-01 00:00:00'").run()
  const out=await reconcileStatements(rows,deadStage)
  assert.match(String(out.report[0].action),/close as ERROR/)
  assert.deepEqual(f.sqlite.prepare(out.statements[0]).all().map((row:any)=>row.receipt_key),[rows[0].receipt_key])
  assert.equal(JSON.parse((f.sqlite.prepare('SELECT receipt_json FROM post_verify_task_receipts_v1').get() as any).receipt_json).result.critical,false)
  await assert.rejects(reconcileStatements(rows,deadStage,[{receipt_key:rows[0].receipt_key,verdict:'keep-error',reason:'x'}],'20261117'),
    /verdict_receipt_needs_no_judgment/)
  f.sqlite.close()
})

test('EC-F: keep-error on a dead optional claim needs critical:false so the date chain is not failed by it',async()=>{
  const f=fixture()
  await assert.rejects((await f.manager()).run('artifact-auto-promotion',async()=>new Promise<PostVerifyTaskResult>(()=>{}),{timeoutMs:2,critical:false}),/timeout_unsettled/)
  const rows=dumpRows(f), base={receipt_key:rows[0].receipt_key,verdict:'keep-error' as const,reason:'promotion wrote nothing'}
  // A running receipt has no result: without critical the chain would treat the kept error as critical.
  await assert.rejects(reconcileStatements(rows,deadStage,[base],'20261115'),/verdict_critical_missing/)
  await assert.rejects(reconcileStatements(rows,deadStage,[{...base,critical:'no' as any}],'20261115'),/verdict_critical_invalid/)
  f.sqlite.prepare("UPDATE pipeline_stage_runs SET lease_expires_at='2000-01-01 00:00:00'").run()
  const out=await reconcileStatements(rows,deadStage,[{...base,critical:false}],'20261115')
  assert.equal(f.sqlite.prepare(out.statements[0]).all().length,1)
  const result=(await (await takeover(f,'lease-B')).run('artifact-auto-promotion',async()=>{throw new Error('must not rerun')},{critical:false}))
  assert.equal(result.status,'error');assert.equal(result.critical,false)
  assert.equal((result.evidence as any).operator_verdict,'keep-error')
  assert.equal((result.evidence as any).original_receipt_sha256,createHash('sha256').update(rows[0].receipt_json,'utf8').digest('hex'))
  f.sqlite.close()
})

test('EC-F counter: a retry-safe task with a legacy uncertain receipt takes only no-effect',async()=>{
  const f=fixture()
  await (await f.manager()).run('strategy-evidence-current',async()=>({...success('strategy-evidence-current'),status:'error',summary:'HTTP 503 upstream'}))
  const rows=dumpRows(f)
  assert.equal(rows[0].state,'post_verify_task_v1:uncertain')
  await assert.rejects(reconcileStatements(rows,deadStage,[{receipt_key:rows[0].receipt_key,verdict:'keep-error',reason:'x'}],'20261115'),
    /verdict_keep_error_on_retry_safe_task/)
  assert.equal((await reconcileStatements(rows,deadStage,[{receipt_key:rows[0].receipt_key,verdict:'no-effect',reason:'x'}],'20261115')).statements.length,1)
  f.sqlite.close()
})

// 11/16: compute_weekly_ic answered 200 at 119.6 s, the Worker fetch aborted at 120 s, and the UNCERTAIN receipt blocked
// every later claim of the date. Its only write is a keyed registry UPDATE, so the abort now settles as a rerunnable ERROR.
test('model-ic-rolling fetch abort settles as a rerunnable ERROR and the next delivery completes the chain',async()=>{
  assert.ok(POST_VERIFY_RETRY_SAFE_TASKS.includes('model-ic-rolling'))
  const f=fixture(), calls=new Map<string,number>()
  let abort=true
  const taskRunner=async(task:string)=>{calls.set(task,(calls.get(task)??0)+1)
    if(task==='model-ic-rolling'&&abort)return {...success(task),status:'error' as const,summary:'The operation was aborted due to timeout'}
    return success(task)}
  await assert.rejects(runPostVerifyCallbackChain(f.env,f.ctx,{productionAuthority:f.authority,taskRunner}),/post_verify_chain_failed/)
  assert.deepEqual(dumpRows(f),[])
  abort=false
  assert.equal(await runPostVerifyCallbackChain(f.env,f.ctx,{productionAuthority:f.authority,taskRunner}),'success')
  assert.equal(calls.get('model-ic-rolling'),2)
  for(const task of tasks.slice(0,tasks.indexOf('model-ic-rolling')))assert.equal(calls.get(task),1,task)
  f.sqlite.close()
  // Counter: without the retry-safe flag the same abort is the 11/16 UNCERTAIN receipt that blocks the next task.
  const g=fixture()
  await (await g.manager()).run('model-ic-rolling',async()=>({...success('model-ic-rolling'),status:'error',summary:'The operation was aborted due to timeout'}))
  assert.equal(dumpRows(g)[0].state,'post_verify_task_v1:uncertain')
  await assert.rejects((await g.manager()).run('artifact-auto-promotion',async()=>success('artifact-auto-promotion')),
    /unsettled_side_effect:artifact-auto-promotion/)
  g.sqlite.close()
})

test('a dead model-ic-rolling claim stored as retrySafe:false is reclaimed once its stage lease expires',async()=>{
  const f=fixture();let calls=0
  await assert.rejects((await f.manager()).run('model-ic-rolling',async()=>{calls++;return new Promise<PostVerifyTaskResult>(()=>{})},{timeoutMs:2}),/timeout_unsettled/)
  assert.equal(JSON.parse(dumpRows(f)[0].receipt_json).retrySafe,false)
  const next=await takeover(f,'lease-B')
  const result=await next.run('model-ic-rolling',async()=>{calls++;return success('model-ic-rolling')},{retrySafe:true})
  assert.equal(result.status,'success');assert.equal(calls,2)
  assert.deepEqual(dumpRows(f),[])
  f.sqlite.close()
})
