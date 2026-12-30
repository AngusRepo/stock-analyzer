import assert from 'node:assert/strict'
import test from 'node:test'
import { premarketWork } from './premarketEventWork'
import type { PremarketPayload, PremarketStage } from './premarketEventChain'
const oldId='a'.repeat(64), newId='b'.repeat(64), date='2026-10-01'
function fixture() {
  const calls:string[]=[]
  let plan={plan_id:oldId,signal_date:'2026-09-30'}, identity='frozen'
  let state:any={meta:{status:'ready',run_id:1},pendingBuys:[{symbol:'1101',watch_points:[`l4_plan:${oldId}`],debate_verdict:'PENDING',debate_status:'pending'}]}
  let delivered=true, switchPlan=true, settled=0
  const work=premarketWork({} as any,date,{
    contextIdentity:async()=>identity,
    warmup:async()=>{calls.push('warmup')}, settle:async()=>{settled++},
    recoverPaperMorningSetup:async(env,day,settle)=>{calls.push('setup');await settle(env);return 'ready'},
    getTradingConfig:async()=>({l4Distribution:true} as any),
    readL4PortfolioPlan:async()=>plan as any,
    loadPendingBuySnapshot:async()=>state,
    flushL4Replans:async()=>{calls.push('replan');if(switchPlan)plan={...plan,plan_id:newId};return delivered},
    setupMorningPendingBuys:async()=>{calls.push('rebuild');state={meta:{status:'ready',run_id:2},pendingBuys:[{symbol:'3311',watch_points:[`l4_plan:${newId}`],debate_verdict:'SKIPPED',debate_status:'skipped'}]}},
  })
  return {work,calls,input:{context_hash:'frozen',signal_date:'2026-09-30'} as PremarketPayload,
    setDelivered:(v:boolean)=>{delivered=v},setSwitch:(v:boolean)=>{switchPlan=v},setState:(v:any)=>{state=v},setIdentity:(v:string)=>{identity=v},settled:()=>settled}
}
const guard=async()=>{}
test('setup immediately hands off; non-owner path completes setup -> replan:0 -> publish:0 in one pass without debate',async()=>{
 const f=fixture();let stage:PremarketStage|null='setup',input=f.input
 const ran:PremarketStage[]=[]
 while(stage){ran.push(stage);const result=await f.work(stage,input,guard);stage=result.next;input=result.receipt}
 assert.deepEqual(ran,['setup','replan:0','publish:0'])
 assert.deepEqual(f.calls,['warmup','setup','replan','rebuild'])
 assert.equal(input.ready,true);assert.deepEqual(input.symbols,['3311']);assert.equal(input.plan_id,newId);assert.equal(f.settled(),1)
})
test('unchanged plan publishes without replacing the pending batch',async()=>{
 const f=fixture();f.setSwitch(false)
 const r=await f.work('replan:0',f.input,guard)
 assert.equal((await f.work('publish:0',r.receipt,guard)).receipt.ready,true);assert.ok(!f.calls.includes('rebuild'))
})
test('undelivered L4 and changed evidence cannot publish readiness',async()=>{
 const f=fixture();f.setDelivered(false)
 await assert.rejects(f.work('replan:0',f.input,guard),/delivery_failed/)
 f.setIdentity('different');await assert.rejects(f.work('setup',f.input,guard),/context_changed/)
 assert.deepEqual(f.calls,['replan'])
})
test('missing run is not ready; legacy pending items never trigger review_rounds_exhausted',async()=>{
 const f=fixture();f.setState({meta:undefined,pendingBuys:[]})
 await assert.rejects(f.work('publish:0',{...f.input,debated_plan_id:oldId},guard),/pending_publication/)
 const g=fixture();const r=await g.work('replan:2',g.input,guard)
 const published=await g.work('publish:2',r.receipt,guard)
 assert.equal(published.next,null);assert.equal(published.receipt.ready,true)
})
test('explicit empty outcome is preserved for an unchanged plan',async()=>{
 const f=fixture();f.setState({meta:{status:'empty',run_id:1},pendingBuys:[]})
 const result=await f.work('publish:0',{...f.input,debated_plan_id:oldId},guard)
 assert.equal(result.receipt.ready,true);assert.equal(result.receipt.pending_status,'empty');assert.equal(f.calls.length,0)
})
test('empty pendingBuys rebuilds when replan switches the L4 plan',async()=>{
 const f=fixture();f.setState({meta:{status:'empty',run_id:1},pendingBuys:[]})
 const replanned=await f.work('replan:0',f.input,guard)
 assert.equal(replanned.receipt.debated_plan_id,oldId)
 const published=await f.work('publish:0',replanned.receipt,guard)
 assert.deepEqual(f.calls,['replan','rebuild'])
 assert.equal(published.next,null)
 assert.equal(published.receipt.ready,true)
 assert.equal(published.receipt.plan_id,newId)
 assert.deepEqual(published.receipt.symbols,['3311'])
})
test('daily-plan owner never settles when the corporate source cannot be published',async()=>{
 let settled=0
 const work=premarketWork({PAPER_DAILY_PLAN_OWNER:'premarket_once_v1'} as any,date,{
  warmup:async()=>'ok',
  ensurePaperCorporateSource:async()=>{throw new Error('fixture_source_outage')},
  settle:async()=>{settled++},
 })
 await assert.rejects(work('setup',{context_hash:'frozen',signal_date:'2026-09-30'} as PremarketPayload,guard),/fixture_source_outage/)
 assert.equal(settled,0)
})
test('market-health registers pending buys and holdings as board-lot watches before the open',async()=>{
 const prewarms:Array<{symbols:string[];env:any}>=[]
 const oddPrewarms:Array<{symbols:string[];env:any;options:any}>=[]
 const env={PAPER_DAILY_PLAN_OWNER:'premarket_once_v1',SHIOAJI_PROXY_URL:'https://proxy.invalid',PROXY_SERVICE_TOKEN:'t'} as any
 const work=premarketWork(env,date,{
  marketHealth:async()=>'Shioaji:ok',
  loadPendingBuySnapshot:async()=>({meta:{status:'ready'},pendingBuys:[{symbol:'9958'},{symbol:'2543'}]} as any),
  loadHeldSymbols:async()=>['2376','9958'],
  prewarmBoardLotOrderbooks:async(symbols,prewarmEnv)=>{prewarms.push({symbols,env:prewarmEnv});return {status:'ok',lotType:'board_lot',requested:symbols.length,accepted:symbols.length}},
  prewarmOddLotOrderbooks:async(symbols,prewarmEnv,options)=>{oddPrewarms.push({symbols,env:prewarmEnv,options});return {status:'ok',lotType:'odd_lot',requested:symbols.length,accepted:symbols.length,ttlSeconds:3600}},
 })
 const result=await work('market-health',{context_hash:'frozen'} as PremarketPayload,guard)
 assert.equal(result.next,null)
 assert.deepEqual(prewarms.map(p=>p.symbols),[['9958','2543','2376']])
 assert.equal(prewarms[0].env.SHIOAJI_PROXY_URL,'https://proxy.invalid');assert.equal(prewarms[0].env.marketDataLotType,'board_lot')
 assert.deepEqual(oddPrewarms.map(p=>p.symbols),[['9958','2543']])
 assert.equal(oddPrewarms[0].env.marketDataLotType,'odd_lot')
 assert.deepEqual(oddPrewarms[0].options,{timeoutMs:15_000,attempts:2})
 assert.equal(result.receipt.market_health,'Shioaji:ok')
 assert.equal(result.receipt.stream_prewarm,'ok board_lot requested=3 accepted=3')
 assert.equal(result.receipt.odd_lot_stream_prewarm,'ok odd_lot requested=2 accepted=2 ttl=3600')
})
test('a failed board-lot prewarm never fails market-health',async()=>{
 const warnings:string[]=[],originalWarn=console.warn
 console.warn=(...args:unknown[])=>{warnings.push(args.join(' '))}
 try {
  for(const failure of ['prewarm','pending']) {
   const work=premarketWork({PAPER_DAILY_PLAN_OWNER:'premarket_once_v1'} as any,date,{
    marketHealth:async()=>'Shioaji:ok',
    loadPendingBuySnapshot:async()=>{if(failure==='pending')throw new Error('kv_unavailable');return {meta:{status:'ready'},pendingBuys:[{symbol:'9958'}]} as any},
    loadHeldSymbols:async()=>[],
    prewarmBoardLotOrderbooks:async()=>{throw new Error('proxy_down')},
    prewarmOddLotOrderbooks:async(symbols)=>({status:'ok',lotType:'odd_lot',requested:symbols.length,accepted:symbols.length,ttlSeconds:3600}),
   })
   const result=await work('market-health',{} as PremarketPayload,guard)
   assert.equal(result.next,null);assert.equal(result.receipt.market_health,'Shioaji:ok')
   assert.equal(result.receipt.stream_prewarm,failure==='pending'?'failed kv_unavailable':'failed proxy_down')
  }
  assert.equal(warnings.filter(w=>w.includes('board-lot stream prewarm failed')).length,2)
  // Market health still owns the stage result, but the prewarm has already been attempted.
  for(const health of [async()=>'ERROR: Shioaji:fail(503)',async():Promise<string>=>{throw new Error('Shioaji:timeout')}]) {
   const order:string[]=[]
   const broken=premarketWork({PAPER_DAILY_PLAN_OWNER:'premarket_once_v1'} as any,date,{
    marketHealth:async()=>{order.push('health');return health()},
    loadPendingBuySnapshot:async()=>({meta:{status:'ready'},pendingBuys:[{symbol:'9958'}]} as any),loadHeldSymbols:async()=>[],
    prewarmBoardLotOrderbooks:async(symbols)=>{order.push('prewarm:'+symbols.join());return {status:'failed',lotType:'board_lot',requested:1,accepted:null,attempts:2,detail:'http_503'}},
    prewarmOddLotOrderbooks:async()=>({status:'failed',lotType:'odd_lot',requested:1,accepted:null,attempts:2,detail:'http_503'})})
   await assert.rejects(broken('market-health',{} as PremarketPayload,guard),/Shioaji/)
   assert.deepEqual(order,['health','prewarm:9958'],'health wakes the proxy first; the prewarm still runs when it fails')
  }
 } finally {console.warn=originalWarn}
})
test('market-health runs before the prewarm and a partial admission is visible',async()=>{
 const order:string[]=[]
 const work=premarketWork({PAPER_DAILY_PLAN_OWNER:'premarket_once_v1'} as any,date,{
  marketHealth:async()=>{order.push('health');return 'Shioaji:ok'},
  loadPendingBuySnapshot:async()=>({meta:{status:'ready'},pendingBuys:[{symbol:'9958'},{symbol:'2543'}]} as any),loadHeldSymbols:async()=>[],
  prewarmBoardLotOrderbooks:async()=>{order.push('prewarm');return {status:'partial',lotType:'board_lot',requested:2,accepted:1,attempts:1}},
  prewarmOddLotOrderbooks:async()=>({status:'ok',lotType:'odd_lot',requested:2,accepted:2,ttlSeconds:3600,attempts:1}),
 })
 const result=await work('market-health',{} as PremarketPayload,guard)
 assert.deepEqual(order,['health','prewarm'])
 assert.equal(result.receipt.stream_prewarm,'partial board_lot requested=2 accepted=1 attempts=1')
})
test('market-health registers odd-lot watches for pending buys only after board-lot prewarm and records ttl',async()=>{
 const order:string[]=[]
 const calls:Array<{lot:string;symbols:string[];options?:any}>=[]
 const env={PAPER_DAILY_PLAN_OWNER:'premarket_once_v1',SHIOAJI_PROXY_URL:'https://proxy.invalid',PROXY_SERVICE_TOKEN:'t'} as any
 const work=premarketWork(env,date,{
  marketHealth:async()=>{order.push('health');return 'Shioaji:ok'},
  loadPendingBuySnapshot:async()=>({meta:{status:'ready'},pendingBuys:[{symbol:'9958'},{symbol:'2543'}]} as any),
  loadHeldSymbols:async()=>['2376','9958'],
  prewarmBoardLotOrderbooks:async(symbols,prewarmEnv)=>{
   order.push('board_lot')
   calls.push({lot:String(prewarmEnv.marketDataLotType),symbols})
   return {status:'ok',lotType:'board_lot',requested:symbols.length,accepted:symbols.length,attempts:1}
  },
  prewarmOddLotOrderbooks:async(symbols,prewarmEnv,options)=>{
   order.push('odd_lot')
   calls.push({lot:String(prewarmEnv.marketDataLotType),symbols,options})
   return {status:'ok',lotType:'odd_lot',requested:symbols.length,accepted:symbols.length,ttlSeconds:3600,attempts:1}
  },
 })
 const result=await work('market-health',{} as PremarketPayload,guard)
 assert.deepEqual(order,['health','board_lot','odd_lot'])
 assert.deepEqual(calls[0],{lot:'board_lot',symbols:['9958','2543','2376']})
 assert.deepEqual(calls[1],{lot:'odd_lot',symbols:['9958','2543'],options:{timeoutMs:15_000,attempts:2}})
 assert.equal(result.receipt.stream_prewarm,'ok board_lot requested=3 accepted=3 attempts=1')
 assert.equal(result.receipt.odd_lot_stream_prewarm,'ok odd_lot requested=2 accepted=2 ttl=3600 attempts=1')
})
test('a failed odd-lot prewarm (503 or throw) never fails market-health and records failed in receipt',async()=>{
 const originalWarn=console.warn
 console.warn=()=>{}
 try {
  const work503=premarketWork({PAPER_DAILY_PLAN_OWNER:'premarket_once_v1'} as any,date,{
   marketHealth:async()=>'Shioaji:ok',
   loadPendingBuySnapshot:async()=>({meta:{status:'ready'},pendingBuys:[{symbol:'9958'}]} as any),
   loadHeldSymbols:async()=>['2376'],
   prewarmBoardLotOrderbooks:async(symbols)=>({status:'ok',lotType:'board_lot',requested:symbols.length,accepted:symbols.length}),
   prewarmOddLotOrderbooks:async(symbols)=>({status:'failed',lotType:'odd_lot',requested:symbols.length,accepted:null,attempts:2,detail:'http_503'}),
  })
  const res503=await work503('market-health',{} as PremarketPayload,guard)
  assert.equal(res503.next,null)
  assert.equal(res503.receipt.market_health,'Shioaji:ok')
  assert.match(String(res503.receipt.odd_lot_stream_prewarm),/^failed odd_lot requested=1 accepted=unknown ttl=unknown attempts=2 http_503$/)

  const workThrow=premarketWork({PAPER_DAILY_PLAN_OWNER:'premarket_once_v1'} as any,date,{
   marketHealth:async()=>'Shioaji:ok',
   loadPendingBuySnapshot:async()=>({meta:{status:'ready'},pendingBuys:[{symbol:'9958'}]} as any),
   loadHeldSymbols:async()=>['2376'],
   prewarmBoardLotOrderbooks:async(symbols)=>({status:'ok',lotType:'board_lot',requested:symbols.length,accepted:symbols.length}),
   prewarmOddLotOrderbooks:async()=>{throw new Error('odd_lot_proxy_timeout')},
  })
  const resThrow=await workThrow('market-health',{} as PremarketPayload,guard)
  assert.equal(resThrow.next,null)
  assert.equal(resThrow.receipt.market_health,'Shioaji:ok')
  assert.equal(resThrow.receipt.odd_lot_stream_prewarm,'failed odd_lot_proxy_timeout')
 } finally {console.warn=originalWarn}
})
test('daily-plan owner publish ends without debate and absorbs in-flight debate stages',async()=>{
 const finalizeReceipt={context_hash:'frozen',signal_date:'2026-09-30',ready:true,pending_status:'ready',plan_id:newId,review_checksum:'sha256:test',pending_run_id:1,symbols:['2330']}
 const work=premarketWork({PAPER_DAILY_PLAN_OWNER:'premarket_once_v1'} as any,date,{
  finalizeSinglePlan:async()=>finalizeReceipt,
 })
 const published=await work('publish:0',{context_hash:'frozen',signal_date:'2026-09-30'} as PremarketPayload,guard)
 assert.equal(published.next,null)
 assert.deepEqual(published.receipt,finalizeReceipt)
 const absorbed=await work('debate:0',{context_hash:'frozen',signal_date:'2026-09-30',plan_id:newId} as PremarketPayload,guard)
 assert.equal(absorbed.next,null)
 assert.equal(absorbed.receipt.advisory_debate,'retired')
 assert.equal(absorbed.receipt.plan_id,newId)
})

test('Card #1022: premarket_v3:setup probes GET /health only and calls neither /warmup nor any Modal function', async () => {
 const originalFetch = globalThis.fetch
 const calls: Array<{ url: string; method: string }> = []
 globalThis.fetch = (async (input: RequestInfo | URL, init?: RequestInit) => {
  const url = String(input)
  const method = String(init?.method ?? 'GET').toUpperCase()
  calls.push({ url, method })
  assert(!url.includes('/warmup'), `premarket_v3:setup must never call /warmup: ${url}`)
  assert(!url.toLowerCase().includes('modal'), `premarket_v3:setup must never call Modal: ${url}`)
  if (url === 'https://controller.example/health') {
   return new Response(JSON.stringify({
    status: 'ok',
    pipelineJobConfigured: true,
    verifyJobConfigured: true,
    callbackConfigured: true,
   }), { status: 200, headers: { 'Content-Type': 'application/json' } })
  }
  return new Response(JSON.stringify([]), { status: 200, headers: { 'Content-Type': 'application/json' } })
 }) as typeof fetch
 try {
  let settled = 0
  let corporate = 0
  const env = {
   PAPER_DAILY_PLAN_OWNER: 'premarket_once_v1',
   ML_CONTROLLER_URL: 'https://controller.example',
   ML_CONTROLLER_SECRET: 'secret',
   KV: { delete: async () => {}, put: async () => {}, get: async () => null },
  } as any
  const work = premarketWork(env, date, {
   ensurePaperCorporateSource: async () => { corporate++ },
   settle: async () => { settled++ },
  })
  const result = await work('setup', { context_hash: 'frozen', signal_date: '2026-09-30' } as PremarketPayload, guard)
  assert.equal(result.next, 'allocate')
  assert.deepEqual(result.followups, ['market-health'])
  assert.equal(corporate, 1)
  assert.equal(settled, 1)
  assert.ok(calls.some((c) => c.url === 'https://controller.example/health' && c.method === 'GET'))
  assert.ok(calls.every((c) => !c.url.includes('/warmup') && !c.url.toLowerCase().includes('modal')))
  assert.match(String(result.receipt.warmup), /ML-Controller:ok health=ok/)
 } finally {
  globalThis.fetch = originalFetch
 }
})

test('Card #1022: /health failure during premarket_v3:setup is visibly recorded without blocking premarket flow', async () => {
 const originalFetch = globalThis.fetch
 const originalWarn = console.warn
 const warnings: string[] = []
 console.warn = (...args: unknown[]) => { warnings.push(args.join(' ')) }
 try {
  for (const mode of ['http_503', 'network_error'] as const) {
   globalThis.fetch = (async (input: RequestInfo | URL) => {
    const url = String(input)
    assert(!url.includes('/warmup'), `premarket_v3:setup must never call /warmup: ${url}`)
    assert(!url.toLowerCase().includes('modal'), `premarket_v3:setup must never call Modal: ${url}`)
    if (url === 'https://controller.example/health') {
     if (mode === 'http_503') return new Response('booting', { status: 503 })
     throw new Error('connect_timeout')
    }
    return new Response(JSON.stringify([]), { status: 200, headers: { 'Content-Type': 'application/json' } })
   }) as typeof fetch

   let settled = 0
   let corporate = 0
   const env = {
    PAPER_DAILY_PLAN_OWNER: 'premarket_once_v1',
    ML_CONTROLLER_URL: 'https://controller.example',
    KV: { delete: async () => {}, put: async () => {}, get: async () => null },
   } as any
   const work = premarketWork(env, date, {
    ensurePaperCorporateSource: async () => { corporate++ },
    settle: async () => { settled++ },
   })
   const result = await work('setup', { context_hash: 'frozen', signal_date: '2026-09-30' } as PremarketPayload, guard)
   assert.equal(result.next, 'allocate', `${mode} must not block transition to allocate`)
   assert.deepEqual(result.followups, ['market-health'])
   assert.equal(corporate, 1)
   assert.equal(settled, 1)
   const warmupReceipt = String(result.receipt.warmup)
   assert.match(warmupReceipt, /^ERROR: control-plane drift\b/)
   assert(!warmupReceipt.includes('ML-Controller:ok'), `${mode} must never report ML-Controller:ok`)
   assert.match(warmupReceipt, mode === 'http_503' ? /ML-Controller:fail\(503\)/ : /ML-Controller:error\(connect_timeout\)/)
  }
  assert.equal(warnings.filter((w) => w.includes('setup health probe failed (non-blocking)')).length, 2)
 } finally {
  globalThis.fetch = originalFetch
  console.warn = originalWarn
 }
})
