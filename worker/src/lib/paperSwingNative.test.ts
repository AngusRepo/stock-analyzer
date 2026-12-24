import { hmmLineage } from './hmmLifecycle'
import fs from 'node:fs'
import {finalizeSinglePlan} from './premarketSinglePlan'
import {readL4ExecutionPlan} from './paperDailyPlanRuntime'
import {requestL4Replan} from './l4Replan'
import { sealDailyReview,persistDailyReview } from './paperDailyPlan'
import { SWING_POLICY_VERSION } from './paperSwingPolicy'
import { runDailySnapshot } from './paperWorkerTasks'
import { settlePaperT2 } from './paperSettlementTasks'
import { spawnSync } from 'node:child_process'
import { fileURLToPath } from 'node:url'
import { runIntradayCheck } from './paperEntryTasks'
import { pollIntradayStopLoss, runEODExit } from './paperExitTasks'
import { getTradingConfig } from './tradingConfig'
import { RISK_CONFIG_FIXTURE } from './riskConfig.testSupport'
import { DEFAULT_ADAPTIVE_PARAMS } from './adaptiveConfig'
import assert from 'node:assert/strict'
import test from 'node:test'
import { createHash } from 'node:crypto'
import { l4NativeFixture, useV2PrivatePolicy } from './l4NativeFixture.testSupport'
// The allocator adapter plans from the frozen v1 source policy, then migrates it to v2.
const V1_SOURCE_CONSTRAINTS={exposure_cap:.8,name_cap:.08,min_weight:.03,max_positions:5}
import { buildMarketRegimeState } from './marketRegimeState'
import { captureL4AccountContext } from './l4AccountContext'
import { setupMorningPendingBuys } from './pendingBuyOrchestrator'
import { withPaperExecutionScope, advancePaperExecutionClock } from './paperExecutionScope'
import { storeL4PortfolioPlan } from './l4PortfolioPlan'
import { loadPendingBuySnapshot, replacePendingBuyState } from './pendingBuyStore'
import { latchAtrOnce } from './paperAtrOnceState'
import { ATR_ONCE_POLICY } from './paperAtrOnce'
import { checkL4RotationGate } from './l4RotationGate'
import { readDomainSchema } from './domainSchemaReplay.testSupport'

for(const scenario of ['l4_partial_continuation','l4_lot_remainder','l4_lot_remainder_expired','l4_lot_remainder_g14','l4_lot_remainder_daily_cap','l4_lot_remainder_daily_cap_l5_veto','l4_lot_remainder_fee_cap','l4_lot_remainder_odd_book_down','l4_lot_remainder_g14_cut','rotation_readiness','rotation_sector_reservation','hold_owner_consistency','hold_owner_repair','owner_price_622','owner_price_626','owner_limit_changed','p5_small_trial','daily_orl','hard_stop','20_sessions','closing_auction','atr_veto','missing_book','unchanged_stream_book','atr_sparse_warmup','atr_sparse_missing','clock_domain','clock_domain_stale','clock_domain_dead_heartbeat','odd_lot_fee','holding_503_recovery','all_books_missing','controller_static_book','wide_live_book','submit_expired']) test(
  scenario==='missing_book'?'native swing missing broker book updates baseline without entry'
    : scenario==='unchanged_stream_book'?'native swing enters on unchanged live stream book'
      :`native swing full entry / ${scenario} exit through broker adapter`,{ skip: process.env.NAV_TEST_PYTHON ? false : 'NAV_TEST_PYTHON unset: needs an interpreter with ml-controller deps' },async()=>{
  const f=l4NativeFixture()
  const ownerPriceCase=scenario.startsWith('owner_')
  f.env.PAPER_DAILY_PLAN_OWNER='premarket_once_v1'
  f.env.PAPER_INTRADAY_ENTRY_OWNER=SWING_POLICY_VERSION
  f.sqls.paper.exec(readDomainSchema('paper'))
  f.ports.allocateL4Private=async()=>{throw new Error('fixture_plan_already_supplied')}
  f.env.SHIOAJI_PROXY_URL='https://fixture.invalid'
  if(scenario.startsWith('atr_sparse')) {
    f.env.S12_RESEARCH_KBARS_URL='https://fixture.invalid'
    f.env.PROXY_SERVICE_TOKEN='test-token'
  }
  f.env.ML_CONTROLLER_URL='https://fixture.invalid'
  f.env.FINLAB_L5_MARKET_DATA_ENABLED='true'
  let quotePrice=20,boardBidVolume=100
  let limitedExitDepth=false
  let oddExitDepth=true
  let initialStaticBookMissing=true
  let warmupRequests=0
  let l5Returned=false
  let boardReads=0
  let holdingUnavailable=false,oddBookDown=false
  let rotationBookMissing=false
  const preparePaper=f.env.PAPER_DB.prepare.bind(f.env.PAPER_DB)
  f.env.PAPER_DB.prepare=(query:string)=>{
    if((scenario.startsWith('clock_domain') || scenario==='submit_expired') && l5Returned) {
      // Account/risk work elapses AFTER L5 quality, BEFORE the final HTTP read.
      // This is processing time, not six seconds of fresh-book transport.
      f.ports.nowMs+=scenario==='submit_expired'?61_000:6_000
      advancePaperExecutionClock(f.ports.nowMs)
      l5Returned=false
    }
    return preparePaper(query)
  }
  f.ports.fetchFrozen=async(input:RequestInfo|URL,init?:RequestInit)=>{
    const url=String(input)
    const time=new Date(f.ports.nowMs).toISOString()
    if(url.includes('/atr-warmup/')) {
      warmupRequests++
      if(scenario==='atr_sparse_missing')return new Response('ticks unavailable',{status:504})
      const blocks=Number(new URL(url).searchParams.get('blocks') ?? '1')
      const count=5*blocks+1
      const firstEndMinute=25-5*blocks
      return Response.json({status:'ok',source:'shioaji_ticks_atr_warmup_v1',completed_only:true,
        count,...(blocks>1?{blocks}:{}),
        data:Array.from({length:count},(_,i)=>({ts:`2026-09-11T13:${String(firstEndMinute+i).padStart(2,'0')}:00+08:00`,open:20,high:20,low:20,close:20,volume:i===0?1:0}))})
    }
    if(url.includes('/orderbook/watchlist'))return Response.json({status:'ok',symbols:['2330'],lot_type:'odd_lot'})
    const quote={symbol:'2330',status:'ok',source_time:time,received_at:time,confirmed_at:time,
      quote_age_ms:0,source_age_ms:0,lot_type:'board_lot',volume_unit:'lots',
      last:20,price:20,open:20,high:20.5,low:19.5,reference_price:20,total_volume:100000,
      bid:20,ask:20,bid_prices:[20,19.95,19.9,19.85,19.8],ask_prices:[20,20.05,20.1,20.15,20.2],
      bid_volume:10,ask_volume:1,bid_volumes:[10,10,10,10,10],ask_volumes:[1,0,0,0,0]}
    if(['unchanged_stream_book','controller_static_book','submit_expired'].includes(scenario) && time.startsWith('2026-09-14'))Object.assign(quote,{
      source_time:new Date(f.ports.nowMs-20_000).toISOString(),confirmation_mode:'quote_session_static_book',
      stream_heartbeat_age_ms:200,session_epoch:7,
    })
    if(scenario.startsWith('clock_domain'))Object.assign(quote,{
      source_time:new Date(f.ports.nowMs-6_000).toISOString(),
      confirmed_at:new Date(f.ports.nowMs+24).toISOString(),
      source_age_ms:6_024,quote_age_ms:scenario==='clock_domain_stale'?2_000:0,
      confirmation_mode:'quote_session_static_book',session_epoch:7,
      stream_heartbeat_age_ms:scenario==='clock_domain_dead_heartbeat'?11_000:633,
    })
    if(quotePrice!==20)Object.assign(quote,{last:quotePrice,price:quotePrice,bid:quotePrice,ask:quotePrice,bid_prices:[quotePrice,quotePrice-.05,quotePrice-.1,quotePrice-.15,quotePrice-.2]})
    const odd=url.includes('lot_type=odd_lot') || String(init?.body ?? '').includes('odd_lot')
    if(odd)Object.assign(quote,{lot_type:'odd_lot',volume_unit:'shares',bid_volume:10000,ask_volume:10000,bid_volumes:[10000,10000,10000,10000,10000],ask_volumes:[10000,10000,10000,10000,10000]})
    if(ownerPriceCase) {
      const refresh=url.includes('orderbook') && !url.includes('watchlist') && boardReads>=1
      const px=scenario==='owner_price_626' && refresh?626:622
      Object.assign(quote,{last:px,price:px,open:599,high:Math.max(625,px),low:593,reference_price:scenario==='owner_limit_changed' && refresh?560:599,
        bid:px-1,ask:px,bid_prices:[px-1,px-2,px-3,px-4,px-5],ask_prices:[px,px+1,px+2,px+3,px+4]})
    }
    // Deep board book: the first whole-lot order fills completely; the remainder is the L4 target's odd lot.
    if(!odd && scenario.startsWith('l4_lot_remainder') && scenario!=='l4_lot_remainder_g14_cut')Object.assign(quote,{bid_volume:boardBidVolume,ask_volume:100,bid_volumes:Array(5).fill(boardBidVolume),ask_volumes:[100,100,100,100,100]})
    if(odd && ['odd_lot_fee','holding_503_recovery'].includes(scenario))Object.assign(quote,{ask_volume:31,ask_volumes:[31,0,0,0,0]})
    if(scenario==='wide_live_book')Object.assign(quote,{ask:20.5,ask_prices:[20.5,20.55,20.6,20.65,20.7]})
    if(rotationBookMissing)Object.assign(quote,{ask:null,bid:null,ask_prices:[],bid_prices:[],ask_volumes:[],bid_volumes:[]})
    if((holdingUnavailable || oddBookDown) && odd && url.includes('orderbook'))return new Response('odd lot unavailable',{status:503})
    if(url.includes('orderbook') && !url.includes('watchlist') && !odd) {
      boardReads++
      if(boardReads===3 && (scenario.startsWith('clock_domain') || scenario==='submit_expired'))l5Returned=true
    }
    if(limitedExitDepth)Object.assign(quote,odd
      ? {bid_volume:oddExitDepth?10000:0,bid_volumes:oddExitDepth?[10000,0,0,0,0]:[0,0,0,0,0]}
      : {bid_volume:1,bid_volumes:[1,0,0,0,0]})
    if(holdingUnavailable && (url.includes('snapshots') || url.includes('/quotes')))return Response.json({data:{}})
    if(url.includes('orderbooks') || url.includes('snapshots') || url.includes('/quotes')){
      const missing=['missing_book','all_books_missing'].includes(scenario) || (scenario==='unchanged_stream_book'
        && initialStaticBookMissing && url.includes('orderbooks'))
      if(scenario==='unchanged_stream_book' && url.includes('orderbooks'))initialStaticBookMissing=false
      return Response.json({data:missing?(scenario==='all_books_missing'?{}:{'0050':{...quote,symbol:'0050'}}):{'2330':quote}})
    }
    if(scenario==='all_books_missing' && url.includes('/orderbook/'))return new Response('no book',{status:503})
    if(url.includes('/orderbook/'))return Response.json({data:quote})
    if(url.includes('trend'))return Response.json({slope_5min:.002})
    if(url.includes('/snapshot/'))return Response.json({data:quote})
    if(url.includes('/l5-market-data')) {
      if(scenario==='controller_static_book')throw new Error('swing_must_not_reenter_lossy_controller_quote_adapter')
      l5Returned=true
      return Response.json({status:'ok',quotes:scenario==='unchanged_stream_book'
      ? {} : {'2330':{...quote,source_time:scenario.startsWith('clock_domain')?new Date(f.ports.nowMs-80).toISOString():quote.source_time,
        provider:'shioaji_proxy_orderbook',ask_volumes:[1,1,1,1,1]}}})
    }
    if(url.includes('twse.com.tw'))return Response.json({stat:'OK',data:[]})
    if((url.includes('tpex.org.tw') || url.includes('/tpex/openapi/')))return Response.json([])
    if(url.includes('/kbars/')) {
      if(scenario.startsWith('atr_sparse') && url.includes('start=2026-09-11'))return Response.json({data:[
        {ts:'2026-09-11T13:20:00+08:00',open:20,high:20,low:20,close:20,volume:1},
        {ts:'2026-09-11T13:25:00+08:00',open:20,high:20,low:20,close:20,volume:1},
      ]})
      const px=url.includes('/0050')?100:20
      const open=Date.parse('2026-09-14T09:00:00+08:00')
      if(ownerPriceCase)return Response.json({status:'ok',source:'streaming_tick_accumulator',completed_only:true,subscribed_at:'2026-09-14T08:55:00.000+08:00',
        data:Array.from({length:95},(_,i)=>{
          const b=Math.floor(i/5)
          const [high,low,close]=px===100?[100,100,100]:b<3?[614,593,605]:b<5?[606,604,605]:b<8?[607,603,605]:b===8?[614,610,614]:[625,621,622]
          return {ts:new Date(open+i*60000).toISOString(),open:close,high,low,close,volume:100}
        })})
      if(scenario.startsWith('atr_sparse'))return Response.json({status:'ok',source:'streaming_tick_accumulator',completed_only:true,subscribed_at:'2026-09-14T08:55:00.000+08:00',
        data:Array.from({length:25},(_,i)=>({ts:new Date(open+i*60000).toISOString(),open:px+(px===20&&i>=15?.1:0),high:px+(px===20&&i>=15?.1:0),low:px+(px===20&&i>=15?.1:0),close:px+(px===20&&i>=15?.1:0),volume:100}))})
      return Response.json({status:'ok',source:'streaming_tick_accumulator',completed_only:true,subscribed_at:'2026-09-14T08:55:00.000+08:00',
        data:Array.from({length:scenario==='closing_auction'?260:scenario==='holding_503_recovery'?Math.max(25,Math.floor((f.ports.nowMs-open)/60000)):25},(_,i)=>({ts:new Date(open+i*60000).toISOString(),open:px+(px===20?(i>=20?(scenario==='atr_veto'?0:.1):i>=15?-.01:0):0),high:px+(px===20?(i>=20?(scenario==='atr_veto'?0:.1):i>=15?-.01:0):0),low:px+(px===20?(i>=20?(scenario==='atr_veto'?0:.1):i>=15?-.01:0):0),close:px+(px===20?(i>=20?(scenario==='atr_veto'?0:.1):i>=15?-.01:0):0),volume:100}))})
    }
    if(URL.canParse(url) && new URL(url).hostname==='query1.finance.yahoo.com')return Response.json({chart:{result:[{meta:{regularMarketPrice:quotePrice,regularMarketTime:Math.floor(f.ports.nowMs/1000)}}]}})
    if(url.includes('taifex'))return new Response('',{status:503})
    throw new Error('unseeded_native_source:'+url)
  }
  try {
    if(['odd_lot_fee','holding_503_recovery'].includes(scenario)) {
      f.sqls.paper.exec('UPDATE paper_accounts SET cash=100000,initial_cash=100000 WHERE id=1')
      f.cfg.position.minPositionValue=1000
    }
    // A non-default KV stop: the armed stop and the sizing stop distance both follow it.
    if(scenario==='odd_lot_fee') f.cfg.exit={...f.cfg.exit,swingHardStopPct:-.05}
    // 8% of 990k is 79.2k: three whole lots at 20 and a 960-share remainder, not a whole-lot budget.
    if(scenario.startsWith('l4_lot_remainder'))f.sqls.paper.exec('UPDATE paper_accounts SET cash=990000,initial_cash=990000 WHERE id=1')
    // The day's buy limit is exactly the first order's cost: the remainder has no budget left at all.
    if(scenario.startsWith('l4_lot_remainder_daily_cap'))f.cfg.position.dailyBuyLimit=60085
    // NT$1,000 of the day's buy limit is left after the first order: 50 shares at 20 cost 1,001 with the NT$1 fee.
    if(scenario==='l4_lot_remainder_fee_cap')f.cfg.position.dailyBuyLimit=61085
    f.kvs.set('trading:risk_config',JSON.stringify(RISK_CONFIG_FIXTURE))
    f.kvs.set('ml:adaptive_params',JSON.stringify({...DEFAULT_ADAPTIVE_PARAMS,recent_accuracy_30d:.6,computed_at:'2026-09-11T14:40:00+08:00',provenance:{...DEFAULT_ADAPTIVE_PARAMS.provenance,source:'ml-controller',fallback:false}}))
    f.sqls.core.exec("INSERT INTO market_risk(date,twii_close,risk_score,risk_level) VALUES('2026-09-11',30000,10,'green'),('2026-09-10',30000,10,'green')")
    f.sqls.market.exec("INSERT INTO market_breadth(date,advance_ratio,bull_alignment_pct) VALUES('2026-09-11',.6,60)")
    f.sqls.market.exec("INSERT INTO market_regime_factor_packets(date,schema_version,score,level,factor_json,contribution_json,source_json,freshness_json,missing_reason_json,lineage_json,generated_at) VALUES('2026-09-11','market-regime-factor-packet-v1',10,'green','[]','{}','{}','{}','{}','{}','2026-09-11T14:00:00Z')")
    f.kvs.set('market_regime_state',JSON.stringify(buildMarketRegimeState({label:'bull_market',runDate:'2026-09-11',computedAt:'2026-09-11T14:00:00Z'})))
    f.seedRiskQuality('2026-09-11')
    f.sqls.learning.exec("CREATE TABLE active8_ensemble_pointer_v1(singleton_id INTEGER PRIMARY KEY,artifact_id TEXT,cohort_id TEXT,payload_checksum TEXT,base_artifact_set_checksum TEXT)")
    const l3={artifact_id:'l3-fixture',cohort_id:'cohort-fixture',payload_checksum:'a'.repeat(64),base_artifact_set_checksum:'b'.repeat(64)}
    f.sqls.learning.prepare('INSERT INTO active8_ensemble_pointer_v1(singleton_id,artifact_id,cohort_id,payload_checksum,base_artifact_set_checksum) VALUES(1,?,?,?,?)').run(...Object.values(l3))
    useV2PrivatePolicy(f.cfg,{schema_version:'l4-distribution-v1',feature_schema:'full-l3-30-all-available-signals-v3',model_checksum:'c'.repeat(64),l3_identity:l3})
    f.kvs.set('trading:config',JSON.stringify(f.cfg))
    if (scenario==='p5_small_trial') {
      for (const pnl of [-2884,-93,-1852]) f.sqls.paper.prepare(`
        INSERT INTO paper_orders(account_id,symbol,side,shares,price,total_cost,note,created_at)
        VALUES(1,'3374','sell',1,20,20,?,'2026-09-11')`).run(JSON.stringify({realized_pnl:pnl}))
      // AUD-21: an account that traded in an earlier session needs that session's close for P8.
      f.sqls.paper.exec("INSERT INTO paper_daily_snapshots(account_id,date,cash,positions_value,total_value,pnl,pnl_pct) SELECT id,'2026-09-11',cash,0,cash,0,0 FROM paper_accounts WHERE id=1")
      assert.equal(f.sqls.paper.prepare('SELECT COUNT(*) n FROM paper_positions').get()?.n,0)
    }
    const account=(await withPaperExecutionScope(f.ports,()=>captureL4AccountContext(f.env,'2026-09-11'))).result
    assert.equal(account.risk_limits.buys_halted,false)
    f.sqls.core.exec("INSERT INTO stocks(id,symbol,name,market) VALUES(1,'2330','fixture','TWSE'),(2,'0050','benchmark','TWSE')")
    const dates:string[]=[]
    for(let ms=Date.parse('2026-09-11T00:00:00Z');dates.length<60;ms-=86400000)
      if(![0,6].includes(new Date(ms).getUTCDay()))dates.unshift(new Date(ms).toISOString().slice(0,10))
    for(const d of dates)f.sqls.market.prepare('INSERT INTO stock_prices(stock_id,date,close) VALUES(2,?,?)').run(d,d===dates.at(-1)?100:98)
    f.sqls.market.exec("INSERT INTO stock_prices(stock_id,date,open,high,low,close,avg_price,volume) VALUES(1,'2026-09-11',20,20.5,19.5,20,20,1000000)")
    // G14: 5% of a 50,000-share 20d average caps every order, and so the L4 target, at 2,500 shares.
    if(scenario==='l4_lot_remainder_g14')f.sqls.market.exec("UPDATE stock_prices SET volume=50000 WHERE stock_id=1")
    if(ownerPriceCase)f.sqls.market.exec("UPDATE stock_prices SET open=599,high=610,low=590,close=599,avg_price=599 WHERE stock_id=1")
    f.sqls.core.prepare(`INSERT INTO daily_recommendations(stock_id,symbol,name,date,rank,score,reason,signal,confidence,has_buy_signal,eligible_for_ml,eligible_for_pending_buy,alpha_allocation)
      VALUES(1,'2330','fixture','2026-09-11',1,50,'synthetic fixture','HOLD',.5,0,1,1,?)`).run(JSON.stringify({engine:'sparse_tangent_inverse_risk',selected:false,hmm_lineage:hmmLineage(JSON.parse(f.kvs.get('market_regime_state')!))}))
    const allocateNative=(context:any,cap=.08)=>{
      const python=process.env.NAV_TEST_PYTHON!
      const script=fileURLToPath(new URL('../../../ml-controller/tests/l4_native_chain_allocator.py',import.meta.url))
      const result=spawnSync(python,['-B',script],{input:JSON.stringify({account:context,identity:l3,hmm_lineage:hmmLineage(JSON.parse(f.kvs.get('market_regime_state')!)),
        reward_ledger:f.sqls.paper.prepare('SELECT payload_json FROM l4_policy_account_rewards_v1 WHERE known_date < ?').all(context.signal_date).map(row=>JSON.parse(String(row.payload_json))),
        constraints:{...V1_SOURCE_CONSTRAINTS,buy_cost:.001425,sell_cost:.004425,name_cap:cap}}),encoding:'utf8'})
      assert.equal(result.status,0,result.stderr)
      const parsed=JSON.parse(result.stdout.split('\n').find(line=>line.startsWith('{"policy"'))!)
      f.cfg.l4Distribution=parsed.policy
      f.kvs.set('trading:config',JSON.stringify(f.cfg))
      return parsed.envelope
    }
    const envelope=allocateNative(account),plan=envelope.plan
    assert.equal(plan.proof.preselection,false)
    assert.ok(plan.input_attribution.candidate_input_checksums['2330'])
    const canonical_payload=envelope.canonical_payload
    await withPaperExecutionScope(f.ports,()=>storeL4PortfolioPlan(f.env,envelope))
    await withPaperExecutionScope(f.ports,()=>setupMorningPendingBuys(f.env))
    const snapshot=(await withPaperExecutionScope(f.ports,()=>loadPendingBuySnapshot(f.env,'2026-09-14',{allowFallbackRecent:false}))).result
    assert.equal(snapshot.pendingBuys.length,1)
    assert.equal(snapshot.pendingBuys[0].symbol,'2330')
    assert.equal(snapshot.pendingBuys[0].ml_entry_price,ownerPriceCase?599:20)
    assert.ok(snapshot.pendingBuys[0].watch_points.includes('l4_execution_reference:canonical_signal_close'))
    assert.equal(snapshot.pendingBuys[0].debate_verdict,'SKIPPED')
    // Publication and entry must work while the advisory debate is pending.
    if(scenario==='daily_orl')await withPaperExecutionScope(f.ports,()=>requestL4Replan(f.env,plan.plan_id,['2330'],'debate_risk_reject'))
    await withPaperExecutionScope(f.ports,async()=>{
      const input={plan_id:plan.plan_id,signal_date:'2026-09-11',context_hash:'f'.repeat(64)}
      const review=await finalizeSinglePlan(f.env,'2026-09-14',input)
      assert.equal(review.ready,true)
      assert.deepEqual(await finalizeSinglePlan(f.env,'2026-09-14',input),review)
      if(scenario==='daily_orl')assert.deepEqual((await readL4ExecutionPlan(f.env))?.execution_review?.weights,plan.weights)
    })
    if(scenario==='missing_book') await withPaperExecutionScope(f.ports,()=>replacePendingBuyState(f.env,{
      tradeDate:'2026-09-14',sourceRecoDate:'2026-09-11',status:'ready',
      pendingBuys:[snapshot.pendingBuys[0],{...snapshot.pendingBuys[0],symbol:'0050',name:'benchmark'}],
    }))
    f.ports.nowMs=Date.parse(scenario==='closing_auction'?'2026-09-14T13:20:00+08:00':'2026-09-14T01:25:00Z')
    if(ownerPriceCase)f.ports.nowMs=Date.parse('2026-09-14T10:35:00+08:00')
    if(scenario.startsWith('clock_domain'))f.ports.nowMs+=10_000
    if(scenario.startsWith('atr_sparse'))await latchAtrOnce(f.env.PAPER_DB,1,'2026-09-14','2330',{
      policy:ATR_ONCE_POLICY,status:'unknown',reason:'swing_atr_warmup_missing',firstSignalMs:Date.parse('2026-09-14T09:20:00+08:00'),
    })
    if(scenario==='all_books_missing') {
      await assert.rejects(withPaperExecutionScope(f.ports,()=>runIntradayCheck(f.env)),/intraday_authoritative_market_data_unavailable_all_symbols/)
      const row:any=f.sqls.paper.prepare("SELECT detail_json FROM paper_execution_events WHERE source=? ORDER BY id DESC LIMIT 1").get(SWING_POLICY_VERSION)
      assert.equal(JSON.parse(row.detail_json).signal.conditions.ma60,true)
      assert.equal(JSON.parse(row.detail_json).signal.conditions.quote,false)
      assert.equal(f.sqls.paper.prepare('SELECT COUNT(*) n FROM paper_order_intents').get()?.n,0)
      return
    }
    if(scenario.startsWith('rotation_')) {
      const guarded=(await withPaperExecutionScope(f.ports,()=>readL4ExecutionPlan(f.env))).result!
      guarded.sealed_execution={schema_version:'l4-sealed-execution-v1',rotation_mode:'selected_ready_or_filled',expiry:'retain_until_next_seal',
        exit_rules:{'3374':{mode:'selected_ready_or_filled',reason:'synthetic_sealed_rotation',credits:[{symbol:'2330',credit_start:0,credit_end:5000}]}}}
      if(scenario==='rotation_sector_reservation') {
        f.sqls.core.exec("UPDATE stocks SET sector='X' WHERE symbol='2330';INSERT INTO stocks(id,symbol,name,market,sector) VALUES(3,'2337','second','TWSE','X')")
        guarded.execution_review!.weights['2337']=.08
        guarded.sealed_execution.exit_rules['3374'].credits!.push({symbol:'2337',credit_start:0,credit_end:5000})
        f.kvs.set('trading:risk_config',JSON.stringify({...RISK_CONFIG_FIXTURE,position:{...RISK_CONFIG_FIXTURE.position,maxPerSector:1}}))
        await withPaperExecutionScope(f.ports,()=>replacePendingBuyState(f.env,{
          tradeDate:'2026-09-14',sourceRecoDate:'2026-09-11',status:'ready',
          pendingBuys:[snapshot.pendingBuys[0],{...snapshot.pendingBuys[0],symbol:'2337',name:'second'}]}))
      }
      const input={plan:guarded,symbol:'3374',reduceShares:30,positions:[{symbol:'3374',shares:30,entry_date:'2026-09-11'}],
        prices:new Map([['3374',20]]),nav:1000000,cfg:f.cfg,
        risk:{halt:false,maxPositionPct:f.cfg.circuit.maxPositionPct,buyConfThreshold:.6,sellConfThreshold:.65,targetExposurePct:.8}}
      const checked=(await withPaperExecutionScope(f.ports,()=>checkL4RotationGate(f.env,input))).result
      assert.ok(checked.evidence!['2330'].preparedGross>=5000,JSON.stringify(checked))
      assert.equal(checked.satisfied,scenario==='rotation_readiness')
      if(scenario==='rotation_sector_reservation')assert.equal(checked.evidence!['2337'].preparedGross,0)
      rotationBookMissing=true
      assert.equal((await withPaperExecutionScope(f.ports,()=>checkL4RotationGate(f.env,input))).result.satisfied,false)
      assert.equal(f.sqls.paper.prepare('SELECT COUNT(*) n FROM paper_orders').get()?.n,0)
      assert.equal(f.sqls.paper.prepare('SELECT COUNT(*) n FROM paper_order_intents').get()?.n,0)
      return
    }
    const result=await withPaperExecutionScope(f.ports,()=>runIntradayCheck(f.env))
    assert.equal(result.production_effect,false)
    if(scenario.startsWith('l4_lot_remainder')) {
      // L4-FILL-LOT-REMAINDER: the first order buys whole lots; the original authorization is the L4 target.
      const buys=()=>f.sqls.paper.prepare("SELECT shares,price,note FROM paper_orders WHERE side='buy' ORDER BY id").all() as any[]
      const reasons=()=>f.sqls.paper.prepare("SELECT status,reason,detail_json FROM paper_execution_events WHERE event_type='pending_buy' ORDER BY id").all() as any[]
      const capped=()=>reasons().filter(e=>e.reason==='l4_target_capped')
      const expectCapped=(detail:string)=>{
        // The terminal pending-buy event is persisted first, then the rotation gate's evidence; both name the original authorization.
        assert.deepEqual(capped().map(e=>[e.status,JSON.parse(e.detail_json).detail]),[['filled',detail],['l4_entry_completed',detail]])
      }
      const tick=async()=>{f.ports.nowMs+=10_000;await withPaperExecutionScope(f.ports,()=>runIntradayCheck(f.env))}
      const [first]=buys(),original=JSON.parse(first.note).entry_authorization
      assert.equal(buys().length,1)
      assert.equal(original.grossBudget,scenario.startsWith('l4_lot_remainder_daily_cap')?60085:scenario==='l4_lot_remainder_fee_cap'?61085:79200)
      assert.equal(original.maxPrice,20)
      assert.ok(reasons().some(e=>e.status==='partially_filled' && e.reason==='l4_target_remaining'),'a remainder is not a filled entry')
      if(scenario==='l4_lot_remainder_g14_cut') {
        // The board book fills one lot of the three-lot order; the remainder continues as board lots.
        assert.equal(first.shares,1000)
        assert.equal(original.requestedShares,3960)
        // G14 (5% of a 10,000-share 20d average) now cuts the 2,000-share board continuation to 500 shares:
        // a smaller order still fits, so it continues as an odd lot, never a capped completion.
        f.sqls.market.exec("UPDATE stock_prices SET volume=10000 WHERE stock_id=1")
        await tick()
        assert.deepEqual(buys().map(o=>o.shares),[1000,500])
        assert.equal(JSON.parse(buys()[1].note).order_intent.orderLegs[0].lotType,'odd_lot')
        assert.equal(capped().length,0)
        return
      }
      if(scenario==='l4_lot_remainder_g14') {
        // G14 cut the 3,000-share order to 2,500, then to two board lots; the target is the cap, not the budget.
        assert.equal(first.shares,2000)
        assert.match(JSON.stringify(JSON.parse(first.note).paper_risk_validation),/G14 cap to 2500 shares/)
        assert.equal(original.requestedShares,2500)
        for(let i=0;i<3;i++)await tick()
        const orders=buys()
        assert.deepEqual(orders.map(o=>o.shares),[2000,500],'the cut is never bought back')
        assert.ok(reasons().some(e=>e.status==='filled' && e.reason==='paper_order_created'))
        assert.equal(capped().length,0)
        return
      }
      assert.equal(first.shares,3000)
      assert.equal(original.requestedShares,Math.floor(original.grossBudget/original.maxPrice))
      if(scenario.startsWith('l4_lot_remainder_daily_cap')) {
        assert.deepEqual([original.grossBudget,original.requestedShares],[60085,3004])
        // A failing board-lot L5 book vetoes an order, but it cannot hide that no budget is left.
        if(scenario==='l4_lot_remainder_daily_cap_l5_veto')boardBidVolume=10
        await tick()
        if(scenario==='l4_lot_remainder_daily_cap_l5_veto')assert.ok(reasons().some(e=>e.reason==='l4_hard_risk_veto'),'the board book fails L5')
        assert.equal(buys().length,1)
        expectCapped(`authorization=${original.id};requested=3004;filled=3000;remaining=4;cause=l4_target_met_or_cash_reserved`)
        return
      }
      if(scenario==='l4_lot_remainder_fee_cap') {
        assert.equal(original.requestedShares,3054)
        await tick()
        // Sized with its fee: 49 shares (980 + NT$1) fit the NT$1,000 left; 50 would be skipped on every tick.
        assert.deepEqual(buys().map(o=>o.shares),[3000,49])
        await tick()
        expectCapped(`authorization=${original.id};requested=3054;filled=3049;remaining=5;cause=budget_below_one_share`)
        return
      }
      assert.equal(original.requestedShares,3960)
      if(scenario==='l4_lot_remainder_expired') {
        f.ports.nowMs=original.expiresAtMs
        await withPaperExecutionScope(f.ports,()=>runIntradayCheck(f.env))
        assert.equal(buys().length,1,'no continuation after the original deadline')
        assert.equal(f.sqls.paper.prepare('SELECT shares FROM paper_positions').get()?.shares,3000)
        assert.equal(capped().length,0,'a passed deadline keeps the original behaviour')
        return
      }
      // Above the original max price: no continuation order, and not a capped completion.
      quotePrice=20.05
      await tick()
      assert.equal(buys().length,1)
      assert.ok(reasons().some(e=>e.reason==='l4_original_entry_price_or_deadline'))
      assert.equal(capped().length,0)
      quotePrice=20
      await tick()
      const orders=buys(),total=orders.reduce((n,o)=>n+o.shares,0)
      assert.equal(orders.length,2)
      // The remainder below one board lot continues as an odd-lot order on the odd-lot book.
      assert.ok(orders[1].shares>0 && orders[1].shares<1000)
      assert.equal(JSON.parse(orders[1].note).order_intent.orderLegs[0].lotType,'odd_lot')
      const reconciliation=JSON.parse(String(f.sqls.paper.prepare("SELECT detail_json FROM paper_execution_events WHERE event_type='paper_broker_reconciliation' ORDER BY id DESC LIMIT 1").get()?.detail_json))
      const matched=JSON.parse(f.artifacts.get(reconciliation.evidence_pointer.r2_key)!).payload.detail
      assert.equal(matched.authoritative_execution_snapshot.lotType,'odd_lot','priced on the odd-lot book')
      assert.equal(matched.paper_depth_match.filledShares,orders[1].shares)
      // Fees reduce current NAV: the 8% name cap leaves one original share unaffordable.
      assert.equal(total,original.requestedShares-1)
      assert.ok(orders.reduce((n,o)=>n+o.shares*o.price,0)<=original.grossBudget)
      for(const o of orders)assert.deepEqual(JSON.parse(o.note).entry_authorization,original)
      assert.equal(f.sqls.paper.prepare('SELECT shares FROM paper_positions').get()?.shares,total)
      assert.deepEqual(f.sqls.paper.prepare("SELECT intent_key FROM paper_order_intents ORDER BY intent_key").all().map((r:any)=>r.intent_key.split(':from:')[1]),['0','3000'])
      assert.equal(capped().length,0)
      // An unaffordable share above the original max price is not a completion: the price may come back.
      quotePrice=20.05
      await tick()
      assert.equal(capped().length,0)
      quotePrice=20
      // The unaffordable share completes the entry on the next tick: filled, never a lasting partial,
      // even when the odd-lot book is unavailable (the budget cap below one share needs no book).
      if(scenario==='l4_lot_remainder_odd_book_down')oddBookDown=true
      await tick()
      expectCapped(`authorization=${original.id};requested=3960;filled=3959;remaining=1;cause=budget_below_one_share`)
      const after=reasons().length
      await tick()
      assert.equal(buys().length,2)
      assert.equal(reasons().length,after,'a completed entry is no longer checked')
      return
    }
    if(['owner_price_626','owner_limit_changed'].includes(scenario)) {
      assert.equal(f.sqls.paper.prepare("SELECT COUNT(*) n FROM paper_orders WHERE side='buy'").get()?.n,0)
      const events=JSON.stringify(f.sqls.paper.prepare('SELECT reason,detail_json FROM paper_execution_events').all())
      assert.match(events,scenario==='owner_price_626'?/swing_chase_limit/:/limit_up_chase/)
      return
    }
    if(['clock_domain_stale','clock_domain_dead_heartbeat'].includes(scenario)) {
      assert.equal(f.sqls.paper.prepare('SELECT COUNT(*) n FROM paper_order_intents').get()?.n,0)
      assert.equal(f.sqls.paper.prepare("SELECT COUNT(*) n FROM paper_orders WHERE side='buy'").get()?.n,0)
      const blocked:any=f.sqls.paper.prepare("SELECT detail_json FROM paper_execution_events WHERE status='allocator_skip' ORDER BY id DESC LIMIT 1").get()
      assert.match(blocked.detail_json,/l5_status=blocked/)
      assert.match(blocked.detail_json,/l5_reasons=execution_book_stale_or_incomplete/)
      return
    }
    if(['wide_live_book','submit_expired'].includes(scenario)) {
      assert.equal(f.sqls.paper.prepare('SELECT COUNT(*) n FROM paper_order_intents').get()?.n,0)
      assert.equal(f.sqls.paper.prepare("SELECT COUNT(*) n FROM paper_orders WHERE side='buy'").get()?.n,0)
      const events=JSON.stringify(f.sqls.paper.prepare('SELECT reason,detail_json FROM paper_execution_events').all())
      assert.match(events,scenario==='wide_live_book'?/wide_l5_spread/:/swing_next_bar_submission_missed/)
      return
    }
    if(scenario==='atr_sparse_missing') {
      assert.equal(warmupRequests,1)
      assert.equal(f.sqls.paper.prepare('SELECT status FROM paper_atr_once_v1').get()?.status,'unknown')
      assert.equal(f.sqls.paper.prepare('SELECT COUNT(*) n FROM paper_order_intents').get()?.n,0)
      assert.equal(f.sqls.paper.prepare("SELECT COUNT(*) n FROM paper_orders WHERE side='buy'").get()?.n,0)
      return
    }
    if(scenario==='atr_sparse_warmup') {
      const atr:any=f.sqls.paper.prepare('SELECT status,first_signal_ms FROM paper_atr_once_v1').get()
      assert.equal(atr.status,'passed');assert.equal(atr.first_signal_ms,Date.parse('2026-09-14T09:20:00+08:00'))
      assert.equal(warmupRequests,1)
    }
    if(scenario==='missing_book') {
      const row:any=f.sqls.paper.prepare("SELECT status,detail_json FROM paper_execution_events WHERE symbol='2330' AND source=? ORDER BY id DESC LIMIT 1").get(SWING_POLICY_VERSION)
      assert.equal(row?.status,'defer')
      const conditions=JSON.parse(row.detail_json).signal.conditions
      assert.equal(conditions.ma60,true)
      assert.equal(conditions.opening_limit,true)
      assert.equal(conditions.quote,false)
      assert.equal(f.sqls.paper.prepare("SELECT COUNT(*) n FROM paper_orders WHERE side='buy'").get()?.n,0)
      return
    }
    if(scenario==='atr_veto') {
      assert.equal(f.sqls.paper.prepare("SELECT COUNT(*) n FROM paper_orders WHERE side='buy'").get()?.n,0)
      assert.equal(f.sqls.paper.prepare('SELECT status FROM paper_atr_once_v1').get()?.status,'veto')
      assert.equal(f.sqls.paper.prepare("SELECT reason FROM paper_execution_events WHERE reason='swing_atr_day_veto' LIMIT 1").get()?.reason,'swing_atr_day_veto')
      return
    }
    const filledShares=ownerPriceCase?Number(f.sqls.paper.prepare('SELECT shares FROM paper_positions').get()?.shares):['odd_lot_fee','holding_503_recovery'].includes(scenario)?31:1000
    assert.ok(filledShares>0)
    assert.equal(f.sqls.paper.prepare('SELECT shares FROM paper_positions').get()?.shares,filledShares)
    if(!ownerPriceCase)assert.equal(f.sqls.paper.prepare('SELECT status FROM paper_order_intents').get()?.status,'partial')
    if(!ownerPriceCase)assert.equal(f.sqls.paper.prepare('SELECT amount FROM paper_settlements').get()?.amount,['odd_lot_fee','holding_503_recovery'].includes(scenario)?621:20028)
    if(scenario==='odd_lot_fee') {
      const buy:any=f.sqls.paper.prepare("SELECT price,commission,total_cost FROM paper_orders WHERE side='buy'").get()
      assert.equal(buy.price,20);assert.equal(buy.commission,1);assert.equal(buy.total_cost,621)
      assert.equal(f.sqls.paper.prepare('SELECT cash FROM paper_accounts').get()?.cash,100000,'unsettled fee must not credit settled cash')
      assert.equal(f.sqls.paper.prepare('SELECT avg_cost FROM paper_positions').get()?.avg_cost,621/31)
    }
    assert.equal(f.sqls.paper.prepare("SELECT COUNT(*) n FROM paper_orders WHERE side='buy'").get()?.n,1)
    const holding:any=f.sqls.paper.prepare('SELECT * FROM paper_positions').get()
    assert.equal(holding.tp1_price,null);assert.equal(holding.tp2_price,null)
    assert.equal(holding.initial_stop,holding.entry_price*(1+f.cfg.exit.swingHardStopPct!))
    const lifecycle=JSON.parse(holding.trade_lifecycle_json)
    assert.equal(lifecycle.swing.entryOrLow,ownerPriceCase?593:20)
    const buyNote=JSON.parse(String(f.sqls.paper.prepare("SELECT note FROM paper_orders WHERE side='buy'").get()?.note))
    const fillEvent=JSON.parse(String(f.sqls.paper.prepare("SELECT detail_json FROM paper_execution_events WHERE event_type='paper_order' AND status IN ('filled','partial') ORDER BY id DESC LIMIT 1").get()?.detail_json))
    const fillDetail=JSON.parse(f.artifacts.get(fillEvent.evidence_pointer.r2_key)!).payload.detail
    for(const contract of [buyNote,fillDetail]) {
      assert.equal(contract.exit_owner,lifecycle.owners.exit)
      assert.equal(contract.fallback_exit_owner,lifecycle.owners.fallbackExit)
      assert.equal(contract.effective_initial_stop,holding.initial_stop)
      assert.equal(contract.effective_tp1,holding.tp1_price)
      assert.equal(contract.effective_tp2,holding.tp2_price)
      assert.equal(contract.exit_input_source,'swing_hard_stop_8')
    }
    // The recorded sizing stop distance is the armed stop's (trading:config.exit.swingHardStopPct).
    assert.equal(buyNote.stop_pct,-f.cfg.exit.swingHardStopPct!)
    assert.equal(holding.initial_stop,holding.entry_price*(1-buyNote.stop_pct))
    assert.equal(buyNote.order_intent.strategyType,SWING_POLICY_VERSION)
    assert.equal(buyNote.order_intent.executionConstraints.swingAuthorization.policy,SWING_POLICY_VERSION)
    assert.equal(buyNote.order_intent.executionConstraints.minVolumeRatio,null)
    assert.equal(buyNote.order_intent.executionConstraints.minRangePosition,null)
    assert.deepEqual(fillDetail.swing_authorization,buyNote.order_intent.executionConstraints.swingAuthorization)
    assert.match(JSON.stringify(result.notifications),new RegExp(SWING_POLICY_VERSION))
    assert.doesNotMatch(JSON.stringify(result.notifications),/TP1|TP2/)
    if(scenario==='l4_partial_continuation') {
      const original=buyNote.entry_authorization
      assert.ok(original.requestedShares>filledShares)
      for(let i=0;i<4;i++) {
        f.ports.nowMs+=10_000
        await withPaperExecutionScope(f.ports,()=>runIntradayCheck(f.env))
      }
      const orders:any[]=f.sqls.paper.prepare("SELECT * FROM paper_orders WHERE side='buy' ORDER BY id").all()
      const total=orders.reduce((n,o)=>n+o.shares,0)
      // Fees reduce current NAV: the hard 8% name cap can legitimately leave
      // one original share unfilled. Original authorization is a ceiling.
      assert.equal(total,original.requestedShares-1)
      assert.ok(orders.length>1)
      for(const o of orders)assert.deepEqual(JSON.parse(o.note).entry_authorization,original)
      const retained:any=f.sqls.paper.prepare('SELECT * FROM paper_positions').get()
      assert.equal(retained.shares,total)
      const cost=orders.reduce((n,o)=>n+o.total_cost,0)
      assert.ok(Math.abs(retained.avg_cost-cost/total)<1e-8)
      assert.equal(retained.entry_date,holding.entry_date)
      f.ports.nowMs=original.expiresAtMs
      await withPaperExecutionScope(f.ports,()=>runIntradayCheck(f.env))
      assert.equal(f.sqls.paper.prepare("SELECT SUM(shares) n FROM paper_orders WHERE side='buy'").get()?.n,total)
      f.ports.nowMs=Date.parse('2026-09-14T13:35:00+08:00')
      await withPaperExecutionScope(f.ports,()=>runDailySnapshot(f.env))
      const snapshot:any=f.sqls.paper.prepare('SELECT * FROM paper_daily_snapshots ORDER BY date DESC LIMIT 1').get()
      assert.ok(Math.abs(snapshot.total_value-(1_000_000-cost+total*20))<1e-6,JSON.stringify(snapshot))
      return
    }
    if(scenario.startsWith('hold_owner_')) {
      if(scenario==='hold_owner_repair') {
        // Reproduce the exact owner corruption observed after the production hold poll.
        lifecycle.owners.exit='tw_equity_exit_fusion_v2'
        lifecycle.owners.fallbackExit='paper_sltp_atr_trailing_v1'
        lifecycle.exit.fallbackOwner='paper_sltp_atr_trailing_v1'
        lifecycle.entry.s12={structureStop:holding.initial_stop,exitPlan:{trailingInitial:holding.initial_stop}}
        f.sqls.paper.prepare('UPDATE paper_positions SET trade_lifecycle_json=? WHERE symbol=?')
          .run(JSON.stringify(lifecycle),'2330')
      }
      for(let i=0;i<3;i++) {
        f.ports.nowMs+=60_000
        await withPaperExecutionScope(f.ports,()=>pollIntradayStopLoss(f.env,{halt:false,forceLiquidate:false,targetExposurePct:1,maxPositionPct:.2} as any))
        const stored:any=f.sqls.paper.prepare('SELECT * FROM paper_positions WHERE symbol=?').get('2330')
        const after=JSON.parse(stored.trade_lifecycle_json)
        assert.equal(after.owners.entry,SWING_POLICY_VERSION)
        assert.equal(after.owners.exit,SWING_POLICY_VERSION)
        assert.equal(after.owners.fallbackExit,SWING_POLICY_VERSION)
        assert.equal(after.exit.fallbackOwner,SWING_POLICY_VERSION)
        assert.equal(after.exit.initialStop,holding.initial_stop)
        assert.equal(after.exit.tp1,null);assert.equal(after.exit.tp2,null)
        assert.equal(stored.shares,filledShares)
        assert.equal(stored.tp1_price,null);assert.equal(stored.tp2_price,null)
        assert.equal(f.sqls.paper.prepare("SELECT COUNT(*) n FROM paper_orders WHERE side='sell'").get()?.n,0)
      }
      return
    }
    if(ownerPriceCase) {
      assert.equal(holding.entry_price,622)
      assert.equal(buyNote.order_intent.executionConstraints.swingAuthorization.maxBuyPrice,625)
      const atr:any=f.sqls.paper.prepare('SELECT status,first_signal_ms FROM paper_atr_once_v1').get()
      assert.equal(atr.status,'passed')
      assert.equal(atr.first_signal_ms,Date.parse('2026-09-14T09:45:00+08:00'))
      return
    }
    if(scenario==='holding_503_recovery') {
      holdingUnavailable=true
      f.ports.nowMs=Date.parse('2026-09-14T01:30:00Z')
      const blocked=await withPaperExecutionScope(f.ports,()=>runIntradayCheck(f.env))
      assert.equal(blocked.result.status,'partial')
      assert.deepEqual(blocked.result.missing_symbols,['2330'])
      const latest:any=f.sqls.paper.prepare("SELECT detail_json FROM paper_execution_events WHERE source=? ORDER BY id DESC LIMIT 1").get(SWING_POLICY_VERSION)
      assert.equal(JSON.parse(latest.detail_json).signal.signalMs,f.ports.nowMs,'holding 503 must not suppress the new complete-bar assessment')
      // PAPER-EXEC-FILL-GAP E4: the held 2330 is marked at its previous close (AUD-20); only this buy waits, on its own
      // unavailable odd-lot book, instead of a tick-wide holding-risk block.
      assert.equal(f.sqls.paper.prepare("SELECT reason FROM paper_execution_events ORDER BY id DESC LIMIT 1").get()?.reason,'l4_odd_lot_book_not_ready')
      assert.equal(f.sqls.paper.prepare("SELECT COUNT(*) n FROM paper_orders WHERE side='buy'").get()?.n,1,'no exposure increase while the odd-lot book is unavailable')
      assert.equal(f.sqls.paper.prepare('SELECT shares FROM paper_positions').get()?.shares,31)
      holdingUnavailable=false
      f.ports.nowMs=Date.parse('2026-09-14T01:35:00Z')
      const recovered=await withPaperExecutionScope(f.ports,()=>runIntradayCheck(f.env))
      assert.equal(recovered.result.status,'ok')
      assert.deepEqual(recovered.result.missing_symbols,[])
      const recoveredSignal:any=f.sqls.paper.prepare("SELECT detail_json FROM paper_execution_events WHERE source=? ORDER BY id DESC LIMIT 1").get(SWING_POLICY_VERSION)
      assert.equal(JSON.parse(recoveredSignal.detail_json).signal.signalMs,f.ports.nowMs)
      // L4-FILL-WINDOW-EXTEND: the 31-share partial entry is a continuation until the 13:20 deadline fixed at its
      // first fill, not an existing daily position; once holding risk evidence recovers it continues under the
      // original authorization (same id, max price and budget).
      assert.equal(f.sqls.paper.prepare("SELECT reason FROM paper_execution_events WHERE status='allocator_add' ORDER BY id DESC LIMIT 1").get()?.reason,'l4_target_reconciliation')
      const orders=f.sqls.paper.prepare("SELECT note FROM paper_orders WHERE side='buy' ORDER BY id").all() as any[]
      assert.equal(orders.length,2)
      assert.deepEqual(JSON.parse(orders[1].note).entry_authorization,JSON.parse(orders[0].note).entry_authorization)
      return
    }
    if(scenario==='p5_small_trial') {
      assert.equal(f.sqls.paper.prepare("SELECT COUNT(*) n FROM paper_orders WHERE side='sell'").get()?.n,3)
      assert.equal(f.sqls.paper.prepare('SELECT COUNT(*) n FROM paper_p5_rearms_v1').get()?.n,0)
      assert.equal(f.sqls.paper.prepare("SELECT COUNT(*) n FROM paper_execution_events WHERE reason='portfolio_risk_halt'").get()?.n,0)
      assert.ok(Number(holding.shares)*Number(holding.entry_price)<=1_000_000*.04)
      return
    }
    if(['controller_static_book'].includes(scenario))return
    for(let i=0;i<2;i++){
      f.ports.nowMs+=300000
      await withPaperExecutionScope(f.ports,()=>runIntradayCheck(f.env))
    }
    assert.equal(f.sqls.paper.prepare("SELECT COUNT(*) n FROM paper_orders WHERE side='buy'").get()?.n,1)
    assert.equal(f.sqls.paper.prepare('SELECT shares FROM paper_positions').get()?.shares,filledShares)
    if(scenario==='unchanged_stream_book' || scenario==='atr_sparse_warmup')return
    // Continue the very same account and actual filled lot across sessions.
    const sessions:string[]=[]
    for(let ms=Date.parse('2026-09-14T00:00:00Z');sessions.length<21;ms+=86400000)
      if(![0,6].includes(new Date(ms).getUTCDay()))sessions.push(new Date(ms).toISOString().slice(0,10))
    const exitDay=scenario==='20_sessions'?sessions[20]:sessions[1]
    for(const day of sessions.filter(d=>d<exitDay)) {
      f.sqls.market.prepare('INSERT INTO stock_prices(stock_id,date,close) VALUES(2,?,100)').run(day)
      f.sqls.market.prepare('INSERT INTO stock_prices(stock_id,date,close) VALUES(1,?,?)').run(day,scenario==='daily_orl'?19.8:20)
    }
    quotePrice=['hard_stop','closing_auction','clock_domain','odd_lot_fee'].includes(scenario)?18.3:20
    f.ports.nowMs=Date.parse(exitDay+(scenario==='20_sessions'?'T13:24:00+08:00':scenario==='closing_auction'?'T13:25:00+08:00':'T09:05:00+08:00'))
    await withPaperExecutionScope(f.ports,()=>pollIntradayStopLoss(f.env,{halt:false,forceLiquidate:false,targetExposurePct:1,maxPositionPct:.2} as any))
    if(scenario==='closing_auction') {
      assert.equal(f.sqls.paper.prepare("SELECT COUNT(*) n FROM paper_orders WHERE side='sell'").get()?.n,0)
      const blocked:any=f.sqls.paper.prepare('SELECT shares,trade_lifecycle_json FROM paper_positions').get()
      assert.equal(blocked.shares,1000)
      assert.equal(JSON.parse(blocked.trade_lifecycle_json).swing.pendingExit.reason,'swing_hard_stop_8')
      quotePrice=20 // A rebound must not erase the deferred disaster exit.
      f.ports.nowMs=Date.parse(sessions[2]+'T09:05:00+08:00')
      await withPaperExecutionScope(f.ports,()=>pollIntradayStopLoss(f.env,{halt:false,forceLiquidate:false,targetExposurePct:1,maxPositionPct:.2} as any))
    }
    if(scenario==='odd_lot_fee') {
      // 09:05 is before the odd-lot first match (09:10 until 2026-12-07): the 31-share hard stop waits, as in 2072.
      assert.equal(f.sqls.paper.prepare("SELECT COUNT(*) n FROM paper_orders WHERE side='sell'").get()?.n,0)
      assert.equal(f.sqls.paper.prepare("SELECT reason FROM paper_execution_events WHERE side='sell' ORDER BY id DESC LIMIT 1").get()?.reason,'tw_equity_odd_lot_waiting_first_match')
      assert.equal(f.sqls.paper.prepare('SELECT shares FROM paper_positions').get()?.shares,31)
      f.ports.nowMs=Date.parse(exitDay+'T09:15:00+08:00')
      await withPaperExecutionScope(f.ports,()=>pollIntradayStopLoss(f.env,{halt:false,forceLiquidate:false,targetExposurePct:1,maxPositionPct:.2} as any))
    }
    const exits:any[]=f.sqls.paper.prepare("SELECT * FROM paper_orders WHERE side='sell'").all()
    assert.equal(exits.length,1,JSON.stringify(f.sqls.paper.prepare("SELECT reason,detail_json FROM paper_execution_events WHERE side='sell'").all()))
    assert.match(exits[0].note,new RegExp('swing_'+(['closing_auction','clock_domain','odd_lot_fee'].includes(scenario)?'hard_stop':scenario)))
    if(scenario==='odd_lot_fee')assert.equal(exits[0].commission,1,'odd-lot hard-stop sell uses the same NT$1 minimum')
    assert.equal(f.sqls.paper.prepare('SELECT COUNT(*) n FROM paper_positions WHERE shares>0').get()?.n,0)
  } finally {f.close()}
})
