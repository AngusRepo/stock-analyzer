import assert from 'node:assert/strict'
import test from 'node:test'
import { rotationCreditsSatisfied,checkL4RotationGate } from './l4RotationGate'
import { l4NativeFixture } from './l4NativeFixture.testSupport'
import { withPaperExecutionScope } from './paperExecutionScope'
import { l4TargetExitShares,validateL4PortfolioPlan } from './l4PortfolioPlan'
import { resolvePositionExit } from './positionExitArbiter'
import { l4CappedEntryDetail } from './paperEntryTasks'
import { L4_ENTRY_CONTINUATION_UNTIL_NOTE, recordL4EntryCappedCompletion } from './l4EntryContinuation'
import { readFileSync } from 'node:fs'
import { sealDailyReview, persistDailyReview } from './paperDailyPlan'
import { assessSecondBreakout, authorizeSecondBreakout } from './paperSecondBreakout'
import { atrPriorWarmupFromTrs } from './atrPriorWarmup'
import { latchSecondBreakout } from './paperSecondBreakoutState'
import { replacePendingBuyState } from './pendingBuyStore'
import { RISK_CONFIG_FIXTURE } from './riskConfig.testSupport'
import { SWING_POLICY_VERSION } from './paperSwingPolicy'
import { getAvailableCash, getSettlementDate } from './dateUtils'
import { executePaperSellBatch } from './paperSellTransaction'
import { calcCommission, calcTax } from './paperTradeMath'

const plan:any={schema_version:'l4-portfolio-plan-v1',owner:'l4_distribution',account_id:1,
  signal_date:'2026-10-13',plan_id:'a'.repeat(64),parent_plan_id:null,model_checksum:'b'.repeat(64),policy_identity:'c'.repeat(64),
  nav_at_decision:961382.63,account_anchor:{order_watermark:98,cash:963968.63,positions:[{symbol:'3374',shares:204}],settlement:{unsettledBuyAmount:97548,unsettledSellAmount:0}},
  weights:{'3374':0,'2327':.125},targets:{'3374':{weight:0,current_weight:.09877648819180351,locked:false,expected_return_gross:.01595809},
    '2327':{weight:.125,current_weight:0,locked:false,expected_return_gross:.03042264}},
  constraints:{exposure_cap:.45,name_cap:.125,min_weight:.03,max_positions:5},
  proof:{within_tolerance:true,preselection:false,absolute_objective_gap:0,tolerance:1e-8,evaluated_candidate_count:2},
  sealed_execution:{schema_version:'l4-sealed-execution-v1',rotation_mode:'selected_ready_or_filled',expiry:'retain_until_next_seal',
    exit_rules:{'3374':{mode:'selected_ready_or_filled',reason:'positive_incumbent_conditional_rotation',expiry:'retain_until_next_seal',
      credits:[{symbol:'2327',credit_start:0,credit_end:94407.32}]}}}}
test('3374 zero is deferred until its sealed2327 leg qualifies; original plans retain their original behavior',()=>{
  const input={plan,symbol:'3374',shares:204,price:470.5,nav:961382.63,minTradeValue:30000}
  assert.equal(l4TargetExitShares(input),0)
  assert.equal(l4TargetExitShares({...input,rotationSatisfied:true}),204)
  const original=structuredClone(plan);delete original.sealed_execution
  assert.equal(l4TargetExitShares({...input,plan:original}),204)
  assert.equal(resolvePositionExit({positionShares:204,positionDecision:{action:'full_sell',reason:'hard stop',exitIntentKind:'risk_stop'}}).decision.action,'full_sell')
})
test('100 filled2327 shares are insufficient;193 qualify; expired readiness cannot sell',()=>{
  const credits=plan.sealed_execution.exit_rules['3374'].credits
  assert.equal(rotationCreditsSatisfied(credits,{'2327':{grossCredit:100*622,preparedGross:0}},1000),false)
  assert.equal(rotationCreditsSatisfied(credits,{'2327':{grossCredit:193*622,preparedGross:0}},1000),true)
  assert.equal(rotationCreditsSatisfied(credits,{'2327':{grossCredit:0,preparedGross:193*622,validUntilMs:2000}},1999),true)
  assert.equal(rotationCreditsSatisfied(credits,{'2327':{grossCredit:0,preparedGross:193*622,validUntilMs:2000}},2000),false)
  assert.equal(rotationCreditsSatisfied(credits,{'2337':{grossCredit:200000,preparedGross:0}},1000),false)
})
test('tampered replacement, reused credit and inherited correlation growth are rejected',()=>{
  const missing=structuredClone(plan);missing.sealed_execution.exit_rules['3374'].credits[0].symbol='1101'
  assert.throws(()=>validateL4PortfolioPlan(missing),/credit_invalid/)
  const reused=structuredClone(plan);reused.sealed_execution.exit_rules['3374'].credits.push({...reused.sealed_execution.exit_rules['3374'].credits[0]})
  assert.throws(()=>validateL4PortfolioPlan(reused),/credit_reused/)
  const pair=structuredClone(plan);pair.targets['3374'].weight=pair.weights['3374']=.075;delete pair.sealed_execution
  pair.constraints.excluded_pairs=[['3374','2327']]
  assert.throws(()=>validateL4PortfolioPlan(pair),/pair_limit_exceeded/)
})

test('rotation adapter uses actual same-plan ledger and retained shares; unrelated or exited fills cannot release3374',async()=>{
  const f=l4NativeFixture(),p=structuredClone(plan)
  f.ports.nowMs=Date.parse('2026-10-14T11:20:20+08:00')
  p.execution_review={tradeDate:'2026-10-14',weights:p.weights}
  try {
    const add=(shares:number,note:string)=>f.sqls.paper.prepare(`INSERT INTO paper_orders(account_id,symbol,side,shares,price,total_cost,note,created_at)
      VALUES(1,'2327','buy',?,622,?,?,'2026-10-14 03:20:00')`).run(shares,shares*622,note)
    add(1,'legacy human memo');add(193,JSON.stringify({l4_plan_id:p.plan_id}))
    const input={plan:p,symbol:'3374',reduceShares:204,nav:961382.63,cfg:f.cfg,
      positions:[{symbol:'3374',shares:204,entry_date:'2026-10-13'},{symbol:'2327',shares:193,entry_date:'2026-10-14'}],
      prices:new Map([['3374',470.5],['2327',622]]),risk:{halt:true,maxPositionPct:0,buyConfThreshold:.6,sellConfThreshold:.65}}
    const check=(i=input)=>withPaperExecutionScope(f.ports,()=>checkL4RotationGate(f.env,i))
    assert.equal((await check()).result.reason,'selected_fills_confirmed')
    assert.equal((await check({...input,positions:[input.positions[0]]})).result.satisfied,false)
    assert.equal((await check({...input,positions:[input.positions[0],{...input.positions[1],shares:100}]})).result.satisfied,false)
    f.sqls.paper.exec('DELETE FROM paper_orders')
    add(193,JSON.stringify({l4_plan_id:'f'.repeat(64)}))
    assert.equal((await check()).result.satisfied,false)
  } finally {f.close()}
})

test('L4-FILL-LOT-REMAINDER: a completed entry (whole target or capped target) earns the one-share allowance; a live remainder does not',async()=>{
  const f=l4NativeFixture(),p=structuredClone(plan),day='2026-10-14'
  f.ports.nowMs=Date.parse(`${day}T11:20:20+08:00`)
  p.execution_review={tradeDate:day,weights:p.weights}
  const auth=(requestedShares:number)=>({schema:'l4-entry-authorization-v1',id:`${p.plan_id}:${'d'.repeat(64)}:${day}:2327`,planId:p.plan_id,
    review:'d'.repeat(64),tradeDate:day,symbol:'2327',requestedShares,maxPrice:39.8,grossBudget:59_261,expiresAtMs:Date.parse(`${day}T11:21:00+08:00`)})
  const add=(shares:number,a:any)=>f.sqls.paper.prepare(`INSERT INTO paper_orders(account_id,symbol,side,shares,price,total_cost,note,created_at)
    VALUES(1,'2327','buy',?,39.8,?,?,'2026-10-14 03:20:00')`).run(shares,shares*39.8,JSON.stringify({l4_plan_id:p.plan_id,entry_authorization:a,paper_child_terminal:true}))
  // The same writer the entry path uses for its capped completion evidence.
  const cap=async(a:any,filled:number)=>assert.equal((await withPaperExecutionScope(f.ports,()=>recordL4EntryCappedCompletion(f.env,day,'2327',
    l4CappedEntryDetail({authorization:a,filledShares:filled,grossSpent:filled*39.8,remainingShares:a.requestedShares-filled,continuationUntilMs:a.expiresAtMs},'budget_below_one_share')))).result,true)
  // credit_end is the filled gross plus exactly one share at maxPrice: only the allowance can satisfy it.
  const check=(shares:number)=>{
    p.sealed_execution.exit_rules['3374'].credits=[{symbol:'2327',credit_start:0,credit_end:shares*39.8+39.8}]
    return withPaperExecutionScope(f.ports,()=>checkL4RotationGate(f.env,{plan:p,symbol:'3374',reduceShares:204,nav:961382.63,cfg:f.cfg,
      positions:[{symbol:'3374',shares:204,entry_date:'2026-10-13'},{symbol:'2327',shares,entry_date:day}],
      prices:new Map([['3374',470.5],['2327',39.8]]),risk:{halt:true,maxPositionPct:0,buyConfThreshold:.6,sellConfThreshold:.65} as any})).then(r=>r.result.satisfied)
  }
  try {
    // (a) A whole-lot budget fills its whole target, as before the fix.
    add(2000,auth(2000))
    assert.equal(await check(2000),true)
    f.sqls.paper.exec('DELETE FROM paper_orders')
    // (c) A remainder still continuing is not complete: no allowance.
    const a=auth(1488)
    add(1000,a)
    assert.equal(await check(1000),false)
    // Evidence for another filled count (written before a later fill) does not complete this position.
    await cap(a,999)
    assert.equal(await check(1000),false)
    add(487,a)
    assert.equal(await check(1487),false)
    // Another authorization's capped completion does not count.
    await cap({...a,id:a.id.replace(':2327',':2330')},1487)
    assert.equal(await check(1487),false)
    // (b) Capped one share short: complete, allowance granted.
    await cap(a,1487)
    assert.equal(await check(1487),true)
  } finally {f.close()}
})

test('L4-FILL-WINDOW-EXTEND: a held replacement continues past the 30-minute recovery window to its fixed deadline; a first entry does not',async()=>{
  // Second-breakout day: the signal at 09:20 authorizes recovery until 09:50; the first fill fixed the continuation at 13:20.
  const f=l4NativeFixture(),day='2026-10-16',at=(clock:string)=>Date.parse(`${day}T${clock.length===5?clock+':00':clock}+08:00`)
  const id='a'.repeat(64),until=at('13:20')
  f.env.PAPER_DAILY_PLAN_OWNER='premarket_once_v1'
  f.env.PAPER_INTRADAY_ENTRY_OWNER=SWING_POLICY_VERSION
  f.env.SHIOAJI_PROXY_URL='https://fixture.invalid'
  f.kvs.set('trading:risk_config',JSON.stringify(RISK_CONFIG_FIXTURE))
  f.sqls.paper.exec(readFileSync(new URL('../../domain-migrations/paper/0007_daily_plan_reviews.sql',import.meta.url),'utf8'))
  f.ports.fetchFrozen=async(input:RequestInfo|URL,init?:RequestInit)=>{
    const url=String(input),time=new Date(f.ports.nowMs).toISOString()
    const odd=url.includes('lot_type=odd_lot') || String(init?.body ?? '').includes('odd_lot')
    const quote={symbol:'2327',status:'ok',source_time:time,received_at:time,confirmed_at:time,quote_age_ms:0,source_age_ms:0,
      lot_type:odd?'odd_lot':'board_lot',volume_unit:odd?'shares':'lots',last:101,price:101,open:100,high:101,low:100,reference_price:100,total_volume:100000,
      bid:100.5,ask:101,bid_prices:[100.5,100,99.9,99.8,99.7],ask_prices:[101,101.5,102,102.5,103],
      bid_volume:10000,ask_volume:10000,bid_volumes:Array(5).fill(10000),ask_volumes:Array(5).fill(10000)}
    if(url.includes('orderbooks') || url.includes('snapshots') || url.includes('/quotes'))return Response.json({data:{'2327':quote}})
    if(url.includes('/orderbook/') || url.includes('/snapshot/'))return Response.json({data:quote})
    if(url.includes('trend'))return Response.json({slope_5min:.002})
    throw new Error('unseeded_native_source:'+url)
  }
  const base:any={schema_version:'l4-portfolio-plan-v1',owner:'l4_distribution',account_id:1,
    signal_date:'2026-10-15',plan_id:id,parent_plan_id:null,policy_identity:'b'.repeat(64),model_checksum:'c'.repeat(64),
    nav_at_decision:1e6,account_anchor:{order_watermark:0,cash:1e6,positions:[],settlement:{unsettledBuyAmount:0,unsettledSellAmount:0}},
    weights:{'2327':.125},targets:{'2327':{weight:.125,current_weight:0,locked:false,expected_return_gross:.03}},
    constraints:{exposure_cap:.45,name_cap:.125,min_weight:.03,max_positions:5},
    proof:{within_tolerance:true,absolute_objective_gap:0,tolerance:1e-8,evaluated_candidate_count:1,preselection:false},
    opb:{enabled:false,status:'fixed_policy',arm_id:'base'}}
  const review=await sealDailyReview({plan:base,tradeDate:day,contextHash:'d'.repeat(64),nowMs:at('08:00'),restrictions:[]})
  f.sqls.paper.prepare('INSERT INTO l4_portfolio_plans_v1(plan_id,account_id,signal_date,policy_identity,allocation_snapshot_id,payload_json,activated) VALUES(?,1,?,?,?,?,1)')
    .run(id,base.signal_date,base.policy_identity,'f'.repeat(64),JSON.stringify(base))
  f.sqls.paper.prepare('UPDATE l4_portfolio_head_v1 SET plan_id=? WHERE account_id=1').run(id)
  await persistDailyReview(f.env.PAPER_DB,base,review,review.finalizedAtMs)
  // The saved, authorized second breakout: four 5-minute bars, the last breaking out at 09:20.
  const open=at('09:00'),bars=[100,100,100,101].flatMap((close,n)=>Array.from({length:5},(_,i)=>({startMs:open+(n*5+i)*60000,open:close,high:close,low:close,close,volume:100})))
  const signal:any={tradeDate:day,nowMs:at('09:20'),label:'start',bars,benchmarkBars:bars.map(b=>({...b,open:100,high:100,low:100,close:100})),
    previousClose:100,benchmarkPreviousClose:100,previousSession:'2026-10-15',
    benchmarkPriorCloses:Array.from({length:60},(_,i)=>({date:new Date(Date.UTC(2026,7,17+i)).toISOString().slice(0,10),close:i===59?100:98})),
    quote:{price:101,observedAtMs:at('09:20')},limitUp:110,maxBuyPrice:103,boughtToday:false,alreadyHeld:false,planReady:true,candidateAllowed:true}
  const saved=authorizeSecondBreakout(signal,assessSecondBreakout(signal,atrPriorWarmupFromTrs([0,0,0,0])))
  assert.equal(saved.authorization?.submitUntilMs,at('09:50'))
  await withPaperExecutionScope(f.ports,()=>latchSecondBreakout(f.env.PAPER_DB,1,day,'2327',saved))
  await withPaperExecutionScope(f.ports,()=>replacePendingBuyState(f.env,{tradeDate:day,sourceRecoDate:'2026-10-15',status:'ready',
    pendingBuys:[{symbol:'2327',name:'fixture',signal:'HOLD',confidence:.5,ml_entry_price:100,ml_stop_loss:null,ml_target1:null,ml_target2:null,
      reason:'fixture',watch_points:['l4_plan:'+id],debate_verdict:'PENDING',risk_pct:0,kelly_pct:null}]}))
  // First fill: one board lot of a 3,000-share target at 09:25; the authorization expired at 09:50, the note fixes the continuation at 13:20.
  // The remainder is whole lots; an odd-lot remainder's readiness is covered in paperOddLotQuote.test.ts.
  const a={schema:'l4-entry-authorization-v1',id:`${id}:${review.checksum}:${day}:2327`,planId:id,review:review.checksum,tradeDate:day,
    symbol:'2327',requestedShares:3000,maxPrice:103,grossBudget:309_000,expiresAtMs:at('09:50')}
  f.sqls.paper.prepare(`INSERT INTO paper_orders(account_id,symbol,side,shares,price,total_cost,note,created_at) VALUES(1,'2327','buy',1000,101,101000,?,'${day} 01:25:00')`)
    .run(JSON.stringify({l4_plan_id:id,entry_authorization:a,paper_child_terminal:true,[L4_ENTRY_CONTINUATION_UNTIL_NOTE]:until}))
  // 3374's sale needs 301,000 of 2327: the 101,000 filled plus the 2,000-share remainder prepared at 101.
  const plan={...base,execution_review:review,sealed_execution:{schema_version:'l4-sealed-execution-v1',rotation_mode:'selected_ready_or_filled',expiry:'retain_until_next_seal',
    exit_rules:{'3374':{mode:'selected_ready_or_filled',reason:'synthetic_sealed_rotation',credits:[{symbol:'2327',credit_start:0,credit_end:301_000}]}}}}
  const check=(clock:string,held=true,riskOverride:Record<string,unknown>={})=>{f.ports.nowMs=at(clock)
    return withPaperExecutionScope(f.ports,()=>checkL4RotationGate(f.env,{plan,symbol:'3374',reduceShares:30,nav:4e6,cfg:f.cfg,
      positions:[{symbol:'3374',shares:30,entry_date:'2026-10-15'},...held?[{symbol:'2327',shares:1000,entry_date:day}]:[]],
      prices:new Map([['3374',20],['2327',101]]),
      risk:{halt:false,maxPositionPct:f.cfg.circuit.maxPositionPct,buyConfThreshold:.6,sellConfThreshold:.65,targetExposurePct:.8,...riskOverride} as any})).then(r=>r.result)
  }
  try {
    // (a) 10:00 is past 09:50 but before 13:20: the remainder is prepared, and its readiness is live now.
    const late=await check('10:00')
    assert.equal(late.satisfied,true,JSON.stringify(late))
    assert.equal(late.evidence!['2327'].grossCredit,101_000)
    assert.equal(late.evidence!['2327'].preparedGross,2000*101)
    assert.ok(late.validUntilMs!>at('10:00') && late.validUntilMs!<=until,'readiness expires with the book, never after the continuation deadline')
    // The single-name cap reaches the replacement buy (l4RotationGate nameCap): 0.25 x 4,000,000 leaves the 2,000-share
    // remainder. A 0.075 cap leaves 300,000 - 101,000 held = 199,000, one board lot, so 3374's 301,000 credit is short.
    // Both owners of that cap: risk_config maxSingleNamePct, and the new-buy P7 scale (Wei 11/30: P7 shrinks new buys only).
    const p7=await check('10:00',true,{newBuyNameScale:.3})
    assert.equal(p7.satisfied,false,JSON.stringify(p7))
    assert.equal(p7.evidence!['2327'].preparedGross,1000*101)
    f.kvs.set('trading:risk_config',JSON.stringify({...RISK_CONFIG_FIXTURE,position:{...RISK_CONFIG_FIXTURE.position,maxSingleNamePct:.075}}))
    const capped=await check('10:00')
    assert.equal(capped.satisfied,false,JSON.stringify(capped))
    assert.equal(capped.evidence!['2327'].preparedGross,1000*101)
    f.kvs.set('trading:risk_config',JSON.stringify(RISK_CONFIG_FIXTURE))
    // A second before the deadline the readiness ends at 13:20, not when the book ages out.
    const last=await check('13:19:59')
    assert.equal(last.satisfied,true,JSON.stringify(last))
    assert.equal(last.validUntilMs,until)
    // The continuation ends at 13:20.
    const ended=await check('13:20')
    assert.equal(ended.satisfied,false)
    assert.equal(ended.evidence!['2327'].preparedGross,0)
    // A first entry (not held, no continuation) keeps the 30-minute window.
    f.sqls.paper.exec('DELETE FROM paper_orders')
    const first=await check('10:00',false)
    assert.equal(first.satisfied,false)
    assert.equal(first.evidence!['2327'].preparedGross,0)
  } finally {f.close()}
})

test('Card #711 parity: rotation gate simulated buying power equals post-sell getAvailableCash read by entry path', async () => {
  const f = l4NativeFixture()
  const day = '2026-10-16'
  const prevDay = '2026-10-15'
  const at = (clock: string) => Date.parse(`${day}T${clock.length === 5 ? clock + ':00' : clock}+08:00`)
  const id = 'a'.repeat(64)
  f.env.PAPER_DAILY_PLAN_OWNER = 'premarket_once_v1'
  f.env.PAPER_INTRADAY_ENTRY_OWNER = SWING_POLICY_VERSION
  f.env.SHIOAJI_PROXY_URL = 'https://fixture.invalid'
  f.kvs.set('trading:risk_config', JSON.stringify(RISK_CONFIG_FIXTURE))
  f.sqls.paper.exec(readFileSync(new URL('../../domain-migrations/paper/0007_daily_plan_reviews.sql', import.meta.url), 'utf8'))
  f.ports.fetchFrozen = async (input: RequestInfo | URL, init?: RequestInit) => {
    const url = String(input), time = new Date(f.ports.nowMs).toISOString()
    const odd = url.includes('lot_type=odd_lot') || String(init?.body ?? '').includes('odd_lot')
    const quote = {
      symbol: '2327', status: 'ok', source_time: time, received_at: time, confirmed_at: time,
      quote_age_ms: 0, source_age_ms: 0, lot_type: odd ? 'odd_lot' : 'board_lot', volume_unit: odd ? 'shares' : 'lots',
      last: 100, price: 100, open: 100, high: 100, low: 100, reference_price: 100, total_volume: 100000,
      bid: 99.5, ask: 100, bid_prices: [99.5, 99, 98.5, 98, 97.5], ask_prices: [100, 100.5, 101, 101.5, 102],
      bid_volume: 10000, ask_volume: 10000, bid_volumes: Array(5).fill(10000), ask_volumes: Array(5).fill(10000),
    }
    if (url.includes('orderbooks') || url.includes('snapshots') || url.includes('/quotes')) return Response.json({ data: { '2327': quote } })
    if (url.includes('/orderbook/') || url.includes('/snapshot/')) return Response.json({ data: quote })
    if (url.includes('trend')) return Response.json({ slope_5min: .002 })
    throw new Error('unseeded_native_source:' + url)
  }

  // Tight cash scenario: settledCash=40,000, T-1 sell=50,000 (settling T+1=2026-10-19), T-day buy=10,000 (settling T+2=2026-10-20).
  // Rotating 3374 (204 shares @ 470.5 -> exitValue=95,982, commission=136, tax=288 -> proceeds=95,558).
  // Total buying power = 40,000 + 50,000 - 10,000 + 95,558 = 175,558.
  // Replacement 2327 needs 175,000 gross (+ fee 249 = 175,249 <= 175,558): affordable ONLY when both T-1 sell and simulated T sell count.
  const exitShares = 204
  const exitPrice = 470.5
  const exitValue = exitShares * exitPrice
  const exitCommission = calcCommission(exitValue, f.cfg, exitShares)
  const exitTax = calcTax(exitValue, f.cfg, false)
  const expectedProceeds = exitValue - exitCommission - exitTax
  assert.equal(expectedProceeds, 95_558)

  f.sqls.paper.exec('UPDATE paper_accounts SET cash=40000 WHERE id=1')
  f.sqls.paper.prepare(
    `INSERT INTO paper_positions(account_id,symbol,name,shares,avg_cost,entry_price,entry_date)
     VALUES(1,'3374','3374',204,450,450,?)`,
  ).run(prevDay)
  const sT1 = await getSettlementDate(prevDay, f.env.KV)
  const sT2 = await getSettlementDate(day, f.env.KV)
  f.sqls.paper.prepare(
    `INSERT INTO paper_settlements(account_id,order_id,symbol,side,amount,trade_date,settlement_date)
     VALUES(1,10,'2330','sell',50000,?,?),(1,11,'2317','buy',10000,?,?)`,
  ).run(prevDay, sT1, day, sT2)

  // Step 1: checkL4RotationGate pre-sell simulated buying power via unified getAvailableCash
  const predictedAvailable = await getAvailableCash(f.env.PAPER_DB, 1, {
    settlementDate: sT2,
    simulatedSettlements: [{ settlementDate: sT2, amount: expectedProceeds, side: 'sell' }],
  })
  assert.equal(predictedAvailable, 175_558)

  // Verify checkL4RotationGate itself uses this exact buying power to prepare 1,000 shares of 2327 @ 100 (= 100,000 gross,
  // which exceeds settledCash=40,000 and settledCash+T1sell-Tbuy=80,000, so it succeeds ONLY with the simulated sell + T-1 sell).
  const base: any = {
    schema_version: 'l4-portfolio-plan-v1', owner: 'l4_distribution', account_id: 1,
    signal_date: prevDay, plan_id: id, parent_plan_id: null, policy_identity: 'b'.repeat(64), model_checksum: 'c'.repeat(64),
    nav_at_decision: 1e6, account_anchor: { order_watermark: 0, cash: 40_000, positions: [{ symbol: '3374', shares: 204 }], settlement: { unsettledBuyAmount: 10_000, unsettledSellAmount: 50_000 } },
    weights: { '3374': 0, '2327': .25 }, targets: { '3374': { weight: 0, current_weight: .095, locked: false, expected_return_gross: .01 }, '2327': { weight: .25, current_weight: 0, locked: false, expected_return_gross: .03 } },
    constraints: { exposure_cap: .8, name_cap: .25, min_weight: .03, max_positions: 5 },
    proof: { within_tolerance: true, absolute_objective_gap: 0, tolerance: 1e-8, evaluated_candidate_count: 2, preselection: false },
    opb: { enabled: false, status: 'fixed_policy', arm_id: 'base' },
  }
  const review = await sealDailyReview({ plan: base, tradeDate: day, contextHash: 'd'.repeat(64), nowMs: at('08:00'), restrictions: [] })
  f.sqls.paper.prepare('INSERT INTO l4_portfolio_plans_v1(plan_id,account_id,signal_date,policy_identity,allocation_snapshot_id,payload_json,activated) VALUES(?,1,?,?,?,?,1)')
    .run(id, base.signal_date, base.policy_identity, 'f'.repeat(64), JSON.stringify(base))
  f.sqls.paper.prepare('UPDATE l4_portfolio_head_v1 SET plan_id=? WHERE account_id=1').run(id)
  await persistDailyReview(f.env.PAPER_DB, base, review, review.finalizedAtMs)
  const open = at('09:00')
  const bars = [100, 100, 100, 100.5].flatMap((close, n) => Array.from({ length: 5 }, (_, i) => ({ startMs: open + (n * 5 + i) * 60000, open: close, high: close, low: close, close, volume: 100 })))
  const signal: any = {
    tradeDate: day, nowMs: at('09:20'), label: 'start', bars, benchmarkBars: bars.map((b) => ({ ...b, open: 100, high: 100, low: 100, close: 100 })),
    previousClose: 100, benchmarkPreviousClose: 100, previousSession: prevDay,
    benchmarkPriorCloses: Array.from({ length: 60 }, (_, i) => ({ date: new Date(Date.UTC(2026, 7, 17 + i)).toISOString().slice(0, 10), close: i === 59 ? 100 : 98 })),
    quote: { price: 100, observedAtMs: at('09:20') }, limitUp: 110, maxBuyPrice: 103, boughtToday: false, alreadyHeld: false, planReady: true, candidateAllowed: true,
  }
  const saved = authorizeSecondBreakout(signal, assessSecondBreakout(signal, atrPriorWarmupFromTrs([0, 0, 0, 0])))
  await withPaperExecutionScope(f.ports, () => latchSecondBreakout(f.env.PAPER_DB, 1, day, '2327', saved))
  await withPaperExecutionScope(f.ports, () => replacePendingBuyState(f.env, {
    tradeDate: day, sourceRecoDate: prevDay, status: 'ready',
    pendingBuys: [{
      symbol: '2327', name: 'fixture', signal: 'HOLD', confidence: .5, ml_entry_price: 100, ml_stop_loss: null, ml_target1: null, ml_target2: null,
      reason: 'fixture', watch_points: ['l4_plan:' + id], debate_verdict: 'PENDING', risk_pct: 0, kelly_pct: null,
    }],
  }))

  const rotPlan = {
    ...base,
    execution_review: review,
    sealed_execution: {
      schema_version: 'l4-sealed-execution-v1', rotation_mode: 'selected_ready_or_filled', expiry: 'retain_until_next_seal',
      exit_rules: { '3374': { mode: 'selected_ready_or_filled', reason: 'synthetic_sealed_rotation', credits: [{ symbol: '2327', credit_start: 0, credit_end: 100_000 }] } },
    },
  }

  try {
    f.ports.nowMs = at('09:25')
    const gate = (await withPaperExecutionScope(f.ports, () => checkL4RotationGate(f.env, {
      plan: rotPlan, symbol: '3374', reduceShares: exitShares, nav: 1e6, cfg: f.cfg,
      positions: [{ symbol: '3374', shares: exitShares, entry_date: prevDay }],
      prices: new Map([['3374', exitPrice], ['2327', 100]]),
      risk: { halt: false, maxPositionPct: f.cfg.circuit.maxPositionPct, buyConfThreshold: .6, sellConfThreshold: .65, targetExposurePct: .8 } as any,
    }))).result
    assert.equal(gate.satisfied, true, JSON.stringify(gate))
    assert.equal(gate.evidence!['2327'].preparedGross, 1000 * 100)

    // Step 2: Execute the exact same sell through executePaperSellBatch (writing paper_settlements)
    // and read back getAvailableCash from the entry path — must match gate's predicted buying power exactly!
    await withPaperExecutionScope(f.ports, () => executePaperSellBatch(
      f.env,
      [
        f.env.PAPER_DB.prepare('DELETE FROM paper_positions WHERE account_id=1 AND symbol=?').bind('3374'),
        f.env.PAPER_DB.prepare(
          `INSERT INTO paper_orders(account_id,symbol,name,side,shares,price,commission,tax,total_cost,source,note)
           VALUES(1,'3374','3374','sell',?,?,?,?,?,'eod_exit','{}')`,
        ).bind(exitShares, exitPrice, exitCommission, exitTax, expectedProceeds),
      ],
      '3374',
      expectedProceeds,
    ))
    const postSellAvailable = await getAvailableCash(f.env.PAPER_DB, 1, { tradeDate: day, kv: f.env.KV })
    assert.equal(postSellAvailable, predictedAvailable)
    assert.equal(postSellAvailable, 175_558)
  } finally {
    f.close()
  }
})

test('#710 F2 rotation wiring (xH): checkL4RotationGate passes KV executionQuoteMaxAgeMs.l5Board=1500 (blocks 2500ms symbol_event; default 3000ms passes)', async () => {
  const runRotation = async (executionQuoteMaxAgeMs?: { book: number; l5Board: number; l5OddLot: number; signal: number }) => {
    const f = l4NativeFixture()
    const day = '2026-10-16'
    const at = (clock: string) => Date.parse(`${day}T${clock.length === 5 ? clock + ':00' : clock}+08:00`)
    const id = 'a'.repeat(64)
    f.env.PAPER_DAILY_PLAN_OWNER = 'premarket_once_v1'
    f.env.PAPER_INTRADAY_ENTRY_OWNER = SWING_POLICY_VERSION
    f.env.SHIOAJI_PROXY_URL = 'https://fixture.invalid'
    f.kvs.set('trading:risk_config', JSON.stringify(RISK_CONFIG_FIXTURE))
    if (executionQuoteMaxAgeMs) {
      f.cfg.position.executionQuoteMaxAgeMs = executionQuoteMaxAgeMs
      f.kvs.set('trading:config', JSON.stringify(f.cfg))
    }
    f.sqls.paper.exec(readFileSync(new URL('../../domain-migrations/paper/0007_daily_plan_reviews.sql', import.meta.url), 'utf8'))
    f.ports.fetchFrozen = async (input: RequestInfo | URL, init?: RequestInit) => {
      const url = String(input)
      const srcIso = new Date(f.ports.nowMs - 2_500).toISOString()
      const recvIso = new Date(f.ports.nowMs - 100).toISOString()
      const odd = url.includes('lot_type=odd_lot') || String(init?.body ?? '').includes('odd_lot')
      const quote = {
        symbol: '2327', status: 'ok',
        confirmation_mode: 'symbol_event', session_epoch: 1,
        source_time: srcIso, received_at: recvIso, confirmed_at: recvIso,
        quote_age_ms: 100, source_age_ms: 2_500,
        lot_type: odd ? 'odd_lot' : 'board_lot', volume_unit: odd ? 'shares' : 'lots',
        last: 101, price: 101, open: 100, high: 101, low: 100, reference_price: 100, total_volume: 100000,
        bid: 100.5, ask: 101, bid_prices: [100.5, 100, 99.9, 99.8, 99.7], ask_prices: [101, 101.5, 102, 102.5, 103],
        bid_volume: 10000, ask_volume: 10000, bid_volumes: Array(5).fill(10000), ask_volumes: Array(5).fill(10000),
      }
      if (url.includes('orderbooks') || url.includes('snapshots') || url.includes('/quotes')) return Response.json({ data: { '2327': quote } })
      if (url.includes('/orderbook/') || url.includes('/snapshot/')) return Response.json({ data: quote })
      if (url.includes('trend')) return Response.json({ slope_5min: .002 })
      throw new Error('unseeded_native_source:' + url)
    }
    const base: any = {
      schema_version: 'l4-portfolio-plan-v1', owner: 'l4_distribution', account_id: 1,
      signal_date: '2026-10-15', plan_id: id, parent_plan_id: null, policy_identity: 'b'.repeat(64), model_checksum: 'c'.repeat(64),
      nav_at_decision: 1e6, account_anchor: { order_watermark: 0, cash: 1e6, positions: [], settlement: { unsettledBuyAmount: 0, unsettledSellAmount: 0 } },
      weights: { '2327': .125 }, targets: { '2327': { weight: .125, current_weight: 0, locked: false, expected_return_gross: .03 } },
      constraints: { exposure_cap: .45, name_cap: .125, min_weight: .03, max_positions: 5 },
      proof: { within_tolerance: true, absolute_objective_gap: 0, tolerance: 1e-8, evaluated_candidate_count: 1, preselection: false },
      opb: { enabled: false, status: 'fixed_policy', arm_id: 'base' },
    }
    const review = await sealDailyReview({ plan: base, tradeDate: day, contextHash: 'd'.repeat(64), nowMs: at('08:00'), restrictions: [] })
    f.sqls.paper.prepare('INSERT INTO l4_portfolio_plans_v1(plan_id,account_id,signal_date,policy_identity,allocation_snapshot_id,payload_json,activated) VALUES(?,1,?,?,?,?,1)')
      .run(id, base.signal_date, base.policy_identity, 'f'.repeat(64), JSON.stringify(base))
    f.sqls.paper.prepare('UPDATE l4_portfolio_head_v1 SET plan_id=? WHERE account_id=1').run(id)
    await persistDailyReview(f.env.PAPER_DB, base, review, review.finalizedAtMs)
    const open = at('09:00')
    const bars = [100, 100, 100, 101].flatMap((close, n) => Array.from({ length: 5 }, (_, i) => ({ startMs: open + (n * 5 + i) * 60000, open: close, high: close, low: close, close, volume: 100 })))
    const signal: any = {
      tradeDate: day, nowMs: at('09:20'), label: 'start', bars, benchmarkBars: bars.map(b => ({ ...b, open: 100, high: 100, low: 100, close: 100 })),
      previousClose: 100, benchmarkPreviousClose: 100, previousSession: '2026-10-15',
      benchmarkPriorCloses: Array.from({ length: 60 }, (_, i) => ({ date: new Date(Date.UTC(2026, 7, 17 + i)).toISOString().slice(0, 10), close: i === 59 ? 100 : 98 })),
      quote: { price: 101, observedAtMs: at('09:20') }, limitUp: 110, maxBuyPrice: 103, boughtToday: false, alreadyHeld: false, planReady: true, candidateAllowed: true,
    }
    const saved = authorizeSecondBreakout(signal, assessSecondBreakout(signal, atrPriorWarmupFromTrs([0, 0, 0, 0])))
    await withPaperExecutionScope(f.ports, () => latchSecondBreakout(f.env.PAPER_DB, 1, day, '2327', saved))
    await withPaperExecutionScope(f.ports, () => replacePendingBuyState(f.env, {
      tradeDate: day, sourceRecoDate: '2026-10-15', status: 'ready',
      pendingBuys: [{ symbol: '2327', name: 'fixture', signal: 'HOLD', confidence: .5, ml_entry_price: 100, ml_stop_loss: null, ml_target1: null, ml_target2: null,
        reason: 'fixture', watch_points: ['l4_plan:' + id], debate_verdict: 'PENDING', risk_pct: 0, kelly_pct: null }],
    }))
    const planObj = {
      ...base, execution_review: review,
      sealed_execution: {
        schema_version: 'l4-sealed-execution-v1', rotation_mode: 'selected_ready_or_filled', expiry: 'retain_until_next_seal',
        exit_rules: { '3374': { mode: 'selected_ready_or_filled', reason: 'synthetic_sealed_rotation', credits: [{ symbol: '2327', credit_start: 0, credit_end: 100_000 }] } },
      },
    }
    f.ports.nowMs = at('09:25')
    try {
      return (await withPaperExecutionScope(f.ports, () => checkL4RotationGate(f.env, {
        plan: planObj, symbol: '3374', reduceShares: 30, nav: 4e6, cfg: f.cfg,
        positions: [{ symbol: '3374', shares: 30, entry_date: '2026-10-15' }],
        prices: new Map([['3374', 20], ['2327', 101]]),
        risk: { halt: false, maxPositionPct: f.cfg.circuit.maxPositionPct, buyConfThreshold: .6, sellConfThreshold: .65, targetExposurePct: .8 } as any,
      }))).result
    } finally { f.close() }
  }

  const tight = await runRotation({ book: 1500, l5Board: 1500, l5OddLot: 10000, signal: 90_000 })
  assert.equal(tight.satisfied, false, 'KV l5Board=1500 must reject 2500ms board-lot symbol_event in rotation gate')
  assert.equal(tight.evidence!['2327'].preparedGross, 0)

  const baseline = await runRotation()
  assert.equal(baseline.satisfied, true, 'default l5Board=3000 must accept 2500ms board-lot symbol_event in rotation gate')
  assert.ok(baseline.evidence!['2327'].preparedGross >= 100_000)
})
