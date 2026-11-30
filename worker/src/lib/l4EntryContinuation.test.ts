import assert from 'node:assert/strict'
import test from 'node:test'
import { readFileSync } from 'node:fs'
import { l4NativeFixture } from './l4NativeFixture.testSupport'
import { withPaperExecutionScope } from './paperExecutionScope'
import { L4_ENTRY_CONTINUATION_UNTIL_NOTE, l4ContinuationUntilMs, readL4EntryContinuation, type L4EntryAuthorization } from './l4EntryContinuation'
import { DEFAULT_TRADING_CONFIG, L4_ENTRY_CONTINUATION_DEADLINE_DEFAULT, buildChampionTradingConfig, l4EntryContinuationDeadlineMs, validateTradingConfig } from './tradingConfig'
import { l4TargetExecutionDecision, type L4PortfolioPlan } from './l4PortfolioPlan'
import { acquirePaperBuyIntent } from './paperOrderIntent'
import { sealDailyReview, persistDailyReview } from './paperDailyPlan'
import { resolvePositionExit } from './positionExitArbiter'
import { entrySizingLot, g14ParticipationCapShares, l4EntryTargetShares, lockedEntryShares } from './paperEntryTasks'

const id='a'.repeat(64),day='2026-10-14'
async function fixture() {
  const f=l4NativeFixture();f.ports.nowMs=Date.parse(`${day}T11:20:20+08:00`)
  f.sqls.paper.exec(readFileSync(new URL('../../domain-migrations/paper/0007_daily_plan_reviews.sql',import.meta.url),'utf8'))
  const plan:L4PortfolioPlan={schema_version:'l4-portfolio-plan-v1',owner:'l4_distribution',account_id:1,
    signal_date:'2026-10-13',plan_id:id,parent_plan_id:null,policy_identity:'b'.repeat(64),model_checksum:'c'.repeat(64),
    nav_at_decision:961382.63,account_anchor:{order_watermark:0,cash:1e6,positions:[],settlement:{unsettledBuyAmount:0,unsettledSellAmount:0}},
    weights:{'2327':.125},targets:{'2327':{weight:.125,current_weight:0,locked:false,expected_return_gross:.0304226}},
    constraints:{exposure_cap:.45,name_cap:.125,min_weight:.03,max_positions:5},
    proof:{within_tolerance:true,absolute_objective_gap:0,tolerance:1e-8,evaluated_candidate_count:1,preselection:false},
    opb:{enabled:false,status:'fixed_policy',arm_id:'base'}}
  const review=await sealDailyReview({plan,tradeDate:day,contextHash:'d'.repeat(64),
    nowMs:Date.parse(`${day}T08:00:00+08:00`),restrictions:[]})
  plan.execution_review=review
  const a:L4EntryAuthorization={schema:'l4-entry-authorization-v1',id:`${id}:${review.checksum}:${day}:2327`,
    planId:id,review:review.checksum,tradeDate:day,symbol:'2327',requestedShares:193,maxPrice:622,
    grossBudget:120247,expiresAtMs:Date.parse(`${day}T11:21:00+08:00`)}
  const buy=(qty:number,auth=a,price=622)=>f.sqls.paper.prepare(`INSERT INTO paper_orders
    (account_id,symbol,side,shares,price,total_cost,note,created_at) VALUES(1,'2327','buy',?,?,?,?,'2026-10-14 03:20:00')`)
    .run(qty,price,qty*price,JSON.stringify({l4_plan_id:id,entry_authorization:auth,paper_child_terminal:true}))
  const read=()=>withPaperExecutionScope(f.ports,()=>readL4EntryContinuation(f.env,day,'2327',id,review.checksum))
  return {f,plan,a,buy,read}
}
test('2327 original193:100 filled permits93; full193 never authorizes194 despite NAV rise',async()=>{
  const {f,plan,buy,read}=await fixture()
  try {
    buy(100);let c=(await read()).result!;assert.equal(c.remainingShares,93)
    const input={plan,symbol:'2327',holdings:[{symbol:'2327',shares:100,avgCost:622,lastPrice:622}],
      nav:961382.63,cash:8e5,dailyRemaining:8e5,riskExposureCap:.45,nameCap:.125,maxPositions:5,
      hardVeto:false,feeRate:.001425,minCommission:20,continuation:c}
    const decide=async(args:typeof input)=>(await withPaperExecutionScope(f.ports,async()=>l4TargetExecutionDecision(args))).result
    assert.equal((await decide(input)).action,'add')
    assert.equal((await withPaperExecutionScope(f.ports,async()=>l4TargetExecutionDecision({...input,continuation:null}))).result.reason,'daily_plan_existing_position')
    assert.equal((await decide({...input,hardVeto:true})).budgetCap,0)
    buy(93);c=(await read()).result!;assert.equal(c.remainingShares,0)
    assert.equal((await decide({...input,nav:2e6,holdings:[{symbol:'2327',shares:193,avgCost:622,lastPrice:622}],continuation:c})).budgetCap,0)
  } finally {f.close()}
})
test('L4-FILL-LOT-REMAINDER 9925: a whole-lot first fill leaves an odd-lot remainder within the original budget',async()=>{
  const {f,plan,a,buy,read}=await fixture()
  try {
    // 11/27 9925: budget 59,261 at 39.8. The first order is one board lot; the original authorizes the L4 target.
    const first=entrySizingLot(59_261,39.8,null)
    assert.deepEqual(first,{shares:1000,isOddLot:false})
    const target=l4EntryTargetShares({orderShares:first.shares,grossBudget:59_261,maxPrice:39.8})
    assert.equal(target,1488) // floor(59,261 / 39.8); 1,489 shares would cost 59,262.2
    const auth={...a,requestedShares:target,maxPrice:39.8,grossBudget:59_261}
    buy(first.shares,auth,39.8)
    let c=(await read()).result!
    assert.deepEqual([c.filledShares,c.remainingShares],[1000,488])
    const input={plan,symbol:'2327',holdings:[{symbol:'2327',shares:1000,avgCost:39.8,lastPrice:39.8}],
      nav:961382.63,cash:8e5,dailyRemaining:8e5,riskExposureCap:.45,nameCap:.125,maxPositions:5,
      hardVeto:false,feeRate:.001425,minCommission:20,continuation:c}
    const decision=(await withPaperExecutionScope(f.ports,async()=>l4TargetExecutionDecision(input))).result
    assert.equal(decision.action,'add')
    assert.ok(Math.abs(decision.budgetCap-(59_261-39_800))<1e-6,'the continuation budget is what the original budget has left')
    // Below one board lot the remainder is an odd-lot order (AUD-5), sized to the remainder.
    const next=entrySizingLot(decision.budgetCap,39.8,c.remainingShares)
    assert.deepEqual(next,{shares:488,isOddLot:true})
    assert.equal(lockedEntryShares({lotType:'odd_lot',authorizedShares:next.shares,budget:decision.budgetCap,fillPrice:39.8}),488)
    buy(next.shares,auth,39.8)
    c=(await read()).result!
    assert.deepEqual([c.filledShares,c.remainingShares],[1488,0])
    assert.ok(c.grossSpent<=auth.grossBudget)
    const done=(await withPaperExecutionScope(f.ports,async()=>l4TargetExecutionDecision({...input,
      holdings:[{symbol:'2327',shares:1488,avgCost:39.8,lastPrice:39.8}],continuation:c}))).result
    assert.equal(done.budgetCap,0)
    // Past the original deadline the remainder is gone.
    f.sqls.paper.exec('DELETE FROM paper_orders');buy(1000,auth,39.8)
    f.ports.nowMs=auth.expiresAtMs;assert.equal((await read()).result,null)
  } finally {f.close()}
})
test('L4-FILL-LOT-REMAINDER: whole-lot budgets leave no remainder; the target never exceeds the gross budget at max price',()=>{
  // Exactly two lots at 39.8: no remainder, no continuation.
  const lots=entrySizingLot(79_600,39.8,null)
  assert.deepEqual(lots,{shares:2000,isOddLot:false})
  assert.equal(l4EntryTargetShares({orderShares:lots.shares,grossBudget:79_600,maxPrice:39.8}),2000)
  // A limit above the fill: the target is priced at the limit, so any fills at or below it fit the budget.
  const target=l4EntryTargetShares({orderShares:1000,grossBudget:59_261,maxPrice:40.2})
  assert.equal(target,1474);assert.ok(target*40.2<=59_261)
  // A first lot the limit price would not fit in the budget is still covered by the authorization.
  assert.equal(l4EntryTargetShares({orderShares:1000,grossBudget:40_000,maxPrice:40.5}),1000)
  // An original odd-lot order is its own target.
  assert.equal(l4EntryTargetShares({orderShares:500,grossBudget:10_000,maxPrice:20}),500)
  // A G14 participation cap of 1,500 cut the first order to one lot: only 500 more shares, never the budget's 3,960.
  assert.equal(l4EntryTargetShares({orderShares:1000,grossBudget:79_200,maxPrice:20,riskCapShares:1500}),1500)
  assert.equal(l4EntryTargetShares({orderShares:999,grossBudget:79_200,maxPrice:20,riskCapShares:999}),999)
  // A G14 cap above the budget's target does not raise it.
  assert.equal(l4EntryTargetShares({orderShares:3000,grossBudget:79_200,maxPrice:20,riskCapShares:5000}),3960)
  // G14 did not cut a 3,000-share first order, but the original with its continuation still stops at the cap.
  assert.equal(g14ParticipationCapShares(70_000,.05),3500)
  assert.equal(l4EntryTargetShares({orderShares:3000,grossBudget:79_200,maxPrice:20,riskCapShares:g14ParticipationCapShares(70_000,.05)}),3500)
  assert.equal(g14ParticipationCapShares(null,.05),null)
  assert.equal(g14ParticipationCapShares(0,.05),null)
})
test('expiry, changed review and an intervening sell cannot reopen a remainder',async()=>{
  const {f,plan,a,buy,read}=await fixture()
  try {
    buy(100)
    const other=await withPaperExecutionScope(f.ports,()=>readL4EntryContinuation(f.env,day,'2327',id,'e'.repeat(64)))
    assert.equal(other.result,null)
    f.ports.nowMs=a.expiresAtMs;assert.equal((await read()).result,null)
    f.ports.nowMs=a.expiresAtMs-1
    f.sqls.paper.prepare("INSERT INTO paper_orders(account_id,symbol,side,shares,price,total_cost,created_at) VALUES(1,'2327','sell',1,622,622,'2026-10-14 03:20:10')").run()
    assert.equal((await read()).result,null)
  } finally {f.close()}
})
test('forged quantity or changed original authorization fails closed',async()=>{
  const {f,a,buy,read}=await fixture()
  try {
    buy(100);buy(94)
    await assert.rejects(read(),/exceeds_authorization/)
    f.sqls.paper.exec('DELETE FROM paper_orders')
    buy(100);buy(1,{...a,maxPrice:623})
    await assert.rejects(read(),/authorization_changed/)
  } finally {f.close()}
})
test('continuation intent CAS admits only one writer; an overnight holding has no entitlement',async()=>{
  const {f,plan,buy}=await fixture()
  try {
    buy(100)
    f.env.PAPER_DAILY_PLAN_OWNER='premarket_once_v1'
    f.sqls.paper.prepare('INSERT INTO l4_portfolio_plans_v1(plan_id,account_id,signal_date,policy_identity,allocation_snapshot_id,payload_json) VALUES(?,1,?,?,?,?)')
      .run(id,plan.signal_date,plan.policy_identity,'f'.repeat(64),JSON.stringify(plan))
    f.sqls.paper.prepare('UPDATE l4_portfolio_head_v1 SET plan_id=? WHERE account_id=1').run(id)
    await persistDailyReview(f.env.PAPER_DB,plan,plan.execution_review!,plan.execution_review!.finalizedAtMs)
    f.sqls.paper.prepare("INSERT INTO paper_positions(account_id,symbol,name,shares,avg_cost) VALUES(1,'2327','國巨',100,622)").run()
    const rev={planId:id,currentShares:100,dailyReview:plan.execution_review!.checksum}
    const acquire=()=>withPaperExecutionScope(f.ports,()=>acquirePaperBuyIntent(f.env,day,'2327',rev))
    assert.equal((await acquire()).result.acquired,true)
    assert.equal((await acquire()).result.acquired,false)
    f.sqls.paper.exec('DELETE FROM paper_orders;DELETE FROM paper_order_intents')
    assert.equal((await acquire()).result.reason,'daily_plan_no_original_remainder')
  } finally {f.close()}
})
test('a partial portfolio cap reduction cannot suppress a full hard stop',()=>{
  const result=resolvePositionExit({positionShares:193,
    positionDecision:{action:'full_sell',exitIntentKind:'risk_stop',reason:'Swing -8%'},
    riskDecision:{action:'partial_sell',exitIntentKind:'risk_stop',sellShares:71,reason:'cap8%'}})
  assert.equal(result.decision.action,'full_sell')
})

test('L4-FILL-WINDOW-EXTEND: the continuation deadline is fixed in the first order note; KV is validated and fails closed',async()=>{
  const {f,a,read}=await fixture()
  const until=Date.parse(`${day}T13:20:00+08:00`)
  const order=(qty:number,extra:Record<string,unknown>)=>f.sqls.paper.prepare(`INSERT INTO paper_orders
    (account_id,symbol,side,shares,price,total_cost,note,created_at) VALUES(1,'2327','buy',?,622,?,?,'2026-10-14 03:20:00')`)
    .run(qty,qty*622,JSON.stringify({l4_plan_id:id,entry_authorization:a,paper_child_terminal:true,...extra}))
  try {
    // The configured deadline, never earlier than the original expiry, never past the 13:21 limit.
    assert.equal(l4ContinuationUntilMs(a,until),Math.max(a.expiresAtMs,until))
    assert.equal(l4ContinuationUntilMs(a,Date.parse(`${day}T10:00:00+08:00`)),a.expiresAtMs)
    assert.throws(()=>l4ContinuationUntilMs(a,null),/l4_entry_continuation_deadline_invalid/)
    assert.throws(()=>l4ContinuationUntilMs({...a,tradeDate:'2026-10-13'},until),/l4_entry_continuation_deadline_invalid/)
    order(100,{[L4_ENTRY_CONTINUATION_UNTIL_NOTE]:until})
    // Past the original expiry the remainder still continues until the fixed deadline.
    f.ports.nowMs=a.expiresAtMs+60_000
    assert.equal((await read()).result?.continuationUntilMs,until)
    f.ports.nowMs=until
    assert.equal((await read()).result,null)
    f.ports.nowMs=Date.parse(`${day}T11:20:20+08:00`)
    // Every order of the entry carries the same deadline.
    order(10,{[L4_ENTRY_CONTINUATION_UNTIL_NOTE]:until-60_000})
    await assert.rejects(read(),/l4_entry_continuation_deadline_changed/)
  } finally {f.close()}
  const legacy=await fixture()
  try {
    // An order without the field (written before this change) keeps the original expiry.
    legacy.buy(100)
    assert.equal((await legacy.read()).result?.continuationUntilMs,legacy.a.expiresAtMs)
    legacy.f.ports.nowMs=legacy.a.expiresAtMs
    assert.equal((await legacy.read()).result,null)
  } finally {legacy.f.close()}
  // trading:config position.l4EntryContinuationDeadline: HH:MM Taiwan time, after 09:00, at most 13:21.
  // Optional (Wei 11/30): absent from the merged config unless trading:config sets it; readers use the default.
  assert.ok(!('l4EntryContinuationDeadline' in DEFAULT_TRADING_CONFIG.position))
  assert.equal(L4_ENTRY_CONTINUATION_DEADLINE_DEFAULT,'13:20')
  assert.ok(!('l4EntryContinuationDeadline' in buildChampionTradingConfig({}).position))
  assert.deepEqual(validateTradingConfig(buildChampionTradingConfig({})).filter(e=>e.startsWith('position.l4EntryContinuationDeadline')),[])
  assert.equal(l4EntryContinuationDeadlineMs('2026-11-27','13:20'),Date.parse('2026-11-27T13:20:00+08:00'))
  const invalid=(value:unknown)=>validateTradingConfig(buildChampionTradingConfig({position:{l4EntryContinuationDeadline:value}} as any))
    .some(e=>e.startsWith('position.l4EntryContinuationDeadline'))
  for(const value of ['13:20','13:21','09:01','11:00']) assert.equal(invalid(value),false,value)
  for(const value of ['13:22','13:30','09:00','08:59','9:30','1320',1320,'13:60','24:00','',null]) assert.equal(invalid(value),true,String(value))
})
