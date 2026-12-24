import test from 'node:test'
import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import { secondMomentumPasses, assessSecondBreakout, authorizeSecondBreakout, recoverSecondBreakout, recoveryDeadline, secondBreakoutEnabled, SECOND_BREAKOUT_POLICY } from './paperSecondBreakout'
import { readSecondBreakout, latchSecondBreakout, authorizeLatchedSecondBreakout, secondBreakoutLateAuthorizationOpen } from './paperSecondBreakoutState'
import { applyAtrOnce } from './paperAtrOnce'
import { atrPriorWarmupFromTrs, buildAtrPriorWarmupFromBars } from './atrPriorWarmup'
import { assessSwingEntry, type SwingEntryInput } from './paperSwingPolicy'
import { swingExecutionAuthorization, swingExecutionRejection } from './paperSwingExecution'
import { l4NativeFixture } from './l4NativeFixture.testSupport'
import fixtures from './paperSecondBreakout.cases.fixture.json'
const MIN=60_000, date='2026-10-15',open=Date.parse(date+'T09:00:00+08:00')
const ZERO_PRIOR=atrPriorWarmupFromTrs([0,0,0,0],'research_kbars','2026-10-14',100)
function input(values:number[]):SwingEntryInput {
  const bars=values.flatMap((close,n)=>Array.from({length:5},(_,i)=>({startMs:open+(n*5+i)*MIN,open:close,high:close,low:close,close,volume:100})))
  return {tradeDate:date,nowMs:open+values.length*5*MIN,label:'start',bars,benchmarkBars:bars.map(b=>({...b,open:100,high:100,low:100,close:100})),
    previousClose:100,benchmarkPreviousClose:100,previousSession:'2026-10-14',benchmarkPriorCloses:Array.from({length:60},(_,i)=>({date:new Date(Date.UTC(2026,7,16+i)).toISOString().slice(0,10),close:i===59?100:98})),
    quote:{price:101,observedAtMs:open+values.length*5*MIN},limitUp:110,maxBuyPrice:103,boughtToday:false,alreadyHeld:false,planReady:true,candidateAllowed:true,quoteMaxAgeMs:90_000,entryDeadlineMs:null}
}
function actual(symbol:keyof typeof fixtures,clock:string):SwingEntryInput {
 const f=fixtures[symbol]
 return {...input([]),...f,nowMs:Date.parse(f.tradeDate+'T'+clock+':00+08:00'),limitUp:f.previousClose*1.1,maxBuyPrice:f.previousClose*1.1}
}
test('R2b: 0050 below MA60 still allows the second breakout and its authorization',()=>{
 const below=(x:SwingEntryInput)=>({...x,benchmarkPriorCloses:x.benchmarkPriorCloses.map((r,i,a)=>({...r,close:i===a.length-1?100:101}))})
 const x=below(input([100,100,100,100,102,104]))
 const s=assessSecondBreakout(x,ZERO_PRIOR)
 assert.equal(s.status,'passed');assert.equal(s.triggerKind,'second');assert.equal(s.triggerMs,open+25*MIN)
 assert.deepEqual(s,assessSecondBreakout(input([100,100,100,100,102,104]),ZERO_PRIOR))
 const auth=authorizeSecondBreakout({...x,nowMs:open+25*MIN+1},s).authorization
 assert.equal(auth?.action,'pass');assert.equal(auth?.conditions?.ma60,false);assert.ok(auth!.ma60!>100)
})
test('first strong remains unchanged; first weak waits and later S uses recomputed ATR',()=>{
 const strong=input([100,100,100,101]);const r=assessSecondBreakout(strong,ZERO_PRIOR)
 assert.equal(r.triggerKind,'first');assert.equal(r.triggerMs,open+20*MIN)
 assert.equal(assessSecondBreakout(input([100,100,100,100]),ZERO_PRIOR).status,'weak_waiting')
 const s=assessSecondBreakout(input([100,100,100,100,102,104]),ZERO_PRIOR)
 assert.equal(s.triggerKind,'second');assert.equal(s.triggerMs,open+25*MIN)
 assert.equal(s.atr5,.4);assert.equal(s.delta,2);assert.equal(s.priorHigh,100)
 assert.equal(s.signals.at(-1)?.legacyWouldBuy,false)
})
test('all intervening HIGHs count, current/future highs excluded, no equality or tick buffer',()=>{
 const x=input([100,100,100,100,99,103,104]);x.bars[20].high=103
 x.bars[30].high=105
 const r=assessSecondBreakout(x,ZERO_PRIOR)
 const equality=r.signals.find(s=>s.signalMs===open+30*MIN)!
 assert.equal(equality.rWouldTrigger,true);assert.equal(equality.priorHigh,103);assert.equal(equality.newHigh,false)
 assert.equal(r.triggerMs,open+35*MIN);assert.equal(r.priorHigh,103)
 assert.equal(assessSecondBreakout({...x,bars:[...x.bars,{...x.bars[0],startMs:open+35*MIN,high:999}]},ZERO_PRIOR).triggerMs,r.triggerMs)
})
test('missing evidence fails closed and first warmup cannot shift first signal',()=>{
 const x=input([100,100,100,100,102])
 assert.equal(assessSecondBreakout(x).reason,'swing_atr_warmup_missing')
 x.benchmarkBars=x.benchmarkBars.filter(b=>b.startMs!==open+19*MIN)
 assert.equal(assessSecondBreakout(x,ZERO_PRIOR).status,'unknown')
})
test('start/end labels agree and execution price guards remain independent',()=>{
 const x=input([100,100,100,100,102]);x.quote.price=109
 const r=assessSecondBreakout(x,ZERO_PRIOR)
 assert.deepEqual(assessSecondBreakout({...x,label:'end',bars:x.bars.map(b=>({...b,startMs:b.startMs+MIN})),benchmarkBars:x.benchmarkBars.map(b=>({...b,startMs:b.startMs+MIN}))},ZERO_PRIOR),r)
 assert.equal(applyAtrOnce(assessSwingEntry(x),r).action,'defer')
 const saved=authorizeSecondBreakout(x,r)
 const next={nowMs:x.nowMs+MIN,price:109,observedAtMs:x.nowMs+MIN,planReady:true,candidateAllowed:true,quoteMaxAgeMs:90_000}
 assert.equal(recoverSecondBreakout(saved,next)?.reason,'swing_chase_limit')
 assert.equal(recoverSecondBreakout(saved,{...next,price:110})?.reason,'swing_buy_at_limit')
 assert.equal(recoverSecondBreakout(saved,{...next,price:101,observedAtMs:x.nowMs-1})?.reason,'swing_fresh_execution_quote_missing')
 assert.equal(recoverSecondBreakout(saved,{...next,price:101,planReady:false})?.reason,'swing_plan_not_authorized')
})
test('shared recovery keeps signal/ceiling; expired, stale and unobserved signals cannot buy',()=>{
 for(const values of [[100,100,100,101],[100,100,100,100,102]]) {
  const x=input(values),r=authorizeSecondBreakout(x,assessSecondBreakout(x,ZERO_PRIOR))
  const now=x.nowMs+29*MIN,decision=recoverSecondBreakout(r,{nowMs:now,price:101,observedAtMs:now,planReady:true,candidateAllowed:true,quoteMaxAgeMs:90_000})!
  assert.equal(decision.action,'pass');assert.equal(decision.signalMs,x.nowMs)
  const auth=swingExecutionAuthorization(decision)!
  assert.ok(auth);assert.equal(auth.maxBuyPrice,103)
  assert.equal(swingExecutionRejection(auth,{nowMs:now,fillPrice:104,limitPrice:103,limitUp:110}),'swing_chase_limit')
  assert.equal(recoverSecondBreakout(r,{nowMs:x.nowMs+30*MIN,price:101,observedAtMs:x.nowMs+30*MIN,planReady:true,candidateAllowed:true,quoteMaxAgeMs:90_000})?.reason,'swing_recovery_expired')
  // R14: a first observation after the trigger minute still authorizes, but only before the original deadline.
  const late=authorizeSecondBreakout({...x,nowMs:x.nowMs+MIN},assessSecondBreakout(x,ZERO_PRIOR)).authorization
  assert.ok(late);assert.equal(late.submitUntilMs,x.nowMs+30*MIN);assert.equal(late.signalMs,x.nowMs)
  assert.equal(authorizeSecondBreakout({...x,nowMs:x.nowMs+30*MIN},assessSecondBreakout(x,ZERO_PRIOR)).authorization,undefined)
  assert.equal(authorizeSecondBreakout({...x,nowMs:x.nowMs-1},assessSecondBreakout(x,ZERO_PRIOR)).authorization,undefined)
 }
 assert.equal(recoveryDeadline(date,open+260*MIN,null),open+261*MIN)
 assert.equal(secondBreakoutEnabled('2026-10-14'),false);assert.equal(secondBreakoutEnabled(date),true)
})
test('durable weak -> passed is atomic, monotonic, restart-safe and account/date isolated',async()=>{
 const f=l4NativeFixture();try {
  const db=f.env.PAPER_DB,weak=assessSecondBreakout(input([100,100,100,100]),ZERO_PRIOR),x=input([100,100,100,100,102])
  await latchSecondBreakout(db,1,date,'X',weak)
  const passed=authorizeSecondBreakout(x,assessSecondBreakout(x,ZERO_PRIOR))
  await Promise.all([latchSecondBreakout(db,1,date,'X',passed),latchSecondBreakout(db,1,date,'X',weak)])
  const restored=await readSecondBreakout(db,1,date,'X')
  assert.equal(restored?.status,'passed');assert.deepEqual(restored?.authorization,passed.authorization)
  await latchSecondBreakout(db,1,date,'X',passed)
  assert.equal(f.sqls.paper.prepare('SELECT COUNT(*) n FROM paper_second_breakout_signals_v2').get()?.n,2)
  assert.equal(await readSecondBreakout(db,2,date,'X'),null);assert.equal(await readSecondBreakout(db,1,'2026-10-16','X'),null)
  await assert.rejects(latchSecondBreakout(db,1,date,'X',{...passed,firstSignalMs:open+25*MIN}),/first_signal_conflict/)
 } finally {f.close()}
})
test('4991 actual bars: first 09:35 weak; 10:35 strong and 490 > 489',()=>{
 const r=assessSecondBreakout(actual('4991','10:40'))
 assert.equal(r.firstSignalMs,Date.parse('2026-10-14T09:40:00+08:00'))
 assert.equal(r.firstDelta,2.5);assert.equal(r.firstThreshold,6)
 assert.equal(r.triggerMs,Date.parse('2026-10-14T10:40:00+08:00'))
 assert.equal(r.close,490);assert.equal(r.priorHigh,489);assert.equal(r.delta,5);assert.ok(Math.abs(r.threshold!-3.9)<1e-10)
})
test('2337 actual bars: 09:20 equality is R only, 09:25 strict new high is S',()=>{
 const f=fixtures['2337'],prior=buildAtrPriorWarmupFromBars(f.priorBars,f.previousSession,f.previousClose,f.previousClose,'research_kbars')
 assert.ok(prior!=null)
 const r=assessSecondBreakout(actual('2337','09:30'),prior)
 assert.equal(r.firstSignalMs,Date.parse('2026-10-14T09:20:00+08:00'))
 assert.equal(r.signals[0].rWouldTrigger,false)
 const equality=r.signals.find(s=>s.signalMs===Date.parse('2026-10-14T09:25:00+08:00'))!
 assert.equal(equality.close,108);assert.equal(equality.priorHigh,108);assert.equal(equality.rWouldTrigger,true);assert.equal(equality.sWouldTrigger,false)
 assert.equal(r.triggerMs,Date.parse('2026-10-14T09:30:00+08:00'));assert.equal(r.close,108.5);assert.equal(r.priorHigh,108)
})
test('6994 complete saved day: .55 <= .585 and no later qualified signal',()=>{
 const r=assessSecondBreakout(actual('6994','13:20'))
 assert.equal(r.status,'weak_waiting');assert.equal(r.triggerMs,undefined);assert.equal(r.signals.length,1)
 assert.ok(Math.abs(r.firstDelta!-.55)<1e-10);assert.ok(Math.abs(r.firstThreshold!-.585)<1e-10)
})


test('momentum equality and epsilon boundary remain strict, no threshold search',()=>{
 assert.equal(secondMomentumPasses(1.5+1e-10,1),false)
 assert.equal(secondMomentumPasses(1.5+2e-10,1),true)
 assert.equal(secondMomentumPasses(NaN,1),false)
})

test('R14 replay: 4991 and 2337 first observed late are authorized until the original deadline; 6994 never',()=>{
 for(const [symbol,trigger,clock,deadline] of [['4991','10:40','10:41','11:10'],['2337','09:30','09:31','10:00']] as const) {
  const evidence=assessSecondBreakout(actual(symbol,clock),symbol==='2337'?buildAtrPriorWarmupFromBars(fixtures['2337'].priorBars,fixtures['2337'].previousSession,fixtures['2337'].previousClose,fixtures['2337'].previousClose,'research_kbars'):undefined)
  const triggerMs=Date.parse(`2026-10-14T${trigger}:00+08:00`),deadlineMs=Date.parse(`2026-10-14T${deadline}:00+08:00`)
  assert.equal(evidence.triggerMs,triggerMs)
  // Observed 5 minutes after the trigger (e.g. the trigger-bar minute was missed): still authorized.
  const late=authorizeSecondBreakout({...actual(symbol,clock),nowMs:triggerMs+5*MIN},evidence).authorization
  assert.ok(late,symbol);assert.equal(late.submitUntilMs,deadlineMs);assert.equal(late.signalMs,triggerMs)
  // The same price checks still run on recovery.
  const quote={nowMs:triggerMs+6*MIN,observedAtMs:triggerMs+6*MIN,planReady:true,candidateAllowed:true,quoteMaxAgeMs:90_000}
  assert.equal(recoverSecondBreakout({...evidence,authorization:late},{...quote,price:late.limitUp!})?.reason,'swing_buy_at_limit')
  assert.equal(authorizeSecondBreakout({...actual(symbol,clock),nowMs:deadlineMs},evidence).authorization,undefined)
 }
 const r=assessSecondBreakout(actual('6994','13:20'))
 assert.equal(authorizeSecondBreakout(actual('6994','13:20'),r).authorization,undefined)
})
test('R14: a passed signal latched without authorization (plan arrived late) is authorized once, never replaced',async()=>{
 const f=l4NativeFixture();try {
  const db=f.env.PAPER_DB,x=input([100,100,100,101])
  const unauthorized=authorizeSecondBreakout({...x,planReady:false},assessSecondBreakout(x,ZERO_PRIOR))
  assert.equal(unauthorized.authorization,undefined)
  const latched=await latchSecondBreakout(db,1,date,'X',unauthorized)
  assert.equal(latched.status,'passed');assert.equal(latched.authorization,undefined)
  const later={...x,nowMs:x.nowMs+7*MIN}
  const first=authorizeSecondBreakout(later,latched)
  const second=authorizeSecondBreakout({...later,nowMs:later.nowMs+MIN},latched)
  await Promise.all([authorizeLatchedSecondBreakout(db,1,date,'X',first,later.nowMs,null),authorizeLatchedSecondBreakout(db,1,date,'X',second,later.nowMs+MIN,null)])
  const saved=await readSecondBreakout(db,1,date,'X')
  assert.ok(saved?.authorization);assert.equal(saved!.authorization!.submitUntilMs,x.nowMs+30*MIN)
  assert.ok([first,second].some(v=>JSON.stringify(v.authorization)===JSON.stringify(saved!.authorization)))
  // An existing authorization is never replaced, and a different trigger cannot write.
  const before=JSON.stringify(saved!.authorization)
  await authorizeLatchedSecondBreakout(db,1,date,'X',{...second,authorization:{...second.authorization!,submitUntilMs:1}},later.nowMs+2*MIN,null)
  assert.equal(JSON.stringify((await readSecondBreakout(db,1,date,'X'))!.authorization),before)
  await assert.rejects(authorizeLatchedSecondBreakout(db,1,date,'X',{...first,triggerMs:x.nowMs+5*MIN},later.nowMs,null),/first_signal_conflict/)
  // Other accounts/dates are untouched.
  assert.equal(await readSecondBreakout(db,2,date,'X'),null)
  // Past the deadline nothing new is authorized.
  assert.equal(authorizeSecondBreakout({...x,nowMs:x.nowMs+30*MIN},unauthorized).authorization,undefined)
  // The UPDATE itself refuses a write at or after the original deadline, even with an authorization in hand.
  const other=await latchSecondBreakout(db,1,date,'Y',unauthorized)
  const deadline=recoveryDeadline(date,other.triggerMs!,null)
  const stale=await authorizeLatchedSecondBreakout(db,1,date,'Y',authorizeSecondBreakout(later,other),deadline,null)
  assert.equal(stale.authorization,undefined)
  assert.ok((await authorizeLatchedSecondBreakout(db,1,date,'Y',authorizeSecondBreakout(later,other),deadline-1,null)).authorization)
 } finally {f.close()}
})
test('#729 T9/T10/T11 & #738 T6 SecondBreakout: timestamp priorHigh, k=3 multi-block warmup, and prior-day high isolation', () => {
  // T9 (k=4): 09:00 and 09:01 proven trade-free; 09:15 (first minute of first signal block) spikes to 104.
  // Second signal at 09:25 closes 103 (strong momentum, but <= priorHigh 104 -> must NOT trigger).
  // Third signal at 09:30 closes 105 (> priorHigh 104 -> triggers at 09:30 with priorHigh=104).
  const full = input([100, 100, 100, 101, 103, 105])
  const delayedBars = full.bars.filter((b) => b.startMs >= open + 2 * MIN).map((b) => {
    if (b.startMs === open + 15 * MIN) return { ...b, high: 104 }
    return b
  })
  const proven2 = [open, open + MIN]
  const t9 = assessSecondBreakout({ ...full, bars: delayedBars, provenNoTradeMinutes: proven2 }, ZERO_PRIOR)
  assert.equal(t9.firstSignalMs, open + 20 * MIN)
  const at0925 = t9.signals.find((s) => s.signalMs === open + 25 * MIN)!
  assert.equal(at0925.priorHigh, 104, 'priorHigh must use timestamp window [09:15, 09:20), not slice index')
  assert.equal(at0925.newHigh, false)
  assert.equal(at0925.sWouldTrigger, false)
  assert.equal(t9.status, 'passed')
  assert.equal(t9.triggerKind, 'second')
  assert.equal(t9.triggerMs, open + 30 * MIN)
  assert.equal(t9.priorHigh, 104)
  assert.deepEqual(t9.warmup, { priorBlocks: 1, priorCloses: 0, deltaBase: 'session_close3', source: 'research_kbars' })

  // T11: unproven missing 09:00-09:01 fails closed.
  assert.equal(assessSecondBreakout({ ...full, bars: delayedBars }, ZERO_PRIOR).reason, 'swing_atr_first_signal_evidence_missing')

  // T10 (#738 expected behavior change from #729 r3): 09:00-09:04 proven trade-free (k=3), 09:20 first signal
  // resolves with multi-block prior warmup; stays unknown/warmup_missing without prior.
  const proven5 = Array.from({ length: 5 }, (_, i) => open + i * MIN)
  const delayed5 = input([100, 100, 100, 101]).bars.filter((b) => b.startMs >= open + 5 * MIN)
  const t10Resolved = assessSecondBreakout({ ...input([100, 100, 100, 101]), bars: delayed5, provenNoTradeMinutes: proven5 }, ZERO_PRIOR)
  assert.equal(t10Resolved.status, 'passed')
  assert.equal(t10Resolved.triggerKind, 'first')
  assert.equal(t10Resolved.triggerMs, open + 20 * MIN)
  assert.deepEqual(t10Resolved.warmup, { priorBlocks: 2, priorCloses: 0, deltaBase: 'first_block_open', source: 'research_kbars' })

  const t10Missing = assessSecondBreakout({ ...input([100, 100, 100, 101]), bars: delayed5, provenNoTradeMinutes: proven5 })
  assert.equal(t10Missing.status, 'unknown')
  assert.equal(t10Missing.reason, 'swing_atr_warmup_missing')

  // #738 T6: SecondBreakout at k=3 (09:00-09:04 proven trade-free), first signal 09:20 weak_waiting,
  // second signal 09:25 equality (101 <= priorHigh 101 -> blocked), third signal 09:30 breaks 101 -> passed.
  // Huge prior-day TRs/prices never contaminate today's priorHigh.
  const sbBase = input([100, 100, 100, 100.2, 101.0, 103.0])
  const sbBars = sbBase.bars.filter((b) => b.startMs >= open + 5 * MIN).map((b) => {
    if (b.startMs === open + 15 * MIN) return { ...b, high: 101.0 }
    return b
  })
  const hugePrior = atrPriorWarmupFromTrs([50, 50, 1.0, 1.0], 'shioaji_ticks', '2026-10-14', 100)
  const t6 = assessSecondBreakout({ ...sbBase, bars: sbBars, provenNoTradeMinutes: proven5 }, hugePrior)
  assert.equal(t6.firstSignalMs, open + 20 * MIN)
  assert.equal(t6.signals[0].rWouldTrigger, false)
  const eq = t6.signals.find((s) => s.signalMs === open + 25 * MIN)!
  assert.equal(eq.priorHigh, 101.0, 'priorHigh must look only at today blocks, never prior-day warmup')
  assert.equal(eq.newHigh, false)
  assert.equal(eq.sWouldTrigger, false)
  assert.equal(t6.status, 'passed')
  assert.equal(t6.triggerKind, 'second')
  assert.equal(t6.triggerMs, open + 30 * MIN)
  assert.equal(t6.priorHigh, 101.0)
  assert.deepEqual(t6.warmup, { priorBlocks: 2, priorCloses: 0, deltaBase: 'first_block_open', source: 'shioaji_ticks' })

  // #738 T6 (k=2 -> second signal k=3): delayed 10m (09:00-09:09), first signal 09:20 weak_waiting (k=2),
  // second signal 09:25 (k=3) still uses 2 prior TRs + firstOpen and triggers!
  const proven10 = Array.from({ length: 10 }, (_, i) => open + i * MIN)
  const sb2Base = input([100, 100, 100, 100.2, 103.0])
  const sb2Bars = sb2Base.bars.filter((b) => b.startMs >= open + 10 * MIN)
  const t6k2 = assessSecondBreakout({ ...sb2Base, bars: sb2Bars, provenNoTradeMinutes: proven10 }, atrPriorWarmupFromTrs([50, 1.0, 1.0, 1.0], 'research_kbars'))
  assert.equal(t6k2.firstSignalMs, open + 20 * MIN)
  assert.equal(t6k2.status, 'passed')
  assert.equal(t6k2.triggerKind, 'second')
  assert.equal(t6k2.triggerMs, open + 25 * MIN)
  assert.equal(t6k2.priorHigh, 100.2)
  assert.deepEqual(t6k2.warmup, { priorBlocks: 3, priorCloses: 0, deltaBase: 'first_block_open', source: 'research_kbars' })
})

test('R14 wiring: the swing assessor re-evaluates an unauthorized passed signal off the bar minute until its deadline',()=>{
 const triggerMs=open+20*MIN
 const saved={...assessSecondBreakout(input([100,100,100,101]),ZERO_PRIOR),triggerMs}
 assert.equal(saved.status,'passed');assert.equal(saved.authorization,undefined)
 // Open from the trigger until the original deadline (exclusive), whatever the bar minute.
 assert.equal(secondBreakoutLateAuthorizationOpen(saved,date,triggerMs+7*MIN+30_000,null),true)
 assert.equal(secondBreakoutLateAuthorizationOpen(saved,date,recoveryDeadline(date,triggerMs,null)-1,null),true)
 assert.equal(secondBreakoutLateAuthorizationOpen(saved,date,recoveryDeadline(date,triggerMs,null),null),false)
 // Already authorized, not passed, no trigger, or nothing saved: the old saved-signal path.
 assert.equal(secondBreakoutLateAuthorizationOpen({...saved,authorization:{} as any},date,triggerMs+MIN,null),false)
 assert.equal(secondBreakoutLateAuthorizationOpen({...saved,status:'weak_waiting'},date,triggerMs+MIN,null),false)
 assert.equal(secondBreakoutLateAuthorizationOpen({...saved,triggerMs:undefined},date,triggerMs+MIN,null),false)
 assert.equal(secondBreakoutLateAuthorizationOpen(null,date,triggerMs+MIN,null),false)
 const src=readFileSync('src/lib/paperSwingAssessment.ts','utf8')
 const late=src.indexOf('const lateAuthorization=secondBreakoutLateAuthorizationOpen(savedSecond,today,paperExecutionNow(),execution.entryDeadlineMs)')
 assert.ok(late>0)
 // It skips the saved-signal shortcut and the bar-minute gate, then authorizes the latched row once.
 assert.ok(src.indexOf("if(savedSecond?.status==='passed' && !lateAuthorization)")>late)
 // E1: the bar-minute bypass covers the original 30-minute recovery only.
 assert.ok(src.indexOf('const lateBypass=lateAuthorization && paperExecutionNow()<recoveryDeadline(today,savedSecond!.triggerMs!,null)')>late)
 assert.ok(src.indexOf('if(!lateBypass && (sinceOpen<firstSignalOffsetMs')>late)
 const write=src.indexOf('atr=await authorizeLatchedSecondBreakout(db,account,today,pending.symbol,authorizeSecondBreakout(swingInput,atr),swingInput.nowMs,execution.entryDeadlineMs)')
 assert.ok(write>src.indexOf('let atr=useSecond?savedSecond:'))
 assert.ok(src.slice(write-120,write).includes('if(lateAuthorization && atr?.policy===SECOND_BREAKOUT_POLICY)'))
 assert.ok(write<src.indexOf('assessment=recoverSecondBreakout(atr as SecondBreakoutEvidence'),'recovery still re-checks price after authorization')
})

test('L4-FILL-WINDOW-EXTEND 2072 11/27: past the 09:50 recovery deadline only a continuation proceeds, to 13:20, under the same cap',()=>{
  // 2072 on 11/27: signal 09:20, recovery deadline 09:50; odd-lot remainder blocked by swing_recovery_expired until 13:19.
  const day='2026-11-27',signalMs=Date.parse(day+'T09:20:00+08:00'),until=Date.parse(day+'T13:20:00+08:00')
  const x={...input([100,100,100,101]),tradeDate:day}
  const shift=signalMs-x.nowMs
  const shifted={...x,nowMs:signalMs,bars:x.bars.map(b=>({...b,startMs:b.startMs+shift})),benchmarkBars:x.benchmarkBars.map(b=>({...b,startMs:b.startMs+shift})),
    quote:{price:101,observedAtMs:signalMs}}
  const saved=authorizeSecondBreakout(shifted,assessSecondBreakout(shifted,ZERO_PRIOR))
  assert.equal(saved.authorization?.submitUntilMs,Date.parse(day+'T09:50:00+08:00'))
  const at=(clock:string,extra:object={})=>{const nowMs=Date.parse(day+'T'+clock+':00+08:00')
    return recoverSecondBreakout(saved,{nowMs,price:101,observedAtMs:nowMs,planReady:true,candidateAllowed:true,quoteMaxAgeMs:90_000,...extra})}
  // A first entry (no continuation) keeps its 30-minute window.
  assert.equal(at('09:50')?.reason,'swing_recovery_expired')
  assert.equal(at('10:00',{continuationUntilMs:null})?.reason,'swing_recovery_expired')
  // A continuation after the first fill proceeds past 09:50 at a price within the cap, until 13:20.
  const late=at('10:00',{continuationUntilMs:until})!
  assert.equal(late.action,'pass')
  const auth=swingExecutionAuthorization(late)!
  assert.equal(auth.submitUntilMs,saved.authorization!.submitUntilMs,'the saved authorization is unchanged')
  const nowMs=Date.parse(day+'T10:00:00+08:00')
  assert.equal(swingExecutionRejection(auth,{nowMs,fillPrice:101,limitPrice:101,limitUp:110}),'swing_next_bar_submission_missed')
  assert.equal(swingExecutionRejection(auth,{nowMs,fillPrice:101,limitPrice:101,limitUp:110,continuationUntilMs:until}),null)
  assert.equal(at('10:00',{continuationUntilMs:until,price:104})?.reason,'swing_chase_limit','the price cap is unchanged')
  assert.equal(swingExecutionRejection(auth,{nowMs,fillPrice:104,limitPrice:104,limitUp:110,continuationUntilMs:until}),'swing_chase_limit')
  // Nothing after 13:20.
  assert.equal(at('13:20',{continuationUntilMs:until})?.reason,'swing_recovery_expired')
  assert.equal(swingExecutionRejection(auth,{nowMs:until,fillPrice:101,limitPrice:101,limitUp:110,continuationUntilMs:until}),'swing_next_bar_submission_missed')
})
