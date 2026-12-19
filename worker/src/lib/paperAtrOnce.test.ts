import assert from 'node:assert/strict'
import test from 'node:test'
import {assessAtrOnce,applyAtrOnce,previousAtrTR} from './paperAtrOnce'
import {assessSwingEntry,type SwingEntryInput} from './paperSwingPolicy'
import {latchAtrOnce,readAtrOnce} from './paperAtrOnceState'
import {l4NativeFixture} from './l4NativeFixture.testSupport'
const date='2026-10-02',open=Date.parse(date+'T09:00:00+08:00'),MIN=60000
const prior=Array.from({length:60},(_,i)=>({date:new Date(Date.UTC(2026,7,3+i)).toISOString().slice(0,10),close:i===59?100:98}))
function input(values:number[]):SwingEntryInput {
 const bars=values.flatMap((close,n)=>Array.from({length:5},(_,i)=>({startMs:open+(n*5+i)*MIN,open:close,high:close,low:close,close,volume:100})))
 return {tradeDate:date,nowMs:open+values.length*5*MIN,label:'start',bars,benchmarkBars:bars.map(b=>({...b,open:100,high:100,low:100,close:100})),previousClose:100,benchmarkPreviousClose:100,benchmarkPriorCloses:prior,previousSession:'2026-10-01',quote:{price:101,observedAtMs:open+values.length*5*MIN},limitUp:110,maxBuyPrice:103,boughtToday:false,alreadyHeld:false,planReady:true,candidateAllowed:true,quoteMaxAgeMs:90_000,entryDeadlineMs:null}
}
test('first fail remains veto even later momentum passes',()=>{
 const first=assessAtrOnce(input([100,100,100,100]),0)
 assert.equal(first.status,'veto');assert.deepEqual(assessAtrOnce(input([100,100,100,100,102,104]),0),first)
 assert.equal(applyAtrOnce(assessSwingEntry(input([100,100,100,100,102])),first).action,'defer')
})
test('R2b: 0050 below MA60 neither waits nor hides the first signal',()=>{
 const below={...input([100,100,100,99,101]),benchmarkPriorCloses:prior.map((x,i)=>({...x,close:i===59?100:101}))}
 assert.equal(assessSwingEntry(below).conditions?.ma60,false)
 const r=assessAtrOnce(below)
 assert.equal(r.status,'passed');assert.equal(r.firstSignalMs,open+25*MIN)
 assert.deepEqual(r,assessAtrOnce(input([100,100,100,99,101])))
 const missing=assessAtrOnce({...input([100,100,100,99,101]),benchmarkPriorCloses:prior.slice(1)})
 assert.equal(missing.status,'passed','incomplete MA60 history is not first-signal evidence')
})
test('09:20 unknown can repair previous TR; unclosed minute ignored',()=>{
 const x=input([100,100,100,101]);assert.equal(assessAtrOnce(x).status,'unknown')
 assert.equal(assessAtrOnce(x).firstSignalMs,open+20*MIN);assert.equal(assessAtrOnce(x,0).status,'passed')
 assert.equal(assessAtrOnce({...x,bars:[...x.bars,{...x.bars[0],startMs:open+20*MIN,close:500,high:500}]}).status,'unknown')
})
test('first signal at 09:25 needs no previous warmup',()=>{
 const r=assessAtrOnce(input([100,100,100,99,101]))
 assert.equal(r.firstSignalMs,open+25*MIN);assert.equal(r.status,'passed');assert.equal(r.atr5,.6)
})
test('missing historical benchmark never selects later first',()=>{
 const x=input([100,100,100,100,102]);x.benchmarkBars=x.benchmarkBars.filter(b=>b.startMs!==open+19*MIN)
 assert.equal(assessAtrOnce(x,0).reason,'swing_atr_first_signal_evidence_missing')
})
test('start/end timestamps agree; synthetic quote never authorizes execution',()=>{
 const x=input([100,100,100,101]);x.quote.observedAtMs=open
 const r=assessAtrOnce(x,0);assert.equal(r.status,'passed');assert.equal(applyAtrOnce(assessSwingEntry(x),r).action,'defer')
 assert.deepEqual(r,assessAtrOnce({...x,label:'end',bars:x.bars.map(b=>({...b,startMs:b.startMs+MIN})),benchmarkBars:x.benchmarkBars.map(b=>({...b,startMs:b.startMs+MIN}))},0))
})
test('previous TR excludes auction and adjusts reference basis',()=>{
 const end=Date.parse('2026-10-01T13:25:00+08:00')
 const bars=Array.from({length:6},(_,i)=>({startMs:end-(6-i)*MIN,open:100,high:102,low:99,close:100,volume:1}))
 bars.push({...bars[0],startMs:end,high:200});assert.equal(previousAtrTR(bars,'2026-10-01',100,50),1.5)
 assert.equal(previousAtrTR(bars.slice(1),'2026-10-01',100,50),undefined)
})
test('durable veto survives restart and concurrent contenders, isolates dates/accounts',async()=>{
 const f=l4NativeFixture();try{
 const db=f.env.PAPER_DB,r=assessAtrOnce(input([100,100,100,100]),0)
 await latchAtrOnce(db,1,date,'6994',r)
 await Promise.all([latchAtrOnce(db,1,date,'6994',{...r,status:'passed'}),latchAtrOnce(db,1,date,'6994',r)])
 assert.equal((await readAtrOnce(db,1,date,'6994'))?.status,'veto')
 assert.equal(await readAtrOnce(db,2,date,'6994'),null);assert.equal(await readAtrOnce(db,1,'2026-10-05','6994'),null)
 }finally{f.close()}
})
test('unknown repairs same timestamp only',async()=>{
 const f=l4NativeFixture();try{
 const db=f.env.PAPER_DB,r=assessAtrOnce(input([100,100,100,101]))
 await latchAtrOnce(db,1,date,'6994',r)
 await assert.rejects(latchAtrOnce(db,1,date,'6994',{...r,firstSignalMs:r.firstSignalMs!+300000,status:'passed'}),/first_signal_conflict/)
 assert.equal((await latchAtrOnce(db,1,date,'6994',assessAtrOnce(input([100,100,100,101]),0))).status,'passed')
 }finally{f.close()}
})

import fixture from './paperAtrOnce.6994.fixture.json'
import fixture3004 from './paperAtrOnce.3004.fixture.json'
test('3004 actual current-session bars repair the same 09:20 first signal with validated warmup TR',()=>{
 const rows=(data:typeof fixture3004.stock)=>data.map(b=>({...b,startMs:Date.parse(b.ts)}))
 const x=input([100,100,100,100])
 const actual={...x,tradeDate:fixture3004.tradeDate,previousSession:fixture3004.previousSession,
   nowMs:Date.parse('2026-10-07T09:40:00+08:00'),label:'end' as const,
   bars:rows(fixture3004.stock),benchmarkBars:rows(fixture3004.benchmark),previousClose:fixture3004.reference,
   benchmarkPreviousClose:fixture3004.benchmarkReference,
   benchmarkPriorCloses:prior.map((p,i)=>({...p,date:i===59?fixture3004.previousSession:p.date,close:i===59?fixture3004.benchmarkReference:fixture3004.benchmarkReference-1})),
   limitUp:133.5,maxBuyPrice:124}
 assert.equal(assessAtrOnce(actual).status,'unknown')
 // The 0.5 tail TR is covered by the independently verified tick-tail fixture.
 const repaired=assessAtrOnce(actual,.5)
 assert.equal(repaired.firstSignalMs,Date.parse('2026-10-07T09:20:00+08:00'))
 assert.equal(repaired.delta,1);assert.equal(repaired.status,'passed')
 assert.ok(repaired.threshold!<1)
})
test('actual 6994 09:50 first signal matches Python research .55 vs .585, day veto',()=>{
 const toBars=(rows:typeof fixture.stock)=>rows.map(b=>({...b,startMs:Date.parse(b.ts)}))
 const x=input([100,100,100,100])
 const r=assessAtrOnce({...x,tradeDate:'2026-10-05',previousSession:'2026-10-02',nowMs:Date.parse('2026-10-05T10:00:00+08:00'),label:'end',
   bars:toBars(fixture.stock),benchmarkBars:toBars(fixture.benchmark),previousClose:fixture.reference,benchmarkPreviousClose:fixture.benchmarkReference,
   // This fixture isolates intraday math. MA60 authorization is covered separately by the existing policy tests.
   benchmarkPriorCloses:prior.map((p,i)=>({...p,date:i===59?'2026-10-02':p.date,close:i===59?fixture.benchmarkReference:fixture.benchmarkReference-1})),
   limitUp:35.25,maxBuyPrice:33.4})
 assert.equal(r.status,'veto');assert.equal(r.firstSignalMs,Date.parse('2026-10-05T09:50:00+08:00'))
 assert.ok(Math.abs(r.delta!-.55)<1e-10);assert.ok(Math.abs(r.atr5!-.39)<1e-10);assert.ok(Math.abs(r.threshold!-.585)<1e-10)
})

test('#729 T9/T10/T11 AtrOnce: proven leading gaps use partial/skipped blocks cleanly and fail-closed on short warmup', () => {
  // T9: 09:00 and 09:01 proven trade-free -> first block is 09:02-09:04 (close = 09:04 close, high/low = 09:02-09:04).
  const base = input([100, 100, 100, 102])
  const delayedBars = base.bars.filter((b) => b.startMs >= open + 2 * MIN).map((b) => {
    if (b.startMs === open + 2 * MIN) return { ...b, open: 100, high: 101, low: 99.5, close: 100.2 }
    if (b.startMs === open + 3 * MIN) return { ...b, open: 100.2, high: 100.5, low: 100, close: 100.3 }
    if (b.startMs === open + 4 * MIN) return { ...b, open: 100.3, high: 100.5, low: 100.2, close: 100.5 }
    return b
  })
  const t9 = assessAtrOnce({ ...base, bars: delayedBars, provenNoTradeMinutes: [open, open + MIN] }, 0)
  assert.equal(t9.firstSignalMs, open + 20 * MIN)
  assert.equal(t9.close3, 100.5, 'first block close must come from last present minute 09:04')
  assert.ok(Math.abs(t9.delta! - 1.5) < 1e-10)
  assert.ok(Math.abs(t9.atr5! - 0.8) < 1e-10)
  assert.equal(t9.status, 'passed')

  // T11: unproven missing 09:00-09:01 fails closed as evidence missing.
  assert.equal(assessAtrOnce({ ...base, bars: delayedBars }, 0).reason, 'swing_atr_first_signal_evidence_missing')

  // T10: whole first block 09:00-09:04 proven trade-free (first trade 09:05), first signal 09:20 -> unknown/warmup_missing, never veto or NaN.
  const proven5 = Array.from({ length: 5 }, (_, i) => open + i * MIN)
  const delayed5 = base.bars.filter((b) => b.startMs >= open + 5 * MIN)
  const t10 = assessAtrOnce({ ...base, bars: delayed5, provenNoTradeMinutes: proven5 }, 0)
  assert.equal(t10.firstSignalMs, open + 20 * MIN)
  assert.equal(t10.status, 'unknown')
  assert.equal(t10.reason, 'swing_atr_warmup_missing')
  assert.equal(t10.delta, undefined, 'short closes (<4) must not produce NaN delta')
})
