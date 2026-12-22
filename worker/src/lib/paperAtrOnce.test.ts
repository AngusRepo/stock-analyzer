import assert from 'node:assert/strict'
import test from 'node:test'
import {assessAtrOnce,applyAtrOnce,computeAtrMetrics} from './paperAtrOnce'
import {atrPriorWarmupFromTrs,computeAtrPriorBlocks} from './atrPriorWarmup'
import {assessSwingEntry,type SwingEntryInput} from './paperSwingPolicy'
import {latchAtrOnce,readAtrOnce} from './paperAtrOnceState'
import {l4NativeFixture} from './l4NativeFixture.testSupport'
const date='2026-10-02',open=Date.parse(date+'T09:00:00+08:00'),MIN=60000
const prior=Array.from({length:60},(_,i)=>({date:new Date(Date.UTC(2026,7,3+i)).toISOString().slice(0,10),close:i===59?100:98}))
const ZERO_PRIOR=atrPriorWarmupFromTrs([0,0,0,0],'research_kbars','2026-10-01',100)
function input(values:number[]):SwingEntryInput {
 const bars=values.flatMap((close,n)=>Array.from({length:5},(_,i)=>({startMs:open+(n*5+i)*MIN,open:close,high:close,low:close,close,volume:100})))
 return {tradeDate:date,nowMs:open+values.length*5*MIN,label:'start',bars,benchmarkBars:bars.map(b=>({...b,open:100,high:100,low:100,close:100})),previousClose:100,benchmarkPreviousClose:100,benchmarkPriorCloses:prior,previousSession:'2026-10-01',quote:{price:101,observedAtMs:open+values.length*5*MIN},limitUp:110,maxBuyPrice:103,boughtToday:false,alreadyHeld:false,planReady:true,candidateAllowed:true,quoteMaxAgeMs:90_000,entryDeadlineMs:null}
}
test('first fail remains veto even later momentum passes',()=>{
 const first=assessAtrOnce(input([100,100,100,100]),ZERO_PRIOR)
 assert.equal(first.status,'veto');assert.deepEqual(assessAtrOnce(input([100,100,100,100,102,104]),ZERO_PRIOR),first)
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
 assert.equal(assessAtrOnce(x).firstSignalMs,open+20*MIN);assert.equal(assessAtrOnce(x,ZERO_PRIOR).status,'passed')
 assert.equal(assessAtrOnce({...x,bars:[...x.bars,{...x.bars[0],startMs:open+20*MIN,close:500,high:500}]}).status,'unknown')
})
test('first signal at 09:25 needs no previous warmup',()=>{
 const r=assessAtrOnce(input([100,100,100,99,101]))
 assert.equal(r.firstSignalMs,open+25*MIN);assert.equal(r.status,'passed');assert.equal(r.atr5,.6)
 assert.deepEqual(r.warmup,{priorBlocks:0,priorCloses:0,deltaBase:'session_close3',source:'none'})
})
test('missing historical benchmark never selects later first',()=>{
 const x=input([100,100,100,100,102]);x.benchmarkBars=x.benchmarkBars.filter(b=>b.startMs!==open+19*MIN)
 assert.equal(assessAtrOnce(x,ZERO_PRIOR).reason,'swing_atr_first_signal_evidence_missing')
})
test('start/end timestamps agree; synthetic quote never authorizes execution',()=>{
 const x=input([100,100,100,101]);x.quote.observedAtMs=open
 const r=assessAtrOnce(x,ZERO_PRIOR);assert.equal(r.status,'passed');assert.equal(applyAtrOnce(assessSwingEntry(x),r).action,'defer')
 assert.deepEqual(r,assessAtrOnce({...x,label:'end',bars:x.bars.map(b=>({...b,startMs:b.startMs+MIN})),benchmarkBars:x.benchmarkBars.map(b=>({...b,startMs:b.startMs+MIN}))},ZERO_PRIOR))
})
test('computeAtrPriorBlocks excludes auction, rejects missing minutes, and adjusts reference basis',()=>{
 const end=Date.parse('2026-10-01T13:25:00+08:00')
 const bars=Array.from({length:21},(_,i)=>({startMs:end-(21-i)*MIN,open:100,high:102,low:99,close:100,volume:1}))
 bars.push({...bars[0],startMs:end,high:200}) // closing auction excluded
 const scaled=computeAtrPriorBlocks(bars,'2026-10-01',100,50)
 assert.deepEqual(scaled,[{tr:1.5},{tr:1.5},{tr:1.5},{tr:1.5}])
 assert.equal(computeAtrPriorBlocks(bars.slice(1),'2026-10-01',100,50),undefined)
})
test('durable veto survives restart and concurrent contenders, isolates dates/accounts',async()=>{
 const f=l4NativeFixture();try{
 const db=f.env.PAPER_DB,r=assessAtrOnce(input([100,100,100,100]),ZERO_PRIOR)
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
 assert.equal((await latchAtrOnce(db,1,date,'6994',assessAtrOnce(input([100,100,100,101]),ZERO_PRIOR))).status,'passed')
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
 const repaired=assessAtrOnce(actual,atrPriorWarmupFromTrs([9,9,9,0.5],'shioaji_ticks',fixture3004.previousSession,121.5))
 assert.equal(repaired.firstSignalMs,Date.parse('2026-10-07T09:20:00+08:00'))
 assert.equal(repaired.delta,1);assert.equal(repaired.status,'passed')
 assert.ok(repaired.threshold!<1)
 assert.deepEqual(repaired.warmup,{priorBlocks:1,priorCloses:0,deltaBase:'session_close3',source:'shioaji_ticks'})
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

test('#729 T9/T10/T11 & #738 regression: k>=4 bitwise-locked, T10 resolves with multi-block prior, fails closed without prior', () => {
  // T9 (k=4, 09:00-09:01 proven trade-free): bitwise identical to #729 r3 snapshot.
  const base = input([100, 100, 100, 102])
  const delayedBars = base.bars.filter((b) => b.startMs >= open + 2 * MIN).map((b) => {
    if (b.startMs === open + 2 * MIN) return { ...b, open: 100, high: 101, low: 99.5, close: 100.2 }
    if (b.startMs === open + 3 * MIN) return { ...b, open: 100.2, high: 100.5, low: 100, close: 100.3 }
    if (b.startMs === open + 4 * MIN) return { ...b, open: 100.3, high: 100.5, low: 100.2, close: 100.5 }
    return b
  })
  const t9 = assessAtrOnce({ ...base, bars: delayedBars, provenNoTradeMinutes: [open, open + MIN] }, ZERO_PRIOR)
  assert.deepEqual(t9, {
    policy: 'atr5-sma-first-signal-v1',
    firstSignalMs: open + 20 * MIN,
    close: 102,
    close3: 100.5,
    delta: 1.5,
    atr5: 0.8,
    threshold: 1.5 * 0.8,
    warmup: { priorBlocks: 1, priorCloses: 0, deltaBase: 'session_close3', source: 'research_kbars' },
    status: 'passed',
    reason: 'swing_atr_first_passed',
  })

  // T11: unproven missing 09:00-09:01 fails closed as evidence missing.
  assert.equal(assessAtrOnce({ ...base, bars: delayedBars }, ZERO_PRIOR).reason, 'swing_atr_first_signal_evidence_missing')

  // T10 (#738 expected behavior change from #729 r3): 09:00-09:04 proven trade-free (k=3), 09:20 first signal
  // resolves to passed when multi-block prior warmup is available, and stays unknown/warmup_missing when absent or short.
  const proven5 = Array.from({ length: 5 }, (_, i) => open + i * MIN)
  const delayed5 = base.bars.filter((b) => b.startMs >= open + 5 * MIN)
  const t10Resolved = assessAtrOnce({ ...base, bars: delayed5, provenNoTradeMinutes: proven5 }, ZERO_PRIOR)
  assert.deepEqual(t10Resolved, {
    policy: 'atr5-sma-first-signal-v1',
    firstSignalMs: open + 20 * MIN,
    close: 102,
    close3: 100,
    delta: 2,
    atr5: 0.4,
    threshold: 1.5 * 0.4,
    warmup: { priorBlocks: 2, priorCloses: 0, deltaBase: 'first_block_open', source: 'research_kbars' },
    status: 'passed',
    reason: 'swing_atr_first_passed',
  })
  const t10Missing = assessAtrOnce({ ...base, bars: delayed5, provenNoTradeMinutes: proven5 })
  assert.equal(t10Missing.status, 'unknown')
  assert.equal(t10Missing.reason, 'swing_atr_warmup_missing')
  assert.equal(t10Missing.warmup?.source, 'none')
  // Only 1 prior TR supplied when k=3 needs 2 -> still fail-closed unknown.
  const t10Short = assessAtrOnce({ ...base, bars: delayed5, provenNoTradeMinutes: proven5 }, atrPriorWarmupFromTrs([0]))
  assert.equal(t10Short.status, 'unknown')
  assert.equal(t10Short.reason, 'swing_atr_warmup_missing')
})

function blockInput(
  specs: Array<{ open: number; high: number; low: number; close: number; volume?: number }>,
  provenMinutes: number,
  extra: Partial<SwingEntryInput> = {},
): SwingEntryInput {
  const totalBlocks = specs.length
  const bars = specs.flatMap((spec, idx) => Array.from({ length: 5 }, (_, i) => ({
    startMs: open + (idx * 5 + i) * MIN,
    open: i === 0 ? spec.open : spec.close,
    high: i === 0 ? spec.high : spec.close,
    low: i === 0 ? spec.low : spec.close,
    close: spec.close,
    volume: spec.volume ?? 100,
  }))).filter((b) => b.startMs >= open + provenMinutes * MIN)
  const bench = Array.from({ length: totalBlocks * 5 }, (_, i) => ({
    startMs: open + i * MIN, open: 100, high: 100, low: 100, close: 100, volume: 100,
  }))
  return {
    tradeDate: date,
    nowMs: open + totalBlocks * 5 * MIN,
    label: 'start',
    bars,
    benchmarkBars: bench,
    previousClose: 100,
    benchmarkPreviousClose: 100,
    benchmarkPriorCloses: prior,
    previousSession: '2026-10-01',
    quote: { price: 102, observedAtMs: open + totalBlocks * 5 * MIN },
    limitUp: 110,
    maxBuyPrice: 108,
    boughtToday: false,
    alreadyHeld: false,
    planReady: true,
    candidateAllowed: true,
    quoteMaxAgeMs: 90_000,
    entryDeadlineMs: null,
    provenNoTradeMinutes: Array.from({ length: provenMinutes }, (_, i) => open + i * MIN),
    ...extra,
  }
}

test('#738 T1 (SPEC v1.1): delayed 5m + 09:20 first signal (k=3) uses last 2 prior TRs & first traded block open (no overnight gap)', () => {
  // Hand-calculated fixture:
  // Block 0 (09:05): open=100.5, high=101, low=100, close=100.5 -> TR0 = 1.0
  // Block 1 (09:10): open=100.5, high=101.5, low=100.5, close=101 -> TR1 = 1.0
  // Block 2 (09:15): open=101, high=103, low=101, close=102.5 -> TR2 = 2.0
  // Prior 4 blocks: [9.0, 8.0, 0.5, 0.5] -> tail 2 = [0.5, 0.5]
  // atr5 = (0.5 + 0.5 + 1.0 + 1.0 + 2.0)/5 = 1.0, threshold = 1.5
  // close3 = firstOpen = 100.5, delta = 102.5 - 100.5 = 2.0 > 1.5 -> passed
  const x = blockInput([
    { open: 100, high: 100, low: 100, close: 100 }, // skipped (09:00-09:04 proven no trade)
    { open: 100.5, high: 101.0, low: 100.0, close: 100.5 },
    { open: 100.5, high: 101.5, low: 100.5, close: 101.0 },
    { open: 101.0, high: 103.0, low: 101.0, close: 102.5 },
  ], 5)
  const res = assessAtrOnce(x, atrPriorWarmupFromTrs([9.0, 8.0, 0.5, 0.5], 'research_kbars', '2026-10-01', 100))
  assert.equal(res.status, 'passed')
  assert.equal(res.reason, 'swing_atr_first_passed')
  assert.equal(res.firstSignalMs, open + 20 * MIN)
  assert.equal(res.close, 102.5)
  assert.equal(res.close3, 100.5)
  assert.ok(Math.abs(res.delta! - 2.0) < 1e-10)
  assert.ok(Math.abs(res.atr5! - 1.0) < 1e-10)
  assert.ok(Math.abs(res.threshold! - 1.5) < 1e-10)
  assert.deepEqual(res.warmup, { priorBlocks: 2, priorCloses: 0, deltaBase: 'first_block_open', source: 'research_kbars' })

  // SPEC v1.1 Q1(d) overnight gap veto: gap up +4% to 104.0, then only +0.5 intraday move.
  // TR0 = |104 - 100| = 4.0, TR1 = 0, TR2 = 0.5, prior tail 2 = [0.5, 0.5] -> atr5 = 1.1, threshold = 1.65.
  // close3 = firstOpen = 104.0 -> delta = 0.5 <= 1.65 -> veto (must NOT include +4.0 overnight gap in delta).
  const gap = blockInput([
    { open: 100, high: 100, low: 100, close: 100 },
    { open: 104.0, high: 104.0, low: 104.0, close: 104.0 },
    { open: 104.0, high: 104.0, low: 104.0, close: 104.0 },
    { open: 104.0, high: 104.5, low: 104.0, close: 104.5 },
  ], 5)
  const gapRes = assessAtrOnce(gap, atrPriorWarmupFromTrs([0.5, 0.5, 0.5, 0.5], 'shioaji_ticks', '2026-10-01', 100))
  assert.equal(gapRes.status, 'veto')
  assert.equal(gapRes.reason, 'swing_atr_day_veto')
  assert.equal(gapRes.close3, 104.0)
  assert.ok(Math.abs(gapRes.delta! - 0.5) < 1e-10)
  assert.ok(Math.abs(gapRes.atr5! - 1.1) < 1e-10)
  assert.ok(Math.abs(gapRes.threshold! - 1.65) < 1e-10)
  assert.deepEqual(gapRes.warmup, { priorBlocks: 2, priorCloses: 0, deltaBase: 'first_block_open', source: 'shioaji_ticks' })
})

test('#738 T2 (SPEC v1.1): delayed 10m + 09:25 first signal (k=3) resolves with hand-calculated ATR5 & first-block open', () => {
  const x = blockInput([
    { open: 100, high: 100, low: 100, close: 100 }, // 09:00 skipped
    { open: 100, high: 100, low: 100, close: 100 }, // 09:05 skipped
    { open: 100.2, high: 100.5, low: 100.2, close: 100.5 }, // TR0 = 0.5
    { open: 100.5, high: 101.0, low: 100.5, close: 101.0 }, // TR1 = 0.5
    { open: 101.0, high: 102.2, low: 101.0, close: 102.2 }, // TR2 = 1.2
  ], 10, { entryConfig: { firstSignalOffsetMinutes: 25 } })
  const res = assessAtrOnce(x, atrPriorWarmupFromTrs([7.0, 6.0, 0.4, 0.4], 'research_kbars', '2026-10-01', 100))
  assert.equal(res.status, 'passed')
  assert.equal(res.firstSignalMs, open + 25 * MIN)
  assert.equal(res.close3, 100.2)
  assert.ok(Math.abs(res.delta! - 2.0) < 1e-10)
  assert.ok(Math.abs(res.atr5! - 0.6) < 1e-10)
  assert.ok(Math.abs(res.threshold! - 0.9) < 1e-10)
  assert.deepEqual(res.warmup, { priorBlocks: 2, priorCloses: 0, deltaBase: 'first_block_open', source: 'research_kbars' })
})

test('#738 T3 (SPEC v1.1): k=2 (3 prior TRs) and k=1 (4 prior TRs) resolve cleanly and fail closed when prior is short', () => {
  // k=2: delayed 10m (09:00-09:09), first signal 09:20 -> blocks 09:10 & 09:15.
  // TR0=1.0, TR1=2.0, prior tail 3 from [9.0, 0.4, 0.6, 1.0] = [0.4, 0.6, 1.0] -> atr5=1.0, threshold=1.5, delta=2.0 -> passed.
  const k2 = blockInput([
    { open: 100, high: 100, low: 100, close: 100 },
    { open: 100, high: 100, low: 100, close: 100 },
    { open: 100.5, high: 101.0, low: 100.0, close: 100.5 },
    { open: 100.5, high: 102.5, low: 100.5, close: 102.5 },
  ], 10)
  const r2 = assessAtrOnce(k2, atrPriorWarmupFromTrs([9.0, 0.4, 0.6, 1.0], 'research_kbars'))
  assert.equal(r2.status, 'passed')
  assert.equal(r2.close3, 100.5)
  assert.ok(Math.abs(r2.delta! - 2.0) < 1e-10)
  assert.ok(Math.abs(r2.atr5! - 1.0) < 1e-10)
  assert.deepEqual(r2.warmup, { priorBlocks: 3, priorCloses: 0, deltaBase: 'first_block_open', source: 'research_kbars' })
  assert.equal(assessAtrOnce(k2, atrPriorWarmupFromTrs([0.6, 1.0])).reason, 'swing_atr_warmup_missing')

  // k=1: delayed 10m (09:00-09:09), firstSignalOffsetMinutes=15, first signal 09:15 -> only block 09:10.
  // TR0=2.0, prior tail 4 = [0.5, 0.5, 0.5, 0.5] -> atr5=0.8, threshold=1.2, delta=2.0 -> passed.
  const k1 = blockInput([
    { open: 100, high: 100, low: 100, close: 100 },
    { open: 100, high: 100, low: 100, close: 100 },
    { open: 100.0, high: 102.0, low: 100.0, close: 102.0 },
  ], 10, { entryConfig: { firstSignalOffsetMinutes: 15 } })
  const r1 = assessAtrOnce(k1, atrPriorWarmupFromTrs([0.5, 0.5, 0.5, 0.5], 'shioaji_ticks'))
  assert.equal(r1.status, 'passed')
  assert.equal(r1.firstSignalMs, open + 15 * MIN)
  assert.equal(r1.close3, 100.0)
  assert.ok(Math.abs(r1.delta! - 2.0) < 1e-10)
  assert.ok(Math.abs(r1.atr5! - 0.8) < 1e-10)
  assert.deepEqual(r1.warmup, { priorBlocks: 4, priorCloses: 0, deltaBase: 'first_block_open', source: 'shioaji_ticks' })
  assert.equal(assessAtrOnce(k1, atrPriorWarmupFromTrs([0.5, 0.5, 0.5])).reason, 'swing_atr_warmup_missing')
})

test('#738 T8 (SPEC v1.2 CR suggestion): k<4 delta base pins first non-zero-volume block and first non-zero-volume bar open', () => {
  // (a) Today's first 5m block (09:05-09:09) is entirely 0-volume (open=95), while the next block (09:10-09:14)
  // is the first traded block (open=100.5). Delta base MUST skip the 0-volume block and use 100.5 (not 95).
  const zeroBlockInput = blockInput([
    { open: 100, high: 100, low: 100, close: 100 }, // 09:00-09:04 proven no trade
    { open: 95.0, high: 95.0, low: 95.0, close: 95.0 }, // 09:05-09:09 will be forced to volume=0
    { open: 100.5, high: 101.0, low: 100.0, close: 100.5 }, // 09:10-09:14 first non-zero-volume block
    { open: 101.0, high: 102.5, low: 101.0, close: 102.5 }, // 09:15-09:19
  ], 5)
  zeroBlockInput.bars = zeroBlockInput.bars.map((b) =>
    b.startMs >= open + 5 * MIN && b.startMs < open + 10 * MIN ? { ...b, volume: 0 } : b,
  )
  // Pass orRange matching traded OR bars so 09:20 qualifies structurally (close 102.5 > orHigh 101.0).
  zeroBlockInput.orRange = { high: 101.0, low: 100.0 }
  const prior = atrPriorWarmupFromTrs([0.5, 0.5, 0.5, 0.5], 'research_kbars', '2026-10-01', 100)
  const resZeroBlock = assessAtrOnce(zeroBlockInput, prior)
  assert.equal(resZeroBlock.status, 'veto', 'delta=2.0 vs atr5=2.5 (threshold=3.75) -> veto, NOT passed from 95 open')
  assert.equal(resZeroBlock.close3, 100.5, 'must skip entirely 0-volume first block (open=95) to next traded block (100.5)')
  assert.ok(Math.abs(resZeroBlock.delta! - 2.0) < 1e-10)
  assert.equal(resZeroBlock.warmup?.deltaBase, 'first_block_open')

  // Direct computeAtrMetrics pin for (a):
  const directZeroBlock = computeAtrMetrics([
    { startMs: open + 5 * MIN, high: 95, low: 95, close: 95, volume: 0, bars: [{ startMs: open + 5 * MIN, open: 95, high: 95, low: 95, close: 95, volume: 0 }] },
    { startMs: open + 10 * MIN, high: 101, low: 100, close: 100.5, volume: 100, bars: [{ startMs: open + 10 * MIN, open: 100.5, high: 101, low: 100, close: 100.5, volume: 100 }] },
    { startMs: open + 15 * MIN, high: 102.5, low: 101, close: 102.5, volume: 100, bars: [{ startMs: open + 15 * MIN, open: 101, high: 102.5, low: 101, close: 102.5, volume: 100 }] },
  ], 100, 1.5, prior)
  assert.equal(directZeroBlock.ok, true)
  assert.equal(directZeroBlock.close3, 100.5)

  // (b) First non-zero-volume block (09:05-09:09) has its first 1m bar (09:05) at volume=0 (open=96),
  // and its first traded 1m bar (09:06) at open=100.5. Delta base MUST use 100.5 (not 96).
  const zeroLeadBarInput = blockInput([
    { open: 100, high: 100, low: 100, close: 100 }, // 09:00-09:04 proven no trade
    { open: 100.5, high: 101.0, low: 100.0, close: 100.5 }, // 09:05-09:09 first traded block (09:05 will be 0-vol open=96)
    { open: 100.5, high: 101.5, low: 100.5, close: 101.0 }, // 09:10-09:14
    { open: 101.0, high: 102.5, low: 101.0, close: 102.5 }, // 09:15-09:19
  ], 5)
  zeroLeadBarInput.bars = zeroLeadBarInput.bars.map((b) =>
    b.startMs === open + 5 * MIN ? { ...b, open: 96.0, high: 96.0, low: 96.0, close: 96.0, volume: 0 } : b,
  )
  zeroLeadBarInput.orRange = { high: 101.5, low: 100.0 }
  const resZeroLeadBar = assessAtrOnce(zeroLeadBarInput, prior)
  assert.equal(resZeroLeadBar.status, 'veto', 'delta=2.0 vs atr5=1.7 (threshold=2.55) -> veto, NOT passed from 96 open')
  assert.equal(resZeroLeadBar.close3, 100.5, 'must skip 0-volume leading 1m bar (open=96) and use first traded bar open (100.5)')
  assert.ok(Math.abs(resZeroLeadBar.delta! - 2.0) < 1e-10)
  assert.equal(resZeroLeadBar.warmup?.deltaBase, 'first_block_open')

  // Direct computeAtrMetrics pin for (b):
  const directZeroLeadBar = computeAtrMetrics([
    {
      startMs: open + 5 * MIN, high: 101, low: 96, close: 100.5, volume: 400,
      bars: [
        { startMs: open + 5 * MIN, open: 96, high: 96, low: 96, close: 96, volume: 0 },
        { startMs: open + 6 * MIN, open: 100.5, high: 101, low: 100, close: 100.5, volume: 400 },
      ],
    },
    { startMs: open + 10 * MIN, high: 101.5, low: 100.5, close: 101, volume: 100, bars: [{ startMs: open + 10 * MIN, open: 100.5, high: 101.5, low: 100.5, close: 101, volume: 100 }] },
    { startMs: open + 15 * MIN, high: 102.5, low: 101, close: 102.5, volume: 100, bars: [{ startMs: open + 15 * MIN, open: 101, high: 102.5, low: 101, close: 102.5, volume: 100 }] },
  ], 100, 1.5, prior)
  assert.equal(directZeroLeadBar.ok, true)
  assert.equal(directZeroLeadBar.close3, 100.5)
})
