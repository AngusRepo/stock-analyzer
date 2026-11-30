import test from 'node:test'
import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import { assessSecondBreakout, authorizeSecondBreakout, recoverSecondBreakout, recoveryDeadline, recoveryDeadlineInBounds } from './paperSecondBreakout'
import { secondBreakoutLateAuthorizationOpen } from './paperSecondBreakoutState'
import { swingExecutionAuthorization } from './paperSwingExecution'
import type { SwingEntryInput } from './paperSwingPolicy'
import { quoteQualityFromL5, type FinLabL5Quote } from './finlabL5MarketData'
import { DEFAULT_TRADING_CONFIG, EXECUTION_QUOTE_MAX_AGE_MS_DEFAULT, executionQuoteMaxAgeMs, l4EntryDeadlineMs,
  validateTradingConfig, type TradingConfig } from './tradingConfig'

// PAPER-EXEC-FILL-GAP (Wei 11/30): execution decides how to buy; it may defer or drop one order, never resize it.
const MIN=60_000,date='2026-10-15',open=Date.parse(date+'T09:00:00+08:00'),at=(hhmm:string)=>Date.parse(`${date}T${hhmm}:00+08:00`)
const deadline=at('13:20')
function input(values:number[],entryDeadlineMs:number|null):SwingEntryInput {
  const bars=values.flatMap((close,n)=>Array.from({length:5},(_,i)=>({startMs:open+(n*5+i)*MIN,open:close,high:close,low:close,close,volume:100})))
  return {tradeDate:date,nowMs:open+values.length*5*MIN,label:'start',bars,benchmarkBars:bars.map(b=>({...b,open:100,high:100,low:100,close:100})),
    previousClose:100,benchmarkPreviousClose:100,previousSession:'2026-10-14',
    benchmarkPriorCloses:Array.from({length:60},(_,i)=>({date:new Date(Date.UTC(2026,7,16+i)).toISOString().slice(0,10),close:i===59?100:98})),
    quote:{price:101,observedAtMs:open+values.length*5*MIN},limitUp:110,maxBuyPrice:103,boughtToday:false,alreadyHeld:false,
    planReady:true,candidateAllowed:true,quoteMaxAgeMs:90_000,entryDeadlineMs}
}

test('E1: recoveryDeadline runs to the L4 entry deadline, never shorter than 30 minutes nor past the 13:21 cutoff',()=>{
  const signal=at('09:20')
  assert.equal(recoveryDeadline(date,signal,null),at('09:50'))
  assert.equal(recoveryDeadline(date,signal,deadline),deadline)
  assert.equal(recoveryDeadline(date,signal,at('09:30')),at('09:50'),'an earlier deadline never cuts the 30-minute recovery')
  assert.equal(recoveryDeadline(date,signal,at('14:00')),at('13:21'),'never past the final submission cutoff')
  assert.equal(recoveryDeadline(date,at('13:05'),deadline),at('13:21'))
  assert.equal(recoveryDeadlineInBounds(date,signal,deadline),true)
  assert.equal(recoveryDeadlineInBounds(date,signal,at('09:50')),true,'a deadline latched before a KV change stays valid')
  assert.equal(recoveryDeadlineInBounds(date,signal,at('09:49')),false)
  assert.equal(recoveryDeadlineInBounds(date,signal,at('13:22')),false)
  assert.equal(recoveryDeadlineInBounds(date,signal,NaN),false)
})

test('E1: a 09:20 signal stays authorized until 13:20; every price check still runs on each attempt',()=>{
  const x=input([100,100,100,101],deadline)
  const s=assessSecondBreakout(x,0)
  assert.equal(s.status,'passed');assert.equal(s.triggerMs,at('09:20'))
  const saved=authorizeSecondBreakout({...x,nowMs:at('09:20')+1},s)
  assert.equal(saved.authorization?.submitUntilMs,deadline)
  // R14 late authorization is open until the same deadline.
  assert.equal(secondBreakoutLateAuthorizationOpen({...s,authorization:undefined},date,at('11:00'),deadline),true)
  assert.equal(secondBreakoutLateAuthorizationOpen({...s,authorization:undefined},date,at('11:00'),null),false)
  assert.equal(secondBreakoutLateAuthorizationOpen({...s,authorization:undefined},date,deadline,deadline),false)
  const recover=(nowMs:number,price:number,observedAtMs=nowMs)=>recoverSecondBreakout(saved,{nowMs,price,observedAtMs,planReady:true,candidateAllowed:true,quoteMaxAgeMs:90_000})!
  const pass=recover(at('11:00'),101)
  assert.equal(pass.action,'pass');assert.equal(pass.reason,'swing_saved_signal_recovery')
  assert.ok(swingExecutionAuthorization(pass),'execution accepts the extended deadline')
  assert.equal(recover(at('11:00'),saved.authorization!.maxBuyPrice!+.5).reason,'swing_chase_limit')
  assert.equal(recover(at('11:00'),110).reason,'swing_buy_at_limit')
  assert.equal(recover(at('11:00'),101,at('11:00')-91_000).reason,'swing_fresh_execution_quote_missing')
  assert.equal(recover(deadline,101).reason,'swing_recovery_expired')
  assert.equal(recoverSecondBreakout(saved,{nowMs:at('11:00'),price:101,observedAtMs:at('11:00')-5_000,planReady:true,candidateAllowed:true,quoteMaxAgeMs:3_000})!.reason,
    'swing_fresh_execution_quote_missing','the quote age limit comes from the caller (KV), not a constant')
})

test('E1: execution rejects a second-breakout deadline outside the recovery bounds',()=>{
  const x=input([100,100,100,101],deadline)
  const saved=authorizeSecondBreakout({...x,nowMs:at('09:20')+1},assessSecondBreakout(x,0))
  const pass=recoverSecondBreakout(saved,{nowMs:at('09:30'),price:101,observedAtMs:at('09:30'),planReady:true,candidateAllowed:true,quoteMaxAgeMs:90_000})!
  for(const submitUntilMs of [at('09:49'),at('13:22')]) {
    const forged={...pass,submitUntilMs,atrOnce:{...saved,authorization:{...saved.authorization!,submitUntilMs}}}
    assert.equal(swingExecutionAuthorization(forged as any),null)
  }
})

function l5(lotType:'board_lot'|'odd_lot',spreadPct:number):FinLabL5Quote {
  return {provider:'shioaji',symbol:'2233',lastPrice:100,bestBid:100,bestAsk:100+spreadPct*100,bidPrices:[100,99.9,99.8,99.7,99.6],
    askPrices:[101,101.5,102,102.5,103],bidVolumes:Array(5).fill(5000),askVolumes:Array(5).fill(5000),quoteAgeMs:500,spreadPct,
    orderBookImbalance:0,lotType}
}
const thresholds={maxQuoteAgeMs:3000,maxOddLotQuoteAgeMs:10_000,maxSpreadPct:.006,minDepthLevels:5,minTopAskVolume:1,minOrderBookImbalance:-.4}

test('E2: a wide odd-lot spread no longer blocks a swing entry; staleness, depth and board-lot spread still do',()=>{
  // 11/25 2233/6472: odd-lot spread 0.99%-1.30% against the 0.6% board-lot limit.
  assert.deepEqual(quoteQualityFromL5(l5('odd_lot',.013),thresholds).reasons,['wide_l5_spread'],'unchanged without the odd-lot override')
  const swing={...thresholds,maxOddLotSpreadPct:null}
  assert.equal(quoteQualityFromL5(l5('odd_lot',.013),swing).status,'pass')
  assert.deepEqual(quoteQualityFromL5(l5('board_lot',.013),swing).reasons,['wide_l5_spread'])
  assert.deepEqual(quoteQualityFromL5({...l5('odd_lot',.013),quoteAgeMs:11_000},swing).reasons,['stale_l5_quote'])
  assert.deepEqual(quoteQualityFromL5(l5('odd_lot',.013),{...thresholds,maxOddLotSpreadPct:.02}).status,'pass')
  assert.deepEqual(quoteQualityFromL5(l5('odd_lot',.025),{...thresholds,maxOddLotSpreadPct:.02}).reasons,['wide_l5_spread'])
  // Only the swing owner drops the odd-lot spread gate; the entry price is bounded by the authorization's maxBuyPrice.
  const entry=readFileSync(new URL('./paperEntryTasks.ts',import.meta.url),'utf8')
  assert.ok(entry.includes('maxOddLotSpreadPct: paperSwingOwner ? null : undefined'))
})

const cfg=(position:Partial<TradingConfig['position']>):TradingConfig=>({...DEFAULT_TRADING_CONFIG,position:{...DEFAULT_TRADING_CONFIG.position,...position}})

test('E3: quote ages and the entry deadline have one KV owner (trading:config.position)',()=>{
  assert.deepEqual(executionQuoteMaxAgeMs(DEFAULT_TRADING_CONFIG),EXECUTION_QUOTE_MAX_AGE_MS_DEFAULT)
  assert.deepEqual(EXECUTION_QUOTE_MAX_AGE_MS_DEFAULT,{book:1500,l5Board:3000,l5OddLot:10_000,signal:90_000},'defaults keep today\'s values')
  const custom={book:2000,l5Board:4000,l5OddLot:8000,signal:60_000}
  assert.deepEqual(executionQuoteMaxAgeMs(cfg({executionQuoteMaxAgeMs:custom})),custom)
  assert.throws(()=>executionQuoteMaxAgeMs(cfg({executionQuoteMaxAgeMs:{...custom,book:100}})),/execution_quote_max_age_invalid/)
  // Per-field bounds: an executable book can never be minutes old.
  assert.throws(()=>executionQuoteMaxAgeMs(cfg({executionQuoteMaxAgeMs:{...custom,book:180_000}})),/execution_quote_max_age_invalid/)
  assert.throws(()=>executionQuoteMaxAgeMs(cfg({executionQuoteMaxAgeMs:{...custom,signal:1000}})),/execution_quote_max_age_invalid/)
  assert.deepEqual(executionQuoteMaxAgeMs(cfg({executionQuoteMaxAgeMs:{book:10_000,l5Board:30_000,l5OddLot:60_000,signal:180_000}})).book,10_000)
  assert.ok(validateTradingConfig(cfg({executionQuoteMaxAgeMs:{...custom,signal:1.5} as any})).some(e=>e.includes('executionQuoteMaxAgeMs')))
  assert.ok(validateTradingConfig(cfg({executionQuoteMaxAgeMs:{book:2000} as any})).some(e=>e.includes('executionQuoteMaxAgeMs')))
  assert.ok(!validateTradingConfig(cfg({executionQuoteMaxAgeMs:custom})).some(e=>e.includes('executionQuoteMaxAgeMs')))
  assert.equal(l4EntryDeadlineMs(date,DEFAULT_TRADING_CONFIG),deadline)
  assert.equal(l4EntryDeadlineMs(date,cfg({l4EntryContinuationDeadline:'12:30'})),at('12:30'))
  // Merged config is grant identity: the new key is read-side defaulted, never added to the defaults.
  assert.equal((DEFAULT_TRADING_CONFIG.position as any).executionQuoteMaxAgeMs,undefined)
})

test('E3: the rotation gate and the entry path share one chase cap and one deadline',()=>{
  const gate=readFileSync(new URL('./l4RotationGate.ts',import.meta.url),'utf8')
  const entry=readFileSync(new URL('./paperEntryTasks.ts',import.meta.url),'utf8')
  for(const src of [gate,entry]) {
    assert.ok(src.includes('l4EntryDeadlineMs(') && src.includes('executionQuoteMaxAgeMs('))
    assert.ok(!src.includes('EXECUTION_BOOK_MAX_AGE_MS'),'book age is read from trading:config only')
  }
  assert.ok(gate.includes('createSwingEntryAssessor(env,date,cfg.position.strongBreakoutMaxEntryChasePct,'))
  assert.ok(!gate.includes('cfg.position.maxEntryChasePct'))
})

test('E5: G6 collars the limit around the live ask; a breakout 8% above the previous close is not a fat finger',async()=>{
  const { validateOrder } = await import('./validateOrder')
  const { RISK_CONFIG_FIXTURE } = await import('./riskConfig.testSupport')
  const order=(refClose:number)=>validateOrder({symbol:'2233',side:'buy',shares:100,limitPrice:108,refClose,avgVolume20d:10_000_000,
    sizingAuthorization:{owner:'sparse_allocator',authorizedValue:20_000,portfolioValue:1_000_000}},RISK_CONFIG_FIXTURE)
  const g6=async(refClose:number)=>(await order(refClose)).violations.some(v=>v.gate==='G6'&&v.severity==='block')
  assert.equal(RISK_CONFIG_FIXTURE.order.maxPriceDeviationPct,.07)
  assert.equal(await g6(100),true,'the previous close (100) blocked a 108 limit')
  assert.equal(await g6(107.5),false,'the live ask (107.5) does not')
  assert.equal(await g6(95),true,'a limit far above the live market is still blocked')
  const entry=readFileSync(new URL('./paperEntryTasks.ts',import.meta.url),'utf8')
  assert.ok(entry.includes('refClose: paperSwingOwner ? authoritativeSnapshot.ask : prevCloseMap.get(pending.symbol) ?? null,'),
    'swing only: other owners keep the previous-close bound')
  const gate=readFileSync(new URL('./l4RotationGate.ts',import.meta.url),'utf8')
  assert.ok(gate.includes('limitPrice,refClose:snapshot.ask,'),'the rotation gate uses the same collar as the entry path')
})

test('E5: an order-level risk block defers that order only; sector/corr caps still veto the symbol',()=>{
  const entry=readFileSync(new URL('./paperEntryTasks.ts',import.meta.url),'utf8')
  const veto=entry.split('\n').find(line=>line.includes('l4HardVetoes.add(symbol)'))!
  assert.ok(veto.includes("'position_sector_cap'") && veto.includes("'position_correlation_cap'"))
  assert.ok(!veto.includes('paper_order_risk_blocked'),'validateOrder blocks never request an L4 replan')
  assert.equal(entry.split('l4HardVetoes.add(').length,2,'one veto site')
})

test('E4(a): a holding quote older than the signal quote age is no live mark; the AUD-20 previous close values it',async()=>{
  const { intradayQuoteObservedAtMs } = await import('./executionBookTiming')
  const now=at('10:00')
  const receipt=(sourceAgeMs:number,quoteAgeMs=sourceAgeMs)=>({requestStartedAtMs:now-200,responseReceivedAtMs:now-100,sourceAgeMs,quoteAgeMs})
  // Receipt ages charge the whole round trip (200 ms) to the quote.
  assert.equal(intradayQuoteObservedAtMs({timingReceipt:receipt(1_000)},now),now-1_200)
  assert.equal(intradayQuoteObservedAtMs({timingReceipt:receipt(1_000,120_000),confirmationMode:'quote_session_static_book'},now),now-120_200)
  assert.equal(intradayQuoteObservedAtMs({quoteTime:new Date(now-95_000).toISOString()},now),now-95_000)
  assert.equal(intradayQuoteObservedAtMs({confirmationMode:'quote_session_static_book',confirmationTime:new Date(now-5_000).toISOString(),quoteTime:'x'},now),now-5_000)
  assert.ok(Number.isNaN(intradayQuoteObservedAtMs({},now)),'no timestamp: not a live mark')
  assert.ok(Number.isNaN(intradayQuoteObservedAtMs(null,now)))
  const entry=readFileSync(new URL('./paperEntryTasks.ts',import.meta.url),'utf8')
  assert.ok(entry.includes('const observedAtMs = intradayQuoteObservedAtMs(quote, holdingQuoteNowMs)'))
  assert.ok(entry.includes('if (price != null && Number.isFinite(observedAtMs) && holdingQuoteNowMs - observedAtMs <= quoteMaxAgeMs.signal)'))
  // The swing assessor reads observation time through the same helper.
  const assessor=readFileSync(new URL('./paperSwingAssessment.ts',import.meta.url),'utf8')
  assert.equal(assessor.split('intradayQuoteObservedAtMs(currentOhlc,paperExecutionNow())').length,3)
})

test('E5(b): a first entry is sized at its limit price, so G5 (checked at the limit) never blocks it on every tick',async()=>{
  const { validateOrder } = await import('./validateOrder')
  const { RISK_CONFIG_FIXTURE } = await import('./riskConfig.testSupport')
  const { entrySizingLot } = await import('./paperEntryTasks')
  const budget=100_000,fill=99,limit=101
  const g5=async(shares:number)=>(await validateOrder({symbol:'2233',side:'buy',shares,limitPrice:limit,refClose:limit,avgVolume20d:10_000_000,
    sizingAuthorization:{owner:'sparse_allocator',authorizedValue:budget,portfolioValue:1_000_000}},RISK_CONFIG_FIXTURE)).violations.some(v=>v.gate==='G5')
  const atFill=entrySizingLot(budget,fill,null),atLimit=entrySizingLot(budget,limit,null)
  assert.deepEqual(atFill,{shares:1000,isOddLot:false})
  assert.equal(await g5(atFill.shares),true,'fill-price sizing: 101,000 at the limit exceeds the 100,000 budget')
  assert.deepEqual(atLimit,{shares:990,isOddLot:true})
  assert.equal(await g5(atLimit.shares),false)
  const entry=readFileSync(new URL('./paperEntryTasks.ts',import.meta.url),'utf8')
  assert.ok(entry.includes('let { shares, isOddLot } = continuationLot ?? entrySizingLot(budget, limitPrice, null)'))
})
