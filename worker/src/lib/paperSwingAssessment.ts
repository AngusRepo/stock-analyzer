import type { Bindings } from '../types'
import type { PendingBuy } from './pendingBuyStore'
import type { IntradayOHLC } from './paperIntradayData'
import { assessSwingEntry, SWING_POLICY_VERSION, SWING_LAST_ENTRY_MINUTE_FROM_OPEN, type SwingEntryDecision } from './paperSwingPolicy'
import { loadSwingMinuteBars, loadOr15ResearchSessionBars, loadAtrTickWarmupBars } from './s12RuntimeBars'
import { assessAtrOnce, applyAtrOnce, previousAtrTR } from './paperAtrOnce'
import { readAtrOnce, latchAtrOnce } from './paperAtrOnceState'
import { assessSecondBreakout, authorizeSecondBreakout, recoverSecondBreakout, secondBreakoutEnabled, SECOND_BREAKOUT_POLICY, type SecondBreakoutEvidence } from './paperSecondBreakout'
import { readSecondBreakout, latchSecondBreakout, authorizeLatchedSecondBreakout, secondBreakoutLateAuthorizationOpen } from './paperSecondBreakoutState'
import { openingRangeObservation, readOrRange, latchOrRange, type OrRangeLatch, type OrRangeChange } from './paperOrRangeState'
import { paperExecutionNow, paperAccountId } from './paperExecutionScope'
import { executionBookTimingAges } from './executionBookTiming'
import { getPrevTradingDay } from './paperMarketData'
import { databaseForDataDomain } from './dataDomainRegistry'
import { paperDomainDatabase } from './paperDomainDatabase'
import { dailyPlanOwner, readL4ExecutionPlan as readL4PortfolioPlan } from './paperDailyPlanRuntime'
import { planIdFromWatchPoints } from './l4PortfolioPlan'
import { loadMarketPriceHistoryBySymbols, loadPreviousMarketCloseBySymbols } from './stockIdentityMarketBridge'
import { normalizeTwLimitPrice } from './twMarketRules'
import { resolveTwEquityPriceBand } from './twEquityMarketContract'

export interface SwingAssessmentReceipt { assessment: SwingEntryDecision; barSource: string; barError: string | null }
type L4ExecutionPlan = NonNullable<Awaited<ReturnType<typeof readL4PortfolioPlan>>>

/** Signal evidence is independent of account valuation and executable-book availability. */
export function createSwingEntryAssessor(env: Bindings, today: string, maxChasePct: number,
  continuationUntil?: (pending: PendingBuy, plan: L4ExecutionPlan) => Promise<number | null>) {
  let swingBenchmark: Promise<{bars: Awaited<ReturnType<typeof loadSwingMinuteBars>>; closes: Awaited<ReturnType<typeof loadMarketPriceHistoryBySymbols>>}> | undefined
  return async (pending: PendingBuy, price: number, currentOhlc?: IntradayOHLC | null): Promise<SwingAssessmentReceipt> => {
    let barError: string | null = null
    try {
        const useSecond=secondBreakoutEnabled(today)
        const db=paperDomainDatabase(env), account=paperAccountId()
        const savedSecond=useSecond?await readSecondBreakout(db,account,today,pending.symbol):null
        // R14: a passed signal latched without authorization may still be authorized, once, before its
        // original recovery deadline; it bypasses the bar-minute gate so a missed minute cannot cost it.
        const lateAuthorization=secondBreakoutLateAuthorizationOpen(savedSecond,today,paperExecutionNow())
        if(savedSecond?.status==='passed' && !lateAuthorization) {
          const timing=currentOhlc?.timingReceipt?executionBookTimingAges(currentOhlc.timingReceipt,paperExecutionNow()):null
          const age=currentOhlc?.confirmationMode==='quote_session_static_book'?timing?.quoteAgeMs:timing?.sourceAgeMs
          const observedAtMs=currentOhlc?.timingReceipt?paperExecutionNow()-(age??NaN):Date.parse(currentOhlc?.confirmationMode==='quote_session_static_book'?currentOhlc.confirmationTime??'':currentOhlc?.quoteTime??'')
          const plan=dailyPlanOwner(env)?await readL4PortfolioPlan(env):null
          // L4-FILL-WINDOW-EXTEND: past the recovery window only an L4 continuation after a first fill may proceed;
          // its ledger is read only then, with the plan already read here.
          const continuationUntilMs=continuationUntil && plan?.execution_review && savedSecond.authorization
            && paperExecutionNow()>=savedSecond.authorization.submitUntilMs!
            && paperExecutionNow()<Date.parse(today+'T13:21:00+08:00') ? await continuationUntil(pending,plan) : null
          const assessment=recoverSecondBreakout(savedSecond,{nowMs:paperExecutionNow(),price,observedAtMs,
            planReady:Boolean(plan?.execution_review),candidateAllowed:Boolean(planIdFromWatchPoints(pending.watch_points)),
            continuationUntilMs})
            ?? {action:'defer' as const,reason:'swing_recovery_not_observed_live',policy:SWING_POLICY_VERSION,atrOnce:savedSecond}
          return {assessment,barSource:'saved_signal',barError:null}
        }
        const sinceOpen=paperExecutionNow()-Date.parse(today+'T09:00:00+08:00')
        if(!lateAuthorization && (sinceOpen<20*60000 || sinceOpen>=(SWING_LAST_ENTRY_MINUTE_FROM_OPEN+1)*60000 || sinceOpen%(5*60000)>=60000)) {
          const reason=sinceOpen<20*60000?'swing_entry_window_not_open':sinceOpen>=(SWING_LAST_ENTRY_MINUTE_FROM_OPEN+1)*60000?'swing_entry_window_closed':'swing_waiting_next_bar'
          let assessment:SwingEntryDecision={action:'defer',reason,policy:SWING_POLICY_VERSION,conditions:{window:false}}
          const atr=useSecond?savedSecond:await readAtrOnce(db,account,today,pending.symbol)
          if(atr) assessment=applyAtrOnce(assessment,atr)
          return {assessment,barSource:'unavailable',barError:null}
        }
        swingBenchmark ??= Promise.all([loadSwingMinuteBars(env,'0050',today),
          loadMarketPriceHistoryBySymbols(env,['0050'],{beforeDate:today,rowsPerSymbol:60,requireQuerySuccess:true})])
          .then(([bars,closes])=>({bars,closes}))
        const [minute,benchmark,previousSession]=await Promise.all([loadSwingMinuteBars(env,pending.symbol,today),
          swingBenchmark,getPrevTradingDay(databaseForDataDomain(env,'core'),env.KV,today)])
        // ENTRY-BARS-1203: the first complete 09:00-09:14 range seen at/after 09:15 is latched; later
        // rounds may only widen it (each change is a recorded revision). Decisions use the latch.
        // Streaming bars that started after 09:00:00 missed the opening auction: the range then comes
        // from research bars, or is not latched this round (never from the incomplete stream).
        const observed=paperExecutionNow()>=Date.parse(today+'T09:15:00+08:00')
          ? await openingRangeObservation(minute,today,()=>loadOr15ResearchSessionBars(env,pending.symbol,today))
          : {skip:'before_0915'}
        const computedRange='range' in observed ? {...observed.range,source:observed.source} : null
        let orLatch:OrRangeLatch|null, orChange:OrRangeChange|'not_latched'='unchanged'
        if('range' in observed) {
          ({latch:orLatch,change:orChange}=await latchOrRange(db,account,today,pending.symbol,{orHigh:observed.range.high,
            orLow:observed.range.low,source:observed.source,atMs:paperExecutionNow(),subscribedAt:observed.subscribedAt}))
        } else orLatch=await readOrRange(db,account,today,pending.symbol)
        if(!orLatch) orChange='not_latched'
        // A stream that missed the open with no research fallback and no latch has no trustworthy
        // range: defer before any signal evaluation or ATR/second-breakout latch can consume one.
        if(!orLatch && 'skip' in observed && observed.skip.startsWith('stream_missed_open')) {
          return {assessment:{action:'defer',reason:'swing_opening_range_unverified',policy:SWING_POLICY_VERSION,
            orRangeSkip:observed.skip,orRangeChange:'not_latched',orRangeComputed:null},barSource:minute.source,barError:null}
        }
        const orHigh=orLatch?.orHigh ?? Math.max(...minute.bars.filter(b=>b.startMs>=Date.parse(today+'T09:00:00+08:00')
          && b.startMs<Date.parse(today+'T09:15:00+08:00')).map(b=>b.high))
        const reference=Number(currentOhlc?.referencePrice ?? (await loadPreviousMarketCloseBySymbols(env,[pending.symbol],today)).get(pending.symbol)?.close)
        const maxBuyPrice=normalizeTwLimitPrice(orHigh*(1+maxChasePct),'buy')
        const observedTiming=currentOhlc?.timingReceipt
          ? executionBookTimingAges(currentOhlc.timingReceipt,paperExecutionNow()) : null
        const observedAge=currentOhlc?.confirmationMode === 'quote_session_static_book'
          ? observedTiming?.quoteAgeMs : observedTiming?.sourceAgeMs
        const swingInput={tradeDate:today,nowMs:paperExecutionNow(),label:'start' as const,bars:minute.bars,
          benchmarkBars:benchmark.bars.bars,previousClose:reference,
          benchmarkPreviousClose:Number(benchmark.closes.find(r=>r.date===previousSession)?.close),
          benchmarkPriorCloses:benchmark.closes.map(r=>({date:r.date,close:Number(r.close)})),previousSession,
          quote:{price,observedAtMs:currentOhlc?.timingReceipt
            ? paperExecutionNow() - (observedAge ?? NaN)
            : Date.parse(currentOhlc?.confirmationMode === 'quote_session_static_book'
              ? currentOhlc.confirmationTime ?? '' : currentOhlc?.quoteTime ?? '')},
          limitUp:resolveTwEquityPriceBand(reference).limitUp ?? NaN,maxBuyPrice,
          boughtToday:false,alreadyHeld:false,planReady:dailyPlanOwner(env)&&Boolean((await readL4PortfolioPlan(env))?.execution_review),
          candidateAllowed:Boolean(planIdFromWatchPoints(pending.watch_points)),
          orRange:orLatch?{high:orLatch.orHigh,low:orLatch.orLow}:undefined}
        let assessment=assessSwingEntry(swingInput)
        let atr=useSecond?savedSecond:await readAtrOnce(db,account,today,pending.symbol)
        if(!atr || atr.status==='unknown' || atr.status==='weak_waiting') {
          const evaluate=(prior?:number)=>useSecond?assessSecondBreakout(swingInput,prior):assessAtrOnce(swingInput,prior)
          let candidate=evaluate()
          if(candidate.reason==='swing_atr_warmup_missing') {
            try {
            // Immutable previous-session bars are cached by date, never re-fetched each minute.
            const key=`paper:atr5-prior:v2:${previousSession}:${pending.symbol}`
            let history:Awaited<ReturnType<typeof loadOr15ResearchSessionBars>>
            const cached=await env.KV.get(key).catch(()=>null)
            if(cached) history=JSON.parse(cached)
            else {
              history=await loadOr15ResearchSessionBars(env,pending.symbol,previousSession)
            }
            if(previousAtrTR(history.map(b=>({...b,startMs:b.startMs-60000})),previousSession,1,1)==null)
              history=await loadAtrTickWarmupBars(env,pending.symbol,previousSession)
            if(previousAtrTR(history.map(b=>({...b,startMs:b.startMs-60000})),previousSession,1,1)!=null)
              await env.KV.put(key,JSON.stringify(history),{expirationTtl:86400}).catch(()=>{
                console.warn('[ATR] prior-minute cache unavailable; using verified broker bars')
              })
            const prior=await loadMarketPriceHistoryBySymbols(env,[pending.symbol],{beforeDate:today,rowsPerSymbol:1,requireQuerySuccess:true})
            const rawClose=Number(prior.find(r=>r.date===previousSession)?.close)
            const tr=previousAtrTR(history.map(b=>({...b,startMs:b.startMs-60000})),previousSession,rawClose,reference)
            candidate=evaluate(tr)
            } catch(error) {
              barError='atr_warmup:'+String(error)
              // Save the unknown FIRST signal even when the history provider is unavailable.
            }
          }
          // An unknown first signal may only be repaired at the same timestamp.
          if(atr?.firstSignalMs && candidate.firstSignalMs!==atr.firstSignalMs)
            throw new Error('swing_atr_first_signal_conflict')
          atr=candidate.policy===SECOND_BREAKOUT_POLICY
            ? await latchSecondBreakout(db,account,today,pending.symbol,authorizeSecondBreakout(swingInput,candidate))
            : await latchAtrOnce(db,account,today,pending.symbol,candidate)
        }
        if(lateAuthorization && atr?.policy===SECOND_BREAKOUT_POLICY)
          atr=await authorizeLatchedSecondBreakout(db,account,today,pending.symbol,authorizeSecondBreakout(swingInput,atr),swingInput.nowMs)
        assessment=applyAtrOnce(assessment,atr!)
        if(atr!.policy===SECOND_BREAKOUT_POLICY && atr!.status==='passed') {
          assessment=recoverSecondBreakout(atr as SecondBreakoutEvidence,{nowMs:swingInput.nowMs,price,observedAtMs:swingInput.quote.observedAtMs,planReady:swingInput.planReady,candidateAllowed:swingInput.candidateAllowed})
            ?? {...assessment,action:'defer',reason:'swing_recovery_not_observed_live'}
        }
        // Latch evidence travels with the decision into paper_execution_events.
        assessment={...assessment,orRangeChange:orChange,orRangeComputed:computedRange,
          ...('skip' in observed?{orRangeSkip:observed.skip}:{}),
          ...(orLatch?{orRangeSource:orLatch.source,orRangeLatchedMs:orLatch.latchedMs,
            orRangeRevisions:orLatch.revisions.length,orRangeSubscribedAt:orLatch.subscribedAt}:{})}
        // This sidecar receives placeholders for position state; the allocator/intent gate owns that check.
        if (assessment.conditions) assessment.conditions.position = null
        return {assessment,barSource:minute.source,barError}
    } catch (error) {
      return {assessment:{action:'defer',reason:'or15_market_data_unavailable',policy:SWING_POLICY_VERSION},
        barSource:'unavailable',barError:String(error)}
    }
  }
}
