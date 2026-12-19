import type { Bindings } from '../types'
import type { PendingBuy } from './pendingBuyStore'
import type { IntradayOHLC } from './paperIntradayData'
import { assessSwingEntry, SWING_POLICY_VERSION, SWING_LAST_ENTRY_MINUTE_FROM_OPEN, type SwingEntryDecision } from './paperSwingPolicy'
import { loadSwingMinuteBars, loadOr15ResearchSessionBars, loadAtrTickWarmupBars, type SwingBarDiagnostics } from './s12RuntimeBars'
import { assessAtrOnce, applyAtrOnce, previousAtrTR } from './paperAtrOnce'
import { readAtrOnce, latchAtrOnce } from './paperAtrOnceState'
import { assessSecondBreakout, authorizeSecondBreakout, authorizeSecondWaitingDeadline, recoverSecondBreakout, recoverSecondWaitingDeadline, recoveryDeadline, secondBreakoutEnabled, secondWaitingDeadlineWindow, SECOND_BREAKOUT_POLICY, type SecondBreakoutEvidence } from './paperSecondBreakout'
import { readSecondBreakout, latchSecondBreakout, authorizeLatchedSecondBreakout, latchDeadlineAuthorization, secondBreakoutLateAuthorizationOpen } from './paperSecondBreakoutState'
import { openingRangeObservation, readOrRange, latchOrRange, type OrRangeLatch, type OrRangeChange } from './paperOrRangeState'
import { paperExecutionNow, paperAccountId } from './paperExecutionScope'
import { intradayQuoteObservedAtMs } from './executionBookTiming'
import { getPrevTradingDay } from './paperMarketData'
import { databaseForDataDomain } from './dataDomainRegistry'
import { paperDomainDatabase } from './paperDomainDatabase'
import { dailyPlanOwner, readL4ExecutionPlan as readL4PortfolioPlan } from './paperDailyPlanRuntime'
import { planIdFromWatchPoints } from './l4PortfolioPlan'
import { loadMarketPriceHistoryBySymbols, loadPreviousMarketCloseBySymbols } from './stockIdentityMarketBridge'
import { normalizeTwLimitPrice } from './twMarketRules'
import { resolveTwEquityPriceBand } from './twEquityMarketContract'
import { SWING_ENTRY_CONFIG_DEFAULTS, type SwingEntryConfigResolution } from './tradingConfig'
import { adjustedReturns, BETA_BENCHMARK_SYMBOL, betaOf, PORTFOLIO_PRICE_SQL, type PriceRow } from './paperPortfolioRisk'

export interface SwingAssessmentReceipt { assessment: SwingEntryDecision; barSource: string; barError: string | null
  /** KBAR-DIAG-1208: set only on rounds that read the symbol's minute bars. */
  barDiagnostics?: SwingBarDiagnostics | null
  /** #603 Phase 1-B (#644): deadline fill eligibility and reason for intraday_technical_decision audit. */
  deadlineFill?: { eligible: boolean; reason: string } }
type L4ExecutionPlan = NonNullable<Awaited<ReturnType<typeof readL4PortfolioPlan>>>

/** Signal evidence is independent of account valuation and executable-book availability. */
// PAPER-EXEC-FILL-GAP: execution.entryDeadlineMs = l4EntryDeadlineMs(cfg) (E1), execution.quoteMaxAgeMs =
// executionQuoteMaxAgeMs(cfg).signal (E3); both read once from trading:config by the caller.
export function createSwingEntryAssessor(env: Bindings, today: string, maxChasePct: number,
  execution: {
    entryDeadlineMs: number
    quoteMaxAgeMs: number
    secondWaitingDeadlineFill?: boolean
    swingEntry?: SwingEntryConfigResolution
    /** board#249 Arm ②: trading:risk_config.position.{correlationWindow,minCorrelationOverlap} for betaOf when rsBetaAdjusted=true. */
    betaRiskLimits?: { correlationWindow?: number; minCorrelationOverlap?: number }
  },
  continuationUntil?: (pending: PendingBuy, plan: L4ExecutionPlan) => Promise<number | null>) {
  let swingBenchmark: Promise<{bars: Awaited<ReturnType<typeof loadSwingMinuteBars>>; closes: Awaited<ReturnType<typeof loadMarketPriceHistoryBySymbols>>}> | undefined
  let benchmarkBetaReturns: Promise<Map<string, number>> | undefined
  // board#249 Part C(d) & Arm ①: memoize readL4PortfolioPlan per assessor tick to avoid N concurrent 1.3 MB D1 reads.
  let activePlanPromise: Promise<L4ExecutionPlan | null> | undefined
  const getActivePlan = () => (dailyPlanOwner(env) ? (activePlanPromise ??= readL4PortfolioPlan(env)) : Promise.resolve(null))
  const swingEntryConfig = execution.swingEntry
  const entryValues = swingEntryConfig?.values ?? SWING_ENTRY_CONFIG_DEFAULTS
  async function loadSymbolBeta(symbol: string, previousSession: string): Promise<number | null> {
    const window = execution.betaRiskLimits?.correlationWindow
    const minOverlap = execution.betaRiskLimits?.minCorrelationOverlap
    if (!Number.isSafeInteger(window) || (window as number) <= 0 || !Number.isSafeInteger(minOverlap) || (minOverlap as number) <= 0) {
      return null
    }
    const marketDb = databaseForDataDomain(env, 'market')
    const limit = (window as number) + 1
    benchmarkBetaReturns ??= marketDb.prepare(PORTFOLIO_PRICE_SQL)
      .bind(JSON.stringify([BETA_BENCHMARK_SYMBOL]), previousSession, limit)
      .all<PriceRow>()
      .then((res) => adjustedReturns(res.results ?? []))
      .catch(() => new Map<string, number>())
    const [benchRet, symRes] = await Promise.all([
      benchmarkBetaReturns,
      marketDb.prepare(PORTFOLIO_PRICE_SQL)
        .bind(JSON.stringify([symbol]), previousSession, limit)
        .all<PriceRow>()
        .catch(() => ({ results: [] as PriceRow[] })),
    ])
    if (benchRet.size === 0) return null
    return betaOf(adjustedReturns(symRes.results ?? []), benchRet, window as number, minOverlap as number).beta
  }
  return async (
    pending: PendingBuy,
    price: number,
    currentOhlc?: IntradayOHLC | null,
    options?: { noLatch?: boolean },
  ): Promise<SwingAssessmentReceipt> => {
    const noLatch = options?.noLatch === true
    let barError: string | null = null
    const barDiagnostics: { current: SwingBarDiagnostics | null } = { current: null }
    if (swingEntryConfig && !swingEntryConfig.ok) {
      const configError = `swing_entry_config_invalid:${swingEntryConfig.errors.map(e => `${e.field}(${e.reason})`).join('; ')}`
      return {
        assessment: { action: 'defer', reason: 'swing_entry_config_invalid', policy: SWING_POLICY_VERSION, conditions: { window: false } },
        barSource: 'unavailable',
        barError: configError,
        barDiagnostics: null,
        deadlineFill: { eligible: false, reason: 'swing_entry_config_invalid' },
      }
    }
    try {
        const useSecond=secondBreakoutEnabled(today)
        const db=paperDomainDatabase(env), account=paperAccountId()
        const savedSecond=useSecond?await readSecondBreakout(db,account,today,pending.symbol):null
        const nowMs=paperExecutionNow()
        const deadlineFillEnabled=execution.secondWaitingDeadlineFill===true
        const deadlineWindow=secondWaitingDeadlineWindow(today,execution.entryDeadlineMs)
        const inDeadlineMinute=Boolean(deadlineFillEnabled && deadlineWindow && nowMs>=deadlineWindow.signalMs && nowMs<deadlineWindow.submitUntilMs)
        // R14: a passed signal latched without authorization may still be authorized, once, before its deadline
        // (E1: the entry deadline); within the original 30 minutes it bypasses the bar-minute gate (lateBypass below).
        const lateAuthorization=secondBreakoutLateAuthorizationOpen(savedSecond,today,paperExecutionNow(),execution.entryDeadlineMs)
        if(savedSecond?.status==='passed' && !lateAuthorization) {
          const observedAtMs=intradayQuoteObservedAtMs(currentOhlc,paperExecutionNow())
          const plan=await getActivePlan()
          // L4-FILL-WINDOW-EXTEND: past the recovery window only an L4 continuation after a first fill may proceed;
          // its ledger is read only then, with the plan already read here.
          const continuationUntilMs=continuationUntil && plan?.execution_review && savedSecond.authorization
            && paperExecutionNow()>=savedSecond.authorization.submitUntilMs!
            && paperExecutionNow()<Date.parse(today+'T13:21:00+08:00') ? await continuationUntil(pending,plan) : null
          const assessment=recoverSecondBreakout(savedSecond,{nowMs:paperExecutionNow(),price,observedAtMs,
            planReady:Boolean(plan?.execution_review),candidateAllowed:Boolean(planIdFromWatchPoints(pending.watch_points)),
            continuationUntilMs,quoteMaxAgeMs:execution.quoteMaxAgeMs})
            ?? {action:'defer' as const,reason:'swing_recovery_not_observed_live',policy:SWING_POLICY_VERSION,atrOnce:savedSecond}
          return {assessment,barSource:'saved_signal',barError:null,deadlineFill:{eligible:false,reason:'already_passed'}}
        }
        // #603 Phase 1-B (#644): once a deadline authorization is latched on weak_waiting, subsequent rounds inside
        // its window (and the shared rotation-gate assessor) read the latch directly without re-latching.
        if(execution.secondWaitingDeadlineFill!==false && savedSecond?.status==='weak_waiting' && savedSecond.deadlineAuthorization
          && nowMs>=savedSecond.deadlineAuthorization.signalMs! && nowMs<savedSecond.deadlineAuthorization.submitUntilMs!) {
          const observedAtMs=intradayQuoteObservedAtMs(currentOhlc,nowMs)
          const plan=await getActivePlan()
          const pendingPlanId=planIdFromWatchPoints(pending.watch_points)
          const planWantsSymbol=Boolean(pendingPlanId) && (!plan?.execution_review
            || (pendingPlanId===plan.plan_id && Number(plan.execution_review.weights?.[pending.symbol] ?? 0)>0))
          const recovered=recoverSecondWaitingDeadline(savedSecond,{nowMs,price,observedAtMs,
            planReady:Boolean(plan?.execution_review),candidateAllowed:planWantsSymbol,quoteMaxAgeMs:execution.quoteMaxAgeMs})
          if(recovered) return {assessment:recovered,barSource:'saved_signal',barError:null,
            deadlineFill:{eligible:recovered.action==='pass',reason:recovered.reason}}
        }
        const sinceOpen=paperExecutionNow()-Date.parse(today+'T09:00:00+08:00')
        const firstSignalOffsetMs=entryValues.firstSignalOffsetMinutes*60000
        const orWindowMs=entryValues.orWindowMinutes*60000
        // PAPER-EXEC-FILL-GAP E1: the bar-minute bypass covers the original 30-minute recovery only; a late authorization
        // after that (up to the entry deadline) waits for the bar minute, so each latched symbol re-reads bars once per 5 minutes.
        const lateBypass=lateAuthorization && paperExecutionNow()<recoveryDeadline(today,savedSecond!.triggerMs!,null)
        if(!lateBypass && (sinceOpen<firstSignalOffsetMs || sinceOpen>=(SWING_LAST_ENTRY_MINUTE_FROM_OPEN+1)*60000 || sinceOpen%(5*60000)>=60000)) {
          if(!inDeadlineMinute || savedSecond?.status!=='weak_waiting' || !Number.isFinite(savedSecond.firstSignalMs)) {
            const reason=sinceOpen<firstSignalOffsetMs?'swing_entry_window_not_open':sinceOpen>=(SWING_LAST_ENTRY_MINUTE_FROM_OPEN+1)*60000?'swing_entry_window_closed':'swing_waiting_next_bar'
            let assessment:SwingEntryDecision={action:'defer',reason,policy:SWING_POLICY_VERSION,conditions:{window:false}}
            const atr=useSecond?savedSecond:await readAtrOnce(db,account,today,pending.symbol)
            if(atr) assessment=applyAtrOnce(assessment,atr)
            return {assessment,barSource:'unavailable',barError:null,
              deadlineFill:{eligible:false,reason:deadlineFillEnabled?reason:'deadline_fill_disabled'}}
          }
        }
        swingBenchmark ??= Promise.all([loadSwingMinuteBars(env,'0050',today),
          loadMarketPriceHistoryBySymbols(env,['0050'],{beforeDate:today,rowsPerSymbol:60,requireQuerySuccess:true})])
          .then(([bars,closes])=>({bars,closes}))
        const [minute,benchmark,previousSession]=await Promise.all([loadSwingMinuteBars(env,pending.symbol,today,barDiagnostics),
          swingBenchmark,getPrevTradingDay(databaseForDataDomain(env,'core'),env.KV,today)])
        // ENTRY-BARS-1203: the first complete opening range seen at/after open+orWindowMinutes is latched; later
        // rounds may only widen it (each change is a recorded revision). Decisions use the latch.
        // Streaming bars that started after 09:00:00 missed the opening auction: the range then comes
        // from research bars, or is not latched this round (never from the incomplete stream).
        const openMs=Date.parse(today+'T09:00:00+08:00')
        const observed=paperExecutionNow()>=openMs+orWindowMs
          ? await openingRangeObservation(minute,today,()=>loadOr15ResearchSessionBars(env,pending.symbol,today),entryValues.orWindowMinutes)
          : {skip:'before_0915'}
        const computedRange='range' in observed ? {...observed.range,source:observed.source} : null
        let orLatch:OrRangeLatch|null, orChange:OrRangeChange|'not_latched'='unchanged'
        if('range' in observed) {
          if (noLatch) {
            orLatch = await readOrRange(db,account,today,pending.symbol) ?? {
              orHigh: observed.range.high,
              orLow: observed.range.low,
              source: observed.source,
              latchedMs: paperExecutionNow(),
              subscribedAt: observed.subscribedAt,
              revisions: [],
            }
            orChange = 'not_latched'
          } else {
            ({latch:orLatch,change:orChange}=await latchOrRange(db,account,today,pending.symbol,{orHigh:observed.range.high,
              orLow:observed.range.low,source:observed.source,atMs:paperExecutionNow(),subscribedAt:observed.subscribedAt}))
          }
        } else orLatch=await readOrRange(db,account,today,pending.symbol)
        if(!orLatch) orChange='not_latched'
        // A stream that missed the open with no research fallback and no latch has no trustworthy
        // range: defer before any signal evaluation or ATR/second-breakout latch can consume one.
        if(!orLatch && 'skip' in observed && observed.skip.startsWith('stream_missed_open')) {
          return {assessment:{action:'defer',reason:'swing_opening_range_unverified',policy:SWING_POLICY_VERSION,
            orRangeSkip:observed.skip,orRangeChange:'not_latched',orRangeComputed:null},barSource:minute.source,barError:null,
            barDiagnostics:barDiagnostics.current}
        }
        const orHigh=orLatch?.orHigh ?? Math.max(...minute.bars.filter(b=>b.startMs>=openMs
          && b.startMs<openMs+orWindowMs).map(b=>b.high))
        const reference=Number(currentOhlc?.referencePrice ?? (await loadPreviousMarketCloseBySymbols(env,[pending.symbol],today)).get(pending.symbol)?.close)
        const maxBuyPrice=normalizeTwLimitPrice(orHigh*(1+maxChasePct),'buy')
        const activePlan=await getActivePlan()
        const pendingPlanId=planIdFromWatchPoints(pending.watch_points)
        const symbolBeta = entryValues.rsBetaAdjusted ? await loadSymbolBeta(pending.symbol, previousSession) : undefined
        const swingInput={tradeDate:today,nowMs:paperExecutionNow(),label:'start' as const,bars:minute.bars,
          benchmarkBars:benchmark.bars.bars,previousClose:reference,
          benchmarkPreviousClose:Number(benchmark.closes.find(r=>r.date===previousSession)?.close),
          benchmarkPriorCloses:benchmark.closes.map(r=>({date:r.date,close:Number(r.close)})),previousSession,
          quote:{price,observedAtMs:intradayQuoteObservedAtMs(currentOhlc,paperExecutionNow())},
          limitUp:resolveTwEquityPriceBand(reference).limitUp ?? NaN,maxBuyPrice,
          boughtToday:false,alreadyHeld:false,planReady:Boolean(activePlan?.execution_review),
          candidateAllowed:Boolean(pendingPlanId),
          orRange:orLatch?{high:orLatch.orHigh,low:orLatch.orLow}:undefined,
          provenNoTradeMinutes:minute.provenNoTradeMinutes,
          quoteMaxAgeMs:execution.quoteMaxAgeMs,entryDeadlineMs:execution.entryDeadlineMs,
          entryConfig:entryValues,
          ...(entryValues.rsBetaAdjusted ? { beta: symbolBeta } : {})}
        let assessment=assessSwingEntry(swingInput)
        let atr=useSecond?savedSecond:await readAtrOnce(db,account,today,pending.symbol)
        if(!atr || atr.status==='unknown' || atr.status==='weak_waiting') {
          const evaluate=(prior?:number)=>useSecond?assessSecondBreakout(swingInput,prior):assessAtrOnce(swingInput,prior)
          let candidate=evaluate()
          if(candidate.reason==='swing_atr_warmup_missing') {
            try {
            // Immutable previous-session bars are cached by date, never re-fetched each minute.
            // v3: start-labelled bars (v2 held research end labels).
            const key=`paper:atr5-prior:v3:${previousSession}:${pending.symbol}`
            let history:Awaited<ReturnType<typeof loadOr15ResearchSessionBars>>
            const cached=await env.KV.get(key).catch(()=>null)
            if(cached) history=JSON.parse(cached)
            else {
              history=await loadOr15ResearchSessionBars(env,pending.symbol,previousSession)
            }
            if(previousAtrTR(history,previousSession,1,1)==null)
              history=await loadAtrTickWarmupBars(env,pending.symbol,previousSession)
            if(previousAtrTR(history,previousSession,1,1)!=null)
              await env.KV.put(key,JSON.stringify(history),{expirationTtl:86400}).catch(()=>{
                console.warn('[ATR] prior-minute cache unavailable; using verified broker bars')
              })
            const prior=await loadMarketPriceHistoryBySymbols(env,[pending.symbol],{beforeDate:today,rowsPerSymbol:1,requireQuerySuccess:true})
            const rawClose=Number(prior.find(r=>r.date===previousSession)?.close)
            const tr=previousAtrTR(history,previousSession,rawClose,reference)
            candidate=evaluate(tr)
            } catch(error) {
              barError='atr_warmup:'+String(error)
              // Save the unknown FIRST signal even when the history provider is unavailable.
            }
          }
          // An unknown first signal may only be repaired at the same timestamp.
          if(atr?.firstSignalMs && candidate.firstSignalMs!==atr.firstSignalMs)
            throw new Error('swing_atr_first_signal_conflict')
          if (noLatch) {
            atr = candidate.policy === SECOND_BREAKOUT_POLICY
              ? authorizeSecondBreakout(swingInput, candidate)
              : candidate
          } else {
            atr=candidate.policy===SECOND_BREAKOUT_POLICY
              ? await latchSecondBreakout(db,account,today,pending.symbol,authorizeSecondBreakout(swingInput,candidate))
              : await latchAtrOnce(db,account,today,pending.symbol,candidate)
          }
        }
        if(lateAuthorization && atr?.policy===SECOND_BREAKOUT_POLICY) {
          if(!noLatch) atr=await authorizeLatchedSecondBreakout(db,account,today,pending.symbol,authorizeSecondBreakout(swingInput,atr),swingInput.nowMs,execution.entryDeadlineMs)
          else atr=authorizeSecondBreakout(swingInput,atr)
        }
        assessment=applyAtrOnce(assessment,atr!)
        if(atr!.policy===SECOND_BREAKOUT_POLICY && atr!.status==='passed') {
          assessment=recoverSecondBreakout(atr as SecondBreakoutEvidence,{nowMs:swingInput.nowMs,price,observedAtMs:swingInput.quote.observedAtMs,planReady:swingInput.planReady,candidateAllowed:swingInput.candidateAllowed,quoteMaxAgeMs:execution.quoteMaxAgeMs})
            ?? {...assessment,action:'defer',reason:'swing_recovery_not_observed_live'}
        }
        let deadlineFill: { eligible: boolean; reason: string }
        if (!deadlineFillEnabled) {
          deadlineFill = { eligible: false, reason: 'deadline_fill_disabled' }
        } else if (!inDeadlineMinute) {
          deadlineFill = { eligible: false, reason: deadlineWindow && nowMs < deadlineWindow.signalMs ? 'before_deadline_window' : 'outside_deadline_window' }
        } else if (atr?.policy !== SECOND_BREAKOUT_POLICY) {
          deadlineFill = { eligible: false, reason: 'second_breakout_disabled' }
        } else if (atr.status === 'passed') {
          deadlineFill = { eligible: false, reason: 'already_passed' }
        } else if (atr.status !== 'weak_waiting' || !Number.isFinite(atr.firstSignalMs)) {
          deadlineFill = { eligible: false, reason: 'not_second_waiting' }
        } else {
          const planWantsSymbol = Boolean(pendingPlanId) && (!activePlan?.execution_review
            || (pendingPlanId === activePlan.plan_id && Number(activePlan.execution_review.weights?.[pending.symbol] ?? 0) > 0))
          const deadlineEvidence = atr as SecondBreakoutEvidence
          if (deadlineEvidence.deadlineAuthorization) {
            const recovered = recoverSecondWaitingDeadline(deadlineEvidence, {
              nowMs: swingInput.nowMs, price, observedAtMs: swingInput.quote.observedAtMs,
              planReady: swingInput.planReady, candidateAllowed: planWantsSymbol, quoteMaxAgeMs: execution.quoteMaxAgeMs,
            })
            if (recovered) {
              assessment = recovered
              deadlineFill = { eligible: recovered.action === 'pass', reason: recovered.reason }
            } else {
              deadlineFill = { eligible: false, reason: 'deadline_authorization_invalid' }
            }
          } else {
            const candidateAuth = authorizeSecondWaitingDeadline({ ...swingInput, candidateAllowed: planWantsSymbol }, deadlineEvidence)
            if (candidateAuth.action === 'pass') {
              if (noLatch) {
                deadlineFill = { eligible: true, reason: candidateAuth.reason }
              } else {
                atr = await latchDeadlineAuthorization(db, account, today, pending.symbol, candidateAuth)
                assessment = recoverSecondWaitingDeadline(atr as SecondBreakoutEvidence, {
                  nowMs: swingInput.nowMs, price, observedAtMs: swingInput.quote.observedAtMs,
                  planReady: swingInput.planReady, candidateAllowed: planWantsSymbol, quoteMaxAgeMs: execution.quoteMaxAgeMs,
                }) ?? { ...assessment, action: 'defer', reason: 'swing_deadline_authorization_unavailable' }
                deadlineFill = { eligible: assessment.action === 'pass', reason: assessment.reason }
              }
            } else {
              assessment = candidateAuth
              deadlineFill = { eligible: false, reason: candidateAuth.reason }
            }
          }
        }
        // Latch evidence travels with the decision into paper_execution_events.
        assessment={...assessment,orRangeChange:orChange,orRangeComputed:computedRange,
          ...('skip' in observed?{orRangeSkip:observed.skip}:{}),
          ...(orLatch?{orRangeSource:orLatch.source,orRangeLatchedMs:orLatch.latchedMs,
            orRangeRevisions:orLatch.revisions.length,orRangeSubscribedAt:orLatch.subscribedAt}:{})}
        // This sidecar receives placeholders for position state; the allocator/intent gate owns that check.
        if (assessment.conditions) assessment.conditions.position = null
        return {assessment,barSource:minute.source,barError,barDiagnostics:barDiagnostics.current,deadlineFill}
    } catch (error) {
      return {assessment:{action:'defer',reason:'or15_market_data_unavailable',policy:SWING_POLICY_VERSION},
        barSource:'unavailable',barError:String(error),barDiagnostics:barDiagnostics.current,
        deadlineFill:{eligible:false,reason:'or15_market_data_unavailable'}}
    }
  }
}
