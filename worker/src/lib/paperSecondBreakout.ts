import { assessAtrOnce, type AtrOnceEvidence } from './paperAtrOnce'
import { assessSwingEntry, sessionFiveMinuteBlocks, SWING_POLICY_VERSION, type SwingEntryInput, type SwingEntryDecision } from './paperSwingPolicy'
import { SWING_ENTRY_CONFIG_DEFAULTS } from './tradingConfig'

export const SECOND_BREAKOUT_POLICY = 'atr5-sma-second-breakout-s-v2' as const
export const SECOND_WAITING_DEADLINE_POLICY = 'second-waiting-deadline-fill-v1' as const
export const SECOND_BREAKOUT_EFFECTIVE_DATE = '2026-10-15'
const MIN = 60_000
export const secondMomentumPasses = (delta:number, atr5:number, atrMultiplier:number = SWING_ENTRY_CONFIG_DEFAULTS.atrMultiplier) => delta > atrMultiplier*atr5 + 1e-10
export type SecondBreakoutSignal = {
  signalMs: number; close: number; delta: number; atr5: number; threshold: number;
  priorHigh: number | null; newHigh: boolean; rWouldTrigger: boolean; sWouldTrigger: boolean;
  legacyWouldBuy: boolean;
}
export type SecondBreakoutEvidence = Omit<AtrOnceEvidence, 'policy'|'status'> & {
  policy: typeof SECOND_BREAKOUT_POLICY; effectiveDate: typeof SECOND_BREAKOUT_EFFECTIVE_DATE;
  status: 'waiting'|'unknown'|'weak_waiting'|'passed'; evaluatedMs: number;
  firstDelta?: number; firstThreshold?: number; priorHigh?: number; triggerMs?: number;
  triggerKind?: 'first'|'second'; signals: SecondBreakoutSignal[];
  authorization?: SwingEntryDecision;
  deadlineAuthorization?: SwingEntryDecision;
}
export function secondBreakoutEnabled(date: string) { return date >= SECOND_BREAKOUT_EFFECTIVE_DATE }
/**
 * A passed signal's submission deadline. PAPER-EXEC-FILL-GAP E1: it stays authorized until the L4 entry deadline
 * (trading:config.position.l4EntryContinuationDeadline via l4EntryDeadlineMs), never shorter than the 30-minute
 * recovery and never past the final submission cutoff (last 13:20 signal's first minute). Price checks are unchanged.
 */
export function recoveryDeadline(date: string, signalMs: number, entryDeadlineMs: number | null) {
  const cutoff=Date.parse(date+'T13:21:00+08:00'), recovery=Math.min(signalMs + 30*MIN, cutoff)
  return entryDeadlineMs!=null && Number.isFinite(entryDeadlineMs) ? Math.max(recovery,Math.min(entryDeadlineMs,cutoff)) : recovery
}
/**
 * Whether a latched deadline is one recoveryDeadline can produce for this signal under any entry deadline: from the
 * 30-minute recovery to the final cutoff. A latched authorization keeps its deadline when the KV deadline changes later.
 */
export function recoveryDeadlineInBounds(date: string, signalMs: number, submitUntilMs: number) {
  return Number.isFinite(submitUntilMs) && submitUntilMs>=recoveryDeadline(date,signalMs,null)
    && submitUntilMs<=Date.parse(date+'T13:21:00+08:00')
}

/** Replay only completed bars. All structural qualification stays in the original OR15 evaluator. */
export function assessSecondBreakout(input: SwingEntryInput, priorLastTR?: number): SecondBreakoutEvidence {
  const atrMultiplier = input.entryConfig?.atrMultiplier ?? SWING_ENTRY_CONFIG_DEFAULTS.atrMultiplier
  const first = assessAtrOnce(input, priorLastTR)
  const open = Date.parse(input.tradeDate+'T09:00:00+08:00')
  const end = Math.min(open+260*MIN, open+Math.floor((input.nowMs-open)/(5*MIN))*5*MIN)
  const result: SecondBreakoutEvidence = {...first, policy:SECOND_BREAKOUT_POLICY,
    effectiveDate:SECOND_BREAKOUT_EFFECTIVE_DATE, status:first.status==='veto'?'weak_waiting':first.status,
    evaluatedMs:end, firstDelta:first.delta, firstThreshold:first.threshold, signals:[]}
  if (!first.firstSignalMs || first.status==='unknown') return result
  const initial: SecondBreakoutSignal = {signalMs:first.firstSignalMs,close:first.close!,delta:first.delta!,
    atr5:first.atr5!,threshold:first.threshold!,priorHigh:null,newHigh:false,
    rWouldTrigger:first.status==='passed',sWouldTrigger:first.status==='passed',legacyWouldBuy:first.status==='passed'}
  result.signals.push(initial)
  if (first.status==='passed') return {...result,triggerMs:first.firstSignalMs,triggerKind:'first'}
  result.reason='swing_second_breakout_waiting'
  const byTime = new Map(input.bars.map(b=>[b.startMs-(input.label==='end'?MIN:0),{...b,startMs:b.startMs-(input.label==='end'?MIN:0)}]))
  for (let ms=first.firstSignalMs+5*MIN;ms<=end;ms+=5*MIN) {
    const structural=assessSwingEntry({...input,nowMs:ms,quote:{price:input.previousClose,observedAtMs:ms}})
    const conditions=structural.conditions??{}
    // ma60 is evidence only (R2b), never a structural qualification.
    if (['bars','or_touch','vwap','relative_strength','opening_limit'].some(k=>typeof conditions[k]!=='boolean'))
      return {...result,status:'unknown',reason:'swing_atr_first_signal_evidence_missing'}
    if (['plan','position','or_touch','vwap','relative_strength','opening_limit'].some(k=>conditions[k]!==true)) continue
    const {missing, blocks}=sessionFiveMinuteBlocks(byTime, input.provenNoTradeMinutes ?? [], open, ms)
    if (missing.length>0) return {...result,status:'unknown',reason:'swing_atr_first_signal_evidence_missing'}
    const priorStart=first.firstSignalMs-5*MIN, priorEnd=ms-5*MIN
    const priorBars=blocks.flatMap(b=>b.bars).filter(b=>b.startMs>=priorStart && b.startMs<priorEnd)
    if (!priorBars.length) return {...result,status:'unknown',reason:'swing_atr_first_signal_evidence_missing'}
    const priorHigh=Math.max(...priorBars.map(b=>b.high))
    const closes:number[]=[],trs:number[]=[]
    let previous=input.previousClose
    if (priorLastTR!=null && Number.isFinite(priorLastTR) && priorLastTR>=0) trs.push(priorLastTR)
    for(const block of blocks) {
      trs.push(Math.max(block.high-block.low,Math.abs(block.high-previous),Math.abs(block.low-previous)))
      closes.push(block.close);previous=block.close
    }
    if (closes.length<4 || trs.length<5) return {...result,status:'unknown',reason:'swing_atr_warmup_missing'}
    const close=closes.at(-1)!,delta=close-closes.at(-4)!,atr5=trs.slice(-5).reduce((a,b)=>a+b,0)/5,threshold=atrMultiplier*atr5
    const rWouldTrigger=secondMomentumPasses(delta,atr5,atrMultiplier),newHigh=close>priorHigh,sWouldTrigger=rWouldTrigger&&newHigh
    const signal={signalMs:ms,close,delta,atr5,threshold,priorHigh,newHigh,rWouldTrigger,sWouldTrigger,legacyWouldBuy:false}
    result.signals.push(signal)
    Object.assign(result,{close,delta,atr5,threshold,priorHigh})
    if (sWouldTrigger) return {...result,status:'passed',reason:'swing_second_breakout_passed',triggerMs:ms,triggerKind:'second'}
  }
  // Next close must beat every intervening bar, including non-qualified bars and the latest completed bar.
  const highs=[...byTime].filter(([t])=>t>=first.firstSignalMs!-5*MIN && t<end).map(([,b])=>b.high)
  if(highs.length) result.priorHigh=Math.max(...highs)
  return result
}

/**
 * A completed signal first observed live before its original recovery deadline gets a durable,
 * bounded authorization (R14: a late first observation, e.g. a missed bar minute or a plan that
 * arrived after the trigger bar, still authorizes within the same deadline). The structure is
 * re-checked at the trigger time; the deadline is never extended and nothing is authorized after it.
 */
export function authorizeSecondBreakout(input:SwingEntryInput,evidence:SecondBreakoutEvidence):SecondBreakoutEvidence {
  if(evidence.status!=='passed' || !evidence.triggerMs || evidence.authorization || input.nowMs<evidence.triggerMs
    || input.nowMs>=recoveryDeadline(input.tradeDate,evidence.triggerMs,input.entryDeadlineMs))
    return evidence
  const signal=assessSwingEntry({...input,nowMs:evidence.triggerMs,quote:{price:input.previousClose,observedAtMs:evidence.triggerMs}})
  if(['plan','position','bars','or_touch','vwap','relative_strength','opening_limit'].some(k=>signal.conditions?.[k]!==true)) return evidence
  const authorization:SwingEntryDecision={...signal,action:'pass',reason:'swing_saved_signal',
    signalKey:`${input.tradeDate}:${evidence.triggerMs}`,submitUntilMs:recoveryDeadline(input.tradeDate,evidence.triggerMs,input.entryDeadlineMs),
    recoveryPolicy:SECOND_BREAKOUT_POLICY,
    conditions:{...signal.conditions,quote:null,buy_limit:null,chase:null},quotePrice:undefined,quoteObservedAtMs:undefined}
  delete authorization.quotePrice
  delete authorization.quoteObservedAtMs
  return {...evidence,authorization}
}

/** No new ATR/structural signal during recovery. Refresh price/plan checks; all allocator/order guards still run. */
// L4-FILL-WINDOW-EXTEND: continuationUntilMs (an L4 entry continuation after its first fill) extends only the
// window; the saved authorization, its submitUntilMs and every price check are unchanged.
export function recoverSecondBreakout(evidence:SecondBreakoutEvidence,input:{nowMs:number;price:number;observedAtMs:number;planReady:boolean;candidateAllowed:boolean;continuationUntilMs?:number|null;quoteMaxAgeMs:number}):SwingEntryDecision|null {
  const saved=evidence.authorization
  if(!saved || evidence.status!=='passed') return null
  const conditions={...saved.conditions,plan:input.planReady&&input.candidateAllowed,position:null,
    window:input.nowMs>=saved.signalMs! && input.nowMs<Math.max(saved.submitUntilMs!,input.continuationUntilMs ?? 0),
    quote:Number.isFinite(input.price)&&input.price>0&&Number.isFinite(input.observedAtMs)&&input.observedAtMs>=saved.signalMs!
      &&input.observedAtMs<=input.nowMs&&input.nowMs-input.observedAtMs<=input.quoteMaxAgeMs,
    buy_limit:input.price<saved.limitUp!,chase:input.price<=saved.maxBuyPrice!,atr_once:true}
  const reason=!conditions.plan?'swing_plan_not_authorized':!conditions.window?'swing_recovery_expired':
    !conditions.quote?'swing_fresh_execution_quote_missing':!conditions.buy_limit?'swing_buy_at_limit':!conditions.chase?'swing_chase_limit':'swing_saved_signal_recovery'
  return {...saved,atrOnce:evidence,conditions,quotePrice:input.price,quoteObservedAtMs:input.observedAtMs,assessedAtMs:input.nowMs,
    action:reason==='swing_saved_signal_recovery'?'pass':'defer',reason}
}

/** #603 Phase 1-B (#644): one-minute deadline window [entryDeadlineMs, min(entryDeadlineMs+60s, 13:21)). */
export function secondWaitingDeadlineWindow(date: string, entryDeadlineMs: number | null): { signalMs: number; submitUntilMs: number } | null {
  const open = Date.parse(date + 'T09:00:00+08:00')
  const cutoff = Date.parse(date + 'T13:21:00+08:00')
  if (entryDeadlineMs == null || !Number.isFinite(entryDeadlineMs) || !Number.isFinite(open) || !Number.isFinite(cutoff)) return null
  if (entryDeadlineMs <= open || entryDeadlineMs >= cutoff) return null
  const submitUntilMs = Math.min(entryDeadlineMs + MIN, cutoff)
  return submitUntilMs > entryDeadlineMs ? { signalMs: entryDeadlineMs, submitUntilMs } : null
}

/**
 * #603 Phase 1-B (#644): authorize a one-shot deadline limit fill ONLY for `weak_waiting` candidates
 * that already passed OR15+VWAP+RS (`Number.isFinite(firstSignalMs)`). `no_first_signal` (`waiting`) is never eligible.
 */
export function authorizeSecondWaitingDeadline(input: SwingEntryInput, evidence: SecondBreakoutEvidence): SwingEntryDecision {
  const defer = (reason: string, conditions: Record<string, boolean | null> = {}, detail: Partial<SwingEntryDecision> = {}): SwingEntryDecision => ({
    action: 'defer', reason, policy: SWING_POLICY_VERSION, atrOnce: evidence, conditions, assessedAtMs: input.nowMs, ...detail,
  })
  if (evidence.policy !== SECOND_BREAKOUT_POLICY || evidence.status !== 'weak_waiting' || !Number.isFinite(evidence.firstSignalMs)) {
    return defer(evidence.status === 'waiting' ? 'deadline_not_second_waiting' : 'deadline_ineligible_status', { second_waiting_deadline: false })
  }
  const win = secondWaitingDeadlineWindow(input.tradeDate, input.entryDeadlineMs)
  if (!win || !Number.isFinite(input.nowMs) || input.nowMs < win.signalMs || input.nowMs >= win.submitUntilMs) {
    return defer(win && Number.isFinite(input.nowMs) && input.nowMs < win.signalMs ? 'deadline_window_not_open' : 'deadline_window_closed',
      { window: false, second_waiting_deadline: false })
  }
  if (!input.planReady || !input.candidateAllowed) return defer('swing_plan_not_authorized', { plan: false, window: true })
  if (input.boughtToday || input.alreadyHeld) return defer('swing_existing_position_or_daily_fill', { plan: true, position: false, window: true })

  const open = Date.parse(input.tradeDate + 'T09:00:00+08:00')
  const orWindowMinutes = input.entryConfig?.orWindowMinutes ?? SWING_ENTRY_CONFIG_DEFAULTS.orWindowMinutes
  const orBars = input.bars.map(b => ({ ...b, startMs: b.startMs - (input.label === 'end' ? MIN : 0) }))
    .filter(b => b.startMs >= open && b.startMs < open + orWindowMinutes * MIN)
  const orHigh = input.orRange?.high ?? (orBars.length > 0 ? Math.max(...orBars.map(b => b.high)) : NaN)
  const orLow = input.orRange?.low ?? (orBars.length > 0 ? Math.min(...orBars.map(b => b.low)) : NaN)
  if (![orHigh, orLow, input.maxBuyPrice, input.limitUp].every(v => Number.isFinite(v) && v > 0)) {
    return defer('swing_price_contract_missing', { plan: true, position: true, window: true })
  }
  const detail: Partial<SwingEntryDecision> = {
    signalMs: win.signalMs, orHigh, orLow, maxBuyPrice: input.maxBuyPrice, limitUp: input.limitUp,
    quotePrice: input.quote.price, quoteObservedAtMs: input.quote.observedAtMs,
  }
  if (orHigh >= input.limitUp) return defer('swing_opening_range_at_limit', { plan: true, position: true, window: true, opening_limit: false }, detail)

  const quoteOk = Number.isFinite(input.quote.price) && input.quote.price > 0
    && Number.isFinite(input.quote.observedAtMs)
    && input.quote.observedAtMs <= input.nowMs
    && input.nowMs - input.quote.observedAtMs <= input.quoteMaxAgeMs
  const buyLimitOk = Number.isFinite(input.quote.price) && input.quote.price > 0 ? input.quote.price < input.limitUp : null
  const chaseOk = Number.isFinite(input.quote.price) && input.quote.price > 0 ? input.quote.price <= input.maxBuyPrice : null
  const conditions: Record<string, boolean | null> = {
    plan: true, position: true, window: true, opening_limit: true,
    quote: quoteOk, buy_limit: buyLimitOk, chase: chaseOk, atr_once: false, second_waiting_deadline: true,
  }
  if (!quoteOk) return defer('swing_fresh_execution_quote_missing', conditions, detail)
  if (!buyLimitOk) return defer('swing_buy_at_limit', conditions, detail)
  if (!chaseOk) return defer('swing_chase_limit', conditions, detail)
  return {
    action: 'pass',
    reason: 'swing_second_waiting_deadline_fill',
    policy: SWING_POLICY_VERSION,
    recoveryPolicy: SECOND_WAITING_DEADLINE_POLICY,
    signalKey: `${input.tradeDate}:deadline`,
    signalMs: win.signalMs,
    submitUntilMs: win.submitUntilMs,
    orHigh,
    orLow,
    maxBuyPrice: input.maxBuyPrice,
    limitUp: input.limitUp,
    quotePrice: input.quote.price,
    quoteObservedAtMs: input.quote.observedAtMs,
    assessedAtMs: input.nowMs,
    atrOnce: evidence,
    conditions,
  }
}

/** Re-check plan, time window, quote freshness, limit-up and maxBuyPrice on a latched deadline authorization. */
export function recoverSecondWaitingDeadline(
  evidence: SecondBreakoutEvidence,
  input: { nowMs: number; price: number; observedAtMs: number; planReady: boolean; candidateAllowed: boolean; quoteMaxAgeMs: number },
): SwingEntryDecision | null {
  const saved = evidence.deadlineAuthorization
  if (!saved || evidence.policy !== SECOND_BREAKOUT_POLICY || evidence.status !== 'weak_waiting'
    || !Number.isFinite(evidence.firstSignalMs) || saved.recoveryPolicy !== SECOND_WAITING_DEADLINE_POLICY) return null
  const conditions: Record<string, boolean | null> = {
    ...saved.conditions,
    plan: input.planReady && input.candidateAllowed,
    position: null,
    window: Number.isFinite(input.nowMs) && input.nowMs >= saved.signalMs! && input.nowMs < saved.submitUntilMs!,
    quote: Number.isFinite(input.price) && input.price > 0 && Number.isFinite(input.observedAtMs)
      && input.observedAtMs <= input.nowMs && input.nowMs - input.observedAtMs <= input.quoteMaxAgeMs,
    buy_limit: Number.isFinite(input.price) && input.price > 0 ? input.price < saved.limitUp! : null,
    chase: Number.isFinite(input.price) && input.price > 0 ? input.price <= saved.maxBuyPrice! : null,
    atr_once: false,
    second_waiting_deadline: true,
  }
  const reason = !conditions.plan ? 'swing_plan_not_authorized'
    : !conditions.window ? 'swing_recovery_expired'
    : !conditions.quote ? 'swing_fresh_execution_quote_missing'
    : !conditions.buy_limit ? 'swing_buy_at_limit'
    : !conditions.chase ? 'swing_chase_limit'
    : 'swing_second_waiting_deadline_fill'
  return {
    ...saved,
    atrOnce: evidence,
    conditions,
    quotePrice: input.price,
    quoteObservedAtMs: input.observedAtMs,
    assessedAtMs: input.nowMs,
    action: reason === 'swing_second_waiting_deadline_fill' ? 'pass' : 'defer',
    reason,
  }
}
