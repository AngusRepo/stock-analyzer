/** Pure candidate policy. Activation requires the versioned account/runtime adapter. */
import type { Or15Bar } from './or15VwapEntry'
import { openingRangeFromBars } from './paperOrRangeState'
import { R33_ROSTER_ISOTONIC } from './paperStrategyMode'
import { stepDownTwPriceTicks } from './twMarketRules'
import { SWING_ENTRY_CONFIG_DEFAULTS, type ResolvedSwingEntryConfig } from './tradingConfig'
export const SWING_POLICY_VERSION = 'or15-5m-orl8-20-v1' as const
export const SWING_LAST_ENTRY_MINUTE_FROM_OPEN = 260 // 13:20; final signal starts 13:15.
const MIN = 60_000
const time = (date: string, clock: string) => Date.parse(`${date}T${clock}:00+08:00`)
const positive = (x: number) => Number.isFinite(x) && x > 0
export type SwingMinute = Or15Bar & { amount?: number }
export type SwingEntryInput = {
  tradeDate: string; nowMs: number; label: 'start' | 'end'; bars: SwingMinute[]; benchmarkBars: SwingMinute[];
  previousClose: number; benchmarkPreviousClose: number;
  benchmarkPriorCloses: { date: string; close: number }[]; previousSession: string;
  quote: { price: number; observedAtMs: number }; limitUp: number; maxBuyPrice: number;
  boughtToday: boolean; alreadyHeld: boolean; planReady: boolean; candidateAllowed: boolean;
  /** Latched opening range (paper_or_range_v1); used instead of the range recomputed from bars. */
  orRange?: { high: number; low: number };
  /** Proven trade-free leading minute start-labels (ms) from loadSwingMinuteBars; empty = strict all-minutes. */
  provenNoTradeMinutes?: number[];
  /** PAPER-EXEC-FILL-GAP E3: executionQuoteMaxAgeMs(cfg).signal. E1: l4EntryDeadlineMs(cfg), the authorization deadline. */
  quoteMaxAgeMs: number; entryDeadlineMs: number | null;
  /** board#249 Part B: KV-driven swing entry structural parameters; defaults to SWING_ENTRY_CONFIG_DEFAULTS. */
  entryConfig?: Partial<Pick<ResolvedSwingEntryConfig, 'orWindowMinutes' | 'rsThreshold' | 'atrMultiplier' | 'firstSignalStart' | 'firstSignalOffsetMinutes' | 'orTouchToleranceTicks' | 'rsBetaAdjusted' | 'backfillCutoff'>>;
  /** board#249 Arm ②: OLS β from paperPortfolioRisk.ts:betaOf; used only when entryConfig.rsBetaAdjusted === true. */
  beta?: number | null;
}

export type SessionFiveMinuteBlock = {
  startMs: number
  high: number
  low: number
  close: number
  volume: number
  bars: SwingMinute[]
}

/**
 * Group start-labelled bars over [open, endMs) into 5-minute blocks.
 * Minutes absent from `bars` are allowed only when listed in `provenNoTradeMinutes`; all other absent
 * minutes are returned in `missing`. A 5-minute block whose minutes are all proven trade-free emits no block.
 */
export function sessionFiveMinuteBlocks(
  bars: Map<number, SwingMinute> | SwingMinute[],
  provenNoTradeMinutes: Iterable<number>,
  open: number,
  endMs: number,
): { missing: number[]; blocks: SessionFiveMinuteBlock[] } {
  const byStart = bars instanceof Map ? bars : new Map(bars.map(b => [b.startMs, b]))
  const proven = new Set(provenNoTradeMinutes)
  const missing: number[] = []
  const blocks: SessionFiveMinuteBlock[] = []
  for (let blockStart = open; blockStart < endMs; blockStart += 5 * MIN) {
    const present: SwingMinute[] = []
    for (let i = 0; i < 5; i += 1) {
      const t = blockStart + i * MIN
      if (t >= endMs) break
      const bar = byStart.get(t)
      if (bar) present.push(bar)
      else if (!proven.has(t)) missing.push(t)
    }
    if (present.length > 0) {
      blocks.push({
        startMs: blockStart,
        high: Math.max(...present.map(b => b.high)),
        low: Math.min(...present.map(b => b.low)),
        close: present[present.length - 1].close,
        volume: present.reduce((sum, b) => sum + b.volume, 0),
        bars: present,
      })
    }
  }
  return { missing, blocks }
}
export type SwingEntryDecision = {
  atrOnce?: import('./paperAtrOnce').AtrOnceEvidence | import('./paperSecondBreakout').SecondBreakoutEvidence;
  recoveryPolicy?: typeof import('./paperSecondBreakout').SECOND_BREAKOUT_POLICY | typeof import('./paperSecondBreakout').SECOND_WAITING_DEADLINE_POLICY;
  action: 'pass' | 'defer'; reason: string; policy: typeof SWING_POLICY_VERSION;
  signalMs?: number; signalKey?: string; submitUntilMs?: number; orHigh?: number; orLow?: number;
  conditions?: Record<string, boolean | null>; signalHigh?: number; signalClose?: number; maxBuyPrice?: number; quotePrice?: number;

  stockReturn?: number; benchmarkReturn?: number; previousClose?: number; benchmarkClose?: number;
  benchmarkPreviousClose?: number; quoteObservedAtMs?: number; assessedAtMs?: number; limitUp?: number;
  vwap?: number; vwapBasis?: 'amount_volume' | 'five_minute_typical'; relativeReturn?: number; ma60?: number;
  /** OR-range latch evidence, set by the runtime adapter (paperSwingAssessment). */
  orRangeSource?: string; orRangeLatchedMs?: number; orRangeRevisions?: number; orRangeChange?: string;
  orRangeSubscribedAt?: string | null; orRangeComputed?: { high: number; low: number; source?: string } | null; orRangeSkip?: string;
}
function normalize(rows: SwingMinute[], label: 'start' | 'end', open: number, end: number) {
  const result = new Map<number, SwingMinute>()
  for (const raw of rows) {
    const startMs = raw.startMs - (label === 'end' ? MIN : 0)
    if (startMs < open || startMs >= end) continue
    if (startMs % MIN !== 0 || ![raw.open,raw.high,raw.low,raw.close].every(positive)
      || !Number.isFinite(raw.volume) || raw.volume < 0 || raw.low > Math.min(raw.open,raw.close)
      || raw.high < Math.max(raw.open,raw.close) || (raw.amount != null && (!Number.isFinite(raw.amount) || raw.amount < 0)))
      throw new Error('invalid_minute')
    const bar = { ...raw, startMs }
    const prior = result.get(startMs)
    if (prior && JSON.stringify(prior) !== JSON.stringify(bar)) throw new Error('conflicting_minute')
    result.set(startMs,bar)
  }
  return result
}
export function assessSwingEntry(input: SwingEntryInput): SwingEntryDecision {
  const conditions: Record<string, boolean | null> = { plan: input.planReady && input.candidateAllowed, position: !input.boughtToday && !input.alreadyHeld, window: null, ma60: null, bars: null, or_touch: null, vwap: null, relative_strength: null, opening_limit: null, quote: null, buy_limit: null, chase: null }
  let marketEvidence: Partial<SwingEntryDecision> = {}
  const wait = (reason: string, detail: Partial<SwingEntryDecision> = {}): SwingEntryDecision =>
    ({ action:'defer', reason, policy:SWING_POLICY_VERSION, conditions, ...marketEvidence, ...detail })
  const open = time(input.tradeDate,'09:00')
  if (!Number.isFinite(input.nowMs) || !Number.isFinite(open)) return wait('swing_invalid_time')
  if (!input.planReady || !input.candidateAllowed) return wait('swing_plan_not_authorized')
  if (input.boughtToday || input.alreadyHeld) return wait('swing_existing_position_or_daily_fill')
  const orWindowMinutes = input.entryConfig?.orWindowMinutes ?? SWING_ENTRY_CONFIG_DEFAULTS.orWindowMinutes
  const rsThreshold = input.entryConfig?.rsThreshold ?? SWING_ENTRY_CONFIG_DEFAULTS.rsThreshold
  const firstSignalOffsetMinutes = input.entryConfig?.firstSignalOffsetMinutes ?? SWING_ENTRY_CONFIG_DEFAULTS.firstSignalOffsetMinutes
  const orTouchToleranceTicks = input.entryConfig?.orTouchToleranceTicks ?? SWING_ENTRY_CONFIG_DEFAULTS.orTouchToleranceTicks
  const rsBetaAdjusted = input.entryConfig?.rsBetaAdjusted === true
  const n = Math.floor((input.nowMs-open)/(5*MIN))
  const signalMs = open+n*5*MIN
  const signalStart = signalMs-5*MIN
  const firstSignalStartMs = open + firstSignalOffsetMinutes * MIN
  conditions.window = signalMs >= firstSignalStartMs && signalStart <= open+(SWING_LAST_ENTRY_MINUTE_FROM_OPEN-5)*MIN && input.nowMs-signalMs < MIN
  if (signalMs < firstSignalStartMs) return wait('swing_entry_window_not_open')
  if (signalStart > open+(SWING_LAST_ENTRY_MINUTE_FROM_OPEN-5)*MIN) return wait('swing_entry_window_closed')
  // One minute for live scheduling/quote arrival, never catch up a stale prior bar.
  if (input.nowMs-signalMs >= MIN) return wait('swing_waiting_next_bar',{signalMs})
  // R2b (Wei 10/24): the 0050 MA60 trend is evidence only. It is recorded on every assessment and
  // never defers an entry; market-level entry restrictions belong to canonical market risk.
  const sorted=input.benchmarkPriorCloses.filter(r=>typeof r?.date==='string').sort((a,b)=>a.date.localeCompare(b.date))
  // Relative strength still needs yesterday's 0050 close: the latest daily row, dated exactly
  // previousSession, once. A wrong previousSession would compare against another day's base.
  const latest=sorted.at(-1)
  const referenceOk=positive(input.benchmarkPreviousClose) && latest?.date===input.previousSession
    && latest.date<input.tradeDate && sorted.filter(r=>r.date===input.previousSession).length===1
    && Math.abs(latest.close-input.benchmarkPreviousClose)<=1e-8
  const closes=sorted.slice(-60)
  const ma60Complete=referenceOk && closes.length===60 && new Set(closes.map(r=>r.date)).size===60
    && closes.every(r=>positive(r.close))
  const ma60=ma60Complete ? closes.reduce((s,r)=>s+r.close,0)/60 : undefined
  conditions.ma60 = ma60==null ? null : input.benchmarkPreviousClose>ma60
  marketEvidence={ma60,benchmarkPreviousClose:input.benchmarkPreviousClose}
  if (!positive(input.benchmarkPreviousClose)) return wait('swing_benchmark_previous_close_missing')
  if (!referenceOk) return wait('swing_benchmark_reference_inconsistent')
  if (!positive(input.previousClose) || !positive(input.maxBuyPrice) || !positive(input.limitUp)) return wait('swing_price_contract_missing')
  let bars:Map<number,SwingMinute>, benchmark:Map<number,SwingMinute>
  try { bars=normalize(input.bars,input.label,open,signalMs); benchmark=normalize(input.benchmarkBars,input.label,open,signalMs) }
  catch(error) { return wait(`swing_${(error as Error).message}`) }
  const proven = input.provenNoTradeMinutes ?? []
  const { missing, blocks } = sessionFiveMinuteBlocks(bars, proven, open, signalMs)
  const lastBlock = blocks.at(-1)
  const signalBlockComplete = lastBlock != null && lastBlock.startMs === signalStart && lastBlock.bars.length === 5
  conditions.bars = missing.length === 0 && signalBlockComplete
  if (!conditions.bars) return wait('swing_minutes_missing', { signalMs })
  const completed = blocks.flatMap(b => b.bars)
  const benchmarkClose=benchmark.get(signalMs-MIN)?.close
  if (!positive(benchmarkClose ?? 0)) return wait('swing_benchmark_timestamp_missing',{signalMs})
  // A latched range (only ever widened) replaces the per-round recomputation, so a lagging or
  // switched bar source cannot move the breakout level or the chase limit within a session.
  const orRange = input.orRange ?? openingRangeFromBars(completed, input.tradeDate, proven, orWindowMinutes)
  if (!orRange) {
    conditions.bars = false
    return wait('swing_minutes_missing', { signalMs })
  }
  const orHigh = orRange.high, orLow = orRange.low
  const last = lastBlock!.bars, close = lastBlock!.close
  const volume=completed.reduce((sum,b)=>sum+b.volume,0)
  if (volume<=0) return wait('swing_volume_missing',{orHigh,orLow,signalMs})
  const exact=completed.every(b=>b.amount!=null)
  let turnover=0
  if (exact) turnover=completed.reduce((s,b)=>s+b.amount!,0)
  else for (const block of blocks) {
    turnover += (block.high + block.low + block.close) / 3 * block.volume
  }
  const vwap=turnover/volume
  if (!positive(vwap) || vwap<Math.min(...completed.map(b=>b.low))-1e-8 || vwap>Math.max(...completed.map(b=>b.high))+1e-8)
    return wait('swing_turnover_volume_units_invalid',{signalMs})
  const stockReturn = close / input.previousClose - 1
  const benchmarkReturn = benchmarkClose! / input.benchmarkPreviousClose - 1
  const betaMissing = rsBetaAdjusted && (typeof input.beta !== 'number' || !Number.isFinite(input.beta))
  const relativeReturn = rsBetaAdjusted
    ? (betaMissing ? NaN : stockReturn - (input.beta as number) * benchmarkReturn)
    : close / input.previousClose - benchmarkClose! / input.benchmarkPreviousClose
  const signalHigh=Math.max(...last.map(b=>b.high))
  const orTouchThreshold = orTouchToleranceTicks > 0 ? stepDownTwPriceTicks(orHigh, orTouchToleranceTicks) : orHigh
  const orTouchMet = orTouchToleranceTicks > 0 ? signalHigh >= orTouchThreshold - 1e-12 : signalHigh >= orHigh
  const rsMet = !betaMissing && relativeReturn >= rsThreshold - 1e-12
  Object.assign(conditions, { or_touch: orTouchMet, vwap: close>=vwap, relative_strength: rsMet, opening_limit: orHigh<input.limitUp,
    quote: positive(input.quote.price) && Number.isFinite(input.quote.observedAtMs) && input.quote.observedAtMs<=input.nowMs && input.quote.observedAtMs>=signalMs && input.nowMs-input.quote.observedAtMs<=input.quoteMaxAgeMs,
    buy_limit: positive(input.quote.price) ? input.quote.price<input.limitUp : null, chase: positive(input.quote.price) ? input.quote.price<=input.maxBuyPrice : null })
  const detail={stockReturn,benchmarkReturn,
    previousClose:input.previousClose,benchmarkClose:benchmarkClose!,benchmarkPreviousClose:input.benchmarkPreviousClose,
    quoteObservedAtMs:input.quote.observedAtMs,assessedAtMs:input.nowMs,limitUp:input.limitUp,
    signalMs,orHigh,orLow,vwap,relativeReturn,ma60,signalHigh,signalClose:close,maxBuyPrice:input.maxBuyPrice,quotePrice:input.quote.price,vwapBasis:exact?'amount_volume' as const:'five_minute_typical' as const}
  if (orHigh>=input.limitUp) return wait('swing_opening_range_at_limit',detail)
  if (!orTouchMet) return wait('swing_waiting_or_touch',detail)
  if (close<vwap) return wait('swing_waiting_vwap',detail)
  if (betaMissing) return wait('swing_beta_unavailable',detail)
  if (relativeReturn < rsThreshold - 1e-12) return wait('swing_waiting_relative_strength',detail)
  if (!positive(input.quote.price) || !Number.isFinite(input.quote.observedAtMs) || input.quote.observedAtMs>input.nowMs
    || input.quote.observedAtMs<signalMs || input.nowMs-input.quote.observedAtMs>input.quoteMaxAgeMs) return wait('swing_fresh_execution_quote_missing',detail)
  if (input.quote.price>=input.limitUp) return wait('swing_buy_at_limit',detail)
  if (input.quote.price>input.maxBuyPrice) return wait('swing_chase_limit',detail)
  return {action:'pass',reason:'swing_or15_vwap_relative_strength',policy:SWING_POLICY_VERSION,conditions,...detail,
    signalKey:`${input.tradeDate}:${signalMs}`,submitUntilMs:signalMs+MIN}
}

export type SwingPositionState = {
  policy: typeof SWING_POLICY_VERSION; entryDate: string; entryPrice: number; entryOrLow: number;
  lastEvaluatedCloseDate?: string;
  /** R33: the plan signal date whose E-hat was last checked for the decay exit. */
  decayCheckedSignalDate?: string;
  priceAdjustments?: {effectiveDate:string;factor:number}[];
  pendingExit?: {reason:'swing_daily_orl'|'swing_20_sessions'|'swing_hard_stop_8'|'swing_ehat_decay';notBeforeMs:number};
}
/** Exit rules. In every mode the stop and holding limit come from trading:config.exit.swingHardStopPct
 * (NEW-H1d owner) and trading:config.exit.swingMaxHoldSessions; a missing or invalid value fails closed.
 * Under R33 the E-hat decay exit replaces the daily ORL exit. hardStopPct is the KV value itself
 * (negative); entry sizing reads it so its stop distance is the armed stop. */
export type SwingExitRules = {
  decay: boolean
  hardStopPct: number
  hardStopMultiplier: number
  maxHoldSessions: number
  /** Card #1013 (§H): earliest TW clock (HH:MM in 13:00..13:24) for max-hold exit; defaults to '13:15'. */
  maxHoldExitClock?: string
  /** Non-null when `trading:config.exit.swingMaxHoldExitClock` was out of 13:00..13:24 and fell back to '13:15'. */
  maxHoldExitClockWarning?: string | null
}
export const SWING_DECAY_EXIT_POLICY = 'r33-ehat-decay-stop-age-v1' as const
export const DEFAULT_SWING_MAX_HOLD_EXIT_CLOCK = '13:15' as const
const VALID_MAX_HOLD_EXIT_CLOCK_RE = /^13:(0\d|1\d|2[0-4])$/

/**
 * Card #1013 (§H): resolve the single configurable max-hold exit clock (`trading:config.exit.swingMaxHoldExitClock`).
 * Valid range: TW `13:00`–`13:24` inclusive. Out-of-range or malformed values fall back to `13:15` with a warning
 * (never throws or blocks trading).
 */
export function resolveSwingMaxHoldExitClock(
  exit?: { swingMaxHoldExitClock?: unknown } | null,
): { clock: string; fallback: boolean; warning: string | null } {
  const raw = exit?.swingMaxHoldExitClock
  if (raw === undefined) {
    return { clock: DEFAULT_SWING_MAX_HOLD_EXIT_CLOCK, fallback: false, warning: null }
  }
  if (typeof raw === 'string' && VALID_MAX_HOLD_EXIT_CLOCK_RE.test(raw)) {
    return { clock: raw, fallback: false, warning: null }
  }
  return {
    clock: DEFAULT_SWING_MAX_HOLD_EXIT_CLOCK,
    fallback: true,
    warning: `exit.swingMaxHoldExitClock out of range 13:00..13:24 (got ${JSON.stringify(raw)}); falling back to ${DEFAULT_SWING_MAX_HOLD_EXIT_CLOCK}`,
  }
}

/**
 * Card #1013 (§H #4): deploy-day compatibility for persisted `pendingExit.notBeforeMs`.
 * If a max-hold `swing_20_sessions` exit was persisted earlier with a later clock (e.g. legacy `13:24`),
 * cap its effective `notBeforeMs` to the configured clock on that same TW session date so it exits at the
 * new time (`13:15`) immediately after deploy without waiting for `13:24`.
 */
export function effectivePendingExitNotBeforeMs(
  pendingExit: NonNullable<SwingPositionState['pendingExit']>,
  rules?: Pick<SwingExitRules, 'maxHoldExitClock'> | null,
): number {
  if (pendingExit.reason !== 'swing_20_sessions' || !Number.isFinite(pendingExit.notBeforeMs)) {
    return pendingExit.notBeforeMs
  }
  const clock = rules?.maxHoldExitClock && VALID_MAX_HOLD_EXIT_CLOCK_RE.test(rules.maxHoldExitClock)
    ? rules.maxHoldExitClock
    : DEFAULT_SWING_MAX_HOLD_EXIT_CLOCK
  const twDate = new Date(pendingExit.notBeforeMs + 8 * 3600_000).toISOString().slice(0, 10)
  return Math.min(pendingExit.notBeforeMs, time(twDate, clock))
}

type SwingExitConfig={l4Distribution?:{operating_mode?:unknown}|null;exit?:{swingHardStopPct?:unknown;swingMaxHoldSessions?:unknown;swingMaxHoldExitClock?:unknown}|null}
export function swingExitRules(cfg:SwingExitConfig):SwingExitRules {
  const error=swingExitConfigError(cfg.exit)
  if(error) throw new Error('swing_exit_rules_invalid:'+error)
  const exit=cfg.exit as {swingHardStopPct:number;swingMaxHoldSessions:number;swingMaxHoldExitClock?:unknown}
  const maxHoldClock=resolveSwingMaxHoldExitClock(exit)
  return {decay:cfg.l4Distribution?.operating_mode===R33_ROSTER_ISOTONIC,hardStopPct:exit.swingHardStopPct,
    hardStopMultiplier:1+exit.swingHardStopPct,maxHoldSessions:exit.swingMaxHoldSessions,
    maxHoldExitClock:maxHoldClock.clock,
    ...(maxHoldClock.warning ? {maxHoldExitClockWarning:maxHoldClock.warning} : {})}
}
export function swingExitConfigError(exit:SwingExitConfig['exit']):string|null {
  const stop=exit?.swingHardStopPct, age=exit?.swingMaxHoldSessions
  if(typeof stop!=='number' || !(stop>-1 && stop<0)) return 'swingHardStopPct'
  if(!Number.isSafeInteger(age) || (age as number)<1) return 'swingMaxHoldSessions'
  return null
}
export type SwingDecayEvidence = {ehat:number} | {skip:string}
/** E-hat of a held name from the R33 plan for one signal date; a missing value is a skip, never a zero. */
export function swingDecayEvidence(plan:{signal_date?:unknown;r33_projection?:unknown;targets?:Record<string,any>},symbol:string,signalDate:string):SwingDecayEvidence {
  if(plan.signal_date!==signalDate) return {skip:'ehat_plan_signal_date_mismatch'}
  if(!Object.hasOwn(plan,'r33_projection')) return {skip:'ehat_plan_not_r33'}
  const target=plan.targets?.[symbol]
  if(!target) return {skip:'ehat_target_missing'}
  if(typeof target.ehat_missing_reason==='string' && target.ehat_missing_reason) return {skip:target.ehat_missing_reason}
  const value=target.expected_return_gross
  if(typeof value!=='number' || !Number.isFinite(value)) return {skip:'ehat_value_missing'}
  return {ehat:value}
}
/** The decay exit's not-before time on the trading day whose check found E-hat <= 0. */
export const swingDecayExitOpenMs=(date:string)=>time(date,'09:05')
/** E-hat <= 0 (not expected to outperform the candidate pool average) exits at the next session's open. */
export function applySwingDecay(state:SwingPositionState,evidence:SwingDecayEvidence,input:{signalDate:string;openMs:number}):SwingPositionState {
  const checked={...state,decayCheckedSignalDate:input.signalDate}
  if(state.pendingExit || !('ehat' in evidence) || evidence.ehat>0) return checked
  return {...checked,pendingExit:{reason:'swing_ehat_decay',notBeforeMs:input.openMs}}
}
function sessionAge(state:SwingPositionState,date:string,calendar:string[]) {
  if (calendar.some((d,i)=>i>0&&d<=calendar[i-1]) || !calendar.includes(state.entryDate) || !calendar.includes(date))
    throw new Error('swing_trading_calendar_incomplete')
  return calendar.indexOf(date)-calendar.indexOf(state.entryDate)
}
export function closeSwingSession(state:SwingPositionState,input:{date:string;close:number;observedAtMs:number;nextSession:string;calendar:string[]},rules:SwingExitRules):SwingPositionState {
  if (!positive(input.close) || !Number.isFinite(input.observedAtMs) || input.observedAtMs<time(input.date,'13:30') || input.nextSession<=input.date)
    throw new Error('swing_daily_close_not_final')
  const age=sessionAge(state,input.date,input.calendar)
  if(age<0) throw new Error('swing_close_before_entry')
  if(state.pendingExit) return state
  const maxHoldClock=rules.maxHoldExitClock && VALID_MAX_HOLD_EXIT_CLOCK_RE.test(rules.maxHoldExitClock)
    ? rules.maxHoldExitClock : DEFAULT_SWING_MAX_HOLD_EXIT_CLOCK
  if(age>=rules.maxHoldSessions) return {...state,pendingExit:{reason:'swing_20_sessions',notBeforeMs:time(input.date,maxHoldClock)}}
  if(!rules.decay && input.close<state.entryOrLow) return {...state,pendingExit:{reason:'swing_daily_orl',notBeforeMs:time(input.nextSession,'09:05')}}
  return state
}
const exitIntentKind=(reason:NonNullable<SwingPositionState['pendingExit']>['reason'])=>
  reason==='swing_20_sessions' ? 'time_stop' as const : reason==='swing_ehat_decay' ? 'model_exit' as const : 'risk_stop' as const
export function assessSwingExit(state:SwingPositionState,input:{date:string;nowMs:number;price:number;calendar:string[]},rules:SwingExitRules) {
  if(state.policy!==SWING_POLICY_VERSION || !positive(state.entryPrice) || !positive(state.entryOrLow) || !positive(input.price))
    throw new Error('swing_position_invalid')
  // Hard protection never waits for calendar or daily-close evidence.
  if(input.price<=state.entryPrice*rules.hardStopMultiplier) return {action:'full_sell' as const,reason:'swing_hard_stop_8',exitIntentKind:'risk_stop' as const}
  // Scheduled expiry never submits during the closing auction. Keep its intent for the next session.
  const expiryWindow=input.nowMs>=time(input.date,'09:05') && input.nowMs<time(input.date,'13:25')
  if(state.pendingExit?.reason==='swing_20_sessions' && !expiryWindow)
    return {action:'hold' as const,reason:'swing_expiry_outside_continuous_session'}
  if(state.pendingExit && input.nowMs>=effectivePendingExitNotBeforeMs(state.pendingExit,rules)) return {action:'full_sell' as const,
    reason:state.pendingExit.reason,exitIntentKind:exitIntentKind(state.pendingExit.reason)}
  if (!Number.isFinite(input.nowMs)) throw new Error('swing_exit_clock_invalid')
  const age=sessionAge(state,input.date,input.calendar)
  if(age<0) throw new Error('swing_exit_before_entry')
  const max=rules.maxHoldSessions
  const maxHoldClock=rules.maxHoldExitClock && VALID_MAX_HOLD_EXIT_CLOCK_RE.test(rules.maxHoldExitClock)
    ? rules.maxHoldExitClock : DEFAULT_SWING_MAX_HOLD_EXIT_CLOCK
  if(age>=max && expiryWindow && (age>max || input.nowMs>=time(input.date,maxHoldClock))) return {action:'full_sell' as const,reason:'swing_20_sessions',exitIntentKind:'time_stop' as const}
  return {action:'hold' as const,reason:'swing_hold'}
}
