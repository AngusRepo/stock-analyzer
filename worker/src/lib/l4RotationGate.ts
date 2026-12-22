import type { Bindings } from '../types'
import type { L4PortfolioPlan } from './l4PortfolioPlan'
import { executionQuoteMaxAgeMs, l4EntryDeadlineMs, resolveSwingEntryConfig, type TradingConfig } from './tradingConfig'
import type { CircuitBreakerState } from './riskTypes'
import { paperAccountId,paperExecutionNow } from './paperExecutionScope'
import { paperDomainDatabase } from './paperDomainDatabase'
import { databaseForDataDomain } from './dataDomainRegistry'
import { loadPendingBuySnapshot } from './pendingBuyStore'
import { createSwingEntryAssessor } from './paperSwingAssessment'
import { swingExecutionAuthorization } from './paperSwingExecution'
import { batchGetExecutionOrderbooks,batchGetIntradayOHLC,type IntradayOHLC } from './paperIntradayData'
import { executionBookQuoteAgeMs,executionBookSourceFromLotType,type ExecutionBookSource } from './executionBookTiming'
import { shioajiBookObservation } from './paperExecutionBook'
import { resolveAuthoritativeBuyExecutionSnapshot } from './authoritativeExecutionSnapshot'
import { matchPaperOrderAgainstAuthoritativeDepth } from './paperOrderBookMatcher'
import { normalizeTwLimitPrice } from './twMarketRules'
import { loadMarketPriceHistoryBySymbols } from './stockIdentityMarketBridge'
import { assessPositionCorrelation } from './positionRiskDistribution'
import { validateOrder } from './validateOrder'
import { getRiskConfig } from './riskConfig'
import { getAvailableCash, getSettlementDate } from './dateUtils'
import { calcCommission, calcTax } from './paperTradeMath'
import { riskNameCap } from './riskPositionSizing'
import { readL4EntryCappedCompletion,readL4EntryContinuation } from './l4EntryContinuation'
import { parseSellOrderNote as parsePaperOrderNote } from './paperOrderAccounting'
import { l4ExecutionTargetValue, minOrderTopUpBudget } from './l4PortfolioPlan'

export type RotationSkipStage =
  | 'replacement_entry_not_allowed'
  | 'kill_switch'
  | 'no_pending_candidate'
  | 'already_held_no_continuation'
  | 'position_or_order_cap'
  | 'sector_cap'
  | 'board_book_unavailable'
  | 'board_book_unavailable_odd_lot_fallback_failed'
  | 'odd_lot_book_unavailable'
  | 'no_entry_authorization'
  | 'authorization_expired'
  | 'below_min_position_value'
  | 'above_max_buy_price'
  | 'zero_target_shares'
  | 'board_snapshot_not_ready'
  | 'odd_lot_snapshot_not_ready'
  | 'correlation_blocked'
  | 'order_validation_rejected'
  | 'board_fresh_book_unavailable'
  | 'odd_lot_fresh_book_unavailable'
  | 'board_fresh_snapshot_not_ready'
  | 'odd_lot_fresh_snapshot_not_ready'
  | 'no_matchable_depth'

export interface RotationCandidateEvidence {
  grossCredit:number
  preparedGross:number
  validUntilMs?:number
  book_source?:ExecutionBookSource|null
  signal_book_source?:ExecutionBookSource|null
  quote_age_ms?:number|null
  skip_stage?:RotationSkipStage|null
}
export function summarizeRotationGateBookTelemetry(
  evidence?: Record<string, RotationCandidateEvidence>,
): {
  book_source: ExecutionBookSource | null
  signal_book_source: ExecutionBookSource | null
  quote_age_ms: number | null
  skip_stage: RotationSkipStage | null
} {
  if (!evidence) return { book_source: null, signal_book_source: null, quote_age_ms: null, skip_stage: null }
  const entries = Object.values(evidence)
  const observed = entries.filter((e) => e.book_source != null)
  const sources = [...new Set(observed.map((e) => e.book_source!))]
  const signalSources = [...new Set(entries.map((e) => e.signal_book_source).filter((s): s is ExecutionBookSource => s != null))]
  const skipStages = [...new Set(entries.map((e) => e.skip_stage).filter((s): s is RotationSkipStage => s != null))]
  return {
    book_source: sources.length === 1 ? sources[0] : null,
    signal_book_source: signalSources.length === 1 ? signalSources[0] : null,
    quote_age_ms: observed.length === 1 ? (observed[0].quote_age_ms ?? null) : null,
    skip_stage: skipStages.length === 1 ? skipStages[0] : null,
  }
}

export interface L4RotationReplacementSizingInput {
  plan: Pick<L4PortfolioPlan, 'nav_at_decision' | 'constraints'>
  targetWeight: number
  nav: number
  afterValue: number
  availableCash: number
  dailyBuyLimit: number
  dailySpent: number
  groupBudget: number[]
  heldShares: number
  lastPrice: number
  askPrice: number | null | undefined
  configuredSingleNameCap: number
  greenTargetExposure: number
  targetExposurePct: number | null | undefined
  halt: boolean
  newBuyNameScale?: number | null
  minPositionValue: number
  commissionRate: number
  minCommission: number
  continuationRemainingShares?: number | null
}

/**
 * Pure replacement-leg budget & share simulation shared by checkL4RotationGate and parity tests (board#741 v1.2).
 * Uses the exact same `l4ExecutionTargetValue` and `minOrderTopUpBudget` helpers as `paperEntryTasks.ts`.
 */
export function simulateL4RotationReplacementSizing(input: L4RotationReplacementSizingInput): {
  nameCap: number
  targetValue: number
  budget: number
  headroom: number
  quantity: number
  lotType: 'board_lot' | 'odd_lot'
  executableShares: number
} {
  const minPositionValue = input.minPositionValue
  const nameCap = riskNameCap({
    configuredSingleNameCap: input.configuredSingleNameCap,
    greenTargetExposure: input.greenTargetExposure,
    totalExposure: input.targetExposurePct,
    halt: input.halt,
    newBuyScale: input.newBuyNameScale ?? 1,
    newBuyMinValue: { minPositionValue, nav: input.nav },
  })
  const targetValue = l4ExecutionTargetValue({
    plan: input.plan,
    target: { weight: input.targetWeight },
    nav: input.nav,
    nameCap,
    hardNameCap: input.configuredSingleNameCap,
    minPositionValue,
  })
  const accountRoom = [
    ...input.groupBudget,
    Math.min(input.plan.constraints.exposure_cap, input.targetExposurePct ?? 0) * input.nav - input.afterValue,
    (input.availableCash - input.minCommission) / (1 + input.commissionRate),
    (input.dailyBuyLimit - input.dailySpent - input.minCommission) / (1 + input.commissionRate),
  ]
  const heldValue = input.heldShares * input.lastPrice
  const rawBudget = Math.min(targetValue - heldValue, ...accountRoom)
  const headroom = input.configuredSingleNameCap >= 0
    ? Math.max(0, Math.min(input.configuredSingleNameCap * input.nav - heldValue, ...accountRoom))
    : 0
  const ask = input.askPrice != null && input.askPrice > 0 ? input.askPrice : null
  const isNewBuy = input.heldShares <= 0 && input.continuationRemainingShares == null
  const budget = isNewBuy && ask != null
    ? minOrderTopUpBudget({ budget: rawBudget, minPositionValue, limitPrice: ask, askPrice: ask, headroom })
    : rawBudget
  let quantity = ask != null ? Math.floor(budget / ask) : 0
  if (input.continuationRemainingShares != null) quantity = Math.min(quantity, input.continuationRemainingShares)
  const oddLotOnly = input.continuationRemainingShares != null && input.continuationRemainingShares < 1000
  const lotType: 'board_lot' | 'odd_lot' = oddLotOnly || quantity < 1000 ? 'odd_lot' : 'board_lot'
  const executableShares = (!input.heldShares && budget < minPositionValue) || quantity < 1
    ? 0
    : lotType === 'board_lot'
      ? Math.floor(quantity / 1000) * 1000
      : Math.min(999, quantity)
  return { nameCap, targetValue, budget, headroom, quantity, lotType, executableShares }
}
/** Fraction in [0, 1] of sealed rotation credits covered by confirmed fills plus unexpired prepared buys. */
export function rotationCreditCoverage(
  credits:Array<{symbol:string;credit_start:number;credit_end:number}>,
  evidence:Record<string,RotationCandidateEvidence>,
  nowMs:number,
): number {
  if(!credits.length) return 0
  let total=0, covered=0
  for(const c of credits) {
    const span=c.credit_end-c.credit_start
    if(!(span>0)) continue
    total+=span
    const e=evidence[c.symbol]
    if(!e) continue
    const avail=e.grossCredit+(e.validUntilMs!=null && nowMs<e.validUntilMs ? e.preparedGross : 0)
    covered+=Math.max(0,Math.min(avail-c.credit_start,span))
  }
  return total>0 ? Math.max(0,Math.min(1,covered/total)) : 0
}
/** Credits are disjoint and sealed. One completed replacement is not an unlimited sell grant. */
export function rotationCreditsSatisfied(credits:Array<{symbol:string;credit_start:number;credit_end:number}>,evidence:Record<string,RotationCandidateEvidence>,nowMs:number) {
  return credits.length>0 && rotationCreditCoverage(credits,evidence,nowMs)>=1-1e-9
}

/** Check only preselected legs. This does NOT optimize, create an order, or find a replacement. */
export async function checkL4RotationGate(env:Bindings,input:{plan:L4PortfolioPlan;symbol:string;reduceShares:number;
  positions:any[];prices:Map<string,number>;nav:number;cfg:TradingConfig;risk:CircuitBreakerState}):Promise<{
    satisfied:boolean;coverage:number;reason:string;validUntilMs?:number;evidence?:Record<string,RotationCandidateEvidence>}> {
  const {plan,symbol,cfg,risk}=input,rule=plan.sealed_execution?.exit_rules[symbol]
  if(!rule || rule.mode==='unconditional')return {satisfied:true,coverage:1,reason:'unconditional'}
  if(rule.mode==='retain_until_next_seal' || !plan.execution_review)return {satisfied:false,coverage:0,reason:'retain_until_next_seal'}
  const db=paperDomainDatabase(env),date=plan.execution_review.tradeDate,evidence:Record<string,RotationCandidateEvidence>={}
  const targets=[...new Set(rule.credits!.map(c=>c.symbol))]
  for(const replacement of targets) {
    const {results:orders}=await db.prepare(`SELECT shares,price,note FROM paper_orders WHERE account_id=? AND symbol=? AND side='buy'
      AND created_at>=? AND created_at<? ORDER BY id`).bind(paperAccountId(),replacement,date+' 00:00:00',date+' 23:59:59')
      .all<{shares:number;price:number;note:string}>()
    const fills=orders.filter(o=>parsePaperOrderNote(o.note).l4_plan_id===plan.plan_id)
    const qty=fills.reduce((n,o)=>n+Number(o.shares),0),gross=fills.reduce((n,o)=>n+Number(o.shares)*Number(o.price),0)
    const holding=input.positions.find(p=>p.symbol===replacement && p.entry_date===date)
    // Credits disappear if the replacement has since exited. Price appreciation is not a fill.
    const retained=Math.min(qty,Number(holding?.shares ?? 0))
    evidence[replacement]={
      grossCredit:qty>0?gross*retained/qty:0,
      preparedGross:0,
      book_source:null,
      signal_book_source:null,
      quote_age_ms:null,
      skip_stage:null,
    }
    const auth=fills.length?parsePaperOrderNote(fills[0].note).entry_authorization as {id:string;requestedShares:number;maxPrice:number}|undefined:null
    // A completed entry (its whole target, or a target capped short by budget or caps) earns the allowance.
    if(auth && retained===qty && (qty===auth.requestedShares || await readL4EntryCappedCompletion(env,date,replacement,auth.id,qty)))
      evidence[replacement].grossCredit+=Number(auth.maxPrice) // One legal-share rounding allowance, once per leg.
  }
  const markUnfilledSkip=(stage:RotationSkipStage)=>{
    for(const replacement of targets){
      const maxEnd=Math.max(...rule.credits!.filter(c=>c.symbol===replacement).map(c=>c.credit_end))
      if(evidence[replacement].grossCredit<maxEnd)evidence[replacement].skip_stage=stage
    }
  }
  const filledCoverage=rotationCreditCoverage(rule.credits!,evidence,paperExecutionNow())
  if(filledCoverage>=1-1e-9)return {satisfied:true,coverage:filledCoverage,reason:'selected_fills_confirmed',evidence}
  if(risk.halt || env.PAPER_INTRADAY_ENTRY_OWNER!=='or15-5m-orl8-20-v1'){
    markUnfilledSkip('replacement_entry_not_allowed')
    return {satisfied:false,coverage:filledCoverage,reason:'replacement_entry_not_allowed',evidence}
  }
  const riskCfg=await getRiskConfig(env.KV)
  if(riskCfg.system.killSwitch){
    markUnfilledSkip('kill_switch')
    return {satisfied:false,coverage:filledCoverage,reason:'kill_switch',evidence}
  }
  const pending=(await loadPendingBuySnapshot(env,date,{allowFallbackRecent:false})).pendingBuys
  // L4-FILL-WINDOW-EXTEND: a held replacement's continuation keeps the deadline fixed at its first fill.
  const continuationDeadlines=new Map<string,number>()
  // PAPER-EXEC-FILL-GAP E3: the same chase cap, entry deadline and quote ages as the entry path. Both assessors latch
  // one shared second-breakout authorization, so a different cap here would set that day's maxBuyPrice for both.
  const entryDeadlineMs=l4EntryDeadlineMs(date,cfg),quoteMaxAgeMs=executionQuoteMaxAgeMs(cfg),swingEntry=resolveSwingEntryConfig(cfg)
  const assessor=createSwingEntryAssessor(env,date,cfg.position.strongBreakoutMaxEntryChasePct,
    {entryDeadlineMs,quoteMaxAgeMs:quoteMaxAgeMs.signal,swingEntry,
      betaRiskLimits:{correlationWindow:riskCfg.position.correlationWindow,minCorrelationOverlap:riskCfg.position.minCorrelationOverlap}},
    async pending=>continuationDeadlines.get(pending.symbol)??null)
  const after=input.positions.map(p=>({...p,shares:Number(p.shares)-(p.symbol===symbol?input.reduceShares:0)})).filter(p=>p.shares>0)
  const simulationPrices=new Map(input.prices)
  let afterValue=after.reduce((n,p)=>n+p.shares*(simulationPrices.get(p.symbol)??NaN),0)
  const exitValue=input.reduceShares*(input.prices.get(symbol)??NaN)
  const exitHolding=input.positions.find(p=>p.symbol===symbol)
  const validExit=Number.isFinite(exitValue) && exitValue>0 && Number.isSafeInteger(input.reduceShares) && input.reduceShares>0
  const exitCommission=validExit?calcCommission(exitValue,cfg,input.reduceShares):input.reduceShares===0?0:NaN
  const exitTax=validExit?calcTax(exitValue,cfg,exitHolding?.entry_date===date):input.reduceShares===0?0:NaN
  const exitProceeds=validExit?exitValue-exitCommission-exitTax:input.reduceShares===0?0:NaN
  let nav=input.nav-exitCommission-exitTax
  const settlementDate=await getSettlementDate(date,env.KV)
  let available=Number.isFinite(exitProceeds)
    ? await getAvailableCash(db,paperAccountId(),{
        settlementDate,
        simulatedSettlements:exitProceeds>0?[{settlementDate,amount:exitProceeds,side:'sell'}]:[],
      })
    : NaN
  const limits=await db.prepare("SELECT COUNT(DISTINCT COALESCE(CASE WHEN json_valid(note) THEN json_extract(note,'$.entry_authorization.id') END,'order:'||id)) AS n,COALESCE(SUM(total_cost),0) AS spent FROM paper_orders WHERE account_id=? AND side='buy' AND created_at>=?")
    .bind(paperAccountId(),date).first<{n:number;spent:number}>()
  let entryCount=limits?.n??0,spent=limits?.spent??0
  const stocks=await databaseForDataDomain(env,'core').prepare(`SELECT symbol,sector FROM stocks WHERE symbol IN (${[...after.map(p=>p.symbol),...targets].map(()=>'?').join(',')})`)
    .bind(...after.map(p=>p.symbol),...targets).all<{symbol:string;sector:string|null}>()
  const sectors=new Map(stocks.results.map(p=>[p.symbol,p.sector??'UNKNOWN']))
  let deadline=Infinity
  for(const replacement of targets) {
    const recordSkip=(stage:RotationSkipStage|null)=>{evidence[replacement].skip_stage=stage}
    if(evidence[replacement].grossCredit>=Math.max(...rule.credits!.filter(c=>c.symbol===replacement).map(c=>c.credit_end))){recordSkip(null);continue}
    const candidate=pending.find(p=>p.symbol===replacement && p.watch_points.includes('l4_plan:'+plan.plan_id))
    if(!candidate || (plan.execution_review.weights[replacement] ?? 0)<=0){recordSkip('no_pending_candidate');continue}
    const held=after.find(p=>p.symbol===replacement)
    const continuation=held?await readL4EntryContinuation(env,date,replacement,plan.plan_id,plan.execution_review.checksum):null
    if(held && !continuation){recordSkip('already_held_no_continuation');continue}
    if(continuation && continuation.remainingShares>0)continuationDeadlines.set(replacement,continuation.continuationUntilMs)
    if(!held && (after.length>=Math.min(cfg.position.maxPositions,plan.constraints.max_positions??Infinity) || entryCount>=riskCfg.order.maxDailyBuyOrders)){recordSkip('position_or_order_cap');continue}
    const sector=sectors.get(replacement)??'UNKNOWN'
    if(!held && after.filter(p=>(sectors.get(p.symbol)??'UNKNOWN')===sector).length>=riskCfg.position.maxPerSector){recordSkip('sector_cap');continue}
    const groupBudget=Object.values(plan.constraints.exposure_groups??{}).filter(g=>g.symbols.includes(replacement))
      .map(g=>g.effective_cap*nav-after.filter(p=>g.symbols.includes(p.symbol)).reduce((n,p)=>n+p.shares*(simulationPrices.get(p.symbol)??NaN),0))
    // Wei 12/06: 單檔上限＝maxSingleNamePct/greenTargetExposure × E; a replacement is a new buy, so P7 multiplies on top,
    // down to the minimum order on this leg's NAV and no further (Wei 12/07：P7 只縮新買，縮到最小下單額為止，不得變成停買).
    // board#741 v1.2: share the exact l4ExecutionTargetValue + minOrderTopUpBudget sizing with paperEntryTasks.ts.
    const minPositionValue=cfg.position.minPositionValue ?? 30_000
    const rawSharesForBook=(b:{last:number;ask?:number})=>{
      const sized=simulateL4RotationReplacementSizing({
        plan,targetWeight:plan.execution_review!.weights[replacement]??0,nav,afterValue,
        availableCash:available,dailyBuyLimit:cfg.position.dailyBuyLimit,dailySpent:spent,groupBudget,
        heldShares:held?.shares??0,lastPrice:b.last,askPrice:b.ask,
        configuredSingleNameCap:riskCfg.position.maxSingleNamePct,greenTargetExposure:riskCfg.portfolio.greenTargetExposure,
        targetExposurePct:risk.targetExposurePct,halt:risk.halt,newBuyNameScale:risk.newBuyNameScale??1,
        minPositionValue,commissionRate:cfg.fees.commission,minCommission:cfg.fees.minCommission,
        continuationRemainingShares:continuation?.remainingShares??null,
      })
      return {budget:sized.budget,quantity:sized.quantity}
    }
    const readExecBook=async(lot:'board_lot'|'odd_lot')=>{
      const b=(await batchGetExecutionOrderbooks([replacement],{...env,marketDataLotType:lot})).get(replacement)
      return b && (b.lotType??'board_lot')===lot && b.ask!=null && b.last>0 ? b : undefined
    }
    // #240(a)/(b) + ROTGATE-ODDLOT-QUOTE-1129:
    // - A continuation with < 1,000 remaining shares is strictly odd-lot: read only the odd-lot book (fail closed if 503).
    // - Otherwise start on the board-lot book (matching paperEntryTasks) so an odd-lot 503 never skips a >= 1,000-share
    //   whole-lot leg (#240(b)). If sized < 1,000 shares (or if board-lot is unavailable for a genuinely < 1,000-share leg),
    //   evaluate and re-size strictly on the odd-lot book (#240(a)); never relabel a board-lot quote for an odd-lot leg
    //   or execute a >= 1,000-share target on an odd-lot book.
    const recordBookEvidence=(lot:'board_lot'|'odd_lot',bookObs:IntradayOHLC|undefined,explicitAgeMs?:number|null)=>{
      evidence[replacement].book_source=executionBookSourceFromLotType(lot)
      evidence[replacement].quote_age_ms=explicitAgeMs!==undefined?explicitAgeMs:executionBookQuoteAgeMs(bookObs,paperExecutionNow())
    }
    const recordSignalBookSource=(obs:IntradayOHLC|undefined)=>{
      evidence[replacement].signal_book_source=executionBookSourceFromLotType(obs?.lotType)
    }
    const oddLotOnly=continuation!=null && continuation.remainingShares<1000
    let lotType:'board_lot'|'odd_lot'=oddLotOnly?'odd_lot':'board_lot'
    let signalBook=(await batchGetIntradayOHLC([replacement],{...env,marketDataLotType:lotType,requireBrokerQuote:true})).get(replacement)
    recordSignalBookSource(signalBook)
    let book=signalBook && signalBook.ask!=null && signalBook.last>0 ? await readExecBook(lotType) : undefined
    recordBookEvidence(lotType,book)
    if(!oddLotOnly && !book) {
      lotType='odd_lot'
      signalBook=(await batchGetIntradayOHLC([replacement],{...env,marketDataLotType:'odd_lot',requireBrokerQuote:true})).get(replacement)
      recordSignalBookSource(signalBook)
      if(!signalBook || signalBook.ask==null || signalBook.last<=0){recordBookEvidence('odd_lot',undefined);recordSkip('board_book_unavailable_odd_lot_fallback_failed');continue}
      book=await readExecBook('odd_lot')
      recordBookEvidence('odd_lot',book)
      if(!book){recordSkip('board_book_unavailable_odd_lot_fallback_failed');continue}
      const probe=rawSharesForBook(book)
      if((!held && probe.budget<cfg.position.minPositionValue) || probe.quantity<1 || probe.quantity>=1000){
        recordSkip(!held && probe.budget<cfg.position.minPositionValue?'below_min_position_value':probe.quantity<1?'zero_target_shares':'board_book_unavailable')
        continue
      }
    }
    // Only oddLotOnly can reach here without a book; !oddLotOnly && !book always entered the fallback above.
    if(!signalBook || signalBook.ask==null || signalBook.last<=0 || !book){
      recordSkip('odd_lot_book_unavailable')
      continue
    }
    const assessment=(await assessor(candidate,signalBook.last,signalBook)).assessment,auth=swingExecutionAuthorization(assessment)
    if(!auth || paperExecutionNow()>=(continuation?.continuationUntilMs??auth.submitUntilMs)){
      recordSkip(!auth?'no_entry_authorization':'authorization_expired')
      continue
    }
    let {budget,quantity}=rawSharesForBook(book)
    if(!held && budget<cfg.position.minPositionValue){recordSkip('below_min_position_value');continue}
    if(lotType==='board_lot' && quantity<1000) {
      lotType='odd_lot'
      book=await readExecBook('odd_lot')
      recordBookEvidence('odd_lot',book)
      if(!book){recordSkip('odd_lot_book_unavailable');continue}
      ;({budget,quantity}=rawSharesForBook(book))
    }
    if(book.ask==null || book.ask>auth.maxBuyPrice){recordSkip('above_max_buy_price');continue}
    if(!held && budget<cfg.position.minPositionValue){recordSkip('below_min_position_value');continue}
    quantity=lotType==='board_lot'?Math.floor(quantity/1000)*1000:Math.min(999,quantity)
    if(quantity<1){recordSkip('zero_target_shares');continue}
    const ceiling=Math.min(auth.maxBuyPrice,continuation?.authorization.maxPrice??Infinity)
    const limitPrice=normalizeTwLimitPrice(Math.min(ceiling,book.ask),'buy')
    const sourceMaxAgeMs={boardLot:quoteMaxAgeMs.l5Board,oddLot:quoteMaxAgeMs.l5OddLot}
    const snapshot=resolveAuthoritativeBuyExecutionSnapshot({limitPrice,lotType,
      maxAgeMs:quoteMaxAgeMs.book,sourceMaxAgeMs,observations:[shioajiBookObservation(book)]})
    if(snapshot.status==='ready' && snapshot.ageMs!=null)recordBookEvidence(lotType,book,snapshot.ageMs)
    if(snapshot.status!=='ready'){
      recordSkip(lotType==='odd_lot'?'odd_lot_snapshot_not_ready':'board_snapshot_not_ready')
      continue
    }
    const rows=await loadMarketPriceHistoryBySymbols(env,[replacement,...after.map(p=>p.symbol)],{beforeDate:date,rowsPerSymbol:riskCfg.position.correlationWindow+1})
    if(assessPositionCorrelation({candidateSymbol:replacement,holdingSymbols:after.map(p=>p.symbol),
      priceRows:rows.filter(r=>r.close!=null).map(r=>({symbol:r.symbol,date:r.date,close:Number(r.close)})),threshold:riskCfg.position.correlationThreshold,minimumOverlappingReturns:riskCfg.position.minCorrelationOverlap}).status==='blocked'){recordSkip('correlation_blocked');continue}
    const avg=rows.filter(r=>r.symbol===replacement && r.volume!=null).sort((a,b)=>b.date.localeCompare(a.date)).slice(0,20)
    // PAPER-EXEC-FILL-GAP E5: G6 is the same price collar as the swing entry path, around the live ready ask.
    const validation=await validateOrder({symbol:replacement,side:'buy',shares:quantity,limitPrice,refClose:snapshot.ask,
      avgVolume20d:avg.length?avg.reduce((n,r)=>n+Number(r.volume),0)/avg.length:null,
      sizingAuthorization:{owner:'sparse_allocator',authorizedValue:budget,portfolioValue:nav}},riskCfg)
    if(!validation.approved){recordSkip('order_validation_rejected');continue}
    quantity=Math.min(quantity,validation.adjustedOrder?.shares??quantity)
    quantity=lotType==='board_lot'?Math.floor(quantity/1000)*1000:Math.min(999,quantity)
    if(quantity<1){recordSkip('zero_target_shares');continue}
    const fresh=(await batchGetExecutionOrderbooks([replacement],{...env,marketDataLotType:lotType})).get(replacement)
    const freshLotMatches=fresh!=null && (fresh.lotType??'board_lot')===lotType
    recordBookEvidence(lotType,freshLotMatches?fresh:undefined)
    if(!fresh){
      recordSkip(lotType==='odd_lot'?'odd_lot_fresh_book_unavailable':'board_fresh_book_unavailable')
      continue
    }
    const current=resolveAuthoritativeBuyExecutionSnapshot({limitPrice,lotType,
      maxAgeMs:quoteMaxAgeMs.book,sourceMaxAgeMs,observations:[shioajiBookObservation(fresh)]})
    if(current.status==='ready' && current.ageMs!=null)recordBookEvidence(lotType,fresh,current.ageMs)
    if(current.status!=='ready'){
      recordSkip(!freshLotMatches
        ? (lotType==='odd_lot'?'odd_lot_fresh_book_unavailable':'board_fresh_book_unavailable')
        : (lotType==='odd_lot'?'odd_lot_fresh_snapshot_not_ready':'board_fresh_snapshot_not_ready'))
      continue
    }
    const depth=matchPaperOrderAgainstAuthoritativeDepth({snapshot:current,requestedShares:quantity,limitPrice})
    const expires=Math.min(continuation?.continuationUntilMs??auth.submitUntilMs,
      paperExecutionNow()+current.maxAgeMs-(current.ageMs??current.maxAgeMs))
    evidence[replacement].preparedGross=depth.filledShares*(depth.averageFillPrice??0)
    evidence[replacement].validUntilMs=expires;deadline=Math.min(deadline,expires)
    // Reserve every prepared leg against the same simulated post-sale account.
    // Independent checks must not spend the same cash, exposure or sector slot.
    if(depth.filledShares>0 && depth.averageFillPrice!=null) {
      recordSkip(null)
      const value=evidence[replacement].preparedGross,fee=Math.max(cfg.fees.minCommission,value*cfg.fees.commission)
      available-=value+fee;spent+=value+fee;nav-=fee
      simulationPrices.set(replacement,depth.averageFillPrice)
      if(held)held.shares+=depth.filledShares
      else {after.push({symbol:replacement,shares:depth.filledShares,entry_date:date});entryCount++}
      afterValue=after.reduce((n,p)=>n+p.shares*(simulationPrices.get(p.symbol)??NaN),0)
    } else {
      recordSkip('no_matchable_depth')
    }
  }
  const coverage=rotationCreditCoverage(rule.credits!,evidence,paperExecutionNow())
  return {satisfied:coverage>=1-1e-9,coverage,
    ...(Number.isFinite(deadline)?{validUntilMs:deadline}:{}),reason:'sealed_selected_entry_readiness',evidence}
}
