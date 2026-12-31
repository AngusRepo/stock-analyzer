import type { Bindings } from '../types'
import { applySwingDecay, assessSwingExit, closeSwingSession, effectivePendingExitNotBeforeMs, swingDecayEvidence, swingDecayExitOpenMs, swingExitRules, SWING_DECAY_EXIT_POLICY,
  type SwingDecayEvidence, type SwingExitRules } from './paperSwingPolicy'
import { readSwingState, writeSwingState } from './paperSwingLifecycle'
import { paperAccountId, paperExecutionNow } from './paperExecutionScope'
import { paperDomainDatabase } from './paperDomainDatabase'
import { databaseForDataDomain } from './dataDomainRegistry'
import { PgD1AdapterError, PgSqlMissingError } from './pgD1Adapter'
import { DEFAULT_SELL_LOCK_MAX_RETRIES, paperAccountHeadLock, withDomainTransaction } from './pgDomainTransaction'
import { writeSystemLog } from './notify'
import { loadMarketPriceHistoryBySymbols } from './stockIdentityMarketBridge'
import type { ExitDecision } from './paperExitPolicy'

/** The activated plan for one signal date, read once per evaluator. None yet means wait. */
export async function activatedPlan(env:Bindings,signalDate:string) {
  const {results}=await paperDomainDatabase(env).prepare(
    'SELECT payload_json FROM l4_portfolio_plans_v1 WHERE account_id=1 AND activated=1 AND signal_date=?')
    .bind(signalDate).all<{payload_json:string}>()
  if(!results?.length) return null
  if(results.length>1) return {ambiguous:true as const}
  return {plan:JSON.parse(results[0].payload_json)}
}

// Dates already alerted for invalid R33 exit rules, per isolate: polls rebuild the evaluator,
// so this caps the alert at one row per date per isolate rather than one per poll.
const rulesAlertedDates=new Set<string>()
const maxHoldClockAlertedKeys=new Set<string>()

// Tracks PG errors originating from swing daily-evidence reads/writes (not -8% hard-stop writes)
// so callers count daily-evidence alerts under their own dedup key instead of consuming the symbol's
// once-per-day sell-failure alert.
const swingDailyEvidenceErrors=new WeakSet<object>()

export function isSwingDailyEvidenceError(error:unknown):boolean {
  return typeof error==='object' && error!==null && swingDailyEvidenceErrors.has(error)
}

export interface SwingEvaluateOptions {
  /** PG lock wait / retries for the state write; EOD pass 1 uses 2s and 0 retries (SPEC §4.1 #3). */
  readonly lockTimeoutMs?: number
  readonly maxRetries?: number
  /** This symbol already has a portfolio-risk sell that does not depend on the daily evidence. */
  readonly riskSellPending?: boolean
}

/** One batch of daily prices per polling invocation; no LLM/optimizer calls. */
export function swingExitEvaluator(env:Bindings, positions:{symbol:string;trade_lifecycle_json?:unknown}[], date:string,
  cfg:Parameters<typeof swingExitRules>[0]) {
  let evidence: ReturnType<typeof loadMarketPriceHistoryBySymbols> | undefined
  const plans=new Map<string,ReturnType<typeof activatedPlan>>()
  return async (pos:{symbol:string;trade_lifecycle_json?:unknown}, price:number, options:SwingEvaluateOptions={}):Promise<ExitDecision|null> => {
    let state=readSwingState(pos.trade_lifecycle_json)
    if(!state) return null
    let rules:SwingExitRules
    try { rules=swingExitRules(cfg) } catch(error) {
      // A malformed R33 exit config is never replaced by built-in values.
      const reason=String(error instanceof Error ? error.message : error)
      console.warn('[SwingExit] '+reason)
      if(!rulesAlertedDates.has(date)) {
        rulesAlertedDates.add(date)
        try {
          await writeSystemLog(databaseForDataDomain(env,'ops'),'error','swing-exit','R33 swing exit rules invalid; swing exits held',{reason,date})
        } catch(logError) { console.warn('[SwingExit] alert not written: '+String(logError)) }
      }
      return {action:'hold',reason}
    }
    if(rules.maxHoldExitClockWarning) {
      console.warn('[SwingExit] '+rules.maxHoldExitClockWarning)
      const alertKey=`${date}:${rules.maxHoldExitClockWarning}`
      if(!maxHoldClockAlertedKeys.has(alertKey)) {
        maxHoldClockAlertedKeys.add(alertKey)
        try {
          await writeSystemLog(databaseForDataDomain(env,'ops'),'warn','swing-exit','Swing max-hold exit clock out of range; fell back to default',{warning:rules.maxHoldExitClockWarning,clock:rules.maxHoldExitClock,date})
        } catch(logError) { console.warn('[SwingExit] clock fallback alert not written: '+String(logError)) }
      }
    }
    const nowMs=paperExecutionNow()
    // Price protection and already-durable exits survive missing daily data.
    if(state.pendingExit && nowMs>=effectivePendingExitNotBeforeMs(state.pendingExit,rules))
      return assessSwingExit(state,{date,nowMs,price,calendar:[]},rules)
    if(price<=state.entryPrice*rules.hardStopMultiplier) {
      const json=writeSwingState(pos.trade_lifecycle_json,{...state,pendingExit:{reason:'swing_hard_stop_8',notBeforeMs:nowMs}},rules)
      const result=await withDomainTransaction(
        env,
        'paper',
        [paperAccountHeadLock(paperAccountId())],
        async () => paperDomainDatabase(env).prepare(`UPDATE paper_positions SET trade_lifecycle_json=?
        WHERE account_id=? AND symbol=? AND trade_lifecycle_json=? AND shares>0`)
          .bind(json,paperAccountId(),pos.symbol,pos.trade_lifecycle_json).run(),
        { onLockTimeout: 'retry', maxRetries: options.maxRetries ?? DEFAULT_SELL_LOCK_MAX_RETRIES, lockTimeoutMs: options.lockTimeoutMs },
      )
      if(!result.success||result.meta.changes!==1) return {action:'hold',reason:'swing_exit_state_conflict'}
      pos.trade_lifecycle_json=json
      return assessSwingExit(readSwingState(json)!,{date,nowMs,price,calendar:[]},rules)
    }
    let exitDue=false
    try {
      evidence ??= loadMarketPriceHistoryBySymbols(env,['0050',...positions.filter(p=>readSwingState(p.trade_lifecycle_json)).map(p=>p.symbol)],
        {beforeDate:date,rowsPerSymbol:260,requireQuerySuccess:true})
      const rows=await evidence
      const calendar=[...new Set(rows.filter(r=>r.symbol==='0050').map(r=>r.date)),date].sort()
      // Cross-check the exchange holiday cache against actual benchmark sessions.
      // A missing weekday is missing evidence, never a silently shortened holding period.
      for(let ms=Date.parse(state.entryDate+'T00:00:00Z');ms<Date.parse(date+'T00:00:00Z');ms+=86400000) {
        const d=new Date(ms),day=d.toISOString().slice(0,10)
        if(![0,6].includes(d.getUTCDay()) && !calendar.includes(day) && !await env.KV.get('holiday:'+day))
          throw new Error('swing_calendar_session_missing:'+day)
      }
      const before=JSON.stringify(state)
      const closes=rows.filter(r=>r.symbol===pos.symbol && r.date>=state!.entryDate && (!state!.lastEvaluatedCloseDate || r.date>state!.lastEvaluatedCloseDate)).sort((a,b)=>a.date.localeCompare(b.date))
      for(const row of closes) {
        const nextSession=calendar[calendar.indexOf(row.date)+1]
        if(!nextSession) throw new Error('swing_next_session_evidence_missing')
        const factor=(state.priceAdjustments??[]).filter(a=>a.effectiveDate>row.date).reduce((v,a)=>v*a.factor,1)
        state=closeSwingSession(state,{date:row.date,close:Number(row.close)*factor,
          observedAtMs:Date.parse(row.date+'T13:30:00+08:00'),nextSession,calendar},rules)
        state={...state,lastEvaluatedCloseDate:row.date}
        if(state.pendingExit) break
      }
      // R33 decay exit: the plan for the previous session carries this name's E-hat. It is
      // checked once per signal date; until that plan is activated the check waits.
      let shadow:{signalDate:string;evidence:SwingDecayEvidence;orl:Record<string,unknown>}|null=null
      const signalDate=calendar[calendar.indexOf(date)-1]
      if(rules.decay && !state.pendingExit && signalDate && signalDate>=state.entryDate && state.decayCheckedSignalDate!==signalDate) {
        if(!plans.has(signalDate)) plans.set(signalDate,activatedPlan(env,signalDate))
        const found=await plans.get(signalDate)!
        // A plan still missing after today's close is recorded as a skip rather than waited on forever.
        if(found || nowMs>=Date.parse(date+'T13:30:00+08:00')) {
          const decay=!found ? {skip:'ehat_plan_missing'} : ('ambiguous' in found) ? {skip:'ehat_plan_ambiguous'}
            : swingDecayEvidence(found.plan,pos.symbol,signalDate)
          state=applySwingDecay(state,decay,{signalDate,openMs:swingDecayExitOpenMs(date)})
          // The retired ORL rule is still computed every day as the comparison arm.
          const bar=rows.find(r=>r.symbol===pos.symbol && r.date===signalDate)
          const factor=(state.priceAdjustments??[]).filter(a=>a.effectiveDate>signalDate).reduce((v,a)=>v*a.factor,1)
          const close=bar ? Number(bar.close)*factor : null
          shadow={signalDate,evidence:decay,orl:{rule:'swing_daily_orl',close_date:signalDate,close,entry_or_low:state.entryOrLow,
            would_exit:close===null ? null : close<state.entryOrLow}}
        }
      }
      const decision=assessSwingExit(state,{date,nowMs,price,calendar},rules)
      exitDue=decision.action!=='hold'
      // Save an unfilled day-20 exit before fetching depth; retries cannot lose it.
      if(decision.reason==='swing_20_sessions' && !state.pendingExit)
        state={...state,pendingExit:{reason:'swing_20_sessions',notBeforeMs:nowMs}}
      if(JSON.stringify(state)!==before) {
        const previous=pos.trade_lifecycle_json
        const json=writeSwingState(previous,state,rules)
        const result=await withDomainTransaction(
          env,
          'paper',
          [paperAccountHeadLock(paperAccountId())],
          async () => paperDomainDatabase(env).prepare(`UPDATE paper_positions SET trade_lifecycle_json=?
          WHERE account_id=? AND symbol=? AND trade_lifecycle_json=? AND shares>0`)
            .bind(json,paperAccountId(),pos.symbol,previous).run(),
          { onLockTimeout: 'retry', maxRetries: options.maxRetries ?? DEFAULT_SELL_LOCK_MAX_RETRIES, lockTimeoutMs: options.lockTimeoutMs },
        )
        if(!result.success || result.meta.changes!==1) throw new Error('swing_exit_state_conflict')
        pos.trade_lifecycle_json=json
        if(shadow) await logDecayCheck(env,pos.symbol,date,state,shadow)
      }
      return decision
    } catch(error) {
      // PG transaction / lock / commit-unknown failures must propagate to the exit caller so it alerts instead of
      // silently holding, except when a risk sell is due: missing daily evidence must never cancel that sell.
      if (!options.riskSellPending && (error instanceof PgD1AdapterError || error instanceof PgSqlMissingError)) {
        // An exit that is already due but could not be saved is a missed sell, not an evidence problem.
        if(!exitDue) swingDailyEvidenceErrors.add(error)
        throw error
      }
      // No fall-through to legacy TP/ML exits on a missing calendar or daily bar.
      return {action:'hold',reason:'swing_daily_evidence_wait:'+String(error)}
    }
  }
}

/** One row per held name and signal date: the decay decision (or its exit_skip_reason) and the ORL arm. */
async function logDecayCheck(env:Bindings,symbol:string,date:string,state:{pendingExit?:{reason:string}},
  shadow:{signalDate:string;evidence:SwingDecayEvidence;orl:Record<string,unknown>}) {
  const decayed=state.pendingExit?.reason==='swing_ehat_decay'
  const reason='skip' in shadow.evidence ? 'exit_skip_reason:'+shadow.evidence.skip : decayed ? 'swing_ehat_decay' : 'swing_ehat_positive'
  await paperDomainDatabase(env).prepare(
    'INSERT INTO exit_shadow_log (ts, date, caller, symbol, regime, actual_action, actual_reason, hypothetical_order, hypothetical_mult) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)')
    .bind(new Date(paperExecutionNow()).toISOString(),date,SWING_DECAY_EXIT_POLICY,symbol,'not_applicable',
      decayed ? 'pending_exit' : 'skip' in shadow.evidence ? 'skip' : 'hold',reason,JSON.stringify(shadow.orl),
      JSON.stringify({signal_date:shadow.signalDate,ehat:'ehat' in shadow.evidence ? shadow.evidence.ehat : null}))
    .run().catch((error:unknown)=>console.warn('[SwingExit] exit_shadow_log insert failed: '+String(error)))
}

// Card #957 (P4 paper Phase 1 Batch 957-ng): PG-native SQL constants & concurrency lock contract
// (additive only; D1 runtime untouched).
// Concurrency Lock Contract (SPEC「同時寫入的規則」#2–#4 + Batch Rule #5):
// Shared Paper account writers across batches: `l4PortfolioPlan.ts`, `paperDailyPlan.ts`,
// `l4Replan.ts`, `premarketInfraHaltRebuild.ts`, `p5Recovery.ts`, `paperOrderIntent.ts`,
// `paperEntryTasks.ts`, `paperExitTasks.ts`, `paperSellTransaction.ts`, `paperSettlementTasks.ts`,
// `paperCorporateActions.ts`, `paperWorkerTasks.ts`, `paperSwingRuntime.ts`, `pendingBuyStore.ts`,
// `routes/paper.ts`.
// Every PG transaction updating `paper.paper_positions.trade_lifecycle_json` MUST acquire
// `PAPER_SWING_LOCK_TIMEOUT_PG_SQL` and `PAPER_SWING_HEAD_FOR_UPDATE_PG_SQL` as standalone first
// statements (fail closed if 0 rows) and re-read position state inside the lock before CAS update.
export const PAPER_SWING_LOCK_TIMEOUT_PG_SQL = "SET LOCAL lock_timeout = '5s'"

export const PAPER_SWING_HEAD_FOR_UPDATE_PG_SQL =
  'SELECT plan_id FROM paper.l4_portfolio_head_v1 WHERE account_id = $1 FOR UPDATE'

export const PAPER_SWING_ACTIVATED_PLAN_PG_SQL =
  'SELECT payload_json FROM paper.l4_portfolio_plans_v1 WHERE account_id = 1 AND activated = 1 AND signal_date = $1'

export const PAPER_SWING_UPDATE_POSITION_LIFECYCLE_CAS_PG_SQL =
  'UPDATE paper.paper_positions SET trade_lifecycle_json = $1 ' +
  'WHERE account_id = $2 AND symbol = $3 AND trade_lifecycle_json = $4 AND shares > 0'

export const PAPER_SWING_INSERT_EXIT_SHADOW_LOG_PG_SQL =
  'INSERT INTO paper.exit_shadow_log ' +
  '(ts, date, caller, symbol, regime, actual_action, actual_reason, hypothetical_order, hypothetical_mult) ' +
  'VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)'
