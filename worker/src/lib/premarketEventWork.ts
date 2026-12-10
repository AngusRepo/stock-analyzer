import { dailyPlanOwner } from './paperDailyPlanRuntime'
import { singlePlanContext,dispatchSinglePlan,finalizeSinglePlan } from './premarketSinglePlan'
import { ensurePaperCorporateSource } from './paperCorporateSource'
import type { Bindings } from '../types'
import { databaseForDataDomain } from './dataDomainRegistry'
import { fetchAndStoreUSLeading, isReadyUSSignal } from './usLeading'
import { readCurrentNewsReport, runDailyNewsAnalysis } from './newsAnalyst'
import { getPrevTradingDay } from './paperMarketData'
import { recoverPaperMorningSetup, materializePaperPendingDecision } from './paperMorningRecovery'
import { afterClosePaperRecovery } from './afterClosePaperRecovery'
import { loadPendingBuySnapshot, replacePendingBuyState } from './pendingBuyStore'
import { readPremarketNoEntryDay } from './l1NoNewEntriesDay'
import { reconcilePendingBuyDebates, setupMorningPendingBuys } from './pendingBuyOrchestrator'
import { flushL4Replans } from './l4Replan'
import { readL4PortfolioPlan, planIdFromWatchPoints } from './l4PortfolioPlan'
import { getTradingConfig } from './tradingConfig'
import type { PremarketWork } from './premarketEventChain'
import { prewarmBoardLotOrderbooks, prewarmOddLotOrderbooks } from './paperIntradayData'
import { paperDomainDatabase } from './paperDomainDatabase'
import { paperAccountId } from './paperExecutionScope'

async function contextIdentity(env: Bindings, date: string): Promise<string> {
  const report = await readCurrentNewsReport(env.KV,date)
  const us = await env.KV.get(`us:leading:${date}`,'json')
  if (!report?.evidence_receipt?.sha256 || !isReadyUSSignal(us,date)) throw new Error('premarket_wait:context')
  const bytes = new TextEncoder().encode(JSON.stringify({news:report.evidence_receipt,us}))
  return Array.from(new Uint8Array(await crypto.subtle.digest('SHA-256',bytes))).map(v=>v.toString(16).padStart(2,'0')).join('')
}
const pending = (rows: Awaited<ReturnType<typeof loadPendingBuySnapshot>>['pendingBuys']) => rows.some(item =>
  (item.debate_verdict ?? 'PENDING') === 'PENDING' || (item.debate_status ?? 'pending') === 'pending')

async function loadHeldSymbols(env: Bindings): Promise<string[]> {
  const { results } = await paperDomainDatabase(env).prepare('SELECT symbol FROM paper_positions WHERE account_id=? AND shares>0')
    .bind(paperAccountId()).all<{ symbol: string }>()
  return (results ?? []).map(row => row.symbol)
}

async function recordNoEntryPendingRun(env: Bindings, date: string, input: Record<string, unknown>): Promise<number | null> {
  return replacePendingBuyState(env,{tradeDate:date,sourceRecoDate:String(input.signal_date),status:'empty',
    debateStatus:'skipped',pendingBuys:[],meta:{entry_decision:'no_new_entries',l1_empty_reason:input.l1_empty_reason}})
}

const defaultDependencies = {
  readPremarketNoEntryDay,recordNoEntryPendingRun,
  singlePlanContext,dispatchSinglePlan,finalizeSinglePlan,ensurePaperCorporateSource,
  contextIdentity, fetchAndStoreUSLeading, runDailyNewsAnalysis, getPrevTradingDay,
  recoverPaperMorningSetup, materializePaperPendingDecision, afterClosePaperRecovery, loadPendingBuySnapshot, reconcilePendingBuyDebates,
  setupMorningPendingBuys, flushL4Replans, readL4PortfolioPlan, getTradingConfig, loadHeldSymbols, prewarmBoardLotOrderbooks, prewarmOddLotOrderbooks,
  warmup: async (env: Bindings): Promise<unknown> => {
    const result = await (await import('./cronOrchestrator')).runPreMarketWarmup(env,'setup')
    if (result.startsWith('ERROR:')) throw new Error(result)
    await (await import('./localMaintenance')).runMorningWarmup(env, { healthProbe: false })
    return result
  },
  marketHealth: async (env: Bindings) => (await import('./cronOrchestrator')).runPreMarketWarmup(env,'market'),
  settle: async (env: Bindings) => (await import('./cronOrchestrator')).settlePaperT2(env),
}

export function premarketWork(env: Bindings, date: string, overrides: Partial<typeof defaultDependencies> = {}): PremarketWork {
  const deps = { ...defaultDependencies, ...overrides }
  return async (stage,input,assertOwner) => {
    const guard = async () => {
      await assertOwner()
      if (!dailyPlanOwner(env) && stage !== 'context' && input.context_hash !== await deps.contextIdentity(env,date))
        throw new Error('premarket_context_changed_requires_review')
    }
    await guard()
    if (stage === 'context') {
      const us = await deps.fetchAndStoreUSLeading(env)
      if (!isReadyUSSignal(us,date)) throw new Error('premarket_wait:us-leading')
      await deps.runDailyNewsAnalysis(env)
      const signalDate = await deps.getPrevTradingDay(databaseForDataDomain(env,'core'),env.KV,date)
      if(dailyPlanOwner(env)) {
        // board#519 A: a no-entry signal day has no L3 seal to wait for. An unreadable record falls back to the seal wait.
        const noEntry = await deps.readPremarketNoEntryDay(env,signalDate).catch(error => {
          console.warn('[premarket] no-entry record unreadable; waiting for the L3 seal:', String(error).slice(0,200))
          return null
        })
        if (noEntry) return {next:'setup',receipt:{signal_date:signalDate,entry_decision:'no_new_entries',
          l1_empty_reason:noEntry.l1_empty_reason,screener_run_id:noEntry.screener_run_id,pipeline_run_id:noEntry.pipeline_run_id}}
        return {next:'setup',receipt:await deps.singlePlanContext(env,date,signalDate)}
      }
      const source = await databaseForDataDomain(env,'ops').prepare(`SELECT status FROM pipeline_stage_runs
        WHERE business_date=? AND stage='pipeline_execution'`).bind(signalDate).first<{status:string}>()
      if (source?.status !== 'success') throw new Error('premarket_wait:evening_pipeline')
      return {next:'setup',receipt:{context_hash:await deps.contextIdentity(env,date),signal_date:signalDate}}
    }
    if (stage === 'market-health') {
      // The proxy keeps its watch list in memory and Cloud Run may start a fresh instance at 08:30
      // (min instances 0 -> 1). Market health runs first: it wakes the proxy, whose startup initialises
      // the broker session. Then today's pending buys and holdings are registered as board-lot watches
      // so its 08:55 watchdog subscribes Ticks before the 09:00 auction. The prewarm runs even when
      // market health fails (the watch list lives on the instance and is used once it connects) and
      // never fails the stage itself; a market-health failure still fails it, as before.
      let summary: string | null = null, healthError: unknown = null
      try { summary = await deps.marketHealth(env) } catch (error) { healthError = error }
      let streamPrewarm: string
      let oddLotStreamPrewarm: string
      let pendingSymbols: string[] | null = null
      let held: string[] = []
      let loadError: string | null = null
      try {
        const [pendingState, heldSymbols] = await Promise.all([
          deps.loadPendingBuySnapshot(env,date,{allowFallbackRecent:false}), deps.loadHeldSymbols(env)])
        pendingSymbols = pendingState.pendingBuys.map(item => item.symbol)
        held = heldSymbols
      } catch (error) {
        loadError = String(error instanceof Error ? error.message : error).slice(0,160)
      }
      if (loadError != null || pendingSymbols == null) {
        streamPrewarm = `failed ${loadError}`
        oddLotStreamPrewarm = `failed ${loadError}`
      } else {
        try {
          const symbols = [...new Set([...pendingSymbols, ...held])]
          const r = await deps.prewarmBoardLotOrderbooks(symbols,{SHIOAJI_PROXY_URL:env.SHIOAJI_PROXY_URL,
            PROXY_SERVICE_TOKEN:env.PROXY_SERVICE_TOKEN,marketDataLotType:'board_lot'})
          streamPrewarm = `${r.status} board_lot requested=${r.requested} accepted=${r.accepted ?? 'unknown'}`
            + `${r.attempts ? ' attempts='+r.attempts : ''}${r.detail ? ' '+r.detail : ''}`
        } catch (error) {
          streamPrewarm = `failed ${String(error instanceof Error ? error.message : error).slice(0,160)}`
        }
        try {
          const oddLotSymbols = [...new Set(pendingSymbols)]
          const r = await deps.prewarmOddLotOrderbooks(oddLotSymbols,{SHIOAJI_PROXY_URL:env.SHIOAJI_PROXY_URL,
            PROXY_SERVICE_TOKEN:env.PROXY_SERVICE_TOKEN,marketDataLotType:'odd_lot'},{timeoutMs:15_000,attempts:2})
          oddLotStreamPrewarm = `${r.status} odd_lot requested=${r.requested} accepted=${r.accepted ?? 'unknown'}`
            + ` ttl=${r.ttlSeconds ?? 'unknown'}`
            + `${r.attempts ? ' attempts='+r.attempts : ''}${r.detail ? ' '+r.detail : ''}`
        } catch (error) {
          oddLotStreamPrewarm = `failed ${String(error instanceof Error ? error.message : error).slice(0,160)}`
        }
      }
      if (!streamPrewarm.startsWith('ok')) console.warn(`[premarket] board-lot stream prewarm ${streamPrewarm}`)
      if (!oddLotStreamPrewarm.startsWith('ok')) console.warn(`[premarket] odd-lot stream prewarm ${oddLotStreamPrewarm}`)
      if (healthError) throw healthError
      if (summary!.startsWith('ERROR:')) throw new Error(summary!)
      return {next:null,receipt:{...input,market_health:summary,stream_prewarm:streamPrewarm,odd_lot_stream_prewarm:oddLotStreamPrewarm}}
    }
    if (stage === 'setup') {
      const warmup = await deps.warmup(env)
      await guard()
      if(dailyPlanOwner(env)) {
        if (deps.afterClosePaperRecovery(env,date,input)) {
          return {next:'allocate',followups:['market-health'],receipt:{...input,warmup,
            accounting_status:date==='2026-10-12'?'deferred_after_close':'deferred_missing_preopen_source',
            execution_status:date==='2026-10-12'?'outside_trading_window':'requires_accounting_reconciliation'}}
        }
        await deps.ensurePaperCorporateSource(env,date); await deps.settle(env)
        return {next:'allocate',followups:['market-health'],receipt:{...input,warmup}}
      }
      await deps.recoverPaperMorningSetup(env,date,deps.settle)
      return {next:'debate:0',followups:['market-health'],receipt:{...input,warmup}}
    }
    if(stage==='allocate') {
      if(!dailyPlanOwner(env))throw new Error('premarket_owner_mismatch')
      if(input.entry_decision==='no_new_entries') {
        // No plan is dispatched or finalized; the explicit empty run records the decision. Paper trades exits only.
        const runId=await deps.recordNoEntryPendingRun(env,date,input)
        return {next:'publish:0',receipt:{...input,plan_id:null,pending_run_id:runId}}
      }
      const planId=await deps.dispatchSinglePlan(env,input)
      await guard()
      if (deps.afterClosePaperRecovery(env,date,input)) {
        await deps.materializePaperPendingDecision(env,date)
      } else {
        await deps.recoverPaperMorningSetup(env,date,deps.settle)
      }
      return {next:'publish:0',receipt:{...input,plan_id:planId}}
    }
    const round = Number(stage.split(':')[1])
    if (stage.startsWith('debate:')) {
      if (dailyPlanOwner(env)) {
        const summary = await deps.reconcilePendingBuyDebates(env,date).catch((error) =>
          `debate_observation_failed=${error instanceof Error ? error.message : String(error)}`)
        return {next:null,receipt:{...input,advisory_debate:summary}}
      }
      const summary = await deps.reconcilePendingBuyDebates(env,date)
      const state = await deps.loadPendingBuySnapshot(env,date,{allowFallbackRecent:false})
      if (pending(state.pendingBuys) || /status=pending|debate_retry_pending=|failed=[1-9]/.test(summary))
        throw new Error(`premarket_wait:debate:${summary}`)
      await guard()
      return {next:`replan:${round}`,receipt:{...input,debate_summary:summary,debated_plan_id:(await deps.readL4PortfolioPlan(env))?.plan_id ?? null}}
    }
    if (stage.startsWith('replan:')) {
      if(dailyPlanOwner(env))return {next:'publish:0',receipt:input}
      const cfg = await deps.getTradingConfig(env.KV)
      if (cfg.l4Distribution && !await deps.flushL4Replans(env,String(input.signal_date)))
        throw new Error('premarket_l4_replan_delivery_failed')
      await guard()
      return {next:`publish:${round}`,receipt:input}
    }
    if(dailyPlanOwner(env)) {
      await guard()
      if(input.entry_decision==='no_new_entries')
        return {next:null,receipt:{...input,ready:true,pending_status:'empty',plan_id:null,symbols:[]}}
      return {next:'debate:0',receipt:await deps.finalizeSinglePlan(env,date,input)}
    }
    const cfg = await deps.getTradingConfig(env.KV)
    let state = await deps.loadPendingBuySnapshot(env,date,{allowFallbackRecent:false})
    let publishedPlanId: string | null = null
    if (cfg.l4Distribution) {
      const plan = await deps.readL4PortfolioPlan(env)
      if (!plan || plan.signal_date !== input.signal_date) throw new Error('premarket_wait:l4_plan')
      publishedPlanId = plan.plan_id
      const planMismatch = state.pendingBuys.length > 0
        ? state.pendingBuys.some(item => planIdFromWatchPoints(item.watch_points) !== plan.plan_id)
        : input.debated_plan_id !== plan.plan_id
      if (planMismatch) {
        await guard()
        await deps.setupMorningPendingBuys(env)
        state = await deps.loadPendingBuySnapshot(env,date,{allowFallbackRecent:false})
      }
    }
    if (pending(state.pendingBuys)) {
      if (round >= 2) throw new Error('premarket_new_candidates_review_rounds_exhausted')
      return {next:`debate:${round+1}`,receipt:input}
    }
    // Empty/halted are explicit outcomes; never mistake a missing/error snapshot for readiness.
    if (!['ready','empty','halted'].includes(String(state.meta?.status))) throw new Error('premarket_wait:pending_publication')
    await guard()
    if (cfg.l4Distribution && (await deps.readL4PortfolioPlan(env))?.plan_id !== publishedPlanId)
      throw new Error('premarket_wait:l4_head_changed')
    return {next:null,receipt:{...input,ready:true,pending_status:state.meta?.status,
      pending_run_id:state.meta?.run_id,plan_id:publishedPlanId,symbols:state.pendingBuys.map(row=>row.symbol)}}
  }
}
