import { dailyPlanOwner, hasFinalizedDailyPlanForDate } from './paperDailyPlanRuntime'
import { singlePlanContext,dispatchSinglePlan,finalizeSinglePlan } from './premarketSinglePlan'
import { ensurePaperCorporateSource } from './paperCorporateSource'
import type { Bindings } from '../types'
import { databaseForDataDomain } from './dataDomainRegistry'
import { fetchAndStoreUSLeading, isReadyUSSignal } from './usLeading'
import { readCurrentNewsReport, runDailyNewsAnalysis } from './newsAnalyst'
import { getPrevTradingDay } from './paperMarketData'
import { recoverPaperMorningSetup } from './paperMorningRecovery'
import { loadPendingBuySnapshot, replacePendingBuyState } from './pendingBuyStore'
import { readPremarketNoEntryDay } from './l1NoNewEntriesDay'
import { checkCircuitBreakersForDomains, setupMorningPendingBuys } from './pendingBuyOrchestrator'
import { flushL4Replans } from './l4Replan'
import { readL4PortfolioPlan, planIdFromWatchPoints } from './l4PortfolioPlan'
import { getTradingConfig, isPastPremarketOptionalSourcesDeadline } from './tradingConfig'
import type { PremarketWork } from './premarketEventChain'
import { prewarmBoardLotOrderbooks, prewarmOddLotOrderbooks } from './paperIntradayData'
import { paperDomainDatabase } from './paperDomainDatabase'
import { paperAccountId, paperExecutionNow, privateL4ResearchAllowed } from './paperExecutionScope'
import {
  loadTradingRestrictionBucketsWithDeadlineRetry,
  notifyPremarketRestrictionsDeadlineHalt,
  notifyTradingRestrictionEvidenceIncomplete,
  PREMARKET_RESTRICTIONS_HALT_REASON,
  readPremarketRestrictionsDeadlineState,
  readPremarketRestrictionsHaltRun,
} from './tradingRestrictions'

async function contextIdentity(env: Bindings, date: string): Promise<string> {
  const report = await readCurrentNewsReport(env.KV,date)
  const us = await env.KV.get(`us:leading:${date}`,'json')
  if (!report?.evidence_receipt?.sha256 || !isReadyUSSignal(us,date)) throw new Error('premarket_wait:context')
  const bytes = new TextEncoder().encode(JSON.stringify({news:report.evidence_receipt,us}))
  return Array.from(new Uint8Array(await crypto.subtle.digest('SHA-256',bytes))).map(v=>v.toString(16).padStart(2,'0')).join('')
}

async function loadHeldSymbols(env: Bindings): Promise<string[]> {
  const { results } = await paperDomainDatabase(env).prepare('SELECT symbol FROM paper_positions WHERE account_id=? AND shares>0')
    .bind(paperAccountId()).all<{ symbol: string }>()
  return (results ?? []).map(row => row.symbol)
}

async function recordNoEntryPendingRun(env: Bindings, date: string, input: Record<string, unknown>): Promise<number | null> {
  return replacePendingBuyState(env,{tradeDate:date,sourceRecoDate:String(input.signal_date),status:'empty',
    debateStatus:'skipped',pendingBuys:[],meta:{entry_decision:'no_new_entries',l1_empty_reason:input.l1_empty_reason}})
}

/** The L4 plan captures `buys_halted` and non-held restrictions once and keeps them for the day, so it must not be
 * dispatched on unreadable risk or trading-restriction data before the restriction wait deadline (default 08:30 TW).
 * Past that deadline (after 3 reads separated by 5s all fail), persist today's `halted` run in D1 `pending_buy_runs`
 * FIRST, then alert once and proceed so the daily plan still seals with zero new buys and intact plan-driven exits.
 * If writing the D1 `halted` run fails, wait & retry next round (never alert or proceed without durable halt state).
 * A genuine halt always dispatches (it is the decision). */
async function assertPremarketRiskReadable(env: Bindings, date?: string, signalDate?: string): Promise<void> {
  const cb = await checkCircuitBreakersForDomains(env, await getTradingConfig(env.KV), env.KV, { newBuyScale: false })
  if (cb.halt && cb.dataUnavailable) throw new Error(
    `premarket_wait:risk_data_unavailable:${(cb.unavailableLayers ?? []).join(',') || 'risk'}:${(cb.reason ?? '').slice(0, 180)}`)
  if (date && !(cb.halt && !cb.dataUnavailable)) {
    const isPrivateResearch = privateL4ResearchAllowed(env.KV)
    const priorDeadlineHalt = !isPrivateResearch
      ? await readPremarketRestrictionsHaltRun(env, date)
      : null
    if (priorDeadlineHalt) {
      const deadlineState = await readPremarketRestrictionsDeadlineState(env.KV, date, paperExecutionNow())
      await notifyPremarketRestrictionsDeadlineHalt(env, {
        date,
        deadlineTw: deadlineState.deadlineTw,
        caller: 'premarket_pre_dispatch',
        reason: priorDeadlineHalt.reason,
        completeness: 'PRIOR_D1_HALT',
      })
      return
    }
    const alreadyFinalized = !isPrivateResearch
      ? await hasFinalizedDailyPlanForDate(env, date)
      : false
    const check = await loadTradingRestrictionBucketsWithDeadlineRetry(env, date, {
      allowDeadlineRetry: !isPrivateResearch && !alreadyFinalized,
    })
    if (!check.ok) {
      const failure = check.failure ?? { reason: 'incomplete', completeness: 'READ_ERROR' }
      if (check.deadlinePast && !isPrivateResearch && !alreadyFinalized) {
        try {
          await replacePendingBuyState(env, {
            tradeDate: date,
            sourceRecoDate: signalDate ?? null,
            status: 'halted',
            debateStatus: 'skipped',
            errorMessage: PREMARKET_RESTRICTIONS_HALT_REASON,
            pendingBuys: [],
            meta: {
              status: 'halted',
              reason: PREMARKET_RESTRICTIONS_HALT_REASON,
            },
          })
        } catch (persistError) {
          const message = persistError instanceof Error ? persistError.message : String(persistError)
          throw new Error(`premarket_wait:trading_restrictions_halt_persist_failed:${message.slice(0, 160)}`)
        }
        await notifyPremarketRestrictionsDeadlineHalt(env, {
          date,
          deadlineTw: check.deadlineTw,
          caller: 'premarket_pre_dispatch',
          reason: failure.reason,
          completeness: failure.completeness,
        })
        return
      }
      if (!alreadyFinalized) {
        await notifyTradingRestrictionEvidenceIncomplete(
          env, date, 'premarket_pre_dispatch', failure.reason, failure.completeness,
        )
      }
      throw new Error(`premarket_wait:trading_restrictions_unavailable:${failure.reason.slice(0, 160)}`)
    }
  }
}

const defaultDependencies = {
  assertPremarketRiskReadable,
  readPremarketNoEntryDay,recordNoEntryPendingRun,
  singlePlanContext,dispatchSinglePlan,finalizeSinglePlan,ensurePaperCorporateSource,
  contextIdentity, fetchAndStoreUSLeading, runDailyNewsAnalysis, getPrevTradingDay,
  recoverPaperMorningSetup, loadPendingBuySnapshot,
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
      const rawCfg = await env.KV?.get?.('trading:config', 'json').catch(() => null)
      const pastDeadline = isPastPremarketOptionalSourcesDeadline(date, paperExecutionNow(), rawCfg).past
      if (pastDeadline && dailyPlanOwner(env)) {
        // SPEC §G: past configured deadline (default 08:00 TW), refresh optional sources best-effort
        // and let singlePlanContext degrade missing/stale sources into missing_sources + alert.
        await deps.fetchAndStoreUSLeading(env).catch((error) => {
          console.warn('[premarket] optional us-leading unavailable past deadline:', String(error).slice(0, 200))
          return null
        })
        await deps.runDailyNewsAnalysis(env).catch((error) => {
          console.warn('[premarket] optional news-analyst unavailable past deadline:', String(error).slice(0, 200))
          return null
        })
      } else {
        // Single plan only: three non-wait failures (e.g. LLM 5xx) would end the context stage before the deadline,
        // and an ended stage never reaches the 08:00 degraded path.
        const waitFor = async <T>(source: string, run: () => Promise<T>): Promise<T> => {
          try { return await run() } catch (error) {
            if (!dailyPlanOwner(env) || String(error).includes('premarket_wait:')) throw error
            throw new Error(`premarket_wait:${source}:${String(error).slice(0, 300)}`)
          }
        }
        const us = await waitFor('us-leading', () => deps.fetchAndStoreUSLeading(env))
        if (!isReadyUSSignal(us,date)) throw new Error('premarket_wait:us-leading')
        await waitFor('news-analyst', () => deps.runDailyNewsAnalysis(env))
      }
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
        await deps.ensurePaperCorporateSource(env,date); await deps.settle(env)
        return {next:'allocate',followups:['market-health'],receipt:{...input,warmup}}
      }
      await deps.recoverPaperMorningSetup(env,date,deps.settle)
      return {next:'replan:0',followups:['market-health'],receipt:{...input,warmup}}
    }
    if(stage==='allocate') {
      if(!dailyPlanOwner(env))throw new Error('premarket_owner_mismatch')
      if(input.entry_decision==='no_new_entries') {
        // No plan is dispatched or finalized; the explicit empty run records the decision. Paper trades exits only.
        const runId=await deps.recordNoEntryPendingRun(env,date,input)
        return {next:'publish:0',receipt:{...input,plan_id:null,pending_run_id:runId}}
      }
      await deps.assertPremarketRiskReadable(
        env,
        date,
        typeof input.signal_date === 'string' ? input.signal_date : undefined,
      )
      const planId=await deps.dispatchSinglePlan(env,input)
      await guard()
      await deps.recoverPaperMorningSetup(env,date,deps.settle)
      return {next:'publish:0',receipt:{...input,plan_id:planId}}
    }
    const round = Number(stage.split(':')[1])
    if (stage.startsWith('debate:')) {
      if (dailyPlanOwner(env)) {
        return {next:null,receipt:{...input,advisory_debate:'retired'}}
      }
      return {next:`replan:${round}`,receipt:{...input,advisory_debate:'retired'}}
    }
    if (stage.startsWith('replan:')) {
      if(dailyPlanOwner(env))return {next:'publish:0',receipt:input}
      const debatedPlanId = (await deps.readL4PortfolioPlan(env))?.plan_id ?? null
      const cfg = await deps.getTradingConfig(env.KV)
      if (cfg.l4Distribution && !await deps.flushL4Replans(env,String(input.signal_date)))
        throw new Error('premarket_l4_replan_delivery_failed')
      await guard()
      return {next:`publish:${round}`,receipt:{...input,debated_plan_id:debatedPlanId}}
    }
    if(dailyPlanOwner(env)) {
      await guard()
      if(input.entry_decision==='no_new_entries')
        return {next:null,receipt:{...input,ready:true,pending_status:'empty',plan_id:null,symbols:[]}}
      return {next:null,receipt:await deps.finalizeSinglePlan(env,date,input)}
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
    // Empty/halted are explicit outcomes; never mistake a missing/error snapshot for readiness.
    if (!['ready','empty','halted'].includes(String(state.meta?.status))) throw new Error('premarket_wait:pending_publication')
    await guard()
    if (cfg.l4Distribution && (await deps.readL4PortfolioPlan(env))?.plan_id !== publishedPlanId)
      throw new Error('premarket_wait:l4_head_changed')
    return {next:null,receipt:{...input,ready:true,pending_status:state.meta?.status,
      pending_run_id:state.meta?.run_id,plan_id:publishedPlanId,symbols:state.pendingBuys.map(row=>row.symbol)}}
  }
}

// Card #956 (P3 ops 956-b4): Additive PG-native SQL constants (D1 runtime untouched).
export const PREMARKET_EVENT_WORK_PG_SQL = {
  loadHeldSymbols: {
    statementKey: 'paper:read:e1d003376708f085',
    pgSql: `SELECT symbol
  FROM paper.paper_positions
 WHERE account_id = $1 AND shares > 0`,
  },
  loadEveningPipelineStatus: {
    statementKey: 'ops:read:1d2643cf53cab19f',
    pgSql: `SELECT status
  FROM ops.pipeline_stage_runs
 WHERE business_date = $1 AND stage = 'pipeline_execution'`,
  },
} as const
