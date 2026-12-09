import type { Bindings } from '../types'
import { runPremarketProducerTask } from './premarketProducerStatus'
import { runWeeklyCleanup, runWeeklyLocalMaintenance } from './localMaintenance'
import { runDailySnapshot } from './paperWorkerTasks'
import { runEODExit } from './paperExitTasks'
import { runEodExitUnderIntradayLease } from './eodExitLease'
import { runWeeklyModelRegistryCheck } from './controllerWorkflows'
import { databaseForTable } from './dataDomainRegistry'
import { eodExitSchedule } from './schedulerManifestGovernance'

interface WorkerCronDeps {
  cron: string
  env: Bindings
  ctx: ExecutionContext
  twTodayStr: string
  runWithLog: (task: string, fn: () => Promise<string>) => void
  runPreMarketWarmup: (env: Bindings) => Promise<string>
  settlePaperT2: (env: Bindings) => Promise<void>
  runIntradayHeartbeat: (env: Bindings, ctx: ExecutionContext, twTodayStr: string) => Promise<void>
  runIntradayRescore: (env: Bindings, cron: string, twTodayStr: string) => Promise<string>
}

export async function handleWorkerDomainCron(deps: WorkerCronDeps): Promise<boolean> {
  const { cron, env, ctx, twTodayStr, runWithLog, runPreMarketWarmup, settlePaperT2, runIntradayHeartbeat, runIntradayRescore } = deps

  if (cron === '50 0 * * 1-5') {
    runWithLog('pre-market-warmup', async () => {
      const { ensurePremarketEventChain } = await import('./premarketEventChain')
      return `${await runPreMarketWarmup(env)}; ${await ensurePremarketEventChain(env,twTodayStr)}`
    })
    return true
  }
  if (cron === '15 23 * * SUN-THU') {
    runWithLog('morning-setup', async () => {
      const { ensurePremarketEventChain } = await import('./premarketEventChain')
      return ensurePremarketEventChain(env,twTodayStr)
    })
    return true
  }

  if (cron === '15 9 * * 1-5') {
    runWithLog('evening-chain', async () => 'SKIP: legacy Cloudflare 17:15 cron disabled; GCP Scheduler owns TW 22:00 evening-chain')
    return true
  }

  if (cron === '30 9 * * 1-5') {
    runWithLog('pipeline', async () => 'SKIP: legacy direct pipeline cron disabled; GCP Scheduler must trigger TW 22:00 evening-chain root')
    return true
  }

  if (cron === '20 10 * * 1-5') {
    runWithLog('adapt', async () => {
      const { runAdaptiveUpdate } = await import('./adaptiveEngine')
      return runAdaptiveUpdate(env)
    })
    return true
  }

  if (cron === '0 19 * * *') {
    runWithLog('debate-memory-retention', async () => {
      const { deleteExpiredDebateMemory } = await import('./debateMemoryRetention')
      return deleteExpiredDebateMemory(databaseForTable(env, 'debate_memory'))
    })
    return true
  }

  if (cron === eodExitSchedule().cron) {
    runWithLog('eod-exit', async () => {
      await runEodExitUnderIntradayLease(env, () => runEODExit(env))
      return 'EOD exit done'
    })
    return true
  }

  if (cron === '20 6 * * 1-5') {
    runWithLog('daily-snapshot', async () => {
      const snapshot = await runDailySnapshot(env)
      return `Daily snapshot done; l4_reward=${snapshot?.l4Reward?.status ?? 'not_evaluated'}:${snapshot?.l4Reward?.reason ?? ''}`
    })
    return true
  }

  if (['* 1-5 * * 1-5', '* 1-4 * * 1-5', '0-30 5 * * 1-5'].includes(cron)) {
    await runIntradayHeartbeat(env, ctx, twTodayStr)
    return true
  }

  if (['0 2 * * 1-5', '0 3 * * 1-5', '0 4 * * 1-5', '30 4 * * 1-5'].includes(cron)) {
    runWithLog('intraday-rescore', async () => runIntradayRescore(env, cron, twTodayStr))
    return true
  }

  if (cron === '30 22 * * SUN-THU') {
    runWithLog('us-leading', async () => {
      const { fetchAndStoreUSLeading } = await import('./usLeading')
      const signal = await fetchAndStoreUSLeading(env)
      const { ensurePremarketEventChain } = await import('./premarketEventChain')
      await ensurePremarketEventChain(env,twTodayStr)
      return signal ? `SOX ${((signal.sox_return ?? 0) * 100).toFixed(1)}% | ${signal.sentiment}` : 'us-leading failed'
    })
    ctx.waitUntil((async () => {
      const { refreshUsdTwdRate } = await import('./usdTwdRate')
      await refreshUsdTwdRate(env)
    })().catch((e) => console.warn('[usd-twd] refresh failed:', e)))
    return true
  }

  if (cron === '45 22 * * SUN-THU') {
    runWithLog('news-analyst', () => runPremarketProducerTask('news-analyst', async () => {
      const { runDailyNewsAnalysis } = await import('./newsAnalyst')
      const report = await runDailyNewsAnalysis(env as any)
      const { ensurePremarketEventChain } = await import('./premarketEventChain')
      await ensurePremarketEventChain(env,twTodayStr)
      return `bias=${report.bias} conf=${report.confidence.toFixed(2)} factors=${report.key_factors.length}`
    }))
    return true
  }

  if (cron === '*/10 23 * * SUN-THU' || cron === '*/10 0 * * 1-5' || cron === '50 22 * * SUN-THU') {
    runWithLog('premarket-evidence-watchdog', async () => {
      const { runPremarketEvidenceWatchdog } = await import('./premarketEvidenceWatchdog')
      return runPremarketEvidenceWatchdog(env)
    })
    return true
  }

  if (cron === '25 10 * * 1-5') {
    runWithLog('daily-report', async () => {
      const { generateDailyReport } = await import('./dailyReport')
      const reportSummary = await generateDailyReport(env)
      let triggers = 'skip'
      try {
        const { getTradingConfig } = await import('./tradingConfig')
        const cfg = await getTradingConfig(env.KV)
        const { checkRollingSharpe, checkDailyDrawdown } = await import('./riskTriggers')
        const sharpeTh = (cfg as any)?.risk?.sharpe_rolling_threshold ?? 0.5
        const ddTh = (cfg as any)?.risk?.dd_spike_threshold ?? 0.08
        const [sharpe, drawdown] = await Promise.all([
          checkRollingSharpe(env, sharpeTh),
          checkDailyDrawdown(env, ddTh),
        ])
        triggers = `sharpe:${sharpe} | dd:${drawdown}`
      } catch (e: any) {
        triggers = `hook_error(${String(e?.message ?? e).slice(0, 40)})`
      }
      return `${reportSummary} | triggers[${triggers}]`
    })
    return true
  }

  if (cron === '0 20 * * 6') {
    runWithLog('weekly-cleanup', async () => {
      const cleanup = await runWeeklyCleanup(env)
      if (!cleanup.ok) throw new Error(`weekly_cleanup_failed:${JSON.stringify(cleanup.tasks.filter((task) => !task.ok))}`)
      const registry = await runWeeklyModelRegistryCheck(env)
      const maintenance = await runWeeklyLocalMaintenance(env)
      if (!maintenance.ok) throw new Error(`weekly_maintenance_failed:${JSON.stringify(maintenance.tasks.filter((task) => !task.ok))}`)
      return `weekly cleanup done: local maintenance + D1 model-registry readback; lifecycle dry-run enforced; ${registry}; release training is OOF scheduled/manual only`
    })
    return true
  }

  if (cron === '30 22 * * 6') {
    runWithLog('sector-leaders', async () => {
      const { computeSectorLeaders } = await import('./sectorCorrelation')
      const result = await computeSectorLeaders(env)
      return `sectors=${result.sectorCount} leaders=${result.leaderCount}`
    })
    return true
  }

  return false
}
