import type { Bindings } from '../types'
import { runPremarketProducerTask } from './premarketProducerStatus'
import { runWeeklyCleanup, runWeeklyLocalMaintenance } from './localMaintenance'
import { runDailySnapshot } from './paperWorkerTasks'
import { runEODExit } from './paperExitTasks'
import { runEodExitUnderIntradayLease } from './eodExitLease'
import { runWeeklyModelRegistryCheck } from './controllerWorkflows'
import { eodExitSchedule } from './schedulerManifestGovernance'

interface WorkerCronDeps {
  cron: string
  env: Bindings
  ctx: ExecutionContext
  twTodayStr: string
  tradingDayConfirmed?: boolean
  runWithLog: (task: string, fn: () => Promise<string>) => void
  runPreMarketWarmup: (env: Bindings) => Promise<string>
  settlePaperT2: (env: Bindings) => Promise<void>
  runIntradayHeartbeat: (env: Bindings, ctx: ExecutionContext, twTodayStr: string, options?: { tradingDayConfirmed?: boolean }) => Promise<void>
  runIntradayRescore: (env: Bindings, cron: string, twTodayStr: string, options?: { tradingDayConfirmed?: boolean; executionCtx?: ExecutionContext }) => Promise<string>
}

export async function handleWorkerDomainCron(deps: WorkerCronDeps): Promise<boolean> {
  const { cron, env, ctx, twTodayStr, tradingDayConfirmed, runWithLog, runPreMarketWarmup, settlePaperT2, runIntradayHeartbeat, runIntradayRescore } = deps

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

  if (cron === eodExitSchedule().cron) {
    runWithLog('eod-exit', async () => {
      await runEodExitUnderIntradayLease(env, () => runEODExit(env, {
        tradingDayConfirmed: tradingDayConfirmed === true,
        executionCtx: ctx,
      }))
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
    await runIntradayHeartbeat(env, ctx, twTodayStr, { tradingDayConfirmed: tradingDayConfirmed === true })
    return true
  }

  if (['0 2 * * 1-5', '0 3 * * 1-5', '0 4 * * 1-5', '30 4 * * 1-5'].includes(cron)) {
    runWithLog('intraday-rescore', async () => runIntradayRescore(env, cron, twTodayStr, {
      tradingDayConfirmed: tradingDayConfirmed === true,
      executionCtx: ctx,
    }))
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
    return true
  }

  if (cron === '45 22 * * SUN-THU') {
    runWithLog('news-analyst', () => runPremarketProducerTask('news-analyst', async () => {
      const { newsAnalystRunSummary, runDailyNewsAnalysis } = await import('./newsAnalyst')
      const report = await runDailyNewsAnalysis(env as any)
      const { ensurePremarketEventChain } = await import('./premarketEventChain')
      await ensurePremarketEventChain(env,twTodayStr)
      return newsAnalystRunSummary(report)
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
