/**
 * Card #957 (P4 paper Phase 1 Batch 957-ng):
 * Runtime TypeScript extractor invoked by `p4_paper_ng_sql_catalog.py` via `tsx`.
 *
 * Imports ALL 39 live production TypeScript modules in `957-ng` (+ `paperCorporateSource.ts`
 * deferred from PR #903) under `<repoRoot>` (argv[2]) and evaluates every exported `*_PG_SQL`
 * constant and `build*PgSql(...)` builder across ALL real production modes/arities — ZERO
 * hand-copied SQL fragments.
 */
import path from 'node:path'
import { pathToFileURL } from 'node:url'

const repoRoot = path.resolve(process.argv[2] ?? path.resolve(__dirname, '../..'))
const arity = Number(process.argv[3] ?? '2')

const TS_FILES = [
  'worker/src/lib/dailyExecutionPaperLineage.ts',
  'worker/src/lib/dateUtils.ts',
  'worker/src/lib/intradayPortfolioRisk.ts',
  'worker/src/lib/l4AccountContext.ts',
  'worker/src/lib/l4AccountReward.ts',
  'worker/src/lib/l4EntryContinuation.ts',
  'worker/src/lib/l4PortfolioPlan.ts',
  'worker/src/lib/l4Replan.ts',
  'worker/src/lib/l4RotationGate.ts',
  'worker/src/lib/l4UnfillableFeedback.ts',
  'worker/src/lib/nativePaperExecutionFrame.ts',
  'worker/src/lib/paperAccountValue.ts',
  'worker/src/lib/paperActiveChallenger.ts',
  'worker/src/lib/paperAtrOnceState.ts',
  'worker/src/lib/paperCorporateActions.ts',
  'worker/src/lib/paperCorporateOpeningBasis.ts',
  'worker/src/lib/paperCorporateSource.ts',
  'worker/src/lib/paperDailyPlan.ts',
  'worker/src/lib/paperDailyPlanRuntime.ts',
  'worker/src/lib/paperEntryTasks.ts',
  'worker/src/lib/paperExecutionEvents.ts',
  'worker/src/lib/paperExitTasks.ts',
  'worker/src/lib/paperIntradayPriceCache.ts',
  'worker/src/lib/paperKellyCalibration.ts',
  'worker/src/lib/paperOrRangeState.ts',
  'worker/src/lib/paperOrderIntent.ts',
  'worker/src/lib/paperRotationAudit.ts',
  'worker/src/lib/paperSecondBreakoutState.ts',
  'worker/src/lib/paperSellTransaction.ts',
  'worker/src/lib/paperSettlementTasks.ts',
  'worker/src/lib/paperSnapshotAudit.ts',
  'worker/src/lib/paperSwingRuntime.ts',
  'worker/src/lib/paperWorkerTasks.ts',
  'worker/src/lib/pendingBuyOrchestrator.ts',
  'worker/src/lib/pendingBuyStore.ts',
  'worker/src/lib/postExit.ts',
  'worker/src/lib/riskChecks/p1Mdd.ts',
  'worker/src/lib/riskChecks/p5Losses.ts',
  'worker/src/lib/riskChecks/p8DailyPnl.ts',
] as const

async function loadModule(relPath: string): Promise<Record<string, unknown>> {
  const full = path.join(repoRoot, relPath)
  const url = pathToFileURL(full).href
  return (await import(url)) as Record<string, unknown>
}

async function main() {
  const pgConsts: Record<string, Record<string, string>> = {}
  const pgBuilders: Record<string, Record<string, string>> = {}
  const runtimeD1ByKey: Record<string, string> = {}

  const modules: Record<string, Record<string, unknown>> = {}
  for (const rel of TS_FILES) {
    const mod = await loadModule(rel)
    modules[rel] = mod
    pgConsts[rel] = {}
    pgBuilders[rel] = {}
    for (const [name, val] of Object.entries(mod)) {
      if (name.endsWith('_PG_SQL') && typeof val === 'string') {
        pgConsts[rel][name] = val
      }
    }
  }

  // Dynamic builders across all 9 modules that have parameterized builders
  {
    const rel = 'worker/src/lib/l4AccountContext.ts'
    const mod = modules[rel] as { buildL4AccountContextStockSectorsPgSql: (n: number) => string }
    pgBuilders[rel][`buildL4AccountContextStockSectorsPgSql(${arity})`] =
      mod.buildL4AccountContextStockSectorsPgSql(arity)
  }
  {
    const rel = 'worker/src/lib/l4RotationGate.ts'
    const mod = modules[rel] as { buildL4RotationStockSectorsPgSql: (n: number) => string }
    pgBuilders[rel][`buildL4RotationStockSectorsPgSql(${arity})`] =
      mod.buildL4RotationStockSectorsPgSql(arity)
  }
  {
    const rel = 'worker/src/lib/paperIntradayPriceCache.ts'
    const mod = modules[rel] as { buildPaperIntradaySymbolMarketsPgSql: (n: number) => string }
    pgBuilders[rel][`buildPaperIntradaySymbolMarketsPgSql(${arity})`] =
      mod.buildPaperIntradaySymbolMarketsPgSql(arity)
  }
  {
    const rel = 'worker/src/lib/paperEntryTasks.ts'
    const mod = modules[rel] as {
      buildIntradayTechnicalBaselineSql: (n: number) => string
      buildIntradayTechnicalBaselinePgSql: (n: number) => string
      buildPaperEntryStockNamesPgSql: (n: number) => string
      buildPaperEntryStockSectorsPgSql: (n: number) => string
    }
    runtimeD1ByKey['market:read:437f921d4a7aa302'] = mod.buildIntradayTechnicalBaselineSql(arity)
    pgBuilders[rel][`buildIntradayTechnicalBaselinePgSql(${arity})`] =
      mod.buildIntradayTechnicalBaselinePgSql(arity)
    pgBuilders[rel][`buildPaperEntryStockNamesPgSql(${arity})`] =
      mod.buildPaperEntryStockNamesPgSql(arity)
    pgBuilders[rel][`buildPaperEntryStockSectorsPgSql(${arity})`] =
      mod.buildPaperEntryStockSectorsPgSql(arity)
  }
  {
    const rel = 'worker/src/lib/paperExitTasks.ts'
    const mod = modules[rel] as {
      buildPaperExitSellRecommendationsPgSql: (n: number) => string
      buildPaperExitUnreliableAllocatorSellSymbolsPgSql: (n: number) => string
    }
    pgBuilders[rel][`buildPaperExitSellRecommendationsPgSql(${arity})`] =
      mod.buildPaperExitSellRecommendationsPgSql(arity)
    pgBuilders[rel][`buildPaperExitUnreliableAllocatorSellSymbolsPgSql(${arity})`] =
      mod.buildPaperExitUnreliableAllocatorSellSymbolsPgSql(arity)
  }
  {
    const rel = 'worker/src/lib/paperOrderIntent.ts'
    const mod = modules[rel] as {
      buildPaperOrderIntentAcquirePgSql: (m: string) => string
      buildPaperOrderIntentRecoverPgSql: (m: string) => string
    }
    for (const mode of ['none', 'l4_only', 'l4_daily_new', 'l4_daily_continuing'] as const) {
      pgBuilders[rel][`buildPaperOrderIntentAcquirePgSql(${mode})`] =
        mod.buildPaperOrderIntentAcquirePgSql(mode)
      pgBuilders[rel][`buildPaperOrderIntentRecoverPgSql(${mode})`] =
        mod.buildPaperOrderIntentRecoverPgSql(mode)
    }
  }
  {
    const rel = 'worker/src/lib/pendingBuyOrchestrator.ts'
    const mod = modules[rel] as {
      buildPendingBuyPremarketPredictionsPgSql: (n: number) => string
      buildPendingBuyPerModelPredictionsPgSql: (n: number) => string
    }
    pgBuilders[rel][`buildPendingBuyPremarketPredictionsPgSql(${arity})`] =
      mod.buildPendingBuyPremarketPredictionsPgSql(arity)
    pgBuilders[rel][`buildPendingBuyPerModelPredictionsPgSql(${arity})`] =
      mod.buildPendingBuyPerModelPredictionsPgSql(arity)
  }
  {
    const rel = 'worker/src/lib/pendingBuyStore.ts'
    const mod = modules[rel] as {
      buildPendingBuyScoreV2BySymbolPgSql: (n: number) => string
      buildPendingBuyOpenItemsPgSql: (w: boolean) => string
      buildPendingBuyAllItemsPgSql: (w: boolean) => string
      buildPendingBuySupersedeRunsPgSql: (n?: number) => string
      hasDebateTurnsColumnInRows: (rows: ReadonlyArray<{ name?: string | null }>) => boolean
    }
    pgBuilders[rel][`buildPendingBuyScoreV2BySymbolPgSql(${arity})`] =
      mod.buildPendingBuyScoreV2BySymbolPgSql(arity)
    pgBuilders[rel]['buildPendingBuyOpenItemsPgSql(true)'] = mod.buildPendingBuyOpenItemsPgSql(true)
    pgBuilders[rel]['buildPendingBuyOpenItemsPgSql(false)'] = mod.buildPendingBuyOpenItemsPgSql(false)
    pgBuilders[rel]['buildPendingBuyAllItemsPgSql(true)'] = mod.buildPendingBuyAllItemsPgSql(true)
    pgBuilders[rel]['buildPendingBuyAllItemsPgSql(false)'] = mod.buildPendingBuyAllItemsPgSql(false)
    pgBuilders[rel]['buildPendingBuySupersedeRunsPgSql(4)'] = mod.buildPendingBuySupersedeRunsPgSql(4)
  }
  {
    const rel = 'worker/src/lib/riskChecks/p5Losses.ts'
    const mod = modules[rel] as {
      buildP5WindowRowsPgSql: (hasEnd: boolean, hasMaxId: boolean) => string
    }
    for (const hasEnd of [false, true]) {
      for (const hasMaxId of [false, true]) {
        pgBuilders[rel][`buildP5WindowRowsPgSql(${hasEnd},${hasMaxId})`] =
          mod.buildP5WindowRowsPgSql(hasEnd, hasMaxId)
      }
    }
  }

  process.stdout.write(JSON.stringify({ pgConsts, pgBuilders, runtimeD1ByKey }))
}

main().catch((err) => {
  console.error(err)
  process.exit(1)
})
