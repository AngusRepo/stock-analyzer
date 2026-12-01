import assert from 'node:assert/strict'
import fs from 'node:fs'
import path from 'node:path'
import test from 'node:test'

const workerRoot = path.resolve(process.cwd())
const repoRoot = path.resolve(workerRoot, '..')
const routeSource = fs.readFileSync(path.join(workerRoot, 'src/routes/other.ts'), 'utf8')
const frontendSource = fs.readFileSync(path.join(repoRoot, 'frontend/src/pages/PipelinePage.tsx'), 'utf8')
const apiClientSource = fs.readFileSync(path.join(repoRoot, 'frontend/src/lib/apiClient.ts'), 'utf8')
const apiSource = fs.readFileSync(path.join(repoRoot, 'frontend/src/lib/api.ts'), 'utf8')

function section(source: string, start: string, end: string): string {
  const from = source.indexOf(start)
  const to = source.indexOf(end, from + start.length)
  assert(from >= 0 && to > from, 'contract section anchors must exist')
  return source.slice(from, to)
}

test('daily pipeline view exits before full recommendation hydration', () => {
  const route = section(routeSource, "recommendations.get('/daily'", "recommendations.get('/history'")
  const earlyReturn = route.indexOf("if (view === 'pipeline')")
  const fullHydration = route.indexOf('const coreResult = await')
  assert(earlyReturn >= 0, 'daily recommendations must expose pipeline view')
  assert(fullHydration > earlyReturn, 'pipeline view must return before full recommendation hydration')
  assert(route.includes("const view = resolveDailyRecommendationView(c.req.query('view'))"))
  assert(route.includes('...pipelinePayload'))
})

test('pipeline payload uses aggregate-only SQL and excludes heavy recommendation fields', () => {
  const helper = section(routeSource, 'async function buildDailyPipelineViewPayload(', 'function formatAbsTwdAmountFromBillion')
  assert(helper.includes('WITH eligible AS'))
  assert(helper.includes('COUNT(*) AS count'))
  assert(helper.includes('GROUP BY sector'))
  assert(helper.includes('buildDailyPipelineSummaries'))
  assert(helper.includes("schema_version: 'daily_pipeline_view_v1'"))
  for (const field of ['counts', 'funnel_summary', 'strategy_summary', 'sector_summary', 'generated_at']) {
    assert(helper.includes(field), `pipeline payload missing ${field}`)
  }
  assert(!/SELECT\s+r\.\*/i.test(helper), 'pipeline SQL must never SELECT r.*')
  for (const heavy of [
    'prediction_forecast_data',
    'screener_funnel_timeline',
    'evidence_links',
    'alpha_context',
    'alpha_allocation',
    'ml_vote_summary',
    'canonical_broker_rank_daily',
    'canonical_broker_flow_daily',
  ]) {
    assert(!helper.includes(heavy), `pipeline aggregate must exclude heavy hydration: ${heavy}`)
  }
  assert(routeSource.includes('const DAILY_PIPELINE_VIEW_MAX_BYTES = 512_000'))
  assert(routeSource.includes('const DAILY_PIPELINE_STRATEGY_LIMIT = 64'))
  assert(routeSource.includes('const DAILY_PIPELINE_PAIRWISE_LIMIT = 120'))
  assert(helper.includes('new TextEncoder().encode(JSON.stringify(payload)).byteLength'))
  assert(helper.includes('daily_pipeline_view_payload_too_large'))
  assert(helper.includes('compactDailyPipelineStrategySummary'))
  const compactStrategy = section(
    routeSource,
    'function compactDailyPipelineStrategySummary(',
    'async function buildDailyPipelineViewPayload(',
  )
  assert(!compactStrategy.includes('symbols: row.symbols'))
  assert(!compactStrategy.includes('overlap_metrics'))
  assert(compactStrategy.includes('.slice(0, DAILY_PIPELINE_STRATEGY_LIMIT)'))
  assert(compactStrategy.includes('.slice(0, DAILY_PIPELINE_PAIRWISE_LIMIT)'))
  assert(compactStrategy.includes('strategies_total_count: rawStrategies.length'))
  assert(compactStrategy.includes('pairwise_total_count: rawPairwise.length'))
  assert(compactStrategy.includes('pairwise_truncated: rawPairwise.length > pairwise.length'))
  assert(compactStrategy.includes('archived_unresolved: summary.archived_unresolved'))
})

test('pipeline strategy summary projects strategy ids in SQL without full evidence blobs', () => {
  const summaryBuilder = section(routeSource, 'async function buildDailyPipelineSummaries(', 'type DailyPipelineSectorAggregateRow')
  const stageRows = fs.readFileSync(path.join(workerRoot, 'src/lib/funnelStageStrategyRows.ts'), 'utf8')
  assert(summaryBuilder.includes("loadFunnelStageStrategyRows(opsDb, archiveEnv, latestRun.run_id, 'final_selection', archiveReader)"))
  // Archived evidence that cannot be read back is surfaced, not silently dropped.
  assert(summaryBuilder.includes('archived_unresolved: archivedUnresolved'))
  assert(stageRows.includes('JOIN json_each('))
  assert(stageRows.includes("json_extract(i.evidence, '$.strategy_pool_ids')"))
  assert(stageRows.includes('CAST(strategy.value AS TEXT) AS strategy_id'))
  // Only archive pointers (not full evidence blobs) leave D1; their ids come from R2.
  assert(stageRows.includes('CASE WHEN strategy.type IS NULL THEN i.evidence END AS archived_evidence'))
  for (const source of [summaryBuilder, stageRows]) {
    assert(!/SELECT\s+symbol\s*,\s*evidence/i.test(source))
    assert(!source.includes('parseJsonObject(row.evidence)'))
  }
})
test('complete counters and same-run signals feed semantic UI metrics', () => {
  const helper = section(routeSource, 'async function buildDailyPipelineSummaries(', 'type DailyPipelineSectorAggregateRow')
  // Per-layer elimination reasons ride on the same layers (formal ML gate reasons from the same run).
  assert(helper.includes('buildDailyFunnelLayers(latestRun, stageRows ?? [], signalCounts, reasonRows)'))
  assert(helper.includes("AND stage = 'layer3_formal_ml_gate'"))
  assert(helper.includes('emerging_count, metadata, created_at'))
  assert(helper.includes('.bind(date, seedSymbols?.symbols'))
  assert(!helper.includes('created_at>=?'))
  assert(helper.includes('symbol IN (SELECT value FROM json_each(?))'))
  // v3 flow page consumes the layers (counts + reason_counts) through the convergence builder.
  assert(frontendSource.includes('funnelSteps(layers)'))
  assert(frontendSource.includes("Array.isArray(funnelSummary?.layers)"))
})

test('frontend requests pipeline aggregate with cancellation and independent loading boundaries', () => {
  assert(frontendSource.includes("view: 'pipeline', signal, timeoutMs: 15_000"))
  assert(frontendSource.includes('queryTtl.dailyDecision'))
  assert(frontendSource.includes('PipelinePanelLoading'))
  assert(frontendSource.includes('PipelinePanelError'))
  assert(frontendSource.includes('pbIsError'))
  assert(frontendSource.includes('recIsError'))
  assert(frontendSource.includes('riskAuditIsError'))
  assert(!frontendSource.includes('const isLoading = recLoading || pbLoading'))
  assert(!frontendSource.includes('queryFn: () => recommendationsApi.daily()'))
  assert(apiSource.includes("view?: 'full' | 'card' | 'pipeline'"))
  assert(apiSource.includes('ApiRequestOptions'))
  assert(apiClientSource.includes('signal?: AbortSignal'))
  assert(apiClientSource.includes('timeoutMs?: number'))
})

test('strategy rows carry display_name from the same active-registry read (no extra query)', () => {
  const summaries = section(routeSource, 'async function buildDailyPipelineSummaries(', 'function compactDailyPipelineStrategySummary(')
  const registryReads = summaries.match(/FROM strategy_spec_registry/g) ?? []
  assert.equal(registryReads.length, 1, 'one registry read feeds both active ids and names')
  assert(summaries.includes('SELECT strategy_id, name\n      FROM strategy_spec_registry'))
  assert(summaries.includes('display_name: strategyDisplayNames.get(strategy_id) ?? null'))
  const compactStrategy = section(routeSource, 'function compactDailyPipelineStrategySummary(', 'async function buildDailyPipelineViewPayload(')
  assert(compactStrategy.includes('display_name: row.display_name ?? null'))
})

test('pipeline summary reads fan out in parallel after the run lookup', () => {
  const summaries = section(routeSource, 'async function buildDailyPipelineSummaries(', 'type DailyPipelineSectorAggregateRow')
  const afterRun = summaries.slice(summaries.indexOf('if (!latestRun?.run_id)'))
  // One Promise.all for the run header, one for everything that depends on it; signalCounts is the
  // only chained read (seed list from ops-db, then core-db).
  assert.equal((afterRun.match(/await Promise\.all\(/g) ?? []).length, 1)
  const fanOut = afterRun.slice(afterRun.indexOf('await Promise.all('))
  for (const read of ['FROM screener_funnel_items\n     WHERE run_id = ?\n     GROUP BY stage', 'seedSignalCounts()',
    'rawMatrixRowsRead,', 'referenceCountRead,', 'matrixRunRead,', "'final_selection', archiveReader", 'FROM strategy_spec_registry']) {
    assert(fanOut.includes(read), `parallel fan-out missing ${read}`)
  }
  // The learning-db reads are named (their SQL is extracted by contract tests) but started un-awaited,
  // so they are in flight together with the rest of the fan-out.
  for (const name of ['rawMatrixRowsRead', 'referenceCountRead', 'matrixRunRead']) {
    assert(afterRun.includes(`const ${name} = learningDb.prepare(\``), `${name} must start un-awaited`)
    assert(afterRun.indexOf(`const ${name} =`) < afterRun.indexOf('await Promise.all('))
  }
  assert(afterRun.includes('FROM strategy_label_matrix_v4') && afterRun.includes('FROM selection_reference_snapshots_v1'))
  // Seed list stays on the (run_id, stage, decision) index.
  assert(summaries.includes('GROUP BY +symbol'))
})
