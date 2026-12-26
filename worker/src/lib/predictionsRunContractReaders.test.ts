import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import { execFileSync } from 'node:child_process'
import { test } from 'node:test'

// Every Worker reader of predictions.forecast_data either hydrates compact rows before the value
// leaves the Worker, or reads only paths the codec pins (ml-controller services/predictions_run_contract.py
// PINNED_PATHS / LIKE_TOKENS never move). A new reader fails here until it is classified.
// Route-level behaviour of the stocks readers: predictionsRunContractRoutes.test.ts.
const codec = readFileSync('../ml-controller/services/predictions_run_contract.py', 'utf8')
const pinnedStart = codec.indexOf('PINNED_PATHS: tuple[str, ...] = (')
const pinnedBlock = codec.slice(pinnedStart, codec.indexOf('\nLIKE_TOKENS', pinnedStart))
const ensembleKeys = [...pinnedBlock.slice(pinnedBlock.indexOf('*(f"ensemble_v2.')).matchAll(/"([\w.]+)"/g)].map((m) => `ensemble_v2.${m[1]}`)
const PINNED = new Set([...[...pinnedBlock.slice(0, pinnedBlock.indexOf('*(f"ensemble_v2.')).matchAll(/"([\w.]+)"/g)].map((m) => m[1]), ...ensembleKeys])
const pinned = (path: string) => [...PINNED].some((p) => path === p || path.startsWith(`${p}.`))

const READERS: Record<string, 'hydrates' | 'pinned_only' | 'not_predictions'> = {
  'src/routes/other.ts': 'hydrates', // /recommendations/daily; GET /ml/predict reads pinned keys only (below)
  'src/routes/paper.ts': 'hydrates', // /pending-buys card context
  'src/lib/signalStrengthBuckets.ts': 'hydrates', // Card #221: hydrates compact $rc_artifact rows before parsing signal_policy & ensemble_v2
  'src/lib/pendingBuyOrchestrator.ts': 'pinned_only', // ensemble_v2.{avg_rank,signal,semantic_version,target_semantic_version}, alpha_context, models
  'src/lib/observabilityEvents.ts': 'pinned_only', // ensemble_v2.{signal_policy,ml_threshold_policy,validation,artifact_*}
  'src/lib/runtimeTeacherEvidence.ts': 'pinned_only', // rank_score
  'src/lib/recommendationContext.ts': 'pinned_only', // rank_score of per-model rows; other helpers get hydrated rows
  'src/lib/retentionPredictionsReader.ts': 'pinned_only', // rank_score, ensemble_v2.avg_rank; whole rows go to hydrating callers
  'src/lib/riskChecks/p7Streak.ts': 'pinned_only', // ensemble_v2.{r33.role,forecast_return_5bar,signal_policy,semantic_version,...}
  'src/lib/metaLearningRewardLedger.ts': 'pinned_only',
  'src/lib/adaptiveMetaPolicyReplayRunner.ts': 'pinned_only',
  'src/lib/allocatorEvDailyLifecycle.ts': 'pinned_only', // IS NOT NULL only
  'src/lib/allocatorEvFeatureArchive.ts': 'not_predictions', // allocator_ev_feature_snapshots.forecast_data
  'src/lib/premarketPublicationReceipt.ts': 'not_predictions', // premarket_serving_predictions_v1.forecast_data (Paper serving authority, uncompacted)
  'src/lib/retentionHotWindowDrain.ts': 'not_predictions', // only the predictions CREATE TABLE text for cold-archive restore; reads no value
  'src/types.ts': 'not_predictions',
}
const read = (path: string) => readFileSync(path, 'utf8')
const between = (text: string, start: string, end: string) => {
  const from = text.indexOf(start)
  assert.ok(from >= 0, `missing: ${start}`)
  const to = text.indexOf(end, from)
  assert.ok(to > from, `missing after ${start}: ${end}`)
  return text.slice(from, to)
}

test('every Worker forecast_data reader is classified', () => {
  const files = execFileSync('git', ['grep', '-l', '-w', 'forecast_data', '--', 'src', ':!*.test.ts', ':!*.testSupport.ts', ':!src/lib/fixtures/*.json', ':!src/lib/predictionsRunContract.ts'], { encoding: 'utf8' })
    .split('\n').filter(Boolean).sort()
  assert.deepEqual(files, Object.keys(READERS).sort())
})

test('SQL json paths on forecast_data are pinned', () => {
  for (const file of Object.keys(READERS).filter((f) => READERS[f] !== 'not_predictions')) {
    for (const match of read(file).matchAll(/json_(?:extract|type)\(\s*[\w.]*forecast_data\s*,\s*'\$\.([\w.]+)'/g)) {
      assert.ok(pinned(match[1]), `${file}: $.${match[1]} is not pinned`)
    }
  }
})

test('/recommendations/daily hydrates the ensemble rows before they become prediction_forecast_data', () => {
  const block = between(read('src/routes/other.ts'), 'readDailyRecommendationPredictions(c.env, learningDb', 'row.prediction_forecast_data = ensembleByStock')
  assert.match(block, /await hydratePredictionRows\(c\.env, \[\.\.\.ensembleByStock\.values\(\)\], 'forecast_data'\)/)
})

test('/pending-buys hydrates the learning-db ensemble rows before mapping them to cards', () => {
  const paper = read('src/routes/paper.ts')
  const block = between(paper, ') AS forecast_data', 'forecastByKey.set(')
  assert.match(block, /await hydratePredictionRows\(env, ensembleRows \?\? \[\], 'forecast_data'\)/)
  // env is required, so no caller can skip hydration by omitting it.
  assert.match(paper, /sourceRecoDate: string,\n\s*env: Parameters<typeof hydratePredictionRows>\[0\],/)
})

test('GET /ml/predict reads only pinned keys, so its compact row needs no contract fetch', () => {
  const block = between(read('src/routes/other.ts'), "ml.get('/predict/:stockId'", '\n})\n')
  const keys = [...block.matchAll(/\bfd\.(\w+)/g)].map((m) => m[1])
  assert.deepEqual([...new Set(keys)].sort(), ['forecasts', 'models', 'signal'])
  for (const key of keys) assert.ok(pinned(key), key)
  assert.doesNotMatch(block, /hydratePredictionRows/)
})

test('pinned path list parsed from the codec', () => {
  for (const path of ['signal', 'models', 'forecasts', 'rank_score', 'alpha_context', 'ensemble_v2.avg_rank', 'ensemble_v2.signal_policy',
    'ensemble_v2.r33.role', 'ensemble_v2.forecast_return_5bar']) {
    assert.ok(PINNED.has(path), path)
  }
  assert.ok(!pinned('alpha_allocation') && !pinned('dispersion_diagnostics') && !pinned('ensemble_v2.r33.z'))
})
