import assert from 'node:assert/strict'
import test from 'node:test'
import { QueryClient } from '@tanstack/react-query'
import {
  buildStrategyReadPath,
  buildStrategyStaleBanner,
  deriveStrategyLabState,
  formatStrategyStaleTime,
  STRATEGY_EVIDENCE_PROFILES_QUERY_KEY,
  STRATEGY_LAB_QUERY_RETRY,
  STRATEGY_LAB_QUERY_STALE_MS,
  STRATEGY_LAB_QUERY_TIMEOUT_MS,
  STRATEGY_LEARNING_QUERY_KEY,
  STRATEGY_NOTICE_EMPTY_SPECS,
  STRATEGY_NOTICE_EVIDENCE_UNAVAILABLE,
  STRATEGY_NOTICE_LEARNING_UNAVAILABLE,
  STRATEGY_NOTICE_SPECS_UNAVAILABLE,
  STRATEGY_SPECS_QUERY_KEY,
} from './strategyLabState'

const sampleSpec = {
  id: 'strat_a',
  version: 'v1',
  name: '策略 A',
  status: 'active',
  description: 'desc',
} as any

const sampleLearningRow = {
  ...sampleSpec,
  learning: {
    evidence_available: true,
    reward_owner: 'selection_edge_v4',
    reward_unit: 'return_fraction',
    reward_state: 'ready',
    rolling_samples: 50,
    rolling_reward_dates: 30,
    rolling_hit_rate: 0.6,
    rolling_avg_return_pct: 0.012,
  },
} as any

const sampleLearning = {
  success: true,
  mode: 'read_only',
  version: 'v1',
  date: '2026-12-11',
  spec_source: 'registry',
  specs: [sampleLearningRow],
  promotion_gate: [],
} as any

const sampleSpecs = {
  success: true,
  mode: 'read_only',
  source: 'registry',
  specs: [sampleSpec],
} as any

const sampleEvidence = {
  success: true,
  mode: 'read_only',
  source: 'registry',
  schema_version: 'strategy-specific-evidence-profile-v1',
  runtime_strategy_count: 1,
  profile_count: 1,
  complete: true,
  multi_horizon_authority: 'formal_owner',
  multi_horizon_coverage: [{ horizon_days: 3, outcome_rows: null }],
  coverage_source: 'presence_probe',
  coverage_as_of: null,
  lanes: {
    formal: { lane_id: 'formal_adaptive_policy', production_effect: true, formal_policy_lineage: null },
    threshold_route_shadow: { lane_id: 'strategy_threshold_route_shadow', production_effect: false },
    multi_horizon_formal: { lane_id: 'strategy_multi_horizon_formal_evidence', production_effect: false },
  },
  profiles: [{ strategy_id: 'strat_a', strategy_version: 'v1', primary_horizon_days: 5, required_metrics: [] }],
} as any

const toRegistryRow = (spec: any) => ({ ...spec, fromRegistry: true })
const toLearningRow = (row: any) => row

test('deriveStrategyLabState: single failure never clears other two streams and emits exact 4 notices', () => {
  // 1) evidence-profiles rejects -> learning & specs remain, exact notice
  const evFail = deriveStrategyLabState({
    learningData: sampleLearning,
    learningError: null,
    learningPending: false,
    specsData: sampleSpecs,
    specsError: null,
    specsPending: false,
    evidenceData: undefined,
    evidenceError: new Error('503 overloaded'),
    evidencePending: false,
    toRegistryRow,
    toLearningRow,
  })
  assert.equal(evFail.error, null)
  assert.equal(evFail.rows.length, 1)
  assert.equal(evFail.learning, sampleLearning)
  assert.deepEqual(evFail.profiles, [])
  assert.equal(evFail.notice, STRATEGY_NOTICE_EVIDENCE_UNAVAILABLE)

  // 2) learning rejects -> specs rows remain via toRegistryRow, exact notice
  const learnFail = deriveStrategyLabState({
    learningData: undefined,
    learningError: new Error('503 overloaded'),
    learningPending: false,
    specsData: sampleSpecs,
    specsError: null,
    specsPending: false,
    evidenceData: sampleEvidence,
    evidenceError: null,
    evidencePending: false,
    toRegistryRow,
    toLearningRow,
  })
  assert.equal(learnFail.error, null)
  assert.equal(learnFail.rows.length, 1)
  assert.equal((learnFail.rows[0] as any).fromRegistry, true)
  assert.equal(learnFail.profiles.length, 1)
  assert.equal(learnFail.notice, STRATEGY_NOTICE_LEARNING_UNAVAILABLE)

  // 3) specs rejects -> learning rows remain, exact notice
  const specsFail = deriveStrategyLabState({
    learningData: sampleLearning,
    learningError: null,
    learningPending: false,
    specsData: undefined,
    specsError: new Error('timeout'),
    specsPending: false,
    evidenceData: sampleEvidence,
    evidenceError: null,
    evidencePending: false,
    toRegistryRow,
    toLearningRow,
  })
  assert.equal(specsFail.error, null)
  assert.equal(specsFail.rows.length, 1)
  assert.equal(specsFail.notice, STRATEGY_NOTICE_SPECS_UNAVAILABLE)

  // 4) learning returns empty specs -> exact empty notice
  const emptySpecs = deriveStrategyLabState({
    learningData: { ...sampleLearning, specs: [] },
    learningError: null,
    learningPending: false,
    specsData: sampleSpecs,
    specsError: null,
    specsPending: false,
    evidenceData: sampleEvidence,
    evidenceError: null,
    evidencePending: false,
    toRegistryRow,
    toLearningRow,
  })
  assert.equal(emptySpecs.error, null)
  assert.equal(emptySpecs.rows.length, 1)
  assert.equal(emptySpecs.notice, STRATEGY_NOTICE_EMPTY_SPECS)

  // 5) both learning and specs reject -> error state
  const bothFail = deriveStrategyLabState({
    learningData: undefined,
    learningError: new Error('ledger down'),
    learningPending: false,
    specsData: undefined,
    specsError: new Error('specs down'),
    specsPending: false,
    evidenceData: sampleEvidence,
    evidenceError: null,
    evidencePending: false,
    toRegistryRow,
    toLearningRow,
  })
  assert.match(bothFail.error ?? '', /^Strategy APIs unavailable\. ledger=.*ledger down.*registry=.*specs down/)
  assert.deepEqual(bothFail.rows, [])
  assert.equal(bothFail.notice, null)
})

test('buildStrategyStaleBanner formats Taiwan time and prefers oldest stale timestamp', () => {
  assert.equal(formatStrategyStaleTime('2026-12-11T14:30:00.000Z'), '12/11 22:30')
  assert.equal(buildStrategyStaleBanner(null, null), null)
  assert.equal(
    buildStrategyStaleBanner(
      { as_of: '2026-12-11T14:30:00.000Z', reason: 'source_unavailable' },
      { as_of: '2026-12-11T13:15:00.000Z', reason: 'source_unavailable' },
    ),
    '資料是舊的（12/11 21:15 的快照），最新讀取失敗',
  )
  const withStale = deriveStrategyLabState({
    learningData: { ...sampleLearning, stale: { as_of: '2026-12-11T14:30:00.000Z', reason: 'source_unavailable' } },
    learningError: null,
    learningPending: false,
    specsData: sampleSpecs,
    specsError: null,
    specsPending: false,
    evidenceData: sampleEvidence,
    evidenceError: null,
    evidencePending: false,
    toRegistryRow,
    toLearningRow,
  })
  assert.equal(withStale.staleBanner, '資料是舊的（12/11 22:30 的快照），最新讀取失敗')
})

test('strategyLab reload appends fresh=1 on learning and evidence-profiles while automatic load omits it', async () => {
  assert.equal(STRATEGY_LAB_QUERY_RETRY, 1)
  assert.equal(STRATEGY_LAB_QUERY_TIMEOUT_MS, 15_000)
  assert.equal(STRATEGY_LAB_QUERY_STALE_MS, 60_000)

  const seenUrls: string[] = []
  const fakeGet = async (path: string) => {
    seenUrls.push(path)
    return { success: true, path }
  }
  const qc = new QueryClient({ defaultOptions: { queries: { retry: 0 } } })
  // Automatic load (no fresh)
  await Promise.all([
    qc.fetchQuery({
      queryKey: STRATEGY_LEARNING_QUERY_KEY,
      queryFn: () => fakeGet(buildStrategyReadPath('/admin/strategy/learning')),
    }),
    qc.fetchQuery({
      queryKey: STRATEGY_SPECS_QUERY_KEY,
      queryFn: () => fakeGet(buildStrategyReadPath('/admin/strategy/specs')),
    }),
    qc.fetchQuery({
      queryKey: STRATEGY_EVIDENCE_PROFILES_QUERY_KEY,
      queryFn: () => fakeGet(buildStrategyReadPath('/admin/strategy/evidence-profiles')),
    }),
  ])
  assert.equal(seenUrls.length, 3)
  for (const url of seenUrls) {
    assert.doesNotMatch(url, /fresh=1/, `automatic load must not pass fresh=1: ${url}`)
  }

  // Reload (fresh=1 on learning & evidence-profiles, omitted on specs)
  seenUrls.length = 0
  await Promise.all([
    qc.fetchQuery({
      queryKey: STRATEGY_LEARNING_QUERY_KEY,
      queryFn: () => fakeGet(buildStrategyReadPath('/admin/strategy/learning', { fresh: true })),
      staleTime: 0,
    }),
    qc.fetchQuery({
      queryKey: STRATEGY_SPECS_QUERY_KEY,
      queryFn: () => fakeGet(buildStrategyReadPath('/admin/strategy/specs')),
      staleTime: 0,
    }),
    qc.fetchQuery({
      queryKey: STRATEGY_EVIDENCE_PROFILES_QUERY_KEY,
      queryFn: () => fakeGet(buildStrategyReadPath('/admin/strategy/evidence-profiles', { fresh: true })),
      staleTime: 0,
    }),
  ])
  assert.ok(seenUrls.includes('/admin/strategy/learning?fresh=1'), seenUrls.join(','))
  assert.ok(seenUrls.includes('/admin/strategy/evidence-profiles?fresh=1'), seenUrls.join(','))
  assert.ok(seenUrls.includes('/admin/strategy/specs'), seenUrls.join(','))

  // Learning with explicit date + fresh=1 uses & separator
  assert.equal(
    buildStrategyReadPath('/admin/strategy/learning', { date: '2026-12-11', fresh: true }),
    '/admin/strategy/learning?date=2026-12-11&fresh=1',
  )
  qc.clear()
})

test('F1: refetch/reload failure while prior data is retained emits non-silent staleBanner with oldest dataUpdatedAt', async () => {
  // 1) Pure deriveStrategyLabState: data retained + error -> non-null banner using oldest updatedAt
  const learningAt = Date.parse('2026-12-12T02:10:00.000Z') // 10:10 TW
  const evidenceAt = Date.parse('2026-12-12T01:45:00.000Z') // 09:45 TW (older)
  const bothFailedReload = deriveStrategyLabState({
    learningData: sampleLearning,
    learningError: new Error('503 overloaded'),
    learningPending: false,
    learningUpdatedAt: learningAt,
    specsData: sampleSpecs,
    specsError: null,
    specsPending: false,
    evidenceData: sampleEvidence,
    evidenceError: new Error('503 overloaded'),
    evidencePending: false,
    evidenceUpdatedAt: evidenceAt,
    toRegistryRow,
    toLearningRow,
  })
  assert.equal(bothFailedReload.error, null)
  assert.equal(bothFailedReload.notice, null)
  assert.equal(bothFailedReload.rows.length, 1)
  assert.equal(bothFailedReload.staleBanner, '最新讀取失敗；顯示 12/12 09:45 的資料')

  // 2) Single-stream refetch failure (only learning fails) still shows banner
  const singleFailedReload = deriveStrategyLabState({
    learningData: sampleLearning,
    learningError: new Error('503 overloaded'),
    learningPending: false,
    learningUpdatedAt: learningAt,
    specsData: sampleSpecs,
    specsError: null,
    specsPending: false,
    evidenceData: sampleEvidence,
    evidenceError: null,
    evidencePending: false,
    evidenceUpdatedAt: evidenceAt,
    toRegistryRow,
    toLearningRow,
  })
  assert.equal(singleFailedReload.staleBanner, '最新讀取失敗；顯示 12/12 10:10 的資料')

  // 3) Real React Query v5 QueryClient probe: initial fetch succeeds, fresh reload throws 503 -> retained data + error -> non-null banner
  const qc = new QueryClient({ defaultOptions: { queries: { retry: 0 } } })
  await qc.fetchQuery({
    queryKey: STRATEGY_LEARNING_QUERY_KEY,
    queryFn: async () => sampleLearning,
  })
  await assert.rejects(
    () => qc.fetchQuery({
      queryKey: STRATEGY_LEARNING_QUERY_KEY,
      queryFn: async () => { throw new Error('HTTP 503') },
      staleTime: 0,
    }),
    /HTTP 503/,
  )
  const qState = qc.getQueryState<typeof sampleLearning>(STRATEGY_LEARNING_QUERY_KEY)
  assert.ok(qState?.data != null, 'React Query v5 retains prior data on refetch error')
  assert.equal(qState?.status, 'error')
  const derivedFromQc = deriveStrategyLabState({
    learningData: qState?.data,
    learningError: qState?.status === 'error' ? qState.error : null,
    learningPending: false,
    learningUpdatedAt: qState?.dataUpdatedAt,
    specsData: sampleSpecs,
    specsError: null,
    specsPending: false,
    evidenceData: sampleEvidence,
    evidenceError: null,
    evidencePending: false,
    toRegistryRow,
    toLearningRow,
  })
  assert.match(derivedFromQc.staleBanner ?? '', /^最新讀取失敗；顯示 \d{2}\/\d{2} \d{2}:\d{2} 的資料$/)
  qc.clear()
})
