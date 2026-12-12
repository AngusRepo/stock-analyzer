import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import { DatabaseSync } from 'node:sqlite'
import test from 'node:test'
import { Hono } from 'hono'
import { adminReadRoutes } from '../routes/adminReadRoutes'
import {
  STRATEGY_REWARD_MAX_DRAWDOWN_SEMANTIC_V2,
  buildStrategyLearningSummary,
  seedDefaultStrategySpecRegistry,
} from './strategyLearning'
import { resetWorkerReadCacheMemory } from './workerReadCache'
import { workerErrorResponse } from './workerErrorResponse'
import { seedLearningNavAuthority } from './domainSchemaReplay.testSupport'

const LEARNING_SCHEMA = readFileSync('domain-schemas/learning.sql', 'utf8')
const OPS_SCHEMA = readFileSync('domain-schemas/ops.sql', 'utf8')

const PARITY_SQL_RE = /FROM strategy_label_matrix_v4 m\s+LEFT JOIN strategy_decision_log d/
const RELEASED_FLOOR_RE = /learning_retention_r/

type RecordedDb = {
  db: D1Database
  sql: DatabaseSync
  prepared: string[]
  clearPrepared: () => void
  parityCount: () => number
  releasedFloorCount: () => number
  setThrowOnPrepare: (err: Error | null) => void
}

function sqliteD1(schema: string): RecordedDb {
  const sql = new DatabaseSync(':memory:')
  sql.exec(schema)
  const prepared: string[] = []
  let throwErr: Error | null = null

  const makeStmt = (query: string, args: unknown[] = []) => ({
    bind(...values: unknown[]) {
      return makeStmt(query, values)
    },
    async first(col?: string) {
      const row = sql.prepare(query).get(...(args as any[])) as Record<string, unknown> | undefined
      if (!row) return null
      return col ? (row[col] ?? null) : row
    },
    async all() {
      return { results: sql.prepare(query).all(...(args as any[])), success: true }
    },
    async run() {
      const info = sql.prepare(query).run(...(args as any[]))
      return { success: true, meta: { changes: Number(info.changes ?? 0) } }
    },
  })

  const db = {
    prepare(query: string) {
      prepared.push(query)
      if (throwErr) throw throwErr
      return makeStmt(query)
    },
    async batch(statements: any[]) {
      const out = []
      for (const s of statements) out.push(await s.all())
      return out
    },
    async exec(query: string) {
      sql.exec(query)
      return { count: 1, duration: 0 }
    },
  } as unknown as D1Database

  return {
    db,
    sql,
    prepared,
    clearPrepared: () => { prepared.length = 0 },
    parityCount: () => prepared.filter((q) => PARITY_SQL_RE.test(q)).length,
    releasedFloorCount: () => prepared.filter((q) => RELEASED_FLOOR_RE.test(q)).length,
    setThrowOnPrepare: (err: Error | null) => { throwErr = err },
  }
}

async function createRouteFixture() {
  resetWorkerReadCacheMemory()
  const learning = sqliteD1(LEARNING_SCHEMA)
  seedLearningNavAuthority(learning.sql)
  const ops = sqliteD1(OPS_SCHEMA)
  await seedDefaultStrategySpecRegistry(learning.db, { nowIso: '2026-12-10T00:00:00.000Z' })
  learning.clearPrepared()
  ops.clearPrepared()

  const kvStore = new Map<string, string>()
  const kvPuts: Array<{ key: string; expirationTtl?: number }> = []
  const kv = {
    get: async (key: string) => kvStore.get(key) ?? null,
    put: async (key: string, value: string, options?: { expirationTtl?: number }) => {
      kvStore.set(key, value)
      kvPuts.push({ key, expirationTtl: options?.expirationTtl })
    },
    delete: async (key: string) => { kvStore.delete(key) },
  }

  const app = new Hono()
  app.onError(workerErrorResponse)
  app.route('/', adminReadRoutes as any)

  const env = {
    STOCKVISION_AUTH_TOKEN: 'service-token',
    MULTI_D1_ACTIVE_DOMAINS: 'learning,ops',
    MULTI_D1_STRICT: 'true',
    LEARNING_DB: learning.db,
    OPS_DB: ops.db,
    DB: learning.db,
    KV: kv,
  }

  const request = (path: string) =>
    app.request(path, { headers: { Authorization: 'Bearer service-token' } }, env)

  const insertMatrixRun = (opts: {
    producerRunId?: string
    signalDate?: string
    status?: string
    expectedCellCount?: number
    summaryEvaluableRows?: number | null
  } = {}) => {
    learning.sql.prepare(`
      INSERT OR REPLACE INTO strategy_label_matrix_runs_v4 (
        producer_run_id, signal_date, status, reference_candidate_count, strategy_count,
        expected_cell_count, persisted_cell_count, strategy_registry_checksum,
        labeler_version, reference_contract_version, summary_evaluable_rows
      ) VALUES (?, ?, ?, 10, 26, ?, ?, 'chk-1', 'v4', 'ref-v1', ?)
    `).run(
      opts.producerRunId ?? 'prod-2026-12-09',
      opts.signalDate ?? '2026-12-09',
      opts.status ?? 'ready',
      opts.expectedCellCount ?? 260,
      opts.expectedCellCount ?? 260,
      opts.summaryEvaluableRows === undefined ? 180 : opts.summaryEvaluableRows,
    )
  }

  const insertOpsRun = (opts: {
    businessDate?: string
    canonicalRunId?: string
    producerRunId?: string
    status?: string
    expectedDecisionRows?: number
    persistedDecisionRows?: number
    lastError?: string | null
  } = {}) => {
    ops.sql.prepare(`
      INSERT OR REPLACE INTO strategy_learning_runs (
        business_date, canonical_run_id, producer_run_id, status,
        expected_candidates, processed_candidates, strategy_count,
        expected_decision_rows, persisted_decision_rows, last_error
      ) VALUES (?, ?, ?, ?, 10, 10, 26, ?, ?, ?)
    `).run(
      opts.businessDate ?? '2026-12-09',
      opts.canonicalRunId ?? 'canon-2026-12-09',
      opts.producerRunId ?? 'prod-2026-12-09',
      opts.status ?? 'success',
      opts.expectedDecisionRows ?? 260,
      opts.persistedDecisionRows ?? 260,
      opts.lastError ?? null,
    )
  }

  const close = () => {
    learning.sql.close()
    ops.sql.close()
  }

  return { learning, ops, kvStore, kvPuts, env, request, insertMatrixRun, insertOpsRun, close }
}

test('finalized date returns valid recorded health with 0 parity SQL and hits memory/KV cache, ?fresh=1 bypasses', async () => {
  const f = await createRouteFixture()
  try {
    f.insertMatrixRun({ signalDate: '2026-12-09', producerRunId: 'prod-1209', expectedCellCount: 260, summaryEvaluableRows: 180 })
    f.insertOpsRun({ businessDate: '2026-12-09', producerRunId: 'prod-1209', status: 'success', expectedDecisionRows: 260, persistedDecisionRows: 260 })

    const res1 = await f.request('/api/admin/strategy/learning?date=2026-12-09')
    assert.equal(res1.status, 200)
    assert.equal(res1.headers.get('X-SV-Cache'), 'miss')
    const body1 = await res1.json() as any
    assert.equal(body1.success, true)
    assert.equal(body1.decision_evidence_health.latest_record_status, 'valid')
    assert.equal(body1.decision_evidence_health.latest_valid_date, '2026-12-09')
    assert.equal(body1.decision_evidence_health.requested_date_status, 'ready')
    assert.equal(body1.decision_evidence_health.reason, 'canonical_matrix_log_parity_verified_at_finalize')
    assert.equal(body1.decision_evidence_health.expected_rows, 260)
    assert.equal(body1.decision_evidence_health.matrix_rows, 260)
    assert.equal(body1.decision_evidence_health.decision_rows, 260)
    assert.equal(body1.decision_evidence_health.matrix_evaluable_rows, 180)
    assert.equal(body1.decision_evidence_health.decision_evaluable_rows, 180)
    assert.equal(body1.decision_evidence_health.mismatch_rows, 0)
    assert.equal(f.learning.parityCount(), 0, 'GET must not execute live grid parity SQL')
    assert.equal(f.learning.releasedFloorCount(), 0, 'GET must not read released floor')
    assert.ok(f.ops.prepared.length === 1, 'ops DB should be queried exactly once')

    // Second request hits isolate memory cache with 0 D1 prepares.
    f.learning.clearPrepared()
    f.ops.clearPrepared()
    const res2 = await f.request('/api/admin/strategy/learning?date=2026-12-09')
    assert.equal(res2.status, 200)
    assert.equal(res2.headers.get('X-SV-Cache'), 'memory')
    assert.equal(f.learning.prepared.length, 0)
    assert.equal(f.ops.prepared.length, 0)
    assert.deepEqual(await res2.json(), body1)

    // Clearing isolate memory still hits KV cache with 0 D1 prepares.
    resetWorkerReadCacheMemory()
    const resKv = await f.request('/api/admin/strategy/learning?date=2026-12-09')
    assert.equal(resKv.status, 200)
    assert.equal(resKv.headers.get('X-SV-Cache'), 'kv')
    assert.equal(f.learning.prepared.length, 0)
    assert.equal(f.ops.prepared.length, 0)
    assert.deepEqual(await resKv.json(), body1)

    // ?fresh=1 bypasses cache and queries D1 without running parity.
    const resFresh = await f.request('/api/admin/strategy/learning?date=2026-12-09&fresh=1')
    assert.equal(resFresh.status, 200)
    assert.equal(resFresh.headers.get('X-SV-Cache'), 'bypass')
    assert.ok(f.learning.prepared.length > 0)
    assert.equal(f.learning.parityCount(), 0)
  } finally {
    f.close()
  }
})

test('summary_evaluable_rows NULL fills 0 and appends :evaluable_unrecorded without reading decision log for parity', async () => {
  const f = await createRouteFixture()
  try {
    f.insertMatrixRun({ signalDate: '2026-12-09', producerRunId: 'prod-1209', expectedCellCount: 260, summaryEvaluableRows: null })
    f.insertOpsRun({ businessDate: '2026-12-09', producerRunId: 'prod-1209', status: 'success', expectedDecisionRows: 260, persistedDecisionRows: 260 })
    const res = await f.request('/api/admin/strategy/learning?date=2026-12-09')
    const body = await res.json() as any
    assert.equal(body.decision_evidence_health.latest_record_status, 'valid')
    assert.equal(body.decision_evidence_health.matrix_evaluable_rows, 0)
    assert.equal(body.decision_evidence_health.decision_evaluable_rows, 0)
    assert.equal(body.decision_evidence_health.reason, 'canonical_matrix_log_parity_verified_at_finalize:evaluable_unrecorded')
    assert.equal(f.learning.parityCount(), 0)
  } finally {
    f.close()
  }
})

test('unverified ops run (running/queued/none) returns missing and is NOT cached; once finalized, next call returns valid', async () => {
  const f = await createRouteFixture()
  try {
    f.insertMatrixRun({ signalDate: '2026-12-09', producerRunId: 'prod-1209', expectedCellCount: 260, summaryEvaluableRows: 150 })
    // No ops row yet -> none
    const resNone = await f.request('/api/admin/strategy/learning?date=2026-12-09')
    const bodyNone = await resNone.json() as any
    assert.equal(bodyNone.decision_evidence_health.latest_record_status, 'missing')
    assert.equal(bodyNone.decision_evidence_health.latest_valid_date, null)
    assert.equal(bodyNone.decision_evidence_health.reason, 'strategy_learning_run_not_verified:none')
    assert.equal(f.kvStore.size, 0, 'unverified missing result must not be cached')

    // Ops run running -> still missing, still not cached
    f.insertOpsRun({ businessDate: '2026-12-09', producerRunId: 'prod-1209', status: 'running' })
    const resRunning = await f.request('/api/admin/strategy/learning?date=2026-12-09')
    const bodyRunning = await resRunning.json() as any
    assert.equal(bodyRunning.decision_evidence_health.latest_record_status, 'missing')
    assert.equal(bodyRunning.decision_evidence_health.reason, 'strategy_learning_run_not_verified:running')
    assert.equal(f.kvStore.size, 0)

    // Ops run becomes success -> next request re-reads D1 and returns valid
    f.insertOpsRun({ businessDate: '2026-12-09', producerRunId: 'prod-1209', status: 'success', expectedDecisionRows: 260, persistedDecisionRows: 260 })
    f.learning.clearPrepared()
    const resValid = await f.request('/api/admin/strategy/learning?date=2026-12-09')
    const bodyValid = await resValid.json() as any
    assert.ok(f.learning.prepared.length > 0, 'must re-query D1 after uncached missing response')
    assert.equal(bodyValid.decision_evidence_health.latest_record_status, 'valid')
    assert.equal(bodyValid.decision_evidence_health.latest_valid_date, '2026-12-09')
  } finally {
    f.close()
  }
})

test('finalize parity failure parses row counts into invalid health; non-parity error stays missing', async () => {
  const f = await createRouteFixture()
  try {
    f.insertMatrixRun({ signalDate: '2026-12-09', producerRunId: 'prod-1209', expectedCellCount: 12, summaryEvaluableRows: 6 })
    f.insertOpsRun({
      businessDate: '2026-12-09',
      producerRunId: 'prod-1209',
      status: 'error',
      lastError: 'strategy_decision_canonical_parity_failed:2026-12-09:rows=10/12/12:evaluable=5/6:mismatch=2',
    })
    const resParity = await f.request('/api/admin/strategy/learning?date=2026-12-09')
    const bodyParity = await resParity.json() as any
    const h = bodyParity.decision_evidence_health
    assert.equal(h.latest_record_status, 'invalid')
    assert.equal(h.latest_valid_date, null)
    assert.equal(h.decision_rows, 10)
    assert.equal(h.matrix_rows, 12)
    assert.equal(h.expected_rows, 12)
    assert.equal(h.decision_evaluable_rows, 5)
    assert.equal(h.matrix_evaluable_rows, 6)
    assert.equal(h.mismatch_rows, 2)
    assert.equal(f.kvStore.size, 0, 'invalid health must not be cached')

    // Non-parity error -> missing
    f.insertOpsRun({
      businessDate: '2026-12-09',
      producerRunId: 'prod-1209',
      status: 'error',
      lastError: 'D1_ERROR: unrelated failure',
    })
    const resOther = await f.request('/api/admin/strategy/learning?date=2026-12-09')
    const bodyOther = await resOther.json() as any
    assert.equal(bodyOther.decision_evidence_health.latest_record_status, 'missing')
    assert.equal(bodyOther.decision_evidence_health.reason, 'strategy_learning_run_not_verified:error')
  } finally {
    f.close()
  }
})

test('self-contradictory success record (producer or row count mismatch) returns invalid', async () => {
  const f = await createRouteFixture()
  try {
    f.insertMatrixRun({ signalDate: '2026-12-09', producerRunId: 'prod-matrix', expectedCellCount: 260, summaryEvaluableRows: 180 })
    f.insertOpsRun({ businessDate: '2026-12-09', producerRunId: 'prod-other', status: 'success', expectedDecisionRows: 260, persistedDecisionRows: 260 })

    const resProducer = await f.request('/api/admin/strategy/learning?date=2026-12-09')
    const bodyProducer = await resProducer.json() as any
    assert.equal(bodyProducer.decision_evidence_health.latest_record_status, 'invalid')
    assert.equal(bodyProducer.decision_evidence_health.latest_valid_date, null)
    assert.match(bodyProducer.decision_evidence_health.reason, /^strategy_learning_run_record_mismatch:producer=prod-other\/prod-matrix:/)

    f.insertOpsRun({ businessDate: '2026-12-09', producerRunId: 'prod-matrix', status: 'success', expectedDecisionRows: 260, persistedDecisionRows: 250 })
    const resRows = await f.request('/api/admin/strategy/learning?date=2026-12-09')
    const bodyRows = await resRows.json() as any
    assert.equal(bodyRows.decision_evidence_health.latest_record_status, 'invalid')
    assert.match(bodyRows.decision_evidence_health.reason, /^strategy_learning_run_record_mismatch:producer=prod-matrix\/prod-matrix:rows=250\/260\/260$/)
  } finally {
    f.close()
  }
})

test('no ready matrix returns canonical_strategy_matrix_missing and queries ops DB 0 times', async () => {
  const f = await createRouteFixture()
  try {
    const res = await f.request('/api/admin/strategy/learning?date=2026-12-09')
    assert.equal(res.status, 200)
    const body = await res.json() as any
    assert.equal(body.decision_evidence_health.latest_record_status, 'missing')
    assert.equal(body.decision_evidence_health.reason, 'canonical_strategy_matrix_missing')
    assert.equal(f.ops.prepared.length, 0, 'ops DB must not be queried when no ready matrix exists')
  } finally {
    f.close()
  }
})

test('invalid date returns HTTP 400 invalid_date with 0 D1 prepares', async () => {
  const f = await createRouteFixture()
  try {
    const res = await f.request('/api/admin/strategy/learning?date=2026-13-45x')
    assert.equal(res.status, 400)
    assert.deepEqual(await res.json(), { success: false, mode: 'read_only', error: 'invalid_date' })
    assert.equal(f.learning.prepared.length, 0)
    assert.equal(f.ops.prepared.length, 0)
  } finally {
    f.close()
  }
})

test('D1 overloaded during summary returns HTTP 503 JSON and does not cache; stale registry returns 500 JSON', async () => {
  const f = await createRouteFixture()
  const prevErr = console.error
  console.error = () => {}
  try {
    f.learning.setThrowOnPrepare(new Error('D1_ERROR: D1 DB is overloaded. Requests queued for too long.'))
    const res503 = await f.request('/api/admin/strategy/learning?date=2026-12-09')
    assert.equal(res503.status, 503)
    assert.equal(res503.headers.get('Retry-After'), '30')
    const body503 = await res503.json() as any
    assert.equal(body503.success, false)
    assert.equal(body503.transient, true)
    assert.match(body503.error, /D1 DB is overloaded/)
    assert.equal(f.kvStore.size, 0)

    f.learning.setThrowOnPrepare(null)
    f.learning.sql.prepare(`
      INSERT INTO strategy_spec_registry (
        strategy_id, version, name, status, owner, alpha_bucket, thesis
      ) VALUES ('stale_extra_runtime_strat', 'v1', 'Stale', 'active', 'strategy', 'trend_following', 'stale test')
    `).run()
    const res500 = await f.request('/api/admin/strategy/learning?date=2026-12-09')
    assert.equal(res500.status, 500)
    const body500 = await res500.json() as any
    assert.equal(body500.success, false)
    assert.equal(body500.transient, false)
    assert.match(body500.error, /^strategy_spec_registry_contains_stale_runtime_rows_seed_required/)
  } finally {
    console.error = prevErr
    f.close()
  }
})

test('default buildStrategyLearningSummary without options (policy refresh path) still executes live parity SQL once', async () => {
  const f = await createRouteFixture()
  try {
    f.insertMatrixRun({ signalDate: '2026-12-09', producerRunId: 'prod-1209', expectedCellCount: 2, summaryEvaluableRows: 1 })
    await buildStrategyLearningSummary(f.learning.db, '2026-12-09')
    assert.equal(f.learning.parityCount(), 1, 'default caller without injected loader must still run live parity SQL')
  } finally {
    f.close()
  }
})

// ── ADDENDUM-20261211 (#549 r2 CR F1 + S1) ──────────────────────────────────

test('ADDENDUM (a): matrix ready + ops not yet success populates latest_valid_date from prior success and sets requested_date_status=pending', async () => {
  const f = await createRouteFixture()
  try {
    f.insertOpsRun({ businessDate: '2026-12-08', canonicalRunId: 'canon-1208', producerRunId: 'prod-1208', status: 'success', expectedDecisionRows: 260, persistedDecisionRows: 260 })
    f.insertMatrixRun({ signalDate: '2026-12-09', producerRunId: 'prod-1209', expectedCellCount: 260, summaryEvaluableRows: 180 })
    // 2026-12-09 ops run does not exist yet (D+1 finalize hasn't run)
    const res = await f.request('/api/admin/strategy/learning?date=2026-12-09')
    assert.equal(res.status, 200)
    const body = await res.json() as any
    const h = body.decision_evidence_health
    assert.equal(h.latest_record_status, 'missing', 'unfinalized latest date must not show green/valid')
    assert.equal(h.latest_record_date, '2026-12-09')
    assert.equal(h.latest_valid_date, '2026-12-08', 'must fall back latest_valid_date to prior ops success date')
    assert.equal(h.requested_date_status, 'pending', 'must show pending gray banner, not green/blank')
    assert.equal(h.reason, 'strategy_learning_run_not_verified:none')
    assert.equal(f.learning.parityCount(), 0)
  } finally {
    f.close()
  }
})

test('ADDENDUM (b): ops has zero success rows -> latest_valid_date=null and NOT cached', async () => {
  const f = await createRouteFixture()
  try {
    f.insertMatrixRun({ signalDate: '2026-12-09', producerRunId: 'prod-1209', expectedCellCount: 260, summaryEvaluableRows: 180 })
    f.insertOpsRun({ businessDate: '2026-12-08', canonicalRunId: 'canon-1208', producerRunId: 'prod-1208', status: 'running' })
    const res = await f.request('/api/admin/strategy/learning?date=2026-12-09')
    assert.equal(res.status, 200)
    const body = await res.json() as any
    assert.equal(body.decision_evidence_health.latest_record_status, 'missing')
    assert.equal(body.decision_evidence_health.latest_valid_date, null)
    assert.equal(body.decision_evidence_health.requested_date_status, 'pending')
    assert.equal(f.kvPuts.length, 0, 'missing with latest_valid_date=null must not be cached')
    assert.equal(f.kvStore.size, 0)
  } finally {
    f.close()
  }
})

test('ADDENDUM (c) [S1]: replacement gate read failure (evidence_status=unavailable) is NOT cached even when decision health is valid', async () => {
  const f = await createRouteFixture()
  try {
    f.insertMatrixRun({ signalDate: '2026-12-09', producerRunId: 'prod-1209', expectedCellCount: 260, summaryEvaluableRows: 180 })
    f.insertOpsRun({ businessDate: '2026-12-09', producerRunId: 'prod-1209', status: 'success', expectedDecisionRows: 260, persistedDecisionRows: 260 })
    // Cause loadStrategyReplacementGateSummary's try/catch to degrade to evidence_status='unavailable'
    f.learning.sql.exec('DROP TABLE strategy_marginal_edge_runs_v4')

    const res1 = await f.request('/api/admin/strategy/learning?date=2026-12-09')
    assert.equal(res1.status, 200)
    const body1 = await res1.json() as any
    assert.equal(body1.decision_evidence_health.latest_record_status, 'valid')
    assert.equal(body1.replacement_gate.evidence_status, 'unavailable')
    assert.equal(f.kvPuts.length, 0, 'degraded replacement_gate must not be written to KV cache')
    assert.equal(f.kvStore.size, 0)

    // Second request must re-query D1 (not served from memory cache either)
    f.learning.clearPrepared()
    const res2 = await f.request('/api/admin/strategy/learning?date=2026-12-09')
    assert.equal(res2.status, 200)
    assert.equal(res2.headers.get('X-SV-Cache'), 'miss')
    assert.ok(f.learning.prepared.length > 0)
  } finally {
    f.close()
  }
})

test('ADDENDUM (d): scenario (a) writes KV cache with expected key & 600s TTL; invalid scenario does NOT write KV', async () => {
  const f = await createRouteFixture()
  try {
    f.insertOpsRun({ businessDate: '2026-12-08', canonicalRunId: 'canon-1208', producerRunId: 'prod-1208', status: 'success', expectedDecisionRows: 260, persistedDecisionRows: 260 })
    f.insertMatrixRun({ signalDate: '2026-12-09', producerRunId: 'prod-1209', expectedCellCount: 260, summaryEvaluableRows: 180 })

    // Scenario (a): missing + latest_valid_date=2026-12-08 -> cached with TTL 600s + :last-good 86400s (Card #614 D6/W3-a)
    const res1 = await f.request('/api/admin/strategy/learning?date=2026-12-09')
    assert.equal(res1.status, 200)
    assert.equal(res1.headers.get('X-SV-Cache'), 'miss')
    assert.equal(res1.headers.get('X-SV-Cache-TTL'), '600')
    assert.equal(f.kvPuts.length, 2, 'scenario (a) must write main KV cache (600s) and :last-good (86400s)')
    assert.equal(f.kvPuts[0].key, 'cache:read:v1:strategy:learning:v1?date=2026-12-09')
    assert.equal(f.kvPuts[0].expirationTtl, 600)
    assert.equal(f.kvPuts[1].key, 'cache:read:v1:strategy:learning:v1?date=2026-12-09:last-good')
    assert.equal(f.kvPuts[1].expirationTtl, 86400)

    // Second call hits memory cache with 0 D1 prepares
    f.learning.clearPrepared()
    f.ops.clearPrepared()
    const res2 = await f.request('/api/admin/strategy/learning?date=2026-12-09')
    assert.equal(res2.status, 200)
    assert.equal(res2.headers.get('X-SV-Cache'), 'memory')
    assert.equal(f.learning.prepared.length, 0)
    assert.equal(f.ops.prepared.length, 0)

    // Scenario invalid (even with prior 12/08 success row in ops): must NOT write KV
    resetWorkerReadCacheMemory()
    f.kvStore.clear()
    f.kvPuts.length = 0
    f.insertOpsRun({
      businessDate: '2026-12-09',
      producerRunId: 'prod-1209',
      status: 'error',
      lastError: 'strategy_decision_canonical_parity_failed:2026-12-09:rows=10/12/12:evaluable=5/6:mismatch=2',
    })
    const resInvalid = await f.request('/api/admin/strategy/learning?date=2026-12-09')
    assert.equal(resInvalid.status, 200)
    const bodyInvalid = await resInvalid.json() as any
    assert.equal(bodyInvalid.decision_evidence_health.latest_record_status, 'invalid')
    assert.equal(bodyInvalid.decision_evidence_health.requested_date_status, 'pending')
    assert.equal(f.kvPuts.length, 0, 'invalid health must never write to KV cache')
    assert.equal(f.kvStore.size, 0)
  } finally {
    f.close()
  }
})

test('Card #629 PR-1 (#549 nit 1): lifetime MDD filters strategy_reward_ledger to v2 max_drawdown_semantic only', async () => {
  const f = await createRouteFixture()
  try {
    const spec = f.learning.sql.prepare(
      'SELECT strategy_id, version, status, alpha_bucket FROM strategy_spec_registry ORDER BY strategy_id LIMIT 1',
    ).get() as { strategy_id: string; version: string; status: string; alpha_bucket: string }
    assert.ok(spec?.strategy_id)

    f.learning.sql.prepare(`
      INSERT INTO strategy_learning_head (
        strategy_id, strategy_version, projection_version,
        lifetime_decisions, lifetime_evaluable_decisions, lifetime_unavailable_decisions,
        lifetime_matched, decision_dates, lifetime_reward_samples, lifetime_reward_hits,
        lifetime_reward_sum, reward_dates, latest_decision_date, latest_reward_date
      ) VALUES (?, ?, 'strategy-learning-head-v2', 10, 10, 0, 5, 5, 5, 3, 0.15, 5, '2026-12-09', '2026-12-09')
    `).run(spec.strategy_id, spec.version)

    // Seed BOTH an inflated legacy v1 row (-0.45) and a v2 row (-0.12) under the same contract version.
    f.learning.sql.prepare(`
      INSERT INTO strategy_reward_ledger (
        reward_id, strategy_id, strategy_version, strategy_status, alpha_bucket,
        horizon_days, samples, max_drawdown_pct, market_segment, regime,
        selection_contract_version, evidence_json
      ) VALUES
        ('rew-v1', ?, ?, ?, ?, 5, 50, -0.45, 'all', 'bull', 'selection-reference-snapshot-v3', '{}'),
        ('rew-v2', ?, ?, ?, ?, 5, 50, -0.12, 'all', 'all', 'selection-reference-snapshot-v3', ?)
    `).run(
      spec.strategy_id, spec.version, spec.status, spec.alpha_bucket,
      spec.strategy_id, spec.version, spec.status, spec.alpha_bucket,
      JSON.stringify({ max_drawdown_semantic: STRATEGY_REWARD_MAX_DRAWDOWN_SEMANTIC_V2 }),
    )

    const summary = await buildStrategyLearningSummary(f.learning.db, '2026-12-09')
    const found = summary.specs.find((s) => s.id === spec.strategy_id && s.version === spec.version)
    assert.ok(found, 'seeded strategy must appear in summary')
    assert.equal(found.learning.max_drawdown_pct, -0.12, 'lifetime MDD must ignore legacy v1 row (-0.45) and return v2 (-0.12)')
  } finally {
    f.close()
  }
})
