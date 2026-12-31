import assert from 'node:assert/strict'
import * as fs from 'node:fs'
import * as os from 'node:os'
import * as path from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import test from 'node:test'
import { databaseForDataDomain, shadowDatabaseForDataDomain } from './dataDomainRegistry'
import { runWithDbRouting } from './pgD1Adapter'
import {
  buildRowImageReturningSql,
  classifyD1ErrorMessage,
  classifyD1WriteErrorOutcome,
  classifyLearningSql,
  computeMarkerOpsTimeoutMs,
  createAtomicReadOnlyDetectionD1,
  createEmptyLearningMirrorMetrics,
  createLearningMirrorD1,
  createWorkerHttpMirrorSink,
  D1_COMMIT_OUTCOME_RULES,
  D1_COMMIT_UNKNOWN_MARKER_TIMEOUT_MS,
  extractLearningTableHints,
  LearningMirrorRecorder,
  markRowImageStatement,
  MirrorCircuitBreaker,
  normalizeLearningMirrorParam,
  splitUtf8Parts,
  withWorkerLearningMirror,
  writeOpsOutboxRecord,
  type LearningMirrorFlushPayload,
  type LearningMirrorLogger,
  type LearningMirrorRowImageEntry,
} from './learningMirrorRecorder'
import { createSqliteD1 } from './sqliteTestHarness.testSupport'
import { createLearningReadPacer, createPacedLearningD1 } from './learningReadPacing'
import { postVerifyOwnerAckEvidence, scopedEnvironment as wrapPostVerifyScopedEnvironment } from './postVerifyTaskCheckpoint'
import {
  persistStrategyPolicyState,
  strategyDecisionGridRepairUpsertSql,
  type StrategyAdaptivePolicyState,
} from './strategyLearning'
import { MATRIX_RUN_SUMMARY_ROW_IMAGE_SPEC, matrixRunSummaryRefreshBinds, matrixRunSummaryRefreshSql } from './strategyLabelMatrixRunSummary'
import {
  CLOUDFLARE_API_RATE_LIMIT_POLICY,
  RestD1Database,
  RestKVNamespace,
} from '../node-runner/cloudflareRestBindings'
import {
  createNodeSpoolMirrorSink,
  NODE_SPOOL_MAX_BYTES,
  withNodeSpoolLearningMirror,
} from './learningMirrorNodeSpool'
import {
  LEARNING_ROUTING_KV_KEY,
  NODE_S12_LEARNING_WRITE_TABLES,
  NODE_SCREENER_LEARNING_WRITE_TABLES,
  parseLearningMirrorRoutingRaw,
  resetLearningMirrorRoutingWarningsForTest,
  resolveLearningMirrorRouting,
  WORKER_LEARNING_WRITE_TABLES,
} from './learningMirrorRouting'
import {
  buildPgMirrorLostKvKey,
  parsePgMirrorLostKvKey,
  parsePgMirrorLostValue,
  PG_MIRROR_FLUSH_ID_HEADER,
  PG_MIRROR_LOST_KEY_PREFIX,
  PG_MIRROR_LOST_TTL_SECONDS,
  PG_MIRROR_SIG_HEADER,
  PG_MIRROR_TS_HEADER,
  verifyPgMirrorPayloadMac,
  verifyPgMirrorRequest,
} from './pgMirrorSign'

const CANONICAL_SPEC_ERROR_CLASS_RE =
  /^(?:connect|timeout|http_\d{3}|pg_[A-Za-z0-9_]+|translate_unsupported|ddl_seen|budget|breaker_open|unmirrored_context|inflight|mac_mismatch|kv_lost|d1_commit_unknown)$/

// ── Test doubles ─────────────────────────────────────────────────────────────

interface RecordedD1Call {
  op: string
  sql?: string
  params?: unknown[]
  arg?: unknown
}

interface OutboxRow {
  flush_id: string
  domain: string
  source: string
  kind: string
  tables_json: string
  keys_json: string | null
  entry_count: number
  payload_parts: number
  payload_mac: string | null
  error_class: string
  state: string
  attempts: number
  created_at: string
  resolved_at: string | null
}

interface OutboxPartRow {
  flush_id: string
  part_no: number
  payload_text: string
}

function createFakeKv(initial: Record<string, string> = {}) {
  const store = new Map<string, { value: string; ttl?: number }>()
  for (const [k, v] of Object.entries(initial)) store.set(k, { value: v })
  let getCalls = 0
  let putCalls = 0
  let failGet = false
  let failPut = false

  const kv = {
    async get(key: string) {
      getCalls += 1
      if (failGet) throw new Error('kv_simulated_get_failure')
      return store.get(key)?.value ?? null
    },
    async put(key: string, value: string, opts?: { expirationTtl?: number }) {
      putCalls += 1
      if (failPut) throw new Error('kv_simulated_put_failure')
      store.set(key, { value, ttl: opts?.expirationTtl })
    },
    async delete(key: string) {
      store.delete(key)
    },
  } as unknown as KVNamespace

  return {
    kv,
    store,
    getCounts: () => ({ getCalls, putCalls }),
    setFailGet: (v: boolean) => { failGet = v },
    setFailPut: (v: boolean) => { failPut = v },
  }
}

function createFakeOpsD1(options: {
  failAll?: boolean
  failPendingEstimate?: boolean
  pendingBytes?: number
  onEvent?: (ev: string) => void
} = {}) {
  const outboxRows = new Map<string, OutboxRow>()
  const outboxParts: OutboxPartRow[] = []
  let failAll = options.failAll ?? false
  let failPendingEstimate = options.failPendingEstimate ?? false
  let pendingBytes = options.pendingBytes ?? 0
  let pendingEstimateCalls = 0
  let selectCalls = 0

  const execSql = (sql: string, params: unknown[]) => {
    const normalized = sql.replace(/\s+/g, ' ').trim()
    if (normalized.startsWith('SELECT COALESCE(SUM(LENGTH(')) {
      pendingEstimateCalls += 1
      if (failAll || failPendingEstimate) throw new Error('ops_d1_pending_estimate_error')
      return {
        results: [{ total_bytes: pendingBytes }],
        success: true,
        meta: { changes: 0, last_row_id: 0 },
      }
    }
    if (failAll) throw new Error('ops_d1_simulated_overload_7429')
    if (/^SELECT\b/i.test(normalized)) {
      selectCalls += 1
      return {
        results: [{ ok: 1 }],
        success: true,
        meta: { changes: 0, last_row_id: 0 },
      }
    }
    if (normalized.startsWith('INSERT OR IGNORE INTO pg_mirror_outbox_v1')) {
      const [
        flush_id,
        source,
        kind,
        tables_json,
        keys_json,
        entry_count,
        payload_parts,
        payload_mac,
        error_class,
        created_at,
      ] = params as [string, string, string, string, string | null, number, number, string | null, string, string]
      assert.match(
        error_class,
        CANONICAL_SPEC_ERROR_CLASS_RE,
        `Non-SPEC §3.6 error_class written to outbox: ${error_class}`,
      )
      options.onEvent?.(`ops_outbox_insert:${error_class}:${kind}`)
      if (!outboxRows.has(flush_id)) {
        outboxRows.set(flush_id, {
          flush_id,
          domain: 'learning',
          source,
          kind,
          tables_json,
          keys_json,
          entry_count,
          payload_parts,
          payload_mac,
          error_class,
          state: 'pending',
          attempts: 0,
          created_at,
          resolved_at: null,
        })
      }
      return { results: [], success: true, meta: { changes: 1, last_row_id: 1 } }
    }
    if (normalized.startsWith('INSERT OR IGNORE INTO pg_mirror_outbox_parts_v1')) {
      const [flush_id, part_no, payload_text] = params as [string, number, string]
      outboxParts.push({ flush_id, part_no, payload_text })
      return { results: [], success: true, meta: { changes: 1, last_row_id: 1 } }
    }
    if (normalized.startsWith('UPDATE pg_mirror_outbox_v1 SET state = ?')) {
      const [state, resolved_at, flush_id] = params as [string, string, string]
      const row = outboxRows.get(flush_id)
      if (row && row.state === 'pending') {
        row.state = state
        row.resolved_at = resolved_at
      }
      options.onEvent?.(`ops_outbox_mark:${state}`)
      return { results: [], success: true, meta: { changes: row ? 1 : 0, last_row_id: 0 } }
    }
    throw new Error(`Unexpected ops D1 SQL in test: ${normalized}`)
  }

  const makeStmt = (sql: string, params: unknown[] = []): D1PreparedStatement => ({
    bind(...values: unknown[]) {
      return makeStmt(sql, [...values])
    },
    async run() {
      return execSql(sql, params) as unknown as D1Result<any>
    },
    async all() {
      return execSql(sql, params) as unknown as D1Result<any>
    },
    async first<T>() {
      const r = execSql(sql, params)
      return (r.results[0] ?? null) as T | null
    },
    async raw() {
      return []
    },
  } as unknown as D1PreparedStatement)

  const db = {
    prepare(sql: string) {
      return makeStmt(sql, [])
    },
    async batch(stmts: D1PreparedStatement[]) {
      const results = []
      for (const s of stmts) results.push(await s.run())
      return results
    },
  } as unknown as D1Database

  return {
    db,
    outboxRows,
    outboxParts,
    getCounts: () => ({ pendingEstimateCalls, selectCalls }),
    setFailAll: (v: boolean) => { failAll = v },
    setFailPendingEstimate: (v: boolean) => { failPendingEstimate = v },
    setPendingBytes: (v: number) => { pendingBytes = v },
  }
}

function createFakeLearningD1(options: { onEvent?: (ev: string) => void } = {}) {
  const calls: RecordedD1Call[] = []
  let nextRowId = 100

  const runSql = (op: string, sql: string, params: unknown[], extra?: unknown) => {
    calls.push({ op, sql, params: [...params], ...(extra !== undefined ? { arg: extra } : {}) })
    options.onEvent?.(`learning_d1:${op}:${sql.trim().split(/\s+/)[0].toUpperCase()}`)
    if (sql.includes('TRIGGER_D1_ERROR')) {
      throw new Error('D1_ERROR: UNIQUE constraint failed: predictions.symbol: SQLITE_CONSTRAINT')
    }
    const isWrite = classifyLearningSql(sql) !== 'read'
    const rowId = isWrite ? ++nextRowId : 0
    if (op === 'first') {
      if (extra === 'cnt') return 7
      return { id: rowId || 1, symbol: '2330' }
    }
    if (op === 'raw') {
      return [[rowId || 1, '2330']]
    }
    return {
      results: [{ id: rowId || 1, symbol: '2330' }],
      success: true,
      meta: {
        changes: isWrite ? 1 : 0,
        last_row_id: rowId,
        rows_read: isWrite ? 0 : 1,
        rows_written: isWrite ? 1 : 0,
      },
    }
  }

  const STMT_DATA = Symbol('fakeStmtData')
  const makeStmt = (sql: string, params: unknown[] = []): any => ({
    [STMT_DATA]: { sql, params },
    bind(...values: unknown[]) {
      return makeStmt(sql, [...values])
    },
    async run() {
      return runSql('run', sql, params)
    },
    async all() {
      return runSql('all', sql, params)
    },
    async first(col?: string) {
      return runSql('first', sql, params, col)
    },
    async raw(opts?: unknown) {
      return runSql('raw', sql, params, opts)
    },
  })

  const db: any = {
    prepare(sql: string) {
      return makeStmt(sql, [])
    },
    async batch(stmts: any[]) {
      const results = []
      for (const s of stmts) {
        const data = s[STMT_DATA]
        results.push(runSql('batch_item', data.sql, data.params))
      }
      return results
    },
    async exec(sql: string) {
      calls.push({ op: 'exec', sql })
      options.onEvent?.('learning_d1:exec')
      return { count: 1, duration: 1.5 }
    },
    async dump() {
      calls.push({ op: 'dump' })
      return new ArrayBuffer(8)
    },
    futureMethod(tag: string) {
      calls.push({ op: 'futureMethod', arg: tag })
      return `future:${tag}`
    },
    withSession(bookmark?: string) {
      calls.push({ op: 'withSession', arg: bookmark })
      return {
        getBookmark: () => 'bm-123',
        prepare: (sql: string) => makeStmt(sql, []),
        batch: (stmts: any[]) => db.batch(stmts),
        unknownSessionMethod: (x: number) => {
          calls.push({ op: 'unknownSessionMethod', arg: x })
          return x * 2
        },
      }
    },
  }

  return { db: db as D1Database, calls }
}

function createCapturingLogger() {
  const lines: string[] = []
  const logger: LearningMirrorLogger = {
    info: (m) => lines.push(m),
    warn: (m) => lines.push(m),
    error: (m) => lines.push(m),
  }
  return { logger, lines }
}

// ── 1. Routing switch tests (SPEC §3.7) ──────────────────────────────────────

test('routing switch: missing, invalid JSON, future mode, or KV failure all fail safe to d1_only and warn once', async () => {
  resetLearningMirrorRoutingWarningsForTest()
  const { logger, lines } = createCapturingLogger()

  assert.deepEqual(parseLearningMirrorRoutingRaw(null), {
    mode: 'd1_only',
    enabled: false,
    updatedAt: null,
    releaseRef: null,
    fallbackReason: 'missing',
  })
  assert.equal(parseLearningMirrorRoutingRaw('{bad-json').mode, 'd1_only')
  assert.equal(parseLearningMirrorRoutingRaw('[]').mode, 'd1_only')
  assert.equal(parseLearningMirrorRoutingRaw(JSON.stringify({ mode: 'dual_write_read_pg' })).mode, 'd1_only')

  const valid = parseLearningMirrorRoutingRaw(
    JSON.stringify({ mode: 'dual_write_read_d1', updated_at: '2026-12-30T12:00:00Z', release_ref: 'abc1234' }),
  )
  assert.equal(valid.mode, 'dual_write_read_d1')
  assert.equal(valid.enabled, true)
  assert.equal(valid.releaseRef, 'abc1234')

  const fakeKv = createFakeKv()
  const r1 = await resolveLearningMirrorRouting({ KV: fakeKv.kv }, { logger })
  const r2 = await resolveLearningMirrorRouting({ KV: fakeKv.kv }, { logger })
  assert.equal(r1.enabled, false)
  assert.equal(r2.enabled, false)
  assert.equal(lines.filter((l) => l.includes('reason=missing')).length, 1)

  fakeKv.setFailGet(true)
  const r3 = await resolveLearningMirrorRouting({ KV: fakeKv.kv }, { logger })
  assert.equal(r3.mode, 'd1_only')
  assert.equal(r3.fallbackReason, 'kv_read_failed')
})

test('routing switch: d1_only creates ZERO proxy and performs ZERO mirror actions', async () => {
  const fakeKv = createFakeKv({
    [LEARNING_ROUTING_KV_KEY]: JSON.stringify({ mode: 'd1_only', updated_at: '2026-12-30T00:00:00Z' }),
  })
  const learning = createFakeLearningD1()
  const ops = createFakeOpsD1()
  let fetchCalled = 0
  const env = {
    KV: fakeKv.kv,
    LEARNING_DB: learning.db,
    OPS_DB: ops.db,
    MULTI_D1_ACTIVE_DOMAINS: 'learning,ops',
    MULTI_D1_STRICT: 'true',
    ML_CONTROLLER_URL: 'https://controller.example',
    PG_MIRROR_HMAC_KEY: 'test-hmac-secret-value-at-least-32-bytes',
  }

  let observedSameEnv = false
  let observedSameDb = false
  await withWorkerLearningMirror(
    env,
    null,
    async (effectiveEnv) => {
      observedSameEnv = effectiveEnv === env
      observedSameDb = effectiveEnv.LEARNING_DB === learning.db
      await effectiveEnv.LEARNING_DB!.prepare('INSERT INTO predictions (id) VALUES (?)').bind(1).run()
    },
    {
      fetchImpl: (async () => {
        fetchCalled += 1
        return new Response('{}', { status: 200 })
      }) as typeof fetch,
    },
  )

  assert.equal(observedSameEnv, true, 'd1_only must pass original env unchanged')
  assert.equal(observedSameDb, true, 'd1_only must NOT construct a D1 proxy')
  assert.equal(fetchCalled, 0)
  assert.equal(ops.outboxRows.size, 0)
  assert.equal(fakeKv.getCounts().getCalls, 1, 'routing KV must be read exactly once per invocation')
})

// ── 2. Bit-for-bit D1 behavioral equivalence (OFF vs ON) + S3 (.first/.raw) ──

test('D1 behavior is bit-for-bit identical between recorder OFF and recorder ON (incl. .first/.raw null meta)', async () => {
  async function runWorkload(db: D1Database) {
    const out: unknown[] = []
    out.push(await db.prepare('SELECT * FROM predictions WHERE id = ?').bind(1).all())
    out.push(await db.prepare('SELECT count(*) AS cnt FROM predictions').first('cnt'))
    out.push(await db.prepare('INSERT INTO predictions (symbol, ok, score) VALUES (?, ?, ?)').bind('2330', true, 1.5).run())
    out.push(await db.prepare('INSERT INTO predictions (symbol) VALUES (?) RETURNING id').bind('2317').all())
    out.push(await db.prepare('/* c */ WITH src AS (SELECT 1) UPDATE predictions SET score = ? WHERE id = ?').bind(NaN, 1).first())
    out.push(await db.prepare('DELETE FROM predictions WHERE id = ?').bind(99).raw())
    out.push(await db.batch([
      db.prepare('SELECT * FROM predictions WHERE id = ?').bind(1),
      db.prepare('INSERT OR REPLACE INTO strategy_decision_log (id, val) VALUES (?, ?)').bind(10, 42n),
      db.prepare('UPDATE strategy_decision_log SET val = ? WHERE id = ?').bind(Infinity, 10),
    ]))
    const session = (db as any).withSession('first-primary')
    out.push(session.getBookmark())
    out.push(await session.prepare('INSERT INTO predictions (symbol) VALUES (?)').bind('2454').run())

    let caughtMessage: string | null = null
    try {
      await db.prepare('INSERT INTO predictions (symbol) VALUES (?) -- TRIGGER_D1_ERROR').bind('ERR').run()
    } catch (e) {
      caughtMessage = e instanceof Error ? e.message : String(e)
    }
    out.push(caughtMessage)
    return out
  }

  const d1Off = createFakeLearningD1()
  const resultsOff = await runWorkload(d1Off.db)

  const d1On = createFakeLearningD1()
  const flushedPayloads: LearningMirrorFlushPayload[] = []
  const recorder = new LearningMirrorRecorder({
    source: 'worker',
    sink: {
      async sendFlush(payload) {
        flushedPayloads.push(payload)
        return { ok: true, status: 'applied' }
      },
    },
  })
  const proxiedDb = createLearningMirrorD1(d1On.db, recorder)
  const resultsOn = await runWorkload(proxiedDb)
  await recorder.finishInvocation()

  assert.deepEqual(resultsOn, resultsOff, 'D1 return values and errors must be bit-for-bit identical')
  assert.deepEqual(d1On.calls, d1Off.calls, 'underlying D1 call sequence must be bit-for-bit identical')

  assert.equal(flushedPayloads.length, 1)
  const rawEntries = flushedPayloads[0].entries
  assert.equal(rawEntries.length, 7)
  assert.equal(rawEntries.some((e) => e.type === 'row_image'), false)
  const entries = rawEntries.filter((e): e is Extract<typeof e, { sql: string }> => e.type !== 'row_image')
  assert.equal(entries.some((e) => e.sql.includes('TRIGGER_D1_ERROR')), false, 'failed D1 write must NOT be recorded')
  assert.equal(entries.some((e) => e.sql.startsWith('SELECT')), false, 'reads must NOT be recorded')
  // Batch items share the same group id
  assert.equal(entries[4].group, entries[5].group)
  assert.notEqual(entries[3].group, entries[4].group)
  // S3: .first() and .raw() writes record null d1_meta (never fabricate a fake last_row_id -> controller routes to reconcile)
  assert.deepEqual(entries[2].d1_meta, { changes: null, last_row_id: null })
  assert.deepEqual(entries[3].d1_meta, { changes: null, last_row_id: null })
  // Parameter normalization verified
  assert.deepEqual(entries[0].params, ['2330', 1, 1.5])
  assert.deepEqual(entries[2].params, [null, 1]) // NaN -> null
  assert.deepEqual(entries[4].params, [10, { __pg_mirror_type__: 'bigint', value: '42' }])
  assert.deepEqual(entries[5].params, [{ __pg_mirror_type__: 'float', value: 'Infinity' }, 10])
})

// ── 3. F2 table hint parser: UPSERT DO UPDATE SET, WITH, INSERT SELECT, trigger body ─

test('F2 table hint extraction never extracts SET from ON CONFLICT DO UPDATE SET or non-target tables', async () => {
  assert.equal(normalizeLearningMirrorParam(true), 1)
  assert.equal(normalizeLearningMirrorParam(false), 0)
  assert.equal(normalizeLearningMirrorParam(Number.NaN), null)
  assert.deepEqual(normalizeLearningMirrorParam(Infinity), { __pg_mirror_type__: 'float', value: 'Infinity' })
  assert.deepEqual(normalizeLearningMirrorParam(-Infinity), { __pg_mirror_type__: 'float', value: '-Infinity' })
  assert.deepEqual(normalizeLearningMirrorParam(9007199254740993n), {
    __pg_mirror_type__: 'bigint',
    value: '9007199254740993',
  })
  assert.deepEqual(normalizeLearningMirrorParam(new Uint8Array([1, 2, 3])), {
    __pg_mirror_type__: 'bytes',
    base64: 'AQID',
  })

  assert.equal(classifyLearningSql('SELECT * FROM predictions'), 'read')
  assert.equal(classifyLearningSql('-- comment\n/* block */ INSERT INTO predictions VALUES (1)'), 'write')
  assert.equal(classifyLearningSql("WITH a AS (SELECT 'INSERT INTO fake') SELECT * FROM a"), 'read')
  assert.equal(classifyLearningSql('WITH a AS (SELECT 1) INSERT INTO predictions SELECT * FROM a'), 'write')
  assert.equal(classifyLearningSql('REPLACE INTO predictions VALUES (1)'), 'write')
  assert.equal(classifyLearningSql('CREATE TABLE IF NOT EXISTS strategy_spec_registry (id INT)'), 'ddl')
  assert.equal(classifyLearningSql('ALTER TABLE strategy_spec_registry ADD COLUMN x TEXT'), 'ddl')

  // F2 Case 1: Real UPSERT with ON CONFLICT (...) DO UPDATE SET -> strictly ['predictions'], NEVER 'SET'
  const upsertSql = `
    INSERT INTO predictions (date, symbol, score)
    VALUES (?, ?, ?)
    ON CONFLICT(date, symbol) DO UPDATE SET
      score = excluded.score,
      updated_at = datetime('now')
  `
  const upsertTables = extractLearningTableHints(upsertSql, WORKER_LEARNING_WRITE_TABLES)
  assert.deepEqual(upsertTables, ['predictions'])
  assert.equal(upsertTables.includes('SET'), false)

  // F2 Case 2: WITH ... INSERT ... SELECT ... FROM other ON CONFLICT DO UPDATE SET
  const cteUpsertSql = `
    WITH src AS (SELECT id, score FROM persona_opinions WHERE score > 0)
    INSERT INTO strategy_decision_log (id, score)
    SELECT id, score FROM src
    ON CONFLICT(id) DO UPDATE SET score = excluded.score
  `
  assert.deepEqual(
    extractLearningTableHints(cteUpsertSql, WORKER_LEARNING_WRITE_TABLES),
    ['strategy_decision_log'],
  )

  // F2 Case 3: INSERT ... SELECT ... FROM other_table (must NOT include source table 'predictions')
  const insertSelectSql = `
    INSERT OR IGNORE INTO "persona_opinions" (id, body)
    SELECT id, 'UPDATE fake SET x = 1' FROM predictions
  `
  assert.deepEqual(
    extractLearningTableHints(insertSelectSql, WORKER_LEARNING_WRITE_TABLES),
    ['persona_opinions'],
  )

  // F2 Case 4: Trigger body / SQL inside string literal must NEVER leak false tables
  const triggerLiteralSql = `
    INSERT INTO predictions (note)
    VALUES ('CREATE TRIGGER trg AFTER INSERT ON fake_tbl BEGIN UPDATE bad_tbl SET a = 1; END')
  `
  assert.deepEqual(
    extractLearningTableHints(triggerLiteralSql, WORKER_LEARNING_WRITE_TABLES),
    ['predictions'],
  )

  // F2 Case 5: DDL index extracts table after ON
  assert.deepEqual(
    extractLearningTableHints('CREATE INDEX IF NOT EXISTS idx_x ON strategy_spec_registry(id)', WORKER_LEARNING_WRITE_TABLES),
    ['strategy_spec_registry'],
  )

  // F2 Case 6: Out-of-allowlist table name returns [] -> recorder falls back to full context table list
  assert.deepEqual(
    extractLearningTableHints('INSERT INTO totally_unknown_table (id) VALUES (1)', WORKER_LEARNING_WRITE_TABLES),
    [],
  )

  // End-to-end F2 verification: UPSERT + ops D1 overload -> KV lost marker contains ONLY ['predictions'] (NO 'SET')
  const learning = createFakeLearningD1()
  const opsDown = createFakeOpsD1({ failAll: true })
  const kv = createFakeKv({
    [LEARNING_ROUTING_KV_KEY]: JSON.stringify({ mode: 'dual_write_read_d1' }),
  })
  await withWorkerLearningMirror(
    {
      KV: kv.kv,
      LEARNING_DB: learning.db,
      OPS_DB: opsDown.db,
      MULTI_D1_ACTIVE_DOMAINS: 'learning,ops',
      MULTI_D1_STRICT: 'true',
      ML_CONTROLLER_URL: 'https://controller.internal',
      PG_MIRROR_HMAC_KEY: 'unit-test-hmac-key-f2-upsert-kv-marker-32b',
    },
    null,
    async (env) => {
      await env.LEARNING_DB!.prepare(upsertSql).bind('2026-12-30', '2330', 0.9).run()
    },
    {
      retryDelayMs: 1,
      sleep: async () => undefined,
      fetchImpl: (async () => new Response('{}', { status: 503 })) as typeof fetch,
    },
  )
  const lostEntries = [...kv.store.entries()].filter(([k]) => k.startsWith(PG_MIRROR_LOST_KEY_PREFIX))
  assert.equal(lostEntries.length, 1)
  const lostTables = parsePgMirrorLostValue(lostEntries[0][1].value)
  assert.deepEqual(lostTables, ['predictions'])
  assert.equal(lostTables.includes('SET'), false, 'KV lost marker must NEVER include SQL keyword SET')
})

// ── 4. F1 + S7: Worker HTTP signing verified via S1-4 pgMirrorSign.ts ────────

test('F1/S7: Worker HTTP sink uses S1-4 pgMirrorSign.ts, trims HMAC key, and re-signs on retry', async () => {
  const rawKey = 'unit-test-hmac-key-0123456789abcdef0123456789abcdef'
  const keyWithTrailingNewline = `${rawKey}\n` // S7 M4: Secret Manager trailing newline
  const ops = createFakeOpsD1()
  const kv = createFakeKv()
  const metrics = createEmptyLearningMirrorMetrics()
  let nowMs = 1_767_100_000_000
  const receivedRequests: Array<{ url: string; headers: Record<string, string>; body: string }> = []

  const sink = createWorkerHttpMirrorSink({
    env: {
      KV: kv.kv,
      OPS_DB: ops.db,
      ML_CONTROLLER_URL: 'https://controller.internal///',
      PG_MIRROR_HMAC_KEY: keyWithTrailingNewline,
    },
    opsDb: ops.db,
    breaker: new MirrorCircuitBreaker(3, 300_000, () => nowMs),
    now: () => nowMs,
    sleep: async (ms) => { nowMs += ms },
    metrics,
    fetchImpl: (async (url: string | URL | Request, init?: RequestInit) => {
      const headers = (init?.headers ?? {}) as Record<string, string>
      const body = String(init?.body ?? '')
      receivedRequests.push({ url: String(url), headers, body })
      if (receivedRequests.length === 1) {
        return new Response('transient error', { status: 503 })
      }
      return new Response(JSON.stringify({ status: 'applied', error_class: null }), { status: 200 })
    }) as typeof fetch,
  })

  const payload: LearningMirrorFlushPayload = {
    flush_id: 'worker:flush-retry-001',
    source: 'worker',
    entries: [{ seq: 1, group: 1, sql: 'INSERT INTO predictions (id) VALUES (?)', params: [1], d1_meta: { changes: 1, last_row_id: 1 } }],
  }
  const res = await sink.sendFlush(payload, { tables: ['predictions'], useBudgetMarker: false })
  assert.equal(res.ok, true)
  assert.equal(res.status, 'applied')
  assert.equal(metrics.httpRetries, 1)
  assert.equal(receivedRequests.length, 2)
  assert.equal(receivedRequests[0].url, 'https://controller.internal/internal/pg-mirror/learning/apply')

  const h1 = receivedRequests[0].headers
  const h2 = receivedRequests[1].headers
  assert.equal(h1[PG_MIRROR_FLUSH_ID_HEADER], 'worker:flush-retry-001')
  assert.equal(h2[PG_MIRROR_FLUSH_ID_HEADER], 'worker:flush-retry-001')
  assert.notEqual(h1[PG_MIRROR_TS_HEADER], h2[PG_MIRROR_TS_HEADER], 'retry must use fresh timestamp')
  assert.notEqual(h1[PG_MIRROR_SIG_HEADER], h2[PG_MIRROR_SIG_HEADER], 'retry must re-sign with fresh timestamp')

  // F1: verify both attempts directly via S1-4 pgMirrorSign.ts `verifyPgMirrorRequest` with trimmed key
  for (const req of receivedRequests) {
    const verifyRes = await verifyPgMirrorRequest({
      keys: [rawKey],
      headerValue: req.headers[PG_MIRROR_SIG_HEADER],
      ts: req.headers[PG_MIRROR_TS_HEADER],
      flushId: req.headers[PG_MIRROR_FLUSH_ID_HEADER],
      body: req.body,
      nowSeconds: Math.floor(nowMs / 1000),
    })
    assert.deepEqual(verifyRes, { ok: true })
  }
  assert.equal(ops.outboxRows.size, 0)
})

test('Worker HTTP failure falls back to signed ops outbox verified by pgMirrorSign.ts and preserves order', async () => {
  const hmacKey = 'unit-test-hmac-key-outbox-mac-verification-32bytes'
  const ops = createFakeOpsD1()
  const kv = createFakeKv()
  let nowMs = 1_767_100_000_000
  let fetchCalls = 0
  const breaker = new MirrorCircuitBreaker(3, 300_000, () => nowMs)

  const sink = createWorkerHttpMirrorSink({
    env: {
      KV: kv.kv,
      OPS_DB: ops.db,
      ML_CONTROLLER_URL: 'https://controller.internal',
      PG_MIRROR_HMAC_KEY: `${hmacKey}\n`,
    },
    opsDb: ops.db,
    breaker,
    now: () => nowMs,
    sleep: async (ms) => { nowMs += ms },
    fetchImpl: (async () => {
      fetchCalls += 1
      return new Response(JSON.stringify({ status: 'failed', error_class: 'pg_08006' }), { status: 500 })
    }) as typeof fetch,
  })

  const p1: LearningMirrorFlushPayload = {
    flush_id: 'worker:ord-1',
    source: 'worker',
    entries: [{ seq: 1, group: 1, sql: 'INSERT INTO predictions (id) VALUES (?)', params: [1], d1_meta: { changes: 1, last_row_id: 1 } }],
  }
  const p2: LearningMirrorFlushPayload = {
    flush_id: 'worker:ord-2',
    source: 'worker',
    entries: [{ seq: 2, group: 2, sql: 'UPDATE predictions SET id = ? WHERE id = ?', params: [2, 1], d1_meta: { changes: 1, last_row_id: 0 } }],
  }

  const r1 = await sink.sendFlush(p1, { tables: ['predictions'], useBudgetMarker: false })
  assert.equal(r1.ok, false)
  assert.equal(r1.status, 'outbox')
  assert.equal(r1.errorClass, 'http_500')
  assert.equal(fetchCalls, 2, '1 initial attempt + 1 retry')

  // Second flush skips HTTP to preserve order, reusing canonical SPEC §3.6 error_class ('http_500')
  const r2 = await sink.sendFlush(p2, { tables: ['predictions'], useBudgetMarker: false })
  assert.equal(r2.ok, false)
  assert.equal(r2.errorClass, 'http_500')
  assert.equal(fetchCalls, 2, 'subsequent flush after failure must skip HTTP to preserve order')
  // S1: pending bytes estimate queried at most ONCE per invocation across multiple outbox writes
  assert.equal(ops.getCounts().pendingEstimateCalls, 1, 'S1: pending bytes must be estimated once per invocation')

  // Verify outbox rows & payload_mac via S1-4 pgMirrorSign.ts `verifyPgMirrorPayloadMac`
  assert.equal(ops.outboxRows.size, 2)
  const row1 = ops.outboxRows.get('worker:ord-1')!
  assert.equal(row1.kind, 'payload')
  assert.equal(row1.payload_parts, 1)
  const parts1 = ops.outboxParts.filter((p) => p.flush_id === 'worker:ord-1').map((p) => p.payload_text)
  const macVerify = await verifyPgMirrorPayloadMac({
    keys: [hmacKey],
    flushId: 'worker:ord-1',
    parts: parts1,
    payloadMac: row1.payload_mac,
  })
  assert.deepEqual(macVerify, { ok: true })
  assert.deepEqual(JSON.parse(parts1.join('')), p1)
})

test('S7: default MirrorCircuitBreaker opens strictly at 3 consecutive failures, deduplicates table_dirty, and closes after 5 min', async () => {
  // S7 M3: exercise DEFAULT constructor threshold (= 3, NOT hardcoded in test)
  const defaultBreaker = new MirrorCircuitBreaker()
  assert.equal(defaultBreaker.isOpen(), false)
  assert.equal(defaultBreaker.recordFailure(), false)
  assert.equal(defaultBreaker.isOpen(), false)
  assert.equal(defaultBreaker.recordFailure(), false)
  assert.equal(defaultBreaker.isOpen(), false)
  assert.equal(defaultBreaker.recordFailure(), true, 'default circuit breaker must trip on 3rd consecutive failure')
  assert.equal(defaultBreaker.isOpen(), true)

  const hmacKey = 'unit-test-hmac-key-circuit-breaker-32bytes-secret'
  const ops = createFakeOpsD1()
  const kv = createFakeKv()
  let nowMs = 1_767_100_000_000
  const breaker = new MirrorCircuitBreaker(undefined, undefined, () => nowMs)
  let httpShouldFail = true
  let fetchCalls = 0

  const makeSink = () =>
    createWorkerHttpMirrorSink({
      env: {
        KV: kv.kv,
        OPS_DB: ops.db,
        ML_CONTROLLER_URL: 'https://controller.internal',
        PG_MIRROR_HMAC_KEY: hmacKey,
      },
      opsDb: ops.db,
      breaker,
      now: () => nowMs,
      sleep: async (ms) => { nowMs += ms },
      fetchImpl: (async () => {
        fetchCalls += 1
        if (httpShouldFail) return new Response('{}', { status: 500 })
        return new Response(JSON.stringify({ status: 'applied' }), { status: 200 })
      }) as typeof fetch,
    })

  for (let i = 1; i <= 3; i += 1) {
    await makeSink().sendFlush(
      { flush_id: `worker:trip-${i}`, source: 'worker', entries: [{ seq: 1, group: 1, sql: 'INSERT INTO predictions VALUES (1)', params: [], d1_meta: { changes: 1, last_row_id: 1 } }] },
      { tables: ['predictions'], useBudgetMarker: false },
    )
  }
  assert.equal(breaker.isOpen(), true)

  const fetchBeforeOpen = fetchCalls
  const openSink = makeSink()
  await openSink.sendFlush(
    { flush_id: 'worker:open-1', source: 'worker', entries: [{ seq: 1, group: 1, sql: 'INSERT INTO predictions VALUES (2)', params: [], d1_meta: { changes: 1, last_row_id: 2 } }] },
    { tables: ['predictions'], useBudgetMarker: false },
  )
  await openSink.sendFlush(
    { flush_id: 'worker:open-2', source: 'worker', entries: [{ seq: 2, group: 2, sql: 'INSERT INTO predictions VALUES (3)', params: [], d1_meta: { changes: 1, last_row_id: 3 } }] },
    { tables: ['predictions'], useBudgetMarker: false },
  )
  assert.equal(fetchCalls, fetchBeforeOpen, 'open breaker must not send HTTP')
  const breakerRows = [...ops.outboxRows.values()].filter((r) => r.error_class === 'breaker_open')
  assert.equal(breakerRows.length, 1, 'breaker_open table_dirty must be deduplicated to 1 row per table per invocation')
  assert.equal(breakerRows[0].kind, 'table_dirty')

  nowMs += 300_001
  httpShouldFail = false
  const recovered = await makeSink().sendFlush(
    { flush_id: 'worker:recovered-1', source: 'worker', entries: [{ seq: 1, group: 1, sql: 'INSERT INTO predictions VALUES (4)', params: [], d1_meta: { changes: 1, last_row_id: 4 } }] },
    { tables: ['predictions'], useBudgetMarker: false },
  )
  assert.equal(recovered.ok, true)
  assert.equal(breaker.isOpen(), false)
})

// ── 5. Unrecognized method pass-through + unmirrored_context (§10-2) ─────────

test('exec, dump, and unrecognized D1/session methods pass through transparently AND record unmirrored_context', async () => {
  const learning = createFakeLearningD1()
  const ops = createFakeOpsD1()
  const kv = createFakeKv()
  const metrics = createEmptyLearningMirrorMetrics()
  const sink = createWorkerHttpMirrorSink({
    env: { KV: kv.kv, OPS_DB: ops.db },
    opsDb: ops.db,
    contextTables: WORKER_LEARNING_WRITE_TABLES,
    metrics,
  })
  const recorder = new LearningMirrorRecorder({
    source: 'worker',
    sink,
    contextTables: WORKER_LEARNING_WRITE_TABLES,
    metrics,
  })
  const db = createLearningMirrorD1(learning.db, recorder)

  const execRes = await (db as any).exec('INSERT INTO predictions VALUES (1)')
  assert.deepEqual(execRes, { count: 1, duration: 1.5 })

  const dumpRes = await (db as any).dump()
  assert.equal(dumpRes.byteLength, 8)

  const futureRes = (db as any).futureMethod('probe')
  assert.equal(futureRes, 'future:probe')

  const session = (db as any).withSession()
  assert.equal(session.getBookmark(), 'bm-123')
  assert.equal(session.unknownSessionMethod(21), 42)

  await recorder.finishInvocation()

  const unmirroredRows = [...ops.outboxRows.values()].filter((r) => r.error_class === 'unmirrored_context')
  assert.equal(unmirroredRows.length, 4)
  for (const row of unmirroredRows) {
    assert.equal(row.kind, 'table_dirty')
    assert.equal(row.payload_parts, 0)
    assert.equal(row.payload_mac, null)
    const tables = JSON.parse(row.tables_json) as string[]
    assert.equal(tables.length, WORKER_LEARNING_WRITE_TABLES.length)
  }
})

// ── 6. waitUntil background writes & budget marker (SPEC §3.3 M5) ────────────

test('waitUntil writes schedule ctx.waitUntil(flush) with write-ahead budget marker resolved on success', async () => {
  const hmacKey = 'unit-test-hmac-key-waituntil-budget-32bytes-secret'
  const learning = createFakeLearningD1()
  const ops = createFakeOpsD1()
  const kv = createFakeKv({
    [LEARNING_ROUTING_KV_KEY]: JSON.stringify({ mode: 'dual_write_read_d1' }),
  })
  const metrics = createEmptyLearningMirrorMetrics()
  const waitUntilPromises: Promise<unknown>[] = []
  const ctx = {
    waitUntil(p: Promise<unknown>) {
      waitUntilPromises.push(p)
    },
  }
  let capturedDb: D1Database | null = null

  await withWorkerLearningMirror(
    {
      KV: kv.kv,
      LEARNING_DB: learning.db,
      OPS_DB: ops.db,
      MULTI_D1_ACTIVE_DOMAINS: 'learning,ops',
      MULTI_D1_STRICT: 'true',
      ML_CONTROLLER_URL: 'https://controller.internal',
      PG_MIRROR_HMAC_KEY: hmacKey,
    },
    ctx,
    async (effectiveEnv) => {
      capturedDb = effectiveEnv.LEARNING_DB!
    },
    {
      metrics,
      fetchImpl: (async () => new Response(JSON.stringify({ status: 'applied' }), { status: 200 })) as typeof fetch,
    },
  )

  await capturedDb!.prepare('UPDATE strategy_spec_registry SET status = ? WHERE id = ?').bind('active', 1).run()
  assert.ok(waitUntilPromises.length >= 1, 'post-invocation write must schedule ctx.waitUntil(flush)')
  await Promise.all(waitUntilPromises)

  assert.equal(metrics.waitUntilFlushesScheduled, 1)
  assert.equal(metrics.budgetMarkersWritten, 1)
  assert.equal(metrics.budgetMarkersResolved, 1)
  const budgetRows = [...ops.outboxRows.values()].filter((r) => r.error_class === 'budget')
  assert.equal(budgetRows.length, 1)
  assert.equal(budgetRows[0].state, 'applied')
  assert.deepEqual(JSON.parse(budgetRows[0].tables_json), ['strategy_spec_registry'])
})

test('waitUntil budget marker stays pending if flush never completes (simulating 30s isolate kill)', async () => {
  const ops = createFakeOpsD1()
  const kv = createFakeKv()
  const metrics = createEmptyLearningMirrorMetrics()
  const sink = createWorkerHttpMirrorSink({
    env: {
      KV: kv.kv,
      OPS_DB: ops.db,
      ML_CONTROLLER_URL: 'https://controller.internal',
      PG_MIRROR_HMAC_KEY: 'unit-test-hmac-key-budget-kill-32bytes',
    },
    opsDb: ops.db,
    metrics,
    fetchImpl: (() => new Promise<Response>(() => {
      // Never resolves (simulates Cloudflare killing isolate mid-flight at 30s M5 limit)
    })) as typeof fetch,
  })

  void sink.sendFlush(
    {
      flush_id: 'worker:waituntil-killed',
      source: 'worker',
      entries: [{ seq: 1, group: 1, sql: 'UPDATE model_artifact_registry SET state = ?', params: ['live'], d1_meta: { changes: 1, last_row_id: 0 } }],
    },
    { tables: ['model_artifact_registry'], useBudgetMarker: true },
  )
  await new Promise((r) => setTimeout(r, 20))

  const budgetRows = [...ops.outboxRows.values()].filter((r) => r.error_class === 'budget')
  assert.equal(budgetRows.length, 1)
  assert.equal(budgetRows[0].state, 'pending')
  assert.deepEqual(JSON.parse(budgetRows[0].tables_json), ['model_artifact_registry'])
})

// ── 7. Outbox failure -> KV lost fallback + S1 fail-closed pending estimate ──

test('outbox write failure writes KV pg_mirror:lost:* and S1 pending-estimate failure fails closed to table_dirty', async () => {
  const ops = createFakeOpsD1({ failAll: true })
  const kv = createFakeKv()
  const metrics = createEmptyLearningMirrorMetrics()
  const nowMs = Date.parse('2026-12-30T14:00:00Z')

  const res = await writeOpsOutboxRecord(
    {
      flushId: 'worker:ops-down-1',
      source: 'worker',
      kind: 'payload',
      tables: ['strategy_decision_log', 'predictions', 'predictions'],
      entryCount: 3,
      errorClass: 'http_503',
      payload: {
        flush_id: 'worker:ops-down-1',
        source: 'worker',
        entries: [{ seq: 1, group: 1, sql: 'INSERT INTO predictions VALUES (?)', params: ['SECRET_VAL'], d1_meta: { changes: 1, last_row_id: 1 } }],
      },
    },
    {
      opsDb: ops.db,
      kv: kv.kv,
      hmacKey: 'test-hmac-key-kv-fallback-32bytes',
      now: () => nowMs,
      metrics,
    },
  )

  assert.equal(res.persistedToOutbox, false)
  assert.equal(res.persistedToKv, true)
  assert.equal(metrics.kvLostMarkerWrites, 1)
  assert.equal(kv.store.size, 1)
  const [[kvKey, kvEntry]] = [...kv.store.entries()]
  assert.ok(parsePgMirrorLostKvKey(kvKey) !== null, 'KV key must parse via pgMirrorSign.parsePgMirrorLostKvKey')
  assert.equal(kvEntry.ttl, PG_MIRROR_LOST_TTL_SECONDS)
  assert.deepEqual(parsePgMirrorLostValue(kvEntry.value), ['predictions', 'strategy_decision_log'])
  assert.equal(kvEntry.value.includes('SECRET_VAL'), false, 'KV lost marker must contain table names ONLY')

  // S1: pending bytes estimate failure fails closed -> downgrades payload to table_dirty
  ops.setFailAll(false)
  ops.setFailPendingEstimate(true)
  const failClosedRes = await writeOpsOutboxRecord(
    {
      flushId: 'worker:s1-fail-closed',
      source: 'worker',
      kind: 'payload',
      tables: ['predictions'],
      entryCount: 1,
      errorClass: 'timeout',
      payload: {
        flush_id: 'worker:s1-fail-closed',
        source: 'worker',
        entries: [{ seq: 1, group: 1, sql: 'INSERT INTO predictions VALUES (1)', params: [], d1_meta: { changes: 1, last_row_id: 1 } }],
      },
    },
    { opsDb: ops.db, kv: kv.kv, hmacKey: 'test-hmac-key-kv-fallback-32bytes', now: () => nowMs },
  )
  assert.equal(failClosedRes.effectiveKind, 'table_dirty')
  assert.equal(ops.outboxRows.get('worker:s1-fail-closed')?.kind, 'table_dirty')
  assert.equal(ops.outboxRows.get('worker:s1-fail-closed')?.payload_parts, 0)

  // 200 MiB global pending cap downgrades payload -> table_dirty
  ops.setFailPendingEstimate(false)
  ops.setPendingBytes(200 * 1024 * 1024)
  const capped = await writeOpsOutboxRecord(
    {
      flushId: 'worker:cap-1',
      source: 'worker',
      kind: 'payload',
      tables: ['predictions'],
      entryCount: 1,
      errorClass: 'timeout',
      payload: {
        flush_id: 'worker:cap-1',
        source: 'worker',
        entries: [{ seq: 1, group: 1, sql: 'INSERT INTO predictions VALUES (1)', params: [], d1_meta: { changes: 1, last_row_id: 1 } }],
      },
    },
    { opsDb: ops.db, kv: kv.kv, hmacKey: 'test-hmac-key-kv-fallback-32bytes', now: () => nowMs },
  )
  assert.equal(capped.effectiveKind, 'table_dirty')
  assert.equal(ops.outboxRows.get('worker:cap-1')?.kind, 'table_dirty')

  const parts = splitUtf8Parts('繁體中文測試abc'.repeat(20), 64)
  assert.ok(parts.length > 1)
  assert.equal(parts.join(''), '繁體中文測試abc'.repeat(20))
  assert.ok(buildPgMirrorLostKvKey('20261230').startsWith(PG_MIRROR_LOST_KEY_PREFIX))
})

// ── 8. Node-runner spool: inflight BEFORE first D1 write, 0600, 256 MiB, S4 ──

function assertSpoolPosixMode0600(
  filePath: string,
  opts?: { platform?: NodeJS.Platform; readMode?: (p: string) => number },
): boolean {
  const platform = opts?.platform ?? process.platform
  if (platform === 'win32') return false
  const readMode = opts?.readMode ?? ((p: string) => fs.statSync(p).mode & 0o777)
  assert.equal(readMode(filePath), 0o600)
  return true
}

test('node-runner spool writes inflight BEFORE first D1 write, enforces 0600 & 256 MiB cap, and deduplicates disabled marker (S4)', async () => {
  assert.equal(NODE_SPOOL_MAX_BYTES, 256 * 1024 * 1024)

  const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 's12-spool-test-'))
  const spoolPath = path.join(tmpDir, 'events.jsonl')
  const timeline: string[] = []
  const ops = createFakeOpsD1({ onEvent: (ev) => timeline.push(ev) })
  const learning = createFakeLearningD1({ onEvent: (ev) => timeline.push(ev) })
  const kv = createFakeKv({
    [LEARNING_ROUTING_KV_KEY]: JSON.stringify({ mode: 'dual_write_read_d1' }),
  })

  try {
    await withNodeSpoolLearningMirror(
      {
        KV: kv.kv,
        LEARNING_DB: learning.db,
        OPS_DB: ops.db,
        MULTI_D1_ACTIVE_DOMAINS: 'learning,ops',
        MULTI_D1_STRICT: 'true',
      },
      {
        source: 'node:screener',
        runId: 'screener-run-42',
        jobTables: NODE_SCREENER_LEARNING_WRITE_TABLES,
        spoolPath,
        outboxDb: ops.db,
      },
      async (env) => {
        await env.LEARNING_DB!.prepare('INSERT INTO strategy_decision_log (id, score) VALUES (?, ?)').bind(1, 0.91).run()
      },
    )

    const inflightIdx = timeline.indexOf('ops_outbox_insert:inflight:table_dirty')
    const firstWriteIdx = timeline.indexOf('learning_d1:run:INSERT')
    assert.ok(inflightIdx >= 0, 'inflight marker must be written to ops D1')
    assert.ok(firstWriteIdx > inflightIdx, `inflight marker (${inflightIdx}) must precede first learning D1 write (${firstWriteIdx})`)

    if (process.platform !== 'win32') {
      assertSpoolPosixMode0600(spoolPath)
    }
    const lines = fs.readFileSync(spoolPath, 'utf8').trim().split('\n').map((l) => JSON.parse(l))
    assert.equal(lines.length, 2)
    assert.equal(lines[0].event, 'inflight')
    assert.equal(ops.outboxRows.get(lines[0].flush_id)?.error_class, 'inflight')
    assert.equal(ops.outboxRows.get(lines[0].flush_id)?.payload_mac, null)
    assert.equal(lines[1].source, 'node:screener')
    assert.equal(lines[1].entries.length, 1)

    // 256 MiB cap behavior: stops spooling + writes table_dirty with canonical error_class='budget'
    const capSpoolPath = path.join(tmpDir, 'capped.jsonl')
    const capOps = createFakeOpsD1()
    const capSink = createNodeSpoolMirrorSink({
      source: 'node:s12',
      spoolPath: capSpoolPath,
      jobTables: NODE_S12_LEARNING_WRITE_TABLES,
      opsDb: capOps.db,
      kv: kv.kv,
      maxSpoolBytes: 1200,
    })
    await capSink.writeInflightMarker('s12-cap-test')
    const sizeAfterInflight = fs.statSync(capSpoolPath).size
    assert.ok(sizeAfterInflight > 0 && sizeAfterInflight < 1200)

    const bigPayload: LearningMirrorFlushPayload = {
      flush_id: 'node:s12:big-1',
      source: 'node:s12',
      entries: [{
        seq: 1,
        group: 1,
        sql: 'INSERT INTO s12_structure_snapshots (id, payload) VALUES (?, ?)',
        params: [1, 'x'.repeat(1024)],
        d1_meta: { changes: 1, last_row_id: 1 },
      }],
    }
    const overflowRes = await capSink.sendFlush(bigPayload, {
      tables: ['s12_structure_snapshots'],
      useBudgetMarker: false,
    })
    assert.equal(overflowRes.ok, false)
    assert.equal(overflowRes.errorClass, 'budget')
    assert.equal(capSink.isOverflowed(), true)
    assert.equal(fs.statSync(capSpoolPath).size, sizeAfterInflight, 'oversized batch must NOT be appended to spool')
    const overflowRows = [...capOps.outboxRows.values()].filter((r) => r.error_class === 'budget')
    assert.equal(overflowRows.length, 1)
    assert.equal(overflowRows[0].kind, 'table_dirty')

    // Rejects spool path inside ATOMIC_CHECKPOINT_DIR AND deduplicates disabled marker once per run (S4)
    const checkpointDir = path.join(tmpDir, 'atomic-ckpt')
    fs.mkdirSync(checkpointDir, { recursive: true })
    const forbiddenSpool = path.join(checkpointDir, 'forbidden.jsonl')
    const ckptOps = createFakeOpsD1()
    const ckptSink = createNodeSpoolMirrorSink({
      source: 'node:screener',
      spoolPath: forbiddenSpool,
      atomicCheckpointDir: checkpointDir,
      jobTables: ['strategy_decision_log'],
      opsDb: ckptOps.db,
      kv: kv.kv,
    })
    await ckptSink.writeInflightMarker('ckpt-guard')
    await ckptSink.sendFlush(
      { flush_id: 'node:screener:ckpt-1', source: 'node:screener', entries: [{ seq: 1, group: 1, sql: 'INSERT INTO strategy_decision_log VALUES (1)', params: [], d1_meta: { changes: 1, last_row_id: 1 } }] },
      { tables: ['strategy_decision_log'], useBudgetMarker: false },
    )
    await ckptSink.sendFlush(
      { flush_id: 'node:screener:ckpt-2', source: 'node:screener', entries: [{ seq: 2, group: 2, sql: 'INSERT INTO strategy_decision_log VALUES (2)', params: [], d1_meta: { changes: 1, last_row_id: 2 } }] },
      { tables: ['strategy_decision_log'], useBudgetMarker: false },
    )
    assert.equal(fs.existsSync(forbiddenSpool), false, 'must NEVER create spool file inside ATOMIC_CHECKPOINT_DIR')
    const disabledRows = [...ckptOps.outboxRows.values()].filter((r) => r.error_class === 'unmirrored_context')
    assert.equal(disabledRows.length, 1, 'S4: spool-disabled table_dirty marker must be written at most once per run')
  } finally {
    fs.rmSync(tmpDir, { recursive: true, force: true })
  }
})

test('spool 0600 mode guard skips only on win32 and strictly enforces 0600 on POSIX', () => {
  assert.equal(assertSpoolPosixMode0600('/unused/spool.jsonl', { platform: 'win32', readMode: () => 0o666 }), false)
  assert.equal(assertSpoolPosixMode0600('/unused/spool.jsonl', { platform: 'linux', readMode: () => 0o600 }), true)
  assert.throws(
    () => assertSpoolPosixMode0600('/unused/spool.jsonl', { platform: 'linux', readMode: () => 0o666 }),
    /438.*384|0o600|AssertionError/,
  )
  if (process.platform !== 'win32') {
    const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 's12-spool-mode-guard-'))
    try {
      const looseFile = path.join(tmpDir, 'loose.jsonl')
      fs.writeFileSync(looseFile, 'x\n', { mode: 0o644 })
      fs.chmodSync(looseFile, 0o644)
      assert.throws(() => assertSpoolPosixMode0600(looseFile))
    } finally {
      fs.rmSync(tmpDir, { recursive: true, force: true })
    }
  }
})

// ── 9. F3: Fail-closed Atomic read-only detection guard (0 learning binding, 0 spool) ─

test('F3: atomic read-only detection guard throws atomic_population_read_only, executes 0 writes, writes 0 spool, and records unmirrored_context', async () => {
  const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 's12-atomic-test-'))
  const decoySpool = path.join(tmpDir, 'must-not-exist.jsonl')
  const prevSpoolEnv = process.env.PG_MIRROR_SPOOL
  process.env.PG_MIRROR_SPOOL = decoySpool

  try {
    const ops = createFakeOpsD1()
    const alerts: string[] = []
    const { logger } = createCapturingLogger()

    const detection = createAtomicReadOnlyDetectionD1(ops.db, {
      source: 'node:atomic',
      outboxDb: ops.db,
      logger,
      onAlert: (line) => { alerts.push(line) },
    })

    // Atomic env shape: strictly NO LEARNING_DB binding (preserves S1-0 atomic_population_read_only)
    const atomicEnv = {
      DB: detection.db,
      OPS_DB: detection.db,
      MULTI_D1_ACTIVE_DOMAINS: 'ops',
      MULTI_D1_STRICT: 'true',
    } as any

    // Verify learning domain cannot obtain a writable binding:
    // - shadowDatabaseForDataDomain returns null (no LEARNING_DB binding)
    // - databaseForDataDomain(atomicEnv, 'learning') resolves to read-only DB and any write throws atomic_population_read_only
    assert.equal(shadowDatabaseForDataDomain(atomicEnv, 'learning'), null)
    const routedLearningDb = databaseForDataDomain(atomicEnv, 'learning')
    assert.equal(routedLearningDb, detection.db)
    assert.throws(
      () => routedLearningDb.prepare('INSERT INTO predictions (id) VALUES (?)'),
      /atomic_population_read_only/,
    )
    await detection.flushPendingMarkers()
    assert.equal(ops.outboxRows.size, 1)
    assert.equal([...ops.outboxRows.values()][0].error_class, 'unmirrored_context')
    assert.deepEqual(JSON.parse([...ops.outboxRows.values()][0].tables_json), ['predictions'])
    ops.outboxRows.clear()
    alerts.length = 0

    // SELECT passes through cleanly with 0 outbox markers and 0 alerts
    const selectRes = await detection.db.prepare('SELECT 1 AS ok').all()
    assert.equal(selectRes.success, true)
    assert.equal(ops.getCounts().selectCalls, 1)
    assert.equal(ops.outboxRows.size, 0)
    assert.equal(alerts.length, 0)

    // Non-SELECT learning write throws atomic_population_read_only (fail-closed!) AND writes unmirrored_context marker
    assert.throws(
      () => detection.db.prepare('INSERT INTO strategy_decision_log (id, note) VALUES (?, ?)'),
      /atomic_population_read_only/,
    )
    // SPEC §11-11 (probe E): ops-table write & disallowed methods use S1-0 atomic inventory ([] = 0 learning tables),
    // NEVER Worker's 80-table list and NEVER bogus unknown table markers.
    assert.throws(
      () => detection.db.prepare("INSERT INTO scheduler_run_log (task) VALUES ('atomic')"),
      /atomic_population_read_only/,
    )
    assert.throws(
      () => (detection.db as any).exec('DELETE FROM predictions'),
      /atomic_population_read_only/,
    )
    assert.throws(
      () => (detection.db as any).batch([]),
      /atomic_population_read_only/,
    )
    await detection.flushPendingMarkers()

    assert.equal(fs.existsSync(decoySpool), false, 'atomic detection mode must NEVER create or write spool files')
    assert.equal(ops.outboxRows.size, 4)
    const rows = [...ops.outboxRows.values()]
    assert.equal(rows[0].source, 'node:atomic')
    assert.equal(rows[0].kind, 'table_dirty')
    assert.equal(rows[0].error_class, 'unmirrored_context')
    assert.equal(rows[0].payload_parts, 0)
    assert.equal(rows[0].payload_mac, null)
    assert.deepEqual(JSON.parse(rows[0].tables_json), ['strategy_decision_log'])

    // Ops table violation -> tables_json is strictly [] (0 learning tables, NOT 80 Worker tables!)
    assert.equal(rows[1].error_class, 'unmirrored_context')
    assert.deepEqual(JSON.parse(rows[1].tables_json), [])
    // exec() / batch() -> tables_json is strictly [] (S1-0 NODE_ATOMIC_LEARNING_WRITE_TABLES)
    assert.equal(rows[2].error_class, 'unmirrored_context')
    assert.deepEqual(JSON.parse(rows[2].tables_json), [])
    assert.equal(rows[3].error_class, 'unmirrored_context')
    assert.deepEqual(JSON.parse(rows[3].tables_json), [])
    assert.equal(alerts.length, 4)
  } finally {
    if (prevSpoolEnv === undefined) delete process.env.PG_MIRROR_SPOOL
    else process.env.PG_MIRROR_SPOOL = prevSpoolEnv
    fs.rmSync(tmpDir, { recursive: true, force: true })
  }
})

// ── 10. Sentinel log leak test (SPEC §3.9b, SECURITY_REVIEW S-F) ─────────────

test('sentinel log test: zero SQL text, zero bind params, zero response body, zero HMAC key in all logs/alerts/KV', async () => {
  const SENTINEL_PARAM = '__SENTINEL_9f3_PARAM_LEAK_CHECK__'
  const SENTINEL_SQL_LIT = '__SENTINEL_9f3_SQL_LITERAL__'
  const SENTINEL_RESP = '__SENTINEL_9f3_HTTP_BODY__'
  const SENTINEL_KEY = '__SENTINEL_9f3_HMAC_KEY_SECRET_32B__'

  const capturedLogs: string[] = []
  const capturedAlerts: string[] = []
  const logger: LearningMirrorLogger = {
    info: (m) => capturedLogs.push(m),
    warn: (m) => capturedLogs.push(m),
    error: (m) => capturedLogs.push(m),
  }

  const learning = createFakeLearningD1()
  const ops = createFakeOpsD1({ failAll: true })
  const kv = createFakeKv({
    [LEARNING_ROUTING_KV_KEY]: JSON.stringify({ mode: 'dual_write_read_d1' }),
  })

  await withWorkerLearningMirror(
    {
      KV: kv.kv,
      LEARNING_DB: learning.db,
      OPS_DB: ops.db,
      MULTI_D1_ACTIVE_DOMAINS: 'learning,ops',
      MULTI_D1_STRICT: 'true',
      ML_CONTROLLER_URL: 'https://controller.internal',
      PG_MIRROR_HMAC_KEY: SENTINEL_KEY,
    },
    null,
    async (env) => {
      await env.LEARNING_DB!
        .prepare(`INSERT INTO config_lifecycle_state (state_json, tag) VALUES (?, '${SENTINEL_SQL_LIT}')`)
        .bind(SENTINEL_PARAM)
        .run()
      await env.LEARNING_DB!
        .prepare(`CREATE TABLE IF NOT EXISTS strategy_spec_registry (x TEXT DEFAULT '${SENTINEL_SQL_LIT}')`)
        .run()
      await (env.LEARNING_DB as any).exec(`DELETE FROM predictions WHERE note = '${SENTINEL_PARAM}'`)
    },
    {
      logger,
      retryDelayMs: 1,
      sleep: async () => undefined,
      onAlert: (_ev, summary) => { capturedAlerts.push(summary) },
      fetchImpl: (async () => new Response(`PG error detail: ${SENTINEL_RESP}`, { status: 500 })) as typeof fetch,
    },
  )

  const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 's12-sentinel-'))
  try {
    const spoolSink = createNodeSpoolMirrorSink({
      source: 'node:screener',
      spoolPath: path.join(tmpDir, 'cap.jsonl'),
      jobTables: ['strategy_decision_log'],
      opsDb: ops.db,
      kv: kv.kv,
      maxSpoolBytes: 100,
      logger,
    })
    await spoolSink.sendFlush(
      {
        flush_id: 'node:screener:sentinel',
        source: 'node:screener',
        entries: [{
          seq: 1,
          group: 1,
          sql: `UPDATE strategy_decision_log SET note = ? WHERE tag = '${SENTINEL_SQL_LIT}'`,
          params: [SENTINEL_PARAM],
          d1_meta: { changes: 1, last_row_id: 0 },
        }],
      },
      { tables: ['strategy_decision_log'], useBudgetMarker: false },
    )
  } finally {
    fs.rmSync(tmpDir, { recursive: true, force: true })
  }

  // Atomic read-only detection violation must not leak SQL/sentinel into stderr/alerts/KV
  const atomicDet = createAtomicReadOnlyDetectionD1(ops.db, {
    source: 'node:atomic',
    outboxDb: ops.db,
    kv: kv.kv,
    logger,
    onAlert: (line) => { capturedAlerts.push(line) },
  })
  assert.throws(
    () => atomicDet.db.prepare(`INSERT INTO config_lifecycle_state (state_json) VALUES ('${SENTINEL_PARAM}') -- ${SENTINEL_SQL_LIT}`),
    /atomic_population_read_only/,
  )
  await atomicDet.flushPendingMarkers()

  const allOutputs = [
    ...capturedLogs,
    ...capturedAlerts,
    ...[...kv.store.entries()]
      .filter(([k]) => k.startsWith(PG_MIRROR_LOST_KEY_PREFIX))
      .map(([, v]) => v.value),
  ].join('\n')

  assert.ok(capturedLogs.length > 0, 'test must actually exercise failure logging paths')
  for (const forbidden of [SENTINEL_PARAM, SENTINEL_SQL_LIT, SENTINEL_RESP, SENTINEL_KEY]) {
    assert.equal(
      allOutputs.includes(forbidden),
      false,
      `Forbidden sentinel leaked into logs/alerts/KV: ${forbidden}`,
    )
  }
})

// ── 11. Entrypoint wiring & F1/F3 single-owner contract tests ────────────────

test('F1/F3 contract: recorder imports S1-4 pgMirrorSign.ts, index.ts/node-runner wire correctly, atomic never binds LEARNING_DB', () => {
  const recorderSrc = fs.readFileSync(new URL('./learningMirrorRecorder.ts', import.meta.url), 'utf8')
  const indexSrc = fs.readFileSync(new URL('../index.ts', import.meta.url), 'utf8')
  const screenerSrc = fs.readFileSync(new URL('../node-runner/screenerJobMain.ts', import.meta.url), 'utf8')
  const s12Src = fs.readFileSync(new URL('../node-runner/s12StructureBatchJobMain.ts', import.meta.url), 'utf8')
  const atomicSrc = fs.readFileSync(new URL('../node-runner/atomicPopulationJobMain.ts', import.meta.url), 'utf8')

  // F1: learningMirrorRecorder.ts imports from S1-4 pgMirrorSign.ts and has zero duplicate HMAC implementation
  assert.ok(recorderSrc.includes("from './pgMirrorSign'"))
  assert.equal(recorderSrc.includes('crypto.subtle.importKey'), false, 'HMAC signing must live solely in pgMirrorSign.ts')
  assert.equal(recorderSrc.includes('crypto.subtle.digest'), false, 'SHA-256 helper must live solely in pgMirrorSign.ts')

  // Worker index.ts wraps all 3 entrypoints before withOpsRuntimeScope
  assert.equal((indexSrc.match(/withWorkerLearningMirror\(/g) ?? []).length, 3)
  assert.equal(indexSrc.includes('learningMirrorNodeSpool'), false, 'Worker bundle must never import node:fs spool module')

  // Screener & S12 use withNodeSpoolLearningMirror
  assert.ok(screenerSrc.includes('withNodeSpoolLearningMirror'))
  assert.ok(screenerSrc.includes("source: 'node:screener'"))
  assert.ok(s12Src.includes('withNodeSpoolLearningMirror'))
  assert.ok(s12Src.includes("source: 'node:s12'"))

  // F3: atomicPopulationJobMain.ts preserves S1-0 atomic_population_read_only invariant (0 LEARNING_DB, 0 spool)
  assert.ok(atomicSrc.includes('createAtomicReadOnlyDetectionD1'))
  assert.ok(atomicSrc.includes('atomic_population_read_only'))
  assert.ok(atomicSrc.includes('/^\\s*SELECT\\b/i'))
  assert.equal(atomicSrc.includes('LEARNING_DB'), false, 'atomic must NEVER bind or reference LEARNING_DB')
  assert.equal(atomicSrc.includes('CF_D1_LEARNING_DB_ID'), false, 'atomic must NEVER reference CF_D1_LEARNING_DB_ID')
  assert.equal(atomicSrc.includes('learningMirrorNodeSpool'), false)
  assert.equal(atomicSrc.includes('withNodeSpoolLearningMirror'), false)
  assert.equal(atomicSrc.includes('PG_MIRROR_SPOOL'), false)
})

// ── 12. Buffer thresholds, 15s invocation budget, and runtime DDL ────────────

test('buffer auto-flushes at 200 entries or 2 MiB threshold, runtime DDL emits ddl_seen without HTTP apply', async () => {
  const sentFlushes: LearningMirrorFlushPayload[] = []
  const ddlEvents: string[][] = []
  const learning = createFakeLearningD1()

  const recorder = new LearningMirrorRecorder({
    source: 'worker',
    maxBufferEntries: 200,
    maxBufferBytes: 2 * 1024 * 1024,
    sink: {
      async sendFlush(payload) {
        sentFlushes.push(payload)
        return { ok: true, status: 'applied' }
      },
      async onDdlSeen(tables) {
        ddlEvents.push(tables)
      },
    },
  })
  const db = createLearningMirrorD1(learning.db, recorder)

  const ddlRes = await db.prepare('CREATE TABLE IF NOT EXISTS strategy_spec_registry (id INTEGER)').run()
  assert.equal(ddlRes.success, true)

  for (let i = 1; i <= 205; i += 1) {
    await db.prepare('INSERT INTO predictions (id) VALUES (?)').bind(i).run()
  }
  await recorder.finishInvocation()

  assert.deepEqual(ddlEvents, [['strategy_spec_registry']])
  assert.equal(sentFlushes.length, 2)
  assert.equal(sentFlushes[0].entries.length, 200)
  assert.equal(sentFlushes[1].entries.length, 5)
})

test('Worker invocation 15s mirror budget exhaustion falls back directly to outbox with error_class=budget', async () => {
  const hmacKey = 'unit-test-hmac-key-invocation-budget-32bytes-ok'
  const ops = createFakeOpsD1()
  const kv = createFakeKv()
  const metrics = createEmptyLearningMirrorMetrics()
  let nowMs = 1_767_100_000_000
  let fetchCalls = 0

  const sink = createWorkerHttpMirrorSink({
    env: {
      KV: kv.kv,
      OPS_DB: ops.db,
      ML_CONTROLLER_URL: 'https://controller.internal',
      PG_MIRROR_HMAC_KEY: hmacKey,
    },
    opsDb: ops.db,
    invocationBudgetMs: 15_000,
    breaker: new MirrorCircuitBreaker(3, 300_000, () => nowMs),
    now: () => nowMs,
    metrics,
    fetchImpl: (async () => {
      fetchCalls += 1
      nowMs += 15_100
      return new Response(JSON.stringify({ status: 'applied' }), { status: 200 })
    }) as typeof fetch,
  })

  const r1 = await sink.sendFlush(
    { flush_id: 'worker:b1', source: 'worker', entries: [{ seq: 1, group: 1, sql: 'INSERT INTO predictions VALUES (1)', params: [], d1_meta: { changes: 1, last_row_id: 1 } }] },
    { tables: ['predictions'], useBudgetMarker: false },
  )
  assert.equal(r1.ok, true)
  assert.equal(fetchCalls, 1)

  const r2 = await sink.sendFlush(
    { flush_id: 'worker:b2', source: 'worker', entries: [{ seq: 2, group: 2, sql: 'INSERT INTO predictions VALUES (2)', params: [], d1_meta: { changes: 1, last_row_id: 2 } }] },
    { tables: ['predictions'], useBudgetMarker: false },
  )
  assert.equal(r2.ok, false)
  assert.equal(r2.errorClass, 'budget')
  assert.equal(fetchCalls, 1, 'must skip HTTP once 15s invocation budget is exhausted')
  assert.equal(metrics.budgetExceededFlushes, 1)
  assert.equal(ops.outboxRows.get('worker:b2')?.error_class, 'budget')
  assert.equal(ops.outboxRows.get('worker:b2')?.kind, 'payload')
})

// ── 13. R1 (§11-10) & S-b: missing HMAC key / controller URL -> unmirrored_context ─

test('R1 (§11-10) & S-b: missing PG_MIRROR_HMAC_KEY or ML_CONTROLLER_URL writes unmirrored_context (never mac_mismatch)', async () => {
  // Case 1 (R1 / §11-10): missing HMAC key -> table_dirty + error_class='unmirrored_context' (NEVER 'mac_mismatch')
  const opsMissingKey = createFakeOpsD1()
  const kv = createFakeKv()
  const { logger: keyLogger, lines: keyLogs } = createCapturingLogger()
  let fetchCalled = 0
  const sinkMissingKey = createWorkerHttpMirrorSink({
    env: {
      KV: kv.kv,
      OPS_DB: opsMissingKey.db,
      ML_CONTROLLER_URL: 'https://controller.internal',
      PG_MIRROR_HMAC_KEY: '',
    },
    opsDb: opsMissingKey.db,
    logger: keyLogger,
    fetchImpl: (async () => {
      fetchCalled += 1
      return new Response('{}', { status: 200 })
    }) as typeof fetch,
  })

  const r1 = await sinkMissingKey.sendFlush(
    {
      flush_id: 'worker:nokey-1',
      source: 'worker',
      entries: [{ seq: 1, group: 1, sql: 'INSERT INTO predictions (id) VALUES (1)', params: [], d1_meta: { changes: 1, last_row_id: 1 } }],
    },
    { tables: ['predictions'], useBudgetMarker: false },
  )
  const r2 = await sinkMissingKey.sendFlush(
    {
      flush_id: 'worker:nokey-2',
      source: 'worker',
      entries: [{ seq: 2, group: 2, sql: 'INSERT INTO persona_opinions (id) VALUES (2)', params: [], d1_meta: { changes: 1, last_row_id: 2 } }],
    },
    { tables: ['persona_opinions'], useBudgetMarker: false },
  )
  assert.equal(fetchCalled, 0)
  assert.equal(r1.ok, false)
  assert.equal(r1.errorClass, 'unmirrored_context')
  assert.notEqual(r1.errorClass, 'mac_mismatch')
  assert.equal(r2.errorClass, 'unmirrored_context')
  assert.notEqual(r2.errorClass, 'mac_mismatch')

  const row1 = opsMissingKey.outboxRows.get('worker:nokey-1')!
  const row2 = opsMissingKey.outboxRows.get('worker:nokey-2')!
  assert.equal(row1.kind, 'table_dirty')
  assert.equal(row1.error_class, 'unmirrored_context')
  assert.notEqual(row1.error_class, 'mac_mismatch')
  assert.equal(row2.error_class, 'unmirrored_context')
  assert.ok(keyLogs.some((l) => l.includes('reason=hmac_key_missing')))

  // Case 2 (S-b): missing ML_CONTROLLER_URL -> signed payload outbox + error_class='unmirrored_context'
  const opsMissingUrl = createFakeOpsD1()
  const { logger: urlLogger, lines: urlLogs } = createCapturingLogger()
  const sinkMissingUrl = createWorkerHttpMirrorSink({
    env: {
      KV: kv.kv,
      OPS_DB: opsMissingUrl.db,
      ML_CONTROLLER_URL: '',
      PG_MIRROR_HMAC_KEY: 'unit-test-hmac-key-missing-url-32bytes-valid',
    },
    opsDb: opsMissingUrl.db,
    logger: urlLogger,
    fetchImpl: (async () => {
      fetchCalled += 1
      return new Response('{}', { status: 200 })
    }) as typeof fetch,
  })
  const rUrl = await sinkMissingUrl.sendFlush(
    {
      flush_id: 'worker:nourl-1',
      source: 'worker',
      entries: [{ seq: 1, group: 1, sql: 'INSERT INTO predictions (id) VALUES (3)', params: [], d1_meta: { changes: 1, last_row_id: 3 } }],
    },
    { tables: ['predictions'], useBudgetMarker: false },
  )
  assert.equal(fetchCalled, 0)
  assert.equal(rUrl.ok, false)
  assert.equal(rUrl.errorClass, 'unmirrored_context')
  const urlRow = opsMissingUrl.outboxRows.get('worker:nourl-1')!
  assert.equal(urlRow.kind, 'payload')
  assert.equal(urlRow.error_class, 'unmirrored_context')
  assert.ok(urlLogs.some((l) => l.includes('reason=controller_url_missing')))
})

// ── 14. SPEC 12/23 appendix: D1 commit unknown (d1_commit_unknown) ───────────

test('SPEC 12/23: classifyD1WriteErrorOutcome separates deterministic SQL/capacity rejections from unknown outcomes (ambiguous -> commit_unknown)', () => {
  // Deterministic non-commit errors (SQL / schema / constraint / input / capacity full)
  const deterministicCases: unknown[] = [
    new Error('D1_ERROR: UNIQUE constraint failed: predictions.date, predictions.symbol: SQLITE_CONSTRAINT'),
    new Error('D1_CONSTRAINT_FAILED: NOT NULL constraint failed: predictions.symbol'),
    new Error('D1_ERROR: near "INSRT": syntax error: SQLITE_ERROR'),
    new Error('D1_ERROR: no such table: missing_learning_tbl'),
    new Error('D1_ERROR: table predictions has 3 columns but 2 values were supplied'),
    new Error('D1_TYPE_ERROR: Type undefined not supported for value'),
    new Error('D1_ERROR: too many SQL variables'),
    new Error('D1_ERROR: database or disk is full: SQLITE_FULL'),
    new Error('D1_STORAGE_LIMIT: exceeded maximum DB size (10 GB)'),
    new Error('D1 REST HTTP 400: {"errors":[{"code":7500,"message":"UNIQUE constraint failed: predictions.id"}]}'),
    new Error('D1 REST HTTP 400: {"errors":[{"code":7500,"message":"SQLITE_FULL: database or disk is full"}]}'),
    Object.assign(new Error('D1_ERROR'), { cause: new Error('FOREIGN KEY constraint failed') }),
  ]
  for (const err of deterministicCases) {
    assert.equal(
      classifyD1WriteErrorOutcome(err),
      'deterministic_rejected',
      `Expected deterministic_rejected for: ${String(err)}`,
    )
  }

  // Unknown-outcome errors (timeout / network / HTTP 5xx / unparseable / overload / ambiguous)
  const unknownCases: unknown[] = [
    Object.assign(new Error('The operation was aborted'), { name: 'AbortError' }),
    Object.assign(new Error('Request timed out'), { name: 'TimeoutError' }),
    Object.assign(new Error('connect ETIMEDOUT'), { code: 'ETIMEDOUT' }),
    new TypeError('fetch failed'),
    Object.assign(new Error('read ECONNRESET'), { code: 'ECONNRESET' }),
    new Error('D1_ERROR: Network connection lost.'),
    new Error('D1 REST HTTP 500: {"errors":[{"code":7500,"message":"Internal error"}]}'),
    new Error('D1 REST HTTP 502: Bad Gateway'),
    new Error('D1 REST HTTP 503: Service Unavailable'),
    new Error('D1 REST HTTP 504: Gateway Timeout'),
    // HTTP 5xx ALWAYS wins even if body contains SQLITE_ERROR text
    new Error('D1 REST HTTP 500: SQLITE_ERROR bogus error body'),
    Object.assign(new Error('upstream failed'), { status: 503 }),
    new SyntaxError('Unexpected token < in JSON at position 0'),
    new Error('D1_ERROR: database is overloaded (7429)'),
    new Error('D1_INTERNAL_ERROR: transient backend reset'),
    Object.assign(new Error('D1_ERROR'), { cause: new Error('connection reset by peer') }),
    // SPEC 12/23 rule #3: ambiguous / unrecognized error MUST default to commit_unknown
    new Error('Unclassified opaque failure'),
    null,
    undefined,
  ]
  for (const err of unknownCases) {
    assert.equal(
      classifyD1WriteErrorOutcome(err),
      'commit_unknown',
      `Expected commit_unknown for: ${String(err)}`,
    )
  }
})

test('SPEC 12/23: unknown D1 write errors (timeout/network/5xx/unparseable/batch) write table_dirty d1_commit_unknown BEFORE rethrowing original error; deterministic & reads do not', async () => {
  let nextError: Error | null = null
  let nextBatchResultOverride: Array<{ success: boolean; error?: string }> | null = null
  const timeline: string[] = []

  const makeControllableLearningD1 = (): D1Database => {
    const STMT_TAG = Symbol('ctrlStmt')
    const exec = (op: string, sql: string) => {
      timeline.push(`d1:${op}`)
      if (nextError) {
        const err = nextError
        nextError = null
        throw err
      }
      return { results: [], success: true, meta: { changes: 1, last_row_id: 1 } }
    }
    const makeStmt = (sql: string, params: unknown[] = []): any => ({
      [STMT_TAG]: { sql, params },
      bind(...v: unknown[]) { return makeStmt(sql, [...v]) },
      async run() { return exec('run', sql) },
      async all() { return exec('all', sql) },
      async first() { return exec('first', sql) },
      async raw() { exec('raw', sql); return [] },
    })
    return {
      prepare(sql: string) { return makeStmt(sql) },
      async batch(stmts: any[]) {
        timeline.push('d1:batch')
        if (nextError) {
          const err = nextError
          nextError = null
          throw err
        }
        if (nextBatchResultOverride) {
          const res = nextBatchResultOverride
          nextBatchResultOverride = null
          return res.map((r) => ({ results: [], success: r.success, meta: {}, error: r.error }))
        }
        return stmts.map(() => ({ results: [], success: true, meta: { changes: 1, last_row_id: 1 } }))
      },
    } as unknown as D1Database
  }

  const learningDb = makeControllableLearningD1()
  const ops = createFakeOpsD1({ onEvent: (ev) => timeline.push(ev) })
  const kv = createFakeKv({
    [LEARNING_ROUTING_KV_KEY]: JSON.stringify({ mode: 'dual_write_read_d1' }),
  })
  const metrics = createEmptyLearningMirrorMetrics()
  const { logger, lines: logLines } = createCapturingLogger()

  await withWorkerLearningMirror(
    {
      KV: kv.kv,
      LEARNING_DB: learningDb,
      OPS_DB: ops.db,
      MULTI_D1_ACTIVE_DOMAINS: 'learning,ops',
      MULTI_D1_STRICT: 'true',
      ML_CONTROLLER_URL: 'https://controller.internal',
      PG_MIRROR_HMAC_KEY: 'unit-test-hmac-key-d1-commit-unknown-32bytes',
    },
    null,
    async (env) => {
      const db = env.LEARNING_DB!

      // 1. Timeout on .run() -> writes d1_commit_unknown marker BEFORE rethrowing EXACT original error
      const timeoutErr = Object.assign(new Error('D1 query timed out'), { name: 'TimeoutError' })
      nextError = timeoutErr
      let caught: unknown = null
      try {
        await db.prepare('INSERT INTO predictions (id) VALUES (?)').bind(1).run()
      } catch (e) {
        caught = e
        timeline.push('caller:caught_timeout')
      }
      assert.strictEqual(caught, timeoutErr, 'must rethrow exact original timeout error')
      const markerIdx = timeline.indexOf('ops_outbox_insert:d1_commit_unknown:table_dirty')
      const caughtIdx = timeline.indexOf('caller:caught_timeout')
      assert.ok(markerIdx >= 0 && markerIdx < caughtIdx, 'table_dirty marker MUST be written BEFORE rethrowing')

      // 2. Network error on .all() (UPSERT) -> writes d1_commit_unknown with ['predictions']
      const netErr = new TypeError('fetch failed')
      nextError = netErr
      await assert.rejects(
        () => db.prepare('INSERT INTO predictions (id) VALUES (?) ON CONFLICT(id) DO UPDATE SET id = excluded.id').bind(2).all(),
        (e: unknown) => e === netErr,
      )

      // 3. HTTP 503 on .first() & SyntaxError on .raw()
      const http503Err = new Error('D1 REST HTTP 503: Service Unavailable')
      nextError = http503Err
      await assert.rejects(
        () => db.prepare('UPDATE strategy_decision_log SET score = ? WHERE id = ? RETURNING id').bind(0.8, 1).first(),
        (e: unknown) => e === http503Err,
      )
      const parseErr = new SyntaxError('Unexpected token < in JSON at position 0')
      nextError = parseErr
      await assert.rejects(
        () => db.prepare('DELETE FROM persona_opinions WHERE id = ?').bind(9).raw(),
        (e: unknown) => e === parseErr,
      )

      // 4. Batch failing with 502 containing multiple writes -> marks all write tables dirty
      const batch502Err = new Error('D1 REST HTTP 502: Bad Gateway')
      nextError = batch502Err
      await assert.rejects(
        () => db.batch([
          db.prepare('SELECT * FROM predictions WHERE id = ?').bind(1),
          db.prepare('INSERT INTO predictions (id) VALUES (?)').bind(3),
          db.prepare('UPDATE strategy_decision_log SET score = ? WHERE id = ?').bind(0.5, 2),
        ]),
        (e: unknown) => e === batch502Err,
      )

      // 5. RestD1Database batch item returning { success: false, error: 'missing D1 batch result' } -> writes d1_commit_unknown
      nextBatchResultOverride = [{ success: false, error: 'missing D1 batch result' }]
      const batchRes = await db.batch([
        db.prepare('INSERT INTO strategy_spec_registry (id) VALUES (?)').bind(11),
      ])
      assert.equal(batchRes[0].success, false)

      // 6. Deterministic SQL errors & D1 capacity full MUST NOT write d1_commit_unknown
      const rowsBeforeDeterministic = ops.outboxRows.size
      const sqlConstraintErr = new Error('D1_ERROR: UNIQUE constraint failed: predictions.id: SQLITE_CONSTRAINT')
      nextError = sqlConstraintErr
      await assert.rejects(
        () => db.prepare('INSERT INTO predictions (id) VALUES (?)').bind(1).run(),
        (e: unknown) => e === sqlConstraintErr,
      )
      const diskFullErr = new Error('D1_ERROR: database or disk is full: SQLITE_FULL')
      nextError = diskFullErr
      await assert.rejects(
        () => db.prepare('INSERT INTO predictions (id) VALUES (?)').bind(1).run(),
        (e: unknown) => e === diskFullErr,
      )
      const storageLimitErr = new Error('D1_STORAGE_LIMIT: exceeded maximum DB size')
      nextError = storageLimitErr
      await assert.rejects(
        () => db.batch([db.prepare('INSERT INTO predictions (id) VALUES (?)').bind(1)]),
        (e: unknown) => e === storageLimitErr,
      )

      // 7. Read-only SELECT (single + batch) failing with timeout/5xx MUST NOT write d1_commit_unknown
      nextError = new Error('D1 REST HTTP 504: Gateway Timeout')
      await assert.rejects(
        () => db.prepare('SELECT * FROM predictions WHERE id = ?').bind(1).all(),
        /504/,
      )
      nextError = new TypeError('fetch failed')
      await assert.rejects(
        () => db.batch([db.prepare('SELECT 1 FROM predictions')]),
        /fetch failed/,
      )
      assert.equal(ops.outboxRows.size, rowsBeforeDeterministic, 'deterministic errors & reads must write 0 d1_commit_unknown rows')
    },
    {
      metrics,
      logger,
      fetchImpl: (async () => new Response(JSON.stringify({ status: 'applied' }), { status: 200 })) as typeof fetch,
    },
  )

  const unknownRows = [...ops.outboxRows.values()].filter((r) => r.error_class === 'd1_commit_unknown')
  assert.equal(unknownRows.length, 6)
  assert.equal(metrics.d1CommitUnknownCount, 6)
  for (const row of unknownRows) {
    assert.equal(row.kind, 'table_dirty')
    assert.equal(row.payload_parts, 0)
    assert.equal(row.payload_mac, null)
    assert.equal(row.source, 'worker')
  }
  assert.deepEqual(JSON.parse(unknownRows[0].tables_json), ['predictions'])
  assert.deepEqual(JSON.parse(unknownRows[1].tables_json), ['predictions'])
  assert.deepEqual(JSON.parse(unknownRows[2].tables_json), ['strategy_decision_log'])
  assert.deepEqual(JSON.parse(unknownRows[3].tables_json), ['persona_opinions'])
  assert.deepEqual(JSON.parse(unknownRows[4].tables_json), ['predictions', 'strategy_decision_log'])
  assert.deepEqual(JSON.parse(unknownRows[5].tables_json), ['strategy_spec_registry'])
  assert.ok(logLines.some((l) => l.includes('d1_commit_unknown')))
})

test('SPEC 12/23: dual-write OFF writes 0 markers on D1 timeout; marker write failure NEVER masks original error and NEVER leaks sentinels', async () => {
  const SENTINEL_ERR = '__SENTINEL_D1_ERR_SECRET_42__'
  const SENTINEL_PARAM = '__SENTINEL_D1_PARAM_SECRET_99__'

  const makeFailingDb = (errFactory: () => Error): D1Database => ({
    prepare() {
      const stmt: any = {
        bind() { return stmt },
        async run() { throw errFactory() },
        async all() { throw errFactory() },
        async first() { throw errFactory() },
        async raw() { throw errFactory() },
      }
      return stmt
    },
    async batch() { throw errFactory() },
  } as unknown as D1Database)

  // Case A: dual-write OFF (d1_only) -> 0 markers, exact error rethrown
  const offOps = createFakeOpsD1()
  const offKv = createFakeKv({
    [LEARNING_ROUTING_KV_KEY]: JSON.stringify({ mode: 'd1_only' }),
  })
  const offErr = new Error('D1 REST HTTP 503: Service Unavailable')
  await assert.rejects(
    () => withWorkerLearningMirror(
      {
        KV: offKv.kv,
        LEARNING_DB: makeFailingDb(() => offErr),
        OPS_DB: offOps.db,
        MULTI_D1_ACTIVE_DOMAINS: 'learning,ops',
        MULTI_D1_STRICT: 'true',
      },
      null,
      async (env) => {
        await env.LEARNING_DB!.prepare('INSERT INTO predictions (id) VALUES (?)').bind(1).run()
      },
    ),
    (e: unknown) => e === offErr,
  )
  assert.equal(offOps.outboxRows.size, 0)
  assert.equal([...offKv.store.keys()].filter((k) => k.startsWith(PG_MIRROR_LOST_KEY_PREFIX)).length, 0)

  // Case B: ops D1 AND KV BOTH fail while writing d1_commit_unknown -> original D1 error STILL rethrown, 0 sentinel leak
  const brokenOps = createFakeOpsD1({ failAll: true })
  const brokenKv = createFakeKv({
    [LEARNING_ROUTING_KV_KEY]: JSON.stringify({ mode: 'dual_write_read_d1' }),
  })
  brokenKv.setFailPut(true)
  const { logger, lines } = createCapturingLogger()
  const alerts: string[] = []
  const origErr = new Error(`D1 REST HTTP 504: timeout while inserting ${SENTINEL_ERR}`)

  await assert.rejects(
    () => withWorkerLearningMirror(
      {
        KV: brokenKv.kv,
        LEARNING_DB: makeFailingDb(() => origErr),
        OPS_DB: brokenOps.db,
        MULTI_D1_ACTIVE_DOMAINS: 'learning,ops',
        MULTI_D1_STRICT: 'true',
      },
      null,
      async (env) => {
        await env.LEARNING_DB!
          .prepare(`INSERT INTO predictions (note) VALUES (?) -- ${SENTINEL_ERR}`)
          .bind(SENTINEL_PARAM)
          .run()
      },
      {
        logger,
        onAlert: (_ev, summary) => { alerts.push(summary) },
      },
    ),
    (e: unknown) => e === origErr,
  )

  const combinedLogs = [...lines, ...alerts].join('\n')
  assert.ok(combinedLogs.includes('d1_commit_unknown'), 'must log ERROR for d1_commit_unknown')
  assert.equal(combinedLogs.includes(SENTINEL_ERR), false, 'raw D1 error text must NEVER leak into logs/alerts')
  assert.equal(combinedLogs.includes(SENTINEL_PARAM), false, 'SQL bind params must NEVER leak into logs/alerts')

  // Case C: ops D1 fails but KV succeeds -> KV pg_mirror:lost:* fallback is written AND original error rethrown
  const kvFallbackKv = createFakeKv({
    [LEARNING_ROUTING_KV_KEY]: JSON.stringify({ mode: 'dual_write_read_d1' }),
  })
  const origErr2 = new TypeError('fetch failed')
  await assert.rejects(
    () => withWorkerLearningMirror(
      {
        KV: kvFallbackKv.kv,
        LEARNING_DB: makeFailingDb(() => origErr2),
        OPS_DB: brokenOps.db,
        MULTI_D1_ACTIVE_DOMAINS: 'learning,ops',
        MULTI_D1_STRICT: 'true',
      },
      null,
      async (env) => {
        await env.LEARNING_DB!.prepare('UPDATE predictions SET score = ? WHERE id = ?').bind(0.5, 1).run()
      },
      { logger },
    ),
    (e: unknown) => e === origErr2,
  )
  const lostKeys = [...kvFallbackKv.store.entries()].filter(([k]) => k.startsWith(PG_MIRROR_LOST_KEY_PREFIX))
  assert.equal(lostKeys.length, 1)
  assert.deepEqual(parsePgMirrorLostValue(lostKeys[0][1].value), ['predictions'])

  // Case D: custom sink throwing inside onD1CommitUnknown STILL never masks original D1 error
  const throwingSinkErr = new Error('D1 REST HTTP 500: Internal error')
  const recorder = new LearningMirrorRecorder({
    source: 'worker',
    logger,
    sink: {
      async sendFlush() { return { ok: true, status: 'applied' } },
      async onD1CommitUnknown() { throw new Error('sink_exploded') },
    },
  })
  const proxiedDb = createLearningMirrorD1(makeFailingDb(() => throwingSinkErr), recorder)
  await assert.rejects(
    () => proxiedDb.prepare('INSERT INTO predictions (id) VALUES (?)').bind(1).run(),
    (e: unknown) => e === throwingSinkErr,
  )
})

test('SPEC 12/23: node-runner spool sink writes d1_commit_unknown on D1 timeout/5xx and skips on SQLITE_FULL', async () => {
  const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 's12-d1unknown-'))
  const spoolPath = path.join(tmpDir, 'events.jsonl')
  let nextErr: Error | null = null
  const learningDb = {
    prepare() {
      const stmt: any = {
        bind() { return stmt },
        async run() {
          if (nextErr) {
            const e = nextErr
            nextErr = null
            throw e
          }
          return { results: [], success: true, meta: { changes: 1, last_row_id: 1 } }
        },
      }
      return stmt
    },
  } as unknown as D1Database

  const ops = createFakeOpsD1()
  const kv = createFakeKv({
    [LEARNING_ROUTING_KV_KEY]: JSON.stringify({ mode: 'dual_write_read_d1' }),
  })
  const metrics = createEmptyLearningMirrorMetrics()
  const { logger } = createCapturingLogger()

  try {
    await withNodeSpoolLearningMirror(
      {
        KV: kv.kv,
        LEARNING_DB: learningDb,
        OPS_DB: ops.db,
        MULTI_D1_ACTIVE_DOMAINS: 'learning,ops',
        MULTI_D1_STRICT: 'true',
      },
      {
        source: 'node:screener',
        runId: 'd1-unknown-node-test',
        jobTables: NODE_SCREENER_LEARNING_WRITE_TABLES,
        spoolPath,
        outboxDb: ops.db,
        metrics,
        logger,
      },
      async (env) => {
        const timeoutErr = new Error('D1 REST HTTP 504: Gateway Timeout')
        nextErr = timeoutErr
        await assert.rejects(
          () => env.LEARNING_DB!.prepare('INSERT INTO strategy_decision_log (id) VALUES (?)').bind(1).run(),
          (e: unknown) => e === timeoutErr,
        )

        const fullErr = new Error('D1 REST HTTP 400: {"errors":[{"code":7500,"message":"SQLITE_FULL: database or disk is full"}]}')
        nextErr = fullErr
        await assert.rejects(
          () => env.LEARNING_DB!.prepare('INSERT INTO strategy_decision_log (id) VALUES (?)').bind(2).run(),
          (e: unknown) => e === fullErr,
        )
      },
    )

    const unknownRows = [...ops.outboxRows.values()].filter((r) => r.error_class === 'd1_commit_unknown')
    assert.equal(unknownRows.length, 1)
    assert.equal(unknownRows[0].source, 'node:screener')
    assert.equal(unknownRows[0].kind, 'table_dirty')
    assert.equal(unknownRows[0].payload_mac, null)
    assert.deepEqual(JSON.parse(unknownRows[0].tables_json), ['strategy_decision_log'])
    assert.equal(metrics.d1CommitUnknownCount, 1)
  } finally {
    fs.rmSync(tmpDir, { recursive: true, force: true })
  }
})

// ── 15. CR r4 F2 + F4 + S4: Shared JSON rules & 47-case cross-end parity ─────

test('CR r4 F2/F4/S4: Worker classifier matches scripts/cloudsql/d1_commit_outcome_rules.json 100% across all 47 cases', () => {
  const rulesPath = new URL('../../../scripts/cloudsql/d1_commit_outcome_rules.json', import.meta.url)
  const rawJson = JSON.parse(fs.readFileSync(rulesPath, 'utf8')) as {
    schema_version: number
    marker_policy: {
      max_attempts: number
      max_total_timeout_seconds: number
      error_class: string
      kind: string
    }
    unknown_substrings: string[]
    unknown_d1_error_codes: number[]
    capacity_substrings: string[]
    preflight_prefixes: string[]
    definite_http_statuses: number[]
    http_400_requires_concrete_sql_or_capacity: boolean
    unknown_http_statuses: number[]
    definite_sql_substrings: string[]
    forbidden_definite_substrings: string[]
    cases: Array<{
      id: string
      http_status: number | null
      message: string
      prior_attempt_unknown: boolean
      expected_outcome: 'unknown' | 'definite_no_commit'
    }>
  }

  // 1. Exact rule-table parity between TS export and shared JSON (which PR #853 asserts == Python hook.py)
  assert.equal(D1_COMMIT_OUTCOME_RULES.schema_version, rawJson.schema_version)
  assert.deepEqual(D1_COMMIT_OUTCOME_RULES.marker_policy, rawJson.marker_policy)
  assert.equal(D1_COMMIT_UNKNOWN_MARKER_TIMEOUT_MS, rawJson.marker_policy.max_total_timeout_seconds * 1000)
  assert.equal(D1_COMMIT_UNKNOWN_MARKER_TIMEOUT_MS, 15_000)
  assert.deepEqual(D1_COMMIT_OUTCOME_RULES.unknown_substrings, rawJson.unknown_substrings.map((s) => s.toLowerCase()))
  assert.deepEqual(D1_COMMIT_OUTCOME_RULES.unknown_d1_error_codes, rawJson.unknown_d1_error_codes)
  assert.deepEqual(D1_COMMIT_OUTCOME_RULES.capacity_substrings, rawJson.capacity_substrings.map((s) => s.toLowerCase()))
  assert.deepEqual(D1_COMMIT_OUTCOME_RULES.preflight_prefixes, rawJson.preflight_prefixes.map((s) => s.toLowerCase()))
  assert.deepEqual(D1_COMMIT_OUTCOME_RULES.definite_http_statuses, rawJson.definite_http_statuses)
  assert.equal(
    D1_COMMIT_OUTCOME_RULES.http_400_requires_concrete_sql_or_capacity,
    rawJson.http_400_requires_concrete_sql_or_capacity,
  )
  assert.deepEqual(D1_COMMIT_OUTCOME_RULES.unknown_http_statuses, rawJson.unknown_http_statuses)
  assert.deepEqual(
    D1_COMMIT_OUTCOME_RULES.definite_sql_substrings,
    rawJson.definite_sql_substrings.map((s) => s.toLowerCase()),
  )
  assert.deepEqual(
    D1_COMMIT_OUTCOME_RULES.forbidden_definite_substrings,
    rawJson.forbidden_definite_substrings.map((s) => s.toLowerCase()),
  )

  // 2. Forbidden definite tokens (bare sqlite_error, d1_column_notfound, 7500) must NEVER appear in definite list
  for (const forbidden of rawJson.forbidden_definite_substrings) {
    assert.equal(
      D1_COMMIT_OUTCOME_RULES.definite_sql_substrings.includes(forbidden.toLowerCase()),
      false,
      `Forbidden definite substring must not be in definite_sql_substrings: ${forbidden}`,
    )
  }

  // 3. All 47 shared cases must match BOTH classifyD1ErrorMessage AND classifyD1WriteErrorOutcome
  assert.ok(rawJson.cases.length >= 47, `Expected at least 47 shared cases, got ${rawJson.cases.length}`)
  for (const c of rawJson.cases) {
    const expected = c.expected_outcome === 'unknown' ? 'commit_unknown' : 'deterministic_rejected'
    const direct = classifyD1ErrorMessage({
      message: c.message,
      httpStatus: c.http_status,
      priorAttemptUnknown: c.prior_attempt_unknown,
    })
    assert.equal(direct, expected, `classifyD1ErrorMessage mismatch on case ${c.id}`)

    // Also test wrapped Error forms emitted by Worker D1 and RestD1Database
    let wrappedErr: Error
    if (c.http_status !== null && c.http_status !== 200) {
      wrappedErr = Object.assign(new Error(`D1 REST HTTP ${c.http_status}: ${c.message}`), {
        status: c.http_status,
        d1PriorAttemptUnknown: c.prior_attempt_unknown,
      })
    } else if (c.http_status === 200) {
      wrappedErr = Object.assign(new Error(`D1 REST unsuccessful: ${c.message}`), {
        status: 200,
        d1PriorAttemptUnknown: c.prior_attempt_unknown,
      })
    } else {
      wrappedErr = Object.assign(new Error(c.message), {
        d1PriorAttemptUnknown: c.prior_attempt_unknown,
      })
    }
    const viaError = classifyD1WriteErrorOutcome(wrappedErr)
    assert.equal(viaError, expected, `classifyD1WriteErrorOutcome mismatch on case ${c.id}`)
  }
})

// ── 16. CR r4 F1 + S2: Real RestD1Database + real 0036 SQLite ops outbox ─────

function createReal0036OpsD1(): { db: D1Database; sqlite: DatabaseSync; queryRows: () => OutboxRow[] } {
  const sqlite = new DatabaseSync(':memory:')
  const ddlPath = new URL('../../domain-migrations/ops/0036_pg_mirror_outbox.sql', import.meta.url)
  sqlite.exec(fs.readFileSync(ddlPath, 'utf8'))

  const makeStmt = (sql: string, params: unknown[] = []): D1PreparedStatement => ({
    bind(...values: unknown[]) {
      return makeStmt(sql, [...values])
    },
    async run() {
      const stmt = sqlite.prepare(sql)
      const info = stmt.run(...(params as any[]))
      return {
        results: [],
        success: true,
        meta: { changes: Number(info.changes), last_row_id: Number(info.lastInsertRowid) },
      } as unknown as D1Result<any>
    },
    async all() {
      const stmt = sqlite.prepare(sql)
      const rows = stmt.all(...(params as any[]))
      return { results: rows, success: true, meta: {} } as unknown as D1Result<any>
    },
    async first<T>() {
      const stmt = sqlite.prepare(sql)
      const row = stmt.get(...(params as any[]))
      return (row ?? null) as T | null
    },
    async raw() {
      return []
    },
  } as unknown as D1PreparedStatement)

  const db = {
    prepare(sql: string) {
      return makeStmt(sql, [])
    },
    async batch(stmts: D1PreparedStatement[]) {
      const out = []
      for (const s of stmts) out.push(await s.run())
      return out
    },
  } as unknown as D1Database

  const queryRows = () =>
    sqlite
      .prepare('SELECT * FROM pg_mirror_outbox_v1 ORDER BY created_at ASC, flush_id ASC')
      .all() as unknown as OutboxRow[]

  return { db, sqlite, queryRows }
}

test('CR r4 F1 & S2: real RestD1Database prior-attempt-unknown & chunked batch partial commit emit d1_commit_unknown on real 0036 schema', async () => {
  const origFetch = globalThis.fetch
  const origWarn = console.warn
  const origRandom = Math.random
  console.warn = () => undefined
  Math.random = () => 0

  const makeRestLearning = (opts: { maxRetries?: number; rateLimitPolicy?: any } = {}) =>
    new RestD1Database({
      accountId: 'acc-test',
      databaseId: 'learning-db-test',
      apiToken: 'tok-test',
      maxRetries: opts.maxRetries ?? 1,
      rateLimitPolicy: opts.rateLimitPolicy ?? {
        budgetMs: 1_000,
        maxDelayMs: 0,
        baseDelayMs: 0,
        jitterMs: 0,
        maxAttempts: 5,
      },
    })

  const runRestCase = async (
    label: string,
    handlers: Array<() => Promise<Response> | Response>,
    action: (db: D1Database) => Promise<void>,
    restOpts?: { maxRetries?: number; rateLimitPolicy?: any },
  ): Promise<OutboxRow[]> => {
    const ops0036 = createReal0036OpsD1()
    const kv = createFakeKv({ [LEARNING_ROUTING_KV_KEY]: JSON.stringify({ mode: 'dual_write_read_d1' }) })
    const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 's12-f1-'))
    const spoolPath = path.join(tmpDir, 'events.jsonl')
    let callIdx = 0
    globalThis.fetch = (async () => {
      const fn = handlers[Math.min(callIdx, handlers.length - 1)]
      callIdx += 1
      return await fn()
    }) as typeof fetch

    try {
      await withNodeSpoolLearningMirror(
        {
          KV: kv.kv,
          LEARNING_DB: makeRestLearning(restOpts),
          OPS_DB: ops0036.db,
          MULTI_D1_ACTIVE_DOMAINS: 'learning,ops',
          MULTI_D1_STRICT: 'true',
        },
        {
          source: 'node:screener',
          runId: `f1-${label}`,
          jobTables: NODE_SCREENER_LEARNING_WRITE_TABLES,
          spoolPath,
          outboxDb: ops0036.db,
          logger: createCapturingLogger().logger,
        },
        async (env) => {
          await action(env.LEARNING_DB!)
        },
      )
      return ops0036.queryRows().filter((r) => r.error_class === 'd1_commit_unknown')
    } finally {
      ops0036.sqlite.close()
      fs.rmSync(tmpDir, { recursive: true, force: true })
    }
  }

  try {
    const uniqueBody = JSON.stringify({
      success: false,
      errors: [{ code: 7500, message: 'UNIQUE constraint failed: strategy_decision_log.id' }],
    })

    // Cell 1: attempt 1 commits to real learning SQLite then disconnects -> attempt 2 HTTP 400 UNIQUE => 1 marker
    const learningSqlite = new DatabaseSync(':memory:')
    learningSqlite.exec('CREATE TABLE strategy_decision_log (id INTEGER PRIMARY KEY)')
    const cell1 = await runRestCase(
      'cell1-disconnect-400',
      [
        () => {
          learningSqlite.prepare('INSERT INTO strategy_decision_log (id) VALUES (1)').run()
          throw new TypeError('fetch failed')
        },
        () => new Response(uniqueBody, { status: 400 }),
      ],
      async (db) => {
        await assert.rejects(
          () => db.prepare('INSERT INTO strategy_decision_log (id) VALUES (?)').bind(1).run(),
          /D1 REST HTTP 400/,
        )
      },
    )
    assert.equal((learningSqlite.prepare('SELECT COUNT(*) AS c FROM strategy_decision_log').get() as { c: number }).c, 1)
    learningSqlite.close()
    assert.equal(cell1.length, 1, 'Cell 1 (disconnect -> HTTP 400 UNIQUE) MUST write 1 d1_commit_unknown marker')
    assert.deepEqual(JSON.parse(cell1[0].tables_json), ['strategy_decision_log'])

    // Cell 2a: attempt 1 HTTP 503 -> attempt 2 HTTP 200 { success: false, errors: UNIQUE } => 1 marker
    const cell2a = await runRestCase(
      'cell2a-503-200-envelope-false',
      [
        () => new Response('Service Unavailable', { status: 503 }),
        () => new Response(uniqueBody, { status: 200 }),
      ],
      async (db) => {
        await assert.rejects(
          () => db.prepare('INSERT INTO strategy_decision_log (id) VALUES (?)').bind(2).run(),
          /D1 REST unsuccessful/,
        )
      },
    )
    assert.equal(cell2a.length, 1, 'Cell 2a (503 -> HTTP 200 success:false UNIQUE) MUST write 1 marker')

    // Cell 2b: attempt 1 HTTP 503 -> attempt 2 HTTP 200 { success: true, result: [{ success: false, error: UNIQUE }] } => 1 marker
    const cell2b = await runRestCase(
      'cell2b-503-200-item-false',
      [
        () => new Response('Service Unavailable', { status: 503 }),
        () => new Response(JSON.stringify({
          success: true,
          result: [{ success: false, error: 'UNIQUE constraint failed: strategy_decision_log.id' }],
        }), { status: 200 }),
      ],
      async (db) => {
        const res = await db.prepare('INSERT INTO strategy_decision_log (id) VALUES (?)').bind(3).run()
        assert.equal(res.success, false)
      },
    )
    assert.equal(cell2b.length, 1, 'Cell 2b (503 -> HTTP 200 item.success:false UNIQUE) MUST write 1 marker')

    // Cell 3: attempt 1 HTTP 503 -> attempt 2 HTTP 403 Forbidden => 1 marker
    const cell3 = await runRestCase(
      'cell3-503-403',
      [
        () => new Response('Service Unavailable', { status: 503 }),
        () => new Response('Forbidden', { status: 403 }),
      ],
      async (db) => {
        await assert.rejects(
          () => db.prepare('INSERT INTO strategy_decision_log (id) VALUES (?)').bind(4).run(),
          /D1 REST HTTP 403/,
        )
      },
    )
    assert.equal(cell3.length, 1, 'Cell 3 (503 -> HTTP 403) MUST write 1 marker')

    // Cell 4: attempt 1 HTTP 503 -> attempt 2 HTTP 500 Exceeded maximum DB size => 1 marker (prior unknown overrides capacity!)
    const cell4 = await runRestCase(
      'cell4-503-500',
      [
        () => new Response('Service Unavailable', { status: 503 }),
        () => new Response('D1_ERROR: Exceeded maximum DB size (code: 7500)', { status: 500 }),
      ],
      async (db) => {
        await assert.rejects(
          () => db.prepare('INSERT INTO strategy_decision_log (id) VALUES (?)').bind(5).run(),
          /D1 REST HTTP 500/,
        )
      },
    )
    assert.equal(cell4.length, 1, 'Cell 4 (503 -> HTTP 500) MUST write 1 marker')

    // Control A: single-shot HTTP 400 UNIQUE -> 0 markers
    const ctrlSingle = await runRestCase(
      'ctrl-single-unique',
      [() => new Response(uniqueBody, { status: 400 })],
      async (db) => {
        await assert.rejects(
          () => db.prepare('INSERT INTO strategy_decision_log (id) VALUES (?)').bind(6).run(),
          /D1 REST HTTP 400/,
        )
      },
    )
    assert.equal(ctrlSingle.length, 0, 'Control A (single-shot UNIQUE) must write 0 markers')

    // Control B: attempt 1 HTTP 429 (SQL never ran!) -> attempt 2 HTTP 400 UNIQUE -> 0 markers
    const ctrl429 = await runRestCase(
      'ctrl-429-then-unique',
      [
        () => new Response('rate limited', { status: 429, headers: { 'Retry-After': '0' } }),
        () => new Response(uniqueBody, { status: 400 }),
      ],
      async (db) => {
        await assert.rejects(
          () => db.prepare('INSERT INTO strategy_decision_log (id) VALUES (?)').bind(7).run(),
          /D1 REST HTTP 400/,
        )
      },
    )
    assert.equal(ctrl429.length, 0, 'Control B (429 then UNIQUE) must write 0 markers because 429 rejects before SQL runs')

    // S2: 300-statement chunked batch (chunk 1 = 250 ok -> chunk 2 = 50 HTTP 400 UNIQUE) => 1 marker!
    const chunk1Ok = JSON.stringify({
      success: true,
      result: Array.from({ length: 250 }, () => ({ success: true, results: [], meta: { changes: 1 } })),
    })
    const s2Chunked = await runRestCase(
      's2-chunked-batch-300',
      [
        () => new Response(chunk1Ok, { status: 200 }),
        () => new Response(uniqueBody, { status: 400 }),
      ],
      async (db) => {
        const stmts = Array.from({ length: 300 }, (_, i) =>
          db.prepare('INSERT INTO strategy_decision_log (id) VALUES (?)').bind(i + 1),
        )
        await assert.rejects(() => db.batch(stmts), /D1 REST HTTP 400/)
      },
      { maxRetries: 0 },
    )
    assert.equal(s2Chunked.length, 1, 'S2 (300-stmt chunked batch: chunk1 ok + chunk2 UNIQUE) MUST write 1 marker')
    assert.deepEqual(JSON.parse(s2Chunked[0].tables_json), ['strategy_decision_log'])
  } finally {
    globalThis.fetch = origFetch
    console.warn = origWarn
    Math.random = origRandom
  }
})

// ── 17. CR r4 F3: 15s single total cap + dedicated maxRetries:0 / no-429 client ─

test('CR r4 F3: Worker & node-runner enforce single total marker deadline across ops + KV and zero 429 retries (ops hang, ops 429, KV hang)', async () => {
  const origFetch = globalThis.fetch
  const origWarn = console.warn
  console.warn = () => undefined

  try {
    // 1. Worker: ops D1 hangs forever -> rethrows original error within single deadline (no second KV wait)
    const workerHangOps = {
      prepare() {
        const stmt: any = {
          bind() { return stmt },
          run() { return new Promise(() => undefined) },
        }
        return stmt
      },
    } as unknown as D1Database
    const workerKv = createFakeKv({ [LEARNING_ROUTING_KV_KEY]: JSON.stringify({ mode: 'dual_write_read_d1' }) })
    const workerLogs = createCapturingLogger()
    const origErr1 = new Error('D1_ERROR: Network connection lost.')
    const t0 = Date.now()
    await assert.rejects(
      () => withWorkerLearningMirror(
        {
          KV: workerKv.kv,
          LEARNING_DB: {
            prepare() {
              const s: any = { bind() { return s }, async run() { throw origErr1 } }
              return s
            },
          } as unknown as D1Database,
          OPS_DB: workerHangOps,
          MULTI_D1_ACTIVE_DOMAINS: 'learning,ops',
          MULTI_D1_STRICT: 'true',
        },
        null,
        async (env) => {
          await env.LEARNING_DB!.prepare('INSERT INTO predictions (id) VALUES (?)').bind(1).run()
        },
        { markerTimeoutMs: 120, logger: workerLogs.logger },
      ),
      (e: unknown) => e === origErr1,
    )
    const elapsed1 = Date.now() - t0
    assert.ok(elapsed1 < 800, `Worker ops hang must abort near ops cap (80ms / 120ms), took ${elapsed1}ms`)
    assert.equal(workerKv.getCounts().putCalls, 1, 'SPEC 12/23 補三 #5 (S1): ops D1 capped at 10s/15s MUST leave 5s/15s for KV fallback')
    const lostAfterOpsHang = [...workerKv.store.entries()].filter(([k]) => k.startsWith(PG_MIRROR_LOST_KEY_PREFIX))
    assert.equal(lostAfterOpsHang.length, 1)
    assert.deepEqual(parsePgMirrorLostValue(lostAfterOpsHang[0][1].value), ['predictions'])
    assert.ok(workerLogs.lines.some((l) => l.includes('marker_timeout')))

    // 2. Worker: ops fails fast -> KV hangs forever -> rethrows original error within SAME total deadline
    const fastFailOps = createFakeOpsD1({ failAll: true })
    const hangKv = {
      async get(key: string) {
        return key === LEARNING_ROUTING_KV_KEY ? JSON.stringify({ mode: 'dual_write_read_d1' }) : null
      },
      put() {
        return new Promise<void>(() => undefined)
      },
    } as unknown as KVNamespace
    const origErr2 = new Error('D1 REST HTTP 503: Service Unavailable')
    const t1 = Date.now()
    await assert.rejects(
      () => withWorkerLearningMirror(
        {
          KV: hangKv,
          LEARNING_DB: {
            prepare() {
              const s: any = { bind() { return s }, async run() { throw origErr2 } }
              return s
            },
          } as unknown as D1Database,
          OPS_DB: fastFailOps.db,
          MULTI_D1_ACTIVE_DOMAINS: 'learning,ops',
          MULTI_D1_STRICT: 'true',
        },
        null,
        async (env) => {
          await env.LEARNING_DB!.prepare('INSERT INTO predictions (id) VALUES (?)').bind(2).run()
        },
        { markerTimeoutMs: 120, logger: createCapturingLogger().logger },
      ),
      (e: unknown) => e === origErr2,
    )
    const elapsed2 = Date.now() - t1
    assert.ok(elapsed2 < 800, `Worker KV hang must abort near markerTimeoutMs (120ms), took ${elapsed2}ms`)

    // 3. Node-runner with REAL RestD1Database + RestKVNamespace (default 330s 429 policy + maxRetries: 3):
    //    Case 3a: ops & KV return HTTP 429 Retry-After:120 -> withMarkerBudget disables 429 wait & retries (strictly 1 attempt each, < 500ms!)
    const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 's12-f3-'))
    try {
      const makeDefaultRestOps = () =>
        new RestD1Database({
          accountId: 'acc-f3',
          databaseId: 'ops-db-f3',
          apiToken: 'tok-f3',
          maxRetries: 3,
          rateLimitPolicy: CLOUDFLARE_API_RATE_LIMIT_POLICY,
        })
      const makeDefaultRestKv = () =>
        new RestKVNamespace({
          accountId: 'acc-f3',
          namespaceId: 'kv-f3',
          apiToken: 'tok-f3',
          maxRetries: 3,
          rateLimitPolicy: CLOUDFLARE_API_RATE_LIMIT_POLICY,
        })

      const opsCalls429: string[] = []
      const kvCalls429: string[] = []
      globalThis.fetch = (async (url: string | URL | Request, init?: RequestInit) => {
        const u = String(url)
        if (u.includes('/kv/namespaces/kv-f3/values/') && (!init?.method || init.method === 'GET')) {
          return new Response(JSON.stringify({ mode: 'dual_write_read_d1' }), { status: 200 })
        }
        if (u.includes('/d1/database/ops-db-f3/')) {
          opsCalls429.push(u)
          return new Response('rate limited', { status: 429, headers: { 'Retry-After': '120' } })
        }
        if (u.includes('/kv/namespaces/kv-f3/values/') && init?.method === 'PUT') {
          kvCalls429.push(u)
          return new Response('rate limited', { status: 429, headers: { 'Retry-After': '120' } })
        }
        throw new Error(`Unexpected URL in F3 429 test: ${u}`)
      }) as typeof fetch

      const origErr3 = new Error('D1 REST HTTP 503: Service Unavailable')
      const t2 = Date.now()
      await assert.rejects(
        () => withNodeSpoolLearningMirror(
          {
            KV: makeDefaultRestKv(),
            LEARNING_DB: {
              prepare() {
                const s: any = { bind() { return s }, async run() { throw origErr3 } }
                return s
              },
            } as unknown as D1Database,
            OPS_DB: makeDefaultRestOps(),
            MULTI_D1_ACTIVE_DOMAINS: 'learning,ops',
            MULTI_D1_STRICT: 'true',
          },
          {
            source: 'node:screener',
            runId: 'f3-429',
            outboxDb: makeDefaultRestOps(),
            jobTables: ['strategy_decision_log'],
            spoolPath: path.join(tmpDir, 'f3-429.jsonl'),
            markerTimeoutMs: 150,
            logger: createCapturingLogger().logger,
          },
          async (env) => {
            await env.LEARNING_DB!.prepare('INSERT INTO strategy_decision_log (id) VALUES (?)').bind(1).run()
          },
        ),
        (e: unknown) => e === origErr3,
      )
      const elapsed3 = Date.now() - t2
      assert.ok(elapsed3 < 800, `Node ops+KV 429 must NOT sleep 330s; took ${elapsed3}ms`)
      // 1 attempt for inflight + 1 attempt for d1_commit_unknown = strictly 2 ops calls & 2 KV fallback calls (0 retries!)
      assert.equal(opsCalls429.length, 2, `Expected strictly 1 attempt per marker (inflight + d1_commit_unknown), got ${opsCalls429.length}`)
      assert.equal(kvCalls429.length, 2, `Expected strictly 1 KV fallback attempt per marker, got ${kvCalls429.length}`)

      // Case 3b: Node ops hangs forever (aborted via AbortSignal / deadline) -> rethrows original error within deadline
      let opsAborted = false
      globalThis.fetch = (async (url: string | URL | Request, init?: RequestInit) => {
        const u = String(url)
        if (u.includes('/kv/namespaces/kv-f3/values/') && (!init?.method || init.method === 'GET')) {
          return new Response(JSON.stringify({ mode: 'dual_write_read_d1' }), { status: 200 })
        }
        if (u.includes('/d1/database/ops-db-f3/')) {
          return await new Promise<Response>((_resolve, reject) => {
            init?.signal?.addEventListener('abort', () => {
              opsAborted = true
              reject(Object.assign(new Error('Aborted'), { name: 'AbortError' }))
            })
          })
        }
        return new Response('ok', { status: 200 })
      }) as typeof fetch

      const origErr4 = new Error('D1_ERROR: Network connection lost.')
      const t3 = Date.now()
      await assert.rejects(
        () => withNodeSpoolLearningMirror(
          {
            KV: makeDefaultRestKv(),
            LEARNING_DB: {
              prepare() {
                const s: any = { bind() { return s }, async run() { throw origErr4 } }
                return s
              },
            } as unknown as D1Database,
            OPS_DB: makeDefaultRestOps(),
            MULTI_D1_ACTIVE_DOMAINS: 'learning,ops',
            MULTI_D1_STRICT: 'true',
          },
          {
            source: 'node:screener',
            runId: 'f3-ops-hang',
            outboxDb: makeDefaultRestOps(),
            jobTables: ['strategy_decision_log'],
            spoolPath: path.join(tmpDir, 'f3-ops-hang.jsonl'),
            markerTimeoutMs: 120,
            logger: createCapturingLogger().logger,
          },
          async (env) => {
            await env.LEARNING_DB!.prepare('INSERT INTO strategy_decision_log (id) VALUES (?)').bind(1).run()
          },
        ),
        (e: unknown) => e === origErr4,
      )
      const elapsed4 = Date.now() - t3
      assert.equal(opsAborted, true, 'RestD1Database.withMarkerBudget must abort hanging fetch via AbortSignal')
      assert.ok(elapsed4 < 900, `Node ops hang (inflight + d1_commit_unknown) must finish within budget, took ${elapsed4}ms`)

      // Case 3c: Node ops fails fast (503), KV hangs forever -> aborted within SAME total deadline!
      let kvAborted = false
      globalThis.fetch = (async (url: string | URL | Request, init?: RequestInit) => {
        const u = String(url)
        if (u.includes('/kv/namespaces/kv-f3/values/') && (!init?.method || init.method === 'GET')) {
          return new Response(JSON.stringify({ mode: 'dual_write_read_d1' }), { status: 200 })
        }
        if (u.includes('/d1/database/ops-db-f3/')) {
          return new Response('Service Unavailable', { status: 503 })
        }
        if (u.includes('/kv/namespaces/kv-f3/values/') && init?.method === 'PUT') {
          return await new Promise<Response>((_resolve, reject) => {
            init?.signal?.addEventListener('abort', () => {
              kvAborted = true
              reject(Object.assign(new Error('Aborted'), { name: 'AbortError' }))
            })
          })
        }
        throw new Error(`Unexpected URL in F3 KV hang test: ${u}`)
      }) as typeof fetch

      const origErr5 = new Error('D1 REST HTTP 504: Gateway Timeout')
      const t4 = Date.now()
      await assert.rejects(
        () => withNodeSpoolLearningMirror(
          {
            KV: makeDefaultRestKv(),
            LEARNING_DB: {
              prepare() {
                const s: any = { bind() { return s }, async run() { throw origErr5 } }
                return s
              },
            } as unknown as D1Database,
            OPS_DB: makeDefaultRestOps(),
            MULTI_D1_ACTIVE_DOMAINS: 'learning,ops',
            MULTI_D1_STRICT: 'true',
          },
          {
            source: 'node:screener',
            runId: 'f3-kv-hang',
            outboxDb: makeDefaultRestOps(),
            jobTables: ['strategy_decision_log'],
            spoolPath: path.join(tmpDir, 'f3-kv-hang.jsonl'),
            markerTimeoutMs: 120,
            logger: createCapturingLogger().logger,
          },
          async (env) => {
            await env.LEARNING_DB!.prepare('INSERT INTO strategy_decision_log (id) VALUES (?)').bind(1).run()
          },
        ),
        (e: unknown) => e === origErr5,
      )
      const elapsed5 = Date.now() - t4
      assert.equal(kvAborted, true, 'RestKVNamespace.withMarkerBudget must abort hanging KV PUT via AbortSignal')
      assert.ok(elapsed5 < 900, `Node KV hang must finish within budget, took ${elapsed5}ms`)
    } finally {
      fs.rmSync(tmpDir, { recursive: true, force: true })
    }
  } finally {
    globalThis.fetch = origFetch
    console.warn = origWarn
  }
})

// ── 18. CR r4 S3: .run()/.all() success:false & batch unwrapped statement ────

test('CR r4 S3: .run()/.all() receiving success:false handle unknown vs definite outcomes, and batch with unwrapped statement marks full context tables', async () => {
  const ops = createFakeOpsD1()
  const kv = createFakeKv()
  const flushed: LearningMirrorFlushPayload[] = []

  let nextRunResult: D1Result<any> = { results: [], success: true, meta: {} }
  let nextAllResult: D1Result<any> = { results: [], success: true, meta: {} }
  let batchShouldThrow: Error | null = null

  const rawLearningDb = {
    prepare(sql: string) {
      const s: any = {
        __rawSql: sql,
        bind() { return s },
        async run() { return nextRunResult },
        async all() { return nextAllResult },
      }
      return s
    },
    async batch() {
      if (batchShouldThrow) {
        const err = batchShouldThrow
        batchShouldThrow = null
        throw err
      }
      return []
    },
  } as unknown as D1Database

  const sink = createWorkerHttpMirrorSink({
    env: { KV: kv.kv, OPS_DB: ops.db },
    opsDb: ops.db,
    contextTables: WORKER_LEARNING_WRITE_TABLES,
    logger: createCapturingLogger().logger,
  })
  const recorder = new LearningMirrorRecorder({
    source: 'worker',
    sink: {
      async sendFlush(payload) {
        flushed.push(payload)
        return { ok: true, status: 'applied' }
      },
      onD1CommitUnknown: sink.onD1CommitUnknown,
      onUnmirroredContext: sink.onUnmirroredContext,
    },
    contextTables: WORKER_LEARNING_WRITE_TABLES,
  })
  const proxied = createLearningMirrorD1(rawLearningDb, recorder)

  // 1. .run() returning { success: false, error: 'mystery failure' } -> 1 d1_commit_unknown marker, 0 flushed writes
  nextRunResult = { results: [], success: false, meta: {}, error: 'mystery runtime failure' }
  const r1 = await proxied.prepare('INSERT INTO predictions (id) VALUES (?)').bind(1).run()
  assert.equal(r1.success, false)

  // 2. .all() returning { success: false, error: 'connection lost' } -> 1 d1_commit_unknown marker, 0 flushed writes
  nextAllResult = { results: [], success: false, meta: {}, error: 'Network connection lost.' }
  const r2 = await proxied.prepare('UPDATE strategy_decision_log SET score = ? WHERE id = ?').bind(1, 1).all()
  assert.equal(r2.success, false)

  // 3. .run() and .all() returning { success: false, error: 'UNIQUE constraint failed' } -> 0 additional markers, 0 flushed writes
  nextRunResult = { results: [], success: false, meta: {}, error: 'UNIQUE constraint failed: predictions.id' }
  await proxied.prepare('INSERT INTO predictions (id) VALUES (?)').bind(2).run()
  nextAllResult = { results: [], success: false, meta: {}, error: 'NOT NULL constraint failed: predictions.symbol' }
  await proxied.prepare('INSERT INTO predictions (id) VALUES (?)').bind(3).all()

  // 4. batch() with an UNWRAPPED raw statement failing with 503 -> marks FULL contextTables (80 tables!)
  const unwrappedRawStmt = rawLearningDb.prepare('INSERT INTO predictions (id) VALUES (99)')
  const err503 = new Error('D1 REST HTTP 503: Service Unavailable')
  batchShouldThrow = err503
  await assert.rejects(
    () => proxied.batch([unwrappedRawStmt]),
    (e: unknown) => e === err503,
  )

  await recorder.finishInvocation()
  assert.equal(flushed.length, 0, 'Failed { success: false } writes must NOT be flushed as applied entries')

  const unknownRows = [...ops.outboxRows.values()].filter((r) => r.error_class === 'd1_commit_unknown')
  assert.equal(unknownRows.length, 3)
  assert.deepEqual(JSON.parse(unknownRows[0].tables_json), ['predictions'])
  assert.deepEqual(JSON.parse(unknownRows[1].tables_json), ['strategy_decision_log'])
  assert.equal(
    (JSON.parse(unknownRows[2].tables_json) as string[]).length,
    WORKER_LEARNING_WRITE_TABLES.length,
    'Unwrapped statement in failing batch must mark FULL context table list (80 tables)',
  )
})

// ── 19. CR r5 F1: SPEC 12/23 supplement 3 shared retry sequences ─────────────

test('SPEC 12/23 supplement 3: shared retry sequences run through the real RestD1Database', async () => {
  const rules = JSON.parse(
    fs.readFileSync(new URL('../../../scripts/cloudsql/d1_commit_outcome_rules.json', import.meta.url), 'utf8'),
  ) as {
    cases: Array<{
      id: string
      message: string
      expected_outcome: string
      attempts?: Array<number | 'timeout' | 'disconnect'>
    }>
  }
  assert.ok(rules.cases.length >= 61, `Expected >= 61 shared cases (47 + 14 supplement 3), got ${rules.cases.length}`)
  const sequences = rules.cases.filter((c) => c.attempts)
  assert.ok(sequences.length >= 4)
  const origFetch = globalThis.fetch
  const origWarn = console.warn
  const origRandom = Math.random
  console.warn = () => undefined
  Math.random = () => 0
  try {
    for (const c of sequences) {
      let i = 0
      globalThis.fetch = (async () => {
        const step = c.attempts![i++]
        if (step === 'disconnect') throw new TypeError('fetch failed')
        if (step === 'timeout') {
          throw Object.assign(new Error('The operation was aborted due to timeout'), { name: 'TimeoutError' })
        }
        return new Response(i === c.attempts!.length ? c.message : 'x', { status: step as number })
      }) as typeof fetch
      const db = new RestD1Database({
        accountId: 'a',
        databaseId: 'd',
        apiToken: 't',
        maxRetries: 1,
        rateLimitPolicy: { budgetMs: 1_000, maxDelayMs: 0, baseDelayMs: 0, jitterMs: 0, maxAttempts: 5 },
      })
      const err = await db.prepare('INSERT INTO predictions (id) VALUES (1)').run().then(() => null, (e) => e)
      assert.equal(i, c.attempts!.length, c.id)
      assert.equal(
        classifyD1WriteErrorOutcome(err),
        c.expected_outcome === 'unknown' ? 'commit_unknown' : 'deterministic_rejected',
        c.id,
      )
    }
  } finally {
    globalThis.fetch = origFetch
    console.warn = origWarn
    Math.random = origRandom
  }
})

// ── 20. CR r5 F2 (SPEC 12/23 補三 #5–#7): S1 10s/5s split, S2 invocation cap, S3 controller outbox cap, S4 ─

test('CR r5 F2 (S1 & S2): 10s ops / 5s KV split + per-invocation timeout coalescing caps 5 consecutive failures to 1x budget', async () => {
  // S1 exact split constant: 15,000ms -> 10,000ms ops D1 + 5,000ms KV reserve
  assert.equal(D1_COMMIT_UNKNOWN_MARKER_TIMEOUT_MS, 15_000)
  assert.equal(computeMarkerOpsTimeoutMs(15_000), 10_000)
  assert.equal(15_000 - computeMarkerOpsTimeoutMs(15_000), 5_000)

  // S2 Subcase A: ops D1 hangs AND KV hangs -> 5 consecutive learning D1 failures share ONE budget (~150ms, NOT 5x = 750ms!)
  let opsAttemptsA = 0
  let kvPutAttemptsA = 0
  const hangOpsA = {
    prepare() {
      const s: any = {
        bind() { return s },
        run() {
          opsAttemptsA += 1
          return new Promise(() => undefined)
        },
      }
      return s
    },
  } as unknown as D1Database
  const hangKvA = {
    async get(key: string) {
      return key === LEARNING_ROUTING_KV_KEY ? JSON.stringify({ mode: 'dual_write_read_d1' }) : null
    },
    put() {
      kvPutAttemptsA += 1
      return new Promise<void>(() => undefined)
    },
  } as unknown as KVNamespace
  const logsA = createCapturingLogger()

  const tA = Date.now()
  await withWorkerLearningMirror(
    {
      KV: hangKvA,
      LEARNING_DB: {
        prepare() {
          const s: any = {
            bind() { return s },
            async run() { throw new Error('D1_ERROR: Network connection lost.') },
          }
          return s
        },
      } as unknown as D1Database,
      OPS_DB: hangOpsA,
      MULTI_D1_ACTIVE_DOMAINS: 'learning,ops',
      MULTI_D1_STRICT: 'true',
    },
    null,
    async (env) => {
      for (let i = 0; i < 5; i += 1) {
        const tbl = i % 2 === 0 ? 'predictions' : 'strategy_decision_log'
        await assert.rejects(
          () => env.LEARNING_DB!.prepare(`INSERT INTO ${tbl} (id) VALUES (?)`).bind(i).run(),
          /Network connection lost/,
        )
      }
    },
    { markerTimeoutMs: 150, logger: logsA.logger },
  )
  const elapsedA = Date.now() - tA
  assert.equal(opsAttemptsA, 1, 'S2: after first ops timeout, failures #2..#5 must NOT retry hanging ops D1')
  assert.equal(kvPutAttemptsA, 1, 'S1+S2: KV fallback MUST be attempted once after ops 10s/15s cap, then never repeated')
  assert.ok(elapsedA < 450, `S2: 5 consecutive failures must stay near 1x budget (150ms), NOT 5x (750ms); took ${elapsedA}ms`)
  assert.ok(
    logsA.lines.some((l) => l.includes('coalesced_marker_after_timeout') && l.includes('coalesced_writes=4') && l.includes('table_count=2')),
    `Expected coalesced summary log with coalesced_writes=4 and table_count=2; logs=${logsA.lines.join(' | ')}`,
  )

  // S2 Subcase B: ops D1 hangs, KV is healthy -> failure #1 times out ops (100ms) & persists KV; failures #2..#5 coalesce (0ms) and finally writes ONE coalesced KV marker
  let opsAttemptsB = 0
  const hangOpsB = {
    prepare() {
      const s: any = {
        bind() { return s },
        run() {
          opsAttemptsB += 1
          return new Promise(() => undefined)
        },
      }
      return s
    },
  } as unknown as D1Database
  const healthyKvB = createFakeKv({ [LEARNING_ROUTING_KV_KEY]: JSON.stringify({ mode: 'dual_write_read_d1' }) })
  const logsB = createCapturingLogger()

  const tB = Date.now()
  await withWorkerLearningMirror(
    {
      KV: healthyKvB.kv,
      LEARNING_DB: {
        prepare() {
          const s: any = {
            bind() { return s },
            async run() { throw new Error('D1 REST HTTP 503: Service Unavailable') },
          }
          return s
        },
      } as unknown as D1Database,
      OPS_DB: hangOpsB,
      MULTI_D1_ACTIVE_DOMAINS: 'learning,ops',
      MULTI_D1_STRICT: 'true',
    },
    null,
    async (env) => {
      await assert.rejects(() => env.LEARNING_DB!.prepare('INSERT INTO predictions (id) VALUES (1)').run(), /503/)
      await assert.rejects(() => env.LEARNING_DB!.prepare('INSERT INTO strategy_decision_log (id) VALUES (2)').run(), /503/)
      await assert.rejects(() => env.LEARNING_DB!.prepare('INSERT INTO persona_opinions (id) VALUES (3)').run(), /503/)
      await assert.rejects(() => env.LEARNING_DB!.prepare('INSERT INTO predictions (id) VALUES (4)').run(), /503/)
      await assert.rejects(() => env.LEARNING_DB!.prepare('INSERT INTO strategy_decision_log (id) VALUES (5)').run(), /503/)
    },
    { markerTimeoutMs: 150, logger: logsB.logger },
  )
  const elapsedB = Date.now() - tB
  assert.equal(opsAttemptsB, 1, 'S2: ops D1 must be attempted strictly once in the invocation')
  assert.ok(elapsedB < 400, `S2 healthy-KV path must stay near 1x ops cap (100ms); took ${elapsedB}ms`)
  const lostB = [...healthyKvB.store.entries()]
    .filter(([k]) => k.startsWith(PG_MIRROR_LOST_KEY_PREFIX))
    .map(([, v]) => parsePgMirrorLostValue(v.value))
  assert.equal(lostB.length, 2, 'Expected 1 KV marker from failure #1 + 1 coalesced KV marker at finishInvocation')
  assert.deepEqual(lostB[0], ['predictions'])
  assert.deepEqual(lostB[1], ['persona_opinions', 'predictions', 'strategy_decision_log'])
})

test('CR r5 F2 (S3): controller 503 outbox fallback shares 15s budget (ops hanging on estimate or insert falls back to KV without stalling)', async () => {
  // Learning D1 SUCCEEDS, controller returns 503, ops D1 hangs forever on BOTH pending-bytes .first() AND .run()
  const learning = createFakeLearningD1()
  let opsEstimateCalls = 0
  const hangOps = {
    prepare() {
      const s: any = {
        bind() { return s },
        first() {
          opsEstimateCalls += 1
          return new Promise(() => undefined)
        },
        run() { return new Promise(() => undefined) },
      }
      return s
    },
    batch() { return new Promise(() => undefined) },
  } as unknown as D1Database
  const kv = createFakeKv({ [LEARNING_ROUTING_KV_KEY]: JSON.stringify({ mode: 'dual_write_read_d1' }) })
  const logs = createCapturingLogger()

  const t0 = Date.now()
  await withWorkerLearningMirror(
    {
      KV: kv.kv,
      LEARNING_DB: learning.db,
      OPS_DB: hangOps,
      MULTI_D1_ACTIVE_DOMAINS: 'learning,ops',
      MULTI_D1_STRICT: 'true',
      ML_CONTROLLER_URL: 'https://controller.internal',
      PG_MIRROR_HMAC_KEY: 'unit-test-hmac-key-s3-controller-outbox-cap-32b',
    },
    null,
    async (env) => {
      await env.LEARNING_DB!.prepare('INSERT INTO predictions (id) VALUES (?)').bind(42).run()
    },
    {
      markerTimeoutMs: 150,
      retryDelayMs: 1,
      sleep: async () => undefined,
      logger: logs.logger,
      fetchImpl: (async () => new Response('Service Unavailable', { status: 503 })) as typeof fetch,
    },
  )
  const elapsed = Date.now() - t0
  assert.equal(opsEstimateCalls, 1)
  assert.ok(elapsed < 500, `S3: controller 503 + hanging ops D1 must finish within 1x budget (150ms), took ${elapsed}ms`)
  const lostKeys = [...kv.store.entries()].filter(([k]) => k.startsWith(PG_MIRROR_LOST_KEY_PREFIX))
  assert.equal(lostKeys.length, 1, 'S3: hanging ops D1 during controller fallback must fall back to KV within remaining reserve')
  assert.deepEqual(parsePgMirrorLostValue(lostKeys[0][1].value), ['predictions'])
  assert.ok(logs.lines.some((l) => l.includes('reason=marker_timeout')))
})

test('CR r5 F2 (S4): node-runner inflight outboxOpts.totalTimeoutMs & RestD1Database.executeRaw priorAttemptUnknown flag', async () => {
  // S4a: raw hanging opsDb WITHOUT .withMarkerBudget -> ONLY outboxOpts.totalTimeoutMs bounds writeInflightMarker!
  const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 's12-s4-'))
  try {
    const rawHangOps = {
      prepare() {
        const s: any = {
          bind() { return s },
          run() { return new Promise(() => undefined) },
        }
        return s
      },
    } as unknown as D1Database
    const kv = createFakeKv({ [LEARNING_ROUTING_KV_KEY]: JSON.stringify({ mode: 'dual_write_read_d1' }) })
    const learning = createFakeLearningD1()
    const logs = createCapturingLogger()

    const t0 = Date.now()
    let ranBody = false
    await withNodeSpoolLearningMirror(
      {
        KV: kv.kv,
        LEARNING_DB: learning.db,
        OPS_DB: rawHangOps,
        MULTI_D1_ACTIVE_DOMAINS: 'learning,ops',
        MULTI_D1_STRICT: 'true',
      },
      {
        source: 'node:screener',
        runId: 's4-inflight-timeout',
        jobTables: ['strategy_decision_log'],
        spoolPath: path.join(tmpDir, 's4-inflight.jsonl'),
        outboxDb: rawHangOps,
        markerTimeoutMs: 120,
        logger: logs.logger,
      },
      async (env) => {
        ranBody = true
        await env.LEARNING_DB!.prepare('INSERT INTO strategy_decision_log (id) VALUES (1)').run()
      },
    )
    const elapsed = Date.now() - t0
    assert.equal(ranBody, true, 'Job must proceed after inflight marker ops timeout')
    assert.ok(elapsed < 500, `S4a: inflight marker on raw hanging opsDb must abort within markerTimeoutMs (120ms), took ${elapsed}ms`)
    const lostInflight = [...kv.store.entries()].filter(([k]) => k.startsWith(PG_MIRROR_LOST_KEY_PREFIX))
    assert.equal(lostInflight.length, 1, 'S4a: inflight marker ops timeout must fall back to KV')
    assert.deepEqual(parsePgMirrorLostValue(lostInflight[0][1].value), ['strategy_decision_log'])
  } finally {
    fs.rmSync(tmpDir, { recursive: true, force: true })
  }

  // S4b: RestD1Database.executeRaw (.raw()) after prior 503 returning { success: true, result: [{ success: false, error: UNIQUE }] }
  // MUST attach d1PriorAttemptUnknown=true and emit 1 d1_commit_unknown marker; single-shot .raw() UNIQUE emits 0!
  const origFetch = globalThis.fetch
  const origWarn = console.warn
  const origRandom = Math.random
  console.warn = () => undefined
  Math.random = () => 0
  try {
    const runRawCase = async (responses: Array<() => Response>): Promise<OutboxRow[]> => {
      const ops0036 = createReal0036OpsD1()
      const kv = createFakeKv({ [LEARNING_ROUTING_KV_KEY]: JSON.stringify({ mode: 'dual_write_read_d1' }) })
      const dir = fs.mkdtempSync(path.join(os.tmpdir(), 's12-s4b-'))
      let idx = 0
      globalThis.fetch = (async () => responses[Math.min(idx++, responses.length - 1)]()) as typeof fetch
      try {
        const restLearning = new RestD1Database({
          accountId: 'acc-s4b',
          databaseId: 'learn-s4b',
          apiToken: 'tok-s4b',
          maxRetries: 1,
          rateLimitPolicy: { budgetMs: 1_000, maxDelayMs: 0, baseDelayMs: 0, jitterMs: 0, maxAttempts: 5 },
        })
        await withNodeSpoolLearningMirror(
          {
            KV: kv.kv,
            LEARNING_DB: restLearning,
            OPS_DB: ops0036.db,
            MULTI_D1_ACTIVE_DOMAINS: 'learning,ops',
            MULTI_D1_STRICT: 'true',
          },
          {
            source: 'node:screener',
            runId: 's4b-raw',
            jobTables: ['strategy_decision_log'],
            spoolPath: path.join(dir, 's4b.jsonl'),
            outboxDb: ops0036.db,
            logger: createCapturingLogger().logger,
          },
          async (env) => {
            await assert.rejects(
              () => env.LEARNING_DB!.prepare('INSERT INTO strategy_decision_log (id) VALUES (?)').bind(1).raw(),
              /D1 raw query unsuccessful/,
            )
          },
        )
        return ops0036.queryRows().filter((r) => r.error_class === 'd1_commit_unknown')
      } finally {
        ops0036.sqlite.close()
        fs.rmSync(dir, { recursive: true, force: true })
      }
    }

    const rawUniqueResp = () =>
      new Response(
        JSON.stringify({
          success: true,
          result: [{ success: false, error: 'UNIQUE constraint failed: strategy_decision_log.id' }],
        }),
        { status: 200 },
      )

    const after503 = await runRawCase([
      () => new Response('Service Unavailable', { status: 503 }),
      rawUniqueResp,
    ])
    assert.equal(after503.length, 1, 'S4b: executeRaw 503 -> item.success:false UNIQUE MUST write 1 d1_commit_unknown marker')

    const singleShot = await runRawCase([rawUniqueResp])
    assert.equal(singleShot.length, 0, 'S4b control: single-shot executeRaw item.success:false UNIQUE must write 0 markers')
  } finally {
    globalThis.fetch = origFetch
    console.warn = origWarn
    Math.random = origRandom
  }
})

// ── 21. CR r6 F1/F2/F3: per-invocation budget must never drop a table while KV is healthy ─

function r6Harness(options: { failLearning?: boolean; ops: (call: number, sql: string) => Promise<unknown> | unknown }) {
  const kv = createFakeKv({ [LEARNING_ROUTING_KV_KEY]: JSON.stringify({ mode: 'dual_write_read_d1' }) })
  const outboxTables = new Set<string>()
  let calls = 0
  const mk = (sql: string, params: unknown[] = []): any => ({
    sql,
    params,
    bind: (...next: unknown[]) => mk(sql, next),
    async first() { await options.ops(++calls, sql); return { total_bytes: 0 } },
    async run() { await options.ops(++calls, sql); note(params); return { success: true, meta: { changes: 1 } } },
  })
  const note = (params: unknown[]) => {
    for (const p of params) if (typeof p === 'string' && p.startsWith('["')) for (const t of JSON.parse(p)) outboxTables.add(t)
  }
  const ops = {
    prepare: (sql: string) => mk(sql),
    async batch(stmts: any[]) { await options.ops(++calls, 'batch'); for (const s of stmts) note(s.params); return [] },
  } as unknown as D1Database
  const learningStmt: any = {
    bind: () => learningStmt,
    async run() {
      if (options.failLearning) throw new Error('D1_ERROR: Network connection lost.')
      return { success: true, meta: { changes: 1, last_row_id: 1 } }
    },
  }
  const background: Promise<unknown>[] = []
  return {
    ctx: { waitUntil: (p: Promise<unknown>) => { background.push(p) } },
    env: {
      KV: kv.kv,
      LEARNING_DB: { prepare: () => learningStmt } as unknown as D1Database,
      OPS_DB: ops,
      MULTI_D1_ACTIVE_DOMAINS: 'learning,ops',
      MULTI_D1_STRICT: 'true',
      ML_CONTROLLER_URL: 'https://controller.internal',
      PG_MIRROR_HMAC_KEY: 'unit-test-hmac-key-r6-invocation-budget-32b',
    },
    async drain() { for (let i = 0; i < background.length; i += 1) await background[i] },
    outboxTables,
    kvTables: () => new Set([...kv.store.entries()]
      .filter(([k]) => k.startsWith(PG_MIRROR_LOST_KEY_PREFIX))
      .flatMap(([, v]) => parsePgMirrorLostValue(v.value) ?? [])),
  }
}
const R6_TABLES = ['predictions', 'strategy_decision_log', 'persona_opinions', 'strategy_reward_ledger']
/** Marker timers are unref'd, so a fully hanging fake needs something else to keep the loop alive. */
const r6Test = (name: string, fn: () => Promise<void>) => test(name, async () => {
  const keepAlive = setInterval(() => undefined, 50)
  try { await fn() } finally { clearInterval(keepAlive) }
})
const r6Sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms))
const r6Http = (status: number) => ({
  retryDelayMs: 1,
  sleep: async () => undefined,
  fetchImpl: (async () => new Response('{}', { status })) as typeof fetch,
  breaker: new MirrorCircuitBreaker(),
  logger: createCapturingLogger().logger,
})

for (const failLearning of [true, false]) {
  r6Test(`CR r6 F1: waitUntil writes after an ops timeout still leave a KV marker for every table (learning ${failLearning ? 'unknown' : 'ok + controller 503'})`, async () => {
    const h = r6Harness({ failLearning, ops: () => new Promise(() => undefined) })
    await withWorkerLearningMirror(h.env, h.ctx, async (env) => {
      h.ctx.waitUntil((async () => {
        await r6Sleep(10)
        for (const t of R6_TABLES) {
          await env.LEARNING_DB!.prepare(`INSERT INTO ${t} (id) VALUES (1)`).run().catch(() => undefined)
          await r6Sleep(5)
        }
      })())
    }, { markerTimeoutMs: 150, ...r6Http(503) })
    await h.drain()
    assert.deepEqual([...h.kvTables()].sort(), [...R6_TABLES].sort())
  })
}

r6Test('CR r6 F2: slow-but-healthy ops D1 cannot use up the KV reserve (estimate then hanging insert)', async () => {
  const h = r6Harness({ ops: (call) => (call === 1 ? r6Sleep(180) : new Promise(() => undefined)) })
  const t0 = Date.now()
  await withWorkerLearningMirror(h.env, h.ctx, async (env) => {
    await env.LEARNING_DB!.prepare('INSERT INTO predictions (id) VALUES (1)').run()
  }, { markerTimeoutMs: 300, ...r6Http(503) })
  assert.ok(Date.now() - t0 < 600)
  assert.deepEqual([...h.kvTables()], ['predictions'])
})

r6Test('CR r6 F2: many healthy outbox writes past the budget still end in one KV marker, never only a log', async () => {
  const h = r6Harness({ ops: () => r6Sleep(40) })
  await withWorkerLearningMirror(h.env, h.ctx, async (env) => {
    for (let i = 0; i < 16; i += 1) {
      const t = R6_TABLES[Math.floor(i / 4)]
      for (let j = 0; j < 200; j += 1) await env.LEARNING_DB!.prepare(`INSERT INTO ${t} (id) VALUES (1)`).run()
      await r6Sleep(140)
    }
  }, { markerTimeoutMs: 450, ...r6Http(503) })
  assert.ok(!h.outboxTables.has('strategy_reward_ledger'), 'precondition: budget ran out before the last table')
  assert.ok(h.kvTables().has('strategy_reward_ledger'))
})

r6Test('CR r6 F3: a hanging budget-marker UPDATE does not block later flushes', async () => {
  const h = r6Harness({ ops: (_call, sql) => (/^\s*UPDATE/.test(sql) ? new Promise(() => undefined) : undefined) })
  let posts = 0
  await withWorkerLearningMirror(h.env, h.ctx, async (env) => {
    h.ctx.waitUntil((async () => {
      await r6Sleep(10)
      for (const t of R6_TABLES) {
        await env.LEARNING_DB!.prepare(`INSERT INTO ${t} (id) VALUES (1)`).run()
        await r6Sleep(20)
      }
    })())
  }, { markerTimeoutMs: 150, ...r6Http(200), fetchImpl: (async () => { posts += 1; return new Response('{}') }) as typeof fetch })
  await Promise.race([h.drain(), r6Sleep(1_500)])
  assert.ok(posts >= 2, `later flushes must still be sent, got ${posts}`)
})

// ── 22. Card #935 (SPEC 12/24 補六): backup budgets count failures/timeouts only ─

function createCard935FakeClockHarness(options: {
  controllerStatus: number
  opsMode: 'ok' | 'error_0ms' | 'error_50ms'
  kvMode?: 'ok' | 'error_100ms'
  opsLatencyMs?: number
  kvLatencyMs?: number
  controllerLatencyMs?: number
}) {
  let nowMs = 1_767_200_000_000
  const opsMs = options.opsLatencyMs ?? 50
  const kvMs = options.kvLatencyMs ?? 100
  const ctrlMs = options.controllerLatencyMs ?? 150
  const kvMode = options.kvMode ?? 'ok'

  const kvStore = new Map<string, string>([
    [LEARNING_ROUTING_KV_KEY, JSON.stringify({ mode: 'dual_write_read_d1' })],
  ])
  let kvPutCalls = 0
  let kvPutSuccesses = 0
  let kvPutFailures = 0
  const kv = {
    async get(key: string) {
      return kvStore.get(key) ?? null
    },
    async put(key: string, value: string) {
      kvPutCalls += 1
      nowMs += kvMs
      if (kvMode === 'error_100ms') {
        kvPutFailures += 1
        throw new Error('kv_simulated_error')
      }
      kvPutSuccesses += 1
      kvStore.set(key, value)
    },
    async delete(key: string) {
      kvStore.delete(key)
    },
  } as unknown as KVNamespace

  const outboxRows = new Map<string, { flush_id: string; kind: string; error_class: string; state: string; tables: string[] }>()
  let opsAttempts = 0
  const execOps = (sql: string, params: unknown[]) => {
    opsAttempts += 1
    if (options.opsMode === 'error_0ms') {
      throw new Error('ops_d1_immediate_error')
    }
    nowMs += opsMs
    if (options.opsMode === 'error_50ms') {
      throw new Error('ops_d1_50ms_error')
    }
    const norm = sql.replace(/\s+/g, ' ').trim()
    if (norm.startsWith('SELECT COALESCE(SUM(LENGTH(')) {
      return { results: [{ total_bytes: 0 }], success: true, meta: {} }
    }
    if (norm.startsWith('INSERT OR IGNORE INTO pg_mirror_outbox_v1')) {
      const [flush_id, , kind, tables_json, , , , , error_class] = params as [
        string, string, string, string, unknown, number, number, unknown, string,
      ]
      if (!outboxRows.has(flush_id)) {
        outboxRows.set(flush_id, {
          flush_id,
          kind,
          error_class,
          state: 'pending',
          tables: JSON.parse(tables_json) as string[],
        })
      }
      return { results: [], success: true, meta: { changes: 1 } }
    }
    if (norm.startsWith('INSERT OR IGNORE INTO pg_mirror_outbox_parts_v1')) {
      return { results: [], success: true, meta: { changes: 1 } }
    }
    if (norm.startsWith('UPDATE pg_mirror_outbox_v1 SET state = ?')) {
      const [state, , flush_id] = params as [string, string, string]
      const row = outboxRows.get(flush_id)
      if (row && row.state === 'pending') row.state = state
      return { results: [], success: true, meta: { changes: row ? 1 : 0 } }
    }
    return { results: [], success: true, meta: {} }
  }
  const mkOpsStmt = (sql: string, params: unknown[] = []): any => ({
    bind: (...v: unknown[]) => mkOpsStmt(sql, [...v]),
    async run() { return execOps(sql, params) },
    async all() { return execOps(sql, params) },
    async first() { return execOps(sql, params).results[0] ?? null },
  })
  const opsDb = {
    prepare: (sql: string) => mkOpsStmt(sql, []),
    async batch(stmts: any[]) {
      const out = []
      for (const s of stmts) out.push(await s.run())
      return out
    },
  } as unknown as D1Database

  const learningDb = {
    prepare(_sql: string) {
      const s: any = {
        bind: () => s,
        async run() { return { results: [], success: true, meta: { changes: 1, last_row_id: 1 } } },
      }
      return s
    },
  } as unknown as D1Database

  let controllerCalls = 0
  let controllerApplied = 0
  const fetchImpl = (async () => {
    controllerCalls += 1
    nowMs += ctrlMs
    if (options.controllerStatus >= 200 && options.controllerStatus < 300) {
      controllerApplied += 1
      return new Response(JSON.stringify({ status: 'applied' }), { status: options.controllerStatus })
    }
    return new Response('{}', { status: options.controllerStatus })
  }) as typeof fetch

  const logs = createCapturingLogger()
  const alerts: Array<{ event: string; summary: string }> = []
  const metrics = createEmptyLearningMirrorMetrics()
  const background: Promise<unknown>[] = []
  const ctx = { waitUntil: (p: Promise<unknown>) => { background.push(p) } }

  const env = {
    KV: kv,
    LEARNING_DB: learningDb,
    OPS_DB: opsDb,
    MULTI_D1_ACTIVE_DOMAINS: 'learning,ops',
    MULTI_D1_STRICT: 'true',
    ML_CONTROLLER_URL: 'https://controller.internal',
    PG_MIRROR_HMAC_KEY: 'unit-test-hmac-key-card935-fake-clock-32bytes',
  }

  return {
    env,
    ctx,
    metrics,
    logs,
    alerts,
    outboxRows,
    kvStore,
    now: () => nowMs,
    sleep: async (ms: number) => { nowMs += ms },
    fetchImpl,
    getCounts: () => ({
      nowMs,
      opsAttempts,
      controllerCalls,
      controllerApplied,
      kvPutCalls,
      kvPutSuccesses,
      kvPutFailures,
      kvLostKeys: [...kvStore.keys()].filter((k) => k.startsWith(PG_MIRROR_LOST_KEY_PREFIX)),
      pendingNonBudgetOutbox: [...outboxRows.values()].filter((r) => r.state === 'pending' && r.error_class !== 'budget'),
      pendingBudgetOutbox: [...outboxRows.values()].filter((r) => r.state === 'pending' && r.error_class === 'budget'),
      logOnlyDrops: logs.lines.filter(
        (l) =>
          (l.includes('flush_fallback_outbox') && l.includes('persisted=false')) ||
          (l.includes('coalesced_marker_after_timeout') && l.includes('persisted=false')),
      ),
    }),
    async drain() {
      for (let i = 0; i < background.length; i += 1) await background[i]
    },
  }
}

test('Card #935 (SPEC 12/24 補六): 400 healthy background flushes (ops 50ms, KV 100ms, ctrl 150ms) all reach PG with 0 outbox, 0 KV markers, 0 log-only', async () => {
  const h = createCard935FakeClockHarness({ controllerStatus: 200, opsMode: 'ok' })
  let bgDb: D1Database | null = null
  await withWorkerLearningMirror(
    h.env,
    h.ctx,
    async (env) => { bgDb = env.LEARNING_DB! },
    {
      now: h.now,
      sleep: h.sleep,
      fetchImpl: h.fetchImpl,
      breaker: new MirrorCircuitBreaker(3, 300_000, h.now),
      logger: h.logs.logger,
      metrics: h.metrics,
      onAlert: (event, summary) => { h.alerts.push({ event, summary }) },
    },
  )

  for (let i = 0; i < 400; i += 1) {
    await bgDb!.prepare('INSERT INTO predictions (id) VALUES (?)').bind(i).run()
    await h.drain()
  }

  const c = h.getCounts()
  assert.equal(h.metrics.appliedFlushes, 400, 'All 400 healthy background flushes must reach PG')
  assert.equal(c.controllerApplied, 400)
  assert.equal(c.pendingNonBudgetOutbox.length, 0, 'Must write 0 fallback outbox rows when healthy')
  assert.equal(c.pendingBudgetOutbox.length, 0, 'Every write-ahead budget marker must resolve to applied')
  assert.equal(h.metrics.budgetMarkersWritten, 400)
  assert.equal(h.metrics.budgetMarkersResolved, 400)
  assert.equal(c.kvLostKeys.length, 0, 'Stage 1 exit invariant: 0 pg_mirror:lost:* markers when healthy')
  assert.equal(c.logOnlyDrops.length, 0, '0 log-only drops')
})

test('Card #935 (SPEC 12/24 補六): background 400 flushes with controller 503 + healthy ops D1 persist all 400 to outbox with 0 KV markers and 0 log-only', async () => {
  const h = createCard935FakeClockHarness({ controllerStatus: 503, opsMode: 'ok' })
  let bgDb: D1Database | null = null
  await withWorkerLearningMirror(
    h.env,
    h.ctx,
    async (env) => { bgDb = env.LEARNING_DB! },
    {
      now: h.now,
      sleep: h.sleep,
      fetchImpl: h.fetchImpl,
      breaker: new MirrorCircuitBreaker(3, 300_000, h.now),
      logger: h.logs.logger,
      metrics: h.metrics,
    },
  )

  for (let i = 0; i < 400; i += 1) {
    await bgDb!.prepare('INSERT INTO predictions (id) VALUES (?)').bind(i).run()
    await h.drain()
  }

  const c = h.getCounts()
  assert.equal(c.pendingNonBudgetOutbox.length, 400, 'Every one of 400 flushes must land in ops outbox')
  assert.equal(c.pendingBudgetOutbox.length, 0, 'Budget markers must resolve after outbox persistence')
  assert.equal(c.kvLostKeys.length, 0, 'Healthy ops D1 must not spill to KV lost markers')
  assert.equal(c.logOnlyDrops.length, 0, '0 log-only drops')
})

test('Card #935 (SPEC 12/24 補六): controller 503 + ops D1 errors persist KV markers for all 400 background & 60 foreground flushes; failing KV still caps at 5s', async () => {
  // Case A: Background 400 flushes, controller 503 + ops D1 throws immediately (0ms) -> 400+ KV markers, 0 log-only
  const h0 = createCard935FakeClockHarness({ controllerStatus: 503, opsMode: 'error_0ms' })
  let bgDb0: D1Database | null = null
  await withWorkerLearningMirror(
    h0.env,
    h0.ctx,
    async (env) => { bgDb0 = env.LEARNING_DB! },
    {
      now: h0.now,
      sleep: h0.sleep,
      fetchImpl: h0.fetchImpl,
      breaker: new MirrorCircuitBreaker(3, 300_000, h0.now),
      logger: h0.logs.logger,
      metrics: h0.metrics,
    },
  )
  for (let i = 0; i < 400; i += 1) {
    await bgDb0!.prepare('INSERT INTO predictions (id) VALUES (?)').bind(i).run()
    await h0.drain()
  }
  const c0 = h0.getCounts()
  assert.ok(c0.kvPutSuccesses >= 400, `Expected >= 400 healthy KV markers (40s fake clock > 5s), got ${c0.kvPutSuccesses}`)
  assert.equal(c0.logOnlyDrops.length, 0, '0 log-only drops when KV is healthy')

  // Case B: Background 400 flushes, controller 503 + ops D1 throws after 50ms -> hits 10s ops failure cap then coalesces to healthy KV for every flush
  const h50 = createCard935FakeClockHarness({ controllerStatus: 503, opsMode: 'error_50ms' })
  let bgDb50: D1Database | null = null
  await withWorkerLearningMirror(
    h50.env,
    h50.ctx,
    async (env) => { bgDb50 = env.LEARNING_DB! },
    {
      now: h50.now,
      sleep: h50.sleep,
      fetchImpl: h50.fetchImpl,
      breaker: new MirrorCircuitBreaker(3, 300_000, h50.now),
      logger: h50.logs.logger,
      metrics: h50.metrics,
    },
  )
  for (let i = 0; i < 400; i += 1) {
    const tbl = R6_TABLES[i % R6_TABLES.length]
    await bgDb50!.prepare(`INSERT INTO ${tbl} (id) VALUES (?)`).bind(i).run()
    await h50.drain()
  }
  const c50 = h50.getCounts()
  // Ops failure budget (10,000ms / 50ms = 200 failed ops attempts) stops hammering broken ops D1
  assert.ok(c50.opsAttempts <= 205, `Failed ops attempts must be bounded by 10s ops cap, got ${c50.opsAttempts}`)
  // Every flush (including flushes #101..#400 via coalesced KV marker) leaves a durable KV marker
  assert.ok(c50.kvPutSuccesses >= 400, `Expected KV marker for every flush across 400 flushes, got ${c50.kvPutSuccesses}`)
  const lostTables50 = new Set(
    c50.kvLostKeys.flatMap((k) => parsePgMirrorLostValue(h50.kvStore.get(k) ?? '') ?? []),
  )
  assert.deepEqual([...lostTables50].sort(), [...R6_TABLES].sort())
  assert.equal(
    h50.logs.lines.filter((l) => l.includes('coalesced_marker_after_timeout') && l.includes('persisted=false')).length,
    0,
    'Every coalesced marker must persist to healthy KV (0 log-only)',
  )

  // Case C: Foreground 60 flushes (past 5s KV time: 60 * 100ms = 6s), controller 503 + ops D1 immediate error -> healthy KV still writes all 60!
  const hFg = createCard935FakeClockHarness({ controllerStatus: 503, opsMode: 'error_0ms' })
  await withWorkerLearningMirror(
    hFg.env,
    hFg.ctx,
    async (env) => {
      for (let i = 0; i < 60; i += 1) {
        const tbl = R6_TABLES[i % R6_TABLES.length]
        for (let j = 0; j < 200; j += 1) {
          await env.LEARNING_DB!.prepare(`INSERT INTO ${tbl} (id) VALUES (?)`).bind(j).run()
        }
        await hFg.drain()
      }
    },
    {
      now: hFg.now,
      sleep: hFg.sleep,
      fetchImpl: hFg.fetchImpl,
      breaker: new MirrorCircuitBreaker(3, 300_000, hFg.now),
      logger: hFg.logs.logger,
      metrics: hFg.metrics,
    },
  )
  const cFg = hFg.getCounts()
  assert.ok(cFg.kvPutSuccesses >= 60, `Foreground healthy KV must never degrade at 5s; got ${cFg.kvPutSuccesses}`)
  assert.equal(cFg.logOnlyDrops.length, 0)

  // Case D: Failing KV (throws after 100ms) DOES deduct from 5s reserve and caps at 50 failed attempts (5,000ms)
  const hKvFail = createCard935FakeClockHarness({ controllerStatus: 503, opsMode: 'error_50ms', kvMode: 'error_100ms' })
  let bgDbFail: D1Database | null = null
  await withWorkerLearningMirror(
    hKvFail.env,
    hKvFail.ctx,
    async (env) => { bgDbFail = env.LEARNING_DB! },
    {
      now: hKvFail.now,
      sleep: hKvFail.sleep,
      fetchImpl: hKvFail.fetchImpl,
      breaker: new MirrorCircuitBreaker(3, 300_000, hKvFail.now),
      logger: hKvFail.logs.logger,
      metrics: hKvFail.metrics,
    },
  )
  for (let i = 0; i < 120; i += 1) {
    await bgDbFail!.prepare('INSERT INTO predictions (id) VALUES (?)').bind(i).run()
    await hKvFail.drain()
  }
  const cKvFail = hKvFail.getCounts()
  assert.equal(cKvFail.kvPutFailures, 50, `Failing KV (100ms each) must cap at 5s = 50 attempts, got ${cKvFail.kvPutFailures}`)

  // Case E: opsDb missing (!opsDb branch) across 60 flushes (6s healthy KV > 5s) -> all 60 persist to KV, 0 log-only
  const hNoOps = createCard935FakeClockHarness({ controllerStatus: 503, opsMode: 'ok' })
  let bgNoOps: D1Database | null = null
  await withWorkerLearningMirror(
    { ...hNoOps.env, OPS_DB: undefined as any },
    hNoOps.ctx,
    async (env) => { bgNoOps = env.LEARNING_DB! },
    {
      now: hNoOps.now,
      sleep: hNoOps.sleep,
      fetchImpl: hNoOps.fetchImpl,
      breaker: new MirrorCircuitBreaker(3, 300_000, hNoOps.now),
      logger: hNoOps.logs.logger,
      metrics: hNoOps.metrics,
    },
  )
  for (let i = 0; i < 60; i += 1) {
    await bgNoOps!.prepare('INSERT INTO predictions (id) VALUES (?)').bind(i).run()
    await hNoOps.drain()
  }
  const cNoOps = hNoOps.getCounts()
  assert.ok(cNoOps.kvPutSuccesses >= 60, `Missing opsDb healthy KV must persist all 60 flushes (>5s), got ${cNoOps.kvPutSuccesses}`)
  assert.equal(cNoOps.logOnlyDrops.length, 0)
})

r6Test('Card #935 (SPEC 12/24 補六): all three unresponsive (controller + ops D1 + KV) stays <= 30s total, business unaffected, alerts emitted', async () => {
  // Verify exact default budget sum: HTTP 15s + ops 10s + KV 5s = 30s
  assert.equal(15_000 + D1_COMMIT_UNKNOWN_MARKER_TIMEOUT_MS, 30_000)

  // Proportional 1/50th scale (HTTP 300ms [100ms + 40ms + 100ms = 240ms] + marker 300ms [200ms ops + 100ms KV] = 540ms <= 600ms)
  const hangOps = {
    prepare() {
      const s: any = {
        bind: () => s,
        first: () => new Promise(() => undefined),
        run: () => new Promise(() => undefined),
      }
      return s
    },
    batch: () => new Promise(() => undefined),
  } as unknown as D1Database
  const hangKv = {
    async get(key: string) {
      return key === LEARNING_ROUTING_KV_KEY ? JSON.stringify({ mode: 'dual_write_read_d1' }) : null
    },
    put: () => new Promise<void>(() => undefined),
  } as unknown as KVNamespace
  const learning = createFakeLearningD1()
  const alerts: Array<{ event: string; summary: string }> = []
  const logs = createCapturingLogger()
  const background: Promise<unknown>[] = []
  const ctx = { waitUntil: (p: Promise<unknown>) => { background.push(p) } }

  let bgDb: D1Database | null = null
  const businessReturn = await withWorkerLearningMirror(
    {
      KV: hangKv,
      LEARNING_DB: learning.db,
      OPS_DB: hangOps,
      MULTI_D1_ACTIVE_DOMAINS: 'learning,ops',
      MULTI_D1_STRICT: 'true',
      ML_CONTROLLER_URL: 'https://controller.internal',
      PG_MIRROR_HMAC_KEY: 'unit-test-hmac-key-card935-all-three-hang-32b',
    },
    ctx,
    async (env) => {
      bgDb = env.LEARNING_DB!
      return 'business_ok'
    },
    {
      httpTimeoutMs: 100,
      retryDelayMs: 40,
      invocationBudgetMs: 300,
      markerTimeoutMs: 300,
      breaker: new MirrorCircuitBreaker(),
      logger: logs.logger,
      onAlert: (event, summary) => { alerts.push({ event, summary }) },
      fetchImpl: ((_url: any, init?: RequestInit) =>
        new Promise<Response>((_resolve, reject) => {
          init?.signal?.addEventListener('abort', () => reject(Object.assign(new Error('Aborted'), { name: 'AbortError' })))
        })) as typeof fetch,
    },
  )
  assert.equal(businessReturn, 'business_ok', 'Business result must be unaffected')

  const t0 = Date.now()
  for (let i = 0; i < 5; i += 1) {
    const res = await bgDb!.prepare('INSERT INTO predictions (id) VALUES (?)').bind(i).run()
    assert.equal(res.success, true, 'D1 business write must succeed while all 3 mirror targets hang')
    for (let j = 0; j < background.length; j += 1) await background[j]
  }
  const elapsed = Date.now() - t0
  // Scaled 30s budget = 600ms (with small event-loop slack < 1000ms; 5x unguarded would be ~2700ms+)
  assert.ok(elapsed < 1_000, `All 3 unresponsive across 5 flushes must stay <= 1x scaled 30s budget (600ms), took ${elapsed}ms`)
  assert.ok(alerts.some((a) => a.event === 'outbox_fallback'), 'Must emit outbox_fallback alert')
  assert.ok(logs.lines.some((l) => l.includes('marker_timeout')), 'Must emit ERROR log on timeout')
})

test('Card #935 (SPEC 12/24 補六): foreground keeps r7 budget accounting; d1_only unchanged; node-runner healthy ops never exhaust 10s ops cap', async () => {
  // 1. Foreground healthy HTTP still caps at 15s (identical to r7!)
  const hFgHttp = createCard935FakeClockHarness({ controllerStatus: 200, opsMode: 'ok', controllerLatencyMs: 150 })
  await withWorkerLearningMirror(
    hFgHttp.env,
    hFgHttp.ctx,
    async (env) => {
      for (let i = 0; i < 105; i += 1) {
        for (let j = 0; j < 200; j += 1) {
          await env.LEARNING_DB!.prepare('INSERT INTO predictions (id) VALUES (?)').bind(j).run()
        }
        await hFgHttp.drain()
      }
    },
    {
      now: hFgHttp.now,
      sleep: hFgHttp.sleep,
      fetchImpl: hFgHttp.fetchImpl,
      breaker: new MirrorCircuitBreaker(3, 300_000, hFgHttp.now),
      logger: hFgHttp.logs.logger,
      metrics: hFgHttp.metrics,
    },
  )
  assert.ok(
    hFgHttp.metrics.budgetExceededFlushes >= 1,
    'Foreground healthy HTTP must still honor r7 15s invocation budget cap',
  )

  // 2. d1_only: identical to main (0 proxy, 0 ops/KV/controller calls)
  const offKv = createFakeKv({ [LEARNING_ROUTING_KV_KEY]: JSON.stringify({ mode: 'd1_only' }) })
  const offLearning = createFakeLearningD1()
  const offOps = createFakeOpsD1()
  let offSameEnv = false
  const offEnv = {
    KV: offKv.kv,
    LEARNING_DB: offLearning.db,
    OPS_DB: offOps.db,
    MULTI_D1_ACTIVE_DOMAINS: 'learning,ops',
    MULTI_D1_STRICT: 'true',
  }
  await withWorkerLearningMirror(offEnv, null, async (env) => {
    offSameEnv = env === offEnv && env.LEARNING_DB === offLearning.db
    await env.LEARNING_DB!.prepare('INSERT INTO predictions (id) VALUES (1)').run()
  })
  assert.equal(offSameEnv, true)
  assert.equal(offOps.outboxRows.size, 0)

  // 3. Node-runner long-running job (ops 50ms per marker): 250 healthy ops markers (= 12.5s > 10s)
  //    MUST ALL persist to ops D1 (0 KV lost markers!); failing ops markers still cap at 10s (200 attempts)
  const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 's12-card935-node-'))
  try {
    let nodeNowMs = 1_767_200_000_000
    const nodeOps = createFakeOpsD1()
    const timedOpsDb = {
      prepare(sql: string) {
        const inner = nodeOps.db.prepare(sql)
        const wrap = (stmt: D1PreparedStatement): any => ({
          bind: (...v: unknown[]) => wrap(stmt.bind(...v)),
          async run() { nodeNowMs += 50; return stmt.run() },
          async all() { nodeNowMs += 50; return stmt.all() },
          async first() { nodeNowMs += 50; return stmt.first() },
        })
        return wrap(inner)
      },
    } as unknown as D1Database
    const nodeKv = createFakeKv({ [LEARNING_ROUTING_KV_KEY]: JSON.stringify({ mode: 'dual_write_read_d1' }) })
    const nodeMetrics = createEmptyLearningMirrorMetrics()
    const failingLearningDb = {
      prepare() {
        const s: any = {
          bind: () => s,
          async run() { throw new Error('D1_ERROR: Network connection lost.') },
        }
        return s
      },
    } as unknown as D1Database

    await withNodeSpoolLearningMirror(
      {
        KV: nodeKv.kv,
        LEARNING_DB: failingLearningDb,
        OPS_DB: timedOpsDb,
        MULTI_D1_ACTIVE_DOMAINS: 'learning,ops',
        MULTI_D1_STRICT: 'true',
      },
      {
        source: 'node:screener',
        runId: 'card935-node-healthy-ops',
        jobTables: ['strategy_decision_log'],
        spoolPath: path.join(tmpDir, 'node-healthy.jsonl'),
        outboxDb: timedOpsDb,
        now: () => nodeNowMs,
        metrics: nodeMetrics,
        logger: createCapturingLogger().logger,
      },
      async (env) => {
        for (let i = 0; i < 250; i += 1) {
          await assert.rejects(
            () => env.LEARNING_DB!.prepare('INSERT INTO strategy_decision_log (id) VALUES (?)').bind(i).run(),
            /Network connection lost/,
          )
        }
      },
    )
    assert.equal(nodeMetrics.outboxWrites, 251, '1 inflight + 250 healthy ops markers (>10s) must ALL land in ops D1')
    assert.equal(nodeKv.getCounts().putCalls, 0, 'Healthy ops D1 in node-runner must emit 0 KV lost markers')
  } finally {
    fs.rmSync(tmpDir, { recursive: true, force: true })
  }
})

// ── 41–45. Card #952 (SPEC 12/25): Same-time RETURNING row_image dual-write ──

test('Card #952: dual-write OFF sends byte-for-byte identical SQL to D1 with zero RETURNING', async () => {
  const seenSqls: string[] = []
  const rawDb = {
    prepare(sql: string) {
      const makeStmt = (params: unknown[]): D1PreparedStatement => ({
        bind(...values: unknown[]) {
          return makeStmt(values)
        },
        async run<T>() {
          seenSqls.push(sql)
          return { success: true, results: [] as T[], meta: { changes: 1, last_row_id: 0 } } as D1Result<T>
        },
        async all<T>() {
          seenSqls.push(sql)
          return { success: true, results: [] as T[], meta: { changes: 1, last_row_id: 0 } } as D1Result<T>
        },
        async first<T>() {
          seenSqls.push(sql)
          return null as T | null
        },
        async raw<T>() {
          seenSqls.push(sql)
          return [] as T[]
        },
      } as unknown as D1PreparedStatement)
      return makeStmt([])
    },
    async batch<T>(stmts: D1PreparedStatement[]): Promise<D1Result<T>[]> {
      const out: D1Result<T>[] = []
      for (const s of stmts) out.push(await s.run<T>())
      return out
    },
  } as unknown as D1Database

  const kvOff = createFakeKv({ [LEARNING_ROUTING_KV_KEY]: JSON.stringify({ mode: 'd1_only' }) })
  const originalSql = `UPDATE strategy_decision_log SET evaluable=?, evidence_json=json_patch(CASE WHEN json_valid(evidence_json) THEN evidence_json ELSE '{}' END, ?) WHERE date=? AND symbol=? AND strategy_id=? AND strategy_version=?`

  await withWorkerLearningMirror(
    { KV: kvOff.kv, LEARNING_DB: rawDb, MULTI_D1_ACTIVE_DOMAINS: 'learning', MULTI_D1_STRICT: 'true' },
    null,
    async (env) => {
      const s1 = markRowImageStatement(
        env.LEARNING_DB!.prepare(originalSql).bind(1, '{"k":"測試"}', '2026-12-20', '2330', 's1', 'v1'),
        {
          op: 'update',
          table: 'strategy_decision_log',
          pk: ['decision_id'],
          columns: ['evaluable', 'evidence_json'],
        },
      )
      await s1.run()
      await env.LEARNING_DB!.batch([
        markRowImageStatement(
          env.LEARNING_DB!.prepare(originalSql).bind(1, '{"k":"批次"}', '2026-12-20', '2330', 's1', 'v1'),
          {
            op: 'update',
            table: 'strategy_decision_log',
            pk: ['decision_id'],
            columns: ['evaluable', 'evidence_json'],
          },
        ),
      ])
    },
  )

  assert.equal(seenSqls.length, 2)
  assert.equal(seenSqls[0], originalSql, 'dual-write OFF .run() SQL must be byte-for-byte unchanged')
  assert.equal(seenSqls[1], originalSql, 'dual-write OFF .batch() SQL must be byte-for-byte unchanged')
  assert.equal(/\bRETURNING\b/i.test(seenSqls[0]), false)
  assert.equal(/\bRETURNING\b/i.test(seenSqls[1]), false)
})

test('Card #952: dual-write ON real SQLite RETURNING captures row_image and preserves caller meta.changes & empty results', async () => {
  const schemaPath = path.resolve(process.cwd(), 'domain-schemas/learning.sql')
  const schemaSql = fs.readFileSync(schemaPath, 'utf8').replace(/^\uFEFF/, '')

  const makePair = () => {
    const sqliteOff = new DatabaseSync(':memory:')
    sqliteOff.exec(schemaSql)
    const sqliteOn = new DatabaseSync(':memory:')
    sqliteOn.exec(schemaSql)
    return { sqliteOff, d1Off: createSqliteD1(sqliteOff), sqliteOn, d1On: createSqliteD1(sqliteOn) }
  }

  const { sqliteOff, d1Off, sqliteOn, d1On } = makePair()
  try {
    const flushed: LearningMirrorFlushPayload[] = []
    const recorder = new LearningMirrorRecorder({
      source: 'worker',
      contextTables: WORKER_LEARNING_WRITE_TABLES,
      sink: {
        async sendFlush(payload) {
          flushed.push(payload)
          return { ok: true, status: 'applied' }
        },
      },
    })
    const mirroredDb = createLearningMirrorD1(d1On as unknown as D1Database, recorder)

    // 1) strategy_policy_state INSERT (new, update, stale 0-row no-op, Chinese JSON)
    const policySql = `
      INSERT INTO strategy_policy_state (
        policy_id, version, status, strategy_weights_json, threshold_deltas_json, evidence_json, updated_at
      )
      VALUES (?, ?, ?, ?, ?, ?, ?)
      ON CONFLICT(policy_id) DO UPDATE SET
        version=excluded.version, status=excluded.status,
        strategy_weights_json=excluded.strategy_weights_json,
        threshold_deltas_json=excluded.threshold_deltas_json,
        evidence_json=excluded.evidence_json, updated_at=excluded.updated_at
      WHERE COALESCE(json_extract(strategy_policy_state.evidence_json, '$.date'), '')
        <= json_extract(excluded.evidence_json, '$.date')
    `
    const policySpec = {
      op: 'insert' as const,
      table: 'strategy_policy_state',
      pk: ['policy_id'],
      columns: ['policy_id', 'version', 'status', 'strategy_weights_json', 'threshold_deltas_json', 'evidence_json', 'updated_at'],
    }
    const runPolicy = async (db: D1Database, date: string, ver: string, note: string) => {
      const binds = ['pol-1', ver, 'active', '{"s1":1}', '{}', JSON.stringify({ date, note }), `${date}T00:00:00Z`]
      return await markRowImageStatement(db.prepare(policySql).bind(...binds), policySpec).run()
    }

    const r1Off = await runPolicy(d1Off as unknown as D1Database, '2026-12-20', 'v1', '中文初始')
    const r1On = await runPolicy(mirroredDb, '2026-12-20', 'v1', '中文初始')
    assert.equal(r1On.meta.changes, r1Off.meta.changes, 'INSERT meta.changes must match dual-write OFF')
    assert.equal(r1On.meta.changes, 1)
    assert.deepEqual(r1On.results, [], 'caller results must stay empty when original SQL had no RETURNING')

    // Stale date -> 0 rows modified!
    const r2Off = await runPolicy(d1Off as unknown as D1Database, '2026-12-19', 'v0', '舊資料')
    const r2On = await runPolicy(mirroredDb, '2026-12-19', 'v0', '舊資料')
    assert.equal(r2On.meta.changes, r2Off.meta.changes, '0-row stale ON CONFLICT meta.changes must match OFF')
    assert.equal(r2On.meta.changes, 0)
    assert.deepEqual(r2On.results, [])

    // 2) strategy_decision_log UPDATE inside db.batch() (json_patch + NULL + Chinese JSON)
    const seedDecision = `
      INSERT INTO strategy_decision_log (
        decision_id, date, symbol, name, strategy_id, strategy_version, strategy_status, alpha_bucket,
        matched, match_score, reason_code, context_json, evidence_json, created_at, evaluable,
        unavailable_reason, evaluation_contract_version, evaluability_status
      ) VALUES ('dec-1', '2026-12-20', '2330', '台積電', 's0193', 'v1', 'active', 'momentum',
        0, NULL, 'legacy', '{}', '{"existing":"保留中文"}', '2026-12-20 00:00:00', 0, NULL, 'legacy', 'UNKNOWN_LEGACY')
    `
    sqliteOff.exec(seedDecision)
    sqliteOn.exec(seedDecision)

    const updateDecSql = `
      UPDATE strategy_decision_log
         SET evaluable=?, evaluability_status=?, unavailable_reason=?,
             evaluation_contract_version='strategy-evaluation-v2',
             matched=?, match_score=?, reason_code=?,
             evidence_json=json_patch(CASE WHEN json_valid(evidence_json) THEN evidence_json ELSE '{}' END, ?)
       WHERE date=? AND symbol=? AND strategy_id=? AND strategy_version=?
    `
    const updateDecSpec = {
      op: 'update' as const,
      table: 'strategy_decision_log',
      pk: ['decision_id'],
      columns: ['evaluable', 'evaluability_status', 'unavailable_reason', 'evaluation_contract_version', 'matched', 'match_score', 'reason_code', 'evidence_json'],
    }
    const batchOff = await d1Off.batch([
      markRowImageStatement(
        d1Off.prepare(updateDecSql).bind(1, 'EVALUABLE', null, 1, 88.5, 'strategy_spec_matched', '{"patch":"繁中測試"}', '2026-12-20', '2330', 's0193', 'v1') as unknown as D1PreparedStatement,
        updateDecSpec,
      ),
    ])
    const batchOn = await mirroredDb.batch([
      markRowImageStatement(
        mirroredDb.prepare(updateDecSql).bind(1, 'EVALUABLE', null, 1, 88.5, 'strategy_spec_matched', '{"patch":"繁中測試"}', '2026-12-20', '2330', 's0193', 'v1'),
        updateDecSpec,
      ),
    ])
    assert.equal(batchOn[0].meta.changes, batchOff[0].meta.changes, 'batch UPDATE meta.changes must match OFF')
    assert.equal(batchOn[0].meta.changes, 1)
    assert.deepEqual(batchOn[0].results, [], 'batch caller results must stay empty')

    // 3) strategy_label_matrix_runs_v4 tuple-SET summary refresh (dynamic +6)
    const seedRun = `
      INSERT INTO strategy_label_matrix_runs_v4 (
        producer_run_id, signal_date, status, reference_candidate_count, strategy_count,
        expected_cell_count, persisted_cell_count, strategy_registry_checksum, labeler_version, reference_contract_version
      ) VALUES ('run-1', '2026-12-20', 'ready', 1, 1, 1, 1, 'chk', 'v4', 'rc-v4')
    `
    sqliteOff.exec(seedRun)
    sqliteOn.exec(seedRun)
    const sumOff = await d1Off.prepare(matrixRunSummaryRefreshSql()).bind(...matrixRunSummaryRefreshBinds('run-1', '2026-12-20')).run()
    const sumOn = await markRowImageStatement(
      mirroredDb.prepare(matrixRunSummaryRefreshSql()).bind(...matrixRunSummaryRefreshBinds('run-1', '2026-12-20')),
      MATRIX_RUN_SUMMARY_ROW_IMAGE_SPEC,
    ).run()
    assert.equal(sumOn.meta.changes, sumOff.meta.changes)
    assert.equal(sumOn.meta.changes, 1)

    await recorder.finishInvocation()
    const allEntries = flushed.flatMap((p) => p.entries)
    const rowImages = allEntries.filter((e): e is LearningMirrorRowImageEntry => e.type === 'row_image')
    assert.equal(rowImages.length, 4)

    // Verify captured policy insert row
    assert.equal(rowImages[0].op, 'insert')
    assert.equal(rowImages[0].table, 'strategy_policy_state')
    assert.equal(rowImages[0].rows.length, 1)
    assert.equal(rowImages[0].rows[0].policy_id, 'pol-1')
    assert.ok(String(rowImages[0].rows[0].evidence_json).includes('中文初始'))

    // Verify 0-row stale update captured empty rows[] and changes=0
    assert.equal(rowImages[1].rows.length, 0)
    assert.equal(rowImages[1].d1_meta.changes, 0)

    // Verify decision_log UPDATE captured ONLY pk + modified columns (no context_json!) and exact patched JSON
    assert.equal(rowImages[2].op, 'update')
    assert.equal(rowImages[2].table, 'strategy_decision_log')
    assert.equal(rowImages[2].rows.length, 1)
    assert.equal(rowImages[2].rows[0].decision_id, 'dec-1')
    assert.equal(rowImages[2].rows[0].unavailable_reason, null)
    assert.equal('context_json' in rowImages[2].rows[0], false, 'UPDATE row_image must NOT fetch untouched context_json')
    assert.deepEqual(
      JSON.parse(String(rowImages[2].rows[0].evidence_json)),
      { existing: '保留中文', patch: '繁中測試' },
    )

    // Verify matrix run summary UPDATE captured producer_run_id + summary_* columns
    assert.equal(rowImages[3].op, 'update')
    assert.equal(rowImages[3].table, 'strategy_label_matrix_runs_v4')
    assert.equal(rowImages[3].rows[0].producer_run_id, 'run-1')
    assert.equal(rowImages[3].rows[0].summary_matrix_rows, 0)
  } finally {
    sqliteOff.close()
    sqliteOn.close()
  }
})

test('Card #952 (SPEC #7): row_image splits batches >maxBufferBytes in order and degrades single oversized row to fallback + alert', async () => {
  const flushed: LearningMirrorFlushPayload[] = []
  const alerts: Array<{ event: string; summary: string }> = []
  const opsOutboxRows: Array<{ kind: string; errorClass: string; tables: string[] }> = []
  const capturedLogs = createCapturingLogger()

  const fakeOpsDb = {
    prepare(sql: string) {
      let bound: unknown[] = []
      const stmt: any = {
        bind(...v: unknown[]) {
          bound = v
          return stmt
        },
        async first() {
          return { pending_bytes: 0 }
        },
        async run() {
          if (sql.includes('INSERT OR IGNORE INTO pg_mirror_outbox_v1')) {
            opsOutboxRows.push({
              kind: String(bound[2]),
              tables: JSON.parse(String(bound[3])),
              errorClass: String(bound[8]),
            })
          }
          return { success: true, results: [], meta: { changes: 1 } }
        },
      }
      return stmt
    },
    async batch(stmts: D1PreparedStatement[]) {
      const out = []
      for (const s of stmts) out.push(await s.run())
      return out
    },
  } as unknown as D1Database

  const sink = createWorkerHttpMirrorSink({
    env: {
      ML_CONTROLLER_URL: 'https://ctl.example.test',
      PG_MIRROR_HMAC_KEY: 'test-key-card-952',
    },
    opsDb: fakeOpsDb,
    source: 'worker',
    contextTables: ['strategy_decision_log', 'strategy_label_matrix_v4'],
    fetchImpl: (async (_url, init) => {
      const parsed = JSON.parse(String(init?.body ?? '{}')) as LearningMirrorFlushPayload
      flushed.push(parsed)
      return new Response(JSON.stringify({ status: 'applied', error_class: null }), { status: 200 })
    }) as typeof fetch,
    logger: capturedLogs.logger,
    onAlert: (event, summary) => {
      alerts.push({ event, summary })
    },
  })

  // Use a tight 4 KiB buffer cap to test production 2 MiB splitting & oversize fallback deterministically
  const recorder = new LearningMirrorRecorder({
    source: 'worker',
    sink,
    contextTables: ['strategy_decision_log', 'strategy_label_matrix_v4'],
    maxBufferBytes: 4096,
    logger: capturedLogs.logger,
  })

  // Case A: 20 rows × ~500B = ~10 KiB -> must split into multiple <= 4 KiB flushes with 0 oversize alerts
  const spec = {
    op: 'update' as const,
    table: 'strategy_decision_log',
    pk: ['decision_id'],
    columns: ['evaluable', 'evidence_json'],
  }
  const normalRows = Array.from({ length: 20 }, (_, i) => ({
    decision_id: `dec-${String(i).padStart(2, '0')}`,
    evaluable: 1,
    evidence_json: JSON.stringify({ idx: i, pad: 'x'.repeat(420) }),
  }))
  recorder.recordSingleRowImage(spec, normalRows)
  await recorder.flush()

  assert.ok(flushed.length >= 3, `expected >= 3 split flushes for 10KiB under 4KiB cap, got ${flushed.length}`)
  for (const p of flushed) {
    assert.ok(Buffer.byteLength(JSON.stringify(p), 'utf8') <= 4300, 'each split flush must stay within cap')
  }
  const receivedIds = flushed.flatMap((p) =>
    p.entries.flatMap((e) => (e.type === 'row_image' ? e.rows.map((r) => r.decision_id) : [])),
  )
  assert.deepEqual(receivedIds, normalRows.map((r) => r.decision_id), 'split flushes must preserve exact row order')
  assert.equal(alerts.length, 0, 'normal split flushes must emit 0 oversize alerts')

  // Case B: single row alone > 4 KiB -> must NOT send oversized HTTP payload; degrades to table_dirty + alert + safe log
  const secretMarker = 'SENSITIVE_JSON_PAYLOAD_NEVER_LOG'
  const oversizedRow = {
    decision_id: 'dec-giant',
    evaluable: 1,
    evidence_json: secretMarker + 'y'.repeat(5000),
  }
  const flushesBefore = flushed.length
  recorder.recordSingleRowImage(spec, [oversizedRow])
  await recorder.finishInvocation()

  assert.equal(flushed.length, flushesBefore, 'oversized single row must NOT be sent via HTTP')
  assert.equal(opsOutboxRows.length, 1, 'oversized single row must write table_dirty outbox fallback')
  assert.equal(opsOutboxRows[0].kind, 'table_dirty')
  assert.equal(opsOutboxRows[0].errorClass, 'budget')
  assert.deepEqual(opsOutboxRows[0].tables, ['strategy_decision_log'])
  assert.equal(alerts.some((a) => a.event === 'row_image_oversized'), true, 'must emit row_image_oversized alert')
  // S-F: verify zero row JSON leaked into logs or alert summaries!
  for (const line of [...capturedLogs.lines, ...alerts.map((a) => a.summary)]) {
    assert.equal(line.includes(secretMarker), false, 'logs/alerts must NEVER leak row_image values (S-F)')
  }
})

test('Card #952: buildRowImageReturningSql rejects unsafe table/column identifiers fail-closed', () => {
  assert.throws(
    () => buildRowImageReturningSql('DELETE FROM pg_class', { op: 'delete', table: 'pg_class', pk: ['id'], columns: [] }),
    /Unsafe row_image table/,
  )
  assert.throws(
    () => buildRowImageReturningSql('UPDATE t SET a=1', { op: 'update', table: 't', pk: ['id'], columns: ['a; DROP TABLE t'] }),
    /Unsafe row_image column/,
  )
  assert.throws(
    () => buildRowImageReturningSql('DELETE FROM t', { op: 'delete', table: 't', pk: ['id'], columns: ['extra'] }),
    /empty columns/,
  )
  assert.equal(
    buildRowImageReturningSql('DELETE FROM parameter_candidate_evidence WHERE id = ?;', {
      op: 'delete',
      table: 'parameter_candidate_evidence',
      pk: ['id'],
      columns: [],
    }),
    'DELETE FROM parameter_candidate_evidence WHERE id = ? RETURNING "id"',
  )
})

// ── 45. Card #952 CR r1 F1: Paced DB + Post-Verify Proxy + all 5 paced paths + unattached alert ──

test('Card #952 CR r1 F1: row_image penetrates createPacedLearningD1 and postVerifyTaskCheckpoint while preserving pacing, lease, acks, and alerts on unattached wrappers', async () => {
  const learningSchemaSql = fs.readFileSync(
    path.resolve(process.cwd(), 'domain-schemas/learning.sql'),
    'utf8',
  )
  const rawSqlite = new DatabaseSync(':memory:')
  rawSqlite.exec(learningSchemaSql)
  const baseD1 = createSqliteD1(rawSqlite)

  // Seed rows needed by all 5 paced formal paths
  rawSqlite.exec(`
    INSERT INTO strategy_label_matrix_runs_v4
      (producer_run_id, signal_date, status, reference_candidate_count, strategy_count, expected_cell_count, persisted_cell_count, strategy_registry_checksum, labeler_version, reference_contract_version, created_at, updated_at)
    VALUES
      ('run-f1', '2026-12-20', 'ready', 1, 1, 1, 1, 'chk-f1', 'v4', 'rc-v4', '2026-12-20 00:00:00', '2026-12-20 00:00:00');
    INSERT INTO strategy_label_matrix_v4
      (signal_date, symbol, producer_run_id, strategy_id, strategy_version, strategy_status, alpha_bucket, family_id, production_owner, strategy_hit, evaluable, weak_label, affinity, match_strength, threshold_margin, affinity_evidence_count, position_weight, challenger_affinity, challenger_affinity_version, overlap, labeler_version, strategy_registry_checksum, reference_contract_version, created_at)
    VALUES
      ('2026-12-20', '2330', 'run-f1', 's1', 'v1', 'active', 'momentum', 'fam-1', 0, 1, 1, 0.5, 0.5, 0.85, 0.1, 1, 0.1, 0, 'old', 0.0, 'v4', 'chk-f1', 'rc-v4', '2026-12-20 00:00:00');
    INSERT INTO selection_reference_snapshots_v1
      (signal_date, symbol, producer_run_id, stock_id, name, market_segment, sector, hard_gate_passed, hard_gate_reason, feature_available, strategy_labeled, strategy_selected, ml_selected, l4_selected, ev_owner_available, final_signal, selection_stage, allocation_selected, strategy_labeler_version, strategy_registry_checksum, feature_contract_version, created_at)
    VALUES
      ('2026-12-20', '2330', 'run-f1', 1, '台積電', 'TWSE', '電子', 1, 'ok', 1, 1, 1, 1, 1, 1, 'BUY', 'final', 1, 'v4', 'chk-f1', 'fc', '2026-12-20 00:00:00');
    INSERT INTO strategy_decision_log
      (decision_id, date, symbol, name, strategy_id, strategy_version, strategy_status, alpha_bucket, evaluable, evaluability_status, unavailable_reason, evaluation_contract_version, matched, match_score, reason_code, context_json, evidence_json, created_at)
    VALUES
      ('legacy-dec-id', '2026-12-20', '2330', '台積電', 's1', 'v1', 'active', 'momentum', 0, 'UNKNOWN_LEGACY', 'old', 'v1', 0, 0.0, 'old', '{}', '{}', '2026-12-20 00:00:00');
  `)

  // 1) Dual-write OFF + createPacedLearningD1 -> 0 RETURNING, byte-for-byte unchanged SQL
  const offSeenSql: string[] = []
  const offSpyD1 = new Proxy(baseD1, {
    get(target, prop) {
      if (prop === 'prepare') {
        return (sql: string) => {
          offSeenSql.push(sql)
          return target.prepare(sql)
        }
      }
      const v = Reflect.get(target, prop, target)
      return typeof v === 'function' ? v.bind(target) : v
    },
  })
  const offPacer = createLearningReadPacer({ stage: 'test-off', pagePauseMs: 0, log: () => {} })
  const offPacedDb = createPacedLearningD1(offSpyD1, offPacer)
  const policyState: StrategyAdaptivePolicyState = {
    policy_id: 'strategy_adaptive_policy_v1',
    version: 'v1',
    status: 'active',
    strategy_weights: { s1: 1.0 },
    threshold_deltas: {},
    lifecycle_recommendations: {},
    evidence: {
      version: 'v1',
      date: '2026-12-20',
      source: 'strategy_reward_ledger',
      production_effect: true,
      requires_approval_to_activate: false,
      threshold_owner: 'versioned_strategy_spec',
      pit_rule: 'knowledge_cutoff_lt_signal_date',
      weight_semantics: 'relative_pending_buy_gate_share_not_capital_allocation',
      selection_participation_semantics: 'all_non_retired_strategies_single_evaluation_stream',
      eligible_strategy_count: 1,
      missing_evidence: {},
    },
    updated_at: '2026-12-20T00:00:00Z',
  }
  await persistStrategyPolicyState(offPacedDb, policyState, { skipEnsure: true })
  assert.ok(offSeenSql.length >= 2)
  assert.ok(offSeenSql.every((s) => !/\bRETURNING\b/i.test(s)), 'dual-write OFF must emit zero RETURNING')

  // 2) Dual-write ON + postVerifyTaskCheckpoint Proxy + createPacedLearningD1 -> ALL 5 paced formal paths!
  const capturedPayloads: LearningMirrorFlushPayload[] = []
  const unmirroredEvents: Array<{ method: string; tables: string[] }> = []
  const warnLogs: string[] = []
  const recorder = new LearningMirrorRecorder({
    source: 'worker',
    logger: {
      info: () => {},
      warn: (msg) => { warnLogs.push(msg) },
      error: () => {},
    },
    sink: {
      async sendFlush(payload) {
        capturedPayloads.push(payload)
        return { ok: true, status: 'applied' }
      },
      async onUnmirroredContext(method, tables) {
        unmirroredEvents.push({ method, tables: [...tables] })
      },
    },
  })

  try {
    const mirrorDb = createLearningMirrorD1(baseD1, recorder)
    let assertActiveCalls = 0
    const scopedEnv = wrapPostVerifyScopedEnvironment(
      { LEARNING_DB: mirrorDb } as unknown as Parameters<typeof wrapPostVerifyScopedEnvironment>[0],
      async () => { assertActiveCalls += 1 },
    )
    const pacer = createLearningReadPacer({ stage: 'test-on-f1', pagePauseMs: 0, log: () => {} })
    const pacedAndScopedDb = createPacedLearningD1(scopedEnv.LEARNING_DB, pacer)

    // Path 1: real persistStrategyPolicyState (strategy_policy_state) via paced+scoped batch()
    await persistStrategyPolicyState(
      pacedAndScopedDb,
      { ...policyState, version: 'v2-paced', evidence: { ...policyState.evidence, date: '2026-12-21' } },
      { skipEnsure: true },
    )

    // Path 2: strategy_label_matrix_v4 projection UPDATE via paced+scoped batch()
    await pacedAndScopedDb.batch([
      markRowImageStatement(
        pacedAndScopedDb.prepare(`
          UPDATE strategy_label_matrix_v4
             SET production_owner=?,
                 challenger_affinity=CASE
                   WHEN evaluable=1 AND strategy_hit=1
                   THEN ROUND(MIN(100.0, MAX(0.0, COALESCE(match_strength, 0) * ?)), 3)
                   ELSE 0
                 END,
                 challenger_affinity_version=?
           WHERE signal_date=? AND producer_run_id=?
             AND strategy_id=? AND strategy_version=?
        `).bind(1, 100.0, 'chal-f1', '2026-12-20', 'run-f1', 's1', 'v1'),
        {
          op: 'update',
          table: 'strategy_label_matrix_v4',
          pk: ['signal_date', 'symbol', 'producer_run_id', 'strategy_id', 'strategy_version'],
          columns: ['production_owner', 'challenger_affinity', 'challenger_affinity_version'],
        },
      ),
    ])

    // Path 3: strategy_label_matrix_runs_v4 summary refresh via paced+scoped .run()
    await markRowImageStatement(
      pacedAndScopedDb.prepare(matrixRunSummaryRefreshSql()).bind(...matrixRunSummaryRefreshBinds('run-f1', '2026-12-20')),
      MATRIX_RUN_SUMMARY_ROW_IMAGE_SPEC,
    ).run()

    // Path 4: strategy_decision_log PIT rebuild UPDATE via paced+scoped batch()
    await pacedAndScopedDb.batch([
      markRowImageStatement(
        pacedAndScopedDb.prepare(`
          UPDATE strategy_decision_log
             SET evaluable=?, evaluability_status=?, unavailable_reason=?,
                 evaluation_contract_version='strategy-evaluation-v2',
                 matched=?, match_score=?, reason_code=?,
                 evidence_json=json_patch(CASE WHEN json_valid(evidence_json) THEN evidence_json ELSE '{}' END, ?)
           WHERE date=? AND symbol=? AND strategy_id=? AND strategy_version=?
        `).bind(1, 'EVALUABLE', null, 1, 0.9, 'strategy_spec_matched', '{"f1":true}', '2026-12-20', '2330', 's1', 'v1'),
        {
          op: 'update',
          table: 'strategy_decision_log',
          pk: ['decision_id'],
          columns: [
            'evaluable', 'evaluability_status', 'unavailable_reason',
            'evaluation_contract_version', 'matched', 'match_score', 'reason_code', 'evidence_json',
          ],
        },
      ),
    ])

    // Path 5: real strategyDecisionGridRepairUpsertSql (both in & between) via paced+scoped .run()
    await markRowImageStatement(
      pacedAndScopedDb.prepare(strategyDecisionGridRepairUpsertSql({ kind: 'in', count: 1 }))
        .bind('2026-12-20', 'run-f1', '2330'),
      {
        op: 'insert',
        table: 'strategy_decision_log',
        pk: ['decision_id'],
        conflictKeys: ['date', 'symbol', 'strategy_id', 'strategy_version'],
        columns: [
          'decision_id', 'date', 'symbol', 'name', 'strategy_id', 'strategy_version',
          'strategy_status', 'alpha_bucket', 'matched', 'match_score', 'reason_code',
          'context_json', 'evidence_json', 'created_at', 'context_id', 'evidence_artifact_id',
          'evaluable', 'unavailable_reason', 'evaluation_contract_version', 'evaluability_status',
        ],
      },
    ).run()

    // 3) Uninstrumented foreign wrapper strips INNER_STATEMENT while dual-write is ON -> MUST warn + mark unmirrored_context!
    const foreignStmt = {
      bind() { return this },
      async run() { return { success: true, results: [], meta: { changes: 0 } } },
    } as unknown as D1PreparedStatement
    markRowImageStatement(foreignStmt, {
      op: 'update',
      table: 'strategy_policy_state',
      pk: ['policy_id'],
      columns: ['version'],
    })

    await recorder.finishInvocation()

    // Verify pacing stayed intact!
    assert.ok(pacer.stats().queries >= 5, `expected pacer queries >= 5, got ${pacer.stats().queries}`)
    // Verify postVerifyTaskCheckpoint lease & acks stayed intact (NOT bypassed and NO null batch inputs)!
    assert.ok(assertActiveCalls >= 5, `expected postVerify assertActive >= 5, got ${assertActiveCalls}`)
    const ackEvidence = await postVerifyOwnerAckEvidence(scopedEnv)
    assert.ok(
      typeof ackEvidence.ack_count === 'number' && ackEvidence.ack_count >= 5,
      `postVerify owner acks must be recorded for all paced/scoped writes, got ${JSON.stringify(ackEvidence)}`,
    )
    const ackOps = Array.isArray(ackEvidence.operations) ? ackEvidence.operations : []
    assert.ok(ackOps.includes('d1:run') && ackOps.includes('d1:batch'), `expected d1:run and d1:batch acks, got ${JSON.stringify(ackOps)}`)
    const ackOwners = Array.isArray(ackEvidence.owners) ? (ackEvidence.owners as Array<{ owner?: { successful?: boolean } }>) : []
    assert.ok(ackOwners.length >= 2 && ackOwners.every((o) => o.owner?.successful === true), 'all postVerify d1 acks must be successful')

    // Verify ALL 5 formal paced paths emitted row_image entries!
    const rowImages = capturedPayloads
      .flatMap((p) => p.entries)
      .filter((e): e is LearningMirrorRowImageEntry => e.type === 'row_image')
    const tablesSeen = rowImages.map((e) => `${e.op}:${e.table}`)
    assert.ok(tablesSeen.includes('insert:strategy_policy_state'), `missing strategy_policy_state row_image in ${JSON.stringify(tablesSeen)}`)
    assert.ok(tablesSeen.includes('update:strategy_label_matrix_v4'), `missing strategy_label_matrix_v4 row_image in ${JSON.stringify(tablesSeen)}`)
    assert.ok(tablesSeen.includes('update:strategy_label_matrix_runs_v4'), `missing strategy_label_matrix_runs_v4 row_image in ${JSON.stringify(tablesSeen)}`)
    assert.ok(tablesSeen.includes('update:strategy_decision_log'), `missing strategy_decision_log update row_image in ${JSON.stringify(tablesSeen)}`)
    const gridRepairEntry = rowImages.find((e) => e.op === 'insert' && e.table === 'strategy_decision_log')
    assert.ok(gridRepairEntry, 'missing strategy_decision_log grid-repair insert row_image')
    assert.deepEqual(gridRepairEntry.conflict_keys, ['date', 'symbol', 'strategy_id', 'strategy_version'])
    assert.equal(gridRepairEntry.rows.length, 1)

    // Verify unattached marker fired S-F safe warning + unmirrored_context marker!
    assert.ok(
      warnLogs.some((w) => w.includes('row_image_marker_unattached') && w.includes('table=strategy_policy_state')),
      `expected row_image_marker_unattached warning, got ${JSON.stringify(warnLogs)}`,
    )
    assert.ok(
      unmirroredEvents.some((ev) => ev.method === 'row_image_marker_unattached:strategy_policy_state' && ev.tables.includes('strategy_policy_state')),
      `expected unmirrored_context event for unattached marker, got ${JSON.stringify(unmirroredEvents)}`,
    )
  } finally {
    await recorder.finishInvocation()
    rawSqlite.close()
  }
})

// ── 46. Card #952 CR r1 F4: Node RestD1Database retry succeeds after unknown attempt -> marks d1_commit_unknown ──

test('Card #952 CR r1 F4: RestD1Database row_image DELETE retry succeeding with 0 rows after disconnect marks table_dirty(d1_commit_unknown)', async () => {
  const originalFetch = globalThis.fetch
  const d1UnknownCalls: string[][] = []
  const flushedPayloads: LearningMirrorFlushPayload[] = []
  let fetchAttempt = 0

  const recorder = new LearningMirrorRecorder({
    source: 'node:screener',
    sink: {
      async sendFlush(payload) {
        flushedPayloads.push(payload)
        return { ok: true, status: 'applied' }
      },
      async onD1CommitUnknown(tables) {
        d1UnknownCalls.push([...tables])
      },
    },
  })

  try {
    globalThis.fetch = (async () => {
      fetchAttempt += 1
      if (fetchAttempt === 1) {
        // Simulate attempt 1 committed DELETE on D1 then connection dropped before response arrived!
        throw new TypeError('fetch failed')
      }
      // Attempt 2 retries the same DELETE -> row already gone -> returns 200 with 0 rows!
      return new Response(
        JSON.stringify({
          success: true,
          result: [{ success: true, results: [], meta: { changes: 0 } }],
        }),
        { status: 200, headers: { 'content-type': 'application/json' } },
      )
    }) as typeof fetch

    const restDb = new RestD1Database({
      accountId: 'acc-test',
      databaseId: 'db-learning-test',
      apiToken: 'tok-test',
      maxRetries: 2,
      rateLimitPolicy: null,
    })
    const mirrorDb = createLearningMirrorD1(restDb, recorder)

    const res = await markRowImageStatement(
      mirrorDb.prepare('DELETE FROM canonical_selection_outcomes_v1 WHERE signal_date=?').bind('2026-12-20'),
      {
        op: 'delete',
        table: 'canonical_selection_outcomes_v1',
        pk: ['signal_date', 'symbol', 'producer_run_id', 'horizon_days', 'label_schema_version'],
        columns: [],
      },
    ).run()

    assert.equal(fetchAttempt, 2)
    assert.equal(res.meta?.changes, 0)
    assert.equal(d1UnknownCalls.length, 1, 'MUST emit d1_commit_unknown marker when retry succeeded after unknown attempt!')
    assert.deepEqual(d1UnknownCalls[0], ['canonical_selection_outcomes_v1'])

    // Control: clean 1st-attempt 0-row DELETE must NOT emit d1_commit_unknown!
    fetchAttempt = 10
    await markRowImageStatement(
      mirrorDb.prepare('DELETE FROM canonical_selection_outcomes_v1 WHERE signal_date=?').bind('2026-12-21'),
      {
        op: 'delete',
        table: 'canonical_selection_outcomes_v1',
        pk: ['signal_date', 'symbol', 'producer_run_id', 'horizon_days', 'label_schema_version'],
        columns: [],
      },
    ).run()
    assert.equal(d1UnknownCalls.length, 1, 'clean 0-row DELETE without unknown retry must NOT emit d1_commit_unknown')
  } finally {
    globalThis.fetch = originalFetch
    await recorder.finishInvocation()
  }
})

// ── 47. Card #952 CR r2 S2: markRowImageStatement BEFORE .bind() preserves row_image spec ──

test('Card #952 CR r2 S2: markRowImageStatement called BEFORE .bind() preserves row_image RETURNING capture', async () => {
  const rawSqlite = new DatabaseSync(':memory:')
  rawSqlite.exec(`
    CREATE TABLE parameter_candidate_evidence (
      id INTEGER PRIMARY KEY,
      candidate_id TEXT NOT NULL
    );
    INSERT INTO parameter_candidate_evidence (id, candidate_id) VALUES (77, 'cand-s2');
  `)
  const baseD1 = createSqliteD1(rawSqlite)
  const flushed: LearningMirrorFlushPayload[] = []
  const recorder = new LearningMirrorRecorder({
    source: 'worker',
    sink: {
      async sendFlush(payload) {
        flushed.push(payload)
        return { ok: true, status: 'applied' }
      },
    },
  })
  try {
    const mirrorDb = createLearningMirrorD1(baseD1, recorder)
    const markedBeforeBind = markRowImageStatement(
      mirrorDb.prepare('DELETE FROM parameter_candidate_evidence WHERE candidate_id = ?'),
      { op: 'delete', table: 'parameter_candidate_evidence', pk: ['id'], columns: [] },
    )
    const res = await markedBeforeBind.bind('cand-s2').run()
    assert.equal(res.meta?.changes, 1)
    assert.deepEqual(res.results, [])
    await recorder.finishInvocation()
    const riEntries = flushed
      .flatMap((p) => p.entries)
      .filter((e): e is LearningMirrorRowImageEntry => e.type === 'row_image')
    assert.equal(riEntries.length, 1)
    assert.deepEqual(riEntries[0].rows, [{ id: 77 }])
  } finally {
    await recorder.finishInvocation()
    rawSqlite.close()
  }
})

// ── 48. Card #961 #1: Batch-atomic chunking never splits a D1 batch across flushes; oversized single group warns + alerts ──

test('Card #961 #1: chunk splitting respects D1 batch group boundaries at entry #200 and byte cap, and alerts on oversized single group', async () => {
  // (A) Entry #200 falls right between DELETE and receipt inside a single D1 batch (group 200) -> MUST stay intact!
  const flushedA: LearningMirrorFlushPayload[] = []
  const warnsA: string[] = []
  const splitAlertsA: Array<{ group: number; entryCount: number }> = []
  const recorderA = new LearningMirrorRecorder({
    source: 'worker',
    maxBufferEntries: 200,
    logger: { warn: (m) => { warnsA.push(m) }, error: () => {} },
    sink: {
      async sendFlush(payload) {
        flushedA.push(payload)
        return { ok: true, status: 'applied' }
      },
      async onOversizedGroupSplit(info) {
        splitAlertsA.push({ group: info.group, entryCount: info.entryCount })
      },
    },
  })

  for (let i = 1; i <= 199; i += 1) {
    recorderA.recordSingle(
      'INSERT INTO predictions (id, stock_id) VALUES (?, ?)',
      [i, 2330],
      { changes: 1, last_row_id: i },
    )
  }
  // Batch #200: entry #200 is DELETE, entry #201 is receipt using changes() -> MUST NEVER be split!
  recorderA.recordBatch([
    {
      sql: 'DELETE FROM predictions WHERE prediction_date < ?',
      params: ['2025-01-01'],
      d1Meta: { changes: 12, last_row_id: null },
    },
    {
      sql: 'INSERT INTO learning_retention_releases_v1 (artifact_id, dataset_id, rows_deleted) VALUES (?, ?, changes())',
      params: ['art-200', 'predictions'],
      d1Meta: { changes: 1, last_row_id: 200 },
    },
  ])
  await recorderA.finishInvocation()

  assert.equal(flushedA.length, 2, `expected 2 chunks (199 singles + 2-stmt batch), got ${flushedA.length}`)
  assert.equal(flushedA[0].entries.length, 199, 'chunk 1 must stop before group 200 instead of cutting at index 200')
  assert.equal(flushedA[1].entries.length, 2, 'chunk 2 must keep the entire 2-statement batch intact')
  assert.equal(flushedA[1].entries[0].group, flushedA[1].entries[1].group, 'DELETE and receipt must share group in chunk 2')
  assert.ok(
    flushedA[1].entries[0].type !== 'row_image' && flushedA[1].entries[0].sql.startsWith('DELETE FROM predictions'),
  )
  assert.ok(
    flushedA[1].entries[1].type !== 'row_image' && flushedA[1].entries[1].sql.includes('learning_retention_releases_v1'),
  )
  assert.equal(splitAlertsA.length, 0, 'normal group boundary split must NOT emit oversized-group alert')
  assert.equal(warnsA.filter((w) => w.includes('batch_group_split_exceeded_cap')).length, 0)

  // (B) Byte-cap boundary falls mid-batch -> flush BEFORE the batch so batch stays intact in next chunk!
  const flushedB: LearningMirrorFlushPayload[] = []
  const splitAlertsB: number[] = []
  const recorderB = new LearningMirrorRecorder({
    source: 'worker',
    maxBufferEntries: 200,
    maxBufferBytes: 700,
    logger: { warn: () => {}, error: () => {} },
    sink: {
      async sendFlush(payload) {
        flushedB.push(payload)
        return { ok: true, status: 'applied' }
      },
      async onOversizedGroupSplit(info) {
        splitAlertsB.push(info.group)
      },
    },
  })
  recorderB.recordSingle(
    'INSERT INTO predictions (id, stock_id) VALUES (?, ?)',
    [1, 'x'.repeat(220)],
    { changes: 1, last_row_id: 1 },
  )
  recorderB.recordBatch([
    {
      sql: 'DELETE FROM predictions WHERE prediction_date = ?',
      params: ['2026-12-20'],
      d1Meta: { changes: 5, last_row_id: null },
    },
    {
      sql: 'INSERT INTO learning_retention_releases_v1 (artifact_id, rows_deleted) VALUES (?, changes())',
      params: ['art-bytes'],
      d1Meta: { changes: 1, last_row_id: 2 },
    },
  ])
  await recorderB.finishInvocation()

  assert.equal(flushedB.length, 2, `byte-cap split must yield 2 chunks, got ${flushedB.length}`)
  assert.equal(flushedB[0].entries.length, 1)
  assert.equal(flushedB[1].entries.length, 2)
  assert.equal(flushedB[1].entries[0].group, flushedB[1].entries[1].group)
  assert.equal(splitAlertsB.length, 0)

  // (C1) Card #961 CR r1 F2: single 250-entry batch under 2 MiB (e.g. strategyLearning.ts:529)
  // MUST flush intact as 1 chunk with 0 oversized alerts!
  const flushedC1: LearningMirrorFlushPayload[] = []
  const warnsC1: string[] = []
  const alertsC1: Array<{ event: string; summary: string }> = []
  const recorderC1 = new LearningMirrorRecorder({
    source: 'worker',
    maxBufferEntries: 200,
    maxBufferBytes: 2 * 1024 * 1024,
    logger: { warn: (m) => { warnsC1.push(m) }, error: () => {} },
    sink: {
      async sendFlush(payload) {
        flushedC1.push(payload)
        return { ok: true, status: 'applied' }
      },
      async onOversizedGroupSplit(info) {
        alertsC1.push({ event: 'batch_group_split_exceeded_cap', summary: `entry_count=${info.entryCount}` })
      },
    },
  })
  recorderC1.recordBatch(
    Array.from({ length: 250 }, (_, idx) => ({
      sql: 'INSERT INTO predictions (id, stock_id) VALUES (?, ?)',
      params: [idx + 1, 2330],
      d1Meta: { changes: 1, last_row_id: idx + 1 },
    })),
  )
  await recorderC1.finishInvocation()

  assert.equal(flushedC1.length, 1, `single 250-entry batch under 2 MiB must flush as 1 intact chunk, got ${flushedC1.length}`)
  assert.equal(flushedC1[0].entries.length, 250)
  assert.equal(alertsC1.length, 0, '250-entry batch under 2 MiB must emit 0 oversized alerts')
  assert.equal(warnsC1.filter((w) => w.includes('batch_group_split_exceeded_cap')).length, 0)

  // (C2) Card #961 CR r1 F2: single 201-entry batch (200 DELETEs + receipt at #201, under 2 MiB)
  // MUST flush intact as 1 chunk so receipt is NEVER separated from DELETEs, with 0 alerts!
  const flushedC2: LearningMirrorFlushPayload[] = []
  const alertsC2: number[] = []
  const recorderC2 = new LearningMirrorRecorder({
    source: 'worker',
    maxBufferEntries: 200,
    maxBufferBytes: 2 * 1024 * 1024,
    logger: { warn: () => {}, error: () => {} },
    sink: {
      async sendFlush(payload) {
        flushedC2.push(payload)
        return { ok: true, status: 'applied' }
      },
      async onOversizedGroupSplit(info) {
        alertsC2.push(info.group)
      },
    },
  })
  recorderC2.recordBatch([
    ...Array.from({ length: 200 }, (_, idx) => ({
      sql: 'DELETE FROM predictions WHERE id = ?',
      params: [idx + 1],
      d1Meta: { changes: 1, last_row_id: null },
    })),
    {
      sql: 'INSERT INTO learning_retention_releases_v1 (artifact_id, dataset_id, rows_deleted) VALUES (?, ?, changes())',
      params: ['art-201', 'predictions'],
      d1Meta: { changes: 1, last_row_id: 201 },
    },
  ])
  await recorderC2.finishInvocation()

  assert.equal(flushedC2.length, 1, `single 201-entry batch under 2 MiB must flush as 1 intact chunk, got ${flushedC2.length}`)
  assert.equal(flushedC2[0].entries.length, 201)
  assert.equal(flushedC2[0].entries[199].group, flushedC2[0].entries[200].group)
  assert.ok(
    flushedC2[0].entries[200].type !== 'row_image' &&
      flushedC2[0].entries[200].sql.includes('learning_retention_releases_v1'),
  )
  assert.equal(alertsC2.length, 0)

  // (D) Single group itself exceeds maxBufferBytes -> splits mid-group AND emits warning + sink onAlert!
  const alertsD: Array<{ event: string; summary: string }> = []
  const warnsD: string[] = []
  const sentBodiesD: LearningMirrorFlushPayload[] = []
  const kvD = createFakeKv({})
  const opsDbD = createFakeOpsD1()
  const sinkD = createWorkerHttpMirrorSink({
    env: {
      KV: kvD.kv,
      OPS_DB: opsDbD.db,
      ML_CONTROLLER_URL: 'https://controller.example',
      PG_MIRROR_HMAC_KEY: 'test-hmac-secret',
    },
    source: 'worker',
    logger: { warn: (m) => { warnsD.push(m) }, error: () => {} },
    onAlert: (event, summary) => { alertsD.push({ event, summary }) },
    fetchImpl: (async (_url, init) => {
      sentBodiesD.push(JSON.parse(String(init?.body ?? '{}')) as LearningMirrorFlushPayload)
      return new Response(JSON.stringify({ status: 'applied' }), { status: 200 })
    }) as typeof fetch,
  })
  const recorderD = new LearningMirrorRecorder({
    source: 'worker',
    maxBufferEntries: 200,
    maxBufferBytes: 900,
    logger: { warn: (m) => { warnsD.push(m) }, error: () => {} },
    sink: sinkD,
  })
  recorderD.recordBatch(
    Array.from({ length: 5 }, (_, idx) => ({
      sql: 'INSERT INTO predictions (id, stock_id) VALUES (?, ?)',
      params: [idx + 1, 'p'.repeat(180)],
      d1Meta: { changes: 1, last_row_id: idx + 1 },
    })),
  )
  await recorderD.finishInvocation()

  assert.ok(sentBodiesD.length >= 2, `5-entry single group exceeding maxBufferBytes must split into >=2 chunks, got ${sentBodiesD.length}`)
  assert.equal(
    sentBodiesD.reduce((sum, p) => sum + p.entries.length, 0),
    5,
    'all 5 entries of oversized byte-split group must still be delivered in order',
  )
  assert.ok(
    warnsD.some((w) => w.includes('batch_group_split_exceeded_cap') && w.includes('entry_count=5')),
    `expected batch_group_split_exceeded_cap warning, got ${JSON.stringify(warnsD)}`,
  )
  assert.ok(
    alertsD.some((a) => a.event === 'batch_group_split_exceeded_cap' && a.summary.includes('entry_count=5')),
    `expected batch_group_split_exceeded_cap onAlert, got ${JSON.stringify(alertsD)}`,
  )
})

// ── 49. Card #961 #3: row_image meta.changes vs returned row count mismatch writes table_dirty + alert ──

test('Card #961 #3: row_image meta.changes !== RETURNING row count writes table_dirty and emits alert across run/all/batch', async () => {
  const alerts: Array<{ event: string; summary: string }> = []
  const warns: string[] = []
  const opsDb = createFakeOpsD1()
  const kv = createFakeKv({})
  const sink = createWorkerHttpMirrorSink({
    env: {
      KV: kv.kv,
      OPS_DB: opsDb.db,
      ML_CONTROLLER_URL: 'https://controller.example',
      PG_MIRROR_HMAC_KEY: 'test-hmac-secret',
    },
    source: 'worker',
    logger: { warn: (m) => { warns.push(m) }, error: () => {} },
    onAlert: (event, summary) => { alerts.push({ event, summary }) },
    fetchImpl: (async () => new Response(JSON.stringify({ status: 'applied' }), { status: 200 })) as typeof fetch,
  })
  const recorder = new LearningMirrorRecorder({
    source: 'worker',
    logger: { warn: (m) => { warns.push(m) }, error: () => {} },
    sink,
  })

  let scriptedChanges = 3
  let scriptedRows: Record<string, unknown>[] = [{ decision_id: 'd1', date: '2026-12-20', evaluable: 1 }]
  const mockDb = {
    prepare(_sql: string) {
      const makeStmt = (): D1PreparedStatement => ({
        bind() { return makeStmt() },
        async run<T>() {
          return {
            success: true,
            results: scriptedRows as unknown as T[],
            meta: { changes: scriptedChanges, last_row_id: 0 },
          } as D1Result<T>
        },
        async all<T>() {
          return {
            success: true,
            results: scriptedRows as unknown as T[],
            meta: { changes: scriptedChanges, last_row_id: 0 },
          } as D1Result<T>
        },
        async first<T>() { return null as T | null },
        async raw<T>() { return [] as T[] },
      } as unknown as D1PreparedStatement)
      return makeStmt()
    },
    async batch<T>(stmts: D1PreparedStatement[]): Promise<D1Result<T>[]> {
      const out: D1Result<T>[] = []
      for (const s of stmts) out.push(await s.run<T>())
      return out
    },
  } as unknown as D1Database

  const spec = {
    op: 'update' as const,
    table: 'strategy_decision_log',
    pk: ['decision_id'],
    columns: ['evaluable'],
    extraReturningColumns: ['date'],
  }

  try {
    const mirrorDb = createLearningMirrorD1(mockDb, recorder)

    // 1) Mismatch on .run(): meta.changes=3 vs results.length=1 -> table_dirty + alert!
    await markRowImageStatement(
      mirrorDb.prepare('UPDATE strategy_decision_log SET evaluable=? WHERE decision_id=?').bind(1, 'd1'),
      spec,
    ).run()

    // 2) Mismatch on .all(): meta.changes=2 vs results.length=1 -> table_dirty + alert!
    scriptedChanges = 2
    await markRowImageStatement(
      mirrorDb.prepare('UPDATE strategy_decision_log SET evaluable=? WHERE decision_id=?').bind(1, 'd1'),
      spec,
    ).all()

    // 3) Mismatch on .batch(): meta.changes=4 vs results.length=1 -> table_dirty + alert!
    scriptedChanges = 4
    await mirrorDb.batch([
      markRowImageStatement(
        mirrorDb.prepare('UPDATE strategy_decision_log SET evaluable=? WHERE decision_id=?').bind(1, 'd1'),
        spec,
      ),
    ])

    // 4) Control: matching meta.changes=1 === results.length=1 -> ZERO extra alerts/table_dirty!
    scriptedChanges = 1
    await markRowImageStatement(
      mirrorDb.prepare('UPDATE strategy_decision_log SET evaluable=? WHERE decision_id=?').bind(1, 'd1'),
      spec,
    ).run()

    await recorder.finishInvocation()

    const dirtyRows = [...opsDb.outboxRows.values()].filter(
      (r) => r.kind === 'table_dirty' && r.flush_id.startsWith('rowimg_mismatch:'),
    )
    assert.equal(dirtyRows.length, 3, `expected 3 table_dirty rows for run/all/batch mismatches, got ${dirtyRows.length}`)
    for (const row of dirtyRows) {
      assert.equal(row.error_class, 'unmirrored_context')
      assert.deepEqual(JSON.parse(row.tables_json), ['strategy_decision_log'])
    }
    const mismatchAlerts = alerts.filter((a) => a.event === 'row_image_changes_mismatch')
    assert.equal(mismatchAlerts.length, 3, `expected 3 row_image_changes_mismatch alerts, got ${mismatchAlerts.length}`)
    assert.ok(mismatchAlerts[0].summary.includes('d1_changes=3 returned_rows=1'))
    assert.ok(mismatchAlerts[1].summary.includes('d1_changes=2 returned_rows=1'))
    assert.ok(mismatchAlerts[2].summary.includes('d1_changes=4 returned_rows=1'))
    assert.ok(warns.some((w) => w.includes('row_image_changes_mismatch') && w.includes('d1_changes=3')))
  } finally {
    await recorder.finishInvocation()
  }
})

// ── 50. Card #961 #4: strategy_decision_log row_image UPDATE returns `date` (for outbox replay) while dual-write OFF is byte-identical ──

test('Card #961 #4: strategy_decision_log row_image UPDATE includes date in RETURNING without adding date to UPDATE columns, and dual-write OFF is byte-identical', async () => {
  const rawSqlite = new DatabaseSync(':memory:')
  rawSqlite.exec(`
    CREATE TABLE strategy_decision_log (
      decision_id TEXT PRIMARY KEY,
      date TEXT NOT NULL,
      symbol TEXT NOT NULL,
      strategy_id TEXT NOT NULL,
      strategy_version TEXT NOT NULL,
      evaluable INTEGER,
      evaluability_status TEXT,
      unavailable_reason TEXT,
      evaluation_contract_version TEXT,
      matched INTEGER,
      match_score REAL,
      reason_code TEXT,
      evidence_json TEXT
    );
    INSERT INTO strategy_decision_log
      (decision_id, date, symbol, strategy_id, strategy_version, evaluable, evaluability_status, evaluation_contract_version, matched, reason_code, evidence_json)
    VALUES
      ('dec-961', '2026-12-20', '2330', 's0193', 'v1', 0, 'UNKNOWN_LEGACY', 'legacy', 0, 'legacy', '{}');
  `)
  const baseD1 = createSqliteD1(rawSqlite)

  const updateSql = `UPDATE strategy_decision_log SET evaluable=?, evaluability_status=?, unavailable_reason=?, evaluation_contract_version='strategy-evaluation-v2', matched=?, match_score=?, reason_code=?, evidence_json=json_patch(CASE WHEN json_valid(evidence_json) THEN evidence_json ELSE '{}' END, ?) WHERE date=? AND symbol=? AND strategy_id=? AND strategy_version=?`
  const updateSpec = {
    op: 'update' as const,
    table: 'strategy_decision_log',
    pk: ['decision_id'],
    columns: [
      'evaluable', 'evaluability_status', 'unavailable_reason',
      'evaluation_contract_version', 'matched', 'match_score', 'reason_code', 'evidence_json',
    ],
    extraReturningColumns: ['date'],
  }

  // 1) Dual-write OFF: exact byte-for-byte SQL sent to D1 (zero RETURNING, zero extraReturningColumns effect)
  const offSeenSql: string[] = []
  const spyOffDb = new Proxy(baseD1, {
    get(target, prop) {
      if (prop === 'prepare') {
        return (sql: string) => {
          offSeenSql.push(sql)
          return target.prepare(sql)
        }
      }
      const v = Reflect.get(target, prop, target)
      return typeof v === 'function' ? v.bind(target) : v
    },
  })
  const kvOff = createFakeKv({ [LEARNING_ROUTING_KV_KEY]: JSON.stringify({ mode: 'd1_only' }) })
  await withWorkerLearningMirror(
    { KV: kvOff.kv, LEARNING_DB: spyOffDb as unknown as D1Database, MULTI_D1_ACTIVE_DOMAINS: 'learning', MULTI_D1_STRICT: 'true' },
    null,
    async (env) => {
      await markRowImageStatement(
        env.LEARNING_DB!.prepare(updateSql).bind(1, 'EVALUABLE', null, 1, 0.91, 'strategy_spec_matched', '{"off":true}', '2026-12-20', '2330', 's0193', 'v1'),
        updateSpec,
      ).run()
    },
  )
  assert.deepEqual(offSeenSql, [updateSql], 'dual-write OFF must send byte-for-byte identical SQL to D1')

  // 2) Dual-write ON: RETURNING includes "date", row_image row captures date='2026-12-20', columns excludes 'date'
  const flushed: LearningMirrorFlushPayload[] = []
  const recorder = new LearningMirrorRecorder({
    source: 'worker',
    sink: {
      async sendFlush(payload) {
        flushed.push(payload)
        return { ok: true, status: 'applied' }
      },
    },
  })
  try {
    const mirrorDb = createLearningMirrorD1(baseD1 as unknown as D1Database, recorder)
    const batchRes = await mirrorDb.batch([
      markRowImageStatement(
        mirrorDb.prepare(updateSql).bind(1, 'EVALUABLE', null, 1, 0.95, 'strategy_spec_matched', '{"on":true}', '2026-12-20', '2330', 's0193', 'v1'),
        updateSpec,
      ),
    ])
    assert.equal(batchRes[0].meta.changes, 1)
    assert.deepEqual(batchRes[0].results, [])
    await recorder.finishInvocation()

    const ri = flushed
      .flatMap((p) => p.entries)
      .filter((e): e is LearningMirrorRowImageEntry => e.type === 'row_image')
    assert.equal(ri.length, 1)
    assert.equal(ri[0].op, 'update')
    assert.equal(ri[0].table, 'strategy_decision_log')
    assert.equal(ri[0].rows.length, 1)
    assert.equal(ri[0].rows[0].decision_id, 'dec-961')
    assert.equal(ri[0].rows[0].date, '2026-12-20', 'strategy_decision_log row_image UPDATE MUST capture date for outbox replay')
    assert.equal(ri[0].columns.includes('date'), false, 'extraReturningColumns must NOT add date into PG UPDATE SET columns')
  } finally {
    await recorder.finishInvocation()
    rawSqlite.close()
  }
})

test('Card #1044 SA #1: learningMirrorRecorder outbox writer stays pinned to OPS D1 when ops routes to pg_only', async () => {
  const opsSqlite = new DatabaseSync(':memory:')
  const migrationSql = fs.readFileSync(
    path.resolve(path.dirname(new URL(import.meta.url).pathname), '../../domain-migrations/ops/0036_pg_mirror_outbox.sql'),
    'utf8',
  )
  opsSqlite.exec(migrationSql)
  const opsD1 = createSqliteD1(opsSqlite)
  const kvStore = new Map<string, string>([
    ['db:routing:strict', 'true'],
    ['db:routing:v1:core', JSON.stringify({ mode: 'd1_only' })],
    ['db:routing:v1:market', JSON.stringify({ mode: 'd1_only' })],
    ['db:routing:v1:learning', JSON.stringify({ mode: 'dual_write_read_d1' })],
    ['db:routing:v1:ops', JSON.stringify({ mode: 'pg_only' })],
    ['db:routing:v1:execution', JSON.stringify({ mode: 'd1_only' })],
    ['db:routing:v1:paper', JSON.stringify({ mode: 'd1_only' })],
    ['db:routing:v1:research', JSON.stringify({ mode: 'd1_only' })],
  ])
  const kv = {
    get: async (k: string) => kvStore.get(k) ?? null,
    put: async (k: string, v: string) => { kvStore.set(k, v) },
    delete: async (k: string) => { kvStore.delete(k) },
  } as unknown as KVNamespace
  let pgOpens = 0
  const env: any = {
    KV: kv,
    OPS_DB: opsD1,
    HYPERDRIVE: { connectionString: 'postgres://unused:unused@127.0.0.1:5432/unused' },
    MULTI_D1_ACTIVE_DOMAINS: 'ops,learning',
    MULTI_D1_STRICT: 'true',
    ML_CONTROLLER_URL: 'https://controller.invalid',
    PG_MIRROR_HMAC_KEY: 'test-key-sa1-outbox-d1-pin',
  }
  try {
    await runWithDbRouting(
      env,
      'test:sa1-mirror-outbox',
      async () => {
        assert.notEqual(databaseForDataDomain(env, 'ops'), opsD1)
        const sink = createWorkerHttpMirrorSink({
          env,
          source: 'worker',
          fetchImpl: async () => new Response('down', { status: 503 }),
          retryDelayMs: 0,
          sleep: async () => {},
          breaker: new MirrorCircuitBreaker(3, 60_000),
          logger: { warn: () => {}, error: () => {} },
        })
        const res = await sink.sendFlush(
          {
            flush_id: 'flush:worker:20261230:sa1pin01',
            source: 'worker',
            entries: [{ seq: 1, group: 0, type: 'sql', sql: 'INSERT INTO predictions (id) VALUES (?)', params: [1], d1_meta: { changes: 1, last_row_id: 1 } }],
          },
          { tables: ['predictions'], useBudgetMarker: false },
        )
        assert.equal(res.ok, false)
      },
      {
        clientFactory: async () => {
          pgOpens += 1
          throw new Error('PG must NEVER be opened for pg_mirror_outbox_v1 writes')
        },
      },
    )
    assert.equal(pgOpens, 0, 'ops=pg_only must NEVER open a PG connection when writing pg_mirror_outbox_v1')
    const rows = opsSqlite.prepare('SELECT flush_id, state, error_class FROM pg_mirror_outbox_v1').all() as any[]
    assert.equal(rows.length, 1)
    assert.equal(rows[0].flush_id, 'flush:worker:20261230:sa1pin01')
    assert.equal(rows[0].state, 'pending')
  } finally {
    opsSqlite.close()
  }
})
