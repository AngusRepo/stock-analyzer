import assert from 'node:assert/strict'
import { after, before, test } from 'node:test'
import { resetJwksCache } from './auth'
import {
  ALLOWED_MONITORING_KV_KEYS,
  isAllowedMonitoringKvKey,
  KvAllowlistViolation,
  readOnlyEnv,
  type MonitoringEnv,
} from './env'
import { createMonitoringHandler, STATE_TTL_S, V6_ROUTES } from './index'
import { accessHeaders, accessKeys, TEST_AUD, TEST_TEAM, TEST_TOKEN } from './monitoringAuth.testSupport'
import { insertRows, startFixture, tableScans, tempSorts, type Fixture } from './monitoringFixture.testSupport'
import {
  OUTBOX_ACTIVE_COUNTS_SQL,
  OUTBOX_OLDEST_PENDING_SQL,
  parseParitySummary,
  parseRoutingValue,
  PG_MIRROR_PARITY_DAILY_FRESHNESS_MS,
  PG_MIRROR_PARITY_DAILY_KEY,
  PG_MIRROR_PARITY_WEEKLY_FRESHNESS_MS,
  PG_MIRROR_PARITY_WEEKLY_KEY,
  PG_MIRROR_ROUTING_LEARNING_KEY,
  pgMirrorLearningReport,
} from './pgMirror'
import { ReadLedger, type ExecutedQuery } from './readOnlyD1'

// Exact 0035_pg_mirror_outbox.sql DDL from #748 (SPEC §3.6 / SA F9 & F10).
const OUTBOX_0035_DDL = [
  `CREATE TABLE IF NOT EXISTS pg_mirror_outbox_v1 (
    flush_id TEXT PRIMARY KEY,
    domain TEXT NOT NULL CHECK (domain = 'learning'),
    source TEXT NOT NULL,
    kind TEXT NOT NULL CHECK (kind IN ('payload', 'table_dirty', 'key_dirty')),
    tables_json TEXT NOT NULL,
    keys_json TEXT,
    entry_count INTEGER NOT NULL,
    payload_parts INTEGER NOT NULL DEFAULT 0,
    payload_mac TEXT,
    error_class TEXT NOT NULL,
    state TEXT NOT NULL DEFAULT 'pending' CHECK (
      state IN ('pending', 'applied', 'reconciled', 'poison', 'dirty_recorded', 'quarantined_unknown_table')
    ),
    attempts INTEGER NOT NULL DEFAULT 0,
    created_at TEXT NOT NULL,
    last_attempt_at TEXT,
    resolved_at TEXT
  )`,
  `CREATE INDEX IF NOT EXISTS idx_pg_mirror_outbox_v1_state_created ON pg_mirror_outbox_v1(state, created_at)`,
]

const NOW = Date.parse('2026-12-30T12:00:00.000Z')

function validParitySummary(overrides: Record<string, unknown> = {}) {
  const mode = (overrides.mode as string | undefined) ?? 'daily'
  return {
    schema_version: 1,
    mode,
    run_id: `parity-${mode}-2026-12-30`,
    run_date: '2026-12-30',
    finished_at: new Date(NOW - 2 * 3600_000).toISOString(),
    status: 'ok',
    error_class: null,
    tables_checked: 24,
    tables_skipped: 0,
    tables_with_diff: 0,
    diff_count: 0,
    reconcile_enqueued: 0,
    rows_read: 18420,
    diff_tables: [],
    diff_tables_truncated: 0,
    skipped_tables: [],
    skipped_tables_truncated: 0,
    weekly_diff_direction: null,
    ...overrides,
  }
}

let fx: Fixture
const queries: ExecutedQuery[] = []
let call: (kvOverrides?: Record<string, string | null>, nowMs?: number) => Promise<{ status: number; body: any }>
let kvStore: Record<string, string> = {}

before(async () => {
  fx = await startFixture()
  const keys = await accessKeys()
  const handler = createMonitoringHandler({
    now: () => NOW,
    fetch: keys.fetcher,
    cache: null,
    onQuery: (query) => queries.push(query),
  })
  call = async (kvOverrides, nowMs = NOW) => {
    const customHandler = nowMs === NOW
      ? handler
      : createMonitoringHandler({
        now: () => nowMs,
        fetch: keys.fetcher,
        cache: null,
        onQuery: (query) => queries.push(query),
      })
    const activeStore: Record<string, string> = { ...kvStore }
    if (kvOverrides) {
      for (const [k, v] of Object.entries(kvOverrides)) {
        if (v === null) delete activeStore[k]
        else activeStore[k] = v
      }
    }
    const kv = {
      get: async (key: string, type?: string) => {
        const val = activeStore[key] ?? null
        if (val == null) return null
        return type === 'json' ? JSON.parse(val) : val
      },
    } as unknown as KVNamespace
    const env = {
      ...fx.env,
      KV: kv,
      ACCESS_TEAM_DOMAIN: TEST_TEAM,
      ACCESS_AUD: TEST_AUD,
      MONITORING_READ_TOKEN: TEST_TOKEN,
    } as MonitoringEnv
    const response = await customHandler(
      new Request('https://monitoring.test/v1/pg-mirror/learning', { headers: await accessHeaders(keys, nowMs) }),
      env,
    )
    return { status: response.status, body: await response.json() }
  }
})

after(async () => {
  await fx?.mf.dispose()
})

test('env.ts KV allowlist permits only least-privilege monitoring keys and rejects others', async () => {
  for (const key of [
    PG_MIRROR_ROUTING_LEARNING_KEY,
    PG_MIRROR_PARITY_DAILY_KEY,
    PG_MIRROR_PARITY_WEEKLY_KEY,
    'trading:config',
    'expected-return:serving-state:v1',
    'db:routing:strict',
    'db:routing:v1:core',
    'db:routing:v1:market',
    'db:routing:v1:ops',
    'db:routing:v1:execution',
    'db:routing:v1:paper',
    'db:routing:v1:research',
    'holiday:2026-12-30',
    'market:twse_adhoc_closure_check:v1:2026-12-30',
    'market:twse_holiday_schedule:v2:2026',
  ]) {
    assert.equal(isAllowedMonitoringKvKey(key), true, `expected allowlisted: ${key}`)
  }
  assert.ok(ALLOWED_MONITORING_KV_KEYS.has(PG_MIRROR_ROUTING_LEARNING_KEY))
  assert.ok(ALLOWED_MONITORING_KV_KEYS.has('db:routing:v1:execution'))
  assert.ok(ALLOWED_MONITORING_KV_KEYS.has(PG_MIRROR_PARITY_DAILY_KEY))
  assert.ok(ALLOWED_MONITORING_KV_KEYS.has(PG_MIRROR_PARITY_WEEKLY_KEY))

  for (const denied of [
    'pg_mirror:lost:2026-12-30',
    'pg_mirror:parity:v1:secret',
    'db:routing:v1:unknown',
    'trading:risk_config',
    'paper:cooldown:2330',
    'admin:token',
    '',
  ]) {
    assert.equal(isAllowedMonitoringKvKey(denied), false, `expected denied: ${denied}`)
  }

  const ro = readOnlyEnv(
    { KV: { get: async (k: string) => `val:${k}`, put: async () => {}, delete: async () => {} } } as unknown as MonitoringEnv,
    new ReadLedger(),
  )
  assert.equal(await ro.KV.get(PG_MIRROR_ROUTING_LEARNING_KEY), `val:${PG_MIRROR_ROUTING_LEARNING_KEY}`)
  assert.equal(await ro.KV.get('db:routing:v1:execution'), 'val:db:routing:v1:execution')
  assert.equal(await ro.KV.get(PG_MIRROR_PARITY_DAILY_KEY), `val:${PG_MIRROR_PARITY_DAILY_KEY}`)
  assert.equal(await ro.KV.get(PG_MIRROR_PARITY_WEEKLY_KEY), `val:${PG_MIRROR_PARITY_WEEKLY_KEY}`)
  assert.equal('put' in ro.KV, false, 'readOnlyEnv must not expose KV.put')
  assert.equal('delete' in ro.KV, false, 'readOnlyEnv must not expose KV.delete')
  assert.throws(() => ro.KV.get('pg_mirror:lost:abc'), KvAllowlistViolation)
  assert.throws(() => ro.KV.get('trading:risk_config'), KvAllowlistViolation)
})

test('route registration and auth enforcement on /v1/pg-mirror/learning', async () => {
  assert.equal(V6_ROUTES['/v1/pg-mirror/learning'].ttl, STATE_TTL_S)
  resetJwksCache()
  const keys = await accessKeys()
  const handler = createMonitoringHandler({ now: () => NOW, fetch: keys.fetcher, cache: null })
  const env = {
    ...fx.env,
    ACCESS_TEAM_DOMAIN: TEST_TEAM,
    ACCESS_AUD: TEST_AUD,
    MONITORING_READ_TOKEN: TEST_TOKEN,
  } as MonitoringEnv
  assert.equal((await handler(new Request('https://monitoring.test/v1/pg-mirror/learning', { method: 'POST' }), env)).status, 405)
  assert.equal((await handler(new Request('https://monitoring.test/v1/pg-mirror/learning', {
    headers: { authorization: `Bearer ${TEST_TOKEN}` },
  }), env)).status, 403)
  const headers = await accessHeaders(keys, NOW)
  assert.equal((await handler(new Request('https://monitoring.test/v1/pg-mirror/learning', {
    headers: { 'cf-access-jwt-assertion': headers.get('cf-access-jwt-assertion')! },
  }), env)).status, 401)
  resetJwksCache()
})

test('before 0035 migration (no such table: pg_mirror_outbox_v1): returns HTTP 200 not_enabled, never 500', async () => {
  const { status, body } = await call({})
  assert.equal(status, 200)
  assert.equal(body.domain, 'learning')
  assert.equal(body.enabled, false)
  assert.equal(body.status, 'not_enabled')
  assert.equal(body.outbox.status, 'not_enabled')
  assert.equal(body.outbox.table_present, false)
  assert.equal(body.outbox.reason, 'table_not_created')
  assert.equal(body.outbox.pending, 0)
  assert.equal(body.outbox.poison, 0)
  assert.equal(body.outbox.quarantined_unknown_table, 0)
  assert.equal(body.outbox.oldest_pending_at, null)
  assert.equal(body.outbox.oldest_pending_age_min, null)
  assert.equal(body.routing.mode, 'd1_only')
  assert.equal(body.routing.status, 'not_enabled')
  assert.equal(body.routing.configured, false)
  assert.equal(body.parity.daily.state, 'unknown')
  assert.equal(body.parity.daily.reason, 'missing')
  assert.equal(body.parity.weekly.state, 'unknown')
  assert.equal(body.parity.weekly.reason, 'missing')
})

test('after 0035 DDL: indexed outbox counts, kinds, oldest_pending_age_min, and EXPLAIN 0-SCAN / 0-TEMP-B-TREE', async () => {
  for (const stmt of OUTBOX_0035_DDL) {
    await fx.raw.OPS_DB.prepare(stmt).run()
  }

  // Seed 400 resolved historical rows (applied/reconciled/dirty_recorded) that MUST NOT be scanned.
  const historical = Array.from({ length: 400 }, (_, i) => ({
    flush_id: `hist-${i}`,
    domain: 'learning',
    source: 'worker',
    kind: i % 3 === 0 ? 'table_dirty' : 'payload',
    tables_json: '["predictions"]',
    keys_json: null,
    entry_count: 5,
    payload_parts: 1,
    payload_mac: 'mac',
    error_class: 'none',
    state: i % 3 === 0 ? 'applied' : i % 3 === 1 ? 'reconciled' : 'dirty_recorded',
    attempts: 1,
    created_at: '2026-12-20 01:00:00',
    last_attempt_at: '2026-12-20 01:01:00',
    resolved_at: '2026-12-20 01:01:00',
  }))
  await insertRows(fx.raw.OPS_DB, 'pg_mirror_outbox_v1', historical)

  // Seed active backlog: 4 pending (2 payload, 1 table_dirty, 1 key_dirty), 1 poison (payload), 1 quarantined (table_dirty).
  // Oldest pending uses D1 'YYYY-MM-DD HH:MM:SS' format 45 minutes before NOW.
  await insertRows(fx.raw.OPS_DB, 'pg_mirror_outbox_v1', [
    {
      flush_id: 'pend-oldest',
      domain: 'learning',
      source: 'worker',
      kind: 'table_dirty',
      tables_json: '["predictions"]',
      entry_count: 1,
      payload_parts: 0,
      error_class: 'timeout',
      state: 'pending',
      attempts: 1,
      created_at: '2026-12-30 11:15:00',
    },
    {
      flush_id: 'pend-2',
      domain: 'learning',
      source: 'worker',
      kind: 'payload',
      tables_json: '["predictions"]',
      entry_count: 3,
      payload_parts: 1,
      error_class: 'http_503',
      state: 'pending',
      attempts: 0,
      created_at: '2026-12-30T11:30:00.000Z',
    },
    {
      flush_id: 'pend-3',
      domain: 'learning',
      source: 'worker',
      kind: 'payload',
      tables_json: '["model_ic_rolling"]',
      entry_count: 2,
      payload_parts: 1,
      error_class: 'http_503',
      state: 'pending',
      attempts: 0,
      created_at: '2026-12-30T11:45:00.000Z',
    },
    {
      flush_id: 'pend-4',
      domain: 'learning',
      source: 'worker',
      kind: 'key_dirty',
      tables_json: '["predictions"]',
      keys_json: '["k1"]',
      entry_count: 1,
      payload_parts: 0,
      error_class: 'mismatch',
      state: 'pending',
      attempts: 1,
      created_at: '2026-12-30T11:50:00.000Z',
    },
    {
      flush_id: 'poison-1',
      domain: 'learning',
      source: 'worker',
      kind: 'payload',
      tables_json: '["predictions"]',
      entry_count: 1,
      payload_parts: 1,
      error_class: 'max_attempts',
      state: 'poison',
      attempts: 10,
      created_at: '2026-12-30T10:00:00.000Z',
    },
    {
      flush_id: 'quar-1',
      domain: 'learning',
      source: 'worker',
      kind: 'table_dirty',
      tables_json: '["unknown_tbl"]',
      entry_count: 1,
      payload_parts: 0,
      error_class: 'unknown_table',
      state: 'quarantined_unknown_table',
      attempts: 1,
      created_at: '2026-12-30T09:00:00.000Z',
    },
  ])

  queries.length = 0
  const { status, body } = await call({
    [PG_MIRROR_ROUTING_LEARNING_KEY]: JSON.stringify({
      mode: 'dual_write_read_d1',
      updated_at: '2026-12-30T11:00:00Z',
      release_ref: 'a4685b2f1',
    }),
    [PG_MIRROR_PARITY_DAILY_KEY]: JSON.stringify(validParitySummary({ mode: 'daily', status: 'ok' })),
    [PG_MIRROR_PARITY_WEEKLY_KEY]: JSON.stringify(validParitySummary({
      mode: 'weekly',
      status: 'diff',
      tables_with_diff: 1,
      diff_count: 4,
      diff_tables: ['predictions'],
      weekly_diff_direction: 'pg_missing',
    })),
  })

  assert.equal(status, 200)
  assert.equal(body.enabled, true)
  assert.equal(body.status, 'alert')
  assert.equal(body.routing.mode, 'dual_write_read_d1')
  assert.equal(body.routing.status, 'dual_write_read_d1')
  assert.equal(body.routing.release_ref, 'a4685b2f1')
  assert.equal(body.routing.updated_at, '2026-12-30T11:00:00.000Z')

  assert.equal(body.outbox.table_present, true)
  assert.equal(body.outbox.status, 'alert')
  assert.equal(body.outbox.pending, 4)
  assert.equal(body.outbox.poison, 1)
  assert.equal(body.outbox.quarantined_unknown_table, 1)
  assert.deepEqual(body.outbox.pending_by_kind, { payload: 2, table_dirty: 1, key_dirty: 1 })
  assert.deepEqual(body.outbox.by_kind, { payload: 3, table_dirty: 2, key_dirty: 1 })
  assert.equal(body.outbox.oldest_pending_at, '2026-12-30T11:15:00.000Z')
  assert.equal(body.outbox.oldest_pending_age_min, 45)

  assert.equal(body.parity.daily.state, 'ok')
  assert.equal(body.parity.daily.tables_checked, 24)
  assert.equal(body.parity.daily.age_hours, 2)
  assert.equal(body.parity.weekly.state, 'diff')
  assert.equal(body.parity.weekly.diff_count, 4)
  assert.deepEqual(body.parity.weekly.diff_tables, ['predictions'])
  assert.equal(body.parity.weekly.weekly_diff_direction, 'pg_missing')

  // Verify EXPLAIN QUERY PLAN: 0 SCAN and 0 TEMP B-TREE for every executed query!
  assert.equal(queries.length, 2, `expected 2 outbox queries, got ${queries.length}`)
  for (const q of queries) {
    assert.deepEqual(await tableScans(fx.raw.OPS_DB, q), [], `SCAN detected in: ${q.sql}`)
    assert.deepEqual(await tempSorts(fx.raw.OPS_DB, q), [], `TEMP B-TREE detected in: ${q.sql}`)
  }
  // Also explicitly verify the exported SQL constants directly on workerd SQLite.
  for (const sql of [OUTBOX_ACTIVE_COUNTS_SQL, OUTBOX_OLDEST_PENDING_SQL]) {
    const plan = (await fx.raw.OPS_DB.prepare(`EXPLAIN QUERY PLAN ${sql}`).all<{ detail: string }>()).results ?? []
    assert.ok(plan.length > 0)
    assert.equal(plan.some((r) => /^SCAN \w+/.test(r.detail)), false, `unexpected SCAN: ${JSON.stringify(plan)}`)
    assert.equal(plan.some((r) => /idx_pg_mirror_outbox_v1_state_created/.test(r.detail)), true, `expected index use: ${JSON.stringify(plan)}`)
  }
  // Confirm we never scanned the 400 resolved rows!
  assert.ok(body.rows_read < 50, `expected indexed rows_read < 50 (not 400+ full scan), got ${body.rows_read}`)
})

test('routing KV parser: missing, d1_only, dual_write_read_d1, corrupt JSON, unsupported mode, and KV read failure', async () => {
  assert.deepEqual(parseRoutingValue(null), {
    key: PG_MIRROR_ROUTING_LEARNING_KEY,
    mode: 'd1_only',
    status: 'not_enabled',
    configured: false,
    updated_at: null,
    release_ref: null,
    reason: 'missing',
  })

  const d1Only = parseRoutingValue(JSON.stringify({ mode: 'd1_only', updated_at: '2026-12-29T12:00:00Z', release_ref: 'deadbeef' }))
  assert.equal(d1Only.mode, 'd1_only')
  assert.equal(d1Only.status, 'd1_only')
  assert.equal(d1Only.configured, true)
  assert.equal(d1Only.release_ref, 'deadbeef')

  // Unsafe release_ref is stripped to null, never echoed
  const fakeUri = ['postgres', '://', 'synthetic-user', ':', 'synthetic-val', '@example.invalid/db'].join('')
  const badRef = parseRoutingValue(JSON.stringify({ mode: 'dual_write_read_d1', release_ref: fakeUri }))
  assert.equal(badRef.mode, 'dual_write_read_d1')
  assert.equal(badRef.release_ref, null)

  // Corrupt or unsupported modes fail closed to unknown
  for (const [label, raw, expectedReason] of [
    ['corrupt json', '{broken', 'invalid_json'],
    ['array', '["dual_write_read_d1"]', 'invalid_shape'],
    ['stage2 unsupported', JSON.stringify({ mode: 'dual_write_read_pg' }), 'invalid_mode'],
    ['pg_only unsupported', JSON.stringify({ mode: 'pg_only' }), 'invalid_mode'],
    ['empty mode', JSON.stringify({ mode: '' }), 'invalid_mode'],
  ] as const) {
    const parsed = parseRoutingValue(raw)
    assert.equal(parsed.mode, 'unknown', label)
    assert.equal(parsed.status, 'unknown', label)
    assert.equal(parsed.reason, expectedReason, label)
  }

  // KV throw degrades gracefully to unknown without leaking raw error
  const report = await pgMirrorLearningReport({
    OPS_DB: fx.raw.OPS_DB,
    KV: { get: async () => { throw new Error(`synthetic-secret-12345 ${fakeUri}`) } } as unknown as KVNamespace,
  }, NOW)
  assert.equal(report.routing.status, 'unknown')
  assert.equal(report.routing.reason, 'kv_read_failed')
  assert.equal(report.parity.daily.state, 'unknown')
  assert.equal(report.parity.daily.reason, 'kv_read_failed')
  assert.equal(report.parity.weekly.state, 'unknown')
  assert.equal(report.parity.weekly.reason, 'kv_read_failed')
  const serialized = JSON.stringify(report)
  assert.equal(/synthetic-secret-12345|example\.invalid/i.test(serialized), false, 'must never leak raw error or URI')
})

test('parity KV fail-closed parser: schema v1, staleness boundaries (26h / 7d+6h), and invalid payloads -> unknown', () => {
  // Fresh boundaries pass
  const dailyFresh = parseParitySummary(
    JSON.stringify(validParitySummary({ mode: 'daily', finished_at: new Date(NOW - PG_MIRROR_PARITY_DAILY_FRESHNESS_MS + 60_000).toISOString() })),
    'daily',
    NOW,
  )
  assert.equal(dailyFresh.state, 'ok')

  const weeklyFresh = parseParitySummary(
    JSON.stringify(validParitySummary({ mode: 'weekly', finished_at: new Date(NOW - PG_MIRROR_PARITY_WEEKLY_FRESHNESS_MS + 60_000).toISOString() })),
    'weekly',
    NOW,
  )
  assert.equal(weeklyFresh.state, 'ok')

  // Stale boundaries fail closed to unknown
  const dailyStale = parseParitySummary(
    JSON.stringify(validParitySummary({ mode: 'daily', finished_at: new Date(NOW - PG_MIRROR_PARITY_DAILY_FRESHNESS_MS - 1_000).toISOString() })),
    'daily',
    NOW,
  )
  assert.equal(dailyStale.state, 'unknown')
  assert.equal(dailyStale.reason, 'stale')

  const weeklyStale = parseParitySummary(
    JSON.stringify(validParitySummary({ mode: 'weekly', finished_at: new Date(NOW - PG_MIRROR_PARITY_WEEKLY_FRESHNESS_MS - 1_000).toISOString() })),
    'weekly',
    NOW,
  )
  assert.equal(weeklyStale.state, 'unknown')
  assert.equal(weeklyStale.reason, 'stale')

  // All malformed / schema violation variants fail closed to unknown
  const badCases: Array<[string, string | null, 'daily' | 'weekly', string]> = [
    ['missing', null, 'daily', 'missing'],
    ['empty', '   ', 'daily', 'missing'],
    ['corrupt json', '{not-json', 'daily', 'invalid_json'],
    ['array', '[]', 'daily', 'invalid_shape'],
    ['wrong schema_version', JSON.stringify(validParitySummary({ schema_version: 2 })), 'daily', 'invalid_schema_version'],
    ['mode mismatch', JSON.stringify(validParitySummary({ mode: 'weekly' })), 'daily', 'mode_mismatch'],
    ['invalid status', JSON.stringify(validParitySummary({ status: 'passed' })), 'daily', 'invalid_status'],
    ['invalid run_id', JSON.stringify(validParitySummary({ run_id: 'bad run id with space!' })), 'daily', 'invalid_run_id'],
    ['invalid run_date', JSON.stringify(validParitySummary({ run_date: '2026-02-30' })), 'daily', 'invalid_run_date'],
    ['invalid finished_at', JSON.stringify(validParitySummary({ finished_at: 'not-a-date' })), 'daily', 'invalid_finished_at'],
    ['unsafe error_class', JSON.stringify(validParitySummary({ status: 'error', error_class: 'SELECT * FROM secret' })), 'daily', 'invalid_error_class'],
    ['negative count', JSON.stringify(validParitySummary({ diff_count: -1 })), 'daily', 'invalid_diff_count'],
    ['float count', JSON.stringify(validParitySummary({ tables_checked: 1.5 })), 'daily', 'invalid_tables_checked'],
    ['too many diff_tables', JSON.stringify(validParitySummary({ diff_tables: Array.from({ length: 21 }, (_, i) => `t_${i}`) })), 'daily', 'invalid_diff_tables'],
    ['unsafe diff_tables entry', JSON.stringify(validParitySummary({ diff_tables: ['DROP TABLE x;'] })), 'daily', 'invalid_diff_tables_entry'],
  ]
  for (const [label, raw, mode, expectedReason] of badCases) {
    const res = parseParitySummary(raw, mode, NOW)
    assert.equal(res.state, 'unknown', label)
    assert.equal(res.reason, expectedReason, label)
  }
})

test('healthy dual-write with 0 active outbox rows runs 1 query and reports status=ok', async () => {
  await fx.raw.OPS_DB.prepare(`DELETE FROM pg_mirror_outbox_v1 WHERE state IN ('pending', 'poison', 'quarantined_unknown_table')`).run()
  queries.length = 0
  const { status, body } = await call({
    [PG_MIRROR_ROUTING_LEARNING_KEY]: JSON.stringify({
      mode: 'dual_write_read_d1',
      updated_at: '2026-12-30T11:00:00Z',
      release_ref: 'a4685b2',
    }),
    [PG_MIRROR_PARITY_DAILY_KEY]: JSON.stringify(validParitySummary({ mode: 'daily', status: 'ok' })),
    [PG_MIRROR_PARITY_WEEKLY_KEY]: JSON.stringify(validParitySummary({ mode: 'weekly', status: 'ok' })),
  })
  assert.equal(status, 200)
  assert.equal(body.enabled, true)
  assert.equal(body.status, 'ok')
  assert.equal(body.outbox.status, 'ok')
  assert.equal(body.outbox.pending, 0)
  assert.equal(body.outbox.poison, 0)
  assert.equal(body.outbox.oldest_pending_at, null)
  assert.equal(body.outbox.oldest_pending_age_min, null)
  assert.equal(queries.length, 1, 'skip oldest-pending query when pending == 0')
})

test('Card #1044: pgMirror outbox monitoring stays pinned to OPS D1 through createMonitoringHandler across ops=pg_only, strict, KV unreadable, and d1_only', async () => {
  await fx.raw.OPS_DB.prepare(`DELETE FROM pg_mirror_outbox_v1`).run()
  await insertRows(fx.raw.OPS_DB, 'pg_mirror_outbox_v1', [{
    flush_id: 'f-d1-pin-1',
    domain: 'learning',
    source: 'worker',
    kind: 'payload',
    tables_json: '["predictions"]',
    keys_json: null,
    entry_count: 3,
    payload_parts: 1,
    payload_mac: 'mac1',
    error_class: 'none',
    state: 'pending',
    attempts: 1,
    created_at: '2026-12-30T11:30:00.000Z',
    last_attempt_at: '2026-12-30T11:31:00.000Z',
    resolved_at: null,
  }])

  const keys = await accessKeys()
  const baseKv: Record<string, string> = {
    [PG_MIRROR_ROUTING_LEARNING_KEY]: JSON.stringify({
      mode: 'dual_write_read_d1',
      updated_at: '2026-12-30T11:00:00Z',
      release_ref: 'a4685b2',
    }),
    [PG_MIRROR_PARITY_DAILY_KEY]: JSON.stringify(validParitySummary({ mode: 'daily', status: 'ok' })),
    [PG_MIRROR_PARITY_WEEKLY_KEY]: JSON.stringify(validParitySummary({ mode: 'weekly', status: 'ok' })),
  }

  for (const scenario of [
    {
      name: 'ops=pg_only',
      kvMap: { ...baseKv, 'db:routing:v1:ops': JSON.stringify({ mode: 'pg_only', updated_at: '2026-12-30T11:00:00Z' }) },
      kvThrows: false,
      strict: false,
    },
    {
      name: 'ops=pg_only+strict',
      kvMap: {
        ...baseKv,
        'db:routing:strict': 'true',
        'db:routing:v1:core': JSON.stringify({ mode: 'd1_only' }),
        'db:routing:v1:market': JSON.stringify({ mode: 'd1_only' }),
        'db:routing:v1:ops': JSON.stringify({ mode: 'pg_only' }),
        'db:routing:v1:execution': JSON.stringify({ mode: 'd1_only' }),
        'db:routing:v1:paper': JSON.stringify({ mode: 'd1_only' }),
        'db:routing:v1:research': JSON.stringify({ mode: 'd1_only' }),
      },
      kvThrows: false,
      strict: true,
    },
    {
      name: 'kv_unreadable',
      kvMap: {},
      kvThrows: true,
      strict: true,
    },
    {
      name: 'ops=d1_only',
      kvMap: { ...baseKv, 'db:routing:v1:ops': JSON.stringify({ mode: 'd1_only' }) },
      kvThrows: false,
      strict: false,
    },
  ]) {
    const scenarioQueries: ExecutedQuery[] = []
    let pgClientCreated = false
    const handler = createMonitoringHandler({
      now: () => NOW,
      fetch: keys.fetcher,
      cache: null,
      onQuery: (q) => scenarioQueries.push(q),
      pgClientFactory: () => {
        pgClientCreated = true
        throw new Error(`pgMirror MUST NOT open PG in scenario=${scenario.name}`)
      },
    })
    const kv = {
      get: async (key: string, type?: string) => {
        if (scenario.kvThrows) throw new Error('kv_outage')
        const val = scenario.kvMap[key] ?? null
        if (val == null) return null
        return type === 'json' ? JSON.parse(val) : val
      },
    } as unknown as KVNamespace
    const env = {
      ...fx.env,
      KV: kv,
      ACCESS_TEAM_DOMAIN: TEST_TEAM,
      ACCESS_AUD: TEST_AUD,
      MONITORING_READ_TOKEN: TEST_TOKEN,
      HYPERDRIVE_MONITORING: { connectionString: 'postgres://readonly@127.0.0.1:5432/unused' },
      ...(scenario.strict ? { DB_ROUTING_STRICT: 'true' } : {}),
    } as unknown as MonitoringEnv

    const resp = await handler(
      new Request('https://monitoring.test/v1/pg-mirror/learning', { headers: await accessHeaders(keys, NOW) }),
      env,
    )
    assert.equal(resp.status, 200, `scenario=${scenario.name} must return 200`)
    const body = await resp.json() as any
    assert.equal(pgClientCreated, false, `scenario=${scenario.name} must never open a PG client`)
    assert.equal(body.outbox.table_present, true, `scenario=${scenario.name} must read OPS D1 outbox table`)
    assert.equal(body.outbox.status, 'warn', `scenario=${scenario.name} outbox status must not degrade to unknown`)
    assert.equal(body.outbox.pending, 1, `scenario=${scenario.name} must see pending=1 from OPS D1`)
    assert.equal(body.outbox.oldest_pending_at, '2026-12-30T11:30:00.000Z')
    assert.equal(scenarioQueries.length, 2, `scenario=${scenario.name} ReadLedger must observe 2 D1 queries`)
  }
})
