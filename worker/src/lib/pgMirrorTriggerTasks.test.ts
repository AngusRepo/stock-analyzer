import assert from 'node:assert/strict'
import fs from 'node:fs'
import path from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import test from 'node:test'
import { fileURLToPath } from 'node:url'
import {
  buildPgMirrorLostKvKey,
  buildPgMirrorRequestHeaders,
  computePgMirrorPayloadMac,
  parsePgMirrorLostKvKey,
  parsePgMirrorLostValue,
  PG_MIRROR_FLUSH_ID_HEADER,
  PG_MIRROR_LOST_KEY_PREFIX,
  PG_MIRROR_SIG_HEADER,
  PG_MIRROR_TS_HEADER,
  serializePgMirrorLostValue,
  sha256Hex,
  signPgMirrorRequest,
  verifyPgMirrorPayloadMac,
  verifyPgMirrorRequest,
} from './pgMirrorSign'
import {
  drainKvLostMarkersToOutbox,
  isPgMirrorParityTerminalError,
  PG_MIRROR_PARITY_DAILY_MAX_ROWS_READ_TOTAL,
  PG_MIRROR_PARITY_MAX_ROWS_READ_TOTAL,
  PG_MIRROR_PARITY_WEEKLY_MAX_ROWS_READ_TOTAL,
  pgMirrorParityStateKvKey,
  resolvePgMirrorParityMaxRowsReadTotal,
  resolvePgMirrorParityMode,
  runPgMirrorCatchupTask,
  runPgMirrorParityTask,
  type PgMirrorParityContinuationRequest,
  type PgMirrorParityKvState,
} from './pgMirrorTriggerTasks'
import { logSchedulerResult } from './schedulerRunLogger'
import { runWithDbRouting } from './pgD1Adapter'
import { databaseForDataDomain } from './dataDomainRegistry'
import { processUpdateBatch } from './updateOrchestrator'

const WORKER_ROOT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '../..')

// Cross-language deterministic vector shared verbatim with Python
// ml-controller/tests/test_pg_mirror_outbox_catchup.py (SPEC §3.4 / §3.6).
const CROSS_LANG_KEY = 'test-hmac-key-vector-v1-0123456789abcdef'
const CROSS_LANG_FLUSH_ID = 'flush:worker:20261220:abc123'
const CROSS_LANG_TS = 1766188800
const CROSS_LANG_BODY =
  '{"trigger_id":"flush:worker:20261220:abc123","domain":"learning","kv_lost_converted":2}'
const CROSS_LANG_PARTS = [
  '{"entries":[{"seq":1,"sql":"INSERT INTO predictions VALUES (?)",',
  '"params":[42]}]}',
]
const EXPECTED_BODY_SHA256 =
  'f4363fb774a7b14e4d88bfbd7123dd762bda9288c75e3248624161b2213296ab'
const EXPECTED_REQ_SIG_HEADER =
  'v1=55ca241d16ff686b8aa09c21da190a20db689f2249258bc0a1d1a5bf35ce6696'
const EXPECTED_PAYLOAD_MAC =
  'v1=a9bea39d93dc820607be7d527d0aaf3404e05df2ff70e5e2ec29fbd8def76e6e'

class FakeKvNamespace {
  readonly store = new Map<string, string>()

  constructor(seedRouting = true) {
    if (seedRouting) {
      this.store.set('db:routing:v1:learning', JSON.stringify({ mode: 'dual_write_read_d1' }))
    }
  }

  async get(key: string): Promise<string | null> {
    return this.store.get(key) ?? null
  }

  async put(key: string, value: string): Promise<void> {
    this.store.set(key, value)
  }

  async delete(key: string): Promise<void> {
    this.store.delete(key)
  }

  async list(options?: { prefix?: string; limit?: number; cursor?: string }) {
    const prefix = options?.prefix ?? ''
    const all = [...this.store.keys()].filter((k) => k.startsWith(prefix)).sort()
    const offset = options?.cursor ? Number.parseInt(options.cursor, 10) : 0
    const limit = options?.limit ?? 1000
    const slice = all.slice(offset, offset + limit)
    const nextOffset = offset + slice.length
    const listComplete = nextOffset >= all.length
    return {
      keys: slice.map((name) => ({ name })),
      list_complete: listComplete,
      ...(listComplete ? {} : { cursor: String(nextOffset) }),
    }
  }
}

function createSqliteD1Wrapper(sqliteDb: DatabaseSync): D1Database {
  const wrapStmt = (sql: string, boundParams: unknown[] = []) => ({
    bind: (...params: unknown[]) => wrapStmt(sql, params),
    run: async () => {
      const info = sqliteDb.prepare(sql).run(...(boundParams as any[]))
      return { success: true, meta: { changes: Number(info.changes ?? 0) }, results: [] }
    },
    all: async () => {
      const rows = sqliteDb.prepare(sql).all(...(boundParams as any[]))
      return { success: true, results: rows }
    },
    first: async () => {
      const row = sqliteDb.prepare(sql).get(...(boundParams as any[]))
      return row ?? null
    },
  })
  return {
    prepare: (sql: string) => wrapStmt(sql),
  } as unknown as D1Database
}

function createOpsOutboxSqliteDb(): DatabaseSync {
  const db = new DatabaseSync(':memory:')
  const migrationSql = fs.readFileSync(
    path.join(WORKER_ROOT, 'domain-migrations/ops/0036_pg_mirror_outbox.sql'),
    'utf8',
  )
  db.exec(migrationSql)
  return db
}

test('pgMirrorSign: cross-language HMAC request signature & payload_mac match Python byte-for-byte', async () => {
  const bodyHash = await sha256Hex(CROSS_LANG_BODY)
  assert.equal(bodyHash, EXPECTED_BODY_SHA256)

  const signed = await signPgMirrorRequest({
    key: CROSS_LANG_KEY,
    flushId: CROSS_LANG_FLUSH_ID,
    body: CROSS_LANG_BODY,
    ts: CROSS_LANG_TS,
  })
  assert.equal(signed.headerValue, EXPECTED_REQ_SIG_HEADER)

  const verified = await verifyPgMirrorRequest({
    keys: [CROSS_LANG_KEY],
    headerValue: signed.headerValue,
    ts: signed.ts,
    flushId: CROSS_LANG_FLUSH_ID,
    body: CROSS_LANG_BODY,
    nowSeconds: CROSS_LANG_TS + 120,
  })
  assert.deepEqual(verified, { ok: true })

  // Key rotation: next key accepts signature generated by rotated key
  const verifiedRotated = await verifyPgMirrorRequest({
    keys: ['different-current-key-example', CROSS_LANG_KEY],
    headerValue: signed.headerValue,
    ts: signed.ts,
    flushId: CROSS_LANG_FLUSH_ID,
    body: CROSS_LANG_BODY,
    nowSeconds: CROSS_LANG_TS,
  })
  assert.deepEqual(verifiedRotated, { ok: true })

  // Window check: > 300s rejected
  const expired = await verifyPgMirrorRequest({
    keys: [CROSS_LANG_KEY],
    headerValue: signed.headerValue,
    ts: signed.ts,
    flushId: CROSS_LANG_FLUSH_ID,
    body: CROSS_LANG_BODY,
    nowSeconds: CROSS_LANG_TS + 301,
  })
  assert.equal(expired.ok, false)
  assert.equal(expired.reason, 'ts_out_of_window')

  // Tampered body rejected
  const tampered = await verifyPgMirrorRequest({
    keys: [CROSS_LANG_KEY],
    headerValue: signed.headerValue,
    ts: signed.ts,
    flushId: CROSS_LANG_FLUSH_ID,
    body: `${CROSS_LANG_BODY} `,
    nowSeconds: CROSS_LANG_TS,
  })
  assert.equal(tampered.ok, false)
  assert.equal(tampered.reason, 'sig_mismatch')

  // Missing key fail-closed
  const missingKey = await verifyPgMirrorRequest({
    keys: [],
    headerValue: signed.headerValue,
    ts: signed.ts,
    flushId: CROSS_LANG_FLUSH_ID,
    body: CROSS_LANG_BODY,
    nowSeconds: CROSS_LANG_TS,
  })
  assert.equal(missingKey.ok, false)
  assert.equal(missingKey.reason, 'hmac_key_not_configured')

  // Key trimming parity with S1-3 mac.py (F6): trailing newline/spaces produce identical MAC/sig
  const signedTrimmed = await signPgMirrorRequest({
    key: `  ${CROSS_LANG_KEY}\n`,
    flushId: CROSS_LANG_FLUSH_ID,
    body: CROSS_LANG_BODY,
    ts: CROSS_LANG_TS,
  })
  assert.equal(signedTrimmed.headerValue, EXPECTED_REQ_SIG_HEADER)

  // Long flush_id up to 256 chars accepted (aligned with S1-3 mac.py MAX_FLUSH_ID_LENGTH=256)
  const longFlushId = `flush:${'a'.repeat(240)}`
  const signedLong = await signPgMirrorRequest({
    key: CROSS_LANG_KEY,
    flushId: longFlushId,
    body: CROSS_LANG_BODY,
    ts: CROSS_LANG_TS,
  })
  const verifiedLong = await verifyPgMirrorRequest({
    keys: [`${CROSS_LANG_KEY}\n`],
    headerValue: signedLong.headerValue,
    ts: signedLong.ts,
    flushId: longFlushId,
    body: CROSS_LANG_BODY,
    nowSeconds: CROSS_LANG_TS,
  })
  assert.deepEqual(verifiedLong, { ok: true })

  // Outbox payload_mac cross-language vector
  const mac = await computePgMirrorPayloadMac(` ${CROSS_LANG_KEY}\n`, CROSS_LANG_FLUSH_ID, CROSS_LANG_PARTS)
  assert.equal(mac, EXPECTED_PAYLOAD_MAC)

  const macOk = await verifyPgMirrorPayloadMac({
    keys: ['other-key-example', CROSS_LANG_KEY],
    flushId: CROSS_LANG_FLUSH_ID,
    parts: CROSS_LANG_PARTS,
    payloadMac: mac,
  })
  assert.deepEqual(macOk, { ok: true })

  const macBad = await verifyPgMirrorPayloadMac({
    keys: [CROSS_LANG_KEY],
    flushId: CROSS_LANG_FLUSH_ID,
    parts: [CROSS_LANG_PARTS[0], CROSS_LANG_PARTS[1].replace('42', '43')],
    payloadMac: mac,
  })
  assert.equal(macBad.ok, false)
  assert.equal(macBad.reason, 'mac_mismatch')
})

test('pgMirrorSign: KV lost marker key format & table sanitization', () => {
  const key = buildPgMirrorLostKvKey('20261220', 'abcd1234efgh5678')
  assert.equal(key, `${PG_MIRROR_LOST_KEY_PREFIX}20261220:abcd1234efgh5678`)
  assert.deepEqual(parsePgMirrorLostKvKey(key), {
    dateYyyymmdd: '20261220',
    uuid: 'abcd1234efgh5678',
  })
  assert.equal(parsePgMirrorLostKvKey('other:key'), null)

  const serialized = serializePgMirrorLostValue(['predictions', 'strategy_decision_log', 'bad;DROP', 'predictions'])
  assert.deepEqual(parsePgMirrorLostValue(serialized), ['predictions', 'strategy_decision_log'])
})

test('drainKvLostMarkersToOutbox: converts KV pg_mirror:lost:* markers into ops outbox table_dirty and deletes KV only on success', async (t) => {
  const sqliteDb = createOpsOutboxSqliteDb()
  t.after(() => sqliteDb.close())
  const opsD1 = createSqliteD1Wrapper(sqliteDb)
  const kv = new FakeKvNamespace()

  const k1 = buildPgMirrorLostKvKey('20261220', 'aaaa1111bbbb2222')
  const k2 = buildPgMirrorLostKvKey('20261220', 'cccc3333dddd4444')
  await kv.put(k1, serializePgMirrorLostValue(['predictions', 'model_accuracy']))
  await kv.put(k2, JSON.stringify({ tables: ['strategy_decision_log'], lost_at: '2026-12-20 09:15:00' }))
  await kv.put('unrelated:key', 'keep-me')

  const env = {
    KV: kv as unknown as KVNamespace,
    OPS_DB: opsD1,
    MULTI_D1_ACTIVE_DOMAINS: 'ops',
  }
  const res = await drainKvLostMarkersToOutbox(env, { nowUtc: '2026-12-20 14:00:00' })
  assert.deepEqual(res, { scanned: 2, converted: 2, failed: 0, truncated: false })

  // Converted markers are deleted from KV; unrelated key untouched
  assert.equal(await kv.get(k1), null)
  assert.equal(await kv.get(k2), null)
  assert.equal(await kv.get('unrelated:key'), 'keep-me')

  const rows = sqliteDb
    .prepare('SELECT flush_id, domain, source, kind, tables_json, entry_count, error_class, state, payload_mac, created_at FROM pg_mirror_outbox_v1 ORDER BY flush_id')
    .all() as Array<Record<string, unknown>>
  assert.equal(rows.length, 2)
  assert.equal(rows[0].flush_id, 'kv_lost:20261220:aaaa1111bbbb2222')
  assert.equal(rows[0].domain, 'learning')
  assert.equal(rows[0].source, 'worker')
  assert.equal(rows[0].kind, 'table_dirty')
  assert.equal(rows[0].tables_json, '["model_accuracy","predictions"]')
  assert.equal(rows[0].entry_count, 2)
  assert.equal(rows[0].error_class, 'kv_lost')
  assert.equal(rows[0].state, 'pending')
  assert.equal(rows[0].payload_mac, null)
  // F4-2: conservative created_at uses key date minus 1 day at 00:00:00 UTC when lost_at absent
  assert.equal(rows[0].created_at, '2026-12-19 00:00:00')
  // F4-2: when JSON value provides explicit lost_at, honor it
  assert.equal(rows[1].created_at, '2026-12-20 09:15:00')

  // F9 & F10: verify 0036 CHECK allows dirty_recorded and quarantined_unknown_table, rejects invalid states
  for (const state of ['dirty_recorded', 'quarantined_unknown_table']) {
    sqliteDb.prepare(`
      INSERT INTO pg_mirror_outbox_v1 (
        flush_id, domain, source, kind, tables_json, entry_count, error_class, state, created_at
      ) VALUES (?, 'learning', 'worker', 'table_dirty', '["predictions"]', 1, 'test', ?, '2026-12-20 14:00:00')
    `).run(`state-check-${state}`, state)
  }
  assert.throws(() => {
    sqliteDb.prepare(`
      INSERT INTO pg_mirror_outbox_v1 (
        flush_id, domain, source, kind, tables_json, entry_count, error_class, state, created_at
      ) VALUES ('state-check-bad', 'learning', 'worker', 'table_dirty', '["predictions"]', 1, 'test', 'invalid_state', '2026-12-20 14:00:00')
    `).run()
  }, /CHECK constraint failed/)

  // Failure path: if ops D1 fails, KV marker MUST remain untouched so nothing is lost
  const kFail = buildPgMirrorLostKvKey('20261220', 'eeee5555ffff6666')
  await kv.put(kFail, serializePgMirrorLostValue(['predictions']))
  const failingOpsD1 = {
    prepare: () => ({
      bind: () => ({
        run: async () => {
          throw new Error('D1_OVERLOADED')
        },
      }),
    }),
  } as unknown as D1Database
  const failRes = await drainKvLostMarkersToOutbox(
    { KV: kv as unknown as KVNamespace, OPS_DB: failingOpsD1, MULTI_D1_ACTIVE_DOMAINS: 'ops' },
    { nowUtc: '2026-12-20 14:05:00' },
  )
  assert.deepEqual(failRes, { scanned: 1, converted: 0, failed: 1, truncated: false })
  assert.ok(await kv.get(kFail), 'KV marker must NOT be deleted when ops D1 write fails')
})

test('runPgMirrorCatchupTask & runPgMirrorParityTask: sign with dedicated HMAC key (no X-Controller-Token) and enforce S-F sentinel log guard', async (t) => {
  const sqliteDb = createOpsOutboxSqliteDb()
  t.after(() => sqliteDb.close())
  const opsD1 = createSqliteD1Wrapper(sqliteDb)
  const kv = new FakeKvNamespace()
  const lostKey = buildPgMirrorLostKvKey('20261220', '1111222233334444')
  await kv.put(lostKey, serializePgMirrorLostValue(['predictions']))

  const capturedRequests: Array<{ url: string; headers: Record<string, string>; body: string }> = []
  const fakeFetch: typeof fetch = async (input, init) => {
    const url = String(input)
    const headers = Object.fromEntries(new Headers(init?.headers).entries())
    const body = String(init?.body ?? '')
    capturedRequests.push({ url, headers, body })

    // Verify controller side can authenticate the Worker signature
    const v = await verifyPgMirrorRequest({
      keys: [CROSS_LANG_KEY],
      headerValue: headers[PG_MIRROR_SIG_HEADER.toLowerCase()],
      ts: headers[PG_MIRROR_TS_HEADER.toLowerCase()],
      flushId: headers[PG_MIRROR_FLUSH_ID_HEADER.toLowerCase()],
      body,
      nowSeconds: CROSS_LANG_TS,
    })
    assert.equal(v.ok, true, `Worker signature failed verification: ${v.reason}`)
    assert.equal(headers['x-controller-token'], undefined, 'S-A: must NEVER send shared X-Controller-Token')

    if (url.endsWith('/internal/pg-mirror/learning/catchup')) {
      return new Response(
        JSON.stringify({
          status: 'ok',
          replayed: 3,
          reconciled: 1,
          table_dirty_processed: 1,
          poisoned: 0,
          rows_read: 420,
          pending_remaining: 0,
          trading_hours_deferred: false,
        }),
        { status: 200, headers: { 'Content-Type': 'application/json' } },
      )
    }
    return new Response(
      JSON.stringify({
        status: 'ok',
        mode: 'weekly',
        tables_checked: 145,
        diff_count: 0,
        rows_read: 8500,
      }),
      { status: 200, headers: { 'Content-Type': 'application/json' } },
    )
  }

  const env = {
    KV: kv as unknown as KVNamespace,
    OPS_DB: opsD1,
    MULTI_D1_ACTIVE_DOMAINS: 'ops',
    ML_CONTROLLER_URL: 'https://controller.example.test',
    ML_CONTROLLER_SECRET: 'shared-controller-token-must-not-be-sent',
    PG_MIRROR_HMAC_KEY: CROSS_LANG_KEY,
  } as any

  const catchupSummary = await runPgMirrorCatchupTask(env, {
    nowSeconds: CROSS_LANG_TS,
    triggerId: 'catchup-test-001',
    fetchImpl: fakeFetch,
  })
  assert.match(catchupSummary, /pg-mirror-catchup status=ok/)
  assert.match(catchupSummary, /kv_lost_converted=1/)
  assert.match(catchupSummary, /replayed=3/)
  assert.match(catchupSummary, /rows_read=420/)
  assert.equal(await kv.get(lostKey), null)

  const paritySummary = await runPgMirrorParityTask(env, {
    mode: 'weekly',
    runDate: '2026-12-20',
    nowSeconds: CROSS_LANG_TS,
    triggerId: 'parity-test-001',
    fetchImpl: fakeFetch,
  })
  assert.match(paritySummary, /pg-mirror-parity status=complete mode=weekly/)
  assert.match(paritySummary, /tables_checked=145 diff_count=0/)
  assert.equal(capturedRequests.length, 2)

  // Invalid mode fails closed
  assert.throws(() => resolvePgMirrorParityMode('invalid_mode'), /invalid_mode/)

  // Missing HMAC key fails closed
  await assert.rejects(
    () => runPgMirrorCatchupTask({ ...env, PG_MIRROR_HMAC_KEY: '' }, { fetchImpl: fakeFetch }),
    /pg_mirror_hmac_key_missing/,
  )

  // S-F Sentinel Log Test: controller failure body containing sentinel parameter MUST NOT leak to logs or error message
  const sentinel = '__SENTINEL_9f3__'
  const logs: string[] = []
  const origLog = console.log
  const origWarn = console.warn
  const origErr = console.error
  console.log = (...args: unknown[]) => logs.push(args.map(String).join(' '))
  console.warn = (...args: unknown[]) => logs.push(args.map(String).join(' '))
  console.error = (...args: unknown[]) => logs.push(args.map(String).join(' '))
  try {
    const sentinelFetch: typeof fetch = async () =>
      new Response(
        JSON.stringify({
          status: 'failed',
          error_class: 'pg_23505',
          raw_detail: `ERROR: duplicate key value ${sentinel} in config_lifecycle_state`,
          leaked_input: sentinel,
        }),
        { status: 500, headers: { 'Content-Type': 'application/json' } },
      )
    let caughtMessage = ''
    try {
      await runPgMirrorCatchupTask(env, {
        nowSeconds: CROSS_LANG_TS,
        triggerId: 'catchup-sentinel-001',
        fetchImpl: sentinelFetch,
      })
      assert.fail('expected catchup to throw on HTTP 500')
    } catch (err) {
      caughtMessage = err instanceof Error ? err.message : String(err)
    }
    assert.match(caughtMessage, /error_class=pg_23505/)
    assert.equal(caughtMessage.includes(sentinel), false, 'S-F violation: sentinel leaked in error message')
    assert.equal(caughtMessage.includes(CROSS_LANG_KEY), false, 'S-F violation: HMAC key leaked in error message')
    assert.equal(logs.join('\n').includes(sentinel), false, 'S-F violation: sentinel leaked in console logs')
    assert.equal(logs.join('\n').includes(CROSS_LANG_KEY), false, 'S-F violation: HMAC key leaked in console logs')
  } finally {
    console.log = origLog
    console.warn = origWarn
    console.error = origErr
  }
})

test('G2 (§11-2/§12-2/§12-3): segmented parity continuation, KV cursor resume, timeout mode tag, cumulative 200k budget_exhausted, and alert_dedup_scope', async () => {
  const kv = new FakeKvNamespace()
  const enqueued: Array<{ msg: any; opts: any }> = []
  const envBase = {
    KV: kv as unknown as KVNamespace,
    ML_CONTROLLER_URL: 'https://controller.example.test',
    PG_MIRROR_HMAC_KEY: CROSS_LANG_KEY,
    UPDATE_QUEUE: {
      send: async (msg: any, opts?: any) => {
        enqueued.push({ msg, opts })
      },
    },
  } as any

  // 1) 3-segment continuation -> complete -> 4th call is no-op
  const seenPayloads: Array<Record<string, unknown>> = []
  let segCall = 0
  const threeSegFetch: typeof fetch = async (_input, init) => {
    seenPayloads.push(JSON.parse(String(init?.body ?? '{}')))
    segCall += 1
    if (segCall === 1) {
      return new Response(JSON.stringify({
        status: 'partial', next_cursor: 'tbl_40', rows_read: 30_000, tables_checked: 40, diff_count: 0,
      }), { status: 200 })
    }
    if (segCall === 2) {
      return new Response(JSON.stringify({
        status: 'partial', next_cursor: 'tbl_80', rows_read: 40_000, tables_checked: 40, diff_count: 0,
      }), { status: 200 })
    }
    return new Response(JSON.stringify({
      status: 'complete', next_cursor: null, rows_read: 25_000, tables_checked: 65, diff_count: 0,
    }), { status: 200 })
  }

  const s1 = await runPgMirrorParityTask(envBase, { mode: 'weekly', runDate: '2026-12-20', nowSeconds: CROSS_LANG_TS, fetchImpl: threeSegFetch })
  assert.match(s1, /status=partial mode=weekly/)
  assert.match(s1, /next_cursor=tbl_40/)
  assert.equal(enqueued.length, 1)
  assert.equal(enqueued[0].msg.type, 'pg_mirror_parity_continuation')
  assert.equal(enqueued[0].msg.cursorKey, 'tbl_40')
  assert.equal(enqueued[0].msg.parityMode, 'weekly')

  // Seg 2 resumes from KV cursor automatically!
  const s2 = await runPgMirrorParityTask(envBase, { mode: 'weekly', runDate: '2026-12-20', nowSeconds: CROSS_LANG_TS + 10, fetchImpl: threeSegFetch })
  assert.match(s2, /status=partial mode=weekly/)
  assert.equal(seenPayloads[1].cursor, 'tbl_40')
  assert.equal(seenPayloads[1].rows_read_so_far, 30_000)
  assert.equal(seenPayloads[1].time_budget_sec, 240)
  assert.equal(seenPayloads[1].alert_dedup_scope, 'weekly')
  assert.equal(enqueued.length, 2)

  // Seg 3 completes
  const s3 = await runPgMirrorParityTask(envBase, { mode: 'weekly', runDate: '2026-12-20', nowSeconds: CROSS_LANG_TS + 20, fetchImpl: threeSegFetch })
  assert.match(s3, /status=complete mode=weekly/)
  assert.match(s3, /segments=3 tables_checked=145 diff_count=0 rows_read=95000/)
  assert.equal(seenPayloads[2].cursor, 'tbl_80')
  assert.equal(seenPayloads[2].rows_read_so_far, 70_000)
  assert.equal(enqueued.length, 2)

  const kvStateRaw = await kv.get(pgMirrorParityStateKvKey('weekly', '2026-12-20'))
  assert.ok(kvStateRaw)
  const kvState = JSON.parse(kvStateRaw) as PgMirrorParityKvState
  assert.equal(kvState.status, 'complete')
  assert.equal(kvState.rows_read_total, 95_000)
  assert.equal(kvState.cursor, null)

  // 4th invocation after complete is a pure no-op (0 extra fetch calls)
  const s4 = await runPgMirrorParityTask(envBase, { mode: 'weekly', runDate: '2026-12-20', nowSeconds: CROSS_LANG_TS + 30, fetchImpl: threeSegFetch })
  assert.match(s4, /status=complete mode=weekly run_date=2026-12-20 noop=1/)
  assert.equal(segCall, 3)

  // 2) Segment 2 timeout -> KV saved as error/timeout preserving Seg 1 cursor, thrown error includes mode=weekly!
  const kvTimeout = new FakeKvNamespace()
  const envTimeout = { ...envBase, KV: kvTimeout as unknown as KVNamespace }
  const continuations: PgMirrorParityContinuationRequest[] = []
  let tCall = 0
  const timeoutFetch: typeof fetch = async () => {
    tCall += 1
    if (tCall === 1) {
      return new Response(JSON.stringify({ status: 'partial', next_cursor: 'tbl_20', rows_read: 10_000, tables_checked: 20, diff_count: 0 }), { status: 200 })
    }
    const err = new Error('timed out')
    err.name = 'TimeoutError'
    throw err
  }
  await runPgMirrorParityTask(envTimeout, {
    mode: 'weekly',
    runDate: '2026-12-21',
    nowSeconds: CROSS_LANG_TS,
    fetchImpl: timeoutFetch,
    scheduleContinuation: async (next) => { continuations.push(next) },
  })
  assert.equal(continuations.length, 1)
  assert.equal(continuations[0].cursor, 'tbl_20')

  await assert.rejects(
    () => runPgMirrorParityTask(envTimeout, {
      mode: 'weekly',
      runDate: '2026-12-21',
      nowSeconds: CROSS_LANG_TS + 10,
      fetchImpl: timeoutFetch,
    }),
    /mode=weekly.*error_class=timeout/,
  )
  const errState = JSON.parse((await kvTimeout.get(pgMirrorParityStateKvKey('weekly', '2026-12-21')))!) as PgMirrorParityKvState
  assert.equal(errState.status, 'error')
  assert.equal(errState.error_class, 'timeout')
  assert.equal(errState.cursor, 'tbl_20')

  // 3) Cumulative rows_read across 2 segments > 1,000,000 -> budget_exhausted + throw with mode=daily (§14-8)
  const kvBudget = new FakeKvNamespace()
  const envBudget = { ...envBase, KV: kvBudget as unknown as KVNamespace }
  let bCall = 0
  const budgetFetch: typeof fetch = async () => {
    bCall += 1
    if (bCall === 1) {
      return new Response(JSON.stringify({ status: 'partial', next_cursor: 'tbl_70', rows_read: 600_000, tables_checked: 70, diff_count: 0 }), { status: 200 })
    }
    return new Response(JSON.stringify({ status: 'partial', next_cursor: 'tbl_120', rows_read: 450_000, tables_checked: 50, diff_count: 0 }), { status: 200 })
  }
  await runPgMirrorParityTask(envBudget, {
    mode: 'daily',
    runDate: '2026-12-21',
    nowSeconds: CROSS_LANG_TS,
    fetchImpl: budgetFetch,
    scheduleContinuation: async () => {},
  })
  await assert.rejects(
    () => runPgMirrorParityTask(envBudget, {
      mode: 'daily',
      runDate: '2026-12-21',
      nowSeconds: CROSS_LANG_TS + 15,
      fetchImpl: budgetFetch,
      maxRowsReadTotal: PG_MIRROR_PARITY_MAX_ROWS_READ_TOTAL,
    }),
    /mode=daily.*status=budget_exhausted.*error_class=budget_exhausted.*rows_read=1050000/,
  )
  const bState = JSON.parse((await kvBudget.get(pgMirrorParityStateKvKey('daily', '2026-12-21')))!) as PgMirrorParityKvState
  assert.equal(bState.status, 'budget_exhausted')
  assert.equal(bState.rows_read_total, 1_050_000)

  // 4) §11-3 / §12-3: alert_dedup_scope separates daily vs weekly alert dedup keys without parsing message text
  const kvDedup = new FakeKvNamespace()
  const alertEnv = { KV: kvDedup as unknown as KVNamespace, DISCORD_WEBHOOK_URL: 'https://discord.example.test/hook' } as any
  const origFetch = globalThis.fetch
  globalThis.fetch = (async () => new Response('ok', { status: 204 })) as typeof fetch
  try {
    await logSchedulerResult(kvDedup as unknown as KVNamespace, 'pg-mirror-parity', {
      status: 'error',
      summary: 'opaque failure without mode string',
      duration_ms: 1000,
      run_date: '2026-12-21',
      alert_dedup_scope: 'daily',
    }, alertEnv)
    await logSchedulerResult(kvDedup as unknown as KVNamespace, 'pg-mirror-parity', {
      status: 'error',
      summary: 'opaque failure without mode string',
      duration_ms: 1000,
      run_date: '2026-12-21',
      alert_dedup_scope: 'weekly',
    }, alertEnv)
    assert.equal(await kvDedup.get('cron:alert:pg-mirror-parity:daily:2026-12-21'), '1')
    assert.equal(await kvDedup.get('cron:alert:pg-mirror-parity:weekly:2026-12-21'), '1')
  } finally {
    globalThis.fetch = origFetch
  }
})

test('G8 (§12-5) & Advisory Lock: catchup throws on degraded/weekend_reload/isolated_errors and succeeds on skipped_locked', async (t) => {
  const sqliteDb = createOpsOutboxSqliteDb()
  t.after(() => sqliteDb.close())
  const opsD1 = createSqliteD1Wrapper(sqliteDb)
  const kv = new FakeKvNamespace()
  const env = {
    KV: kv as unknown as KVNamespace,
    OPS_DB: opsD1,
    MULTI_D1_ACTIVE_DOMAINS: 'ops',
    ML_CONTROLLER_URL: 'https://controller.example.test',
    PG_MIRROR_HMAC_KEY: CROSS_LANG_KEY,
  } as any

  // Degraded response MUST throw with counts and sanitized table names (no SQL)
  const degradedFetch: typeof fetch = async () => new Response(JSON.stringify({
    status: 'degraded',
    error_class: 'needs_weekend_reload',
    weekend_reload_required_tables: ['cohort_t', 'bad; DROP TABLE x'],
    isolated_errors: 2,
    rows_read: 500,
    pending_remaining: 0,
  }), { status: 200 })

  await assert.rejects(
    () => runPgMirrorCatchupTask(env, { nowSeconds: CROSS_LANG_TS, fetchImpl: degradedFetch }),
    (err: Error) => {
      assert.match(err.message, /status=degraded/)
      assert.match(err.message, /error_class=needs_weekend_reload/)
      assert.match(err.message, /weekend_reload=1 isolated=2 tables=cohort_t/)
      assert.equal(err.message.includes('DROP TABLE'), false)
      return true
    },
  )

  // skipped_locked & skipped_reload_in_progress (§13-5) both return cleanly without throwing
  const lockedFetch: typeof fetch = async () => new Response(JSON.stringify({
    status: 'skipped_locked',
    error_class: 'none',
    pending_remaining: 4,
  }), { status: 200 })
  const lockedSummary = await runPgMirrorCatchupTask(env, { nowSeconds: CROSS_LANG_TS, fetchImpl: lockedFetch })
  assert.match(lockedSummary, /pg-mirror-catchup status=skipped_locked/)

  const reloadFetch: typeof fetch = async () => new Response(JSON.stringify({
    status: 'skipped_reload_in_progress',
    error_class: 'none',
    pending_remaining: 4,
  }), { status: 200 })
  const reloadSummary = await runPgMirrorCatchupTask(env, { nowSeconds: CROSS_LANG_TS, fetchImpl: reloadFetch })
  assert.match(reloadSummary, /pg-mirror-catchup status=skipped_reload_in_progress/)
})

test('H1 (§13-1): parity continuation does NOT rethrow terminal states, is idempotent on duplicate delivery, and DOES rethrow transient 503/timeout', async () => {
  // 1) Segment 1 partial (150k) -> Queue continuation -> Segment 2 diff (40k, 3 diffs)
  //    MUST NOT rethrow from processUpdateBatch, MUST log error, and duplicate delivery MUST be a no-op!
  const kv = new FakeKvNamespace()
  const enqueued: Array<{ msg: any; opts?: any }> = []
  const env = {
    KV: kv as unknown as KVNamespace,
    ML_CONTROLLER_URL: 'https://controller.example.test',
    PG_MIRROR_HMAC_KEY: CROSS_LANG_KEY,
    UPDATE_QUEUE: {
      send: async (msg: any, opts?: any) => {
        enqueued.push({ msg, opts })
      },
    },
  } as any

  let fetchCalls = 0
  const origFetch = globalThis.fetch
  globalThis.fetch = (async () => {
    fetchCalls += 1
    if (fetchCalls === 1) {
      return new Response(JSON.stringify({
        status: 'partial',
        next_cursor: 'tbl_70',
        rows_read: 150_000,
        tables_checked: 70,
        diff_count: 0,
      }), { status: 200 })
    }
    return new Response(JSON.stringify({
      status: 'diff',
      next_cursor: null,
      rows_read: 40_000,
      tables_checked: 75,
      diff_count: 3,
      error_class: 'parity_diff_detected',
    }), { status: 200 })
  }) as typeof fetch

  try {
    // Seg 1 (Scheduler trigger)
    const s1 = await runPgMirrorParityTask(env, {
      mode: 'daily',
      runDate: '2026-12-22',
      nowSeconds: CROSS_LANG_TS,
    })
    assert.match(s1, /status=partial mode=daily/)
    assert.equal(fetchCalls, 1)
    assert.equal(enqueued.length, 1)
    const contMsg = enqueued[0].msg
    assert.equal(contMsg.type, 'pg_mirror_parity_continuation')
    assert.equal(contMsg.cursor, 2)
    assert.equal(contMsg.cursorKey, 'tbl_70')

    // Seg 2 (Queue delivery #1): returns diff -> MUST NOT rethrow!
    await processUpdateBatch(contMsg, env, {} as any)
    assert.equal(fetchCalls, 2)
    const stateAfterFirst = JSON.parse((await kv.get(pgMirrorParityStateKvKey('daily', '2026-12-22')))!) as PgMirrorParityKvState
    assert.equal(stateAfterFirst.status, 'diff')
    assert.equal(stateAfterFirst.diff_count_total, 3)
    assert.equal(stateAfterFirst.rows_read_total, 190_000)
    assert.equal(stateAfterFirst.tables_checked_total, 145)

    // Seg 2 (Duplicate Queue delivery #2): MUST be pure no-op — 0 extra controller calls, counts & status unchanged!
    await processUpdateBatch(contMsg, env, {} as any)
    assert.equal(fetchCalls, 2)
    const stateAfterDup = JSON.parse((await kv.get(pgMirrorParityStateKvKey('daily', '2026-12-22')))!) as PgMirrorParityKvState
    assert.equal(stateAfterDup.status, 'diff')
    assert.equal(stateAfterDup.diff_count_total, 3)
    assert.equal(stateAfterDup.rows_read_total, 190_000)
    assert.equal(stateAfterDup.tables_checked_total, 145)

    // Verify scheduler log recorded error for diff
    const logKeys = (await kv.list({ prefix: 'cron:log:pg-mirror-parity:' })).keys
    assert.ok(logKeys.length >= 1, 'expected cron:log:pg-mirror-parity:<date> to be written')
    const logRaw = await kv.get(logKeys[0].name)
    assert.ok(logRaw)
    assert.match(logRaw, /"status":"error"/)
  } finally {
    globalThis.fetch = origFetch
  }

  // 2) Duplicate delivery of an already-completed partial segment cursor while status is still 'running' -> no-op!
  const kvRunning = new FakeKvNamespace()
  const envRunning = { ...env, KV: kvRunning as unknown as KVNamespace }
  let runCalls = 0
  const runningFetch: typeof fetch = async () => {
    runCalls += 1
    return new Response(JSON.stringify({
      status: 'partial',
      next_cursor: runCalls === 1 ? 'tbl_50' : 'tbl_100',
      rows_read: 20_000,
      tables_checked: 50,
      diff_count: 0,
    }), { status: 200 })
  }
  await runPgMirrorParityTask(envRunning, { mode: 'daily', runDate: '2026-12-22', nowSeconds: CROSS_LANG_TS, fetchImpl: runningFetch, scheduleContinuation: async () => {} })
  await runPgMirrorParityTask(envRunning, { mode: 'daily', runDate: '2026-12-22', nowSeconds: CROSS_LANG_TS + 5, cursor: 'tbl_50', segmentIndex: 2, fromContinuation: true, fetchImpl: runningFetch, scheduleContinuation: async () => {} })
  assert.equal(runCalls, 2)
  // Duplicate delivery of segment 2 (cursor 'tbl_50', segmentIndex 2) MUST no-op!
  const dupPartial = await runPgMirrorParityTask(envRunning, { mode: 'daily', runDate: '2026-12-22', nowSeconds: CROSS_LANG_TS + 10, cursor: 'tbl_50', segmentIndex: 2, fromContinuation: true, fetchImpl: runningFetch, scheduleContinuation: async () => {} })
  assert.match(dupPartial, /status=running.*noop=1/)
  assert.equal(runCalls, 2)

  // 3) Saturday maintenance window `stopped/saturday_maintenance_window`:
  //    Queue continuation does NOT rethrow, duplicate continuation no-ops,
  //    and subsequent Scheduler trigger (`resumeStopped: true`) resumes from preserved cursor!
  const kvStopped = new FakeKvNamespace()
  await kvStopped.put(pgMirrorParityStateKvKey('weekly', '2026-12-26'), JSON.stringify({
    schema_version: 'pg_mirror_parity_state_v1',
    mode: 'weekly',
    run_date: '2026-12-26',
    run_id: 'parity-weekly-2026-12-26',
    status: 'running',
    cursor: 'tbl_50',
    segments_completed: 1,
    completed_cursors: ['__start__'],
    rows_read_total: 100_000,
    tables_checked_total: 50,
    diff_count_total: 0,
    error_class: null,
    updated_at: '2026-12-26 02:55:00',
  }))
  const envStopped = { ...env, KV: kvStopped as unknown as KVNamespace }
  let stopCalls = 0
  const seenCursors: Array<string | null> = []
  globalThis.fetch = (async (_input, init) => {
    const body = JSON.parse(String(init?.body ?? '{}'))
    seenCursors.push(body.cursor ?? null)
    stopCalls += 1
    if (stopCalls === 1) {
      return new Response(JSON.stringify({
        status: 'stopped',
        next_cursor: 'tbl_90',
        rows_read: 50_000,
        tables_checked: 40,
        diff_count: 0,
        error_class: 'saturday_maintenance_window',
      }), { status: 200 })
    }
    return new Response(JSON.stringify({
      status: 'complete',
      next_cursor: null,
      rows_read: 60_000,
      tables_checked: 105,
      diff_count: 0,
    }), { status: 200 })
  }) as typeof fetch
  try {
    const stopMsg = {
      type: 'pg_mirror_parity_continuation',
      cursor: 2,
      cursorKey: 'tbl_50',
      triggerTime: '2026-12-26',
      runId: 'parity-weekly-2026-12-26',
      parityMode: 'weekly',
    } as any
    // Delivery #1 -> stopped/saturday_maintenance_window -> NO rethrow!
    await processUpdateBatch(stopMsg, envStopped, {} as any)
    assert.equal(stopCalls, 1)
    const stoppedKv = JSON.parse((await kvStopped.get(pgMirrorParityStateKvKey('weekly', '2026-12-26')))!) as PgMirrorParityKvState
    assert.equal(stoppedKv.status, 'stopped')
    assert.equal(stoppedKv.cursor, 'tbl_90')
    assert.equal(stoppedKv.error_class, 'saturday_maintenance_window')

    // Delivery #2 (duplicate continuation) -> NO-OP!
    await processUpdateBatch(stopMsg, envStopped, {} as any)
    assert.equal(stopCalls, 1)

    // Post-maintenance Scheduler trigger (`resumeStopped: true`) -> resumes from `tbl_90` and completes!
    const resumed = await runPgMirrorParityTask(envStopped, {
      mode: 'weekly',
      runDate: '2026-12-26',
      resumeStopped: true,
      nowSeconds: CROSS_LANG_TS + 7200,
    })
    assert.match(resumed, /status=complete mode=weekly/)
    assert.equal(stopCalls, 2)
    assert.equal(seenCursors[1], 'tbl_90')
  } finally {
    globalThis.fetch = origFetch
  }

  // 4) Transient HTTP 503 and TimeoutError MUST still rethrow in processUpdateBatch so UPDATE_QUEUE retries!
  for (const modeCase of ['http503', 'timeout'] as const) {
    const kvTransient = new FakeKvNamespace()
    await kvTransient.put(pgMirrorParityStateKvKey('daily', '2026-12-22'), JSON.stringify({
      schema_version: 'pg_mirror_parity_state_v1',
      mode: 'daily',
      run_date: '2026-12-22',
      run_id: `parity-transient-${modeCase}`,
      status: 'running',
      cursor: 'tbl_30',
      segments_completed: 1,
      completed_cursors: ['__start__'],
      rows_read_total: 50_000,
      tables_checked_total: 30,
      diff_count_total: 0,
      error_class: null,
      updated_at: '2026-12-22 02:00:00',
    }))
    const envTransient = { ...env, KV: kvTransient as unknown as KVNamespace }
    globalThis.fetch = (async () => {
      if (modeCase === 'http503') {
        return new Response(JSON.stringify({ status: 'error', error_class: 'controller_overloaded' }), { status: 503 })
      }
      const err = new Error('timed out')
      err.name = 'TimeoutError'
      throw err
    }) as typeof fetch
    try {
      await assert.rejects(
        () => processUpdateBatch(
          {
            type: 'pg_mirror_parity_continuation',
            cursor: 2,
            cursorKey: 'tbl_30',
            triggerTime: '2026-12-22',
            runId: `parity-transient-${modeCase}`,
            parityMode: 'daily',
          } as any,
          envTransient,
          {} as any,
        ),
        (err: unknown) => {
          assert.equal(isPgMirrorParityTerminalError(err), false)
          return true
        },
      )
    } finally {
      globalThis.fetch = origFetch
    }
  }
})

test('H2 (§14-8 & §14-9): daily parity sends max_rows_read_total=1000000 while weekly sends 10000000', async () => {
  const seenPayloads: Array<Record<string, unknown>> = []
  const captureFetch: typeof fetch = async (_input, init) => {
    seenPayloads.push(JSON.parse(String(init?.body ?? '{}')))
    return new Response(JSON.stringify({
      status: 'complete',
      next_cursor: null,
      rows_read: 526_689, // 12/20 prod daily parity rows_read (§14-8) -> MUST succeed under 1M daily cap!
      tables_checked: 145,
      diff_count: 0,
    }), { status: 200 })
  }

  // 1) Daily default -> 1,000,000 (§14-8)
  const envDaily = {
    KV: new FakeKvNamespace() as unknown as KVNamespace,
    ML_CONTROLLER_URL: 'https://controller.example.test',
    PG_MIRROR_HMAC_KEY: CROSS_LANG_KEY,
  } as any
  const dailySummary = await runPgMirrorParityTask(envDaily, { mode: 'daily', runDate: '2026-12-22', nowSeconds: CROSS_LANG_TS, fetchImpl: captureFetch })
  assert.match(dailySummary, /status=complete mode=daily.*rows_read=526689/)
  assert.equal(seenPayloads[0].mode, 'daily')
  assert.equal(seenPayloads[0].max_rows_read_total, PG_MIRROR_PARITY_DAILY_MAX_ROWS_READ_TOTAL)
  assert.equal(seenPayloads[0].max_rows_read_total, 1_000_000)

  // 2) Weekly default -> 10,000,000 (§14-9)
  const envWeekly = {
    KV: new FakeKvNamespace() as unknown as KVNamespace,
    ML_CONTROLLER_URL: 'https://controller.example.test',
    PG_MIRROR_HMAC_KEY: CROSS_LANG_KEY,
  } as any
  const weeklySummary = await runPgMirrorParityTask(envWeekly, { mode: 'weekly', runDate: '2026-12-26', nowSeconds: CROSS_LANG_TS, fetchImpl: captureFetch })
  assert.match(weeklySummary, /status=complete mode=weekly.*rows_read=526689/)
  assert.equal(seenPayloads[1].mode, 'weekly')
  assert.equal(seenPayloads[1].max_rows_read_total, PG_MIRROR_PARITY_WEEKLY_MAX_ROWS_READ_TOTAL)
  assert.equal(seenPayloads[1].max_rows_read_total, 10_000_000)

  // 3) Weekly env override respected & capped at 10,000,000; daily ignores weekly env override
  assert.equal(resolvePgMirrorParityMaxRowsReadTotal('weekly', { PG_MIRROR_PARITY_WEEKLY_MAX_ROWS_READ: '3500000' }), 3_500_000)
  assert.equal(resolvePgMirrorParityMaxRowsReadTotal('weekly', { PG_MIRROR_PARITY_WEEKLY_MAX_ROWS_READ: '99999999' }), 10_000_000)
  assert.equal(resolvePgMirrorParityMaxRowsReadTotal('daily', { PG_MIRROR_PARITY_WEEKLY_MAX_ROWS_READ: '3500000' }), 1_000_000)
})

test('CR r4 F3, F4, F5 & Sugg 4: HTTP 200 status=error continues/terminates without 8x retries, dispatch failure recovers without broken chain, KV read failure fails closed, terminal+new cursor no-ops', async () => {
  // ── F3: HTTP 200 + status=error + next_cursor continues to remaining tables & finishes as terminal error (no rethrow) ──
  const kvF3 = new FakeKvNamespace()
  const enqueuedF3: Array<{ msg: any; opts?: any }> = []
  const envF3 = {
    KV: kvF3 as unknown as KVNamespace,
    ML_CONTROLLER_URL: 'https://controller.example.test',
    PG_MIRROR_HMAC_KEY: CROSS_LANG_KEY,
    UPDATE_QUEUE: { send: async (msg: any, opts?: any) => { enqueuedF3.push({ msg, opts }) } },
  } as any
  let f3Calls = 0
  const origFetch = globalThis.fetch
  globalThis.fetch = (async () => {
    f3Calls += 1
    if (f3Calls === 1) {
      return new Response(JSON.stringify({
        status: 'error',
        error_class: 'd1_sql_error',
        next_cursor: 'tbl_80',
        rows_read: 50_000,
        tables_checked: 80,
        diff_count: 1,
      }), { status: 200 })
    }
    return new Response(JSON.stringify({
      status: 'complete',
      next_cursor: null,
      rows_read: 40_000,
      tables_checked: 65,
      diff_count: 0,
    }), { status: 200 })
  }) as typeof fetch
  try {
    const s1 = await runPgMirrorParityTask(envF3, { mode: 'daily', runDate: '2026-12-22', nowSeconds: CROSS_LANG_TS })
    assert.match(s1, /status=partial.*had_error=1.*error_class=d1_sql_error.*continuation=enqueued/)
    assert.equal(enqueuedF3.length, 1)

    // Seg 2 runs remaining 65 tables -> finalizes as terminal 'error' (NOT 'complete'!) -> processUpdateBatch DOES NOT rethrow!
    await processUpdateBatch(enqueuedF3[0].msg, envF3, {} as any)
    assert.equal(f3Calls, 2)
    const f3State = JSON.parse((await kvF3.get(pgMirrorParityStateKvKey('daily', '2026-12-22')))!) as PgMirrorParityKvState
    assert.equal(f3State.status, 'error')
    assert.equal(f3State.cursor, null)
    assert.equal(f3State.tables_checked_total, 145)
    assert.equal(f3State.diff_count_total, 1)
    assert.equal(f3State.error_class, 'd1_sql_error')

    // Duplicate delivery of Seg 2 -> NO-OP, 0 extra calls, counts unchanged!
    await processUpdateBatch(enqueuedF3[0].msg, envF3, {} as any)
    assert.equal(f3Calls, 2)

    // CR Suggestion 4: Terminal state + BRAND-NEW cursor still hits isTerminalAlwaysNoop (0 extra calls)!
    const newCurNoop = await runPgMirrorParityTask(envF3, {
      mode: 'daily',
      runDate: '2026-12-22',
      cursor: 'tbl_brand_new_cursor',
      nowSeconds: CROSS_LANG_TS + 30,
    })
    assert.match(newCurNoop, /status=error.*noop=1/)
    assert.equal(f3Calls, 2)
  } finally {
    globalThis.fetch = origFetch
  }

  // F3b: HTTP 200 + status=error + next_cursor=null -> terminal PgMirrorParityTerminalError (no Queue retry!)
  const kvF3b = new FakeKvNamespace()
  const envF3b = {
    KV: kvF3b as unknown as KVNamespace,
    ML_CONTROLLER_URL: 'https://controller.example.test',
    PG_MIRROR_HMAC_KEY: CROSS_LANG_KEY,
  } as any
  await kvF3b.put(pgMirrorParityStateKvKey('daily', '2026-12-23'), JSON.stringify({
    schema_version: 'pg_mirror_parity_state_v1',
    mode: 'daily',
    run_date: '2026-12-23',
    run_id: 'r-f3b',
    status: 'running',
    cursor: 'tbl_90',
    segments_completed: 1,
    completed_cursors: ['__start__'],
    rows_read_total: 100_000,
    tables_checked_total: 90,
    diff_count_total: 2,
    error_class: null,
    updated_at: '2026-12-23 02:00:00',
  }))
  let f3bCalls = 0
  globalThis.fetch = (async () => {
    f3bCalls += 1
    return new Response(JSON.stringify({
      status: 'error',
      error_class: 'd1_sql_error',
      next_cursor: null,
      rows_read: 20_000,
      tables_checked: 55,
      diff_count: 1,
    }), { status: 200 })
  }) as typeof fetch
  try {
    const f3bMsg = {
      type: 'pg_mirror_parity_continuation',
      cursor: 2,
      cursorKey: 'tbl_90',
      triggerTime: '2026-12-23',
      runId: 'r-f3b',
      parityMode: 'daily',
    } as any
    await processUpdateBatch(f3bMsg, envF3b, {} as any)
    assert.equal(f3bCalls, 1)
    const f3bState = JSON.parse((await kvF3b.get(pgMirrorParityStateKvKey('daily', '2026-12-23')))!) as PgMirrorParityKvState
    assert.equal(f3bState.status, 'error')
    assert.equal(f3bState.diff_count_total, 3)
    assert.equal(f3bState.tables_checked_total, 145)
  } finally {
    globalThis.fetch = origFetch
  }

  // ── F4: Continuation dispatch failure once MUST NOT break the chain or re-run segment 1! ──
  const kvF4 = new FakeKvNamespace()
  const enqueuedF4: Array<{ msg: any; opts?: any }> = []
  let queueAttempts = 0
  const envF4 = {
    KV: kvF4 as unknown as KVNamespace,
    ML_CONTROLLER_URL: 'https://controller.example.test',
    PG_MIRROR_HMAC_KEY: CROSS_LANG_KEY,
    UPDATE_QUEUE: {
      send: async (msg: any, opts?: any) => {
        queueAttempts += 1
        if (queueAttempts === 1) throw new Error('queue_transient_503')
        enqueuedF4.push({ msg, opts })
      },
    },
  } as any
  let f4ControllerCalls = 0
  const f4Fetch: typeof fetch = async () => {
    f4ControllerCalls += 1
    return new Response(JSON.stringify({
      status: 'partial',
      next_cursor: 'tbl_40',
      rows_read: 30_000,
      tables_checked: 40,
      diff_count: 0,
    }), { status: 200 })
  }
  await assert.rejects(
    () => runPgMirrorParityTask(envF4, { mode: 'daily', runDate: '2026-12-22', nowSeconds: CROSS_LANG_TS, fetchImpl: f4Fetch }),
    /error_class=continuation_dispatch_failed/,
  )
  assert.equal(f4ControllerCalls, 1)
  assert.equal(enqueuedF4.length, 0)
  // Retry: MUST ONLY re-dispatch `tbl_40` with 0 extra controller calls and restore status='running'!
  const retrySummary = await runPgMirrorParityTask(envF4, { mode: 'daily', runDate: '2026-12-22', nowSeconds: CROSS_LANG_TS + 10, fetchImpl: f4Fetch })
  assert.match(retrySummary, /next_cursor=tbl_40.*continuation=enqueued_retry/)
  assert.equal(f4ControllerCalls, 1)
  assert.equal(enqueuedF4.length, 1)
  assert.equal(enqueuedF4[0].msg.cursorKey, 'tbl_40')
  assert.equal(enqueuedF4[0].msg.cursor, 2)
  const f4State = JSON.parse((await kvF4.get(pgMirrorParityStateKvKey('daily', '2026-12-22')))!) as PgMirrorParityKvState
  assert.equal(f4State.status, 'running')

  // ── F5: KV state read failure MUST fail-closed (NEVER zero out prior diff=3 and report complete/ok!) ──
  const kvF5Base = new FakeKvNamespace()
  await kvF5Base.put(pgMirrorParityStateKvKey('daily', '2026-12-22'), JSON.stringify({
    schema_version: 'pg_mirror_parity_state_v1',
    mode: 'daily',
    run_date: '2026-12-22',
    run_id: 'r-f5',
    status: 'running',
    cursor: 'tbl_80',
    segments_completed: 1,
    completed_cursors: ['__start__'],
    rows_read_total: 80_000,
    tables_checked_total: 80,
    diff_count_total: 3,
    error_class: null,
    updated_at: '2026-12-22 02:00:00',
  }))
  const failingStateKv = {
    get: async (key: string) => {
      if (key.startsWith('pg_mirror:parity:state:')) throw new Error('kv_transient_io_error')
      return kvF5Base.get(key)
    },
    put: kvF5Base.put.bind(kvF5Base),
    delete: kvF5Base.delete.bind(kvF5Base),
    list: kvF5Base.list.bind(kvF5Base),
  } as unknown as KVNamespace
  let f5ControllerCalls = 0
  await assert.rejects(
    () => runPgMirrorParityTask(
      { KV: failingStateKv, ML_CONTROLLER_URL: 'https://controller.example.test', PG_MIRROR_HMAC_KEY: CROSS_LANG_KEY } as any,
      {
        mode: 'daily',
        runDate: '2026-12-22',
        cursor: 'tbl_80',
        segmentIndex: 2,
        fromContinuation: true,
        nowSeconds: CROSS_LANG_TS,
        fetchImpl: async () => {
          f5ControllerCalls += 1
          return new Response(JSON.stringify({ status: 'complete', rows_read: 10_000, tables_checked: 65, diff_count: 0 }), { status: 200 })
        },
      },
    ),
    /mode=daily.*error_class=kv_state_read_failed/,
  )
  assert.equal(f5ControllerCalls, 0)

  // F5b: Continuation with missing KV state -> throws continuation_state_missing (never resets to 0!)
  const kvF5Missing = new FakeKvNamespace()
  await assert.rejects(
    () => runPgMirrorParityTask(
      { KV: kvF5Missing as unknown as KVNamespace, ML_CONTROLLER_URL: 'https://controller.example.test', PG_MIRROR_HMAC_KEY: CROSS_LANG_KEY } as any,
      { mode: 'daily', runDate: '2026-12-22', cursor: 'tbl_80', segmentIndex: 2, fromContinuation: true, nowSeconds: CROSS_LANG_TS },
    ),
    /mode=daily.*error_class=continuation_state_missing/,
  )

  // F5c: Continuation with segmentIndex=3 while segments_completed=1 -> throws continuation_state_behind!
  await assert.rejects(
    () => runPgMirrorParityTask(
      { KV: kvF5Base as unknown as KVNamespace, ML_CONTROLLER_URL: 'https://controller.example.test', PG_MIRROR_HMAC_KEY: CROSS_LANG_KEY } as any,
      { mode: 'daily', runDate: '2026-12-22', cursor: 'tbl_120', segmentIndex: 3, fromContinuation: true, nowSeconds: CROSS_LANG_TS },
    ),
    /mode=daily.*error_class=continuation_state_behind/,
  )
})

test('SPEC §14-7: d1_only stops catch-up & parity (skipped_routing_off, acceptance=false) and KV read failure fails closed', async (t) => {
  const sqliteDb = createOpsOutboxSqliteDb()
  t.after(() => sqliteDb.close())
  const opsD1 = createSqliteD1Wrapper(sqliteDb)

  // 1) d1_only -> 0 controller calls, 0 KV lost drains, catch-up returns skipped_routing_off, parity returns skipped_routing_off + acceptance=false
  const kvOff = new FakeKvNamespace(false)
  await kvOff.put('db:routing:v1:learning', JSON.stringify({ mode: 'd1_only' }))
  await kvOff.put('pg_mirror:lost:20261222:predictions', '2026-12-22 00:00:00')
  let callsOff = 0
  const countFetch: typeof fetch = async () => {
    callsOff += 1
    return new Response(JSON.stringify({ status: 'ok' }), { status: 200 })
  }
  const envOff = {
    KV: kvOff as unknown as KVNamespace,
    OPS_DB: opsD1,
    MULTI_D1_ACTIVE_DOMAINS: 'ops',
    ML_CONTROLLER_URL: 'https://controller.example.test',
    PG_MIRROR_HMAC_KEY: CROSS_LANG_KEY,
  } as any

  const cuOff = await runPgMirrorCatchupTask(envOff, { nowSeconds: CROSS_LANG_TS, fetchImpl: countFetch })
  assert.match(cuOff, /pg-mirror-catchup status=skipped_routing_off/)
  assert.equal(callsOff, 0)
  // KV lost marker MUST remain untouched when routing is d1_only!
  assert.equal(await kvOff.get('pg_mirror:lost:20261222:predictions'), '2026-12-22 00:00:00')

  const paOff = await runPgMirrorParityTask(envOff, { mode: 'daily', runDate: '2026-12-22', nowSeconds: CROSS_LANG_TS, fetchImpl: countFetch })
  assert.match(paOff, /pg-mirror-parity status=skipped_routing_off mode=daily.*acceptance=false/)
  assert.equal(callsOff, 0)
  const paOffState = JSON.parse((await kvOff.get(pgMirrorParityStateKvKey('daily', '2026-12-22')))!) as PgMirrorParityKvState
  assert.equal(paOffState.status, 'skipped_routing_off')
  assert.equal(paOffState.acceptance, false)

  // 2) KV read failure -> fail-closed throw with routing_kv_read_failed (0 controller calls!)
  const kvBroken = {
    get: async () => { throw new Error('kv_outage') },
    put: async () => {},
    delete: async () => {},
    list: async () => ({ keys: [], list_complete: true }),
  } as unknown as KVNamespace
  const envBroken = { ...envOff, KV: kvBroken }
  await assert.rejects(
    () => runPgMirrorCatchupTask(envBroken, { nowSeconds: CROSS_LANG_TS, fetchImpl: countFetch }),
    /error_class=routing_kv_read_failed/,
  )
  await assert.rejects(
    () => runPgMirrorParityTask(envBroken, { mode: 'weekly', runDate: '2026-12-26', nowSeconds: CROSS_LANG_TS, fetchImpl: countFetch }),
    /mode=weekly.*error_class=routing_kv_read_failed/,
  )
  assert.equal(callsOff, 0)
})

test('SPEC §15-7 (S3): parity HTTP 429 rate-limit preserves cursor and schedules 300s backoff distinct from 7429 overload', async () => {
  const kv = new FakeKvNamespace()
  const sent: Array<{ msg: any; opts?: any }> = []
  const env = {
    KV: kv as unknown as KVNamespace,
    ML_CONTROLLER_URL: 'https://controller.example.test',
    PG_MIRROR_HMAC_KEY: CROSS_LANG_KEY,
    UPDATE_QUEUE: { send: async (msg: any, opts?: any) => { sent.push({ msg, opts }) } },
  } as any

  // 1) HTTP 429 rate-limit -> preserves cursor `tbl_55` and enqueues continuation with delaySeconds=300
  const fetch429: typeof fetch = async () => new Response(JSON.stringify({
    status: 'stopped',
    error_class: 'd1_http_429_rate_limited',
    next_cursor: 'tbl_55',
    rows_read: 40_000,
    tables_checked: 55,
    diff_count: 0,
  }), { status: 200 })

  const summary429 = await runPgMirrorParityTask(env, {
    mode: 'daily',
    runDate: '2026-12-22',
    nowSeconds: CROSS_LANG_TS,
    fetchImpl: fetch429,
  })
  assert.match(summary429, /status=partial.*error_class=d1_http_429_rate_limited.*continuation=enqueued_429_backoff delay_sec=300/)
  assert.equal(sent.length, 1)
  assert.equal(sent[0].msg.cursorKey, 'tbl_55')
  assert.equal(sent[0].opts?.delaySeconds, 300)
  const st429 = JSON.parse((await kv.get(pgMirrorParityStateKvKey('daily', '2026-12-22')))!) as PgMirrorParityKvState
  assert.equal(st429.status, 'running')
  assert.equal(st429.cursor, 'tbl_55')
  assert.equal(st429.tables_checked_total, 55)

  // 2) Real D1 overload 7429 -> stays terminal `stopped` (NO automatic 300s continuation!)
  const kv7429 = new FakeKvNamespace()
  const sent7429: Array<{ msg: any; opts?: any }> = []
  const env7429 = {
    ...env,
    KV: kv7429 as unknown as KVNamespace,
    UPDATE_QUEUE: { send: async (msg: any, opts?: any) => { sent7429.push({ msg, opts }) } },
  } as any
  const fetch7429: typeof fetch = async () => new Response(JSON.stringify({
    status: 'stopped',
    error_class: 'd1_overload_7429',
    next_cursor: 'tbl_55',
    rows_read: 40_000,
    tables_checked: 55,
    diff_count: 0,
  }), { status: 200 })
  await assert.rejects(
    () => runPgMirrorParityTask(env7429, { mode: 'daily', runDate: '2026-12-22', nowSeconds: CROSS_LANG_TS, fetchImpl: fetch7429 }),
    (err: unknown) => isPgMirrorParityTerminalError(err) && /error_class=d1_overload_7429/.test(String(err)),
  )
  assert.equal(sent7429.length, 0)
})

test('Card #1044 SA #1: drainKvLostMarkersToOutbox stays pinned to OPS D1 when ops routes to pg_only', async () => {
  const opsSqlite = createOpsOutboxSqliteDb()
  const opsD1 = createSqliteD1Wrapper(opsSqlite)
  const kv = new FakeKvNamespace(true)
  kv.store.set('db:routing:strict', 'true')
  for (const dom of ['core', 'market', 'execution', 'paper', 'research']) {
    kv.store.set(`db:routing:v1:${dom}`, JSON.stringify({ mode: 'd1_only' }))
  }
  kv.store.set('db:routing:v1:ops', JSON.stringify({ mode: 'pg_only' }))
  const lostKey = buildPgMirrorLostKvKey('20261230', 'sa1lost01')
  kv.store.set(lostKey, serializePgMirrorLostValue(['predictions']))

  let pgOpens = 0
  const env: any = {
    KV: kv as unknown as KVNamespace,
    OPS_DB: opsD1,
    DB: opsD1,
    HYPERDRIVE: { connectionString: 'postgres://unused:unused@127.0.0.1:5432/unused' },
    MULTI_D1_ACTIVE_DOMAINS: 'ops,learning',
    MULTI_D1_STRICT: 'true',
  }
  try {
    const drained = await runWithDbRouting(
      env,
      'test:sa1-kv-lost-drain',
      async () => {
        assert.notEqual(databaseForDataDomain(env, 'ops'), opsD1)
        return drainKvLostMarkersToOutbox(env, { nowUtc: '2026-12-30 10:00:00' })
      },
      {
        clientFactory: async () => {
          pgOpens += 1
          throw new Error('PG must NEVER be opened for drainKvLostMarkersToOutbox')
        },
      },
    )
    assert.equal(pgOpens, 0)
    assert.equal(drained.converted, 1)
    assert.equal(drained.failed, 0)
    assert.equal(kv.store.has(lostKey), false)
    const rows = opsSqlite.prepare('SELECT kind, error_class, tables_json FROM pg_mirror_outbox_v1').all() as any[]
    assert.equal(rows.length, 1)
    assert.equal(rows[0].kind, 'table_dirty')
    assert.equal(rows[0].error_class, 'kv_lost')
  } finally {
    opsSqlite.close()
  }
})
