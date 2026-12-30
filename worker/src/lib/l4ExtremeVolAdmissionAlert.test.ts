import test from 'node:test'
import assert from 'node:assert/strict'
import { DatabaseSync } from 'node:sqlite'
import { readFileSync } from 'node:fs'
import { fileURLToPath } from 'node:url'
import { dirname, join } from 'node:path'

import {
  extractAlertableExtremeVolReasons,
  formatL4ExtremeVolAdmissionAlertMessage,
  sendL4ExtremeVolAdmissionAlertIfNeeded,
} from './l4ExtremeVolAdmissionAlert'
import { operatorAlertEventKey } from './operatorAlert'
import { adminControlRoutes } from '../routes/adminControlRoutes'

const ROOT = join(dirname(fileURLToPath(import.meta.url)), '..', '..')
const OPS_SCHEMA = readFileSync(join(ROOT, 'domain-schemas', 'ops.sql'), 'utf8')

function memoryKv() {
  const store = new Map<string, string>()
  return {
    store,
    async get(key: string, type?: string) {
      const value = store.get(key)
      if (value === undefined) return null
      return type === 'json' ? JSON.parse(value) : value
    },
    async put(key: string, value: string) { store.set(key, String(value)) },
    async delete(key: string) { store.delete(key) },
  }
}

function sqliteD1(db: DatabaseSync) {
  const stmt = (sql: string, params: unknown[] = []) => ({
    bind(...args: unknown[]) { return stmt(sql, args) },
    async first<T = Record<string, unknown>>() { return (db.prepare(sql).get(...(params as any[])) ?? null) as T | null },
    async all<T = Record<string, unknown>>() {
      return { success: true, results: db.prepare(sql).all(...(params as any[])) as T[], meta: { changes: 0 } }
    },
    async run() {
      const info = db.prepare(sql).run(...(params as any[]))
      return { success: true, results: [], meta: { changes: Number(info.changes ?? 0) } }
    },
  })
  return {
    prepare(sql: string) { return stmt(sql) },
    async batch(statements: any[]) {
      db.exec('SAVEPOINT b')
      try {
        const out = []
        for (const s of statements) out.push(await s.all())
        db.exec('RELEASE b')
        return out
      } catch (err) {
        db.exec('ROLLBACK TO b; RELEASE b')
        throw err
      }
    },
  }
}

const SCHEMA_INVALID = {
  status: 'invalid',
  reasons: ['extreme_vol_admission_schema_invalid'],
  gate_count: 1,
  extreme_names: 3,
  skipped: 3,
  calibration_checksums: ['abcdef0123456789'],
}

test('extractAlertableExtremeVolReasons excludes normal statistical no-evidence reasons and sanitizes tokens', () => {
  assert.deepEqual(extractAlertableExtremeVolReasons(null), [])
  assert.deepEqual(extractAlertableExtremeVolReasons({ status: 'valid', reasons: [] }), [])
  assert.deepEqual(
    extractAlertableExtremeVolReasons({ status: 'invalid', reasons: ['insufficient_evidence'] }),
    [],
  )
  assert.deepEqual(
    extractAlertableExtremeVolReasons({ status: 'invalid', reasons: ['no_floor_lower_bound_positive'] }),
    [],
  )
  assert.deepEqual(
    extractAlertableExtremeVolReasons({
      gates: [
        { status: 'invalid', reason: 'insufficient_evidence' },
        { status: 'invalid', reason: 'no_floor_lower_bound_positive' },
        { status: 'valid', reason: null },
      ],
    }),
    [],
  )
  assert.deepEqual(
    extractAlertableExtremeVolReasons({
      status: 'invalid',
      reasons: ['insufficient_evidence', 'gate_missing', 'extreme_vol_admission_schema_invalid'],
    }),
    ['extreme_vol_admission_schema_invalid', 'gate_missing'],
  )
  assert.deepEqual(
    extractAlertableExtremeVolReasons({
      gates: [{ status: 'invalid', reason: 'round_trip_cost_changed' }],
    }),
    ['round_trip_cost_changed'],
  )
  // CR r4 suggestion #3: predictions completely lacking gate data (`by_status.blocked_gate_missing > 0`) must alert.
  assert.deepEqual(
    extractAlertableExtremeVolReasons({
      gates: [],
      by_status: { blocked_gate_missing: 2 },
    }),
    ['blocked_gate_missing'],
  )
  assert.deepEqual(
    extractAlertableExtremeVolReasons({
      gates: [],
      by_status: { blocked_gate_missing: 0, admitted: 3 },
    }),
    [],
  )
  assert.deepEqual(
    extractAlertableExtremeVolReasons({
      status: 'invalid',
      reasons: ['blocked_gate_missing'],
    }),
    ['blocked_gate_missing'],
  )
  const sanitized = extractAlertableExtremeVolReasons({
    status: 'invalid',
    reasons: ['https://secret.example/leak?token=abc'],
  })
  assert.deepEqual(sanitized, ['unknown'])
})

test('formatL4ExtremeVolAdmissionAlertMessage reports reason, counts, and sanitized checksum prefix', () => {
  const msg = formatL4ExtremeVolAdmissionAlertMessage('2027-01-11', SCHEMA_INVALID.reasons, SCHEMA_INVALID)
  assert.ok(msg.includes('L4 高波動門檻表失效：2027-01-11'))
  assert.ok(msg.includes('高波動股今日一律不可買，其他股票照常'))
  assert.ok(msg.includes('extreme_vol_admission_schema_invalid'))
  assert.ok(msg.includes('高波動候選=3'))
  assert.ok(msg.includes('表=abcdef0123456789'))
  const badMeta = formatL4ExtremeVolAdmissionAlertMessage('2027-01-11', ['gate_missing'], {
    calibration_checksums: ['https://evil.example/leak'],
  })
  assert.ok(!badMeta.includes('evil.example'))
})

test('pipeline callback alerts once per day on invalid gate, skips statistical no-evidence/valid/stale, and survives failures', async () => {
  const runDate = '2027-01-11'
  const runId = 'pipeline-run-1015'
  const ops = new DatabaseSync(':memory:')
  ops.exec(OPS_SCHEMA)
  ops.prepare(`INSERT INTO pipeline_stage_runs (business_date, stage, canonical_run_id, status)
               VALUES (?, 'pipeline_execution', ?, 'waiting')`).run(runDate, runId)
  const rewait = () => ops.prepare(`UPDATE pipeline_stage_runs SET status='waiting'
                                    WHERE business_date=? AND stage='pipeline_execution'`).run(runDate)
  const kv = memoryKv()
  const env: any = {
    STOCKVISION_AUTH_TOKEN: 'test-token-1015',
    DISCORD_WEBHOOK_URL: 'https://discord.example/webhook-1015',
    UPDATE_QUEUE: { send: async () => {} },
    KV: kv,
    OPS_DB: sqliteD1(ops),
    DB: sqliteD1(ops),
  }
  const deliveries: string[] = []
  const realFetch = globalThis.fetch
  globalThis.fetch = (async (input: any, init?: any) => {
    if (String(input).includes('discord.example')) deliveries.push(String(JSON.parse(String(init?.body ?? '{}')).content ?? ''))
    return new Response('{}', { status: 200 })
  }) as any
  const post = (extra: Record<string, unknown>, callEnv: any = env) => adminControlRoutes.request(
    'https://local.test/api/admin/scheduler-callback',
    {
      method: 'POST',
      headers: { Authorization: 'Bearer test-token-1015', 'Content-Type': 'application/json' },
      body: JSON.stringify({ task: 'pipeline', status: 'success', run_date: runDate, run_id: runId, summary: 'ok', ...extra }),
    },
    callEnv,
    { waitUntil() {}, passThroughOnException() {}, props: {} } as any,
  )
  try {
    // 1. Stale callback (409) never alerts.
    assert.equal((await post({ run_id: 'stale-run', l4_extreme_vol_admission_alert: SCHEMA_INVALID })).status, 409)
    assert.equal(deliveries.length, 0)

    // 2. Absent payload never alerts.
    assert.equal((await post({})).status, 200)
    assert.equal(deliveries.length, 0)

    // 3. Normal statistical no-evidence reasons never alert.
    for (const reason of ['insufficient_evidence', 'no_floor_lower_bound_positive']) {
      rewait()
      assert.equal(
        (await post({ l4_extreme_vol_admission_alert: { status: 'invalid', reasons: [reason] } })).status,
        200,
      )
      assert.equal(deliveries.length, 0, `${reason} must not alert`)
    }

    // 4. Operational invalid reason alerts once.
    rewait()
    assert.equal((await post({ l4_extreme_vol_admission_alert: SCHEMA_INVALID })).status, 200)
    assert.equal(deliveries.length, 1)
    assert.ok(deliveries[0].includes('L4 高波動門檻表失效：2027-01-11'))
    assert.ok(deliveries[0].includes('extreme_vol_admission_schema_invalid'))
    const key = await operatorAlertEventKey('l4-extreme-vol-admission', `${runDate}:extreme_vol_admission_schema_invalid`)
    assert.ok(kv.store.has(`operator-alert:${key}`))

    // 5. Same day + same reason deduplicates (alerts once).
    rewait()
    assert.equal((await post({ l4_extreme_vol_admission_alert: SCHEMA_INVALID })).status, 200)
    assert.equal(deliveries.length, 1, 'same day and reason alerts once')

    // 5b. CR r4 suggestion #3: blocked_gate_missing (predictions lacked gate data) also alerts once per day.
    rewait()
    assert.equal(
      (await post({ l4_extreme_vol_admission_alert: { gates: [], by_status: { blocked_gate_missing: 2 }, extreme_names: 2 } })).status,
      200,
    )
    assert.equal(deliveries.length, 2)
    assert.ok(deliveries[1].includes('blocked_gate_missing'))
    rewait()
    assert.equal(
      (await post({ l4_extreme_vol_admission_alert: { status: 'invalid', reasons: ['blocked_gate_missing'], extreme_names: 2 } })).status,
      200,
    )
    assert.equal(deliveries.length, 2, 'blocked_gate_missing deduplicates across compact and raw forms')

    // 6. Alert / KV failure never breaks callback acceptance.
    rewait()
    const brokenKv = {
      ...kv,
      async get(k: string, type?: string) { if (k.startsWith('operator-alert:')) throw new Error('kv down'); return kv.get(k, type) },
      async put(k: string, v: string) { if (k.startsWith('operator-alert:')) throw new Error('kv down'); return kv.put(k, v) },
    }
    assert.equal(
      (await post(
        { l4_extreme_vol_admission_alert: { ...SCHEMA_INVALID, reasons: ['gate_missing'] } },
        { ...env, KV: brokenKv },
      )).status,
      200,
    )
  } finally {
    globalThis.fetch = realFetch
    ops.close()
  }
})

test('helper never throws and ignores non-object payloads', async () => {
  assert.equal(await sendL4ExtremeVolAdmissionAlertIfNeeded({} as any, '2027-01-11', null), 'skipped')
  assert.equal(await sendL4ExtremeVolAdmissionAlertIfNeeded({} as any, '2027-01-11', ['x']), 'skipped')
  const throwing: any = { get KV() { throw new Error('binding exploded') } }
  assert.equal(await sendL4ExtremeVolAdmissionAlertIfNeeded(throwing, '2027-01-11', SCHEMA_INVALID), 'not_sent:alert_exception')
})
