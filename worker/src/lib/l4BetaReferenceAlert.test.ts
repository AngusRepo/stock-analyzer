import test from 'node:test'
import assert from 'node:assert/strict'
import { DatabaseSync } from 'node:sqlite'
import { readFileSync } from 'node:fs'
import { fileURLToPath } from 'node:url'
import { dirname, join } from 'node:path'

import {
  formatL4BetaReferenceAlertMessage,
  sendL4BetaReferenceAlertIfNeeded,
} from './l4BetaReferenceAlert'
import { operatorAlertEventKey } from './operatorAlert'
import { adminControlRoutes } from '../routes/adminControlRoutes'

const ROOT = join(dirname(fileURLToPath(import.meta.url)), '..', '..')
const OPS_SCHEMA = readFileSync(join(ROOT, 'domain-schemas', 'ops.sql'), 'utf8')

function createMemoryKv() {
  const store = new Map<string, string>()
  return {
    store,
    async get(key: string, type?: string) {
      const value = store.get(key)
      if (value === undefined) return null
      return type === 'json' ? JSON.parse(value) : value
    },
    async put(key: string, value: string) {
      store.set(key, String(value))
    },
    async delete(key: string) {
      store.delete(key)
    },
  }
}

function createSqliteD1(db: DatabaseSync) {
  const stmt = (sql: string, params: unknown[] = []) => ({
    bind(...args: unknown[]) { return stmt(sql, args) },
    async first<T = Record<string, unknown>>() {
      const row = db.prepare(sql).get(...(params as any[]))
      return (row ?? null) as T | null
    },
    async all<T = Record<string, unknown>>() {
      const results = db.prepare(sql).all(...(params as any[]))
      return { success: true, results: results as T[], meta: { changes: 0 } }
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

function makeCallbackFixture(runDate = '2026-10-20', runId = 'pipeline-run-667') {
  const opsSql = new DatabaseSync(':memory:')
  opsSql.exec(OPS_SCHEMA)
  opsSql.prepare(
    `INSERT INTO pipeline_stage_runs (business_date, stage, canonical_run_id, status)
     VALUES (?, 'pipeline_execution', ?, 'waiting')`,
  ).run(runDate, runId)
  const kv = createMemoryKv()
  const env: any = {
    STOCKVISION_AUTH_TOKEN: 'test-token-667',
    DISCORD_WEBHOOK_URL: 'https://discord.example/webhook-667',
    UPDATE_QUEUE: { send: async () => {} },
    KV: kv,
    OPS_DB: createSqliteD1(opsSql),
    DB: createSqliteD1(opsSql),
  }
  return { opsSql, kv, env, runDate, runId }
}

test('formatL4BetaReferenceAlertMessage renders Option A & halt wording and sanitizes error strings', () => {
  const d1Msg = formatL4BetaReferenceAlertMessage('2026-10-20', {
    status: 'd1_load_failed',
    symbol: '0050',
    load_error: 'TimeoutError',
    observations: 60,
    beta_arm_ids: ['beta60'],
  })
  assert.equal(d1Msg, 'L4 β 參考（0050）D1 讀取失敗：2026-10-20；β 臂（beta60）照常；原因 TimeoutError')

  const unavailMsg = formatL4BetaReferenceAlertMessage('2026-10-20', {
    status: 'reference_unavailable',
    symbol: '0050',
    load_error: null,
    observations: 0,
    beta_arm_ids: ['beta60'],
  })
  assert.equal(unavailMsg, 'L4 β 參考（0050）封存資料不可用：2026-10-20；β 臂（beta60）今天停新買；原因 observations=0')

  const sanitized = formatL4BetaReferenceAlertMessage('2026-10-20', {
    status: 'd1_load_failed',
    symbol: '0050',
    load_error: 'RuntimeError: https://secret.example/sql',
    observations: 60,
    beta_arm_ids: ['beta60'],
  })
  assert.ok(!sanitized.includes('secret.example'))
  assert.ok(sanitized.endsWith('原因 unknown'))
})

test('pipeline callback triggers sendOperatorAlertOnce once per day/status, skips absent/ok/stale, and survives alert errors', async () => {
  const f = makeCallbackFixture()
  const deliveries: Array<{ url: string; content: string }> = []
  const origFetch = globalThis.fetch
  let failFetch = false

  globalThis.fetch = (async (input: any, init?: any) => {
    const url = String(typeof input === 'string' ? input : input?.url ?? '')
    if (url.includes('discord.example')) {
      if (failFetch) throw new Error('simulated alert channel crash')
      const parsed = JSON.parse(String(init?.body ?? '{}'))
      deliveries.push({ url, content: String(parsed.content ?? '') })
      return new Response('{}', { status: 200 })
    }
    return new Response('{}', { status: 200 })
  }) as any

  const post = (extra: Record<string, unknown>, overrides: Record<string, unknown> = {}) =>
    adminControlRoutes.request(
      'https://local.test/api/admin/scheduler-callback',
      {
        method: 'POST',
        headers: {
          Authorization: 'Bearer test-token-667',
          'Content-Type': 'application/json',
        },
        body: JSON.stringify({
          task: 'pipeline',
          status: 'success',
          run_date: f.runDate,
          run_id: f.runId,
          summary: 'ok',
          ...overrides,
          ...extra,
        }),
      },
      f.env,
      { waitUntil() {}, passThroughOnException() {}, props: {} } as any,
    )

  try {
    // 1. Stale callback with l4_beta_reference -> 409, 0 alerts sent.
    const staleRes = await post(
      {
        l4_beta_reference: {
          status: 'd1_load_failed',
          symbol: '0050',
          load_error: 'TimeoutError',
          observations: 60,
          beta_arm_ids: ['beta60'],
        },
      },
      { run_id: 'stale-run-id' },
    )
    assert.equal(staleRes.status, 409)
    assert.equal(deliveries.length, 0)

    // 2. Plain success callback without l4_beta_reference -> 200, 0 alerts sent.
    const plainRes = await post({})
    assert.equal(plainRes.status, 200)
    assert.equal(deliveries.length, 0)

    // Reset waiting state for next accepted callback test.
    f.opsSql.prepare(
      `UPDATE pipeline_stage_runs SET status='waiting' WHERE business_date=? AND stage='pipeline_execution'`,
    ).run(f.runDate)

    // 3. Callback with status='ok' -> 200, 0 alerts sent.
    const okRes = await post({
      l4_beta_reference: {
        status: 'ok',
        symbol: '0050',
        load_error: null,
        observations: 60,
        beta_arm_ids: ['beta60'],
      },
    })
    assert.equal(okRes.status, 200)
    assert.equal(deliveries.length, 0)

    // 4. Callback with status='d1_load_failed' -> 200, 1 alert delivered with exact event key.
    f.opsSql.prepare(
      `UPDATE pipeline_stage_runs SET status='waiting' WHERE business_date=? AND stage='pipeline_execution'`,
    ).run(f.runDate)
    const d1FailPayload = {
      status: 'd1_load_failed',
      symbol: '0050',
      load_error: 'TimeoutError',
      observations: 60,
      beta_arm_ids: ['beta60'],
    }
    const failRes1 = await post({ l4_beta_reference: d1FailPayload })
    assert.equal(failRes1.status, 200)
    assert.equal(deliveries.length, 1)
    assert.ok(deliveries[0].content.includes('L4 β 參考（0050）D1 讀取失敗：2026-10-20；β 臂（beta60）照常；原因 TimeoutError'))
    const expectedKey = await operatorAlertEventKey('l4-beta-reference', `${f.runDate}:d1_load_failed`)
    assert.ok(f.kv.store.has(`operator-alert:${expectedKey}`), `missing dedup marker operator-alert:${expectedKey}`)

    // 5. Second callback on the same day with same status -> deduped (still 1 alert total).
    f.opsSql.prepare(
      `UPDATE pipeline_stage_runs SET status='waiting' WHERE business_date=? AND stage='pipeline_execution'`,
    ).run(f.runDate)
    const failRes2 = await post({ l4_beta_reference: d1FailPayload })
    assert.equal(failRes2.status, 200)
    assert.equal(deliveries.length, 1)

    // 6. Alert delivery / KV throws -> callback STILL returns 200!
    f.opsSql.prepare(
      `UPDATE pipeline_stage_runs SET status='waiting' WHERE business_date=? AND stage='pipeline_execution'`,
    ).run(f.runDate)
    failFetch = true
    const brokenAlertEnv = {
      ...f.env,
      KV: {
        ...f.kv,
        async get(key: string, type?: string) {
          if (key.startsWith('operator-alert:')) throw new Error('kv exploded')
          return f.kv.get(key, type)
        },
        async put(key: string, value: string) {
          if (key.startsWith('operator-alert:')) throw new Error('kv exploded')
          return f.kv.put(key, value)
        },
      },
    }
    const thrownRes = await adminControlRoutes.request(
      'https://local.test/api/admin/scheduler-callback',
      {
        method: 'POST',
        headers: {
          Authorization: 'Bearer test-token-667',
          'Content-Type': 'application/json',
        },
        body: JSON.stringify({
          task: 'pipeline',
          status: 'success',
          run_date: f.runDate,
          run_id: f.runId,
          summary: 'ok',
          l4_beta_reference: {
            status: 'reference_unavailable',
            symbol: '0050',
            load_error: null,
            observations: 0,
            beta_arm_ids: ['beta60'],
          },
        }),
      },
      brokenAlertEnv,
      { waitUntil() {}, passThroughOnException() {}, props: {} } as any,
    )
    assert.equal(thrownRes.status, 200)

    // Direct helper also never throws when KV marker read throws (operatorAlert R4-3 returns 'skipped')
    // or when fetch throws (returns 'not_sent:delivery_failed').
    const directRes = await sendL4BetaReferenceAlertIfNeeded(brokenAlertEnv, f.runDate, {
      status: 'reference_unavailable',
      symbol: '0050',
      observations: 0,
      beta_arm_ids: ['beta60'],
    })
    assert.equal(directRes, 'skipped')

    const fetchFailRes = await sendL4BetaReferenceAlertIfNeeded(f.env, f.runDate, {
      status: 'reference_unavailable',
      symbol: '0050',
      observations: 0,
      beta_arm_ids: ['beta60'],
    })
    assert.equal(fetchFailRes, 'not_sent:delivery_failed')
  } finally {
    globalThis.fetch = origFetch
    f.opsSql.close()
  }
})
