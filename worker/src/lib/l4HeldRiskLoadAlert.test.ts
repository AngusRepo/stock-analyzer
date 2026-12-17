import test from 'node:test'
import assert from 'node:assert/strict'
import { DatabaseSync } from 'node:sqlite'
import { readFileSync } from 'node:fs'
import { fileURLToPath } from 'node:url'
import { dirname, join } from 'node:path'

import { formatL4HeldRiskLoadAlertMessage, sendL4HeldRiskLoadAlertIfNeeded } from './l4HeldRiskLoadAlert'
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

const HELD = { status: 'd1_load_failed', load_error: 'http_503', held_symbols: 2, risk_price_source: 'sealed_capture' }

test('message names the fallback, count and error code only', () => {
  assert.equal(formatL4HeldRiskLoadAlertMessage('2026-12-14', HELD),
    'L4 持股風控 D1 讀取失敗：2026-12-14；2 檔候選外持股改用封存 capture 價格，配置照常；原因 http_503')
  const leaked = formatL4HeldRiskLoadAlertMessage('2026-12-14', { ...HELD, load_error: 'D1 request failed: https://x.example/sql' })
  assert.ok(!leaked.includes('x.example') && leaked.endsWith('原因 unknown'))
})

test('pipeline callback alerts once per day, skips absent/ok/stale, and survives alert failure', async () => {
  const runDate = '2026-12-14'
  const runId = 'pipeline-run-673'
  const ops = new DatabaseSync(':memory:')
  ops.exec(OPS_SCHEMA)
  ops.prepare(`INSERT INTO pipeline_stage_runs (business_date, stage, canonical_run_id, status)
               VALUES (?, 'pipeline_execution', ?, 'waiting')`).run(runDate, runId)
  const rewait = () => ops.prepare(`UPDATE pipeline_stage_runs SET status='waiting'
                                    WHERE business_date=? AND stage='pipeline_execution'`).run(runDate)
  const kv = memoryKv()
  const env: any = {
    STOCKVISION_AUTH_TOKEN: 'test-token-673',
    DISCORD_WEBHOOK_URL: 'https://discord.example/webhook-673',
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
      headers: { Authorization: 'Bearer test-token-673', 'Content-Type': 'application/json' },
      body: JSON.stringify({ task: 'pipeline', status: 'success', run_date: runDate, run_id: runId, summary: 'ok', ...extra }),
    },
    callEnv,
    { waitUntil() {}, passThroughOnException() {}, props: {} } as any,
  )
  try {
    assert.equal((await post({ run_id: 'stale-run', l4_held_risk_load: HELD })).status, 409)
    assert.equal(deliveries.length, 0)

    assert.equal((await post({})).status, 200)
    assert.equal(deliveries.length, 0)

    rewait()
    assert.equal((await post({ l4_held_risk_load: { ...HELD, status: 'ok' } })).status, 200)
    assert.equal(deliveries.length, 0)

    rewait()
    assert.equal((await post({ l4_held_risk_load: HELD })).status, 200)
    assert.equal(deliveries.length, 1)
    assert.ok(deliveries[0].includes('L4 持股風控 D1 讀取失敗：2026-12-14；2 檔候選外持股改用封存 capture 價格'))
    const key = await operatorAlertEventKey('l4-held-risk-load', `${runDate}:d1_load_failed`)
    assert.ok(kv.store.has(`operator-alert:${key}`))

    rewait()
    assert.equal((await post({ l4_held_risk_load: HELD })).status, 200)
    assert.equal(deliveries.length, 1, 'same day and status alerts once')

    rewait()
    const brokenKv = {
      ...kv,
      async get(k: string, type?: string) { if (k.startsWith('operator-alert:')) throw new Error('kv down'); return kv.get(k, type) },
      async put(k: string, v: string) { if (k.startsWith('operator-alert:')) throw new Error('kv down'); return kv.put(k, v) },
    }
    assert.equal((await post({ l4_held_risk_load: { ...HELD, load_error: 'network_error', status: 'd1_load_failed_2' } },
      { ...env, KV: brokenKv })).status, 200)
  } finally {
    globalThis.fetch = realFetch
    ops.close()
  }
})

test('helper never throws and ignores non-object payloads', async () => {
  assert.equal(await sendL4HeldRiskLoadAlertIfNeeded({} as any, '2026-12-14', null), 'skipped')
  assert.equal(await sendL4HeldRiskLoadAlertIfNeeded({} as any, '2026-12-14', ['x']), 'skipped')
  const throwing: any = { get KV() { throw new Error('binding exploded') } }
  assert.equal(await sendL4HeldRiskLoadAlertIfNeeded(throwing, '2026-12-14', HELD), 'not_sent:alert_exception')
})
