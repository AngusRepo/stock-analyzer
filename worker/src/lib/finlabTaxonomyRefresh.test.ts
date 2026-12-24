import assert from 'node:assert/strict'
import { test } from 'node:test'
import { adminControlRoutes } from '../routes/adminControlRoutes'
import {
  FINLAB_TAXONOMY_REFRESH_TASK,
  buildFinLabTaxonomyRefreshRequestBody,
  runFinLabTaxonomyRefresh,
} from './controllerResearchWorkflows'
import { completeFinLabTaxonomyRefresh } from './finlabTaxonomy'
import { ROTC_LISTED_AUDIT_RECEIPT_KEY, type RotcToListedAuditReceipt } from './rotcToListedAudit'
import { classifySchedulerSummary } from './schedulerRunLogger'
import type { Bindings } from '../types'

// M6: weekly FinLab industry owner refresh, then the owner projected onto core stocks.sector.

class FakeKV {
  store = new Map<string, string>()
  async get(key: string, type?: string) {
    const value = this.store.get(key)
    return value == null ? null : type === 'json' ? JSON.parse(value) : value
  }
  async put(key: string, value: string) { this.store.set(key, value) }
  async delete(key: string) { this.store.delete(key) }
  async list() { return { keys: [], list_complete: true } }
}

/** One legacy DB serves the market owner read and the core stocks projection (inactive domain routing). */
class FakeDb {
  updates: Array<[string | null, string]> = []
  constructor(
    public owner: Array<{ symbol: string; tag: string }>,
    public stocks: Array<{ symbol: string; sector: string | null; listing_market?: string | null; delisted_date?: string | null }>,
    public sessions: Array<{ session_date: string }> = [
      { session_date: '2026-12-17' },
      { session_date: '2026-12-18' },
      { session_date: '2026-12-21' },
      { session_date: '2026-12-22' },
      { session_date: '2026-12-23' },
    ],
    public listedDrifts: Array<{ stock_id: string; first_recent_date: string; latest_date: string; trading_days: number }> = [],
  ) {}
  prepare(sql: string) {
    const db = this
    const statement = {
      values: [] as unknown[],
      bind(...values: unknown[]) { statement.values = values; return statement },
      async all() {
        if (sql.includes('FROM finlab_taxonomy_tags')) return { results: db.owner }
        if (sql.includes('FROM stocks')) return { results: db.stocks }
        if (sql.includes('FROM finlab_source_sessions_v1')) return { results: db.sessions }
        if (sql.includes('FROM canonical_market_daily')) return { results: db.listedDrifts }
        return { results: [] }
      },
      async first() { return null },
      async run() {
        if (sql.includes('UPDATE stocks SET sector')) db.updates.push(statement.values as [string | null, string])
        return { success: true, results: [], meta: { changes: 1 } }
      },
    }
    return statement
  }
  async batch(statements: Array<{ run: () => Promise<unknown> }>) {
    return Promise.all(statements.map((statement) => statement.run()))
  }
}

// Prod core-db 11/30 (read-only): 3718 listed 2026-09-03 with sector NULL; 2330 already classified;
// NVDA (US, manual) has no FinLab owner industry.
function prodLikeDb(owner = [
  { symbol: '2330', tag: '半導體業' },
  { symbol: '3718', tag: '光電業' },
]) {
  return new FakeDb(owner, [
    { symbol: '2330', sector: '半導體業' },
    { symbol: '3718', sector: null },
    { symbol: 'NVDA', sector: null },
  ])
}

test('the request refreshes only the taxonomy owner, as a full snapshot, off the daily FinLab chain', () => {
  const env = {
    FINLAB_BACKFILL_LANES: 'daily_price',
    FINLAB_BACKFILL_CANONICAL_DATASETS: 'stocks,finlab_taxonomy_tags',
    FINLAB_BACKFILL_CANONICAL_LIMIT_PER_DATASET: '10',
  } as unknown as Bindings
  const body = buildFinLabTaxonomyRefreshRequestBody(env, '2026-12-06')
  // Fixed in code: the archive env (whose default dataset list writes `stocks`) never widens it.
  assert.equal(body.lanes, 'security_master,taxonomy_expansion')
  assert.equal(body.canonical_datasets, 'finlab_taxonomy_tags')
  assert.equal('canonical_limit_per_dataset' in body, false, 'a limit would turn off the full-snapshot prune guard')
  assert.equal(body.callback_task, FINLAB_TAXONOMY_REFRESH_TASK)
  assert.equal(body.post_writebacks, false)
  assert.equal(body.run_date, '2026-12-06')
  assert.equal(body.continue_evening_chain, undefined)
  assert.equal(body.daily_source_refresh, undefined)
  assert.match(String(body.run_id), /^finlab-v4-taxonomy-weekly-20261206-\d+$/)
  assert.doesNotMatch(String(body.run_id), /-(?:3y|daily)-/, 'the sequence refresh spawns only for -3y-/-daily- runs')
  assert.throws(() => buildFinLabTaxonomyRefreshRequestBody(env, '12/06'), /YYYY-MM-DD/)
})

test('dispatch posts the taxonomy body to the controller and waits for its own callback', async (t) => {
  const sent: any[] = []
  t.mock.method(globalThis, 'fetch', async (url: string, init: RequestInit) => {
    sent.push({ url: String(url), body: JSON.parse(String(init.body)) })
    return Response.json({ status: 'spawned', run_id: sent[0].body.run_id, function_call_id: 'fc-tax' })
  })
  const env = { ML_CONTROLLER_URL: 'https://controller.invalid', FINLAB_BACKFILL_MODAL_TRIGGER_ENABLED: '1', KV: new FakeKV() } as unknown as Bindings
  const summary = await runFinLabTaxonomyRefresh(env, '2026-12-06')
  assert.equal(sent.length, 1)
  assert.match(sent[0].url, /\/finlab\/backfill\/run$/)
  assert.equal(sent[0].body.canonical_datasets, 'finlab_taxonomy_tags')
  assert.equal(classifySchedulerSummary(summary), 'triggered')
  assert.match(summary, new RegExp(`run_id=${sent[0].body.run_id} function_call_id=fc-tax`))
})

test('dispatch fails plainly when the controller rejects it or FinLab dispatch is disabled', async (t) => {
  t.mock.method(globalThis, 'fetch', async () => new Response('<!DOCTYPE html><html>Error 502</html>', { status: 502 }))
  const env = { ML_CONTROLLER_URL: 'https://controller.invalid', FINLAB_BACKFILL_MODAL_TRIGGER_ENABLED: '1' } as unknown as Bindings
  assert.equal(classifySchedulerSummary(await runFinLabTaxonomyRefresh(env, '2026-12-06')), 'error')
  await assert.rejects(runFinLabTaxonomyRefresh({ ML_CONTROLLER_URL: 'https://controller.invalid' } as unknown as Bindings, '2026-12-06'),
    /FINLAB_BACKFILL_MODAL_TRIGGER_ENABLED not enabled/)
})

test('completion: a new listing takes its owner industry, a classified stock is untouched, a stock without owner stays NULL', async () => {
  const db = prodLikeDb()
  const kv = new FakeKV()
  const result = await completeFinLabTaxonomyRefresh({ DB: db, KV: kv } as unknown as Bindings, 'FinLab V4 backfill run_id=r1')
  assert.equal(result.status, 'success')
  // Only 3718 (NULL -> 光電業) changes; 2330 keeps its sector; NVDA stays NULL (no second sector source).
  assert.deepEqual(db.updates, [['光電業', '3718']])
  assert.match(result.summary, /projection canonical_symbols=2 core_symbols=3 updated=1 cleared=0 rotc_listed_drift=0$/)
  assert.equal(result.rotc_listed_audit?.drift_count, 0)
  const receipt = await kv.get(ROTC_LISTED_AUDIT_RECEIPT_KEY, 'json') as RotcToListedAuditReceipt
  assert.equal(receipt.drift_count, 0)
  assert.equal(receipt.read_only, true)
})

test('completion: ROTC-to-listed drift writes receipt and triggers operator alert without modifying stocks.listing_market', async () => {
  const db = new FakeDb(
    [{ symbol: '2330', tag: '半導體業' }],
    [
      { symbol: '2330', sector: '半導體業', listing_market: 'TWSE' },
      { symbol: '8058', sector: null, listing_market: 'ROTC' },
    ],
    undefined,
    [{ stock_id: '8058', first_recent_date: '2026-12-17', latest_date: '2026-12-23', trading_days: 5 }],
  )
  const kv = new FakeKV()
  const alerted: string[] = []
  const result = await completeFinLabTaxonomyRefresh(
    { DB: db, KV: kv } as unknown as Bindings,
    'FinLab V4 backfill run_id=r2',
    {
      runId: 'r2',
      runDate: '2026-12-27',
      auditDeps: {
        sendOnce: async (_env, _key, _src, msg) => { alerted.push(msg); return 'discord' },
        writeLog: async () => {},
      },
    },
  )
  assert.equal(result.status, 'success')
  assert.deepEqual(db.updates, [])
  assert.match(result.summary, /rotc_listed_drift=1 rotc_listed_symbols=8058$/)
  assert.equal(alerted.length, 1)
  assert.match(alerted[0], /8058/)
  const receipt = await kv.get(ROTC_LISTED_AUDIT_RECEIPT_KEY, 'json') as RotcToListedAuditReceipt
  assert.equal(receipt.drift_count, 1)
  assert.equal(receipt.symbols[0].symbol, '8058')
  assert.equal(receipt.read_only, true)
})

test('completion: an empty owner is an error and writes nothing', async () => {
  const db = prodLikeDb([])
  const result = await completeFinLabTaxonomyRefresh({ DB: db, KV: new FakeKV() } as unknown as Bindings, 's')
  assert.equal(result.status, 'error')
  assert.match(String(result.error), /sector_projection_failed: finlab_taxonomy_owner_empty:industry/)
  assert.deepEqual(db.updates, [])
})

async function postCallback(db: FakeDb, kv: FakeKV, body: Record<string, unknown>) {
  return adminControlRoutes.request('/api/admin/scheduler-callback', {
    method: 'POST',
    headers: { Authorization: 'Bearer test-token', 'Content-Type': 'application/json' },
    body: JSON.stringify(body),
  }, { STOCKVISION_AUTH_TOKEN: 'test-token', KV: kv, DB: db } as any)
}

function loggedRuns(kv: FakeKV) {
  return [...kv.store.entries()]
    .filter(([key]) => key.includes(FINLAB_TAXONOMY_REFRESH_TASK))
    .map(([, value]) => value)
    .join('\n')
}

test('callback: a successful refresh projects the owner before the run is logged', async () => {
  const db = prodLikeDb()
  const kv = new FakeKV()
  const response = await postCallback(db, kv, {
    task: FINLAB_TAXONOMY_REFRESH_TASK, status: 'success', run_id: 'finlab-v4-taxonomy-weekly-20261206-1',
    run_date: '2026-12-06', summary: 'FinLab V4 backfill run_id=finlab-v4-taxonomy-weekly-20261206-1 status=ready',
  })
  assert.equal(response.status, 200)
  assert.deepEqual(db.updates, [['光電業', '3718']])
  assert.match(loggedRuns(kv), /projection canonical_symbols=2 core_symbols=3 updated=1 cleared=0/)
  // The daily FinLab head is never touched by this task.
  assert.equal([...kv.store.keys()].some((key) => key.includes('finlab-v4-backfill')), false)
})

test('callback: a failed refresh leaves stocks.sector alone', async () => {
  const db = prodLikeDb()
  const kv = new FakeKV()
  await postCallback(db, kv, {
    task: FINLAB_TAXONOMY_REFRESH_TASK, status: 'error', run_id: 'finlab-v4-taxonomy-weekly-20261206-2',
    run_date: '2026-12-06', summary: 'partial_failed', error: 'finlab_taxonomy_tags blocked',
  })
  assert.deepEqual(db.updates, [])
  assert.match(loggedRuns(kv), /"status":"error"/)
})
