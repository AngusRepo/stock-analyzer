import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import test from 'node:test'
import { createLocalBindings } from './sqliteTestHarness.testSupport'
import {
  officialTradingRestrictionsInFailureBackoff,
  officialTradingRestrictionsRefreshComplete,
  processUpdateBatch,
} from './updateOrchestrator'
import {
  OFFICIAL_SOURCE_FAILURE_BACKOFF_MS,
  refreshOfficialTradingRestrictions,
} from './tradingRestrictions'
import { readOfficialRestrictionReadiness } from './tradingRestrictionReadiness'
import type { Bindings } from '../types'

// Real 2026-12-03 TWSE/TPEX fixture date (test-fixtures/official-restrictions/*-20261203.json).
const TRADE_DATE = '2026-12-03'
const FINLAB_RUN_ID = 'finlab-v4-daily-20261203-1796300000000'
const at = (clock: string, day = TRADE_DATE) => Date.parse(`${day}T${clock}:00+08:00`)

const FIXTURES = new URL('../../test-fixtures/official-restrictions/', import.meta.url)
const fixtureRaw = (name: string) => readFileSync(new URL(name, FIXTURES), 'utf8')

const OFFICIAL_RESPONSES: Array<[RegExp, string]> = [
  [/announcement\/punish/, 'twse-punish-20261203.json'],
  [/announcement\/notice/, 'twse-notice-20261123-20261203.json'],
  [/afterTrading\/TWTAWU/, 'twse-twtawu-20251203-20261203.json'],
  [/tpex_disposal_information/, 'tpex-disposal-20261203.json'],
  [/tpex_trading_warning_information/, 'tpex-warning-20261203.json'],
  [/tpex_spendi_history/, 'tpex-spendi-history-20261203.json'],
]

const REGIME_ROWS = {
  futures_institutional_investors_trading_summary: 864,
  tw_option_put_call_ratio: 7,
  tw_taifex_futures_large_trader: 11985,
  tw_taifex_option_large_trader: 2720,
}
const REGIME_RECEIPT_ROWS = 15576

function isOfficialRestrictionUrl(url: string): boolean {
  return OFFICIAL_RESPONSES.some(([pattern]) => pattern.test(url))
}

function marketDb(options: { finlabRestrictionsReady?: boolean } = {}) {
  const first = (sql: string) => {
    const table = sql.match(/FROM (\w+)/)?.[1] ?? ''
    if (table === 'source_quality_metrics') {
      return options.finlabRestrictionsReady
        ? { freshness_status: 'fresh', missing_rate: 0, latest_materialization: `${TRADE_DATE}T13:00:00Z`, metrics_json: '{}' }
        : null
    }
    if (table === 'canonical_trading_restrictions') {
      return { count: 0, latest_source_date: null, latest_materialization: null }
    }
    if (/MAX\(date\) AS latest_date/.test(sql)) return { latest_date: TRADE_DATE }
    if (table === 'market_breadth') return { advance_count: 500, decline_count: 400, unchanged_count: 100, sample_size: 1000 }
    if (table === 'canonical_market_index_daily') return { count: 1 }
    if (/COUNT\(DISTINCT market_segment\)/.test(sql)) return { count: 2 }
    if (table === 'canonical_market_daily' && /ORDER BY date DESC/.test(sql)) return { date: TRADE_DATE }
    if (/COUNT\(/.test(sql)) return { count: 5000 }
    return null
  }
  const db: any = {
    prepare(sql: string) {
      let args: unknown[] = []
      const stmt: any = {
        bind(...values: unknown[]) { args = values; return stmt },
        async first() { return first(sql) },
        async all() {
          if (/FROM stock_prices\s+WHERE date = \?/.test(sql)) {
            return { success: true, results: Array.from({ length: 1800 }, (_, i) => ({ stock_id: i + 1 })) }
          }
          if (/FROM stocks\s+WHERE id IN/.test(sql)) {
            return { success: true, results: args.map((id) => ({ id, symbol: String(id), market: Number(id) <= 1000 ? 'TWSE' : 'OTC' })) }
          }
          if (/FROM canonical_regime_context_daily/.test(sql)) {
            return { success: true, results: Object.entries(REGIME_ROWS).map(([dataset, count]) => ({ dataset, count })) }
          }
          return { success: true, results: [] }
        },
        async run() { return { success: true, meta: { changes: 0 } } },
      }
      return stmt
    },
    async batch() { return [] },
  }
  return db as D1Database
}

async function createEveningFixture(t: any, options: { finlabRestrictionsReady?: boolean } = {}) {
  const mf = createLocalBindings({ d1Databases: ['OPS'] })
  t.after(() => mf.dispose())
  const ops = await mf.getD1Database('OPS')
  await ops.batch([
    ops.prepare(`CREATE TABLE pipeline_stage_runs(business_date TEXT,stage TEXT,canonical_run_id TEXT,status TEXT,cursor_key TEXT,
      processed_count INTEGER DEFAULT 0,expected_count INTEGER,persisted_count INTEGER DEFAULT 0,attempt_count INTEGER DEFAULT 0,
      lease_owner TEXT,lease_expires_at TEXT,queued_at TEXT,started_at TEXT,completed_at TEXT,last_error TEXT,updated_at TEXT,
      PRIMARY KEY(business_date,stage))`),
    ops.prepare(`CREATE TABLE source_key_report(target_date TEXT,lane TEXT,field TEXT,api_key TEXT,required INTEGER,status TEXT,
      rows INTEGER,target_rows INTEGER,latest_date TEXT,updated_at TEXT)`),
    ops.prepare(`CREATE TABLE source_diff_report(run_id TEXT,source TEXT,dataset_lane TEXT,finlab_rows INTEGER)`),
    ops.prepare('CREATE TABLE scheduler_locks(lock_key TEXT PRIMARY KEY,owner TEXT,run_date TEXT,run_id TEXT,created_at TEXT,expires_at TEXT)'),
    ops.prepare('CREATE TABLE system_logs(id INTEGER PRIMARY KEY,level TEXT,cron_name TEXT,message TEXT,meta TEXT,created_at TEXT)'),
    ops.prepare(`CREATE TABLE finlab_materialization_receipts_v1(receipt_id TEXT PRIMARY KEY,run_id TEXT,dataset TEXT,data_date TEXT,
      generated_at TEXT,row_count INTEGER,payload_checksum TEXT,filters_json TEXT,status TEXT,persisted_at TEXT)`),
    ops.prepare(`INSERT INTO finlab_materialization_receipts_v1 VALUES (?,?,'canonical_regime_context_daily',?,?,?,'sha256:test','{}','write_acknowledged',?)`)
      .bind(`${FINLAB_RUN_ID}:regime`, FINLAB_RUN_ID, TRADE_DATE, `${TRADE_DATE}T13:00:00Z`, REGIME_RECEIPT_ROWS, `${TRADE_DATE} 13:00:00`),
    ...['pe', 'pb'].map((field) => ops.prepare(`INSERT INTO source_key_report VALUES (?,?,?,?,1,'ok',5000,5000,?,?)`)
      .bind(TRADE_DATE, 'fundamental_factor_diversity', field, field, TRADE_DATE, `${TRADE_DATE}T13:00:00Z`)),
  ])

  const store = new Map<string, { value: string; expires: number }>()
  const KV = {
    async get(key: string, type?: string) {
      const hit = store.get(key)
      if (!hit || hit.expires <= Date.now()) return null
      return type === 'json' ? JSON.parse(hit.value) : hit.value
    },
    async put(key: string, value: string, putOpts?: { expirationTtl?: number }) {
      store.set(key, { value, expires: putOpts?.expirationTtl ? Date.now() + putOpts.expirationTtl * 1000 : Infinity })
    },
    async delete(key: string) { store.delete(key) },
    async list() { return { keys: [] } },
  }

  const sent: any[] = []
  const db = marketDb(options)
  const env = {
    MULTI_D1_ACTIVE_DOMAINS: 'core,market,learning,ops,execution,paper,research',
    OFFICIAL_SUPPLEMENTAL_FETCH_MODE: 'disabled',
    KV,
    DB: db,
    CORE_DB: db,
    MARKET_DB: db,
    LEARNING_DB: db,
    EXECUTION_DB: db,
    PAPER_DB: db,
    RESEARCH_DB: db,
    OPS_DB: ops,
    UPDATE_QUEUE: {
      send: async (msg: any, opts?: any) => { sent.push({ ...msg, delaySeconds: opts?.delaySeconds ?? 0 }) },
      sendBatch: async (batch: any[]) => { for (const item of batch) sent.push({ ...item.body, delaySeconds: item.delaySeconds ?? 0 }) },
    },
  } as unknown as Bindings

  let officialMode: 'ok' | 'fail_all' | 'fail_tpex' = 'ok'
  const officialRequests: string[] = []
  t.mock.method(globalThis, 'fetch', async (input: RequestInfo | URL) => {
    const url = String(input instanceof Request ? input.url : input)
    if (isOfficialRestrictionUrl(url)) {
      officialRequests.push(url)
      if (officialMode === 'fail_all') return new Response('official down', { status: 503 })
      if (officialMode === 'fail_tpex' && /tpex_/.test(url)) return new Response('tpex down', { status: 503 })
      const hit = OFFICIAL_RESPONSES.find(([pattern]) => pattern.test(url))
      return hit ? new Response(fixtureRaw(hit[1]), { status: 200 }) : new Response('not found', { status: 404 })
    }
    return new Response('unavailable', { status: 503 })
  })

  const setOfficialMode = (mode: 'ok' | 'fail_all' | 'fail_tpex') => { officialMode = mode }
  const log = (task: string) => {
    const hit = store.get(`scheduler:run:${task}:${TRADE_DATE}`)
    return hit ? JSON.parse(hit.value) : null
  }
  const setLog = (task: string, entry: Record<string, unknown>) => {
    store.set(`scheduler:run:${task}:${TRADE_DATE}`, {
      value: JSON.stringify({ task, run_date: TRADE_DATE, run_id: FINLAB_RUN_ID, ...entry }),
      expires: Infinity,
    })
  }
  const stage = async (name = 'finlab_market') => {
    const row = await ops.prepare('SELECT status,attempt_count,cursor_key,last_error FROM pipeline_stage_runs WHERE business_date=? AND stage=?')
      .bind(TRADE_DATE, name).first<any>()
    return row ? { ...row, runId: JSON.parse(row.cursor_key).runId } : null
  }
  const systemLogs = async () => (await ops.prepare("SELECT level,cron_name,message FROM system_logs WHERE cron_name != 'operator-alert'").all<any>()).results ?? []
  const clock = (ms: number) => {
    t.mock.timers.reset()
    t.mock.timers.enable({ apis: ['Date'], now: ms })
  }
  return { env, ops, sent, officialRequests, setOfficialMode, log, setLog, stage, systemLogs, clock, store }
}

const deps = {
  runMarketScreener: async () => ({}),
  runMLAndRiskV2: async () => 'ok',
} as any

const completion = () => ({
  type: 'finlab_backfill_complete',
  triggerTime: TRADE_DATE,
  runId: FINLAB_RUN_ID,
  force: false,
  cursor: 0,
  attempt: 1,
}) as any

test('Test 1 (board#866): 18:10 official fails, FinLab missing, 21:45 official recovers -> readiness passes and flow continues', async (t) => {
  const f = await createEveningFixture(t, { finlabRestrictionsReady: false })
  f.setLog('finlab-v4-backfill', { status: 'success', summary: 'FinLab V4 backfill status=ready dispatch_attempt=1' })

  // 18:10 market-close official refresh fails (partial or full) while FinLab restrictions are missing.
  f.clock(at('18:10'))
  f.setOfficialMode('fail_tpex')
  await assert.rejects(() => refreshOfficialTradingRestrictions(f.env, TRADE_DATE), /official_trading_restrictions_incomplete/)
  const after1810 = await readOfficialRestrictionReadiness(f.env.KV, TRADE_DATE)
  assert.equal(officialTradingRestrictionsRefreshComplete(after1810.refresh, after1810.checkedAt, TRADE_DATE), false)

  // 21:45 official recovers; continuation retries official BEFORE assertFinLabCanonicalReadinessReady.
  f.officialRequests.length = 0
  f.clock(at('21:45'))
  f.setOfficialMode('ok')
  await processUpdateBatch(completion(), f.env, deps)

  assert.equal(f.officialRequests.length, 6, '21:45 continuation must retry all 6 official restriction feeds')
  const after2145 = await readOfficialRestrictionReadiness(f.env.KV, TRADE_DATE)
  assert.equal(officialTradingRestrictionsRefreshComplete(after2145.refresh, after2145.checkedAt, TRADE_DATE), true)

  const stage = await f.stage()
  assert.equal(stage?.status, 'success', 'finlab_market continuation must succeed once official recovers')
  assert.equal(f.log('update')?.status, 'success', 'update scheduler log must succeed')
  assert.match(f.log('update')?.summary ?? '', /canonical_trading_restrictions:daily_micro_lane official_complete/)
  assert.ok(f.sent.some((msg) => msg.type === 'update_batch'), 'indicator queue shards must be dispatched')
  assert.equal(f.sent.filter((msg) => msg.type === 'source_readiness_retry').length, 0, 'must not fall back to readiness waiting')
})

test('Test 2 (board#866): both official and FinLab fail -> stays waiting with 5m backoff, fail-closed after cutoff, no unhandled exception', async (t) => {
  const f = await createEveningFixture(t, { finlabRestrictionsReady: false })
  f.setLog('finlab-v4-backfill', { status: 'success', summary: 'FinLab V4 backfill status=ready dispatch_attempt=1' })

  // 18:10 official fails.
  f.clock(at('18:10'))
  f.setOfficialMode('fail_all')
  await assert.rejects(() => refreshOfficialTradingRestrictions(f.env, TRADE_DATE), /official_trading_restrictions_incomplete/)

  // 21:45 continuation: >5m since 18:10 -> retries official once, fails cleanly without throwing, waits for FinLab.
  f.officialRequests.length = 0
  f.clock(at('21:45'))
  await processUpdateBatch(completion(), f.env, deps)
  assert.equal(f.officialRequests.length, 6, '21:45 retries official once after 18:10 backoff elapsed')
  let stage = await f.stage()
  assert.deepEqual([stage?.status, stage?.attempt_count], ['queued', 0], 'pre-cutoff failure must stay waiting without burning attempts')
  assert.equal(f.sent.filter((msg) => msg.type === 'source_readiness_retry').length, 1)
  assert.equal(f.sent.filter((msg) => msg.type === 'update_batch').length, 0)
  assert.match(f.log('evening-chain')?.summary ?? '', /FinLab canonical lanes waiting .*canonical_trading_restrictions:daily_micro_lane waiting/)

  // 21:47 (+2m) and 21:49 (+4m): inside #753 5-minute backoff -> 0 extra official requests.
  for (const clockStr of ['21:47', '21:49']) {
    f.officialRequests.length = 0
    f.clock(at(clockStr))
    await processUpdateBatch(completion(), f.env, deps)
    assert.equal(f.officialRequests.length, 0, `${clockStr} must honor 5m backoff and make 0 official requests`)
    stage = await f.stage()
    assert.deepEqual([stage?.status, stage?.attempt_count], ['queued', 0], `${clockStr} must remain waiting`)
  }

  // 21:51 (+6m >= 5m backoff): backoff elapsed -> retries official once, still fails cleanly -> still waiting.
  f.officialRequests.length = 0
  f.clock(at('21:51'))
  await processUpdateBatch(completion(), f.env, deps)
  assert.equal(f.officialRequests.length, 6, '21:51 after 5m backoff elapsed must retry official once')
  stage = await f.stage()
  assert.deepEqual([stage?.status, stage?.attempt_count], ['queued', 0])

  // 23:00 cutoff reached while both official and FinLab still fail -> fail-closed terminal, no unhandled exception.
  f.clock(at('23:00'))
  await processUpdateBatch(completion(), f.env, deps)
  stage = await f.stage()
  assert.equal(stage?.attempt_count, 1, 'cutoff failure must record a failed attempt')
  assert.match(stage?.last_error ?? '', /FinLab canonical daily not ready.*canonical_trading_restrictions:daily_micro_lane/)
  assert.equal(f.log('evening-chain')?.status, 'error')
  assert.match(f.log('evening-chain')?.summary ?? '', /not ready by 23:00 TW cutoff/)
  assert.equal(f.log('update')?.status, 'blocked')
  assert.equal(f.sent.filter((msg) => msg.type === 'update_batch').length, 0, 'fail-closed must never dispatch indicator queue')
  assert.ok((await f.systemLogs()).some((entry: any) => entry.level === 'error' && /not ready by 23:00 TW cutoff/.test(entry.message)))
})

test('Test 3 (board#866): official already complete at 18:10 -> 0 extra requests at 21:45 and flow continues', async (t) => {
  const f = await createEveningFixture(t, { finlabRestrictionsReady: false })
  f.setLog('finlab-v4-backfill', { status: 'success', summary: 'FinLab V4 backfill status=ready dispatch_attempt=1' })

  // 18:10 official full refresh succeeds.
  f.clock(at('18:10'))
  f.setOfficialMode('ok')
  await refreshOfficialTradingRestrictions(f.env, TRADE_DATE)
  const after1810 = await readOfficialRestrictionReadiness(f.env.KV, TRADE_DATE)
  assert.equal(officialTradingRestrictionsRefreshComplete(after1810.refresh, after1810.checkedAt, TRADE_DATE), true)

  // 21:45 continuation: official is already complete -> 0 extra official HTTP requests.
  f.officialRequests.length = 0
  f.clock(at('21:45'))
  await processUpdateBatch(completion(), f.env, deps)

  assert.equal(f.officialRequests.length, 0, 'already-complete official list must trigger 0 extra requests')
  assert.equal((await f.stage())?.status, 'success')
  assert.equal(f.log('update')?.status, 'success')
  assert.ok(f.sent.some((msg) => msg.type === 'update_batch'))
})

test('Test 4 (board#866 + #753): morning partial TPEX refresh does not mask missing evening list or trigger backoff; 21:45 retries full official and passes', async (t) => {
  const f = await createEveningFixture(t, { finlabRestrictionsReady: false })
  f.setLog('finlab-v4-backfill', { status: 'success', summary: 'FinLab V4 backfill status=ready dispatch_attempt=1' })

  // 08:50 #753 premarket 1-source refresh succeeds -> status='partial', not full readiness.
  f.clock(at('08:50'))
  f.setOfficialMode('ok')
  await refreshOfficialTradingRestrictions(f.env, TRADE_DATE, { sources: ['official.tpex_punish'] })
  const afterMorning = await readOfficialRestrictionReadiness(f.env.KV, TRADE_DATE)
  assert.equal(afterMorning.refresh?.status, 'partial')
  assert.equal(officialTradingRestrictionsRefreshComplete(afterMorning.refresh, afterMorning.checkedAt, TRADE_DATE), false)

  // 21:45 continuation: partial is NOT complete and NOT in failure backoff -> retries all 6 official feeds and succeeds.
  f.officialRequests.length = 0
  f.clock(at('21:45'))
  await processUpdateBatch(completion(), f.env, deps)

  assert.equal(f.officialRequests.length, 6)
  assert.equal((await f.stage())?.status, 'success')
  assert.equal(f.log('update')?.status, 'success')
})

test('officialTradingRestrictionsInFailureBackoff honors 5-minute window and per-date isolation', () => {
  const base = Date.parse('2026-12-03T13:45:00.000Z')
  const failedRefresh = {
    status: 'error',
    trade_date: TRADE_DATE,
    checked_at: new Date(base).toISOString(),
    source_failed_at: { 'official.tpex_punish': new Date(base).toISOString() },
  }
  assert.equal(officialTradingRestrictionsInFailureBackoff(failedRefresh, TRADE_DATE, base + 2 * 60_000, OFFICIAL_SOURCE_FAILURE_BACKOFF_MS), true)
  assert.equal(officialTradingRestrictionsInFailureBackoff(failedRefresh, TRADE_DATE, base + OFFICIAL_SOURCE_FAILURE_BACKOFF_MS - 1, OFFICIAL_SOURCE_FAILURE_BACKOFF_MS), true)
  assert.equal(officialTradingRestrictionsInFailureBackoff(failedRefresh, TRADE_DATE, base + OFFICIAL_SOURCE_FAILURE_BACKOFF_MS, OFFICIAL_SOURCE_FAILURE_BACKOFF_MS), false)
  assert.equal(officialTradingRestrictionsInFailureBackoff(failedRefresh, '2026-12-04', base + 60_000, OFFICIAL_SOURCE_FAILURE_BACKOFF_MS), false)
  assert.equal(officialTradingRestrictionsInFailureBackoff({ status: 'partial', trade_date: TRADE_DATE, checked_at: new Date(base).toISOString(), source_failed_at: {} }, TRADE_DATE, base + 60_000, OFFICIAL_SOURCE_FAILURE_BACKOFF_MS), false)
  assert.equal(officialTradingRestrictionsInFailureBackoff({ status: 'error', trade_date: TRADE_DATE, checked_at: new Date(base).toISOString() }, TRADE_DATE, base + 60_000, OFFICIAL_SOURCE_FAILURE_BACKOFF_MS), true)
})
