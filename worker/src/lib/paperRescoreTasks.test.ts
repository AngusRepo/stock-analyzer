import assert from 'node:assert/strict'
import test from 'node:test'
import { DatabaseSync } from 'node:sqlite'
import type { Bindings } from '../types'
import { withPaperExecutionScope, type PaperExecutionPorts } from './paperExecutionScope'
import { evaluateIntradayExitAlerts, runIntradayRescore } from './paperRescoreTasks'
import { applySwingDecay, assessSwingExit, SWING_POLICY_VERSION, swingDecayEvidence, swingDecayExitOpenMs, swingExitRules, type SwingPositionState } from './paperSwingPolicy'
import { R33_ROSTER_ISOTONIC, R33_MODEL_SCHEMA } from './paperStrategyMode'
import { L4_ACCEPTANCE_CHECKS, L4_R33_FEATURE_SCHEMA } from './l4ReleaseEvidence'
import { buildChampionTradingConfig, type TradingConfig } from './tradingConfig'
import { withSwingExit } from './swingExitConfig.testSupport'
import { withR33LossGuard } from './r33LossGuard.testSupport'

class SqlStatement {
  constructor(readonly db: DatabaseSync, readonly sql: string, readonly args: unknown[] = []) {}
  bind(...args: unknown[]) { return new SqlStatement(this.db, this.sql, args) }
  async first<T = any>(col?: string): Promise<T | null> {
    const row = this.db.prepare(this.sql).get(...(this.args as any[])) as any
    return col ? (row?.[col] ?? null) : (row ?? null)
  }
  async all<T = any>() {
    return { results: this.db.prepare(this.sql).all(...(this.args as any[])) as T[], success: true }
  }
  async run() {
    const r = this.db.prepare(this.sql).run(...(this.args as any[])) as any
    return { success: true, meta: { changes: Number(r.changes), last_row_id: Number(r.lastInsertRowid) } }
  }
}

function makeSwingLifecycle(state: SwingPositionState) {
  return JSON.stringify({ swing: state })
}

function makeR33Plan(signalDate: string, targets: Record<string, { expected_return_gross?: number | null; ehat_missing_reason?: string }>) {
  return JSON.stringify({
    signal_date: signalDate,
    r33_projection: { version: 'r33-test' },
    targets,
  })
}

function createFixture(options: {
  today?: string
  nowIso?: string
  cfgOverrides?: Partial<TradingConfig>
  holidays?: string[]
  quotes?: Record<string, { last?: number | null; bid?: number | null; ask?: number | null }>
} = {}) {
  const today = options.today ?? '2026-12-22' // Tuesday
  const nowMs = Date.parse(options.nowIso ?? `${today}T10:00:00+08:00`)
  const sql = new DatabaseSync(':memory:')
  sql.exec(`
    CREATE TABLE paper_accounts(id INTEGER PRIMARY KEY, cash REAL, initial_cash REAL);
    INSERT INTO paper_accounts VALUES(1, 500000, 1000000);
    CREATE TABLE paper_positions(
      account_id INTEGER, symbol TEXT, name TEXT, shares REAL, avg_cost REAL,
      entry_price REAL, entry_date TEXT, initial_stop REAL, trailing_stop REAL,
      tp1_price REAL, tp1_hit INTEGER DEFAULT 0, trade_lifecycle_json TEXT,
      PRIMARY KEY(account_id, symbol)
    );
    CREATE TABLE paper_orders(id INTEGER PRIMARY KEY AUTOINCREMENT, account_id INTEGER, symbol TEXT, side TEXT, shares REAL, price REAL);
    CREATE TABLE paper_settlements(id INTEGER PRIMARY KEY AUTOINCREMENT, account_id INTEGER, symbol TEXT, amount REAL);
    CREATE TABLE paper_execution_events(id INTEGER PRIMARY KEY AUTOINCREMENT, account_id INTEGER, symbol TEXT, event_type TEXT);
    CREATE TABLE l4_portfolio_plans_v1(
      plan_id TEXT PRIMARY KEY, account_id INTEGER, signal_date TEXT,
      activated INTEGER DEFAULT 1, payload_json TEXT
    );
  `)

  const db = {
    prepare: (q: string) => new SqlStatement(sql, q),
    batch: async (stmts: SqlStatement[]) => Promise.all(stmts.map(s => s.run())),
  } as unknown as D1Database

  const r33Models = ['LightGBM', 'ExtraTrees', 'TabM', 'GNN'] as const
  const r33Checksum = 'b'.repeat(64)
  const r33Receipt = {
    schema_version: 'l4-paper-acceptance-v1',
    feature_schema: L4_R33_FEATURE_SCHEMA,
    model_checksum: r33Checksum,
    checks: Object.fromEntries(L4_ACCEPTANCE_CHECKS.map(k => [k, true])),
    acceptance_mode: 'paper_experiment',
    efficacy_status: 'unproven',
    experiment_authorization: { approved: true, scope: 'paper', model_checksum: r33Checksum, source_reference: 'synthetic-test-only' },
  }
  const r33L4 = {
    scope: 'paper',
    policy_schema: 'l4-distribution-policy-v2',
    operating_mode: R33_ROSTER_ISOTONIC,
    strategy_role: 'B',
    constraints: {
      risk_aversion: 2,
      alpha_strength: 1,
      turnover_penalty: 0,
      l2_penalty: 0,
      return_history_lookback_sessions: 252,
      cost_objective: 'entry_round_trip_v1',
    },
    opb: {
      schema_version: 'l4-opb-relative-arms-v2',
      enabled: true,
      reward_window_observations: 60,
      reward_half_life_observations: 20,
      arms: [{ id: 'base' }],
    },
    artifact: {
      schema_version: 'l4-distribution-v1',
      feature_schema: L4_R33_FEATURE_SCHEMA,
      model: {
        schema_version: R33_MODEL_SCHEMA,
        model_order: [...r33Models],
        feature_names: [...r33Models.flatMap(m => [`${m}_z`, `${m}_available`]), 'score'],
      },
      model_checksum: r33Checksum,
      l3_identity: {
        artifact_id: 'r33-roster:c1:0123456789abcdef',
        cohort_id: 'c1',
        payload_checksum: 'd'.repeat(64),
        base_artifact_set_checksum: 'e'.repeat(64),
      },
      release: {
        scope: 'paper',
        decision: 'PASS',
        model_checksum: r33Checksum,
        acceptance_mode: 'paper_experiment',
        efficacy_status: 'unproven',
        validation_receipt: r33Receipt,
        validation_receipt_checksum: 'f'.repeat(64),
      },
    },
  }
  const baseCfg = withR33LossGuard(withSwingExit(buildChampionTradingConfig({
    position: { maxPositions: 5 } as any,
    circuit: { positionScales: { highVol: 0.5, severeHighVol: 0.5, momentumZone: { RED: 0.3, YELLOW: 0.7 }, lossStreak: 0.5 } } as any,
    l4Distribution: r33L4 as any,
    intraday: { rescoreEnabled: true, rescoreCooldownMin: 60 },
    ...options.cfgOverrides,
  })))
  delete (baseCfg.position as any).maxPctOfPortfolio
  const kvStore = new Map<string, { value: string; expiresAtMs: number | null }>([
    ['trading:config', { value: JSON.stringify(baseCfg), expiresAtMs: null }],
  ])
  for (const h of options.holidays ?? []) {
    kvStore.set(`holiday:${h}`, { value: '1', expiresAtMs: null })
  }

  let clockMs = nowMs
  const kv = {
    get: async (key: string, type?: string) => {
      const entry = kvStore.get(key)
      if (!entry) return null
      if (entry.expiresAtMs != null && entry.expiresAtMs <= clockMs) {
        kvStore.delete(key)
        return null
      }
      return type === 'json' ? JSON.parse(entry.value) : entry.value
    },
    put: async (key: string, value: string, opts?: { expirationTtl?: number }) => {
      kvStore.set(key, {
        value,
        expiresAtMs: opts?.expirationTtl != null ? clockMs + opts.expirationTtl * 1000 : null,
      })
    },
    delete: async (key: string) => { kvStore.delete(key) },
    list: async (opts?: { prefix?: string }) => ({
      keys: [...kvStore.keys()]
        .filter(k => !opts?.prefix || k.startsWith(opts.prefix))
        .map(name => ({ name })),
      list_complete: true,
    }),
  } as unknown as KVNamespace

  const quotes = options.quotes ?? {}
  const brokerCalls: string[] = []
  const discordMessages: string[] = []

  const env = {
    DB: db,
    PAPER_DB: db,
    EXECUTION_DB: db,
    KV: kv,
    SHIOAJI_PROXY_URL: 'https://broker.fixture',
    PROXY_SERVICE_TOKEN: 'fixture-token',
    DISCORD_WEBHOOK_URL: 'https://discord.fixture/webhook',
  } as unknown as Bindings

  const originalFetch = globalThis.fetch
  const mockFetch: typeof fetch = async (input, init) => {
    const url = String(input)
    if (url === 'https://discord.fixture/webhook') {
      const body = JSON.parse(String(init?.body ?? '{}'))
      discordMessages.push(String(body.content ?? ''))
      return new Response('', { status: 204 })
    }
    if (url.startsWith('https://broker.fixture/')) {
      brokerCalls.push(url)
      if (url.endsWith('/snapshots')) {
        const data: Record<string, any> = {}
        for (const [sym, q] of Object.entries(quotes)) {
          if (q.last != null) {
            data[sym] = {
              last: q.last,
              close: q.last,
              open: q.last,
              high: q.last,
              low: q.last,
              bid: q.bid ?? q.last,
              ask: q.ask ?? q.last,
              total_volume: 1000,
              source_time: new Date(clockMs).toISOString(),
              quote_age_ms: 0,
              source_age_ms: 0,
            }
          }
        }
        return new Response(JSON.stringify({ data }), { status: 200, headers: { 'content-type': 'application/json' } })
      }
      if (url.endsWith('/orderbooks')) {
        const data: Record<string, any> = {}
        for (const [sym, q] of Object.entries(quotes)) {
          if (q.last != null) {
            data[sym] = { bid: q.bid ?? q.last, ask: q.ask ?? q.last }
          }
        }
        return new Response(JSON.stringify({ data }), { status: 200, headers: { 'content-type': 'application/json' } })
      }
      return new Response(JSON.stringify({ data: {} }), { status: 200, headers: { 'content-type': 'application/json' } })
    }
    throw new Error(`unexpected fetch in test: ${url}`)
  }

  const runScoped = async <T>(fn: () => Promise<T>): Promise<T> => {
    globalThis.fetch = mockFetch
    const ports: PaperExecutionPorts = {
      environment: env,
      accountId: 1,
      nowMs: clockMs,
      databases: { core: db, paper: db, market: db, execution: db, ops: db },
      fetchFrozen: mockFetch,
    }
    try {
      const outcome = await withPaperExecutionScope(ports, fn)
      for (const n of outcome.notifications) {
        if (n.channel === 'discord') discordMessages.push(n.message)
      }
      return outcome.result
    } finally {
      globalThis.fetch = originalFetch
    }
  }

  const addPosition = (symbol: string, state: SwingPositionState) => {
    sql.prepare(`
      INSERT INTO paper_positions(account_id, symbol, name, shares, avg_cost, entry_price, entry_date, trade_lifecycle_json)
      VALUES(1, ?, ?, 1000, ?, ?, ?, ?)
    `).run(symbol, `Name-${symbol}`, state.entryPrice, state.entryPrice, state.entryDate, makeSwingLifecycle(state))
  }

  const addPlan = (planId: string, signalDate: string, payloadJson: string, activated = 1) => {
    sql.prepare(`
      INSERT INTO l4_portfolio_plans_v1(plan_id, account_id, signal_date, activated, payload_json)
      VALUES(?, 1, ?, ?, ?)
    `).run(planId, signalDate, activated, payloadJson)
  }

  const snapshotPaperTables = () => JSON.stringify({
    accounts: sql.prepare('SELECT * FROM paper_accounts ORDER BY id').all(),
    positions: sql.prepare('SELECT * FROM paper_positions ORDER BY account_id, symbol').all(),
    orders: sql.prepare('SELECT * FROM paper_orders ORDER BY id').all(),
    settlements: sql.prepare('SELECT * FROM paper_settlements ORDER BY id').all(),
    events: sql.prepare('SELECT * FROM paper_execution_events ORDER BY id').all(),
  })

  return {
    sql, env, cfg: baseCfg, kvStore, brokerCalls, discordMessages,
    today,
    setClockMs: (ms: number) => { clockMs = ms },
    addPosition, addPlan, runScoped, snapshotPaperTables,
    close: () => sql.close(),
  }
}

test('classifies all four statuses (EXIT_PENDING, EHAT_NEGATIVE, HOLD, NO_DATA) with no near-stop threshold and no intraday:warn writes', async () => {
  const f = createFixture({
    today: '2026-12-22',
    quotes: {
      '2330': { last: 105 },   // EXIT_PENDING (existing pendingExit)
      '2317': { last: 99 },    // EHAT_NEGATIVE (ehat <= 0)
      '2454': { last: 92.5 },  // HOLD (0.54% above stop 92 -> no artificial near-stop threshold!)
      '2308': { last: 101 },   // NO_DATA (missing target in plan)
    },
  })
  try {
    f.addPosition('2330', {
      policy: SWING_POLICY_VERSION, entryDate: '2026-12-15', entryPrice: 100, entryOrLow: 98,
      pendingExit: { reason: 'swing_ehat_decay', notBeforeMs: Date.parse('2026-12-23T09:05:00+08:00') },
    })
    f.addPosition('2317', { policy: SWING_POLICY_VERSION, entryDate: '2026-12-15', entryPrice: 100, entryOrLow: 98 })
    f.addPosition('2454', { policy: SWING_POLICY_VERSION, entryDate: '2026-12-15', entryPrice: 100, entryOrLow: 98 })
    f.addPosition('2308', { policy: SWING_POLICY_VERSION, entryDate: '2026-12-15', entryPrice: 100, entryOrLow: 98 })
    f.addPlan('plan-1221', '2026-12-21', makeR33Plan('2026-12-21', {
      '2330': { expected_return_gross: 0.02 },
      '2317': { expected_return_gross: -0.01 },
      '2454': { expected_return_gross: 0.015 },
    }))

    const evaluation = await f.runScoped(() => evaluateIntradayExitAlerts(f.env, f.today, f.cfg))
    const bySym = new Map(evaluation.items.map(i => [i.symbol, i]))

    assert.equal(bySym.get('2330')!.status, 'EXIT_PENDING')
    assert.equal(bySym.get('2330')!.exit_reason, 'swing_ehat_decay')
    assert.equal(bySym.get('2330')!.earliest_exit_ms, Date.parse('2026-12-23T09:05:00+08:00'))

    assert.equal(bySym.get('2317')!.status, 'EHAT_NEGATIVE')
    assert.equal(bySym.get('2317')!.ehat, -0.01)

    assert.equal(bySym.get('2454')!.status, 'HOLD')
    assert.ok(bySym.get('2454')!.stop_distance_pct! > 0 && bySym.get('2454')!.stop_distance_pct! < 0.01)
    assert.equal(bySym.get('2454')!.sessions_held, 5)
    assert.equal(bySym.get('2454')!.max_hold_sessions, 20)
    assert.equal(bySym.get('2454')!.ehat, 0.015)

    assert.equal(bySym.get('2308')!.status, 'NO_DATA')
    assert.equal(bySym.get('2308')!.no_data_reason, 'ehat_target_missing')

    assert.deepEqual(evaluation.summary, { total: 4, EXIT_PENDING: 1, EHAT_NEGATIVE: 1, HOLD: 1, NO_DATA: 1 })

    const summary = await f.runScoped(() => runIntradayRescore(f.env, '0 2 * * 1-5', f.today))
    assert.equal(summary, '4 positions: 1 EXIT_PENDING, 1 EHAT_NEGATIVE, 1 HOLD, 1 NO_DATA')
    assert.equal(f.discordMessages.length, 1)
    assert.match(f.discordMessages[0], /出場規則檢查 \(10:00\)/)
    assert.match(f.discordMessages[0], /待出場 2330/)
    assert.match(f.discordMessages[0], /Ê 轉負 2317/)
    assert.doesNotMatch(f.discordMessages[0], /2454/)
    assert.doesNotMatch(f.discordMessages[0], /2308/)
    assert.match(f.discordMessages[0], /待出場 1、Ê 轉負 1、續抱 1、無資料 1/)
    assert.equal([...f.kvStore.keys()].some(k => k.startsWith('intraday:warn:')), false)
  } finally {
    f.close()
  }
})

test('edge cases: missing quote, missing plan, ambiguous duplicate plan, same-day buy, and market closed holiday', async () => {
  // 1. Missing quote -> NO_DATA, no notification, no KV counter
  {
    const f = createFixture({ today: '2026-12-22', quotes: {} })
    try {
      f.addPosition('2330', { policy: SWING_POLICY_VERSION, entryDate: '2026-12-15', entryPrice: 100, entryOrLow: 98 })
      f.addPlan('plan-1221', '2026-12-21', makeR33Plan('2026-12-21', { '2330': { expected_return_gross: 0.02 } }))
      const ev = await f.runScoped(() => evaluateIntradayExitAlerts(f.env, f.today, f.cfg))
      assert.equal(ev.items[0].status, 'NO_DATA')
      assert.equal(ev.items[0].no_data_reason, 'quote_missing')
      const summary = await f.runScoped(() => runIntradayRescore(f.env, '0 2 * * 1-5', f.today))
      assert.equal(summary, '1 positions: 0 EXIT_PENDING, 0 EHAT_NEGATIVE, 0 HOLD, 1 NO_DATA')
      assert.equal(f.discordMessages.length, 0)
      assert.equal([...f.kvStore.keys()].filter(k => k.startsWith('intraday:')).length, 0)
    } finally { f.close() }
  }

  // 2. Missing activated plan -> NO_DATA (ehat_plan_missing), no notification
  {
    const f = createFixture({ today: '2026-12-22', quotes: { '2330': { last: 102 } } })
    try {
      f.addPosition('2330', { policy: SWING_POLICY_VERSION, entryDate: '2026-12-15', entryPrice: 100, entryOrLow: 98 })
      const ev = await f.runScoped(() => evaluateIntradayExitAlerts(f.env, f.today, f.cfg))
      assert.equal(ev.items[0].status, 'NO_DATA')
      assert.equal(ev.items[0].no_data_reason, 'ehat_plan_missing')
      const summary = await f.runScoped(() => runIntradayRescore(f.env, '0 2 * * 1-5', f.today))
      assert.equal(summary, '1 positions: 0 EXIT_PENDING, 0 EHAT_NEGATIVE, 0 HOLD, 1 NO_DATA')
      assert.equal(f.discordMessages.length, 0)
    } finally { f.close() }
  }

  // 3. Duplicate activated plans for the same signal_date -> NO_DATA (ehat_plan_ambiguous), no notification
  {
    const f = createFixture({ today: '2026-12-22', quotes: { '2330': { last: 102 } } })
    try {
      f.addPosition('2330', { policy: SWING_POLICY_VERSION, entryDate: '2026-12-15', entryPrice: 100, entryOrLow: 98 })
      f.addPlan('plan-a', '2026-12-21', makeR33Plan('2026-12-21', { '2330': { expected_return_gross: -0.02 } }))
      f.addPlan('plan-b', '2026-12-21', makeR33Plan('2026-12-21', { '2330': { expected_return_gross: 0.03 } }))
      const ev = await f.runScoped(() => evaluateIntradayExitAlerts(f.env, f.today, f.cfg))
      assert.equal(ev.items[0].status, 'NO_DATA')
      assert.equal(ev.items[0].no_data_reason, 'ehat_plan_ambiguous')
      const summary = await f.runScoped(() => runIntradayRescore(f.env, '0 2 * * 1-5', f.today))
      assert.equal(summary, '1 positions: 0 EXIT_PENDING, 0 EHAT_NEGATIVE, 0 HOLD, 1 NO_DATA')
      assert.equal(f.discordMessages.length, 0)
    } finally { f.close() }
  }

  // 4. Same-day buy (entryDate === today): decay does not apply today (HOLD even if yesterday's plan has ehat <= 0),
  //    but hard stop breach still triggers EXIT_PENDING.
  {
    const f = createFixture({ today: '2026-12-22', quotes: { '2330': { last: 101 }, '2317': { last: 91 } } })
    try {
      f.addPosition('2330', { policy: SWING_POLICY_VERSION, entryDate: '2026-12-22', entryPrice: 100, entryOrLow: 99 })
      f.addPosition('2317', { policy: SWING_POLICY_VERSION, entryDate: '2026-12-22', entryPrice: 100, entryOrLow: 99 })
      f.addPlan('plan-1221', '2026-12-21', makeR33Plan('2026-12-21', {
        '2330': { expected_return_gross: -0.05 },
        '2317': { expected_return_gross: 0.05 },
      }))
      const ev = await f.runScoped(() => evaluateIntradayExitAlerts(f.env, f.today, f.cfg))
      const bySym = new Map(ev.items.map(i => [i.symbol, i]))
      assert.equal(bySym.get('2330')!.status, 'HOLD')
      assert.equal(bySym.get('2330')!.same_day, true)
      assert.equal(bySym.get('2330')!.sessions_held, 0)
      assert.equal(bySym.get('2317')!.status, 'EXIT_PENDING')
      assert.equal(bySym.get('2317')!.exit_reason, 'swing_hard_stop_8')
    } finally { f.close() }
  }

  // 5. Market closed (holiday / weekend) -> SKIP: market_closed, zero broker calls, zero Discord, zero KV writes
  {
    const f = createFixture({ today: '2026-12-22', holidays: ['2026-12-22'], quotes: { '2330': { last: 80 } } })
    try {
      f.addPosition('2330', { policy: SWING_POLICY_VERSION, entryDate: '2026-12-15', entryPrice: 100, entryOrLow: 98 })
      const summary = await f.runScoped(() => runIntradayRescore(f.env, '0 2 * * 1-5', f.today))
      assert.equal(summary, 'SKIP: market_closed')
      assert.equal(f.brokerCalls.length, 0)
      assert.equal(f.discordMessages.length, 0)
    } finally { f.close() }
  }
})

test('notifications fire only on status change and respect rescoreCooldownMin', async () => {
  const f = createFixture({
    today: '2026-12-22',
    nowIso: '2026-12-22T10:00:00+08:00',
    quotes: { '2330': { last: 100 } },
  })
  try {
    f.addPosition('2330', { policy: SWING_POLICY_VERSION, entryDate: '2026-12-15', entryPrice: 100, entryOrLow: 98 })
    f.addPlan('plan-1221', '2026-12-21', makeR33Plan('2026-12-21', { '2330': { expected_return_gross: -0.01 } }))

    // 10:00: first detection of EHAT_NEGATIVE -> notifies once
    await f.runScoped(() => runIntradayRescore(f.env, '0 2 * * 1-5', f.today))
    assert.equal(f.discordMessages.length, 1)

    // 11:00 (after 60m cooldown): still EHAT_NEGATIVE -> status unchanged, no duplicate notification
    f.setClockMs(Date.parse('2026-12-22T11:00:00+08:00'))
    await f.runScoped(() => runIntradayRescore(f.env, '0 3 * * 1-5', f.today))
    assert.equal(f.discordMessages.length, 1)

    // 11:30: transitions to EXIT_PENDING (hard stop hit) AFTER 10:00 cooldown expired -> notifies once
    f.sql.prepare('UPDATE paper_positions SET trade_lifecycle_json=? WHERE symbol=?').run(
      makeSwingLifecycle({
        policy: SWING_POLICY_VERSION, entryDate: '2026-12-15', entryPrice: 100, entryOrLow: 98,
        pendingExit: { reason: 'swing_hard_stop_8', notBeforeMs: Date.parse('2026-12-22T11:30:00+08:00') },
      }),
      '2330',
    )
    f.setClockMs(Date.parse('2026-12-22T11:30:00+08:00'))
    await f.runScoped(() => runIntradayRescore(f.env, '0 4 * * 1-5', f.today))
    assert.equal(f.discordMessages.length, 2)

    // 12:00 (within 60m cooldown of 11:30): reason changes -> suppressed by cooldown
    f.sql.prepare('UPDATE paper_positions SET trade_lifecycle_json=? WHERE symbol=?').run(
      makeSwingLifecycle({
        policy: SWING_POLICY_VERSION, entryDate: '2026-12-15', entryPrice: 100, entryOrLow: 98,
        pendingExit: { reason: 'swing_20_sessions', notBeforeMs: Date.parse('2026-12-22T13:24:00+08:00') },
      }),
      '2330',
    )
    f.setClockMs(Date.parse('2026-12-22T12:00:00+08:00'))
    await f.runScoped(() => runIntradayRescore(f.env, '0 4 * * 1-5', f.today))
    assert.equal(f.discordMessages.length, 2)

    // 12:31 (cooldown expired): delivers the pending state-change notification once
    f.setClockMs(Date.parse('2026-12-22T12:31:00+08:00'))
    await f.runScoped(() => runIntradayRescore(f.env, '30 4 * * 1-5', f.today))
    assert.equal(f.discordMessages.length, 3)
  } finally {
    f.close()
  }
})

test('alert "will exit" set matches assessSwingExit exactly on the same fixture, and fails when any exit rule is mutated', async () => {
  const today = '2026-12-22'
  // 21 trading weekdays from 2026-11-24 through 2026-12-22 (no holidays in fixture)
  const calendar: string[] = []
  for (let ms = Date.parse('2026-11-24T00:00:00Z'); ms <= Date.parse(`${today}T00:00:00Z`); ms += 86_400_000) {
    const d = new Date(ms)
    if (d.getUTCDay() !== 0 && d.getUTCDay() !== 6) calendar.push(d.toISOString().slice(0, 10))
  }
  const signalDate = calendar[calendar.length - 2] // 2026-12-21
  assert.equal(calendar.indexOf(today) - calendar.indexOf('2026-11-24'), 20)

  const positions: Array<{ symbol: string; state: SwingPositionState; price: number; ehat: number }> = [
    // Hard stop breached (price 92 <= 100 * 0.92)
    { symbol: '1101', state: { policy: SWING_POLICY_VERSION, entryDate: '2026-12-15', entryPrice: 100, entryOrLow: 98 }, price: 92, ehat: 0.03 },
    // Max 20 sessions reached (entry 2026-11-24 -> age 20)
    { symbol: '1102', state: { policy: SWING_POLICY_VERSION, entryDate: '2026-11-24', entryPrice: 100, entryOrLow: 98 }, price: 105, ehat: 0.03 },
    // E-hat <= 0 decay exit
    { symbol: '1103', state: { policy: SWING_POLICY_VERSION, entryDate: '2026-12-15', entryPrice: 100, entryOrLow: 98 }, price: 104, ehat: 0 },
    // Existing pending_exit
    { symbol: '1104', state: { policy: SWING_POLICY_VERSION, entryDate: '2026-12-15', entryPrice: 100, entryOrLow: 98, pendingExit: { reason: 'swing_ehat_decay', notBeforeMs: Date.parse(`${today}T09:05:00+08:00`) } }, price: 103, ehat: 0.02 },
    // Clean HOLD (above stop, age < 20, ehat > 0)
    { symbol: '1105', state: { policy: SWING_POLICY_VERSION, entryDate: '2026-12-15', entryPrice: 100, entryOrLow: 98 }, price: 95, ehat: 0.01 },
  ]

  const planObj = {
    signal_date: signalDate,
    r33_projection: { version: 'r33-test' },
    targets: Object.fromEntries(positions.map(p => [p.symbol, { expected_return_gross: p.ehat }])),
  }

  const f = createFixture({
    today,
    nowIso: `${today}T10:00:00+08:00`,
    quotes: Object.fromEntries(positions.map(p => [p.symbol, { last: p.price }])),
  })
  try {
    for (const p of positions) f.addPosition(p.symbol, p.state)
    f.addPlan('plan-parity', signalDate, JSON.stringify(planObj))

    const evaluation = await f.runScoped(() => evaluateIntradayExitAlerts(f.env, today, f.cfg))
    const alertWillExit = new Set(
      evaluation.items.filter(i => i.status === 'EXIT_PENDING' || i.status === 'EHAT_NEGATIVE').map(i => i.symbol),
    )

    const actualWillExit = (rulesOverride?: ReturnType<typeof swingExitRules>, mutateDecayBoundary = false) => {
      const rules = rulesOverride ?? swingExitRules(f.cfg)
      const out = new Set<string>()
      for (const p of positions) {
        let st = p.state
        if (rules.decay && !st.pendingExit && signalDate >= st.entryDate) {
          const ev = swingDecayEvidence(planObj, p.symbol, signalDate)
          if (mutateDecayBoundary && 'ehat' in ev && ev.ehat === 0) {
            // Mutated decay boundary: treat ehat == 0 as hold instead of exit
          } else {
            st = applySwingDecay(st, ev, { signalDate, openMs: swingDecayExitOpenMs(today) })
          }
        }
        // Assess at 13:24 (continuous session where day-20 expiry is active, matching same-day exit)
        const decision = assessSwingExit(st, { date: today, nowMs: Date.parse(`${today}T13:24:00+08:00`), price: p.price, calendar }, rules)
        if (decision.action === 'full_sell') out.add(p.symbol)
      }
      return out
    }

    // Exact match with actual assessSwingExit rules
    assert.deepEqual(alertWillExit, actualWillExit())
    assert.deepEqual([...alertWillExit].sort(), ['1101', '1102', '1103', '1104'])

    // Deliberately mutating ANY single exit rule makes parity FAIL (turn red)
    const rules = swingExitRules(f.cfg)
    assert.throws(() => assert.deepEqual(alertWillExit, actualWillExit({ ...rules, hardStopPct: -0.15, hardStopMultiplier: 0.85 })))
    assert.throws(() => assert.deepEqual(alertWillExit, actualWillExit({ ...rules, maxHoldSessions: 25 })))
    assert.throws(() => assert.deepEqual(alertWillExit, actualWillExit(rules, true)))
  } finally {
    f.close()
  }
})

test('paper orders, positions, accounts and settlements are bit-identical before and after all four intraday slots', async () => {
  const f = createFixture({
    today: '2026-12-22',
    quotes: { '2330': { last: 90 }, '2317': { last: 100 } },
  })
  try {
    f.addPosition('2330', { policy: SWING_POLICY_VERSION, entryDate: '2026-12-15', entryPrice: 100, entryOrLow: 98 })
    f.addPosition('2317', { policy: SWING_POLICY_VERSION, entryDate: '2026-12-15', entryPrice: 100, entryOrLow: 98 })
    f.addPlan('plan-1221', '2026-12-21', makeR33Plan('2026-12-21', {
      '2330': { expected_return_gross: -0.02 },
      '2317': { expected_return_gross: 0.02 },
    }))

    const before = f.snapshotPaperTables()
    for (const [slotCron, iso] of [
      ['0 2 * * 1-5', '2026-12-22T10:00:00+08:00'],
      ['0 3 * * 1-5', '2026-12-22T11:00:00+08:00'],
      ['0 4 * * 1-5', '2026-12-22T12:00:00+08:00'],
      ['30 4 * * 1-5', '2026-12-22T12:30:00+08:00'],
    ]) {
      f.setClockMs(Date.parse(iso))
      await f.runScoped(() => runIntradayRescore(f.env, slotCron, f.today))
    }
    const after = f.snapshotPaperTables()
    assert.equal(after, before)
    assert.equal([...f.kvStore.keys()].some(k => k.startsWith('intraday:warn:')), false)
  } finally {
    f.close()
  }
})

test('activatedPlan failure does not abort runIntradayRescore: pending_exit still notifies while affected holdings become NO_DATA (ehat_plan_read_failed)', async () => {
  // Case A: corrupted payload_json causes activatedPlan JSON.parse to throw
  {
    const f = createFixture({
      today: '2026-12-22',
      quotes: { '2330': { last: 105 }, '2317': { last: 102 } },
    })
    try {
      f.addPosition('2330', {
        policy: SWING_POLICY_VERSION, entryDate: '2026-12-15', entryPrice: 100, entryOrLow: 98,
        pendingExit: { reason: 'swing_ehat_decay', notBeforeMs: Date.parse('2026-12-23T09:05:00+08:00') },
      })
      f.addPosition('2317', { policy: SWING_POLICY_VERSION, entryDate: '2026-12-15', entryPrice: 100, entryOrLow: 98 })
      f.addPlan('plan-corrupt', '2026-12-21', '{not-valid-json')

      const ev = await f.runScoped(() => evaluateIntradayExitAlerts(f.env, f.today, f.cfg))
      const bySym = new Map(ev.items.map(i => [i.symbol, i]))
      assert.equal(bySym.get('2330')!.status, 'EXIT_PENDING')
      assert.equal(bySym.get('2317')!.status, 'NO_DATA')
      assert.equal(bySym.get('2317')!.no_data_reason, 'ehat_plan_read_failed')

      const summary = await f.runScoped(() => runIntradayRescore(f.env, '0 2 * * 1-5', f.today))
      assert.equal(summary, '2 positions: 1 EXIT_PENDING, 0 EHAT_NEGATIVE, 0 HOLD, 1 NO_DATA')
      assert.equal(f.discordMessages.length, 1)
      assert.match(f.discordMessages[0], /待出場 2330/)
      assert.doesNotMatch(f.discordMessages[0], /2317/)
      assert.match(f.discordMessages[0], /待出場 1、Ê 轉負 0、續抱 0、無資料 1/)
    } finally {
      f.close()
    }
  }

  // Case B: D1 query failure on l4_portfolio_plans_v1 (table dropped / DB error)
  {
    const f = createFixture({
      today: '2026-12-22',
      quotes: { '2330': { last: 105 }, '2317': { last: 102 }, '2454': { last: 103 } },
    })
    try {
      f.addPosition('2330', {
        policy: SWING_POLICY_VERSION, entryDate: '2026-12-15', entryPrice: 100, entryOrLow: 98,
        pendingExit: { reason: 'swing_hard_stop_8', notBeforeMs: Date.parse('2026-12-22T10:00:00+08:00') },
      })
      f.addPosition('2317', { policy: SWING_POLICY_VERSION, entryDate: '2026-12-15', entryPrice: 100, entryOrLow: 98 })
      f.addPosition('2454', { policy: SWING_POLICY_VERSION, entryDate: '2026-12-15', entryPrice: 100, entryOrLow: 98 })
      f.sql.exec('DROP TABLE l4_portfolio_plans_v1')

      const ev = await f.runScoped(() => evaluateIntradayExitAlerts(f.env, f.today, f.cfg))
      const bySym = new Map(ev.items.map(i => [i.symbol, i]))
      assert.equal(bySym.get('2330')!.status, 'EXIT_PENDING')
      assert.equal(bySym.get('2317')!.status, 'NO_DATA')
      assert.equal(bySym.get('2317')!.no_data_reason, 'ehat_plan_read_failed')
      assert.equal(bySym.get('2454')!.status, 'NO_DATA')
      assert.equal(bySym.get('2454')!.no_data_reason, 'ehat_plan_read_failed')

      const summary = await f.runScoped(() => runIntradayRescore(f.env, '0 2 * * 1-5', f.today))
      assert.equal(summary, '3 positions: 1 EXIT_PENDING, 0 EHAT_NEGATIVE, 0 HOLD, 2 NO_DATA')
      assert.equal(f.discordMessages.length, 1)
      assert.match(f.discordMessages[0], /待出場 2330/)
    } finally {
      f.close()
    }
  }
})

test('per-symbol KV read error in runIntradayRescore does not abort evaluation or notifications for other symbols', async () => {
  // Case A: stateKey has corrupt JSON for 2330 (heals & still notifies), cooldownKey throws for 2317 (skips cleanly), 2454 notifies normally
  const f = createFixture({
    today: '2026-12-22',
    quotes: { '2330': { last: 105 }, '2317': { last: 105 }, '2454': { last: 105 } },
  })
  try {
    f.addPosition('2330', {
      policy: SWING_POLICY_VERSION, entryDate: '2026-12-15', entryPrice: 100, entryOrLow: 98,
      pendingExit: { reason: 'swing_ehat_decay', notBeforeMs: Date.parse('2026-12-23T09:05:00+08:00') },
    })
    f.addPosition('2317', {
      policy: SWING_POLICY_VERSION, entryDate: '2026-12-15', entryPrice: 100, entryOrLow: 98,
      pendingExit: { reason: 'swing_ehat_decay', notBeforeMs: Date.parse('2026-12-23T09:05:00+08:00') },
    })
    f.addPosition('2454', {
      policy: SWING_POLICY_VERSION, entryDate: '2026-12-15', entryPrice: 100, entryOrLow: 98,
      pendingExit: { reason: 'swing_ehat_decay', notBeforeMs: Date.parse('2026-12-23T09:05:00+08:00') },
    })

    // Corrupt stateKey JSON for 2330
    f.kvStore.set(`intraday:rescore:state:2330:${f.today}`, { value: '{corrupt-json', expiresAtMs: null })
    // Inject KV read throw on cooldownKey for 2317
    const originalGet = f.env.KV.get.bind(f.env.KV)
    ;(f.env.KV as any).get = async (key: string, type?: string) => {
      if (key === `intraday:rescore-cooldown:2317:${f.today}`) {
        throw new Error('simulated KV read timeout')
      }
      return originalGet(key, type as any)
    }

    const summary = await f.runScoped(() => runIntradayRescore(f.env, '0 2 * * 1-5', f.today))
    assert.equal(summary, '3 positions: 3 EXIT_PENDING, 0 EHAT_NEGATIVE, 0 HOLD, 0 NO_DATA')
    assert.equal(f.discordMessages.length, 1)
    assert.match(f.discordMessages[0], /待出場 2330/)
    assert.doesNotMatch(f.discordMessages[0], /待出場 2317/)
    assert.match(f.discordMessages[0], /待出場 2454/)

    // 2330's corrupt stateKey was self-healed to valid JSON
    const healed = JSON.parse(f.kvStore.get(`intraday:rescore:state:2330:${f.today}`)!.value)
    assert.equal(healed.status, 'EXIT_PENDING')
  } finally {
    f.close()
  }
})

test('previous trading session holiday KV read failure does not abort rescore: pending_exit still notifies and normal holding becomes NO_DATA (signal_date_missing)', async () => {
  const f = createFixture({
    today: '2026-12-22',
    quotes: { '2330': { last: 105 }, '2317': { last: 102 } },
  })
  try {
    f.addPosition('2330', {
      policy: SWING_POLICY_VERSION, entryDate: '2026-12-15', entryPrice: 100, entryOrLow: 98,
      pendingExit: { reason: 'swing_ehat_decay', notBeforeMs: Date.parse('2026-12-23T09:05:00+08:00') },
    })
    f.addPosition('2317', { policy: SWING_POLICY_VERSION, entryDate: '2026-12-21', entryPrice: 100, entryOrLow: 98 })
    f.addPlan('plan-1221', '2026-12-21', makeR33Plan('2026-12-21', {
      '2330': { expected_return_gross: 0.02 },
      '2317': { expected_return_gross: -0.02 },
    }))

    const originalGet = f.env.KV.get.bind(f.env.KV)
    ;(f.env.KV as any).get = async (key: string, type?: string) => {
      if (key === 'holiday:2026-12-21') {
        throw new Error('simulated KV read error on previous trading session')
      }
      return originalGet(key, type as any)
    }

    const ev = await f.runScoped(() => evaluateIntradayExitAlerts(f.env, f.today, f.cfg))
    const bySym = new Map(ev.items.map(i => [i.symbol, i]))
    assert.equal(bySym.get('2330')!.status, 'EXIT_PENDING')
    assert.equal(bySym.get('2317')!.status, 'NO_DATA')
    assert.equal(bySym.get('2317')!.no_data_reason, 'signal_date_missing')

    const summary = await f.runScoped(() => runIntradayRescore(f.env, '0 2 * * 1-5', f.today))
    assert.equal(summary, '2 positions: 1 EXIT_PENDING, 0 EHAT_NEGATIVE, 0 HOLD, 1 NO_DATA')
    assert.equal(f.discordMessages.length, 1)
    assert.match(f.discordMessages[0], /待出場 2330/)
    assert.doesNotMatch(f.discordMessages[0], /2317/)
    assert.match(f.discordMessages[0], /待出場 1、Ê 轉負 0、續抱 0、無資料 1/)
  } finally {
    f.close()
  }
})

test('today holiday KV read failure does not abort rescore: pending_exit still notifies and normal holding becomes NO_DATA (market_calendar_read_failed)', async () => {
  const f = createFixture({
    today: '2026-12-22',
    quotes: { '2330': { last: 105 }, '2317': { last: 102 } },
  })
  try {
    f.addPosition('2330', {
      policy: SWING_POLICY_VERSION, entryDate: '2026-12-15', entryPrice: 100, entryOrLow: 98,
      pendingExit: { reason: 'swing_ehat_decay', notBeforeMs: Date.parse('2026-12-23T09:05:00+08:00') },
    })
    f.addPosition('2317', { policy: SWING_POLICY_VERSION, entryDate: '2026-12-15', entryPrice: 100, entryOrLow: 98 })
    f.addPlan('plan-1221', '2026-12-21', makeR33Plan('2026-12-21', {
      '2330': { expected_return_gross: 0.02 },
      '2317': { expected_return_gross: -0.02 },
    }))

    const originalGet = f.env.KV.get.bind(f.env.KV)
    ;(f.env.KV as any).get = async (key: string, type?: string) => {
      if (key === 'holiday:2026-12-22') {
        throw new Error('simulated KV read error on today holiday key')
      }
      return originalGet(key, type as any)
    }

    const ev = await f.runScoped(() => evaluateIntradayExitAlerts(f.env, f.today, f.cfg))
    const bySym = new Map(ev.items.map(i => [i.symbol, i]))
    assert.equal(bySym.get('2330')!.status, 'EXIT_PENDING')
    assert.equal(bySym.get('2317')!.status, 'NO_DATA')
    assert.equal(bySym.get('2317')!.no_data_reason, 'market_calendar_read_failed')

    const summary = await f.runScoped(() => runIntradayRescore(f.env, '0 2 * * 1-5', f.today))
    assert.equal(summary, '2 positions: 1 EXIT_PENDING, 0 EHAT_NEGATIVE, 0 HOLD, 1 NO_DATA')
    assert.equal(f.discordMessages.length, 1)
    assert.match(f.discordMessages[0], /待出場 2330/)
    assert.doesNotMatch(f.discordMessages[0], /2317/)
    assert.match(f.discordMessages[0], /待出場 1、Ê 轉負 0、續抱 0、無資料 1/)
  } finally {
    f.close()
  }
})
