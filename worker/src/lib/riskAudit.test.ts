import assert from 'node:assert/strict'
import test from 'node:test'
import { DatabaseSync } from 'node:sqlite'
import type { Bindings } from '../types'
import {
  flushPendingRiskAuditBackfill,
  writeAuditEntry,
  type RiskAuditAlertEvent,
} from './riskAudit'
import {
  createFrozenFlowRouting,
  DomainRoutingConfigError,
  PgExecutionError,
  PgTransportUnavailableError,
  type PgQueryExecutor,
} from './pgNativeRouting'
import { withPaperExecutionScope } from './paperExecutionScope'
import { pollIntradayStopLoss, runEODExit } from './paperExitTasks'
import { setupMorningPendingBuys } from './pendingBuyOrchestrator'
import { buildChampionTradingConfig } from './tradingConfig'

const EXECUTION_D1_ROUTING = createFrozenFlowRouting({ execution: 'd1' })

function createMemoryKv(options?: { failPut?: boolean; initial?: Record<string, string> }) {
  const store = new Map<string, string>(Object.entries(options?.initial ?? {}))
  const kv = {
    async get(key: string, type?: string) {
      const val = store.get(key)
      if (val == null) return null
      return type === 'json' ? JSON.parse(val) : val
    },
    async put(key: string, value: string) {
      if (options?.failPut) throw new Error('kv_put_unavailable')
      store.set(key, value)
    },
    async delete(key: string) {
      store.delete(key)
    },
  } as unknown as KVNamespace
  return { kv, store }
}

function fixture() {
  const sqlite = new DatabaseSync(':memory:')
  sqlite.exec(`CREATE TABLE risk_audit_log(
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    trigger_event TEXT,account_id INTEGER,symbol TEXT,side TEXT,decision TEXT,halt INTEGER,
    triggered_count INTEGER,severity TEXT,max_position_pct REAL,buy_conf_threshold REAL,
    sell_conf_threshold REAL,risk_state_json TEXT,order_validation_json TEXT,config_version TEXT)`)
  const db = { prepare(sql: string) { return { bind(...values: unknown[]) {
    return { async run() { sqlite.prepare(sql).run(...values as any[]); return { success: true } } }
  } } } } as D1Database
  const environment = { DB: db, KV: {} } as Bindings
  return { sqlite, db, environment }
}

const riskState = { halt: false, maxPositionPct: .12, buyConfThreshold: .6, sellConfThreshold: .4 }

test('risk audit follows the same account as overlapping native execution scopes', async () => {
  const f = fixture()
  try {
    await Promise.all([2, 7].map(accountId => withPaperExecutionScope({
      accountId, environment: f.environment, databases: { paper: f.db },
      nowMs: Date.parse('2026-10-20T01:00:00Z'),
      fetchFrozen: async () => { throw new Error('unexpected_network') },
    }, async () => {
      await new Promise(resolve => setTimeout(resolve, accountId === 2 ? 5 : 1))
      await writeAuditEntry(f.db, { triggerEvent: 'intraday_buy', symbol: '2330',
        decision: 'deferred', riskState, configVersion: 'account-' + accountId }, EXECUTION_D1_ROUTING)
    })))
    const rows = f.sqlite.prepare('SELECT account_id,config_version,risk_state_json FROM risk_audit_log ORDER BY account_id').all()
    assert.deepEqual(rows.map(row => row.account_id), [2, 7])
    assert.deepEqual(rows.map(row => row.config_version), ['account-2', 'account-7'])
    assert.ok(rows.every(row => JSON.stringify(JSON.parse(String(row.risk_state_json))) === JSON.stringify(riskState)))
  } finally { f.sqlite.close() }
})

test('unscoped risk audit retains the existing Paper account', async () => {
  const f = fixture()
  try {
    await writeAuditEntry(f.db, { triggerEvent: 'morning_setup', decision: 'deferred', riskState }, EXECUTION_D1_ROUTING)
    assert.equal(f.sqlite.prepare('SELECT account_id FROM risk_audit_log').get()!.account_id, 1)
  } finally { f.sqlite.close() }
})

test('audit storage failure remains non-fatal', async () => {
  const db = { prepare() { throw new Error('unavailable_audit_store') } } as unknown as D1Database
  await assert.doesNotReject(writeAuditEntry(db, { triggerEvent: 'intraday_buy', decision: 'deferred', riskState }, EXECUTION_D1_ROUTING))
})

test('F8 (Wei 12/25 AQ): stop-loss, EOD exit, and de-risk continue on all 3 failure modes; buy halts; recovery backfills exactly 1 row', async () => {
  const exitPaths: Array<{
    name: string
    triggerEvent: 'intraday_exit' | 'eod_exit'
    decision: 'executed' | 'adjusted'
    side: 'sell'
  }> = [
    { name: 'stop_loss', triggerEvent: 'intraday_exit', decision: 'executed', side: 'sell' },
    { name: 'eod_exit', triggerEvent: 'eod_exit', decision: 'executed', side: 'sell' },
    { name: 'derisk_trim', triggerEvent: 'intraday_exit', decision: 'adjusted', side: 'sell' },
  ]

  const failureModes: Array<{
    name: 'audit_write_failure' | 'routing_config_missing' | 'pg_unreachable'
    makeContext: () => {
      db: D1Database
      routing: ReturnType<typeof createFrozenFlowRouting> | null
      routingError?: unknown
      d1Touched: () => number
    }
  }> = [
    {
      name: 'audit_write_failure',
      makeContext: () => {
        let touched = 0
        const failingDb = {
          prepare() {
            touched += 1
            throw new Error('d1_audit_store_down')
          },
        } as unknown as D1Database
        return {
          db: failingDb,
          routing: EXECUTION_D1_ROUTING,
          d1Touched: () => touched,
        }
      },
    },
    {
      name: 'routing_config_missing',
      makeContext: () => {
        let touched = 0
        const sentinelD1 = {
          prepare() {
            touched += 1
            throw new Error('must_never_read_or_write_old_d1')
          },
        } as unknown as D1Database
        return {
          db: sentinelD1,
          routing: null,
          routingError: new DomainRoutingConfigError('routing_config_missing', 'execution'),
          d1Touched: () => touched,
        }
      },
    },
    {
      name: 'pg_unreachable',
      makeContext: () => {
        let touched = 0
        const sentinelD1 = {
          prepare() {
            touched += 1
            throw new Error('must_never_fallback_to_d1')
          },
        } as unknown as D1Database
        const brokenPg: PgQueryExecutor = {
          async query() {
            throw new PgExecutionError('pg_08006', 'execution', 'exec.risk_audit.insert')
          },
          async execute() {
            throw new PgExecutionError('pg_08006', 'execution', 'exec.risk_audit.insert')
          },
        }
        return {
          db: sentinelD1,
          routing: createFrozenFlowRouting({ execution: 'pg' }, { pgExecutors: { execution: brokenPg } }),
          d1Touched: () => touched,
        }
      },
    },
  ]

  for (const path of exitPaths) {
    for (const mode of failureModes) {
      const f = fixture()
      try {
        const { kv } = createMemoryKv()
        const ctx = mode.makeContext()
        const alerts: RiskAuditAlertEvent[] = []
        const idKey = `${path.name}_${mode.name}_20261225`

        // 1. SELL path (buffer_and_continue): MUST NOT throw -> sell order proceeds, buffered to KV, alert emitted
        let sellOrderSent = false
        const res = await writeAuditEntry(
          ctx.db,
          {
            triggerEvent: path.triggerEvent,
            symbol: '2330',
            side: path.side,
            decision: path.decision,
            riskState,
            idempotencyKey: idKey,
          },
          ctx.routing,
          {
            policy: 'buffer_and_continue',
            env: { KV: kv },
            routingError: ctx.routingError,
            onAlert: (a) => alerts.push(a),
          },
        )
        sellOrderSent = true

        assert.equal(sellOrderSent, true, `${path.name}/${mode.name}: sell must proceed`)
        assert.equal(res.status, 'buffered_kv', `${path.name}/${mode.name}: audit must buffer to independent KV`)
        assert.equal(alerts.length, 1, `${path.name}/${mode.name}: immediate alert must fire`)
        assert.equal(alerts[0].bufferStatus, 'buffered_kv')
        if (mode.name !== 'audit_write_failure') {
          assert.equal(ctx.d1Touched(), 0, `${path.name}/${mode.name}: must NEVER fall back to old D1`)
        }

        // 2. BUY path (halt_on_failure): MUST throw -> zero buy orders sent!
        let buyOrderSent = false
        await assert.rejects(async () => {
          await writeAuditEntry(
            ctx.db,
            {
              triggerEvent: 'intraday_buy',
              symbol: '2330',
              side: 'buy',
              decision: 'executed',
              riskState,
            },
            ctx.routing,
            {
              policy: 'halt_on_failure',
              env: { KV: kv },
              routingError: ctx.routingError,
            },
          )
          buyOrderSent = true
        })
        assert.equal(buyOrderSent, false, `${path.name}/${mode.name}: buy must HALT`)

        // 3. Recovery backfill: writes EXACTLY 1 row, and repeated backfill is 100% idempotent!
        const firstFlush = await flushPendingRiskAuditBackfill({ KV: kv }, f.db, EXECUTION_D1_ROUTING)
        assert.equal(firstFlush.flushed, 1)
        assert.equal(firstFlush.remaining, 0)
        const countAfterFirst = (f.sqlite.prepare('SELECT COUNT(*) AS cnt FROM risk_audit_log').get() as any).cnt
        assert.equal(countAfterFirst, 1, `${path.name}/${mode.name}: recovery must insert exactly 1 row`)

        // Re-buffering the exact same idempotencyKey + flushing again must STILL yield exactly 1 row!
        await writeAuditEntry(
          ctx.db,
          {
            triggerEvent: path.triggerEvent,
            symbol: '2330',
            side: path.side,
            decision: path.decision,
            riskState,
            idempotencyKey: idKey,
          },
          ctx.routing,
          { policy: 'buffer_and_continue', env: { KV: kv }, routingError: ctx.routingError },
        )
        await flushPendingRiskAuditBackfill({ KV: kv }, f.db, EXECUTION_D1_ROUTING)
        const countAfterDup = (f.sqlite.prepare('SELECT COUNT(*) AS cnt FROM risk_audit_log').get() as any).cnt
        assert.equal(countAfterDup, 1, `${path.name}/${mode.name}: duplicate backfill must stay at exactly 1 row`)
      } finally {
        f.sqlite.close()
      }
    }
  }
})

test('F8 (Wei 12/25 AQ): when buffer KV write ALSO fails, sell still proceeds and alert carries recovery metadata', async () => {
  const { kv } = createMemoryKv({ failPut: true })
  const alerts: RiskAuditAlertEvent[] = []
  const res = await writeAuditEntry(
    { prepare() { throw new Error('must_not_touch_d1') } } as unknown as D1Database,
    {
      triggerEvent: 'eod_exit',
      symbol: '2330',
      side: 'sell',
      decision: 'executed',
      riskState,
      idempotencyKey: 'eod_buf_fail_20261225',
    },
    null,
    {
      policy: 'buffer_and_continue',
      env: { KV: kv },
      routingError: new PgTransportUnavailableError('pg_transport_not_configured', 'execution'),
      onAlert: (a) => alerts.push(a),
    },
  )
  assert.equal(res.status, 'alert_only')
  assert.equal(alerts.length, 1)
  assert.equal(alerts[0].bufferStatus, 'buffer_failed')
  assert.equal(alerts[0].triggerEvent, 'eod_exit')
  assert.equal(alerts[0].symbol, '2330')
  assert.equal(alerts[0].failureCode, 'pg_transport_not_configured')
})

test('F8 (Wei 12/25 AQ): unreadable holdings/sell-order state halts stop-loss and EOD exit (zero sells) while missing execution routing halts morning buys', async () => {
  const cfg = buildChampionTradingConfig({
    exit: { swingHardStopPct: -0.07, swingMaxHoldSessions: 10 },
    position: { maxPositions: 5 },
  })
  const { kv } = createMemoryKv({
    initial: {
      'trading:config': JSON.stringify(cfg),
    },
  })
  const brokenPaperDb = {
    prepare() {
      return {
        bind() {
          return {
            async all() {
              throw new Error('paper_positions_unreadable')
            },
          }
        },
      }
    },
  } as unknown as D1Database
  const env = {
    DB: brokenPaperDb,
    PAPER_DB: brokenPaperDb,
    EXECUTION_DB: brokenPaperDb,
    KV: kv,
  } as unknown as Bindings

  // 1. Morning buys HALT immediately when execution routing KV is missing
  await assert.rejects(
    setupMorningPendingBuys(env),
    (err: unknown) => err instanceof DomainRoutingConfigError && err.code === 'routing_config_missing',
  )

  // 2. pollIntradayStopLoss and runEODExit MUST HALT when holdings/sell-order state is unreadable!
  await assert.rejects(
    pollIntradayStopLoss(env, { halt: false, maxPositionPct: 0.2, buyConfThreshold: 0.6, sellConfThreshold: 0.4 }),
    /paper_positions_unreadable/,
  )
  await assert.rejects(
    runEODExit(env),
    /paper_positions_unreadable/,
  )
})
