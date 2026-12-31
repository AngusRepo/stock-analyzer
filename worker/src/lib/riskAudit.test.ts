import assert from 'node:assert/strict'
import { createHash } from 'node:crypto'
import fs from 'node:fs'
import test, { mock } from 'node:test'
import { DatabaseSync } from 'node:sqlite'
import type { Bindings } from '../types'
import {
  flushPendingRiskAuditBackfill,
  resetDailyAlertDedupeForTests,
  RISK_AUDIT_BACKFILL_INDEX_KEY,
  RISK_AUDIT_BACKFILL_PG_LOCK_SQL,
  RISK_AUDIT_BACKFILL_PG_LOCK_TIMEOUT_SQL,
  sendDailyDedupedDiscordAlert,
  writeAuditEntry,
  type RiskAuditAlertEvent,
} from './riskAudit'
import { setDiscordWebhookTimeoutMsForTests } from './notify'
import {
  createFrozenFlowRouting,
  DomainRoutingConfigError,
  PgExecutionError,
  PgTransportUnavailableError,
  setDefaultPgExecutorResolver,
  type PgQueryExecutor,
} from './pgNativeRouting'
import { withPaperExecutionScope } from './paperExecutionScope'
import { ExitPreconditionUnreadableError, pollIntradayStopLoss, runEODExit } from './paperExitTasks'
import { runIntradayCheck } from './paperEntryTasks'
import { setupMorningPendingBuys } from './pendingBuyOrchestrator'
import { replacePendingBuyState } from './pendingBuyStore'
import { runWithDbRouting } from './pgD1Adapter'
import { buildChampionTradingConfig } from './tradingConfig'
import { l4NativeFixture } from './l4NativeFixture.testSupport'
import { RISK_CONFIG_FIXTURE } from './riskConfig.testSupport'
import { buildMarketRegimeState } from './marketRegimeState'
import { DEFAULT_ADAPTIVE_PARAMS } from './adaptiveConfig'
import { fixtureStoredRiskV2 } from './riskProtocol.testSupport'
import { canonicalRiskJson } from './riskPacketCodec'
import {
  OFFICIAL_RESTRICTION_CHECKED_AT_KEY,
  OFFICIAL_RESTRICTION_REFRESH_STATUS_KEY,
} from './tradingRestrictions'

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
    timestamp TEXT NOT NULL DEFAULT (datetime('now')),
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
  // Suggestion 2: recovery metadata includes event timestamp, risk state, and thresholds
  assert.ok(alerts[0].recordedAt.length >= 19)
  assert.equal(alerts[0].maxPositionPct, riskState.maxPositionPct)
  assert.equal(alerts[0].buyConfThreshold, riskState.buyConfThreshold)
  assert.equal(alerts[0].sellConfThreshold, riskState.sellConfThreshold)
})

test('F4 (CR r3): 3 same-day production failures without idempotencyKey backfill 3 rows with original recordedAt & config_version, survive transient KV read error, and PG acquires advisory lock in one tx', async () => {
  const f = fixture()
  try {
    const store = new Map<string, string>()
    let failNextItemGet = false
    const kv = {
      async get(key: string, type?: string) {
        if (failNextItemGet && key.startsWith('risk:audit_pending_backfill:v1:') && key !== RISK_AUDIT_BACKFILL_INDEX_KEY) {
          failNextItemGet = false
          throw new Error('transient_kv_read_503')
        }
        const val = store.get(key)
        if (val == null) return null
        return type === 'json' ? JSON.parse(val) : val
      },
      async put(key: string, value: string) {
        store.set(key, value)
      },
      async delete(key: string) {
        store.delete(key)
      },
    } as unknown as KVNamespace

    const failingDb = {
      prepare() {
        throw new Error('d1_down_during_sell')
      },
    } as unknown as D1Database

    // 1. Trigger 3 failures on the SAME day at 3 distinct event times using exact production caller params (NO idempotencyKey!)
    const eventTimes = [
      '2026-12-25T01:15:10Z',
      '2026-12-25T03:30:20Z',
      '2026-12-25T05:20:30Z',
    ]
    const expectedSqlTimestamps = [
      '2026-12-25 01:15:10',
      '2026-12-25 03:30:20',
      '2026-12-25 05:20:30',
    ]
    for (const iso of eventTimes) {
      mock.timers.enable({ apis: ['Date'], now: Date.parse(iso) })
      try {
        const res = await writeAuditEntry(
          failingDb,
          {
            triggerEvent: 'intraday_exit',
            side: 'sell',
            decision: 'adjusted',
            riskState,
            configVersion: 'cfg-prod-v42',
          },
          EXECUTION_D1_ROUTING,
          { policy: 'buffer_and_continue', env: { KV: kv } },
        )
        assert.equal(res.status, 'buffered_kv')
      } finally {
        mock.timers.reset()
      }
    }

    // 2. Inject a transient KV read failure on the 1st backfill attempt at a LATER recovery time!
    mock.timers.enable({ apis: ['Date'], now: Date.parse('2026-12-25T09:00:00Z') })
    try {
      failNextItemGet = true
      const firstAttempt = await flushPendingRiskAuditBackfill({ KV: kv }, f.db, EXECUTION_D1_ROUTING)
      assert.equal(firstAttempt.flushed, 2, '2 readable items flushed; 1 transient KV read error kept in index')
      assert.equal(firstAttempt.remaining, 1, 'Transient KV read error MUST keep key in index (not drop!)')

      // 3. Second attempt recovers the 3rd item!
      const secondAttempt = await flushPendingRiskAuditBackfill({ KV: kv }, f.db, EXECUTION_D1_ROUTING)
      assert.equal(secondAttempt.flushed, 1)
      assert.equal(secondAttempt.remaining, 0)

      // 4. Running flush again is idempotent (0 new rows, still 3 total)
      const thirdAttempt = await flushPendingRiskAuditBackfill({ KV: kv }, f.db, EXECUTION_D1_ROUTING)
      assert.equal(thirdAttempt.flushed, 0)
      assert.equal(thirdAttempt.remaining, 0)
    } finally {
      mock.timers.reset()
    }

    const rows = f.sqlite
      .prepare('SELECT timestamp, config_version, risk_state_json FROM risk_audit_log ORDER BY timestamp')
      .all() as Array<{ timestamp: string; config_version: string; risk_state_json: string }>
    assert.equal(rows.length, 3, 'All 3 same-day failures must be backfilled without ID collision')
    assert.deepEqual(
      rows.map((r) => r.timestamp),
      expectedSqlTimestamps,
      'Backfill must preserve original recordedAt timestamps, NOT recovery time!',
    )
    assert.ok(
      rows.every((r) => r.config_version === 'cfg-prod-v42'),
      'Backfill must preserve original config_version (never clobber with backfillId)!',
    )
    assert.ok(
      rows.every((r) => typeof JSON.parse(r.risk_state_json)._backfill_id === 'string'),
      '_backfill_id must be embedded in risk_state_json',
    )

    // 5. F6 PG mode check: flushPendingRiskAuditBackfill executes SET LOCAL lock_timeout + pg_advisory_xact_lock + INSERT inside ONE transaction!
    const pgTxCalls: string[] = []
    const pgExecutorWithTx: PgQueryExecutor = {
      async query<T = Record<string, unknown>>(sql: string) {
        pgTxCalls.push(`query:${sql}`)
        return { rows: [{ pg_advisory_xact_lock: '' } as unknown as T], rowCount: 1 }
      },
      async execute(sql) {
        pgTxCalls.push(`execute:${sql}`)
        return { rowCount: 1 }
      },
      async transaction(fn) {
        pgTxCalls.push('BEGIN')
        const out = await fn(pgExecutorWithTx)
        pgTxCalls.push('COMMIT')
        return out
      },
    }
    await writeAuditEntry(
      failingDb,
      { triggerEvent: 'eod_exit', side: 'sell', decision: 'executed', riskState, configVersion: 'cfg-pg-v1' },
      null,
      { policy: 'buffer_and_continue', env: { KV: kv } },
    )
    const pgRouting = createFrozenFlowRouting({ execution: 'pg' }, { pgExecutors: { execution: pgExecutorWithTx } })
    const pgFlush = await flushPendingRiskAuditBackfill({ KV: kv }, f.db, pgRouting)
    assert.equal(pgFlush.flushed, 1)
    assert.equal(pgTxCalls[0], 'BEGIN')
    assert.equal(pgTxCalls[1], `execute:${RISK_AUDIT_BACKFILL_PG_LOCK_TIMEOUT_SQL}`)
    assert.equal(pgTxCalls[2], `query:${RISK_AUDIT_BACKFILL_PG_LOCK_SQL}`)
    assert.ok(pgTxCalls[3].startsWith('execute:INSERT INTO execution.risk_audit_log'))
    assert.equal(pgTxCalls[4], 'COMMIT')

    // 6. PG transport without transaction/batch MUST fail closed (keeps item in KV index)
    await writeAuditEntry(
      failingDb,
      { triggerEvent: 'eod_exit', side: 'sell', decision: 'executed', riskState },
      null,
      { policy: 'buffer_and_continue', env: { KV: kv } },
    )
    const noTxPg: PgQueryExecutor = {
      async query() { return { rows: [], rowCount: 0 } },
      async execute() { return { rowCount: 1 } },
    }
    const noTxFlush = await flushPendingRiskAuditBackfill(
      { KV: kv },
      f.db,
      createFrozenFlowRouting({ execution: 'pg' }, { pgExecutors: { execution: noTxPg } }),
    )
    assert.equal(noTxFlush.flushed, 0)
    assert.equal(noTxFlush.remaining, 1)
  } finally {
    f.sqlite.close()
  }
})

/**
 * Helper building a real SQLite-backed Worker trading fixture (UNSCOPED production path,
 * NOT sandbox) for F2, F3, F6 Part 2, Supplement, and Suggestions 1-4 E2E flow tests.
 */
function buildRealFlowFixture(opts?: {
  nowIso?: string
  routingMode?: 'd1_only' | 'missing' | 'kv_error' | 'pg_unreachable' | 'audit_d1_fail' | 'audit_d1_transient_once'
  quoteMode?:
    | 'stop_loss_and_buy'
    | 'tp2_exit_and_buy'
    | 'derisk_only_above_stop'
    | 'zero_quotes'
    | 'broker_disconnected_always'
    | 'broker_disconnected_once_then_buy'
    | 'proxy_disconnected_once_then_buy'
    | 'broker_http_502_once_then_buy'
    | 'broker_http_503_once_then_buy'
    | 'broker_http_504_once_then_buy'
    | 'broker_http_530_once_then_buy'
    | 'holding_stale_depth_buy_ok'
    | 'holding_simtrade_active_buy_ok'
    | 'holding_zero_quote_buy_ok'
    | 'holding_missing_symbol_buy_ok'
    | 'all_simtrade_active'
  discordMode?: 'ok' | 'hang' | 'fail_500_once' | 'always_500'
  deRiskRed?: boolean
  includePendingBuy?: boolean
  failHoldingsReadOnce?: boolean
  tradingConfigMissing?: boolean
}) {
  const f = l4NativeFixture()
  // Add runtime tables used in unscoped production flows (artifact_deletion_claims_v1 + active8_ensemble_pointer_v1)
  f.sqls.ops.exec(fs.readFileSync(new URL('../../domain-migrations/ops/0020_artifact_deletion_claims.sql', import.meta.url), 'utf8'))
  f.sqls.learning.exec(`CREATE TABLE IF NOT EXISTS active8_ensemble_pointer_v1 (
    singleton_id INTEGER PRIMARY KEY, artifact_id TEXT, cohort_id TEXT, promoted_at TEXT, updated_at TEXT
  )`)
  f.kvs.set('ml:adaptive_params', JSON.stringify(DEFAULT_ADAPTIVE_PARAMS))
  const nowIso = opts?.nowIso ?? '2026-09-14T02:00:00Z' // 10:00 TW (continuous session)
  f.ports.nowMs = Date.parse(nowIso)

  // Seed stocks, previous trading day close, risk_config, regime state, risk quality & market_risk
  f.sqls.core.exec(`INSERT INTO stocks(id, symbol, name, market) VALUES (1, '2330', 'TSMC', 'TWSE'), (2, '2317', 'HonHai', 'TWSE')`)
  const score = opts?.deRiskRed ? 82 : 10
  const level = opts?.deRiskRed ? 'red' : 'green'
  f.sqls.core.exec(`
    INSERT INTO market_risk(date, vix, twii_close, twii_vol20, twii_bias, foreign_consecutive_sell, foreign_net_5d, margin_ratio, adl_trend, bull_alignment_pct, risk_score, risk_level)
    VALUES
      ('2026-09-10', 14, 30000, 10, 0, 1, 100, 3, 'flat', 50, ${score}, '${level}'),
      ('2026-09-11', 14, 30000, 10, 0, 1, 100, 3, 'flat', 50, ${score}, '${level}')
  `)
  f.sqls.market.exec(`
    INSERT INTO market_breadth(date, advance_ratio, bull_alignment_pct) VALUES ('2026-09-11', 0.6, 60);
    INSERT INTO market_regime_factor_packets(date, schema_version, score, level, factor_json, contribution_json, source_json, freshness_json, missing_reason_json, lineage_json, generated_at)
    VALUES ('2026-09-11', 'market-regime-factor-packet-v1', ${score}, '${level}', '[]', '{}', '{}', '{}', '{}', '{}', '2026-09-11T14:00:00Z');
    INSERT INTO stock_prices(stock_id, date, open, high, low, close, volume) VALUES
      (1, '2026-09-11', 100, 101, 99, 100, 50000000),
      (2, '2026-09-11', 50, 51, 49, 50, 50000000);
  `)
  f.sqls.paper.exec(`
    INSERT INTO paper_daily_snapshots(account_id, date, cash, positions_value, total_value, pnl, pnl_pct)
    VALUES (1, '2026-09-11', 1000000, 100000, 1100000, 100000, 0.1)
  `)
  f.kvs.set('trading:risk_config', JSON.stringify(RISK_CONFIG_FIXTURE))
  const regimeState = buildMarketRegimeState({
    label: 'bull_market',
    runDate: '2026-09-11',
    computedAt: '2026-09-11T14:00:00Z',
  })
  f.kvs.set('market_regime_state', JSON.stringify(regimeState))
  f.seedRiskQuality('2026-09-11', score)
  const qRow = f.sqls.core.prepare("SELECT checksum FROM market_risk_quality_v1 WHERE date='2026-09-11'").get() as any
  const stressV2 = fixtureStoredRiskV2('2026-09-11', score, level)
  const stressJson = canonicalRiskJson(stressV2)
  const stressChecksum = createHash('sha256').update(stressJson).digest('hex')
  f.sqls.core.prepare(`
    INSERT OR REPLACE INTO market_risk_stress_v2(date, schema_version, status, score, calibrated_score, level, quality_checksum, json, checksum, updated_at)
    VALUES ('2026-09-11', 'market-risk-stress-v2', 'complete', ?, ?, ?, ?, ?, ?, '2026-09-11T14:00:00Z')
  `).run(stressV2.score, stressV2.calibrated_score, stressV2.level, qRow.checksum, stressJson, stressChecksum)

  // Seed 1 held position ('2330', 2000 shares when deRiskRed so trimming 1 board lot = 1000 shares cleanly!)
  const heldShares = opts?.deRiskRed ? 2000 : 1000
  const tp1Hit = opts?.quoteMode === 'tp2_exit_and_buy' ? 1 : 0
  const tp2Price = opts?.quoteMode === 'tp2_exit_and_buy' ? 105 : 120
  f.sqls.paper.exec(`
    INSERT INTO paper_positions(
      account_id, symbol, name, shares, avg_cost, entry_price, entry_date,
      initial_stop, trailing_stop, highest_since_entry, stop_multiplier, tp1_price, tp2_price, tp1_hit, original_shares
    ) VALUES (
      1, '2330', 'TSMC', ${heldShares}, 100, 100, '2026-09-10',
      93, 93, 100, 2.0, 103, ${tp2Price}, ${tp1Hit}, ${heldShares}
    )
  `)
  // Keep cash modest when testing de-risk so holding exposure (~95%) exceeds red target (20%) by >1 board lot!
  if (opts?.deRiskRed) {
    f.sqls.paper.exec(`UPDATE paper_accounts SET cash=10000, initial_cash=200000 WHERE id=1`)
  }

  // Configure routing / failure mode
  const routingMode = opts?.routingMode ?? 'd1_only'
  if (routingMode === 'missing') {
    f.kvs.delete('db:routing:v1:execution')
  } else if (routingMode === 'pg_unreachable') {
    f.kvs.set('db:routing:v1:execution', JSON.stringify({ mode: 'pg_native' }))
  } else {
    f.kvs.set('db:routing:v1:execution', JSON.stringify({ mode: 'd1_only' }))
  }

  if (opts?.tradingConfigMissing) {
    f.kvs.delete('trading:config')
  }

  if (routingMode === 'kv_error') {
    const origGet = f.env.KV.get.bind(f.env.KV)
    f.env.KV.get = async (k: string, type?: string) => {
      if (k === 'db:routing:v1:execution') throw new Error('kv_routing_read_503')
      return origGet(k, type)
    }
  }

  let execD1Touched = 0
  if (routingMode === 'audit_d1_fail' || routingMode === 'audit_d1_transient_once') {
    let remainingAuditFails = routingMode === 'audit_d1_transient_once' ? 1 : Number.POSITIVE_INFINITY
    const origPrepare = f.env.EXECUTION_DB.prepare.bind(f.env.EXECUTION_DB)
    f.env.EXECUTION_DB = {
      ...f.env.EXECUTION_DB,
      prepare(sql: string) {
        if (/risk_audit_log/i.test(sql) && remainingAuditFails > 0) {
          remainingAuditFails -= 1
          execD1Touched += 1
          return {
            bind() {
              return {
                async run() { throw new Error('D1_ERROR: database is locked (SQLITE_BUSY)') },
                async all() { throw new Error('D1_ERROR: database is locked (SQLITE_BUSY)') },
                async first() { throw new Error('D1_ERROR: database is locked (SQLITE_BUSY)') },
              }
            },
          }
        }
        return origPrepare(sql)
      },
    }
  } else if (routingMode === 'missing' || routingMode === 'kv_error' || routingMode === 'pg_unreachable') {
    f.env.EXECUTION_DB = {
      prepare() {
        execD1Touched += 1
        throw new Error('sentinel_must_never_touch_old_d1_in_routing_or_pg_failure')
      },
    }
  }

  if (opts?.failHoldingsReadOnce) {
    let remainingFails = 1
    const origPaperPrepare = f.env.PAPER_DB.prepare.bind(f.env.PAPER_DB)
    f.env.PAPER_DB = {
      ...f.env.PAPER_DB,
      prepare(sql: string) {
        if (/entry_order_note[\s\S]*FROM\s+paper_positions\b/i.test(sql) && remainingFails > 0) {
          remainingFails -= 1
          return {
            bind() {
              return {
                async all() { throw new Error('paper_positions_transient_read_error') },
                async first() { throw new Error('paper_positions_transient_read_error') },
              }
            },
          }
        }
        return origPaperPrepare(sql)
      },
    }
  }

  f.env.SHIOAJI_PROXY_URL = 'https://shioaji-fixture.invalid'
  f.env.DISCORD_WEBHOOK_URL = 'https://discord-fixture.invalid/webhook'
  const discordMessages: string[] = []

  const origFetch = globalThis.fetch
  const quoteMode = opts?.quoteMode ?? 'stop_loss_and_buy'
  const discordMode = opts?.discordMode ?? 'ok'
  let discordAttempts = 0
  let quoteCalls = 0
  globalThis.fetch = (async (input: RequestInfo | URL, init?: RequestInit) => {
    const url = String(input)
    if (url.startsWith('https://discord-fixture.invalid')) {
      discordAttempts += 1
      if (discordMode === 'hang') {
        return await new Promise<Response>((_resolve, reject) => {
          const sig = init?.signal
          if (sig?.aborted) {
            reject(new DOMException('aborted', 'AbortError'))
            return
          }
          sig?.addEventListener('abort', () => reject(new DOMException('aborted', 'AbortError')), { once: true })
        })
      }
      if (discordMode === 'always_500' || (discordMode === 'fail_500_once' && discordAttempts === 1)) {
        return new Response('discord_500', { status: 500 })
      }
      try {
        const body = JSON.parse(String(init?.body ?? '{}'))
        if (typeof body.content === 'string') discordMessages.push(body.content)
      } catch { /* ignore */ }
      return new Response(null, { status: 204 })
    }
    if (quoteMode === 'zero_quotes') {
      return Response.json({ status: 'ok', quotes: {} })
    }
    if (quoteMode === 'broker_disconnected_always' && (url.includes('/quotes') || url.includes('/orderbook') || url.includes('/snapshot'))) {
      throw new Error('ECONNREFUSED_broker_proxy_down')
    }
    if (quoteMode === 'broker_disconnected_once_then_buy' && (url.includes('/quotes') || url.includes('/orderbook') || url.includes('/snapshot'))) {
      const bodyStr = String(init?.body ?? '')
      if (url.includes('2330') || bodyStr.includes('2330') || url.includes('2454') || bodyStr.includes('2454')) {
        quoteCalls += 1
        // All endpoints of 1 batchGetIntradayOHLC call (/orderbooks, /orderbook/*, /snapshots, /quotes) fail; later calls succeed!
        if (quoteCalls <= 5) throw new Error('ECONNREFUSED_broker_proxy_down')
      }
    }
    if (quoteMode === 'proxy_disconnected_once_then_buy' && (url.includes('/quotes') || url.includes('/orderbook') || url.includes('/snapshot'))) {
      const bodyStr = String(init?.body ?? '')
      if (url.includes('2330') || bodyStr.includes('2330') || url.includes('2454') || bodyStr.includes('2454')) {
        quoteCalls += 1
        if (quoteCalls <= 5) {
          return Response.json({
            detail: {
              status: 'proxy_disconnected',
              errors: {
                '2330': { status: 'proxy_disconnected', symbol: '2330', lot_type: 'board_lot' },
                '2454': { status: 'proxy_disconnected', symbol: '2454', lot_type: 'board_lot' },
              },
            },
          }, { status: 503 })
        }
      }
    }
    if (
      (quoteMode === 'broker_http_502_once_then_buy'
        || quoteMode === 'broker_http_503_once_then_buy'
        || quoteMode === 'broker_http_504_once_then_buy'
        || quoteMode === 'broker_http_530_once_then_buy')
      && (url.includes('/quotes') || url.includes('/orderbook') || url.includes('/snapshot'))
    ) {
      const bodyStr = String(init?.body ?? '')
      if (url.includes('2330') || bodyStr.includes('2330') || url.includes('2454') || bodyStr.includes('2454')) {
        const httpStatus = quoteMode === 'broker_http_502_once_then_buy'
          ? 502
          : quoteMode === 'broker_http_503_once_then_buy'
            ? 503
            : quoteMode === 'broker_http_504_once_then_buy'
              ? 504
              : 530
        return new Response(`gateway_outage_${httpStatus}`, { status: httpStatus })
      }
    }
    if (
      (quoteMode === 'holding_zero_quote_buy_ok' || quoteMode === 'holding_missing_symbol_buy_ok')
      && (url.includes('/quotes') || url.includes('/orderbook') || url.includes('/snapshot'))
    ) {
      const bodyStr = String(init?.body ?? '')
      const isHeld2330 = url.includes('2330') || bodyStr.includes('2330')
      if (isHeld2330) {
        if (quoteMode === 'holding_missing_symbol_buy_ok') {
          return Response.json({ status: 'ok', data: {} })
        }
        return Response.json({
          status: 'ok',
          data: {
            '2330': {
              symbol: '2330',
              status: 'ok',
              lot_type: 'board_lot',
              last: 0,
              price: 0,
              bid: 0,
              ask: 0,
              bid_prices: [],
              ask_prices: [],
              bid_volumes: [],
              ask_volumes: [],
            },
          },
        })
      }
    }
    if (
      (quoteMode === 'holding_stale_depth_buy_ok' || quoteMode === 'holding_simtrade_active_buy_ok' || quoteMode === 'all_simtrade_active') &&
      (url.includes('/quotes') || url.includes('/orderbook') || url.includes('/snapshot'))
    ) {
      const bodyStr = String(init?.body ?? '')
      const isHeld2330 = url.includes('2330') || bodyStr.includes('2330')
      if (quoteMode === 'all_simtrade_active' || isHeld2330) {
        const errStatus = quoteMode === 'holding_stale_depth_buy_ok' ? 'stale_depth' : 'simtrade_active'
        return Response.json({
          detail: {
            status: 'empty',
            errors: { '2330': { status: errStatus, symbol: '2330', lot_type: 'board_lot', simtrade_active: errStatus === 'simtrade_active' } },
          },
        }, { status: 503 })
      }
    }
    const time = new Date(Date.now()).toISOString()
    const makeQuote = (symbol: string, px: number) => ({
      symbol,
      status: 'ok',
      source: 'shioaji',
      source_time: time,
      received_at: time,
      confirmed_at: time,
      quote_time: time,
      quote_age_ms: 0,
      source_age_ms: 0,
      lot_type: 'board_lot',
      volume_unit: 'lots',
      last: px,
      price: px,
      open: px,
      high: px + 0.5,
      low: px - 0.5,
      reference_price: symbol === '2330' ? 100 : 50,
      total_volume: 100000,
      bid: px,
      ask: px,
      bid_prices: [px, px - 0.1, px - 0.2, px - 0.3, px - 0.4],
      ask_prices: [px, px + 0.1, px + 0.2, px + 0.3, px + 0.4],
      bid_volume: 50,
      ask_volume: 50,
      bid_volumes: [50, 50, 50, 50, 50],
      ask_volumes: [50, 50, 50, 50, 50],
    })
    // Support batch quotes, orderbook, snapshot, and trend endpoints on Shioaji proxy
    const px2330 = quoteMode === 'derisk_only_above_stop' ? 98.0 : quoteMode === 'tp2_exit_and_buy' ? 106.0 : 91.5
    const quotesMap = {
      '2330': makeQuote('2330', px2330), // 91.5 triggers stop-loss; 98.0 triggers de-risk; 106.0 triggers TP2 exit without stop-day freeze!
      '2317': makeQuote('2317', 50.0), // triggers pending buy (ml_entry_price=50.0)
    }
    if (url.includes('/snapshot/')) {
      const sym = url.split('/snapshot/')[1]?.split('?')[0] ?? '2317'
      const px = sym === '2330' ? px2330 : 50.0
      return Response.json({
        status: 'ok',
        data: {
          symbol: sym,
          open: px,
          high: px + 0.5,
          low: px - 0.3,
          close: px,
          total_volume: 40000,
          buy_price: px,
          sell_price: px,
        },
      })
    }
    if (url.includes('/trend/')) {
      return Response.json({
        status: 'ok',
        trend: 'up',
        direction: 'up',
        price_change_pct: 0.005,
        slope: 0.01,
        ticks: 20,
        data: { trend: 'up', direction: 'up', price_change_pct: 0.005, slope: 0.01, ticks: 20 },
      })
    }
    if (url.includes('/quotes') || url.includes('/orderbook')) {
      return Response.json({ status: 'ok', quotes: quotesMap, orderbooks: quotesMap, data: quotesMap })
    }
    return Response.json({ status: 'ok', quotes: quotesMap })
  }) as typeof fetch

  if (routingMode === 'pg_unreachable') {
    setDefaultPgExecutorResolver(() => ({
      async query() { throw new PgExecutionError('pg_08006', 'execution', 'exec.risk_audit.insert') },
      async execute() { throw new PgExecutionError('pg_08006', 'execution', 'exec.risk_audit.insert') },
    }))
  }

  const orderCounts = () => {
    const sells = Number(
      (f.sqls.paper.prepare("SELECT COUNT(*) AS cnt FROM paper_orders WHERE side='sell'").get() as any)?.cnt ?? 0,
    )
    const buys = Number(
      (f.sqls.paper.prepare("SELECT COUNT(*) AS cnt FROM paper_orders WHERE side='buy'").get() as any)?.cnt ?? 0,
    )
    return { sells, buys }
  }

  const cleanup = () => {
    setDiscordWebhookTimeoutMsForTests(null)
    setDefaultPgExecutorResolver(null)
    globalThis.fetch = origFetch
    mock.timers.reset()
    f.close()
  }

  const enableClock = () => {
    mock.timers.enable({ apis: ['Date'], now: Date.parse(nowIso) })
  }

  return { f, discordMessages, discordAttempts: () => discordAttempts, orderCounts, execD1Touched: () => execD1Touched, enableClock, cleanup }
}

test('F6 Part 2 (CR r3): real E2E sell/buy flows across stop-loss, de-risk, EOD exit, and runIntradayCheck under all failure modes', async () => {
  const failureModes: Array<'audit_d1_fail' | 'missing' | 'kv_error' | 'pg_unreachable'> = [
    'audit_d1_fail',
    'missing',
    'kv_error',
    'pg_unreachable',
  ]

  // 1. EOD exit x all 4 failure modes -> REAL sell=1, alert emitted, D1 untouched on routing/PG failure!
  for (const mode of failureModes) {
    resetDailyAlertDedupeForTests()
    const fx = buildRealFlowFixture({
      nowIso: '2026-09-14T05:20:00Z', // 13:20 TW continuous session
      routingMode: mode,
    })
    Object.assign(fx.f.env, { DB_ROUTING_STRICT: 'true' }) // cutover marker: unreadable KV must not mean D1
    fx.enableClock()
    try {
      const alerts: RiskAuditAlertEvent[] = []
      await runWithDbRouting(fx.f.env, 'fetch', () => runEODExit(fx.f.env, { onAuditAlert: (a) => alerts.push(a) }))
      assert.equal(fx.orderCounts().sells, 1, `runEODExit/${mode}: MUST execute 1 real sell order`)
      assert.equal(alerts.length, 1, `runEODExit/${mode}: MUST emit audit alert`)
      if (mode !== 'audit_d1_fail') {
        assert.equal(fx.execD1Touched(), 0, `runEODExit/${mode}: MUST NEVER touch old D1`)
      }
    } finally {
      fx.cleanup()
    }
  }

  // 2. Intraday stop-loss AND pure de-risk/trim x all 4 failure modes -> REAL sell=1, alert emitted on de-risk audit!
  for (const mode of failureModes) {
    for (const deRiskRed of [false, true]) {
      resetDailyAlertDedupeForTests()
      const fx = buildRealFlowFixture({
        nowIso: '2026-09-14T02:00:00Z', // 10:00 TW
        routingMode: mode,
        quoteMode: deRiskRed ? 'derisk_only_above_stop' : 'stop_loss_and_buy',
        deRiskRed,
      })
      fx.enableClock()
      try {
        const alerts: RiskAuditAlertEvent[] = []
        const explicitRisk = deRiskRed
          ? {
              halt: false,
              maxPositionPct: 0.12,
              buyConfThreshold: 0.6,
              sellConfThreshold: 0.4,
              deRiskExistingPositions: true,
              targetExposurePct: 0.2,
              marketRiskLevel: 'red' as const,
            }
          : undefined
        await runWithDbRouting(fx.f.env, 'fetch', () => pollIntradayStopLoss(fx.f.env, explicitRisk, undefined, { onAuditAlert: (a) => alerts.push(a) }))
        assert.equal(
          fx.orderCounts().sells,
          1,
          `pollIntradayStopLoss(deRisk=${deRiskRed})/${mode}: MUST execute 1 real sell order`,
        )
        if (deRiskRed) {
          assert.equal(alerts.length, 1, `pollIntradayStopLoss(deRisk=true)/${mode}: MUST emit audit alert`)
        }
        if (mode !== 'audit_d1_fail') {
          assert.equal(fx.execD1Touched(), 0, `pollIntradayStopLoss/${mode}: MUST NEVER touch old D1`)
        }
      } finally {
        fx.cleanup()
      }
    }
  }

  // 2b. Suggestion 3: setupMorningPendingBuys retries transient D1 SQLITE_BUSY on audit write (does not halt all day!)
  resetDailyAlertDedupeForTests()
  {
    const fx = buildRealFlowFixture({
      nowIso: '2026-09-14T00:30:00Z', // 08:30 TW
      routingMode: 'audit_d1_transient_once',
    })
    fx.enableClock()
    try {
      await setupMorningPendingBuys(fx.f.env)
      const auditRows = fx.f.sqls.execution
        .prepare("SELECT COUNT(*) AS cnt FROM risk_audit_log WHERE trigger_event='morning_setup'")
        .get() as any
      assert.equal(Number(auditRows?.cnt ?? 0), 1, 'Suggestion 3: transient D1 busy must retry and write morning_setup audit')
    } finally {
      fx.cleanup()
    }
  }

  // 3. runIntradayCheck (S1): normal d1_only vs routing missing/kv_error/audit_d1_fail/pg_unreachable
  //    -> healthy baseline (sell=1, buy=1) vs halted (sell=1, buy=0)!
  for (const mode of ['d1_only', 'missing', 'kv_error', 'audit_d1_fail', 'pg_unreachable'] as const) {
    resetDailyAlertDedupeForTests()
    const fx = buildRealFlowFixture({
      nowIso: '2026-09-14T02:00:00Z', // 10:00 TW
      routingMode: mode,
      quoteMode: 'tp2_exit_and_buy',
    })
    fx.enableClock()
    try {
      await replacePendingBuyState(fx.f.env, {
        tradeDate: '2026-09-14',
        status: 'ready',
        sourceRecoDate: '2026-09-11',
        pendingBuys: [
          {
            symbol: '2317',
            name: 'HonHai',
            signal: 'BUY',
            confidence: 0.85,
            ml_entry_price: 50,
            ml_stop_loss: 46,
            ml_target1: 55,
            ml_target2: 60,
            reason: 'fixture_buy',
            watch_points: [],
            debate_verdict: 'APPROVE',
            risk_pct: 0.015,
            kelly_pct: null,
          },
        ],
      })

      if (mode === 'd1_only') {
        await runIntradayCheck(fx.f.env)
        const counts = fx.orderCounts()
        assert.equal(counts.sells, 1, 'runIntradayCheck/d1_only baseline: exit sell MUST execute (sell=1)')
        assert.equal(counts.buys, 1, 'runIntradayCheck/d1_only baseline: healthy pending buy MUST execute (buy=1)')
      } else {
        await assert.rejects(
          runIntradayCheck(fx.f.env),
          (err: unknown) => {
            if (mode === 'missing' || mode === 'kv_error') return err instanceof DomainRoutingConfigError
            if (mode === 'pg_unreachable') return err instanceof PgExecutionError
            return err instanceof Error && /SQLITE_BUSY|database is locked/i.test(err.message)
          },
          `runIntradayCheck/${mode}: MUST halt buys with explicit failure`,
        )
        const counts = fx.orderCounts()
        assert.equal(counts.sells, 1, `runIntradayCheck/${mode}: exit sell MUST still execute (sell=1)`)
        assert.equal(counts.buys, 0, `runIntradayCheck/${mode}: new buy MUST be halted (buy=0)`)
        if (mode === 'missing' || mode === 'kv_error') {
          assert.ok(
            fx.discordMessages.some((m) => m.includes('New buys HALTED')),
            `runIntradayCheck/${mode}: Suggestion 1 daily-deduped buy-halt alert must fire`,
          )
        }
      }
    } finally {
      fx.cleanup()
    }
  }
})

test('F2 (CR r4): zero-quote runEODExit writes eod_exit audit row, emits alert, sends 0 sells, and throws paper_eod_quote_coverage_incomplete; zero-quote pollIntradayStopLoss halts runIntradayCheck buys (sell=0, buy=0)', async () => {
  // 1. EOD zero-quote: writes eod_exit audit row (matching main), emits alert, sends 0 sells, throws!
  resetDailyAlertDedupeForTests()
  {
    const fx = buildRealFlowFixture({
      nowIso: '2026-09-14T05:20:00Z',
      routingMode: 'd1_only',
      quoteMode: 'zero_quotes',
    })
    fx.enableClock()
    try {
      await assert.rejects(
        runEODExit(fx.f.env),
        /paper_eod_quote_coverage_incomplete:2330/,
        'Zero-quote EOD MUST throw paper_eod_quote_coverage_incomplete (matching main)',
      )
      assert.equal(fx.orderCounts().sells, 0)
      assert.ok(fx.discordMessages.some((m) => m.includes('[EODExit/F8] HALTED: zero broker quotes')))
      const eodAuditCnt = Number(
        (fx.f.sqls.execution.prepare("SELECT COUNT(*) AS cnt FROM risk_audit_log WHERE trigger_event='eod_exit'").get() as any)?.cnt ?? 0,
      )
      assert.equal(eodAuditCnt, 1, 'F2 (CR r4): zero-quote EOD must still write eod_exit audit row like main')
    } finally {
      fx.cleanup()
    }
  }

  // 2. Intraday broker connection failure during pollIntradayStopLoss (batch_fetch_failed & proxy_disconnected,
  //    then broker recovers!): MUST throw ExitPreconditionUnreadableError('prices_unreadable') -> sell=0, buy=0, alert=1!
  for (const disconnectMode of ['broker_disconnected_once_then_buy', 'proxy_disconnected_once_then_buy'] as const) {
    resetDailyAlertDedupeForTests()
    const fx = buildRealFlowFixture({
      nowIso: '2026-09-14T02:30:00Z', // 10:30 TW
      routingMode: 'd1_only',
      quoteMode: disconnectMode,
    })
    fx.enableClock()
    try {
      await replacePendingBuyState(fx.f.env, {
        tradeDate: '2026-09-14',
        status: 'ready',
        sourceRecoDate: '2026-09-11',
        pendingBuys: [
          {
            symbol: '2317',
            name: 'HonHai',
            signal: 'BUY',
            confidence: 0.85,
            ml_entry_price: 50,
            ml_stop_loss: 46,
            ml_target1: 55,
            ml_target2: 60,
            reason: 'fixture_buy',
            watch_points: [],
            debate_verdict: 'APPROVE',
            risk_pct: 0.015,
            kelly_pct: null,
          },
        ],
      })

      await assert.rejects(
        runIntradayCheck(fx.f.env),
        (err: unknown) => err instanceof ExitPreconditionUnreadableError && err.code === 'prices_unreadable',
        `F1/F2 (CR r5) ${disconnectMode}: broker connection failure in pollIntradayStopLoss MUST halt runIntradayCheck buys`,
      )
      assert.deepEqual(fx.orderCounts(), { sells: 0, buys: 0 })
      const zeroAlerts = fx.discordMessages.filter((m) => m.includes('[IntradayStopLoss/F8] HALTED: broker connection unreachable'))
      assert.equal(zeroAlerts.length, 1)
    } finally {
      fx.cleanup()
    }
  }
})

test('F1 (CR r5, Card #462 parity): stale_depth & simtrade_active holdings do NOT halt buys or alert; 09:00:30/13:26 simtrade keeps alert budget intact for 10:30 broker disconnect', async () => {
  // 1 & 2. Holding stale_depth OR simtrade_active (with prior close) + another buyable stock 2317 -> buy=1, alert=0!
  for (const mode of ['holding_stale_depth_buy_ok', 'holding_simtrade_active_buy_ok'] as const) {
    resetDailyAlertDedupeForTests()
    const fx = buildRealFlowFixture({
      nowIso: '2026-09-14T02:50:00Z', // 10:50 TW
      routingMode: 'd1_only',
      quoteMode: mode,
    })
    fx.enableClock()
    try {
      await replacePendingBuyState(fx.f.env, {
        tradeDate: '2026-09-14',
        status: 'ready',
        sourceRecoDate: '2026-09-11',
        pendingBuys: [
          {
            symbol: '2317',
            name: 'HonHai',
            signal: 'BUY',
            confidence: 0.85,
            ml_entry_price: 50,
            ml_stop_loss: 46,
            ml_target1: 55,
            ml_target2: 60,
            reason: 'fixture_buy',
            watch_points: [],
            debate_verdict: 'APPROVE',
            risk_pct: 0.015,
            kelly_pct: null,
          },
        ],
      })
      await runIntradayCheck(fx.f.env)
      const counts = fx.orderCounts()
      assert.equal(counts.buys, 1, `F1 (${mode}): prior-close fallback must allow buying 2317 (buy=1)`)
      const haltAlerts = fx.discordMessages.filter((m) => m.includes('[IntradayStopLoss/F8] HALTED'))
      assert.equal(haltAlerts.length, 0, `F1 (${mode}): must NOT emit halt alert`)
    } finally {
      fx.cleanup()
    }
  }

  // 3. Same day: 09:00:30 & 13:26 all simtrade_active -> NO throw, alert=0;
  //    then 10:30 actual broker disconnect (without resetting daily dedupe!) -> sell=0, buy=0, alert=1!
  resetDailyAlertDedupeForTests()
  for (const iso of ['2026-09-14T01:00:30Z', '2026-09-14T05:26:00Z']) {
    const fx = buildRealFlowFixture({
      nowIso: iso,
      routingMode: 'd1_only',
      quoteMode: 'all_simtrade_active',
    })
    fx.enableClock()
    try {
      const res = await runIntradayCheck(fx.f.env)
      assert.equal(res.status, 'partial')
      const haltAlerts = fx.discordMessages.filter((m) => m.includes('[IntradayStopLoss/F8] HALTED'))
      assert.equal(haltAlerts.length, 0, `F1 (${iso} simtrade_active): must NOT throw or consume daily alert budget`)
    } finally {
      fx.cleanup()
    }
  }
  {
    // Same day 10:30 TW: real broker connection failure (NO resetDailyAlertDedupeForTests()!) -> alert=1!
    const fx = buildRealFlowFixture({
      nowIso: '2026-09-14T02:30:00Z',
      routingMode: 'd1_only',
      quoteMode: 'broker_disconnected_once_then_buy',
    })
    fx.enableClock()
    try {
      await replacePendingBuyState(fx.f.env, {
        tradeDate: '2026-09-14',
        status: 'ready',
        sourceRecoDate: '2026-09-11',
        pendingBuys: [
          {
            symbol: '2317',
            name: 'HonHai',
            signal: 'BUY',
            confidence: 0.85,
            ml_entry_price: 50,
            ml_stop_loss: 46,
            ml_target1: 55,
            ml_target2: 60,
            reason: 'fixture_buy',
            watch_points: [],
            debate_verdict: 'APPROVE',
            risk_pct: 0.015,
            kelly_pct: null,
          },
        ],
      })
      await assert.rejects(
        runIntradayCheck(fx.f.env),
        (err: unknown) => err instanceof ExitPreconditionUnreadableError && err.code === 'prices_unreadable',
      )
      assert.deepEqual(fx.orderCounts(), { sells: 0, buys: 0 })
      const haltAlerts = fx.discordMessages.filter((m) => m.includes('[IntradayStopLoss/F8] HALTED: broker connection unreachable'))
      assert.equal(haltAlerts.length, 1, '10:30 broker disconnect must still emit its daily alert because 09:00:30 simtrade did not consume it!')
    } finally {
      fx.cleanup()
    }
  }
})

test('F3 (CR r4): hanging Discord webhook times out so EOD & de-risk sells still execute (sell=1); daily dedupe retries after HTTP 500 up to 3 attempts/day', async () => {
  // 1. Hanging Discord + audit write failure -> EOD exit STILL sells (sell=1)!
  resetDailyAlertDedupeForTests()
  {
    const fx = buildRealFlowFixture({
      nowIso: '2026-09-14T05:20:00Z',
      routingMode: 'audit_d1_fail',
      discordMode: 'hang',
    })
    setDiscordWebhookTimeoutMsForTests(80)
    fx.enableClock()
    try {
      await runEODExit(fx.f.env)
      assert.equal(fx.orderCounts().sells, 1, 'F3: hanging Discord must NOT block EOD exit sell')
    } finally {
      fx.cleanup()
    }
  }

  // 2. Hanging Discord + audit write failure -> de-risk sell STILL executes (sell=1)!
  resetDailyAlertDedupeForTests()
  {
    const fx = buildRealFlowFixture({
      nowIso: '2026-09-14T02:00:00Z',
      routingMode: 'audit_d1_fail',
      quoteMode: 'derisk_only_above_stop',
      deRiskRed: true,
      discordMode: 'hang',
    })
    setDiscordWebhookTimeoutMsForTests(80)
    fx.enableClock()
    try {
      await pollIntradayStopLoss(fx.f.env, {
        halt: false,
        maxPositionPct: 0.12,
        buyConfThreshold: 0.6,
        sellConfThreshold: 0.4,
        deRiskExistingPositions: true,
        targetExposurePct: 0.2,
        marketRiskLevel: 'red',
      })
      assert.equal(fx.orderCounts().sells, 1, 'F3: hanging Discord must NOT block de-risk sell')
    } finally {
      fx.cleanup()
    }
  }

  // 3. First Discord call returns HTTP 500 -> NOT marked sent -> 2nd call succeeds -> 3rd call deduped!
  resetDailyAlertDedupeForTests()
  {
    const fx = buildRealFlowFixture({
      nowIso: '2026-09-14T02:00:00Z',
      discordMode: 'fail_500_once',
    })
    fx.enableClock()
    try {
      const r1 = await sendDailyDedupedDiscordAlert(fx.f.env, 'f3:retry_test', '[Alert] attempt 1')
      const r2 = await sendDailyDedupedDiscordAlert(fx.f.env, 'f3:retry_test', '[Alert] attempt 2')
      const r3 = await sendDailyDedupedDiscordAlert(fx.f.env, 'f3:retry_test', '[Alert] attempt 3')
      assert.equal(r1, false, '1st call returned HTTP 500 -> delivered=false')
      assert.equal(r2, true, '2nd call succeeded -> delivered=true')
      assert.equal(r3, false, '3rd call deduped after success')
      assert.equal(fx.discordAttempts(), 2, 'Exactly 2 webhook attempts (1 failed 500 + 1 succeeded, 3rd deduped)')
      assert.equal(fx.discordMessages.length, 1)
    } finally {
      fx.cleanup()
    }
  }

  // 4. 3 consecutive HTTP 500s -> stops after 3 attempts that day (4th call suppressed)!
  resetDailyAlertDedupeForTests()
  {
    const fx = buildRealFlowFixture({
      nowIso: '2026-09-14T02:00:00Z',
      discordMode: 'always_500',
    })
    fx.enableClock()
    try {
      for (let i = 0; i < 4; i++) {
        assert.equal(await sendDailyDedupedDiscordAlert(fx.f.env, 'f3:cap_test', `[Alert] try ${i}`), false)
      }
      assert.equal(fx.discordAttempts(), 3, 'F3: must cap failed daily alert retries at 3 attempts/day')
    } finally {
      fx.cleanup()
    }
  }
})

test('F3 (CR r3): single holdings-read failure in pollIntradayStopLoss halts runIntradayCheck immediately (sell=0, buy=0)', async () => {
  resetDailyAlertDedupeForTests()
  const fx = buildRealFlowFixture({
    nowIso: '2026-09-14T02:00:00Z',
    routingMode: 'd1_only',
    failHoldingsReadOnce: true,
  })
  fx.enableClock()
  try {
    await replacePendingBuyState(fx.f.env, {
      tradeDate: '2026-09-14',
      status: 'ready',
      sourceRecoDate: '2026-09-11',
      pendingBuys: [
        {
          symbol: '2317',
          name: 'HonHai',
          signal: 'BUY',
          confidence: 0.85,
          ml_entry_price: 50,
          ml_stop_loss: 46,
          ml_target1: 55,
          ml_target2: 60,
          reason: 'fixture_buy',
          watch_points: [],
          debate_verdict: 'APPROVE',
          risk_pct: 0.015,
          kelly_pct: null,
        },
      ],
    })

    await assert.rejects(
      runIntradayCheck(fx.f.env),
      (err: unknown) => err instanceof ExitPreconditionUnreadableError && err.code === 'holdings_unreadable',
      'F3: runIntradayCheck MUST rethrow ExitPreconditionUnreadableError instead of swallowing into board#802 catch!',
    )
    assert.deepEqual(fx.orderCounts(), { sells: 0, buys: 0 })
  } finally {
    fx.cleanup()
  }
})

test('Supplement + Suggestions 1 & 4: trading:config alert, daily-deduped zero-quote alert, and 13:25 cancel pending buys before routing throw', async () => {
  // 1. Card #953 Supplement: trading:config unreadable emits daily-deduped Discord alert
  resetDailyAlertDedupeForTests()
  {
    const fx = buildRealFlowFixture({
      nowIso: '2026-09-14T02:00:00Z',
      routingMode: 'd1_only',
      tradingConfigMissing: true,
    })
    fx.enableClock()
    try {
      await assert.rejects(runIntradayCheck(fx.f.env), /trading:config missing/)
      await assert.rejects(runIntradayCheck(fx.f.env), /trading:config missing/)
      const cfgAlerts = fx.discordMessages.filter((m) => m.includes('trading:config unreadable'))
      assert.equal(cfgAlerts.length, 1, 'trading:config unreadable alert must fire and dedupe daily')
    } finally {
      fx.cleanup()
    }
  }

  // 2. Suggestion 1 + F1 (CR r5): pollIntradayStopLoss broker connection failure throws ExitPreconditionUnreadableError AND dedupes daily alert (not once per minute)
  resetDailyAlertDedupeForTests()
  {
    const fx = buildRealFlowFixture({
      nowIso: '2026-09-14T02:00:00Z',
      routingMode: 'd1_only',
      quoteMode: 'broker_disconnected_always',
    })
    fx.enableClock()
    try {
      await assert.rejects(
        pollIntradayStopLoss(fx.f.env),
        (err: unknown) => err instanceof ExitPreconditionUnreadableError && err.code === 'prices_unreadable',
      )
      await assert.rejects(
        pollIntradayStopLoss(fx.f.env),
        (err: unknown) => err instanceof ExitPreconditionUnreadableError && err.code === 'prices_unreadable',
      )
      const zeroAlerts = fx.discordMessages.filter((m) => m.includes('[IntradayStopLoss/F8] HALTED: broker connection unreachable'))
      assert.equal(zeroAlerts.length, 1, 'pollIntradayStopLoss broker disconnect alert must dedupe daily')
    } finally {
      fx.cleanup()
    }
  }

  // 3. Suggestion 4: 13:25 cancel unfilled pending buys runs BEFORE throwing unreadable execution routing error
  resetDailyAlertDedupeForTests()
  {
    const fx = buildRealFlowFixture({
      nowIso: '2026-09-14T05:25:00Z', // 13:25 TW
      routingMode: 'missing',
    })
    fx.enableClock()
    try {
      await replacePendingBuyState(fx.f.env, {
        tradeDate: '2026-09-14',
        status: 'ready',
        sourceRecoDate: '2026-09-11',
        pendingBuys: [
          {
            symbol: '2317',
            name: 'HonHai',
            signal: 'BUY',
            confidence: 0.85,
            ml_entry_price: 50,
            ml_stop_loss: 46,
            ml_target1: 55,
            ml_target2: 60,
            reason: 'fixture_buy',
            watch_points: [],
            debate_verdict: 'APPROVE',
            risk_pct: 0.015,
            kelly_pct: null,
          },
        ],
      })

      await assert.rejects(
        runIntradayCheck(fx.f.env),
        (err: unknown) => err instanceof DomainRoutingConfigError,
      )
      const cancelledRows = fx.f.sqls.paper
        .prepare("SELECT symbol, status, reason FROM paper_execution_events WHERE symbol='2317' AND status='cancelled' AND reason='rod_cancelled'")
        .all()
      assert.equal(cancelledRows.length, 1, 'Suggestion 4: 13:25 unfilled pending buy MUST still be cancelled before routing error throws')
    } finally {
      fx.cleanup()
    }
  }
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

function seedConfirmedHaltInRealFlow(fx: ReturnType<typeof buildRealFlowFixture>, symbol: string, tradeDate: string) {
  fx.f.sqls.core.exec(`INSERT OR IGNORE INTO stocks(id, symbol, name, market, listing_market) VALUES (3, '${symbol}', 'MTK', 'TWSE', 'TWSE')`)
  fx.f.sqls.market.exec(`INSERT OR REPLACE INTO stock_prices(stock_id, date, open, high, low, close, volume) VALUES (3, '2026-09-11', 200, 202, 198, 200, 10000000)`)
  fx.f.sqls.market.prepare(`
    INSERT OR REPLACE INTO canonical_trading_restrictions
      (symbol, restriction_type, market_segment, start_date, end_date, source, source_date, title, source_url, lineage_json, active)
    VALUES (?, 'halted', 'LISTED', ?, NULL, 'official.twse_halt', ?, 'halted', 'https://official.example', '{}', 1)
  `).run(symbol, tradeDate, tradeDate)
  const checkedAt = `${tradeDate}T01:05:00Z`
  fx.f.kvs.set(OFFICIAL_RESTRICTION_REFRESH_STATUS_KEY, JSON.stringify({
    status: 'success',
    trade_date: tradeDate,
    source_dates: { 'official.twse_halt': tradeDate, 'official.tpex_halt': tradeDate },
    checked_at: checkedAt,
  }))
  fx.f.kvs.set(OFFICIAL_RESTRICTION_CHECKED_AT_KEY, checkedAt)
  fx.f.kvs.set(`market:corporate_actions:v1:${tradeDate}`, JSON.stringify({
    schema_version: 'paper-corporate-source-v1',
    session_date: tradeDate,
    observed_at: `${tradeDate}T00:00:00Z`,
    source_checksum: 'a'.repeat(64),
    covered_symbols: ['2330', '2317', symbol],
    actions: [],
    blockers: {},
    tax_basis: 'gross_before_personal_tax',
  }))
}

test('R2 (PR #895 rebase): 1 halted holding + 1 broker-disconnected holding MUST halt buys (buy=0, alert=1); only halted holding does NOT throw or alert', async () => {
  // 1. 1 confirmed halted holding (2454) + 1 non-halted holding (2330) hitting broker disconnect / HTTP 504:
  //    effectivePriceMap.size === 1 (from halted 2454), yet quoteMap.size === 0 -> MUST still halt buys + alert!
  for (const disconnectMode of ['proxy_disconnected_once_then_buy', 'broker_disconnected_once_then_buy', 'broker_http_504_once_then_buy'] as const) {
    resetDailyAlertDedupeForTests()
    const fx = buildRealFlowFixture({
      nowIso: '2026-09-14T02:50:00Z', // 10:50 TW
      routingMode: 'd1_only',
      quoteMode: disconnectMode,
    })
    fx.enableClock()
    try {
      seedConfirmedHaltInRealFlow(fx, '2454', '2026-09-14')
      fx.f.sqls.paper.prepare(`
        INSERT INTO paper_positions (account_id, symbol, name, shares, avg_cost, entry_price, entry_date, initial_stop, trailing_stop, highest_since_entry)
        VALUES (1, '2454', 'MTK', 1000, 195, 195, '2026-09-10', 180, 185, 205)
      `).run()
      await replacePendingBuyState(fx.f.env, {
        tradeDate: '2026-09-14',
        status: 'ready',
        sourceRecoDate: '2026-09-11',
        pendingBuys: [
          {
            symbol: '2317',
            name: 'HonHai',
            signal: 'BUY',
            confidence: 0.85,
            ml_entry_price: 50,
            ml_stop_loss: 46,
            ml_target1: 55,
            ml_target2: 60,
            reason: 'fixture_buy',
            watch_points: [],
            debate_verdict: 'APPROVE',
            risk_pct: 0.015,
            kelly_pct: null,
          },
        ],
      })

      await assert.rejects(
        runIntradayCheck(fx.f.env),
        (err: unknown) => err instanceof ExitPreconditionUnreadableError && err.code === 'prices_unreadable',
        `R2 (${disconnectMode}): 1 halted + 1 disconnected MUST halt buys even when effectivePriceMap.size > 0`,
      )
      assert.deepEqual(fx.orderCounts(), { sells: 0, buys: 0 })
      const haltAlerts = fx.discordMessages.filter((m) => m.includes('[IntradayStopLoss/F8] HALTED: broker connection unreachable'))
      assert.equal(haltAlerts.length, 1, `R2 (${disconnectMode}): must emit 1 halt alert`)
    } finally {
      fx.cleanup()
    }
  }

  // 2. ONLY halted holding (2454, no non-halted holdings): even when broker proxy is unreachable -> NO throw, alert=0!
  resetDailyAlertDedupeForTests()
  {
    const fx = buildRealFlowFixture({
      nowIso: '2026-09-14T02:50:00Z',
      routingMode: 'd1_only',
      quoteMode: 'proxy_disconnected_once_then_buy',
    })
    fx.enableClock()
    try {
      seedConfirmedHaltInRealFlow(fx, '2454', '2026-09-14')
      fx.f.sqls.paper.exec("DELETE FROM paper_positions WHERE symbol = '2330'")
      fx.f.sqls.paper.prepare(`
        INSERT INTO paper_positions (account_id, symbol, name, shares, avg_cost, entry_price, entry_date, initial_stop, trailing_stop, highest_since_entry)
        VALUES (1, '2454', 'MTK', 1000, 195, 195, '2026-09-10', 180, 185, 205)
      `).run()

      const res = await pollIntradayStopLoss(fx.f.env)
      assert.equal(res.status, 'ok')
      assert.deepEqual(res.missing_symbols, [])
      const haltAlerts = fx.discordMessages.filter((m) => m.includes('[IntradayStopLoss/F8] HALTED'))
      assert.equal(haltAlerts.length, 0, 'R2: only halted holding must NOT throw or alert')
    } finally {
      fx.cleanup()
    }
  }
})

test('SA Decision #2 (PR #895 rebase): broker HTTP 502/503/504/530 halts buys (buy=0, alert=1); zero_quote & missing_symbol keep buying (buy=1, alert=0)', async () => {
  // 1. Broker gateway outages (HTTP 502, non-simtrade proxy 503, 504, 530) MUST halt buys + emit 1 alert
  for (const mode of [
    'broker_http_502_once_then_buy',
    'broker_http_503_once_then_buy',
    'broker_http_504_once_then_buy',
    'broker_http_530_once_then_buy',
  ] as const) {
    resetDailyAlertDedupeForTests()
    const fx = buildRealFlowFixture({
      nowIso: '2026-09-14T02:50:00Z',
      routingMode: 'd1_only',
      quoteMode: mode,
    })
    fx.enableClock()
    try {
      await replacePendingBuyState(fx.f.env, {
        tradeDate: '2026-09-14',
        status: 'ready',
        sourceRecoDate: '2026-09-11',
        pendingBuys: [
          {
            symbol: '2317',
            name: 'HonHai',
            signal: 'BUY',
            confidence: 0.85,
            ml_entry_price: 50,
            ml_stop_loss: 46,
            ml_target1: 55,
            ml_target2: 60,
            reason: 'fixture_buy',
            watch_points: [],
            debate_verdict: 'APPROVE',
            risk_pct: 0.015,
            kelly_pct: null,
          },
        ],
      })
      await assert.rejects(
        runIntradayCheck(fx.f.env),
        (err: unknown) => err instanceof ExitPreconditionUnreadableError && err.code === 'prices_unreadable',
        `SA Decision #2 (${mode}): HTTP 502/503/504/530 MUST halt buys`,
      )
      assert.deepEqual(fx.orderCounts(), { sells: 0, buys: 0 })
      const haltAlerts = fx.discordMessages.filter((m) => m.includes('[IntradayStopLoss/F8] HALTED: broker connection unreachable'))
      assert.equal(haltAlerts.length, 1, `SA Decision #2 (${mode}): must emit 1 halt alert`)
    } finally {
      fx.cleanup()
    }
  }

  // 2. Responsive proxy returning zero quote OR missing held symbol MUST keep buying via prior close (buy=1, alert=0)
  for (const mode of ['holding_zero_quote_buy_ok', 'holding_missing_symbol_buy_ok'] as const) {
    resetDailyAlertDedupeForTests()
    const fx = buildRealFlowFixture({
      nowIso: '2026-09-14T02:50:00Z',
      routingMode: 'd1_only',
      quoteMode: mode,
    })
    fx.enableClock()
    try {
      await replacePendingBuyState(fx.f.env, {
        tradeDate: '2026-09-14',
        status: 'ready',
        sourceRecoDate: '2026-09-11',
        pendingBuys: [
          {
            symbol: '2317',
            name: 'HonHai',
            signal: 'BUY',
            confidence: 0.85,
            ml_entry_price: 50,
            ml_stop_loss: 46,
            ml_target1: 55,
            ml_target2: 60,
            reason: 'fixture_buy',
            watch_points: [],
            debate_verdict: 'APPROVE',
            risk_pct: 0.015,
            kelly_pct: null,
          },
        ],
      })
      await runIntradayCheck(fx.f.env)
      assert.equal(fx.orderCounts().buys, 1, `SA Decision #2 (${mode}): must keep buying via prior close (buy=1)`)
      const haltAlerts = fx.discordMessages.filter((m) => m.includes('[IntradayStopLoss/F8] HALTED'))
      assert.equal(haltAlerts.length, 0, `SA Decision #2 (${mode}): must NOT emit halt alert`)
    } finally {
      fx.cleanup()
    }
  }
})

test('CR r8 + SA Supplement (PR #895 rebase): odd-lot holding (300 shares) with same-day board_trade_price under proxy_disconnected or stream_heartbeat_stale runs stop-loss/P9 ("賣照常") AND halts new buys (broker_unreachable, buy=0, alert=1)', async () => {
  const cases = [
    { label: 'proxy_disconnected', status: 'proxy_disconnected', confirmationMode: null as string | null },
    { label: 'stream_heartbeat_stale_status', status: 'stream_heartbeat_stale', confirmationMode: null as string | null },
    { label: 'stream_heartbeat_stale_mode', status: 'stale_depth', confirmationMode: 'stream_heartbeat_stale' },
  ] as const

  for (const tc of cases) {
    resetDailyAlertDedupeForTests()
    const fx = buildRealFlowFixture({
      nowIso: '2026-09-14T02:50:00Z', // 10:50 TW
      routingMode: 'd1_only',
    })
    fx.enableClock()
    try {
      // Replace 1000-share board-lot holding with 300-share odd-lot holding (stop=93, same-day board_trade_price=91.5 triggers stop-loss).
      fx.f.sqls.paper.exec("UPDATE paper_positions SET shares = 300, original_shares = 300 WHERE symbol = '2330'")
      const boardTradeIso = new Date(Date.now() - 8_000).toISOString()
      const baseFetch = globalThis.fetch
      globalThis.fetch = (async (input: RequestInfo | URL, init?: RequestInit) => {
        const url = String(input)
        const bodyStr = String(init?.body ?? '')
        if (url.includes('/orderbook') && (url.includes('2330') || bodyStr.includes('2330'))) {
          const err: Record<string, unknown> = {
            status: tc.status,
            symbol: '2330',
            lot_type: 'odd_lot',
            depth_available: false,
            board_trade_price: 91.5,
            board_trade_source_time: boardTradeIso,
            board_trade_age_ms: 8_000,
            session_epoch: 17,
          }
          if (tc.confirmationMode) err.confirmation_mode = tc.confirmationMode
          return Response.json({
            detail: {
              status: 'empty',
              count: 0,
              error_count: 1,
              data: {},
              errors: { '2330': err },
              lot_type: 'odd_lot',
            },
          }, { status: 503 })
        }
        if ((url.includes('/quotes') || url.includes('/snapshots')) && (url.includes('2330') || bodyStr.includes('2330'))) {
          return Response.json({
            status: 'empty',
            count: 0,
            error_count: 1,
            data: {},
            errors: { '2330': { status: tc.status } },
          })
        }
        return baseFetch(input, init)
      }) as typeof fetch

      await replacePendingBuyState(fx.f.env, {
        tradeDate: '2026-09-14',
        status: 'ready',
        sourceRecoDate: '2026-09-11',
        pendingBuys: [
          {
            symbol: '2317',
            name: 'HonHai',
            signal: 'BUY',
            confidence: 0.85,
            ml_entry_price: 50,
            ml_stop_loss: 46,
            ml_target1: 55,
            ml_target2: 60,
            reason: 'fixture_buy',
            watch_points: [],
            debate_verdict: 'APPROVE',
            risk_pct: 0.015,
            kelly_pct: null,
          },
        ],
      })

      await assert.rejects(
        runIntradayCheck(fx.f.env),
        (err: unknown) =>
          err instanceof ExitPreconditionUnreadableError
          && err.code === 'prices_unreadable'
          && String(err.message).includes('broker_unreachable'),
        `${tc.label}: odd-lot disconnect with same-day board_trade_price MUST halt buys with broker_unreachable`,
      )
      assert.deepEqual(fx.orderCounts(), { sells: 0, buys: 0 }, `${tc.label}: must buy 0`)
      const haltAlerts = fx.discordMessages.filter((m) => m.includes('[IntradayStopLoss/F8] HALTED: broker connection unreachable'))
      assert.equal(haltAlerts.length, 1, `${tc.label}: must emit 1 halt alert`)

      // Verify "賣照常" + board#816 CR r3 F1: stop-loss & P9/NAV still evaluated with read-only board_trade_price=91.5!
      const events = fx.f.sqls.paper.prepare(
        "SELECT status, reason, detail_json FROM paper_execution_events WHERE symbol='2330'",
      ).all() as Array<{ status: string; reason: string; detail_json: string }>
      assert.ok(
        events.some((e) => e.status === 'pending' && e.reason === 'tw_equity_odd_lot_book_required' && String(e.detail_json).includes('停損')),
        `${tc.label}: stop-loss must still evaluate using read-only board_trade_price before halting buys`,
      )
      assert.ok(
        events.some((e) => e.reason === 'holding_authoritative_market_data_unavailable'),
        `${tc.label}: must record holding_authoritative_market_data_unavailable`,
      )
      const p9Row = fx.f.sqls.paper.prepare(
        "SELECT trade_date, last_nav FROM paper_intraday_nav_risk_v1 WHERE account_id=1 AND trade_date='2026-09-14'",
      ).get() as any
      assert.ok(p9Row, `${tc.label}: P9/NAV must still compute and persist before halting buys`)
    } finally {
      fx.cleanup()
    }
  }
})

test('PR #895 CR r9: one live holding, or a feed the proxy still reports alive, never halts new buys', async () => {
  const boardTrade = () => ({
    board_trade_price: 98, board_trade_source_time: new Date(Date.now() - 8_000).toISOString(), board_trade_age_ms: 8_000,
  })
  const cases = [
    // One odd-lot holding is disconnected, the other still has a live book: buys go on (card #462).
    { label: 'one_live_one_dead', shares: 300, liveSecond: true, lot: 'odd_lot',
      error: () => ({ status: 'proxy_disconnected', odd_lot_connection_alive: false, ...boardTrade() }) },
    // The board-lot book is heartbeat-stale after 10 s, but the connection is alive on the 60 s rule.
    { label: 'board_lot_quiet_15s', shares: 1000, liveSecond: false, lot: 'board_lot',
      error: () => ({ status: 'stale_depth', confirmation_mode: 'stream_heartbeat_stale', stream_heartbeat_age_ms: 15_000, odd_lot_connection_alive: true }) },
  ]
  for (const tc of cases) {
    resetDailyAlertDedupeForTests()
    const fx = buildRealFlowFixture({ nowIso: '2026-09-14T02:50:00Z', routingMode: 'd1_only', quoteMode: 'derisk_only_above_stop' })
    fx.enableClock()
    try {
      fx.f.sqls.paper.exec(`UPDATE paper_positions SET shares=${tc.shares}, original_shares=${tc.shares} WHERE symbol='2330'`)
      fx.f.sqls.paper.exec(`UPDATE paper_accounts SET cash=${1_100_000 - tc.shares * 98} WHERE id=1`)
      if (tc.liveSecond) {
        fx.f.sqls.core.exec(`INSERT INTO stocks(id, symbol, name, market, sector) VALUES (3, '2454', 'MTK', 'TWSE', 'fixture_other')`)
        fx.f.sqls.market.exec(`INSERT INTO stock_prices(stock_id, date, open, high, low, close, volume) VALUES (3, '2026-09-11', 200, 202, 198, 200, 10000000)`)
        fx.f.sqls.paper.exec(`INSERT INTO paper_positions (account_id, symbol, name, shares, avg_cost, entry_price, entry_date, initial_stop, trailing_stop, highest_since_entry, original_shares)
          VALUES (1, '2454', 'MTK', 200, 195, 195, '2026-09-10', 180, 185, 205, 200)`)
      }
      const baseFetch = globalThis.fetch
      globalThis.fetch = (async (input: RequestInfo | URL, init?: RequestInit) => {
        const url = String(input)
        const sent = url + String(init?.body ?? '')
        if (!sent.includes('2330') && !sent.includes('2454')) return baseFetch(input, init)
        if (url.includes('/orderbook')) {
          const now = new Date(Date.now()).toISOString()
          const data = tc.liveSecond && sent.includes('2454')
            ? { '2454': { symbol: '2454', status: 'ok', lot_type: 'odd_lot', source_time: now, confirmed_at: now, quote_age_ms: 0, source_age_ms: 0,
              last: 200, bid_prices: [200], ask_prices: [200.5], bid_volumes: [500], ask_volumes: [500] } }
            : {}
          const errors = { '2330': { symbol: '2330', lot_type: tc.lot, ...tc.error() } }
          return Object.keys(data).length > 0
            ? Response.json({ status: 'partial', data, errors })
            : Response.json({ detail: { status: 'empty', data, errors, lot_type: tc.lot } }, { status: 503 })
        }
        if (url.includes('/quotes') || url.includes('/snapshots')) return Response.json({ status: 'ok', data: {}, errors: {} })
        return baseFetch(input, init)
      }) as typeof fetch
      await replacePendingBuyState(fx.f.env, {
        tradeDate: '2026-09-14', status: 'ready', sourceRecoDate: '2026-09-11',
        pendingBuys: [{
          symbol: '2317', name: 'HonHai', signal: 'BUY', confidence: 0.85, ml_entry_price: 50, ml_stop_loss: 46,
          ml_target1: 55, ml_target2: 60, reason: 'fixture_buy', watch_points: [], debate_verdict: 'APPROVE', risk_pct: 0.015, kelly_pct: null,
        }],
      })
      const result = await runIntradayCheck(fx.f.env)
      assert.equal(result.status, 'partial', tc.label)
      assert.deepEqual(result.missing_symbols, ['2330'], tc.label)
      assert.equal(fx.orderCounts().buys, 1, `${tc.label}: new buys must continue`)
      assert.equal(fx.discordMessages.filter((m) => m.includes('[IntradayStopLoss/F8] HALTED')).length, 0, tc.label)
    } finally {
      fx.cleanup()
    }
  }
})

test('PR #895 self-review: a real board-lot disconnect still halts new buys; one dead and one alive missing holding does not', async () => {
  const dead = (mode: string, heartbeatAgeMs: number | null) => ({
    status: 'stale_depth', confirmation_mode: mode, stream_heartbeat_age_ms: heartbeatAgeMs, odd_lot_connection_alive: false,
  })
  const alive = { status: 'stale_depth', confirmation_mode: 'stale_symbol_event', stream_heartbeat_age_ms: 500, odd_lot_connection_alive: true }
  const cases = [
    { label: 'heartbeat_65s', halts: true, errors: { '2330': dead('stream_heartbeat_stale', 65_000) } },
    // Quote session down: the proxy never says "stream_heartbeat_stale", only its connection flag tells.
    { label: 'quote_session_down', halts: true, errors: { '2330': dead('stale_symbol_event', null) } },
    { label: 'one_dead_one_alive', halts: false, errors: { '2330': dead('stream_heartbeat_stale', 65_000), '2454': alive } },
  ] as Array<{ label: string; halts: boolean; errors: Record<string, Record<string, unknown>> }>
  for (const tc of cases) {
    resetDailyAlertDedupeForTests()
    const fx = buildRealFlowFixture({ nowIso: '2026-09-14T02:50:00Z', routingMode: 'd1_only', quoteMode: 'derisk_only_above_stop' })
    fx.enableClock()
    try {
      if (tc.errors['2454']) {
        fx.f.sqls.core.exec(`INSERT INTO stocks(id, symbol, name, market, sector) VALUES (3, '2454', 'MTK', 'TWSE', 'fixture_other')`)
        fx.f.sqls.market.exec(`INSERT INTO stock_prices(stock_id, date, open, high, low, close, volume) VALUES (3, '2026-09-11', 200, 202, 198, 200, 10000000)`)
        fx.f.sqls.paper.exec(`INSERT INTO paper_positions (account_id, symbol, name, shares, avg_cost, entry_price, entry_date, initial_stop, trailing_stop, highest_since_entry, original_shares)
          VALUES (1, '2454', 'MTK', 1000, 195, 195, '2026-09-10', 180, 185, 205, 1000)`)
      }
      const baseFetch = globalThis.fetch
      globalThis.fetch = (async (input: RequestInfo | URL, init?: RequestInit) => {
        const url = String(input)
        const sent = url + String(init?.body ?? '')
        if (!sent.includes('2330') && !sent.includes('2454')) return baseFetch(input, init)
        if (url.includes('/orderbook')) {
          const errors = Object.fromEntries(Object.entries(tc.errors).map(([symbol, error]) => [symbol, { symbol, lot_type: 'board_lot', ...error }]))
          return Response.json({ detail: { status: 'empty', data: {}, errors, lot_type: 'board_lot' } }, { status: 503 })
        }
        if (url.includes('/quotes') || url.includes('/snapshots')) return Response.json({ status: 'ok', data: {}, errors: {} })
        return baseFetch(input, init)
      }) as typeof fetch
      await replacePendingBuyState(fx.f.env, {
        tradeDate: '2026-09-14', status: 'ready', sourceRecoDate: '2026-09-11',
        pendingBuys: [{
          symbol: '2317', name: 'HonHai', signal: 'BUY', confidence: 0.85, ml_entry_price: 50, ml_stop_loss: 46,
          ml_target1: 55, ml_target2: 60, reason: 'fixture_buy', watch_points: [], debate_verdict: 'APPROVE', risk_pct: 0.015, kelly_pct: null,
        }],
      })
      if (tc.halts) {
        await assert.rejects(runIntradayCheck(fx.f.env), (err: unknown) => err instanceof ExitPreconditionUnreadableError
          && String(err.message).includes('broker_unreachable'), tc.label)
      } else {
        assert.equal((await runIntradayCheck(fx.f.env)).status, 'partial', tc.label)
      }
      assert.equal(fx.orderCounts().buys, tc.halts ? 0 : 1, tc.label)
      assert.equal(fx.discordMessages.filter((m) => m.includes('[IntradayStopLoss/F8] HALTED')).length, tc.halts ? 1 : 0, tc.label)
    } finally {
      fx.cleanup()
    }
  }
})
