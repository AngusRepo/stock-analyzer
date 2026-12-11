import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import { DatabaseSync } from 'node:sqlite'
import test from 'node:test'
import { adminConfigWorkflowRoutes } from '../routes/adminConfigWorkflowRoutes'
import type { Bindings } from '../types'
import { preserveRiskOwnerFields } from './configPromotionOwners'
import { l4NativeFixture } from './l4NativeFixture.testSupport'
import { withR33LossGuard } from './r33LossGuard.testSupport'
import {
  checkP1Mdd,
  resolveDrawdownHalt,
  RISK_CONFIG_DRAWDOWN_HALT_SOURCE,
  TRADING_CONFIG_DRAWDOWN_HALT_SOURCE,
} from './riskChecks/p1Mdd'
import { RISK_CONFIG_FIXTURE } from './riskConfig.testSupport'
import type { LegacyLayerDeps } from './riskTypes'
import { withSwingExit } from './swingExitConfig.testSupport'
import {
  buildChampionTradingConfig,
  DEFAULT_TRADING_CONFIG,
  invalidateConfigCache,
  setTradingConfig,
  writeSandbox,
} from './tradingConfig'

const SERVICE_TOKEN = 'test-p1-drawdown-halt-owner-token'

class FakeKV {
  store = new Map<string, string>()

  async get(key: string, mode?: string) {
    const raw = this.store.get(key)
    if (raw == null) return null
    return mode === 'json' ? JSON.parse(raw) : raw
  }

  async put(key: string, value: string) {
    this.store.set(key, value)
  }

  async delete(key: string) {
    this.store.delete(key)
  }

  async list(options?: { prefix?: string; limit?: number }) {
    const prefix = options?.prefix ?? ''
    const keys = [...this.store.keys()]
      .filter((key) => key.startsWith(prefix))
      .slice(0, options?.limit ?? 1000)
      .map((name) => ({ name }))
    return { keys, list_complete: true }
  }
}

function createSqliteD1(t: { after: (fn: () => void) => void }, tables: string[]) {
  const sql = new DatabaseSync(':memory:')
  t.after(() => sql.close())
  const schema = readFileSync('domain-schemas/learning.sql', 'utf8')
  for (const table of tables) {
    const ddl = schema.match(new RegExp(`CREATE TABLE IF NOT EXISTS ${table} \\([\\s\\S]*?\\n\\);`))?.[0]
    assert(ddl, `missing learning.sql DDL for table ${table}`)
    sql.exec(ddl)
  }
  return {
    prepare(query: string) {
      const stmt = sql.prepare(query)
      let params: any[] = []
      return {
        bind(...values: any[]) {
          params = values
          return this
        },
        execute() {
          return stmt.run(...params)
        },
        async run() {
          stmt.run(...params)
          return { success: true, results: [], meta: {} }
        },
        async first() {
          return stmt.get(...params) ?? null
        },
        async all() {
          return { results: stmt.all(...params) }
        },
      }
    },
    async batch(statements: any[]) {
      sql.exec('BEGIN')
      try {
        const results = statements.map((statement) => {
          statement.execute()
          return { success: true, results: [], meta: {} }
        })
        sql.exec('COMMIT')
        return results
      } catch (error) {
        sql.exec('ROLLBACK')
        throw error
      }
    },
  } as unknown as D1Database
}

function makeEnv(kv: FakeKV, db: D1Database): Bindings {
  return {
    KV: kv,
    DB: db,
    LEARNING_DB: db,
    STOCKVISION_AUTH_TOKEN: SERVICE_TOKEN,
  } as unknown as Bindings
}

function authHeaders(extra: Record<string, string> = {}) {
  return {
    Authorization: `Bearer ${SERVICE_TOKEN}`,
    'Content-Type': 'application/json',
    ...extra,
  }
}

function makeDeps(cfg: any): LegacyLayerDeps {
  return {
    defaults: {
      halt: false,
      reason: null,
      maxPositionPct: cfg.circuit.maxPositionPct,
      buyConfThreshold: cfg.circuit.buyConfThreshold,
      sellConfThreshold: cfg.circuit.sellConfThreshold,
    },
    effectiveBuy: cfg.circuit.buyConfThreshold,
    effectiveSell: cfg.circuit.sellConfThreshold,
  }
}

function seedSnapshots(f: ReturnType<typeof l4NativeFixture>, drawdown: number) {
  f.sqls.paper.exec('DELETE FROM paper_daily_snapshots')
  for (const [date, nav] of [
    ['2026-09-09', 1_000_000],
    ['2026-09-10', 1_000_000],
    ['2026-09-11', 1_000_000 * (1 - drawdown)],
  ] as const) {
    f.sqls.paper
      .prepare('INSERT INTO paper_daily_snapshots(account_id,date,cash,positions_value,total_value,pnl,pnl_pct) VALUES(1,?,?,0,?,0,0)')
      .run(date, nav, nav)
  }
}

test('B3.1(a): risk_config alone owns drawdownHalt (0.12) and tags source', async () => {
  const f = l4NativeFixture()
  try {
    const cfg = structuredClone(f.cfg)
    delete cfg.circuit.drawdownHalt
    const risk = { ...RISK_CONFIG_FIXTURE, portfolio: { ...RISK_CONFIG_FIXTURE.portfolio, drawdownHalt: 0.12 } }
    const deps = makeDeps(cfg)

    seedSnapshots(f, 0.125)
    const halted = await checkP1Mdd(f.env.PAPER_DB, cfg, deps, null, risk)
    assert.equal(halted?.halt, true)
    assert.ok(halted?.reason?.includes(RISK_CONFIG_DRAWDOWN_HALT_SOURCE), String(halted?.reason))

    seedSnapshots(f, 0.115)
    const scaled = await checkP1Mdd(f.env.PAPER_DB, cfg, deps, null, risk)
    assert.equal(scaled?.halt, false)
    assert.ok(scaled && scaled.maxPositionPct < cfg.circuit.maxPositionPct)
  } finally {
    f.close()
  }
})

test('B3.1(b): transition state (trading:config only) preserves main behavior', async () => {
  const f = l4NativeFixture()
  try {
    const cfg = structuredClone(f.cfg)
    cfg.circuit.drawdownHalt = 0.15
    const riskNoHalt = { ...RISK_CONFIG_FIXTURE, portfolio: { ...RISK_CONFIG_FIXTURE.portfolio } }
    delete riskNoHalt.portfolio.drawdownHalt
    const deps = makeDeps(cfg)

    const resolved = resolveDrawdownHalt(cfg.circuit, riskNoHalt.portfolio)
    assert.deepEqual(resolved, { value: 0.15, source: TRADING_CONFIG_DRAWDOWN_HALT_SOURCE })

    seedSnapshots(f, 0.155)
    const halted = await checkP1Mdd(f.env.PAPER_DB, cfg, deps, null, riskNoHalt)
    assert.equal(halted?.halt, true)
    assert.ok(halted?.reason?.includes(TRADING_CONFIG_DRAWDOWN_HALT_SOURCE))
  } finally {
    f.close()
  }
})

test('B3.1(c): both risk_config and trading:config equal (0.15) passes with risk_config source', async () => {
  const f = l4NativeFixture()
  try {
    const cfg = structuredClone(f.cfg)
    cfg.circuit.drawdownHalt = 0.15
    const resolved = resolveDrawdownHalt(cfg.circuit, RISK_CONFIG_FIXTURE.portfolio)
    assert.deepEqual(resolved, { value: 0.15, source: RISK_CONFIG_DRAWDOWN_HALT_SOURCE })

    seedSnapshots(f, 0.02)
    const res = await checkP1Mdd(f.env.PAPER_DB, cfg, makeDeps(cfg), null, RISK_CONFIG_FIXTURE)
    assert.equal(res, null)
  } finally {
    f.close()
  }
})

test('B3.1(d): conflict between risk_config (0.12) and trading:config (0.15) fails closed', async () => {
  const f = l4NativeFixture()
  try {
    const cfg = structuredClone(f.cfg)
    cfg.circuit.drawdownHalt = 0.15
    const risk = { ...RISK_CONFIG_FIXTURE, portfolio: { ...RISK_CONFIG_FIXTURE.portfolio, drawdownHalt: 0.12 } }

    seedSnapshots(f, 0.02)
    const res = await checkP1Mdd(f.env.PAPER_DB, cfg, makeDeps(cfg), null, risk)
    assert.equal(res?.halt, true)
    assert.ok(res?.reason?.includes('p1_drawdown_halt_owner_conflict'), String(res?.reason))
  } finally {
    f.close()
  }
})

test('B3.1(e): missing drawdownHalt on both keys fails closed with owner_missing (no 0.15 fallback)', async () => {
  const f = l4NativeFixture()
  try {
    const cfg = structuredClone(f.cfg)
    delete cfg.circuit.drawdownHalt
    const riskNoHalt = { ...RISK_CONFIG_FIXTURE, portfolio: { ...RISK_CONFIG_FIXTURE.portfolio } }
    delete riskNoHalt.portfolio.drawdownHalt

    seedSnapshots(f, 0.02)
    const res = await checkP1Mdd(f.env.PAPER_DB, cfg, makeDeps(cfg), null, riskNoHalt)
    assert.equal(res?.halt, true)
    assert.ok(res?.reason?.includes('owner_missing'), String(res?.reason))
  } finally {
    f.close()
  }
})

test('B3.1(f): cross-key bounds_invalid when drawdownScaleStart >= risk_config halt', async () => {
  const f = l4NativeFixture()
  try {
    const cfg = structuredClone(f.cfg)
    delete cfg.circuit.drawdownHalt
    cfg.circuit.drawdownScaleStart = 0.15

    seedSnapshots(f, 0.02)
    const res = await checkP1Mdd(f.env.PAPER_DB, cfg, makeDeps(cfg), null, RISK_CONFIG_FIXTURE)
    assert.equal(res?.halt, true)
    assert.ok(res?.reason?.includes('bounds_invalid'), String(res?.reason))
  } finally {
    f.close()
  }
})

test('B3.1(g): P2 risk_config=0.15 matches transition S trading:config=0.15 across 5 drawdown points', async () => {
  const f = l4NativeFixture()
  try {
    const cfgP2 = structuredClone(f.cfg)
    delete cfgP2.circuit.drawdownHalt
    const cfgS = structuredClone(f.cfg)
    cfgS.circuit.drawdownHalt = 0.15
    const riskS = { ...RISK_CONFIG_FIXTURE, portfolio: { ...RISK_CONFIG_FIXTURE.portfolio } }
    delete riskS.portfolio.drawdownHalt

    for (const dd of [0.02, 0.09, 0.1499, 0.1501, 0.20]) {
      seedSnapshots(f, dd)
      const outP2 = await checkP1Mdd(f.env.PAPER_DB, cfgP2, makeDeps(cfgP2), null, RISK_CONFIG_FIXTURE)
      const outS = await checkP1Mdd(f.env.PAPER_DB, cfgS, makeDeps(cfgS), null, riskS)
      if (outS === null) {
        assert.equal(outP2, null, `dd=${dd}`)
      } else {
        assert.ok(outP2 !== null, `dd=${dd}`)
        assert.equal(outP2.halt, outS.halt, `dd=${dd} halt`)
        assert.equal(outP2.maxPositionPct, outS.maxPositionPct, `dd=${dd} maxPositionPct`)
        assert.equal(outP2.buyConfThreshold, outS.buyConfThreshold, `dd=${dd} buyConfThreshold`)
        assert.equal(outP2.sellConfThreshold, outS.sellConfThreshold, `dd=${dd} sellConfThreshold`)
        assert.equal(outP2.haltExposureScale, outS.haltExposureScale, `dd=${dd} haltExposureScale`)
        if (!outS.halt) {
          assert.equal(outP2.reason, outS.reason, `dd=${dd} scale reason`)
        } else {
          assert.ok(outP2.reason?.startsWith('30日回撤 ') && outP2.reason?.includes(RISK_CONFIG_DRAWDOWN_HALT_SOURCE))
        }
      }
    }
  } finally {
    f.close()
  }
})

test('B3.1(h): setTradingConfig owner guard blocks re-adding drawdownHalt and cross-key bounds violations', async () => {
  invalidateConfigCache()
  const kv = new FakeKV()
  const p2Base = withR33LossGuard(withSwingExit(structuredClone(DEFAULT_TRADING_CONFIG))) as any
  delete p2Base.circuit.drawdownHalt
  await kv.put('trading:config', JSON.stringify(p2Base))
  await kv.put('trading:risk_config', JSON.stringify(RISK_CONFIG_FIXTURE))

  // Re-adding circuit.drawdownHalt after P2 move must throw
  const withHaltBack = structuredClone(p2Base)
  withHaltBack.circuit.drawdownHalt = 0.15
  await assert.rejects(
    () => setTradingConfig(kv as unknown as KVNamespace, withHaltBack, { source: 'test' }),
    /trading_config_owner_guard:circuit\.drawdownHalt_moved/,
  )

  // Cross-key drawdownScaleStart >= risk_config halt must throw
  const badBounds = structuredClone(p2Base)
  badBounds.circuit.drawdownScaleStart = 0.15
  await assert.rejects(
    () => setTradingConfig(kv as unknown as KVNamespace, badBounds, { source: 'test' }),
    /trading_config_owner_guard:drawdown_bounds_invalid/,
  )

  // Transition state (both KV keys still carry equal 0.15): writes remain allowed (e.g. OPB publication)
  await kv.put('trading:config', JSON.stringify(withHaltBack))
  const transitionUpdate = structuredClone(withHaltBack)
  transitionUpdate.rrg.leadingBonus = 1.4
  const res = await setTradingConfig(kv as unknown as KVNamespace, transitionUpdate, { source: 'opb_transition' })
  assert.equal(res.skipped, false)
})

test('B3.1(i): sandbox promote preserves lossGuard, positionScales, and absent drawdownHalt; invalid config returns 409', async (t) => {
  invalidateConfigCache()
  const kv = new FakeKV()
  const db = createSqliteD1(t, ['parameter_candidate_events'])
  const env = makeEnv(kv, db)

  // Current KV is in P2 state: 3-key positionScales, cutover lossGuard, NO circuit.drawdownHalt
  const currentP2 = withR33LossGuard(withSwingExit(structuredClone(DEFAULT_TRADING_CONFIG))) as any
  currentP2.circuit.positionScales = { highVol: 0.5, severeHighVol: 0.5, momentumZone: { RED: 0.3, YELLOW: 0.7 } }
  delete currentP2.circuit.drawdownHalt
  await kv.put('trading:config', JSON.stringify(currentP2))
  await kv.put('trading:risk_config', JSON.stringify(RISK_CONFIG_FIXTURE))

  // Stale sandbox carries old 4-key positionScales (with lossStreak), drawdownHalt=0.12, different lossGuard, and a valid Optuna update
  const staleSandbox = structuredClone(currentP2)
  staleSandbox.circuit.lossGuard = { ...currentP2.circuit.lossGuard, scale: 0.3 }
  staleSandbox.circuit.positionScales = { highVol: 0.5, severeHighVol: 0.5, momentumZone: { RED: 0.3, YELLOW: 0.7 }, lossStreak: 0.5 }
  staleSandbox.circuit.drawdownHalt = 0.12
  staleSandbox.rrg.leadingBonus = 1.6
  const sandboxId = await writeSandbox(kv as unknown as KVNamespace, 'rrg', staleSandbox, { push_id: 'sb-stale-1' })

  // Dry-run preview reports preserved_owner_fields (3 paths) & empty validation_errors
  const dryRes = await adminConfigWorkflowRoutes.request('/api/admin/config/promote', {
    method: 'POST',
    headers: authHeaders(),
    body: JSON.stringify({ sandbox_id: sandboxId, dry_run: true }),
  }, env)
  assert.equal(dryRes.status, 200)
  const dryBody = await dryRes.json() as any
  assert.deepEqual(dryBody.preserved_owner_fields, ['circuit.lossGuard', 'circuit.positionScales', 'circuit.drawdownHalt'])
  assert.deepEqual(dryBody.validation_errors, [])

  // Real promote (explicit audited override header + reason)
  const promoteRes = await adminConfigWorkflowRoutes.request('/api/admin/config/promote', {
    method: 'POST',
    headers: authHeaders({
      'X-Confirm-Prod': 'true',
      'X-Confirm-Production-Override': 'true',
    }),
    body: JSON.stringify({ sandbox_id: sandboxId, dry_run: false, reason: 'card589-test-promote' }),
  }, env)
  assert.equal(promoteRes.status, 200)
  const promoteBody = await promoteRes.json() as any
  assert.deepEqual(promoteBody.preserved_owner_fields, ['circuit.lossGuard', 'circuit.positionScales', 'circuit.drawdownHalt'])

  const stored = await kv.get('trading:config', 'json') as any
  assert.deepEqual(stored.circuit.lossGuard, currentP2.circuit.lossGuard)
  assert.deepEqual(stored.circuit.positionScales, currentP2.circuit.positionScales)
  assert.equal('drawdownHalt' in stored.circuit, false)
  assert.equal(stored.rrg.leadingBonus, 1.6)

  const audit = await kv.get(promoteBody.audit_key, 'json') as any
  assert.deepEqual(audit.preserved_owner_fields, ['circuit.lossGuard', 'circuit.positionScales', 'circuit.drawdownHalt'])

  // Invalid sandbox after owner preservation -> 409 promote_config_invalid, KV untouched
  const invalidSandbox = structuredClone(currentP2)
  invalidSandbox.rrg.leadingBonus = 999 // outside valid range or use invalid barrier
  invalidSandbox.barrier.upperMult = -1
  const badSbId = await writeSandbox(kv as unknown as KVNamespace, 'barrier', invalidSandbox, { push_id: 'sb-bad-1' })
  const beforeRaw = await kv.get('trading:config')
  const badRes = await adminConfigWorkflowRoutes.request('/api/admin/config/promote', {
    method: 'POST',
    headers: authHeaders({
      'X-Confirm-Prod': 'true',
      'X-Confirm-Production-Override': 'true',
    }),
    body: JSON.stringify({ sandbox_id: badSbId, dry_run: false, reason: 'card589-test-invalid' }),
  }, env)
  assert.equal(badRes.status, 409)
  const badBody = await badRes.json() as any
  assert.equal(badBody.error, 'promote_config_invalid')
  assert.ok(Array.isArray(badBody.errors) && badBody.errors.length > 0)
  assert.equal(await kv.get('trading:config'), beforeRaw)

  // Direct unit check on preserveRiskOwnerFields
  const direct = preserveRiskOwnerFields(currentP2, staleSandbox)
  assert.deepEqual(direct.preserved, ['circuit.lossGuard', 'circuit.positionScales', 'circuit.drawdownHalt'])
})

test('B3.1(j): restoring a pre-P2 snapshot containing circuit.drawdownHalt returns 409 trading_config_owner_guard', async (t) => {
  invalidateConfigCache()
  const kv = new FakeKV()
  const db = createSqliteD1(t, ['parameter_candidate_events'])
  const env = makeEnv(kv, db)

  const currentP2 = withR33LossGuard(withSwingExit(structuredClone(DEFAULT_TRADING_CONFIG))) as any
  delete currentP2.circuit.drawdownHalt
  // Seed a pre-P2 snapshot by writing preP2 via setTradingConfig before P2 move completes
  const preP2Snapshot = structuredClone(currentP2)
  preP2Snapshot.circuit.drawdownHalt = 0.15
  const preP2Write = await setTradingConfig(kv as unknown as KVNamespace, preP2Snapshot, { source: 'pre-p2' })
  assert.ok(preP2Write.snapshotId, 'expected snapshot id from pre-P2 write')
  // Now advance KV to P2 state (risk_config owns drawdownHalt; trading:config no longer has it)
  await kv.put('trading:config', JSON.stringify(currentP2))
  await kv.put('trading:risk_config', JSON.stringify(RISK_CONFIG_FIXTURE))

  const beforeRaw = await kv.get('trading:config')
  const restoreRes = await adminConfigWorkflowRoutes.request('/api/admin/config/restore', {
    method: 'POST',
    headers: authHeaders({ 'X-Confirm-Restore': 'true' }),
    body: JSON.stringify({ snapshot_id: preP2Write.snapshotId, dry_run: false, reason: 'test-pre-p2-restore' }),
  }, env)
  assert.equal(restoreRes.status, 409)
  const body = await restoreRes.json() as any
  assert.equal(body.error, 'trading_config_owner_guard')
  assert.ok(String(body.detail).includes('circuit.drawdownHalt_moved'))
  assert.equal(await kv.get('trading:config'), beforeRaw)
})

test('V.5: S-shape config (4-key positionScales + drawdownHalt=0.15 + lossGuard) keeps exact buildChampionTradingConfig output', () => {
  const sRaw = withR33LossGuard(withSwingExit({
    position: { maxPositions: 5 },
    circuit: {
      drawdownHalt: 0.15,
      positionScales: { highVol: 0.5, severeHighVol: 0.5, momentumZone: { RED: 0.3, YELLOW: 0.7 }, lossStreak: 0.5 },
    },
  } as any))
  const merged = buildChampionTradingConfig(sRaw)
  assert.equal(merged.circuit.drawdownHalt, 0.15)
  assert.equal(merged.circuit.lossGuard?.scale, 0.5)
  assert.deepEqual(Object.keys(merged.circuit.positionScales ?? {}).sort(), ['highVol', 'lossStreak', 'momentumZone', 'severeHighVol'])

  // P2 raw without drawdownHalt must NOT receive a 0.15 default from buildChampionTradingConfig
  const p2Raw = withR33LossGuard(withSwingExit({ position: { maxPositions: 5 } } as any))
  const mergedP2 = buildChampionTradingConfig(p2Raw)
  assert.equal('drawdownHalt' in mergedP2.circuit, false)
})
