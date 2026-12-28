import assert from 'node:assert/strict'
import { execFileSync } from 'node:child_process'
import { readFileSync } from 'node:fs'
import { DatabaseSync } from 'node:sqlite'
import test from 'node:test'
import { fileURLToPath } from 'node:url'
import { adminConfigWorkflowRoutes } from '../routes/adminConfigWorkflowRoutes'
import type { Bindings } from '../types'
import { preserveRiskOwnerFields } from './configPromotionOwners'
import { l4NativeFixture } from './l4NativeFixture.testSupport'
import { withR33LossGuard } from './r33LossGuard.testSupport'
import {
  checkP1Mdd,
  resolveDrawdownHalt,
  RISK_CONFIG_DRAWDOWN_HALT_SOURCE,
} from './riskChecks/p1Mdd'
import { RISK_CONFIG_FIXTURE } from './riskConfig.testSupport'
import type { LegacyLayerDeps } from './riskTypes'
import { withSwingExit } from './swingExitConfig.testSupport'
import {
  buildChampionTradingConfig,
  DEFAULT_TRADING_CONFIG,
  getTradingConfig,
  invalidateConfigCache,
  setTradingConfig,
  validateTradingConfig,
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

test('B3.1(b): Phase 3 rejects trading:config-only transition state fail-closed', async () => {
  const f = l4NativeFixture()
  try {
    const cfg = structuredClone(f.cfg) as any
    cfg.circuit.drawdownHalt = 0.15
    const riskNoHalt: any = { ...RISK_CONFIG_FIXTURE, portfolio: { ...RISK_CONFIG_FIXTURE.portfolio } }
    delete riskNoHalt.portfolio.drawdownHalt

    assert.throws(
      () => resolveDrawdownHalt(cfg.circuit, riskNoHalt.portfolio),
      /p1_drawdown_halt_owner_conflict:trading_config_present/,
    )

    seedSnapshots(f, 0.02)
    const halted = await checkP1Mdd(f.env.PAPER_DB, cfg, makeDeps(cfg), null, riskNoHalt)
    assert.equal(halted?.halt, true)
    assert.ok(halted?.reason?.includes('p1_drawdown_halt_owner_conflict:trading_config_present'), String(halted?.reason))
  } finally {
    f.close()
  }
})

test('B3.1(c): Phase 3 rejects trading:config circuit.drawdownHalt even when equal to risk_config (or null)', async () => {
  const f = l4NativeFixture()
  try {
    for (const val of [0.15, null] as unknown[]) {
      const cfg = structuredClone(f.cfg) as any
      cfg.circuit.drawdownHalt = val
      assert.throws(
        () => resolveDrawdownHalt(cfg.circuit, RISK_CONFIG_FIXTURE.portfolio),
        /p1_drawdown_halt_owner_conflict:trading_config_present/,
      )
      seedSnapshots(f, 0.02)
      const res = await checkP1Mdd(f.env.PAPER_DB, cfg, makeDeps(cfg), null, RISK_CONFIG_FIXTURE)
      assert.equal(res?.halt, true)
      assert.ok(res?.reason?.includes('p1_drawdown_halt_owner_conflict:trading_config_present'), String(res?.reason))
    }
  } finally {
    f.close()
  }
})

test('B3.1(d): conflict between risk_config (0.12) and trading:config (0.15) fails closed with trading_config_present', async () => {
  const f = l4NativeFixture()
  try {
    const cfg = structuredClone(f.cfg) as any
    cfg.circuit.drawdownHalt = 0.15
    const risk = { ...RISK_CONFIG_FIXTURE, portfolio: { ...RISK_CONFIG_FIXTURE.portfolio, drawdownHalt: 0.12 } }

    seedSnapshots(f, 0.02)
    const res = await checkP1Mdd(f.env.PAPER_DB, cfg, makeDeps(cfg), null, risk)
    assert.equal(res?.halt, true)
    assert.ok(res?.reason?.includes('p1_drawdown_halt_owner_conflict:trading_config_present'), String(res?.reason))
  } finally {
    f.close()
  }
})

test('B3.1(e): missing or invalid risk_config drawdownHalt fails closed (no 0.15 fallback)', async () => {
  const f = l4NativeFixture()
  try {
    const cfg = structuredClone(f.cfg)
    const riskNoHalt: any = { ...RISK_CONFIG_FIXTURE, portfolio: { ...RISK_CONFIG_FIXTURE.portfolio } }
    delete riskNoHalt.portfolio.drawdownHalt

    seedSnapshots(f, 0.02)
    const res = await checkP1Mdd(f.env.PAPER_DB, cfg, makeDeps(cfg), null, riskNoHalt)
    assert.equal(res?.halt, true)
    assert.ok(res?.reason?.includes('p1_drawdown_halt_owner_missing'), String(res?.reason))

    for (const bad of [0, 1, -0.1, Number.NaN, '0.15'] as unknown[]) {
      assert.throws(
        () => resolveDrawdownHalt(cfg.circuit, { drawdownHalt: bad as any }),
        /p1_drawdown_halt_owner_invalid:risk_config/,
      )
    }
  } finally {
    f.close()
  }
})

test('B3.1(f): cross-key bounds_invalid when drawdownScaleStart >= risk_config halt', async () => {
  const f = l4NativeFixture()
  try {
    const cfg = structuredClone(f.cfg)
    cfg.circuit.drawdownScaleStart = 0.15

    seedSnapshots(f, 0.02)
    const res = await checkP1Mdd(f.env.PAPER_DB, cfg, makeDeps(cfg), null, RISK_CONFIG_FIXTURE)
    assert.equal(res?.halt, true)
    assert.ok(res?.reason?.includes('bounds_invalid'), String(res?.reason))
  } finally {
    f.close()
  }
})

test('B3.1(g): sole risk_config=0.15 behaves consistently across 5 drawdown points', async () => {
  const f = l4NativeFixture()
  try {
    const cfg = structuredClone(f.cfg)
    const resolved = resolveDrawdownHalt(cfg.circuit, RISK_CONFIG_FIXTURE.portfolio)
    assert.deepEqual(resolved, { value: 0.15, source: RISK_CONFIG_DRAWDOWN_HALT_SOURCE })

    for (const [dd, kind] of [[0.02, 'none'], [0.09, 'scale'], [0.1499, 'scale'], [0.1501, 'halt'], [0.20, 'halt']] as const) {
      seedSnapshots(f, dd)
      const out = await checkP1Mdd(f.env.PAPER_DB, cfg, makeDeps(cfg), null, RISK_CONFIG_FIXTURE)
      if (kind === 'none') {
        assert.equal(out, null, `dd=${dd}`)
      } else if (kind === 'scale') {
        assert.ok(out !== null && out.halt === false, `dd=${dd}`)
        assert.ok(out.maxPositionPct < cfg.circuit.maxPositionPct, `dd=${dd}`)
      } else {
        assert.ok(out !== null && out.halt === true, `dd=${dd}`)
        assert.ok(out.reason?.startsWith('30日回撤 ') && out.reason?.includes(RISK_CONFIG_DRAWDOWN_HALT_SOURCE))
      }
    }
  } finally {
    f.close()
  }
})

test('B3.1(h): setTradingConfig owner guard unconditionally blocks circuit.drawdownHalt and cross-key bounds violations', async () => {
  invalidateConfigCache()
  const kv = new FakeKV()
  const p3Base = withR33LossGuard(withSwingExit(structuredClone(DEFAULT_TRADING_CONFIG))) as any
  await kv.put('trading:config', JSON.stringify(p3Base))
  await kv.put('trading:risk_config', JSON.stringify(RISK_CONFIG_FIXTURE))

  // Adding circuit.drawdownHalt (number or null) must throw regardless of stored/risk state
  for (const val of [0.15, null] as unknown[]) {
    const withHalt = structuredClone(p3Base)
    withHalt.circuit.drawdownHalt = val
    await assert.rejects(
      () => setTradingConfig(kv as unknown as KVNamespace, withHalt, { source: 'test' }),
      /trading_config_owner_guard:circuit\.drawdownHalt_moved/,
    )
  }

  // Even when stored KV also carries retired circuit.drawdownHalt (former transition state), writes are now rejected
  const legacyStored = structuredClone(p3Base)
  legacyStored.circuit.drawdownHalt = 0.15
  await kv.put('trading:config', JSON.stringify(legacyStored))
  const transitionUpdate = structuredClone(legacyStored)
  transitionUpdate.rrg.leadingBonus = 1.4
  await assert.rejects(
    () => setTradingConfig(kv as unknown as KVNamespace, transitionUpdate, { source: 'opb_transition' }),
    /trading_config_owner_guard:circuit\.drawdownHalt_moved/,
  )
  await kv.put('trading:config', JSON.stringify(p3Base))

  // Cross-key drawdownScaleStart >= risk_config halt must throw
  const badBounds = structuredClone(p3Base)
  badBounds.circuit.drawdownScaleStart = 0.15
  await assert.rejects(
    () => setTradingConfig(kv as unknown as KVNamespace, badBounds, { source: 'test' }),
    /trading_config_owner_guard:drawdown_bounds_invalid/,
  )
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

  // Direct unit check on preserveRiskOwnerFields + validateTradingConfig on stale sandbox with BOTH retired fields
  const direct = preserveRiskOwnerFields(currentP2, staleSandbox)
  assert.deepEqual(direct.preserved, ['circuit.lossGuard', 'circuit.positionScales', 'circuit.drawdownHalt'])
  assert.deepEqual(validateTradingConfig(direct.config as any), [])
})

test('B3.1(j): restoring a pre-P2 snapshot containing circuit.drawdownHalt returns 409 trading_config_owner_guard', async (t) => {
  invalidateConfigCache()
  const kv = new FakeKV()
  const db = createSqliteD1(t, ['parameter_candidate_events'])
  const env = makeEnv(kv, db)

  const currentP3 = withR33LossGuard(withSwingExit(structuredClone(DEFAULT_TRADING_CONFIG))) as any
  // Seed a historical pre-P2 snapshot directly in KV (setTradingConfig now rejects circuit.drawdownHalt).
  const preP2Snapshot = structuredClone(currentP3)
  preP2Snapshot.circuit.drawdownHalt = 0.15
  const snapshotId = 'trading:config:snapshot:2026-12-10T00:00:00.000Z:pre1216a'
  await kv.put(snapshotId, JSON.stringify({
    config: preP2Snapshot,
    meta: { source: 'pre-p2', new_hash: 'pre1216a', prev_hash: null },
    pushed_at: '2026-12-10T00:00:00.000Z',
  }))
  await kv.put('trading:config', JSON.stringify(currentP3))
  await kv.put('trading:risk_config', JSON.stringify(RISK_CONFIG_FIXTURE))

  const beforeRaw = await kv.get('trading:config')
  const restoreRes = await adminConfigWorkflowRoutes.request('/api/admin/config/restore', {
    method: 'POST',
    headers: authHeaders({ 'X-Confirm-Restore': 'true' }),
    body: JSON.stringify({ snapshot_id: snapshotId, dry_run: false, reason: 'test-pre-p2-restore' }),
  }, env)
  assert.equal(restoreRes.status, 409)
  const body = await restoreRes.json() as any
  assert.equal(body.error, 'trading_config_owner_guard')
  assert.ok(String(body.detail).includes('circuit.drawdownHalt_moved'))
  assert.equal(await kv.get('trading:config'), beforeRaw)
})

test('Phase 3 (board#688): validateTradingConfig and getTradingConfig reject circuit.drawdownHalt (number/null) and positionScales.lossStreak', async () => {
  const base = withR33LossGuard(withSwingExit(buildChampionTradingConfig({ position: { maxPositions: 5 } }))) as any
  assert.deepEqual(validateTradingConfig(base), [])
  assert.equal('drawdownHalt' in base.circuit, false)

  for (const val of [0.15, 0, null] as unknown[]) {
    invalidateConfigCache()
    const bad = structuredClone(base)
    bad.circuit.drawdownHalt = val
    const errs = validateTradingConfig(bad)
    assert.ok(
      errs.includes('circuit.drawdownHalt is retired: owner is trading:risk_config.portfolio.drawdownHalt (board#688)'),
      `drawdownHalt=${String(val)} errors=${errs.join('; ')}`,
    )
    const kv = new FakeKV()
    await kv.put('trading:config', JSON.stringify(bad))
    await assert.rejects(
      () => getTradingConfig(kv as unknown as KVNamespace, { bypassCache: true }),
      /circuit\.drawdownHalt is retired/,
    )
  }

  for (const ls of [0.5, null] as unknown[]) {
    invalidateConfigCache()
    const bad = structuredClone(base)
    bad.circuit.positionScales = { highVol: 0.5, severeHighVol: 0.5, momentumZone: { RED: 0.3, YELLOW: 0.7 }, lossStreak: ls }
    const errs = validateTradingConfig(bad)
    assert.ok(errs.some((e) => e.includes('circuit.positionScales')), `lossStreak=${String(ls)} errors=${errs.join('; ')}`)
    const kv = new FakeKV()
    await kv.put('trading:config', JSON.stringify(bad))
    await assert.rejects(
      () => getTradingConfig(kv as unknown as KVNamespace, { bypassCache: true }),
      /trading:config validation failed:.*circuit\.positionScales/,
    )
  }
})

test('Phase 3 (board#688): Worker resolveDrawdownHalt and controller resolve_drawdown_halt match across full parity matrix', () => {
  const cases: Array<{ name: string; circuit: Record<string, unknown>; portfolio: Record<string, unknown> }> = [
    { name: 'valid_risk_only', circuit: { drawdownScaleStart: 0.03 }, portfolio: { drawdownHalt: 0.15 } },
    { name: 'valid_risk_012', circuit: { drawdownScaleStart: 0.03 }, portfolio: { drawdownHalt: 0.12 } },
    { name: 'retired_trading_only', circuit: { drawdownHalt: 0.15, drawdownScaleStart: 0.03 }, portfolio: {} },
    { name: 'retired_trading_equal', circuit: { drawdownHalt: 0.15, drawdownScaleStart: 0.03 }, portfolio: { drawdownHalt: 0.15 } },
    { name: 'retired_trading_conflict', circuit: { drawdownHalt: 0.15 }, portfolio: { drawdownHalt: 0.12 } },
    { name: 'retired_trading_null', circuit: { drawdownHalt: null }, portfolio: { drawdownHalt: 0.15 } },
    { name: 'missing_both', circuit: {}, portfolio: {} },
    { name: 'missing_risk_null', circuit: {}, portfolio: { drawdownHalt: null } },
    { name: 'invalid_risk_zero', circuit: {}, portfolio: { drawdownHalt: 0 } },
    { name: 'invalid_risk_one', circuit: {}, portfolio: { drawdownHalt: 1 } },
    { name: 'invalid_risk_neg', circuit: {}, portfolio: { drawdownHalt: -0.05 } },
    { name: 'invalid_risk_str', circuit: {}, portfolio: { drawdownHalt: '0.15' } },
    { name: 'invalid_risk_bool', circuit: {}, portfolio: { drawdownHalt: true } },
    { name: 'bounds_equal', circuit: { drawdownScaleStart: 0.15 }, portfolio: { drawdownHalt: 0.15 } },
    { name: 'bounds_gt', circuit: { drawdownScaleStart: 0.2 }, portfolio: { drawdownHalt: 0.15 } },
  ]
  const tsResults = cases.map(({ name, circuit, portfolio }) => {
    try {
      const out = resolveDrawdownHalt(circuit as any, portfolio as any)
      return { name, ok: true, value: out.value, source: out.source }
    } catch (error: any) {
      const msg = String(error?.message ?? error)
      assert.ok(msg.startsWith('p1_'), `expected p1_ prefix on ${name}: ${msg}`)
      return { name, ok: false, code: msg.slice(3) }
    }
  })

  const repo = fileURLToPath(new URL('../../../', import.meta.url))
  const python = process.env.NAV_TEST_PYTHON || 'python3'
  const pyScript = [
    'import json, sys',
    'sys.path.insert(0, "ml-controller")',
    'from services.position_risk_owner import resolve_drawdown_halt',
    'cases = json.loads(sys.argv[1])',
    'out = []',
    'for c in cases:',
    '  try:',
    '    v, s = resolve_drawdown_halt(c["circuit"], c["portfolio"])',
    '    out.append({"name": c["name"], "ok": True, "value": v, "source": s})',
    '  except ValueError as exc:',
    '    out.append({"name": c["name"], "ok": False, "code": str(exc)})',
    'print(json.dumps(out))',
  ].join('\n')
  const pyOut = execFileSync(python, ['-c', pyScript, JSON.stringify(cases)], { cwd: repo, encoding: 'utf8' })
  const pyResults = JSON.parse(pyOut.trim().split('\n').at(-1)!)
  assert.deepEqual(tsResults, pyResults)
})
