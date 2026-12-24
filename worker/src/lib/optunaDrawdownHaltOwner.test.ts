import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import { DatabaseSync } from 'node:sqlite'
import test from 'node:test'
import { adminOptunaRoutes } from '../routes/adminOptunaRoutes'
import type { Bindings } from '../types'
import { DEFAULT_TRADING_CONFIG, invalidateConfigCache } from './tradingConfig'
import { RISK_CONFIG_FIXTURE } from './riskConfig.testSupport'
import { withSwingExit } from './swingExitConfig.testSupport'

const SERVICE_TOKEN = 'test-drawdown-halt-owner-token'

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

async function seedTradingConfig(kv: FakeKV) {
  const base = withSwingExit(structuredClone(DEFAULT_TRADING_CONFIG)) as Record<string, any>
  base.circuit.maxPositionPct = 0.08
  base.circuit.drawdownScaleStart = 0.03
  await kv.put('trading:config', JSON.stringify(base))
  await kv.put('trading:risk_config', JSON.stringify(RISK_CONFIG_FIXTURE))
  invalidateConfigCache()
}

test('POST /api/admin/optuna-push?prod=1 risk_params preserves drawdownHalt and maxPositionPct', async (t) => {
  const kv = new FakeKV()
  const db = createSqliteD1(t, ['parameter_candidate_registry', 'parameter_candidate_events'])
  await seedTradingConfig(kv)
  const env = makeEnv(kv, db)

  const res = await adminOptunaRoutes.request('/api/admin/optuna-push?prod=1', {
    method: 'POST',
    headers: authHeaders({ 'X-Confirm-Prod': 'true' }),
    body: JSON.stringify({
      source: 'risk_params',
      params: { drawdown_halt: 0.09, max_position_pct: 0.2, risk_pct: 0.012 },
      meta: { run_id: 'optuna-risk-prod-1' },
    }),
  }, env)

  assert.equal(res.status, 200)
  const body = await res.json() as any
  assert.equal(body.target, 'prod')
  assert.deepEqual(body.skippedFields, [
    { field: 'circuit.drawdownHalt', reason: 'trading_config_owns_drawdown_halt' },
    { field: 'circuit.maxPositionPct', reason: 'trading_config_owns_max_position_pct' },
  ])
  assert.ok(!body.updatedFields.some((f: string) => /drawdownHalt|maxPositionPct/i.test(f)))

  const stored = await kv.get('trading:config', 'json') as any
  assert.equal('drawdownHalt' in stored.circuit, false)
  assert.equal(stored.circuit.maxPositionPct, 0.08)
  assert.equal(stored.position.riskPctPerTrade, 0.012)

  const audit = await kv.get(body.audit_key, 'json') as any
  assert.deepEqual(audit.skippedFields, body.skippedFields)
  assert.ok(!audit.updatedFields.some((f: string) => /drawdownHalt|maxPositionPct/i.test(f)))
})

test('POST /api/admin/optuna-push sandbox risk_params preserves drawdownHalt and maxPositionPct', async (t) => {
  const kv = new FakeKV()
  const db = createSqliteD1(t, ['parameter_candidate_registry', 'parameter_candidate_events'])
  await seedTradingConfig(kv)
  const env = makeEnv(kv, db)

  const res = await adminOptunaRoutes.request('/api/admin/optuna-push', {
    method: 'POST',
    headers: authHeaders(),
    body: JSON.stringify({
      source: 'risk_params',
      params: { drawdown_halt: 0.09, max_position_pct: 0.2, risk_pct: 0.013 },
      meta: { run_id: 'optuna-risk-sb-1' },
    }),
  }, env)

  assert.equal(res.status, 200)
  const body = await res.json() as any
  assert.equal(body.target, 'sandbox')
  assert.deepEqual(body.skippedFields, [
    { field: 'circuit.drawdownHalt', reason: 'trading_config_owns_drawdown_halt' },
    { field: 'circuit.maxPositionPct', reason: 'trading_config_owns_max_position_pct' },
  ])

  const sbEntry = await kv.get(body.sandbox_id, 'json') as any
  assert.equal('drawdownHalt' in sbEntry.config.circuit, false)
  assert.equal(sbEntry.config.circuit.maxPositionPct, 0.08)
  assert.equal(sbEntry.config.position.riskPctPerTrade, 0.013)

  const audit = await kv.get(body.audit_key, 'json') as any
  assert.deepEqual(audit.skippedFields, body.skippedFields)
  assert.ok(!audit.updatedFields.some((f: string) => /drawdownHalt|maxPositionPct/i.test(f)))
})

test('POST /api/admin/optuna-push l2_sensitivity preserves drawdownHalt and maxPositionPct on prod and sandbox', async (t) => {
  const kv = new FakeKV()
  const db = createSqliteD1(t, ['parameter_candidate_registry', 'parameter_candidate_events'])
  await seedTradingConfig(kv)
  const env = makeEnv(kv, db)

  // Sandbox push
  const sbRes = await adminOptunaRoutes.request('/api/admin/optuna-push', {
    method: 'POST',
    headers: authHeaders(),
    body: JSON.stringify({
      source: 'l2_sensitivity',
      params: { circuit: { drawdownHalt: 0.09, maxPositionPct: 0.22, drawdownScaleStart: 0.04 } },
      meta: { run_id: 'optuna-l2-sb-1' },
    }),
  }, env)
  assert.equal(sbRes.status, 200)
  const sbBody = await sbRes.json() as any
  assert.equal(sbBody.target, 'sandbox')
  assert.deepEqual(sbBody.skippedFields, [
    { field: 'circuit.drawdownHalt', reason: 'trading_config_owns_drawdown_halt' },
    { field: 'circuit.maxPositionPct', reason: 'trading_config_owns_max_position_pct' },
  ])
  assert.deepEqual(sbBody.updatedFields, ['circuit.drawdownScaleStart'])
  const sbEntry = await kv.get(sbBody.sandbox_id, 'json') as any
  assert.equal('drawdownHalt' in sbEntry.config.circuit, false)
  assert.equal(sbEntry.config.circuit.maxPositionPct, 0.08)
  assert.equal(sbEntry.config.circuit.drawdownScaleStart, 0.04)

  // Prod push
  const prodRes = await adminOptunaRoutes.request('/api/admin/optuna-push?prod=1', {
    method: 'POST',
    headers: authHeaders({ 'X-Confirm-Prod': 'true' }),
    body: JSON.stringify({
      source: 'l2_sensitivity',
      params: { circuit: { drawdownHalt: 0.09, maxPositionPct: 0.22, drawdownScaleStart: 0.04 } },
      meta: { run_id: 'optuna-l2-prod-1' },
    }),
  }, env)
  assert.equal(prodRes.status, 200)
  const prodBody = await prodRes.json() as any
  assert.equal(prodBody.target, 'prod')
  assert.deepEqual(prodBody.skippedFields, [
    { field: 'circuit.drawdownHalt', reason: 'trading_config_owns_drawdown_halt' },
    { field: 'circuit.maxPositionPct', reason: 'trading_config_owns_max_position_pct' },
  ])
  assert.deepEqual(prodBody.updatedFields, ['circuit.drawdownScaleStart'])
  const stored = await kv.get('trading:config', 'json') as any
  assert.equal('drawdownHalt' in stored.circuit, false)
  assert.equal(stored.circuit.maxPositionPct, 0.08)
  assert.equal(stored.circuit.drawdownScaleStart, 0.04)

  const audit = await kv.get(prodBody.audit_key, 'json') as any
  assert.deepEqual(audit.skippedFields, prodBody.skippedFields)
  assert.ok(!audit.updatedFields.some((f: string) => /drawdownHalt|maxPositionPct/i.test(f)))
})

test('POST /api/admin/optuna-push research_sweep execution_risk sandbox preserves drawdownHalt and maxPositionPct', async (t) => {
  const kv = new FakeKV()
  const db = createSqliteD1(t, ['parameter_candidate_registry', 'parameter_candidate_events'])
  await seedTradingConfig(kv)
  const env = makeEnv(kv, db)

  const res = await adminOptunaRoutes.request('/api/admin/optuna-push', {
    method: 'POST',
    headers: authHeaders(),
    body: JSON.stringify({
      source: 'research_sweep',
      params: {
        sources: {
          sltp: { sl_mult: 1.4, tp_mult: 2.2 },
          risk_params: { drawdown_halt: 0.09, max_position_pct: 0.2, risk_pct: 0.014 },
        },
      },
      meta: { run_id: 'optuna-sweep-sb-1', candidate_group: 'execution_risk' },
    }),
  }, env)

  assert.equal(res.status, 200)
  const body = await res.json() as any
  assert.equal(body.target, 'sandbox')
  assert.deepEqual(body.skippedFields, [
    { field: 'circuit.drawdownHalt', reason: 'trading_config_owns_drawdown_halt' },
    { field: 'circuit.maxPositionPct', reason: 'trading_config_owns_max_position_pct' },
  ])

  const sbEntry = await kv.get(body.sandbox_id, 'json') as any
  assert.equal('drawdownHalt' in sbEntry.config.circuit, false)
  assert.equal(sbEntry.config.circuit.maxPositionPct, 0.08)
  assert.equal(sbEntry.config.sltp.slMultBase, 1.4)
  assert.equal(sbEntry.config.position.riskPctPerTrade, 0.014)

  const audit = await kv.get(body.audit_key, 'json') as any
  assert.deepEqual(audit.skippedFields, body.skippedFields)
  assert.ok(!audit.updatedFields.some((f: string) => /drawdownHalt|maxPositionPct/i.test(f)))
})
