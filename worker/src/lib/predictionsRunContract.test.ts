import assert from 'node:assert/strict'
import { DatabaseSync } from 'node:sqlite'
import { readFileSync } from 'node:fs'
import { test } from 'node:test'
import {
  hydratePredictionForecastData, hydratePredictionRows, manualPredictionForecastData, readPredictionsRunContract, writePredictionsRunContract,
  PREDICTIONS_RUN_CONTRACT_CODEC, PREDICTIONS_RUN_CONTRACT_DOMAIN, PREDICTIONS_RUN_CONTRACT_GATE_KEY,
  PREDICTIONS_RUN_CONTRACT_SCHEMA, READ_PREDICTIONS_RUN_CONTRACT_SQL,
} from './predictionsRunContract'
import { sha256Text } from './datasetSnapshots'

// Written by ml-controller services/predictions_run_contract.py (test_golden_fixture_is_the_codec_output).
const golden = JSON.parse(readFileSync('../ml-controller/tests/fixtures/predictions_run_contract_golden.json', 'utf8')) as {
  full: string[]; compact: string[]; values: Record<string, string>
}

function fixture(gate: string | null) {
  const db = new DatabaseSync(':memory:')
  const ops = readFileSync('domain-schemas/ops.sql', 'utf8')
  for (const table of ['run_artifacts', 'artifact_hard_references']) {
    db.exec(ops.match(new RegExp(`CREATE TABLE IF NOT EXISTS ${table} \\([\\s\\S]*?\\n\\);`))![0])
  }
  db.exec(readFileSync('domain-migrations/ops/0020_artifact_deletion_claims.sql', 'utf8'))
  function prepare(sql: string) {
    let params: any[] = []
    return { bind(...values: any[]) { params = values; return this },
      async first() { return db.prepare(sql).get(...params) ?? null },
      async all() { return { results: db.prepare(sql).all(...params) } },
      async run() { return { success: true, meta: { changes: Number(db.prepare(sql).run(...params).changes) } } } }
  }
  const objects = new Map<string, string>()
  const env = { DB: { prepare }, KV: { async get(key: string) { return key === PREDICTIONS_RUN_CONTRACT_GATE_KEY ? gate : null } },
    ARTIFACTS: {
      async get(key: string) { const body = objects.get(key); return body == null ? null : { text: async () => body, size: Buffer.byteLength(body) } },
      async put(key: string, body: string) { objects.set(key, body) },
    } } as any
  return { db, env, objects }
}

const ON = JSON.stringify({ schema_version: 'predictions-run-contract-writer-v1', enabled: true })
const contract = (values: Record<string, string>) =>
  ({ schema_version: PREDICTIONS_RUN_CONTRACT_SCHEMA, codec: PREDICTIONS_RUN_CONTRACT_CODEC, run_date: '2026-11-16', values })

test('gate off: no artifact, the controller writes full rows', async () => {
  const f = fixture(null)
  const result = await writePredictionsRunContract(f.env, { run_date: '2026-11-16', contract: contract(golden.values) })
  assert.equal(result.writer_enabled, false)
  assert.equal(f.objects.size, 0)
})

test('Python codec rows hydrate to the exact original bytes through the stored contract', async () => {
  const f = fixture(ON)
  const written = await writePredictionsRunContract(f.env, { run_date: '2026-11-16', contract: contract(golden.values) })
  assert.equal(written.writer_enabled, true)
  assert.match(String(written.artifact_id), new RegExp(`^artifact:${PREDICTIONS_RUN_CONTRACT_DOMAIN}:2026-11-16:`))
  const readback = await readPredictionsRunContract(f.env, written.artifact_id)
  assert.equal(readback.checksum, written.checksum)
  const ref = `, "$rc_artifact": ${JSON.stringify({ artifact_id: written.artifact_id, checksum: written.checksum }).replace(/":/g, '": ').replace(/,"/g, ', "')}}`
  for (const [index, row] of golden.compact.entries()) {
    const compact = row.slice(0, row.lastIndexOf(', "$rc_artifact": ')) + ref
    assert.equal(await hydratePredictionForecastData(f.env, compact), golden.full[index])
  }
  // Old full rows and non-strings pass through unchanged.
  assert.equal(await hydratePredictionForecastData(f.env, golden.full[0]), golden.full[0])
  assert.equal(await hydratePredictionForecastData(f.env, null), null)
})

test('a contract that cannot be verified degrades the row to null, never to stub data', async () => {
  const f = fixture(ON)
  // A distinct contract: the verified-contract cache is keyed by (artifact_id, checksum).
  const extra = '"tamper_case": true'
  const values = { ...golden.values, [(await sha256Text(extra)).slice(7, 31)]: extra }
  const written = await writePredictionsRunContract(f.env, { run_date: '2026-11-16', contract: contract(values) })
  for (const key of f.objects.keys()) f.objects.set(key, f.objects.get(key)!.replace('全市場', '全市埸'))
  const row = golden.compact[0].slice(0, golden.compact[0].lastIndexOf(', "$rc_artifact": '))
    + `, "$rc_artifact": {"artifact_id": "${written.artifact_id}", "checksum": "${written.checksum}"}}`
  const rows = [{ forecast_data: row }]
  await hydratePredictionRows(f.env, rows, 'forecast_data')
  assert.equal(rows[0].forecast_data, null)
})

test('the writer rejects a contract whose value keys are not their content hash', async () => {
  const f = fixture(ON)
  const [key] = Object.keys(golden.values)
  await assert.rejects(writePredictionsRunContract(f.env, { run_date: '2026-11-16',
    contract: contract({ ...golden.values, [key]: golden.values[key] + ' ' }) }), /value_checksum_mismatch/)
})

test('contract manifest lookup seeks run_artifacts by primary key (no SCAN)', () => {
  const db = new DatabaseSync(':memory:')
  const ops = readFileSync('domain-schemas/ops.sql', 'utf8')
  db.exec(ops.match(/CREATE TABLE IF NOT EXISTS run_artifacts \([\s\S]*?\n\);/)![0])
  for (const index of ops.matchAll(/CREATE (?:UNIQUE )?INDEX IF NOT EXISTS \w+\s+ON run_artifacts\([^;]*\);/g)) db.exec(index[0])
  const plan = db.prepare(`EXPLAIN QUERY PLAN ${READ_PREDICTIONS_RUN_CONTRACT_SQL}`)
    .all('artifact:predictions_run_contract:2026-11-16:x', PREDICTIONS_RUN_CONTRACT_DOMAIN, PREDICTIONS_RUN_CONTRACT_SCHEMA)
    .map((row) => String(row.detail))
  assert.ok(plan.some((detail) => /^SEARCH run_artifacts USING INDEX sqlite_autoindex_run_artifacts_1 \(artifact_id=\?\)/.test(detail)), plan.join(' | '))
  assert.ok(!plan.some((detail) => /^SCAN /.test(detail)), plan.join(' | '))
})

// Row-width budget for the Worker-side predictions write point (storage only; CI fails over budget).
const MANUAL_ROW_BUDGET = 4096
test('on-demand /api/ml/predict row stays within one 4 KiB page', () => {
  const forecasts = Array.from({ length: 14 }, (_, i) => ({ date: `2026-11-${String(i + 1).padStart(2, '0')}`,
    forecast: 1234.5678 + i, lower95: 1200.1234 + i, upper95: 1270.9876 + i }))
  const models = ['LightGBM', 'ExtraTrees', 'TabM', 'GNN', 'XGBoost', 'PatchTST', 'DLinear', 'iTransformer']
    .map((name) => ({ name, direction: 'up', confidence: 0.612345, direction_accuracy: 0.554321, weight: 0.125 }))
  const row = manualPredictionForecastData({ forecasts, models, signal: 'STRONG_BUY' })
  assert.deepEqual(JSON.parse(row), { forecasts, models, signal: 'STRONG_BUY' })
  assert.ok(Buffer.byteLength(row) <= MANUAL_ROW_BUDGET, String(Buffer.byteLength(row)))
})

test('internal routes: service token required, gate off answers writer_enabled=false', async () => {
  const { adminControlRoutes } = await import('../routes/adminControlRoutes')
  const f = fixture(null)
  f.env.STOCKVISION_AUTH_TOKEN = 'fixture-service'
  const path = 'https://fixture/api/internal/evidence-artifacts/predictions-run-contract/write'
  const body = JSON.stringify({ run_date: '2026-11-16', contract: contract(golden.values) })
  assert.equal((await adminControlRoutes.request(path, { method: 'POST', body }, f.env)).status, 401)
  const off = await adminControlRoutes.request(path, { method: 'POST', headers: { Authorization: 'Bearer fixture-service' }, body }, f.env)
  assert.equal(off.status, 200)
  assert.deepEqual(await off.json(), { ok: true, writer_enabled: false, reason: 'gate_missing', artifact_id: null, checksum: null })
  const bad = await adminControlRoutes.request(path.replace('/write', '/read'), { method: 'POST',
    headers: { Authorization: 'Bearer fixture-service' }, body: JSON.stringify({ artifact_id: 'artifact:other:x' }) }, f.env)
  assert.equal(bad.status, 400)
})

test('backfill script SQL (ml-controller) seeks predictions by date / primary key, no SCAN', () => {
  const script = readFileSync('../ml-controller/scripts/backfill_predictions_run_contract.py', 'utf8')
  const sql = (name: string) => JSON.parse('"' + script.match(new RegExp(`${name} = \\(?((?:"[^"]*"\\s*)+)\\)?`))![1]
    .match(/"([^"]*)"/g)!.map((part) => part.slice(1, -1)).join('') + '"')
  const db = new DatabaseSync(':memory:')
  const schema = readFileSync('domain-schemas/learning.sql', 'utf8')
  db.exec(schema.match(/CREATE TABLE IF NOT EXISTS predictions \([\s\S]*?\n\);/)![0])
  for (const index of schema.matchAll(/CREATE INDEX IF NOT EXISTS \w+\s+ON predictions\([^;]*\);/g)) db.exec(index[0])
  for (const [name, params] of [['READ_SQL', ['2026-11-16', 0]], ['UPDATE_SQL', ['{}', 1, '{}']]] as const) {
    const plan = db.prepare(`EXPLAIN QUERY PLAN ${sql(name)}`).all(...params).map((row) => String(row.detail))
    assert.ok(plan.some((detail) => /^SEARCH predictions/.test(detail)), `${name}: ${plan.join(' | ')}`)
    assert.ok(!plan.some((detail) => /^SCAN /.test(detail)), `${name}: ${plan.join(' | ')}`)
  }
})
