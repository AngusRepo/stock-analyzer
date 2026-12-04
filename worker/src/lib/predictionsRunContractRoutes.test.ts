import assert from 'node:assert/strict'
import { DatabaseSync } from 'node:sqlite'
import { readFileSync } from 'node:fs'
import { test } from 'node:test'
import { Hono } from 'hono'
import { stocks } from '../routes/stocks'
import {
  writePredictionsRunContract, PREDICTIONS_RUN_CONTRACT_CODEC, PREDICTIONS_RUN_CONTRACT_GATE_KEY, PREDICTIONS_RUN_CONTRACT_SCHEMA,
} from './predictionsRunContract'

// Routes that hand a predictions forecast_data (or values parsed from it) to a client must hydrate
// compact rows: a key the codec moved into the run contract is otherwise missing from the response.
// Rows are the Python codec output (ml-controller tests/fixtures/predictions_run_contract_golden.json).
const golden = JSON.parse(readFileSync('../ml-controller/tests/fixtures/predictions_run_contract_golden.json', 'utf8')) as {
  full: string[]; compact: string[]; values: Record<string, string>
}
const REF = ', "$rc_artifact": '
const today = new Date(Date.now() + 8 * 3600_000).toISOString().slice(0, 10)

function d1(db: DatabaseSync): D1Database {
  return { prepare(sql: string) {
    let args: any[] = []
    const stmt = { bind(...values: any[]) { args = values; return stmt },
      async first() { return db.prepare(sql).get(...args) ?? null },
      async all() { return { results: db.prepare(sql).all(...args) } },
      async run() { return { success: true, meta: { changes: Number(db.prepare(sql).run(...args).changes) } } } }
    return stmt
  } } as unknown as D1Database
}

async function fixture(options: { tamper?: boolean } = {}) {
  const db = new DatabaseSync(':memory:')
  for (const domain of ['core', 'market', 'learning', 'ops']) db.exec(readFileSync(`domain-schemas/${domain}.sql`, 'utf8'))
  const objects = new Map<string, string>()
  const env = { DB: d1(db),
    KV: { async get(key: string) {
      return key === PREDICTIONS_RUN_CONTRACT_GATE_KEY ? JSON.stringify({ schema_version: 'predictions-run-contract-writer-v1', enabled: true }) : null } },
    ARTIFACTS: {
      async get(key: string) { const body = objects.get(key); return body == null ? null : { text: async () => body, size: Buffer.byteLength(body) } },
      async put(key: string, body: string) { objects.set(key, body) } } } as any
  // A run date of its own per fixture: the Worker caches verified contracts by (artifact_id, checksum).
  const runDate = `2026-11-${String(10 + Math.floor(Math.random() * 18)).padStart(2, '0')}`
  const extra = `"fixture_nonce": ${Math.random()}`
  const { sha256Text } = await import('./datasetSnapshots')
  const values = { ...golden.values, [(await sha256Text(extra)).slice(7, 31)]: extra }
  const written = await writePredictionsRunContract(env, { run_date: runDate,
    contract: { schema_version: PREDICTIONS_RUN_CONTRACT_SCHEMA, codec: PREDICTIONS_RUN_CONTRACT_CODEC, run_date: runDate, values } })
  if (options.tamper) for (const key of objects.keys()) objects.set(key, objects.get(key)!.replace('"', ' "'))
  const ref = `${REF}{"artifact_id": "${written.artifact_id}", "checksum": "${written.checksum}"}}`
  const compact = golden.compact.map((row) => row.slice(0, row.lastIndexOf(REF)) + ref)
  db.prepare("INSERT INTO stocks (id, symbol, name) VALUES (1, '2330', 'TSMC')").run()
  db.prepare(`INSERT INTO daily_recommendations (date, symbol, name, rank, score, reason) VALUES (?, '2330', 'TSMC', 1, 0.9, 'r')`).run(today)
  db.prepare(`INSERT INTO predictions (stock_id, model_name, generated_at, prediction_date, forecast_data, trade_signal)
    VALUES (1, 'ensemble', ?, ?, ?, 'buy')`).run(`${today}T10:00:00Z`, today, compact[0])
  assert.notEqual(compact[0], golden.full[0])
  return { env, app: new Hono().route('/stocks', stocks as any) }
}

test('/stocks/:id/predictions returns the original forecast_data of a compact row', async () => {
  const { env, app } = await fixture()
  const res = await app.request('/stocks/1/predictions', {}, env)
  assert.equal(res.status, 200)
  const rows = await res.json() as any[]
  assert.equal(rows.length, 1)
  assert.equal(rows[0].forecast_data, golden.full[0])
})

test('/stocks/:id/ai-summary reads moved keys (alpha_allocation) from the hydrated row', async () => {
  const { env, app } = await fixture()
  const res = await app.request('/stocks/1/ai-summary', {}, env)
  assert.equal(res.status, 200)
  const body = await res.json() as any
  const rec = body.recommendation ?? body.data?.recommendation
  assert.ok(rec, JSON.stringify(Object.keys(body)))
  assert.equal(rec.prediction_forecast_data, golden.full[0])
  assert.deepEqual(rec.alpha_allocation, JSON.parse(golden.full[0]).alpha_allocation)
  assert.equal(rec.predictions_status, 'ok')
})

test('/stocks/:id/ai-summary reports an unreadable run contract as unavailable, not as ok', async () => {
  const { env, app } = await fixture({ tamper: true })
  const res = await app.request('/stocks/1/ai-summary', {}, env)
  assert.equal(res.status, 200)
  const body = await res.json() as any
  const rec = body.recommendation ?? body.data?.recommendation
  assert.equal(rec.prediction_forecast_data, null)
  assert.equal(rec.predictions_status, 'unavailable')
  assert.match(String(rec.predictions_error), /^predictions_run_contract_/)
})

test('POST /predictions-run-contract/gate: service token, exact {} body, writer_enabled only for an enabled v1 gate', async () => {
  const { adminControlRoutes } = await import('../routes/adminControlRoutes')
  const url = 'https://fixture/api/internal/evidence-artifacts/predictions-run-contract/gate'
  const gate = new Map<string, string>()
  const env = { STOCKVISION_AUTH_TOKEN: 'fixture-service', KV: { async get(key: string) { return gate.get(key) ?? null } } } as any
  const post = (body: string, auth = true) => adminControlRoutes.request(url,
    { method: 'POST', headers: auth ? { Authorization: 'Bearer fixture-service' } : {}, body }, env)

  assert.equal((await post('{}', false)).status, 401)
  let res = await post('{}')
  assert.equal(res.status, 200)
  assert.deepEqual(await res.json(), { ok: true, writer_enabled: false, reason: 'gate_missing' })
  for (const body of ['{"run_date": "2026-11-27"}', '[]', 'null']) {
    res = await post(body)
    assert.equal(res.status, 400, body)
    assert.deepEqual(await res.json(), { error: 'predictions_run_contract_request_invalid' })
  }
  gate.set(PREDICTIONS_RUN_CONTRACT_GATE_KEY, JSON.stringify({ schema_version: 'predictions-run-contract-writer-v1', enabled: 'true' }))
  assert.equal(((await (await post('{}')).json()) as any).writer_enabled, false)
  gate.set(PREDICTIONS_RUN_CONTRACT_GATE_KEY, JSON.stringify({ schema_version: 'predictions-run-contract-writer-v1', enabled: true }))
  assert.deepEqual(await (await post('{}')).json(), { ok: true, writer_enabled: true, reason: 'gate_enabled' })
})
