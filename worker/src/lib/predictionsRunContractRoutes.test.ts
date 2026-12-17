import assert from 'node:assert/strict'
import { test } from 'node:test'
import { Hono } from 'hono'
import { stocks } from '../routes/stocks'
import { PREDICTIONS_RUN_CONTRACT_GATE_KEY } from './predictionsRunContract'

// Card #654 PR-A retired the zero-caller unauthenticated stock prediction routes; confirm they stay 404.
test('retired stock prediction and ai-summary routes are removed (404)', async () => {
  const app = new Hono().route('/stocks', stocks as any)
  assert.equal((await app.request('/stocks/1/predictions')).status, 404)
  assert.equal((await app.request('/stocks/1/ai-summary')).status, 404)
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
