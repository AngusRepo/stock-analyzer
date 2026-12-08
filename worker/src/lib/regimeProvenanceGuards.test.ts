// Regime write/read provenance: /api/admin/optuna-push source=regime refuses a push that is not an HMM
// publication (no defaulted label), and the screener applies the risk runtime's HMM provenance check.
import assert from 'node:assert/strict'
import test from 'node:test'
import { adminOptunaRoutes } from '../routes/adminOptunaRoutes'
import type { Bindings } from '../types'
import { runBottomUpScreener } from './marketScreener'
import { MARKET_REGIME_STATE_KEY, buildMarketRegimeState } from './marketRegimeState'
import { fixtureProvenance } from './riskProtocol.testSupport'
import { withSwingExit } from './swingExitConfig.testSupport'

class FakeKV {
  store = new Map<string, string>()
  async get(key: string, mode?: string) {
    const raw = this.store.get(key)
    if (raw == null) return null
    return mode === 'json' ? JSON.parse(raw) : raw
  }
  async put(key: string, value: string) { this.store.set(key, value) }
  async delete(key: string) { this.store.delete(key) }
  async list() { return { keys: [], list_complete: true } }
}

function pushEnv() {
  const writes: string[] = []
  const revisions = new Map<string, { state_json: string; state_checksum: string }>()
  const marketDb = {
    prepare(sql: string) {
      let values: unknown[] = []
      const statement = {
        bind(...bound: unknown[]) { values = bound; return statement },
        async first() {
          return sql.includes('FROM market_regime_state_revisions_v1') ? revisions.get(`${values[0]}:${values[1]}`) ?? null : null
        },
        async all() { return { results: [] } },
        async run() {
          writes.push(sql)
          if (sql.includes('INTO market_regime_state_revisions_v1')) {
            revisions.set(`${values[0]}:${values[1]}`, { state_json: String(values[2]), state_checksum: String(values[1]) })
          }
          return { success: true, meta: {} }
        },
      }
      return statement
    },
    async batch(statements: Array<{ run(): Promise<unknown> }>) { return Promise.all(statements.map((statement) => statement.run())) },
  }
  const kv = new FakeKV()
  const env = {
    KV: kv,
    STOCKVISION_AUTH_TOKEN: 'service-token',
    MULTI_D1_ACTIVE_DOMAINS: 'market',
    MULTI_D1_STRICT: 'true',
    MARKET_DB: marketDb,
  } as unknown as Bindings
  return { env, kv, writes }
}

async function pushRegime(env: Bindings, params: Record<string, unknown>) {
  return adminOptunaRoutes.request('/api/admin/optuna-push', {
    method: 'POST',
    headers: { Authorization: 'Bearer service-token', 'Content-Type': 'application/json' },
    body: JSON.stringify({ source: 'regime', params, meta: { computed_at: '2026-12-07T06:40:00.000Z', run_date: '2026-12-07' } }),
  }, env)
}

// The params ml-controller/routers/regime.py sends (push_optuna_result(source='regime', ...)).
const producerParams = {
  label: 'volatile',
  raw_label: 'bear_market',
  regime_index: 1,
  hmm_state: 2,
  label_zh: '高波動',
  regime_surface: { bull_market: 0.1, volatile: 0.5, sideways: 0.1, bear_market: 0.3 },
  consensus_threshold: 0.6,
  weight_multipliers: { lightgbm: 1 },
  regime_evidence: { effective_label: 'volatile', hmm_provenance: fixtureProvenance('2026-12-07') },
  transition_guard: { status: 'held' },
  monitors: {},
}

test('a regime push without a label writes nothing instead of defaulting to sideways', async () => {
  for (const label of [undefined, null, '', 'unknown', 'bull', 'BULL_MARKET', 3]) {
    const { env, kv, writes } = pushEnv()
    const res = await pushRegime(env, { ...producerParams, label })
    assert.equal(res.status, 400, `label=${String(label)} must be rejected`)
    const body = await res.json() as any
    assert.match(body.error, /Invalid regime label/)
    assert.equal(kv.store.size, 0, 'no KV write (state, legacy mirrors, archive or audit)')
    assert.equal(writes.length, 0, 'no Market D1 regime history write')
  }
})

test('the HMM producer payload is still accepted and stored with its provenance', async () => {
  const { env, kv, writes } = pushEnv()
  const res = await pushRegime(env, producerParams)
  assert.equal(res.status, 200)
  const stored = JSON.parse(kv.store.get(MARKET_REGIME_STATE_KEY)!)
  assert.equal(stored.label, 'volatile')
  assert.equal(stored.raw_label, 'bear_market')
  assert.equal(stored.family, 'volatile')
  assert.equal(stored.run_date, '2026-12-07')
  assert.equal(stored.regime_evidence.hmm_provenance.feature_date, '2026-12-07')
  assert(writes.some((sql) => sql.includes('market_regime_state_history_v1')), 'D1 history still written')
})

async function screenerFailure(state: unknown): Promise<string> {
  const kv = new FakeKV()
  kv.store.set('trading:config', JSON.stringify(withSwingExit<{ exit?: unknown; position: { maxPositions: number } }>({ position: { maxPositions: 5 } })))
  if (state) kv.store.set(MARKET_REGIME_STATE_KEY, JSON.stringify(state))
  const env = { KV: kv } as unknown as Bindings
  try {
    await runBottomUpScreener(env, '2026-12-07')
  } catch (error) {
    return error instanceof Error ? error.message : String(error)
  }
  return 'no_error'
}

function hmmState(provenance: unknown) {
  return buildMarketRegimeState({
    label: 'bull_market',
    runDate: '2026-12-07',
    computedAt: '2026-12-07T06:40:00.000Z',
    params: { regime_evidence: provenance === undefined ? {} : { hmm_provenance: provenance } },
  })
}

test('the screener refuses an hmm-tagged regime state without the HMM provenance the risk runtime requires', async () => {
  assert.match(await screenerFailure(null), /^screener_regime_pit_unavailable:/)
  const missing = await screenerFailure(hmmState(undefined))
  assert.match(missing, /^screener_regime_hmm_provenance_unverified:expected=2026-12-07/)
  const wrongDate = await screenerFailure(hmmState(fixtureProvenance('2026-12-04')))
  assert.match(wrongDate, /^screener_regime_hmm_provenance_unverified:/)
  const wrongContract = await screenerFailure(hmmState({ ...fixtureProvenance('2026-12-07'), input_contract: 'f'.repeat(64) }))
  assert.match(wrongContract, /^screener_regime_hmm_provenance_unverified:/)
  // A verified publication passes the regime gate; the run then stops at the next owner (adaptive params) on
  // this empty test env.
  const verified = await screenerFailure(hmmState(fixtureProvenance('2026-12-07')))
  assert.doesNotMatch(verified, /screener_regime_/)
  assert.match(verified, /adaptive params missing/)
})
