import { invalidateAdaptiveCache } from './adaptiveConfig'
import { runAdaptiveUpdate } from './adaptiveEngine'
import { invalidateConfigCache } from './tradingConfig'
import { SWING_EXIT_KV } from './swingExitConfig.testSupport'

function assert(condition: unknown, message: string): void {
  if (!condition) throw new Error(message)
}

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
}

function makeFakeDb(calls: Array<{ sql: string; binds: unknown[] }>, riskRow: Record<string, unknown> | null = { date: '2026-06-08', risk_score: 80, risk_level: 'red' }) {
  return {
    prepare(sql: string) {
      const call = { sql, binds: [] as unknown[] }
      calls.push(call)
      return {
        bind(...args: unknown[]) {
          call.binds = args
          return this
        },
        async first() {
          if (sql.includes('FROM market_regime_state_history_v1')) {
            const state = JSON.stringify({
              schema_version: 'market-regime-state-v1',
              label: 'sideways',
              raw_label: 'sideways',
              family: 'sideways',
              run_date: '2026-06-08',
              computed_at: '2026-06-08T08:00:00.000Z',
              source: 'hmm',
              regime_index: 2,
              hmm_state: 1,
              label_zh: '盤整',
              regime_surface: { sideways: 1 },
              consensus_threshold: 0.6,
              weight_multipliers: {},
              regime_evidence: {},
              transition_guard: {},
              monitors: {},
              downstream_contract: {},
            })
            const digest = await crypto.subtle.digest('SHA-256', new TextEncoder().encode(state))
            const checksum = [...new Uint8Array(digest)].map((byte) => byte.toString(16).padStart(2, '0')).join('')
            return { run_date: '2026-06-08', state_json: state, state_checksum: checksum }
          }
          if (sql.includes('FROM market_risk')) return riskRow
          if (sql.includes('SUM(correct_count)')) return { avg_acc: 0.5, sample_count: 120, model_count: 3 }
          return null
        },
        async all() {
          if (sql.includes("period='30d'")) {
            return {
              results: [
                { model_name: 'LightGBM', total_count: 80, accuracy: 0.55, profit_factor: 1.2 },
                { model_name: 'TabM', total_count: 40, accuracy: 0.40, profit_factor: 0.8 },
              ],
            }
          }
          if (sql.includes("period='90d'")) {
            return {
              results: [
                { model_name: 'LightGBM', total_count: 180, accuracy: 0.58, profit_factor: 1.1 },
                { model_name: 'TabM', total_count: 90, accuracy: 0.45, profit_factor: 0.9 },
              ],
            }
          }
          return { results: [] }
        },
      }
    },
  } as unknown as D1Database
}

void (async () => {
  invalidateAdaptiveCache()
  invalidateConfigCache()

  const kv = new FakeKV()
  kv.store.set('ml:adaptive_params', JSON.stringify({
    version: 4,
    confidence_delta: 0,
    position_pct_delta: 0,
    bandit_max_mult: 2.5,
    provenance: { source: 'risk-assess' },
  }))
  kv.store.set('trading:config', JSON.stringify({
    signal: { buySignalScore: 0.51 },
    exit: SWING_EXIT_KV,
    position: { maxPositions: 5 },
    L2_formula: {
      confidence_risk_mult: 0.01,
      confidence_perf_mult: 0.01,
      bandit_loss_thresh_high: 0.9,
      bandit_loss_thresh_med: 0.2,
      bandit_max_mult_high: 1.1,
      bandit_max_mult_med: 1.4,
      bandit_max_mult_low: 2.4,
    },
  }))
  kv.store.set('optimizer:ga:latest', JSON.stringify({
    source: 'ga_optimizer',
    optimizer: 'GAOptimizer',
    status: 'learning',
    updated_at: '2026-06-22T08:00:00.000Z',
    promotion: {
      level: 'L3',
      status: 'approved',
      approved_level: 'L3',
      requested_level: 'L3',
      nextLevel: 'L4',
      canRequestNextLevel: true,
      approvalRequiredForNextLevel: true,
      evaluated_at: '2026-06-22T08:00:00.000Z',
    },
    shadow: { shadow_id: 'ga-shadow-fixture' },
    shadow_maturity: { schema_version: 'ga-shadow-promotion-policy-v1', production_effect: false, ga_candidate_id: 'ga-fixture', shadow_id: 'ga-shadow-fixture', l2_pass: true, l3_pass: true, l4_pass: false },
    history: [{ best_score: 1.1 }, { best_score: 1.2 }],
    best: {
      candidate: { id: 'ga-fixture' },
      score: 1.25,
      metrics: { pbo: 0.2, mdd_95th: 0.16, sharpe: 1.1, trade_count: 120 },
      gate: { passed: true, decision: 'PASS', failed_gates: [] },
    },
    best_alphaFramework: {
      allocation: { weights: { bull: { trend_following: 0.55 } } },
      riskOverlay: { highVolThreshold: 0.04 },
    },
  }))

  const originalFetch = globalThis.fetch
  let requestBody: any = null
  const dbCalls: Array<{ sql: string; binds: unknown[] }> = []
  globalThis.fetch = (async (_input: RequestInfo | URL, init?: RequestInit) => {
    requestBody = JSON.parse(String(init?.body ?? '{}'))
    return new Response(JSON.stringify({
      adaptive_params: {
        confidence_delta: 0.02,
        position_pct_delta: 0,
        sltp_add: null,
        pf_quality_mult: {},
        bandit_max_mult: 1.4,
        bandit_force_explore: false,
        computed_at: '2026-06-08T00:00:00.000Z',
        market_risk_score: 80,
        recent_accuracy_30d: 0.5,
        provenance: {
          source: 'risk-assess',
          l2_formula_source: 'worker_trading_config',
        },
        version: 5,
      },
      summary: 'adaptive ok',
    }), { status: 200, headers: { 'Content-Type': 'application/json' } })
  }) as typeof fetch

  try {
    const summary = await runAdaptiveUpdate({
      DB: makeFakeDb(dbCalls),
      KV: kv as unknown as KVNamespace,
      ML_CONTROLLER_URL: 'https://controller.example.com',
      ML_CONTROLLER_SECRET: 'controller-secret',
    }, { refreshLedger: false })

    assert(summary === 'adaptive ok', 'adaptive update should return controller summary')
    const twToday = new Date(Date.now() + 8 * 3600_000).toISOString().slice(0, 10)
    const riskCalls = dbCalls.filter((call) => call.sql.includes('FROM market_risk'))
    assert(riskCalls.length === 1 && riskCalls[0].sql.includes('WHERE date <= ?'), 'adaptive market risk must be read as of the run date')
    assert(riskCalls[0].binds.length === 1 && riskCalls[0].binds[0] === twToday, 'daily adaptive run must read market risk as of the TW wall-clock date')
    assert(requestBody.market.risk_score === 80 && requestBody.market.risk_level === 'red', 'risk-assess payload must carry the as-of market risk row')
    const modelAccuracyCalls = dbCalls.filter((call) => call.sql.includes('FROM model_accuracy'))
    assert(modelAccuracyCalls.length >= 3, 'adaptive update should query active-8 model_accuracy evidence')
    assert(modelAccuracyCalls.every((call) => call.sql.includes('model_name IN')), 'model_accuracy evidence queries must be scoped to active-8 models')
    const allBinds = modelAccuracyCalls.flatMap((call) => call.binds)
    assert(allBinds.includes('LightGBM') && allBinds.includes('TabM') && allBinds.includes('iTransformer') && !allBinds.includes('TimesFM'), 'active-8 model binds must include tree, TabM, sequence and exclude TimesFM sidecar')
    assert(!allBinds.includes('CatBoost'), 'active-8 adaptive evidence must not bind retired CatBoost')
    assert(requestBody.accuracy.active_9_quality_30d === 0.5, 'risk-assess payload must include Active-8 direct-alpha confidence quality')
    assert(requestBody.accuracy.active_9_samples_30d === 120, 'risk-assess payload must include Active-8 direct-alpha sample count')
    assert(requestBody.accuracy.rows_30d[0].accuracy === 0.55, 'risk-assess rows_30d must carry per-model accuracy for the controller hook')
    assert(requestBody.market.regime === 'sideways', 'risk-assess payload must carry immutable HMM regime family')
    assert(requestBody.market.regime_as_of_date === '2026-06-08', 'risk-assess payload must carry regime evidence date')
    assert(requestBody.market.regime_source === 'hmm', 'risk-assess payload must reject legacy or fallback regime sources')
    assert(requestBody.adaptive_config.L2_formula.bandit_loss_thresh_high === 0.9, 'risk-assess payload must include champion L2_formula')
    assert(requestBody.adaptive_config.baseline_buy_signal_score === 0.51, 'risk-assess payload must include baseline buy score')
    assert(requestBody.adaptive_config.ga_optimizer.status === 'approved', 'risk-assess payload must include GA optimizer promotion status')
    assert(requestBody.adaptive_config.ga_optimizer.promotion.level === 'L3', 'risk-assess payload must include GA promotion level')
    assert(requestBody.adaptive_config.ga_optimizer.runtime_role === 'approved_limited_production_meta_policy_context', 'GA L3 approval should remain limited production context')
    assert(requestBody.adaptive_config.ga_optimizer.applies_to_trading_config === false, 'adaptive GA context must not mutate trading:config')
    assert(requestBody.adaptive_config.ga_optimizer.effect_policy.enabled === true, 'approved L3 GA context should expose an enabled capped effect policy')
    assert(requestBody.adaptive_config.ga_optimizer.effect_policy.max_bandit_max_mult === 1.25, 'approved L3 GA context should cap bandit exposure')
    assert(requestBody.adaptive_config.ga_optimizer.effect_policy.mutates_trading_config === false, 'GA effect policy must not mutate trading:config')
    assert(requestBody.adaptive_config.ga_optimizer.learned_alpha_framework.available === true, 'adaptive GA context should expose learned alphaFramework availability')

    const persisted = JSON.parse(kv.store.get('ml:adaptive_params') ?? '{}')
    assert(persisted.provenance.l2_formula_source === 'worker_trading_config', 'adaptive params provenance must preserve L2 formula source')
    assert(persisted.bandit_context.linucb_reward_ledger.reward_ledger_status === 'handled_by_post_verify_chain', 'post-verify chain should avoid duplicate ledger refresh')
    assert(persisted.bandit_context.ga_optimizer.promotion.level === 'L3', 'adaptive params must persist GA optimizer context')
    assert(persisted.bandit_context.ga_optimizer.applies_to_trading_config === false, 'persisted GA context must not imply direct trading config mutation')
    assert(persisted.bandit_context.ga_optimizer.effect_policy.scope === 'limited_capped_meta_policy_context', 'persisted GA context should keep capped effect scope')
  } finally {
    globalThis.fetch = originalFetch
    invalidateAdaptiveCache()
    invalidateConfigCache()
  }

  // No market_risk row on or before the run date: fail closed, never fall back to a later row or a default.
  let controllerCalled = false
  globalThis.fetch = (async () => {
    controllerCalled = true
    return new Response('{}', { status: 200 })
  }) as typeof fetch
  try {
    const missingKv = new FakeKV()
    missingKv.store = new Map(kv.store)
    let failure = ''
    await runAdaptiveUpdate({
      DB: makeFakeDb([], null),
      KV: missingKv as unknown as KVNamespace,
      ML_CONTROLLER_URL: 'https://controller.example.com',
      ML_CONTROLLER_SECRET: 'controller-secret',
    }, { refreshLedger: false }).catch((error: Error) => { failure = error.message })
    assert(failure.startsWith('adaptive_market_risk_missing:'), `missing as-of market risk must fail closed, got ${failure}`)
    assert(!controllerCalled, 'missing as-of market risk must not reach the controller')
  } finally {
    globalThis.fetch = originalFetch
    invalidateAdaptiveCache()
    invalidateConfigCache()
  }
})()
