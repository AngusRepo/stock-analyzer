import {
  ADAPTIVE_META_LAYER_GOVERNANCE,
  DEFAULT_ADAPTIVE_PARAMS,
  getAdaptiveParamsForRegime,
  normalizeAdaptiveParams,
  resolveAdaptiveParamsForRegime,
  setAdaptiveParams,
} from './adaptiveConfig'
import { normalizeRiskConfig } from './riskConfig'
import { DEFAULT_TRADING_CONFIG } from './tradingConfig'
import { readFileSync } from 'node:fs'

function assert(condition: unknown, message: string): void {
  if (!condition) throw new Error(message)
}

const normalized = normalizeAdaptiveParams({
  confidence_delta: 0.03,
  threshold_components: {
    effective_delta: -0.012,
    formula: 'risk_penalty + model_quality_penalty + volatility_penalty - regime_opportunity_credit - trend_quality_credit',
  },
  position_pct_delta: 0.01,
  bandit_context: { reward_ledger: 'paper_orders.sell_5d', decision: 'reward_ledger_ok' },
  computed_at: '2026-05-05T01:00:00.000Z',
  version: 12,
  circuit: { drawdownHalt: 0.10 },
  alphaFramework: { allocation: { slateSize: 99 } },
} as any, { source: 'ml-controller', fallback: false })

assert(normalized.confidence_delta === 0.03, 'adaptive params must preserve allowed daily deltas')
assert((normalized.threshold_components as any)?.effective_delta === -0.012, 'adaptive params must preserve threshold component audit bundle')
assert(normalized.provenance.owner === 'ml-controller', 'adaptive params owner must be ml-controller')
assert(normalized.provenance.source === 'ml-controller', 'adaptive params must record source')
assert(normalized.provenance.update_frequency === 'daily_after_verify', 'adaptive params must expose update frequency')
assert(normalized.provenance.fallback === false, 'controller adaptive params must not be marked fallback')
assert(normalized.bandit_context?.reward_ledger === 'paper_orders.sell_5d', 'LinUCB protection must expose reward ledger provenance')
assert(!Object.prototype.hasOwnProperty.call(normalized, 'circuit'), 'adaptive params must not override circuit breaker hard boundaries')
assert(!Object.prototype.hasOwnProperty.call(normalized, 'alphaFramework'), 'adaptive params must not own alpha framework production config')

const legacyNormalized = normalizeAdaptiveParams({
  confidence_delta: 0.01,
  computed_at: '2026-05-04T10:00:00.000Z',
  version: 4,
} as any)
assert(legacyNormalized.provenance.fallback === true, 'legacy adaptive params without provenance must be treated as fallback/needs refresh')
assert(legacyNormalized.provenance.source === 'unknown', 'legacy adaptive params without provenance should expose unknown source')

const resolved = resolveAdaptiveParamsForRegime({
  ...DEFAULT_ADAPTIVE_PARAMS,
  confidence_delta: 0.02,
  screener: { ml_shortlist_delta: 0 },
  regime_overrides: {
    bull: {
      confidence_delta: -0.01,
      threshold_components: { effective_delta: -0.018, formula: 'componentized' },
      screener: { ml_shortlist_delta: 5 },
    },
    volatile: {
      confidence_delta: 0.06,
      bandit_max_mult: 1.5,
    },
  },
}, 'bull_market')

assert(resolved.confidence_delta === -0.01, 'bull regime must resolve its own adaptive confidence delta')
assert((resolved.threshold_components as any)?.effective_delta === -0.018, 'regime override must preserve componentized threshold rationale')
assert(resolved.screener?.ml_shortlist_delta === 5, 'regime override must support screener sizing deltas')
assert(resolved.provenance.regime === 'bull', 'resolved adaptive params must record normalized regime')

const volatile = resolveAdaptiveParamsForRegime({
  ...DEFAULT_ADAPTIVE_PARAMS,
  bandit_max_mult: 2.5,
  regime_overrides: {
    volatile: { bandit_max_mult: 1.5 },
  },
}, 'volatile')

assert(volatile.bandit_max_mult === 1.5, 'volatile regime must be able to tighten LinUCB max multiplier')

assert(
  !('alpha_vote_models' in ADAPTIVE_META_LAYER_GOVERNANCE)
    && !('formal_layer3_slots' in ADAPTIVE_META_LAYER_GOVERNANCE),
  'K20 Q7 Option B: meta_layer governance must not echo alpha_vote_models or formal_layer3_slots',
)
const legacyEchoDropped = normalizeAdaptiveParams({
  ml_confidence_hook: { active_models: ['LightGBM', 'ExtraTrees', 'TabM', 'GNN'] },
  meta_layer: {
    alpha_vote_models: ['LightGBM', 'XGBoost', 'ExtraTrees', 'TabM', 'GNN', 'DLinear', 'PatchTST', 'iTransformer'],
    formal_layer3_slots: ['LightGBM', 'XGBoost', 'ExtraTrees', 'TabM', 'GNN', 'DLinear', 'PatchTST', 'iTransformer'],
    state_space_overlays: ['KalmanFilter', 'MarkovSwitching'],
  },
} as any)
assert(
  !('alpha_vote_models' in legacyEchoDropped.meta_layer)
    && !('formal_layer3_slots' in legacyEchoDropped.meta_layer),
  'normalizeAdaptiveParams must drop legacy meta_layer roster echo fields without throwing',
)
assert(
  JSON.stringify((legacyEchoDropped.ml_confidence_hook as any)?.active_models) === JSON.stringify(['LightGBM', 'ExtraTrees', 'TabM', 'GNN']),
  'normalizeAdaptiveParams must preserve ml_confidence_hook.active_models',
)
assert(
  JSON.stringify(ADAPTIVE_META_LAYER_GOVERNANCE.state_space_overlays) === JSON.stringify(['KalmanFilter', 'MarkovSwitching']),
  'Kalman/Markov must remain state-space overlays, not alpha voters',
)
assert(
  ADAPTIVE_META_LAYER_GOVERNANCE.meta_optimizers.includes('GAOptimizer'),
  'GAOptimizer must be declared as meta optimizer governance, not a predictor',
)
assert(
  ADAPTIVE_META_LAYER_GOVERNANCE.immutable_risk_boundaries.includes('risk_config.position.maxSingleNamePct')
    && !ADAPTIVE_META_LAYER_GOVERNANCE.immutable_risk_boundaries.includes('position.maxPctOfPortfolio'),
  'single-name cap boundary must name the risk_config owner left after P1',
)
// board#676: every boundary must name something that exists. 'riskOverlay.hardGates' and
// 'paperExecution.impossibleFillGuard' named no KV path and no code from 05-05 until this check.
const CODE_BOUNDARY_MARKERS: Record<string, { file: string; markers: string[] }> = {
  'code:marketScreener.universeHardGate': {
    file: './marketScreener.ts',
    markers: ['isEtfHardGateSymbol(stockId, info)', "reasonCode: 'price_out_of_range'", "reasonCode: 'zero_volume'"],
  },
  'code:authoritativeExecutionSnapshot.impossibleFillGuard': {
    file: './authoritativeExecutionSnapshot.ts',
    markers: ["'buy_fill_below_fresh_best_ask'", "'sell_fill_above_fresh_best_bid'"],
  },
}
function resolveDottedPath(root: unknown, path: string): unknown {
  return path.split('.').reduce<unknown>(
    (node, key) => (node && typeof node === 'object' ? (node as Record<string, unknown>)[key] : undefined),
    root,
  )
}
for (const boundary of ADAPTIVE_META_LAYER_GOVERNANCE.immutable_risk_boundaries) {
  if (boundary.startsWith('code:')) {
    const owner = CODE_BOUNDARY_MARKERS[boundary]
    assert(owner, `immutable risk boundary ${boundary} has no code owner`)
    const source = readFileSync(new URL(owner.file, import.meta.url), 'utf8')
    for (const marker of owner.markers) {
      assert(source.includes(marker), `immutable risk boundary ${boundary} lost its guard ${marker}`)
    }
    continue
  }
  const [root, path] = boundary.startsWith('risk_config.')
    ? [normalizeRiskConfig({}), boundary.slice('risk_config.'.length)]
    : [DEFAULT_TRADING_CONFIG, boundary]
  assert(resolveDottedPath(root, path) !== undefined, `immutable risk boundary ${boundary} names no KV path`)
}
const controllerAdaptive = readFileSync(new URL('../../../ml-controller/services/adaptive.py', import.meta.url), 'utf8')
const controllerBoundaries = controllerAdaptive.match(/"immutable_risk_boundaries": \[([^\]]*)\]/)
assert(controllerBoundaries, 'controller adaptive.py must declare immutable_risk_boundaries')
assert(
  JSON.stringify([...controllerBoundaries![1].matchAll(/"([^"]+)"/g)].map((m) => m[1]))
    === JSON.stringify(ADAPTIVE_META_LAYER_GOVERNANCE.immutable_risk_boundaries),
  'controller and Worker immutable_risk_boundaries must match',
)
const capInjection = normalizeAdaptiveParams({
  position: { maxSingleNamePct: 0.9 },
  maxSingleNamePct: 0.9,
  risk_config: { position: { maxSingleNamePct: 0.9 } },
  meta_layer: { immutable_risk_boundaries: [] },
} as Record<string, unknown>) as unknown as Record<string, unknown>
assert(
  !('position' in capInjection) && !('maxSingleNamePct' in capInjection) && !('risk_config' in capInjection),
  'adaptive params must not carry a single-name cap',
)
assert(
  JSON.stringify((capInjection.meta_layer as { immutable_risk_boundaries: string[] }).immutable_risk_boundaries)
    === JSON.stringify(ADAPTIVE_META_LAYER_GOVERNANCE.immutable_risk_boundaries),
  'adaptive params must not rewrite immutable risk boundaries',
)
for (const component of ['ARF', 'LinUCB', 'Conformal', 'Stacking', 'GAOptimizer', 'NeuralUCB', 'NeuralTS', 'OnlinePortfolioBandit', 'NeuCB']) {
  assert(
    typeof ADAPTIVE_META_LAYER_GOVERNANCE.adaptive_components[component] === 'string',
    `${component} must have an explicit P8 meta-layer role`,
  )
}

class FakeKV {
  store = new Map<string, string>()

  async get(key: string, mode?: string) {
    const raw = this.store.get(key)
    if (!raw) return null
    return mode === 'json' ? JSON.parse(raw) : raw
  }

  async put(key: string, value: string) {
    this.store.set(key, value)
  }
}

void (async () => {
  const kv = new FakeKV() as unknown as KVNamespace
  await setAdaptiveParams(kv, {
    ...DEFAULT_ADAPTIVE_PARAMS,
    confidence_delta: 0.01,
    bandit_max_mult: 2.5,
    regime_overrides: {
      volatile: {
        confidence_delta: 0.07,
        bandit_max_mult: 1.5,
      },
    },
  }, { source: 'ml-controller', fallback: false })
  await kv.put('ml:regime:meta', JSON.stringify({ label: 'volatile' }))

  const params = await getAdaptiveParamsForRegime(kv)
  assert(params.confidence_delta === 0.07, 'current regime metadata must drive adaptive threshold resolution')
  assert(params.bandit_max_mult === 1.5, 'current regime metadata must drive LinUCB protection resolution')

  const brokenKv = {
    put: async () => {},
    get: async () => null,
  } as unknown as KVNamespace
  let threw = false
  try {
    await setAdaptiveParams(brokenKv, DEFAULT_ADAPTIVE_PARAMS, { source: 'ml-controller', fallback: false })
  } catch (error: any) {
    threw = String(error?.message ?? '').includes('KV write verification failed')
  }
  assert(threw, 'adaptive params write path must fail-close when KV does not persist ml:adaptive_params')
})()
