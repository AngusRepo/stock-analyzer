import assert from 'node:assert/strict'
import test from 'node:test'
import { createHash } from 'node:crypto'
import { DEFAULT_ADAPTIVE_PARAMS } from './adaptiveConfig'
import { hmmLineage } from './hmmLifecycle'
import { captureL4AccountContext } from './l4AccountContext'
import { l4NativeFixture } from './l4NativeFixture.testSupport'
import { L4_POLICY_V2 } from './l4PolicySchema'
import { storeL4PortfolioPlan } from './l4PortfolioPlan'
import { buildMarketRegimeState } from './marketRegimeState'
import { withPaperExecutionScope } from './paperExecutionScope'
import { setupMorningPendingBuys } from './pendingBuyOrchestrator'
import { loadPendingBuySnapshot } from './pendingBuyStore'
import { RISK_CONFIG_FIXTURE } from './riskConfig.testSupport'

async function runSetupAt(clock: string) {
  const f = l4NativeFixture()
  const watchlistCalls: Array<{ url: string; body: any }> = []
  f.env.SHIOAJI_PROXY_URL = 'https://proxy.invalid'
  f.env.PROXY_SERVICE_TOKEN = 'fixture-token'
  f.ports.nowMs = Date.parse(`2026-09-14T${clock}+08:00`)
  f.ports.allocateL4Private = async () => { throw new Error('fixture_plan_already_supplied') }
  f.ports.fetchFrozen = async (input: RequestInfo | URL, init?: RequestInit) => {
    const url = String(input)
    if (url.endsWith('/orderbook/watchlist')) {
      watchlistCalls.push({ url, body: JSON.parse(String(init?.body ?? '{}')) })
      return Response.json({ status: 'ok', count: 1, watch_ttl_seconds: 3600 })
    }
    return new Response('', { status: 503 })
  }
  try {
    f.kvs.set('trading:risk_config', JSON.stringify(RISK_CONFIG_FIXTURE))
    f.kvs.set('ml:adaptive_params', JSON.stringify({
      ...DEFAULT_ADAPTIVE_PARAMS,
      recent_accuracy_30d: 0.6,
      computed_at: '2026-09-11T14:40:00+08:00',
      provenance: { ...DEFAULT_ADAPTIVE_PARAMS.provenance, source: 'ml-controller', fallback: false },
    }))
    f.sqls.core.exec("INSERT INTO market_risk(date,twii_close,risk_score,risk_level) VALUES('2026-09-11',30000,10,'green'),('2026-09-10',30000,10,'green')")
    f.sqls.market.exec("INSERT INTO market_breadth(date,advance_ratio,bull_alignment_pct) VALUES('2026-09-11',.6,60)")
    f.sqls.market.exec("INSERT INTO market_regime_factor_packets(date,schema_version,score,level,factor_json,contribution_json,source_json,freshness_json,missing_reason_json,lineage_json,generated_at) VALUES('2026-09-11','market-regime-factor-packet-v1',10,'green','[]','{}','{}','{}','{}','{}','2026-09-11T14:00:00Z')")
    f.kvs.set('market_regime_state', JSON.stringify(buildMarketRegimeState({ label: 'bull_market', runDate: '2026-09-11', computedAt: '2026-09-11T14:00:00Z' })))
    f.seedRiskQuality('2026-09-11')
    f.sqls.learning.exec('CREATE TABLE active8_ensemble_pointer_v1(singleton_id INTEGER PRIMARY KEY,artifact_id TEXT,cohort_id TEXT,payload_checksum TEXT,base_artifact_set_checksum TEXT)')
    const l3 = { artifact_id: 'l3-fixture', cohort_id: 'cohort-fixture', payload_checksum: 'a'.repeat(64), base_artifact_set_checksum: 'b'.repeat(64) }
    f.sqls.learning.prepare('INSERT INTO active8_ensemble_pointer_v1(singleton_id,artifact_id,cohort_id,payload_checksum,base_artifact_set_checksum) VALUES(1,?,?,?,?)').run(...Object.values(l3))
    f.cfg.l4Distribution = {
      policy_schema: L4_POLICY_V2,
      scope: 'private_research',
      constraints: {
        risk_aversion: 2, alpha_strength: 1, turnover_penalty: 0, l2_penalty: 0,
        return_history_lookback_sessions: 252, cost_objective: 'entry_round_trip_v1',
      },
      artifact: { schema_version: 'l4-distribution-v1', feature_schema: 'full-l3-30-all-available-signals-v3', model_checksum: 'c'.repeat(64), l3_identity: l3 },
      opb: { schema_version: 'l4-opb-relative-arms-v2', enabled: false, reward_window_observations: 60, reward_half_life_observations: 20, arms: [{ id: 'base' }] },
    } as any
    f.cfg.circuit = { ...f.cfg.circuit, positionScales: { highVol: 0.5, severeHighVol: 0.5, momentumZone: { RED: 0.3, YELLOW: 0.7 }, lossStreak: 0.5 } } as any
    delete (f.cfg.position as any).maxPctOfPortfolio
    f.kvs.set('trading:config', JSON.stringify(f.cfg))
    const account = (await withPaperExecutionScope(f.ports, () => captureL4AccountContext(f.env, '2026-09-11'))).result
    f.sqls.core.exec("INSERT INTO stocks(id,symbol,name,market) VALUES(1,'2330','fixture','TWSE')")
    f.sqls.market.exec("INSERT INTO stock_prices(stock_id,date,open,high,low,close,avg_price,volume) VALUES(1,'2026-09-11',100,102,98,100,100,1000000)")
    f.sqls.core.prepare(`INSERT INTO daily_recommendations(stock_id,symbol,name,date,rank,score,reason,signal,confidence,has_buy_signal,eligible_for_ml,eligible_for_pending_buy,alpha_allocation)
      VALUES(1,'2330','fixture','2026-09-11',1,50,'synthetic fixture','HOLD',.5,0,1,1,?)`).run(
      JSON.stringify({ engine: 'sparse_tangent_inverse_risk', selected: false, hmm_lineage: hmmLineage(JSON.parse(f.kvs.get('market_regime_state')!)) }),
    )
    const raw: any = {
      execution_scope: 'private_research', schema_version: 'l4-portfolio-plan-v1', owner: 'l4_distribution', parent_plan_id: null,
      account_anchor: account.account_anchor, policy_identity: 'd'.repeat(64), model_checksum: 'c'.repeat(64), l3_identity: l3,
      signal_date: '2026-09-11', account_id: 1, nav_at_decision: 1e6, weights: { '2330': 0.05 },
      targets: { '2330': { weight: 0.05, current_weight: 0, locked: false, expected_return_gross: 0.02 } },
      constraints: { exposure_cap: account.risk_limits.exposure_cap, name_cap: account.risk_limits.name_cap, min_weight: 0.03, max_positions: 5 },
      proof: { within_tolerance: true, absolute_objective_gap: 0, tolerance: 1e-8, evaluated_candidate_count: 1, preselection: false },
      opb: { enabled: false, status: 'fixed_policy', arm_id: 'base' },
      hmm_lineage: hmmLineage(JSON.parse(f.kvs.get('market_regime_state')!)),
    }
    const canonical_payload = JSON.stringify(raw)
    const plan = { ...raw, plan_id: createHash('sha256').update(canonical_payload).digest('hex') }
    await withPaperExecutionScope(f.ports, () => storeL4PortfolioPlan(f.env, { plan, canonical_payload, allocation_snapshot_id: 'e'.repeat(64) }))
    await withPaperExecutionScope(f.ports, () => setupMorningPendingBuys(f.env))
    const snapshot = (await withPaperExecutionScope(f.ports, () => loadPendingBuySnapshot(f.env, '2026-09-14', { allowFallbackRecent: false }))).result
    return { watchlistCalls, pendingSymbols: snapshot.pendingBuys.map((b) => b.symbol) }
  } finally {
    f.close()
  }
}

test('setupMorningPendingBuys skips odd-lot /orderbook/watchlist prewarm at 07:15 TW', async () => {
  const { watchlistCalls, pendingSymbols } = await runSetupAt('07:15:00')
  assert.deepEqual(pendingSymbols, ['2330'])
  assert.equal(watchlistCalls.length, 0, '07:15 setup must not wake shioaji-proxy for odd-lot prewarm')
})

test('setupMorningPendingBuys calls /orderbook/watchlist with lot_type=odd_lot at 08:45 TW', async () => {
  const { watchlistCalls, pendingSymbols } = await runSetupAt('08:45:00')
  assert.deepEqual(pendingSymbols, ['2330'])
  assert.equal(watchlistCalls.length, 1, '08:45 setup inside broker quote window must prewarm odd-lot watchlist')
  assert.equal(watchlistCalls[0].body.lot_type, 'odd_lot')
  assert.deepEqual(watchlistCalls[0].body.symbols, ['2330'])
})
