import assert from 'node:assert/strict'
import test from 'node:test'
import { buildChampionTradingConfig,validateTradingConfig } from './tradingConfig'
import { withSwingExit } from './swingExitConfig.testSupport'

test('existing default policy validates without enabling guessed calibration',()=>{
  const cfg=withSwingExit(buildChampionTradingConfig({position:{maxPositions:5}}))
  assert.deepEqual(validateTradingConfig(cfg),[])
  assert.equal(cfg.circuit.lossGuard,undefined)
  assert.equal(cfg.l4Distribution?.sealedExecution,undefined)
})
test('invalid loss-window expiry is rejected when explicitly configured',()=>{
  const cfg=buildChampionTradingConfig(null)
  cfg.circuit.lossGuard={lookbackSessions:5,releaseAfterSessions:6,channel:'stopouts',minimumLossValue:0,minimumClosedTrades:3,maximumClosedTrades:5,scale:.5}
  assert.ok(validateTradingConfig(cfg).some(s=>s.includes('lossGuard')))
})
test('sealed policy forbids replacement/reoptimization and demands measured covariance minimum',()=>{
  const cfg=buildChampionTradingConfig(null)
  cfg.l4Distribution={scope:'paper',artifact:{},constraints:{},sealedExecution:{schema_version:'l4-sealed-execution-v1',
    rotation_mode:'selected_ready_or_filled',expiry:'retain_until_next_seal',require_matched_risk_horizon:true}} as any
  assert.ok(validateTradingConfig(cfg).some(s=>s.includes('covariance window')))
  cfg.l4Distribution!.sealedExecution!.minimum_covariance_windows=20
  cfg.l4Distribution!.constraints.covariance_horizon_sessions=5
  assert.ok(!validateTradingConfig(cfg).some(s=>s.includes('sealedExecution')))
  cfg.l4Distribution!.sealedExecution!.find_replacement=true
  assert.ok(validateTradingConfig(cfg).some(s=>s.includes('immutable selected legs')))
})

test('sealed policy covariance_estimator accepts absent/legacy/R1 and fails closed on unknown values',()=>{
  for (const valid of [undefined, 'pairwise_fallback_v1', 'constant_correlation_lw_v1']) {
    const cfg=buildChampionTradingConfig(null)
    const sealed: Record<string, unknown>={
      schema_version:'l4-sealed-execution-v1',
      rotation_mode:'selected_ready_or_filled',
      expiry:'retain_until_next_seal',
      require_matched_risk_horizon:true,
      minimum_covariance_windows:20,
    }
    if (valid !== undefined) sealed.covariance_estimator=valid
    cfg.l4Distribution={scope:'paper',artifact:{},constraints:{covariance_horizon_sessions:5},sealedExecution:sealed} as any
    assert.ok(!validateTradingConfig(cfg).some(s=>s.includes('sealedExecution')), `expected valid for ${String(valid)}`)
  }
  for (const bad of [null, '', 'r1', 'R1', 'ledoit_wolf', 1, true, {}]) {
    const cfg=buildChampionTradingConfig(null)
    cfg.l4Distribution={scope:'paper',artifact:{},constraints:{covariance_horizon_sessions:5},sealedExecution:{
      schema_version:'l4-sealed-execution-v1',
      rotation_mode:'selected_ready_or_filled',
      expiry:'retain_until_next_seal',
      require_matched_risk_horizon:true,
      minimum_covariance_windows:20,
      covariance_estimator:bad,
    }} as any
    assert.ok(validateTradingConfig(cfg).some(s=>s.includes('covariance_estimator')), `expected reject for ${JSON.stringify(bad)}`)
  }
})

test('sealed policy R1 covariance_estimator requires the matched five-session horizon',()=>{
  for (const matched of [undefined, false]) {
    const cfg=buildChampionTradingConfig(null)
    const sealed: Record<string, unknown>={
      schema_version:'l4-sealed-execution-v1',
      rotation_mode:'selected_ready_or_filled',
      expiry:'retain_until_next_seal',
      covariance_estimator:'constant_correlation_lw_v1',
    }
    if (matched !== undefined) sealed.require_matched_risk_horizon=matched
    cfg.l4Distribution={scope:'paper',artifact:{},constraints:{covariance_horizon_sessions:5},sealedExecution:sealed} as any
    assert.ok(validateTradingConfig(cfg).some(s=>s.includes('requires require_matched_risk_horizon=true')))
  }
})
