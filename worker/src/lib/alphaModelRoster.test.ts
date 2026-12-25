import { normalizeAdaptiveParams } from './adaptiveConfig'
import assert from 'node:assert/strict'
import test from 'node:test'
import { DatabaseSync } from 'node:sqlite'
import { LEGACY_ALPHA_MODELS, PUBLISHED_ALPHA_MODEL_ORDER_PROJECTED_SQL, R33_CHALLENGER_ALPHA_MODELS, TIMEXER_ALPHA_MODELS, isR33AlphaModelOrder, publishedAlphaModelOrder, publishedAlphaModelOrderProjected, validateAlphaModelOrder } from './alphaModelRoster'
import { buildMlVoteSummary, buildMlDiagnostics } from './recommendationContext'
function db(order: readonly string[] | null, calls: unknown[][] = []) {
  return { prepare(sql: string) { return { bind(...values: unknown[]) { calls.push(values); return this }, async first() {
    if (sql.includes('active8_ensemble_pointer_v1')) return order ? {payload_json:JSON.stringify({model_order:order,payload_checksum:'frozen'}),payload_checksum:'frozen',pointer_checksum:'frozen',state:'production',production_effect:1} : null
    return {accuracy:.8,samples:100}
  } } } } as unknown as D1Database
}
test('published TimeXer is exactly eight; legacy and corrupt replacement differ', async () => {
  assert.deepEqual(await publishedAlphaModelOrder(db(null)), [...LEGACY_ALPHA_MODELS])
  assert.deepEqual(await publishedAlphaModelOrder(db(TIMEXER_ALPHA_MODELS)), TIMEXER_ALPHA_MODELS)
  assert.throws(() => validateAlphaModelOrder([...LEGACY_ALPHA_MODELS, 'TimeXer']))
})
test('vote and diagnostic denominator stays eight with TimeXer and stale DLinear row', () => {
  const forecast={ensemble_v2:{model_order:TIMEXER_ALPHA_MODELS,weights:Object.fromEntries(TIMEXER_ALPHA_MODELS.map(n=>[n,1/8])),contributing_models:['TimeXer']}}
  const rows=[...TIMEXER_ALPHA_MODELS,'DLinear'].map(model_name=>({model_name,direction_accuracy:.8}))
  const result=buildMlVoteSummary(forecast,rows)
  assert.equal(result?.total,8);assert.equal(result?.reported,8);assert.deepEqual(result?.contributingModels,['TimeXer'])
  assert.equal(buildMlDiagnostics(forecast)?.totalAlphaModels,8)
})


test('adaptive normalization drops legacy meta_layer roster echo fields without throwing and preserves ml_confidence_hook', () => {
  const legacy = normalizeAdaptiveParams({
    ml_confidence_hook: { active_models: [...TIMEXER_ALPHA_MODELS], model_quality_30d: 0.62 },
    meta_layer: { alpha_vote_models: TIMEXER_ALPHA_MODELS, formal_layer3_slots: TIMEXER_ALPHA_MODELS },
  } as any)
  assert.equal('alpha_vote_models' in legacy.meta_layer, false)
  assert.equal('formal_layer3_slots' in legacy.meta_layer, false)
  assert.deepEqual((legacy.ml_confidence_hook as any)?.active_models, TIMEXER_ALPHA_MODELS)
  // Even a stale/invalid legacy roster echo in KV must be silently discarded rather than failing reads.
  const staleEcho = normalizeAdaptiveParams({
    meta_layer: { alpha_vote_models: [...TIMEXER_ALPHA_MODELS, 'DLinear'], formal_layer3_slots: ['Unknown'] },
  } as any)
  assert.equal('alpha_vote_models' in staleEcho.meta_layer, false)
  assert.equal('formal_layer3_slots' in staleEcho.meta_layer, false)
})
test('an R33 roster is any non-empty TimeXer-slot-ordered subset without DLinear (Q3: no minimum)', async () => {
  const core4=['LightGBM','ExtraTrees','TabM','GNN']
  assert.equal(isR33AlphaModelOrder(core4),true)
  assert.equal(isR33AlphaModelOrder(['GNN']),true)
  assert.deepEqual(await publishedAlphaModelOrder(db(core4)), core4)
  for (const bad of [[],['GNN','LightGBM'],['LightGBM','DLinear'],['TabM','TabM'],['LightGBM','Unknown']]) {
    assert.equal(isR33AlphaModelOrder(bad),false)
    assert.throws(() => validateAlphaModelOrder(bad))
  }
  // XGBoost is retired from R33 (Q5): a set holding it is a broken eight-model set, never an R33 roster.
  assert.equal(isR33AlphaModelOrder(['LightGBM','XGBoost']),false)
  assert.throws(() => validateAlphaModelOrder(['LightGBM','XGBoost']))
  assert.equal(isR33AlphaModelOrder(TIMEXER_ALPHA_MODELS),false)
  assert.deepEqual(validateAlphaModelOrder(TIMEXER_ALPHA_MODELS),TIMEXER_ALPHA_MODELS)
})

test('N13: an R33 roster may hold servable market-conditioner challengers after the families', async () => {
  // Wei 2026-12-06 & Card #713-D4: an explicit allow-list (same list as alpha_model_roster.R33_CHALLENGER_MODELS).
  assert.deepEqual(R33_CHALLENGER_ALPHA_MODELS, [
    'LightGBM_MKT0', 'ExtraTrees_MKT0', 'ExtraTrees_MKT9', 'ExtraTrees_MKT16',
    'TabM_MKT9', 'ExtraTrees_MKT18', 'ExtraTrees_MKT16O', 'ExtraTrees_MKT18O', 'LightGBM_NOETF',
    'LightGBM_NOTECH', 'LightGBM_CHIPFUND', 'LightGBM_H20', 'MASTER_RESID3',
    'LightGBM_NOTECH_MKT16O', 'LightGBM_CHIPFUND_MKT16O', 'LightGBM_H20_MKT16O',
    'ModernNCA_MKT16O', 'MASTER_MKT16O', 'MASTER_RESID3_MKT16O', 'LightGBM_NOETF_CRASH',
  ])
  // Retired (no longer trained or served) and the former OOF-only mkt18 slots: never an R33 roster name.
  for (const retired of ['LightGBM_MKT9','LightGBM_MKT16','TabM_MKT0','TabM_MKT16','LightGBM_MKT18','TabM_MKT18']) {
    assert.equal(isR33AlphaModelOrder([retired]),false)
    assert.equal(isR33AlphaModelOrder(['LightGBM',retired]),false)
  }
  assert.equal(isR33AlphaModelOrder(['LightGBM','TabM_MKT9','ExtraTrees_MKT18','ExtraTrees_MKT16O','ExtraTrees_MKT18O','LightGBM_NOETF']),true)
  assert.deepEqual(validateAlphaModelOrder(['LightGBM','ExtraTrees_MKT16O','ExtraTrees_MKT18O']),['LightGBM','ExtraTrees_MKT16O','ExtraTrees_MKT18O'])
  assert.equal(isR33AlphaModelOrder(['ExtraTrees_MKT18O','ExtraTrees_MKT16O']),false)
  assert.equal(isR33AlphaModelOrder(['LightGBM_NOETF','ExtraTrees_MKT18']),false)
  const roster=['LightGBM','TabM','GNN','ExtraTrees_MKT9','TabM_MKT9']
  assert.equal(isR33AlphaModelOrder(roster),true)
  assert.equal(isR33AlphaModelOrder(['TabM_MKT9']),true)
  // The live 2026-12 sealed roster stays a valid published order.
  assert.equal(isR33AlphaModelOrder(['LightGBM','ExtraTrees','TabM','LightGBM_MKT0','ExtraTrees_MKT0','ExtraTrees_MKT9',
    'ExtraTrees_MKT16','TabM_MKT9']),true)
  assert.deepEqual(await publishedAlphaModelOrder(db(roster)), roster)
  for (const bad of [['TabM_MKT9','LightGBM'],['ExtraTrees_MKT16','ExtraTrees_MKT9'],['LightGBM_MKT1'],['extratrees_mkt9'],['TabM_MKT9','TabM_MKT9']]) {
    assert.equal(isR33AlphaModelOrder(bad),false)
    assert.throws(() => validateAlphaModelOrder(bad))
  }
  const forecast={ensemble_v2:{model_order:roster}}
  const result=buildMlVoteSummary(forecast,roster.map(model_name=>({model_name,direction_accuracy:.8})))
  assert.equal(result?.total,5);assert.equal(result?.reported,5)
})

test('ALSTM (Wei 2026-12-06): an R33 family slotted after the TimeXer families and before the challengers', async () => {
  const roster=['LightGBM','GNN','iTransformer','ALSTM','TabM_MKT9']
  assert.equal(isR33AlphaModelOrder(roster),true)
  assert.equal(isR33AlphaModelOrder(['ALSTM']),true)
  assert.deepEqual(await publishedAlphaModelOrder(db(roster)), roster)
  for (const bad of [['ALSTM','LightGBM'],['TabM_MKT9','ALSTM'],['LightGBM','DLinear','ALSTM'],['alstm']]) {
    assert.equal(isR33AlphaModelOrder(bad),false)
    assert.throws(() => validateAlphaModelOrder(bad))
  }
  const forecast={ensemble_v2:{model_order:roster}}
  const result=buildMlVoteSummary(forecast,roster.map(model_name=>({model_name,direction_accuracy:.8})))
  assert.equal(result?.total,5);assert.equal(result?.reported,5)
})

test('ModernNCA, MASTER and mode (b) variant slots follow R33 slot order (Card #713-D4 & #887 PR-2b)', async () => {
  const roster = [
    'LightGBM', 'ALSTM', 'ModernNCA', 'MASTER',
    'LightGBM_NOTECH', 'LightGBM_CHIPFUND', 'LightGBM_H20', 'MASTER_RESID3',
    'LightGBM_NOTECH_MKT16O', 'LightGBM_CHIPFUND_MKT16O', 'LightGBM_H20_MKT16O',
    'ModernNCA_MKT16O', 'MASTER_MKT16O', 'MASTER_RESID3_MKT16O', 'LightGBM_NOETF_CRASH',
  ]
  assert.equal(isR33AlphaModelOrder(roster), true)
  assert.deepEqual(await publishedAlphaModelOrder(db(roster)), roster)
  for (const bad of [
    ['MASTER', 'ModernNCA'], ['ModernNCA', 'ALSTM'], ['MASTER_RESID3', 'LightGBM_H20'], ['LightGBM_NOTECH', 'MASTER'],
    ['MASTER_RESID3_MKT16O', 'MASTER_MKT16O'], ['ModernNCA_MKT16O', 'LightGBM_H20_MKT16O'],
    ['LightGBM_NOETF_CRASH', 'MASTER_RESID3_MKT16O'],
  ]) {
    assert.equal(isR33AlphaModelOrder(bad), false)
    assert.throws(() => validateAlphaModelOrder(bad))
  }
  const forecast = { ensemble_v2: { model_order: roster } }
  const result = buildMlVoteSummary(forecast, roster.map(model_name => ({ model_name, direction_accuracy: 0.8 })))
  assert.equal(result?.total, roster.length)
  assert.equal(result?.reported, roster.length)
})

test('the /obs projected pointer read returns only model_order, checks like the full read, and never scans', async () => {
  const sql = new DatabaseSync(':memory:')
  sql.exec(`CREATE TABLE active8_ensemble_artifacts_v1(artifact_id TEXT PRIMARY KEY, payload_json TEXT NOT NULL, payload_checksum TEXT NOT NULL UNIQUE,
      state TEXT NOT NULL, production_effect INTEGER NOT NULL DEFAULT 0);
    CREATE INDEX idx_active8_ensemble_artifacts_state ON active8_ensemble_artifacts_v1(state);
    CREATE TABLE active8_ensemble_pointer_v1(singleton_id INTEGER PRIMARY KEY, artifact_id TEXT NOT NULL, payload_checksum TEXT NOT NULL)`)
  const d1 = { prepare: (query: string) => ({ first: async () => sql.prepare(query).get() ?? null }) } as unknown as D1Database
  assert.deepEqual(await publishedAlphaModelOrderProjected(d1), [...LEGACY_ALPHA_MODELS])
  const core4 = ['LightGBM','ExtraTrees','TabM','GNN']
  const payload = JSON.stringify({ model_order: core4, payload_checksum: 'c'.repeat(64), base_artifacts: { big: 'x'.repeat(4096) } })
  sql.prepare('INSERT INTO active8_ensemble_artifacts_v1 VALUES(?,?,?,?,1)').run('r33-roster:c1', payload, 'c'.repeat(64), 'production')
  sql.prepare('INSERT INTO active8_ensemble_pointer_v1 VALUES(1,?,?)').run('r33-roster:c1', 'c'.repeat(64))
  assert.deepEqual(await publishedAlphaModelOrderProjected(d1), core4)
  assert.deepEqual(await publishedAlphaModelOrderProjected(d1), await publishedAlphaModelOrder(d1))
  const row = sql.prepare(PUBLISHED_ALPHA_MODEL_ORDER_PROJECTED_SQL).get() as Record<string, unknown>
  assert.equal('payload_json' in row, false)
  assert.equal(row.model_order_json, JSON.stringify(core4))
  const plan = sql.prepare('EXPLAIN QUERY PLAN ' + PUBLISHED_ALPHA_MODEL_ORDER_PROJECTED_SQL).all() as { detail: string }[]
  assert.ok(plan.length > 0 && plan.every(step => !/^SCAN/.test(step.detail)), JSON.stringify(plan))
  // A string-encoded array (or a string checksum wrapper) is refused exactly as the full read refuses it.
  const setPayload = (value: object) => sql.prepare('UPDATE active8_ensemble_artifacts_v1 SET payload_json=?').run(JSON.stringify(value))
  setPayload({ model_order: JSON.stringify(core4), payload_checksum: 'c'.repeat(64) })
  await assert.rejects(publishedAlphaModelOrder(d1), /alpha_roster_order_invalid/)
  await assert.rejects(publishedAlphaModelOrderProjected(d1), /alpha_roster_order_invalid/)
  setPayload({ model_order: core4, payload_checksum: JSON.stringify('c'.repeat(64)) })
  await assert.rejects(publishedAlphaModelOrder(d1), /alpha_roster_published_pointer_invalid/)
  await assert.rejects(publishedAlphaModelOrderProjected(d1), /alpha_roster_published_pointer_invalid/)
  setPayload({ payload_checksum: 'c'.repeat(64) })
  await assert.rejects(publishedAlphaModelOrder(d1), /alpha_roster_order_invalid/)
  await assert.rejects(publishedAlphaModelOrderProjected(d1), /alpha_roster_order_invalid/)
  setPayload({ model_order: core4, payload_checksum: 'c'.repeat(64) })
  assert.deepEqual(await publishedAlphaModelOrderProjected(d1), core4)
  sql.prepare('UPDATE active8_ensemble_pointer_v1 SET payload_checksum=?').run('d'.repeat(64))
  await assert.rejects(publishedAlphaModelOrderProjected(d1), /alpha_roster_published_pointer_invalid/)
  sql.close()
})
