// FG-11c: P7 reads the realized R33 excess of the Ê>cost picks over the scored pool (plan §3–§5, §11).
import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import test from 'node:test'
import { l4NativeFixture } from './l4NativeFixture.testSupport'
import { withPaperExecutionScope } from './paperExecutionScope'
import { checkP7Streak, P7_CACHE_KEY, P7_R33_COHORT_SQL, P7_POOL_COVERAGE_SQL } from './riskChecks/p7Streak'
import { buildChampionTradingConfig, DEFAULT_TRADING_CONFIG, P7_COHORT_POLICY_DEFAULTS, validateTradingConfig } from './tradingConfig'
import { P7_ARTIFACT_A, P7_ARTIFACT_B, P7_WEEKS, seedP7Cohort, r33Forecast, P7_LABEL } from './p7R33Fixture.testSupport'

const deps = { defaults: { halt: false, maxPositionPct: .08, buyConfThreshold: .6, sellConfThreshold: .65 }, effectiveBuy: .6, effectiveSell: .65 }
type Fixture = ReturnType<typeof l4NativeFixture>

function fixture(artifact: string | null = P7_ARTIFACT_A) {
  const f = l4NativeFixture() // execution clock 2026-09-14 08:00 Taipei
  f.sqls.learning.exec('CREATE TABLE active8_ensemble_pointer_v1(singleton_id INTEGER PRIMARY KEY,artifact_id TEXT,cohort_id TEXT,payload_checksum TEXT,base_artifact_set_checksum TEXT)')
  if (artifact) f.sqls.learning.prepare("INSERT INTO active8_ensemble_pointer_v1 VALUES(1,?,'cohort','checksum','base')").run(artifact)
  return f
}
// Counts the cohort reads, so a cache hit is visible.
function counted(f: Fixture) {
  const db = f.env.LEARNING_DB, reads = { cohorts: 0, coverage: 0, sql: [] as string[] }
  const wrapped = { ...db, prepare(sql: string) {
    reads.sql.push(sql)
    if (sql === P7_R33_COHORT_SQL) reads.cohorts += 1
    if (sql === P7_POOL_COVERAGE_SQL) reads.coverage += 1
    return db.prepare(sql)
  } } as unknown as D1Database
  return { db: wrapped, reads }
}
const p7 = async (f: Fixture, cfg = DEFAULT_TRADING_CONFIG, db: D1Database = f.env.LEARNING_DB) =>
  (await withPaperExecutionScope(f.ports, () => checkP7Streak(db, cfg, deps, f.env.KV))).result!
const neutral = (r: any) => {
  assert.equal(r.halt, false); assert.equal(r.reason, undefined); assert.equal(r.maxPositionPct, deps.defaults.maxPositionPct)
  assert.equal(r.buyConfThreshold, deps.defaults.buyConfThreshold); assert.equal(r.sellConfThreshold, deps.defaults.sellConfThreshold)
}
const weeks = (f: Fixture, excesses: number[], extra: Partial<Parameters<typeof seedP7Cohort>[1]> = {}) =>
  P7_WEEKS.slice(P7_WEEKS.length - excesses.length).forEach(([date, end], i) =>
    seedP7Cohort(f.sqls.learning, { date, end, excess: excesses[i], verifiedAt: '2026-09-05 06:21:00', ...extra }))

test('the code defaults are the plan §8 values with Wei 12/1 Q1 minPicksPerCohort=3; not in the default config', () => {
  assert.deepEqual({ ...P7_COHORT_POLICY_DEFAULTS }, { cohorts: 5, minNegativeCohorts: 4, excessThreshold: 0, minPicksPerCohort: 3,
    minPoolRowsPerCohort: 100, minVerifiedCoverage: 0.9, maxEvidenceAgeSessions: 10, lookbackCalendarDays: 75 })
  // Absent from the merged config (Paper grant identity) until trading:config sets it.
  assert.equal('layer7' in DEFAULT_TRADING_CONFIG.circuit, false)
  assert.equal('layer7' in buildChampionTradingConfig({}).circuit, false)
  assert.deepEqual(validateTradingConfig(buildChampionTradingConfig({ circuit: { layer7: { cohorts: 6, minNegativeCohorts: 5 } } } as any))
    .filter(e => e.includes('layer7')), [])
  for (const [layer7, field] of [[{ cohorts: 2 }, 'cohorts'], [{ minNegativeCohorts: 6 }, 'minNegativeCohorts'], [{ excessThreshold: .1 }, 'excessThreshold'],
    [{ minPicksPerCohort: 0 }, 'minPicksPerCohort'], [{ minPoolRowsPerCohort: 10 }, 'minPoolRowsPerCohort'], [{ minVerifiedCoverage: 0 }, 'minVerifiedCoverage'],
    [{ maxEvidenceAgeSessions: 1 }, 'maxEvidenceAgeSessions'], [{ lookbackCalendarDays: 200 }, 'lookbackCalendarDays']] as const)
    assert.ok(validateTradingConfig(buildChampionTradingConfig({ circuit: { layer7 } } as any)).some(e => e.includes(`circuit.layer7.${field}`)), field)
  assert.ok(validateTradingConfig(buildChampionTradingConfig({ circuit: { layer7ScaleRatio: 1.5 } } as any)).some(e => e.includes('layer7ScaleRatio')))
  assert.ok(validateTradingConfig(buildChampionTradingConfig({ circuit: { layer7: { minPick: 1 } } } as any)).some(e => e.includes('circuit.layer7.minPick is not')))
})

test('fewer than five cohorts: neutral pass with the insufficient note', async () => {
  const f = fixture()
  try {
    weeks(f, [-.02, -.03])
    const r = await p7(f)
    neutral(r)
    assert.deepEqual(r.evidenceNotes, ['p7_cohorts_insufficient n=2/5 latest=2026-08-31 excess=-0.030000 artifacts=6814d2121e62bb38'])
  } finally { f.close() }
})

test('the 11/20 shape (pool +9.1%, picks +17.1%) is a positive excess: a whole-pool rally never fires P7', async () => {
  const f = fixture()
  try {
    // 475 pool rows, 63 picks: by direction 82% "wrong" (SELL rows rose), by excess +0.0797.
    weeks(f, [.0797, .0797, .0797, .0797, .0797], { pool: 475, picks: 63, poolReturn: .0789 })
    const r = await p7(f)
    neutral(r)
    assert.match(r.evidenceNotes![0], /^p7_cohorts negative=0\/5 min=4 dates=2026-08-31,2026-08-24,2026-08-17,2026-08-10,2026-08-03 excess=0\.079700,/)
    // And a falling market whose picks still beat the pool does not fire either.
    const g = fixture()
    try { weeks(g, [.01, .01, .01, .01, .01], { poolReturn: -.08 }); neutral(await p7(g)) } finally { g.close() }
  } finally { f.close() }
})

test('excess is mean(picks) − mean(pool) over role=pool rows only, latest row per stock', async () => {
  const f = fixture()
  try {
    const [date, end] = P7_WEEKS[4]
    seedP7Cohort(f.sqls.learning, { date, end, excess: -.02, verifiedAt: '2026-09-05 06:21:00' })
    const insert = f.sqls.learning.prepare(`INSERT INTO predictions(stock_id,model_name,prediction_date,generated_at,verified_at,actual_return_pct,
      verification_label_schema_version,verification_label_end_date,verification_label_known_date,forecast_data) VALUES(?,'ensemble',?,?,?,?,?,?,?,?)`)
    // Held (not pool) rows with Ê above cost and huge returns, and an older generation of stock 1, never count.
    for (let i = 0; i < 20; i++) insert.run(500 + i, date, `${date} 07:00:00`, '2026-09-05 06:21:00', .9, P7_LABEL, end, end, r33Forecast({ eh: .05, role: 'held' }))
    insert.run(1, date, `${date} 06:00:00`, '2026-09-05 06:21:00', -.9, P7_LABEL, end, end, r33Forecast({ eh: .05 }))
    const r = await p7(f)
    assert.match(r.evidenceNotes![0], /^p7_cohorts_insufficient n=1\/5 latest=2026-08-31 excess=-0\.020000 /)
  } finally { f.close() }
})

test('a cohort below minPicks, minPool or the verified coverage is skipped and the search goes on', async () => {
  const f = fixture()
  try {
    const [[d0, e0], [d1, e1], [d2, e2], [d3, e3], [d4, e4]] = P7_WEEKS
    seedP7Cohort(f.sqls.learning, { date: d4, end: e4, excess: -.01, picks: 2, verifiedAt: '2026-09-05 06:21:00' })
    seedP7Cohort(f.sqls.learning, { date: d3, end: e3, excess: -.01, pool: 80, verifiedAt: '2026-09-05 06:21:00' })
    seedP7Cohort(f.sqls.learning, { date: d2, end: e2, excess: -.01, unverified: 30, verifiedAt: '2026-09-05 06:21:00' }) // 120/150 = 0.8
    seedP7Cohort(f.sqls.learning, { date: d1, end: e1, excess: -.01, picks: 3, unverified: 10, verifiedAt: '2026-09-05 06:21:00' }) // 120/130 ≥ 0.9
    seedP7Cohort(f.sqls.learning, { date: d0, end: e0, excess: -.01, verifiedAt: '2026-09-05 06:21:00' })
    // Unscored pool rows (Ê null) of a passing cohort are not coverage gaps.
    for (let i = 0; i < 40; i++) f.sqls.learning.prepare(`INSERT INTO predictions(stock_id,model_name,prediction_date,generated_at,verification_label_schema_version,
      verification_label_end_date,verification_label_known_date,forecast_data) VALUES(?,'ensemble',?,?,?,?,?,?)`).run(900 + i, d0, `${d0} 07:00:00`, P7_LABEL, e0, e0, r33Forecast({ eh: null }))
    const r = await p7(f)
    neutral(r)
    assert.deepEqual(r.evidenceNotes, [
      'p7_cohorts_insufficient n=2/5 latest=2026-08-10 excess=-0.010000 artifacts=6814d2121e62bb38',
      'p7_cohort_skipped date=2026-08-31 reason=min_picks picks=2 pool=120',
      'p7_cohort_skipped date=2026-08-24 reason=min_pool picks=5 pool=80',
      'p7_cohort_skipped date=2026-08-17 reason=coverage total=150 picks=5 pool=120',
    ])
  } finally { f.close() }
})

test('verification that stopped advancing for more than maxEvidenceAgeSessions passes neutral', async () => {
  const f = fixture()
  try {
    weeks(f, [-.01, -.01, -.01, -.01, -.01], { verifiedAt: '2026-08-28 06:21:00' }) // 11 sessions before 09-14
    const r = await p7(f)
    neutral(r)
    assert.deepEqual(r.evidenceNotes, ['p7_evidence_stale last_verified=2026-08-28 06:21:00 sessions>10'])
    // A holiday inside the window is not a session: with one, 08-28 is 10 sessions old and P7 reads the cohorts.
    const g = fixture()
    try {
      weeks(g, [-.01, -.01, -.01, -.01, -.01], { verifiedAt: '2026-08-28 06:21:00' })
      g.kvs.set('holiday:2026-09-07', '1')
      assert.ok(Math.abs((await p7(g)).maxPositionPct - .024) < 1e-12)
    } finally { g.close() }
  } finally { f.close() }
})

test('a pointer outside the R33 family (rollback to active8, or none) passes neutral', async () => {
  for (const artifact of ['active8-equal-weight:x:0123', null]) {
    const f = fixture(artifact)
    try {
      weeks(f, [-.01, -.01, -.01, -.01, -.01])
      const r = await p7(f)
      neutral(r)
      assert.deepEqual(r.evidenceNotes, [`p7_population_not_r33 artifact=${artifact ?? 'none'}`])
    } finally { f.close() }
  }
})

test('family binding keeps the streak across the 6814d→254eb artifact change', async () => {
  const f = fixture(P7_ARTIFACT_B)
  try {
    P7_WEEKS.forEach(([date, end], i) => seedP7Cohort(f.sqls.learning, { date, end, excess: -.01, artifact: i < 2 ? P7_ARTIFACT_A : P7_ARTIFACT_B, verifiedAt: '2026-09-05 06:21:00' }))
    const r = await p7(f)
    assert.ok(Math.abs(r.maxPositionPct - .024) < 1e-12)
    assert.match(r.reason!, /R33 5 個不重疊批次中 5 批/)
    assert.match(r.evidenceNotes![0], /artifacts=254eb39431cb8450,6814d2121e62bb38$/)
  } finally { f.close() }
})

test('rule B boundary: 3/5 negative passes, 4/5 fires; an excess equal to the threshold is not negative', async () => {
  for (const [excesses, fired] of [[[-.01, -.01, -.01, .01, .01], false], [[-.01, -.01, -.01, -.01, .01], true], [[-.01, -.01, -.01, 0, 0], false]] as const) {
    const f = fixture()
    try {
      weeks(f, [...excesses])
      const r = await p7(f)
      assert.equal(r.maxPositionPct < .08, fired, JSON.stringify(excesses))
      if (fired) assert.ok(Math.abs(r.maxPositionPct - .08 * DEFAULT_TRADING_CONFIG.circuit.layer7ScaleRatio) < 1e-12)
    } finally { f.close() }
  }
})

test('SQL errors and out-of-range KV parameters fail closed', async () => {
  const f = fixture()
  try {
    const broken = { prepare: () => ({ bind() { return this }, first: async () => { throw new Error('d1 down') }, all: async () => { throw new Error('d1 down') } }) } as unknown as D1Database
    const down = await p7(f, DEFAULT_TRADING_CONFIG, broken)
    assert.equal(down.halt, true); assert.match(down.reason!, /P7 risk check unavailable: d1 down/)
    const bad = await p7(f, buildChampionTradingConfig({ circuit: { layer7: { minPicksPerCohort: 0 } } } as any))
    assert.equal(bad.halt, true); assert.match(bad.reason!, /p7_policy_invalid:circuit\.layer7\.minPicksPerCohort/)
  } finally { f.close() }
})

test('the evaluation is cached per (newest verification, pointer, policy) without today; staleness recomputes in memory', async () => {
  const f = fixture()
  try {
    weeks(f, [-.01, -.01, -.01, -.01, -.01])
    const { db, reads } = counted(f)
    const first = await p7(f, DEFAULT_TRADING_CONFIG, db)
    assert.equal(reads.cohorts, 1)
    assert.ok(f.kvs.has(P7_CACHE_KEY))
    assert.doesNotMatch(JSON.parse(f.kvs.get(P7_CACHE_KEY)!).key, /^2026-09-14\|/, 'cache key must not include today')
    const again = await p7(f, DEFAULT_TRADING_CONFIG, db)
    assert.deepEqual(again, first)
    assert.equal(reads.cohorts, 1, 'cache hit reads no cohort rows')
    // A new verification moves MAX(verified_at).
    seedP7Cohort(f.sqls.learning, { date: '2026-09-07', end: '2026-09-11', excess: .02, verifiedAt: '2026-09-12 06:21:00' })
    await p7(f, DEFAULT_TRADING_CONFIG, db)
    assert.equal(reads.cohorts, 2)
    // A policy change.
    await p7(f, buildChampionTradingConfig({ circuit: { layer7: { minNegativeCohorts: 5 } } } as any), db)
    assert.equal(reads.cohorts, 3)
    // A new TW date with the same newest verification hits KV without recomputing cohorts (board#580 Part A).
    f.ports.nowMs += 86400000
    await p7(f, buildChampionTradingConfig({ circuit: { layer7: { minNegativeCohorts: 5 } } } as any), db)
    assert.equal(reads.cohorts, 3, 'next trading day reuses cached cohorts when newest verification is unchanged')
    // A pointer change invalidates cache.
    f.sqls.learning.prepare('UPDATE active8_ensemble_pointer_v1 SET artifact_id=?').run(P7_ARTIFACT_B)
    await p7(f, DEFAULT_TRADING_CONFIG, db)
    assert.equal(reads.cohorts, 4)
    // Replay before the newest verification never reads or writes the cache.
    const cached = f.kvs.get(P7_CACHE_KEY)
    f.ports.nowMs = Date.parse('2026-09-08T10:00:00+08:00')
    const replay = await p7(f, DEFAULT_TRADING_CONFIG, db)
    assert.equal(reads.cohorts, 5)
    assert.equal(f.kvs.get(P7_CACHE_KEY), cached)
    assert.ok(Math.abs(replay.maxPositionPct - .024) < 1e-12, 'the 09-12 verification is invisible on 09-08')
  } finally { f.close() }
})

test('manifest registers circuit.layer7.* with the code defaults, never in an Optuna search space (D7)', () => {
  const fields = JSON.parse(readFileSync(new URL('../../../config/kv/manifest.json', import.meta.url), 'utf8')).keys['trading:config'].fields
  for (const [key, value] of Object.entries(P7_COHORT_POLICY_DEFAULTS)) {
    const field = fields[`circuit.layer7.${key}`]
    assert.equal(field?.default, value, key); assert.equal(field.optuna, false, key); assert.equal(field.owner, 'trading:config', key)
  }
  assert.equal(fields['circuit.layer7ScaleRatio'].default, DEFAULT_TRADING_CONFIG.circuit.layer7ScaleRatio)
  const l2 = readFileSync(new URL('../../../ml-controller/optuna_scripts/optuna_l2_sensitivity.py', import.meta.url), 'utf8')
  assert.doesNotMatch(l2, /layer7/)
})

test('a verification younger than the settle window is evaluated but not cached', async () => {
  const f = fixture()
  try {
    weeks(f, [-.01, -.01, -.01, -.01, -.01], { verifiedAt: '2026-09-13 23:55:00' }) // 5 minutes before 09-14 08:00 Taipei
    assert.ok(Math.abs((await p7(f)).maxPositionPct - .024) < 1e-12)
    assert.equal(f.kvs.has(P7_CACHE_KEY), false)
    f.ports.nowMs += 20 * 60_000
    await p7(f)
    assert.equal(f.kvs.has(P7_CACHE_KEY), true)
  } finally { f.close() }
})

test('P7 reads neither model_accuracy nor ml:adaptive_params', async () => {
  const f = fixture()
  try {
    weeks(f, [-.01, -.01, -.01, -.01, -.01])
    const { db, reads } = counted(f)
    const keys: string[] = [], get = f.env.KV.get
    f.env.KV.get = async (key: string, type?: string) => { keys.push(key); return get(key, type) }
    await p7(f, DEFAULT_TRADING_CONFIG, db)
    assert.ok(!reads.sql.some(sql => /model_accuracy/.test(sql)), reads.sql.join('\n'))
    assert.ok(!keys.includes('ml:adaptive_params'), keys.join(','))
  } finally { f.close() }
})
