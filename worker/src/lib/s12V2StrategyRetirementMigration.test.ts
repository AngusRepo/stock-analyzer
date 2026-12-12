import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import { test } from 'node:test'
import { DatabaseSync } from 'node:sqlite'

const baseline = readFileSync('domain-migrations/learning/0001_learning_baseline.sql', 'utf8')
const table = baseline.match(/CREATE TABLE IF NOT EXISTS strategy_spec_registry \([\s\S]*?\n\);/)?.[0]
const migration = readFileSync('domain-migrations/learning/0078_retire_s12_v2_strategy.sql', 'utf8')
const overrides = JSON.parse(readFileSync('../scripts/d1/overrides.json', 'utf8')) as {
  probes?: { learning?: Record<string, string> }
}
const V2 = 'stock_tech_s12_multitimeframe_smc_reclaim_v2'

function registry(): DatabaseSync {
  assert(table, 'strategy registry baseline table missing')
  const db = new DatabaseSync(':memory:')
  db.exec(table)
  const insert = db.prepare(`INSERT INTO strategy_spec_registry (
    strategy_id, version, name, status, owner, alpha_bucket, variant_id, owner_type, promotion_status, thesis, updated_at
  ) VALUES (?, 'strategy-spec-v1', ?, ?, ?, 'breakout_vol_expansion', ?, ?, ?, 'test', '2026-07-28 00:00:00')`)
  insert.run(V2, 'S12 formal structure', 'candidate', 'strategy', 's12_formal_intraday_snapshot', 'strategy', 'candidate')
  insert.run('stock_tech_s12_multitimeframe_smc_reclaim_v1', 'S12 v1', 'retired', 'retired', 's12_multitimeframe_smc_reclaim_v1', 'retired', 'retired')
  insert.run('stock_tech_s01_55d_trend_volume_breakout_v1', 'S01', 'active', 'strategy', 's01', 'strategy', 'production')
  return db
}

test('learning 0078 is a no-op that leaves all strategy_spec_registry rows unchanged across repeated runs', () => {
  const db = registry()
  const before = db.prepare('SELECT * FROM strategy_spec_registry ORDER BY strategy_id').all()
  db.exec(migration)
  const afterFirst = db.prepare('SELECT * FROM strategy_spec_registry ORDER BY strategy_id').all()
  assert.deepEqual(afterFirst, before, 'first execution must leave every row and updated_at intact')
  db.exec(migration)
  const afterSecond = db.prepare('SELECT * FROM strategy_spec_registry ORDER BY strategy_id').all()
  assert.deepEqual(afterSecond, before, 'second execution must remain an identical no-op')
  const v2 = db.prepare('SELECT status, promotion_status, updated_at FROM strategy_spec_registry WHERE strategy_id=?').get(V2) as Record<string, string>
  assert.deepEqual([v2.status, v2.promotion_status, v2.updated_at], ['candidate', 'candidate', '2026-07-28 00:00:00'])
})

test('learning 0078 contains exactly one read-only SELECT statement and no write keywords', () => {
  const statements = migration.replace(/--.*$/gm, '').split(';').map((s) => s.trim()).filter(Boolean)
  assert.equal(statements.length, 1, 'expected exactly one SQL statement')
  assert.match(statements[0], /^SELECT\b/i, 'statement must start with SELECT')
  assert.doesNotMatch(
    statements[0],
    /\b(UPDATE|INSERT|DELETE|ALTER|DROP|CREATE|REPLACE)\b/i,
    'statement must not contain any write or DDL keywords',
  )
})

test('scripts/d1/overrides.json probes learning 0078 with SELECT 1 AS ok', () => {
  assert.equal(
    overrides.probes?.learning?.['0078_retire_s12_v2_strategy.sql'],
    'SELECT 1 AS ok',
    '0078 probe must be the always-true no-op SELECT 1 AS ok',
  )
})
