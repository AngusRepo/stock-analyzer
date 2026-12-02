import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import { test } from 'node:test'
import { DatabaseSync } from 'node:sqlite'

const baseline = readFileSync('domain-migrations/learning/0001_learning_baseline.sql', 'utf8')
const table = baseline.match(/CREATE TABLE IF NOT EXISTS strategy_spec_registry \([\s\S]*?\n\);/)?.[0]
const migration = readFileSync('domain-migrations/learning/0078_retire_s12_v2_strategy.sql', 'utf8')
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

test('learning 0078 retires only the S12 v2 candidate, idempotently', () => {
  const db = registry()
  const before = db.prepare('SELECT * FROM strategy_spec_registry WHERE strategy_id<>? ORDER BY strategy_id').all(V2)
  db.exec(migration)
  const v2 = db.prepare('SELECT * FROM strategy_spec_registry WHERE strategy_id=?').get(V2) as Record<string, string>
  assert.deepEqual([v2.status, v2.owner, v2.owner_type, v2.promotion_status], ['retired', 'retired', 'retired', 'retired'])
  assert.equal(v2.variant_id, 's12_formal_intraday_snapshot', 'lineage fields stay intact')
  assert.notEqual(v2.updated_at, '2026-07-28 00:00:00')
  assert.deepEqual(db.prepare('SELECT * FROM strategy_spec_registry WHERE strategy_id<>? ORDER BY strategy_id').all(V2), before,
    'no other strategy row changes')
  const stamped = v2.updated_at
  db.exec(migration)
  const again = db.prepare('SELECT updated_at FROM strategy_spec_registry WHERE strategy_id=?').get(V2) as Record<string, string>
  assert.equal(again.updated_at, stamped, 're-running the migration is a no-op')
  assert.equal(Number((db.prepare("SELECT COUNT(*) AS n FROM strategy_spec_registry WHERE status <> 'retired'").get() as any).n), 1)
})

test('learning 0078 is DML only on strategy_spec_registry', () => {
  const statements = migration.replace(/--.*$/gm, '').split(';').map((s) => s.trim()).filter(Boolean)
  assert.equal(statements.length, 1)
  assert.match(statements[0], /^UPDATE strategy_spec_registry\b/)
})
