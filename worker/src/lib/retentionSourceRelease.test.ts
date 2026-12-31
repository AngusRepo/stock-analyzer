import assert from 'node:assert/strict'
import { DatabaseSync } from 'node:sqlite'
import { readFileSync } from 'node:fs'
import { test } from 'node:test'
import {
  PG_SOURCE_RELEASE_FLOOR_GUARD_SHARE_SQL_BY_DOMAIN,
  PG_SOURCE_RELEASE_ROW_LOCK_SQL_BY_TARGET,
  PG_SOURCE_RELEASE_TABLE_LOCK_SQL_BY_TARGET,
  buildAtomicDeleteAndReleaseReceiptPg,
  buildRetentionSourceReleaseFloorGuardSharePg,
  buildRetentionSourceReleasePlanPg,
  buildRetentionSourceReleaseRowLockPg,
  buildRetentionSourceReleaseTableLockPg,
  buildRetentionSourceReleaseVerifyPg,
  releaseArchivedRows,
} from './retentionSourceRelease'
import type { RetentionArchiveSource } from './retentionArchiveOnly'
const source: RetentionArchiveSource = {datasetId:'samples',sourceDomain:'learning',fromSql:'samples',selectSql:'samples.*',keyExpression:'samples.rowid',dateExpression:'samples.date',eligibilitySql:'active=0',deleteTable:'samples',deleteKeyColumn:'rowid'}
function fixture() {
 const sql=new DatabaseSync(':memory:')
 sql.exec(readFileSync('domain-migrations/learning/0050_retention_source_release.sql','utf8'))
 sql.exec("CREATE TABLE samples(id INTEGER PRIMARY KEY,date TEXT,active INTEGER,value REAL); INSERT INTO samples VALUES(1,'2025-01-01',0,10),(2,'2025-01-02',0,20);")
 const rows=sql.prepare('SELECT rowid __cursor_key,date __archive_date,* FROM samples').all()
 function prepare(query:string) {let params:any[]=[];return {query,get params(){return params},bind(...v:any[]){params=v;return this},async first(){return sql.prepare(query).get(...params)??null}}}
 let loseAck=false,failReceipt=false
 const db={prepare,async batch(stmts:any[]){sql.exec('BEGIN');try {
  const result=stmts.map((s,i)=>{if(i===1&&failReceipt)throw new Error('receipt write failed');const q=sql.prepare(s.query);return {results:q.columns().length?q.all(...s.params):(q.run(...s.params),[])}})
  sql.exec('COMMIT');if(loseAck)throw new Error('lost HTTP response');return result
 }catch(e){if(sql.isTransaction)sql.exec('ROLLBACK');throw e}}} as unknown as D1Database
 return {sql,db,rows,lose(){loseAck=true},fail(){failReceipt=true}}
}
const artifact={artifact_id:'sealed-fixture',checksum:'sha256:'+'a'.repeat(64)}
test('lost response retains source proof and idempotent retry',async()=>{
 const f=fixture();f.lose();await assert.rejects(releaseArchivedRows(f.db,source,'2026-01-01',f.rows,artifact),/lost HTTP/)
 assert.equal(f.sql.prepare('SELECT COUNT(*) n FROM samples').get()?.n,0)
 assert.equal(await releaseArchivedRows(f.db,source,'2026-01-01',f.rows,artifact),2)
 assert.equal(f.sql.prepare('SELECT COUNT(*) n FROM learning_retention_releases_v1').get()?.n,1)
 await assert.rejects(releaseArchivedRows(f.db,source,'2026-01-01',f.rows,{...artifact,checksum:'wrong'}),/identity_conflict/);f.sql.close()
})
test('proof failure rolls back deletion',async()=>{
 const f=fixture();f.fail();await assert.rejects(releaseArchivedRows(f.db,source,'2026-01-01',f.rows,artifact),/receipt write/)
 assert.equal(f.sql.prepare('SELECT COUNT(*) n FROM samples').get()?.n,2);f.sql.close()
})
test('concurrent edit cannot publish false release',async()=>{
 const f=fixture();f.sql.exec('UPDATE samples SET value=30 WHERE id=2')
 await assert.rejects(releaseArchivedRows(f.db,source,'2026-01-01',f.rows,artifact),/CHECK constraint/)
 assert.equal(f.sql.prepare('SELECT COUNT(*) n FROM samples').get()?.n,2)
 assert.equal(f.sql.prepare('SELECT COUNT(*) n FROM learning_retention_releases_v1').get()?.n,0);f.sql.close()
})
test('source proofs immutable',async()=>{
 const f=fixture();await releaseArchivedRows(f.db,source,'2026-01-01',f.rows,artifact)
 assert.throws(()=>f.sql.exec('DELETE FROM learning_retention_releases_v1'),/immutable/)
 assert.throws(()=>f.sql.exec("UPDATE learning_retention_releases_v1 SET checksum='fake'"),/immutable/)
 assert.throws(()=>f.sql.exec("INSERT OR REPLACE INTO learning_retention_releases_v1 SELECT * FROM learning_retention_releases_v1"),/immutable/)
 f.sql.close()
})

test('PG static lock allowlists cover all 43 retention tables + 10 floor table locks + 2 floor FOR SHARE domains', () => {
  const rowTargets = Object.keys(PG_SOURCE_RELEASE_ROW_LOCK_SQL_BY_TARGET)
  assert.equal(rowTargets.length, 43)
  for (const target of rowTargets) {
    const [domain, table] = target.split('.')
    const sql = PG_SOURCE_RELEASE_ROW_LOCK_SQL_BY_TARGET[target]
    assert.ok(!sql.includes('${'), `dynamic interpolation forbidden in ${target}`)
    assert.ok(sql.includes(`FROM ${domain}."${table}"`), `missing qualified table in ${target}`)
    assert.ok(sql.endsWith('ASC FOR UPDATE'), `missing FOR UPDATE in ${target}`)
    const keyCol = sql.startsWith('SELECT "id"') ? 'id' : 'legacy_rowid'
    assert.equal(buildRetentionSourceReleaseRowLockPg(domain, table, keyCol), sql)
  }

  const tableLockTargets = Object.keys(PG_SOURCE_RELEASE_TABLE_LOCK_SQL_BY_TARGET)
  assert.equal(tableLockTargets.length, 10)
  for (const target of tableLockTargets) {
    const [domain, table] = target.split('.')
    const sql = PG_SOURCE_RELEASE_TABLE_LOCK_SQL_BY_TARGET[target]
    assert.equal(sql, `LOCK TABLE ${target} IN SHARE ROW EXCLUSIVE MODE`)
    assert.equal(buildRetentionSourceReleaseTableLockPg(domain, table), sql)
  }

  assert.deepEqual(Object.keys(PG_SOURCE_RELEASE_FLOOR_GUARD_SHARE_SQL_BY_DOMAIN).sort(), ['learning', 'market'])
  assert.equal(
    buildRetentionSourceReleaseFloorGuardSharePg('learning'),
    'SELECT artifact_id FROM learning.learning_retention_releases_v1 WHERE dataset_id = $1 AND artifact_id >= $2 ORDER BY artifact_id ASC FOR SHARE',
  )
  assert.equal(
    buildRetentionSourceReleaseFloorGuardSharePg('market'),
    'SELECT artifact_id FROM market.market_retention_releases_v1 WHERE dataset_id = $1 AND artifact_id >= $2 ORDER BY artifact_id ASC FOR SHARE',
  )
})

test('PG row-lock, table-lock, floor-guard, and plan builders fail closed on any table outside the fixed allowlist', () => {
  const disallowed: ReadonlyArray<readonly [string, string, 'id' | 'legacy_rowid']> = [
    ['paper', 'unknown_table', 'id'],
    ['market', 'bogus_retention_table', 'id'],
    ['execution', 'broker_execution_events', 'legacy_rowid'],
    ['execution', 'broker_execution_legs', 'legacy_rowid'],
    ['execution', 'broker_execution_intents', 'legacy_rowid'],
    ['research', 'strategy_mining_runs', 'legacy_rowid'],
    ['core', 'daily_recommendations', 'id'],
    ['paper', 'theme_signals', 'id'],
    ['learning', 'exit_shadow_log', 'id'],
    ['paper', '__proto__', 'id'],
    ['paper', 'constructor', 'id'],
    ['paper', 'toString', 'id'],
  ]
  for (const [domain, table, keyCol] of disallowed) {
    assert.throws(
      () => buildRetentionSourceReleaseRowLockPg(domain, table, keyCol),
      /retention_source_release_table_not_allowlisted/,
      `${domain}.${table} must be rejected by buildRetentionSourceReleaseRowLockPg`,
    )
    const badSource: RetentionArchiveSource = {
      datasetId: table,
      sourceDomain: domain as RetentionArchiveSource['sourceDomain'],
      fromSql: table,
      selectSql: `${table}.*`,
      keyExpression: `${table}.rowid`,
      dateExpression: `${table}.date`,
      eligibilitySql: '1=1',
      deleteTable: table,
      deleteKeyColumn: 'rowid',
    }
    const row = [{ __cursor_key: 1, __archive_date: '2024-01-02', id: 1, date: '2024-01-02' }]
    assert.throws(
      () => buildRetentionSourceReleaseVerifyPg(badSource, row, { pgKeyColumn: keyCol }),
      /retention_source_release_table_not_allowlisted/,
      `${domain}.${table} must be rejected by buildRetentionSourceReleaseVerifyPg`,
    )
    assert.throws(
      () => buildAtomicDeleteAndReleaseReceiptPg(badSource, row, { pgKeyColumn: keyCol }),
      /retention_source_release_table_not_allowlisted/,
      `${domain}.${table} must be rejected by buildAtomicDeleteAndReleaseReceiptPg`,
    )
    assert.throws(
      () => buildRetentionSourceReleasePlanPg(badSource, row, { pgKeyColumn: keyCol }),
      /retention_source_release_table_not_allowlisted/,
      `${domain}.${table} must be rejected by buildRetentionSourceReleasePlanPg`,
    )
  }

  // Wrong key column on an allowlisted table must also fail closed
  assert.throws(
    () => buildRetentionSourceReleaseRowLockPg('paper', 'exit_shadow_log', 'legacy_rowid'),
    /retention_pg_key_column_invalid/,
  )
  assert.throws(
    () => buildRetentionSourceReleaseRowLockPg('learning', 'meta_shadow_decisions', 'id'),
    /retention_pg_key_column_invalid/,
  )

  // Non-floor tables and invalid floor domains must fail closed
  for (const [domain, table] of [['paper', 'exit_shadow_log'], ['learning', 'predictions'], ['execution', 'broker_execution_events'], ['market', 'unknown_table']] as const) {
    assert.throws(
      () => buildRetentionSourceReleaseTableLockPg(domain, table),
      /retention_source_release_table_lock_not_allowlisted/,
    )
  }
  for (const badDomain of ['paper', 'execution', 'core', 'ops', 'research', 'bogus', 'constructor']) {
    assert.throws(
      () => buildRetentionSourceReleaseFloorGuardSharePg(badDomain as 'learning' | 'market'),
      /retention_source_release_floor_domain_invalid/,
    )
  }
})
