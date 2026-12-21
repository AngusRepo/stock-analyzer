import assert from 'node:assert/strict'
import fs from 'node:fs'
import test from 'node:test'
import { DatabaseSync } from 'node:sqlite'
import { fileURLToPath } from 'node:url'

const MIGRATION_PATH = fileURLToPath(
  new URL('../../domain-migrations/learning/0087_r33_auto_promotion.sql', import.meta.url),
)
const SCHEMA_PATH = fileURLToPath(
  new URL('../../domain-schemas/learning.sql', import.meta.url),
)

const VALID_STATUSES = [
  'decided',
  'held',
  'dry_run',
  'applying',
  'applied_unverified',
  'verified',
  'rolling_back',
  'rolled_back',
  'rollback_failed',
] as const

const SHA64 = 'a'.repeat(64)

function openFreshDb(sql: string): DatabaseSync {
  const db = new DatabaseSync(':memory:')
  db.exec(sql)
  return db
}

test('0087_r33_auto_promotion.sql applies idempotently with exact SPEC §5 P0 schema and PK-only lookup', () => {
  const migrationSql = fs.readFileSync(MIGRATION_PATH, 'utf8')
  const db = openFreshDb(migrationSql)
  try {
    // Re-apply must be idempotent (CREATE TABLE IF NOT EXISTS)
    db.exec(migrationSql)

    const cols = db.prepare('PRAGMA table_info(r33_auto_promotion_v1)').all() as Array<{
      name: string
      type: string
      notnull: number
      pk: number
    }>
    assert.deepEqual(
      cols.map((c) => c.name),
      [
        'cohort_id',
        'status',
        'decision_checksum',
        'packet_checksum',
        'receipt_checksum',
        'degradation_status',
        'degradation_receipt_checksum',
        'policy_checksum',
        'hold_reason',
        'created_at',
        'updated_at',
      ],
    )
    const pkCols = cols.filter((c) => c.pk > 0).map((c) => c.name)
    assert.deepEqual(pkCols, ['cohort_id'])
    assert.equal(cols.find((c) => c.name === 'cohort_id')?.notnull, 1)
    assert.equal(cols.find((c) => c.name === 'status')?.notnull, 1)

    // No secondary indexes beyond PK autoindex (PK-only query contract per SPEC §5 P0)
    const indexes = db.prepare('PRAGMA index_list(r33_auto_promotion_v1)').all() as Array<{ origin: string }>
    assert.deepEqual(indexes.map((i) => i.origin), ['pk'])

    // EXPLAIN QUERY PLAN verifies PK SEARCH (0 SCAN)
    const plan = db
      .prepare('EXPLAIN QUERY PLAN SELECT * FROM r33_auto_promotion_v1 WHERE cohort_id = ?')
      .all('2027-02') as Array<{ detail: string }>
    assert.equal(plan.length, 1)
    assert.match(plan[0].detail, /SEARCH r33_auto_promotion_v1 USING INDEX sqlite_autoindex_r33_auto_promotion_v1_1 \(cohort_id=\?\)/)
  } finally {
    db.close()
  }
})

test('r33_auto_promotion_v1 accepts all 9 valid statuses and enforces CHECK and PK constraints', () => {
  const schemaSql = fs.readFileSync(SCHEMA_PATH, 'utf8')
  const db = openFreshDb(schemaSql)
  try {
    const insertFull = db.prepare(`
      INSERT INTO r33_auto_promotion_v1 (
        cohort_id, status, decision_checksum, packet_checksum, receipt_checksum,
        degradation_status, degradation_receipt_checksum, policy_checksum, hold_reason
      ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
    `)

    // Positive: every one of the 9 SPEC statuses succeeds (both nullable and populated checksums)
    for (let i = 0; i < VALID_STATUSES.length; i++) {
      const status = VALID_STATUSES[i]
      const cohortId = `2027-${String(i + 1).padStart(2, '0')}`
      if (i % 2 === 0) {
        insertFull.run(cohortId, status, null, null, null, null, null, null, null)
      } else {
        insertFull.run(
          cohortId,
          status,
          SHA64,
          SHA64,
          SHA64,
          'pass',
          SHA64,
          SHA64,
          status === 'held' ? 'hold:opb_warm_start_disabled' : null,
        )
      }
    }

    const row = db
      .prepare('SELECT cohort_id, status, created_at, updated_at FROM r33_auto_promotion_v1 WHERE cohort_id = ?')
      .get('2027-01') as { cohort_id: string; status: string; created_at: string; updated_at: string }
    assert.equal(row.status, 'decided')
    assert.ok(row.created_at.length >= 19)
    assert.ok(row.updated_at.length >= 19)

    // Negative 1: duplicate PK cohort_id rejected
    assert.throws(
      () => insertFull.run('2027-01', 'verified', null, null, null, null, null, null, null),
      /UNIQUE constraint failed: r33_auto_promotion_v1\.cohort_id/,
    )

    // Negative 2: invalid status rejected (outside 9-value CHECK enum)
    assert.throws(
      () => insertFull.run('2027-99', 'promoted', null, null, null, null, null, null, null),
      /CHECK constraint failed/,
    )
    assert.throws(
      () => insertFull.run('2027-98', '', null, null, null, null, null, null, null),
      /CHECK constraint failed/,
    )
    assert.throws(
      () => insertFull.run('2027-97', null, null, null, null, null, null, null, null),
      /NOT NULL constraint failed: r33_auto_promotion_v1\.status/,
    )

    // Negative 3: empty/whitespace/NULL cohort_id rejected
    assert.throws(
      () => insertFull.run('   ', 'decided', null, null, null, null, null, null, null),
      /CHECK constraint failed/,
    )
    assert.throws(
      () => insertFull.run(null, 'decided', null, null, null, null, null, null, null),
      /NOT NULL constraint failed: r33_auto_promotion_v1\.cohort_id/,
    )

    // Negative 4: each checksum CHECK rejects non-64-char values
    const checksumCols = [
      'decision_checksum',
      'packet_checksum',
      'receipt_checksum',
      'degradation_receipt_checksum',
      'policy_checksum',
    ] as const
    for (const col of checksumCols) {
      assert.throws(
        () => db.prepare(`INSERT INTO r33_auto_promotion_v1 (cohort_id, status, ${col}) VALUES (?, 'decided', 'short')`).run(`bad-${col}`),
        /CHECK constraint failed/,
        `${col} must reject non-64-char checksum`,
      )
    }

    // Negative 5: blank degradation_status / hold_reason rejected
    assert.throws(
      () => insertFull.run('2027-96', 'held', null, null, null, '   ', null, null, null),
      /CHECK constraint failed/,
    )
    assert.throws(
      () => insertFull.run('2027-95', 'held', null, null, null, null, null, null, ''),
      /CHECK constraint failed/,
    )
  } finally {
    db.close()
  }
})
