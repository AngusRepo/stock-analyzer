import assert from 'node:assert/strict'
import test from 'node:test'
import {
  PUBLISHED_ALPHA_MODEL_ORDER_PG_SQL,
  PUBLISHED_ALPHA_MODEL_ORDER_PROJECTED_PG_SQL,
} from './alphaModelRoster'
import {
  DATASET_SNAPSHOTS_PG_COLUMNS,
  FIND_COLD_ARCHIVE_COVERAGE_PG_SQL,
  GET_DATASET_SNAPSHOT_MANIFEST_PG_SQL,
  UPSERT_DATASET_SNAPSHOT_MANIFEST_PG_SQL,
  buildDatasetRetentionDeletePgSql,
  buildDatasetRetentionStatsPgSql,
  buildHotWindowManifestStatsPgSql,
  buildListDatasetSnapshotsPgSql,
} from './datasetSnapshots'
import {
  P7_POINTER_PG_SQL,
  P7_POOL_COVERAGE_PG_SQL,
  P7_R33_COHORT_BY_DATE_PG_SQL,
  P7_R33_COHORT_DATES_PG_SQL,
  P7_R33_COHORT_PG_SQL,
  P7_VERIFIED_AS_OF_PG_SQL,
  P7_VERIFIED_PROBE_PG_SQL,
  computeP7CohortsPg,
  type P7PgQueryFn,
} from './riskChecks/p7Streak'
import { P7_COHORT_POLICY_DEFAULTS } from './tradingConfig'

test('954-ng TS PG-native SQL constants have zero SELECT * and schema-qualified tables', () => {
  const allSql = [
    PUBLISHED_ALPHA_MODEL_ORDER_PG_SQL,
    PUBLISHED_ALPHA_MODEL_ORDER_PROJECTED_PG_SQL,
    GET_DATASET_SNAPSHOT_MANIFEST_PG_SQL,
    UPSERT_DATASET_SNAPSHOT_MANIFEST_PG_SQL,
    FIND_COLD_ARCHIVE_COVERAGE_PG_SQL,
    buildListDatasetSnapshotsPgSql().sql,
    buildListDatasetSnapshotsPgSql({ kind: 'k', businessDate: '2026-12-01', accessTier: 'archive', limit: 10 }).sql,
    buildHotWindowManifestStatsPgSql('stock_prices', 'date'),
    buildHotWindowManifestStatsPgSql('predictions', 'prediction_date'),
    buildDatasetRetentionStatsPgSql('stock_prices', 'date'),
    buildDatasetRetentionStatsPgSql('predictions', 'prediction_date'),
    buildDatasetRetentionDeletePgSql('stock_prices', 'date'),
    buildDatasetRetentionDeletePgSql('predictions', 'prediction_date'),
    P7_POINTER_PG_SQL,
    P7_VERIFIED_PROBE_PG_SQL,
    P7_VERIFIED_AS_OF_PG_SQL,
    P7_R33_COHORT_PG_SQL,
    P7_R33_COHORT_DATES_PG_SQL,
    P7_R33_COHORT_BY_DATE_PG_SQL,
    P7_POOL_COVERAGE_PG_SQL,
  ]
  for (const sql of allSql) {
    assert.doesNotMatch(sql, /\bSELECT\s+\*/i)
    assert.doesNotMatch(sql, /\bINDEXED\s+BY\b/i)
    assert.doesNotMatch(sql, /\bjson_extract\s*\(/i)
    assert.match(sql, /\b(?:learning|market)\./)
  }
  assert.equal(DATASET_SNAPSHOTS_PG_COLUMNS.split(',').length, 16)
})

test('datasetSnapshots multi-domain PG builders enforce table/column allowlist', () => {
  assert.match(buildHotWindowManifestStatsPgSql('stock_prices', 'date'), /\bFROM market\.stock_prices\b/)
  assert.match(buildDatasetRetentionStatsPgSql('predictions', 'prediction_date'), /\bFROM learning\.predictions\b/)
  assert.match(buildDatasetRetentionDeletePgSql('predictions', 'prediction_date'), /\bDELETE FROM learning\.predictions\b/)
  assert.throws(() => buildHotWindowManifestStatsPgSql('users', 'date'), /disallowed/)
  assert.throws(() => buildDatasetRetentionDeletePgSql('stock_prices', 'bad_col'), /disallowed/)
})

test('Card #979 computeP7CohortsPg skips overlapping dates without querying DB and stops at 5 qualifying dates', async () => {
  const queriedDates: string[] = []
  const candidateDates = [
    { date: '2026-12-03', min_end_date: '2026-12-10' },
    { date: '2026-12-02', min_end_date: '2026-12-09' }, // overlaps 12-03 -> MUST skip without DB call
    { date: '2026-11-25', min_end_date: '2026-12-02' }, // coverage fail -> skipped with note
    { date: '2026-11-24', min_end_date: '2026-12-01' }, // qualifying #2
    { date: '2026-11-18', min_end_date: '2026-11-25' }, // overlaps 11-24 -> MUST skip without DB call
    { date: '2026-11-16', min_end_date: '2026-11-23' }, // qualifying #3
    { date: '2026-11-09', min_end_date: '2026-11-13' }, // qualifying #4
    { date: '2026-11-02', min_end_date: '2026-11-06' }, // qualifying #5 -> STOP!
    { date: '2026-10-20', min_end_date: '2026-10-27' }, // MUST NOT be queried after 5 chosen
  ]
  const byDate: Record<string, any> = {
    '2026-12-03': { date: '2026-12-03', end_date: '2026-12-10', pool_n: 500, picks: 50, excess: -0.02, artifacts: 'r33-roster:aaa', pool_total: 500 },
    '2026-11-25': { date: '2026-11-25', end_date: '2026-12-02', pool_n: 400, picks: 40, excess: -0.02, artifacts: 'r33-roster:aaa', pool_total: 500 }, // 0.8 < 0.9
    '2026-11-24': { date: '2026-11-24', end_date: '2026-12-01', pool_n: 500, picks: 50, excess: -0.01, artifacts: 'r33-roster:aaa', pool_total: 500 },
    '2026-11-16': { date: '2026-11-16', end_date: '2026-11-23', pool_n: 500, picks: 50, excess: -0.03, artifacts: 'r33-roster:aaa', pool_total: 500 },
    '2026-11-09': { date: '2026-11-09', end_date: '2026-11-13', pool_n: 500, picks: 50, excess: -0.01, artifacts: 'r33-roster:aaa', pool_total: 500 },
    '2026-11-02': { date: '2026-11-02', end_date: '2026-11-06', pool_n: 500, picks: 50, excess: 0.01, artifacts: 'r33-roster:aaa', pool_total: 500 },
  }
  const queryPg: P7PgQueryFn = async <T,>(sql: string, params: unknown[]): Promise<T[]> => {
    if (sql === P7_R33_COHORT_DATES_PG_SQL) return candidateDates as unknown as T[]
    if (sql === P7_R33_COHORT_BY_DATE_PG_SQL) {
      const d = String(params[0])
      queriedDates.push(d)
      return byDate[d] ? ([byDate[d]] as unknown as T[]) : []
    }
    throw new Error(`Unexpected SQL: ${sql}`)
  }

  const ev = await computeP7CohortsPg(queryPg, P7_COHORT_POLICY_DEFAULTS, '2026-12-13T00:00:00Z', '2026-12-12')
  assert.equal(ev.fired, true)
  assert.equal(ev.negative, 4)
  // 12-02 (overlap), 11-18 (overlap), and 10-20 (after 5 chosen) MUST NOT be queried!
  assert.deepEqual(queriedDates, ['2026-12-03', '2026-11-25', '2026-11-24', '2026-11-16', '2026-11-09', '2026-11-02'])
  assert.ok(ev.notes.some((n) => n.includes('p7_cohort_skipped date=2026-11-25 reason=coverage total=500')))

  // Insufficient (<5 qualifying cohorts) verdict check
  const evInsuff = await computeP7CohortsPg(
    async <T,>(sql: string, params: unknown[]): Promise<T[]> => {
      if (sql === P7_R33_COHORT_DATES_PG_SQL) return candidateDates.slice(0, 2) as unknown as T[]
      if (sql === P7_R33_COHORT_BY_DATE_PG_SQL) {
        const d = String(params[0])
        return byDate[d] ? ([byDate[d]] as unknown as T[]) : []
      }
      throw new Error(`Unexpected SQL: ${sql}`)
    },
    P7_COHORT_POLICY_DEFAULTS,
    '2026-12-13T00:00:00Z',
    '2026-12-12',
  )
  assert.equal(evInsuff.fired, false)
  assert.ok(evInsuff.notes[0]?.includes('p7_cohorts_insufficient n=1/5'))
})
