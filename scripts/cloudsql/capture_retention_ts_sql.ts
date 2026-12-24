/**
 * S1-1 (Card #785 F1): Capture verbatim runtime SQL produced by Worker TypeScript
 * retention functions (`buildExactRetentionDelete`, `predictionColdStatsStatement`,
 * and `releaseArchivedRows`) so `build_pg_mirror_corpus.py` NEVER hand-copies TS SQL.
 *
 * Run via:
 *   /path/to/worker/node_modules/.bin/tsx scripts/cloudsql/capture_retention_ts_sql.mts [--out <path>]
 */
import { readFileSync, writeFileSync } from 'node:fs'
import { dirname, resolve } from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import { fileURLToPath } from 'node:url'
import {
  RETENTION_ARCHIVE_ONLY_POLICY_IDS,
  retentionR2PolicyConfig,
  type RetentionArchiveSource,
} from '../../worker/src/lib/retentionArchiveOnly'
import { buildExactRetentionDelete } from '../../worker/src/lib/retentionExactRows'
import {
  LEARNING_DRAIN_POLICY_ID,
  LEARNING_DRAIN_SPECS,
  resolveLearningDrainSource,
  type LearningDrainGate,
} from '../../worker/src/lib/retentionLearningDrainGates'
import { predictionColdStatsStatement } from '../../worker/src/lib/retentionPredictionColdStats'
import { releaseArchivedRows } from '../../worker/src/lib/retentionSourceRelease'

const __dirname = dirname(fileURLToPath(import.meta.url))
const REPO_ROOT = resolve(__dirname, '../..')
const DEFAULT_OUT = resolve(__dirname, 'pg_mirror_retention_ts_captured.json')

interface CapturedStatement {
  sql: string
  params: unknown[]
}

function makeCapturingDb(rowCount: number): { db: D1Database; batches: CapturedStatement[][] } {
  const batches: CapturedStatement[][] = []
  const prepare = (sql: string) => {
    let params: unknown[] = []
    const stmt = {
      sql,
      get params() {
        return params
      },
      bind(...values: unknown[]) {
        params = values
        return stmt
      },
      async first() {
        return null
      },
      async all() {
        return { results: [] }
      },
      async run() {
        return { success: true, meta: { changes: 0, last_row_id: 0 } }
      },
    }
    return stmt
  }
  const db = {
    prepare,
    async batch(stmts: Array<{ sql: string; params: unknown[] }>) {
      batches.push(stmts.map((s) => ({ sql: s.sql, params: s.params })))
      // releaseArchivedRows checks `(result[derived.length].results ?? []).length === rows.length`
      return stmts.map(() => ({
        results: Array.from({ length: rowCount }, (_, i) => ({ deleted_key: i + 1 })),
      }))
    },
  } as unknown as D1Database
  return { db, batches }
}

function tableColumnsFromLearningSchema(db: DatabaseSync, table: string): string[] {
  const rows = db.prepare(`PRAGMA table_info("${table}")`).all() as Array<{ name: string }>
  if (!rows.length) {
    throw new Error(`learning_schema_table_missing:${table}`)
  }
  return rows.map((r) => String(r.name)).sort()
}

function buildDummyRowForColumns(columns: string[]): Record<string, unknown> {
  const row: Record<string, unknown> = {
    __cursor_key: 1,
    __archive_date: '2026-05-01',
  }
  for (const col of columns) {
    row[col] = null
  }
  return row
}

export async function captureRetentionTsSql(repoRoot: string = REPO_ROOT): Promise<Record<string, unknown>> {
  const learningSqlPath = resolve(repoRoot, 'worker/domain-schemas/learning.sql')
  const learningSql = readFileSync(learningSqlPath, 'utf8')
  const memDb = new DatabaseSync(':memory:')
  try {
    memDb.exec(learningSql)

    // Build synthetic active gates matching LEARNING_DRAIN_SPECS so resolveLearningDrainSource
    // produces the exact runtime RetentionArchiveSource overlay (including eligibilitySql & releasedDateFloor).
    const activeGates = new Map<string, LearningDrainGate>()
    for (const [dataset, spec] of Object.entries(LEARNING_DRAIN_SPECS)) {
      activeGates.set(dataset, {
        dataset_id: dataset,
        status: 'active',
        action: 'archive_delete',
        hot_retention_days: spec.hotRetentionDays,
        hot_window_unit: spec.hotWindowUnit ?? 'days',
      })
    }

    const byTable = new Map<string, RetentionArchiveSource>()
    for (const policyId of RETENTION_ARCHIVE_ONLY_POLICY_IDS) {
      const cfg = retentionR2PolicyConfig(policyId)
      if (!cfg) continue
      for (const s of cfg.sources) {
        if (s.sourceDomain !== 'learning') continue
        if (policyId === LEARNING_DRAIN_POLICY_ID) {
          const spec = LEARNING_DRAIN_SPECS[s.datasetId]
          let src: RetentionArchiveSource
          if (spec) {
            const resolved = resolveLearningDrainSource(s, activeGates)
            src = resolved.source.deleteTable
              ? resolved.source
              : {
                  ...s,
                  eligibilitySql: spec.eligibilitySql,
                  scanEligibilitySql: undefined,
                  deleteTable: spec.table ?? spec.dataset,
                  deleteKeyColumn: 'rowid',
                  ...(spec.candidateDayOrder ? { candidateDayOrder: spec.candidateDayOrder } : {}),
                  ...(spec.indexHint ? { indexHint: spec.indexHint } : {}),
                  ...(spec.releasedDateFloor ? { releasedDateFloor: true } : {}),
                }
          } else if (s.deleteTable && s.deleteKeyColumn) {
            src = s
          } else {
            // Archive-only learning source without a drain spec yet; overlay deleteTable/deleteKeyColumn
            // so buildExactRetentionDelete generates its exact TS SQL shape.
            src = { ...s, deleteTable: s.fromSql, deleteKeyColumn: 'rowid' }
          }
          if (src.deleteTable && !byTable.has(src.deleteTable)) {
            byTable.set(src.deleteTable, src)
          }
        } else if (s.deleteTable && s.deleteKeyColumn && !byTable.has(s.deleteTable)) {
          byTable.set(s.deleteTable, s)
        }
      }
    }
    const learningSources: RetentionArchiveSource[] = Array.from(byTable.values()).sort((a, b) =>
      String(a.deleteTable).localeCompare(String(b.deleteTable)),
    )

    if (learningSources.length !== 16) {
      throw new Error(`expected_16_learning_retention_sources_got_${learningSources.length}`)
    }

    const exactDeleteSqlByTable: Record<string, string> = {}
    const releaseBatchesByTable: Record<string, string[]> = {}
    const releasedDateFloorSqlByTable: Record<string, string> = {}
    let metaShadowColdStatsSql = ''
    let receiptInsertSql = ''

    const artifact = { artifact_id: 'art-ts-capture', checksum: 'sha256:' + 'a'.repeat(64) }

    for (const source of learningSources) {
      const table = source.deleteTable!
      const cols = tableColumnsFromLearningSchema(memDb, table)
      const row = buildDummyRowForColumns(cols)

      const exact = buildExactRetentionDelete(source, [row])
      exactDeleteSqlByTable[table] = exact.sql

      // s12_replay_trade_outcomes requires a compact projection payload (code-blocked in prod);
      // its buildExactRetentionDelete is captured above, and all other 15 tables run through
      // the full releaseArchivedRows() batch builder.
      if (source.datasetId === 's12_replay_trade_outcomes') {
        continue
      }

      const cap = makeCapturingDb(1)
      await releaseArchivedRows(cap.db, source, '2026-06-01', [row], artifact)
      if (cap.batches.length !== 1) {
        throw new Error(`expected_single_batch_for_${table}_got_${cap.batches.length}`)
      }
      const batchSqls = cap.batches[0].map((s) => s.sql)
      releaseBatchesByTable[table] = batchSqls

      for (const s of batchSqls) {
        if (s.includes('INSERT INTO learning_retention_releases_v1') && s.includes('changes()')) {
          if (!receiptInsertSql) {
            receiptInsertSql = s
          } else if (receiptInsertSql !== s) {
            throw new Error(`inconsistent_receipt_sql_for_${table}`)
          }
        }
        if (s.includes('INSERT INTO meta_shadow_cold_stats_v1')) {
          metaShadowColdStatsSql = s
        }
        if (s.includes('INSERT INTO learning_retention_releases_v1') && s.includes('WHERE NOT EXISTS')) {
          releasedDateFloorSqlByTable[table] = s
        }
      }
    }

    const predCap = makeCapturingDb(2)
    const predStmt = predictionColdStatsStatement(predCap.db, [{ __cursor_key: 10 }, { __cursor_key: 11 }]) as unknown as {
      sql: string
    }
    const predictionColdStatsSql = predStmt.sql

    if (!predictionColdStatsSql || !metaShadowColdStatsSql || !receiptInsertSql) {
      throw new Error('missing_required_captured_companion_sql')
    }

    return {
      schema_version: 'stockvision-pg-mirror-retention-ts-captured-v1',
      learning_source_count: learningSources.length,
      exact_delete_sql_by_table: exactDeleteSqlByTable,
      prediction_cold_stats_sql: predictionColdStatsSql,
      meta_shadow_cold_stats_sql: metaShadowColdStatsSql,
      receipt_insert_sql: receiptInsertSql,
      released_date_floor_sql_by_table: releasedDateFloorSqlByTable,
      release_batches_by_table: releaseBatchesByTable,
    }
  } finally {
    memDb.close()
  }
}

async function main() {
  const args = process.argv.slice(2)
  let outPath = DEFAULT_OUT
  const outIdx = args.indexOf('--out')
  if (outIdx >= 0 && args[outIdx + 1]) {
    outPath = resolve(args[outIdx + 1])
  }
  const payload = await captureRetentionTsSql(REPO_ROOT)
  const rendered = JSON.stringify(payload, null, 2) + '\n'
  if (args.includes('--stdout')) {
    process.stdout.write(rendered)
    return
  }
  writeFileSync(outPath, rendered, 'utf8')
  process.stdout.write(
    `Captured ${String(payload.learning_source_count)} learning retention TS SQL shapes -> ${outPath}\n`,
  )
}

const isMain = process.argv[1] && resolve(process.argv[1]) === fileURLToPath(import.meta.url)
if (isMain) {
  main().catch((err) => {
    console.error(err)
    process.exit(1)
  })
}
