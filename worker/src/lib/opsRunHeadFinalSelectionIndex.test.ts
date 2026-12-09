import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import { DatabaseSync, type SQLInputValue } from 'node:sqlite'
import { test } from 'node:test'
import {
  buildAuditJsonCandidateQuery,
  buildAuditJsonPendingProbe,
  type AuditJsonArchiveTargetId,
} from './auditJsonArchive'
import type { RetentionCursor } from './retentionRunLedger'

// HC-D2 MIG-1 (Board #508): locks ops migration 0030:
// 1. idx_canonical_run_heads_run_id eliminates SCAN h on canonical_run_heads in both funnel audit-json targets.
// 2. idx_screener_funnel_items_final_selection_date (partial index WHERE stage='final_selection') narrows
//    r33_calibration_job.py load_l2_pool from all stages (~6,073 rows/day) to final_selection (~655 rows/day).
const opsSchema = readFileSync('domain-schemas/ops.sql', 'utf8')
const opsMigration = readFileSync('domain-migrations/ops/0030_run_head_and_final_selection_indexes.sql', 'utf8')
const r33Source = readFileSync('../ml-controller/services/r33_calibration_job.py', 'utf8')

const RUN_HEAD_INDEX = 'idx_canonical_run_heads_run_id'
const FINAL_SELECTION_INDEX = 'idx_screener_funnel_items_final_selection_date'
const FUNNEL_TARGETS: AuditJsonArchiveTargetId[] = ['screener_funnel_items', 'canonical_screener_funnel_items']

function extractR33Sql(): string {
  const fnMatch = r33Source.match(/def load_l2_pool[\s\S]*?ops_query\(\s*([\s\S]*?),\s*\[start,\s*end\]\)/)
  assert.ok(fnMatch, 'load_l2_pool SQL not found in ml-controller/services/r33_calibration_job.py')
  const parts = [...fnMatch[1].matchAll(/"([^"]+)"/g)].map((m) => m[1])
  assert.equal(parts.length, 3, `expected 3 concatenated SQL segments in load_l2_pool, got ${parts.length}`)
  return parts.join('')
}

function openOpsDb(dropIndexes: string[] = []): DatabaseSync {
  const db = new DatabaseSync(':memory:')
  db.exec('PRAGMA foreign_keys=OFF')
  db.exec(opsSchema)
  for (const idx of dropIndexes) db.exec(`DROP INDEX IF EXISTS ${idx}`)
  return db
}

test('ops 0030 and domain-schemas/ops.sql define identical run_head and final_selection indexes', () => {
  for (const name of [RUN_HEAD_INDEX, FINAL_SELECTION_INDEX]) {
    const pick = (text: string) => text.match(new RegExp(`CREATE INDEX IF NOT EXISTS ${name}\\b[^;]*;`))?.[0].replace(/\s+/g, ' ')
    assert.ok(pick(opsMigration), `${name} missing from ops 0030`)
    assert.equal(pick(opsMigration), pick(opsSchema), `${name} DDL mismatch between ops 0030 and domain-schemas/ops.sql`)
  }
})

test('funnel candidate queries and probes seek canonical_run_heads via idx_canonical_run_heads_run_id without SCAN h', () => {
  const dbWith = openOpsDb()
  const dbWithout = openOpsDb([RUN_HEAD_INDEX])
  try {
    for (const target of FUNNEL_TARGETS) {
      for (const cursor of [null, { cursor_date: '2026-01-16', cursor_key: '42' } as RetentionCursor]) {
        for (const query of [
          buildAuditJsonCandidateQuery(target, '2026-01-21', 250, 1024, cursor),
          buildAuditJsonPendingProbe(target, '2026-01-21', 1024, cursor),
        ]) {
          const planAfter = dbWith.prepare(`EXPLAIN QUERY PLAN ${query.sql}`).all(...query.binds as SQLInputValue[]).map((r) => String(r.detail))
          const joinedAfter = planAfter.join(' | ')
          assert.ok(
            planAfter.some((detail) => new RegExp(`SEARCH h USING (COVERING )?INDEX ${RUN_HEAD_INDEX} \\(run_id=\\?\\)`).test(detail)),
            `${target} after: ${joinedAfter}`,
          )
          assert.ok(!planAfter.some((detail) => /\bSCAN h\b/.test(detail)), `${target} must not SCAN h: ${joinedAfter}`)

          // Confirm baseline lacked the index (fell back to SCAN h).
          const planBefore = dbWithout.prepare(`EXPLAIN QUERY PLAN ${query.sql}`).all(...query.binds as SQLInputValue[]).map((r) => String(r.detail))
          assert.ok(planBefore.some((detail) => /\bSCAN h\b/.test(detail)), `${target} baseline expected SCAN h: ${planBefore.join(' | ')}`)
        }
      }
    }
  } finally {
    dbWith.close()
    dbWithout.close()
  }
})

test('r33_calibration_job.py load_l2_pool SQL seeks idx_screener_funnel_items_final_selection_date without SCAN i', () => {
  const r33Sql = extractR33Sql()
  const db = openOpsDb()
  try {
    const plan = db.prepare(`EXPLAIN QUERY PLAN ${r33Sql}`).all('2026-01-01', '2026-06-30').map((r) => String(r.detail))
    const joined = plan.join(' | ')
    assert.ok(
      plan.some((detail) => detail.includes(`SEARCH i USING INDEX ${FINAL_SELECTION_INDEX} (date>? AND date<?)`)),
      `r33 plan must use partial final_selection index: ${joined}`,
    )
    assert.ok(!plan.some((detail) => /\bSCAN i\b/.test(detail)), `r33 plan must not SCAN i: ${joined}`)
  } finally {
    db.close()
  }
})

test('r33_calibration_job.py load_l2_pool SQL returns identical rows with and without the partial index', () => {
  const r33Sql = extractR33Sql()
  const seed = (db: DatabaseSync) => {
    const days = ['2026-05-04', '2026-05-05', '2026-05-06', '2026-05-07']
    const stages = ['l1_candidates', 'final_selection', 'pit_residual_momentum_shadow']
    const insRun = db.prepare(`INSERT INTO screener_funnel_runs(run_id, date, status, created_at) VALUES (?, ?, 'success', ?)`)
    const insItem = db.prepare(`INSERT INTO screener_funnel_items(run_id, date, symbol, stage, decision, reason_code, evidence) VALUES (?, ?, ?, ?, ?, 'ok', '{}')`)
    for (const date of days) {
      for (const [idx, suffix] of [['a', '09:00:00Z'], ['b', '10:30:00Z']] as const) {
        const runId = `run-${date}-${idx}`
        insRun.run(runId, date, `${date}T${suffix}`)
        for (const stage of stages) {
          for (const symbol of ['2330', '2317', '2454']) {
            const decision = symbol === '2454' && idx === 'a' ? 'reject' : 'keep'
            insItem.run(runId, date, symbol, stage, decision)
          }
        }
      }
    }
  }

  const dbWith = openOpsDb()
  const dbWithout = openOpsDb([FINAL_SELECTION_INDEX])
  try {
    seed(dbWith)
    seed(dbWithout)
    const rowsWith = dbWith.prepare(r33Sql).all('2026-05-04', '2026-05-06')
    const rowsWithout = dbWithout.prepare(r33Sql).all('2026-05-04', '2026-05-06')
    assert.equal(rowsWith.length, 18) // 3 days * 2 runs * 3 symbols (final_selection only)
    assert.deepEqual(rowsWith, rowsWithout)
  } finally {
    dbWith.close()
    dbWithout.close()
  }
})
