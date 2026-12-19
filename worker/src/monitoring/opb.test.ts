import assert from 'node:assert/strict'
import { DatabaseSync } from 'node:sqlite'
import test from 'node:test'
import { domainDdl } from './monitoringFixture.testSupport'
import {
  LEDGER_CONTEXT_DAYS_V2_SQL,
  LEDGER_CONTEXT_DAYS_V3_SQL,
  LEDGER_CONTEXT_DAY_CAP_V2,
  LEDGER_CONTEXT_DAY_CAP_V3,
  LEDGER_CONTEXT_LAST_V2_SQL,
  LEDGER_CONTEXT_LAST_V3_SQL,
  LEDGER_TAIL_ROWS_V2,
  LEDGER_TAIL_ROWS_V3,
  LEDGER_TAIL_V2_SQL,
  LEDGER_TAIL_V3_SQL,
  opbLedgerReport,
} from './modelOps'
import { opbReport, REPLAY_V1_SQL, REPLAY_V2_SQL, REPLAY_V3_SQL, replayTableForSchema } from './opb'
import { L4_OPB_V3_REWARD, L4_OPB_V3_REWARD_EXEC_AWARE } from '../lib/l4PolicySchema'
import type { MonitoringEnv } from './env'

const hex = (ch: string) => ch.repeat(64).slice(0, 64)

function sqliteD1(db: DatabaseSync): D1Database {
  return {
    prepare(sql: string) {
      let args: unknown[] = []
      const stmt = {
        bind(...values: unknown[]) {
          args = values
          return stmt
        },
        async all<T = Record<string, unknown>>() {
          const rows = db.prepare(sql).all(...(args as any[])) as T[]
          return { results: rows, success: true, meta: { rows_read: rows.length } }
        },
        async first<T = Record<string, unknown>>() {
          const row = db.prepare(sql).get(...(args as any[])) as T | undefined
          return row ?? null
        },
        async run() {
          const res = db.prepare(sql).run(...(args as any[]))
          return { success: true, meta: { changes: Number(res.changes) } }
        },
      }
      return stmt
    },
  } as unknown as D1Database
}

function createOpbSqliteEnv() {
  const paper = new DatabaseSync(':memory:')
  const learning = new DatabaseSync(':memory:')
  for (const ddl of domainDdl('paper', ['l4_portfolio_plans_v1', 'l4_policy_account_rewards_v1'])) {
    paper.exec(ddl)
  }
  for (const ddl of domainDdl('learning', ['l4_opb_arm_replay_v1', 'l4_opb_arm_replay_v2', 'l4_opb_arm_replay_v3', 'meta_reward_ledger'])) {
    learning.exec(ddl)
  }
  const env = {
    PAPER_DB: sqliteD1(paper),
    LEARNING_DB: sqliteD1(learning),
    KV: { async get() { return null } },
  } as unknown as MonitoringEnv
  return { paper, learning, env, close: () => { paper.close(); learning.close() } }
}

function insertPlan(paper: DatabaseSync, row: {
  plan_id: string
  signal_date: string
  schema_version: string
  context_identity: string
  reward?: string
  arm_id?: string
  activated?: number
  created_at?: string
}) {
  const payload = JSON.stringify({
    opb: {
      enabled: true,
      schema_version: row.schema_version,
      ...(row.reward ? { reward: row.reward } : {}),
      context_identity: row.context_identity,
      arm_id: row.arm_id ?? 'base',
      status: 'learned_policy',
      arm_inert: false,
      effective_groups: [hex('a'), hex('b')],
      arm_statistics: {
        base: { samples: 5, effective_samples: 5, mean: 0.01, lower_bound: 0.002 },
        ridge: { samples: 5, effective_samples: 5, mean: 0.02, lower_bound: 0.004 },
      },
    },
  })
  paper.prepare(`
    INSERT INTO l4_portfolio_plans_v1 (
      plan_id, account_id, signal_date, policy_identity, activated,
      allocation_snapshot_id, payload_json, created_at
    ) VALUES (?, 1, ?, 'policy-1', ?, 'snap-1', ?, ?)
  `).run(row.plan_id, row.signal_date, row.activated ?? 1, payload, row.created_at ?? `${row.signal_date} 23:30:00`)
}

function insertReplayV1(learning: DatabaseSync, row: {
  context_identity: string
  signal_date: string
  known_date: string
  arm_id: string
  arm_digest: string
}) {
  learning.prepare(`
    INSERT INTO l4_opb_arm_replay_v1 (
      context_identity, signal_date, arm_digest, arm_id, schema_version,
      known_date, arm_return, base_return, delta, effective_digest,
      arm_inert, status, snapshot_id, plan_id, replay_plan_id,
      consistency, payload_checksum, materialized_at
    ) VALUES (?, ?, ?, ?, 'l4-opb-arm-replay-v1', ?, 0.012, 0.010, 0.002, ?, 0, 'complete', 's1', 'p1', 'rp1', 'ok', ?, '2026-12-07 08:01:00')
  `).run(row.context_identity, row.signal_date, row.arm_digest, row.arm_id, row.known_date, row.arm_digest, hex('0'))
}

function insertReplayV2(learning: DatabaseSync, row: {
  context_identity: string
  signal_date: string
  known_date: string
  arm_id: string
  arm_digest: string
  session_offset: number
  row_kind?: 'live_context' | 'counterfactual_inert' | 'cutover_warm_start'
  status?: 'complete' | 'no_exposure' | 'inert' | 'solve_failed'
}) {
  learning.prepare(`
    INSERT INTO l4_opb_arm_replay_v2 (
      context_identity, signal_date, arm_digest, session_offset, arm_id,
      schema_version, reward_semantic, row_kind, status, known_date,
      arm_piece, base_piece, market_piece, arm_exposure, base_exposure,
      delta, effective_digest, weights_json, current_json, score_source,
      snapshot_id, plan_id, replay_plan_id, consistency, payload_checksum, materialized_at
    ) VALUES (?, ?, ?, ?, ?, 'l4-opb-arm-replay-v2', 'exposure_normalized_market_neutral_daily_v1', ?, ?, ?, 0.004, 0.003, 0.002, 0.8, 0.8, 0.001, ?, '{}', '{}', 'serving', 's1', 'p1', 'rp1', 'ok', ?, '2026-12-09 15:00:00')
  `).run(
    row.context_identity,
    row.signal_date,
    row.arm_digest,
    row.session_offset,
    row.arm_id,
    row.row_kind ?? 'live_context',
    row.status ?? 'complete',
    row.known_date,
    row.arm_digest,
    hex('0'),
  )
}

function insertReplayV3(learning: DatabaseSync, row: {
  context_identity: string
  signal_date: string
  known_date: string
  arm_id: string
  arm_digest: string
  session_offset: number
  exit_window?: number
  exec_identical?: 0 | 1
  row_kind?: 'live_context' | 'counterfactual_inert' | 'cutover_warm_start'
  status?: 'complete' | 'no_exposure' | 'inert' | 'solve_failed' | 'exec_unavailable'
}) {
  learning.prepare(`
    INSERT INTO l4_opb_arm_replay_v3 (
      context_identity, signal_date, arm_digest, session_offset, arm_id,
      schema_version, reward_semantic, row_kind, status, known_date,
      arm_piece, base_piece, market_piece, arm_exposure, base_exposure,
      arm_exec_exposure, base_exec_exposure, exit_window, exec_identical,
      delta, effective_digest, weights_json, current_json, execution_json,
      bars_digest, gate_params_digest, gate_source_digest, exit_params_digest, exit_source_digest,
      params_source, score_source, snapshot_id, plan_id, replay_plan_id, consistency,
      payload_checksum, materialized_at
    ) VALUES (
      ?, ?, ?, ?, ?, 'l4-opb-arm-replay-v3',
      'execution_aware_exposure_normalized_market_neutral_daily_v1', ?, ?, ?,
      0.005, 0.003, 0.002, 0.8, 0.8, 0.6, 0.55, ?, ?,
      0.002, ?, '{}', '{}', '{}',
      ?, ?, ?, ?, ?,
      'worker_daily_snapshot', 'serving', 's1', 'p1', 'rp1', 'ok', ?, '2026-12-18 15:00:00'
    )
  `).run(
    row.context_identity,
    row.signal_date,
    row.arm_digest,
    row.session_offset,
    row.arm_id,
    row.row_kind ?? 'live_context',
    row.status ?? 'complete',
    row.known_date,
    row.exit_window ?? 11,
    row.exec_identical ?? 0,
    row.arm_digest,
    hex('1'),
    hex('2'),
    hex('3'),
    hex('4'),
    hex('5'),
    hex('0'),
  )
}

test('replayTableForSchema routes v3+ execution-aware to v3, v3+ legacy reward to v2, and v2/null to v1', () => {
  assert.equal(replayTableForSchema('l4-opb-selection-arms-v3', L4_OPB_V3_REWARD_EXEC_AWARE), 'v3')
  assert.equal(replayTableForSchema('l4-opb-selection-arms-v4', L4_OPB_V3_REWARD_EXEC_AWARE), 'v3')
  assert.equal(replayTableForSchema('l4-opb-selection-arms-v3', L4_OPB_V3_REWARD), 'v2')
  assert.equal(replayTableForSchema('l4-opb-selection-arms-v3'), 'v2')
  assert.equal(replayTableForSchema('l4-opb-selection-arms-v4'), 'v2')
  assert.equal(replayTableForSchema('l4-opb-relative-arms-v2', L4_OPB_V3_REWARD_EXEC_AWARE), 'v1')
  assert.equal(replayTableForSchema('l4-opb-relative-arms-v2'), 'v1')
  assert.equal(replayTableForSchema(null), 'v1')
  assert.equal(replayTableForSchema(undefined), 'v1')
})

test('opbReport: v3 plan reads l4_opb_arm_replay_v2 and counts distinct signal days (4 arms x 5 offsets = 1 day)', async () => {
  const { paper, learning, env, close } = createOpbSqliteEnv()
  try {
    const ctxV3 = hex('3')
    const arms = [
      { id: 'base', digest: hex('a') },
      { id: 'ridge', digest: hex('b') },
      { id: 'risk_tilt', digest: hex('c') },
      { id: 'alpha_tilt', digest: hex('d') },
    ]
    insertPlan(paper, {
      plan_id: 'plan-2026-12-08',
      signal_date: '2026-12-08',
      schema_version: 'l4-opb-selection-arms-v3',
      context_identity: ctxV3,
      arm_id: 'ridge',
    })

    // Seed stale v1 rows under the SAME context to prove v3 ignores v1 completely.
    insertReplayV1(learning, {
      context_identity: ctxV3,
      signal_date: '2026-11-26',
      known_date: '2026-12-03',
      arm_id: 'base',
      arm_digest: hex('a'),
    })

    // Seed v2 rows:
    // Day 1 (2026-12-02): 4 arms x 5 session_offsets = 20 rows -> must count as 1 signal day!
    const day1Known = ['2026-12-03', '2026-12-04', '2026-12-07', '2026-12-08', '2026-12-09']
    for (const arm of arms) {
      for (let offset = 1; offset <= 5; offset += 1) {
        insertReplayV2(learning, {
          context_identity: ctxV3,
          signal_date: '2026-12-02',
          known_date: day1Known[offset - 1],
          arm_id: arm.id,
          arm_digest: arm.digest,
          session_offset: offset,
          row_kind: 'live_context',
        })
      }
    }
    // Day 2 (2026-12-07): 4 arms x 2 session_offsets = 8 rows -> 2nd signal day (total 28 rows, 2 distinct days).
    const day2Known = ['2026-12-08', '2026-12-09']
    for (const arm of arms) {
      for (let offset = 1; offset <= 2; offset += 1) {
        insertReplayV2(learning, {
          context_identity: ctxV3,
          signal_date: '2026-12-07',
          known_date: day2Known[offset - 1],
          arm_id: arm.id,
          arm_digest: arm.digest,
          session_offset: offset,
          row_kind: 'cutover_warm_start',
        })
      }
    }
    // Seed another context's v2 row to confirm PK filter isolates context_identity.
    insertReplayV2(learning, {
      context_identity: hex('9'),
      signal_date: '2026-12-08',
      known_date: '2026-12-09',
      arm_id: 'base',
      arm_digest: hex('a'),
      session_offset: 1,
    })

    const report = await opbReport(env, Date.parse('2026-12-10T01:00:00Z'), 30)
    assert.equal(report.summary.replay_table, 'v2')
    assert.equal(report.summary.replay_rows_current_context, 28)
    assert.equal(report.summary.replay_signal_days_current_context, 2)
    assert.equal(report.summary.replay_complete_signal_days_current_context, 2)
    assert.equal(report.summary.replay_last_signal_date, '2026-12-07')
    assert.equal(report.summary.replay_last_known_date, '2026-12-09')
    assert.equal(report.summary.current_context_identity, ctxV3)
    assert.match(report.definitions.reward_receipts, /l4_opb_arm_replay_v2/)
    assert.match(report.definitions.reward_receipts, /audit only/i)
    assert.match(report.definitions.replay_signal_days_current_context, /ledger coverage/i)
    assert.match(report.definitions.replay_signal_days_current_context, /latest_arm_samples_total/)

    // Verify v2 column shape and deterministic ordering (signal_date, arm_id, session_offset).
    assert.equal(report.replay.length, 28)
    const first = report.replay[0]
    assert.equal(first.signal_date, '2026-12-02')
    assert.equal(first.arm_id, 'alpha_tilt')
    assert.equal(first.session_offset, 1)
    assert.equal(first.row_kind, 'live_context')
    assert.equal(first.arm_piece, 0.004)
    assert.equal(first.base_piece, 0.003)
    assert.equal(first.market_piece, 0.002)
    assert.equal(first.delta, 0.001)
    assert.equal('arm_return' in first, false, 'v2 replay rows must come from v2 table, not v1')
  } finally {
    close()
  }
})

test('opbReport: v2 plan continues reading l4_opb_arm_replay_v1 and ignores v2 rows', async () => {
  const { paper, learning, env, close } = createOpbSqliteEnv()
  try {
    const ctxV2 = hex('2')
    insertPlan(paper, {
      plan_id: 'plan-2026-11-26',
      signal_date: '2026-11-26',
      schema_version: 'l4-opb-relative-arms-v2',
      context_identity: ctxV2,
      arm_id: 'base',
    })
    for (const [arm, digest] of [['base', hex('a')], ['diversified_alpha', hex('b')]] as const) {
      insertReplayV1(learning, {
        context_identity: ctxV2,
        signal_date: '2026-11-25',
        known_date: '2026-11-26',
        arm_id: arm,
        arm_digest: digest,
      })
    }
    // Seed a v2 row under the same context to verify v2 plans do NOT read v2 table.
    insertReplayV2(learning, {
      context_identity: ctxV2,
      signal_date: '2026-11-26',
      known_date: '2026-11-27',
      arm_id: 'base',
      arm_digest: hex('a'),
      session_offset: 1,
    })

    const report = await opbReport(env, Date.parse('2026-11-27T01:00:00Z'), 30)
    assert.equal(report.summary.replay_table, 'v1')
    assert.equal(report.summary.replay_rows_current_context, 2)
    assert.equal(report.summary.replay_signal_days_current_context, 1)
    assert.equal(report.summary.replay_last_signal_date, '2026-11-25')
    assert.equal(report.summary.replay_last_known_date, '2026-11-26')
    assert.equal(report.replay.length, 2)
    assert.equal(report.replay[0].arm_return, 0.012)
    assert.equal('session_offset' in report.replay[0], false)
  } finally {
    close()
  }
})

test('opbReport: empty replay yields 0 days and null last dates', async () => {
  const { paper, env, close } = createOpbSqliteEnv()
  try {
    insertPlan(paper, {
      plan_id: 'plan-2026-12-09',
      signal_date: '2026-12-09',
      schema_version: 'l4-opb-selection-arms-v3',
      context_identity: hex('7'),
    })
    const report = await opbReport(env, Date.parse('2026-12-10T01:00:00Z'), 30)
    assert.equal(report.summary.replay_table, 'v2')
    assert.equal(report.summary.replay_rows_current_context, 0)
    assert.equal(report.summary.replay_signal_days_current_context, 0)
    assert.equal(report.summary.replay_complete_signal_days_current_context, 0)
    assert.equal(report.summary.replay_last_signal_date, null)
    assert.equal(report.summary.replay_last_known_date, null)
  } finally {
    close()
  }
})

test('opbReport: replay_complete_signal_days_current_context excludes non-complete statuses', async () => {
  const { paper, learning, env, close } = createOpbSqliteEnv()
  try {
    const ctxV3 = hex('5')
    insertPlan(paper, {
      plan_id: 'plan-2026-12-09',
      signal_date: '2026-12-09',
      schema_version: 'l4-opb-selection-arms-v3',
      context_identity: ctxV3,
    })
    insertReplayV2(learning, {
      context_identity: ctxV3,
      signal_date: '2026-12-07',
      known_date: '2026-12-08',
      arm_id: 'base',
      arm_digest: hex('a'),
      session_offset: 1,
      status: 'complete',
    })
    insertReplayV2(learning, {
      context_identity: ctxV3,
      signal_date: '2026-12-08',
      known_date: '2026-12-09',
      arm_id: 'ridge',
      arm_digest: hex('b'),
      session_offset: 1,
      status: 'solve_failed',
    })
    const report = await opbReport(env, Date.parse('2026-12-10T01:00:00Z'), 30)
    assert.equal(report.summary.replay_signal_days_current_context, 2)
    assert.equal(report.summary.replay_complete_signal_days_current_context, 1)
  } finally {
    close()
  }
})

test('opbLedgerReport: v3 dispatches to l4_opb_arm_replay_v2 without hitting v1 lag or 500-row cap', async () => {
  const { paper, learning, env, close } = createOpbSqliteEnv()
  try {
    const ctxV3 = hex('6')
    const arms = [
      { id: 'base', digest: hex('a') },
      { id: 'ridge', digest: hex('b') },
      { id: 'risk_tilt', digest: hex('c') },
      { id: 'alpha_tilt', digest: hex('d') },
    ]
    insertPlan(paper, {
      plan_id: 'plan-2026-12-09',
      signal_date: '2026-12-09',
      schema_version: 'l4-opb-selection-arms-v3',
      context_identity: ctxV3,
    })
    // Stale v1 row from 11/26 must NOT pollute v3 lag.
    insertReplayV1(learning, {
      context_identity: hex('1'),
      signal_date: '2026-11-26',
      known_date: '2026-11-27',
      arm_id: 'base',
      arm_digest: hex('a'),
    })
    // Seed 30 distinct signal days (2026-11-09..2026-12-08) x 4 arms x 5 offsets = 600 rows (> legacy 500 cap) in v2.
    const baseMs = Date.parse('2026-11-08T00:00:00Z')
    for (let d = 1; d <= 30; d += 1) {
      const sig = new Date(baseMs + d * 86_400_000).toISOString().slice(0, 10)
      const known = d === 30 ? '2026-12-09' : new Date(baseMs + (d + 1) * 86_400_000).toISOString().slice(0, 10)
      for (const arm of arms) {
        for (let offset = 1; offset <= 5; offset += 1) {
          insertReplayV2(learning, {
            context_identity: ctxV3,
            signal_date: sig,
            known_date: known,
            arm_id: arm.id,
            arm_digest: arm.digest,
            session_offset: offset,
          })
        }
      }
    }

    // 2026-12-10 16:30 TW -> closure done 12/10, expected_known_date = 2026-12-09 -> lag 0.
    const report = await opbLedgerReport(env, Date.parse('2026-12-10T08:30:00Z'))
    assert.equal(report.summary.replay_table, 'v2')
    assert.equal(report.summary.ledger_last_known_date, '2026-12-09')
    assert.equal(report.summary.lag_trading_days, 0)
    assert.equal(report.summary.current_context_rows, 600)
    assert.equal(report.summary.current_context_signal_days, 30)
    assert.equal(report.summary.current_context_rows_capped, false)
    assert.equal(report.summary.current_context_last_known_date, '2026-12-09')
    assert.equal(report.summary.current_context_lag_trading_days, 0)
  } finally {
    close()
  }
})

test('opbLedgerReport: v1 plan with non-empty replay reports rows > 0 and signal_days = null (not false 0)', async () => {
  const { paper, learning, env, close } = createOpbSqliteEnv()
  try {
    const ctxV2 = hex('2')
    insertPlan(paper, {
      plan_id: 'plan-2026-11-26',
      signal_date: '2026-11-26',
      schema_version: 'l4-opb-relative-arms-v2',
      context_identity: ctxV2,
    })
    for (const [arm, digest] of [['base', hex('a')], ['diversified_alpha', hex('b')]] as const) {
      insertReplayV1(learning, {
        context_identity: ctxV2,
        signal_date: '2026-11-25',
        known_date: '2026-11-26',
        arm_id: arm,
        arm_digest: digest,
      })
    }
    const report = await opbLedgerReport(env, Date.parse('2026-11-27T08:30:00Z'))
    assert.equal(report.summary.replay_table, 'v1')
    assert.equal(report.summary.current_context_rows, 2)
    assert.equal(report.summary.current_context_signal_days, null)
    assert.equal(report.summary.current_context_last_known_date, '2026-11-26')
    assert.equal(report.summary.current_context_lag_trading_days, 0)
  } finally {
    close()
  }
})

test('EXPLAIN QUERY PLAN: /v1/opb and /v1/opb/ledger v2/v1 queries use index SEARCH with zero SCAN and zero TEMP B-TREE', () => {
  const { learning, close } = createOpbSqliteEnv()
  try {
    const checks: Array<{ name: string; sql: string; args: unknown[]; expectSearch: RegExp }> = [
      {
        name: 'REPLAY_V2_SQL',
        sql: REPLAY_V2_SQL,
        args: [hex('3'), '2026-11-10'],
        expectSearch: /\bSEARCH\s+l4_opb_arm_replay_v2\s+USING\s+INDEX\s+sqlite_autoindex_l4_opb_arm_replay_v2_1\b/i,
      },
      {
        name: 'REPLAY_V1_SQL',
        sql: REPLAY_V1_SQL,
        args: [hex('2'), '2026-11-10'],
        expectSearch: /\bSEARCH\s+l4_opb_arm_replay_v1\s+USING\s+INDEX\s+sqlite_autoindex_l4_opb_arm_replay_v1_1\b/i,
      },
      {
        name: 'LEDGER_TAIL_V2_SQL',
        sql: LEDGER_TAIL_V2_SQL,
        args: [LEDGER_TAIL_ROWS_V2],
        expectSearch: /\bSEARCH\s+l4_opb_arm_replay_v2\s+USING\s+INTEGER\s+PRIMARY\s+KEY\b/i,
      },
      {
        name: 'LEDGER_CONTEXT_DAYS_V2_SQL',
        sql: LEDGER_CONTEXT_DAYS_V2_SQL,
        args: [hex('3'), LEDGER_CONTEXT_DAY_CAP_V2],
        expectSearch: /\bSEARCH\s+l4_opb_arm_replay_v2\s+USING\s+COVERING\s+INDEX\s+sqlite_autoindex_l4_opb_arm_replay_v2_1\b/i,
      },
      {
        name: 'LEDGER_CONTEXT_LAST_V2_SQL',
        sql: LEDGER_CONTEXT_LAST_V2_SQL,
        args: [hex('3')],
        expectSearch: /\bSEARCH\s+l4_opb_arm_replay_v2\s+USING\s+COVERING\s+INDEX\s+idx_l4_opb_arm_replay_v2_known\b/i,
      },
      {
        name: 'REPLAY_V3_SQL',
        sql: REPLAY_V3_SQL,
        args: [hex('8'), '2026-11-10'],
        expectSearch: /\bSEARCH\s+l4_opb_arm_replay_v3\s+USING\s+INDEX\s+sqlite_autoindex_l4_opb_arm_replay_v3_1\b/i,
      },
      {
        name: 'LEDGER_TAIL_V3_SQL',
        sql: LEDGER_TAIL_V3_SQL,
        args: [LEDGER_TAIL_ROWS_V3],
        expectSearch: /\bSEARCH\s+l4_opb_arm_replay_v3\s+USING\s+INTEGER\s+PRIMARY\s+KEY\b/i,
      },
      {
        name: 'LEDGER_CONTEXT_DAYS_V3_SQL',
        sql: LEDGER_CONTEXT_DAYS_V3_SQL,
        args: [hex('8'), LEDGER_CONTEXT_DAY_CAP_V3],
        expectSearch: /\bSEARCH\s+l4_opb_arm_replay_v3\s+USING\s+COVERING\s+INDEX\s+sqlite_autoindex_l4_opb_arm_replay_v3_1\b/i,
      },
      {
        name: 'LEDGER_CONTEXT_LAST_V3_SQL',
        sql: LEDGER_CONTEXT_LAST_V3_SQL,
        args: [hex('8')],
        expectSearch: /\bSEARCH\s+l4_opb_arm_replay_v3\s+USING\s+COVERING\s+INDEX\s+idx_l4_opb_arm_replay_v3_known\b/i,
      },
    ]

    for (const check of checks) {
      const plan = learning.prepare(`EXPLAIN QUERY PLAN ${check.sql}`)
        .all(...(check.args as any[]))
        .map((row: any) => String(row.detail))
      assert.ok(plan.length > 0, `${check.name} EXPLAIN must return at least one step`)
      assert.ok(
        plan.some((line) => check.expectSearch.test(line)),
        `${check.name} expected indexed SEARCH, got: ${JSON.stringify(plan)}`,
      )
      assert.ok(
        plan.every((line) => !/\bSCAN\b/i.test(line)),
        `${check.name} must never SCAN, got: ${JSON.stringify(plan)}`,
      )
      assert.ok(
        plan.every((line) => !/\bUSE\s+TEMP\s+B-TREE\b/i.test(line)),
        `${check.name} must never USE TEMP B-TREE, got: ${JSON.stringify(plan)}`,
      )
    }
  } finally {
    close()
  }
})

test('opbReport and opbLedgerReport: execution-aware v3 reward routes to l4_opb_arm_replay_v3 and ignores v2', async () => {
  const { paper, learning, env, close } = createOpbSqliteEnv()
  try {
    const ctxExec = hex('8')
    insertPlan(paper, {
      plan_id: 'plan-2026-12-17',
      signal_date: '2026-12-17',
      schema_version: 'l4-opb-selection-arms-v3',
      reward: L4_OPB_V3_REWARD_EXEC_AWARE,
      context_identity: ctxExec,
      arm_id: 'ra2_eref',
    })
    // Seed a v2 row under the same context to prove v3 exec-aware ignores v2.
    insertReplayV2(learning, {
      context_identity: ctxExec,
      signal_date: '2026-12-10',
      known_date: '2026-12-11',
      arm_id: 'base',
      arm_digest: hex('a'),
      session_offset: 1,
    })
    // Seed v3 rows across 11 session offsets (H = maxHold + 1 = 11).
    for (let offset = 1; offset <= 11; offset += 1) {
      const known = `2026-12-${String(5 + offset).padStart(2, '0')}`
      insertReplayV3(learning, {
        context_identity: ctxExec,
        signal_date: '2026-12-04',
        known_date: known,
        arm_id: 'ra2_eref',
        arm_digest: hex('e'),
        session_offset: offset,
        exit_window: 11,
        exec_identical: 0,
      })
    }

    const report = await opbReport(env, Date.parse('2026-12-18T01:00:00Z'), 30)
    assert.equal(report.summary.replay_table, 'v3')
    assert.equal(report.summary.replay_rows_current_context, 11)
    assert.equal(report.summary.replay_signal_days_current_context, 1)
    assert.equal(report.summary.replay_complete_signal_days_current_context, 1)
    assert.equal(report.summary.replay_last_signal_date, '2026-12-04')
    assert.equal(report.summary.replay_last_known_date, '2026-12-16')
    assert.equal(report.replay[0].exit_window, 11)
    assert.equal(report.replay[0].arm_exec_exposure, 0.6)

    const ledger = await opbLedgerReport(env, Date.parse('2026-12-17T08:30:00Z'))
    assert.equal(ledger.summary.replay_table, 'v3')
    assert.equal(ledger.summary.current_context_rows, 11)
    assert.equal(ledger.summary.current_context_signal_days, 1)
    assert.equal(ledger.summary.current_context_last_known_date, '2026-12-16')
    assert.equal(ledger.summary.current_context_lag_trading_days, 0)
  } finally {
    close()
  }
})
