import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import { DatabaseSync, type SQLInputValue } from 'node:sqlite'
import { test } from 'node:test'
import {
  STRATEGY_DECISION_GRID_REPAIR_PLAN_SQL,
  STRATEGY_DECISION_GRID_REPAIR_SYMBOLS_PER_STATEMENT,
  materializeStrategyDecisionLogChunk,
  projectCanonicalStrategyDecisionRows,
  repairHistoricalStrategyDecisionGrid,
  seedDefaultStrategySpecRegistry,
  strategyDecisionGridRepairUpsertSelectSql,
  strategyDecisionGridRepairUpsertSql,
  verifyOrRepairCanonicalStrategyDecisionGrid,
} from './strategyLearning'
import type { StrategySpec } from './strategySpec'

const PARITY_SQL_PATTERN = /FROM strategy_label_matrix_v4 m\s+LEFT JOIN strategy_decision_log d/
const UPSERT_SQL_PATTERN = /INSERT INTO strategy_decision_log/

function loadLearningSchema(db: DatabaseSync, includeIndexes = false): void {
  const schema = readFileSync('domain-schemas/learning.sql', 'utf8')
  const tables = [
    'strategy_decision_log',
    'strategy_label_matrix_runs_v4',
    'strategy_label_matrix_v4',
    'selection_reference_snapshots_v1',
  ]
  for (const table of tables) {
    const ddl = schema.match(new RegExp(`CREATE TABLE IF NOT EXISTS ${table} \\([\\s\\S]*?\\n\\);`))
    assert.ok(ddl, `missing DDL for ${table}`)
    db.exec(ddl[0])
    if (includeIndexes) {
      const indexes = [
        ...schema.matchAll(
          new RegExp(`CREATE(?: UNIQUE)? INDEX IF NOT EXISTS \\S+\\s+ON ${table}\\([\\s\\S]*?;`, 'g'),
        ),
      ]
      for (const index of indexes) db.exec(index[0])
    }
  }
}

function createFixture(options: {
  date?: string
  producerRunId?: string
  symbols?: Array<{ symbol: string; name: string | null }>
  strategies?: Array<{ id: string; version: string }>
  includeIndexes?: boolean
  onPrepare?: (sql: string) => void
  onBind?: (sql: string, values: SQLInputValue[]) => void
} = {}) {
  const date = options.date ?? '2026-12-01'
  const producerRunId = options.producerRunId ?? 'run-canonical-1'
  const symbols = options.symbols ?? [
    { symbol: '2317', name: '  Hon Hai  ' },
    { symbol: '2330', name: '' },
  ]
  const strategies = options.strategies ?? [
    { id: 's1', version: 'v1' },
    { id: 's2', version: 'v1' },
  ]
  const db = new DatabaseSync(':memory:')
  loadLearningSchema(db, options.includeIndexes ?? false)

  const expectedCells = symbols.length * strategies.length
  db.prepare(`
    INSERT INTO strategy_label_matrix_runs_v4(
      producer_run_id, signal_date, status, reference_candidate_count, strategy_count,
      expected_cell_count, persisted_cell_count, strategy_registry_checksum,
      labeler_version, reference_contract_version
    ) VALUES (?, ?, 'ready', ?, ?, ?, ?, 'registry', 'labels', 'reference')
  `).run(producerRunId, date, symbols.length, strategies.length, expectedCells, expectedCells)

  const insertRef = db.prepare(`
    INSERT INTO selection_reference_snapshots_v1(
      signal_date, symbol, producer_run_id, name, hard_gate_passed, hard_gate_reason,
      feature_available, strategy_labeled, strategy_selected, selection_stage,
      strategy_registry_checksum, feature_contract_version, strategy_matrix_status
    ) VALUES (?, ?, ?, ?, 1, 'ok', 1, 1, 1, 'L3', 'registry', 'features', 'ready')
  `)
  const insertMatrix = db.prepare(`
    INSERT INTO strategy_label_matrix_v4(
      signal_date, symbol, producer_run_id, strategy_id, strategy_version,
      strategy_status, alpha_bucket, family_id, production_owner, strategy_hit,
      evaluable, evaluability_status, weak_label, affinity, match_strength,
      position_weight, overlap, labeler_version, strategy_registry_checksum,
      reference_contract_version
    ) VALUES (?, ?, ?, ?, ?, 'active', 'trend', 'trend', 1, 1, 1, 'EVALUABLE', 1, 0.5, 0.42, 0.1, 0, 'labels', 'registry', 'reference')
  `)
  for (const item of symbols) {
    insertRef.run(date, item.symbol, producerRunId, item.name)
    for (const strat of strategies) {
      insertMatrix.run(date, item.symbol, producerRunId, strat.id, strat.version)
    }
  }

  const preparedSql: string[] = []
  const adapter = {
    prepare(sql: string) {
      preparedSql.push(sql)
      options.onPrepare?.(sql)
      let args: SQLInputValue[] = []
      const stmt = {
        bind(...values: SQLInputValue[]) {
          options.onBind?.(sql, values)
          args = values
          return stmt
        },
        async first() {
          return db.prepare(sql).get(...args) ?? null
        },
        async all() {
          return { results: db.prepare(sql).all(...args) }
        },
        async run() {
          return { meta: { changes: Number(db.prepare(sql).run(...args).changes) } }
        },
      }
      return stmt
    },
  }

  const seedPaginatedDecisionLog = () => {
    const sourceRows = db.prepare(`
      SELECT symbol, strategy_id, strategy_version, strategy_status, alpha_bucket,
             evaluable, evaluability_status, unavailable_reason,
             strategy_hit, match_strength, labeler_version,
             strategy_registry_checksum, reference_contract_version
        FROM strategy_label_matrix_v4
       WHERE signal_date=? AND producer_run_id=?
       ORDER BY symbol, strategy_id, strategy_version
    `).all(date, producerRunId) as any[]
    const specs = strategies.map((strat) => ({
      id: strat.id,
      version: strat.version,
    })) as StrategySpec[]
    const candidates = symbols.map((item) => ({
      symbol: item.symbol,
      name: (item.name ?? '').trim() || null,
      raw_signals: null,
    }))
    const rows = projectCanonicalStrategyDecisionRows(date, producerRunId, candidates, specs, sourceRows)
    const insertLog = db.prepare(`
      INSERT INTO strategy_decision_log (
        decision_id, date, symbol, name, strategy_id, strategy_version,
        strategy_status, alpha_bucket, evaluable, evaluability_status,
        unavailable_reason, evaluation_contract_version, matched, match_score,
        reason_code, context_json, evidence_json, created_at, context_id, evidence_artifact_id
      ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    `)
    for (const row of rows) {
      insertLog.run(
        row.decision_id,
        row.date,
        row.symbol,
        row.name,
        row.strategy_id,
        row.strategy_version,
        row.strategy_status,
        row.alpha_bucket,
        row.evaluable,
        row.evaluability_status,
        row.unavailable_reason,
        row.evaluation_contract_version,
        row.matched,
        row.match_score,
        row.reason_code,
        row.context_json,
        row.evidence_json,
        row.created_at,
        `strategy-context:${row.date}:${row.symbol}:abc123`,
        `artifact-${row.date}-${row.symbol}`,
      )
    }
  }

  const totalChanges = () => Number((db.prepare('SELECT total_changes() AS changes').get() as any)?.changes ?? 0)
  const parityCount = () => preparedSql.filter((sql) => PARITY_SQL_PATTERN.test(sql)).length
  const upsertCount = () => preparedSql.filter((sql) => UPSERT_SQL_PATTERN.test(sql)).length

  return {
    db,
    date,
    producerRunId,
    adapter: adapter as unknown as D1Database,
    preparedSql,
    seedPaginatedDecisionLog,
    totalChanges,
    parityCount,
    upsertCount,
  }
}

test('valid paginated grid passes verifyOrRepair with zero writes, preserved R2 pointers, and 1 parity query (also confirms Q1 name normalization)', async () => {
  const f = createFixture()
  try {
    f.seedPaginatedDecisionLog()
    const rowsBefore = f.db.prepare(
      'SELECT decision_id, symbol, name, context_id, evidence_artifact_id FROM strategy_decision_log ORDER BY symbol, strategy_id',
    ).all()
    const changesBefore = f.totalChanges()

    const result = await verifyOrRepairCanonicalStrategyDecisionGrid(f.adapter, {
      date: f.date,
      canonicalProducerRunId: f.producerRunId,
    })

    assert.equal(result.repaired, false)
    assert.equal(result.repair, undefined)
    assert.equal(result.parity.expectedRows, 4)
    assert.equal(result.parity.decisionRows, 4)
    assert.equal(result.parity.mismatchRows, 0)
    assert.equal(f.totalChanges() - changesBefore, 0)
    assert.equal(f.upsertCount(), 0)
    assert.equal(f.parityCount(), 1)

    const rowsAfter = f.db.prepare(
      'SELECT decision_id, symbol, name, context_id, evidence_artifact_id FROM strategy_decision_log ORDER BY symbol, strategy_id',
    ).all()
    assert.deepEqual(rowsAfter, rowsBefore)
    assert.ok(rowsAfter.every((row: any) => String(row.decision_id).startsWith('canonical-matrix-projection:')))
    assert.ok(rowsAfter.every((row: any) => String(row.context_id).startsWith('strategy-context:')))
    assert.ok(rowsAfter.every((row: any) => String(row.evidence_artifact_id).startsWith('artifact-')))
  } finally {
    f.db.close()
  }
})

test('Q1 end-to-end: materializeStrategyDecisionLogChunk output passes verifyOrRepair with zero writes even when r.name has whitespace or empty string', async () => {
  const schema = readFileSync('domain-schemas/learning.sql', 'utf8')
  const db = new DatabaseSync(':memory:')
  db.exec(schema)
  const date = '2026-12-01'
  const producerRunId = 'run-q1-1'
  const preparedSql: string[] = []
  const adapter = {
    prepare(sql: string) {
      preparedSql.push(sql)
      let args: SQLInputValue[] = []
      const stmt = {
        bind(...values: SQLInputValue[]) { args = values; return stmt },
        async first() { return db.prepare(sql).get(...args) ?? null },
        async all() { return { results: db.prepare(sql).all(...args), success: true, meta: {} } },
        async run() { return { success: true, meta: { changes: Number(db.prepare(sql).run(...args).changes) } } },
      }
      return stmt
    },
    async batch(list: any[]) {
      const out = []
      for (const item of list) out.push(await item.run())
      return out
    },
    async exec(sql: string) {
      db.exec(sql)
      return { count: 1, duration: 0 }
    },
  } as unknown as D1Database

  try {
    await seedDefaultStrategySpecRegistry(adapter)
    const activeSpecs = db.prepare(
      "SELECT strategy_id, version, status, alpha_bucket, family_id FROM strategy_spec_registry WHERE status <> 'retired' ORDER BY strategy_id, version",
    ).all() as Array<{ strategy_id: string; version: string; status: string; alpha_bucket: string; family_id: string }>
    assert.ok(activeSpecs.length > 0)

    const symbols = [
      { symbol: '2317', name: '  Hon Hai  ' },
      { symbol: '2330', name: '' },
    ]
    const expectedCells = symbols.length * activeSpecs.length
    db.prepare(`
      INSERT INTO strategy_label_matrix_runs_v4(
        producer_run_id, signal_date, status, reference_candidate_count, strategy_count,
        expected_cell_count, persisted_cell_count, strategy_registry_checksum,
        labeler_version, reference_contract_version
      ) VALUES (?, ?, 'ready', ?, ?, ?, ?, 'registry', 'labels', 'reference')
    `).run(producerRunId, date, symbols.length, activeSpecs.length, expectedCells, expectedCells)
    const insertRef = db.prepare(`
      INSERT INTO selection_reference_snapshots_v1(
        signal_date, symbol, producer_run_id, name, hard_gate_passed, hard_gate_reason,
        feature_available, strategy_labeled, strategy_selected, selection_stage,
        strategy_registry_checksum, feature_contract_version, strategy_matrix_status
      ) VALUES (?, ?, ?, ?, 1, 'ok', 1, 1, 1, 'L3', 'registry', 'features', 'ready')
    `)
    const insertMatrix = db.prepare(`
      INSERT INTO strategy_label_matrix_v4(
        signal_date, symbol, producer_run_id, strategy_id, strategy_version,
        strategy_status, alpha_bucket, family_id, production_owner, strategy_hit,
        evaluable, evaluability_status, weak_label, affinity, match_strength,
        position_weight, overlap, labeler_version, strategy_registry_checksum,
        reference_contract_version
      ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, 1, 1, 1, 'EVALUABLE', 1, 0.5, 0.35, 0.1, 0, 'labels', 'registry', 'reference')
    `)
    for (const item of symbols) {
      insertRef.run(date, item.symbol, producerRunId, item.name)
      for (const spec of activeSpecs) {
        insertMatrix.run(date, item.symbol, producerRunId, spec.strategy_id, spec.version, spec.status, spec.alpha_bucket, spec.family_id)
      }
    }

    const chunk = await materializeStrategyDecisionLogChunk(adapter, {
      date,
      afterSymbol: '',
      limit: 50,
      candidateReferenceDb: adapter,
      canonicalProducerRunId: producerRunId,
      dryRun: false,
    })
    assert.equal(chunk.persisted_rows, expectedCells)
    assert.equal(chunk.has_more, false)

    // Verify paginated names actually differ from raw r.name ('  Hon Hai  ' -> 'Hon Hai', '' -> null).
    const names = db.prepare(
      'SELECT DISTINCT symbol, name FROM strategy_decision_log ORDER BY symbol',
    ).all() as Array<{ symbol: string; name: string | null }>
    assert.deepEqual(names.map((r) => ({ symbol: r.symbol, name: r.name })), [
      { symbol: '2317', name: 'Hon Hai' },
      { symbol: '2330', name: null },
    ])

    preparedSql.length = 0
    const changesBefore = Number((db.prepare('SELECT total_changes() AS changes').get() as any)?.changes ?? 0)
    const verify = await verifyOrRepairCanonicalStrategyDecisionGrid(adapter, {
      date,
      canonicalProducerRunId: producerRunId,
    })
    const changesAfter = Number((db.prepare('SELECT total_changes() AS changes').get() as any)?.changes ?? 0)
    assert.equal(verify.repaired, false)
    assert.equal(verify.parity.expectedRows, expectedCells)
    assert.equal(verify.parity.mismatchRows, 0)
    assert.equal(changesAfter - changesBefore, 0)
    assert.equal(preparedSql.filter((sql) => UPSERT_SQL_PATTERN.test(sql)).length, 0)
    assert.equal(preparedSql.filter((sql) => PARITY_SQL_PATTERN.test(sql)).length, 1)
  } finally {
    db.close()
  }
})

test('missing row or mismatched match_score triggers repair and executes 2 parity queries (before and after repair)', async () => {
  for (const mutation of [
    {
      label: 'missing row',
      sql: "DELETE FROM strategy_decision_log WHERE symbol='2330' AND strategy_id='s1'",
    },
    {
      label: 'mismatched match_score',
      sql: "UPDATE strategy_decision_log SET match_score=0.99 WHERE symbol='2330' AND strategy_id='s1'",
    },
  ]) {
    const f = createFixture()
    try {
      f.seedPaginatedDecisionLog()
      f.db.exec(mutation.sql)

      const result = await verifyOrRepairCanonicalStrategyDecisionGrid(f.adapter, {
        date: f.date,
        canonicalProducerRunId: f.producerRunId,
      })

      assert.equal(result.repaired, true, mutation.label)
      assert.ok(result.repair, mutation.label)
      assert.equal(result.parity.expectedRows, 4, mutation.label)
      assert.equal(result.parity.decisionRows, 4, mutation.label)
      assert.equal(result.parity.mismatchRows, 0, mutation.label)
      assert.equal(f.parityCount(), 2, mutation.label)
      assert.ok(f.upsertCount() >= 1, mutation.label)
      const restored = f.db.prepare(
        "SELECT match_score FROM strategy_decision_log WHERE symbol='2330' AND strategy_id='s1'",
      ).get() as any
      assert.equal(restored?.match_score, 0.42, mutation.label)
    } finally {
      f.db.close()
    }
  }
})

test('transient D1 overload during initial parity rethrows without invoking repair or writing rows', async () => {
  const f = createFixture({
    onPrepare(sql) {
      if (PARITY_SQL_PATTERN.test(sql)) {
        throw new Error('D1_ERROR: D1 DB is overloaded')
      }
    },
  })
  try {
    f.seedPaginatedDecisionLog()
    const changesBefore = f.totalChanges()

    await assert.rejects(
      verifyOrRepairCanonicalStrategyDecisionGrid(f.adapter, {
        date: f.date,
        canonicalProducerRunId: f.producerRunId,
      }),
      /D1_ERROR: D1 DB is overloaded/,
    )

    assert.equal(f.parityCount(), 1)
    assert.equal(f.upsertCount(), 0)
    assert.equal(f.totalChanges() - changesBefore, 0)
  } finally {
    f.db.close()
  }
})

test('overflow rows (stale strategy_version) are rejected on verifyOrRepair pass path without writing', async () => {
  const f = createFixture()
  try {
    f.seedPaginatedDecisionLog()
    f.db.prepare(`
      INSERT INTO strategy_decision_log (
        decision_id, date, symbol, name, strategy_id, strategy_version,
        strategy_status, alpha_bucket, evaluable, evaluability_status,
        unavailable_reason, evaluation_contract_version, matched, match_score,
        reason_code, context_json, evidence_json, created_at, context_id, evidence_artifact_id
      ) VALUES (
        'stale-v0-row', ?, '2330', NULL, 's1', 'v0',
        'retired', 'trend', 1, 'EVALUABLE',
        NULL, 'strategy-evaluation-v2', 1, 0.42,
        'strategy_spec_matched', '{}', '{}', CURRENT_TIMESTAMP, NULL, NULL
      )
    `).run(f.date)
    const changesBefore = f.totalChanges()

    await assert.rejects(
      verifyOrRepairCanonicalStrategyDecisionGrid(f.adapter, {
        date: f.date,
        canonicalProducerRunId: f.producerRunId,
      }),
      /historical_strategy_decision_grid_overflow:2026-12-01:5\/4/,
    )

    assert.equal(f.parityCount(), 1)
    assert.equal(f.upsertCount(), 0)
    assert.equal(f.totalChanges() - changesBefore, 0)
  } finally {
    f.db.close()
  }
})

test('repairHistoricalStrategyDecisionGrid segments 120 symbols into 3 upsert statements and writes 240 rows', async () => {
  assert.equal(STRATEGY_DECISION_GRID_REPAIR_SYMBOLS_PER_STATEMENT, 50)
  const symbols = Array.from({ length: 120 }, (_, index) => ({
    symbol: String(1100 + index),
    name: `Stock ${1100 + index}`,
  }))
  const f = createFixture({ symbols })
  try {
    const result = await repairHistoricalStrategyDecisionGrid(f.adapter, {
      date: f.date,
      canonicalProducerRunId: f.producerRunId,
    })

    assert.equal(f.upsertCount(), 3)
    assert.equal(f.parityCount(), 1)
    assert.equal(result.repairScope, 'full_grid')
    assert.equal(result.repairedSymbols, 120)
    assert.equal(result.persistedRows, 240)
    assert.equal(result.decisionRowsBefore, 0)
    assert.equal(result.decisionRowsAfter, 240)
    assert.equal(result.parity.expectedRows, 240)
    assert.equal(result.parity.matrixRows, 240)
    assert.equal(result.parity.decisionRows, 240)
    assert.equal(result.parity.mismatchRows, 0)
  } finally {
    f.db.close()
  }
})

test('repairHistoricalStrategyDecisionGrid throws canonical parity error when mismatch persists after repair', async () => {
  const f = createFixture()
  try {
    f.db.exec(`
      CREATE TRIGGER corrupt_match_score_after_insert
      AFTER INSERT ON strategy_decision_log
      BEGIN
        UPDATE strategy_decision_log SET match_score = 0.99 WHERE decision_id = NEW.decision_id;
      END;
    `)
    await assert.rejects(
      repairHistoricalStrategyDecisionGrid(f.adapter, {
        date: f.date,
        canonicalProducerRunId: f.producerRunId,
      }),
      { message: /^strategy_decision_canonical_parity_failed:2026-12-01:rows=4\/4\/4:evaluable=4\/4:mismatch=4$/ },
    )
  } finally {
    f.db.close()
  }
})

test('EXPLAIN QUERY PLAN on learning.sql schema has zero SCAN lines for symbol list, segmented upsert SELECT, parity, and overflow count', () => {
  const f = createFixture({ includeIndexes: true })
  try {
    const queries: Record<string, string> = {
      symbol_list: `
        SELECT json_group_array(symbol) AS symbols_json
          FROM selection_reference_snapshots_v1
         WHERE signal_date=? AND producer_run_id=? AND hard_gate_passed=1
      `,
      segmented_upsert_select: `
        SELECT
          'historical-matrix-projection:' || m.producer_run_id || ':' || m.symbol || ':' || m.strategy_id || ':' || m.strategy_version,
          m.signal_date, m.symbol, r.name, m.strategy_id, m.strategy_version,
          m.strategy_status, m.alpha_bucket, m.evaluable, m.evaluability_status,
          m.unavailable_reason, 'strategy-evaluation-v2',
          CASE WHEN m.evaluable=1 AND m.strategy_hit=1 THEN 1 ELSE 0 END,
          CASE WHEN m.evaluable=1 AND m.strategy_hit=1
            THEN MIN(1.0, MAX(0.0, COALESCE(m.match_strength, 0)))
            ELSE NULL END,
          CASE
            WHEN m.evaluable<>1 THEN 'strategy_spec_unavailable:' || COALESCE(m.unavailable_reason, m.evaluability_status)
            WHEN m.strategy_hit=1 THEN 'strategy_spec_matched'
            ELSE 'strategy_spec_no_match'
          END,
          json_object('signal_date', m.signal_date, 'symbol', m.symbol),
          json_object('producer_run_id', m.producer_run_id, 'labeler_version', m.labeler_version),
          CURRENT_TIMESTAMP, NULL, NULL
          FROM strategy_label_matrix_v4 m
          JOIN selection_reference_snapshots_v1 r
            ON r.signal_date=m.signal_date AND r.symbol=m.symbol
           AND r.producer_run_id=m.producer_run_id AND r.hard_gate_passed=1
         WHERE m.signal_date=? AND m.producer_run_id=?
           AND m.symbol BETWEEN ? AND ?
      `,
      parity: `
        SELECT COUNT(*) matrix_rows,
               SUM(CASE WHEN m.evaluable=1 THEN 1 ELSE 0 END) matrix_evaluable_rows,
               SUM(CASE WHEN d.decision_id IS NOT NULL THEN 1 ELSE 0 END) decision_rows,
               SUM(CASE WHEN d.evaluable=1 THEN 1 ELSE 0 END) decision_evaluable_rows,
               SUM(CASE WHEN
                 d.decision_id IS NULL
                 OR d.strategy_status<>m.strategy_status
                 OR d.alpha_bucket<>m.alpha_bucket
                 OR d.evaluable<>m.evaluable
                 OR COALESCE(d.evaluability_status, '')<>COALESCE(m.evaluability_status, '')
                 OR COALESCE(d.unavailable_reason, '')<>COALESCE(m.unavailable_reason, '')
                 OR d.matched<>CASE WHEN m.evaluable=1 AND m.strategy_hit=1 THEN 1 ELSE 0 END
                 OR CASE
                   WHEN m.evaluable=1 AND m.strategy_hit=1
                     THEN d.match_score IS NULL
                       OR ABS(d.match_score - MIN(1.0, MAX(0.0, COALESCE(m.match_strength, 0)))) > 0.000000001
                   ELSE d.match_score IS NOT NULL
                 END
                 OR d.reason_code<>CASE
                   WHEN m.evaluable<>1 THEN 'strategy_spec_unavailable:' || COALESCE(m.unavailable_reason, m.evaluability_status)
                   WHEN m.strategy_hit=1 THEN 'strategy_spec_matched'
                   ELSE 'strategy_spec_no_match'
                 END
                 OR d.evaluation_contract_version<>'strategy-evaluation-v2'
               THEN 1 ELSE 0 END) mismatch_rows
          FROM strategy_label_matrix_v4 m
          LEFT JOIN strategy_decision_log d
            ON d.date=m.signal_date AND d.symbol=m.symbol
           AND d.strategy_id=m.strategy_id AND d.strategy_version=m.strategy_version
         WHERE m.signal_date=? AND m.producer_run_id=?
      `,
      overflow_count: `
        SELECT COUNT(*) count
          FROM strategy_decision_log d
         WHERE d.date=?
           AND EXISTS (
             SELECT 1 FROM selection_reference_snapshots_v1 r
              WHERE r.signal_date=d.date AND r.symbol=d.symbol
                AND r.producer_run_id=? AND r.hard_gate_passed=1
           )
      `,
    }
    for (const [name, sql] of Object.entries(queries)) {
      const plan = f.db.prepare(`EXPLAIN QUERY PLAN ${sql}`).all() as Array<{ detail: string }>
      assert.ok(plan.length > 0, `${name} returned empty EXPLAIN plan`)
      const scanLines = plan.filter((row) => /^SCAN\b/i.test(String(row.detail).trim()))
      assert.equal(
        scanLines.length,
        0,
        `${name} had SCAN lines: ${plan.map((row) => row.detail).join(' | ')}`,
      )
      assert.ok(
        plan.every((row) => /^SEARCH\b/i.test(String(row.detail).trim())),
        `${name} expected SEARCH plan: ${plan.map((row) => row.detail).join(' | ')}`,
      )
    }
  } finally {
    f.db.close()
  }
})

test('verifyOrRepair with 1 missing row in 120-symbol grid repairs only the mismatched symbol and preserves unaffected rows pointers/timestamps', async () => {
  const symbols = Array.from({ length: 120 }, (_, index) => ({
    symbol: String(1100 + index),
    name: `Stock ${1100 + index}`,
  }))
  const f = createFixture({ symbols })
  try {
    f.seedPaginatedDecisionLog()
    const snapshotBefore = f.db.prepare(
      'SELECT symbol, strategy_id, strategy_version, decision_id, context_id, evidence_artifact_id, created_at FROM strategy_decision_log ORDER BY symbol, strategy_id, strategy_version',
    ).all() as Array<Record<string, unknown>>
    assert.equal(snapshotBefore.length, 240)

    const targetSymbol = symbols[60].symbol
    f.db.prepare("DELETE FROM strategy_decision_log WHERE symbol=? AND strategy_id='s1'").run(targetSymbol)

    const result = await verifyOrRepairCanonicalStrategyDecisionGrid(f.adapter, {
      date: f.date,
      canonicalProducerRunId: f.producerRunId,
    })

    assert.equal(result.repaired, true)
    assert.ok(result.repair)
    assert.equal(result.repair.repairScope, 'mismatched_symbols')
    assert.equal(result.repair.repairedSymbols, 1)
    assert.equal(f.upsertCount(), 1)
    assert.equal(result.repair.persistedRows, 2)
    assert.equal(result.parity.mismatchRows, 0)
    assert.equal(f.parityCount(), 2)

    const snapshotAfter = f.db.prepare(
      'SELECT symbol, strategy_id, strategy_version, decision_id, context_id, evidence_artifact_id, created_at FROM strategy_decision_log ORDER BY symbol, strategy_id, strategy_version',
    ).all() as Array<Record<string, unknown>>
    assert.equal(snapshotAfter.length, 240)

    const unaffectedBefore = snapshotBefore.filter((row) => row.symbol !== targetSymbol)
    const unaffectedAfter = snapshotAfter.filter((row) => row.symbol !== targetSymbol)
    assert.equal(unaffectedAfter.length, 238)
    assert.deepEqual(unaffectedAfter, unaffectedBefore)
    assert.ok(unaffectedAfter.every((row) => String(row.decision_id).startsWith('canonical-matrix-projection:')))
    assert.ok(unaffectedAfter.every((row) => String(row.context_id).startsWith('strategy-context:')))
    assert.ok(unaffectedAfter.every((row) => String(row.evidence_artifact_id).startsWith('artifact-')))

    const repairedRows = snapshotAfter.filter((row) => row.symbol === targetSymbol)
    assert.equal(repairedRows.length, 2)
    assert.ok(repairedRows.every((row) => String(row.decision_id).startsWith('historical-matrix-projection:')))
  } finally {
    f.db.close()
  }
})

test('verifyOrRepair with mismatches across distant segments repairs both symbols in 1 IN upsert and preserves other 236 rows', async () => {
  const symbols = Array.from({ length: 120 }, (_, index) => ({
    symbol: String(1100 + index),
    name: `Stock ${1100 + index}`,
  }))
  const f = createFixture({ symbols })
  try {
    f.seedPaginatedDecisionLog()
    const snapshotBefore = f.db.prepare(
      'SELECT symbol, strategy_id, strategy_version, decision_id, context_id, evidence_artifact_id, created_at FROM strategy_decision_log ORDER BY symbol, strategy_id, strategy_version',
    ).all() as Array<Record<string, unknown>>

    const targets = new Set([symbols[0].symbol, symbols[100].symbol])
    for (const symbol of targets) {
      f.db.prepare("UPDATE strategy_decision_log SET match_score=0.99 WHERE symbol=? AND strategy_id='s1'").run(symbol)
    }

    const result = await verifyOrRepairCanonicalStrategyDecisionGrid(f.adapter, {
      date: f.date,
      canonicalProducerRunId: f.producerRunId,
    })

    assert.equal(result.repaired, true)
    assert.ok(result.repair)
    assert.equal(result.repair.repairScope, 'mismatched_symbols')
    assert.equal(result.repair.repairedSymbols, 2)
    assert.equal(f.upsertCount(), 1)
    assert.equal(result.repair.persistedRows, 4)
    assert.equal(result.parity.mismatchRows, 0)

    const snapshotAfter = f.db.prepare(
      'SELECT symbol, strategy_id, strategy_version, decision_id, context_id, evidence_artifact_id, created_at FROM strategy_decision_log ORDER BY symbol, strategy_id, strategy_version',
    ).all() as Array<Record<string, unknown>>
    const unaffectedBefore = snapshotBefore.filter((row) => !targets.has(String(row.symbol)))
    const unaffectedAfter = snapshotAfter.filter((row) => !targets.has(String(row.symbol)))
    assert.equal(unaffectedAfter.length, 236)
    assert.deepEqual(unaffectedAfter, unaffectedBefore)
  } finally {
    f.db.close()
  }
})

test('verifyOrRepair with 60 mismatched symbols batches into 2 IN upserts with <= 100 bind parameters per statement', async () => {
  const symbols = Array.from({ length: 120 }, (_, index) => ({
    symbol: String(1100 + index),
    name: `Stock ${1100 + index}`,
  }))
  let maxBindParams = 0
  const bindCounts: number[] = []
  const f = createFixture({
    symbols,
    onBind(_sql, values) {
      bindCounts.push(values.length)
      if (values.length > maxBindParams) maxBindParams = values.length
    },
  })
  try {
    f.seedPaginatedDecisionLog()
    const snapshotBefore = f.db.prepare(
      'SELECT symbol, strategy_id, strategy_version, decision_id, context_id, evidence_artifact_id, created_at FROM strategy_decision_log ORDER BY symbol, strategy_id, strategy_version',
    ).all() as Array<Record<string, unknown>>

    const targets = new Set(symbols.slice(0, 60).map((item) => item.symbol))
    for (const symbol of targets) {
      f.db.prepare("UPDATE strategy_decision_log SET match_score=0.99 WHERE symbol=? AND strategy_id='s1'").run(symbol)
    }

    const result = await verifyOrRepairCanonicalStrategyDecisionGrid(f.adapter, {
      date: f.date,
      canonicalProducerRunId: f.producerRunId,
    })

    assert.equal(result.repaired, true)
    assert.ok(result.repair)
    assert.equal(result.repair.repairScope, 'mismatched_symbols')
    assert.equal(result.repair.repairedSymbols, 60)
    assert.equal(f.upsertCount(), 2)
    assert.equal(result.repair.persistedRows, 120)
    assert.equal(result.parity.mismatchRows, 0)
    assert.ok(bindCounts.length > 0)
    assert.ok(maxBindParams <= 100, `expected <= 100 bind params, got ${maxBindParams}`)
    assert.equal(maxBindParams, 52)

    const snapshotAfter = f.db.prepare(
      'SELECT symbol, strategy_id, strategy_version, decision_id, context_id, evidence_artifact_id, created_at FROM strategy_decision_log ORDER BY symbol, strategy_id, strategy_version',
    ).all() as Array<Record<string, unknown>>
    const unaffectedBefore = snapshotBefore.filter((row) => !targets.has(String(row.symbol)))
    const unaffectedAfter = snapshotAfter.filter((row) => !targets.has(String(row.symbol)))
    assert.equal(unaffectedAfter.length, 120)
    assert.deepEqual(unaffectedAfter, unaffectedBefore)
  } finally {
    f.db.close()
  }
})

test('incomplete matrix rejects before any upsert write with matrix count suffix and zero DB changes', async () => {
  const f = createFixture()
  try {
    f.seedPaginatedDecisionLog()
    f.db.exec("DELETE FROM strategy_label_matrix_v4 WHERE symbol='2330' AND strategy_id='s1'")
    const changesBefore = f.totalChanges()

    await assert.rejects(
      verifyOrRepairCanonicalStrategyDecisionGrid(f.adapter, {
        date: f.date,
        canonicalProducerRunId: f.producerRunId,
      }),
      { message: /^historical_strategy_decision_grid_incomplete:2026-12-01:matrix=3\/4$/ },
    )

    assert.equal(f.upsertCount(), 0)
    assert.equal(f.totalChanges() - changesBefore, 0)
  } finally {
    f.db.close()
  }
})

test('mismatched_symbols scope falls back to full_grid with warning when repair plan finds empty mismatch list', async () => {
  const f = createFixture()
  const warnings: unknown[][] = []
  const origWarn = console.warn
  console.warn = (...args: unknown[]) => {
    warnings.push(args)
  }
  try {
    f.seedPaginatedDecisionLog()
    const result = await repairHistoricalStrategyDecisionGrid(f.adapter, {
      date: f.date,
      canonicalProducerRunId: f.producerRunId,
      scope: 'mismatched_symbols',
    })
    assert.equal(result.repairScope, 'full_grid')
    assert.equal(result.repairedSymbols, 2)
    assert.equal(f.upsertCount(), 1)
    assert.equal(warnings.length, 1)
    assert.match(String(warnings[0][0]), /mismatched scope empty; falling back to full grid/)
  } finally {
    console.warn = origWarn
    f.db.close()
  }
})

test('EXPLAIN QUERY PLAN on exported production repair plan SQL and IN upsert SELECT has zero SCAN lines', () => {
  const f = createFixture({ includeIndexes: true })
  try {
    const queries: Record<string, string> = {
      repair_plan: STRATEGY_DECISION_GRID_REPAIR_PLAN_SQL,
      in_upsert_select: strategyDecisionGridRepairUpsertSelectSql({ kind: 'in', count: 3 }),
      in_upsert_full: strategyDecisionGridRepairUpsertSql({ kind: 'in', count: 3 }),
    }
    for (const [name, sql] of Object.entries(queries)) {
      const plan = f.db.prepare(`EXPLAIN QUERY PLAN ${sql}`).all() as Array<{ detail: string }>
      assert.ok(plan.length > 0, `${name} returned empty EXPLAIN plan`)
      const scanLines = plan.filter((row) => /^SCAN\b/i.test(String(row.detail).trim()))
      assert.equal(
        scanLines.length,
        0,
        `${name} had SCAN lines: ${plan.map((row) => row.detail).join(' | ')}`,
      )
      assert.ok(
        plan.some((row) => /^SEARCH\b/i.test(String(row.detail).trim())),
        `${name} expected SEARCH plan: ${plan.map((row) => row.detail).join(' | ')}`,
      )
    }
  } finally {
    f.db.close()
  }
})
