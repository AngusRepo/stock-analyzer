import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import { DatabaseSync } from 'node:sqlite'
import { test } from 'node:test'
import {
  SELECTION_REFERENCE_CONTRACT_VERSION,
  SELECTION_REFERENCE_LEGACY_MATURE_CONTRACT_VERSION,
  SELECTION_REFERENCE_MATURE_COMPATIBLE_CONTRACT_VERSIONS,
} from './selectionReferenceEvidence'
import { listStrategyRewardSourceRows, type StrategyRewardSourceRow } from './strategyLearning'
import { loadStrategyMarginalEdgeSource, type OutcomeCell } from './strategyMarginalEdgeV4'
import { StrategyOutcomeStream } from './strategyOutcomeStream'
import {
  STRATEGY_FORMAL_LABELER_LEGACY_VERSION,
  STRATEGY_FORMAL_LABELER_PRIOR_VERSION,
  STRATEGY_FORMAL_RECONSTRUCTION_LABELER_VERSION,
  STRATEGY_FORMAL_LABELER_VERSION,
  STRATEGY_FORMAL_LABELER_VERSIONS,
} from './strategySpec'

const read = (path: string) => readFileSync(new URL(path, import.meta.url), 'utf8')
const V4_REF = SELECTION_REFERENCE_CONTRACT_VERSION
const V3_REF = SELECTION_REFERENCE_LEGACY_MATURE_CONTRACT_VERSION
const LAB_V4 = STRATEGY_FORMAL_LABELER_VERSION
const LAB_V3 = STRATEGY_FORMAL_LABELER_PRIOR_VERSION
const LAB_V2 = STRATEGY_FORMAL_LABELER_LEGACY_VERSION
const LAB_PIT = STRATEGY_FORMAL_RECONSTRUCTION_LABELER_VERSION
const LABEL_SCHEMA = 'canonical-strategy-selection-label-v4'

type RecordedQuery = { sql: string; params: unknown[] }

function createD1(
  db: DatabaseSync,
  options: {
    log?: RecordedQuery[]
    failOnSql?: (sql: string) => Error | null
  } = {},
): D1Database {
  return {
    prepare(sql: string) {
      let params: unknown[] = []
      const statement = {
        bind(...values: unknown[]) {
          params = values
          return statement
        },
        async all() {
          options.log?.push({ sql, params: [...params] })
          const err = options.failOnSql?.(sql)
          if (err) throw err
          return { success: true, results: db.prepare(sql).all(...(params as never[])), meta: {} }
        },
        async first(column?: string) {
          options.log?.push({ sql, params: [...params] })
          const err = options.failOnSql?.(sql)
          if (err) throw err
          const row = db.prepare(sql).get(...(params as never[])) as Record<string, unknown> | undefined
          return row ? (column ? row[column] : row) : null
        },
        async run() {
          options.log?.push({ sql, params: [...params] })
          const err = options.failOnSql?.(sql)
          if (err) throw err
          return { success: true, meta: { changes: Number(db.prepare(sql).run(...(params as never[])).changes) } }
        },
      }
      return statement
    },
    async batch(statements: Array<{ run(): Promise<unknown> }>) {
      return Promise.all(statements.map((s) => s.run()))
    },
  } as unknown as D1Database
}

/** Strict SQLite bidirectional EXCEPT check on materialized row arrays. */
function assertBidirectionalExceptZero<T extends object>(
  db: DatabaseSync,
  oldRows: T[],
  newRows: T[],
  columns: ReadonlyArray<keyof T>,
  label: string,
): void {
  const colDefs = columns.map((_, idx) => `c${idx}`).join(', ')
  const placeholders = columns.map(() => '?').join(', ')
  db.exec('DROP TABLE IF EXISTS _parity_old; DROP TABLE IF EXISTS _parity_new;')
  db.exec(`CREATE TEMP TABLE _parity_old(${colDefs}); CREATE TEMP TABLE _parity_new(${colDefs});`)
  const insOld = db.prepare(`INSERT INTO _parity_old VALUES (${placeholders})`)
  const insNew = db.prepare(`INSERT INTO _parity_new VALUES (${placeholders})`)
  for (const row of oldRows) insOld.run(...columns.map((c) => (row[c] ?? null) as never))
  for (const row of newRows) insNew.run(...columns.map((c) => (row[c] ?? null) as never))
  const oldMinusNew = (db.prepare('SELECT COUNT(*) AS cnt FROM (SELECT * FROM _parity_old EXCEPT SELECT * FROM _parity_new)').get() as { cnt: number }).cnt
  const newMinusOld = (db.prepare('SELECT COUNT(*) AS cnt FROM (SELECT * FROM _parity_new EXCEPT SELECT * FROM _parity_old)').get() as { cnt: number }).cnt
  db.exec('DROP TABLE IF EXISTS _parity_old; DROP TABLE IF EXISTS _parity_new;')
  assert.equal(oldMinusNew, 0, `${label}: old EXCEPT new must be 0`)
  assert.equal(newMinusOld, 0, `${label}: new EXCEPT old must be 0`)
  assert.equal(newRows.length, oldRows.length, `${label}: row count must match`)
  assert.deepEqual(
    newRows.map((r) => ({ ...r })),
    oldRows.map((r) => ({ ...r })),
    `${label}: row order and column values must match exactly`,
  )
}

/** Exact pre-change F2 SQL (with mr JOIN and per-row EXISTS eligible_owner). */
function legacyMarginalEdgeRows(
  db: DatabaseSync,
  asOfDate: string,
  startDate: string,
  canonicalRunIds: Record<string, string>,
): OutcomeCell[] {
  const placeholders = STRATEGY_FORMAL_LABELER_VERSIONS.map(() => '?').join(',')
  const owners = Object.entries(canonicalRunIds)
    .filter(([signalDate, producerRunId]) => (
      signalDate >= startDate && signalDate <= asOfDate && producerRunId.trim().length > 0
    ))
    .sort(([left], [right]) => left.localeCompare(right))
  const out: OutcomeCell[] = []
  for (const [signalDate, producerRunId] of owners) {
    const rows = db.prepare(`
      SELECT m.signal_date, m.symbol, m.strategy_id, m.strategy_version,
             m.family_id, m.production_owner, m.strategy_hit,
             l.absolute_return_net, l.residual_return_net
        FROM strategy_label_matrix_v4 m
        JOIN strategy_label_matrix_runs_v4 mr
          ON mr.producer_run_id=m.producer_run_id
         AND mr.signal_date=m.signal_date
         AND mr.status='ready'
         AND mr.labeler_version IN (${placeholders})
         AND m.labeler_version=mr.labeler_version
        JOIN canonical_selection_labels_v4 l
          ON l.signal_date=m.signal_date
         AND l.symbol=m.symbol
         AND l.producer_run_id=m.producer_run_id
         AND l.label_schema_version='${LABEL_SCHEMA}'
       WHERE m.signal_date=?
         AND m.producer_run_id=?
         AND l.outcome_known_date <= ?
         AND m.strategy_status IN ('active', 'candidate')
         AND EXISTS (
           SELECT 1 FROM strategy_spec_registry eligible_owner
            WHERE eligible_owner.strategy_id=m.strategy_id
              AND eligible_owner.version=m.strategy_version
              AND eligible_owner.owner_type='strategy'
              AND eligible_owner.status IN ('active','candidate')
              AND eligible_owner.promotion_status <> 'retired'
              AND eligible_owner.variant_id NOT LIKE 's12_%'
         )
       ORDER BY m.symbol, m.strategy_id, m.strategy_version
    `).all(...STRATEGY_FORMAL_LABELER_VERSIONS, signalDate, producerRunId, asOfDate) as unknown as OutcomeCell[]
    out.push(...rows.map((r) => ({ ...r })))
  }
  return out
}

/** Exact pre-change F1 SQL (with EXISTS json_each(?) h). */
function legacyRewardSourceRows(
  db: DatabaseSync,
  options: { startDate?: string; endDate?: string; canonicalRunIds: Record<string, string> },
): StrategyRewardSourceRow[] {
  const contractPlaceholders = SELECTION_REFERENCE_MATURE_COMPATIBLE_CONTRACT_VERSIONS.map(() => '?').join(',')
  const labelerPlaceholders = STRATEGY_FORMAL_LABELER_VERSIONS.map(() => '?').join(',')
  const clauses = [
    'm.strategy_hit = 1',
    'm.evaluable = 1',
    `m.reference_contract_version IN (${contractPlaceholders})`,
    'm.reference_contract_version = r.feature_contract_version',
    `l.label_schema_version = '${LABEL_SCHEMA}'`,
    `m.labeler_version IN (${labelerPlaceholders})`,
    'r.strategy_labeler_version = m.labeler_version',
    "NOT EXISTS (SELECT 1 FROM strategy_evidence_gap_dispositions_v1 d WHERE d.signal_date=m.signal_date AND d.status='excluded_missing_source')",
    `EXISTS (
      SELECT 1 FROM strategy_label_matrix_runs_v4 mr
       WHERE mr.producer_run_id=m.producer_run_id AND mr.status='ready'
         AND mr.labeler_version=m.labeler_version
    )`,
    "EXISTS (SELECT 1 FROM json_each(?) h WHERE h.key=m.signal_date AND h.value=m.producer_run_id)",
  ]
  const binds: unknown[] = [
    ...SELECTION_REFERENCE_MATURE_COMPATIBLE_CONTRACT_VERSIONS,
    ...STRATEGY_FORMAL_LABELER_VERSIONS,
    JSON.stringify(options.canonicalRunIds),
  ]
  if (options.startDate) {
    clauses.push('m.signal_date >= ?')
    binds.push(options.startDate)
  }
  if (options.endDate) {
    clauses.push('m.signal_date <= ?', 'l.outcome_known_date IS NOT NULL', 'l.outcome_known_date <= ?')
    binds.push(options.endDate, options.endDate)
  }
  const rows = db.prepare(`
    SELECT m.signal_date date,
           m.symbol,
           m.strategy_id,
           m.strategy_version,
           m.strategy_status,
           m.alpha_bucket,
           r.market_segment,
           NULL alpha_context,
           l.absolute_return_net,
           l.residual_return_net,
           l.cross_section_rank,
           l.benchmark_scope
      FROM strategy_label_matrix_v4 m
      JOIN selection_reference_snapshots_v1 r
        ON r.signal_date = m.signal_date
       AND r.symbol = m.symbol
       AND r.producer_run_id = m.producer_run_id
      JOIN canonical_selection_labels_v4 l
        ON l.signal_date = m.signal_date
       AND l.symbol = m.symbol
       AND l.producer_run_id = m.producer_run_id
     WHERE ${clauses.join(' AND ')}
     ORDER BY m.signal_date, m.strategy_id, m.symbol, m.strategy_version
  `).all(...(binds as never[])) as unknown as StrategyRewardSourceRow[]
  return rows.map((r) => ({ ...r }))
}

function seedAdversarialFixture(): { db: DatabaseSync; heads: Record<string, string> } {
  const db = new DatabaseSync(':memory:')
  db.exec(read('../../domain-schemas/learning.sql'))

  // Registry: mix of eligible and every ineligible condition (s12_*, S12_*, retired promo, wrong owner_type, retired status)
  const insertSpec = db.prepare(`
    INSERT INTO strategy_spec_registry(
      strategy_id, version, name, status, owner_type, promotion_status, variant_id,
      alpha_bucket, family_id, thesis
    ) VALUES (?, ?, ?, ?, ?, ?, ?, 'trend', 'FAM1', 'thesis')
  `)
  const specs: Array<[string, string, string, string, string, string]> = [
    ['01_s12_lower', 'v1', 'active', 'strategy', 'production', 's12_legacy'],
    ['02_s12_upper', 'v1', 'active', 'strategy', 'production', 'S12_UPPER'],
    ['strat_a', 'v1', 'active', 'strategy', 'production', 'core_a'],
    ['strat_a', 'v2', 'candidate', 'strategy', 'candidate', 'core_a2'],
    ['strat_b', 'v1', 'candidate', 'strategy', 'shadow', 'core_b'],
    ['strat_promo_ret', 'v1', 'candidate', 'strategy', 'retired', 'core_ret'],
    ['strat_status_ret', 'v1', 'retired', 'strategy', 'candidate', 'core_sret'],
    ['strat_wrong_owner', 'v1', 'active', 'ml', 'production', 'core_ml'],
  ]
  for (const [sid, ver, status, ownerType, promo, variant] of specs) {
    insertSpec.run(sid, ver, sid, status, ownerType, promo, variant)
  }

  const insertRun = db.prepare(`
    INSERT INTO strategy_label_matrix_runs_v4(
      producer_run_id, signal_date, status, reference_candidate_count, strategy_count,
      expected_cell_count, persisted_cell_count, strategy_registry_checksum,
      labeler_version, reference_contract_version
    ) VALUES (?, ?, ?, 5, 9, 45, 45, 'chk1', ?, ?)
  `)
  const insertRef = db.prepare(`
    INSERT INTO selection_reference_snapshots_v1(
      signal_date, symbol, producer_run_id, stock_id, market_segment, sector,
      hard_gate_passed, hard_gate_reason, feature_available, strategy_labeled,
      strategy_selected, selection_stage, strategy_matrix_status,
      strategy_registry_checksum, feature_contract_version, strategy_labeler_version
    ) VALUES (?, ?, ?, ?, ?, 'semi', 1, 'ok', 1, 1, 0, 'scored', 'ready', 'chk1', ?, ?)
  `)
  const insertLabel = db.prepare(`
    INSERT INTO canonical_selection_labels_v4(
      signal_date, symbol, producer_run_id, label_schema_version,
      entry_date, exit_date, outcome_known_date,
      entry_raw_open, exit_raw_close, entry_adjustment_factor, exit_adjustment_factor,
      gross_return, transaction_cost_bps, absolute_return_net,
      benchmark_return_net, benchmark_scope, residual_return_net,
      cross_section_rank, adjustment_source, reference_contract_version
    ) VALUES (?, ?, ?, ?, ?, ?, ?, 100.0, 105.0, 1.0, 1.0, 0.05, 18, ?, 0.01, 'sector', ?, 0.8, 'finlab_adjusted', ?)
  `)
  const insertCell = db.prepare(`
    INSERT INTO strategy_label_matrix_v4(
      signal_date, symbol, producer_run_id, strategy_id, strategy_version,
      strategy_status, alpha_bucket, family_id, production_owner,
      strategy_hit, evaluable, weak_label, affinity, position_weight, overlap,
      labeler_version, strategy_registry_checksum, reference_contract_version
    ) VALUES (?, ?, ?, ?, ?, ?, 'trend', 'FAM1', 1, ?, ?, 0.1, 0.7, 0.1, 0, ?, 'chk1', ?)
  `)

  // Diverse dates & runs
  const runSpecs: Array<[string, string, string, string, string, string]> = [
    // date, runId, status, labeler, refContract, knownDate
    ['2026-12-01', 'run_c1', 'ready', LAB_V4, V4_REF, '2026-12-09'],
    ['2026-12-01', 'run_stale1', 'ready', LAB_V4, V4_REF, '2026-12-09'], // same-day stale run
    ['2026-12-02', 'run_c2', 'ready', LAB_V3, V4_REF, '2026-12-10'],
    ['2026-12-03', 'run_c3', 'ready', LAB_V2, V3_REF, '2026-12-11'],
    ['2026-12-04', 'run_c4', 'ready', LAB_PIT, V4_REF, '2026-12-12'], // exact asOfDate boundary
    ['2026-12-05', 'run_c5_writing', 'writing', LAB_V4, V4_REF, '2026-12-11'], // non-ready
    ['2026-12-06', 'run_c6_draft', 'ready', 'draft-v0', V4_REF, '2026-12-11'], // non-formal labeler
    ['2026-12-07', 'run_c7_gap', 'ready', LAB_V4, V4_REF, '2026-12-11'], // gap-disposed (excluded in F1, kept in F2)
    ['2026-12-08', 'run_c8_future', 'ready', LAB_V4, V4_REF, '2026-12-20'], // future outcome_known_date > asOfDate
  ]

  // Gap disposition on 2026-12-07
  db.prepare(`
    INSERT INTO strategy_evidence_gap_dispositions_v1(
      signal_date, status, reason, approval_ref, evidence_ref, evidence_sha256, approved_at
    ) VALUES ('2026-12-07', 'excluded_missing_source', 'missing', 'ref1', 'ev1', ?, '2026-12-07T00:00:00Z')
  `).run('a'.repeat(64))

  // Mixed-case symbols to stress binary keyset ordering + unregistered strategy to test EXISTS drop
  const symbols = ['0050', '2330', 'B100', 'a100', 'z999']
  const matrixStrategies: Array<[string, string, string]> = [
    ['00_s12_first', 'v1', 'active'], // unregistered, sorts #1
    ['01_s12_lower', 'v1', 'active'], // s12_legacy, sorts #2
    ['02_s12_upper', 'v1', 'active'], // S12_UPPER, sorts #3 -> page 1 (bound=3) has 0 eligible rows!
    ['strat_a', 'v1', 'active'],
    ['strat_a', 'v2', 'candidate'],
    ['strat_b', 'v1', 'candidate'],
    ['strat_promo_ret', 'v1', 'candidate'],
    ['strat_status_ret', 'v1', 'retired'],
    ['strat_wrong_owner', 'v1', 'active'],
  ]

  for (const [sdate, rid, status, lab, refc, known] of runSpecs) {
    const entryDate = new Date(Date.parse(`${sdate}T00:00:00Z`) + 86_400_000).toISOString().slice(0, 10)
    insertRun.run(rid, sdate, status, lab, refc)
    for (let si = 0; si < symbols.length; si++) {
      const sym = symbols[si]
      const isStale = rid.includes('stale')
      const absRet = (isStale ? 0.99 : 0.04) + si * 0.005
      const resRet = (isStale ? 0.88 : 0.02) + si * 0.003
      insertRef.run(sdate, sym, rid, 100 + si, si % 2 === 0 ? 'TWSE' : 'TPEX', refc, lab)
      insertLabel.run(sdate, sym, rid, LABEL_SCHEMA, entryDate, known, known, absRet, resRet, refc)
      // Also insert non-canonical schema row to confirm schema filter holds
      insertLabel.run(sdate, sym, rid, 'legacy-schema-v1', entryDate, known, known, -0.5, -0.5, refc)
      for (let ti = 0; ti < matrixStrategies.length; ti++) {
        const [sid, sver, mStatus] = matrixStrategies[ti]
        // Give one matrix row a mismatched labeler_version on z999 to verify m.labeler_version = mr.labeler_version
        const cellLab = (sym === 'z999' && sid === 'strat_b') ? LAB_V2 : lab
        const hit = (si + ti) % 2 === 0 ? 1 : 0
        const evaluable = (sym === 'B100' && sid === 'strat_a' && sver === 'v2') ? 0 : 1
        insertCell.run(sdate, sym, rid, sid, sver, mStatus, hit, evaluable, cellLab, refc)
      }
    }
  }

  const heads: Record<string, string> = {
    '2026-12-01': 'run_c1',
    '2026-12-02': 'run_c2',
    '2026-12-03': 'run_c3',
    '2026-12-04': 'run_c4',
    '2026-12-05': 'run_c5_writing',
    '2026-12-06': 'run_c6_draft',
    '2026-12-07': 'run_c7_gap',
    '2026-12-08': 'run_c8_future',
    '2026-12-09': 'run_missing_from_mr',
  }
  return { db, heads }
}

const F2_COLUMNS: ReadonlyArray<keyof OutcomeCell> = [
  'signal_date',
  'symbol',
  'strategy_id',
  'strategy_version',
  'family_id',
  'production_owner',
  'strategy_hit',
  'absolute_return_net',
  'residual_return_net',
]

const F1_COLUMNS: ReadonlyArray<keyof StrategyRewardSourceRow> = [
  'date',
  'symbol',
  'strategy_id',
  'strategy_version',
  'strategy_status',
  'alpha_bucket',
  'market_segment',
  'alpha_context',
  'absolute_return_net',
  'residual_return_net',
  'cross_section_rank',
  'benchmark_scope',
]

test('F2: loadStrategyMarginalEdgeSource matches legacy SQL with bidirectional EXCEPT=0 across page sizes, 0-eligible pages, and exact fingerprint', async () => {
  const { db, heads } = seedAdversarialFixture()
  try {
    const startDate = '2026-01-01'
    const asOfDate = '2026-12-12'
    const expected = legacyMarginalEdgeRows(db, asOfDate, startDate, heads)
    assert.ok(expected.length > 30, `expected non-trivial fixture rows, got ${expected.length}`)
    assert.ok(!expected.some((r) => r.strategy_id.includes('s12')), 'legacy baseline must exclude s12_*')
    assert.ok(!expected.some((r) => r.strategy_id === '00_s12_first'), 'legacy baseline must exclude unregistered strategy')
    assert.ok(!expected.some((r) => r.signal_date === '2026-12-05' || r.signal_date === '2026-12-06' || r.signal_date === '2026-12-08'))

    const expectedStream = new StrategyOutcomeStream()
    expectedStream.append(expected)
    const expectedFingerprint = expectedStream.finish()

    // Test single-page (30k), partial-eligible page (7), and 0-eligible first page (3, 2, 1)!
    // On each symbol, the first 5 matrix strategies are ineligible ('00_s12_first', 'strat_promo_ret',
    // 'strat_s12_lower', 'strat_s12_upper', 'strat_wrong_owner'), so dateRowBound=3 guarantees page 1
    // returns 3 raw rows that filter to 0 eligible rows before advancing to eligible rows on page 2.
    for (const dateRowBound of [30_000, 7, 3, 2, 1]) {
      const log: RecordedQuery[] = []
      const res = await loadStrategyMarginalEdgeSource(createD1(db, { log }), asOfDate, startDate, heads, {
        dateRowBound,
        pagePauseMs: 0,
        pacing: { log: () => {} },
      })
      assert.equal(res.source.sourceRows, expected.length, `dateRowBound=${dateRowBound} sourceRows`)
      assert.equal(res.source.finish(), expectedFingerprint, `dateRowBound=${dateRowBound} fingerprint`)
      assertBidirectionalExceptZero(db, expectedStream.cells, res.source.cells, F2_COLUMNS, `F2(bound=${dateRowBound})`)

      if (dateRowBound === 3) {
        // Confirm the 0-eligible page-1 case actually exercised!
        const matrixQueries = log.filter((q) => q.sql.includes('FROM strategy_label_matrix_v4 m'))
        assert.ok(matrixQueries.length > 10, 'dateRowBound=3 must span many pages')
        const page1Raw = db.prepare(matrixQueries[0].sql).all(...(matrixQueries[0].params as never[])) as unknown as OutcomeCell[]
        assert.equal(page1Raw.length, 3, 'page 1 must hit raw rowBound=3')
        const eligibleSet = new Set(['strat_a|v1', 'strat_a|v2', 'strat_b|v1'])
        assert.equal(
          page1Raw.filter((r) => eligibleSet.has(`${r.strategy_id}|${r.strategy_version}`)).length,
          0,
          'page 1 must filter to 0 eligible rows yet continue paging using raw cursor',
        )
      }
    }
  } finally {
    db.close()
  }
})

test('F2: empty lists and pre-read failures fail closed (never silently allow all)', async () => {
  const { db, heads } = seedAdversarialFixture()
  try {
    const startDate = '2026-01-01'
    const asOfDate = '2026-12-12'

    // 1) Empty canonicalRunIds -> 0 rows, 0 queries
    const logEmptyCanon: RecordedQuery[] = []
    const resEmptyCanon = await loadStrategyMarginalEdgeSource(createD1(db, { log: logEmptyCanon }), asOfDate, startDate, {}, {
      pagePauseMs: 0,
      pacing: { log: () => {} },
    })
    assert.equal(resEmptyCanon.source.cells.length, 0)
    assert.equal(logEmptyCanon.length, 0)
    assertBidirectionalExceptZero(db, legacyMarginalEdgeRows(db, asOfDate, startDate, {}), resEmptyCanon.source.cells, F2_COLUMNS, 'F2 empty canonicalRunIds')

    // 2) Only non-ready / missing runs -> empty mr list -> 0 rows, 0 matrix queries
    const nonReadyHeads = { '2026-12-05': 'run_c5_writing', '2026-12-06': 'run_c6_draft', '2026-12-09': 'run_missing_from_mr' }
    const logNoReady: RecordedQuery[] = []
    const resNoReady = await loadStrategyMarginalEdgeSource(createD1(db, { log: logNoReady }), asOfDate, startDate, nonReadyHeads, {
      pagePauseMs: 0,
      pacing: { log: () => {} },
    })
    assert.equal(resNoReady.source.cells.length, 0)
    assert.equal(logNoReady.filter((q) => q.sql.includes('FROM strategy_label_matrix_v4 m')).length, 0)
    assertBidirectionalExceptZero(db, legacyMarginalEdgeRows(db, asOfDate, startDate, nonReadyHeads), resNoReady.source.cells, F2_COLUMNS, 'F2 empty mr')

    // 3) DB error on mr pre-read -> must reject (never allow all)
    const mrErr = new Error('SQLITE_ERROR: mr read failed')
    await assert.rejects(
      () => loadStrategyMarginalEdgeSource(
        createD1(db, { failOnSql: (sql) => (sql.includes('FROM strategy_label_matrix_runs_v4') ? mrErr : null) }),
        asOfDate,
        startDate,
        heads,
        { pagePauseMs: 0, pacing: { maxRetries: 0, log: () => {} } },
      ),
      (err) => err === mrErr,
    )

    // 4) DB error on eligible_owner pre-read -> must reject (never allow all)
    const eoErr = new Error('SQLITE_ERROR: registry read failed')
    await assert.rejects(
      () => loadStrategyMarginalEdgeSource(
        createD1(db, { failOnSql: (sql) => (sql.includes('FROM strategy_spec_registry') ? eoErr : null) }),
        asOfDate,
        startDate,
        heads,
        { pagePauseMs: 0, pacing: { maxRetries: 0, log: () => {} } },
      ),
      (err) => err === eoErr,
    )

    // 5) Empty eligible_owner table (all retired / s12 / deleted) -> 0 rows, 0 matrix queries, matches legacy
    db.exec("UPDATE strategy_spec_registry SET promotion_status='retired'")
    const logEmptyOwners: RecordedQuery[] = []
    const resEmptyOwners = await loadStrategyMarginalEdgeSource(createD1(db, { log: logEmptyOwners }), asOfDate, startDate, heads, {
      pagePauseMs: 0,
      pacing: { log: () => {} },
    })
    assert.equal(resEmptyOwners.source.cells.length, 0)
    assert.equal(logEmptyOwners.filter((q) => q.sql.includes('FROM strategy_label_matrix_v4 m')).length, 0)
    assertBidirectionalExceptZero(db, legacyMarginalEdgeRows(db, asOfDate, startDate, heads), resEmptyOwners.source.cells, F2_COLUMNS, 'F2 empty eligible_owner')
  } finally {
    db.close()
  }
})

test('F2: EXPLAIN QUERY PLAN has zero SCAN and zero VIRTUAL TABLE, and main query drops mr JOIN & eligible_owner EXISTS', async () => {
  const { db, heads } = seedAdversarialFixture()
  try {
    const log: RecordedQuery[] = []
    await loadStrategyMarginalEdgeSource(createD1(db, { log }), '2026-12-12', '2026-01-01', heads, {
      dateRowBound: 5,
      pagePauseMs: 0,
      pacing: { log: () => {} },
    })
    const unique = [...new Map(log.map((q) => [q.sql, q])).values()]
    assert.equal(unique.length, 3, 'F2 must execute exactly 3 distinct SQL templates: mr preload, eligible_owner preload, main matrix query')
    for (const { sql, params } of unique) {
      assert.doesNotMatch(sql, /\bjson_each\b/i, `F2 must not use json_each:\n${sql}`)
      if (sql.includes('FROM strategy_label_matrix_v4 m')) {
        assert.doesNotMatch(sql, /\bstrategy_label_matrix_runs_v4\b/, 'F2 main query must not JOIN mr')
        assert.doesNotMatch(sql, /\bstrategy_spec_registry\b/, 'F2 main query must not run EXISTS on strategy_spec_registry')
      }
      const plan = (db.prepare(`EXPLAIN QUERY PLAN ${sql}`).all(...(params as never[])) as Array<{ detail: string }>)
        .map((r) => r.detail)
      const text = plan.join('\n')
      assert.ok(plan.length > 0)
      for (const detail of plan) {
        assert.doesNotMatch(detail, /\bSCAN\b/i, `F2 unexpected SCAN:\n${text}`)
        assert.doesNotMatch(detail, /\bVIRTUAL TABLE\b/i, `F2 unexpected VIRTUAL TABLE:\n${text}`)
      }
    }
  } finally {
    db.close()
  }
})

test('F1: listStrategyRewardSourceRows matches legacy SQL with bidirectional EXCEPT=0 across single-day, multi-day, paged, empty, and >90-date chunked binds', async () => {
  const { db, heads } = seedAdversarialFixture()
  try {
    for (const window of [
      { endDate: '2026-12-12' },
      { startDate: '2026-12-02', endDate: '2026-12-12' },
      { endDate: '2026-12-10' },
    ]) {
      const expected = legacyRewardSourceRows(db, { ...window, canonicalRunIds: heads })
      assert.ok(expected.length > 10, `expected non-trivial F1 rows for ${JSON.stringify(window)}`)
      assert.ok(!expected.some((r) => r.date === '2026-12-07'), 'gap-disposed date must stay excluded')
      assert.ok(!expected.some((r) => Number(r.residual_return_net) > 0.5), 'stale same-day run must stay excluded')

      for (const limit of [5000, 5, 1]) {
        const actual = await listStrategyRewardSourceRows(createD1(db), {
          ...window,
          limit,
          canonicalRunIds: heads,
          pagePauseMs: 0,
          pacing: { log: () => {} },
        })
        assertBidirectionalExceptZero(db, expected, actual, F1_COLUMNS, `F1(single-day, limit=${limit})`)
      }

      // Multi-date pass fallback (when dates > maxDatePasses)
      for (const maxDatePasses of [1, 2]) {
        const actual = await listStrategyRewardSourceRows(createD1(db), {
          ...window,
          limit: 3,
          maxDatePasses,
          canonicalRunIds: heads,
          pagePauseMs: 0,
          pacing: { log: () => {} },
        })
        assertBidirectionalExceptZero(db, expected, actual, F1_COLUMNS, `F1(multi-day, maxDatePasses=${maxDatePasses})`)
      }
    }

    // Empty canonicalRunIds -> 0 rows
    assertBidirectionalExceptZero(
      db,
      legacyRewardSourceRows(db, { endDate: '2026-12-12', canonicalRunIds: {} }),
      await listStrategyRewardSourceRows(createD1(db), { endDate: '2026-12-12', canonicalRunIds: {}, pagePauseMs: 0, pacing: { log: () => {} } }),
      F1_COLUMNS,
      'F1 empty canonicalRunIds',
    )

    // Only non-ready runs -> 0 rows
    const nonReady = { '2026-12-05': 'run_c5_writing', '2026-12-09': 'run_missing_from_mr' }
    assertBidirectionalExceptZero(
      db,
      legacyRewardSourceRows(db, { endDate: '2026-12-12', canonicalRunIds: nonReady }),
      await listStrategyRewardSourceRows(createD1(db), { endDate: '2026-12-12', canonicalRunIds: nonReady, pagePauseMs: 0, pacing: { log: () => {} } }),
      F1_COLUMNS,
      'F1 empty ready runs',
    )

    // Pre-read failure propagates (fail closed)
    const auxErr = new Error('SQLITE_ERROR: ready lookup failed')
    await assert.rejects(
      () => listStrategyRewardSourceRows(
        createD1(db, { failOnSql: (sql) => (sql.includes('SELECT DISTINCT producer_run_id FROM strategy_label_matrix_runs_v4') ? auxErr : null) }),
        { endDate: '2026-12-12', canonicalRunIds: heads, pagePauseMs: 0, pacing: { maxRetries: 0, log: () => {} } },
      ),
      (err) => err === auxErr,
    )

    // Large canonicalRunIds (> 100 dates) tests chunked IN (...) bind limit (<= 90 binds/query)
    const largeHeads: Record<string, string> = { ...heads }
    for (let i = 0; i < 120; i++) {
      const d = new Date(Date.UTC(2026, 4, 1 + i)).toISOString().slice(0, 10)
      largeHeads[d] = `synthetic-run-${i}`
    }
    const largeLog: RecordedQuery[] = []
    const actualLarge = await listStrategyRewardSourceRows(createD1(db, { log: largeLog }), {
      endDate: '2026-12-12',
      limit: 5000,
      canonicalRunIds: largeHeads,
      pagePauseMs: 0,
      pacing: { log: () => {} },
    })
    const expectedLarge = legacyRewardSourceRows(db, { endDate: '2026-12-12', canonicalRunIds: largeHeads })
    assertBidirectionalExceptZero(db, expectedLarge, actualLarge, F1_COLUMNS, 'F1 >100-date chunked IN parity')
    const readyQueries = largeLog.filter((q) => q.sql.includes('SELECT DISTINCT producer_run_id FROM strategy_label_matrix_runs_v4'))
    assert.ok(readyQueries.length >= 2, `129 candidate run IDs must split into >=2 chunks, got ${readyQueries.length}`)
    for (const q of readyQueries) {
      assert.ok(q.params.length <= 90, `chunked IN query must stay <= 90 binds (D1 100-bind cap), got ${q.params.length}`)
    }
  } finally {
    db.close()
  }
})

test('F1: single-day pass and ready aux query EXPLAIN QUERY PLAN have zero SCAN, zero VIRTUAL TABLE, and zero json_each', async () => {
  const { db, heads } = seedAdversarialFixture()
  try {
    const log: RecordedQuery[] = []
    await listStrategyRewardSourceRows(createD1(db, { log }), {
      endDate: '2026-12-12',
      limit: 5000,
      canonicalRunIds: heads,
      pagePauseMs: 0,
      pacing: { log: () => {} },
    })
    assert.ok(log.length >= 2)
    for (const { sql, params } of log) {
      assert.doesNotMatch(sql, /\bjson_each\b/i, `F1 single-day path must not use json_each:\n${sql}`)
      const plan = (db.prepare(`EXPLAIN QUERY PLAN ${sql}`).all(...(params as never[])) as Array<{ detail: string }>)
        .map((r) => r.detail)
      const text = plan.join('\n')
      assert.ok(plan.length > 0)
      for (const detail of plan) {
        assert.doesNotMatch(detail, /\bSCAN\b/i, `F1 unexpected SCAN:\n${text}`)
        assert.doesNotMatch(detail, /\bVIRTUAL TABLE\b/i, `F1 unexpected VIRTUAL TABLE:\n${text}`)
      }
    }
  } finally {
    db.close()
  }
})
