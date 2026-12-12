import assert from 'node:assert/strict'
import { readFileSync, readdirSync } from 'node:fs'
import { DatabaseSync } from 'node:sqlite'
import { test } from 'node:test'
import {
  buildRetentionArchiveOnlyQuery,
  retentionArchiveOnlyBinds,
  retentionR2PolicyConfig,
  retentionSourceAtCutoff,
} from './retentionArchiveOnly'
import { archivedLearningRows } from './retentionLearningColdReader'
import { mergeArchivedMarketHistory } from './retentionMarketReader'
import { readArchivedPredictions, readArchivedPredictionsLatest } from './retentionPredictionsReader'
import { fundamentalAnchorEligibility, fundamentalAnchorScanEligibility } from './retentionSourceProtection'
import { loadMarketDataFromD1 } from './screenerMarketData'

const day = (n: number) => new Date(Date.UTC(2023, 0, 1 + n)).toISOString().slice(0, 10)

function loadDomainDb(domain: 'ops' | 'market' | 'learning'): DatabaseSync {
  const db = new DatabaseSync(':memory:')
  const schemaUrl = new URL(`../../domain-schemas/${domain}.sql`, import.meta.url)
  db.exec(readFileSync(schemaUrl, 'utf8').replace(/^\uFEFF/, ''))
  const migDir = new URL(`../../domain-migrations/${domain}/`, import.meta.url)
  for (const file of readdirSync(migDir).filter((name) => name.endsWith('.sql')).sort()) {
    const sql = readFileSync(new URL(file, migDir), 'utf8').replace(/^\uFEFF/, '')
    try { db.exec(sql) } catch { /* already reflected in domain schema baseline */ }
  }
  return db
}

function sqliteD1Adapter(db: DatabaseSync, captured?: Array<{ sql: string; args: unknown[] }>) {
  return {
    prepare(sql: string) {
      let bound: unknown[] = []
      const stmt = {
        bind(...args: unknown[]) {
          bound = args
          return stmt
        },
        async all<T = Record<string, unknown>>() {
          captured?.push({ sql, args: [...bound] })
          return { results: db.prepare(sql).all(...(bound as any[])) as T[], success: true }
        },
        async first<T = Record<string, unknown>>() {
          captured?.push({ sql, args: [...bound] })
          return (db.prepare(sql).get(...(bound as any[])) as T | undefined) ?? null
        },
      }
      return stmt
    },
  } as unknown as D1Database
}

function explainLines(db: DatabaseSync, sql: string, args: unknown[] = []): string[] {
  return db.prepare(`EXPLAIN QUERY PLAN ${sql}`).all(...(args as any[])).map((r) => String(r.detail))
}

test('A1: Worker cold readers seek idx_retention_item_artifact_release with +a.artifact_id and match release_verified_at', async () => {
  const opsDb = loadDomainDb('ops')
  try {
    const domains = [
      'retention_learning_lineage_v1_predictions',
      'retention_canonical_market_hot_v1_stock_prices',
      'retention_learning_lineage_v1_dataset_snapshots',
    ]
    const insertArtifact = opsDb.prepare(`
      INSERT INTO run_artifacts(
        artifact_id, retention_class, status, domain, business_date, producer_run_id,
        r2_key, checksum, schema_version, row_count, byte_size, metadata_json,
        checksum_verified_at, payload_deleted_at, created_at
      ) VALUES (?, 'ten_year_cold_archive', 'ready', ?, '2024-01-01', 'run-1', ?, ?, 'd1-retention-hot-window-drain-v1', 10, 512, ?, '2024-01-02', NULL, '2024-01-01 00:00:00')
    `)
    const insertItem = opsDb.prepare(`
      INSERT INTO data_retention_run_items(
        run_id, dataset_id, status, scanned_rows, archived_rows, scrubbed_rows,
        deleted_rows, archived_bytes, backlog_remaining, evidence_json, completed_at
      ) VALUES (?, 'ds', 'success', 10, 10, 0, 10, 512, 0, ?, ?)
    `)
    const insertRun = opsDb.prepare(`
      INSERT INTO data_retention_runs(run_id, policy_id, business_date, status)
      VALUES (?, 'learning_lineage_v1', '2024-01-01', 'success')
    `)
    for (const [idx, domain] of domains.entries()) {
      for (let i = 0; i < 4; i++) {
        const artId = `art-${idx}-${i}`
        const checksum = `ck-${idx}-${i}`
        insertArtifact.run(artId, domain, `r2/${artId}.json`, checksum, JSON.stringify({
          coverage_start: '2024-01-01',
          coverage_end: '2024-01-31',
          generated_coverage_start: '2024-01-01T00:00:00Z',
          generated_coverage_end: '2024-01-31T23:59:59Z',
          stock_keys: [9999],
        }))
        if (i % 2 === 0) {
          const runId = `run-${idx}-${i}`
          insertRun.run(runId)
          insertItem.run(runId, JSON.stringify({ artifact_id: artId, checksum }), `2024-02-0${i + 1} 00:00:00`)
        }
      }
    }

    const captured: Array<{ reader: string; sql: string; args: unknown[] }> = []
    const recordDb = (reader: string) => {
      const list: Array<{ sql: string; args: unknown[] }> = []
      return {
        db: sqliteD1Adapter(opsDb, list),
        flush() {
          for (const item of list) captured.push({ reader, ...item })
        },
      }
    }

    // 1. retentionPredictionsReader (manifestsByArtifact + manifestsNewestFirst prediction_date & generated_at)
    const predRec = recordDb('retentionPredictionsReader')
    const emptyR2 = { get: async () => null }
    await readArchivedPredictions({ DB: predRec.db, ARTIFACTS: emptyR2 } as any, {
      start: '2024-01-01', end: '2024-01-31', stockIds: [2330],
    })
    await readArchivedPredictionsLatest({ DB: predRec.db, ARTIFACTS: emptyR2 } as any, {
      start: '2024-01-01', end: '2024-01-31', stockIds: [2330],
    }, { limit: 10 })
    await readArchivedPredictionsLatest({ DB: predRec.db, ARTIFACTS: emptyR2 } as any, {
      start: '2024-01-01', end: '2024-01-31', dateColumn: 'generated_at', stockIds: [2330],
    }, { limit: 10 })
    predRec.flush()

    // 2. retentionMarketReader
    const mktRec = recordDb('retentionMarketReader')
    await mergeArchivedMarketHistory({ DB: mktRec.db, ARTIFACTS: emptyR2 } as any, 'stock_prices', 2330, '2024-01-01', [], '2024-01-31')
    mktRec.flush()

    // 3. retentionLearningColdReader (capture manifest query before R2 fetch throws)
    const lrnRec = recordDb('retentionLearningColdReader')
    await assert.rejects(async () => {
      for await (const _chunk of archivedLearningRows({ DB: lrnRec.db, ARTIFACTS: emptyR2 } as any, lrnRec.db, 'dataset_snapshots', {
        startDate: '2024-01-01', endDate: '2024-01-31',
      })) { /* unreachable */ }
    }, /retention_learning_archive_missing/)
    lrnRec.flush()

    const manifestQueries = captured.filter((c) => c.sql.includes('data_retention_run_items'))
    assert.equal(manifestQueries.length, 5, 'expected 3 prediction + 1 market + 1 learning manifest queries')
    for (const q of manifestQueries) {
      assert.ok(q.sql.includes('=+a.artifact_id'), `${q.reader}: expected =+a.artifact_id`)
      const plan = explainLines(opsDb, q.sql, q.args)
      const joined = plan.join('\n')
      assert.match(joined, /SEARCH i USING INDEX idx_retention_item_artifact_release \(<expr>=\? AND status=\? AND deleted_rows=\?\)/, `${q.reader}:\n${joined}`)
      for (const line of plan) {
        assert.doesNotMatch(line, /^SCAN (run_artifacts|data_retention_run_items)\b/, `${q.reader} base-table scan: ${line}`)
      }
      // Result parity against old =a.artifact_id SQL
      const oldSql = q.sql.replace('=+a.artifact_id', '=a.artifact_id')
      const actualRows = opsDb.prepare(q.sql).all(...(q.args as any[])).map((r) => ({
        artifact_id: r.artifact_id,
        release_verified_at: r.release_verified_at,
      }))
      const expectedRows = opsDb.prepare(oldSql).all(...(q.args as any[])).map((r) => ({
        artifact_id: r.artifact_id,
        release_verified_at: r.release_verified_at,
      }))
      assert.deepEqual(actualRows, expectedRows, `${q.reader} release_verified_at parity`)
      assert.ok(actualRows.some((r) => r.release_verified_at !== null), `${q.reader} must match verified rows`)
      assert.ok(actualRows.some((r) => r.release_verified_at === null), `${q.reader} must preserve unverified rows`)
    }
  } finally {
    opsDb.close()
  }
})

test('A2: screener recursive MAX(date) skip-scan matches DISTINCT date verbatim and avoids SCAN stock_prices', async () => {
  const db = new DatabaseSync(':memory:')
  try {
    db.exec(`
      CREATE TABLE stock_prices (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        stock_id INTEGER NOT NULL,
        date TEXT NOT NULL,
        close REAL,
        UNIQUE(stock_id, date)
      );
      CREATE INDEX idx_prices_date_stock ON stock_prices(date, stock_id);
      CREATE TABLE chip_data (id INTEGER PRIMARY KEY AUTOINCREMENT, symbol TEXT NOT NULL, date TEXT NOT NULL);
      CREATE TABLE canonical_chip_daily (stock_id TEXT NOT NULL, date TEXT NOT NULL);
      CREATE TABLE canonical_broker_flow_daily (stock_id TEXT NOT NULL, date TEXT NOT NULL);
    `)
    const put = db.prepare('INSERT INTO stock_prices(stock_id, date, close) VALUES (?, ?, ?)')
    const tradingDays: string[] = []
    let cursorDate = new Date('2024-06-01T00:00:00Z')
    for (let step = 0; tradingDays.length < 320; step++) {
      const dow = cursorDate.getUTCDay()
      const iso = cursorDate.toISOString().slice(0, 10)
      // Skip weekends and synthetic mid-week holidays (missing days)
      if (dow !== 0 && dow !== 6 && step % 23 !== 7) {
        tradingDays.push(iso)
      }
      cursorDate = new Date(cursorDate.getTime() + 86_400_000)
    }
    db.exec('BEGIN')
    for (const [dIdx, dt] of tradingDays.entries()) {
      // Single-stock suspension: stock 2 suspended on days 100..160; stock 3 trades only on odd days
      put.run(1, dt, 100 + dIdx)
      if (dIdx < 100 || dIdx > 160) put.run(2, dt, 50 + dIdx)
      if (dIdx % 2 === 1) put.run(3, dt, 20 + dIdx)
    }
    db.exec('COMMIT')

    // Pick an asOfDate that lands on a non-trading day (Saturday/Sunday right after the last trading day)
    const lastDay = new Date(`${tradingDays[tradingDays.length - 1]}T00:00:00Z`)
    let nonTrading = new Date(lastDay.getTime() + 86_400_000)
    while (nonTrading.getUTCDay() !== 6 && nonTrading.getUTCDay() !== 0) {
      nonTrading = new Date(nonTrading.getTime() + 86_400_000)
    }
    const asOfDate = nonTrading.toISOString().slice(0, 10)

    const captured: Array<{ sql: string; args: unknown[] }> = []
    const env = {
      DB: {
        prepare(sql: string) {
          let bound: unknown[] = []
          const stmt = {
            bind(...args: unknown[]) { bound = args; return stmt },
            async all<T = Record<string, unknown>>() {
              captured.push({ sql, args: [...bound] })
              if (sql.includes('WITH RECURSIVE') && sql.includes('FROM stock_prices')) {
                return { results: db.prepare(sql).all(...(bound as any[])) as T[], success: true }
              }
              return { results: [] as T[], success: true }
            },
          }
          return stmt
        },
      },
    } as any

    await loadMarketDataFromD1(env, 280, 5, asOfDate)
    const dateQuery = captured.find((c) => c.sql.includes('WITH RECURSIVE') && c.sql.includes('FROM stock_prices'))
    assert.ok(dateQuery, 'expected recursive stock_prices date query')
    assert.equal(dateQuery.args.length, 2, 'bind count must not exceed original (<= 3, expected 2)')

    const actualRows = db.prepare(dateQuery.sql).all(...(dateQuery.args as any[])) as Array<{ date: string }>
    const lookbackDays = Math.ceil(280 * 1.5) + 7
    const expectedRows = db.prepare(
      `SELECT DISTINCT date FROM stock_prices
       WHERE date <= ? AND date >= date(?, '-${lookbackDays} days')
       ORDER BY date DESC LIMIT ?`,
    ).all(asOfDate, asOfDate, 280) as Array<{ date: string }>

    assert.equal(actualRows.length, 280)
    assert.deepEqual(actualRows.map((r) => ({ date: r.date })), expectedRows.map((r) => ({ date: r.date })))
    assert.deepEqual(actualRows.map((r) => r.date).sort(), expectedRows.map((r) => r.date).sort())

    const plan = explainLines(db, dateQuery.sql, dateQuery.args)
    const joined = plan.join('\n')
    for (const line of plan) {
      assert.doesNotMatch(line, /^SCAN stock_prices\b/, `unexpected base table scan:\n${joined}`)
    }
    assert.match(joined, /SEARCH stock_prices USING COVERING INDEX idx_prices_date_stock \(date>\? AND date<\?\)/, joined)

    // Empty window scenario: no stock_prices rows in lookback range -> returns [] cleanly
    const emptyResult = await loadMarketDataFromD1(env, 280, 5, '2020-01-05')
    assert.deepEqual(emptyResult.allPrices, [])
    assert.deepEqual(emptyResult.allChips, [])
  } finally {
    db.close()
  }
})

test('A3: price_horizon_labels_v1 pagination matches substr order and all 7 added tables seek date-leading indexes', () => {
  const learningDb = loadDomainDb('learning')
  const marketDb = loadDomainDb('market')
  try {
    // 1. Multi-page parity + EXPLAIN on price_horizon_labels_v1
    const put = learningDb.prepare(`
      INSERT INTO price_horizon_labels_v1(
        stock_id, price_date, entry_date, entry_raw_open, entry_adjustment_factor,
        exit_date, exit_raw_close, exit_adjustment_factor, outcome_known_date, source, projection_version
      ) VALUES (?, ?, ?, 100.0, 1.0, ?, 102.0, 1.0, ?, 'canonical_market_daily', 'v1')
    `)
    learningDb.exec('BEGIN')
    for (let d = 0; d < 25; d++) {
      const dt = day(d)
      for (let s = 1; s <= 4; s++) {
        put.run(s, dt, day(d + 1), day(d + 5), day(d + 5))
      }
    }
    learningDb.exec('COMMIT')

    const source = retentionR2PolicyConfig('learning_lineage_v1')!.sources.find((s) => s.datasetId === 'price_horizon_labels_v1')!
    const cutoff = day(20)
    const expected = learningDb.prepare(
      `SELECT rowid FROM price_horizon_labels_v1 WHERE substr(price_date, 1, 10) < ? ORDER BY substr(price_date, 1, 10), rowid`,
    ).all(cutoff).map((r) => r.rowid)
    assert.equal(expected.length, 80)

    const actual: unknown[] = []
    let cursor: { cursor_date: string; cursor_key: string } | null = null
    for (let page = 0; page < 20; page++) {
      const rows = learningDb.prepare(buildRetentionArchiveOnlyQuery(source, cursor))
        .all(...(retentionArchiveOnlyBinds(source, cutoff, cursor, 17) as any[]))
      if (!rows.length) break
      actual.push(...rows.map((r) => r.__cursor_key))
      const last = rows.at(-1)!
      cursor = { cursor_date: String(last.__archive_date), cursor_key: String(last.__cursor_key) }
    }
    assert.deepEqual(actual, expected)
    assert.ok(cursor)

    const plan = explainLines(
      learningDb,
      buildRetentionArchiveOnlyQuery(source, cursor),
      retentionArchiveOnlyBinds(source, cutoff, cursor, 17),
    )
    const joined = plan.join('\n')
    assert.match(joined, /SEARCH price_horizon_labels_v1 USING INDEX \S+ \(price_date>\? AND price_date<\?\)/, joined)
    assert.match(joined, /USE TEMP B-TREE FOR LAST TERM OF ORDER BY/, joined)
    for (const line of plan) {
      assert.doesNotMatch(line, /^SCAN price_horizon_labels_v1\b/, joined)
    }

    // 2. EXPLAIN verification across all 7 added A3 tables (with cursor)
    const addedTables: Array<{ db: DatabaseSync; policy: 'canonical_market_hot_v1' | 'learning_lineage_v1' | 'price_horizon_rejections_v1'; datasetId: string; col: string }> = [
      { db: marketDb, policy: 'canonical_market_hot_v1', datasetId: 'canonical_fundamental_features', col: 'available_date' },
      { db: learningDb, policy: 'learning_lineage_v1', datasetId: 'price_horizon_labels_v1', col: 'price_date' },
      { db: learningDb, policy: 'price_horizon_rejections_v1', datasetId: 'price_horizon_label_rejections_v1', col: 'price_date' },
      { db: learningDb, policy: 'learning_lineage_v1', datasetId: 's12_replay_trade_outcomes', col: 'trade_date' },
      { db: learningDb, policy: 'learning_lineage_v1', datasetId: 's12_structure_snapshots', col: 'trade_date' },
      { db: learningDb, policy: 'learning_lineage_v1', datasetId: 'selection_reference_snapshots_v1', col: 'signal_date' },
      { db: learningDb, policy: 'learning_lineage_v1', datasetId: 'canonical_selection_outcomes_v1', col: 'signal_date' },
    ]
    const sampleCursor = { cursor_date: '2024-01-01', cursor_key: '10' }
    for (const entry of addedTables) {
      const cfg = retentionR2PolicyConfig(entry.policy)!.sources.find((s) => s.datasetId === entry.datasetId)!
      const src = retentionSourceAtCutoff(cfg, '2025-01-01')
      const sql = buildRetentionArchiveOnlyQuery(src, sampleCursor)
      assert.ok(!sql.includes(`substr(${src.dateExpression}, 1, 10)`), `${entry.datasetId} should use raw date column`)
      const tblPlan = explainLines(entry.db, sql, retentionArchiveOnlyBinds(src, '2025-01-01', sampleCursor, 100))
      const tblJoined = tblPlan.join('\n')
      assert.match(tblJoined, new RegExp(`SEARCH ${entry.datasetId} USING INDEX \\S+ \\(${entry.col}>\\? AND ${entry.col}<\\?\\)`), `${entry.datasetId}:\n${tblJoined}`)
      assert.match(tblJoined, /USE TEMP B-TREE FOR LAST TERM OF ORDER BY/, `${entry.datasetId}:\n${tblJoined}`)
      for (const line of tblPlan) {
        assert.doesNotMatch(line, new RegExp(`^SCAN ${entry.datasetId}\\b`), `${entry.datasetId}:\n${tblJoined}`)
      }
    }

    // 3. Timestamp / non-indexed sources must retain substr(...)
    const tsSource = retentionR2PolicyConfig('legacy_hot_r2_v1')!.sources.find((s) => s.datasetId === 'null_date_predictions')!
    assert.ok(buildRetentionArchiveOnlyQuery(tsSource, null).includes('substr(substr(p.generated_at, 1, 10), 1, 10)'))
    const nonIndexedSource = retentionR2PolicyConfig('learning_lineage_v1')!.sources.find((s) => s.datasetId === 'dataset_snapshots')!
    assert.ok(buildRetentionArchiveOnlyQuery(nonIndexedSource, null).includes('substr(dataset_snapshots.business_date, 1, 10)'))
    // PR-1 L-5 added idx_price_horizon_labels_v2_price_date, so v2 now uses raw indexed date comparison.
    const indexedV2Source = retentionR2PolicyConfig('learning_lineage_v1')!.sources.find((s) => s.datasetId === 'price_horizon_labels_v2')!
    assert.ok(!buildRetentionArchiveOnlyQuery(indexedV2Source, null).includes('substr(price_horizon_labels_v2.price_date, 1, 10)'))
  } finally {
    learningDb.close()
    marketDb.close()
  }
})

test('A4: fundamentalAnchorScanEligibility preserves exact rowid parity and uses MATERIALIZED anchor + AUTOMATIC COVERING INDEX', () => {
  const db = loadDomainDb('market')
  try {
    const put = db.prepare(`
      INSERT INTO canonical_fundamental_features(stock_id, period, as_of_date, available_date, source, lineage_json)
      VALUES (?, ?, ?, ?, ?, '{}')
    `)
    const cutoff = day(220)
    db.exec('BEGIN')
    // <180 rows before cutoff (all protected)
    for (let i = 0; i < 60; i++) put.run('1101', `P${i}`, day(i), day(i), 'daily')
    for (let i = 0; i < 179; i++) put.run('1102', `P${i}`, day(i), day(i), 'daily')
    // =180 rows before cutoff (all protected)
    for (let i = 0; i < 180; i++) put.run('2317', `P${i}`, day(i), day(i), 'daily')
    // >180 rows before cutoff (200 pre-cutoff + 20 post-cutoff -> 20 oldest eligible)
    for (let i = 0; i < 240; i++) put.run('2330', `P${i}`, day(i), day(i), 'daily')
    // Same stock_id, different source with 195 pre-cutoff rows -> 15 oldest eligible
    for (let i = 0; i < 210; i++) put.run('2330', `Q${i}`, day(i), day(i), 'quarter')
    // Row with available_date < cutoff but future as_of_date >= cutoff (must stay protected)
    put.run('2330', 'FUTURE_ASOF', day(250), day(0), 'daily')
    // Sparse source on same stock (1 row < cutoff -> protected)
    put.run('2330', 'S0', day(1), day(1), 'sparse')
    db.exec('COMMIT')

    const configured = retentionR2PolicyConfig('canonical_market_hot_v1')!.sources
      .find((s) => s.datasetId === 'canonical_fundamental_features')!
    const source = retentionSourceAtCutoff(configured, cutoff)
    // Exact-delete recheck must keep the original per-row predicate unchanged
    assert.equal(source.eligibilitySql, fundamentalAnchorEligibility(cutoff))
    assert.equal(source.scanEligibilitySql, fundamentalAnchorScanEligibility(cutoff))

    const expectedRowids = db.prepare(`
      SELECT rowid FROM canonical_fundamental_features
       WHERE available_date IS NOT NULL
         AND available_date < ?
         AND (${fundamentalAnchorEligibility(cutoff)})
       ORDER BY substr(available_date, 1, 10) ASC, rowid ASC
    `).all(cutoff).map((r) => r.rowid)
    assert.equal(expectedRowids.length, 70, '40 from (2330,daily) + 30 from (2330,quarter)')

    const actualRowids: unknown[] = []
    let cursor: { cursor_date: string; cursor_key: string } | null = null
    for (let page = 0; page < 20; page++) {
      const rows = db.prepare(buildRetentionArchiveOnlyQuery(source, cursor))
        .all(...(retentionArchiveOnlyBinds(source, cutoff, cursor, 11) as any[]))
      if (!rows.length) break
      actualRowids.push(...rows.map((r) => r.__cursor_key))
      const last = rows.at(-1)!
      cursor = { cursor_date: String(last.__archive_date), cursor_key: String(last.__cursor_key) }
    }
    assert.deepEqual(actualRowids, expectedRowids)
    assert.ok(cursor)

    // EXPLAIN checks (both with and without cursor)
    for (const c of [null, cursor]) {
      const plan = explainLines(
        db,
        buildRetentionArchiveOnlyQuery(source, c),
        retentionArchiveOnlyBinds(source, cutoff, c, 100),
      )
      const joined = plan.join('\n')
      for (const line of plan) {
        assert.doesNotMatch(line, /^SCAN canonical_fundamental_features\b/, joined)
      }
      assert.match(joined, /MATERIALIZE fundamental_anchors/, joined)
      assert.match(joined, /SEARCH newer USING INDEX idx_fundamental_retention_anchor \(stock_id=\? AND source=\? AND available_date<\?\)/, joined)
      assert.match(joined, /SEARCH fundamental_anchors USING AUTOMATIC COVERING INDEX \(stock_id=\? AND source=\?\)/, joined)
    }

    assert.throws(() => fundamentalAnchorScanEligibility('bad-date'), /retention_cutoff_invalid/)
  } finally {
    db.close()
  }
})
