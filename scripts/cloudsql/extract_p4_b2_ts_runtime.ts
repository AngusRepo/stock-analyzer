/**
 * Card #957 (P4 paper Batch 2):
 * Runtime TypeScript extractor invoked by `p4_paper_b2_sql_catalog.py` via `tsx`.
 *
 * Imports ALL 8 live production TypeScript modules under `<repoRoot>` (argv[2])
 * (6 core b2 modules + retentionSourceProtection + retentionMarketScan + retentionArchiveOnly)
 * and evaluates every exported `*_PG_SQL` constant, `build*PgSql(...)` builder,
 * `buildExactRetentionDeletePg` (including `rowLockSql`) / `buildRetentionBacklogProbePg` /
 * `buildBoundedRetentionSelectPg`, ALL 48 real production sources from `retentionR2PolicyConfig`,
 * AND all 9 protected retention tables' D1 vs PG SQL — ZERO hand-copied SQL fragments.
 */
import path from 'node:path'
import { pathToFileURL } from 'node:url'

const repoRoot = path.resolve(process.argv[2] ?? path.resolve(__dirname, '../..'))
const arity = Number(process.argv[3] ?? '2')

const TS_FILES = [
  'worker/src/lib/paperDrawdownCheck.ts',
  'worker/src/lib/pipelineEvCalibration.ts',
  'worker/src/lib/postVerifyOwnerEvidence.ts',
  'worker/src/lib/recommendationConfidence.ts',
  'worker/src/lib/retentionExactRows.ts',
  'worker/src/lib/retentionSourceProtection.ts',
  'worker/src/lib/retentionMarketScan.ts',
  'worker/src/lib/retentionArchiveOnly.ts',
  'worker/src/routes/paper.ts',
] as const

const PROTECTED9_CUTOFF = '2026-06-01'

async function loadModule(relPath: string): Promise<Record<string, unknown>> {
  const full = path.join(repoRoot, relPath)
  const url = pathToFileURL(full).href
  return (await import(url)) as Record<string, unknown>
}

async function main() {
  const pgConsts: Record<string, Record<string, string>> = {}
  const pgBuilders: Record<string, Record<string, string>> = {}
  const runtimeD1ByKey: Record<string, string> = {}

  const modules: Record<string, Record<string, unknown>> = {}
  for (const rel of TS_FILES) {
    const mod = await loadModule(rel)
    modules[rel] = mod
    pgConsts[rel] = {}
    pgBuilders[rel] = {}
    for (const [name, val] of Object.entries(mod)) {
      if ((name.endsWith('_PG_SQL') || name.endsWith('_PG')) && typeof val === 'string') {
        pgConsts[rel][name] = val
      }
    }
  }

  // 1. paperDrawdownCheck.ts — exported live D1 constants
  const ddMod = modules['worker/src/lib/paperDrawdownCheck.ts']
  runtimeD1ByKey['paper:read:c797baee386c8698'] = String(ddMod.DRAWDOWN_SNAPSHOTS_SQL)
  runtimeD1ByKey['paper:read:9305da35cf948609'] = String(ddMod.ENTRY_BUYS_SQL)
  runtimeD1ByKey['paper:read:0f42862ae7adffdd'] = String(ddMod.ENTRY_PLAN_SLICES_SQL)
  runtimeD1ByKey['paper:read:57accf186a878800'] = String(ddMod.PLAN_POOL_SQL)
  runtimeD1ByKey['core:read:67d6644b0a87239e'] = String(ddMod.STOCK_IDS_SQL)
  runtimeD1ByKey['learning:read:18ef704646722dd6'] = String(ddMod.HORIZON_LABELS_SQL)
  runtimeD1ByKey['learning:read:2732a0fcefb6c527'] = String(ddMod.HORIZON_LABELS_BY_DATE_SQL)

  // 2. pipelineEvCalibration.ts — exported live D1 constants
  const evMod = modules['worker/src/lib/pipelineEvCalibration.ts']
  runtimeD1ByKey['paper:read:f3597578aaf6a63e'] = String(evMod.EV_CALIBRATION_PLANS_SQL)
  runtimeD1ByKey['paper:read:8f926fe95a8cb0cb'] = String(evMod.EV_CALIBRATION_R33_PLANS_SQL)
  runtimeD1ByKey['ops:read:a6ead43b1dfdb9e1'] = String(evMod.EV_CALIBRATION_MATURITY_SQL)
  runtimeD1ByKey['paper:read:d66344d38b8414dd'] = String(evMod.EV_CALIBRATION_TARGETS_SQL)
  runtimeD1ByKey['core:read:d320b1c1527fe084'] = String(evMod.EV_CALIBRATION_STOCK_IDS_SQL)
  runtimeD1ByKey['learning:read:6e98d5f601dee7ec'] = String(evMod.EV_CALIBRATION_LABELS_SQL)

  // 3. postVerifyOwnerEvidence.ts — PG builders + live runtime D1 capture via stub env
  const pvMod = modules['worker/src/lib/postVerifyOwnerEvidence.ts'] as {
    buildPostVerifyPaperRowsPgSql: (t: string, n: number) => string
    buildPostVerifyAuditLookupPgSql: (n: number) => string
    buildPostVerifySignalBucketCountPgSql: (n: number) => string
    verifyPostVerifyOwnerEvidence: (env: unknown, task: string, date: string, res: unknown) => Promise<boolean>
  }
  const pvRel = 'worker/src/lib/postVerifyOwnerEvidence.ts'
  for (const tbl of ['paper_challenger_candidates', 'paper_challenger_daily_metrics', 'promotion_audit_events'] as const) {
    pgBuilders[pvRel][`buildPostVerifyPaperRowsPgSql(${tbl},${arity})`] = pvMod.buildPostVerifyPaperRowsPgSql(tbl, arity)
  }
  pgBuilders[pvRel][`buildPostVerifyAuditLookupPgSql(${arity})`] = pvMod.buildPostVerifyAuditLookupPgSql(arity)
  pgBuilders[pvRel][`buildPostVerifySignalBucketCountPgSql(${arity})`] = pvMod.buildPostVerifySignalBucketCountPgSql(arity)

  const makeCaptureDb = () => {
    const captured: string[] = []
    const db = {
      prepare(sql: string) {
        captured.push(sql)
        return {
          bind() {
            return {
              all: async () => ({ success: true, results: [] }),
              first: async () => ({ n: 0 }),
              run: async () => ({ success: true, meta: { changes: 0 } }),
            }
          },
        }
      },
    }
    return { db, captured }
  }
  const pvPaperCap = makeCaptureDb()
  const pvLearnCap = makeCaptureDb()
  const stubEnv = {
    DB: pvPaperCap.db,
    DB_PAPER: pvPaperCap.db,
    PAPER_DB: pvPaperCap.db,
    DB_LEARNING: pvLearnCap.db,
    LEARNING_DB: pvLearnCap.db,
    MULTI_D1_ACTIVE_DOMAINS: 'paper,learning',
  }
  const stubIds = Array.from({ length: arity }, (_, i) => `cand_${i + 1}`)
  const stubAuditIds = Array.from({ length: arity }, (_, i) => i + 1)
  const stubDates = Array.from({ length: arity }, (_, i) => `2026-12-0${i + 1}`)
  await pvMod.verifyPostVerifyOwnerEvidence(stubEnv, 'paper-active-postmarket', '2026-12-20', {
    status: 'ok',
    summary: 'ok',
    evidence: {
      schema: 'post-verify-owner-operation-ack-v1',
      task: 'paper-active-postmarket',
      date: '2026-12-20',
      acks: {
        ack_count: 1,
        ack_chain_sha256: 'a'.repeat(64),
        operations: [],
        owners: [{ kind: 'controller', operation: '/paper_challenger/postmarket_report', owner: { owner_contract_verified: true } }],
      },
      paper: {
        tradeDate: '2026-12-20',
        candidateIds: stubIds,
        metricIds: stubIds,
        auditIds: stubAuditIds,
        checksum: '0'.repeat(64),
      },
    },
  })
  if (pvPaperCap.captured.length !== 3) {
    throw new Error(`Expected 3 paperRows SQL queries, got ${pvPaperCap.captured.length}`)
  }
  runtimeD1ByKey['paper:read:46dc447aa71fa798:paper_challenger_candidates'] = pvPaperCap.captured[0]
  runtimeD1ByKey['paper:read:46dc447aa71fa798:paper_challenger_daily_metrics'] = pvPaperCap.captured[1]
  runtimeD1ByKey['paper:read:46dc447aa71fa798:promotion_audit_events'] = pvPaperCap.captured[2]

  const summaryStr = `written=${arity}(${stubDates.join(',')})`
  const summarySha = Array.from(
    new Uint8Array(await crypto.subtle.digest('SHA-256', new TextEncoder().encode(JSON.stringify(summaryStr)))),
    (v) => v.toString(16).padStart(2, '0'),
  ).join('')
  await pvMod.verifyPostVerifyOwnerEvidence(stubEnv, 'signal-strength-buckets', '2026-12-20', {
    status: 'ok',
    summary: summaryStr,
    evidence: {
      schema: 'post-verify-signal-buckets-v1',
      task: 'signal-strength-buckets',
      date: '2026-12-20',
      acks: { ack_count: 1, ack_chain_sha256: 'b'.repeat(64), operations: [], owners: [] },
      writtenDates: stubDates,
      summary_sha256: summarySha,
    },
  })
  if (pvLearnCap.captured.length !== 1) {
    throw new Error(`Expected 1 signal_strength_bucket_daily_v1 SQL query, got ${pvLearnCap.captured.length}`)
  }
  runtimeD1ByKey['learning:read:5f8195275e9fc664'] = pvLearnCap.captured[0]

  // 4. retentionExactRows.ts + retentionSourceProtection.ts + retentionMarketScan.ts + retentionArchiveOnly.ts
  const retRel = 'worker/src/lib/retentionExactRows.ts'
  const protRel = 'worker/src/lib/retentionSourceProtection.ts'
  const scanRel = 'worker/src/lib/retentionMarketScan.ts'
  const archRel = 'worker/src/lib/retentionArchiveOnly.ts'

  const retMod = modules[retRel] as {
    PG_RETENTION_KEY_COLUMN_BY_TABLE: Record<string, 'id' | 'legacy_rowid'>
    buildExactRetentionDelete: (src: Record<string, unknown>, rows: Record<string, unknown>[]) => { sql: string; rowsJson: string }
    buildExactRetentionDeleteRowLockPg: (dom: string, tbl: string, keyCol: 'id' | 'legacy_rowid') => string
    buildExactRetentionDeletePg: (
      src: Record<string, unknown>,
      rows: Record<string, unknown>[],
      opts?: Record<string, unknown>,
    ) => {
      sql: string
      rowsJson: string
      lockTimeoutSql: string
      advisoryLockSql: string
      rowLockSql: string
      lockParams: [string, string]
    }
    buildRetentionBacklogProbe: (src: Record<string, unknown>, afterCursor: boolean) => string
    buildRetentionBacklogProbePg: (src: Record<string, unknown>, afterCursor: boolean, opts?: Record<string, unknown>) => string
    buildBoundedRetentionSelect: (src: Record<string, unknown>, cols: string[]) => string
    buildBoundedRetentionSelectPg: (src: Record<string, unknown>, cols: string[], opts?: Record<string, unknown>) => string
  }
  const protMod = modules[protRel] as {
    recentMarketRows: (t: string, k: string, c?: number) => string
    recentMarketRowsPg: (t: string, k: string, c?: number) => string
    fundamentalAnchorEligibility: (d: string) => string
    fundamentalAnchorEligibilityPg: (d: string) => string
    fundamentalAnchorScanEligibility: (d: string) => string
    fundamentalAnchorScanEligibilityPg: (d: string) => string
    EXECUTION_EVENT_ELIGIBILITY: string
    EXECUTION_EVENT_ELIGIBILITY_PG: string
    EXECUTION_LEG_ELIGIBILITY: string
    EXECUTION_LEG_ELIGIBILITY_PG: string
    EXECUTION_INTENT_ELIGIBILITY: string
    EXECUTION_INTENT_ELIGIBILITY_PG: string
    pendingBuyItemsEligibilityPg: (d: string) => string
  }
  const scanMod = modules[scanRel] as {
    recentMarketRowsScan: (t: string, k: string, c?: number) => string
    recentMarketRowsScanPg: (t: string, k: string, c?: number) => string
    recentMarketRowsArchiveDateBound: (t: string, k: string, c?: number) => string
    recentMarketRowsArchiveDateBoundPg: (t: string, k: string, c?: number) => string
    recentMarketRowsArchiveScan: (t: string, k: string, c?: number) => string
    recentMarketRowsArchiveScanPg: (t: string, k: string, c?: number) => string
  }
  const archMod = modules[archRel] as {
    RETENTION_ARCHIVE_ONLY_POLICY_IDS: readonly string[]
    retentionR2PolicyConfig: (id: string) => { store: 'r2'; sources: Record<string, unknown>[] } | null
    retentionSourceAtCutoff: (src: Record<string, unknown>, cutoffDate: string) => Record<string, unknown>
  }

  // Register retention predicate fragments (D1 + PG) for inventory/catalog SHA lock
  runtimeD1ByKey['market:read:9b08d67dd62bf8a5'] = protMod.recentMarketRows('stock_prices', 'stock_id')
  pgBuilders[protRel]['recentMarketRowsPg(stock_prices,stock_id)'] = protMod.recentMarketRowsPg('stock_prices', 'stock_id')

  runtimeD1ByKey['market:read:a7a2d6ca27b88f69'] = protMod.fundamentalAnchorEligibility(PROTECTED9_CUTOFF)
  pgBuilders[protRel][`fundamentalAnchorEligibilityPg(${PROTECTED9_CUTOFF})`] = protMod.fundamentalAnchorEligibilityPg(PROTECTED9_CUTOFF)

  runtimeD1ByKey['market:read:5dbaf2bf985d14ab'] = protMod.fundamentalAnchorScanEligibility(PROTECTED9_CUTOFF)
  pgBuilders[protRel][`fundamentalAnchorScanEligibilityPg(${PROTECTED9_CUTOFF})`] = protMod.fundamentalAnchorScanEligibilityPg(PROTECTED9_CUTOFF)

  runtimeD1ByKey['execution:read:35218768c2c3f068'] = protMod.EXECUTION_EVENT_ELIGIBILITY
  runtimeD1ByKey['execution:read:7128f8f8c15ec827'] = protMod.EXECUTION_LEG_ELIGIBILITY
  runtimeD1ByKey['execution:read:26a83023dc10f081'] = protMod.EXECUTION_INTENT_ELIGIBILITY
  runtimeD1ByKey['execution:read:13a399151c99ff8a'] = protMod.EXECUTION_LEG_ELIGIBILITY

  runtimeD1ByKey['market:read:4ece388c6346a045'] = scanMod.recentMarketRowsScan('stock_prices', 'stock_id')
  pgBuilders[scanRel]['recentMarketRowsScanPg(stock_prices,stock_id)'] = scanMod.recentMarketRowsScanPg('stock_prices', 'stock_id')

  runtimeD1ByKey['market:read:2fae1ad32cdaebaf'] = scanMod.recentMarketRowsArchiveDateBound('stock_prices', 'stock_id')
  pgBuilders[scanRel]['recentMarketRowsArchiveDateBoundPg(stock_prices,stock_id)'] = scanMod.recentMarketRowsArchiveDateBoundPg('stock_prices', 'stock_id')

  runtimeD1ByKey['market:read:935be8e9ca3d7986'] = scanMod.recentMarketRowsArchiveScan('stock_prices', 'stock_id')
  pgBuilders[scanRel]['recentMarketRowsArchiveScanPg(stock_prices,stock_id)'] = scanMod.recentMarketRowsArchiveScanPg('stock_prices', 'stock_id')

  runtimeD1ByKey['market:read:fd3a6295b8a40cc5'] = scanMod.recentMarketRowsArchiveDateBound('stock_prices', 'stock_id')
  pgBuilders[scanRel]['recentMarketRowsArchiveDateBoundPg(retentionMarketDates)'] = scanMod.recentMarketRowsArchiveDateBoundPg('stock_prices', 'stock_id')

  pgBuilders[archRel][`pendingBuyItemsEligibilityPg(${PROTECTED9_CUTOFF})`] = protMod.pendingBuyItemsEligibilityPg(PROTECTED9_CUTOFF)

  const simpleSource = {
    datasetId: 'paper_execution_events',
    sourceDomain: 'paper',
    fromSql: 'paper_execution_events',
    selectSql: 'paper_execution_events.*',
    dateExpression: 'paper_execution_events.trade_date',
    keyExpression: 'paper_execution_events.rowid',
    eligibilitySql: '1=1',
    deleteTable: 'paper_execution_events',
    deleteKeyColumn: 'rowid',
    indexHint: 'idx_paper_execution_events_date',
  }
  const twoStageSource = {
    datasetId: 'paper_execution_events',
    sourceDomain: 'paper',
    fromSql: 'paper_execution_events',
    selectSql: 'paper_execution_events.*',
    dateExpression: 'paper_execution_events.trade_date',
    keyExpression: 'paper_execution_events.rowid',
    eligibilitySql: '1=1',
    deleteTable: 'paper_execution_events',
    deleteKeyColumn: 'rowid',
    candidateDayOrder: ['event_type', 'status', 'id'],
    indexHint: 'idx_paper_execution_events_date',
  }
  const archiveScanSource = {
    datasetId: 'paper_execution_events',
    sourceDomain: 'paper',
    fromSql: 'paper_execution_events',
    selectSql: 'paper_execution_events.*',
    dateExpression: 'paper_execution_events.trade_date',
    keyExpression: 'paper_execution_events.rowid',
    eligibilitySql: '1=1',
    deleteTable: 'paper_execution_events',
    deleteKeyColumn: 'rowid',
    archiveScan: {
      eligibilitySql: "paper_execution_events.status IN ('filled', 'skipped')",
      dateBoundSql: "(SELECT MAX(trade_date) FROM paper_execution_events WHERE status = 'keep_anchor')",
    },
  }
  const archiveScanPgOpts = {
    pgDomain: 'paper',
    pgKeyColumn: 'id',
    pgArchiveScan: {
      eligibilitySql: "paper.paper_execution_events.status IN ('filled', 'skipped')",
      dateBoundSql: "(SELECT MAX(trade_date) FROM paper.paper_execution_events WHERE status = 'keep_anchor')",
    },
  }
  const sampleRetentionColumns = [
    'id', 'account_id', 'trade_date', 'symbol', 'side',
    'event_type', 'status', 'reason', 'detail_json',
    'order_id', 'pending_run_id', 'source', 'created_at',
  ]
  const sampleDeleteRows = [
    {
      __cursor_key: 101,
      __archive_date: '2026-01-01',
      id: 101,
      account_id: 1,
      trade_date: '2026-01-01',
      symbol: '2330',
      side: 'buy',
      event_type: 'paper_order',
      status: 'filled',
      reason: 'manual_buy',
      detail_json: '{"k":"v"}',
      order_id: 1,
      pending_run_id: null,
      source: 'manual',
      created_at: '2026-01-01 01:00:00',
    },
  ]
  const pgSimpleOpts = { pgDomain: 'paper', pgKeyColumn: 'id' as const }

  const delPgRes = retMod.buildExactRetentionDeletePg(simpleSource, sampleDeleteRows, pgSimpleOpts)
  runtimeD1ByKey['multi_domain:write:37ecd834b9e17495'] = retMod.buildExactRetentionDelete(simpleSource, sampleDeleteRows).sql
  pgBuilders[retRel]['buildExactRetentionDeletePg(simple)'] = delPgRes.sql

  runtimeD1ByKey['multi_domain:read:77c0d8996c54cf83'] = retMod.buildRetentionBacklogProbe(twoStageSource, true)
  pgBuilders[retRel]['buildRetentionBacklogProbePg(twoStage,true)'] = retMod.buildRetentionBacklogProbePg(twoStageSource, true, pgSimpleOpts)

  runtimeD1ByKey['multi_domain:read:7e660e637a6eaf9a'] = retMod.buildRetentionBacklogProbe(simpleSource, true)
  pgBuilders[retRel]['buildRetentionBacklogProbePg(simple,true)'] = retMod.buildRetentionBacklogProbePg(simpleSource, true, pgSimpleOpts)

  runtimeD1ByKey['multi_domain:read:7e660e637a6eaf9a:archive_scan'] = retMod.buildRetentionBacklogProbe(archiveScanSource, false)
  pgBuilders[retRel]['buildRetentionBacklogProbePg(archiveScan,false)'] = retMod.buildRetentionBacklogProbePg(archiveScanSource, false, archiveScanPgOpts)

  runtimeD1ByKey['multi_domain:read:ee2228931b5d584c'] = retMod.buildBoundedRetentionSelect(twoStageSource, sampleRetentionColumns)
  pgBuilders[retRel]['buildBoundedRetentionSelectPg(twoStage)'] = retMod.buildBoundedRetentionSelectPg(twoStageSource, sampleRetentionColumns, pgSimpleOpts)

  runtimeD1ByKey['multi_domain:read:72219b82333d7394'] = retMod.buildBoundedRetentionSelect(simpleSource, sampleRetentionColumns)
  pgBuilders[retRel]['buildBoundedRetentionSelectPg(simple)'] = retMod.buildBoundedRetentionSelectPg(simpleSource, sampleRetentionColumns, pgSimpleOpts)

  runtimeD1ByKey['multi_domain:read:72219b82333d7394:archive_scan'] = retMod.buildBoundedRetentionSelect(archiveScanSource, sampleRetentionColumns)
  pgBuilders[retRel]['buildBoundedRetentionSelectPg(archiveScan)'] = retMod.buildBoundedRetentionSelectPg(archiveScanSource, sampleRetentionColumns, archiveScanPgOpts)

  const retentionRowLocks = {
    paper_execution_events_id: delPgRes.rowLockSql,
    canonical_fundamental_features_legacy_rowid: retMod.buildExactRetentionDeleteRowLockPg(
      'market',
      'canonical_fundamental_features',
      'legacy_rowid',
    ),
  }

  // F3: Generate all 3 PG SQL statements (delete + probe + select) + rowLockSql for ALL 48 real
  // non-legacy production sources from retentionR2PolicyConfig (NO manual opts overrides!)
  const all48RetentionSources: Array<Record<string, unknown>> = []
  const protected9Tables: Record<string, Record<string, unknown>> = {}
  const PROTECTED9_NAMES = new Set([
    'stock_prices',
    'technical_indicators',
    'chip_data',
    'margin_data',
    'canonical_fundamental_features',
    'broker_execution_events',
    'broker_execution_legs',
    'broker_execution_intents',
    'pending_buy_items',
  ])
  const PROTECTED9_COLUMNS: Record<string, string[]> = {
    stock_prices: ['id', 'stock_id', 'date', 'close'],
    technical_indicators: ['id', 'stock_id', 'date', 'rsi14'],
    chip_data: ['id', 'symbol', 'date', 'foreign_net'],
    margin_data: ['id', 'stock_id', 'date', 'margin_balance'],
    canonical_fundamental_features: ['stock_id', 'period', 'source', 'as_of_date', 'available_date', 'lineage_json'],
    broker_execution_events: ['event_id', 'intent_id', 'leg_id', 'event_time', 'event_type', 'event_status'],
    broker_execution_legs: ['leg_id', 'intent_id', 'status', 'created_at'],
    broker_execution_intents: ['intent_id', 'trade_date', 'status'],
    pending_buy_items: ['id', 'run_id', 'symbol', 'created_at'],
  }

  for (const policyId of archMod.RETENTION_ARCHIVE_ONLY_POLICY_IDS) {
    if (policyId === 'legacy_hot_r2_v1') continue
    const cfg = archMod.retentionR2PolicyConfig(policyId)
    if (!cfg) continue
    for (const rawSrc of cfg.sources) {
      const src = archMod.retentionSourceAtCutoff(rawSrc, PROTECTED9_CUTOFF)
      const tableName = String(src.deleteTable ?? src.fromSql)
      const domain = String(src.sourceDomain)
      const pgKeyCol = retMod.PG_RETENTION_KEY_COLUMN_BY_TABLE[tableName]
      const dateExpr = String(src.dateExpression)
      const dateCol = dateExpr.includes('.') ? dateExpr.split('.')[1] : dateExpr
      const drainSrc = {
        ...src,
        deleteTable: tableName,
        deleteKeyColumn: 'rowid',
      }
      const cols = PROTECTED9_COLUMNS[tableName] ?? [dateCol]
      const dummyRow: Record<string, unknown> = {
        __cursor_key: 1,
        __archive_date: '2026-01-01',
      }
      for (const c of cols) {
        dummyRow[c] = c === 'id' || c === 'stock_id' || c === 'run_id' ? 1 : '2026-01-01'
      }
      const delPg = retMod.buildExactRetentionDeletePg(drainSrc, [dummyRow])
      const probePg = retMod.buildRetentionBacklogProbePg(src, false)
      const selectPg = retMod.buildBoundedRetentionSelectPg(drainSrc, cols)
      all48RetentionSources.push({
        policyId,
        datasetId: String(src.datasetId),
        sourceDomain: domain,
        tableName,
        pgKeyCol,
        deleteSql: delPg.sql,
        rowLockSql: delPg.rowLockSql,
        probeSql: probePg,
        selectSql: selectPg,
      })

      if (PROTECTED9_NAMES.has(tableName)) {
        const entry: Record<string, unknown> = {
          policyId,
          datasetId: String(src.datasetId),
          sourceDomain: domain,
          tableName,
          pgKeyCol,
          columns: cols,
          selectD1: retMod.buildBoundedRetentionSelect(drainSrc, cols),
          selectPg,
          probeD1: retMod.buildRetentionBacklogProbe(src, false),
          probePg,
          deleteD1: retMod.buildExactRetentionDelete(drainSrc, [dummyRow]).sql,
          deletePg: delPg.sql,
          rowLockSql: delPg.rowLockSql,
        }
        // Also capture non-archiveScan scanEligibilitySql path for the 4 market tables
        if (src.archiveScan && src.scanEligibilitySql) {
          const scanOnlySrc = { ...drainSrc, archiveScan: undefined }
          entry.scanSelectD1 = retMod.buildBoundedRetentionSelect(scanOnlySrc, cols)
          entry.scanSelectPg = retMod.buildBoundedRetentionSelectPg(scanOnlySrc, cols)
        }
        protected9Tables[tableName] = entry
      }
    }
  }

  // F3 fail-closed checks: unregistered subquery / rowid / unary + MUST throw retention_pg_condition_required
  const failClosedErrors: Record<string, string> = {}
  const badSubquerySource = {
    ...simpleSource,
    eligibilitySql: 'EXISTS (SELECT 1 FROM unknown_helper_table u WHERE u.id = paper_execution_events.id)',
  }
  for (const [name, fn] of [
    ['delete', () => retMod.buildExactRetentionDeletePg(badSubquerySource, sampleDeleteRows)],
    ['probe', () => retMod.buildRetentionBacklogProbePg(badSubquerySource, false)],
    ['select', () => retMod.buildBoundedRetentionSelectPg(badSubquerySource, sampleRetentionColumns)],
  ] as const) {
    try {
      fn()
      failClosedErrors[name] = 'DID_NOT_THROW'
    } catch (e) {
      failClosedErrors[name] = e instanceof Error ? e.message : String(e)
    }
  }

  // 5. worker/src/routes/paper.ts — PG builders
  const paperRel = 'worker/src/routes/paper.ts'
  const paperMod = modules[paperRel] as Record<string, (...args: number[]) => string>
  for (const bName of [
    'buildPaperPendingBuyChipDataPgSql',
    'buildPaperPendingBuyBrokerRankPgSql',
    'buildPaperPendingBuyBrokerFlowPgSql',
    'buildPaperPendingBuyRecommendationsPgSql',
    'buildPaperPendingBuyEnsembleForecastPgSql',
    'buildPaperPendingBuyPerModelPredictionsPgSql',
  ]) {
    pgBuilders[paperRel][`${bName}(${arity})`] = paperMod[bName](arity)
  }
  pgBuilders[paperRel][`buildPaperPositionsBuyOrdersPgSql(${arity},80)`] = paperMod.buildPaperPositionsBuyOrdersPgSql(arity, 80)

  process.stdout.write(
    JSON.stringify({
      pgConsts,
      pgBuilders,
      runtimeD1ByKey,
      retentionRowLocks,
      all48RetentionSources,
      protected9Tables,
      failClosedErrors,
    }),
  )
}

main().catch((err) => {
  console.error(err)
  process.exit(1)
})
