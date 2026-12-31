import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import { DatabaseSync } from 'node:sqlite'
import { mock, test } from 'node:test'
import { createAdminTriggerRoutes } from '../routes/adminTriggerRoutes'
import { buildAdminWorkerDomainTaskMap } from './adminTriggerWorkerDomainTasks'
import {
  AUDIT_JSON_ARCHIVE_CONFIRM_PHRASE,
  AUDIT_JSON_CORE_DAILY_RECO_GATE_KEY,
  AUDIT_JSON_PAPER_FILTER_AUDIT_GATE_KEY,
  AUDIT_JSON_PAPER_PENDING_ITEMS_GATE_KEY,
  AUDIT_JSON_REF_V2_GATE_KEY,
  buildAuditJsonCandidateQuery,
  runAuditJsonArchiveRetention,
} from './auditJsonArchive'
import {
  PRICE_HORIZON_V2_FLOOR_DATASET,
  loadMarketReleasedDateFloor,
  loadReleasedDateFloor,
  raiseReleasedDateFloorStatement,
} from './learningReleasedDateFloor'
import {
  O4_NOOP_ITEMS_SELECT_SQL,
  O4_NOOP_RUNS_SELECT_SQL,
  O4_TICKET_TERMINAL_45D_SQL,
  runOpsNoopRetentionCleanup,
  runOpsTicketTerminal45dCleanup,
} from './localMaintenance'
import { CAPACITY_HISTORY_DAYS, CAPACITY_HISTORY_SQL } from '../monitoring/capacity'
import {
  RETENTION_ARCHIVE_ONLY_DEFAULT_POLICY_IDS,
  buildRetentionArchiveOnlyQuery,
  retentionArchiveOnlyBinds,
  retentionR2PolicyConfig,
  retentionSourceAtCutoff,
  runRetentionArchiveOnly,
} from './retentionArchiveOnly'
import {
  ARCHIVED_STATUS_LABEL,
  loadArchivedPendingBuyItemIds,
  loadDrainedDatasetArchiveStatus,
  loadMarketDatasetArchiveStatus,
  sanitizeDailyRecommendationAuditFields,
} from './retentionArchivedDisplay'
import {
  EVENING_CHAIN_STAGE_GUARD_SQL,
  auditTargetsRequireEveningChainGuard,
  checkEveningChainClosedForRetention,
  drainRequestRequiresEveningChainGuard,
  enforceEveningChainGuardForTask,
  resolveEveningChainBusinessDate,
} from './retentionEveningChainGuard'
import { EVENING_CHAIN_OVERNIGHT_REQUIRED_STAGES } from './pipelineL3SealAcceptance'
import { buildBoundedRetentionSelect, buildExactRetentionDelete, buildRetentionBacklogProbe } from './retentionExactRows'
import { seedOpsRetentionDefaults } from './domainSchemaReplay.testSupport'
import { RETENTION_HOT_WINDOW_DRAIN_CONFIRM_PHRASE, runRetentionHotWindowDrain } from './retentionHotWindowDrain'
import {
  GATED_DRAIN_POLICY_IDS,
  MARKET_SHORT_DRAIN_POLICY_ID,
  OPS_FUNNEL_DRAIN_POLICY_ID,
  PAPER_PROCESS_DRAIN_POLICY_ID,
  POLICY_DRAIN_SPECS,
  isOpsMaintenanceGateActive,
  loadPolicyDrainGates,
  resolvePolicyDrainSource,
} from './retentionLearningDrainGates'
import { SESSION_CUTOFF_SQL, resolveSessionCutoffDate } from './retentionSessionCutoff'
import { releaseArchivedRows } from './retentionSourceRelease'
import { parseDailyRecommendationAuditPointer } from './screenerEvidenceResolver'
import {
  STEADY_STATE_SESSIONS_SQL,
  STORAGE_STEADY_STATE_EXEMPTIONS,
  detectSteadyStateAlerts,
  evaluateStorageSteadyState,
} from './storageSteadyState'
import { STRATEGY_MULTI_HORIZON_PROJECTION_VERSION } from './priceHorizonProjection'
import { retireRejectedOutcomes } from './strategyMultiHorizonOutcomes'
import { filterRowsAboveReleasedFloor } from '../../../tools/screener_funnel_universe_backfill'

function wrapSqlite(db: DatabaseSync): D1Database {
  const prep = (sql: string) => {
    let binds: unknown[] = []
    const stmt: any = {
      bind: (...args: unknown[]) => { binds = args; return stmt },
      first: async (col?: string) => {
        const row = db.prepare(sql).get(...(binds as any[])) as Record<string, unknown> | undefined
        if (!row) return null
        return col ? row[col] ?? null : row
      },
      all: async () => {
        const isWrite = /^\s*(INSERT|UPDATE|DELETE|WITH\b[\s\S]*?\bDELETE\b)/i.test(sql)
        if (isWrite && !/\bRETURNING\b/i.test(sql)) {
          const r = db.prepare(sql).run(...(binds as any[]))
          return { success: true, results: [], meta: { changes: Number(r.changes ?? 0) } }
        }
        const results = db.prepare(sql).all(...(binds as any[]))
        return { success: true, results, meta: { changes: results.length } }
      },
      run: async () => {
        const r = db.prepare(sql).run(...(binds as any[]))
        return { success: true, meta: { changes: Number(r.changes ?? 0) } }
      },
      _sql: () => sql,
      _binds: () => binds,
    }
    return stmt
  }
  return {
    prepare: prep,
    batch: async (stmts: any[]) => {
      db.exec('BEGIN')
      try {
        const out = []
        for (const s of stmts) {
          const sql = s._sql()
          const binds = s._binds()
          if (/\bRETURNING\b/i.test(sql)) {
            const results = db.prepare(sql).all(...(binds as any[]))
            out.push({ success: true, results, meta: { changes: results.length } })
          } else if (/^\s*SELECT\b/i.test(sql)) {
            const results = db.prepare(sql).all(...(binds as any[]))
            out.push({ success: true, results, meta: { changes: 0 } })
          } else {
            const r = db.prepare(sql).run(...(binds as any[]))
            out.push({ success: true, results: [], meta: { changes: Number(r.changes ?? 0) } })
          }
        }
        db.exec('COMMIT')
        return out
      } catch (err) {
        db.exec('ROLLBACK')
        throw err
      }
    },
    exec: async (sql: string) => { db.exec(sql); return { count: 0, duration: 0 } },
    dump: async () => new ArrayBuffer(0),
  } as unknown as D1Database
}

function createMemoryR2(): any {
  const store = new Map<string, string>()
  return {
    put: async (key: string, value: string | ArrayBuffer) => {
      store.set(key, typeof value === 'string' ? value : new TextDecoder().decode(value))
      return { key } as any
    },
    get: async (key: string) => {
      const val = store.get(key)
      if (val == null) return null
      return { text: async () => val, arrayBuffer: async () => new TextEncoder().encode(val).buffer } as any
    },
    delete: async (key: string | string[]) => {
      for (const k of Array.isArray(key) ? key : [key]) store.delete(k)
    },
  }
}

function createMemoryKv(initial: Record<string, unknown> = {}): KVNamespace {
  const map = new Map<string, string>(
    Object.entries(initial).map(([k, v]) => [k, typeof v === 'string' ? v : JSON.stringify(v)]),
  )
  return {
    get: async (key: string, type?: string) => {
      const val = map.get(key)
      if (val == null) return null
      return type === 'json' ? JSON.parse(val) : val
    },
    put: async (key: string, value: string) => { map.set(key, value) },
    delete: async (key: string) => { map.delete(key) },
  } as unknown as KVNamespace
}

function loadDomainDb(domain: 'ops' | 'paper' | 'core' | 'market' | 'learning'): DatabaseSync {
  const db = new DatabaseSync(':memory:')
  db.exec('PRAGMA foreign_keys = ON;')
  db.exec(readFileSync(`domain-schemas/${domain}.sql`, 'utf8'))
  if (domain === 'ops') {
    // Apply ops 0001/0007 baseline policies + ops 0031 PR-1 draft gates (skip ALTER TABLE since ops.sql already has hot_window_unit).
    seedOpsRetentionDefaults(db)
    const m31 = readFileSync('domain-migrations/ops/0031_d1_retention_batch_pr1.sql', 'utf8')
      .replace(/ALTER TABLE[\s\S]*?;/m, '')
    db.exec(m31)
  }
  return db
}

function explain(db: DatabaseSync, sql: string, binds: unknown[] = []): string[] {
  return (db.prepare(`EXPLAIN QUERY PLAN ${sql}`).all(...(binds as any[])) as Array<{ detail: string }>)
    .map((r) => String(r.detail))
}

function assertNoLargeTableScan(plan: string[], allowedScanTables: string[] = []): void {
  for (const line of plan) {
    const m = /^SCAN\s+([A-Za-z0-9_]+)/i.exec(line.trim())
    if (!m) continue
    const tbl = m[1].toLowerCase()
    if (
      allowedScanTables.includes(tbl)
      || tbl.startsWith('sqlite_')
      || tbl === 'json_each'
      || tbl === 'backed_up'
      || tbl === 'expected'
      || tbl === 'matched'
      || tbl === 'budgeted'
      || tbl === 'candidates'
      || tbl === 'key_page'
      || tbl === 'k'
      || tbl === 'b'
      || tbl === 'day'
    ) continue
    assert.fail(`Unexpected full table SCAN in EXPLAIN QUERY PLAN:\n${plan.join('\n')}`)
  }
}

test('1.A.3 session cutoff resolves exact trading sessions across weekends and 2027 Lunar New Year', async () => {
  const db = loadDomainDb('market')
  try {
    // Seed weekdays from 2026-09-01 to 2027-03-31 excluding 2027 CNY holiday (2027-02-04..2027-02-14).
    const ins = db.prepare('INSERT INTO market_trading_sessions(session_date, source, sample_size) VALUES (?, ?, 100)')
    const sessions: string[] = []
    for (let ts = Date.parse('2026-09-01T00:00:00Z'); ts <= Date.parse('2027-03-31T00:00:00Z'); ts += 86_400_000) {
      const dt = new Date(ts)
      const dow = dt.getUTCDay()
      const iso = dt.toISOString().slice(0, 10)
      if (dow === 0 || dow === 6) continue
      if (iso >= '2027-02-04' && iso <= '2027-02-14') continue // 2027 CNY holiday gap
      sessions.push(iso)
      ins.run(iso, 'test')
    }
    const d1 = wrapSqlite(db)
    const businessDate = '2027-03-01'
    const cutoff90 = await resolveSessionCutoffDate(d1, businessDate, 90)
    const eligible = sessions.filter((s) => s <= businessDate)
    assert.equal(cutoff90, eligible[eligible.length - 90])
    assert.ok(cutoff90 < '2027-02-04', '90-session window crosses 2027 CNY holiday gap cleanly')

    const plan = explain(db, SESSION_CUTOFF_SQL, [businessDate, 89])
    assert.ok(plan.some((l) => /SEARCH market_trading_sessions USING COVERING INDEX/i.test(l)), plan.join('\n'))
    assertNoLargeTableScan(plan)

    // Card #815 Defect 1: fewer than N sessions means no data exceeds hot window -> returns null (0 rows deletable).
    assert.equal(await resolveSessionCutoffDate(d1, businessDate, 500), null)
    // Invalid inputs still fail closed.
    await assert.rejects(() => resolveSessionCutoffDate(d1, 'not-a-date', 90), /retention_session_cutoff_date_invalid/)
    await assert.rejects(() => resolveSessionCutoffDate(d1, businessDate, 0), /retention_session_cutoff_count_invalid/)
  } finally {
    db.close()
  }
})

test('Card #815 Defect 1: insufficient trading sessions skips 250-session dataset with 0 rows while continuing 90-session datasets', async () => {
  const ops = loadDomainDb('ops')
  const market = loadDomainDb('market')
  try {
    // Seed 188 trading sessions (matching prod 2026-12-13 where 250-session tw_business_indicators lacked calendar depth).
    const insSess = market.prepare('INSERT INTO market_trading_sessions(session_date, source, sample_size) VALUES (?, ?, 100)')
    const sessions: string[] = []
    for (let ts = Date.parse('2026-03-11T00:00:00Z'); sessions.length < 188; ts += 86_400_000) {
      const dt = new Date(ts)
      if (dt.getUTCDay() === 0 || dt.getUTCDay() === 6) continue
      const iso = dt.toISOString().slice(0, 10)
      sessions.push(iso)
      insSess.run(iso, 'finlab')
    }
    const businessDate = sessions[sessions.length - 1]
    market.exec(`
      INSERT INTO sector_flow(date, sector, foreign_net, trust_net, total_net) VALUES
        ('2026-03-12', 'semi', 100, 50, 150),
        ('${businessDate}', 'semi', 200, 60, 260);
      INSERT INTO canonical_regime_context_daily(date, dataset, field, category, source, value, lineage_json, as_of_date) VALUES
        ('2026-03-12', 'tw_margin', 'balance', 'all', 'finlab', 1.0, '{}', '2026-03-12'),
        ('2026-03-12', 'tw_business_indicators', 'score', 'all', 'ndc', 32.0, '{}', '2026-03-12');
      INSERT INTO canonical_broker_rank_daily(stock_id, date, rank_side, rank_no, broker_code, buy_lots, sell_lots, net_lots, lineage_json, as_of_date) VALUES
        ('2330', '2026-03-12', 'buy', 1, '9200', 100, 10, 90, '{}', '2026-03-12'),
        ('2330', '${businessDate}', 'buy', 1, '9200', 200, 20, 180, '{}', '${businessDate}');
    `)
    ops.exec(`UPDATE data_retention_dataset_gates SET status='active', action='archive_delete'
      WHERE policy_id='market_short_hot_v1'`)

    const res = await runRetentionHotWindowDrain(
      {
        MULTI_D1_ACTIVE_DOMAINS: 'ops,market', MULTI_D1_STRICT: 'true',
        OPS_DB: wrapSqlite(ops), MARKET_DB: wrapSqlite(market), ARTIFACTS: createMemoryR2(),
      } as any,
      {
        businessDate,
        policyIds: [MARKET_SHORT_DRAIN_POLICY_ID],
        datasetIds: [
          'sector_flow',
          'canonical_regime_context_daily',
          'canonical_regime_context_tw_business_indicators',
          'canonical_broker_rank_daily',
        ],
        confirmPhrase: RETENTION_HOT_WINDOW_DRAIN_CONFIRM_PHRASE,
      },
    )
    assert.equal(res.status, 'success')
    assert.equal(res.deleted_rows, 3, 'sector_flow + tw_margin + broker_rank drain while 250-session tw_business_indicators skips with 0 rows')
    const policy = res.policies[0]
    const bizInd = policy.datasets.find((d) => d.dataset_id === 'canonical_regime_context_tw_business_indicators')
    assert.ok(bizInd)
    assert.equal(bizInd.status, 'skipped')
    assert.equal(bizInd.deleted_rows, 0)
    assert.equal(bizInd.cutoff_date, null)
    assert.equal(bizInd.backlog_remaining, false)
    assert.equal(policy.dataset_cutoffs.canonical_regime_context_tw_business_indicators, null)
    // Dataset AFTER tw_business_indicators in the loop MUST still have drained!
    const broker = policy.datasets.find((d) => d.dataset_id === 'canonical_broker_rank_daily')
    assert.equal(broker?.status, 'success')
    assert.equal(broker?.deleted_rows, 1)
    assert.equal((market.prepare("SELECT COUNT(*) n FROM canonical_regime_context_daily WHERE dataset='tw_business_indicators'").get() as any).n, 1)
    // Run ledger finalized cleanly as success (not running).
    const runs = ops.prepare("SELECT status, completed_at FROM data_retention_runs WHERE policy_id='market_short_hot_v1'").all() as any[]
    assert.equal(runs.length, 1)
    assert.equal(runs[0].status, 'success')
    assert.ok(runs[0].completed_at)
  } finally {
    ops.close(); market.close()
  }
})

test('Card #815 Defect 1: unexpected throw after beginRetentionRun finalizes data_retention_runs as status=error (never stuck in running)', async () => {
  const ops = loadDomainDb('ops')
  const market = loadDomainDb('market')
  try {
    const insSess = market.prepare('INSERT INTO market_trading_sessions(session_date, source, sample_size) VALUES (?, ?, 100)')
    for (let i = 0; i < 120; i++) {
      insSess.run(new Date(Date.parse('2026-01-01T00:00:00Z') + i * 86_400_000).toISOString().slice(0, 10), 'test')
    }
    market.exec(`
      INSERT INTO sector_flow(date, sector, foreign_net, trust_net, total_net) VALUES
        ('2026-01-05', 'semi', 100, 50, 150);
    `)
    ops.exec(`UPDATE data_retention_dataset_gates SET status='active', action='archive_delete'
      WHERE policy_id='market_short_hot_v1' AND dataset_id='sector_flow'`)

    // Wrap ops D1 so beginRetentionRun succeeds (inserting status='running') and checkpointRetentionItem's batch throws.
    const baseOps = wrapSqlite(ops)
    const failingOps: D1Database = {
      ...baseOps,
      batch: async (stmts: any[]) => {
        if (stmts.some((s) => String(s._sql?.() ?? '').includes('data_retention_run_items'))) {
          throw new Error('simulated_ops_checkpoint_failure')
        }
        return baseOps.batch(stmts)
      },
    } as unknown as D1Database

    await assert.rejects(
      () => runRetentionHotWindowDrain(
        {
          MULTI_D1_ACTIVE_DOMAINS: 'ops,market', MULTI_D1_STRICT: 'true',
          OPS_DB: failingOps, MARKET_DB: wrapSqlite(market), ARTIFACTS: createMemoryR2(),
        } as any,
        {
          businessDate: '2026-04-25',
          policyIds: [MARKET_SHORT_DRAIN_POLICY_ID],
          datasetIds: ['sector_flow'],
          confirmPhrase: RETENTION_HOT_WINDOW_DRAIN_CONFIRM_PHRASE,
        },
      ),
      /simulated_ops_checkpoint_failure/,
    )

    const run = ops.prepare("SELECT status, completed_at, last_error FROM data_retention_runs WHERE policy_id='market_short_hot_v1'").get() as any
    assert.ok(run, 'run row must exist')
    assert.equal(run.status, 'error', 'thrown run must be finalized as error, never stuck in running')
    assert.ok(run.completed_at, 'completed_at must be populated on error finalization')
    assert.match(String(run.last_error ?? ''), /simulated_ops_checkpoint_failure/)
  } finally {
    ops.close(); market.close()
  }
})

test('1.C.5 & design §8: all PR-1 gates default to draft/PAUSED and block every new dataset with 0 writes', async () => {
  const ops = loadDomainDb('ops')
  const paper = loadDomainDb('paper')
  const market = loadDomainDb('market')
  const core = loadDomainDb('core')
  const learning = loadDomainDb('learning')
  try {
    const opsD1 = wrapSqlite(ops)
    // 1. All new drain policies have draft gates and block with 0 writes even with confirm_drain.
    for (const policyId of [PAPER_PROCESS_DRAIN_POLICY_ID, OPS_FUNNEL_DRAIN_POLICY_ID, MARKET_SHORT_DRAIN_POLICY_ID] as const) {
      const cfg = retentionR2PolicyConfig(policyId)!
      const gates = await loadPolicyDrainGates(opsD1, policyId)
      for (const src of cfg.sources) {
        const res = resolvePolicyDrainSource(policyId, src, gates)
        assert.equal(res.blockedReason, 'gate_draft_archive_only', `${policyId}:${src.datasetId} must default to draft`)
      }
      const drain = await runRetentionHotWindowDrain(
        {
          MULTI_D1_ACTIVE_DOMAINS: 'ops,paper,core,market,learning', MULTI_D1_STRICT: 'true',
          OPS_DB: opsD1, PAPER_DB: wrapSqlite(paper), MARKET_DB: wrapSqlite(market),
          CORE_DB: wrapSqlite(core), LEARNING_DB: wrapSqlite(learning),
          ARTIFACTS: createMemoryR2(),
        } as any,
        {
          businessDate: '2026-12-10',
          policyIds: [policyId],
          datasetIds: cfg.sources.map((s) => s.datasetId),
          confirmPhrase: RETENTION_HOT_WINDOW_DRAIN_CONFIRM_PHRASE,
        },
      )
      assert.equal(drain.deleted_rows, 0)
      assert.equal(drain.archived_rows, 0)
      assert.equal(drain.blocked_datasets.length, cfg.sources.length)
    }

    // 2. C-2 unit mismatch fails closed even when gate is active/archive_delete.
    ops.exec(`UPDATE data_retention_dataset_gates SET status='active', action='archive_delete', hot_window_unit='days'
      WHERE policy_id='ops_funnel_hot_v1' AND dataset_id='screener_funnel_items'`)
    const opsGates = await loadPolicyDrainGates(opsD1, OPS_FUNNEL_DRAIN_POLICY_ID)
    const mismatch = resolvePolicyDrainSource(
      OPS_FUNNEL_DRAIN_POLICY_ID,
      retentionR2PolicyConfig(OPS_FUNNEL_DRAIN_POLICY_ID)!.sources[0],
      opsGates,
    )
    assert.equal(mismatch.blockedReason, 'gate_hot_unit_mismatch_days_vs_sessions')

    // 3. O-4 ops_maintenance_v1 gates default to draft (inactive).
    assert.equal(await isOpsMaintenanceGateActive(opsD1, 'scheduler_execution_tickets_v1', 45, 'days'), false)
    assert.equal(await isOpsMaintenanceGateActive(opsD1, 'data_retention_run_items_noop', 30, 'days'), false)

    // 4. P-1 and C-1 opt-in audit-json targets stay skipped even when ref-v2 KV gate is open!
    const kvWithOnlyRefV2 = createMemoryKv({ [AUDIT_JSON_REF_V2_GATE_KEY]: { mode: 'scheduled' } })
    const auditRes = await runAuditJsonArchiveRetention(
      {
        MULTI_D1_ACTIVE_DOMAINS: 'ops,paper,core,market,learning', MULTI_D1_STRICT: 'true',
        DB: opsD1, OPS_DB: opsD1, PAPER_DB: wrapSqlite(paper), CORE_DB: wrapSqlite(core),
        LEARNING_DB: wrapSqlite(learning), ARTIFACTS: createMemoryR2(), KV: kvWithOnlyRefV2,
      } as any,
      {
        businessDate: '2026-12-22',
        targets: ['pending_buy_items', 'pending_buy_filter_audit', 'daily_recommendations'],
        dryRun: false,
        confirmPhrase: AUDIT_JSON_ARCHIVE_CONFIRM_PHRASE,
      },
    )
    assert.equal(auditRes.total_archived_rows, 0)
    assert.equal(auditRes.total_scrubbed_rows, 0)
    assert.deepEqual(auditRes.tables.map((t) => [t.target, t.status, t.skipped_reason]), [
      ['pending_buy_items', 'skipped', 'target_gate_off'],
      ['pending_buy_filter_audit', 'skipped', 'target_gate_off'],
      ['daily_recommendations', 'skipped', 'target_gate_off'],
    ])

    // 5. The 10 PR-1 scheduler jobs were created PAUSED. The two MK-6a drains below were enabled on
    //    2026-12-13 after the gate change and pilot (Wei go, board#631); every other PR-1 job stays PAUSED.
    const manifest = JSON.parse(readFileSync('../infra/gcp-scheduler-jobs.json', 'utf8'))
    const pr1Jobs = [
      'audit-json-retention-paper-pending', 'audit-json-retention-core',
      'retention-hot-window-drain-paper', 'retention-hot-window-drain-ops-funnel',
      'retention-hot-window-drain-market-broker-rank', 'retention-hot-window-drain-market-theme',
      'retention-hot-window-drain-market-short', 'retention-hot-window-drain-price-horizon-v2',
      'retention-hot-window-drain-pit-shadow', 'retention-hot-window-drain-learning-hot',
    ]
    const enabledAfterPilot = new Set(['retention-hot-window-drain-market-broker-rank', 'retention-hot-window-drain-market-theme'])
    for (const id of pr1Jobs) {
      const job = manifest.jobs.find((j: any) => j.id === id)
      assert.ok(job, `missing scheduler job ${id}`)
      if (enabledAfterPilot.has(id)) {
        assert.equal(job.desiredState, undefined, `${id} was enabled after its pilot and must not be PAUSED`)
      } else {
        assert.equal(job.desiredState, 'PAUSED', `${id} must be PAUSED on deploy`)
      }
    }
  } finally {
    ops.close(); paper.close(); market.close(); core.close(); learning.close()
  }
})

test('1.B EXPLAIN QUERY PLAN: 0 large-table SCAN across all PR-1 candidate, probe, delete, and capacity SQL', () => {
  const dbs = {
    ops: loadDomainDb('ops'),
    paper: loadDomainDb('paper'),
    core: loadDomainDb('core'),
    market: loadDomainDb('market'),
    learning: loadDomainDb('learning'),
  }
  try {
    // 1. Hot-window drain policies (P-2, O-1, MK-6a, L-5, L-6, LH)
    const activeGatesFor = (policyId: string) => new Map(
      Object.values(POLICY_DRAIN_SPECS[policyId]).map((spec) => [spec.dataset, {
        dataset_id: spec.dataset,
        hot_retention_days: spec.hotRetentionDays,
        hot_window_unit: spec.hotWindowUnit ?? 'days',
        action: 'archive_delete',
        status: 'active',
      }]),
    )
    const pr1LearningDatasets = new Set([
      'price_horizon_labels_v2',
      'pit_factor_shadow_daily_v1',
      'persona_opinions',
      'strategy_candidate_contexts',
      'meta_shadow_decisions',
    ])
    for (const policyId of GATED_DRAIN_POLICY_IDS) {
      const cfg = retentionR2PolicyConfig(policyId)!
      const gates = activeGatesFor(policyId)
      for (const raw of cfg.sources) {
        if (!POLICY_DRAIN_SPECS[policyId]?.[raw.datasetId]) continue
        if (POLICY_DRAIN_SPECS[policyId][raw.datasetId].codeBlockedReason) continue
        if (policyId === 'learning_lineage_v1' && !pr1LearningDatasets.has(raw.datasetId)) continue
        const resolved = resolvePolicyDrainSource(policyId, raw, gates)
        assert.equal(resolved.blockedReason, null, `${policyId}:${raw.datasetId} unexpected block: ${resolved.blockedReason}`)
        const src = retentionSourceAtCutoff(resolved.source, '2026-08-01')
        const db = dbs[src.sourceDomain as keyof typeof dbs]
        const cols = (db.prepare(`PRAGMA table_info(${src.deleteTable})`).all() as Array<{ name: string }>).map((c) => c.name)
        const selSql = buildBoundedRetentionSelect(src, cols)
        const selPlan = explain(db, selSql, ['2026-08-01', 250, 1048576])
        // paper_positions is a small table (< 30 rows) explicitly allowed by design.md §0.4
        assertNoLargeTableScan(selPlan, ['p', 'paper_positions'])

        const probeSql = buildRetentionBacklogProbe(src, false)
        const probePlan = explain(db, probeSql, ['2026-08-01'])
        assertNoLargeTableScan(probePlan, ['p', 'paper_positions'])

        const sampleRow = Object.fromEntries([
          ['__cursor_key', 1],
          ['__archive_date', '2026-07-01'],
          ...cols.map((c) => [c, null]),
        ])
        const del = buildExactRetentionDelete(src, [sampleRow])
        const delPlan = explain(db, del.sql, [del.rowsJson, '2026-08-01'])
        assertNoLargeTableScan(delPlan, ['p', 'paper_positions'])
      }
    }

    // 2. Audit-JSON P-1 & C-1 candidate queries use partial indexes
    const p1Items = buildAuditJsonCandidateQuery('pending_buy_items', '2026-11-01', 250, 1024, null)
    const p1ItemsPlan = explain(dbs.paper, p1Items.sql, p1Items.binds)
    assert.ok(p1ItemsPlan.some((l) => l.includes('idx_pending_buy_items_json_pending')), p1ItemsPlan.join('\n'))
    assert.ok(!p1ItemsPlan.some((l) => l.includes('SCAN pending_buy_items')), p1ItemsPlan.join('\n'))
    assertNoLargeTableScan(p1ItemsPlan)

    const p1Audit = buildAuditJsonCandidateQuery('pending_buy_filter_audit', '2026-11-01', 250, 1024, null)
    const p1AuditPlan = explain(dbs.paper, p1Audit.sql, p1Audit.binds)
    assert.ok(p1AuditPlan.some((l) => l.includes('idx_pending_buy_filter_audit_json_pending')), p1AuditPlan.join('\n'))
    assertNoLargeTableScan(p1AuditPlan)

    const c1Reco = buildAuditJsonCandidateQuery('daily_recommendations', '2025-12-01', 250, 1024, null)
    const c1RecoPlan = explain(dbs.core, c1Reco.sql, c1Reco.binds)
    assert.ok(c1RecoPlan.some((l) => l.includes('idx_daily_recommendations_json_pending')), c1RecoPlan.join('\n'))
    assertNoLargeTableScan(c1RecoPlan)

    // 3. O-4 ticket & no-op cleanup EXPLAIN
    const o4TicketPlan = explain(dbs.ops, O4_TICKET_TERMINAL_45D_SQL)
    assert.ok(o4TicketPlan.some((l) => /idx_scheduler_execution_tickets_business_date|idx_scheduler_execution_tickets_status/.test(l)), o4TicketPlan.join('\n'))
    assertNoLargeTableScan(o4TicketPlan)

    const o4ItemsPlan = explain(dbs.ops, O4_NOOP_ITEMS_SELECT_SQL, ['2026-11-01 00:00:00', 250])
    assert.ok(o4ItemsPlan.some((l) => l.includes('idx_retention_run_items_noop_completed')), o4ItemsPlan.join('\n'))
    assertNoLargeTableScan(o4ItemsPlan)

    const o4RunsPlan = explain(dbs.ops, O4_NOOP_RUNS_SELECT_SQL, ['learning_lineage_v1', '2026-11-01', 250])
    assert.ok(o4RunsPlan.some((l) => l.includes('idx_data_retention_runs_policy_date')), o4RunsPlan.join('\n'))
    assertNoLargeTableScan(o4RunsPlan)

    // 4. M-1 capacity & sessions EXPLAIN
    assert.equal(CAPACITY_HISTORY_DAYS, 70)
    assertNoLargeTableScan(explain(dbs.ops, CAPACITY_HISTORY_SQL, ['2026-10-01']))
    assertNoLargeTableScan(explain(dbs.market, STEADY_STATE_SESSIONS_SQL, ['2026-10-01', '2026-12-22']))
  } finally {
    Object.values(dbs).forEach((db) => db.close())
  }
})

test('1.C.4 C-1 simulation: rewrite-move scrubs all 6 W-6 cols, advances sqlite_sequence (seq===MAX(id)), frees pages', async () => {
  const ops = loadDomainDb('ops')
  const core = loadDomainDb('core')
  const learning = loadDomainDb('learning')
  try {
    ops.exec(`INSERT OR IGNORE INTO data_retention_policies VALUES
      ('audit_json_r2_v1','core','*',30,3650,'r2','archive_scrub',1,1,'active','seed',CURRENT_TIMESTAMP,CURRENT_TIMESTAMP);`)
    core.exec(`INSERT INTO stocks(id, symbol, name, market) VALUES (1, '2330', 'TSMC', 'TWSE'), (2, '2317', 'HonHai', 'TWSE');`)
    const big = (label: string) => JSON.stringify({ label, pad: 'x'.repeat(3500) })
    const ins = core.prepare(`INSERT INTO daily_recommendations
      (date, stock_id, symbol, name, rank, score, signal, confidence, reason, watch_points,
       alpha_context, alpha_allocation, ml_vote_summary, score_components)
      VALUES (?, ?, ?, ?, ?, ?, 'BUY', 0.8, ?, ?, ?, ?, ?, ?)`)
    for (let i = 0; i < 12; i++) {
      const d = `2025-01-${String(i + 1).padStart(2, '0')}`
      ins.run(d, 1, '2330', 'TSMC', 1, 0.9, 'r'.repeat(2500), big('wp'), big('ctx'), big('alloc'), big('vote'), big('sc'))
    }
    // Recent hot row (must NOT be moved or scrubbed)
    ins.run('2026-12-20', 2, '2317', 'HonHai', 2, 0.7, 'hot reason', big('wp'), big('ctx'), big('alloc'), big('vote'), big('sc'))

    const seqBefore = Number((core.prepare("SELECT seq FROM sqlite_sequence WHERE name='daily_recommendations'").get() as any).seq)
    assert.equal(seqBefore, 13)
    const freeBefore = Number((core.prepare('PRAGMA freelist_count').get() as any).freelist_count)

    const kv = createMemoryKv({ [AUDIT_JSON_CORE_DAILY_RECO_GATE_KEY]: { mode: 'manual' } })
    const res = await runAuditJsonArchiveRetention(
      {
        MULTI_D1_ACTIVE_DOMAINS: 'ops,paper,core,market,learning', MULTI_D1_STRICT: 'true',
        DB: wrapSqlite(ops), OPS_DB: wrapSqlite(ops), CORE_DB: wrapSqlite(core),
        LEARNING_DB: wrapSqlite(learning), ARTIFACTS: createMemoryR2(), KV: kv,
      } as any,
      {
        businessDate: '2026-12-22',
        targets: ['daily_recommendations'],
        limitPerTable: 50,
        dryRun: false,
        confirmPhrase: AUDIT_JSON_ARCHIVE_CONFIRM_PHRASE,
      },
    )
    assert.equal(res.total_archived_rows, 12)
    assert.equal(res.total_scrubbed_rows, 12)

    const seqAfter = Number((core.prepare("SELECT seq FROM sqlite_sequence WHERE name='daily_recommendations'").get() as any).seq)
    const maxIdAfter = Number((core.prepare('SELECT MAX(id) AS m FROM daily_recommendations').get() as any).m)
    assert.equal(seqAfter, maxIdAfter, 'design §8: sqlite_sequence.seq MUST equal MAX(id) after C-1 scrub')
    assert.equal(seqAfter, 25)
    const freeAfter = Number((core.prepare('PRAGMA freelist_count').get() as any).freelist_count)
    assert.ok(freeAfter > freeBefore, `expected freed SQLite pages after rewrite-move: before=${freeBefore} after=${freeAfter}`)

    // Verify all 6 W-6 columns carry composite (date, stock_id) pointers & scalars stayed intact.
    const moved = core.prepare("SELECT * FROM daily_recommendations WHERE date='2025-01-01' AND stock_id=1").get() as any
    assert.equal(moved.symbol, '2330')
    assert.equal(moved.rank, 1)
    assert.equal(moved.score, 0.9)
    for (const col of ['alpha_context', 'alpha_allocation', 'ml_vote_summary', 'score_components', 'watch_points', 'reason']) {
      const parsed = parseDailyRecommendationAuditPointer(moved[col], { date: '2025-01-01', stock_id: 1, blob_column: col })
      assert.equal(parsed?.archived, true)
      assert.equal(parsed?.status_label, '已封存')
    }
    // Next seed INSERT gets id === seqAfter + 1 without mismatch.
    ins.run('2026-12-21', 2, '2317', 'HonHai', 1, 0.95, 'next seed', '{}', '{}', '{}', '{}', '{}')
    const nextRow = core.prepare("SELECT id FROM daily_recommendations WHERE date='2026-12-21'").get() as any
    assert.equal(Number(nextRow.id), seqAfter + 1)
  } finally {
    ops.close(); core.close(); learning.close()
  }
})

test('PR-A P-1 candidate query selects debate_status=pending rows older than cutoff using partial index without SCAN', () => {
  const paper = loadDomainDb('paper')
  try {
    const bigTurns = JSON.stringify([{ role: 'bull', text: 'x'.repeat(1500) }])
    paper.exec(`
      INSERT INTO pending_buy_runs(id, trade_date, status) VALUES
        (1, '2026-10-01', 'ready'),
        (2, '2026-11-15', 'ready');
    `)
    paper.prepare(`
      INSERT INTO pending_buy_items(id, run_id, symbol, name, debate_status, watch_points_json, debate_turns_json, created_at)
      VALUES (?, ?, ?, ?, ?, ?, ?, ?)
    `).run(101, 1, '2330', 'TSMC', 'pending', '["support"]', bigTurns, '2026-10-01 00:30:00')
    paper.prepare(`
      INSERT INTO pending_buy_items(id, run_id, symbol, name, debate_status, watch_points_json, debate_turns_json, created_at)
      VALUES (?, ?, ?, ?, ?, ?, ?, ?)
    `).run(102, 2, '2317', 'HonHai', 'pending', '["support"]', bigTurns, '2026-11-15 00:30:00')

    const q = buildAuditJsonCandidateQuery('pending_buy_items', '2026-11-01', 250, 1024, null)
    const plan = explain(paper, q.sql, q.binds)
    assert.ok(plan.some((l) => l.includes('idx_pending_buy_items_json_pending')), plan.join('\n'))
    assert.ok(!plan.some((l) => l.includes('SCAN pending_buy_items')), plan.join('\n'))
    assertNoLargeTableScan(plan)

    const rows = paper.prepare(q.sql).all(...(q.binds as Array<string | number | null>)) as Array<{ id: number; debate_status: string }>
    assert.deepEqual(rows.map((r) => [r.id, r.debate_status]), [[101, 'pending']])
  } finally {
    paper.close()
  }
})

test('1.C.4 P-2 simulation: FK CASCADE counterexample, child-first NOT EXISTS guard, ledger whitelist, multi-account exit_shadow', async () => {
  // Counterexample: deleting pending_buy_runs directly with FK=ON silently cascades child rows without archiving!
  const counter = loadDomainDb('paper')
  try {
    counter.exec(`INSERT INTO pending_buy_runs(id, trade_date, status) VALUES (1, '2026-01-05', 'ready');
      INSERT INTO pending_buy_items(id, run_id, symbol, created_at) VALUES (10, 1, '2330', '2026-01-05 00:30:00');
      INSERT INTO pending_buy_filter_audit(id, run_id, trade_date, source_reco_date, symbol, stage, action, reason_code)
        VALUES (20, 1, '2026-01-05', '2026-01-04', '2330', 'filter', 'pass', 'ok');`)
    counter.exec('DELETE FROM pending_buy_runs WHERE id=1')
    assert.equal((counter.prepare('SELECT COUNT(*) n FROM pending_buy_items').get() as any).n, 0, 'raw DELETE cascades children')
    assert.equal((counter.prepare('SELECT COUNT(*) n FROM pending_buy_filter_audit').get() as any).n, 0)
  } finally {
    counter.close()
  }

  // Real P-2 drain: parent run blocked while children exist, succeeds in child-first order; ledger events & held symbols protected.
  const ops = loadDomainDb('ops')
  const paper = loadDomainDb('paper')
  const market = loadDomainDb('market')
  try {
    // Seed 95 trading sessions so 90-session cutoff lands around 2026-04-01.
    const insSess = market.prepare('INSERT INTO market_trading_sessions(session_date, source, sample_size) VALUES (?, ?, 100)')
    for (let i = 0; i < 200; i++) {
      const d = new Date(Date.parse('2026-01-01T00:00:00Z') + i * 86_400_000).toISOString().slice(0, 10)
      insSess.run(d, 'test')
    }
    paper.exec(`
      INSERT INTO paper_accounts(id, name) VALUES (1, 'acc1'), (2, 'acc2');
      INSERT INTO pending_buy_runs(id, trade_date, status) VALUES (1, '2026-01-05', 'ready');
      INSERT INTO pending_buy_items(id, run_id, symbol, created_at) VALUES (10, 1, '2330', '2026-01-05 00:30:00');
      INSERT INTO pending_buy_filter_audit(id, run_id, trade_date, source_reco_date, symbol, stage, action, reason_code)
        VALUES (20, 1, '2026-01-05', '2026-01-04', '2330', 'filter', 'pass', 'ok');
      INSERT INTO paper_execution_events(id, account_id, trade_date, symbol, event_type, status) VALUES
        (1, 1, '2026-01-05', '2330', 'pending_buy', 'ok'),
        (2, 1, '2026-01-05', '2330', 'paper_broker_reconciliation', 'ok'),
        (3, 1, '2026-01-05', '2330', 'live_execution_shadow', 'ok'),
        (4, 1, '2026-01-05', '2330', 'paper_order', 'ok'),
        (5, 1, '2026-01-05', '2330', 'future_unknown_ledger_v9', 'ok');
      INSERT INTO paper_positions(account_id, symbol, shares, avg_cost) VALUES (1, '2330', 1000, 900), (2, '2317', 500, 150);
      INSERT INTO exit_shadow_log(id, ts, date, caller, symbol, regime, actual_action) VALUES
        (1, '2026-01-05T09:00:00Z', '2026-01-05', 'test', '2330', 'bull', 'hold'),
        (2, '2026-01-05T09:00:00Z', '2026-01-05', 'test', '2317', 'bull', 'hold'),
        (3, '2026-01-05T09:00:00Z', '2026-01-05', 'test', '2454', 'bull', 'sell');
    `)
    ops.exec(`UPDATE data_retention_dataset_gates SET status='active', action='archive_delete'
      WHERE policy_id='paper_process_hot_v1'`)

    // Design §8 Scenario: attempting to drain pending_buy_runs alone while children still exist deletes 0 rows!
    const env = {
      MULTI_D1_ACTIVE_DOMAINS: 'ops,paper,core,market,learning', MULTI_D1_STRICT: 'true',
      OPS_DB: wrapSqlite(ops), PAPER_DB: wrapSqlite(paper), MARKET_DB: wrapSqlite(market),
      ARTIFACTS: createMemoryR2(),
    } as any
    const runsFirst = await runRetentionHotWindowDrain(env, {
      businessDate: '2026-07-15',
      policyIds: [PAPER_PROCESS_DRAIN_POLICY_ID],
      datasetIds: ['pending_buy_runs'],
      confirmPhrase: RETENTION_HOT_WINDOW_DRAIN_CONFIRM_PHRASE,
    })
    assert.equal(runsFirst.deleted_rows, 0, 'parent run must not delete while child rows still exist')
    assert.equal((paper.prepare('SELECT COUNT(*) n FROM pending_buy_runs').get() as any).n, 1)

    // Draining all P-2 datasets in policy order (child-first) archives & deletes everything cleanly.
    const full = await runRetentionHotWindowDrain(env, {
      businessDate: '2026-07-15',
      policyIds: [PAPER_PROCESS_DRAIN_POLICY_ID],
      datasetIds: ['pending_buy_filter_audit', 'pending_buy_items', 'pending_buy_runs', 'paper_execution_events', 'paper_decision_attribution', 'exit_shadow_log'],
      confirmPhrase: RETENTION_HOT_WINDOW_DRAIN_CONFIRM_PHRASE,
    })
    assert.equal(full.status, 'success')
    assert.equal((paper.prepare('SELECT COUNT(*) n FROM pending_buy_filter_audit').get() as any).n, 0)
    assert.equal((paper.prepare('SELECT COUNT(*) n FROM pending_buy_items').get() as any).n, 0)
    assert.equal((paper.prepare('SELECT COUNT(*) n FROM pending_buy_runs').get() as any).n, 0)
    // Design §8 & W-5: ledger types and unknown future event_type stay permanently.
    const remainingTypes = (paper.prepare('SELECT event_type FROM paper_execution_events ORDER BY id').all() as any[]).map((r) => r.event_type)
    assert.deepEqual(remainingTypes, ['paper_broker_reconciliation', 'live_execution_shadow', 'paper_order', 'future_unknown_ledger_v9'])
    // Q-4: both account 1 (2330) and account 2 (2317) held symbols protected; unheld 2454 deleted.
    const remainingExit = (paper.prepare('SELECT symbol FROM exit_shadow_log ORDER BY id').all() as any[]).map((r) => r.symbol)
    assert.deepEqual(remainingExit, ['2330', '2317'])
    assert.ok((paper.prepare('SELECT COUNT(*) n FROM paper_retention_releases_v1').get() as any).n >= 4)
  } finally {
    ops.close(); paper.close(); market.close()
  }
})

test('1.C.4 O-1 simulation & Q-8 backfill floor: preserves screener_funnel_runs, final_selection, and scoring', async () => {
  const ops = loadDomainDb('ops')
  const market = loadDomainDb('market')
  try {
    const insSess = market.prepare('INSERT INTO market_trading_sessions(session_date, source, sample_size) VALUES (?, ?, 100)')
    for (let i = 0; i < 120; i++) {
      insSess.run(new Date(Date.parse('2026-01-01T00:00:00Z') + i * 86_400_000).toISOString().slice(0, 10), 'test')
    }
    ops.exec(`
      INSERT INTO screener_funnel_runs(run_id, date, status) VALUES ('run-old', '2026-01-05', 'success');
      INSERT INTO screener_funnel_items(run_id, date, symbol, stage, decision, reason_code) VALUES
        ('run-old', '2026-01-05', '2330', 'universe', 'pass', 'ok'),
        ('run-old', '2026-01-05', '2330', 'layer1', 'pass', 'ok'),
        ('run-old', '2026-01-05', '2330', 'scoring', 'pass', 'ok'),
        ('run-old', '2026-01-05', '2330', 'final_selection', 'pass', 'ok');
      UPDATE data_retention_dataset_gates SET status='active', action='archive_delete'
        WHERE policy_id='ops_funnel_hot_v1' AND dataset_id='screener_funnel_items';
    `)
    const res = await runRetentionHotWindowDrain(
      { MULTI_D1_ACTIVE_DOMAINS: 'ops,paper,core,market,learning', MULTI_D1_STRICT: 'true', OPS_DB: wrapSqlite(ops), MARKET_DB: wrapSqlite(market), ARTIFACTS: createMemoryR2() } as any,
      {
        businessDate: '2026-04-25',
        policyIds: [OPS_FUNNEL_DRAIN_POLICY_ID],
        datasetIds: ['screener_funnel_items'],
        confirmPhrase: RETENTION_HOT_WINDOW_DRAIN_CONFIRM_PHRASE,
      },
    )
    assert.equal(res.status, 'success')
    assert.equal(res.deleted_rows, 2)
    assert.equal((ops.prepare('SELECT COUNT(*) n FROM screener_funnel_runs WHERE run_id=\'run-old\'').get() as any).n, 1)
    const keptStages = (ops.prepare('SELECT stage FROM screener_funnel_items ORDER BY stage').all() as any[]).map((r) => r.stage)
    assert.deepEqual(keptStages, ['final_selection', 'scoring'])

    // Q-8 backfill floor guard skips dates strictly below floor.
    const filtered = filterRowsAboveReleasedFloor([
      { run_id: 'r1', date: '2026-01-05', symbol: '2330', name: 'TSMC', stage: 'universe', decision: 'pass', reason_code: 'ok', score_before: null, score_after: null, rank: null, evidence: '{}', created_at: '2026-01-05 00:00:00' },
      { run_id: 'r2', date: '2026-04-01', symbol: '2330', name: 'TSMC', stage: 'universe', decision: 'pass', reason_code: 'ok', score_before: null, score_after: null, rank: null, evidence: '{}', created_at: '2026-04-01 00:00:00' },
    ], '2026-02-01')
    assert.equal(filtered.skippedBelowFloor, 1)
    assert.equal(filtered.kept.length, 1)
    assert.equal(filtered.kept[0].date, '2026-04-01')
  } finally {
    ops.close(); market.close()
  }
})

test('O-4 no-op cleanup deletes 30d+ no-op items & empty runs while preserving artifact releases and running runs', async () => {
  const ops = loadDomainDb('ops')
  try {
    ops.exec(`
      INSERT INTO data_retention_runs(run_id, policy_id, business_date, status, deleted_rows, archived_rows, scrubbed_rows) VALUES
        ('r-noop', 'learning_lineage_v1', '2026-10-01', 'success', 0, 0, 0),
        ('r-running', 'learning_lineage_v1', '2026-10-01', 'running', 0, 0, 0),
        ('r-real', 'learning_lineage_v1', '2026-10-01', 'success', 5, 5, 0);
      INSERT INTO data_retention_run_items(run_id, dataset_id, status, deleted_rows, archived_rows, scrubbed_rows, evidence_json, completed_at) VALUES
        ('r-noop', 'hot-drain:foo', 'skipped', 0, 0, 0, '{"reason":"no_eligible_rows"}', '2026-10-01 00:00:00'),
        ('r-real', 'hot-drain:bar', 'success', 5, 5, 0, '{"artifact_id":"art-1"}', '2026-10-01 00:00:00');
    `)
    const res = await runOpsNoopRetentionCleanup(wrapSqlite(ops), {
      itemCutoffUtc: '2026-11-15 00:00:00',
      runCutoffDate: '2026-11-15',
    })
    assert.equal(res.deleted_items, 1)
    assert.equal(res.deleted_runs, 1)
    assert.deepEqual(
      (ops.prepare('SELECT run_id FROM data_retention_runs ORDER BY run_id').all() as any[]).map((r) => r.run_id),
      ['r-real', 'r-running'],
    )
    assert.equal((ops.prepare('SELECT COUNT(*) n FROM data_retention_run_items').get() as any).n, 1)
  } finally {
    ops.close()
  }
})

test('MK-6a C-8 floor triggers + W-2 tw_business_indicators 250-session split protect monthly indicators', async () => {
  const ops = loadDomainDb('ops')
  const market = loadDomainDb('market')
  try {
    const insSess = market.prepare('INSERT INTO market_trading_sessions(session_date, source, sample_size) VALUES (?, ?, 100)')
    for (let i = 0; i < 300; i++) {
      insSess.run(new Date(Date.parse('2026-01-01T00:00:00Z') + i * 86_400_000).toISOString().slice(0, 10), 'test')
    }
    market.exec(`
      INSERT INTO canonical_regime_context_daily(date, dataset, field, category, source, value, lineage_json, as_of_date) VALUES
        ('2026-05-01', 'tw_margin', 'balance', 'all', 'finlab', 1.0, '{}', '2026-05-01'),
        ('2026-05-01', 'tw_business_indicators', 'score', 'all', 'ndc', 32.0, '{}', '2026-05-01'),
        ('2026-01-05', 'tw_business_indicators', 'score', 'all', 'ndc', 28.0, '{}', '2026-01-05');
    `)
    ops.exec(`UPDATE data_retention_dataset_gates SET status='active', action='archive_delete'
      WHERE policy_id='market_short_hot_v1' AND dataset_id IN ('canonical_regime_context_daily','canonical_regime_context_tw_business_indicators')`)
    const r2 = createMemoryR2()
    const res = await runRetentionHotWindowDrain(
      { MULTI_D1_ACTIVE_DOMAINS: 'ops,paper,core,market,learning', MULTI_D1_STRICT: 'true', OPS_DB: wrapSqlite(ops), MARKET_DB: wrapSqlite(market), ARTIFACTS: r2 } as any,
      {
        businessDate: '2026-10-20',
        policyIds: [MARKET_SHORT_DRAIN_POLICY_ID],
        datasetIds: ['canonical_regime_context_daily', 'canonical_regime_context_tw_business_indicators'],
        confirmPhrase: RETENTION_HOT_WINDOW_DRAIN_CONFIRM_PHRASE,
      },
    )
    assert.equal(res.status, 'success')
    assert.equal(res.deleted_rows, 2) // 2026-05-01 tw_margin (>90s) + 2026-01-05 tw_business_indicators (>250s)
    // Card #983: both regime datasets embed physical `source_table: 'canonical_regime_context_daily'` in the
    // archive file payload (no new D1 table/column) so ml-controller restore_archives restores both together.
    const archivedManifests = ops.prepare(
      `SELECT artifact_id, domain, r2_key, checksum, schema_version, row_count
         FROM run_artifacts
        WHERE domain IN (
          'retention_market_short_hot_v1_canonical_regime_context_daily',
          'retention_market_short_hot_v1_canonical_regime_context_tw_business_indicators'
        )
        ORDER BY domain`,
    ).all() as Array<{ artifact_id: string; domain: string; r2_key: string; checksum: string; schema_version: string; row_count: number }>
    assert.equal(archivedManifests.length, 2)
    for (const m of archivedManifests) {
      const obj = await r2.get(m.r2_key)
      assert.ok(obj, `missing R2 archive object for ${m.domain}`)
      const parsed = JSON.parse(await obj.text())
      assert.equal(parsed.payload.source_table, 'canonical_regime_context_daily')
      assert.match(String(parsed.payload.source_schema_sql), /^CREATE TABLE canonical_regime_context_daily\b/i)
      assert.equal(
        parsed.payload.dataset_id,
        m.domain.replace(/^retention_market_short_hot_v1_/, ''),
      )
    }
    // 2026-05-01 tw_business_indicators (~170s old) MUST remain hot!
    const kept = market.prepare('SELECT date, dataset FROM canonical_regime_context_daily').all() as any[]
    assert.deepEqual(kept.map((r) => [r.date, r.dataset]), [['2026-05-01', 'tw_business_indicators']])

    // C-8 trigger blocks re-inserting drained tw_margin date, while allowing tw_business_indicators inside 250s window.
    const floorDefault = await loadMarketReleasedDateFloor(wrapSqlite(market), 'canonical_regime_context_daily')
    assert.ok(floorDefault && floorDefault > '2026-05-01')
    assert.throws(() => market.exec(`INSERT INTO canonical_regime_context_daily(date, dataset, field, category, source, value, lineage_json, as_of_date)
      VALUES ('2026-05-01', 'tw_margin', 'balance', 'all', 'finlab', 2.0, '{}', '2026-05-01')`), /retention_market_released_date/)
    market.exec(`INSERT INTO canonical_regime_context_daily(date, dataset, field, category, source, value, lineage_json, as_of_date)
      VALUES ('2026-05-02', 'tw_business_indicators', 'score', 'all', 'ndc', 33.0, '{}', '2026-05-02')`)
  } finally {
    ops.close(); market.close()
  }
})

test('L-5 Q-11 & design §8: retireRejectedOutcomes never deletes outcomes below price_horizon_labels_v2 released floor', async () => {
  const learning = loadDomainDb('learning')
  try {
    const d1 = wrapSqlite(learning)
    learning.exec(`
      INSERT INTO price_horizon_label_rejections_v2
        (stock_id, price_date, horizon_days, entry_date, exit_date, rejection_reason, source, projection_version)
      VALUES
        (1, '2026-01-05', 5, '2026-01-06', '2026-01-12', 'missing_exit', 'canonical', '${STRATEGY_MULTI_HORIZON_PROJECTION_VERSION}'),
        (1, '2026-10-05', 5, '2026-10-06', '2026-10-12', 'missing_exit', 'canonical', '${STRATEGY_MULTI_HORIZON_PROJECTION_VERSION}');
      INSERT INTO canonical_selection_outcomes_v1
        (signal_date, symbol, producer_run_id, horizon_days, label_schema_version, entry_date, exit_date, outcome_known_date,
         gross_return, transaction_cost_bps, absolute_return_net, benchmark_return_net, benchmark_scope, residual_return_net,
         cross_section_rank, adjustment_source, reference_contract_version)
      VALUES
        ('2026-01-05', '2330', 'run-1', 5, 'canonical-strategy-selection-outcome-v1', '2026-01-06', '2026-01-12', '2026-01-12',
         0.01, 58.5, 0.004, 0.002, 'market', 0.002, 0.8, 'finlab', 'v1'),
        ('2026-10-05', '2330', 'run-2', 5, 'canonical-strategy-selection-outcome-v1', '2026-10-06', '2026-10-12', '2026-10-12',
         0.01, 58.5, 0.004, 0.002, 'market', 0.002, 0.8, 'finlab', 'v1');
    `)
    await d1.batch([
      raiseReleasedDateFloorStatement(d1, '2026-06-01', { checksum: 'sha256:' + 'a'.repeat(64), rowCount: 1 }, PRICE_HORIZON_V2_FLOOR_DATASET),
    ])
    assert.equal(await loadReleasedDateFloor(d1, PRICE_HORIZON_V2_FLOOR_DATASET), '2026-06-01')

    const retired = await retireRejectedOutcomes(d1, [
      { signal_date: '2026-01-05', symbol: '2330', stock_id: 1, producer_run_id: 'run-1', market_segment: 'TW', sector: 'semi', feature_contract_version: 'v1' },
      { signal_date: '2026-10-05', symbol: '2330', stock_id: 1, producer_run_id: 'run-2', market_segment: 'TW', sector: 'semi', feature_contract_version: 'v1' },
    ], 5, '2026-12-01')
    assert.equal(retired, 1, 'only the hot-date rejection is retired; released-date outcome is preserved')
    const kept = (learning.prepare('SELECT signal_date FROM canonical_selection_outcomes_v1').all() as any[]).map((r) => r.signal_date)
    assert.deepEqual(kept, ['2026-01-05'])

    // Floor trigger also blocks inserting a released-date v2 label.
    assert.throws(() => learning.exec(`INSERT INTO price_horizon_labels_v2
      (stock_id, price_date, horizon_days, entry_date, entry_raw_open, entry_adjustment_factor,
       exit_date, exit_raw_close, exit_adjustment_factor, outcome_known_date, source, projection_version)
      VALUES (1, '2026-01-05', 5, '2026-01-06', 100, 1, '2026-01-12', 105, 1, '2026-01-12', 'finlab', 'v2')`),
      /retention_price_horizon_labels_v2_released_date/)
  } finally {
    learning.close()
  }
})

test('LH meta_shadow_decisions drain keeps pending rows and preserves exact lifetime research track stats via cold rollup', async () => {
  const learning = loadDomainDb('learning')
  try {
    const d1 = wrapSqlite(learning)
    const readLifetimeStats = async () => {
      const hot = await d1.prepare(`
        SELECT policy_id,
               COUNT(*) AS samples,
               COUNT(counterfactual_reward) AS reward_count,
               COALESCE(SUM(counterfactual_reward), 0) AS reward_sum,
               MAX(created_at) AS latest_decision_at
          FROM meta_shadow_decisions
         GROUP BY policy_id
      `).all<Record<string, unknown>>()
      const cold = await d1.prepare(`
        SELECT policy_id, archived_samples, reward_count, reward_sum, latest_decision_at
          FROM meta_shadow_cold_stats_v1
      `).all<Record<string, unknown>>()
      const merged = new Map<string, { samples: number; rewardCount: number; rewardSum: number; latest: string | null }>()
      const add = (policyId: string, samples: number, rewardCount: number, rewardSum: number, latest: string | null) => {
        const cur = merged.get(policyId) ?? { samples: 0, rewardCount: 0, rewardSum: 0, latest: null }
        cur.samples += samples
        cur.rewardCount += rewardCount
        cur.rewardSum += rewardSum
        if (latest && (!cur.latest || latest > cur.latest)) cur.latest = latest
        merged.set(policyId, cur)
      }
      for (const row of hot.results ?? []) {
        add(String(row.policy_id), Number(row.samples), Number(row.reward_count), Number(row.reward_sum), row.latest_decision_at == null ? null : String(row.latest_decision_at))
      }
      for (const row of cold.results ?? []) {
        add(String(row.policy_id), Number(row.archived_samples), Number(row.reward_count), Number(row.reward_sum), row.latest_decision_at == null ? null : String(row.latest_decision_at))
      }
      return [...merged.entries()]
        .map(([policy_id, agg]) => ({
          policy_id,
          samples: agg.samples,
          counterfactual_reward_mean: agg.rewardCount > 0 ? agg.rewardSum / agg.rewardCount : null,
          latest_decision_at: agg.latest,
        }))
        .sort((a, b) => a.policy_id.localeCompare(b.policy_id))
    }
    learning.exec(`
      INSERT INTO meta_shadow_decisions(decision_id, policy_id, business_date, symbol, counterfactual_reward, created_at) VALUES
        ('d1', 'NeuralUCB', '2026-01-05', '2330', 0.04, '2026-01-05 10:00:00'),
        ('d2', 'NeuralUCB', '2026-01-06', '2317', 0.06, '2026-01-06 10:00:00'),
        ('d3', 'NeuralUCB', '2026-01-07', '2454', NULL, '2026-01-07 10:00:00'),
        ('d4', 'NeuralUCB', '2026-12-10', '2330', 0.02, '2026-12-10 10:00:00');
    `)
    const before = await readLifetimeStats()
    assert.equal(before.length, 1)
    assert.equal(before[0].samples, 4)
    assert.ok(Math.abs((before[0].counterfactual_reward_mean ?? 0) - 0.04) < 1e-12)

    const source = resolvePolicyDrainSource(
      'learning_lineage_v1',
      retentionR2PolicyConfig('learning_lineage_v1')!.sources.find((s) => s.datasetId === 'meta_shadow_decisions')!,
      new Map([['meta_shadow_decisions', { dataset_id: 'meta_shadow_decisions', hot_retention_days: 120, hot_window_unit: 'days', action: 'archive_delete', status: 'active' }]]),
    ).source
    const rows = learning.prepare(`SELECT rowid AS __cursor_key, business_date AS __archive_date, *
      FROM meta_shadow_decisions WHERE counterfactual_reward IS NOT NULL AND business_date < '2026-08-01'`).all() as any[]
    assert.equal(rows.length, 2)
    await releaseArchivedRows(d1, source, '2026-08-01', rows, { artifact_id: 'art-meta-1', checksum: 'sha256:' + 'b'.repeat(64) })

    // Pending row d3 and hot row d4 stay in hot table; lifetime evidence matches pre-drain bit-for-bit!
    assert.deepEqual(
      (learning.prepare('SELECT decision_id FROM meta_shadow_decisions ORDER BY decision_id').all() as any[]).map((r) => r.decision_id),
      ['d3', 'd4'],
    )
    const after = await readLifetimeStats()
    assert.deepEqual(after, before)
  } finally {
    learning.close()
  }
})

test('M-1 steady state: 30 trading nights, exempt night does not reset streak (design §8), weekend excluded, missing obs fails, alerts fire', () => {
  // Build 32 trading sessions + an intervening weekend; include 1 exempt pilot night (+50 MB) and 1 weekend spike (+40 MB).
  const sessions: string[] = []
  const history: Array<{ binding_name: string; observed_date: string; observed_at: string; used_bytes: number; max_bytes: number }> = []
  let curBytes = 100_000_000
  const maxBytes = 10_000_000_000
  for (let i = 0; i < 46; i++) {
    const dt = new Date(Date.parse('2027-01-04T00:00:00Z') + i * 86_400_000)
    const iso = dt.toISOString().slice(0, 10)
    const dow = dt.getUTCDay()
    if (dow !== 0 && dow !== 6) sessions.push(iso)
    history.push({ binding_name: 'PAPER_DB', observed_date: iso, observed_at: `${iso}T06:55:00+08:00`, used_bytes: curBytes, max_bytes: maxBytes })
    // Night growth: exempt pilot night 2027-01-15 gets +50MB; Saturday 2027-01-16 gets +40MB; normal nights +500KB.
    if (iso === '2027-01-15') curBytes += 50_000_000
    else if (dow === 6) curBytes += 40_000_000
    else curBytes += 500_000
  }
  const observedDate = '2027-02-18'
  const passRows = evaluateStorageSteadyState({
    history,
    sessions,
    observedDate,
    bindings: ['PAPER_DB'],
    exemptions: [{ night_date: '2027-01-15', binding_name: 'PAPER_DB', reason: 'pilot', approved_ref: 'board#631' }],
  })
  assert.equal(passRows[0].nights_counted, 30)
  assert.equal(passRows[0].pass, true)
  assert.equal(passRows[0].reason, 'ok')
  assert.deepEqual(passRows[0].exempt_nights, ['2027-01-15'])

  // Without the exemption, +50MB fails sum_30_bytes_above_24mb!
  const unexempt = evaluateStorageSteadyState({ history, sessions, observedDate, bindings: ['PAPER_DB'], exemptions: [] })
  assert.equal(unexempt[0].pass, false)
  assert.equal(unexempt[0].reason, 'sum_30_bytes_above_24mb')

  // Missing observation inside the 30 counted trading nights -> fail (C-5).
  const withGap = history.filter((h) => h.observed_date !== '2027-02-02')
  const gapRow = evaluateStorageSteadyState({
    history: withGap, sessions, observedDate, bindings: ['PAPER_DB'],
    exemptions: [{ night_date: '2027-01-15', binding_name: 'PAPER_DB', reason: 'pilot', approved_ref: 'board#631' }],
  })
  assert.equal(gapRow[0].pass, false)
  assert.equal(gapRow[0].reason, 'missing_observation')

  // Utilization > 60% -> fail.
  const highUtil = history.map((h) => ({ ...h, used_bytes: 6_100_000_000 }))
  const highRow = evaluateStorageSteadyState({ history: highUtil, sessions, observedDate, bindings: ['PAPER_DB'] })
  assert.equal(highRow[0].pass, false)
  assert.equal(highRow[0].reason, 'utilization_above_60pct')

  // Alerts: pass -> fail transition and >10MB unexempted latest night spike.
  const alerts = detectSteadyStateAlerts([{ ...unexempt[0], latest_night_delta_bytes: 12_000_000 }], { PAPER_DB: true })
  assert.deepEqual(alerts.map((a) => a.kind), ['pass_to_fail', 'nightly_spike_gt_10mb'])
})

test('Card #815 SA supplement: 2026-12-14..12-16 LEARNING_DB L-3a backlog nights are in STORAGE_STEADY_STATE_EXEMPTIONS and excluded from 30-night sum', () => {
  const expectedDates = ['2026-12-14', '2026-12-15', '2026-12-16']
  for (const nightDate of expectedDates) {
    const entry = STORAGE_STEADY_STATE_EXEMPTIONS.find(
      (ex) => ex.night_date === nightDate && ex.binding_name === 'LEARNING_DB',
    )
    assert.ok(entry, `missing STORAGE_STEADY_STATE_EXEMPTIONS entry for LEARNING_DB ${nightDate}`)
    assert.equal(entry.reason, 'wei_approved_one_time_backlog')
  }

  // Build 33 trading nights spanning 2026-11-04..2026-12-18 (plus next observation 2026-12-21).
  // Normal nights grow +1 MB/night (30 non-exempt nights = +30 MB > 24 MB fail threshold).
  // On 12/14, 12/15, 12/16 LEARNING_DB has -200 MB/night one-time L-3a backlog deletions.
  const sessions: string[] = []
  const history: Array<{ binding_name: string; observed_date: string; observed_at: string; used_bytes: number; max_bytes: number }> = []
  const maxBytes = 10_000_000_000
  let learningBytes = 2_000_000_000
  let marketBytes = 2_000_000_000
  for (let ts = Date.parse('2026-11-04T00:00:00Z'); ts <= Date.parse('2026-12-21T00:00:00Z'); ts += 86_400_000) {
    const dt = new Date(ts)
    const iso = dt.toISOString().slice(0, 10)
    const dow = dt.getUTCDay()
    if (dow !== 0 && dow !== 6 && iso < '2026-12-21') sessions.push(iso)
    history.push({ binding_name: 'LEARNING_DB', observed_date: iso, observed_at: `${iso}T06:55:00+08:00`, used_bytes: learningBytes, max_bytes: maxBytes })
    history.push({ binding_name: 'MARKET_DB', observed_date: iso, observed_at: `${iso}T06:55:00+08:00`, used_bytes: marketBytes, max_bytes: maxBytes })
    if (dow !== 0 && dow !== 6) {
      if (expectedDates.includes(iso)) {
        learningBytes -= 200_000_000
      } else {
        learningBytes += 1_000_000
      }
      marketBytes += 500_000
    }
  }
  assert.equal(sessions.length, 33, '33 completed trading sessions: 30 non-exempt + 3 exempted')

  // Default exemptions (STORAGE_STEADY_STATE_EXEMPTIONS) exclude 12/14..12/16 from LEARNING_DB's 30-night sum.
  const withDefaultExemptions = evaluateStorageSteadyState({
    history,
    sessions,
    observedDate: '2026-12-21',
    bindings: ['LEARNING_DB', 'MARKET_DB'],
  })
  const learningRow = withDefaultExemptions.find((r) => r.binding_name === 'LEARNING_DB')!
  const marketRow = withDefaultExemptions.find((r) => r.binding_name === 'MARKET_DB')!
  assert.equal(learningRow.nights_counted, 30)
  assert.deepEqual(learningRow.exempt_nights, expectedDates)
  assert.equal(learningRow.sum_30_bytes, 30_000_000, 'exempted -200MB nights must not be included in 30-night sum')
  assert.equal(learningRow.pass, false)
  assert.equal(learningRow.reason, 'sum_30_bytes_above_24mb')

  // Non-exempt binding (MARKET_DB) counts all 30 latest trading nights normally.
  assert.equal(marketRow.nights_counted, 30)
  assert.deepEqual(marketRow.exempt_nights, [])
  assert.equal(marketRow.sum_30_bytes, 15_000_000)
  assert.equal(marketRow.pass, true)

  // Contrast: without exemptions, the 3 one-time backlog deletion nights would distort sum_30_bytes deeply negative.
  const withoutExemptions = evaluateStorageSteadyState({
    history,
    sessions,
    observedDate: '2026-12-21',
    bindings: ['LEARNING_DB'],
    exemptions: [],
  })[0]
  assert.equal(withoutExemptions.sum_30_bytes, 27_000_000 - 600_000_000)
  assert.equal(withoutExemptions.pass, true, 'without exemptions, one-time backlog deletion would falsely pass')
})

test('F2: ENABLED retention-archive-only skips drainOnly PR-1 sources (0 scans, 0 R2 writes) and all default archive-only SQL EXPLAIN 0 SCAN', async () => {
  const ops = loadDomainDb('ops')
  const learning = loadDomainDb('learning')
  const market = loadDomainDb('market')
  try {
    // Seed old rows into all 4 new learning_lineage_v1 PR-1 drainOnly tables.
    learning.exec(`
      INSERT INTO meta_shadow_decisions(decision_id, policy_id, business_date, symbol, arm_id, counterfactual_reward)
      VALUES ('md-1', 'pol-a', '2025-01-05', '2330', 'arm-1', 0.05);
      INSERT INTO persona_opinions(date, symbol, trust_signal) VALUES ('2025-01-05', '2330', 'buy');
      INSERT INTO pit_factor_shadow_daily_v1(signal_date, symbol, industry, taxonomy_snapshot_date, taxonomy_checksum,
        residual_momentum_rank, research_base_score, research_shadow_score, factor_contract_version)
      VALUES ('2025-01-05', '2330', 'semi', '2025-01-05', 'chk', 0.5, 1.0, 1.1, 'v1');
      INSERT INTO strategy_candidate_contexts(context_id, date, symbol, context_hash, artifact_id, r2_key, checksum)
      VALUES ('ctx-1', '2025-01-05', '2330', 'h1', 'a1', 'k/1', 'sha1');
    `)

    // Verify EXPLAIN QUERY PLAN for every non-drainOnly learning_lineage_v1 archive-only source (null & cursor): 0 SCAN!
    const learningPolicy = retentionR2PolicyConfig('learning_lineage_v1')!
    const drainOnlyIds = learningPolicy.sources.filter((s) => s.drainOnly).map((s) => s.datasetId).sort()
    assert.deepEqual(drainOnlyIds, [
      'meta_shadow_decisions',
      'persona_opinions',
      'pit_factor_shadow_daily_v1',
      'strategy_candidate_contexts',
    ])
    for (const src of learningPolicy.sources) {
      if (src.drainOnly || src.datasetId === 'dataset_snapshots') continue
      const resolved = retentionSourceAtCutoff(src, '2026-01-01')
      for (const cur of [null, { cursor_date: '2025-06-01', cursor_key: '10' }]) {
        const sql = buildRetentionArchiveOnlyQuery(resolved, cur)
        const binds = retentionArchiveOnlyBinds(resolved, '2026-01-01', cur, 50)
        const plan = (learning.prepare(`EXPLAIN QUERY PLAN ${sql}`).all(...(binds as any[])) as Array<{ detail: string }>).map((r) => r.detail)
        for (const line of plan) {
          assert.doesNotMatch(line, new RegExp(`^SCAN ${src.fromSql.split(' ')[0]}\\b`), `${src.datasetId}:\n${plan.join('\n')}`)
        }
      }
    }

    // Also ensure none of the 3 new PR-1 policies are in RETENTION_ARCHIVE_ONLY_DEFAULT_POLICY_IDS.
    for (const pid of ['paper_process_hot_v1', 'ops_funnel_hot_v1', 'market_short_hot_v1']) {
      assert.ok(!RETENTION_ARCHIVE_ONLY_DEFAULT_POLICY_IDS.includes(pid as any), `${pid} must not be default archive-only`)
    }

    // Running retention-archive-only on learning_lineage_v1 must touch 0 rows & 0 R2 puts for all 4 drainOnly tables.
    ops.exec(`INSERT OR IGNORE INTO data_retention_policies
      (policy_id, domain, dataset_pattern, hot_retention_days, cold_retention_days, archive_store, action, hard_reference_protected, version, status, approved_reason)
      VALUES ('learning_lineage_v1','learning','*',120,3650,'r2','archive_only',1,1,'active','test')`)
    let r2PutCount = 0
    const r2 = createMemoryR2()
    const origPut = r2.put
    r2.put = async (...args: any[]) => { r2PutCount++; return origPut(...args) }
    const res = await runRetentionArchiveOnly(
      { MULTI_D1_ACTIVE_DOMAINS: 'ops,learning,market', MULTI_D1_STRICT: 'true', OPS_DB: wrapSqlite(ops), LEARNING_DB: wrapSqlite(learning), MARKET_DB: wrapSqlite(market), ARTIFACTS: r2 } as any,
      { policyIds: ['learning_lineage_v1'], businessDate: '2026-12-11', limitPerDataset: 50 },
    )
    assert.equal(res.archived_rows, 0)
    assert.equal(r2PutCount, 0)
    const touched = (ops.prepare(`SELECT DISTINCT dataset_id FROM data_retention_run_items`).all() as Array<{ dataset_id: string }>).map((r) => r.dataset_id)
    for (const id of drainOnlyIds) {
      assert.ok(!touched.includes(id), `drainOnly source ${id} must not be touched by retention-archive-only`)
    }
  } finally {
    ops.close(); learning.close(); market.close()
  }
})

test('F3: O-1 partial index idx_screener_funnel_items_drain_eligible skips permanently retained final_selection/scoring rows', () => {
  const ops = loadDomainDb('ops')
  try {
    ops.exec(`INSERT INTO screener_funnel_runs(run_id, date, status) VALUES ('run-perm', '2025-01-05', 'success')`)
    const ins = ops.prepare(`
      INSERT INTO screener_funnel_items(run_id, date, symbol, stage, decision, reason_code, evidence)
      VALUES ('run-perm', '2025-01-05', ?, ?, 'selected', 'ok', '{}')
    `)
    ops.exec('BEGIN')
    for (let i = 0; i < 2500; i++) {
      ins.run(String(1000 + i), i % 2 === 0 ? 'final_selection' : 'scoring')
    }
    ops.exec('COMMIT')

    const base = retentionR2PolicyConfig(OPS_FUNNEL_DRAIN_POLICY_ID)!.sources[0]
    const activeGates = new Map([['screener_funnel_items', {
      policy_id: OPS_FUNNEL_DRAIN_POLICY_ID, dataset_id: 'screener_funnel_items',
      hot_retention_days: 90, hot_window_unit: 'sessions' as const, action: 'archive_delete' as const,
      status: 'active' as const,
    }]])
    const resolved = resolvePolicyDrainSource(OPS_FUNNEL_DRAIN_POLICY_ID, base, activeGates)
    assert.equal(resolved.blockedReason, null)
    const cols = (ops.prepare('PRAGMA table_info(screener_funnel_items)').all() as Array<{ name: string }>).map((c) => c.name)
    const selSql = buildBoundedRetentionSelect(resolved.source, cols)
    const probeSql = buildRetentionBacklogProbe(resolved.source, false)

    const selPlan = (ops.prepare(`EXPLAIN QUERY PLAN ${selSql}`).all('2026-06-01', 250, 1024 * 1024) as Array<{ detail: string }>).map((r) => r.detail)
    const probePlan = (ops.prepare(`EXPLAIN QUERY PLAN ${probeSql}`).all('2026-06-01') as Array<{ detail: string }>).map((r) => r.detail)
    assert.ok(selPlan.some((l) => l.includes('idx_screener_funnel_items_drain_eligible')), selPlan.join('\n'))
    assert.ok(probePlan.some((l) => l.includes('idx_screener_funnel_items_drain_eligible')), probePlan.join('\n'))
    // With 2,500 permanent rows and 0 eligible rows, partial index has 0 entries -> immediate empty result.
    assert.equal(ops.prepare(probeSql).all('2026-06-01').length, 0)
    // Add 3 eligible universe rows -> only those 3 appear in the partial index!
    ins.run('9991', 'universe'); ins.run('9992', 'universe'); ins.run('9993', 'candidate_pool')
    assert.equal(ops.prepare(probeSql).all('2026-06-01').length, 1)
    assert.equal(ops.prepare(selSql).all('2026-06-01', 250, 1024 * 1024).length, 3)
  } finally {
    ops.close()
  }
})

test('F4: O-4 bounded batch loops clear 1,200+ expired tickets and 600+ no-op items in a single run', async () => {
  const ops = loadDomainDb('ops')
  try {
    const insTicket = ops.prepare(`
      INSERT INTO scheduler_execution_tickets_v1
        (ticket_id, dedupe_key, root_ticket_id, scheduler_job_id, task, business_date, run_id, attempt_id,
         ticket_kind, status, status_authority, payload_checksum, expires_at)
      VALUES (?, ?, ?, 'job-x', 'task-x', ?, ?, 'a1', 'physical_root', ?, 'scheduler_http', 'chk', '2027-12-31 00:00:00')
    `)
    ops.exec('BEGIN')
    for (let i = 0; i < 1200; i++) {
      insTicket.run(`t-old-${i}`, `dk-old-${i}`, `t-old-${i}`, '2025-01-05', `r-${i}`, 'success')
    }
    // Preserve 5 running tickets (even if old) and 5 recent terminal tickets.
    for (let i = 0; i < 5; i++) {
      insTicket.run(`t-run-${i}`, `dk-run-${i}`, `t-run-${i}`, '2025-01-05', `rr-${i}`, 'running')
      insTicket.run(`t-new-${i}`, `dk-new-${i}`, `t-new-${i}`, '2099-01-05', `rn-${i}`, 'success')
    }
    const insRun = ops.prepare(`
      INSERT INTO data_retention_runs(run_id, policy_id, business_date, status, deleted_rows, archived_rows, scrubbed_rows)
      VALUES (?, 'learning_lineage_v1', '2025-01-05', 'success', 0, 0, 0)
    `)
    const insItem = ops.prepare(`
      INSERT INTO data_retention_run_items(run_id, dataset_id, status, deleted_rows, archived_rows, scrubbed_rows, evidence_json, completed_at)
      VALUES (?, ?, 'skipped', 0, 0, 0, '{"reason":"no_eligible_rows"}', '2025-01-05 00:00:00')
    `)
    for (let r = 0; r < 200; r++) {
      insRun.run(`nr-${r}`)
      for (let j = 0; j < 3; j++) insItem.run(`nr-${r}`, `ds-${j}`)
    }
    insRun.run('keep-artifact-run')
    ops.prepare(`
      INSERT INTO data_retention_run_items(run_id, dataset_id, status, deleted_rows, archived_rows, scrubbed_rows, evidence_json, completed_at)
      VALUES ('keep-artifact-run', 'ds-art', 'success', 0, 0, 0, '{"artifact_id":"art-1"}', '2025-01-05 00:00:00')
    `).run()
    ops.exec('COMMIT')

    const d1 = wrapSqlite(ops)
    const ticketRes = await runOpsTicketTerminal45dCleanup(d1)
    assert.equal(ticketRes.deleted_tickets, 1200)
    assert.equal(ticketRes.batches, 5) // 4 × 250 + 200
    assert.equal((ops.prepare('SELECT COUNT(*) n FROM scheduler_execution_tickets_v1').get() as any).n, 10)

    const noopRes = await runOpsNoopRetentionCleanup(d1, {
      itemCutoffUtc: '2026-11-01 00:00:00',
      runCutoffDate: '2026-11-01',
    })
    assert.equal(noopRes.deleted_items, 600)
    assert.equal(noopRes.deleted_runs, 200)
    assert.equal((ops.prepare('SELECT COUNT(*) n FROM data_retention_run_items').get() as any).n, 1)
    assert.equal((ops.prepare('SELECT COUNT(*) n FROM data_retention_runs').get() as any).n, 1)
  } finally {
    ops.close()
  }
})

test('F5: Wei W-14 "已封存" & C-1 pointer rendering across daily_recommendations, pending_buy, funnel, alert history, and sector_flow', async () => {
  const ops = loadDomainDb('ops')
  const paper = loadDomainDb('paper')
  const market = loadDomainDb('market')
  try {
    // 1. C-1 daily_recommendations pointer sanitization (never leaks raw pointer JSON into reason/score_components/watch_points).
    const pointer = JSON.stringify({
      schema_version: 'audit-json-r2-pointer-v1',
      archived_to_r2: true,
      table: 'daily_recommendations',
      key_column: 'date_stock_id',
      key_value: '2025-01-05:1',
      column: 'reason',
      r2_key: 'audit-json/daily_recommendations/2025-01-05/x.json',
      sha256: 'a'.repeat(64),
    })
    const sanitized = sanitizeDailyRecommendationAuditFields({
      date: '2025-01-05',
      stock_id: 1,
      reason: pointer,
      watch_points: pointer.replace('"reason"', '"watch_points"'),
      score_components: pointer.replace('"reason"', '"score_components"'),
      alpha_context: pointer.replace('"reason"', '"alpha_context"'),
      alpha_allocation: pointer.replace('"reason"', '"alpha_allocation"'),
      ml_vote_summary: pointer.replace('"reason"', '"ml_vote_summary"'),
    })
    assert.equal(sanitized.archived, true)
    assert.equal(sanitized.status_label, ARCHIVED_STATUS_LABEL)
    assert.equal(sanitized.sanitized.reason, '已封存')
    assert.equal(sanitized.sanitized.watch_points, '[]')
    assert.equal(sanitized.sanitized.score_components, null)
    assert.equal(sanitized.sanitized.alpha_context, null)
    assert.equal(sanitized.sanitized.alpha_allocation, null)
    assert.equal(sanitized.sanitized.ml_vote_summary, null)
    assert.equal(sanitized.archived_columns.length, 6)

    // Unscrubbed row stays clean (archived=false).
    const hot = sanitizeDailyRecommendationAuditFields({
      date: '2026-12-10', stock_id: 1, reason: 'Strong chip flow', watch_points: '["breakout"]',
      score_components: '{"version":"score_v2"}', alpha_context: '{}', alpha_allocation: '{}', ml_vote_summary: '{}',
    })
    assert.equal(hot.archived, false)
    assert.equal(hot.status_label, null)

    // 2. W-14 P-1 pointer detection by PK seek (without touching native pendingBuyStore.ts).
    paper.exec(`
      INSERT INTO pending_buy_runs(id, trade_date, status) VALUES (1, '2026-10-01', 'ready');
      INSERT INTO pending_buy_items(id, run_id, symbol, name, watch_points_json, debate_turns_json) VALUES
        (10, 1, '2330', 'TSMC', '{"archived_to_r2":true,"r2_key":"k1"}', '[]'),
        (11, 1, '2317', 'HonHai', '["support"]', '[]');
    `)
    const archivedIds = await loadArchivedPendingBuyItemIds(wrapSqlite(paper), [10, 11])
    assert.deepEqual([...archivedIds], [10])

    // 3. W-14 O-1 funnel & P-2 pending_buy_runs / paper_execution_events drained cutoff detection
    //    via REAL runRetentionHotWindowDrain executions (no hand-inserted ledger rows!).
    const insSess = market.prepare('INSERT INTO market_trading_sessions(session_date, source, sample_size) VALUES (?, ?, 100)')
    for (let i = 0; i < 120; i++) {
      insSess.run(new Date(Date.parse('2026-06-01T00:00:00Z') + i * 86_400_000).toISOString().slice(0, 10), 'test')
    }
    ops.exec(`
      INSERT INTO screener_funnel_runs(run_id, date, status) VALUES ('run-f5-old', '2026-02-01', 'success');
      INSERT INTO screener_funnel_items(run_id, date, symbol, stage, decision, reason_code, evidence) VALUES
        ('run-f5-old', '2026-02-01', '2330', 'universe', 'pass', 'ok', '{}'),
        ('run-f5-old', '2026-02-01', '2330', 'final_selection', 'selected', 'ok', '{}');
      UPDATE data_retention_dataset_gates SET status='active', action='archive_delete'
       WHERE (policy_id='ops_funnel_hot_v1' AND dataset_id='screener_funnel_items')
          OR (policy_id='paper_process_hot_v1' AND dataset_id IN ('pending_buy_runs', 'paper_execution_events'));
    `)
    paper.exec(`
      INSERT INTO pending_buy_runs(id, trade_date, status) VALUES (20, '2026-02-01', 'ready');
      INSERT INTO paper_execution_events(account_id, trade_date, symbol, event_type, status, reason, detail_json)
      VALUES (1, '2026-02-01', '2330', 'finlab_preview', 'warning', 'stale', '{}');
    `)
    const drainEnv = {
      MULTI_D1_ACTIVE_DOMAINS: 'ops,paper,market',
      MULTI_D1_STRICT: 'true',
      OPS_DB: wrapSqlite(ops),
      PAPER_DB: wrapSqlite(paper),
      MARKET_DB: wrapSqlite(market),
      ARTIFACTS: createMemoryR2(),
    } as any
    const o1Drain = await runRetentionHotWindowDrain(drainEnv, {
      businessDate: '2026-10-01',
      policyIds: [OPS_FUNNEL_DRAIN_POLICY_ID],
      datasetIds: ['screener_funnel_items'],
      confirmPhrase: RETENTION_HOT_WINDOW_DRAIN_CONFIRM_PHRASE,
    })
    assert.equal(o1Drain.status, 'success')
    assert.equal(o1Drain.deleted_rows, 1)

    const p2Drain = await runRetentionHotWindowDrain(drainEnv, {
      businessDate: '2026-10-01',
      policyIds: [PAPER_PROCESS_DRAIN_POLICY_ID],
      datasetIds: ['pending_buy_runs', 'paper_execution_events'],
      confirmPhrase: RETENTION_HOT_WINDOW_DRAIN_CONFIRM_PHRASE,
    })
    assert.equal(p2Drain.status, 'success')
    assert.equal(p2Drain.deleted_rows, 2)

    const funnelOld = await loadDrainedDatasetArchiveStatus(wrapSqlite(ops), 'ops_funnel_hot_v1', 'screener_funnel_items', '2026-02-01')
    assert.equal(funnelOld.archived, true)
    assert.equal(funnelOld.status_label, '已封存')
    assert.ok(funnelOld.archived_before_date && funnelOld.archived_before_date > '2026-02-01')
    const funnelHot = await loadDrainedDatasetArchiveStatus(wrapSqlite(ops), 'ops_funnel_hot_v1', 'screener_funnel_items', '2026-11-01')
    assert.equal(funnelHot.archived, false)

    const runsOld = await loadDrainedDatasetArchiveStatus(wrapSqlite(ops), 'paper_process_hot_v1', 'pending_buy_runs', '2026-02-01')
    assert.equal(runsOld.archived, true)
    assert.equal(runsOld.status_label, '已封存')
    const runsHot = await loadDrainedDatasetArchiveStatus(wrapSqlite(ops), 'paper_process_hot_v1', 'pending_buy_runs', '2026-11-01')
    assert.equal(runsHot.archived, false)

    const alertOld = await loadDrainedDatasetArchiveStatus(wrapSqlite(ops), 'paper_process_hot_v1', 'paper_execution_events', '2026-02-01')
    assert.equal(alertOld.archived, true)
    assert.equal(alertOld.status_label, '已封存')
    const alertHot = await loadDrainedDatasetArchiveStatus(wrapSqlite(ops), 'paper_process_hot_v1', 'paper_execution_events', '2026-11-01')
    assert.equal(alertHot.archived, false)

    // 4. W-14 MK-6a sector_flow & sector_flow_stocks old-date floor detection.
    market.exec(`
      INSERT INTO market_retention_releases_v1(artifact_id, checksum, dataset_id, row_count) VALUES
        ('released-floor:sector_flow:2026-07-15', 'sha256:abc', 'sector_flow:released_floor', 10),
        ('released-floor:sector_flow_stocks:2026-07-15', 'sha256:def', 'sector_flow_stocks:released_floor', 10);
    `)
    const sfOld = await loadMarketDatasetArchiveStatus(wrapSqlite(market), 'sector_flow', '2026-03-01')
    assert.equal(sfOld.archived, true)
    assert.equal(sfOld.status_label, '已封存')
    assert.equal(sfOld.archived_before_date, '2026-07-15')
    const sfHot = await loadMarketDatasetArchiveStatus(wrapSqlite(market), 'sector_flow', '2026-09-01')
    assert.equal(sfHot.archived, false)
  } finally {
    ops.close(); paper.close(); market.close()
  }
})

test('F6 + Card #815 Defect 2: guard reads evening required DAG stages (not physical_root), replays 12/14-12/18 nights as allowed, blocks incomplete chains', async () => {
  const ops = loadDomainDb('ops')
  try {
    // Verify required stages come from pipelineL3SealAcceptance DAG definition and query uses PK index seek (0 SCAN).
    assert.ok(EVENING_CHAIN_OVERNIGHT_REQUIRED_STAGES.includes('finlab_sequence'))
    assert.ok(EVENING_CHAIN_OVERNIGHT_REQUIRED_STAGES.includes('screener_v2'))
    assert.ok(EVENING_CHAIN_OVERNIGHT_REQUIRED_STAGES.includes('post_screener_continuation'))
    assert.ok(EVENING_CHAIN_OVERNIGHT_REQUIRED_STAGES.includes('pipeline_execution'))
    const stagePlan = explain(ops, EVENING_CHAIN_STAGE_GUARD_SQL, ['2026-12-18', ...EVENING_CHAIN_OVERNIGHT_REQUIRED_STAGES])
    assert.ok(stagePlan.some((l) => /SEARCH pipeline_stage_runs USING INDEX/i.test(l)), stagePlan.join('\n'))
    assertNoLargeTableScan(stagePlan)

    assert.equal(auditTargetsRequireEveningChainGuard(['daily_recommendations']), true)
    assert.equal(auditTargetsRequireEveningChainGuard(['pending_buy_items']), true)
    assert.equal(auditTargetsRequireEveningChainGuard(['strategy_decision_log']), false)
    assert.equal(drainRequestRequiresEveningChainGuard(['paper_process_hot_v1'], undefined), true)
    assert.equal(drainRequestRequiresEveningChainGuard(['market_short_hot_v1'], undefined), true)
    assert.equal(drainRequestRequiresEveningChainGuard(['learning_lineage_v1'], ['price_horizon_labels_v2']), true)
    assert.equal(drainRequestRequiresEveningChainGuard(['learning_lineage_v1'], ['predictions']), false)

    // 00:10 TW on Wed 2026-12-23 belongs to Tue 2026-12-22 evening-chain!
    const wed0010Tw = Date.parse('2026-12-22T16:10:00Z')
    assert.equal(resolveEveningChainBusinessDate(wed0010Tw).chainDate, '2026-12-22')
    assert.equal(resolveEveningChainBusinessDate(wed0010Tw).inOvernightWindow, true)

    const opsD1 = wrapSqlite(ops)
    const env = { MULTI_D1_ACTIVE_DOMAINS: 'ops', MULTI_D1_STRICT: 'true', OPS_DB: opsD1 } as any

    // 1. Replay actual M1-c 12/14–12/18 records (.claude-scratch/m1c/chain-1218/roots.json, stages.json, retention_runs_raw.json):
    //    At 00:10 / 00:25 TW on each of the 5 trading nights, physical_root ticket was STILL `triggered`
    //    (roots do not close until D+1 ~14:38–14:47 TW; Friday 12/18 waits until Monday afternoon),
    //    while all upstream evening stages were `success` and `pipeline_execution` was L3-sealed (`waiting/awaiting_premarket`).
    const prodReplayNights = [
      { chainDate: '2026-12-14', retentionDate: '2026-12-15', ticketId: 'scheduler-ticket-v1-3802c43a5d7c4b490c9f5ea78e5c81d8fe78c4ed', runId: 'pipeline-dispatch:2026-12-14:9099f4c1-f68b-4f8e-9514-f5c0dc6b9a48', run0010Utc: '2026-12-14T16:10:04Z', run0025Utc: '2026-12-14T16:25:05Z' },
      { chainDate: '2026-12-15', retentionDate: '2026-12-16', ticketId: 'scheduler-ticket-v1-05003f9666b1f6a1969f1b67dba83b9e10fd2405', runId: 'pipeline-dispatch:2026-12-15:31114a8b-64a4-4b8f-aebc-437b65445b6f', run0010Utc: '2026-12-15T16:10:04Z', run0025Utc: '2026-12-15T16:25:05Z' },
      { chainDate: '2026-12-16', retentionDate: '2026-12-17', ticketId: 'scheduler-ticket-v1-b497254991eef913599003274502499a37df4aaf', runId: 'pipeline-dispatch:2026-12-16:35fda283-ac70-4baa-9787-3d8f5907eabf', run0010Utc: '2026-12-16T16:10:03Z', run0025Utc: '2026-12-16T16:25:05Z' },
      { chainDate: '2026-12-17', retentionDate: '2026-12-18', ticketId: 'scheduler-ticket-v1-d1cdce44efae12f763b5cb12f951c5acbddac1b3', runId: 'pipeline-dispatch:2026-12-17:7b61bc11-4783-4705-9230-2ccfad8ba176', run0010Utc: '2026-12-17T16:10:03Z', run0025Utc: '2026-12-17T16:25:06Z' },
      { chainDate: '2026-12-18', retentionDate: '2026-12-19', ticketId: 'scheduler-ticket-v1-ee3c78564587751a65a5c162b63baae2dd1746a8', runId: 'pipeline-dispatch:2026-12-18:aca95c2e-7de9-4de5-971d-fea09f743223', run0010Utc: '2026-12-18T16:10:02Z', run0025Utc: '2026-12-18T16:25:03Z' },
    ] as const
    const insTicket = ops.prepare(`
      INSERT INTO scheduler_execution_tickets_v1
        (ticket_id, dedupe_key, root_ticket_id, scheduler_job_id, task, business_date, run_id, attempt_id,
         ticket_kind, status, status_authority, payload_checksum, last_summary, expires_at)
      VALUES (?, ?, ?, 'evening-chain', 'evening-chain', ?, ?, 'a1',
              'physical_root', 'triggered', 'durable_pipeline_stage', 'chk', ?, '2027-12-31 00:00:00')
    `)
    const insStage = ops.prepare(`
      INSERT INTO pipeline_stage_runs (business_date, stage, canonical_run_id, status, last_error, updated_at)
      VALUES (?, ?, ?, ?, ?, CURRENT_TIMESTAMP)
    `)
    for (const night of prodReplayNights) {
      insTicket.run(
        night.ticketId, `dk-${night.chainDate}`, night.ticketId, night.chainDate, night.runId,
        `awaiting_premarket l3_sealed=true cloud_compute_stopped=true run_id=${night.runId}`,
      )
      insStage.run(night.chainDate, 'finlab_market', `${night.chainDate}:finlab-completion-v1`, 'success', null)
      insStage.run(night.chainDate, 'finlab_sequence', `${night.chainDate}:finlab-completion-v1`, 'success', null)
      insStage.run(night.chainDate, 'screener_v2', `${night.chainDate}-screener`, 'success', null)
      insStage.run(night.chainDate, 'post_screener_continuation', `${night.chainDate}-screener`, 'success', null)
      insStage.run(night.chainDate, 'pipeline_execution', night.runId, 'waiting', 'awaiting_premarket')

      for (const runUtc of [night.run0010Utc, night.run0025Utc]) {
        const res = await enforceEveningChainGuardForTask(env, {
          policyId: 'market_short_hot_v1',
          datasetId: 'hot-drain:market_short_hot_v1',
          businessDate: night.retentionDate,
          nowMs: Date.parse(runUtc),
        })
        assert.equal(res.deferred, false, `${night.chainDate} at ${runUtc} must pass even while physical_root is triggered`)
        assert.equal(res.guard.allowed, true)
        assert.equal(res.guard.chainBusinessDate, night.chainDate)
        assert.equal(res.guard.reason, 'evening_chain_stages_terminal:awaiting_premarket')
      }
    }

    // Also verify post-premarket (`pipeline_execution='success'`) with physical_root still `triggered` (e.g. 12/18 on Mon morning) allows!
    ops.exec(`UPDATE pipeline_stage_runs SET status='success', last_error=NULL WHERE business_date='2026-12-18' AND stage='pipeline_execution'`)
    const postPremarket = await checkEveningChainClosedForRetention(opsD1, {
      nowMs: Date.parse('2026-12-18T16:10:02Z'),
    })
    assert.equal(postPremarket.allowed, true)
    assert.equal(postPremarket.reason, 'evening_chain_stages_terminal:success')

    // 2. Missing stages at 23:40 TW on Tue 2026-12-22 -> DEFERRED (skipped receipt, not error).
    const tue2340Tw = Date.parse('2026-12-22T15:40:00Z')
    const resMissing = await enforceEveningChainGuardForTask(env, {
      policyId: 'audit_json_r2_v1',
      datasetId: 'audit-json:daily_recommendations',
      businessDate: '2026-12-22',
      nowMs: tue2340Tw,
    })
    assert.equal(resMissing.deferred, true)
    assert.equal(resMissing.guard.reason, 'evening_chain_stages_missing')
    assert.ok(resMissing.runId)
    const receipt1 = ops.prepare('SELECT status, last_error FROM data_retention_runs WHERE run_id=?').get(resMissing.runId) as any
    assert.equal(receipt1.status, 'skipped')
    assert.match(receipt1.last_error, /evening_chain_stages_missing/)

    // 2b. CR r1 F1 (kills mutant M7): weekday + physical_root `triggered` + 0 stage rows at 16:10 UTC -> DEFERRED.
    insTicket.run(
      'ec-2026-12-22-triggered', 'dk-2026-12-22', 'ec-2026-12-22-triggered', '2026-12-22',
      'pipeline-dispatch:2026-12-22:r1', 'evening-chain started; awaiting stage rows',
    )
    const resTriggeredNoStages = await checkEveningChainClosedForRetention(opsD1, {
      nowMs: wed0010Tw, // 2026-12-22T16:10:00Z (Wed 00:10 TW -> chainDate 2026-12-22)
    })
    assert.equal(resTriggeredNoStages.allowed, false)
    assert.equal(resTriggeredNoStages.chainBusinessDate, '2026-12-22')
    assert.equal(resTriggeredNoStages.reason, 'evening_chain_stages_missing')
    assert.equal(resTriggeredNoStages.eveningChainTicketId, 'ec-2026-12-22-triggered')
    assert.equal(resTriggeredNoStages.eveningChainStatus, 'triggered')

    // 3. Incomplete evening chain (screener_v2 running, downstream missing) -> DEFERRED.
    insStage.run('2026-12-22', 'finlab_market', '2026-12-22:finlab-completion-v1', 'success', null)
    insStage.run('2026-12-22', 'finlab_sequence', '2026-12-22:finlab-completion-v1', 'success', null)
    insStage.run('2026-12-22', 'screener_v2', '2026-12-22-screener', 'running', null)
    const resScreenerRunning = await enforceEveningChainGuardForTask(env, {
      policyId: 'market_short_hot_v1',
      datasetId: 'hot-drain:market_short_hot_v1',
      businessDate: '2026-12-23',
      nowMs: wed0010Tw,
    })
    assert.equal(resScreenerRunning.deferred, true)
    assert.match(resScreenerRunning.guard.reason, /^evening_chain_stages_incomplete:/)
    assert.deepEqual(resScreenerRunning.guard.incompleteStages, [
      'screener_v2:running',
      'post_screener_continuation:missing',
      'pipeline_execution:missing',
    ])

    // 4. Upstream done, but pipeline_execution still running -> DEFERRED.
    ops.exec(`UPDATE pipeline_stage_runs SET status='success' WHERE business_date='2026-12-22' AND stage='screener_v2'`)
    insStage.run('2026-12-22', 'post_screener_continuation', '2026-12-22-screener', 'success', null)
    insStage.run('2026-12-22', 'pipeline_execution', 'pipeline-dispatch:2026-12-22:r1', 'running', null)
    const resPipeRunning = await checkEveningChainClosedForRetention(opsD1, { nowMs: wed0010Tw })
    assert.equal(resPipeRunning.allowed, false)
    assert.deepEqual(resPipeRunning.incompleteStages, ['pipeline_execution:running'])

    // 5. pipeline_execution waiting WITHOUT awaiting_premarket (transient retry wait) -> DEFERRED.
    ops.exec(`UPDATE pipeline_stage_runs SET status='waiting', last_error='transient_retry' WHERE business_date='2026-12-22' AND stage='pipeline_execution'`)
    const resPipeWaitingOther = await checkEveningChainClosedForRetention(opsD1, { nowMs: wed0010Tw })
    assert.equal(resPipeWaitingOther.allowed, false)
    assert.deepEqual(resPipeWaitingOther.incompleteStages, ['pipeline_execution:waiting'])

    // 6. pipeline_execution L3-sealed (`waiting/awaiting_premarket`) -> ALLOWED!
    ops.exec(`UPDATE pipeline_stage_runs SET status='waiting', last_error='awaiting_premarket' WHERE business_date='2026-12-22' AND stage='pipeline_execution'`)
    const resSealed = await enforceEveningChainGuardForTask(env, {
      policyId: 'market_short_hot_v1',
      datasetId: 'hot-drain:market_short_hot_v1',
      businessDate: '2026-12-23',
      nowMs: wed0010Tw,
    })
    assert.equal(resSealed.deferred, false)
    assert.equal(resSealed.guard.allowed, true)
    assert.equal(resSealed.guard.reason, 'evening_chain_stages_terminal:awaiting_premarket')

    // 7. Weekday TW holiday (`evening-chain` physical_root skipped, 0 stages) -> ALLOWED!
    ops.exec(`
      INSERT INTO scheduler_execution_tickets_v1
        (ticket_id, dedupe_key, root_ticket_id, scheduler_job_id, task, business_date, run_id, attempt_id,
         ticket_kind, status, status_authority, payload_checksum, expires_at)
      VALUES ('ec-holiday', 'dk-ec-holiday', 'ec-holiday', 'evening-chain', 'evening-chain', '2026-12-25', 'run-hol', 'a1',
              'physical_root', 'skipped', 'scheduler_http', 'chk', '2027-12-31 00:00:00')
    `)
    const resHoliday = await checkEveningChainClosedForRetention(opsD1, { nowMs: Date.parse('2026-12-25T16:10:00Z') })
    assert.equal(resHoliday.allowed, true)
    assert.equal(resHoliday.reason, 'evening_chain_skipped')

    // 8. Weekend (Saturday 2026-12-26 23:40 TW) with no evening-chain -> ALLOWED!
    const sat2340Tw = Date.parse('2026-12-26T15:40:00Z')
    const resSat = await enforceEveningChainGuardForTask(env, {
      policyId: 'paper_process_hot_v1',
      datasetId: 'hot-drain:paper_process_hot_v1',
      businessDate: '2026-12-26',
      nowMs: sat2340Tw,
    })
    assert.equal(resSat.deferred, false)
    assert.equal(resSat.guard.reason, 'weekend_no_evening_chain')
  } finally {
    ops.close()
  }
})

test('F6 route wiring: adminTriggerWorkerDomainTasks retention-hot-window-drain defers while evening stages are running and drains once evening stages reach terminal (even with physical_root still triggered)', async () => {
  const ops = loadDomainDb('ops')
  const market = loadDomainDb('market')
  mock.timers.enable({ apis: ['Date'], now: Date.parse('2026-12-22T15:40:00Z') }) // Tue 2026-12-22 23:40 TW
  try {
    const insSess = market.prepare('INSERT INTO market_trading_sessions(session_date, source, sample_size) VALUES (?, ?, 100)')
    for (let i = 0; i < 120; i++) {
      insSess.run(new Date(Date.parse('2026-08-25T00:00:00Z') + i * 86_400_000).toISOString().slice(0, 10), 'test')
    }
    market.exec(`
      INSERT INTO sector_flow(date, sector, foreign_net, trust_net, total_net) VALUES
        ('2026-02-01', 'semiconductor', 100, 50, 150),
        ('2026-12-22', 'semiconductor', 200, 60, 260);
    `)
    ops.exec(`
      UPDATE data_retention_dataset_gates SET status='active', action='archive_delete'
        WHERE policy_id='market_short_hot_v1' AND dataset_id='sector_flow';
      INSERT INTO scheduler_execution_tickets_v1
        (ticket_id, dedupe_key, root_ticket_id, scheduler_job_id, task, business_date, run_id, attempt_id,
         ticket_kind, status, status_authority, payload_checksum, expires_at)
      VALUES ('ec-route-1', 'dk-ec-route-1', 'ec-route-1', 'evening-chain', 'evening-chain', '2026-12-22', 'run-ec-route-1', 'a1',
              'physical_root', 'triggered', 'durable_pipeline_stage', 'chk', '2027-12-31 00:00:00');
      INSERT INTO pipeline_stage_runs(business_date, stage, canonical_run_id, status, last_error) VALUES
        ('2026-12-22', 'finlab_market', '2026-12-22:finlab-completion-v1', 'success', NULL),
        ('2026-12-22', 'finlab_sequence', '2026-12-22:finlab-completion-v1', 'success', NULL),
        ('2026-12-22', 'screener_v2', '2026-12-22-screener', 'success', NULL),
        ('2026-12-22', 'post_screener_continuation', '2026-12-22-screener', 'success', NULL),
        ('2026-12-22', 'pipeline_execution', 'run-ec-route-1', 'running', NULL);
    `)

    const kvValues = new Map<string, string>()
    const opsDb = wrapSqlite(ops)
    const env = {
      DB: opsDb,
      OPS_DB: opsDb,
      MARKET_DB: wrapSqlite(market),
      MULTI_D1_ACTIVE_DOMAINS: 'ops,market',
      MULTI_D1_STRICT: 'true',
      LOCAL_AUTH_BYPASS: '1',
      ENVIRONMENT: 'test',
      CF_VERSION_METADATA: { id: 'version-f6-route' },
      ARTIFACTS: createMemoryR2(),
      KV: {
        async get(key: string, type?: string) {
          const v = kvValues.get(key)
          return v == null ? null : type === 'json' ? JSON.parse(v) : v
        },
        async put(key: string, value: string) { kvValues.set(key, value) },
        async delete(key: string) { kvValues.delete(key) },
      },
    } as any

    const routes = createAdminTriggerRoutes({
      buildTaskMap: (c, context) => buildAdminWorkerDomainTaskMap(c, {} as any, context),
    })
    const url = `https://stockvision.invalid/api/admin/trigger/retention-hot-window-drain?force=1&sync=1&policies=market_short_hot_v1&datasets=sector_flow&confirm_drain=${encodeURIComponent(RETENTION_HOT_WINDOW_DRAIN_CONFIRM_PHRASE)}`

    // 1. pipeline_execution still running -> route MUST return deferred=true with 0 deletes on sector_flow.
    const deferredRes = await routes.request(url, { method: 'POST' }, env)
    assert.equal(deferredRes.status, 200, await deferredRes.clone().text())
    const deferredBody = await deferredRes.json() as any
    assert.match(String(deferredBody.result ?? deferredBody.summary ?? JSON.stringify(deferredBody)), /retention_hot_window_drain deferred=true policy=market_short_hot_v1 reason=evening_chain_stages_incomplete:pipeline_execution:running chain_date=2026-12-22/)
    assert.equal((market.prepare('SELECT COUNT(*) n FROM sector_flow').get() as any).n, 2, '0 deletes while pipeline_execution is running')
    const skippedReceipt = ops.prepare(
      "SELECT status, last_error FROM data_retention_runs WHERE policy_id='market_short_hot_v1' AND status='skipped' ORDER BY created_at DESC LIMIT 1"
    ).get() as any
    assert.equal(skippedReceipt?.status, 'skipped')
    assert.match(String(skippedReceipt?.last_error ?? ''), /evening_chain_stages_incomplete:pipeline_execution:running/)

    // 2. Once pipeline_execution reaches L3 seal (`waiting/awaiting_premarket`), the same route executes real drain
    //    (2 -> 1 rows) EVEN THOUGH physical_root ticket remains `triggered` until D+1 afternoon!
    ops.exec(`UPDATE pipeline_stage_runs SET status='waiting', last_error='awaiting_premarket' WHERE business_date='2026-12-22' AND stage='pipeline_execution'`)
    const drainedRes = await routes.request(url, { method: 'POST' }, env)
    assert.equal(drainedRes.status, 200, await drainedRes.clone().text())
    const drainedBody = await drainedRes.json() as any
    assert.doesNotMatch(String(drainedBody.result ?? drainedBody.summary ?? JSON.stringify(drainedBody)), /deferred=true/)
    assert.equal((market.prepare('SELECT COUNT(*) n FROM sector_flow').get() as any).n, 1, 'old sector_flow row drains once evening required stages complete')
  } finally {
    mock.timers.reset()
    ops.close(); market.close()
  }
})

test('Card #631 O-1 ops-funnel scheduler: 4x26-round nightly throughput, PAUSED, C-9 pre-01:00 TW, zero d1_heavy_maintenance lease collision', () => {
  const manifest = JSON.parse(readFileSync('../infra/gcp-scheduler-jobs.json', 'utf8'))
  const wrangler = readFileSync('wrangler.toml', 'utf8')
  const roundsCap = Number(/^RETENTION_HOT_DRAIN_MAX_ROUNDS_MAX = "(\d+)"$/m.exec(wrangler)?.[1])
  assert.ok(Number.isInteger(roundsCap) && roundsCap >= 26, `wrangler RETENTION_HOT_DRAIN_MAX_ROUNDS_MAX (${roundsCap}) must allow 26 rounds`)

  const job = manifest.jobs.find((j: any) => j.id === 'retention-hot-window-drain-ops-funnel')
  assert.ok(job, 'retention-hot-window-drain-ops-funnel must exist in manifest')
  assert.equal(job.desiredState, 'PAUSED', 'must remain PAUSED until M1-c pilot & Wei go')
  assert.equal(job.task, 'retention-hot-window-drain')
  assert.equal(job.schedule, '0,17,32,50 16 * * *')
  assert.equal(job.timeZone ?? manifest.timeZone, 'UTC')
  assert.equal(job.attemptDeadline, '300s')

  const q = new URLSearchParams(job.query)
  assert.equal(q.get('policies'), 'ops_funnel_hot_v1')
  assert.equal(q.get('datasets'), 'screener_funnel_items')
  assert.equal(q.get('confirm_drain'), RETENTION_HOT_WINDOW_DRAIN_CONFIRM_PHRASE)
  assert.equal(q.get('pilot'), null)
  const limit = Number(q.get('limit_per_dataset'))
  const maxRounds = Number(q.get('max_rounds'))
  const budgetMs = Number(q.get('budget_ms'))
  assert.equal(limit, 250)
  assert.equal(maxRounds, 26)
  assert.ok(maxRounds <= roundsCap, `max_rounds=${maxRounds} must not exceed RETENTION_HOT_DRAIN_MAX_ROUNDS_MAX=${roundsCap}`)
  assert.equal(budgetMs, 120_000)

  const expand = (field: string, minVal: number, maxVal: number): number[] =>
    [...new Set(field.split(',').flatMap((part) => {
      const [range, stepRaw] = part.split('/')
      const step = stepRaw ? Number(stepRaw) : 1
      const [lo, hi] = range === '*' ? [minVal, maxVal] : range.split('-').map(Number)
      const end = hi === undefined ? lo : hi
      const out: number[] = []
      for (let v = lo; v <= end; v += step) out.push(v)
      return out
    }))].sort((a, b) => a - b)

  const parseDeadlineMin = (raw: string | undefined): number => {
    const m = /^(\d+)s$/.exec(String(raw ?? manifest.governance.defaults.attemptDeadline))
    return Math.ceil((m ? Number(m[1]) : 300) / 60)
  }

  const twStarts = (cron: string, tz: string): number[] => {
    const parts = cron.trim().split(/\s+/)
    if (parts.length !== 5 || !/^[\d*,\-/]+$/.test(parts[0])) return []
    const shift = tz === 'Asia/Taipei' ? 0 : 8
    const mins = expand(parts[0], 0, 59)
    const hrs = expand(parts[1], 0, 23)
    return hrs.flatMap((h) => mins.map((m) => (((h + shift) % 24) * 60 + m))).sort((a, b) => a - b)
  }

  const opsStarts = twStarts(job.schedule, job.timeZone ?? manifest.timeZone)
  const opsDuration = parseDeadlineMin(job.attemptDeadline)
  assert.deepEqual(opsStarts, [0, 17, 32, 50], 'O-1 must run 4 times/night at TW 00:00, 00:17, 00:32, 00:50')
  assert.equal(opsStarts.length * maxRounds * limit, 26_000, 'nightly capacity must be 26,000 rows (4 x 26 x 250)')

  // C-9: every pass (including full 300s attemptDeadline) stays inside 00:00-01:00 TW and outside trading/maint windows.
  for (const s of opsStarts) {
    assert.ok(s >= 0 && s + opsDuration <= 60, `O-1 pass [${s}, ${s + opsDuration}) must finish before 01:00 TW (C-9)`)
  }

  // Zero overlap on global d1_heavy_maintenance lease with EVERY other heavy maintenance job (ENABLED or PAUSED),
  // parsed directly from D1_HEAVY_MAINTENANCE_TASKS in adminTriggerWorkerDomainTasks.ts, evaluated on circular 24h TW clock.
  const adminSrc = readFileSync('src/lib/adminTriggerWorkerDomainTasks.ts', 'utf8')
  const heavyStart = adminSrc.indexOf('const D1_HEAVY_MAINTENANCE_TASKS = new Set([')
  const heavyEnd = adminSrc.indexOf('])', heavyStart)
  assert.ok(heavyStart >= 0 && heavyEnd > heavyStart, 'D1_HEAVY_MAINTENANCE_TASKS must be present in adminTriggerWorkerDomainTasks.ts')
  const heavyTasks = new Set(
    [...adminSrc.slice(heavyStart, heavyEnd).matchAll(/'([^']+)'/g)].map((m) => m[1]),
  )
  assert.ok(heavyTasks.has('retention-hot-window-drain'), 'retention-hot-window-drain must be in D1_HEAVY_MAINTENANCE_TASKS')
  const overlaps24h = (s1: number, e1: number, s2: number, e2: number) =>
    [-1440, 0, 1440].some((d) => s1 + d < e2 && e1 + d > s2)

  for (const other of manifest.jobs) {
    if (other.id === job.id || !heavyTasks.has(other.task)) continue
    const otherStarts = twStarts(other.schedule, other.timeZone ?? manifest.timeZone)
    const otherDuration = parseDeadlineMin(other.attemptDeadline)
    for (const os of opsStarts) {
      for (const ps of otherStarts) {
        assert.ok(
          !overlaps24h(os, os + opsDuration, ps, ps + otherDuration),
          `O-1 [${os}, ${os + opsDuration}) TW collides on d1_heavy_maintenance lease with ${other.id} [${ps}, ${ps + otherDuration}) TW`,
        )
      }
    }
  }
})
